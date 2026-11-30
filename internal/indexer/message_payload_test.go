package indexer

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// Recorded mainnet MessageSend logs (docs/fixtures/neox-message-send.json):
// the raw message is decoded into its own fact, identical to what the
// go-ethereum ABI unpacker reads, with an observed empty message as "0x".
func TestNeoXMessagePayloadFromRecordedMessageSend(t *testing.T) {
	raw, err := os.ReadFile("../../docs/fixtures/neox-message-send.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Logs []ethtypes.Log `json:"logs"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	bytesT, _ := abi.NewType("bytes", "", nil)
	hashT, _ := abi.NewType("bytes32", "", nil)
	tail := abi.Arguments{{Type: bytesT}, {Type: bytesT}, {Type: hashT}, {Type: hashT}}
	messages := map[uint64][]byte{}
	for _, l := range fixture.Logs {
		obs, err := decodeNeoXLifecycleTransaction([]ethtypes.Log{l}, common.HexToAddress(testTokenBridgeAddr), common.HexToAddress(testMessageBridgeAddr), time.Unix(100, 0))
		if err != nil {
			t.Fatal(err)
		}
		if len(obs) != 2 || obs[0].Fact != datastore.FactMessageType || obs[1].Fact != datastore.FactMessagePayload || obs[1].Identity != obs[0].Identity ||
			obs[1].Identity.Direction != types.DirectionWithdrawal || obs[1].Evidence.TxHash != l.TxHash.Hex() || obs[1].Evidence.Position != fmt.Sprint(l.Index) {
			t.Fatalf("observations: %+v", obs)
		}
		unpacked, err := tail.Unpack(l.Data)
		if err != nil {
			t.Fatal(err)
		}
		got, err := datastore.MessagePayloadBytes(&obs[1].Evidence)
		if err != nil || !bytes.Equal(got, unpacked[1].([]byte)) {
			t.Fatalf("nonce %d message %x, ABI %x (%v)", obs[1].Identity.Nonce, got, unpacked[1], err)
		}
		messages[obs[1].Identity.Nonce] = got
	}
	if string(messages[1]) != "Hello from NeoX" || len(messages[4]) == 0 {
		t.Fatalf("recorded messages: %q", messages)
	}

	// Synthetic: an observed zero-length message is "0x", not unknown.
	meta := make([]byte, 96) // type 0 (executable), timestamp 0, sender 0
	empty := ethtypes.Log{Address: common.HexToAddress(testMessageBridgeAddr), Topics: []common.Hash{sigMessageSend, common.BigToHash(common.Big1), {}},
		Data: buildMessageSendLogData(meta, nil, common.Hash{}, common.Hash{}), TxHash: common.HexToHash("0x01")}
	obs, err := decodeNeoXLifecycleTransaction([]ethtypes.Log{empty}, common.HexToAddress(testTokenBridgeAddr), common.HexToAddress(testMessageBridgeAddr), time.Unix(100, 0))
	if err != nil || len(obs) != 2 || string(obs[1].Evidence.Payload) != `{"message":"0x"}` {
		t.Fatalf("empty message: %+v %v", obs, err)
	}

	// A message offset outside the data stops the transaction.
	bad := fixture.Logs[0]
	bad.Data = append([]byte(nil), bad.Data...)
	bad.Data[63] = 0xff
	if _, err := decodeNeoXLifecycleTransaction([]ethtypes.Log{bad}, common.HexToAddress(testTokenBridgeAddr), common.HexToAddress(testMessageBridgeAddr), time.Unix(100, 0)); err == nil {
		t.Fatal("malformed message offset accepted")
	}
}

// Request path over the recorded mainnet MessageSend of nonce 1: the real
// event processor creates the legacy record, the lifecycle decoder and the
// live Neo X checkpoint writer persist the payload, and the API exposes it
// next to (not instead of) metadata_hex. Reprocessing the block is a no-op.
func TestNeoXMessagePayloadThroughAPI(t *testing.T) {
	raw, err := os.ReadFile("../../docs/fixtures/neox-message-send.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Logs []ethtypes.Log `json:"logs"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	l := fixture.Logs[0] // nonce 1
	store, opStore := openRecoveryStore(t)
	proc := NewNeoXEventProcessor(opStore, testTokenBridgeAddr, testMessageBridgeAddr, slog.Default())
	blockTime := time.Unix(1_750_000_000, 0)
	op, _, err := proc.ProcessLog(l, blockTime)
	if err != nil || op == nil {
		t.Fatalf("legacy record: %+v %v", op, err)
	}
	obs, err := decodeNeoXLifecycleTransaction([]ethtypes.Log{l}, common.HexToAddress(testTokenBridgeAddr), common.HexToAddress(testMessageBridgeAddr), blockTime)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		state := &types.IndexerState{Chain: "neo_x", LastBlockHeight: l.BlockNumber + uint64(i)}
		if err := store.SaveNeoXLifecycleCheckpoint(state, []*types.BridgeOperation{op}, nil, obs); err != nil {
			t.Fatalf("checkpoint %d: %v", i, err)
		}
	}
	got := pick(t, serveOperations(t, store, opStore, 1), types.BridgeTypeMessage, types.DirectionWithdrawal)
	msg := got["message"].(map[string]any)
	if msg["raw_hex"] != "0x"+hex.EncodeToString([]byte("Hello from NeoX")) || msg["metadata_hex"] == msg["raw_hex"] || msg["metadata_source"] != "source" {
		t.Fatalf("message: %v", msg)
	}
	// Neo X metadata carries block.timestamp seconds, equal to the log's block time.
	if ts := metadataTime(t, msg); ts != "2025-12-10T10:21:28Z" || l.BlockTimestamp != 1765362088 {
		t.Fatalf("metadata timestamp %s (block %d)", ts, l.BlockTimestamp)
	}
	if ev := msg["raw_evidence"].(map[string]any); !sameHash(ev["tx_hash"].(string), l.TxHash.Hex()) || ev["block_height"] != float64(l.BlockNumber) {
		t.Fatalf("raw evidence: %v", ev)
	}
	if !sameHash(got["source_tx_hash"].(string), l.TxHash.Hex()) || got["status"] == nil {
		t.Fatalf("legacy fields: %v", got)
	}
}

// Recorded mainnet N3 MessageSend (docs/fixtures/n3-message-send.json),
// decoded by the live N3 path (decodeN3Executions with mainnet version
// rules), committed by the live N3 checkpoint writer twice (retry), and
// served by the API. The message item's bytes are compared to the raw
// recorded notification independently of the decoder.
func TestN3MessagePayloadFromRecordedMessageSend(t *testing.T) {
	raw, err := os.ReadFile("../../docs/fixtures/n3-message-send.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Block struct {
			Hash  string `json:"hash"`
			Index uint32 `json:"index"`
			Time  int64  `json:"time"`
		} `json:"block"`
		ApplicationLog result.ApplicationLog `json:"applicationlog"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	var want []byte
	for _, ex := range fixture.ApplicationLog.Executions {
		for _, ev := range ex.Events {
			if ev.Name == "MessageSend" {
				want, err = ev.Item.Value().([]stackitem.Item)[2].TryBytes()
				if err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if !bytes.Equal(want, []byte{0x20, 0x00}) {
		t.Fatalf("recorded message item: %x", want)
	}

	store, opStore := openRecoveryStore(t)
	proc, err := NewN3EventProcessor(opStore, testNeoXBridgeHash, testMessageBridgeHash, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	idx, err := NewN3Indexer(nil, store, opStore, nil, proc, []string{testNeoXBridgeHash, testMessageBridgeHash}, 0, 1, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	idx.network = mainnetN3Network
	txHash := fixture.ApplicationLog.Container.StringLE()
	ops, obs, err := idx.decodeN3Executions(fixture.ApplicationLog.Executions, fixture.Block.Index, strings.TrimPrefix(fixture.Block.Hash, "0x"), txHash, time.UnixMilli(fixture.Block.Time))
	if err != nil {
		t.Fatal(err)
	}
	var payload *datastore.LifecycleObservation
	for i := range obs {
		if obs[i].Fact == datastore.FactMessagePayload {
			payload = &obs[i]
		}
	}
	if len(ops) != 1 || payload == nil || payload.Identity != (datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 1}) ||
		payload.Evidence.Chain != "neo_n3" || payload.Evidence.TxHash != txHash || payload.Evidence.BlockHeight != uint64(fixture.Block.Index) {
		t.Fatalf("decoded: ops %+v obs %+v", ops, obs)
	}
	if got, err := datastore.MessagePayloadBytes(&payload.Evidence); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("payload %x (%v), recorded %x", got, err, want)
	}
	for i := 0; i < 2; i++ {
		state := &types.IndexerState{Chain: "neo_n3", LastBlockHeight: uint64(fixture.Block.Index) + uint64(i)}
		if err := store.SaveN3LifecycleCheckpoint(state, ops, nil, obs); err != nil {
			t.Fatalf("checkpoint %d: %v", i, err)
		}
	}
	got := pick(t, serveOperations(t, store, opStore, 1), types.BridgeTypeMessage, types.DirectionDeposit)
	msg := got["message"].(map[string]any)
	if msg["raw_hex"] != "0x2000" || msg["metadata_source"] != "source" || msg["metadata_hex"] == msg["raw_hex"] {
		t.Fatalf("message: %v", msg)
	}
	// N3 metadata carries Runtime.getTime() milliseconds (1765362901113, the
	// block time); the API publishes Unix seconds.
	if ts := metadataTime(t, msg); ts != "2025-12-10T10:35:01Z" || fixture.Block.Time/1000 != 1765362901 {
		t.Fatalf("metadata timestamp %s", ts)
	}
}

// metadataTime returns message.metadata.timestamp as UTC RFC 3339, reading
// it as Unix seconds.
func metadataTime(t *testing.T, msg map[string]any) string {
	t.Helper()
	v, ok := msg["metadata"].(map[string]any)["timestamp"].(float64)
	if !ok {
		t.Fatalf("no metadata timestamp: %v", msg)
	}
	return time.Unix(int64(v), 0).UTC().Format(time.RFC3339)
}

package indexer

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"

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
	if ev := msg["raw_evidence"].(map[string]any); !sameHash(ev["tx_hash"].(string), l.TxHash.Hex()) || ev["block_height"] != float64(l.BlockNumber) {
		t.Fatalf("raw evidence: %v", ev)
	}
	if !sameHash(got["source_tx_hash"].(string), l.TxHash.Hex()) || got["status"] == nil {
		t.Fatalf("legacy fields: %v", got)
	}
}

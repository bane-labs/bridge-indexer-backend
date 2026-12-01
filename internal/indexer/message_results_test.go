package indexer

// Recorded mainnet result messages in both directions, decoded by the live
// decoders, committed by the live checkpoint writers and served by the API:
//   - Neo X MessageSend nonce 4 (docs/fixtures/neox-message-send.json), the
//     result of N3 -> Neo X message 4, and the Neo X Execution of that
//     message (docs/fixtures/message-results.json);
//   - N3 MessageSend nonce 1 (docs/fixtures/n3-message-send.json), the result
//     of Neo X -> N3 message 2.
//
// Synthetic, marked below: legacy records of the two originals (their
// MessageSend is not recorded) and the N3 Execution of message 2, built from
// its recorded stored result (getSerializedNeoExecutionResult(2)).

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/trigger"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

type recordedResults struct {
	execLog    ethtypes.Log
	execTime   time.Time
	neoxNonce  uint64 // Neo X getNeoExecutionResultNonce(2)
	n3Nonce    uint64 // N3 getEvmExecutionResultNonce(4)
	n3Stored   []byte // N3 getSerializedNeoExecutionResult(2)
	neoxStored []byte // Neo X getEvmExecutionResult(4)
}

func loadRecordedResults(t *testing.T) recordedResults {
	t.Helper()
	raw, err := os.ReadFile("../../docs/fixtures/message-results.json")
	if err != nil {
		t.Fatal(err)
	}
	var fx struct {
		Exchanges []struct {
			Response struct {
				Result json.RawMessage `json:"result"`
			} `json:"response"`
		} `json:"exchanges"`
	}
	if err := json.Unmarshal(raw, &fx); err != nil || len(fx.Exchanges) != 6 {
		t.Fatalf("fixture: %v", err)
	}
	var out recordedResults
	var logs []ethtypes.Log
	var block struct {
		Timestamp hexutil.Uint64 `json:"timestamp"`
	}
	var neoxNonce, neoxStored hexutil.Bytes
	var n3Nonce, n3Stored result.Invoke
	for i, dst := range []any{&logs, &block, &neoxNonce, &neoxStored, &n3Nonce, &n3Stored} {
		if err := json.Unmarshal(fx.Exchanges[i].Response.Result, dst); err != nil {
			t.Fatalf("exchange %d: %v", i, err)
		}
	}
	if len(logs) != 1 {
		t.Fatalf("Execution logs: %d", len(logs))
	}
	out.execLog, out.execTime = logs[0], time.Unix(int64(block.Timestamp), 0)
	out.neoxNonce = common.BytesToHash(neoxNonce).Big().Uint64()
	out.neoxStored = neoxStored
	n, err := n3Nonce.Stack[0].TryInteger()
	if err != nil {
		t.Fatal(err)
	}
	out.n3Nonce = n.Uint64()
	if out.n3Stored, err = n3Stored.Stack[0].TryBytes(); err != nil {
		t.Fatal(err)
	}
	return out
}

func syntheticOriginal(t *testing.T, opStore *datastore.OperationStore, dir types.Direction, nonce uint64) {
	t.Helper()
	src, dst := "neo_n3", "neo_x"
	if dir == types.DirectionWithdrawal {
		src, dst = dst, src
	}
	if err := opStore.SaveOperation(&types.BridgeOperation{BridgeType: types.BridgeTypeMessage, Direction: dir, Nonce: nonce, SourceChain: src, DestinationChain: dst,
		SourceTxHash: "synthetic", Timestamp: time.Unix(1_765_000_000, 0), Status: types.StatusPending}); err != nil {
		t.Fatal(err)
	}
}

func serveIdentity(t *testing.T, store *datastore.Store, opStore *datastore.OperationStore, dir types.Direction, nonce uint64) map[string]any {
	t.Helper()
	got := pick(t, serveOperations(t, store, opStore, nonce), types.BridgeTypeMessage, dir)
	return got["message"].(map[string]any)
}

func TestRecordedResultMessagesBothDirections(t *testing.T) {
	rec := loadRecordedResults(t)
	// Each contract's own result mapping names the same messages as the
	// result metadata below.
	if rec.neoxNonce != 1 || rec.n3Nonce != 4 {
		t.Fatalf("contract mappings: Neo X %d, N3 %d", rec.neoxNonce, rec.n3Nonce)
	}
	store, opStore := openRecoveryStore(t)
	token, message := common.HexToAddress(testTokenBridgeAddr), common.HexToAddress(testMessageBridgeAddr)

	// Neo X: the Execution of N3 -> Neo X message 4, then its result message.
	execObs, err := decodeNeoXLifecycleTransaction([]ethtypes.Log{rec.execLog}, token, message, rec.execTime)
	if err != nil || len(execObs) != 1 || execObs[0].Fact != datastore.FactExecution || execObs[0].Identity.Nonce != 4 {
		t.Fatalf("Execution: %+v %v", execObs, err)
	}
	if err := store.SaveNeoXLifecycleCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: rec.execLog.BlockNumber}, nil, nil, execObs); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../../docs/fixtures/neox-message-send.json")
	if err != nil {
		t.Fatal(err)
	}
	var sent struct {
		Logs []ethtypes.Log `json:"logs"`
	}
	if err := json.Unmarshal(raw, &sent); err != nil {
		t.Fatal(err)
	}
	proc := NewNeoXEventProcessor(opStore, testTokenBridgeAddr, testMessageBridgeAddr, slog.Default())
	for _, l := range sent.Logs {
		if l.Topics[1].Big().Uint64() != 4 {
			continue
		}
		op, _, err := proc.ProcessLog(l, time.Unix(int64(l.BlockTimestamp), 0))
		if err != nil {
			t.Fatal(err)
		}
		obs, err := decodeNeoXLifecycleTransaction([]ethtypes.Log{l}, token, message, time.Unix(int64(l.BlockTimestamp), 0))
		if err != nil {
			t.Fatal(err)
		}
		if err := store.SaveNeoXLifecycleCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: l.BlockNumber}, []*types.BridgeOperation{op}, nil, obs); err != nil {
			t.Fatal(err)
		}
	}
	syntheticOriginal(t, opStore, types.DirectionDeposit, 4) // synthetic: N3 MessageSend 4 not recorded

	// N3: the result message for Neo X -> N3 message 2.
	raw, err = os.ReadFile("../../docs/fixtures/n3-message-send.json")
	if err != nil {
		t.Fatal(err)
	}
	var n3fx struct {
		Block struct {
			Hash  string `json:"hash"`
			Index uint32 `json:"index"`
			Time  int64  `json:"time"`
		} `json:"block"`
		ApplicationLog result.ApplicationLog `json:"applicationlog"`
	}
	if err := json.Unmarshal(raw, &n3fx); err != nil {
		t.Fatal(err)
	}
	n3proc, err := NewN3EventProcessor(opStore, testNeoXBridgeHash, testMessageBridgeHash, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	idx, err := NewN3Indexer(nil, store, opStore, nil, n3proc, []string{testNeoXBridgeHash, testMessageBridgeHash}, 0, 1, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	idx.network = mainnetN3Network
	ops, obs, err := idx.decodeN3Executions(n3fx.ApplicationLog.Executions, n3fx.Block.Index, strings.TrimPrefix(n3fx.Block.Hash, "0x"), n3fx.ApplicationLog.Container.StringLE(), time.UnixMilli(n3fx.Block.Time))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: uint64(n3fx.Block.Index)}, ops, nil, obs); err != nil {
		t.Fatal(err)
	}

	// N3 -> Neo X 4: the emitted result, and the one result message sent
	// back, which carries exactly that result (abi.encode(Result)).
	m := serveIdentity(t, store, opStore, types.DirectionDeposit, 4)
	er := m["execution_result"].(map[string]any)
	if er["chain"] != "neo_x" || er["success"] != true || er["return_data"] != "0x00000000000000000000000000000000000000000000152a3f037b809d940000" {
		t.Fatalf("Neo X execution result: %v", er)
	}
	rm := m["result_messages"].(map[string]any)
	if rm["lookup"] != "incomplete" || rm["searched_chain"] != "neo_x" || len(rm["items"].([]any)) != 1 {
		t.Fatalf("result messages: %v", rm)
	}
	if it := rm["items"].([]any)[0].(map[string]any); it["direction"] != "withdrawal" || it["nonce"] != float64(4) || it["found"] != true || it["metadata_source"] != "source" {
		t.Fatalf("item: %v", it)
	}
	res := serveIdentity(t, store, opStore, types.DirectionWithdrawal, 4)
	if rel := res["related_message"].(map[string]any); rel["direction"] != "deposit" || rel["nonce"] != float64(4) || rel["found"] != true {
		t.Fatalf("related: %v", rel)
	}
	if res["raw_hex"] != "0x"+hex.EncodeToString(rec.execLog.Data) || res["raw_hex"] != "0x"+hex.EncodeToString(rec.neoxStored) {
		t.Fatalf("result body %v, emitted %x, stored %x", res["raw_hex"], rec.execLog.Data, rec.neoxStored)
	}

	// Neo X -> N3 2: before its record exists, the original is missing.
	res = serveIdentity(t, store, opStore, types.DirectionDeposit, 1)
	if rel := res["related_message"].(map[string]any); rel["direction"] != "withdrawal" || rel["nonce"] != float64(2) || rel["found"] != false {
		t.Fatalf("missing original: %v", rel)
	}
	if res["raw_hex"] != "0x"+hex.EncodeToString(rec.n3Stored) || base64.StdEncoding.EncodeToString(rec.n3Stored) != "IAA=" {
		t.Fatalf("result body %v, stored %x", res["raw_hex"], rec.n3Stored)
	}
	syntheticOriginal(t, opStore, types.DirectionWithdrawal, 2) // synthetic: Neo X MessageSend 2 not recorded
	stored, err := stackitem.Deserialize(rec.n3Stored)
	if err != nil {
		t.Fatal(err)
	}
	mb, _ := util.Uint160DecodeStringLE(testMessageBridgeHash)
	tb, _ := util.Uint160DecodeStringLE(testNeoXBridgeHash)
	// Synthetic N3 Execution of message 2, emitting the recorded stored result.
	exec2, err := decodeN3LifecycleTransaction([]n3Notification{n3Event(mb, "Execution", n3Int(2), n3Int(1), n3Int(0), stored)}, tb, mb, n3fx.Block.Index-10, "synthetic-block", "synthetic-tx", time.UnixMilli(n3fx.Block.Time-60_000))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: uint64(n3fx.Block.Index) + 1}, nil, nil, exec2); err != nil {
		t.Fatal(err)
	}
	if rel := serveIdentity(t, store, opStore, types.DirectionDeposit, 1)["related_message"].(map[string]any); rel["found"] != true {
		t.Fatalf("original stored: %v", rel)
	}
	m = serveIdentity(t, store, opStore, types.DirectionWithdrawal, 2)
	// A returned false is a committed execution with that value: no success
	// flag is derived for N3.
	if er := m["execution_result"].(map[string]any); er["chain"] != "neo_n3" || fmt.Sprint(er["result"]) != "map[type:Boolean value:false]" || er["chunks"] != float64(1) {
		t.Fatalf("N3 execution result: %v", er)
	} else if _, ok := er["success"]; ok {
		t.Fatalf("invented N3 success flag: %v", er)
	}
	if op := pick(t, serveOperations(t, store, opStore, 2), types.BridgeTypeMessage, types.DirectionWithdrawal); op["executionStatus"] != "executed" || op["executionAvailability"] != "executed" {
		t.Fatalf("returned false is executed: %v", op)
	}
	if it := m["result_messages"].(map[string]any)["items"].([]any); len(it) != 1 || it[0].(map[string]any)["nonce"] != float64(1) || it[0].(map[string]any)["direction"] != "deposit" {
		t.Fatalf("N3 result messages: %v", it)
	}
	// Unrelated messages with the same nonces have no relation: Neo X -> N3
	// message 1 ("Hello from NeoX", executable) and N3 -> Neo X message 2.
	if refs, err := opStore.ListResultMessages(datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionWithdrawal, Nonce: 1}); err != nil || len(refs) != 0 {
		t.Fatalf("withdrawal 1: %v %v", refs, err)
	}
	if refs, err := opStore.ListResultMessages(datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 2}); err != nil || len(refs) != 0 {
		t.Fatalf("deposit 2: %v %v", refs, err)
	}
}

// N3 execution is committed only when the bridge's executeMessage
// completes: an application log whose execution faulted (a target that
// faulted or aborted) yields no execution even if it lists an Execution
// notification, while a HALT execution returning Boolean false is executed
// with that typed value and no success flag. Synthetic executions.
func TestN3ExecutionCommittedOnlyWhenHalted(t *testing.T) {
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
	mb, _ := util.Uint160DecodeStringLE(testMessageBridgeHash)
	exec := func(vm vmstate.State, nonce uint64) state.Execution {
		return state.Execution{Trigger: trigger.Application, VMState: vm, Events: []state.NotificationEvent{
			{ScriptHash: mb, Name: "Execution", Item: stackitem.NewArray([]stackitem.Item{n3Int(nonce), n3Int(1), n3Int(0), stackitem.NewBool(false)})}}}
	}
	_, obs, err := idx.decodeN3Executions([]state.Execution{exec(vmstate.Fault, 7), exec(vmstate.Halt, 8)}, 9_000_000, "block", "tx", time.Unix(1_765_000_000, 0))
	if err != nil {
		t.Fatal(err)
	}
	if len(obs) != 1 || obs[0].Fact != datastore.FactExecution || obs[0].Identity.Nonce != 8 {
		t.Fatalf("observations: %+v", obs)
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(obs[0].Evidence.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if _, ok := payload["success"]; ok || string(payload["result"]) != `{"type":"Boolean","value":false}` {
		t.Fatalf("payload: %s", obs[0].Evidence.Payload)
	}
}

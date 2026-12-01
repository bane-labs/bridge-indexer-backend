package api

// Synthetic operations and evidence; metadata is encoded as each chain's
// contract encodes it. Recorded mainnet result messages are served through
// this API in internal/indexer/message_results_test.go.

import (
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// metadataPayload encodes AMB metadata (type 0 executable with storeResult,
// 2 result with the related nonce) in the source chain's encoding.
func metadataPayload(t *testing.T, chain string, typ int, extra uint64) string {
	t.Helper()
	if chain == "neo_x" {
		w := func(v uint64) []byte { return new(big.Int).SetUint64(v).FillBytes(make([]byte, 32)) }
		return fmt.Sprintf(`{"metadata":"0x%x"}`, append(append(append(w(uint64(typ)), w(1_700_000_000)...), w(0xaa)...), w(extra)...))
	}
	last := stackitem.Make(int64(extra))
	if typ == 0 {
		last = stackitem.NewBool(extra == 1)
	}
	b, err := stackitem.Serialize(stackitem.NewArray([]stackitem.Item{stackitem.Make(typ), stackitem.Make(1_700_000_000_000), stackitem.NewByteArray(make([]byte, 20)), last}))
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf(`{"metadata":"%x"}`, b)
}

// sent records a message operation and its source MessageSend.
func (f *fixture) sent(dir types.Direction, nonce uint64, typ string, extra uint64) datastore.OperationIdentity {
	f.t.Helper()
	src := "neo_n3"
	if dir == types.DirectionWithdrawal {
		src = "neo_x"
	}
	code := map[string]int{"execute": 0, "store": 1, "return": 2}[typ]
	f.op(types.BridgeTypeMessage, dir, nonce, "", "", types.StatusPending)
	id := datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: dir, Nonce: nonce}
	f.observe(datastore.LifecycleObservation{Identity: id, Fact: datastore.FactMessageType, Evidence: evidence(src, fmt.Sprintf("send-%s-%d", dir, nonce), 5, metadataPayload(f.t, src, code, extra)), MessageType: typ})
	return id
}

func (f *fixture) arrived(id datastore.OperationIdentity, height uint64) {
	f.t.Helper()
	f.observe(datastore.LifecycleObservation{Identity: id, Fact: datastore.FactSettlement, Evidence: evidence(destinationChain(id.Direction), fmt.Sprintf("store-%s-%d", id.Direction, id.Nonce), height, `{"root":"r"}`)})
}

func (f *fixture) executed(id datastore.OperationIdentity, payload string) {
	f.t.Helper()
	f.observe(datastore.LifecycleObservation{Identity: id, Fact: datastore.FactExecution, Evidence: evidence(destinationChain(id.Direction), fmt.Sprintf("exec-%s-%d", id.Direction, id.Nonce), 30, payload)})
}

func (f *fixture) messageOf(nonce uint64, dir types.Direction) map[string]any {
	f.t.Helper()
	ops := f.getQuery(fmt.Sprintf("/operations/%d?bridge_type=message&direction=%s", nonce, dir), http.StatusOK)
	if len(ops) != 1 {
		f.t.Fatalf("%s %d: %v", dir, nonce, ops)
	}
	return ops[0]["message"].(map[string]any)
}

// reconciled runs the result index reconciliation to completion.
func (f *fixture) reconciled() {
	f.t.Helper()
	for i := 0; i < 10; i++ {
		st, err := f.opStore.ReconcileResultIndex(100, time.Now())
		if err != nil {
			f.t.Fatal(err)
		}
		if st.Complete {
			return
		}
	}
	f.t.Fatal("reconciliation did not complete")
}

func (f *fixture) getQuery(path string, code int) []map[string]any {
	f.t.Helper()
	rec := httptest.NewRecorder()
	f.e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	if rec.Code != code {
		f.t.Fatalf("%s: status %d: %s", path, rec.Code, rec.Body)
	}
	var out []map[string]any
	if code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			f.t.Fatal(err)
		}
	}
	return out
}

func items(t *testing.T, msg map[string]any) []string {
	t.Helper()
	var out []string
	for _, it := range msg["result_messages"].(map[string]any)["items"].([]any) {
		m := it.(map[string]any)
		out = append(out, fmt.Sprintf("%s:%v:%v:%v", m["direction"], m["nonce"], m["found"], m["settlementStatus"]))
	}
	return out
}

// Both directions of the relation, multiple result messages, an unrelated
// message with the same nonce, a missing original, and lookup completeness
// from the index reconciliation and the result chain's coverage.
func TestResultMessageRelations(t *testing.T) {
	f := newFixture(t)
	w, d := types.DirectionWithdrawal, types.DirectionDeposit
	// N3 -> Neo X 5, stores its result; executed on Neo X with a failed
	// call that was allowed to fail.
	dep5 := f.sent(d, 5, "execute", 1)
	f.arrived(dep5, 20)
	f.executed(dep5, `{"success":false,"return_data":"0x08c379a0"}`)
	// Two result messages sent back from Neo X for it; only 9 arrived on N3.
	f.arrived(f.sent(w, 9, "return", 5), 40)
	f.sent(w, 10, "return", 5)
	// An unrelated Neo X -> N3 message 5, with its own result message 7.
	wd5 := f.sent(w, 5, "execute", 1)
	f.arrived(wd5, 21)
	f.executed(wd5, `{"result":{"type":"Integer","value":"42"},"chunks":null}`)
	f.sent(d, 7, "return", 5)
	// A result message whose original is not stored.
	f.sent(d, 8, "return", 77)
	// Assets with the same nonce are untouched.
	f.op(types.BridgeTypeNative, d, 5, "", "", types.StatusPending)

	m := f.messageOf(5, d)
	if r := m["execution_result"].(map[string]any); r["chain"] != "neo_x" || r["success"] != false || r["return_data"] != "0x08c379a0" || r["result"] != nil {
		t.Fatalf("Neo X result: %v", r)
	}
	if md := m["metadata"].(map[string]any); md["store_result"] != true {
		t.Fatalf("metadata: %v", md)
	}
	rm := m["result_messages"].(map[string]any)
	if rm["lookup"] != "incomplete" || rm["lookup_reason"] != "result message index is being reconciled with the stored records" || rm["searched_chain"] != "neo_x" || rm["searched_through"] != nil {
		t.Fatalf("before reconciliation: %v", rm)
	}
	// Live writes are indexed already; the lookup is only marked incomplete.
	// Arrival evidence is settled; a missing arrival stays unknown without
	// N3 coverage.
	if got := items(t, m); !slices.Equal(got, []string{"withdrawal:9:true:settled", "withdrawal:10:true:<nil>"}) {
		t.Fatalf("items: %v", got)
	}
	f.reconciled()
	if rm := f.messageOf(5, d)["result_messages"].(map[string]any); rm["lookup"] != "incomplete" || rm["lookup_reason"] != "neo_x coverage not proven: no historical recovery recorded" {
		t.Fatalf("unproven coverage: %v", rm)
	}
	f.handOff("neo_x", 100)
	f.handOff("neo_n3", 100)
	m = f.messageOf(5, d)
	rm = m["result_messages"].(map[string]any)
	if rm["lookup"] != "complete" || rm["searched_through"] != float64(100) || rm["lookup_reason"] != nil {
		t.Fatalf("complete: %v", rm)
	}
	if got := items(t, m); !slices.Equal(got, []string{"withdrawal:9:true:settled", "withdrawal:10:true:not_settled"}) {
		t.Fatalf("relay status: %v", got)
	}
	if it := rm["items"].([]any)[0].(map[string]any); it["settlement_tx_hash"] != "store-withdrawal-9" || it["settledAt"] == nil || it["metadata_source"] != "source" {
		t.Fatalf("settled item: %v", it)
	}
	// A restart resets the index state before serving: until it is
	// reconciled again (an older build may have run), the lookup is not
	// claimed complete. Entries an older build left stale (here: one whose
	// result record does not exist, and result 9's entry under the wrong
	// original) are never listed, even before the reconciliation removes
	// them.
	if err := f.opStore.ResetResultIndex(time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, stale := range []string{"msg_result:v1:deposit:5:99", "msg_result:v1:deposit:6:9"} {
		if err := f.store.Set(stale, map[string]string{"metadata_source": "source"}); err != nil {
			t.Fatal(err)
		}
	}
	m = f.messageOf(5, d)
	if rm := m["result_messages"].(map[string]any); rm["lookup"] != "incomplete" || rm["searched_through"] != nil {
		t.Fatalf("after reset: %v", rm)
	}
	if got := items(t, m); !slices.Equal(got, []string{"withdrawal:9:true:settled", "withdrawal:10:true:not_settled"}) {
		t.Fatalf("stale entries listed: %v", got)
	}
	f.op(types.BridgeTypeMessage, d, 6, "", "", types.StatusPending)
	if rm := f.messageOf(6, d)["result_messages"]; rm != nil {
		t.Fatalf("stale entry for an untyped message: %v", rm)
	}
	f.reconciled()
	if rm := f.messageOf(5, d)["result_messages"].(map[string]any); rm["lookup"] != "complete" {
		t.Fatalf("reconciled again: %v", rm)
	}

	m = f.messageOf(5, w)
	if r := m["execution_result"].(map[string]any); r["chain"] != "neo_n3" || r["chunks"] != float64(1) || r["success"] != nil ||
		r["result"].(map[string]any)["value"] != "42" {
		t.Fatalf("N3 result: %v", r)
	}
	if got := items(t, m); !slices.Equal(got, []string{"deposit:7:true:not_settled"}) {
		t.Fatalf("unrelated same nonce: %v", got)
	}
	for nonce, want := range map[uint64]map[string]any{9: {"direction": "deposit", "nonce": float64(5), "found": true}, 10: {"direction": "deposit", "nonce": float64(5), "found": true}} {
		m := f.messageOf(nonce, w)
		if got := m["related_message"].(map[string]any); fmt.Sprint(got) != fmt.Sprint(want) || m["result_messages"] != nil || m["execution_result"] != nil {
			t.Fatalf("result %d: %v", nonce, m)
		}
	}
	if got := f.messageOf(7, d)["related_message"].(map[string]any); got["direction"] != "withdrawal" || got["nonce"] != float64(5) || got["found"] != true {
		t.Fatalf("result 7: %v", got)
	}
	if got := f.messageOf(8, d)["related_message"].(map[string]any); got["direction"] != "withdrawal" || got["nonce"] != float64(77) || got["found"] != false {
		t.Fatalf("missing original: %v", got)
	}
	if got := f.getQuery("/operations/77?bridge_type=message&direction=withdrawal", http.StatusNotFound); got != nil {
		t.Fatal("missing original served")
	}
	// The executable without evidence of its result messages lists none,
	// and nothing is reported as owed.
	op := f.getQuery("/operations/5?bridge_type=message&direction=withdrawal", http.StatusOK)[0]
	if op["executionStatus"] != "executed" || op["executionAvailability"] != "executed" {
		t.Fatalf("lifecycle semantics: %v", op)
	}
}

// store_result false: the emitted result is still shown, and no result
// message can be sent (the contract needs the stored result), so a complete
// lookup lists none. Empty results are shown as observed.
func TestExecutionResultWithoutStoredResult(t *testing.T) {
	f := newFixture(t)
	id := f.sent(types.DirectionDeposit, 6, "execute", 0)
	f.arrived(id, 20)
	f.executed(id, `{"success":true,"return_data":"0x"}`)
	n3 := f.sent(types.DirectionWithdrawal, 6, "execute", 0)
	f.arrived(n3, 20)
	f.executed(n3, `{"result":{"type":"Any"},"chunks":null}`)
	f.reconciled()
	f.handOff("neo_x", 100)
	f.handOff("neo_n3", 100)
	m := f.messageOf(6, types.DirectionDeposit)
	if m["metadata"].(map[string]any)["store_result"] != false || m["execution_result"].(map[string]any)["return_data"] != "0x" || m["execution_result"].(map[string]any)["success"] != true {
		t.Fatalf("Neo X: %v", m)
	}
	if rm := m["result_messages"].(map[string]any); rm["lookup"] != "complete" || len(rm["items"].([]any)) != 0 {
		t.Fatalf("result messages: %v", rm)
	}
	if r := f.messageOf(6, types.DirectionWithdrawal)["execution_result"].(map[string]any); r["result"].(map[string]any)["type"] != "Any" {
		t.Fatalf("N3 void result: %v", r)
	}
}

// A reassembled multi-part N3 result keeps its chunk count; a payload
// without the expected shape is unknown, never guessed; an executable
// message without execution has no result.
func TestExecutionResultShapes(t *testing.T) {
	f := newFixture(t)
	w := types.DirectionWithdrawal
	chunked := f.sent(w, 1, "execute", 1)
	f.executed(chunked, `{"result":{"type":"ByteString","value":"AAE="},"chunks":[{"index":0,"position":"0:0","bytes":"28"},{"index":1,"position":"0:1","bytes":"020001"}]}`)
	broken := f.sent(w, 2, "execute", 1)
	f.executed(broken, `{"unexpected":true}`)
	// An N3 payload carrying a Neo X-style flag but no typed result: no
	// result, and no success flag is taken from it.
	flagged := f.sent(w, 4, "execute", 1)
	f.executed(flagged, `{"success":true}`)
	f.sent(w, 3, "execute", 1)
	if r := f.messageOf(1, w)["execution_result"].(map[string]any); r["chunks"] != float64(2) || r["result"].(map[string]any)["value"] != "AAE=" {
		t.Fatalf("chunked: %v", r)
	}
	op := f.getQuery("/operations/2?bridge_type=message&direction=withdrawal", http.StatusOK)[0]
	if op["message"].(map[string]any)["execution_result"] != nil || !slices.Contains(unknown(op), "message.execution_result") || op["executionStatus"] != "executed" {
		t.Fatalf("malformed payload: %v", op)
	}
	op = f.getQuery("/operations/4?bridge_type=message&direction=withdrawal", http.StatusOK)[0]
	if op["message"].(map[string]any)["execution_result"] != nil || !slices.Contains(unknown(op), "message.execution_result") {
		t.Fatalf("N3 success flag accepted: %v", op)
	}
	if m := f.messageOf(3, w); m["execution_result"] != nil || m["result_messages"] == nil {
		t.Fatalf("not executed: %v", m)
	}
}

// The exact lookup reads one identity; a partial identity is rejected; the
// nonce-only lookup is unchanged.
func TestOperationLookupByIdentity(t *testing.T) {
	f := newFixture(t)
	f.sent(types.DirectionDeposit, 5, "execute", 1)
	f.sent(types.DirectionWithdrawal, 5, "return", 3)
	f.op(types.BridgeTypeToken, types.DirectionDeposit, 5, "aa", "bb", types.StatusPending)
	f.op(types.BridgeTypeToken, types.DirectionDeposit, 5, "aa", "cc", types.StatusPending)
	if ops := f.getQuery("/operations/5?bridge_type=message&direction=withdrawal", http.StatusOK); len(ops) != 1 || ops[0]["direction"] != "withdrawal" || ops[0]["bridge_type"] != "message" {
		t.Fatalf("exact: %v", ops)
	}
	if ops := f.getQuery("/operations/5?bridge_type=token&direction=deposit", http.StatusOK); len(ops) != 2 {
		t.Fatalf("token pairs: %v", ops)
	}
	f.getQuery("/operations/5?bridge_type=message", http.StatusBadRequest)
	f.getQuery("/operations/5?direction=deposit", http.StatusBadRequest)
	f.getQuery("/operations/5?bridge_type=nft&direction=deposit", http.StatusBadRequest)
	f.getQuery("/operations/5?bridge_type=native&direction=deposit", http.StatusNotFound)
	if ops := f.get(5); len(ops) != 4 {
		t.Fatalf("nonce only: %v", ops)
	}
}

// A message whose type is not indexed, with no execution evidence, still
// shows the result messages that name it: only an executed message's stored
// result can be sent back. Without any, nothing is claimed.
func TestResultMessagesOfUntypedMessage(t *testing.T) {
	f := newFixture(t)
	f.op(types.BridgeTypeMessage, types.DirectionDeposit, 3, "", "", types.StatusPending) // no MessageSend indexed
	f.op(types.BridgeTypeMessage, types.DirectionDeposit, 4, "", "", types.StatusPending)
	f.sent(types.DirectionWithdrawal, 9, "return", 3)
	m := f.messageOf(3, types.DirectionDeposit)
	if m["type"] != nil || m["result_messages"].(map[string]any)["lookup"] != "incomplete" || !slices.Equal(items(t, m), []string{"withdrawal:9:true:<nil>"}) {
		t.Fatalf("untyped with results: %v", m)
	}
	if m := f.messageOf(4, types.DirectionDeposit); m["result_messages"] != nil {
		t.Fatalf("untyped without results: %v", m)
	}
}

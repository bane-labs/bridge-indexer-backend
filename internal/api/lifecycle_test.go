package api

// Synthetic test data: the operations and lifecycle observations below are
// constructed for the projection rules. Recorded mainnet evidence is served
// through this API in internal/indexer/lifecycle_api_test.go.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

type fixture struct {
	t       *testing.T
	e       *echo.Echo
	h       *Handler
	store   *datastore.Store
	opStore *datastore.OperationStore
}

func newFixture(t *testing.T) *fixture {
	e, h, opStore := setup(t)
	return &fixture{t: t, e: e, h: h, store: h.store, opStore: opStore}
}

func strp(s string) *string { return &s }

func (f *fixture) op(bt types.BridgeType, dir types.Direction, nonce uint64, src, dst string, status types.OperationStatus) *types.BridgeOperation {
	f.t.Helper()
	srcChain, dstChain := "neo_n3", "neo_x"
	if dir == types.DirectionWithdrawal {
		srcChain, dstChain = "neo_x", "neo_n3"
	}
	op := &types.BridgeOperation{BridgeType: bt, Direction: dir, Nonce: nonce, SourceChain: srcChain, DestinationChain: dstChain,
		SourceBlockHeight: 10, SourceTxHash: fmt.Sprintf("src-%s-%d", bt, nonce), FromAddress: "from", ToAddress: "to",
		Timestamp: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), Status: status}
	if bt == types.BridgeTypeToken {
		op.TokenContract, op.DestTokenContract = strp(src), strp(dst)
	}
	if err := f.opStore.SaveOperation(op); err != nil {
		f.t.Fatal(err)
	}
	return op
}

func evidence(chain, tx string, height uint64, payload string) datastore.LifecycleEvidence {
	e := datastore.LifecycleEvidence{Kind: "event", Chain: chain, Contract: "bridge", BlockHeight: height, BlockHash: fmt.Sprintf("block-%d", height),
		TxHash: tx, ObservedAt: time.Date(2026, 11, 2, 0, 0, int(height), 0, time.UTC), Position: "1"}
	if payload != "" {
		e.Payload = json.RawMessage(payload)
	}
	return e
}

func (f *fixture) observe(obs ...datastore.LifecycleObservation) {
	f.t.Helper()
	if err := f.opStore.ApplyLifecycleObservations(obs); err != nil {
		f.t.Fatal(err)
	}
}

// handOff records a complete, handed-off recovery of chain [0, through].
func (f *fixture) handOff(chain string, through uint64) {
	f.t.Helper()
	paths := datastore.BaseRecoveryPaths(chain)
	if chain == "neo_x" {
		paths = append(paths, "transactions", "claims")
	}
	if err := f.opStore.BeginRecovery(datastore.RecoveryManifest{Chain: chain, WatchedContracts: []string{"bridge"}, ImplementationRanges: []string{"test"},
		RequiredPaths: paths, StartHeight: 0, TargetHeight: through, TargetHash: "target", NextHeight: 0}); err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.opStore.CommitRecoveryRange(datastore.RecoveryRange{Chain: chain, From: 0, To: through, ToHash: "target", VerifiedPaths: paths}, datastore.RecoveryBatch{}); err != nil {
		f.t.Fatal(err)
	}
	if err := f.store.SaveIndexerState(&types.IndexerState{Chain: chain, LastBlockHeight: through}); err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.opStore.MarkRecoveryHandoff(chain, 0); err != nil {
		f.t.Fatal(err)
	}
}

// get returns the raw JSON objects of /operations/{nonce}.
func (f *fixture) get(nonce uint64) []map[string]any {
	f.t.Helper()
	req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/operations/%d", nonce), nil)
	rec := httptest.NewRecorder()
	f.e.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		f.t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var out []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		f.t.Fatal(err)
	}
	return out
}

func find(t *testing.T, ops []map[string]any, bt types.BridgeType, dir types.Direction, dst string) map[string]any {
	t.Helper()
	for _, op := range ops {
		if op["bridge_type"] == string(bt) && op["direction"] == string(dir) && (dst == "" || op["dest_token_contract"] == dst) {
			return op
		}
	}
	t.Fatalf("operation %s %s %s not returned", bt, dir, dst)
	return nil
}

func absent(t *testing.T, op map[string]any, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if _, ok := op[k]; ok {
			t.Fatalf("%s present (%v), want absent (unknown)", k, op[k])
		}
	}
}

func isNull(t *testing.T, op map[string]any, keys ...string) {
	t.Helper()
	for _, k := range keys {
		v, ok := op[k]
		if !ok || v != nil {
			t.Fatalf("%s = %v (present %t), want null", k, v, ok)
		}
	}
}

func unknown(op map[string]any) []string {
	var out []string
	for _, v := range op["lifecycle"].(map[string]any)["unknown"].([]any) {
		out = append(out, v.(string))
	}
	return out
}

// An existing client decoding the legacy fields sees exactly the legacy
// record; legacy completion never becomes settlement or execution.
func TestProjectionKeepsLegacyRecordsAndNeverInfersFromThem(t *testing.T) {
	f := newFixture(t)
	op := f.op(types.BridgeTypeNative, types.DirectionDeposit, 7, "", "", types.StatusCompleted)
	destTx, destBlock := "legacy-dest", uint64(99)
	done := time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC)
	op.DestTxHash, op.DestBlockHeight, op.CompletionTimestamp = &destTx, &destBlock, &done
	if err := f.opStore.SaveOperation(op); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/operations?status=completed", nil)
	rec := httptest.NewRecorder()
	f.e.ServeHTTP(rec, req)
	var legacy struct {
		Operations []types.BridgeOperation `json:"operations"`
		Total      int                     `json:"total"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &legacy); err != nil || legacy.Total != 1 || len(legacy.Operations) != 1 {
		t.Fatalf("legacy decode: %v %s", err, rec.Body)
	}
	got, _ := json.Marshal(legacy.Operations[0])
	want, _ := json.Marshal(op)
	if string(got) != string(want) {
		t.Fatalf("legacy fields changed:\n%s\n%s", got, want)
	}
	raw := f.get(7)[0]
	for k, v := range map[string]any{"status": "completed", "dest_tx_hash": "legacy-dest", "dest_block_height": float64(99)} {
		if raw[k] != v {
			t.Fatalf("legacy %s = %v", k, raw[k])
		}
	}
	absent(t, raw, "settlementStatus", "settledAt", "settlement_tx_hash", "executionStatus", "execution_tx_hash", "message")
	if u := unknown(raw); !slices.Equal(u, []string{"settlementStatus", "executionStatus"}) {
		t.Fatalf("unknown %v", u)
	}
}

// Arrival and outcome are separate: an immediate distribution can share the
// relay transaction, and a later claim keeps the relay transaction and time.
func TestProjectionSeparatesRelayFromDistributionAndClaim(t *testing.T) {
	f := newFixture(t)
	f.op(types.BridgeTypeNative, types.DirectionDeposit, 1, "", "", types.StatusCompleted)
	f.op(types.BridgeTypeToken, types.DirectionWithdrawal, 1, "aa", "bb", types.StatusCompleted)
	native := datastore.OperationIdentity{BridgeType: types.BridgeTypeNative, Direction: types.DirectionDeposit, Nonce: 1}
	token := datastore.OperationIdentity{BridgeType: types.BridgeTypeToken, Direction: types.DirectionWithdrawal, Nonce: 1, SourceToken: "aa", DestinationToken: "bb"}
	f.observe(
		datastore.LifecycleObservation{Identity: native, Fact: datastore.FactSettlement, Evidence: evidence("neo_x", "relay-x", 20, `{"root":"r"}`)},
		datastore.LifecycleObservation{Identity: native, Fact: datastore.FactDistribution, Evidence: evidence("neo_x", "relay-x", 20, "")},
		datastore.LifecycleObservation{Identity: token, Fact: datastore.FactSettlement, Evidence: evidence("neo_n3", "relay-n3", 30, `{"root":"r"}`)},
		datastore.LifecycleObservation{Identity: token, Fact: datastore.FactClaimable, Evidence: evidence("neo_n3", "relay-n3", 30, `{"recipient":"x","amount":"5"}`)},
		datastore.LifecycleObservation{Identity: token, Fact: datastore.FactClaim, Evidence: evidence("neo_n3", "claim-n3", 45, "")},
	)
	ops := f.get(1)
	d := find(t, ops, types.BridgeTypeNative, types.DirectionDeposit, "")
	if d["settlementStatus"] != "settled" || d["settlement_tx_hash"] != "relay-x" || d["executionStatus"] != "executed" || d["execution_tx_hash"] != "relay-x" {
		t.Fatalf("immediate distribution: %v", d)
	}
	w := find(t, ops, types.BridgeTypeToken, types.DirectionWithdrawal, "bb")
	if w["settlement_tx_hash"] != "relay-n3" || w["execution_tx_hash"] != "claim-n3" || w["settledAt"] != "2026-11-02T00:00:30Z" {
		t.Fatalf("later claim replaced relay: %v", w)
	}
	lc := w["lifecycle"].(map[string]any)
	if lc["claimable"] == nil || lc["claim"].(map[string]any)["block_height"] != float64(45) {
		t.Fatalf("claim evidence: %v", lc)
	}
}

// Awaiting a claim is reported as settled with unknown execution until
// coverage proves that no claim happened since the claimable.
func TestProjectionAwaitingClaimNeedsClaimCoverage(t *testing.T) {
	f := newFixture(t)
	f.op(types.BridgeTypeToken, types.DirectionWithdrawal, 2, "aa", "bb", types.StatusPending) // N3 destination
	f.op(types.BridgeTypeToken, types.DirectionDeposit, 2, "cc", "dd", types.StatusPending)    // Neo X destination
	n3ID := datastore.OperationIdentity{BridgeType: types.BridgeTypeToken, Direction: types.DirectionWithdrawal, Nonce: 2, SourceToken: "aa", DestinationToken: "bb"}
	xID := datastore.OperationIdentity{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, Nonce: 2, SourceToken: "cc", DestinationToken: "dd"}
	f.observe(
		datastore.LifecycleObservation{Identity: n3ID, Fact: datastore.FactSettlement, Evidence: evidence("neo_n3", "relay-n3", 30, `{"root":"r"}`)},
		datastore.LifecycleObservation{Identity: n3ID, Fact: datastore.FactClaimable, Evidence: evidence("neo_n3", "relay-n3", 30, "")},
		datastore.LifecycleObservation{Identity: xID, Fact: datastore.FactSettlement, Evidence: evidence("neo_x", "relay-x", 40, `{"root":"r"}`)},
		datastore.LifecycleObservation{Identity: xID, Fact: datastore.FactClaimable, Evidence: evidence("neo_x", "relay-x", 40, "")},
	)
	for _, op := range f.get(2) {
		if op["settlementStatus"] != "settled" {
			t.Fatalf("settlement: %v", op)
		}
		absent(t, op, "executionStatus", "execution_tx_hash")
	}

	// Coverage proven on both chains, but a Neo X claim gap since the
	// claimable and an unresolved N3 claim of the same pair keep it unknown.
	f.handOff("neo_n3", 100)
	f.handOff("neo_x", 100)
	if err := f.store.SaveNeoXLifecycleCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 120}, nil, nil, nil,
		datastore.NeoXClaimTraceGap{FromHeight: 110, ToHeight: 112, Reason: "trace_unsupported"}); err != nil {
		t.Fatal(err)
	}
	claimEvidence := evidence("neo_n3", "claim-n3", 60, "")
	claimEvidence.Kind, claimEvidence.Position = "notification", "0:1"
	if err := f.store.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 100}, nil, nil, nil,
		datastore.UnresolvedN3TokenClaim{Nonce: 2, DestinationToken: "bb", Evidence: claimEvidence, Reason: "missing_claimable_pair"}); err != nil {
		t.Fatal(err)
	}
	for _, op := range f.get(2) {
		absent(t, op, "executionStatus")
		if !slices.Contains(unknown(op), "executionStatus") {
			t.Fatalf("unknown not listed: %v", op)
		}
	}

	// Without those, the absence of a claim is proven: not executed.
	f2 := newFixture(t)
	f2.op(types.BridgeTypeToken, types.DirectionDeposit, 2, "cc", "dd", types.StatusPending)
	f2.observe(
		datastore.LifecycleObservation{Identity: xID, Fact: datastore.FactSettlement, Evidence: evidence("neo_x", "relay-x", 40, `{"root":"r"}`)},
		datastore.LifecycleObservation{Identity: xID, Fact: datastore.FactClaimable, Evidence: evidence("neo_x", "relay-x", 40, "")},
	)
	f2.handOff("neo_x", 100)
	op := f2.get(2)[0]
	if op["executionStatus"] != "not_executed" {
		t.Fatalf("proven unclaimed: %v", op)
	}
	isNull(t, op, "execution_tx_hash")
}

// Executable messages execute; store and result messages have no execution
// (null), which differs from unknown (absent). A failed target result is
// still a committed execution.
func TestProjectionMessageTypesAndExecution(t *testing.T) {
	f := newFixture(t)
	for nonce, typ := range map[uint64]string{1: "execute", 2: "execute", 3: "store", 4: "return"} {
		f.op(types.BridgeTypeMessage, types.DirectionDeposit, nonce, "", "", types.StatusPending)
		id := datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: nonce}
		f.observe(
			datastore.LifecycleObservation{Identity: id, Fact: datastore.FactMessageType, Evidence: evidence("neo_n3", fmt.Sprintf("send-%d", nonce), 5, `{"metadata":"00"}`), MessageType: typ},
			datastore.LifecycleObservation{Identity: id, Fact: datastore.FactSettlement, Evidence: evidence("neo_x", fmt.Sprintf("relay-%d", nonce), 20, `{"root":"r"}`)},
		)
	}
	f.observe(datastore.LifecycleObservation{Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 2},
		Fact: datastore.FactExecution, Evidence: evidence("neo_x", "exec-2", 25, `{"success":false,"return_data":"0x00"}`)})
	f.op(types.BridgeTypeMessage, types.DirectionDeposit, 5, "", "", types.StatusCompleted) // no evidence

	awaiting := f.get(1)[0]
	if awaiting["settlementStatus"] != "settled" || awaiting["message"].(map[string]any)["type"] != "execute" {
		t.Fatalf("executable: %v", awaiting)
	}
	absent(t, awaiting, "executionStatus")
	failed := f.get(2)[0]
	if failed["executionStatus"] != "executed" || failed["execution_tx_hash"] != "exec-2" {
		t.Fatalf("failed target result: %v", failed)
	}
	if res := failed["lifecycle"].(map[string]any)["execution"].(map[string]any)["payload"].(map[string]any); res["success"] != false {
		t.Fatalf("result payload: %v", res)
	}
	for _, n := range []uint64{3, 4} {
		op := f.get(n)[0]
		isNull(t, op, "executionStatus", "execution_tx_hash")
		if slices.Contains(unknown(op), "executionStatus") {
			t.Fatalf("not applicable reported unknown: %v", op)
		}
	}
	// Execution evidence alone (no MessageSend or Store metadata indexed)
	// still establishes execution; the type stays unknown.
	f.op(types.BridgeTypeMessage, types.DirectionDeposit, 6, "", "", types.StatusPending)
	f.observe(datastore.LifecycleObservation{Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 6},
		Fact: datastore.FactExecution, Evidence: evidence("neo_x", "exec-6", 26, `{"success":true,"return_data":"0x"}`)})
	if op := f.get(6)[0]; op["executionStatus"] != "executed" || op["execution_tx_hash"] != "exec-6" || op["message"].(map[string]any)["type"] != nil ||
		!slices.Equal(unknown(op), []string{"settlementStatus", "message.raw_hex", "message.type", "executionDeadline"}) || op["executionAvailability"] != "executed" {
		t.Fatalf("execution without type evidence: %v", op)
	}
	none := f.get(5)[0]
	absent(t, none, "executionStatus", "settlementStatus")
	if msg := none["message"].(map[string]any); msg["type"] != nil {
		t.Fatalf("message type guessed: %v", msg)
	}
	if u := unknown(none); !slices.Contains(u, "message.type") {
		t.Fatalf("unknown %v", u)
	}
	// After coverage is proven the executable message without execution is
	// not executed; the store message stays not applicable.
	f.handOff("neo_x", 100)
	if op := f.get(1)[0]; op["executionStatus"] != "not_executed" {
		t.Fatalf("proven not executed: %v", op)
	}
	isNull(t, f.get(3)[0], "executionStatus")
}

// Synthetic destination bookkeeping (a store-only Neo X message completed
// at its source, with a synthetic directional destination) is not arrival.
func TestProjectionIgnoresSyntheticDestination(t *testing.T) {
	f := newFixture(t)
	op := f.op(types.BridgeTypeMessage, types.DirectionWithdrawal, 9, "", "", types.StatusCompleted)
	done := op.Timestamp
	op.CompletionTimestamp = &done
	op.AMBMessageType = strp(types.AMBMessageTypeStoreOnly)
	if err := f.opStore.SaveOperation(op); err != nil {
		t.Fatal(err)
	}
	bs := datastore.NewBridgeStateStore(f.store)
	if err := bs.SaveBridgeState(&types.DirectionalBridgeState{InstanceID: datastore.BuildInstanceID("message", "neo_x", "neo_n3", nil, nil), BridgeType: types.BridgeTypeMessage,
		SrcChain: "neo_x", DstChain: "neo_n3", DestState: &types.ChainState{Synthetic: true, Nonce: 9}}); err != nil {
		t.Fatal(err)
	}
	got := f.get(9)[0]
	absent(t, got, "settlementStatus", "settledAt", "settlement_tx_hash", "executionStatus")
	if got["status"] != "completed" || got["amb_message_type"] != "store_only" {
		t.Fatalf("legacy fields: %v", got)
	}
}

// Before recovery, during it, and after an incomplete handoff attempt,
// nothing negative is published; after a proven handoff an operation without
// arrival evidence is not settled and not executed.
func TestProjectionNegativesFollowCoverage(t *testing.T) {
	f := newFixture(t)
	f.op(types.BridgeTypeNative, types.DirectionWithdrawal, 4, "", "", types.StatusPending)
	before := f.get(4)[0]
	absent(t, before, "settlementStatus", "executionStatus")
	cov := before["lifecycle"].(map[string]any)["coverage"].(map[string]any)
	if cov["proven"] != false || cov["reason"] == "" {
		t.Fatalf("coverage: %v", cov)
	}
	// Recovery under way (manifest, not complete).
	if err := f.opStore.BeginRecovery(datastore.RecoveryManifest{Chain: "neo_n3", WatchedContracts: []string{"bridge"}, ImplementationRanges: []string{"test"},
		RequiredPaths: datastore.BaseRecoveryPaths("neo_n3"), StartHeight: 0, TargetHeight: 50, TargetHash: "t", NextHeight: 0}); err != nil {
		t.Fatal(err)
	}
	absent(t, f.get(4)[0], "settlementStatus", "executionStatus")

	g := newFixture(t)
	g.op(types.BridgeTypeNative, types.DirectionWithdrawal, 4, "", "", types.StatusPending)
	g.handOff("neo_n3", 100)
	after := g.get(4)[0]
	if after["settlementStatus"] != "not_settled" || after["executionStatus"] != "not_executed" {
		t.Fatalf("proven absence: %v", after)
	}
	isNull(t, after, "settledAt", "settlement_tx_hash", "execution_tx_hash")
	if u := unknown(after); len(u) != 0 {
		t.Fatalf("unknown %v", u)
	}
	// A token record without its pair has no lifecycle identity: its evidence
	// may exist under the real pair, so coverage proves nothing for it.
	pairless := &types.BridgeOperation{BridgeType: types.BridgeTypeToken, Direction: types.DirectionWithdrawal, Nonce: 4, SourceChain: "neo_x", DestinationChain: "neo_n3",
		SourceTxHash: "src-pairless", Timestamp: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), Status: types.StatusPending}
	if err := g.opStore.SaveOperation(pairless); err != nil {
		t.Fatal(err)
	}
	p := find(t, g.get(4), types.BridgeTypeToken, types.DirectionWithdrawal, "")
	absent(t, p, "settlementStatus", "executionStatus")
	if c := p["lifecycle"].(map[string]any)["coverage"].(map[string]any); c["proven"] != false {
		t.Fatalf("pair-less coverage: %v", c)
	}
	// Coverage on the other chain does not prove a Neo X destination.
	g.op(types.BridgeTypeNative, types.DirectionDeposit, 4, "", "", types.StatusPending)
	absent(t, find(t, g.get(4), types.BridgeTypeNative, types.DirectionDeposit, ""), "settlementStatus")
}

// Each operation reads only its own direction and token pair.
func TestProjectionDirectionAndTokenPairIsolation(t *testing.T) {
	f := newFixture(t)
	f.op(types.BridgeTypeToken, types.DirectionDeposit, 3, "aa", "a1", types.StatusPending)
	f.op(types.BridgeTypeToken, types.DirectionDeposit, 3, "bb", "b1", types.StatusPending)
	f.op(types.BridgeTypeNative, types.DirectionWithdrawal, 3, "", "", types.StatusPending)
	f.observe(datastore.LifecycleObservation{Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, Nonce: 3, SourceToken: "aa", DestinationToken: "a1"},
		Fact: datastore.FactSettlement, Evidence: evidence("neo_x", "relay-a", 20, `{"root":"r"}`)})
	ops := f.get(3)
	if a := find(t, ops, types.BridgeTypeToken, types.DirectionDeposit, "a1"); a["settlement_tx_hash"] != "relay-a" {
		t.Fatalf("pair a: %v", a)
	}
	absent(t, find(t, ops, types.BridgeTypeToken, types.DirectionDeposit, "b1"), "settlementStatus")
	absent(t, find(t, ops, types.BridgeTypeNative, types.DirectionWithdrawal, ""), "settlementStatus")
}

// N3 StdLib-serialized metadata (synthetic items) decodes to type,
// timestamp, LE script hash and storeResult / related nonce.
func TestN3MetadataDecoding(t *testing.T) {
	sender := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	ser := func(items ...stackitem.Item) []byte {
		b, err := stackitem.Serialize(stackitem.NewArray(items))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	typ, m := decodeN3Metadata(ser(stackitem.Make(0), stackitem.Make(1_700_000_000), stackitem.NewByteArray(sender), stackitem.NewBool(true)))
	if typ != "execute" || *m.Timestamp != 1_700_000_000 || m.Sender != "14131211100f0e0d0c0b0a090807060504030201" || !*m.StoreResult {
		t.Fatalf("executable %s %+v", typ, m)
	}
	if typ, m := decodeN3Metadata(ser(stackitem.Make(1), stackitem.Make(5), stackitem.NewByteArray(sender))); typ != "store" || m.StoreResult != nil || m.RelatedMessageNonce != nil {
		t.Fatalf("store %s %+v", typ, m)
	}
	if typ, m := decodeN3Metadata(ser(stackitem.Make(2), stackitem.Make(5), stackitem.NewByteArray(sender), stackitem.Make(42))); typ != "return" || *m.RelatedMessageNonce != "42" {
		t.Fatalf("result %s %+v", typ, m)
	}
	if typ, m := decodeN3Metadata(ser(stackitem.Make(3), stackitem.Make(5), stackitem.NewByteArray(sender))); typ != "" || m != nil {
		t.Fatal("invalid type accepted")
	}
}

// Neo X ABI metadata (synthetic bytes) decodes to type, timestamp, sender
// and storeResult.
func TestEVMMetadataDecoding(t *testing.T) {
	word := func(v uint64) []byte {
		b := make([]byte, 32)
		for i := 0; i < 8; i++ {
			b[31-i] = byte(v >> (8 * i))
		}
		return b
	}
	sender := make([]byte, 32)
	copy(sender[12:], []byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd})
	md := append(append(append(word(0), word(1_700_000_000)...), sender...), word(1)...)
	typ, m := decodeEVMMetadata(md)
	if typ != "execute" || m == nil || *m.Timestamp != 1_700_000_000 || m.Sender != "0xaabbccddeeff00112233445566778899aabbccdd" || m.StoreResult == nil || !*m.StoreResult {
		t.Fatalf("decoded %s %+v", typ, m)
	}
	result := append(append(append(word(2), word(5)...), sender...), word(42)...)
	if typ, m := decodeEVMMetadata(result); typ != "return" || *m.RelatedMessageNonce != "42" {
		t.Fatalf("result %s %+v", typ, m)
	}
	if typ, m := decodeEVMMetadata(append(word(9), make([]byte, 64)...)); typ != "" || m != nil {
		t.Fatal("invalid type accepted")
	}
}

// Raw message bytes are their own field: "0x" for an observed empty message,
// absent (and listed unknown) when not indexed, never taken from metadata or
// an execution result. Synthetic evidence.
func TestProjectionRawMessage(t *testing.T) {
	f := newFixture(t)
	send := func(dir types.Direction, nonce uint64, chain, message string) {
		f.op(types.BridgeTypeMessage, dir, nonce, "", "", types.StatusPending)
		id := datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: dir, Nonce: nonce}
		e := evidence(chain, fmt.Sprintf("send-%s-%d", dir, nonce), 5, `{"metadata":"0x00"}`)
		obs := []datastore.LifecycleObservation{{Identity: id, Fact: datastore.FactMessageType, Evidence: e, MessageType: "execute"}}
		if message != "" {
			e.Payload = json.RawMessage(fmt.Sprintf(`{"message":%q}`, message))
			obs = append(obs, datastore.LifecycleObservation{Identity: id, Fact: datastore.FactMessagePayload, Evidence: e})
		}
		f.observe(obs...)
	}
	send(types.DirectionDeposit, 1, "neo_n3", "0xcafe")
	send(types.DirectionWithdrawal, 1, "neo_x", "0x")
	send(types.DirectionDeposit, 2, "neo_n3", "") // type known, payload never observed
	f.observe(datastore.LifecycleObservation{Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 1},
		Fact: datastore.FactExecution, Evidence: evidence("neo_x", "exec-1", 9, `{"success":true,"return_data":"0xbeef"}`)})

	ops := f.get(1)
	dep := find(t, ops, types.BridgeTypeMessage, types.DirectionDeposit, "")["message"].(map[string]any)
	if dep["raw_hex"] != "0xcafe" || dep["metadata_hex"] != "0x00" {
		t.Fatalf("deposit message: %v", dep)
	}
	if ev := dep["raw_evidence"].(map[string]any); ev["tx_hash"] != "send-deposit-1" || ev["chain"] != "neo_n3" || ev["payload"] != nil {
		t.Fatalf("raw evidence: %v", ev)
	}
	w := find(t, ops, types.BridgeTypeMessage, types.DirectionWithdrawal, "")
	if w["message"].(map[string]any)["raw_hex"] != "0x" || slices.Contains(unknown(w), "message.raw_hex") {
		t.Fatalf("observed empty message: %v", w)
	}
	missing := f.get(2)[0]
	if _, ok := missing["message"].(map[string]any)["raw_hex"]; ok || !slices.Contains(unknown(missing), "message.raw_hex") {
		t.Fatalf("unknown message: %v", missing)
	}
	// Assets have no message object at all.
	f.op(types.BridgeTypeNative, types.DirectionDeposit, 3, "", "", types.StatusPending)
	if a := f.get(3)[0]; a["message"] != nil || slices.Contains(unknown(a), "message.raw_hex") {
		t.Fatalf("asset: %v", a)
	}
}

// Synthetic ABI metadata. The timestamp unit follows the origin chain, not
// the encoding: an N3-origin message (deposit) relayed into a Neo X Store
// keeps N3 milliseconds (1765362901113 was observed on mainnet Neo X Store
// nonce 1) and is published in seconds; a Neo X-origin value is already
// seconds. A message without metadata has no timestamp, never block time.
func TestProjectionMetadataTimestampUnits(t *testing.T) {
	word := func(v uint64) string { return fmt.Sprintf("%064x", v) }
	abiMeta := func(ts uint64) string { return "0x" + word(0) + word(ts) + word(0) + word(1) }
	f := newFixture(t)
	for nonce, dir := range map[uint64]types.Direction{1: types.DirectionDeposit, 2: types.DirectionWithdrawal} {
		f.op(types.BridgeTypeMessage, dir, nonce, "", "", types.StatusPending)
	}
	f.op(types.BridgeTypeMessage, types.DirectionDeposit, 3, "", "", types.StatusPending)
	f.observe(
		datastore.LifecycleObservation{Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 1},
			Fact: datastore.FactSettlement, Evidence: evidence("neo_x", "store-1", 20, fmt.Sprintf(`{"metadata":%q}`, abiMeta(1765362901113)))},
		datastore.LifecycleObservation{Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionWithdrawal, Nonce: 2},
			Fact: datastore.FactMessageType, Evidence: evidence("neo_x", "send-2", 21, fmt.Sprintf(`{"metadata":%q}`, abiMeta(1765362088))), MessageType: "execute"},
		datastore.LifecycleObservation{Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 3},
			Fact: datastore.FactSettlement, Evidence: evidence("neo_x", "root-3", 22, `{"root":"r"}`)},
	)
	at := func(op map[string]any) string {
		v := op["message"].(map[string]any)["metadata"].(map[string]any)["timestamp"].(float64)
		return time.Unix(int64(v), 0).UTC().Format(time.RFC3339)
	}
	if got := at(f.get(1)[0]); got != "2025-12-10T10:35:01Z" {
		t.Fatalf("N3-origin Store metadata: %s", got)
	}
	if got := at(f.get(2)[0]); got != "2025-12-10T10:21:28Z" {
		t.Fatalf("Neo X-origin metadata: %s", got)
	}
	if msg := f.get(3)[0]["message"].(map[string]any); msg["metadata"] != nil {
		t.Fatalf("timestamp without metadata: %v", msg)
	}
}

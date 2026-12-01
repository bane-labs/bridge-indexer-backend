package datastore

// Repair of records written by versions before #54. Synthetic records, laid
// out as those versions stored them.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// olderVersionMessage stores a Neo X to N3 message as a version before #54
// did: store-only and result completed at send, with the send time as
// completion and no destination transaction.
func olderVersionMessage(t *testing.T, s *Store, nonce uint64, amb string) *types.BridgeOperation {
	t.Helper()
	op := neoxMessage(nonce, amb)
	if amb != types.AMBMessageTypeExecutable {
		op.Status = types.StatusCompleted
		sent := op.Timestamp
		op.CompletionTimestamp = &sent
	}
	if err := s.Set(operationKeyForOp(op), op); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(statusIndexKeyForOp(op.Status, op), []byte{}); err != nil {
		t.Fatal(err)
	}
	return op
}

func snapshot(t *testing.T, s *Store, prefixes ...string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for _, p := range prefixes {
		if err := s.ScanPrefix(p, func(k string, v []byte) error { out[k] = append([]byte(nil), v...); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func sameSnapshot(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if !bytes.Equal(v, b[k]) {
			return false
		}
	}
	return true
}

func TestRepairStoreResultArrival(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	w := types.DirectionWithdrawal
	olderVersionMessage(t, s, 2, types.AMBMessageTypeStoreOnly) // arrived
	olderVersionMessage(t, s, 3, types.AMBMessageTypeResult)    // never arrived
	olderVersionMessage(t, s, 5, types.AMBMessageTypeExecutable)
	latest := olderVersionMessage(t, s, 6, types.AMBMessageTypeStoreOnly) // arrived; its send raised the destination
	// Result 3's relation to the executable it answers (deposit 9).
	src3 := lifecycleEvidence("neo_x", "0xsend3", 103)
	src3.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, evmResultMetadata(9)))
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{{msgID(w, 3), FactMessageType, src3, "return"}, n3Arrival(t, 2, 1, 0), n3Arrival(t, 6, 1, 0), n3Arrival(t, 5, 0, 0)}); err != nil {
		t.Fatal(err)
	}
	// The older version's unmarked synthetic destination: message 6's own send.
	bs := NewBridgeStateStore(s)
	src := BuildSourceChainState(latest)
	dst := BuildDestChainState(6, latest.SourceBlockHeight, latest.SourceTxHash, latest.Timestamp, latest.Root)
	if err := bs.SaveBridgeState(&types.DirectionalBridgeState{InstanceID: neoxMessageInstance, BridgeType: types.BridgeTypeMessage, SrcChain: "neo_x", DstChain: "neo_n3", SourceState: src, DestState: dst}); err != nil {
		t.Fatal(err)
	}
	evidence := snapshot(t, s, "lifecycle:", "msg_result:")
	before := snapshot(t, s, "op:", "idx:", "bridge_")

	// Dry run: the plan, nothing written.
	plan, err := os.RepairStoreResultArrival(false)
	if err != nil || plan == nil {
		t.Fatalf("plan: %+v %v", plan, err)
	}
	var got []string
	for _, m := range plan.Messages {
		got = append(got, fmt.Sprintf("%d:%s:%s->%s:%s", m.Nonce, m.Type, m.Before, m.After, m.Reason))
	}
	if !slices.Equal(got, []string{"2:store_only:completed->completed:arrived", "3:result:completed->pending:not_arrived", "6:store_only:completed->completed:arrived"}) {
		t.Fatalf("messages: %v", got)
	}
	if d := plan.Destination; d == nil || d.Reason != "verified_arrival" || d.After.Nonce != 6 || d.After.TxHash != "0xstore6" || d.After.Synthetic || d.Before.TxHash != "0xsend6" {
		t.Fatalf("destination: %+v", d)
	}
	if !sameSnapshot(before, snapshot(t, s, "op:", "idx:", "bridge_")) {
		t.Fatal("dry run wrote")
	}

	// Apply, then again: the second run finds nothing.
	if _, err := os.RepairStoreResultArrival(true); err != nil {
		t.Fatal(err)
	}
	if again, err := os.RepairStoreResultArrival(true); err != nil || again != nil {
		t.Fatalf("second run: %+v %v", again, err)
	}
	for _, n := range []uint64{2, 6} {
		if op := legacy(t, os, n); !completedAt(op, n) {
			t.Fatalf("%d: %+v", n, op)
		}
	}
	if op := legacy(t, os, 3); op.Status != types.StatusPending || op.CompletionTimestamp != nil || op.DestTxHash != nil {
		t.Fatalf("not arrived: %+v", op)
	}
	if op := legacy(t, os, 5); op.Status != types.StatusPending {
		t.Fatalf("executable touched: %+v", op)
	}
	pending, completed, mt := types.StatusPending, types.StatusCompleted, types.BridgeTypeMessage
	if n, _ := os.CountOperations(OperationFilter{BridgeType: &mt, Status: &pending}); n != 2 {
		t.Fatalf("pending index: %d", n)
	}
	if n, _ := os.CountOperations(OperationFilter{BridgeType: &mt, Status: &completed}); n != 2 {
		t.Fatalf("completed index: %d", n)
	}
	state, _ := bs.GetBridgeState(neoxMessageInstance)
	if d := state.DestState; d.Synthetic || d.Nonce != 6 || d.TxHash != "0xstore6" || d.Root == nil || *d.Root != "r6" {
		t.Fatalf("destination: %+v", d)
	}
	if !sameSnapshot(evidence, snapshot(t, s, "lifecycle:", "msg_result:")) {
		t.Fatal("lifecycle evidence or result index changed")
	}
	if got := resultNonces(t, os, msgID(types.DirectionDeposit, 9)); !slices.Equal(got, []string{"withdrawal:3:source"}) {
		t.Fatalf("result relation: %v", got)
	}
}

// Without any stored arrival, a synthetic destination is marked as such
// (never synced), once.
func TestRepairMarksUnsupportedDestination(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	op := olderVersionMessage(t, s, 4, types.AMBMessageTypeResult)
	if err := NewBridgeStateStore(s).SaveBridgeState(&types.DirectionalBridgeState{InstanceID: neoxMessageInstance, BridgeType: types.BridgeTypeMessage, SrcChain: "neo_x", DstChain: "neo_n3",
		SourceState: BuildSourceChainState(op), DestState: BuildDestChainState(4, op.SourceBlockHeight, op.SourceTxHash, op.Timestamp, op.Root)}); err != nil {
		t.Fatal(err)
	}
	r, err := os.RepairStoreResultArrival(true)
	if err != nil || r == nil || r.Destination == nil || r.Destination.Reason != "marked_synthetic" || !r.Destination.After.Synthetic || len(r.Messages) != 1 {
		t.Fatalf("%+v %v", r, err)
	}
	if again, err := os.RepairStoreResultArrival(true); err != nil || again != nil {
		t.Fatalf("second run: %+v %v", again, err)
	}
	if r, _ := NewOperationStore(newTestStore(t), nil).RepairStoreResultArrival(false); r != nil {
		t.Fatalf("empty store: %+v", r)
	}
}

// Records in other states: a pending or stuck message with stored arrival
// is completed from it; a completion with a real destination transaction
// but no stored arrival is left as it is; a flagged synthetic destination
// is replaced by the stored arrival; a verified destination below the
// highest stored arrival is raised to it.
func TestRepairOtherRecordStates(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	pendingOp := neoxMessage(2, types.AMBMessageTypeStoreOnly)
	stuckOp := neoxMessage(3, types.AMBMessageTypeResult)
	stuckOp.Status = types.StatusStuck
	realOp := neoxMessage(4, types.AMBMessageTypeStoreOnly)
	realOp.Status = types.StatusCompleted
	tx, h := "0xrealarrival", uint64(777)
	realOp.DestTxHash, realOp.DestBlockHeight, realOp.CompletionTimestamp = &tx, &h, &arrivalTime
	for _, op := range []*types.BridgeOperation{pendingOp, stuckOp, realOp} {
		if err := os.SaveOperation(op); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{n3Arrival(t, 2, 1, 0), n3Arrival(t, 3, 2, 8)}); err != nil {
		t.Fatal(err)
	}
	flagged := BuildDestChainState(9, 109, "0xsend9", arrivalTime, nil)
	flagged.Synthetic = true
	bs := NewBridgeStateStore(s)
	if err := bs.SaveBridgeState(&types.DirectionalBridgeState{InstanceID: neoxMessageInstance, BridgeType: types.BridgeTypeMessage, SrcChain: "neo_x", DstChain: "neo_n3", DestState: flagged}); err != nil {
		t.Fatal(err)
	}
	r, err := os.RepairStoreResultArrival(true)
	if err != nil || r == nil || len(r.Messages) != 2 || r.Destination == nil || r.Destination.Reason != "verified_arrival" || r.Destination.After.Nonce != 3 {
		t.Fatalf("%+v %v", r, err)
	}
	for _, n := range []uint64{2, 3} {
		if op := legacy(t, os, n); !completedAt(op, n) {
			t.Fatalf("%d: %+v", n, op)
		}
	}
	if op := legacy(t, os, 4); op.Status != types.StatusCompleted || *op.DestTxHash != "0xrealarrival" {
		t.Fatalf("real completion changed: %+v", op)
	}
	stuck := types.StatusStuck
	mt := types.BridgeTypeMessage
	if n, _ := os.CountOperations(OperationFilter{BridgeType: &mt, Status: &stuck}); n != 0 {
		t.Fatalf("stuck index: %d", n)
	}

	// A verified destination left behind the highest stored arrival.
	behind := BuildDestChainState(1, 901, "0xstore1", arrivalTime, nil)
	if err := bs.SaveBridgeState(&types.DirectionalBridgeState{InstanceID: neoxMessageInstance, BridgeType: types.BridgeTypeMessage, SrcChain: "neo_x", DstChain: "neo_n3", DestState: behind}); err != nil {
		t.Fatal(err)
	}
	r, err = os.RepairStoreResultArrival(true)
	if err != nil || r == nil || len(r.Messages) != 0 || r.Destination.Reason != "behind_arrival" || r.Destination.After.Nonce != 3 || r.Destination.After.TxHash != "0xstore3" {
		t.Fatalf("behind: %+v %v", r, err)
	}
	if again, _ := os.RepairStoreResultArrival(true); again != nil {
		t.Fatalf("second run: %+v", again)
	}
}

package datastore

// Records laid out as the #61 race left them: a stored source operation in
// pending or stuck, and the deferred completion written after it. Synthetic.

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

func orphan(t *testing.T, s *Store, op *types.BridgeOperation, src, dst *string) {
	t.Helper()
	if err := s.Set(operationKeyForOp(op), op); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(statusIndexKeyForOp(op.Status, op), []byte{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(deferredCompletionKey(op.BridgeType, op.Direction, op.Nonce, src, dst),
		deferredCompletion{DestBlock: 700 + op.Nonce, DestTxHash: fmt.Sprintf("0xneoxdest%d", op.Nonce), CompletionTime: neoxCompletedAt}); err != nil {
		t.Fatal(err)
	}
}

func keysWith(t *testing.T, s *Store, prefixes ...string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for _, p := range prefixes {
		if err := s.ScanPrefix(p, func(k string, v []byte) error { out[k] = append([]byte(nil), v...); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func sameKeys(a, b map[string][]byte) bool {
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

func TestRepairOrphanedDeferredCompletions(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, NewBridgeStateStore(s))
	native := n3Deposit(types.BridgeTypeNative, 5)
	byDest := n3Deposit(types.BridgeTypeToken, 6, "0xaa", "0xbb")
	byDest.Status = types.StatusStuck
	exact := n3Deposit(types.BridgeTypeToken, 8, "0xaa", "0xcc")
	message := n3Deposit(types.BridgeTypeMessage, 7)
	bb, aa, cc := "bb", "aa", "cc"
	orphan(t, s, native, nil, nil)
	orphan(t, s, byDest, nil, &bb)
	orphan(t, s, exact, &aa, &cc)
	orphan(t, s, message, nil, nil)
	// A deferred completion still waiting for its source, and one whose
	// operation is already completed.
	waiting := n3Deposit(types.BridgeTypeNative, 20)
	if err := s.Set(deferredCompletionKey(types.BridgeTypeNative, types.DirectionDeposit, 20, nil, nil), deferredCompletion{DestBlock: 720, DestTxHash: "0xw", CompletionTime: neoxCompletedAt}); err != nil {
		t.Fatal(err)
	}
	done := n3Deposit(types.BridgeTypeMessage, 21)
	done.Status = types.StatusCompleted
	orphan(t, s, done, nil, nil)
	// Lifecycle evidence and a result-message index entry, which the repair
	// must not write.
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{{msgID(types.DirectionDeposit, 7), FactSettlement, lifecycleEvidence("neo_x", "store-7", 70), ""}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(resultIndexKey(msgID(types.DirectionWithdrawal, 3), 7), resultIndexValue{MetadataSource: "source"}); err != nil {
		t.Fatal(err)
	}
	untouched := keysWith(t, s, "lifecycle:", "msg_result:")
	if len(untouched) != 2 {
		t.Fatalf("seeded keys: %d", len(untouched))
	}
	before := keysWith(t, s, "op:", "idx:", "deferred_completion:", "bridge_")

	plan, err := os.RepairOrphanedDeferredCompletions(false)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range plan {
		got = append(got, fmt.Sprintf("%s:%d:%s:%s", r.BridgeType, r.Nonce, r.OperationStatus, r.Action))
	}
	slices.Sort(got)
	want := []string{"message:21:completed:already_completed", "message:7:pending:completed", "native:20::awaiting_source", "native:5:pending:completed",
		"token:6:stuck:completed", "token:8:pending:completed"}
	if !slices.Equal(got, want) {
		t.Fatalf("plan: %v", got)
	}
	if !sameKeys(before, keysWith(t, s, "op:", "idx:", "deferred_completion:", "bridge_")) {
		t.Fatal("dry run wrote")
	}

	if _, err := os.RepairOrphanedDeferredCompletions(true); err != nil {
		t.Fatal(err)
	}
	for _, op := range []*types.BridgeOperation{native, byDest, exact, message} {
		repaired := deposit(t, os, op)
		if !completedByNeoX(repaired) {
			t.Fatalf("not repaired: %+v", repaired)
		}
		if err := statusIndexOnly(t, s, repaired); err != nil {
			t.Fatal(err)
		}
		state, err := NewBridgeStateStore(s).GetBridgeState(InstanceIDFromOperation(op))
		if err != nil || state.DestState == nil || state.DestState.Nonce < op.Nonce {
			t.Fatalf("destination state of %s %d: %+v %v", op.BridgeType, op.Nonce, state, err)
		}
	}
	if got := deposit(t, os, done); got.Status != types.StatusCompleted || got.DestTxHash != nil {
		t.Fatalf("completed record changed: %+v", got)
	}
	if _, err := s.getOp(operationKeyForOp(waiting)); err == nil {
		t.Fatal("operation invented for a waiting deferred completion")
	}
	again, err := os.RepairOrphanedDeferredCompletions(true)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range again {
		if r.Action == "completed" {
			t.Fatalf("second run completes again: %+v", r)
		}
	}
	if len(again) != 2 {
		t.Fatalf("kept records: %+v", again)
	}
	if !sameKeys(untouched, keysWith(t, s, "lifecycle:", "msg_result:")) {
		t.Fatal("lifecycle evidence or result index changed")
	}
}

// Token matching is strict: a record by destination token never completes a
// pair with another destination token, several matching pairs are reported
// and left alone, and of several records naming one operation the one the
// source checkpoint prefers (the exact pair) is applied.
func TestRepairDeferredTokenMatching(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, NewBridgeStateStore(s))
	bb, ee, aa := "bb", "ee", "aa"
	// unknown:bb, but nonce 6 is stored only as aa:cc.
	other := n3Deposit(types.BridgeTypeToken, 6, "0xaa", "0xcc")
	orphan(t, s, other, nil, &bb)
	// unknown:bb with two stored pairs to bb.
	first, second := n3Deposit(types.BridgeTypeToken, 7, "0xaa", "0xbb"), n3Deposit(types.BridgeTypeToken, 7, "0xdd", "0xbb")
	orphan(t, s, first, nil, &bb)
	if err := os.SaveOperation(second); err != nil {
		t.Fatal(err)
	}
	// Two records for aa:ee: by destination token (block 800) and exact pair.
	target := n3Deposit(types.BridgeTypeToken, 9, "0xaa", "0xee")
	orphan(t, s, target, &aa, &ee)
	if err := s.Set(deferredCompletionKey(types.BridgeTypeToken, types.DirectionDeposit, 9, nil, &ee), deferredCompletion{DestBlock: 800, DestTxHash: "0xbydest", CompletionTime: neoxCompletedAt}); err != nil {
		t.Fatal(err)
	}
	plan, err := os.RepairOrphanedDeferredCompletions(true)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range plan {
		got = append(got, fmt.Sprintf("%d:%s:%s:%s->%s:%s", r.Nonce, r.SourceToken, r.DestinationToken, r.OperationSourceToken, r.OperationDestToken, r.Action))
	}
	slices.Sort(got)
	want := []string{"6:unknown:bb:->:awaiting_source", "7:unknown:bb:->:ambiguous", "9:aa:ee:aa->ee:completed", "9:unknown:ee:aa->ee:superseded"}
	if !slices.Equal(got, want) {
		t.Fatalf("plan: %v", got)
	}
	for _, op := range []*types.BridgeOperation{other, first, second} {
		if got := deposit(t, os, op); got.Status != types.StatusPending {
			t.Fatalf("guessed pair completed: %+v", got)
		}
	}
	if got := deposit(t, os, target); !completedByNeoX(got) {
		t.Fatalf("exact pair not preferred: %+v", got)
	}
	again, err := os.RepairOrphanedDeferredCompletions(true)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range again {
		if r.Action == "completed" {
			t.Fatalf("second run completes again: %+v", r)
		}
	}
}

// A checkpoint re-storing a source operation already stored stuck keeps the
// stuck record and its deferred completion, which the repair then applies.
func TestCheckpointKeepsDeferredOfAdvancedRecord(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, NewBridgeStateStore(s))
	op := n3Deposit(types.BridgeTypeNative, 4)
	op.Status = types.StatusStuck
	orphan(t, s, op, nil, nil)
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 900}, []*types.BridgeOperation{n3Deposit(types.BridgeTypeNative, 4)}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if got := deposit(t, os, op); got.Status != types.StatusStuck {
		t.Fatalf("re-stored: %+v", got)
	}
	if has, _ := s.HasKey(deferredCompletionKey(types.BridgeTypeNative, types.DirectionDeposit, 4, nil, nil)); !has {
		t.Fatal("deferred completion consumed without completing the record")
	}
	if _, err := os.RepairOrphanedDeferredCompletions(true); err != nil {
		t.Fatal(err)
	}
	if got := deposit(t, os, op); !completedByNeoX(got) {
		t.Fatalf("repair: %+v", got)
	}
}

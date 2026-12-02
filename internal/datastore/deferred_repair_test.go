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
	untouched := keysWith(t, s, "lifecycle:", "msg_result:")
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

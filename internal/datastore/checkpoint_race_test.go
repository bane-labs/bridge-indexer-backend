package datastore

// Concurrent Neo X and N3 checkpoints, interleaved deterministically:
// checkpointReadHook commits the other chain's write after a checkpoint
// transaction has read and before it commits. Synthetic records.

import (
	"errors"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// interleave runs other once, at the first read point of chain's checkpoint,
// and counts how many attempts that checkpoint made.
func interleave(t *testing.T, chain string, other func()) *int {
	t.Helper()
	attempts := 0
	checkpointReadHook = func(c string) {
		if c != chain {
			return
		}
		attempts++
		if attempts == 1 {
			other()
		}
	}
	t.Cleanup(func() { checkpointReadHook = nil })
	return &attempts
}

// The reported race: the Neo X checkpoint storing a store-only message finds
// no deferred completion, the N3 checkpoint then records the message's
// arrival (deferred: no record yet), and the Neo X checkpoint commits. The
// Neo X transaction read the deferred key, so it conflicts and its retry
// completes the message.
func TestNeoXCheckpointAppliesArrivalCommittedConcurrently(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	attempts := interleave(t, "neo_x", func() {
		if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 907}, nil, nil, []LifecycleObservation{n3Arrival(t, 7, 1, 0)}); err != nil {
			t.Fatal(err)
		}
	})
	if err := s.SaveNeoXLifecycleCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 110}, []*types.BridgeOperation{neoxMessage(7, types.AMBMessageTypeStoreOnly)}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if *attempts != 2 {
		t.Fatalf("attempts: %d", *attempts)
	}
	if op := legacy(t, os, 7); !completedAt(op, 7) {
		t.Fatalf("arrived message left pending: %+v", op)
	}
	var d deferredCompletion
	if err := s.Get(deferredCompletionKey(types.BridgeTypeMessage, types.DirectionWithdrawal, 7, nil, nil), &d); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deferred completion left: %+v %v", d, err)
	}
	pending, mt := types.StatusPending, types.BridgeTypeMessage
	if n, _ := os.CountOperations(OperationFilter{BridgeType: &mt, Status: &pending}); n != 0 {
		t.Fatalf("pending index: %d", n)
	}
}

// A Neo X checkpoint re-storing a pending record (a re-indexed block) while
// the N3 checkpoint completes that record must not overwrite the completion.
func TestNeoXCheckpointKeepsCompletionCommittedConcurrently(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	op := neoxMessage(8, types.AMBMessageTypeResult)
	if err := s.SaveNeoXLifecycleCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 110}, []*types.BridgeOperation{op}, nil, nil); err != nil {
		t.Fatal(err)
	}
	interleave(t, "neo_x", func() {
		if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 908}, nil, nil, []LifecycleObservation{n3Arrival(t, 8, 2, 3)}); err != nil {
			t.Fatal(err)
		}
	})
	if err := s.SaveNeoXLifecycleCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 110}, []*types.BridgeOperation{neoxMessage(8, types.AMBMessageTypeResult)}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if got := legacy(t, os, 8); !completedAt(got, 8) {
		t.Fatalf("completion overwritten: %+v", got)
	}
}

// The mirror case on the N3 checkpoint: it stores an N3 source operation
// while the Neo X side records that operation's completion as deferred. The
// N3 transaction read the deferred key, so it conflicts and its retry
// completes the operation.
func TestN3CheckpointAppliesDeferredCompletionCommittedConcurrently(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	deposit := &types.BridgeOperation{BridgeType: types.BridgeTypeNative, Direction: types.DirectionDeposit, Nonce: 5, SourceChain: "neo_n3", DestinationChain: "neo_x",
		SourceBlockHeight: 50, SourceTxHash: "0xn3deposit", Timestamp: arrivalTime.Add(-time.Hour), Status: types.StatusPending}
	attempts := interleave(t, "neo_n3", func() {
		if err := s.Set(deferredCompletionKey(types.BridgeTypeNative, types.DirectionDeposit, 5, nil, nil),
			deferredCompletion{DestBlock: 70, DestTxHash: "0xneoxdist", CompletionTime: arrivalTime}); err != nil {
			t.Fatal(err)
		}
	})
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 900}, []*types.BridgeOperation{deposit}, nil, nil); err != nil {
		t.Fatal(err)
	}
	got, err := os.GetOperation(types.BridgeTypeNative, types.DirectionDeposit, 5)
	if err != nil || *attempts != 2 || got.Status != types.StatusCompleted || got.DestTxHash == nil || *got.DestTxHash != "0xneoxdist" {
		t.Fatalf("deposit: %+v %v (attempts %d)", got, err, *attempts)
	}
}

// The stuck detector classifies a pending message as not arrived, then its
// N3 arrival completes it, then the detector marks it: the completion is
// kept, nothing is marked (so nothing is alerted), and the status indexes
// stay consistent. A message still pending is marked.
func TestMarkStuckKeepsCompletionCommittedMeanwhile(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	if err := s.SaveNeoXLifecycleCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 110},
		[]*types.BridgeOperation{neoxMessage(4, types.AMBMessageTypeStoreOnly), neoxMessage(5, types.AMBMessageTypeStoreOnly)}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Classified as overdue while pending; the arrival is indexed meanwhile.
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 904}, nil, nil, []LifecycleObservation{n3Arrival(t, 4, 1, 0)}); err != nil {
		t.Fatal(err)
	}
	if marked, err := os.MarkStuck(types.BridgeTypeMessage, types.DirectionWithdrawal, 4); err != nil || marked {
		t.Fatalf("completed record marked: %t %v", marked, err)
	}
	if op := legacy(t, os, 4); !completedAt(op, 4) {
		t.Fatalf("completion overwritten: %+v", op)
	}
	if marked, err := os.MarkStuck(types.BridgeTypeMessage, types.DirectionWithdrawal, 5); err != nil || !marked {
		t.Fatalf("pending record: %t %v", marked, err)
	}
	stuck, completed, pending, mt := types.StatusStuck, types.StatusCompleted, types.StatusPending, types.BridgeTypeMessage
	for status, want := range map[*types.OperationStatus]int{&stuck: 1, &completed: 1, &pending: 0} {
		if n, _ := os.CountOperations(OperationFilter{BridgeType: &mt, Status: status}); n != want {
			t.Fatalf("%s index: %d, want %d", *status, n, want)
		}
	}
}

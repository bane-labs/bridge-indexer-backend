package datastore

// The Neo X destination completion of N3 source deposits (native, token,
// message) racing the N3 checkpoint that stores the deposit, interleaved
// deterministically: completionReadHook runs after the completion has looked
// the record up and before it writes. Synthetic records.

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

var neoxCompletedAt = time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

func n3Deposit(bt types.BridgeType, nonce uint64, tokens ...string) *types.BridgeOperation {
	op := &types.BridgeOperation{BridgeType: bt, Direction: types.DirectionDeposit, Nonce: nonce, SourceChain: "neo_n3", DestinationChain: "neo_x",
		SourceBlockHeight: 50 + nonce, SourceTxHash: fmt.Sprintf("0xn3src%d", nonce), Timestamp: neoxCompletedAt.Add(-time.Hour), Status: types.StatusPending}
	if len(tokens) == 2 {
		op.TokenContract, op.DestTokenContract = &tokens[0], &tokens[1]
	}
	return op
}

// onCompletionRead runs other once, at the first lookup of a completion.
func onCompletionRead(t *testing.T, other func()) *int {
	t.Helper()
	calls := 0
	completionReadHook = func() {
		calls++
		if calls == 1 {
			other()
		}
	}
	t.Cleanup(func() { completionReadHook = nil })
	return &calls
}

func deposit(t *testing.T, os *OperationStore, op *types.BridgeOperation) *types.BridgeOperation {
	t.Helper()
	got, err := os.store.getOp(operationKeyForOp(op))
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func (s *Store) getOp(key string) (*types.BridgeOperation, error) {
	var op types.BridgeOperation
	if err := s.Get(key, &op); err != nil {
		return nil, err
	}
	return &op, nil
}

// statusIndexOnly reports whether op's status index holds exactly its status.
func statusIndexOnly(t *testing.T, s *Store, op *types.BridgeOperation) error {
	t.Helper()
	for _, st := range []types.OperationStatus{types.StatusPending, types.StatusCompleted, types.StatusStuck} {
		has, err := s.HasKey(statusIndexKeyForOp(st, op))
		if err != nil {
			return err
		}
		if has != (st == op.Status) {
			return fmt.Errorf("status index %s present=%t for a %s record", st, has, op.Status)
		}
	}
	return nil
}

func completeFromNeoX(os *OperationStore, op *types.BridgeOperation) error {
	if op.BridgeType == types.BridgeTypeToken {
		return os.UpdateTokenOperationCompletionByDestToken(types.DirectionDeposit, op.Nonce, *op.DestTokenContract, 700+op.Nonce, fmt.Sprintf("0xneoxdest%d", op.Nonce), neoxCompletedAt)
	}
	return os.UpdateOperationCompletion(op.BridgeType, types.DirectionDeposit, op.Nonce, 700+op.Nonce, fmt.Sprintf("0xneoxdest%d", op.Nonce), neoxCompletedAt)
}

func completedByNeoX(op *types.BridgeOperation) bool {
	return op.Status == types.StatusCompleted && op.DestTxHash != nil && *op.DestTxHash == fmt.Sprintf("0xneoxdest%d", op.Nonce) &&
		op.DestBlockHeight != nil && *op.DestBlockHeight == 700+op.Nonce && op.CompletionTimestamp != nil && op.CompletionTimestamp.Equal(neoxCompletedAt)
}

// The reported race: the Neo X completion finds no N3 deposit, the N3
// checkpoint then stores it as pending, and the completion records a
// deferred completion that nothing applies any more. The deposit must end
// completed, with no deferred record left, for every bridge type.
func TestNeoXDepositCompletionRacingN3Source(t *testing.T) {
	for _, op := range []*types.BridgeOperation{
		n3Deposit(types.BridgeTypeNative, 5),
		n3Deposit(types.BridgeTypeToken, 6, "0xaa", "0xbb"),
		n3Deposit(types.BridgeTypeMessage, 7),
	} {
		t.Run(string(op.BridgeType), func(t *testing.T) {
			s := newTestStore(t)
			os := NewOperationStore(s, NewBridgeStateStore(s))
			onCompletionRead(t, func() {
				if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 900}, []*types.BridgeOperation{op}, nil, nil); err != nil {
					t.Fatal(err)
				}
			})
			if err := completeFromNeoX(os, op); err != nil {
				t.Fatal(err)
			}
			got := deposit(t, os, op)
			if !completedByNeoX(got) {
				t.Fatalf("arrived deposit left %s: %+v", got.Status, got)
			}
			if err := statusIndexOnly(t, s, got); err != nil {
				t.Fatal(err)
			}
			var src, dst *string
			if op.BridgeType == types.BridgeTypeToken {
				d := normalizeTokenKeyPart(*op.DestTokenContract)
				dst = &d
			}
			var d deferredCompletion
			if err := s.Get(deferredCompletionKey(op.BridgeType, types.DirectionDeposit, op.Nonce, src, dst), &d); !errors.Is(err, ErrNotFound) {
				t.Fatalf("orphaned deferred completion: %+v %v", d, err)
			}
		})
	}
}

// A completion racing the stuck detector: it read the deposit as pending,
// MarkStuck then marks it stuck, and the completion writes completed. The
// stuck status index must not survive next to the completed record.
func TestNeoXDepositCompletionRacingMarkStuck(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, NewBridgeStateStore(s))
	op := n3Deposit(types.BridgeTypeNative, 8)
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 900}, []*types.BridgeOperation{op}, nil, nil); err != nil {
		t.Fatal(err)
	}
	onCompletionRead(t, func() {
		if marked, err := os.MarkStuck(types.BridgeTypeNative, types.DirectionDeposit, 8); err != nil || !marked {
			t.Fatalf("mark stuck: %t %v", marked, err)
		}
	})
	if err := completeFromNeoX(os, op); err != nil {
		t.Fatal(err)
	}
	got := deposit(t, os, op)
	if !completedByNeoX(got) {
		t.Fatalf("deposit: %+v", got)
	}
	if err := statusIndexOnly(t, s, got); err != nil {
		t.Fatal(err)
	}
}

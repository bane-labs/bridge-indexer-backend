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

func neoxCompletion(op *types.BridgeOperation) DestinationCompletion {
	c := DestinationCompletion{BridgeType: op.BridgeType, Direction: types.DirectionDeposit, Nonce: op.Nonce, DestBlock: 700 + op.Nonce,
		DestTxHash: fmt.Sprintf("0xneoxdest%d", op.Nonce), CompletedAt: neoxCompletedAt}
	if op.BridgeType == types.BridgeTypeToken {
		c.DestToken = *op.DestTokenContract
	}
	return c
}

func neoxCheckpoint(t *testing.T, s *Store, height uint64, completions ...DestinationCompletion) {
	t.Helper()
	if err := s.SaveNeoXCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: height}, nil, nil, nil, completions); err != nil {
		t.Fatal(err)
	}
}

// The live path: the Neo X checkpoint applies the range's completions in its
// transaction. The N3 checkpoint storing the deposit between the Neo X
// checkpoint's reads and its commit conflicts it, and the retry completes
// the deposit (for a token pair too, whose lookup is a prefix scan).
func TestNeoXCheckpointCompletionRacingN3Source(t *testing.T) {
	for _, op := range []*types.BridgeOperation{
		n3Deposit(types.BridgeTypeNative, 5),
		n3Deposit(types.BridgeTypeToken, 6, "0xaa", "0xbb"),
		n3Deposit(types.BridgeTypeMessage, 7),
	} {
		t.Run(string(op.BridgeType), func(t *testing.T) {
			s := newTestStore(t)
			os := NewOperationStore(s, NewBridgeStateStore(s))
			attempts := interleave(t, "neo_x", func() {
				if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 900}, []*types.BridgeOperation{op}, nil, nil); err != nil {
					t.Fatal(err)
				}
			})
			neoxCheckpoint(t, s, 800, neoxCompletion(op))
			got := deposit(t, os, op)
			if *attempts != 2 || !completedByNeoX(got) {
				t.Fatalf("attempts %d, deposit %+v", *attempts, got)
			}
			if err := statusIndexOnly(t, s, got); err != nil {
				t.Fatal(err)
			}
			state, err := NewBridgeStateStore(s).GetBridgeState(InstanceIDFromOperation(op))
			if err != nil || state.DestState == nil || state.DestState.Nonce != op.Nonce || state.DestState.TxHash != fmt.Sprintf("0xneoxdest%d", op.Nonce) {
				t.Fatalf("destination state: %+v %v", state, err)
			}
		})
	}
}

// Either order, sequentially, and retried checkpoints: destination first
// defers (by destination token for a token pair) and the stored deposit
// takes it up; source first completes at once. A token completion completes
// exactly the pair with its destination token.
func TestNeoXCheckpointCompletionOrders(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, NewBridgeStateStore(s))
	native := n3Deposit(types.BridgeTypeNative, 11)
	pair := n3Deposit(types.BridgeTypeToken, 12, "0xaa", "0xbb")
	other := n3Deposit(types.BridgeTypeToken, 12, "0xaa", "0xcc")
	// Destination first, checkpoint retried.
	for i := 0; i < 2; i++ {
		neoxCheckpoint(t, s, 800+uint64(i), neoxCompletion(native), neoxCompletion(pair))
	}
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 900}, []*types.BridgeOperation{native, pair, other}, nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, op := range []*types.BridgeOperation{native, pair} {
		if got := deposit(t, os, op); !completedByNeoX(got) {
			t.Fatalf("destination first: %+v", got)
		}
	}
	if got := deposit(t, os, other); got.Status != types.StatusPending {
		t.Fatalf("other pair completed: %+v", got)
	}
	// Source first.
	late := n3Deposit(types.BridgeTypeMessage, 13)
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 901}, []*types.BridgeOperation{late}, nil, nil); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		neoxCheckpoint(t, s, 810+uint64(i), neoxCompletion(late))
	}
	got := deposit(t, os, late)
	if !completedByNeoX(got) {
		t.Fatalf("source first: %+v", got)
	}
	for _, op := range []*types.BridgeOperation{native, pair, other, late} {
		if err := statusIndexOnly(t, s, deposit(t, os, op)); err != nil {
			t.Fatal(err)
		}
	}
	n := 0
	if err := s.ScanPrefix("deferred_completion:", func(string, []byte) error { n++; return nil }); err != nil || n != 0 {
		t.Fatalf("deferred completions left: %d %v", n, err)
	}
}

// The stuck detector marking the deposit between the Neo X checkpoint's
// reads and its commit: the completion still wins, with consistent indexes.
func TestNeoXCheckpointCompletionRacingMarkStuck(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, NewBridgeStateStore(s))
	op := n3Deposit(types.BridgeTypeToken, 9, "0xaa", "0xbb")
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 900}, []*types.BridgeOperation{op}, nil, nil); err != nil {
		t.Fatal(err)
	}
	interleave(t, "neo_x", func() {
		if marked, err := os.MarkStuck(types.BridgeTypeToken, types.DirectionDeposit, 9); err != nil || !marked {
			t.Fatalf("mark stuck: %t %v", marked, err)
		}
	})
	neoxCheckpoint(t, s, 800, neoxCompletion(op))
	got := deposit(t, os, op)
	if !completedByNeoX(got) {
		t.Fatalf("deposit: %+v", got)
	}
	if err := statusIndexOnly(t, s, got); err != nil {
		t.Fatal(err)
	}
}

// The Neo X-side phantom guard: an N3 completion of a Neo X token withdrawal
// by destination token (the live N3 processor's standalone completion)
// racing the Neo X checkpoint that stores the withdrawal.
func TestTokenWithdrawalCompletionRacingNeoXSource(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, NewBridgeStateStore(s))
	tok, dst := "0xaa", "0xbb"
	op := &types.BridgeOperation{BridgeType: types.BridgeTypeToken, Direction: types.DirectionWithdrawal, Nonce: 15, SourceChain: "neo_x", DestinationChain: "neo_n3",
		SourceBlockHeight: 65, SourceTxHash: "0xneoxsrc15", TokenContract: &tok, DestTokenContract: &dst, Timestamp: neoxCompletedAt.Add(-time.Hour), Status: types.StatusPending}
	onCompletionRead(t, func() {
		if err := s.SaveNeoXLifecycleCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 100}, []*types.BridgeOperation{op}, nil, nil); err != nil {
			t.Fatal(err)
		}
	})
	if err := os.UpdateTokenOperationCompletionByDestToken(types.DirectionWithdrawal, 15, dst, 915, "0xn3dist15", neoxCompletedAt); err != nil {
		t.Fatal(err)
	}
	got := deposit(t, os, op)
	if got.Status != types.StatusCompleted || got.DestTxHash == nil || *got.DestTxHash != "0xn3dist15" {
		t.Fatalf("withdrawal left %s: %+v", got.Status, got)
	}
	if err := statusIndexOnly(t, s, got); err != nil {
		t.Fatal(err)
	}
}

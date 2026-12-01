package datastore

// Neo X to N3 store-only and result messages (#54): pending until their N3
// arrival completes them. Synthetic operations and evidence; metadata is
// encoded as the contracts encode it.

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

var arrivalTime = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// neoxMessage is a Neo X to N3 message as the Neo X processor stores it.
func neoxMessage(nonce uint64, amb string) *types.BridgeOperation {
	root := fmt.Sprintf("0xsrcroot%d", nonce)
	return &types.BridgeOperation{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionWithdrawal, Nonce: nonce, SourceChain: "neo_x", DestinationChain: "neo_n3",
		SourceBlockHeight: 100 + nonce, SourceTxHash: fmt.Sprintf("0xsend%d", nonce), Root: &root, Timestamp: arrivalTime.Add(-time.Hour), Status: types.StatusPending, AMBMessageType: &amb}
}

// n3Arrival is the N3 settlement of a Neo X to N3 message: the received
// root and the Store metadata (N3 serialization, type 0/1/2).
func n3Arrival(t *testing.T, nonce uint64, typ int, related uint64) LifecycleObservation {
	t.Helper()
	items := []stackitem.Item{stackitem.Make(typ), stackitem.Make(1_700_000_000), stackitem.NewByteArray(make([]byte, 20))}
	if typ == 2 {
		items = append(items, stackitem.Make(int64(related)))
	}
	md, err := stackitem.Serialize(stackitem.NewArray(items))
	if err != nil {
		t.Fatal(err)
	}
	e := LifecycleEvidence{Kind: "notification", Chain: "neo_n3", Contract: "message", BlockHeight: 900 + nonce, BlockHash: "n3block", TxHash: fmt.Sprintf("0xstore%d", nonce),
		ObservedAt: arrivalTime, Position: "0:1", Payload: json.RawMessage(fmt.Sprintf(`{"root":"r%d","store":{"metadata":"%x","position":"0:2","contract":"message"}}`, nonce, md))}
	return LifecycleObservation{Identity: msgID(types.DirectionWithdrawal, nonce), Fact: FactSettlement, Evidence: e}
}

func legacy(t *testing.T, os *OperationStore, nonce uint64) *types.BridgeOperation {
	t.Helper()
	op, err := os.GetOperation(types.BridgeTypeMessage, types.DirectionWithdrawal, nonce)
	if err != nil {
		t.Fatal(err)
	}
	return op
}

func completedAt(op *types.BridgeOperation, nonce uint64) bool {
	return op.Status == types.StatusCompleted && op.DestTxHash != nil && *op.DestTxHash == fmt.Sprintf("0xstore%d", nonce) &&
		op.DestBlockHeight != nil && *op.DestBlockHeight == 900+nonce && op.CompletionTimestamp != nil && op.CompletionTimestamp.Equal(arrivalTime)
}

// Live indexing: the N3 arrival completes store-only and result messages
// (never an executable one), raises the received state from the arrival,
// and keeps the result message's relation. Replaying the N3 checkpoint is a
// no-op.
func TestStoreAndResultCompleteOnN3Arrival(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	resultType := lifecycleEvidence("neo_x", "0xsend3", 103)
	resultType.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, evmResultMetadata(5)))
	ops := []*types.BridgeOperation{neoxMessage(2, types.AMBMessageTypeStoreOnly), neoxMessage(3, types.AMBMessageTypeResult), neoxMessage(4, types.AMBMessageTypeExecutable)}
	extra, err := NewBridgeStateStore(s).BuildSourceStateWriteOps(ops) // as the live Neo X indexer passes it
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveNeoXLifecycleCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 110}, ops, extra,
		[]LifecycleObservation{{msgID(types.DirectionWithdrawal, 3), FactMessageType, resultType, "return"}}); err != nil {
		t.Fatal(err)
	}
	for _, n := range []uint64{2, 3, 4} {
		if op := legacy(t, os, n); op.Status != types.StatusPending {
			t.Fatalf("%d at send: %s", n, op.Status)
		}
	}
	state, err := NewBridgeStateStore(s).GetBridgeState("message|neo_x->neo_n3")
	if err != nil || state.SourceState == nil || state.SourceState.Nonce != 4 || state.DestState != nil {
		t.Fatalf("send raised the destination: %+v %v", state, err)
	}
	arrivals := []LifecycleObservation{n3Arrival(t, 2, 1, 0), n3Arrival(t, 3, 2, 5), n3Arrival(t, 4, 0, 0)}
	for i := 0; i < 2; i++ { // a retried checkpoint changes nothing
		if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 905 + uint64(i)}, nil, nil, arrivals); err != nil {
			t.Fatalf("checkpoint %d: %v", i, err)
		}
		for _, n := range []uint64{2, 3} {
			if op := legacy(t, os, n); !completedAt(op, n) {
				t.Fatalf("%d after arrival: %+v", n, op)
			}
		}
		if op := legacy(t, os, 4); op.Status != types.StatusPending || op.DestTxHash != nil {
			t.Fatalf("executable completed by arrival: %+v", op)
		}
	}
	completed := types.StatusCompleted
	pending := types.StatusPending
	mt := types.BridgeTypeMessage
	if n, _ := os.CountOperations(OperationFilter{BridgeType: &mt, Status: &completed}); n != 2 {
		t.Fatalf("completed index: %d", n)
	}
	if n, _ := os.CountOperations(OperationFilter{BridgeType: &mt, Status: &pending}); n != 1 {
		t.Fatalf("pending index: %d", n)
	}
	state, _ = NewBridgeStateStore(s).GetBridgeState("message|neo_x->neo_n3")
	if d := state.DestState; d == nil || d.Synthetic || d.Nonce != 4 || d.TxHash != "0xstore4" || d.BlockNumber != 904 {
		t.Fatalf("received state: %+v", d)
	}
	if got := resultNonces(t, os, msgID(types.DirectionDeposit, 5)); !slices.Equal(got, []string{"withdrawal:3:source"}) {
		t.Fatalf("result relation: %v", got)
	}
}

// N3 indexed first: the arrival of a store-only message whose source record
// is not stored yet is deferred by its Store metadata type, and completes
// the record once the Neo X indexer stores it. An executable arrival defers
// nothing.
func TestStoreArrivalBeforeSource(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 910}, nil, nil,
		[]LifecycleObservation{n3Arrival(t, 7, 1, 0), n3Arrival(t, 8, 0, 0)}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveNeoXLifecycleCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 110}, []*types.BridgeOperation{neoxMessage(7, types.AMBMessageTypeStoreOnly), neoxMessage(8, types.AMBMessageTypeExecutable)}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if op := legacy(t, os, 7); !completedAt(op, 7) {
		t.Fatalf("deferred store-only: %+v", op)
	}
	if op := legacy(t, os, 8); op.Status != types.StatusPending {
		t.Fatalf("executable: %+v", op)
	}
}

// Recovery completes them the same way, in either order, and never raises
// a synthetic destination state.
func TestRecoveryCompletesStoreAndResultOnArrival(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	// N3 recovered first: the arrival is in the lifecycle before the source.
	if err := os.BeginRecovery(recoveryManifest("neo_n3", 0, 999)); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveNeoXLifecycleCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 50}, []*types.BridgeOperation{neoxMessage(2, types.AMBMessageTypeResult)}, nil, nil); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, os, recoveryRange("neo_n3", 0, 999), RecoveryBatch{Observations: []LifecycleObservation{n3Arrival(t, 2, 2, 9), n3Arrival(t, 3, 1, 0)}})
	if op := legacy(t, os, 2); !completedAt(op, 2) {
		t.Fatalf("existing record: %+v", op)
	}
	// Neo X recovered afterwards: the inserted record is completed from the
	// stored arrival.
	if err := os.BeginRecovery(recoveryManifest("neo_x", 0, 199)); err != nil {
		t.Fatal(err)
	}
	res := mustCommit(t, os, recoveryRange("neo_x", 0, 199), RecoveryBatch{Operations: []*types.BridgeOperation{neoxMessage(3, types.AMBMessageTypeStoreOnly), neoxMessage(4, types.AMBMessageTypeStoreOnly)}})
	if op := legacy(t, os, 3); !completedAt(op, 3) || res.LegacyCompleted != 1 {
		t.Fatalf("inserted record: %+v (%d completed)", op, res.LegacyCompleted)
	}
	if op := legacy(t, os, 4); op.Status != types.StatusPending {
		t.Fatalf("unrelayed: %+v", op)
	}
	state, _ := NewBridgeStateStore(s).GetBridgeState("message|neo_x->neo_n3")
	if d := state.DestState; d == nil || d.Synthetic || d.Nonce != 3 || d.TxHash != "0xstore3" {
		t.Fatalf("destination: %+v", d)
	}
}

// A synthetic destination state an older version raised at send is
// bookkeeping, not arrival: the next verified arrival replaces it even at a
// lower nonce, live and in recovery.
func TestVerifiedArrivalReplacesSyntheticDestination(t *testing.T) {
	for _, recovered := range []bool{false, true} {
		s := newTestStore(t)
		os := NewOperationStore(s, nil)
		bs := NewBridgeStateStore(s)
		synthetic := BuildDestChainState(9, 109, "0xsend9", arrivalTime, nil)
		synthetic.Synthetic = true
		if err := bs.SaveBridgeState(&types.DirectionalBridgeState{InstanceID: "message|neo_x->neo_n3", BridgeType: types.BridgeTypeMessage, SrcChain: "neo_x", DstChain: "neo_n3",
			SourceState: BuildSourceChainState(neoxMessage(9, types.AMBMessageTypeStoreOnly)), DestState: synthetic}); err != nil {
			t.Fatal(err)
		}
		arrival := []LifecycleObservation{n3Arrival(t, 6, 0, 0)}
		if recovered {
			if err := os.BeginRecovery(recoveryManifest("neo_n3", 0, 999)); err != nil {
				t.Fatal(err)
			}
			mustCommit(t, os, recoveryRange("neo_n3", 0, 999), RecoveryBatch{Observations: arrival})
		} else if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 910}, nil, nil, arrival); err != nil {
			t.Fatal(err)
		}
		state, _ := bs.GetBridgeState("message|neo_x->neo_n3")
		if d := state.DestState; d.Synthetic || d.Nonce != 6 || d.TxHash != "0xstore6" {
			t.Fatalf("recovered=%v: %+v", recovered, d)
		}
	}
}

// A stored record without a decoded message type falls back to the N3 Store
// metadata: a store-only arrival completes it, an executable one does not.
func TestArrivalTypeFallsBackToStoreMetadata(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	for _, n := range []uint64{11, 12} {
		op := neoxMessage(n, "")
		op.AMBMessageType = nil
		if err := os.SaveOperation(op); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 920}, nil, nil,
		[]LifecycleObservation{n3Arrival(t, 11, 1, 0), n3Arrival(t, 12, 0, 0)}); err != nil {
		t.Fatal(err)
	}
	if op := legacy(t, os, 11); !completedAt(op, 11) {
		t.Fatalf("untyped store-only: %+v", op)
	}
	if op := legacy(t, os, 12); op.Status != types.StatusPending {
		t.Fatalf("untyped executable: %+v", op)
	}
}

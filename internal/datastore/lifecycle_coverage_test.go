package datastore

import (
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// Coverage for negative conclusions is proven only after a recorded handoff
// of a complete recovery that started at the deployment; before that, and
// before any recovery, it is explicitly unproven.
func TestDestinationCoverageNeedsHandoff(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	if c, err := os.DestinationCoverage("neo_x"); err != nil || c.Proven || c.Reason == "" {
		t.Fatalf("no recovery: %+v %v", c, err)
	}
	if err := os.BeginRecovery(recoveryManifest("neo_x", 0, 99)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.MarkRecoveryHandoff("neo_x", 0); err == nil {
		t.Fatal("handoff of an incomplete recovery accepted")
	}
	mustCommit(t, os, recoveryRange("neo_x", 0, 99), RecoveryBatch{})
	if _, err := os.MarkRecoveryHandoff("neo_x", 0); err == nil {
		t.Fatal("handoff without a live checkpoint accepted")
	}
	if err := s.SaveIndexerState(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 99}); err != nil {
		t.Fatal(err)
	}
	if c, _ := os.DestinationCoverage("neo_x"); c.Proven {
		t.Fatalf("coverage proven before handoff: %+v", c)
	}
	if _, err := os.MarkRecoveryHandoff("neo_x", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := os.MarkRecoveryHandoff("neo_x", 0); err != nil {
		t.Fatalf("idempotent handoff: %v", err)
	}
	if err := os.ExtendRecoveryTarget("neo_x", 150, "block-150"); err == nil {
		t.Fatal("handed-off recovery extended")
	}
	if c, _ := os.DestinationCoverage("neo_x"); !c.Proven || c.ProvenThroughTime != nil {
		t.Fatalf("checkpoint without a block time proves no time: %+v", c)
	}
	at := time.Date(2026, 11, 22, 9, 47, 43, 0, time.FixedZone("x", 3600))
	if err := s.SaveIndexerState(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 120, LastBlockTime: at}); err != nil {
		t.Fatal(err)
	}
	if c, _ := os.DestinationCoverage("neo_x"); !c.Proven || c.ProvenThrough != 120 || c.ProvenThroughTime == nil ||
		!c.ProvenThroughTime.Equal(at) || c.ProvenThroughTime.Location() != time.UTC {
		t.Fatalf("live continuation: %+v", c)
	}
	if c, _ := os.DestinationCoverage("neo_n3"); c.Proven {
		t.Fatalf("N3 coverage leaked from Neo X: %+v", c)
	}
	// A live start without a checkpoint may not skip blocks after the handoff.
	if err := s.CheckLiveStart("neo_x", 101); err == nil {
		t.Fatal("live start skipping blocks after the handoff accepted")
	}
	if err := s.CheckLiveStart("neo_x", 100); err != nil {
		t.Fatalf("contiguous live start: %v", err)
	}
	if err := s.CheckLiveStart("neo_n3", 5000); err != nil {
		t.Fatalf("chain without handoff: %v", err)
	}
}

func TestHandoffRequiresReplayFromDeployment(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	if err := os.BeginRecovery(recoveryManifest("neo_n3", 1000, 1099)); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, os, recoveryRange("neo_n3", 1000, 1099), RecoveryBatch{})
	if err := s.SaveIndexerState(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 1099}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.MarkRecoveryHandoff("neo_n3", 500); err == nil {
		t.Fatal("handoff of a replay that started after the deployment accepted")
	}
	if c, _ := os.DestinationCoverage("neo_n3"); c.Proven {
		t.Fatalf("coverage: %+v", c)
	}
}

func TestLifecycleForOperationUsesExactIdentity(t *testing.T) {
	os := NewOperationStore(newTestStore(t), nil)
	a, b := "aa", "bb"
	op := &types.BridgeOperation{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, Nonce: 5, TokenContract: &a, DestTokenContract: &b}
	if l, ok, err := os.LifecycleForOperation(op); l != nil || !ok || err != nil {
		t.Fatalf("no evidence: %+v %t %v", l, ok, err)
	}
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{{tokenID(types.DirectionDeposit, 5, "0xAA", "0xBB"), FactSettlement, lifecycleEvidence("neo_x", "relay", 7), ""}}); err != nil {
		t.Fatal(err)
	}
	if l, _, err := os.LifecycleForOperation(op); err != nil || l.Settlement == nil {
		t.Fatalf("normalized pair: %+v %v", l, err)
	}
	other := *op
	other.Direction = types.DirectionWithdrawal
	if l, _, _ := os.LifecycleForOperation(&other); l != nil {
		t.Fatal("direction mixed")
	}
	missing := *op
	missing.DestTokenContract = nil
	if l, ok, err := os.LifecycleForOperation(&missing); l != nil || ok || err != nil {
		t.Fatalf("legacy record without a token pair: %+v %t %v", l, ok, err)
	}
}

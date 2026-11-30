package datastore

import (
	"testing"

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
	if err := s.SaveIndexerState(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 120}); err != nil {
		t.Fatal(err)
	}
	if c, _ := os.DestinationCoverage("neo_x"); !c.Proven || c.ProvenThrough != 120 {
		t.Fatalf("live continuation: %+v", c)
	}
	if c, _ := os.DestinationCoverage("neo_n3"); c.Proven {
		t.Fatalf("N3 coverage leaked from Neo X: %+v", c)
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
	if l, err := os.LifecycleForOperation(op); l != nil || err != nil {
		t.Fatalf("no evidence: %+v %v", l, err)
	}
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{{tokenID(types.DirectionDeposit, 5, "0xAA", "0xBB"), FactSettlement, lifecycleEvidence("neo_x", "relay", 7), ""}}); err != nil {
		t.Fatal(err)
	}
	if l, err := os.LifecycleForOperation(op); err != nil || l.Settlement == nil {
		t.Fatalf("normalized pair: %+v %v", l, err)
	}
	other := *op
	other.Direction = types.DirectionWithdrawal
	if l, _ := os.LifecycleForOperation(&other); l != nil {
		t.Fatal("direction mixed")
	}
	missing := *op
	missing.DestTokenContract = nil
	if l, err := os.LifecycleForOperation(&missing); l != nil || err != nil {
		t.Fatalf("legacy record without a token pair: %+v %v", l, err)
	}
}

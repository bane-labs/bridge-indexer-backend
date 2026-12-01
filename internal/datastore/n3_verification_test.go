package datastore

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

func TestSubtractRange(t *testing.T) {
	ranges := []BlockRange{{From: 10, To: 20}, {From: 30, To: 40}}
	for _, tc := range []struct {
		cut  BlockRange
		want []BlockRange
	}{
		{BlockRange{From: 12, To: 15}, []BlockRange{{From: 10, To: 11}, {From: 16, To: 20}, {From: 30, To: 40}}},
		{BlockRange{From: 0, To: 35}, []BlockRange{{From: 36, To: 40}}},
		{BlockRange{From: 21, To: 29}, ranges},
		{BlockRange{From: 10, To: 40}, nil},
	} {
		if got := subtractRange(ranges, tc.cut); !slices.Equal(got, tc.want) {
			t.Fatalf("cut %v: %v", tc.cut, got)
		}
	}
}

// A located N3 recovery of [100, 200] with a live checkpoint at 250.
func newLocatedN3(t *testing.T) (*Store, *OperationStore) {
	t.Helper()
	s := newTestStore(t)
	os := NewOperationStore(s, NewBridgeStateStore(s))
	m := recoveryManifest("neo_n3", 100, 200)
	m.TrustedIndex = EventFilterLocator
	if err := os.BeginRecovery(m); err != nil {
		t.Fatal(err)
	}
	r := recoveryRange("neo_n3", 100, 200)
	r.LocatedBy = EventFilterLocator
	mustCommit(t, os, r, RecoveryBatch{})
	if err := s.SaveIndexerState(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 250}); err != nil {
		t.Fatal(err)
	}
	return s, os
}

func scanRange(from, to uint64) RecoveryRange {
	return RecoveryRange{Chain: "neo_n3", From: from, To: to, FromParentHash: fmt.Sprintf("block-%d", from-1), ToHash: fmt.Sprintf("block-%d", to), VerifiedPaths: BaseRecoveryPaths("neo_n3")}
}

// A full scan commits its evidence and verifies its blocks; a retry changes
// nothing; candidates add evidence only; bounds and links are enforced.
func TestCommitVerificationScan(t *testing.T) {
	_, os := newLocatedN3(t)
	op := &types.BridgeOperation{BridgeType: types.BridgeTypeNative, Direction: types.DirectionDeposit, Nonce: 4, SourceChain: "neo_n3", DestinationChain: "neo_x",
		SourceBlockHeight: 130, SourceTxHash: "tx", Timestamp: time.Now(), Status: types.StatusPending}
	for range 2 {
		res, err := os.CommitVerificationScan(scanRange(120, 140), RecoveryBatch{Operations: []*types.BridgeOperation{op}}, "")
		if err != nil {
			t.Fatal(err)
		}
		m, _ := os.GetRecoveryManifest("neo_n3")
		if !slices.Equal(m.UnverifiedRanges, []BlockRange{{From: 100, To: 119}, {From: 141, To: 200}}) || m.NextHeight != 201 || res.InsertedOperations > 1 {
			t.Fatalf("after scan: %+v %+v", m.UnverifiedRanges, res)
		}
	}
	if _, err := os.GetOperation(types.BridgeTypeNative, types.DirectionDeposit, 4); err != nil {
		t.Fatal(err)
	}
	// Past the recovery target, below the live checkpoint: evidence only.
	if _, err := os.CommitVerificationScan(scanRange(201, 250), RecoveryBatch{}, ""); err != nil {
		t.Fatal(err)
	}
	for name, try := range map[string]func() error{
		"beyond the live checkpoint": func() error {
			_, err := os.CommitVerificationScan(scanRange(240, 260), RecoveryBatch{}, "")
			return err
		},
		"before the recovery start": func() error { _, err := os.CommitVerificationScan(scanRange(90, 110), RecoveryBatch{}, ""); return err },
		"parent hash mismatch": func() error {
			_, err := os.CommitVerificationScan(scanRange(141, 150), RecoveryBatch{}, "block-139")
			return err
		},
		"located scan": func() error {
			r := scanRange(141, 150)
			r.LocatedBy = "x"
			_, err := os.CommitVerificationScan(r, RecoveryBatch{}, "")
			return err
		},
		"evidence outside the range": func() error {
			_, err := os.CommitVerificationScan(scanRange(141, 150), RecoveryBatch{Operations: []*types.BridgeOperation{op}}, "")
			return err
		},
	} {
		if try() == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	r := scanRange(141, 150)
	r.LocatedBy = EventFilterLocator
	if _, err := os.CommitVerificationCandidates(r, RecoveryBatch{}); err != nil {
		t.Fatal(err)
	}
	if m, _ := os.GetRecoveryManifest("neo_n3"); m.UnverifiedBlocks() != 80 {
		t.Fatalf("candidates verified blocks: %+v", m.UnverifiedRanges)
	}
}

func TestConcludeN3Reconciliation(t *testing.T) {
	_, os := newLocatedN3(t)
	anchor := VerificationAnchor{Height: 240, Hash: "block-240", Contracts: []string{"bridge@v1"}}
	ok := ReconciliationResult{Anchor: anchor, StateAt: anchor, Sequences: []VerificationSequence{{Name: "native/deposit", ContractNonce: 3, Complete: 3}}}
	for name, res := range map[string]ReconciliationResult{
		"anchor below the target": {Anchor: VerificationAnchor{Height: 150, Hash: "h", Contracts: anchor.Contracts}, StateAt: anchor},
		"anchor past the live":    {Anchor: VerificationAnchor{Height: 260, Hash: "h", Contracts: anchor.Contracts}, StateAt: VerificationAnchor{Height: 260, Hash: "h"}},
		"state before the anchor": {Anchor: anchor, StateAt: VerificationAnchor{Height: 230, Hash: "h"}},
		"other contracts":         {Anchor: VerificationAnchor{Height: 240, Hash: "h", Contracts: []string{"x"}}, StateAt: anchor},
		"incomplete sequence":     {Anchor: anchor, StateAt: anchor, Sequences: []VerificationSequence{{Name: "s", ContractNonce: 3, Complete: 2}}},
		"two pairs for one token": {Anchor: anchor, StateAt: anchor, Sequences: []VerificationSequence{{Name: "s", Pairs: []string{"a:b", "a:c"}}}},
		"inconsistent nonce":      {Anchor: anchor, StateAt: anchor, Sequences: []VerificationSequence{{Name: "s", Inconsistent: 1}}},
	} {
		if _, err := os.ConcludeN3Reconciliation(res); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	m, err := os.ConcludeN3Reconciliation(ok)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.UnverifiedRanges) != 0 || !slices.Equal(m.ReconciledRanges, []BlockRange{{From: 100, To: 200}}) || len(m.Reconciliation.Facts) == 0 {
		t.Fatalf("manifest: %+v", m)
	}
	st, err := os.RecoveryStatus("neo_n3")
	if err != nil || !st.Complete || !st.HandoffReady || len(st.Blocking) != 0 {
		t.Fatalf("status: %+v %v", st, err)
	}
	if _, err := os.MarkRecoveryHandoff("neo_n3", 100); err != nil {
		t.Fatal(err)
	}
	if c, _ := os.DestinationCoverage("neo_n3"); !c.Proven || c.ProvenThrough != 250 {
		t.Fatalf("coverage: %+v", c)
	}
}

// An unresolved N3 claim anywhere blocks the conclusion; a non-contiguous
// replay too.
func TestConcludeN3ReconciliationRefusals(t *testing.T) {
	_, os := newLocatedN3(t)
	claim := UnresolvedN3TokenClaim{Nonce: 1, DestinationToken: "t", Reason: "missing_claimable_pair",
		Evidence: LifecycleEvidence{Kind: "notification", Chain: "neo_n3", Contract: "c", BlockHeight: 245, BlockHash: "h", TxHash: "tx", ObservedAt: time.Now(), Position: "0"}}
	r := scanRange(245, 245)
	r.LocatedBy = "test"
	if _, err := os.CommitVerificationCandidates(r, RecoveryBatch{UnresolvedClaims: []UnresolvedN3TokenClaim{claim}}); err != nil {
		t.Fatal(err)
	}
	anchor := VerificationAnchor{Height: 240, Hash: "h", Contracts: []string{"bridge@v1"}}
	if _, err := os.ConcludeN3Reconciliation(ReconciliationResult{Anchor: anchor, StateAt: anchor}); err == nil || !strings.Contains(err.Error(), "claims") {
		t.Fatalf("unresolved claim: %v", err)
	}

	s2 := newTestStore(t)
	os2 := NewOperationStore(s2, nil)
	if err := os2.BeginRecovery(recoveryManifest("neo_n3", 100, 200)); err != nil {
		t.Fatal(err)
	}
	if err := s2.SaveIndexerState(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 250}); err != nil {
		t.Fatal(err)
	}
	if _, err := os2.ConcludeN3Reconciliation(ReconciliationResult{Anchor: anchor, StateAt: anchor}); err == nil {
		t.Fatal("non-contiguous replay concluded")
	}
}

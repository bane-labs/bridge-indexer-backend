package datastore

import (
	"strings"
	"testing"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	badger "github.com/dgraph-io/badger/v4"
)

func located(chain string, from, to uint64) RecoveryRange {
	r := recoveryRange(chain, from, to)
	r.LocatedBy = EventFilterLocator
	return r
}

// Located ranges advance replay progress, are recorded by range (merged when
// adjacent, never twice on retry), and keep coverage incomplete: no
// handoff, no proven destination coverage. Their verified evidence stays.
func TestLocatedRangesAreRecordedAndNeverComplete(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	m := recoveryManifest("neo_n3", 100, 499)
	m.TrustedIndex = EventFilterLocator
	if err := os.BeginRecovery(m); err != nil {
		t.Fatal(err)
	}
	id := tokenID(types.DirectionWithdrawal, 11, "aa", "bb")
	mustCommit(t, os, located("neo_n3", 100, 199), RecoveryBatch{Observations: []LifecycleObservation{
		{Identity: id, Fact: FactSettlement, Evidence: rootEvidence("neo_n3", "relay", 150, "r")},
	}})
	mustCommit(t, os, located("neo_n3", 200, 299), RecoveryBatch{})
	if res, err := os.CommitRecoveryRange(located("neo_n3", 200, 299), RecoveryBatch{}); err != nil || !res.Retry {
		t.Fatalf("retry: %+v %v", res, err)
	}
	mustCommit(t, os, recoveryRange("neo_n3", 300, 399), RecoveryBatch{}) // scanned
	mustCommit(t, os, located("neo_n3", 400, 499), RecoveryBatch{})
	if err := s.SaveIndexerState(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 499}); err != nil {
		t.Fatal(err)
	}
	st, err := os.RecoveryStatus("neo_n3")
	if err != nil {
		t.Fatal(err)
	}
	want := []BlockRange{{100, 299}, {400, 499}}
	if !st.Contiguous || st.Complete || st.HandoffReady || st.UnverifiedBlocks != 300 || len(st.Manifest.UnverifiedRanges) != 2 ||
		st.Manifest.UnverifiedRanges[0] != want[0] || st.Manifest.UnverifiedRanges[1] != want[1] || st.Manifest.LocatedBlocks != 300 {
		t.Fatalf("status: %+v", st)
	}
	if !strings.Contains(strings.Join(st.Blocking, ";"), "300 blocks were located") {
		t.Fatalf("blocking: %v", st.Blocking)
	}
	if _, err := os.MarkRecoveryHandoff("neo_n3", 100); err == nil {
		t.Fatal("handoff of index-located coverage accepted")
	}
	if c, _ := os.DestinationCoverage("neo_n3"); c.Proven || c.IndexTrusted {
		t.Fatalf("coverage: %+v", c)
	}
	if l, err := os.GetLifecycle(id); err != nil || l.Settlement == nil {
		t.Fatalf("verified evidence: %+v %v", l, err)
	}
	// Live indexing resumes from its own checkpoint: no handoff, no reset.
	if err := s.CheckLiveStart("neo_n3", 500); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 500}, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Coverage is per destination chain: Neo X can still be handed off.
	if err := os.BeginRecovery(recoveryManifest("neo_x", 0, 9)); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, os, recoveryRange("neo_x", 0, 9), RecoveryBatch{})
	if err := s.SaveIndexerState(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 9}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.MarkRecoveryHandoff("neo_x", 0); err != nil {
		t.Fatalf("Neo X handoff: %v", err)
	}
	if c, _ := os.DestinationCoverage("neo_x"); !c.Proven {
		t.Fatalf("Neo X coverage: %+v", c)
	}
}

// A manifest from the version that trusted the plugin's live window has
// located blocks without ranges. Trust is downgraded, never kept: it is
// incomplete and its coverage unproven even after a recorded handoff, while
// its evidence is untouched. One that never located is unaffected.
func TestLegacyTrustedIndexManifestsAreDowngraded(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	id := tokenID(types.DirectionWithdrawal, 11, "aa", "bb")
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{{Identity: id, Fact: FactSettlement, Evidence: rootEvidence("neo_n3", "relay", 150, "r")}}); err != nil {
		t.Fatal(err)
	}
	handed := uint64(299)
	legacy := recoveryManifest("neo_n3", 100, 299)
	legacy.TrustedIndex, legacy.NextHeight, legacy.ContiguousHash, legacy.LocatedBlocks, legacy.HandedOffAt = LegacyEventFilterIndex, 300, "block-299", 150, &handed
	if err := s.db.Update(func(txn *badger.Txn) error { return n3Set(txn, recoveryPrefix+"neo_n3", legacy) }); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveIndexerState(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 299}); err != nil {
		t.Fatal(err)
	}
	st, err := os.RecoveryStatus("neo_n3")
	if err != nil || !st.Contiguous || st.Complete || !strings.Contains(strings.Join(st.Blocking, ";"), "earlier version") {
		t.Fatalf("legacy status: %+v %v", st, err)
	}
	if c, _ := os.DestinationCoverage("neo_n3"); c.Proven {
		t.Fatalf("legacy handed-off coverage kept: %+v", c)
	}
	if l, err := os.GetLifecycle(id); err != nil || l.Settlement == nil {
		t.Fatalf("evidence weakened: %+v %v", l, err)
	}

	clean := NewOperationStore(newTestStore(t), nil)
	never := recoveryManifest("neo_n3", 100, 199)
	never.TrustedIndex = LegacyEventFilterIndex
	if err := clean.BeginRecovery(never); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, clean, recoveryRange("neo_n3", 100, 199), RecoveryBatch{})
	if st, _ := clean.RecoveryStatus("neo_n3"); !st.Complete {
		t.Fatalf("legacy manifest without located blocks: %+v", st)
	}
}

// A located range never fetched its unlisted blocks, so it keeps their
// unresolved claim records and only adds its own; a scanned range replaces
// the records inside it.
func TestLocatedRangesKeepUnresolvedClaimsOfUnfetchedBlocks(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	m := recoveryManifest("neo_n3", 1000, 1099)
	m.TrustedIndex = EventFilterLocator
	if err := os.BeginRecovery(m); err != nil {
		t.Fatal(err)
	}
	live := lifecycleEvidence("neo_n3", "live-claim", 1050)
	live.Kind, live.Position = "notification", "0:1"
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 2000}, nil, nil, nil,
		UnresolvedN3TokenClaim{Nonce: 3, DestinationToken: "bb", Evidence: live, Reason: "missing_claimable_pair"}); err != nil {
		t.Fatal(err)
	}
	found := lifecycleEvidence("neo_n3", "located-claim", 1060)
	found.Kind, found.Position = "notification", "0:2"
	mustCommit(t, os, located("neo_n3", 1000, 1099), RecoveryBatch{UnresolvedClaims: []UnresolvedN3TokenClaim{
		{Nonce: 4, DestinationToken: "bb", Evidence: found, Reason: "missing_claimable_pair"},
	}})
	if claims, _ := s.ListUnresolvedN3TokenClaims(); len(claims) != 2 {
		t.Fatalf("unresolved claims after a located range: %+v", claims)
	}
}

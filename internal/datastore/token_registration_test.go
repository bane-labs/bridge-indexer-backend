package datastore

// Synthetic registrations of the real NEO pair (#69).

import (
	"strings"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

const (
	regN3   = "ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5"
	regNeoX = "0xc28736dc83f4fd43d6fb832Fd93c3eE7bB26828f"
)

func tokenRegistration(chain string, height uint64) LifecycleObservation {
	return LifecycleObservation{Fact: FactTokenRegistration,
		Identity: OperationIdentity{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, SourceToken: regN3, DestinationToken: regNeoX},
		Evidence: LifecycleEvidence{Kind: "event", Chain: chain, BlockHeight: height, TxHash: "reg-" + chain, ObservedAt: time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)}}
}

func registeredState(t *testing.T, s *Store, prefix, src, dst string) *types.ChainState {
	t.Helper()
	n3, x := regN3, regNeoX
	tokens := map[string]*string{"neo_n3": &n3, "neo_x": &x}
	var cs types.ChainState
	if err := s.Get(prefix+BuildInstanceID("token", src, dst, tokens[src], tokens[dst]), &cs); err != nil {
		return nil
	}
	return &cs
}

// Each chain's registration sets exactly its own two sides.
func TestTokenRegistrationSetsItsChainsSides(t *testing.T) {
	s := newTestStore(t)
	if err := s.SaveNeoXCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 50}, nil, TokenRegistrationWriteOps([]LifecycleObservation{tokenRegistration("neo_x", 50)}), nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		prefix, src, dst string
		set              bool
	}{
		{bridgeSrcPrefix, "neo_x", "neo_n3", true}, // withdrawal state: outgoing
		{bridgeDstPrefix, "neo_n3", "neo_x", true}, // deposit state: incoming
		{bridgeSrcPrefix, "neo_n3", "neo_x", false},
		{bridgeDstPrefix, "neo_x", "neo_n3", false},
	} {
		cs := registeredState(t, s, tc.prefix, tc.src, tc.dst)
		if (cs != nil) != tc.set {
			t.Fatalf("%s%s->%s: %+v", tc.prefix, tc.src, tc.dst, cs)
		}
		if cs != nil && (!cs.Initial || cs.Synthetic || cs.Nonce != 0 || *cs.Root != strings.Repeat("0", 64) || cs.BlockNumber != 50 || cs.TxHash != "reg-neo_x" || cs.ObservedAt.IsZero()) {
			t.Fatalf("initial state: %+v", cs)
		}
	}
	for _, id := range []string{BuildInstanceID("token", "neo_n3", "neo_x", strp(regN3), strp(regNeoX)), BuildInstanceID("token", "neo_x", "neo_n3", strp(regNeoX), strp(regN3))} {
		if has, _ := s.HasKey(bridgeStateKey(id)); !has {
			t.Fatalf("metadata of %s missing", id)
		}
	}
}

// Registrations are never stored outside the checkpoint's transaction rule,
// nor as lifecycle facts, and a malformed one fails its checkpoint whole.
func TestTokenRegistrationGuards(t *testing.T) {
	s := newTestStore(t)
	if err := s.BatchWrite(TokenRegistrationWriteOps([]LifecycleObservation{tokenRegistration("neo_n3", 5)})); err == nil ||
		!strings.Contains(err.Error(), "outside a checkpoint transaction") {
		t.Fatalf("BatchWrite: %v", err)
	}
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 5}, nil, nil, []LifecycleObservation{tokenRegistration("neo_n3", 5)}); err == nil ||
		!strings.Contains(err.Error(), "not split from the lifecycle observations") {
		t.Fatalf("stored as a lifecycle fact: %v", err)
	}
	for name, edit := range map[string]func(o *LifecycleObservation){
		"unknown token": func(o *LifecycleObservation) { o.Identity.DestinationToken = "" },
		"no tx":         func(o *LifecycleObservation) { o.Evidence.TxHash = "" },
		"other chain":   func(o *LifecycleObservation) { o.Evidence.Chain = "neo_y" },
		"not token":     func(o *LifecycleObservation) { o.Identity.BridgeType = types.BridgeTypeNative },
		"nonce":         func(o *LifecycleObservation) { o.Identity.Nonce = 1 },
	} {
		o := tokenRegistration("neo_n3", 5)
		edit(&o)
		if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 5}, nil, TokenRegistrationWriteOps([]LifecycleObservation{o}), nil); err == nil {
			t.Fatalf("%s: stored", name)
		}
		if st, err := s.GetIndexerState("neo_n3"); err == nil {
			t.Fatalf("%s: checkpoint committed: %+v", name, st)
		}
	}
	rest, regs := SplitTokenRegistrations([]LifecycleObservation{tokenRegistration("neo_n3", 5), {Fact: FactSettlement}})
	if len(rest) != 1 || rest[0].Fact != FactSettlement || len(regs) != 1 {
		t.Fatalf("split: %+v %+v", rest, regs)
	}
}

// Recovery stores a replayed range's registrations like live indexing, and
// rejects one outside the range.
func TestRecoveredTokenRegistration(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	if err := os.BeginRecovery(recoveryManifest("neo_n3", 1200, 1209)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.CommitRecoveryRange(recoveryRange("neo_n3", 1200, 1204), RecoveryBatch{Registrations: []LifecycleObservation{tokenRegistration("neo_n3", 1300)}}); err == nil {
		t.Fatal("registration outside the range accepted")
	}
	mustCommit(t, os, recoveryRange("neo_n3", 1200, 1204), RecoveryBatch{Registrations: []LifecycleObservation{tokenRegistration("neo_n3", 1203)}})
	if cs := registeredState(t, s, bridgeSrcPrefix, "neo_n3", "neo_x"); cs == nil || !cs.Initial || cs.BlockNumber != 1203 {
		t.Fatalf("recovered registration: %+v", cs)
	}
	if cs := registeredState(t, s, bridgeDstPrefix, "neo_x", "neo_n3"); cs == nil || !cs.Initial {
		t.Fatalf("recovered registration, destination: %+v", cs)
	}
}

func strp(s string) *string { return &s }

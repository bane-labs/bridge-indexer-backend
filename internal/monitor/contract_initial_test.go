package monitor

// Synthetic contract reads of the real NEO pair (#72).

import (
	"log/slog"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

const zeroHexRoot = "0x0000000000000000000000000000000000000000000000000000000000000000"

// contractPair is a pair as GET /bridges/config reports it: consistent,
// both sides fresh, every token bridge state at nonce 0 with the zero root.
func contractPair() types.TokenPair {
	zero := types.ContractChainState{Nonce: 0, Root: zeroHexRoot}
	fresh := types.ConfigRead{Status: "fresh"}
	return types.TokenPair{Consistency: "consistent", ConsistencyReason: "both_name_each_other",
		NeoN3: &types.TokenN3Side{Token: "0x" + regN3Token, Read: fresh,
			Config:        &types.TokenN3Config{CounterpartToken: regNeoXToken},
			ContractState: &types.TokenN3State{Paused: true, DepositState: zero, WithdrawalState: zero}},
		NeoX: &types.TokenNeoXSide{Token: regNeoXToken, Read: fresh,
			Config:        &types.TokenNeoXConfig{CounterpartToken: "0x" + regN3Token},
			ContractState: &types.NeoXBridgeState{Paused: true, DepositState: zero, WithdrawalState: zero}}}
}

func computeWith(t *testing.T, store *datastore.Store, pairs ...types.TokenPair) []types.DirectionalInstanceSync {
	t.Helper()
	sc := NewSyncComputer(datastore.NewBridgeStateStore(store), slog.Default())
	sc.SetTokenPairs(func() []types.TokenPair { return pairs })
	rows, err := sc.ComputeAll()
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// A registered pair with nothing stored (e.g. registered before #69) is
// synced at nonce 0 in both directions from its contract reads, with the
// contract as evidence and no registration block or time.
func TestUnusedRegisteredPairConfirmedFromContractState(t *testing.T) {
	store, _ := newTestStore(t)
	rows := computeWith(t, store, contractPair())
	if len(rows) != 2 {
		t.Fatalf("rows: %+v", rows)
	}
	for _, src := range []string{"neo_n3", "neo_x"} {
		r := instance(t, rows, src)
		if r.Status != types.DirectionalSyncStatusSynced || *r.DeltaNonce != 0 || !r.SrcInitial || !r.DstInitial ||
			r.SrcInitialEvidence != "contract_state" || r.DstInitialEvidence != "contract_state" ||
			r.SrcBlockNumber != nil || r.SrcObservedAt != nil || r.DstBlockNumber != nil || r.DstObservedAt != nil || r.SrcSynthetic {
			t.Fatalf("%s: %+v", src, r)
		}
	}
	// Nothing is written.
	if states, err := datastore.NewBridgeStateStore(store).ListBridgeStates(); err != nil || len(states) != 0 {
		t.Fatalf("stored: %v %+v", err, states)
	}
}

// Only a fresh, consistent pair read counts, and a side is filled only when
// its own token bridge state is untouched.
func TestContractInitialSafeguards(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(p *types.TokenPair)
		want map[string]types.DirectionalSyncReason // by source chain; absent: no row
	}{
		"stale N3 side":               {func(p *types.TokenPair) { p.NeoN3.Read.Status = "stale"; p.Consistency = "unknown" }, nil},
		"stale but marked consistent": {func(p *types.TokenPair) { p.NeoX.Read.Status = "stale" }, nil},
		"not consistent": {func(p *types.TokenPair) {
			p.Consistency, p.ConsistencyReason = "unknown", "neo_x_registry_not_fresh_complete"
		}, nil},
		"mismatch":        {func(p *types.TokenPair) { p.Consistency = "mismatch" }, nil},
		"one side unread": {func(p *types.TokenPair) { p.NeoX.ContractState = nil }, nil},
		// The N3 deposit state moved: N3 -> Neo X keeps only its Neo X side.
		"N3 deposit used": {func(p *types.TokenPair) { p.NeoN3.ContractState.DepositState.Nonce = 1 },
			map[string]types.DirectionalSyncReason{"neo_n3": types.DirectionalSyncReasonMissingState, "neo_x": types.DirectionalSyncReasonSynced}},
		"N3 deposit root set": {func(p *types.TokenPair) { p.NeoN3.ContractState.DepositState.Root = "0x" + "01" + zeroHexRoot[4:] },
			map[string]types.DirectionalSyncReason{"neo_n3": types.DirectionalSyncReasonMissingState, "neo_x": types.DirectionalSyncReasonSynced}},
		// Both states of N3 -> Neo X moved and nothing is stored: no row.
		"N3 -> Neo X used on both chains": {func(p *types.TokenPair) {
			p.NeoN3.ContractState.DepositState.Nonce, p.NeoX.ContractState.DepositState.Nonce = 1, 1
		}, map[string]types.DirectionalSyncReason{"neo_x": types.DirectionalSyncReasonSynced}},
		"root not 32 bytes": {func(p *types.TokenPair) { p.NeoX.ContractState.WithdrawalState.Root = "0x00" },
			map[string]types.DirectionalSyncReason{"neo_n3": types.DirectionalSyncReasonSynced, "neo_x": types.DirectionalSyncReasonMissingState}},
	} {
		t.Run(name, func(t *testing.T) {
			store, _ := newTestStore(t)
			p := contractPair()
			tc.edit(&p)
			rows := computeWith(t, store, p)
			if len(rows) != len(tc.want) {
				t.Fatalf("rows: %+v", rows)
			}
			for src, reason := range tc.want {
				if r := instance(t, rows, src); r.Reason != reason {
					t.Fatalf("%s: %+v", src, r)
				}
			}
		})
	}
}

// Stored sides are never replaced: an indexed registration keeps its block
// and time (registration_event), a used side keeps its nonce, and only the
// missing sides are confirmed from the contract.
func TestContractInitialKeepsStoredSides(t *testing.T) {
	store, _ := newTestStore(t)
	// N3 registration indexed (#69); Neo X registered before it.
	if err := store.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 900}, nil,
		datastore.TokenRegistrationWriteOps([]datastore.LifecycleObservation{registration("neo_n3", 900, "0xn3reg", regN3Time)}), nil); err != nil {
		t.Fatal(err)
	}
	rows := computeWith(t, store, contractPair())
	out, in := instance(t, rows, "neo_n3"), instance(t, rows, "neo_x")
	if out.Status != types.DirectionalSyncStatusSynced || out.SrcInitialEvidence != "registration_event" || *out.SrcBlockNumber != 900 ||
		out.DstInitialEvidence != "contract_state" || out.DstBlockNumber != nil {
		t.Fatalf("N3 -> Neo X: %+v", out)
	}
	if in.Status != types.DirectionalSyncStatusSynced || in.DstInitialEvidence != "registration_event" || *in.DstBlockNumber != 900 ||
		in.SrcInitialEvidence != "contract_state" || in.SrcObservedAt != nil {
		t.Fatalf("Neo X -> N3: %+v", in)
	}

	// A first deposit indexed on N3 while the Neo X deposit state still
	// reads 0: the relay is owed, not synced.
	deposit := &types.BridgeOperation{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, Nonce: 1, SourceChain: "neo_n3", DestinationChain: "neo_x",
		SourceBlockHeight: 950, SourceTxHash: "0xdeposit", Timestamp: regN3Time.Add(time.Hour), TokenContract: strp(regN3Token), DestTokenContract: strp(regNeoXToken),
		Root: strp("11" + zeroHexRoot[4:]), Status: types.StatusPending}
	writes, err := datastore.NewBridgeStateStore(store).BuildSourceStateWriteOps([]*types.BridgeOperation{deposit})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 950}, []*types.BridgeOperation{deposit}, writes, nil); err != nil {
		t.Fatal(err)
	}
	p := contractPair()
	p.NeoN3.ContractState.DepositState = types.ContractChainState{Nonce: 1, Root: "0x11" + zeroHexRoot[4:]}
	out = instance(t, computeWith(t, store, p), "neo_n3")
	if out.Status != types.DirectionalSyncStatusSourceAhead || *out.SrcNonce != 1 || out.SrcInitial || out.SrcInitialEvidence != "" ||
		out.DstInitialEvidence != "contract_state" {
		t.Fatalf("after the first deposit: %+v", out)
	}
}

// Health of an unpaused pair registered on N3 after #69 (indexed) and on
// Neo X before it (not indexed), with no operations: healthy once a fresh,
// consistent contract read confirms the Neo X sides; unknown while the read
// is stale, as stale evidence never confirms anything.
func TestHealthOfContractConfirmedPair(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stale  bool
		status types.OperationalStatus
		issues []string
	}{
		{"confirmed", false, types.OperationalHealthy, nil},
		{"stale read", true, types.OperationalUnknown, []string{"sync_state_missing", "sync_state_missing"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHealthFixture(t)
			if err := f.store.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 2400, UpdatedAt: t0}, nil,
				datastore.TokenRegistrationWriteOps([]datastore.LifecycleObservation{registration("neo_n3", 2300, "0xn3reg", regN3Time)}), nil); err != nil {
				t.Fatal(err)
			}
			p := contractPair()
			p.NeoN3.ContractState.Paused, p.NeoX.ContractState.Paused = false, false
			if tc.stale {
				p.NeoX.Read.Status, p.Consistency = "stale", "unknown"
			}
			f.m.sync.SetTokenPairs(func() []types.TokenPair { return []types.TokenPair{p} })
			expect(t, f.eval(), tc.status, tc.issues...)
		})
	}
}

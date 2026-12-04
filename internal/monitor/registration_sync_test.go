package monitor

// Real pair, synthetic chain positions: NEO, N3 0xef40…63f5 and Neo X
// 0xc287…828f (docs/fixtures/neox-token-register.json registers it on
// Neo X); the registration heights and times here are made up.

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

const (
	regN3Token   = "ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5"
	regNeoXToken = "0xc28736dc83f4fd43d6fb832Fd93c3eE7bB26828f"
)

var (
	regN3Time   = time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)
	regNeoXTime = time.Date(2026, 12, 4, 9, 5, 0, 0, time.UTC)
)

func registration(chain string, height uint64, tx string, at time.Time) datastore.LifecycleObservation {
	return datastore.LifecycleObservation{Fact: datastore.FactTokenRegistration,
		Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, SourceToken: regN3Token, DestinationToken: regNeoXToken},
		Evidence: datastore.LifecycleEvidence{Kind: "event", Chain: chain, BlockHeight: height, TxHash: tx, ObservedAt: at}}
}

func instance(t *testing.T, rows []types.DirectionalInstanceSync, src string) types.DirectionalInstanceSync {
	t.Helper()
	for _, r := range rows {
		if r.BridgeType == types.BridgeTypeToken && r.SrcChain == src {
			return r
		}
	}
	t.Fatalf("no token instance from %s in %+v", src, rows)
	return types.DirectionalInstanceSync{}
}

// #69: once both chains' registrations are indexed, both directions of the
// pair are synced at nonce 0 with zero roots, each side flagged as the
// registration's initial state at its own chain's block and time. Before
// the other chain registers, that side is missing.
func TestRegisteredPairIsSyncedAtNonceZero(t *testing.T) {
	store, _ := newTestStore(t)
	sc := NewSyncComputer(datastore.NewBridgeStateStore(store), slog.Default())
	if err := store.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 900}, nil,
		datastore.TokenRegistrationWriteOps([]datastore.LifecycleObservation{registration("neo_n3", 900, "0xn3reg", regN3Time)}), nil); err != nil {
		t.Fatal(err)
	}
	rows, err := sc.ComputeAll()
	if err != nil {
		t.Fatal(err)
	}
	if out := instance(t, rows, "neo_n3"); out.Status != types.DirectionalSyncStatusUnknown || out.Reason != types.DirectionalSyncReasonMissingState ||
		!out.SrcInitial || out.DstNonce != nil || *out.SrcBlockNumber != 900 {
		t.Fatalf("N3 registered only, N3 -> Neo X: %+v", out)
	}
	if in := instance(t, rows, "neo_x"); in.SrcNonce != nil || !in.DstInitial || *in.DstBlockNumber != 900 || !in.DstObservedAt.Equal(regN3Time) {
		t.Fatalf("N3 registered only, Neo X -> N3: %+v", in)
	}

	if err := store.SaveNeoXCheckpoint(&types.IndexerState{Chain: "neo_x", LastBlockHeight: 5000}, nil,
		datastore.TokenRegistrationWriteOps([]datastore.LifecycleObservation{registration("neo_x", 5000, "0xneoxreg", regNeoXTime)}), nil, nil); err != nil {
		t.Fatal(err)
	}
	if rows, err = sc.ComputeAll(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		src                string
		srcBlock, dstBlock uint64
		srcTime, dstTime   time.Time
	}{
		{"neo_n3", 900, 5000, regN3Time, regNeoXTime},
		{"neo_x", 5000, 900, regNeoXTime, regN3Time},
	} {
		r := instance(t, rows, tc.src)
		if r.Status != types.DirectionalSyncStatusSynced || r.Reason != types.DirectionalSyncReasonSynced || *r.DeltaNonce != 0 ||
			*r.SrcNonce != 0 || *r.DstNonce != 0 || *r.SrcRoot != strings.Repeat("0", 64) || *r.DstRoot != *r.SrcRoot ||
			!r.SrcInitial || !r.DstInitial || r.SrcSynthetic || r.DstSynthetic ||
			*r.SrcBlockNumber != tc.srcBlock || *r.DstBlockNumber != tc.dstBlock || !r.SrcObservedAt.Equal(tc.srcTime) || !r.DstObservedAt.Equal(tc.dstTime) {
			t.Fatalf("%s: %+v", tc.src, r)
		}
		if !strings.EqualFold(strings.TrimPrefix(*r.SrcToken, "0x"), strings.TrimPrefix(map[string]string{"neo_n3": regN3Token, "neo_x": regNeoXToken}[tc.src], "0x")) {
			t.Fatalf("%s source token %s", tc.src, *r.SrcToken)
		}
	}

	// The first deposit raises the N3 source above the registration, and a
	// replayed registration never lowers it.
	deposit := &types.BridgeOperation{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, Nonce: 1, SourceChain: "neo_n3", DestinationChain: "neo_x",
		SourceBlockHeight: 950, SourceTxHash: "0xdeposit", Timestamp: regN3Time.Add(time.Hour), TokenContract: strp(regN3Token), DestTokenContract: strp(strings.ToLower(strings.TrimPrefix(regNeoXToken, "0x"))),
		Root: strp(strings.Repeat("1", 64)), Status: types.StatusPending}
	writes, err := datastore.NewBridgeStateStore(store).BuildSourceStateWriteOps([]*types.BridgeOperation{deposit})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 950}, []*types.BridgeOperation{deposit}, writes, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 960}, nil,
		datastore.TokenRegistrationWriteOps([]datastore.LifecycleObservation{registration("neo_n3", 900, "0xn3reg", regN3Time)}), nil); err != nil {
		t.Fatal(err)
	}
	if rows, err = sc.ComputeAll(); err != nil {
		t.Fatal(err)
	}
	if out := instance(t, rows, "neo_n3"); out.Status != types.DirectionalSyncStatusSourceAhead || *out.SrcNonce != 1 || out.SrcInitial || !out.DstInitial || *out.SrcBlockNumber != 950 {
		t.Fatalf("after the first deposit: %+v", out)
	}
}

func strp(s string) *string { return &s }

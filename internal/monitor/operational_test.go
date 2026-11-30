package monitor

// Synthetic test data: chain tips, indexer checkpoints, bridge states,
// operations and pause events are constructed for the health rules.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

type healthFixture struct {
	t       *testing.T
	store   *datastore.Store
	opStore *datastore.OperationStore
	states  *datastore.BridgeStateStore
	pause   *PauseDetector
	m       *OperationalHealthMonitor
	clock   time.Time
	tips    map[string]uint64
	tipErr  map[string]error
}

var t0 = time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)

func newHealthFixture(t *testing.T) *healthFixture {
	store, opStore := newTestStore(t)
	f := &healthFixture{t: t, store: store, opStore: opStore, states: datastore.NewBridgeStateStore(store), pause: NewPauseDetector(store, nil),
		clock: t0, tips: map[string]uint64{"neo_n3": 2400, "neo_x": 1200}, tipErr: map[string]error{}}
	tip := func(chain string) ChainTip {
		return func(context.Context) (uint64, error) { return f.tips[chain], f.tipErr[chain] }
	}
	f.m = NewOperationalHealthMonitor(store, opStore, NewSyncComputer(f.states, nil), f.pause,
		map[string]ChainTip{"neo_n3": tip("neo_n3"), "neo_x": tip("neo_x")},
		OperationalHealthConfig{Interval: 30 * time.Second, RPCFailureWindow: 2 * time.Minute, StallWindow: 5 * time.Minute, RelayWindow: 30 * time.Minute}, nil)
	f.m.now = func() time.Time { return f.clock }
	f.m.started = t0.Add(-time.Hour)
	f.indexed("neo_n3", 2400, t0)
	f.indexed("neo_x", 1200, t0)
	for _, bt := range []types.BridgeType{types.BridgeTypeNative, types.BridgeTypeMessage} {
		for _, dir := range []types.Direction{types.DirectionDeposit, types.DirectionWithdrawal} {
			f.state(bt, dir, nil, nil, 5, 5, "0xaa", "0xaa")
		}
	}
	return f
}

func (f *healthFixture) indexed(chain string, height uint64, at time.Time) {
	f.t.Helper()
	if err := f.store.SaveIndexerState(&types.IndexerState{Chain: chain, LastBlockHeight: height, UpdatedAt: at}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *healthFixture) state(bt types.BridgeType, dir types.Direction, srcToken, dstToken *string, src, dst uint64, srcRoot, dstRoot string) string {
	f.t.Helper()
	s, d := chainsOf(dir)
	id := datastore.BuildInstanceID(string(bt), s, d, srcToken, dstToken)
	if err := f.states.SaveBridgeState(&types.DirectionalBridgeState{InstanceID: id, BridgeType: bt, SrcChain: s, DstChain: d, SrcToken: srcToken, DstToken: dstToken,
		SourceState: &types.ChainState{Nonce: src, Root: &srcRoot}, DestState: &types.ChainState{Nonce: dst, Root: &dstRoot}}); err != nil {
		f.t.Fatal(err)
	}
	return id
}

// proveCoverage records a verified, handed-off recovery of chain through
// its current checkpoint, so absent destination evidence there is proven.
func (f *healthFixture) proveCoverage(chain string, through uint64) {
	f.t.Helper()
	paths := append(datastore.BaseRecoveryPaths(chain), "transactions", "claims")
	if err := f.opStore.BeginRecovery(datastore.RecoveryManifest{Chain: chain, WatchedContracts: []string{"bridge"}, ImplementationRanges: []string{"v1"},
		RequiredPaths: paths, TargetHeight: through, TargetHash: "t", NextHeight: 0}); err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.opStore.CommitRecoveryRange(datastore.RecoveryRange{Chain: chain, From: 0, To: through, ToHash: "t", VerifiedPaths: paths}, datastore.RecoveryBatch{}); err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.opStore.MarkRecoveryHandoff(chain, 0); err != nil {
		f.t.Fatal(err)
	}
}

func (f *healthFixture) eval() types.OperationalHealth {
	f.t.Helper()
	f.m.Evaluate(context.Background())
	return f.m.Snapshot()
}

func codes(h types.OperationalHealth) []string {
	var out []string
	for _, i := range h.Issues {
		out = append(out, i.Code)
	}
	return out
}

func expect(t *testing.T, h types.OperationalHealth, status types.OperationalStatus, issueCodes ...string) {
	t.Helper()
	if h.OverallStatus != status || !slices.Equal(codes(h), issueCodes) {
		b, _ := json.MarshalIndent(h, "", " ")
		t.Fatalf("got %s %v, want %s %v\n%s", h.OverallStatus, codes(h), status, issueCodes, b)
	}
}

func TestHealthStartupAndHealthyBaseline(t *testing.T) {
	f := newHealthFixture(t)
	start := f.m.Snapshot()
	if start.OverallStatus != types.OperationalUnknown || start.CheckedAt != nil || start.Sync != nil || len(start.Issues) != 0 {
		t.Fatalf("startup: %+v", start)
	}
	h := f.eval()
	expect(t, h, types.OperationalHealthy)
	if h.CheckedAt == nil || !h.CheckedAt.Equal(t0) || h.Sync.Counts != (types.SyncCounts{Total: 4, Synced: 4}) {
		t.Fatalf("baseline: %+v", h)
	}
	for _, chain := range healthChains {
		if c := h.Chains[chain]; c.Indexing != "current" || c.RPCStatus != "reachable" || *c.Gap != 0 {
			t.Fatalf("%s: %+v", chain, c)
		}
	}
	// Pause state never observed: unknown (null), and the directions count as open.
	for _, b := range h.Bridges {
		for _, d := range b.Directions {
			if d.Paused != nil {
				t.Fatalf("unobserved pause reported: %+v", b)
			}
		}
	}
}

// Idle at the tip and catching up are not stalls; a tip ahead with no
// progress past the window is, and a restart does not count as one.
func TestHealthIndexingProgress(t *testing.T) {
	f := newHealthFixture(t)
	f.clock = t0.Add(time.Hour) // no progress for an hour, but at the tip
	expect(t, f.eval(), types.OperationalHealthy)

	// A new block after a long idle period is not a stall: the window
	// starts when the tip moves ahead.
	f.tips["neo_x"] = 1202
	expect(t, f.eval(), types.OperationalHealthy)
	f.tips["neo_x"] = 1200

	f.tips["neo_x"] = 1300
	f.indexed("neo_x", 1250, f.clock) // advancing, 50 behind
	h := f.eval()
	expect(t, h, types.OperationalHealthy)
	if c := h.Chains["neo_x"]; c.Indexing != "catching_up" || *c.Gap != 50 || !c.LastProgressAt.Equal(f.clock) {
		t.Fatalf("catching up: %+v", c)
	}

	f.clock = f.clock.Add(6 * time.Minute) // no further progress
	h = f.eval()
	expect(t, h, types.OperationalUnhealthy, "indexer_stalled")
	if h.Chains["neo_x"].Indexing != "stalled" || !h.Issues[0].Since.Equal(t0.Add(time.Hour)) || h.Issues[0].Chain != "neo_x" {
		t.Fatalf("stalled: %+v", h)
	}

	// After a restart, the stale checkpoint time is not a stall yet.
	f.m.started = f.clock
	f.m.chains = map[string]*chainTrack{}
	expect(t, f.eval(), types.OperationalHealthy)
	f.clock = f.clock.Add(6 * time.Minute)
	expect(t, f.eval(), types.OperationalUnhealthy, "indexer_stalled")
}

func TestHealthRPCFailureWindow(t *testing.T) {
	f := newHealthFixture(t)
	f.tipErr["neo_n3"] = errors.New("connection refused")
	h := f.eval()
	expect(t, h, types.OperationalUnknown, "tip_unavailable")
	if c := h.Chains["neo_n3"]; c.RPCStatus != "unreachable" || c.TipHeight != nil || c.Gap != nil || c.Indexing != "unavailable" || c.IndexedHeight == nil {
		t.Fatalf("unreachable chain: %+v", c)
	}
	f.clock = t0.Add(3 * time.Minute)
	expect(t, f.eval(), types.OperationalUnhealthy, "rpc_unavailable")
	f.tipErr["neo_n3"] = nil
	expect(t, f.eval(), types.OperationalHealthy)
}

// Paused directions stay visible; their failures do not affect the
// verdict unless an open direction is affected too.
func TestHealthPauseHandling(t *testing.T) {
	f := newHealthFixture(t)
	a, b := "0xa1", "0xb1"
	f.state(types.BridgeTypeToken, types.DirectionDeposit, &a, &b, 7, 7, "0x01", "0x02") // root mismatch
	f.pause.UpdatePause(types.BridgeTypeToken, true, "deposits")
	h := f.eval()
	expect(t, h, types.OperationalHealthy)
	if h.Sync.Counts.RootMismatch != 1 || len(h.Sync.Worst.RootMismatches) != 1 {
		t.Fatalf("paused mismatch hidden from sync: %+v", h.Sync)
	}
	if p := h.Bridges[1].Directions[0].Paused; p == nil || !*p {
		t.Fatalf("token deposits pause: %+v", h.Bridges[1])
	}
	f.pause.UpdatePause(types.BridgeTypeToken, false, "deposits")
	expect(t, f.eval(), types.OperationalUnhealthy, "root_mismatch")

	// Every direction confirmed paused: paused, even with a chain failure.
	g := newHealthFixture(t)
	g.pause.UpdatePause("", true, "all")
	g.pause.UpdatePause(types.BridgeTypeMessage, true, "all")
	g.tipErr["neo_x"] = errors.New("down")
	g.clock = t0.Add(time.Hour)
	expect(t, g.eval(), types.OperationalPaused)
	// One direction open again: the chain failure affects it.
	g.pause.UpdatePause(types.BridgeTypeMessage, false, "sending")
	g.clock = g.clock.Add(3 * time.Minute)
	expect(t, g.eval(), types.OperationalUnhealthy, "rpc_unavailable")
}

func TestHealthSyncConditions(t *testing.T) {
	f := newHealthFixture(t)
	a, b, c := "0xa1", "0xb1", "0xc1"
	// Same nonce on two token pairs: separate instances.
	ok := f.state(types.BridgeTypeToken, types.DirectionDeposit, &a, &b, 9, 9, "0x01", "0x01")
	bad := f.state(types.BridgeTypeToken, types.DirectionDeposit, &a, &c, 9, 10, "0x01", "0x01") // destination ahead
	h := f.eval()
	expect(t, h, types.OperationalUnhealthy, "destination_ahead")
	if h.Issues[0].InstanceID != bad || h.Sync.Counts != (types.SyncCounts{Total: 6, Synced: 5, Unknown: 1}) {
		t.Fatalf("destination ahead: %+v %+v (ok %s)", h.Issues, h.Sync.Counts, ok)
	}

	// Operated native/message directions without any stored state count as unknown.
	g := newHealthFixture(t)
	g.states = datastore.NewBridgeStateStore(newMonitorTestStore(t))
	g.m.sync = NewSyncComputer(g.states, nil)
	h = g.eval()
	if h.Sync.Counts != (types.SyncCounts{Total: 4, Unknown: 4}) || h.OverallStatus != types.OperationalUnknown || h.Issues[0].Code != "sync_state_missing" {
		t.Fatalf("missing operated state: %+v %v", h.Sync.Counts, codes(h))
	}
}

func TestHealthRelayWindow(t *testing.T) {
	f := newHealthFixture(t)
	id := f.state(types.BridgeTypeNative, types.DirectionDeposit, nil, nil, 8, 5, "0x08", "0x05")
	h := f.eval()
	expect(t, h, types.OperationalHealthy) // within the relay window: visible in sync only
	if h.Sync.Counts.SourceAhead != 1 || h.Sync.Worst.ByDeltaNonce[0].InstanceID != id || *h.Sync.Worst.ByDeltaNonce[0].DeltaNonce != 3 {
		t.Fatalf("sync: %+v", h.Sync)
	}
	// Past the window, but the latest relay may lie in unproven destination
	// history: no relay-delay conclusion.
	f.clock = t0.Add(31 * time.Minute)
	expect(t, f.eval(), types.OperationalUnknown, "relay_assessment_unavailable")
	f.proveCoverage("neo_x", 1200)
	h = f.eval()
	expect(t, h, types.OperationalDegraded, "relay_delayed")
	if !h.Issues[0].Since.Equal(t0) {
		t.Fatalf("since: %v", h.Issues[0].Since)
	}
	// The relay advanced (destination nonce moved): the window restarts.
	f.state(types.BridgeTypeNative, types.DirectionDeposit, nil, nil, 9, 7, "0x09", "0x07")
	expect(t, f.eval(), types.OperationalHealthy)
	// Destination indexing behind its tip: relay delay cannot be assessed.
	f.clock = f.clock.Add(31 * time.Minute)
	f.tips["neo_x"] = 1300
	f.indexed("neo_x", 1250, f.clock)
	expect(t, f.eval(), types.OperationalUnknown, "relay_assessment_unavailable")
}

// Arrived operations awaiting a claim are never stuck; without arrival
// evidence, absence counts only with proven destination coverage.
func TestHealthStuckClassification(t *testing.T) {
	f := newHealthFixture(t)
	save := func(bt types.BridgeType, dir types.Direction, nonce uint64) types.BridgeOperation {
		src, dst := chainsOf(dir)
		op := types.BridgeOperation{BridgeType: bt, Direction: dir, Nonce: nonce, SourceChain: src, DestinationChain: dst, SourceTxHash: fmt.Sprint("tx", nonce),
			Timestamp: t0.Add(-2 * time.Hour), Status: types.StatusStuck}
		if err := f.opStore.SaveOperation(&op); err != nil {
			t.Fatal(err)
		}
		return op
	}
	save(types.BridgeTypeNative, types.DirectionDeposit, 1)
	arrived := save(types.BridgeTypeNative, types.DirectionDeposit, 2)
	save(types.BridgeTypeMessage, types.DirectionWithdrawal, 3) // existing exclusion
	ev := datastore.LifecycleEvidence{Kind: "event", Chain: "neo_x", Contract: "bridge", BlockHeight: 50, BlockHash: "b50", TxHash: "relay", ObservedAt: t0, Position: "1",
		Payload: json.RawMessage(`{"root":"r"}`)}
	if err := f.opStore.ApplyLifecycleObservations([]datastore.LifecycleObservation{{Identity: datastore.OperationIdentity{BridgeType: arrived.BridgeType,
		Direction: arrived.Direction, Nonce: arrived.Nonce}, Fact: datastore.FactSettlement, Evidence: ev}}); err != nil {
		t.Fatal(err)
	}
	h := f.eval()
	expect(t, h, types.OperationalUnknown, "stuck_unverified")
	if n := h.Bridges[0]; n.Stuck != 0 || n.StuckUnverified != 1 || h.Bridges[2].Stuck+h.Bridges[2].StuckUnverified != 0 {
		t.Fatalf("unproven coverage: %+v", h.Bridges)
	}

	// Proven Neo X coverage: the operation without arrival is stuck.
	f.proveCoverage("neo_x", 1200)
	h = f.eval()
	expect(t, h, types.OperationalDegraded, "operations_stuck")
	if n := h.Bridges[0]; n.Stuck != 1 || n.StuckUnverified != 0 {
		t.Fatalf("proven coverage: %+v", n)
	}
}

// unhealthy before degraded before unknown; the list is capped with the
// full count, and offenders are ordered deterministically.
func TestHealthPrecedenceCapsAndOrdering(t *testing.T) {
	f := newHealthFixture(t)
	src := "0x01"
	for i := 0; i < 25; i++ {
		dst := fmt.Sprintf("0x%02x", 0x10+i)
		f.state(types.BridgeTypeToken, types.DirectionWithdrawal, &src, &dst, 4, 4, "0xaa", "0xbb") // root mismatch
	}
	for i := 0; i < 12; i++ {
		dst := fmt.Sprintf("0x%02x", 0x60+i)
		f.state(types.BridgeTypeToken, types.DirectionDeposit, &src, &dst, uint64(10+i%3), 1, "0xaa", "0xbb")
	}
	f.tipErr["neo_n3"] = errors.New("down") // unknown within the window
	h := f.eval()
	if h.OverallStatus != types.OperationalUnhealthy || h.IssueCount != 26 || len(h.Issues) != 20 || h.Issues[19].Code != "root_mismatch" ||
		codes(h)[0] != "root_mismatch" {
		t.Fatalf("precedence/cap: %s %d %v", h.OverallStatus, h.IssueCount, codes(h))
	}
	if h.Sync.Counts.RootMismatch != 25 || len(h.Sync.Worst.RootMismatches) != 10 || len(h.Sync.Worst.ByDeltaNonce) != 10 {
		t.Fatalf("offender caps: %+v", h.Sync.Counts)
	}
	for i := 1; i < 10; i++ {
		p, c := h.Sync.Worst.ByDeltaNonce[i-1], h.Sync.Worst.ByDeltaNonce[i]
		if *p.DeltaNonce < *c.DeltaNonce || *p.DeltaNonce == *c.DeltaNonce && p.InstanceID > c.InstanceID {
			t.Fatalf("byDeltaNonce order: %+v", h.Sync.Worst.ByDeltaNonce)
		}
		if h.Sync.Worst.RootMismatches[i-1].InstanceID > h.Sync.Worst.RootMismatches[i].InstanceID {
			t.Fatal("rootMismatches order")
		}
	}
	if h.Sync.Worst.ByDeltaNonce[0].SrcToken == nil || *h.Sync.Worst.ByDeltaNonce[0].DeltaNonce != 11 {
		t.Fatalf("token identity or delta: %+v", h.Sync.Worst.ByDeltaNonce[0])
	}

	// Without the critical ones: degraded outranks unknown.
	g := newHealthFixture(t)
	g.state(types.BridgeTypeNative, types.DirectionDeposit, nil, nil, 8, 5, "0x08", "0x05")
	g.clock = t0.Add(31 * time.Minute)
	g.proveCoverage("neo_x", 1200)
	g.m.relay = map[string]relayTrack{datastore.BuildInstanceID("native", "neo_n3", "neo_x", nil, nil): {since: t0, dstNonce: 5}}
	g.tipErr["neo_n3"] = errors.New("down")
	expect(t, g.eval(), types.OperationalDegraded, "relay_delayed", "tip_unavailable")
}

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
	m       *OperationalHealthMonitor
	clock   time.Time
	tips    map[string]uint64
	tipErr  map[string]error
	// Contract pause flags per chain; token flags not listed read unpaused.
	flags     map[string]map[string]bool
	pauseDown map[string]bool // every flag of the chain unreadable
	tokenDown map[string]bool // token flags of the chain unreadable
}

var t0 = time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)

func newHealthFixture(t *testing.T) *healthFixture {
	store, opStore := newTestStore(t)
	f := &healthFixture{t: t, store: store, opStore: opStore, states: datastore.NewBridgeStateStore(store),
		clock: t0, tips: map[string]uint64{"neo_n3": 2400, "neo_x": 1200}, tipErr: map[string]error{},
		flags: map[string]map[string]bool{
			"neo_n3": {flagBridge: false, flagDeposits: false, flagNative: false, flagMessage: false, flagSending: false},
			"neo_x":  {flagBridge: false, flagWithdrawals: false, flagNative: false, flagMessage: false, flagSending: false},
		}, pauseDown: map[string]bool{}, tokenDown: map[string]bool{}}
	observer := func(chain string) ChainObserver {
		return ChainObserver{
			Tip: func(context.Context) (uint64, error) { return f.tips[chain], f.tipErr[chain] },
			Pauses: func(_ context.Context, tokens []string) map[string]bool {
				out := map[string]bool{}
				if f.pauseDown[chain] {
					return out
				}
				for k, v := range f.flags[chain] {
					out[k] = v
				}
				for _, tok := range tokens {
					if _, ok := out[tokenFlag(tok)]; !ok && !f.tokenDown[chain] {
						out[tokenFlag(tok)] = false
					}
				}
				return out
			},
		}
	}
	f.m = NewOperationalHealthMonitor(store, opStore, NewSyncComputer(f.states, nil),
		map[string]ChainObserver{"neo_n3": observer("neo_n3"), "neo_x": observer("neo_x")},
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
	return f.stateAt(bt, dir, srcToken, dstToken, src, dst, srcRoot, dstRoot, 0, 0)
}

// stateAt also sets the source and destination observation blocks.
func (f *healthFixture) stateAt(bt types.BridgeType, dir types.Direction, srcToken, dstToken *string, src, dst uint64, srcRoot, dstRoot string, srcBlock, dstBlock uint64) string {
	f.t.Helper()
	s, d := chainsOf(dir)
	id := datastore.BuildInstanceID(string(bt), s, d, srcToken, dstToken)
	if err := f.states.SaveBridgeState(&types.DirectionalBridgeState{InstanceID: id, BridgeType: bt, SrcChain: s, DstChain: d, SrcToken: srcToken, DstToken: dstToken,
		SourceState: &types.ChainState{Nonce: src, Root: &srcRoot, BlockNumber: srcBlock}, DestState: &types.ChainState{Nonce: dst, Root: &dstRoot, BlockNumber: dstBlock}}); err != nil {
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
	// Every flag of both chains was read unset: confirmed open.
	for _, b := range h.Bridges {
		for _, d := range b.Directions {
			if d.Paused == nil || *d.Paused || len(d.PausedBy)+len(d.PauseUnavailable) != 0 {
				t.Fatalf("pause state: %+v", b)
			}
		}
	}
}

// A restarted process has no memory of earlier pauses: the first check
// reads the flags again, so a pause set before the restart is reported.
func TestHealthPauseAfterRestart(t *testing.T) {
	f := newHealthFixture(t)
	f.flags["neo_x"][flagBridge] = true
	f.flags["neo_n3"][flagBridge] = true
	f.flags["neo_n3"][flagMessage] = true
	if s := f.m.Snapshot(); s.OverallStatus != types.OperationalUnknown || s.CheckedAt != nil {
		t.Fatalf("before the first check: %+v", s)
	}
	h := f.eval()
	expect(t, h, types.OperationalPaused)
	if d := h.Bridges[0].Directions[0]; !slices.Equal(d.PausedBy, []string{"neo_n3:bridge", "neo_x:bridge"}) {
		t.Fatalf("pausedBy: %+v", d)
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
	f.flags["neo_n3"][flagDeposits] = true                                               // N3 deposits paused: native and token deposits
	h := f.eval()
	expect(t, h, types.OperationalHealthy)
	if h.Sync.Counts.RootMismatch != 1 || len(h.Sync.Worst.RootMismatches) != 1 {
		t.Fatalf("paused mismatch hidden from sync: %+v", h.Sync)
	}
	if d := h.Bridges[1].Directions[0]; d.Paused == nil || !*d.Paused || !slices.Equal(d.PausedBy, []string{"neo_n3:deposits"}) {
		t.Fatalf("token deposits pause: %+v", h.Bridges[1])
	}
	if d := h.Bridges[2].Directions[0]; d.Paused == nil || *d.Paused {
		t.Fatalf("message deposits do not use the token bridge flag: %+v", d)
	}
	f.flags["neo_n3"][flagDeposits] = false
	expect(t, f.eval(), types.OperationalUnhealthy, "root_mismatch")

	// A destination-side pause (arrival blocked) pauses the direction too.
	f.flags["neo_x"][flagBridge] = true
	h = f.eval()
	expect(t, h, types.OperationalHealthy)
	if d := h.Bridges[1].Directions[0]; !slices.Equal(d.PausedBy, []string{"neo_x:bridge"}) {
		t.Fatalf("destination pause: %+v", d)
	}
	f.flags["neo_x"][flagBridge] = false

	// A token-pair flag pauses only that pair.
	f.flags["neo_x"][tokenFlag(b)] = true
	h = f.eval()
	expect(t, h, types.OperationalHealthy)
	id := datastore.BuildInstanceID("token", "neo_n3", "neo_x", &a, &b)
	if d := h.Bridges[1].Directions[0]; d.Paused == nil || *d.Paused || !slices.Equal(d.PausedInstances, []string{id}) {
		t.Fatalf("token pair pause: %+v", d)
	}
	f.flags["neo_x"][tokenFlag(b)] = false

	// Every direction confirmed paused: paused, even with a chain failure.
	g := newHealthFixture(t)
	g.flags["neo_n3"][flagBridge] = true
	g.flags["neo_n3"][flagMessage] = true
	g.tipErr["neo_x"] = errors.New("down")
	g.clock = t0.Add(time.Hour)
	expect(t, g.eval(), types.OperationalPaused)
	// Message directions open again: the chain failure affects them.
	g.flags["neo_n3"][flagMessage] = false
	g.clock = g.clock.Add(3 * time.Minute)
	expect(t, g.eval(), types.OperationalUnhealthy, "rpc_unavailable")
}

// Unreadable flags are not confirmation of either state; each chain's
// flags are read independently, so one chain's set flag still pauses.
func TestHealthPauseObservationFailures(t *testing.T) {
	f := newHealthFixture(t)
	f.pauseDown["neo_n3"] = true
	h := f.eval()
	expect(t, h, types.OperationalUnknown, slices.Repeat([]string{"pause_unavailable"}, 6)...)
	if d := h.Bridges[0].Directions[0]; d.Paused != nil || !slices.Contains(d.PauseUnavailable, "neo_n3:deposits") {
		t.Fatalf("unavailable: %+v", d)
	}
	// Unavailable counts as open: a failure still affects the verdict.
	f.clock = t0.Add(3 * time.Minute)
	f.tipErr["neo_x"] = errors.New("down")
	f.eval()
	f.clock = f.clock.Add(3 * time.Minute)
	if h := f.eval(); h.OverallStatus != types.OperationalUnhealthy || h.Issues[0].Code != "rpc_unavailable" {
		t.Fatalf("failure in unknown-pause directions: %v", codes(h))
	}
	f.tipErr["neo_x"] = nil

	// Neo X flags set: native and token directions are paused although N3 is unreadable.
	f.flags["neo_x"][flagBridge] = true
	h = f.eval()
	if d := h.Bridges[0].Directions[1]; d.Paused == nil || !*d.Paused {
		t.Fatalf("independent chain pause: %+v", d)
	}
	expect(t, h, types.OperationalUnknown, "pause_unavailable", "pause_unavailable")

	// Unreadable token-pair flags: the pair is reported, the bridge direction is not.
	g := newHealthFixture(t)
	a, b := "0xa1", "0xb1"
	id := g.state(types.BridgeTypeToken, types.DirectionWithdrawal, &a, &b, 3, 3, "0x01", "0x01")
	g.tokenDown["neo_n3"] = true
	h = g.eval()
	expect(t, h, types.OperationalUnknown, "pause_unavailable")
	if h.Issues[0].InstanceID != id || h.Bridges[1].Directions[1].Paused == nil {
		t.Fatalf("token pause unavailable: %+v", h.Issues[0])
	}
}

// Destination ahead is critical only when the source evidence is complete
// (indexed to the tip, and proven or live-observed) on two consecutive checks.
func TestHealthDestinationAhead(t *testing.T) {
	f := newHealthFixture(t)
	a, b, c := "0xa1", "0xb1", "0xc1"
	// Same nonce on two token pairs: separate instances.
	f.state(types.BridgeTypeToken, types.DirectionDeposit, &a, &b, 9, 9, "0x01", "0x01")
	// The source observation predates live indexing in this process: it may be stale.
	bad := f.stateAt(types.BridgeTypeToken, types.DirectionDeposit, &a, &c, 9, 10, "0x01", "0x01", 2000, 1100)
	h := f.eval()
	expect(t, h, types.OperationalUnknown, "destination_ahead_unverified")
	if h.Issues[0].InstanceID != bad || h.Sync.Counts != (types.SyncCounts{Total: 6, Synced: 5, Unknown: 1}) {
		t.Fatalf("destination ahead: %+v %+v", h.Issues, h.Sync.Counts)
	}
	expect(t, f.eval(), types.OperationalUnknown, "destination_ahead_unverified")

	// Source state observed by live indexing in this process (above the
	// first-seen checkpoint 2400): verified on the second consecutive check.
	g := newHealthFixture(t)
	expect(t, g.eval(), types.OperationalHealthy)
	g.indexed("neo_n3", 2500, t0)
	g.tips["neo_n3"] = 2500
	g.stateAt(types.BridgeTypeToken, types.DirectionDeposit, &a, &c, 9, 10, "0x01", "0x01", 2450, 1100)
	expect(t, g.eval(), types.OperationalUnknown, "destination_ahead_unverified")
	expect(t, g.eval(), types.OperationalUnhealthy, "destination_ahead")

	// The source chain behind its tip: its observation may be stale.
	g.tips["neo_n3"] = 2600
	expect(t, g.eval(), types.OperationalUnknown, "destination_ahead_unverified")
	// Incomplete, then complete: the first complete check is not enough.
	g.tips["neo_n3"] = 2500
	expect(t, g.eval(), types.OperationalUnknown, "destination_ahead_unverified")
	expect(t, g.eval(), types.OperationalUnhealthy, "destination_ahead")

	// Proven source coverage verifies an older source observation.
	k := newHealthFixture(t)
	k.stateAt(types.BridgeTypeToken, types.DirectionDeposit, &a, &c, 9, 10, "0x01", "0x01", 2000, 1100)
	k.proveCoverage("neo_n3", 2400)
	k.eval()
	expect(t, k.eval(), types.OperationalUnhealthy, "destination_ahead")
	// Resolved, then seen again: unverified on its first check.
	k.stateAt(types.BridgeTypeToken, types.DirectionDeposit, &a, &c, 10, 10, "0x01", "0x01", 2000, 1100)
	expect(t, k.eval(), types.OperationalHealthy)
	k.stateAt(types.BridgeTypeToken, types.DirectionDeposit, &a, &c, 10, 11, "0x01", "0x01", 2000, 1100)
	expect(t, k.eval(), types.OperationalUnknown, "destination_ahead_unverified")
}

// Equal nonces with one root missing: unknown, not a critical mismatch.
func TestHealthMissingRoot(t *testing.T) {
	f := newHealthFixture(t)
	root := "0x05"
	id := datastore.BuildInstanceID("native", "neo_n3", "neo_x", nil, nil)
	if err := f.states.SaveBridgeState(&types.DirectionalBridgeState{InstanceID: id, BridgeType: types.BridgeTypeNative, SrcChain: "neo_n3", DstChain: "neo_x",
		SourceState: &types.ChainState{Nonce: 5}, DestState: &types.ChainState{Nonce: 5, Root: &root}}); err != nil {
		t.Fatal(err)
	}
	expect(t, f.eval(), types.OperationalUnknown, "sync_root_unavailable")
}

func TestHealthMissingOperatedState(t *testing.T) {
	// Operated native/message directions without any stored state count as unknown.
	g := newHealthFixture(t)
	g.states = datastore.NewBridgeStateStore(newMonitorTestStore(t))
	g.m.sync = NewSyncComputer(g.states, nil)
	h := g.eval()
	if h.Sync.Counts != (types.SyncCounts{Total: 4, Unknown: 4}) || h.OverallStatus != types.OperationalUnknown || h.Issues[0].Code != "sync_state_missing" {
		t.Fatalf("missing operated state: %+v %v", h.Sync.Counts, codes(h))
	}
}

// Relay delay: no destination progress for the relay window while the
// source stays ahead, judged only on destination evidence that is complete
// through its tip.
func TestHealthRelayWindow(t *testing.T) {
	f := newHealthFixture(t)
	id := f.state(types.BridgeTypeNative, types.DirectionDeposit, nil, nil, 8, 5, "0x08", "0x05")
	h := f.eval()
	expect(t, h, types.OperationalHealthy) // within the relay window: visible in sync only
	if h.Sync.Counts.SourceAhead != 1 || h.Sync.Worst.ByDeltaNonce[0].InstanceID != id || *h.Sync.Worst.ByDeltaNonce[0].DeltaNonce != 3 {
		t.Fatalf("sync: %+v", h.Sync)
	}
	// Past the window, but the destination state predates live indexing in
	// this process and coverage is unproven: a later relay may be unindexed.
	f.clock = t0.Add(31 * time.Minute)
	expect(t, f.eval(), types.OperationalUnknown, "relay_assessment_unavailable")
	f.proveCoverage("neo_x", 1200)
	h = f.eval()
	expect(t, h, types.OperationalDegraded, "relay_delayed")
	if !h.Issues[0].Since.Equal(t0) {
		t.Fatalf("since: %v", h.Issues[0].Since)
	}
	// The destination advanced: the window restarts, though the source is still ahead.
	f.state(types.BridgeTypeNative, types.DirectionDeposit, nil, nil, 9, 7, "0x09", "0x07")
	expect(t, f.eval(), types.OperationalHealthy)
	// Destination indexing behind its tip: relay delay cannot be assessed.
	f.clock = f.clock.Add(31 * time.Minute)
	f.tips["neo_x"] = 1300
	f.indexed("neo_x", 1250, f.clock)
	expect(t, f.eval(), types.OperationalUnknown, "relay_assessment_unavailable")

	// Without proven coverage, a destination state observed by live
	// indexing in this process (above its first-seen checkpoint) is complete.
	g := newHealthFixture(t)
	g.stateAt(types.BridgeTypeNative, types.DirectionWithdrawal, nil, nil, 8, 5, "0x08", "0x05", 1100, 2300)
	expect(t, g.eval(), types.OperationalHealthy)
	g.indexed("neo_n3", 2410, g.clock)
	g.tips["neo_n3"] = 2410
	g.stateAt(types.BridgeTypeNative, types.DirectionWithdrawal, nil, nil, 9, 6, "0x09", "0x06", 1100, 2405)
	g.clock = t0.Add(20 * time.Minute)
	expect(t, g.eval(), types.OperationalHealthy) // progress: the window restarted
	g.clock = t0.Add(51 * time.Minute)
	expect(t, g.eval(), types.OperationalDegraded, "relay_delayed")
}

// Arrived operations are never relay-stuck, whatever their claim; without arrival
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
	message := save(types.BridgeTypeMessage, types.DirectionWithdrawal, 3) // arrived on N3, not executed
	ev := datastore.LifecycleEvidence{Kind: "event", Chain: "neo_x", Contract: "bridge", BlockHeight: 50, BlockHash: "b50", TxHash: "relay", ObservedAt: t0, Position: "1",
		Payload: json.RawMessage(`{"root":"r"}`)}
	n3ev := ev
	n3ev.Chain, n3ev.Kind = "neo_n3", "notification"
	if err := f.opStore.ApplyLifecycleObservations([]datastore.LifecycleObservation{
		{Identity: datastore.OperationIdentity{BridgeType: arrived.BridgeType, Direction: arrived.Direction, Nonce: arrived.Nonce}, Fact: datastore.FactSettlement, Evidence: ev},
		{Identity: datastore.OperationIdentity{BridgeType: message.BridgeType, Direction: message.Direction, Nonce: message.Nonce}, Fact: datastore.FactSettlement, Evidence: n3ev},
	}); err != nil {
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
	// The destination behind its tip: arrival may be in unindexed blocks.
	f.tips["neo_x"] = 1300
	f.indexed("neo_x", 1250, t0)
	expect(t, f.eval(), types.OperationalUnknown, "stuck_unverified")
	f.tips["neo_x"] = 1250
	// A legacy token record without both token contracts has no lifecycle
	// identity: its absent evidence proves nothing, even with proven coverage.
	tok := "0xa1"
	legacy := types.BridgeOperation{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, Nonce: 4, SourceChain: "neo_n3", DestinationChain: "neo_x",
		SourceTxHash: "tx4", TokenContract: &tok, Timestamp: t0.Add(-2 * time.Hour), Status: types.StatusStuck}
	if err := f.opStore.SaveOperation(&legacy); err != nil {
		t.Fatal(err)
	}
	h = f.eval()
	expect(t, h, types.OperationalDegraded, "operations_stuck", "stuck_unverified")
	if n := h.Bridges[1]; n.Stuck != 0 || n.StuckUnverified != 1 {
		t.Fatalf("legacy token record: %+v", n)
	}
	// A paused direction keeps its counts but no longer affects the verdict.
	f.flags["neo_n3"][flagDeposits] = true
	h = f.eval()
	expect(t, h, types.OperationalHealthy)
	if h.Bridges[0].Stuck != 1 || h.Bridges[1].StuckUnverified != 1 {
		t.Fatalf("paused counts: %+v", h.Bridges)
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

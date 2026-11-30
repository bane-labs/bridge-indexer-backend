package monitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// ChainTip reads a chain's current block height.
type ChainTip func(ctx context.Context) (uint64, error)

// OperationalHealthConfig holds the GET /health schedule and windows.
type OperationalHealthConfig struct {
	Interval         time.Duration // evaluation schedule
	RPCFailureWindow time.Duration // tip RPC failing this long: unhealthy
	StallWindow      time.Duration // tip ahead, no indexing progress this long: unhealthy
	RelayWindow      time.Duration // source ahead with no relay progress this long: degraded
}

const (
	maxHealthIssues = 20
	maxSyncOffender = 10
	// Neo X (about 9 s blocks, 3 s polling) and N3 (15 s blocks and polling)
	// indexers at the tip trail it by at most one block.
	tipLagBlocks = 1
)

var healthChains = []string{"neo_n3", "neo_x"}

var healthBridgeTypes = []types.BridgeType{types.BridgeTypeNative, types.BridgeTypeToken, types.BridgeTypeMessage}

// OperationalHealthMonitor evaluates operational health on a schedule and
// serves the latest snapshot (GET /health).
type OperationalHealthMonitor struct {
	store   *datastore.Store
	opStore *datastore.OperationStore
	sync    *SyncComputer
	pause   *PauseDetector
	tips    map[string]ChainTip
	cfg     OperationalHealthConfig
	logger  *slog.Logger
	now     func() time.Time
	started time.Time

	mu       sync.RWMutex
	snapshot *types.OperationalHealth

	// Evaluation state, only touched by Evaluate (serialized by evalMu).
	evalMu sync.Mutex
	chains map[string]*chainTrack
	relay  map[string]relayTrack
}

type chainTrack struct {
	height       uint64
	seen         bool
	progressAt   time.Time
	behindSince  *time.Time // first evaluation with the tip more than tipLagBlocks ahead
	failingSince *time.Time
}

type relayTrack struct {
	since    time.Time
	dstNonce uint64
}

func NewOperationalHealthMonitor(store *datastore.Store, opStore *datastore.OperationStore, sync *SyncComputer, pause *PauseDetector,
	tips map[string]ChainTip, cfg OperationalHealthConfig, logger *slog.Logger) *OperationalHealthMonitor {
	return &OperationalHealthMonitor{store: store, opStore: opStore, sync: sync, pause: pause, tips: tips, cfg: cfg, logger: logger,
		now: time.Now, started: time.Now(), chains: map[string]*chainTrack{}, relay: map[string]relayTrack{}}
}

// Run evaluates immediately and then on every interval until ctx ends.
func (m *OperationalHealthMonitor) Run(ctx context.Context) {
	ticker := time.NewTicker(m.cfg.Interval)
	defer ticker.Stop()
	for {
		m.Evaluate(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Snapshot returns the latest evaluation, or unknown before the first one.
func (m *OperationalHealthMonitor) Snapshot() types.OperationalHealth {
	if m != nil {
		m.mu.RLock()
		defer m.mu.RUnlock()
	}
	if m == nil || m.snapshot == nil {
		return types.OperationalHealth{APIVersion: "v1", OverallStatus: types.OperationalUnknown, Summary: "Waiting for the first health check.",
			Issues: []types.HealthIssue{}, Chains: map[string]types.ChainHealth{}, Bridges: []types.BridgeOperationalHealth{}}
	}
	return *m.snapshot
}

// Evaluate runs one check and stores its snapshot. A failed evaluation is
// stored as unknown.
func (m *OperationalHealthMonitor) Evaluate(ctx context.Context) {
	m.evalMu.Lock()
	defer m.evalMu.Unlock()
	now := m.now()
	h, err := m.evaluate(ctx, now)
	if err != nil {
		if m.logger != nil {
			m.logger.Error("Health evaluation failed", "error", err)
		}
		h = &types.OperationalHealth{APIVersion: "v1", Chains: map[string]types.ChainHealth{}, Bridges: []types.BridgeOperationalHealth{},
			Issues: []types.HealthIssue{{Code: "evaluation_failed", Severity: "unknown", Message: "Health evaluation failed: " + err.Error()}}}
		finish(h, false)
	}
	h.CheckedAt = &now
	m.mu.Lock()
	m.snapshot = h
	m.mu.Unlock()
}

var severityRank = map[string]int{"critical": 0, "warning": 1, "unknown": 2}

func finish(h *types.OperationalHealth, allPaused bool) {
	sort.SliceStable(h.Issues, func(i, j int) bool {
		a, b := h.Issues[i], h.Issues[j]
		if severityRank[a.Severity] != severityRank[b.Severity] {
			return severityRank[a.Severity] < severityRank[b.Severity]
		}
		return fmt.Sprintln(a.Code, a.Chain, a.BridgeType, a.Direction, a.InstanceID) < fmt.Sprintln(b.Code, b.Chain, b.BridgeType, b.Direction, b.InstanceID)
	})
	h.IssueCount = len(h.Issues)
	if len(h.Issues) > maxHealthIssues {
		h.Issues = h.Issues[:maxHealthIssues]
	}
	switch {
	case allPaused:
		h.OverallStatus, h.Summary = types.OperationalPaused, "All bridge directions are paused."
	case h.IssueCount == 0:
		h.OverallStatus, h.Summary = types.OperationalHealthy, "All open bridge directions are operating normally."
	default:
		h.OverallStatus = map[string]types.OperationalStatus{"critical": types.OperationalUnhealthy, "warning": types.OperationalDegraded, "unknown": types.OperationalUnknown}[h.Issues[0].Severity]
		h.Summary = h.Issues[0].Message
		if h.IssueCount > 1 {
			h.Summary += fmt.Sprintf(" (%d issues)", h.IssueCount)
		}
	}
}

func directionOf(srcChain string) types.Direction {
	if srcChain == "neo_x" {
		return types.DirectionWithdrawal
	}
	return types.DirectionDeposit
}

func chainsOf(dir types.Direction) (string, string) {
	if dir == types.DirectionWithdrawal {
		return "neo_x", "neo_n3"
	}
	return "neo_n3", "neo_x"
}

func (m *OperationalHealthMonitor) evaluate(ctx context.Context, now time.Time) (*types.OperationalHealth, error) {
	h := &types.OperationalHealth{APIVersion: "v1", Issues: []types.HealthIssue{}, Chains: map[string]types.ChainHealth{}}

	// Pause state: a direction is open unless a pause was observed for it.
	open := map[types.BridgeType]map[types.Direction]bool{}
	anyOpen := false
	for _, bt := range healthBridgeTypes {
		b := types.BridgeOperationalHealth{BridgeType: bt}
		open[bt] = map[types.Direction]bool{}
		for _, dir := range []types.Direction{types.DirectionDeposit, types.DirectionWithdrawal} {
			src, dst := chainsOf(dir)
			p := m.pause.Paused(bt, dir)
			b.Directions = append(b.Directions, types.DirectionHealth{SrcChain: src, DstChain: dst, Paused: p})
			open[bt][dir] = p == nil || !*p
			anyOpen = anyOpen || open[bt][dir]
		}
		h.Bridges = append(h.Bridges, b)
	}
	add := func(affects bool, issue types.HealthIssue) {
		if affects {
			h.Issues = append(h.Issues, issue)
		}
	}

	// Chains: every direction depends on both chains.
	indexing := map[string]string{}
	for _, chain := range healthChains {
		c, issues, err := m.chain(ctx, chain, now)
		if err != nil {
			return nil, err
		}
		h.Chains[chain] = c
		indexing[chain] = c.Indexing
		for _, i := range issues {
			add(anyOpen, i)
		}
	}

	// Absent destination evidence proves nothing without proven coverage.
	proven := map[string]bool{}
	for _, chain := range healthChains {
		c, err := m.opStore.DestinationCoverage(chain)
		if err != nil {
			return nil, err
		}
		proven[chain] = c.Proven
	}

	// Directional sync, reusing the per-instance classification.
	rows, err := m.sync.ComputeAll()
	if err != nil {
		return nil, err
	}
	rows = withOperatedInstances(rows)
	h.Sync = rollup(rows)
	seen := map[string]bool{}
	for _, r := range rows {
		dir := directionOf(r.SrcChain)
		isOpen := open[r.BridgeType][dir]
		issue := types.HealthIssue{BridgeType: r.BridgeType, Direction: dir, InstanceID: r.ID}
		switch {
		case r.Status == types.DirectionalSyncStatusRootMismatch:
			issue.Code, issue.Severity, issue.Message = "root_mismatch", "critical", "Source and destination roots differ at the same nonce."
			add(isOpen, issue)
		case r.Reason == types.DirectionalSyncReasonInvariantViolation:
			issue.Code, issue.Severity, issue.Message = "destination_ahead", "critical", "The destination nonce is ahead of the source nonce."
			add(isOpen, issue)
		case r.Reason == types.DirectionalSyncReasonMissingState:
			issue.Code, issue.Severity, issue.Message = "sync_state_missing", "unknown", "Source or destination state of this direction has not been observed."
			add(isOpen, issue)
		case r.Status == types.DirectionalSyncStatusSourceAhead:
			seen[r.ID] = true
			t, ok := m.relay[r.ID]
			if !ok || t.dstNonce != *r.DstNonce {
				t = relayTrack{since: now, dstNonce: *r.DstNonce} // first seen, or the relay advanced
				m.relay[r.ID] = t
			}
			if now.Sub(t.since) <= m.cfg.RelayWindow {
				break
			}
			since := t.since
			issue.Since = &since
			switch {
			case indexing[r.DstChain] != "current":
				issue.Code, issue.Severity, issue.Message = "relay_assessment_unavailable", "unknown", "The source nonce is ahead, but the destination chain is not indexed to its tip."
			case !proven[r.DstChain]:
				// The latest relay may lie in a destination range that was never indexed or only located (#46).
				issue.Code, issue.Severity, issue.Message = "relay_assessment_unavailable", "unknown", "The source nonce is ahead, but destination history coverage is not proven."
			default:
				issue.Code, issue.Severity, issue.Message = "relay_delayed", "warning", "The source nonce has stayed ahead of the destination past the relay window."
			}
			add(isOpen, issue)
		}
	}
	for id := range m.relay {
		if !seen[id] {
			delete(m.relay, id)
		}
	}

	// Operations.
	for i := range h.Bridges {
		b := &h.Bridges[i]
		bt := b.BridgeType
		pending := types.StatusPending
		if b.Pending, err = m.opStore.CountOperations(datastore.OperationFilter{BridgeType: &bt, Status: &pending}); err != nil {
			return nil, err
		}
		stuck, unverified, err := m.stuck(bt, proven)
		if err != nil {
			return nil, err
		}
		for _, dir := range []types.Direction{types.DirectionDeposit, types.DirectionWithdrawal} {
			b.Stuck += stuck[dir]
			b.StuckUnverified += unverified[dir]
			if n := stuck[dir]; n > 0 {
				add(open[bt][dir], types.HealthIssue{Code: "operations_stuck", Severity: "warning", BridgeType: bt, Direction: dir,
					Message: fmt.Sprintf("%d %s %s operations exceeded the stuck threshold without arriving.", n, bt, dir)})
			}
			if n := unverified[dir]; n > 0 {
				add(open[bt][dir], types.HealthIssue{Code: "stuck_unverified", Severity: "unknown", BridgeType: bt, Direction: dir,
					Message: fmt.Sprintf("%d %s %s operations exceeded the stuck threshold without arrival evidence; destination coverage is not proven, so relay delay cannot be assessed.", n, bt, dir)})
			}
		}
	}

	allPaused := !anyOpen
	finish(h, allPaused)
	return h, nil
}

// stuck classifies legacy stuck operations of bt by direction. Arrival
// evidence means the operation awaits a claim or execution and is not
// stuck; without it, the absence of arrival counts only where destination
// coverage is proven.
func (m *OperationalHealthMonitor) stuck(bt types.BridgeType, proven map[string]bool) (map[types.Direction]int, map[types.Direction]int, error) {
	status := types.StatusStuck
	ops, _, err := m.opStore.ListOperations(datastore.OperationFilter{BridgeType: &bt, Status: &status})
	if err != nil {
		return nil, nil, err
	}
	stuck, unverified := map[types.Direction]int{}, map[types.Direction]int{}
	for i := range ops {
		op := &ops[i]
		// Existing stuck rule: message withdrawals execute at the recipient's discretion.
		if op.BridgeType == types.BridgeTypeMessage && op.Direction == types.DirectionWithdrawal {
			continue
		}
		l, identified, err := m.opStore.LifecycleForOperation(op)
		if err != nil {
			return nil, nil, err
		}
		if l != nil && l.Settlement != nil {
			continue
		}
		_, dst := chainsOf(op.Direction)
		if proven[dst] && identified {
			stuck[op.Direction]++
		} else {
			unverified[op.Direction]++
		}
	}
	return stuck, unverified, nil
}

func (m *OperationalHealthMonitor) chain(ctx context.Context, chain string, now time.Time) (types.ChainHealth, []types.HealthIssue, error) {
	t := m.chains[chain]
	if t == nil {
		t = &chainTrack{}
		m.chains[chain] = t
	}
	c := types.ChainHealth{RPCStatus: "reachable", Indexing: "unavailable"}
	var issues []types.HealthIssue
	name := map[string]string{"neo_n3": "Neo N3", "neo_x": "Neo X"}[chain]

	var tip *uint64
	tipCtx, cancel := context.WithTimeout(ctx, min(m.cfg.Interval, 15*time.Second))
	height, err := m.tips[chain](tipCtx)
	cancel()
	if err == nil {
		tip, t.failingSince = &height, nil
	} else {
		c.RPCStatus = "unreachable"
		if t.failingSince == nil {
			t.failingSince = &now
		}
		since := *t.failingSince
		if now.Sub(since) > m.cfg.RPCFailureWindow {
			issues = append(issues, types.HealthIssue{Code: "rpc_unavailable", Severity: "critical", Chain: chain, Since: &since,
				Message: name + " chain tip RPC has been failing past the failure window."})
		} else {
			issues = append(issues, types.HealthIssue{Code: "tip_unavailable", Severity: "unknown", Chain: chain, Since: &since,
				Message: name + " chain tip is unavailable; indexing progress cannot be assessed yet."})
		}
	}
	c.TipHeight = tip

	state, err := m.store.GetIndexerState(chain)
	if errors.Is(err, datastore.ErrNotFound) {
		issues = append(issues, types.HealthIssue{Code: "indexer_unobserved", Severity: "unknown", Chain: chain, Message: name + " has no indexed height yet."})
		return c, issues, nil
	}
	if err != nil {
		return c, nil, err
	}
	if !t.seen || state.LastBlockHeight != t.height {
		t.seen, t.height, t.progressAt = true, state.LastBlockHeight, state.UpdatedAt
	}
	indexed, progress := state.LastBlockHeight, t.progressAt
	c.IndexedHeight, c.LastProgressAt = &indexed, &progress
	if tip == nil {
		return c, issues, nil
	}
	gap := uint64(0)
	if *tip > indexed {
		gap = *tip - indexed
	}
	c.Gap = &gap
	if gap <= tipLagBlocks {
		t.behindSince = nil
		c.Indexing = "current" // idle at the tip, however long ago the last block was
		return c, issues, nil
	}
	if t.behindSince == nil {
		t.behindSince = &now
	}
	// The stall window starts at the latest of the last progress, the tip
	// moving ahead, and this process start (an old checkpoint after a
	// restart is not a stall yet).
	ref := progress
	for _, at := range []time.Time{*t.behindSince, m.started} {
		if at.After(ref) {
			ref = at
		}
	}
	if now.Sub(ref) > m.cfg.StallWindow {
		c.Indexing = "stalled"
		issues = append(issues, types.HealthIssue{Code: "indexer_stalled", Severity: "critical", Chain: chain, Since: &ref,
			Message: name + " indexed height has not advanced while the chain tip is ahead."})
	} else {
		c.Indexing = "catching_up"
	}
	return c, issues, nil
}

// withOperatedInstances adds the always-operated native and message
// directions that have no stored state, as missing state.
func withOperatedInstances(rows []types.DirectionalInstanceSync) []types.DirectionalInstanceSync {
	have := map[string]bool{}
	for _, r := range rows {
		have[r.ID] = true
	}
	for _, bt := range []types.BridgeType{types.BridgeTypeNative, types.BridgeTypeMessage} {
		for _, dir := range []types.Direction{types.DirectionDeposit, types.DirectionWithdrawal} {
			src, dst := chainsOf(dir)
			id := datastore.BuildInstanceID(string(bt), src, dst, nil, nil)
			if !have[id] {
				rows = append(rows, types.DirectionalInstanceSync{ID: id, BridgeType: bt, SrcChain: src, DstChain: dst,
					Status: types.DirectionalSyncStatusUnknown, Reason: types.DirectionalSyncReasonMissingState})
			}
		}
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })
	return rows
}

func rollup(rows []types.DirectionalInstanceSync) *types.SyncRollup {
	r := &types.SyncRollup{Worst: types.SyncWorst{ByDeltaNonce: []types.SyncOffender{}, RootMismatches: []types.SyncOffender{}}}
	for _, row := range rows {
		r.Counts.Total++
		o := types.SyncOffender{InstanceID: row.ID, BridgeType: row.BridgeType, SrcChain: row.SrcChain, DstChain: row.DstChain,
			SrcToken: row.SrcToken, DstToken: row.DstToken, Status: row.Status, DeltaNonce: row.DeltaNonce, Reason: row.Reason}
		switch row.Status {
		case types.DirectionalSyncStatusSynced:
			r.Counts.Synced++
		case types.DirectionalSyncStatusSourceAhead:
			r.Counts.SourceAhead++
		case types.DirectionalSyncStatusRootMismatch:
			r.Counts.RootMismatch++
			r.Worst.RootMismatches = append(r.Worst.RootMismatches, o)
		default:
			r.Counts.Unknown++
		}
		if row.DeltaNonce != nil && *row.DeltaNonce > 0 {
			r.Worst.ByDeltaNonce = append(r.Worst.ByDeltaNonce, o)
		}
	}
	sort.SliceStable(r.Worst.ByDeltaNonce, func(i, j int) bool {
		a, b := r.Worst.ByDeltaNonce[i], r.Worst.ByDeltaNonce[j]
		if *a.DeltaNonce != *b.DeltaNonce {
			return *a.DeltaNonce > *b.DeltaNonce
		}
		return a.InstanceID < b.InstanceID
	})
	// rows are sorted by ID, so root mismatches already are.
	r.Worst.ByDeltaNonce = r.Worst.ByDeltaNonce[:min(len(r.Worst.ByDeltaNonce), maxSyncOffender)]
	r.Worst.RootMismatches = r.Worst.RootMismatches[:min(len(r.Worst.RootMismatches), maxSyncOffender)]
	return r
}

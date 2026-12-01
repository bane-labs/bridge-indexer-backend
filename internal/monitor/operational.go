package monitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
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
	// RelayAfter is the relay threshold per bridge type (the stuck
	// threshold): an operation not arrived by then is overdue or unverified.
	// Nil means no threshold: nothing counts as awaiting.
	RelayAfter func(types.BridgeType) time.Duration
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

// ChainObserver reads one chain through its RPC clients on each scheduled
// check: its tip and its bridge pause flags.
type ChainObserver struct {
	Tip    ChainTip
	Pauses PauseReader
}

// OperationalHealthMonitor evaluates operational health on a schedule and
// serves the latest snapshot (GET /health).
type OperationalHealthMonitor struct {
	store    *datastore.Store
	opStore  *datastore.OperationStore
	sync     *SyncComputer
	observer map[string]ChainObserver
	cfg      OperationalHealthConfig
	logger   *slog.Logger
	now      func() time.Time
	started  time.Time

	mu       sync.RWMutex
	snapshot *types.OperationalHealth

	// Evaluation state, only touched by Evaluate (serialized by evalMu).
	evalMu sync.Mutex
	chains map[string]*chainTrack
	relay  map[string]relayTrack
	// Instances whose destination was ahead with complete source evidence
	// at the previous evaluation.
	ahead map[string]bool
}

type chainTrack struct {
	height uint64
	seen   bool
	// The indexed height first seen by this process: live indexing is
	// contiguous from it, so evidence above it is complete up to the
	// current checkpoint.
	liveFrom     uint64
	progressAt   time.Time
	behindSince  *time.Time // first evaluation with the tip more than tipLagBlocks ahead
	failingSince *time.Time
}

type relayTrack struct {
	since    time.Time
	dstNonce uint64
}

func NewOperationalHealthMonitor(store *datastore.Store, opStore *datastore.OperationStore, sync *SyncComputer,
	observer map[string]ChainObserver, cfg OperationalHealthConfig, logger *slog.Logger) *OperationalHealthMonitor {
	return &OperationalHealthMonitor{store: store, opStore: opStore, sync: sync, observer: observer, cfg: cfg, logger: logger,
		now: time.Now, started: time.Now(), chains: map[string]*chainTrack{}, relay: map[string]relayTrack{}, ahead: map[string]bool{}}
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
	add := func(affects bool, issue types.HealthIssue) {
		if affects {
			h.Issues = append(h.Issues, issue)
		}
	}

	// The token contracts whose pair flags to read.
	rows, err := m.sync.ComputeAll()
	if err != nil {
		return nil, err
	}
	tokens := map[string][]string{}
	for _, r := range rows {
		if r.SrcToken != nil && r.DstToken != nil {
			tokens[r.SrcChain] = append(tokens[r.SrcChain], normalizeToken(*r.SrcToken))
			tokens[r.DstChain] = append(tokens[r.DstChain], normalizeToken(*r.DstToken))
		}
	}
	for chain, t := range tokens {
		slices.Sort(t)
		tokens[chain] = slices.Compact(t)
	}

	// Chain observations, each chain independently and concurrently.
	obs := m.observe(ctx, tokens)

	// Pause state of every direction from both chains' flags.
	pauses := map[string]map[string]bool{}
	for chain, o := range obs {
		pauses[chain] = o.pauses
	}
	open := map[types.BridgeType]map[types.Direction]bool{}
	anyOpen := false
	for _, bt := range healthBridgeTypes {
		b := types.BridgeOperationalHealth{BridgeType: bt}
		open[bt] = map[types.Direction]bool{}
		for _, dir := range []types.Direction{types.DirectionDeposit, types.DirectionWithdrawal} {
			src, dst := chainsOf(dir)
			p, by, unavailable := resolvePause(directionPauseFlags(bt, dir, nil, nil), pauses)
			b.Directions = append(b.Directions, types.DirectionHealth{SrcChain: src, DstChain: dst, Paused: p, PausedBy: by, PauseUnavailable: unavailable})
			open[bt][dir] = p == nil || !*p
			anyOpen = anyOpen || open[bt][dir]
		}
		h.Bridges = append(h.Bridges, b)
	}
	for bt, dirs := range open {
		for dir, isOpen := range dirs {
			if d := h.Bridges[slices.Index(healthBridgeTypes, bt)].Directions; isOpen && d[dirIndex(dir)].Paused == nil {
				add(true, types.HealthIssue{Code: "pause_unavailable", Severity: "unknown", BridgeType: bt, Direction: dir,
					Message: fmt.Sprintf("The %s %s pause state could not be read (%s).", bt, dir, strings.Join(d[dirIndex(dir)].PauseUnavailable, ", "))})
			}
		}
	}
	// A token pair is open unless its own direction or one of its pair flags is paused.
	instanceOpen := func(bt types.BridgeType, dir types.Direction, id string, srcToken, dstToken *string) (bool, *types.HealthIssue) {
		if !open[bt][dir] || bt != types.BridgeTypeToken || srcToken == nil || dstToken == nil {
			return open[bt][dir], nil
		}
		p, _, unavailable := resolvePause(directionPauseFlags(bt, dir, srcToken, dstToken), pauses)
		if p != nil && *p {
			d := &h.Bridges[slices.Index(healthBridgeTypes, bt)].Directions[dirIndex(dir)]
			if !slices.Contains(d.PausedInstances, id) {
				d.PausedInstances = append(d.PausedInstances, id)
			}
			return false, nil
		}
		if p == nil && h.Bridges[slices.Index(healthBridgeTypes, bt)].Directions[dirIndex(dir)].Paused != nil {
			return true, &types.HealthIssue{Code: "pause_unavailable", Severity: "unknown", BridgeType: bt, Direction: dir, InstanceID: id,
				Message: "The token pair pause state could not be read (" + strings.Join(unavailable, ", ") + ")."}
		}
		return true, nil
	}

	// Chains: every direction depends on both chains.
	indexing := map[string]string{}
	for _, chain := range healthChains {
		c, issues, err := m.chain(chain, obs[chain], now)
		if err != nil {
			return nil, err
		}
		h.Chains[chain] = c
		indexing[chain] = c.Indexing
		for _, i := range issues {
			add(anyOpen, i)
		}
	}

	// Absent evidence proves nothing without proven coverage (#46).
	proven := map[string]bool{}
	for _, chain := range healthChains {
		c, err := m.opStore.DestinationCoverage(chain)
		if err != nil {
			add(anyOpen, types.HealthIssue{Code: "coverage_unavailable", Severity: "unknown", Chain: chain, Message: "History coverage could not be read: " + err.Error()})
			continue
		}
		proven[chain] = c.Proven
	}
	// complete: evidence on chain after block is complete through its tip,
	// so a later event there would have been observed. It needs indexing at
	// the tip and either proven coverage or a block that live indexing
	// reached contiguously in this process.
	complete := func(chain string, block *uint64) bool {
		t := m.chains[chain]
		return indexing[chain] == "current" && (proven[chain] || block != nil && t != nil && t.seen && *block > t.liveFrom)
	}

	// Stored directional state, read after the indexed heights it is judged
	// against, reusing the per-instance classification.
	if rows, err = m.sync.ComputeAll(); err != nil {
		return nil, err
	}
	rows = withOperatedInstances(rows)
	h.Sync = rollup(rows)
	seenRelay, ahead := map[string]bool{}, map[string]bool{}
	for _, r := range rows {
		dir := directionOf(r.SrcChain)
		isOpen, pauseIssue := instanceOpen(r.BridgeType, dir, r.ID, r.SrcToken, r.DstToken)
		if pauseIssue != nil {
			add(true, *pauseIssue)
		}
		issue := types.HealthIssue{BridgeType: r.BridgeType, Direction: dir, InstanceID: r.ID}
		switch {
		case r.Status == types.DirectionalSyncStatusRootMismatch:
			// Both roots were observed for the same nonce.
			issue.Code, issue.Severity, issue.Message = "root_mismatch", "critical", "Source and destination roots differ at the same nonce."
			add(isOpen, issue)
		case r.Reason == types.DirectionalSyncReasonInvariantViolation:
			// Verified only when a source request at the destination's nonce
			// would have been observed, on two consecutive checks (a request
			// in the latest unindexed source block can be relayed already).
			ahead[r.ID] = complete(r.SrcChain, r.SrcBlockNumber)
			if ahead[r.ID] && m.ahead[r.ID] {
				issue.Code, issue.Severity, issue.Message = "destination_ahead", "critical", "The destination nonce is ahead of the source nonce, and source evidence is complete."
			} else {
				issue.Code, issue.Severity, issue.Message = "destination_ahead_unverified", "unknown",
					"The destination nonce is ahead of the observed source nonce; the source observation may be stale or its history incomplete."
			}
			add(isOpen, issue)
		case r.Reason == types.DirectionalSyncReasonMissingRootAtEqualNonce:
			issue.Code, issue.Severity, issue.Message = "sync_root_unavailable", "unknown", "Nonces are equal, but one side has no root to compare."
			add(isOpen, issue)
		case r.Reason == types.DirectionalSyncReasonMissingState:
			issue.Code, issue.Severity, issue.Message = "sync_state_missing", "unknown", "Source or destination state of this direction has not been observed."
			add(isOpen, issue)
		case r.Status == types.DirectionalSyncStatusSourceAhead:
			// Relay delay: no destination progress for the relay window while
			// the source stays ahead. It does not prove that every
			// operation below the destination nonce arrived.
			seenRelay[r.ID] = true
			t, ok := m.relay[r.ID]
			if !ok || t.dstNonce != *r.DstNonce {
				t = relayTrack{since: now, dstNonce: *r.DstNonce} // first seen, or the destination advanced
				m.relay[r.ID] = t
			}
			if now.Sub(t.since) <= m.cfg.RelayWindow {
				break
			}
			since := t.since
			issue.Since = &since
			if complete(r.DstChain, r.DstBlockNumber) {
				issue.Code, issue.Severity, issue.Message = "relay_delayed", "warning", "The destination nonce has not advanced for the relay window while the source nonce is ahead."
			} else {
				// A later relay may lie in destination blocks that were never
				// indexed or only located, or not yet indexed.
				issue.Code, issue.Severity, issue.Message = "relay_assessment_unavailable", "unknown",
					"The source nonce is ahead, but the destination observation is not complete through its tip."
			}
			add(isOpen, issue)
		}
	}
	for id := range m.relay {
		if !seenRelay[id] {
			delete(m.relay, id)
		}
	}
	m.ahead = ahead

	// Relay obligations, from lifecycle evidence. An operation that has not
	// arrived is in the legacy pending or stuck status (a legacy completion
	// needs a destination event), so the status index bounds the candidates;
	// arrival itself is read from the settlement evidence. Exception: Neo X
	// to N3 store-only and result messages are stored completed when sent
	// (no execution expected), so they are never candidates and an unrelayed
	// one is not counted.
	destComplete := func(dst string) bool { return proven[dst] && indexing[dst] == "current" }
	for i := range h.Bridges {
		b := &h.Bridges[i]
		bt := b.BridgeType
		pending := types.StatusPending
		if b.Pending, err = m.opStore.CountOperations(datastore.OperationFilter{BridgeType: &bt, Status: &pending}); err != nil {
			return nil, err
		}
		var after time.Duration
		if m.cfg.RelayAfter != nil {
			after = m.cfg.RelayAfter(bt)
		}
		affecting, affectingUnverified := map[types.Direction]int{}, map[types.Direction]int{}
		for _, status := range []types.OperationStatus{types.StatusPending, types.StatusStuck} {
			ops, _, err := m.opStore.ListOperations(datastore.OperationFilter{BridgeType: &bt, Status: &status})
			if err != nil {
				return nil, err
			}
			for j := range ops {
				op := &ops[j]
				class, err := classifyOverdue(m.opStore, op, destComplete)
				if err != nil {
					return nil, err
				}
				if class == arrivalVerified {
					continue // arrived: excluded from relay counts, whatever its claim or execution outcome
				}
				d := &b.Directions[dirIndex(op.Direction)].Relay
				if now.Sub(op.Timestamp) <= after { // the stuck detector's boundary too
					d.Awaiting++
					continue
				}
				src, dst := chainsOf(op.Direction)
				isOpen, _ := instanceOpen(bt, op.Direction, datastore.BuildInstanceID(string(bt), src, dst, op.TokenContract, op.DestTokenContract), op.TokenContract, op.DestTokenContract)
				if class == arrivalMissing {
					d.Overdue++
					if isOpen {
						affecting[op.Direction]++
					}
				} else {
					d.Unverified++
					if isOpen {
						affectingUnverified[op.Direction]++
					}
				}
			}
		}
		for _, dir := range []types.Direction{types.DirectionDeposit, types.DirectionWithdrawal} {
			src, dst := chainsOf(dir)
			r := b.Directions[dirIndex(dir)].Relay
			b.Stuck += r.Overdue
			b.StuckUnverified += r.Unverified
			if n := affecting[dir]; n > 0 {
				add(true, types.HealthIssue{Code: "operations_stuck", Severity: "warning", BridgeType: bt, Direction: dir,
					Message: fmt.Sprintf("%d %s %s operations have not arrived on %s past the relay threshold, and %s evidence is complete: the relayer has not delivered them. Investigate the relayer.", n, bt, dir, chainName(dst), chainName(dst))})
			}
			if n := affectingUnverified[dir]; n > 0 {
				add(true, types.HealthIssue{Code: "stuck_unverified", Severity: "unknown", BridgeType: bt, Direction: dir,
					Message: fmt.Sprintf("%d %s %s operations from %s have no arrival evidence past the relay threshold, but %s evidence is incomplete, so whether they arrived is unknown. No action unless verification shows them missing.", n, bt, dir, chainName(src), chainName(dst))})
			}
		}
	}

	finish(h, !anyOpen)
	return h, nil
}

// OperationPaused reports from the latest snapshot whether op's direction,
// or its token pair, is confirmed paused: the pause policy health applies
// to overdue relays (no issue). Unknown pause state counts as open.
func (m *OperationalHealthMonitor) OperationPaused(op *types.BridgeOperation) bool {
	s := m.Snapshot()
	src, dst := chainsOf(op.Direction)
	id := datastore.BuildInstanceID(string(op.BridgeType), src, dst, op.TokenContract, op.DestTokenContract)
	for _, b := range s.Bridges {
		if b.BridgeType != op.BridgeType || len(b.Directions) != 2 {
			continue
		}
		d := b.Directions[dirIndex(op.Direction)]
		return d.Paused != nil && *d.Paused || slices.Contains(d.PausedInstances, id)
	}
	return false
}

// IndexedToTip reports from the latest snapshot whether chain was indexed
// to its tip; known is false before the first check or without a tip.
func (m *OperationalHealthMonitor) IndexedToTip(chain string) (current, known bool) {
	s := m.Snapshot()
	c, ok := s.Chains[chain]
	if s.CheckedAt == nil || !ok || c.Indexing == "unavailable" {
		return false, false
	}
	return c.Indexing == "current", true
}

func chainName(chain string) string {
	return map[string]string{"neo_n3": "Neo N3", "neo_x": "Neo X"}[chain]
}

func dirIndex(dir types.Direction) int {
	if dir == types.DirectionWithdrawal {
		return 1
	}
	return 0
}

type chainObservation struct {
	tip    uint64
	tipErr error
	pauses map[string]bool
}

// observe reads each chain's tip and pause flags concurrently; a failure
// on one chain leaves the other's observations intact.
func (m *OperationalHealthMonitor) observe(ctx context.Context, tokens map[string][]string) map[string]*chainObservation {
	out := map[string]*chainObservation{}
	var wg sync.WaitGroup
	for _, chain := range healthChains {
		o := &chainObservation{pauses: map[string]bool{}}
		out[chain] = o
		ob := m.observer[chain]
		wg.Add(2)
		go func() {
			defer wg.Done()
			c, cancel := context.WithTimeout(ctx, min(m.cfg.Interval, 15*time.Second))
			defer cancel()
			if ob.Tip == nil {
				o.tipErr = errors.New("no tip reader")
				return
			}
			o.tip, o.tipErr = ob.Tip(c)
		}()
		go func() {
			defer wg.Done()
			c, cancel := context.WithTimeout(ctx, min(m.cfg.Interval, 15*time.Second))
			defer cancel()
			if ob.Pauses != nil {
				o.pauses = ob.Pauses(c, tokens[chain])
			}
		}()
	}
	wg.Wait()
	return out
}

func (m *OperationalHealthMonitor) chain(chain string, o *chainObservation, now time.Time) (types.ChainHealth, []types.HealthIssue, error) {
	t := m.chains[chain]
	if t == nil {
		t = &chainTrack{}
		m.chains[chain] = t
	}
	c := types.ChainHealth{RPCStatus: "reachable", Indexing: "unavailable"}
	var issues []types.HealthIssue
	name := map[string]string{"neo_n3": "Neo N3", "neo_x": "Neo X"}[chain]

	var tip *uint64
	if o.tipErr == nil {
		tip, t.failingSince = &o.tip, nil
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
	if !t.seen {
		t.liveFrom = state.LastBlockHeight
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

package datastore

import (
	"errors"
	"fmt"
	"slices"
	"time"

	badger "github.com/dgraph-io/badger/v4"
)

const recoveryPrefix = "lifecycle_recovery:v1:"

// RecoveryTarget records one inclusive target of a recovery manifest. A
// manifest keeps every target it has had, so a cutover extension is auditable.
type RecoveryTarget struct {
	Height uint64    `json:"height"`
	Hash   string    `json:"hash"`
	SetAt  time.Time `json:"set_at"`
}

// RecoveryManifest describes a bounded replay on one destination chain, in
// that chain's own block heights. NextHeight is the first height not yet
// committed; it starts at StartHeight. No migration creates this record on an
// existing database: a missing manifest means coverage is unknown.
type RecoveryManifest struct {
	Chain                string   `json:"chain"`
	WatchedContracts     []string `json:"watched_contracts"`
	ImplementationRanges []string `json:"implementation_ranges"`
	RequiredPaths        []string `json:"required_paths"` // see baseRecoveryPaths
	// TrustedIndex, when set, names an index used to locate candidate
	// blocks: only the blocks it lists are fetched and decoded. With
	// EventFilterLocator a located range is recorded in UnverifiedRanges and
	// never counts as complete coverage. LegacyEventFilterIndex (manifests
	// begun before that) is no longer used to locate. Fixed at begin.
	TrustedIndex        string           `json:"trusted_index,omitempty"`
	StartHeight         uint64           `json:"start_height"`
	TargetHeight        uint64           `json:"target_height"`
	TargetHash          string           `json:"target_hash"`
	Targets             []RecoveryTarget `json:"targets,omitempty"`
	NextHeight          uint64           `json:"next_height"`
	ContiguousHash      string           `json:"contiguous_hash,omitempty"`
	LastBatchFrom       uint64           `json:"last_batch_from,omitempty"`
	LastBatchDigest     string           `json:"last_batch_digest,omitempty"`
	Batches             uint64           `json:"batches"`
	Observations        uint64           `json:"observations"`
	RecoveredOperations uint64           `json:"recovered_operations"`
	// LocatedBlocks counts committed blocks covered through TrustedIndex
	// rather than fetched individually.
	LocatedBlocks uint64 `json:"located_blocks,omitempty"`
	// UnverifiedRanges are committed ranges whose blocks were located
	// through an index: their positive evidence is verified, but the absence
	// of other evidence in them is not. Merged when adjacent.
	UnverifiedRanges []BlockRange `json:"unverified_ranges,omitempty"`
	// ReconciledRanges were unverified ranges cleared by Reconciliation
	// (N3 verification, #46): their blocks were not all fetched, but the
	// facts it lists are proven complete through its anchor.
	ReconciledRanges []BlockRange          `json:"reconciled_ranges,omitempty"`
	Reconciliation   *ReconciliationResult `json:"reconciliation,omitempty"`
	// Claims is the last Neo X claim reconciliation, if any.
	Claims *ClaimReconciliationSummary `json:"claims,omitempty"`
	// HandedOffAt is the target at which live indexing took over (recorded by
	// MarkRecoveryHandoff). From then on live indexing extends the verified
	// interval contiguously, which is what lets negative conclusions be
	// published. Nil: coverage is not proven.
	HandedOffAt *uint64    `json:"handed_off_at,omitempty"`
	HandedOffOn *time.Time `json:"handed_off_on,omitempty"`
}

// BlockRange is an inclusive range of heights.
type BlockRange struct {
	From uint64 `json:"from"`
	To   uint64 `json:"to"`
}

const (
	// EventFilterLocator: the AxLabs neo-event-filter-plugin locates
	// candidate blocks; located ranges stay unverified.
	EventFilterLocator = "axlabs/neo-event-filter-plugin locator"
	// LegacyEventFilterIndex: manifests begun when the plugin's live window
	// was trusted as complete coverage. Their located blocks were not
	// recorded by range, so they can never count as complete.
	LegacyEventFilterIndex = "axlabs/neo-event-filter-plugin live index"
)

// UnverifiedBlocks counts the blocks of UnverifiedRanges.
func (m RecoveryManifest) UnverifiedBlocks() uint64 {
	var n uint64
	for _, r := range m.UnverifiedRanges {
		n += r.To - r.From + 1
	}
	return n
}

// LegacyLocated reports located blocks of a legacy manifest, whose ranges
// are unknown.
func (m RecoveryManifest) LegacyLocated() bool {
	return m.TrustedIndex == LegacyEventFilterIndex && m.LocatedBlocks > 0
}

// baseRecoveryPaths are the evidence paths every committed range must have
// verified. On Neo X these are the bridge logs and their receipts. Claim
// coverage is tracked separately: a range that did not inspect transactions
// for silent claims ("transactions", "claims") carries a claims_deferred gap,
// and a block without traces a trace gap; both keep the interval incomplete
// without stopping event recovery. Listing "claims" or "traces" in a
// manifest makes them mandatory instead.
func baseRecoveryPaths(chain string) []string {
	if chain == "neo_x" {
		return []string{"blocks", "implementations", "logs", "receipts"}
	}
	return []string{"blocks", "implementations", "notifications", "application_logs"}
}

// BaseRecoveryPaths returns the evidence paths a recovery of chain verifies.
func BaseRecoveryPaths(chain string) []string { return baseRecoveryPaths(chain) }

func validRecoveryChain(chain string) error {
	if chain != "neo_n3" && chain != "neo_x" {
		return fmt.Errorf("invalid recovery chain %q", chain)
	}
	return nil
}

func (m RecoveryManifest) valid() error {
	if err := validRecoveryChain(m.Chain); err != nil {
		return err
	}
	if len(m.WatchedContracts) == 0 || len(m.ImplementationRanges) == 0 || len(m.RequiredPaths) == 0 || m.TargetHash == "" || m.StartHeight > m.TargetHeight || m.TargetHeight == ^uint64(0) {
		return errors.New("recovery requires contracts, implementation ranges, evidence paths, and bounded target height/hash")
	}
	for _, path := range baseRecoveryPaths(m.Chain) {
		if !slices.Contains(m.RequiredPaths, path) {
			return fmt.Errorf("missing required recovery evidence path %q", path)
		}
	}
	if m.NextHeight < m.StartHeight || m.NextHeight > m.TargetHeight+1 {
		return errors.New("recovery watermark out of bounds")
	}
	for i, r := range m.UnverifiedRanges {
		if r.From > r.To || r.From < m.StartHeight || r.To >= m.NextHeight || (i > 0 && r.From <= m.UnverifiedRanges[i-1].To+1) {
			return errors.New("unverified recovery ranges out of order or bounds")
		}
	}
	return nil
}

// Contiguous reports that every height from StartHeight through the current
// target was committed and the last one matches the captured target hash. It
// says nothing about unresolved evidence; see RecoveryStatus.
func (m RecoveryManifest) Contiguous() bool {
	return m.valid() == nil && m.NextHeight == m.TargetHeight+1 && m.ContiguousHash == m.TargetHash
}

func (os *OperationStore) GetRecoveryManifest(chain string) (*RecoveryManifest, error) {
	if err := validRecoveryChain(chain); err != nil {
		return nil, err
	}
	var m RecoveryManifest
	if err := os.store.Get(recoveryPrefix+chain, &m); err != nil {
		return nil, err
	}
	if err := m.valid(); err != nil {
		return nil, err
	}
	return &m, nil
}

func readRecoveryManifest(txn *badger.Txn, chain string) (*RecoveryManifest, error) {
	var m RecoveryManifest
	if err := n3Read(txn, recoveryPrefix+chain, &m); err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, errors.New("recovery manifest missing")
		}
		return nil, err
	}
	if err := m.valid(); err != nil {
		return nil, err
	}
	return &m, nil
}

// BeginRecovery is idempotent for the same manifest, but refuses to replace
// existing bounds or reset an advanced watermark silently. A larger target
// for an existing manifest goes through ExtendRecoveryTarget.
func (os *OperationStore) BeginRecovery(m RecoveryManifest) error {
	if m.NextHeight != m.StartHeight || m.ContiguousHash != "" || m.LastBatchDigest != "" || m.Batches != 0 || len(m.Targets) > 0 {
		return errors.New("new recovery must start with an empty watermark")
	}
	if err := m.valid(); err != nil {
		return err
	}
	m.Targets = []RecoveryTarget{{Height: m.TargetHeight, Hash: m.TargetHash, SetAt: time.Now().UTC()}}
	return retryLifecycleWrite(os.store.db, func(txn *badger.Txn) error {
		key := recoveryPrefix + m.Chain
		var existing RecoveryManifest
		err := n3Read(txn, key, &existing)
		if err == nil {
			if !sameRecoveryBounds(existing, m) {
				return errors.New("recovery bounds changed; use extend for a later target, or an explicit reset and replay")
			}
			return nil
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		return n3Set(txn, key, m)
	})
}

func sameRecoveryBounds(a, b RecoveryManifest) bool {
	return a.Chain == b.Chain && a.TrustedIndex == b.TrustedIndex && a.StartHeight == b.StartHeight && a.TargetHeight == b.TargetHeight && a.TargetHash == b.TargetHash && slices.Equal(a.WatchedContracts, b.WatchedContracts) && slices.Equal(a.ImplementationRanges, b.ImplementationRanges) && slices.Equal(a.RequiredPaths, b.RequiredPaths)
}

// ExtendRecoveryTarget raises the inclusive target, keeping all committed
// progress. This is how replay catches up through blocks added after the
// first target was captured, such as those between a database copy and the
// production cutover. A target can never be lowered or re-hashed.
func (os *OperationStore) ExtendRecoveryTarget(chain string, height uint64, hash string) error {
	if hash == "" || height == ^uint64(0) {
		return errors.New("recovery target requires a height and hash")
	}
	return retryLifecycleWrite(os.store.db, func(txn *badger.Txn) error {
		m, err := readRecoveryManifest(txn, chain)
		if err != nil {
			return err
		}
		if m.HandedOffAt != nil {
			return errors.New("recovery was handed off to live indexing; it cannot be extended")
		}
		if m.Reconciliation != nil {
			return errors.New("recovery was reconciled at its verification anchor; it cannot be extended")
		}
		switch {
		case height == m.TargetHeight && hash == m.TargetHash:
			return nil
		case height <= m.TargetHeight:
			return fmt.Errorf("recovery target %d must exceed current target %d", height, m.TargetHeight)
		}
		m.TargetHeight, m.TargetHash = height, hash
		m.Targets = append(m.Targets, RecoveryTarget{Height: height, Hash: hash, SetAt: time.Now().UTC()})
		return n3Set(txn, recoveryPrefix+chain, m)
	})
}

// RecoveryStatus is the completion and handoff assessment of one chain.
type RecoveryStatus struct {
	Manifest RecoveryManifest `json:"manifest"`
	// LiveCheckpoint is the normal indexer's last committed height, if any.
	LiveCheckpoint *uint64 `json:"live_checkpoint,omitempty"`
	// ClaimTraceGaps are Neo X blocks inside the recovery bounds whose
	// indirect claims were not inspected.
	ClaimTraceGaps      []NeoXClaimTraceGap `json:"claim_trace_gaps,omitempty"`
	ClaimTraceGapBlocks uint64              `json:"claim_trace_gap_blocks"`
	// UnresolvedClaims are N3 claims inside the bounds without a verified
	// pair, or Neo X token claimables consumed by an unidentified claim.
	UnresolvedClaims int `json:"unresolved_claims"`
	// ClaimsDeferredBlocks are Neo X blocks recovered from bridge logs only
	// (part of ClaimTraceGapBlocks): run claim reconciliation.
	ClaimsDeferredBlocks uint64 `json:"claims_deferred_blocks"`
	Contiguous           bool   `json:"contiguous"`
	// Complete: every height in [start, target] is committed with no
	// unresolved evidence. Only then can absence of an outcome in that
	// interval be read as not executed.
	Complete bool `json:"complete"`
	// UnverifiedBlocks were located through an index (see
	// RecoveryManifest.UnverifiedRanges): replayed, but not proven complete.
	UnverifiedBlocks uint64 `json:"unverified_blocks"`
	// HandoffReady: Complete, and the live checkpoint equals the target, so
	// the normal indexer resumes at the first block after the verified
	// interval: nothing is uncovered and nothing is processed twice.
	HandoffReady bool     `json:"handoff_ready"`
	Blocking     []string `json:"blocking,omitempty"`
}

// RecoveryStatus derives completion from the manifest and the durable
// unresolved-evidence records; nothing is trusted from a saved flag.
func (os *OperationStore) RecoveryStatus(chain string) (*RecoveryStatus, error) {
	m, err := os.GetRecoveryManifest(chain)
	if err != nil {
		return nil, err
	}
	st := &RecoveryStatus{Manifest: *m, Contiguous: m.Contiguous()}
	if !st.Contiguous {
		st.Blocking = append(st.Blocking, fmt.Sprintf("replay committed through %d of target %d", int64(m.NextHeight)-1, m.TargetHeight))
	}
	if chain == "neo_x" {
		gaps, err := os.store.NeoXClaimCoverageGaps(m.StartHeight, m.TargetHeight)
		if err != nil {
			return nil, err
		}
		for _, g := range gaps {
			from, to := max(g.FromHeight, m.StartHeight), min(g.ToHeight, m.TargetHeight)
			st.ClaimTraceGapBlocks += to - from + 1
			if g.Reason == GapClaimsDeferred {
				st.ClaimsDeferredBlocks += to - from + 1
			}
		}
		st.ClaimTraceGaps = gaps
		if st.ClaimsDeferredBlocks > 0 {
			st.Blocking = append(st.Blocking, fmt.Sprintf("%d blocks recovered from bridge logs only; run claim reconciliation", st.ClaimsDeferredBlocks))
		}
		if traced := st.ClaimTraceGapBlocks - st.ClaimsDeferredBlocks; traced > 0 {
			st.Blocking = append(st.Blocking, fmt.Sprintf("%d blocks lack claim traces", traced))
		}
		unresolved, err := os.store.ListUnresolvedNeoXTokenClaims()
		if err != nil {
			return nil, err
		}
		st.UnresolvedClaims = len(unresolved)
		if st.UnresolvedClaims > 0 {
			st.Blocking = append(st.Blocking, fmt.Sprintf("%d Neo X token claimables were consumed by an unidentified claim", st.UnresolvedClaims))
		}
	} else {
		claims, err := os.store.ListUnresolvedN3TokenClaims()
		if err != nil {
			return nil, err
		}
		for _, c := range claims {
			if c.Evidence.BlockHeight >= m.StartHeight && c.Evidence.BlockHeight <= m.TargetHeight {
				st.UnresolvedClaims++
			}
		}
		if st.UnresolvedClaims > 0 {
			st.Blocking = append(st.Blocking, fmt.Sprintf("%d N3 claims lack a verified claimable pair", st.UnresolvedClaims))
		}
	}
	st.UnverifiedBlocks = m.UnverifiedBlocks()
	if st.UnverifiedBlocks > 0 {
		st.Blocking = append(st.Blocking, fmt.Sprintf("%d blocks were located through %s; absence of evidence there is not proven", st.UnverifiedBlocks, m.TrustedIndex))
	}
	if m.LegacyLocated() {
		st.Blocking = append(st.Blocking, fmt.Sprintf("%d blocks were located by an earlier version that did not record their ranges; begin a new manifest on a fresh database copy", m.LocatedBlocks))
	}
	st.Complete = st.Contiguous && st.ClaimTraceGapBlocks == 0 && st.UnresolvedClaims == 0 && st.UnverifiedBlocks == 0 && !m.LegacyLocated()
	live, err := os.store.GetIndexerState(chain)
	switch {
	case err == nil:
		h := live.LastBlockHeight
		st.LiveCheckpoint = &h
		switch {
		case m.HandedOffAt != nil:
			// Handed off: live indexing extends the interval; nothing to extend.
		case m.Reconciliation != nil:
			// Reconciled through its anchor, which live indexing has passed.
		case h > m.TargetHeight:
			st.Blocking = append(st.Blocking, fmt.Sprintf("live checkpoint %d is beyond target %d; extend the target to the checkpoint", h, m.TargetHeight))
		case h < m.TargetHeight:
			st.Blocking = append(st.Blocking, fmt.Sprintf("live checkpoint %d is below target %d; let live indexing pass the target, then extend the target to the checkpoint", h, m.TargetHeight))
		}
	case errors.Is(err, ErrNotFound):
		st.Blocking = append(st.Blocking, "no live checkpoint to hand off to")
	default:
		return nil, err
	}
	st.HandoffReady = st.Complete && st.LiveCheckpoint != nil && *st.LiveCheckpoint == m.TargetHeight
	if m.Reconciliation != nil {
		st.HandoffReady = st.Complete && st.LiveCheckpoint != nil && *st.LiveCheckpoint >= m.Reconciliation.Anchor.Height
	}
	return st, nil
}

func retryLifecycleWrite(db *badger.DB, fn func(*badger.Txn) error) error {
	for attempt := 0; attempt < 5; attempt++ {
		err := db.Update(fn)
		if !errors.Is(err, badger.ErrConflict) {
			return err
		}
	}
	return badger.ErrConflict
}

package datastore

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	badger "github.com/dgraph-io/badger/v4"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// N3 verification (#46) reconciles the evidence of an N3 recovery that
// located blocks through an index against the bridge contracts' own state,
// and resolves the gaps it finds from original block data. See
// docs/operation-lifecycle.md ("Verifying located N3 ranges").

const verificationKey = "lifecycle_verify:v1:neo_n3"

// VerificationAnchor bounds a set of contract state reads: they started at
// block Height (whose hash is recorded) and ended by block Through. Bridge
// nonces only grow, claimables are only deleted and executions only set, so
// a state read in between holds at Height and is evidenced by Through.
type VerificationAnchor struct {
	Network   uint32    `json:"network"`
	Height    uint64    `json:"height"`
	Hash      string    `json:"hash"`
	Through   uint64    `json:"through"`
	Contracts []string  `json:"contracts"`
	ReadAt    time.Time `json:"read_at"`
}

// VerificationSequence is one dense nonce sequence: every nonce from 1
// through the contract's nonce exists exactly once. Source sequences are N3
// requests (deposits); received sequences are Neo X to N3 relays.
type VerificationSequence struct {
	Name       string           `json:"name"` // e.g. token/withdrawal/<n3 token>
	BridgeType types.BridgeType `json:"bridge_type"`
	Direction  types.Direction  `json:"direction"`
	N3Token    string           `json:"n3_token,omitempty"`
	// ContractNonce is the contract's nonce at the anchor.
	ContractNonce uint64 `json:"contract_nonce"`
	// Complete counts nonces through ContractNonce with all expected facts.
	Complete uint64 `json:"complete"`
	// Pairs lists the token pairs stored for this N3 token; more than one
	// is an inconsistency and keeps the sequence incomplete.
	Pairs []string `json:"pairs,omitempty"`
	// Inconsistent counts stored nonces beyond the contract's nonce at
	// blocks at or below the anchor: records the contract contradicts.
	Inconsistent uint64 `json:"inconsistent,omitempty"`
}

// Done reports a complete, consistent sequence.
func (s VerificationSequence) Done() bool {
	return s.Complete == s.ContractNonce && len(s.Pairs) <= 1 && s.Inconsistent == 0
}

// Gap kinds and statuses.
const (
	GapMissingNonce = "missing_nonce" // a dense sequence lacks a nonce: located by its neighbours' blocks
	GapKnownBlock   = "known_block"   // the operation's block is known; facts from it are missing (or an N3 claim there lacks its pair)
	GapClaim        = "claim"         // claimable consumed on chain, claim evidence missing
	GapExecution    = "execution"     // message executed on chain, execution evidence missing

	GapOpen       = "open"
	GapScanning   = "scanning"
	GapResolved   = "resolved"
	GapOverBudget = "over_budget" // a full scan of the bracket exceeds the scan budget
	GapNotFound   = "not_found"   // still missing after its bracket was scanned in full
)

// VerificationGap is a fact the anchor requires but the database lacks,
// with the block interval that must contain it.
type VerificationGap struct {
	ID       string            `json:"id"`
	Kind     string            `json:"kind"`
	Sequence string            `json:"sequence"`
	Identity OperationIdentity `json:"identity"`
	Missing  string            `json:"missing"` // the facts missing
	From     uint64            `json:"from"`    // inclusive block bracket
	To       uint64            `json:"to"`
	Status   string            `json:"status"`
	// ScanNext and ScanParent resume a full scan of [From, To]: the next
	// height and the hash of the block before it.
	ScanNext   uint64 `json:"scan_next,omitempty"`
	ScanParent string `json:"scan_parent,omitempty"`
	Located    bool   `json:"located,omitempty"`  // the plugin's candidates were tried
	Attempts   int    `json:"attempts,omitempty"` // known-block fetches so far
	// AttemptMark is the evidence progress (scanned plus candidate blocks)
	// at the last known-block fetch: new evidence elsewhere allows another.
	AttemptMark uint64 `json:"attempt_mark,omitempty"`
	ToNonce     uint64 `json:"to_nonce,omitempty"` // last nonce of a missing run
}

// VerificationState is the worker's persisted progress. It is rewritten
// whole after each step, so an interrupted run resumes from the last one.
type VerificationState struct {
	Phase     string                 `json:"phase"` // anchoring, waiting, reconciling, resolving, blocked, failed, complete
	Round     uint64                 `json:"round"`
	Anchor    *VerificationAnchor    `json:"anchor,omitempty"`
	StateAt   *VerificationAnchor    `json:"state_at,omitempty"` // claim and execution state reads
	Sequences []VerificationSequence `json:"sequences,omitempty"`
	// OpenClaimables and PendingExecutions were read from contract state:
	// claimables not yet claimed, executable messages not yet executed.
	OpenClaimables    int               `json:"open_claimables"`
	PendingExecutions int               `json:"pending_executions"`
	UnresolvedClaims  int               `json:"unresolved_claims"`
	Gaps              []VerificationGap `json:"gaps,omitempty"`
	ScannedBlocks     uint64            `json:"scanned_blocks"`
	RefetchedBlocks   uint64            `json:"refetched_blocks"` // known-block gaps, outside the budget
	CandidateBlocks   uint64            `json:"candidate_blocks"`
	ScanSeconds       float64           `json:"scan_seconds"`
	BudgetBlocks      uint64            `json:"budget_blocks"`
	Observations      uint64            `json:"observations"`
	InsertedOps       uint64            `json:"inserted_operations"`
	Started           time.Time         `json:"started"`
	Updated           time.Time         `json:"updated"`
	LastError         string            `json:"last_error,omitempty"`
	Message           string            `json:"message,omitempty"`
}

// BlocksPerSecond is the measured full-scan rate, 0 before any scan.
func (s VerificationState) BlocksPerSecond() float64 {
	if s.ScanSeconds == 0 {
		return 0
	}
	return float64(s.ScannedBlocks) / s.ScanSeconds
}

// ReconciliationResult records why a manifest's located ranges no longer
// count as unverified: at Anchor, every dense sequence was complete, every
// open claimable and pending execution was confirmed from contract state,
// and no N3 claim lacked a verified pair.
type ReconciliationResult struct {
	Anchor    VerificationAnchor     `json:"anchor"`
	StateAt   VerificationAnchor     `json:"state_at"`
	Sequences []VerificationSequence `json:"sequences"`
	Facts     []string               `json:"facts"`
	At        time.Time              `json:"at"`
}

// ReconciledFacts are the facts the reconciliation proves complete through
// its anchor. Nothing else in the reconciled ranges was checked.
var ReconciledFacts = []string{
	"N3 source requests: one per nonce through nativeDepositNonce, tokenDepositNonce(token), neoToEvmNonce",
	"Neo X to N3 settlement: one per nonce through nativeWithdrawalNonce, tokenWithdrawalNonce(token), evmToNeoNonce",
	"distribution or claimable for every settled asset withdrawal",
	"Store metadata for every settled Neo X to N3 message, and the payload of every N3 message request",
	"claim evidence for every claimable no longer in contract storage",
	"execution evidence for every executable message the contract marks executed",
	"no N3 claim without a verified claimable pair",
}

func (os *OperationStore) GetVerificationState() (*VerificationState, error) {
	var s VerificationState
	if err := os.store.Get(verificationKey, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

func (os *OperationStore) SaveVerificationState(s *VerificationState) error {
	s.Updated = time.Now().UTC()
	return os.store.Set(verificationKey, s)
}

// CommitVerificationScan records a full block-by-block scan of [r.From,
// r.To] with the live decoders: its evidence (as a recovery commit writes
// it, insert-only and monotonic) and, in the same transaction, removes the
// interval from the manifest's unverified ranges. expectParent, when set,
// must be r.FromParentHash (the previous scan of the same interval ended
// there). The range must lie within the manifest and at or below the live
// checkpoint, so live indexing never processes it after this; neither the
// watermark nor the live checkpoint moves. Retrying is idempotent.
func (os *OperationStore) CommitVerificationScan(r RecoveryRange, b RecoveryBatch, expectParent string) (*RecoveryCommitResult, error) {
	if r.Chain != "neo_n3" || r.LocatedBy != "" {
		return nil, errors.New("verification scans are full N3 scans")
	}
	if err := validateRecoveryBatch(r, b); err != nil {
		return nil, err
	}
	if expectParent != "" && r.FromParentHash != expectParent {
		return nil, errors.New("verification scan parent hash mismatch")
	}
	return os.commitVerification(r, b, true)
}

// CommitVerificationCandidates records evidence decoded from individually
// fetched candidate blocks of [r.From, r.To] (r.LocatedBy names their
// source). Unlisted blocks were not fetched, so no range becomes verified.
func (os *OperationStore) CommitVerificationCandidates(r RecoveryRange, b RecoveryBatch) (*RecoveryCommitResult, error) {
	if r.Chain != "neo_n3" || r.LocatedBy == "" {
		return nil, errors.New("candidate evidence names its locator")
	}
	if err := validateRecoveryBatch(r, b); err != nil {
		return nil, err
	}
	return os.commitVerification(r, b, false)
}

func (os *OperationStore) commitVerification(r RecoveryRange, b RecoveryBatch, verified bool) (*RecoveryCommitResult, error) {
	var result RecoveryCommitResult
	err := retryLifecycleWrite(os.store.db, func(txn *badger.Txn) error {
		result = RecoveryCommitResult{}
		m, err := readRecoveryManifest(txn, r.Chain)
		if err != nil {
			return err
		}
		var live types.IndexerState
		if err := n3Read(txn, indexerStateKey(r.Chain), &live); err != nil {
			return fmt.Errorf("live checkpoint: %w", err)
		}
		if r.From < m.StartHeight || r.To > live.LastBlockHeight {
			return fmt.Errorf("verification range %d-%d outside recovery start %d and live checkpoint %d", r.From, r.To, m.StartHeight, live.LastBlockHeight)
		}
		for _, required := range m.RequiredPaths {
			if !slices.Contains(r.VerifiedPaths, required) {
				return fmt.Errorf("unverified evidence path %q", required)
			}
		}
		inserted, err := applyRecoveredBatch(txn, r, b, &result)
		if err != nil {
			return err
		}
		result.InsertedOperations = len(inserted)
		if !verified {
			return nil
		}
		m.UnverifiedRanges = subtractRange(m.UnverifiedRanges, BlockRange{From: r.From, To: r.To})
		return n3Set(txn, recoveryPrefix+r.Chain, m)
	})
	if err != nil {
		return nil, err
	}
	return &result, nil
}

// subtractRange removes cut from sorted, disjoint ranges.
func subtractRange(ranges []BlockRange, cut BlockRange) []BlockRange {
	var out []BlockRange
	for _, r := range ranges {
		if r.To < cut.From || r.From > cut.To {
			out = append(out, r)
			continue
		}
		if r.From < cut.From {
			out = append(out, BlockRange{From: r.From, To: cut.From - 1})
		}
		if r.To > cut.To {
			out = append(out, BlockRange{From: cut.To + 1, To: r.To})
		}
	}
	return out
}

// ConcludeN3Reconciliation clears the N3 manifest's unverified ranges with
// res as the completeness argument: they move to ReconciledRanges, so
// nothing is lost. It requires a contiguous replay, an anchor at or after
// the target and at or below the live checkpoint, a state read at or after
// the anchor, and no N3 claim without a verified pair in the database now.
// The caller establishes the sequences and state checks themselves.
func (os *OperationStore) ConcludeN3Reconciliation(res ReconciliationResult) (*RecoveryManifest, error) {
	var out RecoveryManifest
	err := retryLifecycleWrite(os.store.db, func(txn *badger.Txn) error {
		m, err := readRecoveryManifest(txn, "neo_n3")
		if err != nil {
			return err
		}
		if m.LegacyLocated() {
			return errors.New("a legacy located manifest has no recorded ranges to reconcile")
		}
		if !m.Contiguous() {
			return errors.New("recovery replay is not contiguous through its target")
		}
		var live types.IndexerState
		if err := n3Read(txn, indexerStateKey("neo_n3"), &live); err != nil {
			return fmt.Errorf("live checkpoint: %w", err)
		}
		through := max(res.Anchor.Height, res.Anchor.Through, res.StateAt.Height, res.StateAt.Through)
		if res.Anchor.Height < m.TargetHeight || through > live.LastBlockHeight || res.StateAt.Height < res.Anchor.Height {
			return fmt.Errorf("reconciliation anchor %d (state from %d, reads through %d) must lie between target %d and live checkpoint %d", res.Anchor.Height, res.StateAt.Height, through, m.TargetHeight, live.LastBlockHeight)
		}
		if res.Anchor.Hash == "" || res.StateAt.Hash == "" || !slices.Equal(res.Anchor.Contracts, m.WatchedContracts) {
			return errors.New("reconciliation anchor lacks a block hash or names other contracts")
		}
		for _, s := range res.Sequences {
			if !s.Done() {
				return fmt.Errorf("sequence %s is not complete", s.Name)
			}
		}
		claims, err := listUnresolvedN3TokenClaimsTxn(txn)
		if err != nil {
			return err
		}
		if len(claims) > 0 {
			return fmt.Errorf("%d N3 claims lack a verified claimable pair", len(claims))
		}
		r := res
		r.Facts = ReconciledFacts
		m.ReconciledRanges = append(m.ReconciledRanges, m.UnverifiedRanges...)
		m.UnverifiedRanges = nil
		m.Reconciliation = &r
		out = *m
		return n3Set(txn, recoveryPrefix+"neo_n3", m)
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func listUnresolvedN3TokenClaimsTxn(txn *badger.Txn) ([]string, error) {
	it := txn.NewIterator(badger.IteratorOptions{Prefix: []byte(unresolvedN3TokenClaimPrefix)})
	defer it.Close()
	var keys []string
	for it.Rewind(); it.Valid(); it.Next() {
		keys = append(keys, string(it.Item().Key()))
	}
	return keys, nil
}

// StoredLifecycle is one lifecycle record with its identity.
type StoredLifecycle struct {
	Identity  OperationIdentity
	Lifecycle OperationLifecycle
}

// ListLifecycles returns the lifecycle records of one bridge type and
// direction.
func (os *OperationStore) ListLifecycles(bt types.BridgeType, dir types.Direction) ([]StoredLifecycle, error) {
	prefix := fmt.Sprintf("lifecycle:v1:%s:%s:", bt, dir)
	var out []StoredLifecycle
	err := os.store.ScanPrefix(prefix, func(key string, value []byte) error {
		parts := strings.Split(strings.TrimPrefix(key, prefix), ":")
		nonce, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil {
			return fmt.Errorf("lifecycle key %q: %w", key, err)
		}
		id := OperationIdentity{BridgeType: bt, Direction: dir, Nonce: nonce}
		if len(parts) == 3 {
			id.SourceToken, id.DestinationToken = parts[1], parts[2]
		}
		var l OperationLifecycle
		if err := json.Unmarshal(value, &l); err != nil {
			return fmt.Errorf("lifecycle %q: %w", key, err)
		}
		out = append(out, StoredLifecycle{Identity: id, Lifecycle: l})
		return nil
	})
	return out, err
}

// ListSourceOperations returns the operation records of one bridge type and
// direction.
func (os *OperationStore) ListSourceOperations(bt types.BridgeType, dir types.Direction) ([]types.BridgeOperation, error) {
	var out []types.BridgeOperation
	err := os.store.ScanPrefix(fmt.Sprintf("op:%s:%s:", bt, dir), func(key string, value []byte) error {
		var op types.BridgeOperation
		if err := json.Unmarshal(value, &op); err != nil {
			return fmt.Errorf("operation %q: %w", key, err)
		}
		out = append(out, op)
		return nil
	})
	return out, err
}

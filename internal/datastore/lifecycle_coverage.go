package datastore

import (
	"errors"
	"fmt"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	badger "github.com/dgraph-io/badger/v4"
)

// MarkRecoveryHandoff records that live indexing takes over at the verified
// recovery target, or at the anchor of a reconciled N3 manifest. It requires
// a handoff-ready status (complete through the target, no claim gap or
// unresolved claim, live checkpoint equal to the target, or at or past the
// reconciliation anchor) and a replay that started at or before deployHeight, the first
// height at which the chain's bridge contracts could hold an operation's
// destination evidence. Run it immediately before restarting the server.
func (os *OperationStore) MarkRecoveryHandoff(chain string, deployHeight uint64) (*RecoveryManifest, error) {
	st, err := os.RecoveryStatus(chain)
	if err != nil {
		return nil, err
	}
	if !st.HandoffReady {
		return nil, fmt.Errorf("recovery is not handoff ready: %v", st.Blocking)
	}
	m := st.Manifest
	if m.StartHeight > deployHeight {
		return nil, fmt.Errorf("recovery started at %d, after the bridge deployment at %d: earlier destination evidence is not covered", m.StartHeight, deployHeight)
	}
	var out RecoveryManifest
	err = retryLifecycleWrite(os.store.db, func(txn *badger.Txn) error {
		cur, err := readRecoveryManifest(txn, chain)
		if err != nil {
			return err
		}
		var live types.IndexerState
		if err := n3Read(txn, indexerStateKey(chain), &live); err != nil {
			return err
		}
		// Nothing may have moved since the status was computed. A reconciled
		// manifest hands off at its anchor, which live indexing has passed:
		// the reconciliation proves its facts through the anchor, and live
		// indexing continues contiguously from its checkpoint.
		t := cur.TargetHeight
		if cur.Reconciliation != nil {
			t = cur.Reconciliation.Anchor.Height
		}
		if cur.NextHeight != m.NextHeight || cur.TargetHeight != m.TargetHeight || live.LastBlockHeight < t ||
			cur.Reconciliation == nil && live.LastBlockHeight != t {
			return errors.New("recovery or live state changed; recheck the status")
		}
		if cur.HandedOffAt != nil {
			out = *cur
			return nil
		}
		now := time.Now().UTC()
		cur.HandedOffAt, cur.HandedOffOn = &t, &now
		out = *cur
		return n3Set(txn, recoveryPrefix+chain, cur)
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// DestinationCoverage says whether absent destination evidence on chain is
// proven absent, and through which height. It is proven only after a
// recorded handoff: recovery verified [deployment, H] and live indexing has
// continued from H to the current checkpoint. Claim gaps and unresolved
// claims are not included; callers check them for claim conclusions.
type DestinationCoverage struct {
	Chain         string `json:"chain"`
	Proven        bool   `json:"proven"`
	ProvenThrough uint64 `json:"proven_through"`
	// Block time of proven_through, when its checkpoint recorded one. Absent
	// destination evidence is proven up to this time.
	ProvenThroughTime *time.Time `json:"proven_through_time,omitempty" format:"date-time"`
	// Deprecated: never set; index-located ranges do not count as coverage.
	IndexTrusted bool `json:"index_trusted,omitempty"` // shortcut: kept for API compatibility; remove with the legacy-field cleanup

	Reason string `json:"reason,omitempty"`
}

// DestinationCoverage reads the manifest and live checkpoint of chain.
func (os *OperationStore) DestinationCoverage(chain string) (DestinationCoverage, error) {
	c := DestinationCoverage{Chain: chain}
	m, err := os.GetRecoveryManifest(chain)
	switch {
	case errors.Is(err, ErrNotFound):
		c.Reason = "no historical recovery recorded"
		return c, nil
	case err != nil:
		return c, err
	}
	if m.UnverifiedBlocks() > 0 || m.LegacyLocated() {
		// Also for a manifest handed off before located ranges stopped
		// counting as coverage: its trust is downgraded, never kept.
		c.Reason = "historical recovery has index-located ranges whose completeness is not proven"
		return c, nil
	}
	if m.HandedOffAt == nil {
		c.Reason = "historical recovery not handed off to live indexing"
		return c, nil
	}
	live, err := os.store.GetIndexerState(chain)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			c.Reason = "no live checkpoint"
			return c, nil
		}
		return c, err
	}
	if live.LastBlockHeight < *m.HandedOffAt {
		c.Reason = "live checkpoint is behind the recovery handoff"
		return c, nil
	}
	c.Proven, c.ProvenThrough = true, live.LastBlockHeight
	if !live.LastBlockTime.IsZero() {
		t := live.LastBlockTime.UTC()
		c.ProvenThroughTime = &t
	}
	return c, nil
}

// CheckLiveStart refuses a live indexer start without a checkpoint at a
// height that would skip blocks after a recovery handoff: coverage is
// proven only while live indexing continues contiguously from the handoff.
func (s *Store) CheckLiveStart(chain string, start uint64) error {
	var m RecoveryManifest
	err := s.Get(recoveryPrefix+chain, &m)
	switch {
	case errors.Is(err, ErrNotFound):
		return nil
	case err != nil:
		return err
	}
	if m.HandedOffAt != nil && start > *m.HandedOffAt+1 {
		return fmt.Errorf("%s: no live checkpoint and start block %d would skip blocks after the recovery handoff at %d; start at or below %d", chain, start, *m.HandedOffAt, *m.HandedOffAt+1)
	}
	return nil
}

// LifecycleForOperation returns the lifecycle evidence of a legacy operation
// record, keyed by its direction and exact token pair. Nil: no evidence.
// identified is false when the record has no lifecycle identity (a legacy
// token record without both token contracts): its evidence, if any, cannot
// be found, so absence proves nothing.
func (os *OperationStore) LifecycleForOperation(op *types.BridgeOperation) (l *OperationLifecycle, identified bool, err error) {
	id := identityForOperation(op)
	if _, err := id.key(); err != nil {
		return nil, false, nil
	}
	l, err = os.GetLifecycle(id)
	if errors.Is(err, ErrNotFound) {
		return nil, true, nil
	}
	return l, true, err
}

// NeoXTokenClaimUnresolved reports an unresolved claim record for id.
func (s *Store) NeoXTokenClaimUnresolved(id OperationIdentity) (bool, error) {
	return s.HasKey(unresolvedNeoXTokenClaimKey(id))
}

// N3TokenClaimUnresolvedAfter reports whether claims (ListUnresolvedN3TokenClaims)
// hold a notification of nonce and destination token at or after height.
func N3TokenClaimUnresolvedAfter(claims []UnresolvedN3TokenClaim, nonce uint64, destinationToken string, height uint64) bool {
	for _, c := range claims {
		if c.Nonce == nonce && normalizeTokenKeyPart(c.DestinationToken) == normalizeTokenKeyPart(destinationToken) && c.Evidence.BlockHeight >= height {
			return true
		}
	}
	return false
}

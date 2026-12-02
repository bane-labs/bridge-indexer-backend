package datastore

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	badger "github.com/dgraph-io/badger/v4"
)

// StoreResultRepair is the plan (or result) of RepairStoreResultArrival.
type StoreResultRepair struct {
	Messages    []StoreResultMessageRepair `json:"messages"`
	Destination *DestinationStateRepair    `json:"destination_state,omitempty"`
}

// StoreResultMessageRepair is one Neo X to N3 store-only or result message
// whose legacy record does not match its arrival evidence.
type StoreResultMessageRepair struct {
	Nonce  uint64 `json:"nonce"`
	Type   string `json:"amb_message_type"`
	Before string `json:"before_status"`
	After  string `json:"after_status"`
	// "arrived": completed from the N3 arrival evidence (its transaction,
	// block and time). "not_arrived": no arrival evidence is stored, so the
	// completion at send is withdrawn and the relay is owed again.
	Reason          string     `json:"reason"`
	SentAt          time.Time  `json:"sent_at"`
	DestTxHash      *string    `json:"dest_tx_hash,omitempty"`
	DestBlockHeight *uint64    `json:"dest_block_height,omitempty"`
	CompletedAt     *time.Time `json:"completion_timestamp,omitempty"`
}

// DestinationStateRepair replaces the synthetic message|neo_x->neo_n3
// destination state that an older version raised at send.
type DestinationStateRepair struct {
	Before *types.ChainState `json:"before"`
	After  *types.ChainState `json:"after"`
	// "verified_arrival": a synthetic state is replaced by the highest
	// stored N3 arrival. "behind_arrival": a verified state below the
	// highest stored arrival (one an older arrival replaced synthetic
	// bookkeeping with) is raised to it. "marked_synthetic": no arrival is
	// stored; the state is marked synthetic so it never counts as arrival.
	Reason string `json:"reason"`
}

const neoxMessageInstance = "message|neo_x->neo_n3"

// RepairStoreResultArrival reconciles the legacy records of Neo X to N3
// store-only and result messages with their stored N3 arrival evidence
// (#54): versions before it completed them when sent and raised a synthetic
// destination state. It reads only message withdrawal records and their
// lifecycle evidence; eligibility comes from that evidence, never from the
// legacy status alone. Lifecycle evidence, roots, identities and the
// result-message index are not written. Without apply nothing is written;
// with it, everything is written in one transaction. A second run finds
// nothing to do. Nil: nothing to repair.
func (os *OperationStore) RepairStoreResultArrival(apply bool) (*StoreResultRepair, error) {
	var plan *StoreResultRepair
	run := func(txn *badger.Txn) error {
		plan = &StoreResultRepair{}
		var best *LifecycleEvidence // highest-nonce arrival with a received root
		var bestNonce uint64
		lprefix := []byte("lifecycle:v1:message:withdrawal:")
		it := txn.NewIterator(badger.IteratorOptions{Prefix: lprefix})
		for it.Seek(lprefix); it.ValidForPrefix(lprefix); it.Next() {
			id, err := messageIdentityFromKey(string(it.Item().KeyCopy(nil)))
			if err != nil {
				it.Close()
				return err
			}
			var l OperationLifecycle
			if err := it.Item().Value(func(v []byte) error { return json.Unmarshal(v, &l) }); err != nil {
				it.Close()
				return err
			}
			if l.Settlement != nil && receivedRoot(l.Settlement) != "" && (best == nil || id.Nonce > bestNonce) {
				e := *l.Settlement
				best, bestNonce = &e, id.Nonce
			}
		}
		it.Close()

		oprefix := []byte("op:message:withdrawal:")
		var changed []types.BridgeOperation
		it = txn.NewIterator(badger.IteratorOptions{Prefix: oprefix})
		for it.Seek(oprefix); it.ValidForPrefix(oprefix); it.Next() {
			var op types.BridgeOperation
			if err := it.Item().Value(func(v []byte) error { return json.Unmarshal(v, &op) }); err != nil {
				it.Close()
				return err
			}
			if !arrivalIsFinal(&op) {
				continue
			}
			var l OperationLifecycle
			if err := n3Read(txn, mustKey(identityForOperation(&op)), &l); err != nil && !errors.Is(err, ErrNotFound) {
				it.Close()
				return err
			}
			r := StoreResultMessageRepair{Nonce: op.Nonce, Type: *op.AMBMessageType, Before: string(op.Status), SentAt: op.Timestamp}
			next := op
			switch {
			case l.Settlement != nil && (op.Status != types.StatusCompleted || op.DestTxHash == nil):
				h, tx, at := l.Settlement.BlockHeight, l.Settlement.TxHash, l.Settlement.ObservedAt
				next.Status, next.DestBlockHeight, next.DestTxHash, next.CompletionTimestamp = types.StatusCompleted, &h, &tx, &at
				r.Reason, r.DestTxHash, r.DestBlockHeight, r.CompletedAt = "arrived", &tx, &h, &at
			case l.Settlement == nil && op.Status == types.StatusCompleted && op.DestTxHash == nil:
				next.Status, next.CompletionTimestamp = types.StatusPending, nil
				r.Reason = "not_arrived"
			default:
				continue
			}
			r.After = string(next.Status)
			plan.Messages = append(plan.Messages, r)
			changed = append(changed, next)
			if apply {
				if err := txn.Delete([]byte(statusIndexKeyForOp(op.Status, &op))); err != nil {
					it.Close()
					return err
				}
			}
		}
		it.Close()
		if apply {
			for i := range changed {
				op := &changed[i]
				if err := n3Set(txn, operationKeyForOp(op), op); err != nil {
					return err
				}
				if err := n3Set(txn, statusIndexKeyForOp(op.Status, op), []byte{}); err != nil {
					return err
				}
			}
		}

		var src, dst types.ChainState
		srcErr := n3Read(txn, bridgeSrcPrefix+neoxMessageInstance, &src)
		switch err := n3Read(txn, bridgeDstPrefix+neoxMessageInstance, &dst); {
		case errors.Is(err, ErrNotFound):
		case err != nil:
			return err
		case dst.Synthetic && best == nil:
			// Already marked: nothing to do.
		case dst.Synthetic || srcErr == nil && sentAsDestination(&src, &dst) || sentByStoreResult(txn, &dst) || best != nil && dst.Nonce < bestNonce:
			before := dst
			after := dst
			after.Synthetic = true
			reason := "marked_synthetic"
			if best != nil {
				root := receivedRoot(best)
				after = *BuildDestChainState(bestNonce, best.BlockHeight, best.TxHash, best.ObservedAt, &root)
				reason = "verified_arrival"
				if !before.Synthetic && !(srcErr == nil && sentAsDestination(&src, &before)) && !sentByStoreResult(txn, &before) {
					reason = "behind_arrival"
				}
			}
			plan.Destination = &DestinationStateRepair{Before: &before, After: &after, Reason: reason}
			if apply {
				if err := n3Set(txn, bridgeDstPrefix+neoxMessageInstance, &after); err != nil {
					return err
				}
			}
		}
		return nil
	}
	var err error
	if apply {
		err = retryLifecycleWrite(os.store.db, run)
	} else {
		err = os.store.db.View(run)
	}
	if err != nil {
		return nil, err
	}
	if len(plan.Messages) == 0 && plan.Destination == nil {
		return nil, nil
	}
	return plan, nil
}

func receivedRoot(e *LifecycleEvidence) string {
	var p struct {
		Root string `json:"root"`
	}
	_ = json.Unmarshal(e.Payload, &p)
	return p.Root
}

func mustKey(id OperationIdentity) string {
	k, _ := id.key()
	return k
}

// sentAsDestination is the unmarked signature an older version left when a
// store-only or result message was the latest send: the destination state is
// the source state's own transaction, block and nonce (as /sync/instances
// detects it).
func sentAsDestination(src, dst *types.ChainState) bool {
	return dst.TxHash != "" && dst.TxHash == src.TxHash && dst.BlockNumber == src.BlockNumber && dst.Nonce == src.Nonce
}

// sentByStoreResult recognises an unmarked synthetic destination state from
// the operation at its nonce: a store-only or result message whose source
// transaction and block it carries (markSyntheticDestination's rule).
func sentByStoreResult(txn *badger.Txn, dst *types.ChainState) bool {
	var op types.BridgeOperation
	if n3Read(txn, operationKey(types.BridgeTypeMessage, types.DirectionWithdrawal, dst.Nonce), &op) != nil {
		return false
	}
	return arrivalIsFinal(&op) && strings.EqualFold(op.SourceTxHash, dst.TxHash) && op.SourceBlockHeight == dst.BlockNumber
}

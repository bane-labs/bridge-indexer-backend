package datastore

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	badger "github.com/dgraph-io/badger/v4"
)

// DeferredCompletionRecord is one stored deferred completion and what the
// repair does with it.
type DeferredCompletionRecord struct {
	Key        string           `json:"key"`
	BridgeType types.BridgeType `json:"bridge_type"`
	Direction  types.Direction  `json:"direction"`
	Nonce      uint64           `json:"nonce"`
	// Token records: the pair the key names ("unknown" when not recorded).
	SourceToken      string    `json:"source_token,omitempty"`
	DestinationToken string    `json:"destination_token,omitempty"`
	DestBlock        uint64    `json:"dest_block"`
	DestTxHash       string    `json:"dest_tx_hash"`
	CompletedAt      time.Time `json:"completion_time"`
	// Legacy status of the stored operation it names; empty when none.
	OperationStatus string `json:"operation_status,omitempty"`
	// "completed": the operation is stored pending or stuck, so the deferred
	// completion was orphaned by a race (#61); the repair completes the
	// operation from it and removes it. "awaiting_source": no operation is
	// stored yet; kept for the source checkpoint. "already_completed": kept,
	// nothing to do.
	Action string `json:"action"`
}

// RepairOrphanedDeferredCompletions finds deferred completions whose source
// operation is stored but still pending or stuck (#61: a destination
// completion raced the source checkpoint) and, with apply, completes each
// such operation from its deferred completion, as the source checkpoint
// would have, and removes the deferred record, in one transaction. It reads
// only deferred completions and the operations they name, and writes nothing
// else: lifecycle evidence and result-message indexes are untouched. Without
// apply nothing is written. A second run finds nothing to complete.
func (os *OperationStore) RepairOrphanedDeferredCompletions(apply bool) ([]DeferredCompletionRecord, error) {
	var out []DeferredCompletionRecord
	run := func(txn *badger.Txn) error {
		out = nil
		type found struct {
			record DeferredCompletionRecord
			op     *types.BridgeOperation
		}
		var complete []found
		prefix := []byte("deferred_completion:")
		it := txn.NewIterator(badger.IteratorOptions{Prefix: prefix})
		for it.Rewind(); it.Valid(); it.Next() {
			key := string(it.Item().KeyCopy(nil))
			r, err := parseDeferredCompletionKey(key)
			if err != nil {
				it.Close()
				return err
			}
			var d deferredCompletion
			if err := it.Item().Value(func(v []byte) error { return json.Unmarshal(v, &d) }); err != nil {
				it.Close()
				return err
			}
			r.DestBlock, r.DestTxHash, r.CompletedAt = d.DestBlock, d.DestTxHash, d.CompletionTime
			op, err := deferredOperation(txn, r)
			switch {
			case errors.Is(err, ErrNotFound):
				r.Action = "awaiting_source"
			case err != nil:
				it.Close()
				return err
			case op.Status == types.StatusPending || op.Status == types.StatusStuck:
				r.OperationStatus, r.Action = string(op.Status), "completed"
				complete = append(complete, found{r, op})
			default:
				r.OperationStatus, r.Action = string(op.Status), "already_completed"
			}
			out = append(out, r)
		}
		it.Close()
		if !apply {
			return nil
		}
		for _, f := range complete {
			c := DestinationCompletion{BridgeType: f.record.BridgeType, Direction: f.record.Direction, Nonce: f.record.Nonce,
				DestBlock: f.record.DestBlock, DestTxHash: f.record.DestTxHash, CompletedAt: f.record.CompletedAt}
			if err := completeOperation(txn, f.op, c, true); err != nil {
				return err
			}
			if err := txn.Delete([]byte(f.record.Key)); err != nil {
				return err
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
	return out, err
}

// parseDeferredCompletionKey reads deferred_completion:{type}:{dir}:{nonce}
// with :{source}:{destination} for tokens.
func parseDeferredCompletionKey(key string) (DeferredCompletionRecord, error) {
	parts := strings.Split(strings.TrimPrefix(key, "deferred_completion:"), ":")
	r := DeferredCompletionRecord{Key: key}
	if len(parts) < 3 {
		return r, fmt.Errorf("invalid deferred completion key %q", key)
	}
	r.BridgeType, r.Direction = types.BridgeType(parts[0]), types.Direction(parts[1])
	n, err := strconv.ParseUint(parts[2], 10, 64)
	if err != nil {
		return r, fmt.Errorf("invalid deferred completion key %q", key)
	}
	r.Nonce = n
	switch {
	case r.BridgeType == types.BridgeTypeToken && len(parts) == 5:
		r.SourceToken, r.DestinationToken = parts[3], parts[4]
	case r.BridgeType != types.BridgeTypeToken && len(parts) == 3:
	default:
		return r, fmt.Errorf("invalid deferred completion key %q", key)
	}
	return r, nil
}

// deferredOperation finds the operation a deferred completion names, the
// way the source checkpoint matches them: the exact pair when the key names
// one, else the pair with its destination token (any pair when none).
func deferredOperation(txn *badger.Txn, r DeferredCompletionRecord) (*types.BridgeOperation, error) {
	if r.BridgeType != types.BridgeTypeToken {
		var op types.BridgeOperation
		if err := n3Read(txn, operationKey(r.BridgeType, r.Direction, r.Nonce), &op); err != nil {
			return nil, err
		}
		return &op, nil
	}
	if r.SourceToken != "unknown" && r.DestinationToken != "unknown" {
		var op types.BridgeOperation
		err := n3Read(txn, operationKey(r.BridgeType, r.Direction, r.Nonce)+":"+r.SourceToken+":"+r.DestinationToken, &op)
		if err == nil || !errors.Is(err, ErrNotFound) {
			return &op, err
		}
		// An older record of the same pair under the unscoped key.
		if err := n3Read(txn, operationKey(r.BridgeType, r.Direction, r.Nonce), &op); err != nil {
			return nil, err
		}
		if normalizeTokenKeyPart(strVal(op.TokenContract)) != r.SourceToken || normalizeTokenKeyPart(strVal(op.DestTokenContract)) != r.DestinationToken {
			return nil, ErrNotFound
		}
		return &op, nil
	}
	dst := r.DestinationToken
	if dst == "unknown" {
		dst = ""
	}
	return tokenOperationByDestToken(txn, r.Direction, r.Nonce, dst)
}

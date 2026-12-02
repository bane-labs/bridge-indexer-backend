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
	// The stored operation it names: its legacy status (empty when none)
	// and, for tokens, its pair.
	OperationStatus      string `json:"operation_status,omitempty"`
	OperationSourceToken string `json:"operation_source_token,omitempty"`
	OperationDestToken   string `json:"operation_destination_token,omitempty"`
	// "completed": the operation is stored pending or stuck, so the deferred
	// completion was orphaned by a race (#61); the repair completes the
	// operation from it and removes it. "superseded": another deferred
	// completion of the same operation is applied instead (the one the source
	// checkpoint prefers); kept. "awaiting_source": no operation is stored
	// yet; kept. "already_completed": kept. "ambiguous": several stored token
	// pairs match; kept, never guessed.
	Action string `json:"action"`
}

var errAmbiguousPair = errors.New("several token pairs match")

type deferredMatch struct {
	record DeferredCompletionRecord
	op     *types.BridgeOperation
}

// RepairOrphanedDeferredCompletions finds deferred completions whose source
// operation is stored but still pending or stuck (#61: a destination
// completion raced the source checkpoint) and, with apply, completes each
// such operation from its deferred completion, as the source checkpoint
// would have, and removes that deferred record, in one transaction. A token
// record matches only the operation of its exact pair, or else the one
// operation with its destination token; anything ambiguous is reported and
// left alone. It reads only deferred completions and the operations they
// name, and writes nothing else: lifecycle evidence and result-message
// indexes are untouched. Without apply nothing is written. A second run
// completes nothing.
func (os *OperationStore) RepairOrphanedDeferredCompletions(apply bool) ([]DeferredCompletionRecord, error) {
	var out []DeferredCompletionRecord
	run := func(txn *badger.Txn) error {
		out = nil
		chosen := map[string]deferredMatch{} // by operation key
		matched := map[string]string{}       // deferred key -> operation key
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
			case errors.Is(err, errAmbiguousPair):
				r.Action = "ambiguous"
			case err != nil:
				it.Close()
				return err
			default:
				r.OperationStatus = string(op.Status)
				if op.BridgeType == types.BridgeTypeToken {
					r.OperationSourceToken, r.OperationDestToken = normalizeTokenKeyPart(strVal(op.TokenContract)), normalizeTokenKeyPart(strVal(op.DestTokenContract))
				}
				r.Action = "already_completed"
				if op.Status == types.StatusPending || op.Status == types.StatusStuck {
					r.Action = "completed"
					opKey := operationKeyForOp(op)
					matched[key] = opKey
					// One deferred completion per operation: the one the
					// source checkpoint prefers.
					if prev, ok := chosen[opKey]; !ok || deferredRank(r) < deferredRank(prev.record) {
						chosen[opKey] = deferredMatch{r, op}
					}
				}
			}
			out = append(out, r)
		}
		it.Close()
		for i := range out {
			if opKey, ok := matched[out[i].Key]; ok && chosen[opKey].record.Key != out[i].Key {
				out[i].Action = "superseded"
			}
		}
		if !apply {
			return nil
		}
		for _, m := range chosen {
			c := DestinationCompletion{BridgeType: m.record.BridgeType, Direction: m.record.Direction, Nonce: m.record.Nonce,
				DestBlock: m.record.DestBlock, DestTxHash: m.record.DestTxHash, CompletedAt: m.record.CompletedAt}
			if err := completeOperation(txn, m.op, c, true); err != nil {
				return err
			}
			if err := txn.Delete([]byte(m.record.Key)); err != nil {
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

// deferredRank orders the deferred completions of one operation as the
// source checkpoint reads them: exact pair, by destination token, unscoped.
func deferredRank(r DeferredCompletionRecord) int {
	switch {
	case r.SourceToken != "" && r.SourceToken != "unknown":
		return 0
	case r.DestinationToken != "" && r.DestinationToken != "unknown":
		return 1
	}
	return 2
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

// deferredOperation finds the operation a deferred completion names. A token
// record matches strictly: the operation of its exact pair, else the single
// stored operation of the nonce with its destination token (any pair for an
// unscoped record); errAmbiguousPair when several match.
func deferredOperation(txn *badger.Txn, r DeferredCompletionRecord) (*types.BridgeOperation, error) {
	if r.BridgeType != types.BridgeTypeToken {
		var op types.BridgeOperation
		if err := n3Read(txn, operationKey(r.BridgeType, r.Direction, r.Nonce), &op); err != nil {
			return nil, err
		}
		return &op, nil
	}
	exact := r.SourceToken != "unknown" && r.DestinationToken != "unknown"
	matches := func(op *types.BridgeOperation) bool {
		if r.DestinationToken != "unknown" && normalizeTokenKeyPart(strVal(op.DestTokenContract)) != r.DestinationToken {
			return false
		}
		return !exact || normalizeTokenKeyPart(strVal(op.TokenContract)) == r.SourceToken
	}
	var candidates []*types.BridgeOperation
	var legacy types.BridgeOperation
	switch err := n3Read(txn, operationKey(r.BridgeType, r.Direction, r.Nonce), &legacy); {
	case err == nil && matches(&legacy):
		candidates = append(candidates, &legacy)
	case err != nil && !errors.Is(err, ErrNotFound):
		return nil, err
	}
	prefix := []byte(operationKey(r.BridgeType, r.Direction, r.Nonce) + ":")
	it := txn.NewIterator(badger.IteratorOptions{Prefix: prefix})
	for it.Rewind(); it.Valid(); it.Next() {
		var op types.BridgeOperation
		if err := it.Item().Value(func(v []byte) error { return json.Unmarshal(v, &op) }); err != nil {
			it.Close()
			return nil, err
		}
		if matches(&op) {
			candidates = append(candidates, &op)
		}
	}
	it.Close()
	switch len(candidates) {
	case 0:
		return nil, ErrNotFound
	case 1:
		return candidates[0], nil
	}
	return nil, errAmbiguousPair
}

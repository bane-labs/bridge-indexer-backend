package datastore

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	badger "github.com/dgraph-io/badger/v4"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// Key schema:
//   op:{bridge_type}:{direction}:{nonce}                          → BridgeOperation JSON
//   idx:status:{status}:{bridge_type}:{direction}:{nonce}         → [] (secondary index)

// OperationFilter defines query parameters for ListOperations.
type OperationFilter struct {
	BridgeType *types.BridgeType
	Direction  *types.Direction
	Status     *types.OperationStatus
	Limit      int
	Offset     int
}

// OperationStore provides bridge operation CRUD on top of Store.
type OperationStore struct {
	store            *Store
	bridgeStateStore *BridgeStateStore
}

type deferredCompletion struct {
	DestBlock      uint64    `json:"dest_block"`
	DestTxHash     string    `json:"dest_tx_hash"`
	CompletionTime time.Time `json:"completion_time"`
}

// NewOperationStore creates a new OperationStore.
func NewOperationStore(store *Store, bridgeStateStore *BridgeStateStore) *OperationStore {
	return &OperationStore{store: store, bridgeStateStore: bridgeStateStore}
}

func operationKey(bt types.BridgeType, dir types.Direction, nonce uint64) string {
	return fmt.Sprintf("op:%s:%s:%d", bt, dir, nonce)
}

func statusIndexKey(status types.OperationStatus, bt types.BridgeType, dir types.Direction, nonce uint64) string {
	return fmt.Sprintf("idx:status:%s:%s:%s:%d", status, bt, dir, nonce)
}

func normalizeTokenKeyPart(token string) string {
	s := strings.TrimSpace(strings.ToLower(token))
	s = strings.TrimPrefix(s, "0x")
	s = strings.TrimPrefix(s, "0X")
	if s == "" {
		return "unknown"
	}
	return s
}

func tokenPairSuffix(srcToken, dstToken *string) string {
	src := "unknown"
	dst := "unknown"
	if srcToken != nil {
		src = normalizeTokenKeyPart(*srcToken)
	}
	if dstToken != nil {
		dst = normalizeTokenKeyPart(*dstToken)
	}
	return src + ":" + dst
}

func operationKeyForOp(op *types.BridgeOperation) string {
	base := operationKey(op.BridgeType, op.Direction, op.Nonce)
	if op.BridgeType != types.BridgeTypeToken {
		return base
	}
	return base + ":" + tokenPairSuffix(op.TokenContract, op.DestTokenContract)
}

func statusIndexKeyForOp(status types.OperationStatus, op *types.BridgeOperation) string {
	base := statusIndexKey(status, op.BridgeType, op.Direction, op.Nonce)
	if op.BridgeType != types.BridgeTypeToken {
		return base
	}
	return base + ":" + tokenPairSuffix(op.TokenContract, op.DestTokenContract)
}

func deferredCompletionKey(bt types.BridgeType, dir types.Direction, nonce uint64, srcToken, dstToken *string) string {
	base := fmt.Sprintf("deferred_completion:%s:%s:%d", bt, dir, nonce)
	if bt != types.BridgeTypeToken {
		return base
	}
	return base + ":" + tokenPairSuffix(srcToken, dstToken)
}

// SaveOperation persists a bridge operation with its status index atomically.
func (os *OperationStore) SaveOperation(op *types.BridgeOperation) error {
	opKey := operationKeyForOp(op)
	idxKey := statusIndexKeyForOp(op.Status, op)

	return os.store.BatchWrite([]WriteOp{
		{Key: opKey, Value: op},
		{Key: idxKey, Value: []byte{}},
	})
}

// GetOperation retrieves a single operation by its composite key.
func (os *OperationStore) GetOperation(bt types.BridgeType, dir types.Direction, nonce uint64) (*types.BridgeOperation, error) {
	if bt == types.BridgeTypeToken {
		return os.getTokenOperationByDestToken(dir, nonce, "")
	}
	var op types.BridgeOperation
	if err := os.store.Get(operationKey(bt, dir, nonce), &op); err != nil {
		return nil, err
	}
	return &op, nil
}

// UpdateOperationCompletion completes an operation from a destination event,
// or records a deferred completion when the operation is not stored yet, in
// one retried transaction (see applyCompletion).
func (os *OperationStore) UpdateOperationCompletion(
	bt types.BridgeType,
	dir types.Direction,
	nonce uint64,
	destBlock uint64,
	destTxHash string,
	completionTime time.Time,
) error {
	return os.ApplyDestinationCompletions([]DestinationCompletion{{BridgeType: bt, Direction: dir, Nonce: nonce, DestBlock: destBlock, DestTxHash: destTxHash, CompletedAt: completionTime}})
}

// UpdateTokenOperationCompletionByDestToken is UpdateOperationCompletion for
// the token pair of a nonce whose destination token is destToken.
func (os *OperationStore) UpdateTokenOperationCompletionByDestToken(
	dir types.Direction,
	nonce uint64,
	destToken string,
	destBlock uint64,
	destTxHash string,
	completionTime time.Time,
) error {
	return os.ApplyDestinationCompletions([]DestinationCompletion{{BridgeType: types.BridgeTypeToken, Direction: dir, Nonce: nonce, DestToken: destToken,
		DestBlock: destBlock, DestTxHash: destTxHash, CompletedAt: completionTime}})
}

// UpdateMessageDepositMirror mirrors Neo->EVM message nonce/root observed on
// NeoX into directional bridge state for message deposits (neo_n3->neo_x):
// the destination state from this Neo X observation, and a synthetic source
// state (no N3 block, transaction or time). This is a best-effort fallback
// for historical windows where N3 MessageSend source ops are missing.
func (os *OperationStore) UpdateMessageDepositMirror(
	nonce uint64,
	root string,
	observedBlock uint64,
	observedTxHash string,
	observedTime time.Time,
) error {
	if os.bridgeStateStore == nil {
		return nil
	}
	instanceID := BuildInstanceID(string(types.BridgeTypeMessage), "neo_n3", "neo_x", nil, nil)
	os.bridgeStateStore.ensureMetadata(instanceID, &types.BridgeOperation{
		BridgeType:       types.BridgeTypeMessage,
		Direction:        types.DirectionDeposit,
		SourceChain:      "neo_n3",
		DestinationChain: "neo_x",
		FromAddress:      "unknown",
		ToAddress:        "",
	})

	rootPtr := &root

	// Source bookkeeping only: the nonce and root are the destination's
	// view; the N3 request's block, transaction and time are unavailable
	// here, and the N3 MessageSend replaces this state when it is indexed.
	src := &types.ChainState{Synthetic: true, Nonce: nonce, Root: rootPtr, IndexedAt: time.Now()}
	dst := BuildDestChainState(nonce, observedBlock, observedTxHash, observedTime, rootPtr)
	// Read and write in one transaction: a source state the N3 indexer
	// commits meanwhile conflicts and is re-read, never overwritten.
	return retryLifecycleWrite(os.store.db, func(txn *badger.Txn) error {
		if err := raiseChainState(txn, bridgeSrcPrefix+instanceID, src, false); err != nil {
			return err
		}
		return raiseChainState(txn, bridgeDstPrefix+instanceID, dst, false)
	})
}

func (os *OperationStore) getTokenOperationByDestToken(dir types.Direction, nonce uint64, destToken string) (*types.BridgeOperation, error) {
	var op *types.BridgeOperation
	err := os.store.db.View(func(txn *badger.Txn) error {
		var err error
		op, err = tokenOperationByDestToken(txn, dir, nonce, destToken)
		return err
	})
	return op, err
}

func strVal(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}

// ListOperations returns operations matching the filter.
// Returns (results, totalMatchingCount, error).
func (os *OperationStore) ListOperations(filter OperationFilter) ([]types.BridgeOperation, int, error) {
	results := make([]types.BridgeOperation, 0)
	total := 0
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}
	limit := filter.Limit
	if limit < 0 {
		limit = 0
	}

	if filter.Status != nil {
		// Use secondary index for status-based queries.
		prefix := fmt.Sprintf("idx:status:%s:", *filter.Status)
		if err := os.store.ScanPrefix(prefix, func(key string, _ []byte) error {
			parts := strings.Split(key, ":")
			if len(parts) < 6 {
				return nil // skip malformed
			}
			bt := types.BridgeType(parts[3])
			dir := types.Direction(parts[4])

			if filter.BridgeType != nil && bt != *filter.BridgeType {
				return nil
			}
			if filter.Direction != nil && dir != *filter.Direction {
				return nil
			}

			total++
			if total <= offset {
				return nil
			}
			if limit > 0 && len(results) >= limit {
				return nil
			}

			opKey := fmt.Sprintf("op:%s:%s:%s", parts[3], parts[4], parts[5])
			if len(parts) > 6 {
				opKey += ":" + strings.Join(parts[6:], ":")
			}
			var op types.BridgeOperation
			if err := os.store.Get(opKey, &op); err != nil {
				if errors.Is(err, ErrNotFound) {
					return nil // index orphan, skip
				}
				return err
			}
			results = append(results, op)
			return nil
		}); err != nil {
			return nil, 0, err
		}
	} else {
		// Full scan with in-memory filtering.
		prefix := "op:"
		if filter.BridgeType != nil {
			prefix = fmt.Sprintf("op:%s:", *filter.BridgeType)
		}

		if err := os.store.ScanPrefix(prefix, func(_ string, value []byte) error {
			var op types.BridgeOperation
			if err := json.Unmarshal(value, &op); err != nil {
				return err
			}
			if filter.BridgeType != nil && op.BridgeType != *filter.BridgeType {
				return nil
			}
			if filter.Direction != nil && op.Direction != *filter.Direction {
				return nil
			}

			total++
			if total <= offset {
				return nil
			}
			if limit > 0 && len(results) >= limit {
				return nil
			}

			results = append(results, op)
			return nil
		}); err != nil {
			return nil, 0, err
		}
	}

	return results, total, nil
}

// GetOperationsByIdentity reads the operations of one bridge type,
// direction and nonce by key: one record, or every token pair of a token
// nonce. Unlike GetOperationsByNonce it never scans other operations.
func (os *OperationStore) GetOperationsByIdentity(bt types.BridgeType, dir types.Direction, nonce uint64) ([]types.BridgeOperation, error) {
	var out []types.BridgeOperation
	var op types.BridgeOperation
	switch err := os.store.Get(operationKey(bt, dir, nonce), &op); {
	case err == nil:
		out = append(out, op)
	case !errors.Is(err, ErrNotFound):
		return nil, err
	}
	if bt != types.BridgeTypeToken {
		return out, nil
	}
	err := os.store.ScanPrefix(operationKey(bt, dir, nonce)+":", func(_ string, value []byte) error {
		var op types.BridgeOperation
		if err := json.Unmarshal(value, &op); err != nil {
			return err
		}
		out = append(out, op)
		return nil
	})
	return out, err
}

// GetOperationsByNonce returns all operations across bridge types/directions for a nonce.
func (os *OperationStore) GetOperationsByNonce(nonce uint64) ([]types.BridgeOperation, error) {
	var out []types.BridgeOperation
	err := os.store.ScanPrefix("op:", func(_ string, value []byte) error {
		var op types.BridgeOperation
		if err := json.Unmarshal(value, &op); err != nil {
			return err
		}
		if op.Nonce == nonce {
			out = append(out, op)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// CountOperations returns the count of operations matching the filter.
func (os *OperationStore) CountOperations(filter OperationFilter) (int, error) {
	count := 0
	if filter.Status != nil {
		prefix := fmt.Sprintf("idx:status:%s:", *filter.Status)
		err := os.store.ScanPrefix(prefix, func(key string, _ []byte) error {
			parts := strings.Split(key, ":")
			if len(parts) < 6 {
				return nil
			}
			bt := types.BridgeType(parts[3])
			dir := types.Direction(parts[4])
			if filter.BridgeType != nil && bt != *filter.BridgeType {
				return nil
			}
			if filter.Direction != nil && dir != *filter.Direction {
				return nil
			}
			count++
			return nil
		})
		return count, err
	}

	prefix := "op:"
	if filter.BridgeType != nil {
		prefix = fmt.Sprintf("op:%s:", *filter.BridgeType)
	}

	err := os.store.ScanPrefix(prefix, func(_ string, value []byte) error {
		var op types.BridgeOperation
		if err := json.Unmarshal(value, &op); err != nil {
			return err
		}
		if filter.BridgeType != nil && op.BridgeType != *filter.BridgeType {
			return nil
		}
		if filter.Direction != nil && op.Direction != *filter.Direction {
			return nil
		}
		count++
		return nil
	})
	return count, err
}

// DeleteOperation removes an operation and its status index.
func (os *OperationStore) DeleteOperation(bt types.BridgeType, dir types.Direction, nonce uint64) error {
	// Read existing to find current status for index cleanup.
	op, err := os.GetOperation(bt, dir, nonce)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil // already gone
		}
		return err
	}

	opKey := operationKeyForOp(op)
	idxKey := statusIndexKeyForOp(op.Status, op)

	return os.store.BatchWrite([]WriteOp{
		{Key: opKey, Value: nil},
		{Key: idxKey, Value: nil},
	})
}

// MarkStuck moves a pending operation to stuck and reports whether it did.
// The status is re-read in the write transaction: a completion committed
// since the caller classified the operation (an arrival indexed meanwhile)
// is never overwritten, and conflicts retry.
func (os *OperationStore) MarkStuck(bt types.BridgeType, dir types.Direction, nonce uint64) (bool, error) {
	found, err := os.GetOperation(bt, dir, nonce)
	if err != nil {
		return false, err
	}
	opKey := operationKeyForOp(found)
	marked := false
	err = retryLifecycleWrite(os.store.db, func(txn *badger.Txn) error {
		marked = false
		var op types.BridgeOperation
		if err := n3Read(txn, opKey, &op); err != nil {
			return err
		}
		if op.Status != types.StatusPending {
			return nil
		}
		if err := txn.Delete([]byte(statusIndexKeyForOp(op.Status, &op))); err != nil {
			return err
		}
		op.Status = types.StatusStuck
		if err := n3Set(txn, opKey, &op); err != nil {
			return err
		}
		marked = true
		return n3Set(txn, statusIndexKeyForOp(types.StatusStuck, &op), []byte{})
	})
	return marked, err
}

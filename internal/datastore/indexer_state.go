package datastore

import (
	"encoding/json"
	"fmt"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	badger "github.com/dgraph-io/badger/v4"
)

// Key: "indexer_state:{chain}"

func indexerStateKey(chain string) string {
	return fmt.Sprintf("indexer_state:%s", chain)
}

// SaveNeoXLifecycleCheckpoint commits decoded evidence and the normal indexing
// checkpoint together. A rejected observation cannot advance the checkpoint.
// Claim trace gaps are committed with it, so advancing past a block without
// traces never loses the fact that its indirect claim coverage is missing.
func (s *Store) SaveNeoXLifecycleCheckpoint(state *types.IndexerState, ops []*types.BridgeOperation, extra []WriteOp, observations []LifecycleObservation, gaps ...NeoXClaimTraceGap) error {
	return s.SaveNeoXCheckpoint(state, ops, extra, observations, nil, gaps...)
}

// SaveNeoXCheckpoint is SaveNeoXLifecycleCheckpoint that also applies the
// range's destination completions of N3 source operations (the Neo X event
// processor's legacy completions) in the same transaction, so they commit
// with the checkpoint and conflict with a concurrent N3 checkpoint.
func (s *Store) SaveNeoXCheckpoint(state *types.IndexerState, ops []*types.BridgeOperation, extra []WriteOp, observations []LifecycleObservation, completions []DestinationCompletion, gaps ...NeoXClaimTraceGap) error {
	if state.Chain != "neo_x" {
		return fmt.Errorf("unexpected lifecycle checkpoint chain %q", state.Chain)
	}
	return retryLifecycleWrite(s.db, func(txn *badger.Txn) error {
		// Deferred completions and advanced records are read in this
		// transaction: a destination completion committed meanwhile (the
		// N3 arrival of this message) conflicts it, and the retry applies it.
		get := txnGetter(txn)
		writeOps := []WriteOp{{Key: indexerStateKey(state.Chain), Value: state}}
		for _, op := range ops {
			// A stored completed or stuck record is kept as it is, and so is
			// any deferred completion naming it (for the repair).
			if op.Status == types.StatusPending && operationAdvanced(get, operationKeyForOp(op)) {
				continue
			}
			normalized, err := reconcileDeferredCompletionWith(get, op, &writeOps)
			if err != nil {
				return err
			}
			claimTokenDeferredKeys(normalized, &writeOps)
			writeOps = append(writeOps, WriteOp{Key: operationKeyForOp(normalized), Value: normalized},
				WriteOp{Key: statusIndexKeyForOp(normalized.Status, normalized), Value: []byte{}})
		}
		writeOps = append(writeOps, extra...)
		for _, c := range completions {
			if err := applyCompletion(txn, c, true); err != nil {
				return err
			}
		}
		if checkpointReadHook != nil {
			checkpointReadHook(state.Chain)
		}
		if err := writeLifecycleObservations(txn, observations); err != nil {
			return err
		}
		if err := writeNeoXClaimTraceGaps(txn, state.LastBlockHeight, gaps); err != nil {
			return err
		}
		for _, op := range writeOps {
			if op.Registration != nil {
				if err := applyTokenRegistration(txn, op.Registration); err != nil {
					return err
				}
				continue
			}
			if op.Value == nil {
				if err := txn.Delete([]byte(op.Key)); err != nil {
					return err
				}
				continue
			}
			data, err := json.Marshal(op.Value)
			if err != nil {
				return err
			}
			if err := txn.Set([]byte(op.Key), data); err != nil {
				return err
			}
		}
		return nil
	})
}

// SaveIndexerState persists the indexer checkpoint for a chain.
func (s *Store) SaveIndexerState(state *types.IndexerState) error {
	return s.Set(indexerStateKey(state.Chain), state)
}

// GetIndexerState retrieves the indexer checkpoint for a chain.
func (s *Store) GetIndexerState(chain string) (*types.IndexerState, error) {
	var state types.IndexerState
	if err := s.Get(indexerStateKey(chain), &state); err != nil {
		return nil, err
	}
	return &state, nil
}

// SaveIndexerStateWithOperations atomically saves an indexer checkpoint together
// with one or more bridge operations. This satisfies the Metis requirement that
// checkpoint and operation data are written in the same transaction.
//
// Operations that already exist with a more advanced status (completed/stuck)
// are skipped to prevent re-indexing from overwriting completion data.
func (s *Store) SaveIndexerStateWithOperations(state *types.IndexerState, ops []*types.BridgeOperation) error {
	writeOps := make([]WriteOp, 0, 1+len(ops)*4)

	// Checkpoint.
	writeOps = append(writeOps, WriteOp{
		Key:   indexerStateKey(state.Chain),
		Value: state,
	})

	// Operations + status indexes.
	for _, op := range ops {
		normalizedOp, err := s.reconcileDeferredCompletion(op, &writeOps)
		if err != nil {
			return err
		}
		opKey := operationKeyForOp(normalizedOp)
		if normalizedOp.Status == types.StatusPending && s.operationAlreadyAdvanced(opKey) {
			continue
		}
		idxKey := statusIndexKeyForOp(normalizedOp.Status, normalizedOp)
		writeOps = append(writeOps,
			WriteOp{Key: opKey, Value: normalizedOp},
			WriteOp{Key: idxKey, Value: []byte{}},
		)
	}

	return s.BatchWrite(writeOps)
}

// SaveIndexerStateWithOperationsAndExtra atomically saves an indexer checkpoint,
// bridge operations, and additional write operations (e.g., bridge state updates)
// in a single batch.
//
// Operations that already exist with a more advanced status (completed/stuck)
// are skipped to prevent re-indexing from overwriting completion data.
func (s *Store) SaveIndexerStateWithOperationsAndExtra(state *types.IndexerState, ops []*types.BridgeOperation, extra []WriteOp) error {
	writeOps := make([]WriteOp, 0, 1+len(ops)*4+len(extra))

	writeOps = append(writeOps, WriteOp{
		Key:   indexerStateKey(state.Chain),
		Value: state,
	})

	for _, op := range ops {
		normalizedOp, err := s.reconcileDeferredCompletion(op, &writeOps)
		if err != nil {
			return err
		}
		opKey := operationKeyForOp(normalizedOp)
		if normalizedOp.Status == types.StatusPending && s.operationAlreadyAdvanced(opKey) {
			continue
		}
		idxKey := statusIndexKeyForOp(normalizedOp.Status, normalizedOp)
		writeOps = append(writeOps,
			WriteOp{Key: opKey, Value: normalizedOp},
			WriteOp{Key: idxKey, Value: []byte{}},
		)
	}

	writeOps = append(writeOps, extra...)

	return s.BatchWrite(writeOps)
}

// operationAlreadyAdvanced returns true if the operation at opKey already exists
// with a completed or stuck status. This prevents re-indexing from overwriting
// completion data with a fresh pending operation.
func (s *Store) operationAlreadyAdvanced(opKey string) bool {
	return operationAdvanced(s.Get, opKey)
}

func operationAdvanced(get getter, opKey string) bool {
	var existing types.BridgeOperation
	if err := get(opKey, &existing); err != nil {
		return false
	}
	return existing.Status == types.StatusCompleted || existing.Status == types.StatusStuck
}

func (s *Store) reconcileDeferredCompletion(op *types.BridgeOperation, writeOps *[]WriteOp) (*types.BridgeOperation, error) {
	return reconcileDeferredCompletionWith(s.Get, op, writeOps)
}

// checkpointReadHook, when set (tests only), runs inside a live checkpoint
// transaction after its reads and before its writes, so a test can commit the
// other chain's write at exactly that point. Package-level: tests that set
// it must not run in parallel.
var checkpointReadHook func(chain string)

// getter reads a stored value: Store.Get, or n3Read in a transaction, where
// the read joins the transaction's conflict set.
type getter func(key string, dest any) error

// txnGetter reads inside txn, so a concurrent commit to a key read here
// aborts txn with a conflict (retried by retryLifecycleWrite).
func txnGetter(txn *badger.Txn) getter {
	return func(key string, dest any) error { return n3Read(txn, key, dest) }
}

// reconcileDeferredCompletionWith completes a pending source operation from
// the destination completion recorded before it was stored.
func reconcileDeferredCompletionWith(get getter, op *types.BridgeOperation, writeOps *[]WriteOp) (*types.BridgeOperation, error) {
	if op.Status != types.StatusPending {
		return op, nil
	}

	var deferred deferredCompletion
	dcKey := deferredCompletionKey(op.BridgeType, op.Direction, op.Nonce, op.TokenContract, op.DestTokenContract)
	if err := get(dcKey, &deferred); err != nil {
		// Backward compatibility for previously unscoped token deferred records.
		if op.BridgeType == types.BridgeTypeToken {
			fallbackKeys := []string{
				deferredCompletionKey(op.BridgeType, op.Direction, op.Nonce, nil, op.DestTokenContract),
				deferredCompletionKey(op.BridgeType, op.Direction, op.Nonce, nil, nil),
			}
			found := false
			for _, k := range fallbackKeys {
				if legacyErr := get(k, &deferred); legacyErr == nil {
					dcKey = k
					found = true
					break
				} else if legacyErr != ErrNotFound {
					return nil, fmt.Errorf("get deferred completion %s: %w", k, legacyErr)
				}
			}
			if !found {
				if err == ErrNotFound {
					return op, nil
				}
				return nil, fmt.Errorf("get deferred completion %s: %w", dcKey, err)
			}
		} else if err == ErrNotFound {
			return op, nil
		} else {
			return nil, fmt.Errorf("get deferred completion %s: %w", dcKey, err)
		}
	}
	normalized := *op
	normalized.Status = types.StatusCompleted
	normalized.DestBlockHeight = &deferred.DestBlock
	destTx := deferred.DestTxHash
	normalized.DestTxHash = &destTx
	completionTime := deferred.CompletionTime
	normalized.CompletionTimestamp = &completionTime

	*writeOps = append(*writeOps, WriteOp{Key: dcKey, Value: nil})

	instanceID := InstanceIDFromOperation(&normalized)
	var existingMeta types.DirectionalBridgeState
	if err := get(bridgeStateKey(instanceID), &existingMeta); err == ErrNotFound {
		*writeOps = append(*writeOps, WriteOp{
			Key: bridgeStateKey(instanceID),
			Value: &types.DirectionalBridgeState{
				InstanceID: instanceID,
				BridgeType: normalized.BridgeType,
				SrcChain:   normalized.SourceChain,
				DstChain:   normalized.DestinationChain,
				SrcToken:   normalized.TokenContract,
				DstToken:   normalized.DestTokenContract,
			},
		})
	} else if err != nil {
		return nil, fmt.Errorf("get bridge metadata %s: %w", instanceID, err)
	}

	next := BuildDestChainState(normalized.Nonce, deferred.DestBlock, deferred.DestTxHash, deferred.CompletionTime, normalized.Root)
	var currentDst types.ChainState
	if err := get(bridgeDstPrefix+instanceID, &currentDst); err != nil || shouldReplaceChainState(&currentDst, next) {
		*writeOps = append(*writeOps, WriteOp{
			Key:   bridgeDstPrefix + instanceID,
			Value: next,
		})
	}

	return &normalized, nil
}

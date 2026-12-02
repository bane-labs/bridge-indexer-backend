package datastore

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	badger "github.com/dgraph-io/badger/v4"
)

// DestinationCompletion is a destination-chain event that completes a source
// operation in the legacy projection: a call the live event processors make
// (UpdateOperationCompletion / UpdateTokenOperationCompletionByDestToken).
type DestinationCompletion struct {
	BridgeType types.BridgeType
	Direction  types.Direction
	Nonce      uint64
	// Token completions: the destination token that selects the pair. Empty
	// for a token completion without one (any pair of the nonce).
	DestToken   string
	DestBlock   uint64
	DestTxHash  string
	CompletedAt time.Time
}

// completionReadHook, when set (tests only), runs inside a completion's
// transaction after it looked up the operation and before it writes.
// Package-level: tests that set it must not run in parallel.
var completionReadHook func()

// ApplyDestinationCompletions applies completions in one retried transaction.
func (os *OperationStore) ApplyDestinationCompletions(completions []DestinationCompletion) error {
	if len(completions) == 0 {
		return nil
	}
	return retryLifecycleWrite(os.store.db, func(txn *badger.Txn) error {
		for _, c := range completions {
			if err := applyCompletion(txn, c, os.bridgeStateStore != nil); err != nil {
				return err
			}
		}
		return nil
	})
}

// applyCompletion completes the operation c names, or records the completion
// as deferred when the operation is not stored yet. Every decision is read in
// txn, so a concurrent commit to the operation, its deferred completion or
// its status conflicts txn and the retry decides again: a source checkpoint
// storing the operation meanwhile, or the stuck detector marking it.
// raiseStates also raises the directional destination state.
func applyCompletion(txn *badger.Txn, c DestinationCompletion, raiseStates bool) error {
	var op *types.BridgeOperation
	var err error
	if c.BridgeType == types.BridgeTypeToken {
		op, err = tokenOperationByDestToken(txn, c.Direction, c.Nonce, c.DestToken)
	} else {
		op = &types.BridgeOperation{}
		err = n3Read(txn, operationKey(c.BridgeType, c.Direction, c.Nonce), op)
	}
	if completionReadHook != nil {
		completionReadHook()
	}
	if errors.Is(err, ErrNotFound) {
		var dst *string
		if c.BridgeType == types.BridgeTypeToken && c.DestToken != "" {
			d := normalizeTokenKeyPart(c.DestToken)
			dst = &d
		}
		if err := recordDeferredCompletionTxn(txn, deferredCompletionKey(c.BridgeType, c.Direction, c.Nonce, nil, dst), c); err != nil {
			return err
		}
		// Keep the destination-side state visible before the source arrives.
		if !raiseStates {
			return nil
		}
		if c.BridgeType != types.BridgeTypeToken {
			return destFallbackTxn(txn, c)
		}
		if dst != nil {
			return tokenDestFallbackTxn(txn, c, *dst)
		}
		return nil
	}
	if err != nil {
		return err
	}
	return completeOperation(txn, op, c, raiseStates)
}

// completeOperation writes op completed by c, moving its status index from
// its current status, and raises its destination state when raiseStates.
func completeOperation(txn *badger.Txn, op *types.BridgeOperation, c DestinationCompletion, raiseStates bool) error {
	old := op.Status
	op.DestBlockHeight, op.DestTxHash, op.CompletionTimestamp, op.Status = &c.DestBlock, &c.DestTxHash, &c.CompletedAt, types.StatusCompleted
	if err := txn.Delete([]byte(statusIndexKeyForOp(old, op))); err != nil {
		return err
	}
	if err := n3Set(txn, operationKeyForOp(op), op); err != nil {
		return err
	}
	if err := n3Set(txn, statusIndexKeyForOp(types.StatusCompleted, op), []byte{}); err != nil {
		return err
	}
	if !raiseStates {
		return nil
	}
	instance := InstanceIDFromOperation(op)
	if err := ensureBridgeMetadata(txn, types.DirectionalBridgeState{InstanceID: instance, BridgeType: op.BridgeType, SrcChain: op.SourceChain, DstChain: op.DestinationChain,
		SrcToken: op.TokenContract, DstToken: op.DestTokenContract}); err != nil {
		return err
	}
	return raiseChainState(txn, bridgeDstPrefix+instance, BuildDestChainState(op.Nonce, c.DestBlock, c.DestTxHash, c.CompletedAt, op.Root), false)
}

// recordDeferredCompletionTxn keeps the newest completion recorded for key.
func recordDeferredCompletionTxn(txn *badger.Txn, key string, c DestinationCompletion) error {
	var existing deferredCompletion
	switch err := n3Read(txn, key, &existing); {
	case err == nil && existing.DestBlock > c.DestBlock:
		return nil
	case err != nil && !errors.Is(err, ErrNotFound):
		return err
	}
	return n3Set(txn, key, deferredCompletion{DestBlock: c.DestBlock, DestTxHash: c.DestTxHash, CompletionTime: c.CompletedAt})
}

func completionChains(dir types.Direction) (string, string) {
	if dir == types.DirectionWithdrawal {
		return "neo_x", "neo_n3"
	}
	return "neo_n3", "neo_x"
}

// destFallbackTxn raises the native or message destination state from a
// completion whose source operation is not stored yet.
func destFallbackTxn(txn *badger.Txn, c DestinationCompletion) error {
	src, dst := completionChains(c.Direction)
	instance := BuildInstanceID(string(c.BridgeType), src, dst, nil, nil)
	if err := ensureBridgeMetadata(txn, types.DirectionalBridgeState{InstanceID: instance}); err != nil {
		return err
	}
	return raiseDestNonce(txn, instance, c)
}

// tokenDestFallbackTxn does the same for a token pair, when the pair's source
// token is known from the stored bridge metadata of either direction.
func tokenDestFallbackTxn(txn *badger.Txn, c DestinationCompletion, dstToken string) error {
	srcChain, dstChain := completionChains(c.Direction)
	srcToken, ok, err := inferTokenSourceTxn(txn, srcChain, dstChain, dstToken)
	if err != nil || !ok || srcToken == "" || srcToken == "unknown" || dstToken == "unknown" {
		return err
	}
	instance := BuildInstanceID(string(types.BridgeTypeToken), srcChain, dstChain, &srcToken, &dstToken)
	if err := ensureBridgeMetadata(txn, types.DirectionalBridgeState{InstanceID: instance, BridgeType: types.BridgeTypeToken, SrcChain: srcChain, DstChain: dstChain,
		SrcToken: &srcToken, DstToken: &dstToken}); err != nil {
		return err
	}
	return raiseDestNonce(txn, instance, c)
}

// raiseDestNonce writes the completion's destination state (no root) when its
// nonce is above the stored one.
func raiseDestNonce(txn *badger.Txn, instance string, c DestinationCompletion) error {
	var current types.ChainState
	switch err := n3Read(txn, bridgeDstPrefix+instance, &current); {
	case err == nil && c.Nonce <= current.Nonce:
		return nil
	case err != nil && !errors.Is(err, ErrNotFound):
		return err
	}
	return n3Set(txn, bridgeDstPrefix+instance, BuildDestChainState(c.Nonce, c.DestBlock, c.DestTxHash, c.CompletedAt, nil))
}

// inferTokenSourceTxn finds the source token paired with dstToken in the
// stored bridge metadata, from this direction or else the opposite one. It
// is a best-effort hint for the destination-state fallback: an undecodable
// metadata entry is skipped, as before, rather than failing the checkpoint.
func inferTokenSourceTxn(txn *badger.Txn, srcChain, dstChain, dstToken string) (string, bool, error) {
	var states []types.DirectionalBridgeState
	it := txn.NewIterator(badger.IteratorOptions{Prefix: []byte(bridgeStatePrefix)})
	for it.Rewind(); it.Valid(); it.Next() {
		var s types.DirectionalBridgeState
		if it.Item().Value(func(v []byte) error { return json.Unmarshal(v, &s) }) != nil {
			continue
		}
		if s.BridgeType == types.BridgeTypeToken && s.SrcToken != nil && s.DstToken != nil {
			states = append(states, s)
		}
	}
	it.Close()
	for _, s := range states {
		if s.SrcChain == srcChain && s.DstChain == dstChain && normalizeTokenKeyPart(*s.DstToken) == dstToken {
			return normalizeTokenKeyPart(*s.SrcToken), true, nil
		}
	}
	for _, s := range states {
		if s.SrcChain == dstChain && s.DstChain == srcChain && normalizeTokenKeyPart(*s.SrcToken) == dstToken {
			return normalizeTokenKeyPart(*s.DstToken), true, nil
		}
	}
	return "", false, nil
}

// tokenOperationByDestToken resolves the token operation of a nonce whose
// destination token matches (any pair when destToken is empty), reading in
// txn: the legacy unscoped record first, then the pair-scoped records; among
// several matches, one not yet completed.
func tokenOperationByDestToken(txn *badger.Txn, dir types.Direction, nonce uint64, destToken string) (*types.BridgeOperation, error) {
	var legacy types.BridgeOperation
	switch err := n3Read(txn, operationKey(types.BridgeTypeToken, dir, nonce), &legacy); {
	case err == nil:
		if destToken == "" || normalizeTokenKeyPart(strVal(legacy.DestTokenContract)) == normalizeTokenKeyPart(destToken) {
			return &legacy, nil
		}
	case !errors.Is(err, ErrNotFound):
		return nil, err
	}
	prefix := []byte(operationKey(types.BridgeTypeToken, dir, nonce) + ":")
	var matches []types.BridgeOperation
	it := txn.NewIterator(badger.IteratorOptions{Prefix: prefix})
	for it.Rewind(); it.Valid(); it.Next() {
		var op types.BridgeOperation
		if err := it.Item().Value(func(v []byte) error { return json.Unmarshal(v, &op) }); err != nil {
			it.Close()
			return nil, err
		}
		if destToken == "" || normalizeTokenKeyPart(strVal(op.DestTokenContract)) == normalizeTokenKeyPart(destToken) {
			matches = append(matches, op)
		}
	}
	it.Close()
	switch {
	case len(matches) == 0 && destToken != "":
		// Legacy/unscoped records where token fields were absent.
		return tokenOperationByDestToken(txn, dir, nonce, "")
	case len(matches) == 0:
		return nil, ErrNotFound
	}
	for i := range matches {
		if matches[i].Status != types.StatusCompleted {
			return &matches[i], nil
		}
	}
	return &matches[0], nil
}

// claimTokenDeferredKeys deletes, in a checkpoint transaction storing a token
// operation that no deferred completion completed, the deferred-completion
// keys a destination completion could have written for it (pair-scoped, by
// destination token, unscoped). They are absent, so nothing is lost; the
// deletes make them part of the transaction's writes. A concurrent token
// completion that found no pair-scoped record (a range scan, whose phantom
// Badger cannot detect) read one of these keys, so it conflicts and its retry
// completes the stored operation instead of deferring.
func claimTokenDeferredKeys(op *types.BridgeOperation, writeOps *[]WriteOp) {
	if op.BridgeType != types.BridgeTypeToken || op.Status != types.StatusPending {
		return
	}
	for _, key := range []string{
		deferredCompletionKey(op.BridgeType, op.Direction, op.Nonce, op.TokenContract, op.DestTokenContract),
		deferredCompletionKey(op.BridgeType, op.Direction, op.Nonce, nil, op.DestTokenContract),
		deferredCompletionKey(op.BridgeType, op.Direction, op.Nonce, nil, nil),
	} {
		*writeOps = append(*writeOps, WriteOp{Key: key, Value: nil})
	}
}

package datastore

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	badger "github.com/dgraph-io/badger/v4"
)

// Result messages answer an executable message in the opposite direction:
// either contract's sendResultMessage(relatedNonce) sends the stored result
// of an executed message back as a new message with its own nonce, and its
// metadata carries the related nonce. Anyone may send it, any number of
// times; nothing sends it automatically. The relationship index maps an
// original message to every indexed result message naming it:
//
//	msg_result:v1:{original direction}:{original nonce}:{result nonce}
//
// It is maintained in the same transaction as every lifecycle write (live
// indexing and recovery alike). ReconcileResultIndex rebuilds it from the
// stored records at every start, which covers records written before it
// existed and by builds that do not maintain it.
const messageResultPrefix = "msg_result:v1:"

// ResultRelation is the original message a result message names.
type ResultRelation struct {
	Original OperationIdentity
	// Where the related nonce was read: "source" (MessageSend) or
	// "destination_store" (Store metadata, relayer-encoded).
	MetadataSource string
}

// ResultMessageRef is one indexed result message of an original message.
type ResultMessageRef struct {
	Identity       OperationIdentity
	MetadataSource string
}

type resultIndexValue struct {
	MetadataSource string `json:"metadata_source"`
}

func resultIndexKey(original OperationIdentity, resultNonce uint64) string {
	return fmt.Sprintf("%s%s:%d:%d", messageResultPrefix, original.Direction, original.Nonce, resultNonce)
}

func oppositeDirection(d types.Direction) types.Direction {
	if d == types.DirectionDeposit {
		return types.DirectionWithdrawal
	}
	return types.DirectionDeposit
}

// ResultRelationOf returns the original message that the result message id
// names in its own metadata, or nil when id is not a result message or its
// metadata is unknown. The original goes the opposite way: a result is sent
// from the chain that executed the original.
func ResultRelationOf(id OperationIdentity, l *OperationLifecycle) *ResultRelation {
	if id.BridgeType != types.BridgeTypeMessage || l == nil {
		return nil
	}
	b, chain, source := MessageMetadataBytes(l)
	if b == nil {
		return nil
	}
	typ, md := DecodeMessageMetadata(chain, b)
	if typ != "return" || md == nil || md.RelatedMessageNonce == nil {
		return nil
	}
	nonce, err := strconv.ParseUint(*md.RelatedMessageNonce, 10, 64)
	if err != nil {
		return nil
	}
	return &ResultRelation{Original: OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: oppositeDirection(id.Direction), Nonce: nonce}, MetadataSource: source}
}

// updateResultIndex replaces the index entry of the result message id when
// its relation changed from before to after.
func updateResultIndex(txn *badger.Txn, id OperationIdentity, before, after *ResultRelation) error {
	if before != nil && after != nil && *before == *after {
		return nil
	}
	if before != nil {
		if err := txn.Delete([]byte(resultIndexKey(before.Original, id.Nonce))); err != nil {
			return err
		}
	}
	if after == nil {
		return nil
	}
	return n3Set(txn, resultIndexKey(after.Original, id.Nonce), resultIndexValue{MetadataSource: after.MetadataSource})
}

// ListResultMessages returns the indexed result messages of original, by
// nonce. It reads only original's own index entries.
func (os *OperationStore) ListResultMessages(original OperationIdentity) ([]ResultMessageRef, error) {
	if original.BridgeType != types.BridgeTypeMessage {
		return nil, errors.New("only messages have result messages")
	}
	prefix := fmt.Sprintf("%s%s:%d:", messageResultPrefix, original.Direction, original.Nonce)
	var out []ResultMessageRef
	err := os.store.ScanPrefix(prefix, func(key string, value []byte) error {
		nonce, err := strconv.ParseUint(strings.TrimPrefix(key, prefix), 10, 64)
		if err != nil {
			return fmt.Errorf("result index key %q: %w", key, err)
		}
		var v resultIndexValue
		if err := json.Unmarshal(value, &v); err != nil {
			return err
		}
		out = append(out, ResultMessageRef{Identity: OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: oppositeDirection(original.Direction), Nonce: nonce},
			MetadataSource: v.MetadataSource})
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Identity.Nonce < out[j].Identity.Nonce }) // keys sort as strings
	return out, err
}

// ResultIndexState is the progress of a reconciliation of the index with
// the stored records. A build without the index (an older one) writes
// lifecycle records without maintaining it and without touching this state,
// so every start of this build begins a new reconciliation (ResetResultIndex)
// before serving, and lookups are reported incomplete until it completes.
type ResultIndexState struct {
	// "records": index every stored message record; then "entries": remove
	// entries their result record no longer supports.
	Phase       string     `json:"phase,omitempty"`
	Next        string     `json:"next"` // last key processed in the phase
	Records     int        `json:"records"`
	Entries     int        `json:"entries"`
	Removed     int        `json:"removed"`
	Complete    bool       `json:"complete"`
	StartedAt   *time.Time `json:"started_at,omitempty"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

const resultIndexStateKey = "msg_result_index:v1"

// GetResultIndexState returns the reconciliation progress (zero before the
// first one starts).
func (os *OperationStore) GetResultIndexState() (ResultIndexState, error) {
	var st ResultIndexState
	err := os.store.Get(resultIndexStateKey, &st)
	if errors.Is(err, ErrNotFound) {
		return ResultIndexState{}, nil
	}
	return st, err
}

// ResetResultIndex starts a new reconciliation: the index is not trusted as
// complete until ReconcileResultIndex has checked every stored record and
// entry again. Call it at startup, before serving.
func (os *OperationStore) ResetResultIndex(now time.Time) error {
	at := now.UTC()
	return os.store.Set(resultIndexStateKey, ResultIndexState{Phase: "records", StartedAt: &at})
}

// ReconcileResultIndex advances the reconciliation by up to limit keys and
// records progress in the same transaction. It reads stored data only (no
// chain access), is idempotent and resumes from its cursor. The "records"
// phase sets the entry of every stored result message; the "entries" phase
// deletes entries whose result record does not name that original (left by
// writes that did not maintain the index). Live writes of this build
// maintain the index themselves, so keys inserted behind a cursor are
// already correct; a live write to a key a batch read aborts the batch with
// a conflict, and it is retried.
func (os *OperationStore) ReconcileResultIndex(limit int, now time.Time) (ResultIndexState, error) {
	var st ResultIndexState
	err := retryLifecycleWrite(os.store.db, func(txn *badger.Txn) error {
		st = ResultIndexState{}
		if err := n3Read(txn, resultIndexStateKey, &st); err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if st.Complete {
			return nil
		}
		var done bool
		var err error
		if st.Phase == "entries" {
			done, err = reconcileEntries(txn, &st, limit)
		} else {
			st.Phase = "records"
			done, err = reconcileRecords(txn, &st, limit)
		}
		if err != nil {
			return err
		}
		switch {
		case done && st.Phase == "records":
			st.Phase, st.Next = "entries", ""
		case done:
			at := now.UTC()
			st.Complete, st.CompletedAt = true, &at
		}
		return n3Set(txn, resultIndexStateKey, st)
	})
	return st, err
}

func seekAfter(prefix, next string) []byte {
	if next == "" {
		return []byte(prefix)
	}
	return []byte(next + "\x00")
}

// reconcileRecords sets the entry of each stored result message record
// after the cursor; done when no record is left.
func reconcileRecords(txn *badger.Txn, st *ResultIndexState, limit int) (bool, error) {
	const prefix = "lifecycle:v1:message:"
	it := txn.NewIterator(badger.IteratorOptions{Prefix: []byte(prefix)})
	defer it.Close()
	n := 0
	for it.Seek(seekAfter(prefix, st.Next)); it.ValidForPrefix([]byte(prefix)); it.Next() {
		if n == limit {
			return false, nil
		}
		key := string(it.Item().KeyCopy(nil))
		id, err := messageIdentityFromKey(key)
		if err != nil {
			return false, err
		}
		var l OperationLifecycle
		if err := it.Item().Value(func(v []byte) error { return json.Unmarshal(v, &l) }); err != nil {
			return false, err
		}
		if rel := ResultRelationOf(id, &l); rel != nil {
			if err := n3Set(txn, resultIndexKey(rel.Original, id.Nonce), resultIndexValue{MetadataSource: rel.MetadataSource}); err != nil {
				return false, err
			}
		}
		st.Next, st.Records, n = key, st.Records+1, n+1
	}
	return true, nil
}

// reconcileEntries deletes each entry after the cursor whose result record
// does not name its original; done when no entry is left.
func reconcileEntries(txn *badger.Txn, st *ResultIndexState, limit int) (bool, error) {
	it := txn.NewIterator(badger.IteratorOptions{Prefix: []byte(messageResultPrefix)})
	defer it.Close()
	n := 0
	for it.Seek(seekAfter(messageResultPrefix, st.Next)); it.ValidForPrefix([]byte(messageResultPrefix)); it.Next() {
		if n == limit {
			return false, nil
		}
		key := string(it.Item().KeyCopy(nil))
		original, resultNonce, err := parseResultIndexKey(key)
		if err != nil {
			return false, err
		}
		result := OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: oppositeDirection(original.Direction), Nonce: resultNonce}
		var l *OperationLifecycle
		recordKey, _ := result.key()
		switch item, err := txn.Get([]byte(recordKey)); {
		case err == nil:
			l = &OperationLifecycle{}
			if err := item.Value(func(v []byte) error { return json.Unmarshal(v, l) }); err != nil {
				return false, err
			}
		case !errors.Is(err, badger.ErrKeyNotFound):
			return false, err
		}
		if rel := ResultRelationOf(result, l); rel == nil || rel.Original != original {
			if err := txn.Delete([]byte(key)); err != nil {
				return false, err
			}
			st.Removed++
		}
		st.Next, st.Entries, n = key, st.Entries+1, n+1
	}
	return true, nil
}

func parseResultIndexKey(key string) (OperationIdentity, uint64, error) {
	parts := strings.Split(strings.TrimPrefix(key, messageResultPrefix), ":")
	if len(parts) != 3 || (parts[0] != string(types.DirectionDeposit) && parts[0] != string(types.DirectionWithdrawal)) {
		return OperationIdentity{}, 0, fmt.Errorf("invalid result index key %q", key)
	}
	nonce, err1 := strconv.ParseUint(parts[1], 10, 64)
	result, err2 := strconv.ParseUint(parts[2], 10, 64)
	if err1 != nil || err2 != nil {
		return OperationIdentity{}, 0, fmt.Errorf("invalid result index key %q", key)
	}
	return OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.Direction(parts[0]), Nonce: nonce}, result, nil
}

func messageIdentityFromKey(key string) (OperationIdentity, error) {
	parts := strings.Split(strings.TrimPrefix(key, "lifecycle:v1:message:"), ":")
	if len(parts) != 2 || (parts[0] != string(types.DirectionDeposit) && parts[0] != string(types.DirectionWithdrawal)) {
		return OperationIdentity{}, fmt.Errorf("invalid message lifecycle key %q", key)
	}
	nonce, err := strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return OperationIdentity{}, fmt.Errorf("invalid message lifecycle key %q", key)
	}
	return OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.Direction(parts[0]), Nonce: nonce}, nil
}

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
// indexing and recovery alike), and PopulateResultIndex adds it for records
// written before it existed.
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

// ResultIndexState is the progress of PopulateResultIndex over the message
// lifecycle records stored before the index existed.
type ResultIndexState struct {
	Next        string     `json:"next"` // last lifecycle key processed
	Records     int        `json:"records"`
	Complete    bool       `json:"complete"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

const resultIndexStateKey = "msg_result_index:v1"

// GetResultIndexState returns the population progress (zero before it starts).
func (os *OperationStore) GetResultIndexState() (ResultIndexState, error) {
	var st ResultIndexState
	err := os.store.Get(resultIndexStateKey, &st)
	if errors.Is(err, ErrNotFound) {
		return ResultIndexState{}, nil
	}
	return st, err
}

// PopulateResultIndex indexes up to limit stored message lifecycle records
// after the persisted cursor, in key order, and records progress in the same
// transaction. It only reads stored records (no chain access), is idempotent
// and resumes after a restart. A concurrent lifecycle write to a record it
// read aborts the batch with a conflict, and it is retried; the live write
// maintains the index itself.
func (os *OperationStore) PopulateResultIndex(limit int, now time.Time) (ResultIndexState, error) {
	const prefix = "lifecycle:v1:message:"
	var st ResultIndexState
	err := retryLifecycleWrite(os.store.db, func(txn *badger.Txn) error {
		st = ResultIndexState{}
		if err := n3Read(txn, resultIndexStateKey, &st); err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if st.Complete {
			return nil
		}
		it := txn.NewIterator(badger.IteratorOptions{Prefix: []byte(prefix)})
		defer it.Close()
		seek := []byte(prefix)
		if st.Next != "" {
			seek = []byte(st.Next + "\x00")
		}
		n := 0
		for it.Seek(seek); it.ValidForPrefix([]byte(prefix)); it.Next() {
			if n == limit {
				return n3Set(txn, resultIndexStateKey, st)
			}
			key := string(it.Item().KeyCopy(nil))
			id, err := messageIdentityFromKey(key)
			if err != nil {
				return err
			}
			var l OperationLifecycle
			if err := it.Item().Value(func(v []byte) error { return json.Unmarshal(v, &l) }); err != nil {
				return err
			}
			if rel := ResultRelationOf(id, &l); rel != nil {
				if err := n3Set(txn, resultIndexKey(rel.Original, id.Nonce), resultIndexValue{MetadataSource: rel.MetadataSource}); err != nil {
					return err
				}
			}
			st.Next, st.Records, n = key, st.Records+1, n+1
		}
		at := now.UTC()
		st.Complete, st.CompletedAt = true, &at
		return n3Set(txn, resultIndexStateKey, st)
	})
	return st, err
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

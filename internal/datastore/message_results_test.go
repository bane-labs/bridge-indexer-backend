package datastore

// Synthetic records: metadata bytes are built here in each chain's encoding.
// Recorded mainnet result messages are replayed through the live decoders in
// internal/indexer/message_results_test.go.

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"testing"
	"time"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

func evmWord(v uint64) []byte { return new(big.Int).SetUint64(v).FillBytes(make([]byte, 32)) }

// evmResultMetadata is AMBTypes.MetadataResult: type 2, timestamp, sender, related nonce.
func evmResultMetadata(related uint64) string {
	b := append(append(append(evmWord(2), evmWord(1_700_000_000)...), evmWord(0xaa)...), evmWord(related)...)
	return fmt.Sprintf("0x%x", b)
}

// n3ResultMetadata is NeoMetadataResult: [2, timestamp, sender, initialMessageNonce].
func n3ResultMetadata(t *testing.T, related uint64) string {
	b, err := stackitem.Serialize(stackitem.NewArray([]stackitem.Item{stackitem.Make(2), stackitem.Make(1_700_000_000_000),
		stackitem.NewByteArray(make([]byte, 20)), stackitem.Make(int64(related))}))
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", b)
}

func msgID(dir types.Direction, nonce uint64) OperationIdentity {
	return OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: dir, Nonce: nonce}
}

// sentResult records the source MessageSend of a result message.
func sentResult(t *testing.T, os *OperationStore, id OperationIdentity, metadata string) {
	t.Helper()
	chain := "neo_n3"
	if id.Direction == types.DirectionWithdrawal {
		chain = "neo_x"
	}
	e := lifecycleEvidence(chain, fmt.Sprintf("send-%d", id.Nonce), id.Nonce)
	e.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, metadata))
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{{id, FactMessageType, e, "return"}}); err != nil {
		t.Fatal(err)
	}
}

func resultNonces(t *testing.T, os *OperationStore, original OperationIdentity) []string {
	t.Helper()
	refs, err := os.ListResultMessages(original)
	if err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, r := range refs {
		out = append(out, fmt.Sprintf("%s:%d:%s", r.Identity.Direction, r.Identity.Nonce, r.MetadataSource))
	}
	return out
}

// A result message links to the original in the opposite direction, never
// to an unrelated message with the same nonce; every result message of an
// original is listed, in nonce order.
func TestResultIndexLinksOppositeDirection(t *testing.T) {
	os := NewOperationStore(newTestStore(t), nil)
	w, d := types.DirectionWithdrawal, types.DirectionDeposit
	sentResult(t, os, msgID(w, 9), evmResultMetadata(5))   // Neo X -> N3, answers N3 -> Neo X 5
	sentResult(t, os, msgID(w, 10), evmResultMetadata(5))  // sent again: allowed by the contract
	sentResult(t, os, msgID(d, 7), n3ResultMetadata(t, 5)) // N3 -> Neo X, answers Neo X -> N3 5
	if got := resultNonces(t, os, msgID(d, 5)); !slices.Equal(got, []string{"withdrawal:9:source", "withdrawal:10:source"}) {
		t.Fatalf("deposit 5: %v", got)
	}
	if got := resultNonces(t, os, msgID(w, 5)); !slices.Equal(got, []string{"deposit:7:source"}) {
		t.Fatalf("withdrawal 5: %v", got)
	}
	for _, unrelated := range []OperationIdentity{msgID(d, 9), msgID(w, 7), msgID(d, 50), msgID(w, 1)} {
		if got := resultNonces(t, os, unrelated); len(got) != 0 {
			t.Fatalf("%+v: %v", unrelated, got)
		}
	}
	if _, err := os.ListResultMessages(OperationIdentity{BridgeType: types.BridgeTypeNative, Direction: d, Nonce: 5}); err == nil {
		t.Fatal("asset operation has no result messages")
	}
	// Executable and store-only messages name no original.
	exec := lifecycleEvidence("neo_x", "send-11", 11)
	exec.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":"0x%x"}`, append(append(append(evmWord(0), evmWord(1)...), evmWord(0xaa)...), evmWord(1)...)))
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{{msgID(w, 11), FactMessageType, exec, "execute"}}); err != nil {
		t.Fatal(err)
	}
	if got := resultNonces(t, os, msgID(d, 1)); len(got) != 0 {
		t.Fatalf("executable message linked: %v", got)
	}
}

// Without source evidence the relayer-encoded Store metadata names the
// original; source evidence replaces it, and a changed relation moves the
// index entry.
func TestResultIndexFollowsMetadataSource(t *testing.T) {
	os := NewOperationStore(newTestStore(t), nil)
	id := msgID(types.DirectionDeposit, 3) // N3 -> Neo X result; Neo X Store metadata is ABI
	store := lifecycleEvidence("neo_x", "store-3", 30)
	store.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, evmResultMetadata(8)))
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{{id, FactSettlement, store, ""}}); err != nil {
		t.Fatal(err)
	}
	original := msgID(types.DirectionWithdrawal, 8)
	if got := resultNonces(t, os, original); !slices.Equal(got, []string{"deposit:3:destination_store"}) {
		t.Fatalf("store metadata: %v", got)
	}
	sentResult(t, os, id, n3ResultMetadata(t, 9))
	if got := resultNonces(t, os, original); len(got) != 0 {
		t.Fatalf("stale entry kept: %v", got)
	}
	if got := resultNonces(t, os, msgID(types.DirectionWithdrawal, 9)); !slices.Equal(got, []string{"deposit:3:source"}) {
		t.Fatalf("source metadata: %v", got)
	}
	l, _ := os.GetLifecycle(id)
	if rel := ResultRelationOf(id, l); rel == nil || rel.Original != msgID(types.DirectionWithdrawal, 9) || rel.MetadataSource != "source" {
		t.Fatalf("relation: %+v", rel)
	}
}

// reconcileAll runs the reconciliation to completion in batches of limit
// keys, returning the final state and the number of batches.
func reconcileAll(t *testing.T, os *OperationStore, limit int, now time.Time) (ResultIndexState, int) {
	t.Helper()
	for i := 1; i <= 100; i++ {
		st, err := os.ReconcileResultIndex(limit, now)
		if err != nil {
			t.Fatal(err)
		}
		if st.Complete {
			return st, i
		}
	}
	t.Fatal("reconciliation did not complete")
	return ResultIndexState{}, 0
}

// oldBuildRecord writes a result message record as a build without the
// index does: the record only, no index entry, no state update.
func oldBuildRecord(t *testing.T, s *Store, id OperationIdentity, metadata string) {
	t.Helper()
	chain := "neo_n3"
	if id.Direction == types.DirectionWithdrawal {
		chain = "neo_x"
	}
	e := lifecycleEvidence(chain, fmt.Sprintf("send-%d", id.Nonce), id.Nonce)
	e.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, metadata))
	typ := "return"
	key, _ := id.key()
	if err := s.Set(key, OperationLifecycle{MessageType: &typ, MessageTypeEvidence: &e}); err != nil {
		t.Fatal(err)
	}
}

// Records stored before the index existed are indexed from the stored data
// alone, in bounded batches that resume from a persisted cursor.
func TestReconcileResultIndexResumes(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	for nonce, related := range map[uint64]uint64{4: 4, 6: 2, 12: 2} {
		oldBuildRecord(t, s, msgID(types.DirectionWithdrawal, nonce), evmResultMetadata(related))
	}
	if err := s.Set("lifecycle:v1:native:deposit:4", OperationLifecycle{}); err != nil {
		t.Fatal(err)
	}
	if got := resultNonces(t, os, msgID(types.DirectionDeposit, 2)); len(got) != 0 {
		t.Fatalf("indexed before reconciliation: %v", got)
	}
	if st, _ := os.GetResultIndexState(); st.Complete {
		t.Fatal("complete before reconciliation")
	}
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	st, err := os.ReconcileResultIndex(2, now)
	if err != nil || st.Complete || st.Phase != "records" || st.Records != 2 || st.Next != "lifecycle:v1:message:withdrawal:4" { // key order: 12, 4, 6
		t.Fatalf("first batch: %+v %v", st, err)
	}
	// The next batch continues from the stored cursor (within one
	// reconciliation; a server start resets it).
	os = NewOperationStore(s, nil)
	st, batches := reconcileAll(t, os, 2, now)
	if st.Records != 3 || st.Entries != 3 || st.Removed != 0 || !st.CompletedAt.Equal(now) || batches != 3 {
		t.Fatalf("resumed: %+v in %d batches", st, batches)
	}
	if got := resultNonces(t, os, msgID(types.DirectionDeposit, 2)); !slices.Equal(got, []string{"withdrawal:6:source", "withdrawal:12:source"}) {
		t.Fatalf("reconciled: %v", got)
	}
	if got := resultNonces(t, os, msgID(types.DirectionDeposit, 4)); !slices.Equal(got, []string{"withdrawal:4:source"}) {
		t.Fatalf("reconciled: %v", got)
	}
	if again, err := os.ReconcileResultIndex(2, now.Add(time.Hour)); err != nil || again.Records != 3 || !again.CompletedAt.Equal(now) {
		t.Fatalf("complete reconciliation changed: %+v %v", again, err)
	}
	// Live writes keep maintaining it afterwards.
	sentResult(t, os, msgID(types.DirectionWithdrawal, 13), evmResultMetadata(2))
	if got := resultNonces(t, os, msgID(types.DirectionDeposit, 2)); len(got) != 3 {
		t.Fatalf("live after reconciliation: %v", got)
	}
}

// An empty store completes at once.
func TestReconcileResultIndexEmpty(t *testing.T) {
	os := NewOperationStore(newTestStore(t), nil)
	if st, _ := reconcileAll(t, os, 10, time.Now()); st.Records != 0 || st.Entries != 0 {
		t.Fatalf("%+v", st)
	}
}

// Running an older build after the index was complete: it adds and changes
// lifecycle records without maintaining the index or touching its state.
// Starting this build again resets the state before serving (lookups are
// incomplete), and the reconciliation restores every relation and removes
// stale entries, alongside live writes including one behind its cursor.
func TestResultIndexRecoversAfterOlderBuild(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	w, d := types.DirectionWithdrawal, types.DirectionDeposit
	// This build: result 9 answers deposit 5 through the Store metadata.
	store := lifecycleEvidence("neo_x", "store-9", 90) // Neo X Store metadata is ABI
	store.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, evmResultMetadata(5)))
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{{msgID(d, 9), FactSettlement, store, ""}}); err != nil {
		t.Fatal(err)
	}
	sentResult(t, os, msgID(w, 10), evmResultMetadata(5))
	if err := os.ResetResultIndex(time.Now()); err != nil {
		t.Fatal(err)
	}
	reconcileAll(t, os, 10, time.Now())
	if got := resultNonces(t, os, msgID(w, 5)); !slices.Equal(got, []string{"deposit:9:destination_store"}) {
		t.Fatalf("before downgrade: %v", got)
	}

	// The older build: a new result message 20 for deposit 2, and result 9's
	// source MessageSend naming withdrawal 6 instead of 5 (the relayer's
	// Store metadata disagreed). It also leaves a stray entry.
	oldBuildRecord(t, s, msgID(w, 20), evmResultMetadata(2))
	l, _ := os.GetLifecycle(msgID(d, 9))
	src := lifecycleEvidence("neo_n3", "send-9", 9)
	src.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, n3ResultMetadata(t, 6)))
	typ := "return"
	l.MessageType, l.MessageTypeEvidence = &typ, &src
	if err := s.Set("lifecycle:v1:message:deposit:9", l); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(resultIndexKey(msgID(d, 3), 77), resultIndexValue{MetadataSource: "source"}); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.GetResultIndexState(); !st.Complete {
		t.Fatal("the older build does not touch the state")
	}

	// This build starts again.
	os = NewOperationStore(s, nil)
	if err := os.ResetResultIndex(time.Now()); err != nil {
		t.Fatal(err)
	}
	if st, _ := os.GetResultIndexState(); st.Complete || st.Phase != "records" || st.StartedAt == nil {
		t.Fatalf("not reset: %+v", st)
	}
	if _, err := os.ReconcileResultIndex(1, time.Now()); err != nil {
		t.Fatal(err)
	}
	// A live write lands behind the records cursor (key order puts deposit
	// before withdrawal) and maintains the index itself.
	sentResult(t, os, msgID(d, 1), n3ResultMetadata(t, 8))
	st, _ := reconcileAll(t, os, 1, time.Now())
	if st.Removed != 2 {
		t.Fatalf("stale entries removed: %+v", st)
	}
	for original, want := range map[OperationIdentity][]string{
		msgID(w, 5): {}, // stale relation of result 9 removed
		msgID(w, 6): {"deposit:9:source"},
		msgID(d, 2): {"withdrawal:20:source"},
		msgID(d, 5): {"withdrawal:10:source"},
		msgID(d, 3): {},
		msgID(w, 8): {"deposit:1:source"},
	} {
		if got := resultNonces(t, os, original); !slices.Equal(got, want) {
			t.Fatalf("%+v: %v, want %v", original, got, want)
		}
	}
}

// Recovery commits maintain the index in the range's transaction, like live
// indexing: a recovered result message is linked without the reconciliation.
func TestRecoveryMaintainsResultIndex(t *testing.T) {
	os := NewOperationStore(newTestStore(t), nil)
	if err := os.BeginRecovery(recoveryManifest("neo_x", 0, 99)); err != nil {
		t.Fatal(err)
	}
	e := lifecycleEvidence("neo_x", "send-4", 40)
	e.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, evmResultMetadata(4)))
	mustCommit(t, os, recoveryRange("neo_x", 0, 99), RecoveryBatch{Observations: []LifecycleObservation{{msgID(types.DirectionWithdrawal, 4), FactMessageType, e, "return"}}})
	if got := resultNonces(t, os, msgID(types.DirectionDeposit, 4)); !slices.Equal(got, []string{"withdrawal:4:source"}) {
		t.Fatalf("recovered: %v", got)
	}
}

// A record stored before the index existed whose relation a live write
// changes before the reconciliation reaches it: the live write computes the
// old relation from the stored record, and the reconciliation indexes only the
// current one, never the stale one.
func TestResultIndexLiveChangeBeforePopulation(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	store := lifecycleEvidence("neo_x", "store-3", 30)
	store.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, evmResultMetadata(8)))
	if err := s.Set("lifecycle:v1:message:deposit:3", OperationLifecycle{Settlement: &store}); err != nil {
		t.Fatal(err)
	}
	sentResult(t, os, msgID(types.DirectionDeposit, 3), n3ResultMetadata(t, 9))
	reconcileAll(t, os, 10, time.Now())
	if got := resultNonces(t, os, msgID(types.DirectionWithdrawal, 8)); len(got) != 0 {
		t.Fatalf("stale relation indexed: %v", got)
	}
	if got := resultNonces(t, os, msgID(types.DirectionWithdrawal, 9)); !slices.Equal(got, []string{"deposit:3:source"}) {
		t.Fatalf("current relation: %v", got)
	}
}

// The reconciliation relies on Badger's conflict detection: a batch that read a
// record a live write changed before the batch commits fails with
// ErrConflict (retried by retryLifecycleWrite) instead of committing an
// index entry computed from the old record.
func TestResultIndexBatchConflictsWithLiveWrite(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	e := lifecycleEvidence("neo_x", "send-6", 6)
	e.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, evmResultMetadata(2)))
	typ := "return"
	if err := s.Set("lifecycle:v1:message:withdrawal:6", OperationLifecycle{MessageType: &typ, MessageTypeEvidence: &e}); err != nil {
		t.Fatal(err)
	}
	batch := s.db.NewTransaction(true)
	defer batch.Discard()
	it := batch.NewIterator(badger.IteratorOptions{Prefix: []byte("lifecycle:v1:message:")})
	for it.Rewind(); it.Valid(); it.Next() {
		_ = it.Item().KeyCopy(nil)
	}
	it.Close()
	if err := batch.Set([]byte(resultIndexKey(msgID(types.DirectionDeposit, 2), 6)), []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	settled := lifecycleEvidence("neo_n3", "store-6", 60)
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{{msgID(types.DirectionWithdrawal, 6), FactSettlement, settled, ""}}); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(); !errors.Is(err, badger.ErrConflict) {
		t.Fatalf("batch commit: %v", err)
	}
}

// An older build that only adds source evidence naming the same original
// as the Store metadata changes the entry's metadata_source; the
// reconciliation updates it.
func TestResultIndexOlderBuildChangesMetadataSource(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	id := msgID(types.DirectionDeposit, 3)
	store := lifecycleEvidence("neo_x", "store-3", 30)
	store.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, evmResultMetadata(8)))
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{{id, FactSettlement, store, ""}}); err != nil {
		t.Fatal(err)
	}
	l, _ := os.GetLifecycle(id)
	src := lifecycleEvidence("neo_n3", "send-3", 3)
	src.Payload = json.RawMessage(fmt.Sprintf(`{"metadata":%q}`, n3ResultMetadata(t, 8)))
	typ := "return"
	l.MessageType, l.MessageTypeEvidence = &typ, &src
	if err := s.Set("lifecycle:v1:message:deposit:3", l); err != nil { // older build: no index maintenance
		t.Fatal(err)
	}
	if got := resultNonces(t, os, msgID(types.DirectionWithdrawal, 8)); !slices.Equal(got, []string{"deposit:3:destination_store"}) {
		t.Fatalf("before: %v", got)
	}
	if err := os.ResetResultIndex(time.Now()); err != nil {
		t.Fatal(err)
	}
	if st, _ := reconcileAll(t, os, 10, time.Now()); st.Removed != 0 {
		t.Fatalf("%+v", st)
	}
	if got := resultNonces(t, os, msgID(types.DirectionWithdrawal, 8)); !slices.Equal(got, []string{"deposit:3:source"}) {
		t.Fatalf("after: %v", got)
	}
}

// The entries phase reads each entry's result record in its transaction: a
// live write that changes that record (and re-creates the entry) before the
// batch commits aborts the batch with ErrConflict, so a delete computed from
// the old record is never committed.
func TestResultIndexEntriesPhaseConflictsWithLiveWrite(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	key := resultIndexKey(msgID(types.DirectionDeposit, 2), 6)
	if err := s.Set(key, resultIndexValue{MetadataSource: "source"}); err != nil { // entry without its record yet
		t.Fatal(err)
	}
	batch := s.db.NewTransaction(true)
	defer batch.Discard()
	it := batch.NewIterator(badger.IteratorOptions{Prefix: []byte(messageResultPrefix)})
	it.Rewind()
	if !it.Valid() || string(it.Item().Key()) != key {
		t.Fatal("entry not iterated")
	}
	it.Close()
	if _, err := batch.Get([]byte("lifecycle:v1:message:withdrawal:6")); !errors.Is(err, badger.ErrKeyNotFound) {
		t.Fatalf("record read: %v", err)
	}
	if err := batch.Delete([]byte(key)); err != nil { // the record is missing: delete
		t.Fatal(err)
	}
	sentResult(t, os, msgID(types.DirectionWithdrawal, 6), evmResultMetadata(2)) // live write creates the record
	if err := batch.Commit(); !errors.Is(err, badger.ErrConflict) {
		t.Fatalf("batch commit: %v", err)
	}
	if got := resultNonces(t, os, msgID(types.DirectionDeposit, 2)); !slices.Equal(got, []string{"withdrawal:6:source"}) {
		t.Fatalf("entry: %v", got)
	}
}

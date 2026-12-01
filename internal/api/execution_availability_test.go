package api

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// Deadlines recorded on mainnet (N3 getExecutableState, ms; Neo X
// getEvmExecutableState, s), read on 2026-12-01.
var (
	deadline13 = time.UnixMilli(1776530236553) // Neo X to N3 message 13, executed
	deadline14 = time.UnixMilli(1795340862146) // Neo X to N3 message 14, not executed
	deadline3  = time.Unix(1765968537, 0)      // N3 to Neo X message 3, not executed
)

func (f *fixture) message(dir types.Direction, nonce uint64, typ string, settled bool) datastore.OperationIdentity {
	f.t.Helper()
	src, dst := "neo_n3", "neo_x"
	if dir == types.DirectionWithdrawal {
		src, dst = dst, src
	}
	f.op(types.BridgeTypeMessage, dir, nonce, "", "", types.StatusPending)
	id := datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: dir, Nonce: nonce}
	f.observe(datastore.LifecycleObservation{Identity: id, Fact: datastore.FactMessageType, Evidence: evidence(src, fmt.Sprintf("send-%d", nonce), 5, `{"metadata":"00"}`), MessageType: typ})
	if settled {
		f.observe(datastore.LifecycleObservation{Identity: id, Fact: datastore.FactSettlement, Evidence: evidence(dst, fmt.Sprintf("store-%d", nonce), 20, `{"root":"r"}`)})
	}
	return id
}

func (f *fixture) deadline(dir types.Direction, nonce uint64, at time.Time, executedAtRead bool) {
	f.t.Helper()
	d := datastore.ExecutionDeadline{Deadline: at, Chain: "neo_x", Contract: "0x1212000000000000000000000000000000000009", Method: "getEvmExecutableState",
		Value: fmt.Sprint(at.Unix()), Unit: "s", ExecutedAtRead: executedAtRead, ReadAt: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), SettlementTxHash: fmt.Sprintf("store-%d", nonce)}
	if dir == types.DirectionWithdrawal {
		d.Chain, d.Contract, d.Method, d.Value, d.Unit = "neo_n3", "de9cc59df7484ae2f2d2c1ce7a66dccbd5c8bd11", "getExecutableState", fmt.Sprint(at.UnixMilli()), "ms"
	}
	if err := f.opStore.SaveExecutionDeadline(dir, nonce, d); err != nil {
		f.t.Fatal(err)
	}
}

// indexedThrough moves the destination checkpoint past the handoff with the
// given block time.
func (f *fixture) indexedThrough(chain string, height uint64, at time.Time) {
	f.t.Helper()
	if err := f.store.SaveIndexerState(&types.IndexerState{Chain: chain, LastBlockHeight: height, LastBlockTime: at}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) at(now time.Time) { f.h.now = func() time.Time { return now } }

func availability(t *testing.T, op map[string]any, want, deadline string) {
	t.Helper()
	got, ok := op["executionDeadline"]
	if op["executionAvailability"] != want || deadline == "" && ok || deadline != "" && got != deadline {
		t.Fatalf("availability %v deadline %v (present %t), want %s %q: %v", op["executionAvailability"], got, ok, want, deadline, op)
	}
}

// Neo X to N3 messages 13 to 15 as on mainnet: 13 executed before its
// deadline, 14 and 15 arrived and never executed. The window state follows
// the deadline each message recorded, never the clock alone; executed stays
// executed, and missing evidence stays unknown.
func TestExecutionAvailabilityFollowsRecordedDeadline(t *testing.T) {
	f := newFixture(t)
	w := types.DirectionWithdrawal
	id13 := f.message(w, 13, "execute", true)
	f.observe(datastore.LifecycleObservation{Identity: id13, Fact: datastore.FactExecution, Evidence: evidence("neo_n3", "exec-13", 30, `{"result":{"type":"Boolean","value":true},"chunks":null}`)})
	f.deadline(w, 13, deadline13, true)
	f.message(w, 14, "execute", true)
	f.deadline(w, 14, deadline14, false)
	f.message(w, 15, "execute", true)  // deadline not read yet
	f.message(w, 16, "execute", false) // not arrived: no deadline exists yet
	f.message(w, 17, "store", true)
	f.message(w, 18, "execute", true)
	f.deadline(w, 18, deadline14, true) // the contract says executed, the index does not
	f.op(types.BridgeTypeNative, w, 19, "", "", types.StatusPending)

	// Coverage not proven: execution is unknown, so is the window.
	f.at(deadline14.Add(-time.Hour))
	availability(t, f.get(13)[0], "executed", "2026-04-18T16:37:16.553Z")
	op14 := f.get(14)[0]
	availability(t, op14, "unknown", "2026-11-22T09:47:42.146Z")
	absent(t, op14, "executionStatus")
	if p := op14["lifecycle"].(map[string]any)["execution_deadline"].(map[string]any); p["chain"] != "neo_n3" || p["method"] != "getExecutableState" ||
		p["value"] != "1795340862146" || p["unit"] != "ms" || p["settlement_tx_hash"] != "store-14" || p["executed_at_read"] != false {
		t.Fatalf("provenance: %v", p)
	}

	f.handOff("neo_n3", 100)
	f.indexedThrough("neo_n3", 120, deadline14.Add(-time.Minute))
	op14 = f.get(14)[0]
	if op14["executionStatus"] != "not_executed" {
		t.Fatalf("not executed: %v", op14)
	}
	availability(t, op14, "open", "2026-11-22T09:47:42.146Z")
	op15 := f.get(15)[0]
	availability(t, op15, "unknown", "")
	if !slices.Contains(unknown(op15), "executionDeadline") {
		t.Fatalf("unknown deadline not listed: %v", unknown(op15))
	}
	if f.get(15)[0]["lifecycle"].(map[string]any)["execution_deadline"] != nil {
		t.Fatal("provenance without a deadline")
	}
	availability(t, f.get(16)[0], "unknown", "")
	availability(t, f.get(18)[0], "unknown", "2026-11-22T09:47:42.146Z")
	for _, n := range []uint64{17, 19} {
		op := f.get(n)[0]
		isNull(t, op, "executionDeadline")
		if op["executionAvailability"] != "not_applicable" {
			t.Fatalf("not applicable: %v", op)
		}
		if slices.Contains(unknown(op), "executionDeadline") {
			t.Fatalf("not applicable reported unknown: %v", op)
		}
	}

	// The contract accepts execution at the deadline itself.
	f.at(deadline14)
	availability(t, f.get(14)[0], "open", "2026-11-22T09:47:42.146Z")
	// Past the deadline by the clock, but the indexed blocks do not reach it:
	// an execution could still be unindexed.
	f.at(deadline14.Add(time.Millisecond))
	availability(t, f.get(14)[0], "unknown", "2026-11-22T09:47:42.146Z")
	// A covered block at the deadline still allows an execution after it.
	f.indexedThrough("neo_n3", 130, deadline14)
	availability(t, f.get(14)[0], "unknown", "2026-11-22T09:47:42.146Z")
	// A covered block after the deadline proves the window closed unexecuted.
	f.indexedThrough("neo_n3", 131, deadline14.Add(time.Millisecond))
	availability(t, f.get(14)[0], "expired", "2026-11-22T09:47:42.146Z")
	f.at(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	availability(t, f.get(14)[0], "expired", "2026-11-22T09:47:42.146Z")
	op13 := f.get(13)[0]
	availability(t, op13, "executed", "2026-04-18T16:37:16.553Z")
	if op13["executionStatus"] != "executed" {
		t.Fatalf("executed: %v", op13)
	}
	// An older checkpoint without a block time proves nothing about expiry.
	f.indexedThrough("neo_n3", 132, time.Time{})
	availability(t, f.get(14)[0], "unknown", "2026-11-22T09:47:42.146Z")
}

// N3 to Neo X: the Neo X contract records seconds.
func TestExecutionAvailabilityNeoXDeadline(t *testing.T) {
	f := newFixture(t)
	f.message(types.DirectionDeposit, 3, "execute", true)
	f.deadline(types.DirectionDeposit, 3, deadline3, false)
	f.handOff("neo_x", 100)
	f.indexedThrough("neo_x", 200, time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	f.at(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	op := f.get(3)[0]
	availability(t, op, "expired", "2025-12-17T10:48:57Z")
	if op["executionStatus"] != "not_executed" {
		t.Fatalf("historical fact changed: %v", op)
	}
}

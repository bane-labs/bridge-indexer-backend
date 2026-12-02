package monitor

// Relay counts in GET /health and stuck alerts, from lifecycle evidence.
// Synthetic operations and evidence.

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

type relayFixture struct {
	*healthFixture
	alerts *recordingAlerter
	stuck  *StuckDetector
}

func newRelayFixture(t *testing.T) *relayFixture {
	f := newHealthFixture(t)
	f.clock = time.Now() // the stuck detector uses the real clock
	f.m.cfg.RelayAfter = func(types.BridgeType) time.Duration { return 10 * time.Minute }
	rec := &recordingAlerter{}
	return &relayFixture{healthFixture: f, alerts: rec, stuck: NewStuckDetector(f.opStore, rec, StuckThresholds{Default: 10 * time.Minute}, slog.Default())}
}

// op stores a legacy operation requested age before the health clock.
func (f *relayFixture) op(bt types.BridgeType, dir types.Direction, nonce uint64, age time.Duration, status types.OperationStatus, tokens ...string) *types.BridgeOperation {
	f.t.Helper()
	src, dst := chainsOf(dir)
	op := &types.BridgeOperation{BridgeType: bt, Direction: dir, Nonce: nonce, SourceChain: src, DestinationChain: dst,
		SourceTxHash: fmt.Sprintf("src-%s-%s-%d", bt, dir, nonce), Timestamp: f.clock.Add(-age), Status: status}
	if len(tokens) == 2 {
		op.TokenContract, op.DestTokenContract = &tokens[0], &tokens[1]
	}
	if err := f.opStore.SaveOperation(op); err != nil {
		f.t.Fatal(err)
	}
	return op
}

// fact records lifecycle evidence for op on chain.
func (f *relayFixture) fact(op *types.BridgeOperation, fact datastore.LifecycleFact, chain, messageType string) {
	f.t.Helper()
	id := datastore.OperationIdentity{BridgeType: op.BridgeType, Direction: op.Direction, Nonce: op.Nonce}
	if op.TokenContract != nil {
		id.SourceToken, id.DestinationToken = *op.TokenContract, *op.DestTokenContract
	}
	ev := datastore.LifecycleEvidence{Kind: "notification", Chain: chain, Contract: "c", BlockHeight: 50, BlockHash: "b", TxHash: fmt.Sprintf("tx-%s-%d", fact, op.Nonce),
		ObservedAt: t0, Position: string(fact), Payload: json.RawMessage(`{"root":"r"}`)}
	if err := f.opStore.ApplyLifecycleObservations([]datastore.LifecycleObservation{{Identity: id, Fact: fact, Evidence: ev, MessageType: messageType}}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *relayFixture) relay(h types.OperationalHealth, bt int, dir types.Direction) types.RelayCounts {
	return h.Bridges[bt].Directions[dirIndex(dir)].Relay
}

const (
	nativeIdx  = 0
	tokenIdx   = 1
	messageIdx = 2
)

// In flight, overdue and unverified stay distinct; health and the stuck
// alert agree on which is which.
func TestRelayInFlightOverdueAndUnverified(t *testing.T) {
	f := newRelayFixture(t)
	f.op(types.BridgeTypeNative, types.DirectionDeposit, 1, 2*time.Minute, types.StatusPending) // in flight
	late := f.op(types.BridgeTypeNative, types.DirectionDeposit, 2, 2*time.Hour, types.StatusStuck)

	// Neo X history not verified: arrival unknown, no alert.
	h := f.eval()
	expect(t, h, types.OperationalUnknown, "stuck_unverified")
	if r := f.relay(h, nativeIdx, types.DirectionDeposit); r != (types.RelayCounts{Awaiting: 1, Unverified: 1}) || h.Bridges[nativeIdx].StuckUnverified != 1 {
		t.Fatalf("unverified: %+v", h.Bridges[nativeIdx])
	}

	// Verified Neo X history: the late one is overdue, and the alert fires
	// for a newly overdue operation the same way.
	f.proveCoverage("neo_x", 1200)
	h = f.eval()
	expect(t, h, types.OperationalDegraded, "operations_stuck")
	if r := f.relay(h, nativeIdx, types.DirectionDeposit); r != (types.RelayCounts{Awaiting: 1, Overdue: 1}) || h.Bridges[nativeIdx].Stuck != 1 {
		t.Fatalf("overdue: %+v", h.Bridges[nativeIdx])
	}
	if !strings.Contains(h.Issues[0].Message, "Investigate the relayer") || h.Issues[0].Direction != types.DirectionDeposit {
		t.Fatalf("issue: %+v", h.Issues[0])
	}
	f.op(types.BridgeTypeNative, types.DirectionDeposit, 3, 2*time.Hour, types.StatusPending)
	if err := f.stuck.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(f.alerts.alerts) != 1 || f.alerts.alerts[0].Operation.Nonce != 3 {
		t.Fatalf("alerts: %+v", f.alerts.alerts)
	}

	// Once it arrives, it leaves every relay count.
	f.fact(late, datastore.FactSettlement, "neo_x", "")
	h = f.eval()
	if r := f.relay(h, nativeIdx, types.DirectionDeposit); r.Overdue != 1 || r.Awaiting != 1 {
		t.Fatalf("after arrival: %+v", r) // nonce 3 overdue, nonce 1 in flight
	}
}

// Arrived token withdrawals, claimable or claimed, are no relay
// obligation, whatever their legacy status.
func TestRelayExcludesClaimableAndClaimedTokens(t *testing.T) {
	f := newRelayFixture(t)
	claimable := f.op(types.BridgeTypeToken, types.DirectionWithdrawal, 1, 3*time.Hour, types.StatusStuck, "0xaa", "0xbb")
	f.fact(claimable, datastore.FactSettlement, "neo_n3", "")
	f.fact(claimable, datastore.FactClaimable, "neo_n3", "")
	claimed := f.op(types.BridgeTypeToken, types.DirectionWithdrawal, 2, 3*time.Hour, types.StatusPending, "0xaa", "0xbb")
	f.fact(claimed, datastore.FactSettlement, "neo_n3", "")
	f.fact(claimed, datastore.FactClaimable, "neo_n3", "")
	f.fact(claimed, datastore.FactClaim, "neo_n3", "")
	h := f.eval()
	expect(t, h, types.OperationalHealthy)
	if r := f.relay(h, tokenIdx, types.DirectionWithdrawal); r != (types.RelayCounts{}) || h.Bridges[tokenIdx].Pending != 1 {
		t.Fatalf("tokens: %+v", h.Bridges[tokenIdx])
	}
}

// Messages that arrived are no relay obligation, whether executable and
// unexecuted, store-only or result; one that never arrived is.
func TestRelayMessages(t *testing.T) {
	f := newRelayFixture(t)
	f.proveCoverage("neo_x", 1200)
	executable := f.op(types.BridgeTypeMessage, types.DirectionWithdrawal, 1, 3*time.Hour, types.StatusPending)
	f.fact(executable, datastore.FactSettlement, "neo_n3", "")
	f.fact(executable, datastore.FactMessageType, "neo_x", "execute")
	// An arrived Neo X to N3 store-only message owes nothing, even before its
	// arrival completes the legacy record.
	store := f.op(types.BridgeTypeMessage, types.DirectionWithdrawal, 2, 3*time.Hour, types.StatusPending)
	f.fact(store, datastore.FactSettlement, "neo_n3", "")
	f.fact(store, datastore.FactMessageType, "neo_x", "store")
	result := f.op(types.BridgeTypeMessage, types.DirectionDeposit, 3, 3*time.Hour, types.StatusPending)
	f.fact(result, datastore.FactSettlement, "neo_x", "")
	f.fact(result, datastore.FactMessageType, "neo_n3", "return")
	h := f.eval()
	expect(t, h, types.OperationalHealthy)
	for _, dir := range []types.Direction{types.DirectionDeposit, types.DirectionWithdrawal} {
		if r := f.relay(h, messageIdx, dir); r != (types.RelayCounts{}) {
			t.Fatalf("%s: %+v", dir, r)
		}
	}
	if err := f.stuck.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got, _ := f.opStore.GetOperation(types.BridgeTypeMessage, types.DirectionWithdrawal, 1); got.Status != types.StatusPending || len(f.alerts.alerts) != 0 {
		t.Fatalf("arrived message: %s, alerts %d", got.Status, len(f.alerts.alerts))
	}

	// A Neo X to N3 message that never arrived, on verified N3 history, is a
	// relay failure: overdue in health, marked and alerted.
	f.proveCoverage("neo_n3", 2400)
	f.op(types.BridgeTypeMessage, types.DirectionWithdrawal, 4, 3*time.Hour, types.StatusPending)
	h = f.eval()
	if r := f.relay(h, messageIdx, types.DirectionWithdrawal); r.Overdue != 1 {
		t.Fatalf("missing message: %+v", r)
	}
	if err := f.stuck.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(f.alerts.alerts) != 1 || f.alerts.alerts[0].Operation.Nonce != 4 {
		t.Fatalf("alerts: %+v", f.alerts.alerts)
	}
}

// The production case: Neo X to N3 messages 13-15 arrived on N3 (one was
// executed, two were not and their execution window passed). The legacy
// status calls them pending; they owe no relay and raise nothing.
func TestRelayThreeArrivedMessages(t *testing.T) {
	f := newRelayFixture(t)
	f.proveCoverage("neo_n3", 2400)
	for nonce := uint64(13); nonce <= 15; nonce++ {
		op := f.op(types.BridgeTypeMessage, types.DirectionWithdrawal, nonce, 30*24*time.Hour, types.StatusPending)
		f.fact(op, datastore.FactSettlement, "neo_n3", "")
		f.fact(op, datastore.FactMessageType, "neo_x", "execute")
	}
	h := f.eval()
	expect(t, h, types.OperationalHealthy)
	b := h.Bridges[messageIdx]
	if b.Pending != 3 || b.Stuck != 0 || b.StuckUnverified != 0 || f.relay(h, messageIdx, types.DirectionWithdrawal) != (types.RelayCounts{}) {
		t.Fatalf("message bridge: %+v", b)
	}
	if err := f.stuck.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	for nonce := uint64(13); nonce <= 15; nonce++ {
		if op, _ := f.opStore.GetOperation(types.BridgeTypeMessage, types.DirectionWithdrawal, nonce); op.Status != types.StatusPending {
			t.Fatalf("nonce %d: %s", nonce, op.Status)
		}
	}
	if len(f.alerts.alerts) != 0 {
		t.Fatalf("alerts: %+v", f.alerts.alerts)
	}
}

// The threshold boundary is in flight (as for the stuck detector); a token
// withdrawal and a message deposit that have not arrived are counted too.
func TestRelayBoundaryTokensAndMessageDeposits(t *testing.T) {
	f := newRelayFixture(t)
	f.proveCoverage("neo_n3", 2400)
	f.proveCoverage("neo_x", 1200)
	f.op(types.BridgeTypeNative, types.DirectionDeposit, 1, 10*time.Minute, types.StatusPending)
	f.op(types.BridgeTypeToken, types.DirectionWithdrawal, 2, 3*time.Hour, types.StatusStuck, "0xaa", "0xbb")
	f.op(types.BridgeTypeMessage, types.DirectionDeposit, 3, time.Minute, types.StatusPending)
	h := f.eval()
	expect(t, h, types.OperationalDegraded, "operations_stuck")
	if r := f.relay(h, nativeIdx, types.DirectionDeposit); r != (types.RelayCounts{Awaiting: 1}) {
		t.Fatalf("boundary: %+v", r)
	}
	if r := f.relay(h, tokenIdx, types.DirectionWithdrawal); r != (types.RelayCounts{Overdue: 1}) || h.Issues[0].BridgeType != types.BridgeTypeToken {
		t.Fatalf("token: %+v %+v", r, h.Issues)
	}
	if r := f.relay(h, messageIdx, types.DirectionDeposit); r != (types.RelayCounts{Awaiting: 1}) {
		t.Fatalf("message deposit: %+v", r)
	}
}

// Health and alerts apply the same pause policy: an overdue relay on a
// paused direction or token pair is counted, raises no health issue and no
// alert, and stays pending; once the pause lifts, both report it.
func TestRelayPausedOverdueNotAlerted(t *testing.T) {
	f := newRelayFixture(t)
	f.stuck.SetPaused(f.m.OperationPaused)
	f.proveCoverage("neo_n3", 2400)
	f.flags["neo_x"][flagSending] = true // Neo X MessageBridge sending paused: message withdrawals paused
	f.op(types.BridgeTypeMessage, types.DirectionWithdrawal, 4, 3*time.Hour, types.StatusPending)

	h := f.eval()
	expect(t, h, types.OperationalHealthy)
	if r := f.relay(h, messageIdx, types.DirectionWithdrawal); r.Overdue != 1 {
		t.Fatalf("paused overdue: %+v", r)
	}
	if err := f.stuck.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if op, _ := f.opStore.GetOperation(types.BridgeTypeMessage, types.DirectionWithdrawal, 4); len(f.alerts.alerts) != 0 || op.Status != types.StatusPending {
		t.Fatalf("paused: %d alerts, status %s", len(f.alerts.alerts), op.Status)
	}

	f.flags["neo_x"][flagSending] = false
	expect(t, f.eval(), types.OperationalDegraded, "operations_stuck")
	if err := f.stuck.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(f.alerts.alerts) != 1 || f.alerts.alerts[0].Operation.Nonce != 4 {
		t.Fatalf("after unpause: %+v", f.alerts.alerts)
	}

	// A paused token pair: the same, for that pair only.
	g := newRelayFixture(t)
	g.stuck.SetPaused(g.m.OperationPaused)
	g.proveCoverage("neo_n3", 2400)
	src, dst := "0xaa", "0xbb"
	g.stateAt(types.BridgeTypeToken, types.DirectionWithdrawal, &src, &dst, 1, 0, "0x01", "0x00", 1100, 0)
	g.flags["neo_n3"][tokenFlag(dst)] = true
	g.op(types.BridgeTypeToken, types.DirectionWithdrawal, 1, 3*time.Hour, types.StatusPending, src, dst)
	h = g.eval()
	if r := g.relay(h, tokenIdx, types.DirectionWithdrawal); r.Overdue != 1 || slices.ContainsFunc(h.Issues, func(i types.HealthIssue) bool { return i.Code == "operations_stuck" }) {
		t.Fatalf("paused pair: %+v %v", r, codes(h))
	}
	if err := g.stuck.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(g.alerts.alerts) != 0 {
		t.Fatalf("paused pair alerted: %+v", g.alerts.alerts)
	}
}

// Neo X to N3 store-only and result messages are relays like any other
// (#54): pending until they arrive, then final; they never execute. In
// flight, unverified, overdue (marked and alerted), paused (no alert) and
// arrived, for both kinds.
func TestRelayStoreOnlyAndResultMessages(t *testing.T) {
	for _, kind := range []string{types.AMBMessageTypeStoreOnly, types.AMBMessageTypeResult} {
		t.Run(kind, func(t *testing.T) {
			f := newRelayFixture(t)
			f.stuck.SetPaused(f.m.OperationPaused)
			w := types.DirectionWithdrawal
			sent := func(nonce uint64, age time.Duration) *types.BridgeOperation {
				op := f.op(types.BridgeTypeMessage, w, nonce, age, types.StatusPending)
				k := kind
				op.AMBMessageType = &k
				if err := f.opStore.SaveOperation(op); err != nil {
					t.Fatal(err)
				}
				return op
			}
			sent(1, 2*time.Minute) // in flight
			sent(2, 3*time.Hour)   // late
			arrived := sent(3, 3*time.Hour)
			f.fact(arrived, datastore.FactSettlement, "neo_n3", "")

			// N3 history not verified: arrival of the late one is unknown.
			h := f.eval()
			if r := f.relay(h, messageIdx, w); r != (types.RelayCounts{Awaiting: 1, Unverified: 1}) {
				t.Fatalf("unverified: %+v", r)
			}
			if err := f.stuck.Check(context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(f.alerts.alerts) != 0 {
				t.Fatalf("unverified alerted: %+v", f.alerts.alerts)
			}

			// Verified N3 history, Neo X sending paused: overdue, not alerted.
			f.proveCoverage("neo_n3", 2400)
			f.flags["neo_x"][flagSending] = true
			if r := f.relay(f.eval(), messageIdx, w); r != (types.RelayCounts{Awaiting: 1, Overdue: 1}) {
				t.Fatalf("paused: %+v", r)
			}
			if err := f.stuck.Check(context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(f.alerts.alerts) != 0 {
				t.Fatalf("paused alerted: %+v", f.alerts.alerts)
			}

			// Unpaused: overdue, marked stuck and alerted once.
			f.flags["neo_x"][flagSending] = false
			expect(t, f.eval(), types.OperationalDegraded, "operations_stuck")
			if err := f.stuck.Check(context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(f.alerts.alerts) != 1 || f.alerts.alerts[0].Operation.Nonce != 2 {
				t.Fatalf("alerts: %+v", f.alerts.alerts)
			}
			if op, _ := f.opStore.GetOperation(types.BridgeTypeMessage, w, 2); op.Status != types.StatusStuck {
				t.Fatalf("late: %s", op.Status)
			}
			if op, _ := f.opStore.GetOperation(types.BridgeTypeMessage, w, 3); op.Status != types.StatusPending {
				t.Fatalf("arrived marked: %s", op.Status)
			}

			// Its arrival ends the obligation, whatever its legacy status.
			late, _ := f.opStore.GetOperation(types.BridgeTypeMessage, w, 2)
			f.fact(late, datastore.FactSettlement, "neo_n3", "")
			h = f.eval()
			expect(t, h, types.OperationalHealthy)
			if r := f.relay(h, messageIdx, w); r != (types.RelayCounts{Awaiting: 1}) {
				t.Fatalf("after arrival: %+v", r)
			}
		})
	}
}

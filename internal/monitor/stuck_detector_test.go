package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/alerter"
	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

type recordingAlerter struct{ alerts []alerter.Alert }

func (r *recordingAlerter) Send(_ context.Context, a alerter.Alert) error {
	r.alerts = append(r.alerts, a)
	return nil
}

// Stuck alerts are settlement-first and coverage-aware; the legacy stuck
// status is still set for every overdue operation.
func TestStuckDetectorAlerts(t *testing.T) {
	f := newHealthFixture(t)
	rec := &recordingAlerter{}
	d := NewStuckDetector(f.opStore, rec, StuckThresholds{Default: 5 * time.Minute}, slog.Default())
	save := func(nonce uint64) {
		op := types.BridgeOperation{BridgeType: types.BridgeTypeNative, Direction: types.DirectionDeposit, Nonce: nonce, SourceChain: "neo_n3", DestinationChain: "neo_x",
			SourceTxHash: fmt.Sprint("tx", nonce), Timestamp: time.Now().Add(-time.Hour), Status: types.StatusPending}
		if err := f.opStore.SaveOperation(&op); err != nil {
			t.Fatal(err)
		}
	}
	check := func(wantAlerts int, nonces ...uint64) {
		t.Helper()
		if err := d.Check(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(rec.alerts) != wantAlerts {
			t.Fatalf("alerts: %d, want %d", len(rec.alerts), wantAlerts)
		}
		for _, n := range nonces {
			if op, _ := f.opStore.GetOperation(types.BridgeTypeNative, types.DirectionDeposit, n); op.Status != types.StatusStuck {
				t.Fatalf("nonce %d status %s", n, op.Status)
			}
		}
	}
	// Arrived (claimable, not claimed): no relay-stuck alert.
	save(1)
	ev := datastore.LifecycleEvidence{Kind: "event", Chain: "neo_x", Contract: "bridge", BlockHeight: 50, BlockHash: "b50", TxHash: "relay", ObservedAt: t0, Position: "1",
		Payload: json.RawMessage(`{"root":"r"}`)}
	if err := f.opStore.ApplyLifecycleObservations([]datastore.LifecycleObservation{{Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeNative,
		Direction: types.DirectionDeposit, Nonce: 1}, Fact: datastore.FactSettlement, Evidence: ev}}); err != nil {
		t.Fatal(err)
	}
	check(0, 1)
	// No arrival evidence, destination coverage unproven: missing arrival is not established.
	save(2)
	check(0, 2)
	// Proven destination coverage: missing arrival alerts.
	f.proveCoverage("neo_x", 1200)
	save(3)
	check(1, 3)
	if rec.alerts[0].Operation.Nonce != 3 {
		t.Fatalf("alerted: %+v", rec.alerts[0].Operation)
	}

	// The destination not known to be indexed to its tip: the operation
	// stays pending (its arrival may be unindexed) and is checked again.
	tip := struct{ current, known bool }{}
	d.SetIndexedToTip(func(string) (bool, bool) { return tip.current, tip.known })
	save(4)
	check(1)
	tip.known = true
	check(1)
	if op, _ := f.opStore.GetOperation(types.BridgeTypeNative, types.DirectionDeposit, 4); op.Status != types.StatusPending {
		t.Fatalf("behind the tip: %s", op.Status)
	}
	tip.current = true
	check(2, 4)

	// The health snapshot drives it in production.
	if _, known := f.m.IndexedToTip("neo_x"); known {
		t.Fatal("indexing known before the first check")
	}
	f.eval()
	if current, known := f.m.IndexedToTip("neo_x"); !current || !known {
		t.Fatal("indexing at the tip not reported")
	}
}

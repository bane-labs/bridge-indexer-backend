package datastore

import (
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// A recorded deadline is stored only with its destination chain's unit and
// a matching value, and never changes once stored.
func TestExecutionDeadlineIsValidatedAndImmutable(t *testing.T) {
	os := NewOperationStore(newTestStore(t), nil)
	readAt := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	n3 := ExecutionDeadline{Deadline: time.UnixMilli(1795340862146), Chain: "neo_n3", Contract: "0xde9c", Method: "getExecutableState",
		Value: "1795340862146", Unit: "ms", ReadAt: readAt, SettlementTxHash: "0xstore"}
	if d, err := os.GetExecutionDeadline(types.DirectionWithdrawal, 14); d != nil || err != nil {
		t.Fatalf("empty store: %+v %v", d, err)
	}
	for name, bad := range map[string]func(d *ExecutionDeadline){
		"wrong chain":    func(d *ExecutionDeadline) { d.Chain = "neo_x" },
		"wrong unit":     func(d *ExecutionDeadline) { d.Unit = "s" },
		"value mismatch": func(d *ExecutionDeadline) { d.Value = "1795340862" },
		"zero value":     func(d *ExecutionDeadline) { d.Value, d.Deadline = "0", time.UnixMilli(0) },
		"no settlement":  func(d *ExecutionDeadline) { d.SettlementTxHash = "" },
	} {
		d := n3
		bad(&d)
		if err := os.SaveExecutionDeadline(types.DirectionWithdrawal, 14, d); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if err := os.SaveExecutionDeadline(types.DirectionWithdrawal, 14, n3); err != nil {
		t.Fatal(err)
	}
	again := n3
	again.ReadAt, again.ExecutedAtRead = readAt.Add(time.Hour), true
	if err := os.SaveExecutionDeadline(types.DirectionWithdrawal, 14, again); err != nil {
		t.Fatalf("same deadline re-read: %v", err)
	}
	other := n3
	other.Value, other.Deadline = "1795340862147", time.UnixMilli(1795340862147)
	if err := os.SaveExecutionDeadline(types.DirectionWithdrawal, 14, other); err == nil {
		t.Fatal("changed deadline accepted")
	}
	d, err := os.GetExecutionDeadline(types.DirectionWithdrawal, 14)
	if err != nil || d.Deadline.Format(time.RFC3339Nano) != "2026-11-22T09:47:42.146Z" {
		t.Fatalf("%+v %v", d, err)
	}
	if d, _ := os.GetExecutionDeadline(types.DirectionDeposit, 14); d != nil {
		t.Fatal("direction mixed")
	}
	neox := ExecutionDeadline{Deadline: time.Unix(1765968537, 0), Chain: "neo_x", Contract: "0x1212", Method: "getEvmExecutableState",
		Value: "1765968537", Unit: "s", ReadAt: readAt, SettlementTxHash: "0xstore"}
	if err := os.SaveExecutionDeadline(types.DirectionDeposit, 3, neox); err != nil {
		t.Fatal(err)
	}
}

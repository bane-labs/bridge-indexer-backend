package monitor

import (
	"testing"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// Neo X MessageBridge: pauseSending stops messages sent from Neo X (Neo X to
// N3, withdrawals); pauseExecuting stops executing messages relayed to Neo X
// (N3 to Neo X, deposits). Directions without an observed event are unknown.
func TestPauseDirectionsAndObservation(t *testing.T) {
	d := NewPauseDetector(nil, nil)
	if d.Paused(types.BridgeTypeMessage, types.DirectionDeposit) != nil {
		t.Fatal("unobserved pause state reported as known")
	}
	d.UpdatePause(types.BridgeTypeMessage, true, "sending")
	if !d.IsWithdrawalsPaused(types.BridgeTypeMessage) || d.IsDepositsPaused(types.BridgeTypeMessage) {
		t.Fatalf("sending pause: %+v", d.GetPauseState())
	}
	if p := d.Paused(types.BridgeTypeMessage, types.DirectionWithdrawal); p == nil || !*p {
		t.Fatalf("withdrawal direction: %v", p)
	}
	if d.Paused(types.BridgeTypeMessage, types.DirectionDeposit) != nil {
		t.Fatal("deposit direction marked observed by a sending pause")
	}
	d.UpdatePause(types.BridgeTypeMessage, true, "executing")
	if p := d.Paused(types.BridgeTypeMessage, types.DirectionDeposit); p == nil || !*p {
		t.Fatalf("executing pause: %v", p)
	}
	// A bridge-wide withdrawal pause covers native and token withdrawals.
	d.UpdatePause("", true, "withdrawals")
	for _, bt := range []types.BridgeType{types.BridgeTypeNative, types.BridgeTypeToken} {
		if p := d.Paused(bt, types.DirectionWithdrawal); p == nil || !*p || d.Paused(bt, types.DirectionDeposit) != nil {
			t.Fatalf("%s withdrawal pause: %v", bt, p)
		}
	}
	// A bridge-wide event without a bridge type covers native and token.
	d.UpdatePause("", false, "all")
	for _, bt := range []types.BridgeType{types.BridgeTypeNative, types.BridgeTypeToken} {
		for _, dir := range []types.Direction{types.DirectionDeposit, types.DirectionWithdrawal} {
			if p := d.Paused(bt, dir); p == nil || *p {
				t.Fatalf("%s %s: %v", bt, dir, p)
			}
		}
	}
}

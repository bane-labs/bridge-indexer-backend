package monitor

import (
	"testing"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// Legacy event-based pause flags (GET /health/bridges). Neo X MessageBridge:
// pauseSending stops messages sent from Neo X (withdrawals); pauseExecuting
// stops executing messages relayed to Neo X (deposits). Bridge-wide
// deposit/withdrawal pauses cover native and token.
func TestPauseDetectorDirections(t *testing.T) {
	d := NewPauseDetector(nil, nil)
	d.UpdatePause(types.BridgeTypeMessage, true, "sending")
	if !d.IsWithdrawalsPaused(types.BridgeTypeMessage) || d.IsDepositsPaused(types.BridgeTypeMessage) {
		t.Fatalf("sending pause: %+v", d.GetPauseState())
	}
	d.UpdatePause(types.BridgeTypeMessage, true, "executing")
	if !d.IsDepositsPaused(types.BridgeTypeMessage) {
		t.Fatalf("executing pause: %+v", d.GetPauseState())
	}
	d.UpdatePause("", true, "withdrawals")
	for _, bt := range []types.BridgeType{types.BridgeTypeNative, types.BridgeTypeToken} {
		if !d.IsWithdrawalsPaused(bt) || d.IsDepositsPaused(bt) {
			t.Fatalf("%s withdrawal pause: %+v", bt, d.GetPauseState())
		}
	}
	d.UpdatePause("", true, "deposits")
	d.UpdatePause("", false, "all")
	for _, bt := range []types.BridgeType{types.BridgeTypeNative, types.BridgeTypeToken} {
		if d.IsWithdrawalsPaused(bt) || d.IsDepositsPaused(bt) {
			t.Fatalf("%s unpause all: %+v", bt, d.GetPauseState())
		}
	}
}

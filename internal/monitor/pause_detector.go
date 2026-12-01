package monitor

import (
	"log/slog"
	"sync"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

type PauseState struct {
	NativeDepositsPaused     bool
	NativeWithdrawalsPaused  bool
	TokenDepositsPaused      bool
	TokenWithdrawalsPaused   bool
	MessageDepositsPaused    bool
	MessageWithdrawalsPaused bool
}

type PauseDetector struct {
	store  *datastore.Store
	state  PauseState
	mu     sync.RWMutex
	logger *slog.Logger
}

func NewPauseDetector(store *datastore.Store, logger *slog.Logger) *PauseDetector {
	return &PauseDetector{store: store, logger: logger}
}

func (d *PauseDetector) UpdatePause(bridgeType types.BridgeType, paused bool, scope string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	switch scope {
	case "all":
		switch bridgeType {
		case types.BridgeTypeNative:
			d.state.NativeDepositsPaused = paused
			d.state.NativeWithdrawalsPaused = paused
		case types.BridgeTypeToken:
			d.state.TokenDepositsPaused = paused
			d.state.TokenWithdrawalsPaused = paused
		case types.BridgeTypeMessage:
			d.state.MessageDepositsPaused = paused
			d.state.MessageWithdrawalsPaused = paused
		default:
			d.state.NativeDepositsPaused = paused
			d.state.NativeWithdrawalsPaused = paused
			d.state.TokenDepositsPaused = paused
			d.state.TokenWithdrawalsPaused = paused
		}
	case "deposits":
		switch bridgeType {
		case types.BridgeTypeNative:
			d.state.NativeDepositsPaused = paused
		case types.BridgeTypeToken:
			d.state.TokenDepositsPaused = paused
		case types.BridgeTypeMessage:
			d.state.MessageDepositsPaused = paused
		default:
			d.state.NativeDepositsPaused = paused
			d.state.TokenDepositsPaused = paused
		}
	case "withdrawals":
		switch bridgeType {
		case types.BridgeTypeNative:
			d.state.NativeWithdrawalsPaused = paused
		case types.BridgeTypeToken:
			d.state.TokenWithdrawalsPaused = paused
		case types.BridgeTypeMessage:
			d.state.MessageWithdrawalsPaused = paused
		default: // Neo X Bridge WithdrawalPause covers native and token
			d.state.NativeWithdrawalsPaused = paused
			d.state.TokenWithdrawalsPaused = paused
		}
	// Neo X MessageBridge: pauseSending gates sending from Neo X (Neo X to N3,
	// withdrawals); pauseExecuting gates executing messages relayed to Neo X
	// (N3 to Neo X, deposits).
	case "sending":
		if bridgeType == types.BridgeTypeMessage {
			d.state.MessageWithdrawalsPaused = paused
		}
	case "executing":
		if bridgeType == types.BridgeTypeMessage {
			d.state.MessageDepositsPaused = paused
		}
	}
}

func (d *PauseDetector) GetPauseState() PauseState {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.state
}

func (d *PauseDetector) IsDepositsPaused(bt types.BridgeType) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()

	switch bt {
	case types.BridgeTypeNative:
		return d.state.NativeDepositsPaused
	case types.BridgeTypeToken:
		return d.state.TokenDepositsPaused
	case types.BridgeTypeMessage:
		return d.state.MessageDepositsPaused
	}
	return false
}

func (d *PauseDetector) IsWithdrawalsPaused(bt types.BridgeType) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()

	switch bt {
	case types.BridgeTypeNative:
		return d.state.NativeWithdrawalsPaused
	case types.BridgeTypeToken:
		return d.state.TokenWithdrawalsPaused
	case types.BridgeTypeMessage:
		return d.state.MessageWithdrawalsPaused
	}
	return false
}

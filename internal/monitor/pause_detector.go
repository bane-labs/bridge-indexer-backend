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
	// observed marks the bridge directions whose pause state was set by an
	// observed event since start; the others are unknown, not open.
	observed map[types.BridgeType]map[types.Direction]bool
}

func NewPauseDetector(store *datastore.Store, logger *slog.Logger) *PauseDetector {
	return &PauseDetector{store: store, logger: logger}
}

func (d *PauseDetector) UpdatePause(bridgeType types.BridgeType, paused bool, scope string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.markObserved(bridgeType, scope)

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

func (d *PauseDetector) markObserved(bridgeType types.BridgeType, scope string) {
	if d.observed == nil {
		d.observed = map[types.BridgeType]map[types.Direction]bool{}
	}
	bts := []types.BridgeType{bridgeType}
	if bridgeType == "" {
		bts = []types.BridgeType{types.BridgeTypeNative, types.BridgeTypeToken}
	}
	var dirs []types.Direction
	switch scope {
	case "all":
		dirs = []types.Direction{types.DirectionDeposit, types.DirectionWithdrawal}
	case "deposits", "executing":
		dirs = []types.Direction{types.DirectionDeposit}
	case "withdrawals", "sending":
		dirs = []types.Direction{types.DirectionWithdrawal}
	}
	for _, bt := range bts {
		if d.observed[bt] == nil {
			d.observed[bt] = map[types.Direction]bool{}
		}
		for _, dir := range dirs {
			d.observed[bt][dir] = true
		}
	}
}

// Paused returns the observed pause state of a bridge direction, or nil
// when no pause event for it has been observed since start (unknown).
func (d *PauseDetector) Paused(bt types.BridgeType, dir types.Direction) *bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if !d.observed[bt][dir] {
		return nil
	}
	var p bool
	if dir == types.DirectionDeposit {
		p = d.isDepositsPausedLocked(bt)
	} else {
		p = d.isWithdrawalsPausedLocked(bt)
	}
	return &p
}

func (d *PauseDetector) GetPauseState() PauseState {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.state
}

func (d *PauseDetector) IsDepositsPaused(bt types.BridgeType) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.isDepositsPausedLocked(bt)
}

func (d *PauseDetector) isDepositsPausedLocked(bt types.BridgeType) bool {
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
	return d.isWithdrawalsPausedLocked(bt)
}

func (d *PauseDetector) isWithdrawalsPausedLocked(bt types.BridgeType) bool {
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

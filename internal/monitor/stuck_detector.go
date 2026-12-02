package monitor

import (
	"context"
	"log/slog"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/alerter"
	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// StuckThresholds defines how long a pending operation may age before it is marked stuck.
// Per-type values of 0 mean "use Default for that bridge type".
type StuckThresholds struct {
	Default time.Duration
	Native  time.Duration
	Token   time.Duration
	Message time.Duration
}

// ForBridgeType returns the effective limit for the given bridge type.
func (t StuckThresholds) ForBridgeType(bt types.BridgeType) time.Duration {
	var override time.Duration
	switch bt {
	case types.BridgeTypeNative:
		override = t.Native
	case types.BridgeTypeToken:
		override = t.Token
	case types.BridgeTypeMessage:
		override = t.Message
	default:
		return t.Default
	}
	if override > 0 {
		return override
	}
	return t.Default
}

type StuckDetector struct {
	opStore    *datastore.OperationStore
	alerter    alerter.Alerter
	thresholds StuckThresholds
	logger     *slog.Logger
	// indexedToTip, when set, tells whether a destination chain is indexed
	// to its tip (OperationalHealthMonitor.IndexedToTip).
	indexedToTip func(chain string) (current, known bool)
	// paused, when set, tells whether an operation's direction or token
	// pair is confirmed paused (OperationalHealthMonitor.OperationPaused).
	paused func(op *types.BridgeOperation) bool
}

// SetPaused applies health's pause policy to alerts: a missing arrival on a
// confirmed paused direction or token pair raises no health issue (the
// pause may block arrival), so it is not alerted either. The operation
// stays pending and alerts once the pause lifts, if it is still missing.
func (d *StuckDetector) SetPaused(f func(op *types.BridgeOperation) bool) { d.paused = f }

// SetIndexedToTip makes overdue operations wait while their destination
// chain is not known to be indexed to its tip: their arrival may be in
// blocks not yet indexed. They stay pending and are checked again.
func (d *StuckDetector) SetIndexedToTip(f func(chain string) (current, known bool)) {
	d.indexedToTip = f
}

func NewStuckDetector(opStore *datastore.OperationStore, a alerter.Alerter, thresholds StuckThresholds, logger *slog.Logger) *StuckDetector {
	return &StuckDetector{
		opStore:    opStore,
		alerter:    a,
		thresholds: thresholds,
		logger:     logger,
	}
}

func (d *StuckDetector) Check(ctx context.Context) error {
	pending := types.StatusPending
	ops, _, err := d.opStore.ListOperations(datastore.OperationFilter{Status: &pending})
	if err != nil {
		return err
	}

	now := time.Now()
	coverage := map[string]bool{}
	proven := func(chain string) bool {
		if v, ok := coverage[chain]; ok {
			return v
		}
		c, err := d.opStore.DestinationCoverage(chain)
		if err != nil {
			d.logger.Error("Destination coverage unavailable", "chain", chain, "error", err)
		}
		coverage[chain] = err == nil && c.Proven
		return coverage[chain]
	}
	for _, op := range ops {
		limit := d.thresholds.ForBridgeType(op.BridgeType)
		if now.Sub(op.Timestamp) <= limit {
			continue
		}
		_, dst := chainsOf(op.Direction)
		atTip := true
		if d.indexedToTip != nil {
			current, known := d.indexedToTip(dst)
			atTip = current && known
		}
		class, err := classifyOverdue(d.opStore, &op, func(chain string) bool { return atTip && proven(chain) })
		if err != nil {
			d.logger.Error("Failed to classify overdue operation", "nonce", op.Nonce, "error", err)
			continue
		}
		if class == arrivalMissing && d.paused != nil && d.paused(&op) {
			continue // paused, as in health: checked again once the pause lifts
		}
		if op.BridgeType == types.BridgeTypeMessage && op.Direction == types.DirectionWithdrawal && class != arrivalMissing {
			// An arrived message keeps its legacy pending status, as before.
			// Only an established missing arrival (a relay failure) is
			// marked and alerted.
			continue
		}
		if class == arrivalUnverified && !atTip {
			continue // checked again once the destination is indexed to its tip
		}

		stuckOp := op
		// The legacy stuck status is kept for every overdue operation.
		marked, err := d.opStore.MarkStuck(op.BridgeType, op.Direction, op.Nonce)
		if err != nil {
			d.logger.Error("Failed to mark stuck", "nonce", op.Nonce, "error", err)
			continue
		}
		if !marked {
			continue // completed (arrived) since it was classified: nothing owed
		}
		attrs := []any{"bridge_type", op.BridgeType, "direction", op.Direction, "nonce", op.Nonce, "age", now.Sub(op.Timestamp).String()}
		switch class {
		case arrivalVerified:
			d.logger.Info("Overdue operation arrived; its claim or execution outcome is in operation history", attrs...)
			continue
		case arrivalUnverified:
			d.logger.Warn("Overdue operation without arrival evidence; destination coverage is not proven, so missing arrival is not established", attrs...)
			continue
		}
		d.logger.Warn("Operation stuck", attrs...)

		if d.alerter != nil {
			_ = d.alerter.Send(ctx, alerter.Alert{
				Title:      "Stuck Bridge Operation",
				Message:    "Operation exceeded threshold",
				Severity:   "warning",
				BridgeType: op.BridgeType,
				Operation:  &stuckOp,
				Timestamp:  now,
			})
		}
	}

	return nil
}

type arrivalClass int

const (
	arrivalMissing    arrivalClass = iota // no arrival, on a destination whose evidence is complete
	arrivalVerified                       // arrived: not a relay obligation
	arrivalUnverified                     // no arrival evidence, but its absence is not established
)

// classifyOverdue applies the settlement-first rule to an overdue
// operation: verified arrival means it is not relay-stuck, whatever its
// claim or execution; missing arrival needs an operation with a lifecycle
// identity and complete destination evidence (complete(dstChain): proven
// coverage, indexed to the tip). Relay is owed for every bridge type and
// direction, messages included; a claim or execution after arrival is not
// part of this classification.
func classifyOverdue(opStore *datastore.OperationStore, op *types.BridgeOperation, complete func(chain string) bool) (arrivalClass, error) {
	l, identified, err := opStore.LifecycleForOperation(op)
	if err != nil {
		return 0, err
	}
	if l != nil && l.Settlement != nil {
		return arrivalVerified, nil
	}
	if _, dst := chainsOf(op.Direction); identified && complete(dst) {
		return arrivalMissing, nil
	}
	return arrivalUnverified, nil
}

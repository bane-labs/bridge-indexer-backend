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
		class, err := classifyOverdue(d.opStore, &op, proven)
		if err != nil {
			d.logger.Error("Failed to classify overdue operation", "nonce", op.Nonce, "error", err)
			continue
		}
		if class == arrivalExempt {
			continue
		}

		stuckOp := op
		// The legacy stuck status is kept for every overdue operation.
		if err := d.opStore.MarkStuck(op.BridgeType, op.Direction, op.Nonce); err != nil {
			d.logger.Error("Failed to mark stuck", "nonce", op.Nonce, "error", err)
			continue
		}
		attrs := []any{"bridge_type", op.BridgeType, "direction", op.Direction, "nonce", op.Nonce, "age", now.Sub(op.Timestamp).String()}
		switch class {
		case arrivalVerified:
			d.logger.Info("Overdue operation arrived; awaiting claim or execution", attrs...)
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
	arrivalVerified                       // arrived: awaiting a claim or execution at most
	arrivalUnverified                     // no arrival evidence, but its absence is not established
	arrivalExempt                         // message withdrawals execute at the recipient's discretion
)

// classifyOverdue applies the settlement-first rule to an overdue
// operation: verified arrival means it is not relay-stuck, whatever its
// claim or execution; missing arrival needs an operation with a lifecycle
// identity and complete destination evidence (complete(dstChain)).
func classifyOverdue(opStore *datastore.OperationStore, op *types.BridgeOperation, complete func(chain string) bool) (arrivalClass, error) {
	// Existing stuck rule: never executing a message is a valid recipient choice.
	if op.BridgeType == types.BridgeTypeMessage && op.Direction == types.DirectionWithdrawal {
		return arrivalExempt, nil
	}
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

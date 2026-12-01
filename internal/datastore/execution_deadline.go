package datastore

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// ExecutionDeadline is the execution deadline the destination contract
// recorded for one executable message when it stored it: N3 ExecutableState
// expirationTime (ms) or Neo X expirationTimestamp (s). The contract accepts
// execution in a block whose time is at or before it. It never changes after
// the store, so it is read from contract state once; it is never derived
// from the configured window or the message metadata timestamp.
type ExecutionDeadline struct {
	Deadline time.Time `json:"deadline" format:"date-time"`
	Chain    string    `json:"chain"` // destination chain: neo_n3 or neo_x
	Contract string    `json:"contract"`
	Method   string    `json:"method"`
	Value    string    `json:"value"` // raw contract value, decimal
	Unit     string    `json:"unit"`  // ms (N3) or s (Neo X)
	// The contract's executed flag at the read; diagnostic only, execution
	// itself is established by indexed evidence.
	ExecutedAtRead bool      `json:"executed_at_read"`
	ReadAt         time.Time `json:"read_at" format:"date-time"`
	// The destination transaction that stored the message and the deadline.
	SettlementTxHash string `json:"settlement_tx_hash"`
}

const executionDeadlinePrefix = "exec_deadline:v1:"

func executionDeadlineKey(dir types.Direction, nonce uint64) string {
	return fmt.Sprintf("%s%s:%d", executionDeadlinePrefix, dir, nonce)
}

// ExecutionDeadlineValue converts a raw contract value into the deadline.
func ExecutionDeadlineValue(chain string, value *big.Int) (time.Time, error) {
	if value == nil || value.Sign() <= 0 || !value.IsInt64() {
		return time.Time{}, fmt.Errorf("invalid execution deadline %v", value)
	}
	switch chain {
	case "neo_n3":
		return time.UnixMilli(value.Int64()).UTC(), nil
	case "neo_x":
		return time.Unix(value.Int64(), 0).UTC(), nil
	}
	return time.Time{}, fmt.Errorf("invalid chain %q", chain)
}

// SaveExecutionDeadline stores the deadline of the message with direction and
// nonce. A stored deadline is immutable: a different one is rejected.
func (os *OperationStore) SaveExecutionDeadline(dir types.Direction, nonce uint64, d ExecutionDeadline) error {
	dest, unit := "neo_x", "s"
	if dir == types.DirectionWithdrawal {
		dest, unit = "neo_n3", "ms"
	} else if dir != types.DirectionDeposit {
		return fmt.Errorf("invalid direction %q", dir)
	}
	if d.Chain != dest || d.Unit != unit || d.Contract == "" || d.Method == "" || d.SettlementTxHash == "" || d.ReadAt.IsZero() {
		return errors.New("execution deadline requires its destination chain, unit, contract, method, settlement transaction and read time")
	}
	v, ok := new(big.Int).SetString(d.Value, 10)
	if !ok {
		return fmt.Errorf("invalid execution deadline value %q", d.Value)
	}
	if at, err := ExecutionDeadlineValue(d.Chain, v); err != nil || !at.Equal(d.Deadline) {
		return fmt.Errorf("execution deadline %s does not match value %s %s", d.Deadline, d.Value, d.Unit)
	}
	prev, err := os.GetExecutionDeadline(dir, nonce)
	if err != nil {
		return err
	}
	if prev != nil && !prev.Deadline.Equal(d.Deadline) {
		return fmt.Errorf("conflicting execution deadline for %s %d: stored %s, read %s", dir, nonce, prev.Deadline, d.Deadline)
	}
	d.Deadline, d.ReadAt = d.Deadline.UTC(), d.ReadAt.UTC()
	return os.store.Set(executionDeadlineKey(dir, nonce), d)
}

// GetExecutionDeadline returns the stored deadline, or nil when none is stored.
func (os *OperationStore) GetExecutionDeadline(dir types.Direction, nonce uint64) (*ExecutionDeadline, error) {
	var d ExecutionDeadline
	err := os.store.Get(executionDeadlineKey(dir, nonce), &d)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &d, nil
}

// DeadlineCandidate is an arrived message whose deadline is not stored yet.
type DeadlineCandidate struct {
	Direction  types.Direction
	Nonce      uint64
	Settlement LifecycleEvidence
}

// ListExecutionDeadlineCandidates returns the arrived messages that are
// executable or of unknown type and have no stored deadline, in key order.
// They are selected from existing lifecycle records, so records indexed
// before deadlines were stored are included without a replay.
// shortcut: scans every message lifecycle; fine for hundreds of messages, keep a pending index if they reach many thousands.
func (os *OperationStore) ListExecutionDeadlineCandidates() ([]DeadlineCandidate, error) {
	const prefix = "lifecycle:v1:message:"
	var out []DeadlineCandidate
	err := os.store.ScanPrefix(prefix, func(key string, value []byte) error {
		parts := strings.Split(strings.TrimPrefix(key, prefix), ":")
		if len(parts) != 2 {
			return nil
		}
		nonce, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil {
			return nil
		}
		var l OperationLifecycle
		if err := json.Unmarshal(value, &l); err != nil {
			return err
		}
		if l.Settlement == nil || l.MessageType != nil && *l.MessageType != "execute" {
			return nil
		}
		out = append(out, DeadlineCandidate{Direction: types.Direction(parts[0]), Nonce: nonce, Settlement: *l.Settlement})
		return nil
	})
	if err != nil {
		return nil, err
	}
	pending := out[:0]
	for _, c := range out {
		d, err := os.GetExecutionDeadline(c.Direction, c.Nonce)
		if err != nil {
			return nil, err
		}
		if d == nil {
			pending = append(pending, c)
		}
	}
	return pending, nil
}

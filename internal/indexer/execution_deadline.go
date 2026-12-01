package indexer

import (
	"context"
	"fmt"
	"log/slog"
	"math/big"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	"github.com/bane-labs/bridge-indexer-backend/pkg/n3"
)

// N3Invoker is n3.Client.InvokeFunction.
type N3Invoker func(ctx context.Context, contract util.Uint160, method string, params []smartcontract.Parameter) (*result.Invoke, error)

// NeoXCaller performs a read-only eth_call at the latest block.
type NeoXCaller func(ctx context.Context, to common.Address, data []byte) ([]byte, error)

// ExecutionDeadlineReader stores the deadline each arrived executable message
// has in its destination contract's ExecutableState. Each run reads at most
// Limit messages. It resumes from stored data (a message is pending until
// its deadline is stored), so it needs no cursor and covers records indexed
// before it existed. Retry times are in memory: a restart retries at once,
// within Limit. It runs in the server; HTTP handlers only read results.
type ExecutionDeadlineReader struct {
	Store        *datastore.OperationStore
	N3           N3Invoker
	NeoX         NeoXCaller
	N3Contract   util.Uint160   // MessageBridge on N3 (Neo X to N3 messages)
	NeoXContract common.Address // MessageBridge on Neo X (N3 to Neo X messages)
	Limit        int
	RetryAfter   time.Duration // before a message without a usable state is read again
	Logger       *slog.Logger
	Now          func() time.Time

	failed map[string]time.Time
}

const (
	n3ExecutableStateMethod   = "getExecutableState"
	neoxExecutableStateMethod = "getEvmExecutableState"
)

var neoxExecutableStateSelector = crypto.Keccak256([]byte(neoxExecutableStateMethod + "(uint256)"))[:4]

// executableState is one decoded contract read. found is false when the
// contract holds no executable state for the nonce.
type executableState struct {
	found    bool
	executed bool
	value    *big.Int
}

// RunOnce reads up to Limit pending messages and returns how many deadlines
// it stored. A message whose read fails or finds no state is skipped until
// RetryAfter, so it never starves the others.
func (r *ExecutionDeadlineReader) RunOnce(ctx context.Context) (int, error) {
	if r.failed == nil {
		r.failed = map[string]time.Time{}
	}
	candidates, err := r.Store.ListExecutionDeadlineCandidates()
	if err != nil {
		return 0, err
	}
	stored, reads := 0, 0
	for _, c := range candidates {
		if reads >= r.Limit || ctx.Err() != nil {
			break
		}
		key := fmt.Sprintf("%s:%d", c.Direction, c.Nonce)
		if until, ok := r.failed[key]; ok && r.Now().Before(until) {
			continue
		}
		reads++
		d, err := r.read(ctx, c)
		if err != nil || d == nil {
			if err != nil {
				r.Logger.Warn("Execution deadline read failed", "direction", c.Direction, "nonce", c.Nonce, "error", err)
			}
			r.failed[key] = r.Now().Add(r.RetryAfter)
			continue
		}
		if err := r.Store.SaveExecutionDeadline(c.Direction, c.Nonce, *d); err != nil {
			return stored, err
		}
		delete(r.failed, key)
		stored++
	}
	return stored, nil
}

// read returns nil without error when the contract holds no executable
// state: a store-only or result message whose type is not indexed.
func (r *ExecutionDeadlineReader) read(ctx context.Context, c datastore.DeadlineCandidate) (*datastore.ExecutionDeadline, error) {
	var (
		st                    executableState
		err                   error
		chain, contract, meth string
		unit                  string
	)
	switch c.Direction {
	case types.DirectionWithdrawal: // Neo X to N3
		chain, contract, meth, unit = "neo_n3", r.N3Contract.StringLE(), n3ExecutableStateMethod, "ms"
		var res *result.Invoke
		res, err = r.N3(ctx, r.N3Contract, meth, []smartcontract.Parameter{{Type: smartcontract.IntegerType, Value: new(big.Int).SetUint64(c.Nonce)}})
		if err == nil {
			st, err = decodeN3ExecutableState(res)
		}
	case types.DirectionDeposit: // N3 to Neo X
		chain, contract, meth, unit = "neo_x", r.NeoXContract.Hex(), neoxExecutableStateMethod, "s"
		var out []byte
		out, err = r.NeoX(ctx, r.NeoXContract, append(append([]byte{}, neoxExecutableStateSelector...), common.LeftPadBytes(new(big.Int).SetUint64(c.Nonce).Bytes(), 32)...))
		if err == nil {
			st, err = decodeNeoXExecutableState(out)
		}
	default:
		return nil, fmt.Errorf("invalid direction %q", c.Direction)
	}
	if err != nil || !st.found {
		return nil, err
	}
	at, err := datastore.ExecutionDeadlineValue(chain, st.value)
	if err != nil {
		return nil, err
	}
	// The contract sets the deadline in the settlement transaction as its
	// block time plus a non-negative window. Anything earlier is not this
	// message's state.
	if at.Before(c.Settlement.ObservedAt.Truncate(time.Second)) {
		return nil, fmt.Errorf("deadline %s precedes the settlement at %s", at, c.Settlement.ObservedAt)
	}
	return &datastore.ExecutionDeadline{Deadline: at, Chain: chain, Contract: contract, Method: meth, Value: st.value.String(), Unit: unit,
		ExecutedAtRead: st.executed, ReadAt: r.Now().UTC(), SettlementTxHash: c.Settlement.TxHash}, nil
}

// decodeN3ExecutableState reads MessageBridge getExecutableState: an Array
// [executed (Integer 0/1), expirationTime (Integer, ms)], or a FAULT
// "Executable state not found" for a message without one.
func decodeN3ExecutableState(res *result.Invoke) (executableState, error) {
	if res == nil {
		return executableState{}, fmt.Errorf("empty invocation result")
	}
	if res.State != vmstate.Halt.String() {
		if strings.Contains(res.FaultException, "Executable state not found") {
			return executableState{}, nil
		}
		return executableState{}, fmt.Errorf("getExecutableState %s: %s", res.State, res.FaultException)
	}
	if len(res.Stack) != 1 {
		return executableState{}, fmt.Errorf("getExecutableState returned %d items", len(res.Stack))
	}
	f, ok := n3.Fields(res.Stack[0], 2)
	if !ok {
		return executableState{}, fmt.Errorf("getExecutableState: unexpected %s", res.Stack[0].Type())
	}
	executed, ok := n3.Bool(f[0])
	if !ok {
		return executableState{}, fmt.Errorf("getExecutableState: executed is not a boolean")
	}
	if f[1].Type() != stackitem.IntegerT {
		return executableState{}, fmt.Errorf("getExecutableState: expirationTime is %s", f[1].Type())
	}
	v, err := f[1].TryInteger()
	if err != nil {
		return executableState{}, fmt.Errorf("getExecutableState expirationTime: %w", err)
	}
	return executableState{found: true, executed: executed, value: v}, nil
}

// decodeNeoXExecutableState reads MessageBridge getEvmExecutableState: the
// static tuple (bool executed, uint256 expirationTimestamp). The contract
// returns zeros for a nonce without executable state.
func decodeNeoXExecutableState(out []byte) (executableState, error) {
	if len(out) != 64 {
		return executableState{}, fmt.Errorf("getEvmExecutableState returned %d bytes", len(out))
	}
	flag := new(big.Int).SetBytes(out[:32])
	if flag.Cmp(big.NewInt(1)) > 0 {
		return executableState{}, fmt.Errorf("getEvmExecutableState: executed is not a boolean")
	}
	v := new(big.Int).SetBytes(out[32:])
	if v.Sign() == 0 {
		if flag.Sign() != 0 {
			return executableState{}, fmt.Errorf("getEvmExecutableState: executed without a deadline")
		}
		return executableState{}, nil
	}
	return executableState{found: true, executed: flag.Sign() == 1, value: v}, nil
}

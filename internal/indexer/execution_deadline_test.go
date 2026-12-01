package indexer

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// Mainnet responses captured on 2026-12-01 from the deployed MessageBridge
// contracts (N3 0xde9cc59df7484ae2f2d2c1ce7a66dccbd5c8bd11, Neo X
// 0x1212000000000000000000000000000000000009).
var n3ExecutableStates = map[uint64]string{
	13: `{"state":"HALT","gasconsumed":"0","script":"","stack":[{"type":"Array","value":[{"type":"Integer","value":"1"},{"type":"Integer","value":"1776530236553"}]}]}`,
	14: `{"state":"HALT","gasconsumed":"0","script":"","stack":[{"type":"Array","value":[{"type":"Integer","value":"0"},{"type":"Integer","value":"1795340862146"}]}]}`,
	16: `{"state":"FAULT","gasconsumed":"0","script":"","exception":"at instruction 5351 (THROW): unhandled exception: \"Executable state not found\"","stack":[]}`,
}

var neoxExecutableStates = map[uint64]string{
	1: strings.Repeat("0", 128), // no executable state: zeros
	3: strings.Repeat("0", 64) + strings.Repeat("0", 56) + "69428a99",
	4: strings.Repeat("0", 63) + "1" + strings.Repeat("0", 56) + "69428bcd",
}

type deadlineChains struct {
	n3Calls, neoxCalls []uint64
	fail               map[uint64]bool
}

func (c *deadlineChains) n3(_ context.Context, contract util.Uint160, method string, params []smartcontract.Parameter) (*result.Invoke, error) {
	nonce := params[0].Value.(*big.Int).Uint64()
	c.n3Calls = append(c.n3Calls, nonce)
	if method != "getExecutableState" || contract.StringLE() != "de9cc59df7484ae2f2d2c1ce7a66dccbd5c8bd11" {
		return nil, errors.New("unexpected call")
	}
	if c.fail[nonce] {
		return nil, errors.New("rpc down")
	}
	var res result.Invoke
	if err := json.Unmarshal([]byte(n3ExecutableStates[nonce]), &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (c *deadlineChains) neox(_ context.Context, to common.Address, data []byte) ([]byte, error) {
	nonce := new(big.Int).SetBytes(data[4:]).Uint64()
	c.neoxCalls = append(c.neoxCalls, nonce)
	if hex.EncodeToString(data[:4]) != "27aa6623" || len(data) != 36 || to != common.HexToAddress("0x1212000000000000000000000000000000000009") {
		return nil, errors.New("unexpected call")
	}
	return hex.DecodeString(neoxExecutableStates[nonce])
}

func deadlineEvidence(chain, tx string, at time.Time) datastore.LifecycleEvidence {
	return datastore.LifecycleEvidence{Kind: "event", Chain: chain, Contract: "message", BlockHeight: 1, BlockHash: "block", TxHash: tx, ObservedAt: at, Position: "0"}
}

// arrivedMessage records a settled message; typ "" leaves its type unknown.
func arrivedMessage(t *testing.T, s *datastore.OperationStore, dir types.Direction, nonce uint64, typ string, settledAt time.Time) {
	t.Helper()
	src, dst := "neo_n3", "neo_x"
	if dir == types.DirectionWithdrawal {
		src, dst = dst, src
	}
	id := datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: dir, Nonce: nonce}
	obs := []datastore.LifecycleObservation{{Identity: id, Fact: datastore.FactSettlement, Evidence: deadlineEvidence(dst, "store-tx", settledAt)}}
	if typ != "" {
		obs = append(obs, datastore.LifecycleObservation{Identity: id, Fact: datastore.FactMessageType, Evidence: deadlineEvidence(src, "send-tx", settledAt.Add(-time.Minute)), MessageType: typ})
	}
	if err := s.ApplyLifecycleObservations(obs); err != nil {
		t.Fatal(err)
	}
}

func newDeadlineReader(s *datastore.OperationStore, c *deadlineChains, now *time.Time, limit int) *ExecutionDeadlineReader {
	n3Contract, _ := util.Uint160DecodeStringLE("de9cc59df7484ae2f2d2c1ce7a66dccbd5c8bd11")
	return &ExecutionDeadlineReader{Store: s, N3: c.n3, NeoX: c.neox, N3Contract: n3Contract,
		NeoXContract: common.HexToAddress("0x1212000000000000000000000000000000000009"),
		Limit:        limit, RetryAfter: time.Hour, Logger: slog.Default(), Now: func() time.Time { return *now }}
}

// The reader stores each arrived executable message's recorded deadline in
// the contract's unit, reads it only once, and never reads messages that
// cannot have one.
func TestExecutionDeadlineReaderStoresRecordedDeadlines(t *testing.T) {
	s := newTestBackfillStore(t)
	week := 7 * 24 * time.Hour
	arrivedMessage(t, s, types.DirectionWithdrawal, 13, "execute", time.UnixMilli(1776530236553).Add(-week))
	arrivedMessage(t, s, types.DirectionWithdrawal, 14, "execute", time.UnixMilli(1795340862146).Add(-week))
	arrivedMessage(t, s, types.DirectionWithdrawal, 16, "", time.UnixMilli(1795340862146)) // unknown type, no state
	arrivedMessage(t, s, types.DirectionWithdrawal, 20, "store", time.UnixMilli(1795340862146))
	arrivedMessage(t, s, types.DirectionDeposit, 1, "", time.Unix(0x69428a99, 0).Add(-week))
	arrivedMessage(t, s, types.DirectionDeposit, 3, "execute", time.Unix(0x69428a99, 0).Add(-week))
	arrivedMessage(t, s, types.DirectionDeposit, 4, "execute", time.Unix(0x69428bcd, 0).Add(-week))
	// Not arrived: its deadline does not exist yet.
	if err := s.ApplyLifecycleObservations([]datastore.LifecycleObservation{{Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 5},
		Fact: datastore.FactMessageType, Evidence: deadlineEvidence("neo_n3", "send", time.Now()), MessageType: "execute"}}); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	c := &deadlineChains{}
	r := newDeadlineReader(s, c, &now, 10)
	n, err := r.RunOnce(context.Background())
	if err != nil || n != 4 {
		t.Fatalf("stored %d: %v", n, err)
	}
	for _, want := range []struct {
		dir      types.Direction
		nonce    uint64
		deadline string
		value    string
		unit     string
		executed bool
	}{
		{types.DirectionWithdrawal, 13, "2026-04-18T16:37:16.553Z", "1776530236553", "ms", true},
		{types.DirectionWithdrawal, 14, "2026-11-22T09:47:42.146Z", "1795340862146", "ms", false},
		{types.DirectionDeposit, 3, "2025-12-17T10:48:57Z", "1765968537", "s", false},
		{types.DirectionDeposit, 4, "2025-12-17T10:54:05Z", "1765968845", "s", true},
	} {
		d, err := s.GetExecutionDeadline(want.dir, want.nonce)
		if err != nil || d == nil {
			t.Fatalf("%s %d: %+v %v", want.dir, want.nonce, d, err)
		}
		if got := d.Deadline.Format(time.RFC3339Nano); got != want.deadline || d.Value != want.value || d.Unit != want.unit ||
			d.ExecutedAtRead != want.executed || d.SettlementTxHash != "store-tx" || !d.ReadAt.Equal(now) ||
			d.Contract != map[string]string{"ms": "de9cc59df7484ae2f2d2c1ce7a66dccbd5c8bd11", "s": "0x1212000000000000000000000000000000000009"}[want.unit] {
			t.Fatalf("%s %d: %+v (%s)", want.dir, want.nonce, d, got)
		}
	}
	for _, missing := range []struct {
		dir   types.Direction
		nonce uint64
	}{{types.DirectionWithdrawal, 16}, {types.DirectionWithdrawal, 20}, {types.DirectionDeposit, 1}, {types.DirectionDeposit, 5}} {
		if d, _ := s.GetExecutionDeadline(missing.dir, missing.nonce); d != nil {
			t.Fatalf("%s %d stored %+v", missing.dir, missing.nonce, d)
		}
	}
	if len(c.n3Calls) != 3 || len(c.neoxCalls) != 3 {
		t.Fatalf("calls: n3 %v neox %v", c.n3Calls, c.neoxCalls) // never the store message or the unarrived one
	}

	// Stored deadlines are not read again; stateless ones wait RetryAfter.
	c.n3Calls, c.neoxCalls = nil, nil
	if n, err := r.RunOnce(context.Background()); err != nil || n != 0 || len(c.n3Calls)+len(c.neoxCalls) != 0 {
		t.Fatalf("second run: %d %v %v %v", n, err, c.n3Calls, c.neoxCalls)
	}
	now = now.Add(time.Hour)
	if _, err := r.RunOnce(context.Background()); err != nil || len(c.n3Calls) != 1 || len(c.neoxCalls) != 1 {
		t.Fatalf("retry: %v %v %v", err, c.n3Calls, c.neoxCalls)
	}
}

// A failing read never starves the other pending messages, and each run is
// bounded by Limit.
func TestExecutionDeadlineReaderIsBounded(t *testing.T) {
	s := newTestBackfillStore(t)
	arrivedMessage(t, s, types.DirectionWithdrawal, 13, "execute", time.UnixMilli(1776530236553).Add(-time.Hour))
	arrivedMessage(t, s, types.DirectionWithdrawal, 14, "execute", time.UnixMilli(1795340862146).Add(-time.Hour))
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	c := &deadlineChains{fail: map[uint64]bool{13: true}}
	r := newDeadlineReader(s, c, &now, 1)
	if n, err := r.RunOnce(context.Background()); err != nil || n != 0 || len(c.n3Calls) != 1 {
		t.Fatalf("first run: %d %v %v", n, err, c.n3Calls)
	}
	if n, err := r.RunOnce(context.Background()); err != nil || n != 1 || c.n3Calls[1] != 14 {
		t.Fatalf("second run skips the failed message: %d %v %v", n, err, c.n3Calls)
	}
}

// A state whose deadline precedes the message's own arrival is not its
// recorded deadline and is never stored.
func TestExecutionDeadlineReaderRejectsInconsistentState(t *testing.T) {
	s := newTestBackfillStore(t)
	arrivedMessage(t, s, types.DirectionWithdrawal, 14, "execute", time.UnixMilli(1795340862146).Add(time.Second))
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	r := newDeadlineReader(s, &deadlineChains{}, &now, 10)
	if n, err := r.RunOnce(context.Background()); err != nil || n != 0 {
		t.Fatalf("%d %v", n, err)
	}
	if d, _ := s.GetExecutionDeadline(types.DirectionWithdrawal, 14); d != nil {
		t.Fatalf("stored %+v", d)
	}
}

func TestDecodeExecutableStateRejectsOtherLayouts(t *testing.T) {
	for _, raw := range []string{
		`{"state":"HALT","stack":[{"type":"Array","value":[{"type":"Integer","value":"2"},{"type":"Integer","value":"1"}]}]}`,
		`{"state":"HALT","stack":[{"type":"Array","value":[{"type":"Integer","value":"0"}]}]}`,
		`{"state":"HALT","stack":[{"type":"Integer","value":"1"}]}`,
		`{"state":"FAULT","exception":"other failure","stack":[]}`,
		`{"state":"HALT","stack":[{"type":"Array","value":[{"type":"Integer","value":"0"},{"type":"ByteString","value":"AQ=="}]}]}`,
	} {
		var res result.Invoke
		if err := json.Unmarshal([]byte(raw), &res); err != nil {
			t.Fatal(err)
		}
		if st, err := decodeN3ExecutableState(&res); err == nil {
			t.Errorf("%s decoded as %+v", raw, st)
		}
	}
	for _, raw := range []string{strings.Repeat("0", 63) + "2" + strings.Repeat("0", 63) + "1", strings.Repeat("0", 64),
		strings.Repeat("0", 63) + "1" + strings.Repeat("0", 64)} { // executed without a deadline
		b, _ := hex.DecodeString(raw)
		if st, err := decodeNeoXExecutableState(b); err == nil {
			t.Errorf("%s decoded as %+v", raw, st)
		}
	}
}

// Checkpoint and evidence block times use each chain's timestamp unit (N3
// ms, Neo X s); a wrong unit would move proven coverage, and so expiry,
// by orders of magnitude.
func TestBlockTimeUnits(t *testing.T) {
	if got := n3BlockTime(&block.Block{Header: block.Header{Timestamp: 1795340862146}}); !got.Equal(time.UnixMilli(1795340862146)) || got.Location() != time.UTC {
		t.Fatalf("N3: %v", got)
	}
	if got := neoxBlockTime(&ethtypes.Header{Time: 1765968537}); got.Format(time.RFC3339) != "2025-12-17T10:48:57Z" {
		t.Fatalf("Neo X: %v", got)
	}
}

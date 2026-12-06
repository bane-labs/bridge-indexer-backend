// Package bridgeconfig keeps a snapshot of the bridge contracts'
// configuration and contract-read state on both chains (#63), refreshed by
// a scheduled collector. Requests read the snapshot and never call a chain.
package bridgeconfig

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/big"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/ethereum/go-ethereum/common"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	"github.com/bane-labs/bridge-indexer-backend/pkg/n3"
)

const (
	// RefreshInterval is the time between refreshes.
	RefreshInterval = 5 * time.Minute
	// RegistryBound is the most tokens enumerated per registry.
	RegistryBound  = 64
	attemptTimeout = 2 * time.Minute
	notifyMinGap   = 15 * time.Second
	notifyAttempts = 20 // refreshes per event, about 5 minutes at notifyMinGap
	neoXCoinDigits = 18 // Neo X native GAS, by definition of the native currency
)

// n3GAS is the N3 GAS NEP-17 contract, in which N3 bridge fees are paid.
var n3GAS = util.Uint160{0xcf, 0x76, 0xe2, 0x8b, 0xd0, 0x06, 0x2c, 0x4a, 0x47, 0x8e, 0xe3, 0x55, 0x61, 0x01, 0x13, 0x19, 0xf3, 0xcf, 0xa4, 0xd2}

// Chains are the read-only calls the collector makes and the contracts it reads.
type Chains struct {
	N3Invoke func(ctx context.Context, contract util.Uint160, method string, params []smartcontract.Parameter) (*result.Invoke, error)
	// N3Count is a block count no N3 invocation made after it can be
	// below: the lowest of the pooled endpoints (n3.Client.MinBlockCount).
	N3Count     func(ctx context.Context) (uint32, error)
	NeoXCall    func(ctx context.Context, to common.Address, data []byte, block *big.Int) ([]byte, error)
	NeoXBlock   func(ctx context.Context) (uint64, error)
	N3Bridge    util.Uint160
	N3Message   util.Uint160
	NeoXBridge  common.Address
	NeoXMessage common.Address
}

type metadata struct {
	symbol   *string
	decimals *int
	readAt   *time.Time
}

// Collector refreshes the snapshot. Refresh runs from one goroutine at a
// time; Snapshot is safe from any.
type Collector struct {
	chains  Chains
	logger  *slog.Logger
	now     func() time.Time
	timeout time.Duration // per chain and refresh
	// changed is signalled by Notify; capacity 1 coalesces signals.
	changed chan struct{}
	minGap  time.Duration // between refreshes a signal triggers
	// Event heights per chain: pending until a complete refresh of that
	// chain reads at or above them (covered). read is the highest height any
	// refresh read, complete or not.
	mu      sync.Mutex
	pending map[string]pendingEvent
	covered map[string]uint64
	read    map[string]uint64

	// Last good values with their read provenance; Refresh only.
	st        types.BridgeConfig
	n3Sides   map[string]*types.TokenN3Side   // by lower-case token
	neoXSides map[string]*types.TokenNeoXSide // by lower-case token
	meta      map[string]*metadata            // by chain:lower-case contract
	snap      atomic.Pointer[types.BridgeConfig]
}

// New returns a collector whose snapshot is pending until the first Refresh.
func New(chains Chains, logger *slog.Logger) *Collector {
	c := &Collector{chains: chains, logger: logger, now: time.Now, timeout: attemptTimeout,
		changed: make(chan struct{}, 1), minGap: notifyMinGap, pending: map[string]pendingEvent{}, covered: map[string]uint64{}, read: map[string]uint64{},
		n3Sides: map[string]*types.TokenN3Side{}, neoXSides: map[string]*types.TokenNeoXSide{}, meta: map[string]*metadata{}}
	pending := types.ConfigRead{Status: "pending"}
	n3Bridge, n3Message := n3Display(chains.N3Bridge), n3Display(chains.N3Message)
	c.st = types.BridgeConfig{APIVersion: "v1", RefreshIntervalSeconds: int(RefreshInterval / time.Second),
		Native: types.NativeBridgeConfigs{NeoN3: types.NativeN3Section{Contract: n3Bridge, Read: pending},
			NeoX: types.NativeNeoXSection{Contract: chains.NeoXBridge.Hex(), Read: pending}},
		Message: types.MessageBridgeConfigs{NeoN3: types.MessageN3Section{Contract: n3Message, Read: pending},
			NeoX: types.MessageNeoXSection{Contract: chains.NeoXMessage.Hex(), Read: pending}},
		Token: types.TokenBridgeConfigs{Registries: types.TokenRegistries{
			NeoN3: types.TokenRegistry{Contract: n3Bridge, Read: pending, Tokens: []string{}, Bound: RegistryBound},
			NeoX:  types.TokenRegistry{Contract: chains.NeoXBridge.Hex(), Read: pending, Tokens: []string{}, Bound: RegistryBound}}}}
	c.publish()
	return c
}

// Snapshot returns the latest snapshot. Callers must not modify it.
func (c *Collector) Snapshot() *types.BridgeConfig { return c.snap.Load() }

// TokenPairs returns the latest snapshot's token pairs, with their
// consistency. Callers must not modify them. No chain call is made.
func (c *Collector) TokenPairs() []types.TokenPair { return c.snap.Load().Token.Pairs }

type pendingEvent struct {
	height   uint64
	attempts int
}

// Notify reports that an indexer decoded a registration, pause or
// configuration change on chain ("neo_n3" or "neo_x") at height. Refreshes
// follow until a complete refresh of that chain reads at or above height:
// with several endpoints, the first one may read a node that is still
// behind. An event at or below a height a refresh already read (e.g. one
// decoded while the indexers catch up) needs none: that refresh read its
// state, and shows a failure as stale. It never blocks.
func (c *Collector) Notify(chain string, height uint64) {
	c.mu.Lock()
	if height <= c.read[chain] {
		c.mu.Unlock()
		return
	}
	if p := c.pending[chain]; height > p.height {
		c.pending[chain] = pendingEvent{height: height} // a later event gets its own attempts
	}
	c.mu.Unlock()
	c.signal()
}

func (c *Collector) signal() {
	select {
	case c.changed <- struct{}{}:
	default:
	}
}

// settle records what the latest refresh covered and asks for another one
// while an event is still above it, up to notifyAttempts times; the
// scheduled refresh continues after that.
func (c *Collector) settle(s *types.BridgeConfig) {
	c.mu.Lock()
	defer c.mu.Unlock()
	retry := false
	for chain, ch := range map[string]types.ChainRefresh{"neo_n3": s.Chains.NeoN3, "neo_x": s.Chains.NeoX} {
		if ch.AsOf != nil {
			c.read[chain] = max(c.read[chain], ch.AsOf.Height)
			if ch.LastCompleteSuccessAt != nil && ch.LastAttemptAt.Equal(*ch.LastCompleteSuccessAt) {
				c.covered[chain] = max(c.covered[chain], ch.AsOf.Height)
			}
		}
		p, ok := c.pending[chain]
		switch {
		case !ok:
		case p.height <= c.covered[chain]:
			delete(c.pending, chain)
		case p.attempts+1 >= notifyAttempts:
			delete(c.pending, chain)
			c.logger.Warn("Bridge configuration refresh did not reach an indexed configuration event; the scheduled refresh continues",
				"chain", chain, "height", p.height, "covered", c.covered[chain])
		default:
			p.attempts++
			c.pending[chain] = p
			retry = true
		}
	}
	if retry {
		c.signal()
	}
}

// Run refreshes at once, then every RefreshInterval and after each Notify
// (at most once per minGap), until ctx ends.
func (c *Collector) Run(ctx context.Context) {
	tick := time.NewTicker(RefreshInterval)
	defer tick.Stop()
	for {
		last := time.Now()
		c.safeRefresh(ctx)
		tick.Reset(RefreshInterval)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-c.changed:
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Until(last.Add(c.minGap))):
			}
			// Signals during the wait are covered by the refresh below; one
			// during the refresh triggers another.
			select {
			case <-c.changed:
			default:
			}
			c.logger.Info("Bridge configuration refresh triggered by an indexed configuration event")
		}
	}
}

// safeRefresh keeps a collector failure from stopping the server; the
// previous snapshot stays published.
func (c *Collector) safeRefresh(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			c.logger.Error("Bridge configuration refresh failed", "panic", r)
		}
	}()
	c.Refresh(ctx)
}

// Refresh reads both chains once, each within its own deadline so that
// one chain's outage does not starve the other, and publishes the result.
func (c *Collector) Refresh(ctx context.Context) {
	for _, refresh := range []func(context.Context){c.refreshN3, c.refreshNeoX} {
		cctx, cancel := context.WithTimeout(ctx, c.timeout)
		refresh(cctx)
		cancel()
	}
	c.publish()
	s := c.snap.Load()
	c.settle(s)
	c.logger.Info("Bridge configuration refreshed",
		"neo_n3_complete", s.Chains.NeoN3.LastCompleteSuccessAt != nil && s.Chains.NeoN3.LastAttemptAt.Equal(*s.Chains.NeoN3.LastCompleteSuccessAt),
		"neo_x_complete", s.Chains.NeoX.LastCompleteSuccessAt != nil && s.Chains.NeoX.LastAttemptAt.Equal(*s.Chains.NeoX.LastCompleteSuccessAt))
}

// mark records one section's attempt: on success the new position, else
// the failure, keeping the last good values (stale) if there are any.
func mark(r *types.ConfigRead, at time.Time, pos *types.ReadPosition, code string) bool {
	r.LastAttemptAt = &at
	r.Error = code
	if code == "" {
		r.Status, r.LastSuccessAt, r.AsOf = "fresh", &at, pos
		return true
	}
	r.Status = "unavailable"
	if r.LastSuccessAt != nil {
		r.Status = "stale"
	}
	return false
}

// discover records a registry attempt. A complete discovery replaces the
// list; an incomplete one keeps the last complete list.
func discover(r *types.TokenRegistry, at time.Time, pos *types.ReadPosition, tokens []string, failure string) bool {
	r.Discovery, r.DiscoveryError = "complete", failure
	code := ""
	if failure != "" {
		r.Discovery, code = "incomplete", errDiscovery
		if failure == errHeight {
			r.DiscoveryError, code = errRPC, errHeight
		}
	} else {
		r.Tokens = tokens
	}
	return mark(&r.Read, at, pos, code)
}

// readSet is the tokens whose pair getter a refresh reads. After a complete
// discovery, exactly its list. Otherwise the last complete list, the tokens
// this discovery found and every token with a known side, so that no side
// keeps values from an earlier refresh as if they were current.
func readSet(r *types.TokenRegistry, found, known []string) []string {
	out := slices.Clone(r.Tokens)
	if r.Read.Status == "fresh" {
		return out
	}
	for _, t := range append(slices.Clone(found), known...) {
		if !slices.ContainsFunc(out, func(o string) bool { return strings.EqualFold(o, t) }) {
			out = append(out, t)
		}
	}
	return out
}

func strp(s string) *string { return &s }

func n3Amount(v *big.Int, contract string) types.Amount {
	return types.Amount{Raw: v.String(), Asset: types.AssetRef{Chain: "neo_n3", Kind: "nep17", Contract: strp(contract)}}
}

func neoXAmount(v *big.Int, token *common.Address) types.Amount {
	if token == nil {
		return types.Amount{Raw: v.String(), Asset: types.AssetRef{Chain: "neo_x", Kind: "native_coin"}}
	}
	return types.Amount{Raw: v.String(), Asset: types.AssetRef{Chain: "neo_x", Kind: "erc20", Contract: strp(token.Hex())}}
}

// --- N3 ---

func (c *Collector) refreshN3(ctx context.Context) {
	at := c.now().UTC()
	st := &c.st
	ch := &st.Chains.NeoN3
	ch.LastAttemptAt = &at
	reg := &st.Token.Registries.NeoN3
	count, err := c.chains.N3Count(ctx)
	if err != nil || count == 0 {
		// Without a lower bound no N3 value can be placed: every section fails.
		ch.AsOf = nil
		mark(&st.Native.NeoN3.Read, at, nil, errHeight)
		mark(&st.Message.NeoN3.Read, at, nil, errHeight)
		discover(reg, at, nil, nil, errHeight)
		for _, s := range c.n3Sides {
			mark(&s.Read, at, nil, errHeight)
		}
		return
	}
	pos := &types.ReadPosition{Chain: "neo_n3", Height: uint64(count) - 1, HeightKind: "at_least"}
	ch.AsOf = pos
	ok := true

	native, state, code := c.n3Native(ctx)
	if mark(&st.Native.NeoN3.Read, at, pos, code) {
		st.Native.NeoN3.Config, st.Native.NeoN3.ContractState = native, state
	} else {
		ok = false
	}
	msg, mstate, code := c.n3Message(ctx)
	if mark(&st.Message.NeoN3.Read, at, pos, code) {
		st.Message.NeoN3.Config, st.Message.NeoN3.ContractState = msg, mstate
	} else {
		ok = false
	}

	found, failure := c.n3Registry(ctx)
	ok = discover(reg, at, pos, found, failure) && ok
	tokens := readSet(reg, found, sideTokens(c.n3Sides, func(s *types.TokenN3Side) string { return s.Token }))
	c.n3Sides = retain(c.n3Sides, tokens, reg)
	for _, t := range tokens {
		key := strings.ToLower(t)
		side := c.n3Sides[key]
		if side == nil {
			side = &types.TokenN3Side{Token: t, Read: types.ConfigRead{Status: "pending"}}
			c.n3Sides[key] = side
		}
		cfg, state, code := c.n3Token(ctx, t)
		if mark(&side.Read, at, pos, code) {
			side.Config, side.ContractState = cfg, state
		} else {
			ok = false
		}
	}
	if ok {
		ch.LastCompleteSuccessAt = &at
	}

	assets := []string{n3Display(n3GAS)}
	if cfg := st.Native.NeoN3.Config; cfg != nil {
		assets = append(assets, cfg.NativeToken)
	}
	for _, s := range c.n3Sides {
		assets = append(assets, s.Token)
	}
	for _, a := range assets {
		c.n3Metadata(ctx, a, at)
	}
}

// sideTokens lists the tokens of known sides, sorted.
func sideTokens[S any](sides map[string]*S, token func(*S) string) []string {
	out := make([]string, 0, len(sides))
	for _, s := range sides {
		out = append(out, token(s))
	}
	slices.Sort(out)
	return out
}

// retain drops the sides of tokens a fresh complete registry no longer lists.
func retain[S any](sides map[string]*S, tokens []string, reg *types.TokenRegistry) map[string]*S {
	if reg.Read.Status != "fresh" {
		return sides
	}
	out := map[string]*S{}
	for _, t := range tokens {
		if s, ok := sides[strings.ToLower(t)]; ok {
			out[strings.ToLower(t)] = s
		}
	}
	return out
}

// n3Native decodes getNativeBridge: [paused, totalDeposited, depositState,
// withdrawalState, config[depositFee, minAmount, maxAmount, maxWithdrawals,
// maxTotalDeposited, nativeToken, decimalScalingFactor]].
func (c *Collector) n3Native(ctx context.Context) (*types.NativeN3Config, *types.NativeN3State, string) {
	it, code := c.n3Invoke(ctx, c.chains.N3Bridge, "getNativeBridge")
	if code != "" {
		return nil, nil, code
	}
	d := decoder{ok: true}
	f := d.fields(it, 5)
	cf := d.fields(f[4], 7)
	if !d.ok {
		return nil, nil, errDecode
	}
	native := d.hash(cf[5])
	gas := n3Display(n3GAS)
	cfg := &types.NativeN3Config{DepositFee: n3Amount(d.int(cf[0]), gas), MinDeposit: n3Amount(d.int(cf[1]), native),
		MaxDeposit: n3Amount(d.int(cf[2]), native), MaxWithdrawalsPerBatch: d.uint(cf[3]),
		MaxTotalDeposited: n3Amount(d.int(cf[4]), native), NativeToken: native, DecimalScalingExponent: d.uint(cf[6])}
	state := &types.NativeN3State{Paused: d.bool(f[0]), TotalDeposited: n3Amount(d.int(f[1]), native),
		DepositState: d.state(f[2]), WithdrawalState: d.state(f[3])}
	if !d.ok {
		return nil, nil, errDecode
	}
	return cfg, state, ""
}

// n3Message decodes getMessageBridge: [evmToNeoState, neoToEvmState,
// config[sendingFee, maxMessageSize, maxNrMessages, executionManager,
// executionWindowMilliseconds]], and reads isPaused, sendingIsPaused and
// executingIsPaused. The section succeeds only when all four do: a flag that
// cannot be read never reads as unpaused.
func (c *Collector) n3Message(ctx context.Context) (*types.MessageConfig, *types.MessageN3State, string) {
	it, code := c.n3Invoke(ctx, c.chains.N3Message, "getMessageBridge")
	if code != "" {
		return nil, nil, code
	}
	d := decoder{ok: true}
	f := d.fields(it, 3)
	cf := d.fields(f[2], 5)
	if !d.ok {
		return nil, nil, errDecode
	}
	cfg := &types.MessageConfig{SendingFee: n3Amount(d.int(cf[0]), n3Display(n3GAS)), MaxMessageSizeBytes: d.uint(cf[1]),
		MaxMessagesPerBatch: d.uint(cf[2]), ExecutionManager: d.hash(cf[3])}
	window := d.int(cf[4])
	state := &types.MessageN3State{EvmToNeoState: d.state(f[0]), NeoToEvmState: d.state(f[1])}
	if !d.ok {
		return nil, nil, errDecode
	}
	cfg.ExecutionWindow = types.ExecutionWindow{Value: window.String(), Unit: "milliseconds"}
	for _, f := range []struct {
		method string
		flag   *bool
	}{{"isPaused", &state.Paused}, {"sendingIsPaused", &state.SendingPaused}, {"executingIsPaused", &state.ExecutingPaused}} {
		it, code := c.n3Invoke(ctx, c.chains.N3Message, f.method)
		if code != "" {
			return nil, nil, code
		}
		v, ok := n3.Bool(it)
		if !ok {
			return nil, nil, errDecode
		}
		*f.flag = v
	}
	return cfg, state, ""
}

// n3Registry reads getRegisteredTokens, the whole list in one call: its
// return is the verified end.
func (c *Collector) n3Registry(ctx context.Context) ([]string, string) {
	it, code := c.n3Invoke(ctx, c.chains.N3Bridge, "getRegisteredTokens")
	switch code {
	case "":
	case errFault:
		return nil, errUnexpected
	default:
		return nil, code
	}
	if it.Type() != stackitem.ArrayT {
		return nil, errDecode
	}
	items := it.Value().([]stackitem.Item)
	var out []string
	for i, t := range items {
		if i == RegistryBound {
			return out, errBound
		}
		h, ok := n3Hash(t)
		if !ok {
			return out, errDecode
		}
		out = append(out, h)
	}
	return out, ""
}

// n3Token decodes getTokenBridge(token): [paused, depositState,
// withdrawalState, config[neoXToken, depositFee, minAmount, maxAmount,
// maxWithdrawals, decimalScalingFactor]].
func (c *Collector) n3Token(ctx context.Context, token string) (*types.TokenN3Config, *types.TokenN3State, string) {
	h, err := util.Uint160DecodeStringLE(strings.TrimPrefix(token, "0x"))
	if err != nil {
		return nil, nil, errDecode
	}
	it, code := c.n3Invoke(ctx, c.chains.N3Bridge, "getTokenBridge", smartcontract.Parameter{Type: smartcontract.Hash160Type, Value: h})
	if code != "" {
		return nil, nil, code
	}
	d := decoder{ok: true}
	f := d.fields(it, 4)
	cf := d.fields(f[3], 6)
	if !d.ok {
		return nil, nil, errDecode
	}
	// The Neo X address is stored byte-reversed, as a Hash160.
	raw, ok := n3Bytes(cf[0], 20)
	d.check(ok)
	cfg := &types.TokenN3Config{DepositFee: n3Amount(d.int(cf[1]), n3Display(n3GAS)), MinDeposit: n3Amount(d.int(cf[2]), token),
		MaxDeposit: n3Amount(d.int(cf[3]), token), MaxWithdrawalsPerBatch: d.uint(cf[4]), DecimalScalingExponent: d.uint(cf[5])}
	state := &types.TokenN3State{Paused: d.bool(f[0]), DepositState: d.state(f[1]), WithdrawalState: d.state(f[2])}
	if !d.ok {
		return nil, nil, errDecode
	}
	addr := slices.Clone(raw)
	slices.Reverse(addr)
	cfg.CounterpartToken = common.BytesToAddress(addr).Hex()
	return cfg, state, ""
}

// n3Metadata reads a token's symbol and decimals until both are known.
func (c *Collector) n3Metadata(ctx context.Context, token string, at time.Time) {
	m := c.metaOf("neo_n3", token)
	if m.symbol != nil && m.decimals != nil {
		return
	}
	h, err := util.Uint160DecodeStringLE(strings.TrimPrefix(token, "0x"))
	if err != nil {
		return
	}
	if m.symbol == nil {
		if it, code := c.n3Invoke(ctx, h, "symbol"); code == "" && it.Type() == stackitem.ByteArrayT {
			if b, err := it.TryBytes(); err == nil && utf8.Valid(b) {
				m.symbol, m.readAt = strp(string(b)), &at
			}
		}
	}
	if m.decimals == nil {
		if it, code := c.n3Invoke(ctx, h, "decimals"); code == "" {
			if v, ok := n3Uint(it); ok && v <= 255 {
				n := int(v)
				m.decimals, m.readAt = &n, &at
			}
		}
	}
}

func (c *Collector) metaOf(chain, contract string) *metadata {
	key := chain + ":" + strings.ToLower(contract)
	if c.meta[key] == nil {
		c.meta[key] = &metadata{}
	}
	return c.meta[key]
}

// --- Neo X ---

func (c *Collector) refreshNeoX(ctx context.Context) {
	at := c.now().UTC()
	st := &c.st
	ch := &st.Chains.NeoX
	ch.LastAttemptAt = &at
	reg := &st.Token.Registries.NeoX
	head, err := c.chains.NeoXBlock(ctx)
	if err != nil {
		ch.AsOf = nil
		mark(&st.Native.NeoX.Read, at, nil, errHeight)
		mark(&st.Message.NeoX.Read, at, nil, errHeight)
		discover(reg, at, nil, nil, errHeight)
		for _, s := range c.neoXSides {
			mark(&s.Read, at, nil, errHeight)
		}
		return
	}
	// Every call of this refresh runs at this block.
	block := new(big.Int).SetUint64(head)
	call := func(to common.Address, data []byte) ([]byte, error) { return c.chains.NeoXCall(ctx, to, data, block) }
	pos := &types.ReadPosition{Chain: "neo_x", Height: head, HeightKind: "block"}
	ch.AsOf = pos
	ok := true

	native, state, code := neoXNative(call, c.chains.NeoXBridge)
	if mark(&st.Native.NeoX.Read, at, pos, code) {
		st.Native.NeoX.Config, st.Native.NeoX.ContractState = native, state
	} else {
		ok = false
	}
	msg, mstate, code := neoXMessage(call, c.chains.NeoXMessage)
	if mark(&st.Message.NeoX.Read, at, pos, code) {
		st.Message.NeoX.Config, st.Message.NeoX.ContractState = msg, mstate
	} else {
		ok = false
	}

	found, failure := neoXRegistry(call, c.chains.NeoXBridge)
	ok = discover(reg, at, pos, found, failure) && ok
	tokens := readSet(reg, found, sideTokens(c.neoXSides, func(s *types.TokenNeoXSide) string { return s.Token }))
	c.neoXSides = retain(c.neoXSides, tokens, reg)
	for _, t := range tokens {
		key := strings.ToLower(t)
		side := c.neoXSides[key]
		if side == nil {
			side = &types.TokenNeoXSide{Token: t, Read: types.ConfigRead{Status: "pending"}}
			c.neoXSides[key] = side
		}
		cfg, state, code := neoXToken(call, c.chains.NeoXBridge, common.HexToAddress(t))
		if mark(&side.Read, at, pos, code) {
			side.Config, side.ContractState = cfg, state
		} else {
			ok = false
		}
	}
	if ok {
		ch.LastCompleteSuccessAt = &at
	}
	for _, s := range c.neoXSides {
		c.neoXMetadata(call, s.Token, at)
	}
}

type caller func(to common.Address, data []byte) ([]byte, error)

func callWords(call caller, to common.Address, data []byte, n int) ([][]byte, string) {
	out, err := call(to, data)
	if err != nil {
		return nil, neoXCode(err)
	}
	w, ok := words(out, n)
	if !ok {
		return nil, errDecode
	}
	return w, ""
}

// neoXNative decodes nativeBridge(): paused, depositState, withdrawalState,
// config(fee, minAmount, maxAmount, maxDeposits, decimalScalingFactor).
func neoXNative(call caller, bridge common.Address) (*types.NativeNeoXConfig, *types.NeoXBridgeState, string) {
	w, code := callWords(call, bridge, selNativeBridge, 10)
	if code != "" {
		return nil, nil, code
	}
	d := decoder{ok: true}
	state := &types.NeoXBridgeState{Paused: d.wBool(w[0]),
		DepositState:    types.ContractChainState{Nonce: d.wUint(w[1]), Root: wRoot(w[2])},
		WithdrawalState: types.ContractChainState{Nonce: d.wUint(w[3]), Root: wRoot(w[4])}}
	cfg := &types.NativeNeoXConfig{WithdrawalFee: neoXAmount(wInt(w[5]), nil), MinWithdrawal: neoXAmount(wInt(w[6]), nil),
		MaxWithdrawal: neoXAmount(wInt(w[7]), nil), MaxDepositsPerBatch: d.wUint(w[8]), DecimalScalingExponent: d.wUint(w[9])}
	if !d.ok {
		return nil, nil, errDecode
	}
	return cfg, state, ""
}

// neoXMessage decodes messageBridgeState(): paused, sendingPaused,
// executingPaused, neoToEvmState, evmToNeoState, config(sendingFee,
// maxMessageSize, maxNrMessages, executionWindowSeconds); and
// executionManager(), at the same block.
func neoXMessage(call caller, message common.Address) (*types.MessageConfig, *types.MessageNeoXState, string) {
	w, code := callWords(call, message, selMessageState, 11)
	if code != "" {
		return nil, nil, code
	}
	m, code := callWords(call, message, selExecutionManager, 1)
	if code != "" {
		return nil, nil, code
	}
	d := decoder{ok: true}
	state := &types.MessageNeoXState{Paused: d.wBool(w[0]), SendingPaused: d.wBool(w[1]), ExecutingPaused: d.wBool(w[2]),
		NeoToEvmState: types.ContractChainState{Nonce: d.wUint(w[3]), Root: wRoot(w[4])},
		EvmToNeoState: types.ContractChainState{Nonce: d.wUint(w[5]), Root: wRoot(w[6])}}
	cfg := &types.MessageConfig{SendingFee: neoXAmount(wInt(w[7]), nil), MaxMessageSizeBytes: d.wUint(w[8]),
		MaxMessagesPerBatch: d.wUint(w[9]), ExecutionManager: d.wAddr(m[0]).Hex(),
		ExecutionWindow: types.ExecutionWindow{Value: wInt(w[10]).String(), Unit: "seconds"}}
	if !d.ok {
		return nil, nil, errDecode
	}
	return cfg, state, ""
}

// neoXRegistry enumerates registeredTokens(i). Its verified end is a revert
// without data at index n (the array getter's bounds check); any other
// failure leaves the discovery incomplete.
func neoXRegistry(call caller, bridge common.Address) ([]string, string) {
	var out []string
	for i := 0; ; i++ {
		res, err := call(bridge, append(slices.Clone(selRegisteredTokens), common.LeftPadBytes(big.NewInt(int64(i)).Bytes(), 32)...))
		if err != nil {
			switch neoXError(err) {
			case errRevertEmpty:
				return out, ""
			case errRevertUnexplained:
				return out, errUnexpected
			}
			return out, errRPC
		}
		w, ok := words(res, 1)
		if !ok {
			return out, errDecode
		}
		d := decoder{ok: true}
		addr := d.wAddr(w[0])
		if !d.ok {
			return out, errDecode
		}
		if i == RegistryBound {
			return out, errBound
		}
		out = append(out, addr.Hex())
	}
}

// neoXToken decodes tokenBridges(token): paused, depositState,
// withdrawalState, config(neoN3Token, fee, minAmount, maxAmount,
// maxDeposits, decimalScalingFactor).
func neoXToken(call caller, bridge, token common.Address) (*types.TokenNeoXConfig, *types.NeoXBridgeState, string) {
	w, code := callWords(call, bridge, append(slices.Clone(selTokenBridges), common.LeftPadBytes(token.Bytes(), 32)...), 11)
	if code != "" {
		return nil, nil, code
	}
	d := decoder{ok: true}
	state := &types.NeoXBridgeState{Paused: d.wBool(w[0]),
		DepositState:    types.ContractChainState{Nonce: d.wUint(w[1]), Root: wRoot(w[2])},
		WithdrawalState: types.ContractChainState{Nonce: d.wUint(w[3]), Root: wRoot(w[4])}}
	// The N3 hash is stored as an address in display order.
	n3Token := "0x" + strings.ToLower(strings.TrimPrefix(d.wAddr(w[5]).Hex(), "0x"))
	cfg := &types.TokenNeoXConfig{CounterpartToken: n3Token, WithdrawalFee: neoXAmount(wInt(w[6]), nil),
		MinWithdrawal: neoXAmount(wInt(w[7]), &token), MaxWithdrawal: neoXAmount(wInt(w[8]), &token),
		MaxDepositsPerBatch: d.wUint(w[9]), DecimalScalingExponent: d.wUint(w[10])}
	if !d.ok {
		return nil, nil, errDecode
	}
	return cfg, state, ""
}

func (c *Collector) neoXMetadata(call caller, token string, at time.Time) {
	m := c.metaOf("neo_x", token)
	addr := common.HexToAddress(token)
	if m.symbol == nil {
		if out, err := call(addr, selSymbol); err == nil {
			if s, ok := wString(out); ok {
				m.symbol, m.readAt = &s, &at
			}
		}
	}
	if m.decimals == nil {
		if w, code := callWords(call, addr, selDecimals, 1); code == "" {
			if v := wInt(w[0]); v.IsUint64() && v.Uint64() <= 255 {
				n := int(v.Uint64())
				m.decimals, m.readAt = &n, &at
			}
		}
	}
}

// --- snapshot ---

// publish builds an independent snapshot from the current state.
func (c *Collector) publish() {
	out := c.st
	out.Token.Pairs = c.pairs()
	raw, err := json.Marshal(out)
	if err != nil {
		panic(err) // plain data: cannot fail
	}
	var snap types.BridgeConfig
	if err := json.Unmarshal(raw, &snap); err != nil {
		panic(err)
	}
	if snap.Token.Pairs == nil {
		snap.Token.Pairs = []types.TokenPair{}
	}
	for _, a := range amounts(&snap) {
		if a.Asset.Kind == "native_coin" {
			n := neoXCoinDigits
			a.Decimals, a.Asset.Symbol = &n, strp("GAS")
			continue
		}
		m := c.meta[a.Asset.Chain+":"+strings.ToLower(*a.Asset.Contract)]
		if m != nil {
			a.Decimals, a.Asset.Symbol = m.decimals, m.symbol
		}
	}
	for i := range snap.Token.Pairs {
		p := &snap.Token.Pairs[i]
		if p.NeoN3 != nil {
			p.NeoN3.Metadata = c.tokenMetadata("neo_n3", p.NeoN3.Token)
		}
		if p.NeoX != nil {
			p.NeoX.Metadata = c.tokenMetadata("neo_x", p.NeoX.Token)
		}
	}
	c.snap.Store(&snap)
}

func (c *Collector) tokenMetadata(chain, token string) types.TokenMetadata {
	m := c.meta[chain+":"+strings.ToLower(token)]
	if m == nil {
		return types.TokenMetadata{}
	}
	return types.TokenMetadata{Symbol: m.symbol, Decimals: m.decimals, ReadAt: m.readAt}
}

// amounts lists every Amount of a snapshot.
func amounts(s *types.BridgeConfig) []*types.Amount {
	var out []*types.Amount
	if c := s.Native.NeoN3.Config; c != nil {
		out = append(out, &c.DepositFee, &c.MinDeposit, &c.MaxDeposit, &c.MaxTotalDeposited)
	}
	if st := s.Native.NeoN3.ContractState; st != nil {
		out = append(out, &st.TotalDeposited)
	}
	if c := s.Native.NeoX.Config; c != nil {
		out = append(out, &c.WithdrawalFee, &c.MinWithdrawal, &c.MaxWithdrawal)
	}
	for _, c := range []*types.MessageConfig{s.Message.NeoN3.Config, s.Message.NeoX.Config} {
		if c != nil {
			out = append(out, &c.SendingFee)
		}
	}
	for i := range s.Token.Pairs {
		if n := s.Token.Pairs[i].NeoN3; n != nil && n.Config != nil {
			out = append(out, &n.Config.DepositFee, &n.Config.MinDeposit, &n.Config.MaxDeposit)
		}
		if x := s.Token.Pairs[i].NeoX; x != nil && x.Config != nil {
			out = append(out, &x.Config.WithdrawalFee, &x.Config.MinWithdrawal, &x.Config.MaxWithdrawal)
		}
	}
	return out
}

// pairs lists every (N3 token, Neo X token) pair either chain's pair getter
// names, with its consistency. A side whose counterpart is unknown (never
// read) appears alone unless a pair already shows it.
func (c *Collector) pairs() []types.TokenPair {
	type key struct{ n3, x string } // lower case; "" unknown
	seen := map[key]bool{}
	var keys []key
	add := func(k key) {
		if !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	for t, s := range c.n3Sides {
		if s.Config != nil {
			add(key{t, strings.ToLower(s.Config.CounterpartToken)})
		}
	}
	for t, s := range c.neoXSides {
		if s.Config != nil {
			add(key{strings.ToLower(s.Config.CounterpartToken), t})
		}
	}
	shown := func(match func(key) bool) bool { return slices.ContainsFunc(keys, match) }
	for t, s := range c.n3Sides {
		if s.Config == nil && !shown(func(k key) bool { return k.n3 == t }) {
			add(key{t, ""})
		}
	}
	for t, s := range c.neoXSides {
		if s.Config == nil && !shown(func(k key) bool { return k.x == t }) {
			add(key{"", t})
		}
	}
	slices.SortFunc(keys, func(a, b key) int {
		if r := strings.Compare(a.n3, b.n3); r != 0 {
			return r
		}
		return strings.Compare(a.x, b.x)
	})
	out := make([]types.TokenPair, 0, len(keys))
	for _, k := range keys {
		p := types.TokenPair{NeoN3: c.n3Sides[k.n3], NeoX: c.neoXSides[k.x]}
		if k.n3 != "" {
			p.NeoN3Token = strp(k.n3)
		}
		if k.x != "" {
			p.NeoXToken = strp(common.HexToAddress(k.x).Hex())
		}
		p.Consistency, p.ConsistencyReason = assess(k.n3, k.x, p.NeoN3, p.NeoX, &c.st.Token.Registries, &c.st.Chains)
		out = append(out, p)
	}
	return out
}

// assess applies the consistency rules. Only sides and registries read in
// their chain's latest refresh confirm anything: fresh, and read at that
// refresh's attempt time, whatever the status says.
func assess(n3, x string, sn *types.TokenN3Side, sx *types.TokenNeoXSide, regs *types.TokenRegistries, chains *types.BridgeConfigChains) (string, string) {
	current := func(r *types.ConfigRead, ch *types.ChainRefresh) bool {
		return r.Status == "fresh" && r.LastSuccessAt != nil && ch.LastAttemptAt != nil && r.LastSuccessAt.Equal(*ch.LastAttemptAt)
	}
	complete := func(r *types.TokenRegistry, ch *types.ChainRefresh) bool {
		return current(&r.Read, ch) && r.Discovery == "complete"
	}
	switch {
	case sn != nil && !current(&sn.Read, &chains.NeoN3):
		return "unknown", "neo_n3_read_not_fresh"
	case sx != nil && !current(&sx.Read, &chains.NeoX):
		return "unknown", "neo_x_read_not_fresh"
	case sn != nil && sx != nil:
		if !strings.EqualFold(sn.Config.CounterpartToken, x) {
			return "mismatch", "neo_n3_names_other_neo_x_token"
		}
		if !strings.EqualFold(sx.Config.CounterpartToken, n3) {
			return "mismatch", "neo_x_names_other_n3_token"
		}
		return "consistent", "both_name_each_other"
	case sn != nil:
		if !complete(&regs.NeoX, &chains.NeoX) {
			return "unknown", "neo_x_registry_not_fresh_complete"
		}
		return "one_sided", "not_registered_on_neo_x"
	case sx != nil:
		if !complete(&regs.NeoN3, &chains.NeoN3) {
			return "unknown", "neo_n3_registry_not_fresh_complete"
		}
		return "one_sided", "not_registered_on_neo_n3"
	}
	return "unknown", "no_side"
}

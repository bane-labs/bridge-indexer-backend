package bridgeconfig

// Synthetic cases: each starts from the mainnet capture (fixture_test.go)
// and replaces single answers with failures or altered values, as stated.

import (
	"context"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

var errDown = errors.New("connection refused")

const neoXBridge = "0x1212000000000000000000000000000000000004"

func pairBy(t *testing.T, s *types.BridgeConfig, n3, x string) types.TokenPair {
	t.Helper()
	for _, p := range s.Token.Pairs {
		if p.NeoN3Token != nil && p.NeoXToken != nil && strings.EqualFold(*p.NeoN3Token, n3) && strings.EqualFold(*p.NeoXToken, x) {
			return p
		}
	}
	t.Fatalf("no pair %s/%s in %s", n3, x, mustJSON(t, s.Token.Pairs))
	return types.TokenPair{}
}

func consistency(p types.TokenPair) string { return p.Consistency + ":" + p.ConsistencyReason }

func TestPendingBeforeFirstRefresh(t *testing.T) {
	f := loadFake(t)
	s := newTestCollector(f).Snapshot()
	for _, r := range []types.ConfigRead{s.Native.NeoN3.Read, s.Native.NeoX.Read, s.Message.NeoN3.Read, s.Message.NeoX.Read,
		s.Token.Registries.NeoN3.Read, s.Token.Registries.NeoX.Read} {
		if r.Status != "pending" || r.LastAttemptAt != nil || r.AsOf != nil {
			t.Fatalf("read: %+v", r)
		}
	}
	if s.Native.NeoN3.Config != nil || s.Token.Pairs == nil || len(s.Token.Pairs) != 0 || s.Chains.NeoN3.LastAttemptAt != nil {
		t.Fatalf("snapshot: %s", mustJSON(t, s))
	}
	if f.n3Calls+f.neoXCalls != 0 {
		t.Fatal("chain called before refresh")
	}
}

// A failed refresh keeps the last good values, marked stale, and never
// confirms a pair with them; an earlier snapshot is not changed.
func TestStaleAfterFailedRefresh(t *testing.T) {
	f := loadFake(t)
	c := newTestCollector(f)
	c.Refresh(context.Background())
	first := c.Snapshot()
	good := mustJSON(t, first)

	// Synthetic: N3 getNativeBridge fails with an RPC error.
	f.n3[n3Key(mainnetN3Bridge, "getNativeBridge")] = n3Answer{err: errDown}
	c.Refresh(context.Background())
	s := c.Snapshot()
	r := s.Native.NeoN3.Read
	if r.Status != "stale" || r.Error != "rpc_error" || !r.LastAttemptAt.After(*r.LastSuccessAt) || *r.LastSuccessAt != *first.Native.NeoN3.Read.LastSuccessAt {
		t.Fatalf("read: %+v", r)
	}
	if mustJSON(t, s.Native.NeoN3.Config) != mustJSON(t, first.Native.NeoN3.Config) || r.AsOf.Height != first.Native.NeoN3.Read.AsOf.Height {
		t.Fatal("last good values not kept")
	}
	if s.Chains.NeoN3.LastCompleteSuccessAt.Equal(*s.Chains.NeoN3.LastAttemptAt) || s.Message.NeoN3.Read.Status != "fresh" {
		t.Fatalf("chain: %+v", s.Chains.NeoN3)
	}
	if got := consistency(pairBy(t, s, n3NEO, neoXNEO)); got != "consistent:both_name_each_other" {
		t.Fatalf("pair sides still fresh: %s", got)
	}

	// Synthetic: the N3 height is unavailable, so no N3 value is fresh.
	f.countErr = errDown
	c.Refresh(context.Background())
	s = c.Snapshot()
	for _, r := range []types.ConfigRead{s.Native.NeoN3.Read, s.Message.NeoN3.Read, s.Token.Registries.NeoN3.Read} {
		if r.Status != "stale" || r.Error != "height_unavailable" {
			t.Fatalf("read: %+v", r)
		}
	}
	if s.Chains.NeoN3.AsOf != nil || s.Token.Registries.NeoN3.Discovery != "incomplete" || len(s.Token.Registries.NeoN3.Tokens) != 2 {
		t.Fatalf("N3: %+v %+v", s.Chains.NeoN3, s.Token.Registries.NeoN3)
	}
	for _, x := range []string{neoXNEO, neoXNDMEME} {
		p := pairBy(t, s, map[string]string{neoXNEO: n3NEO, neoXNDMEME: n3NDMEME}[x], x)
		if consistency(p) != "unknown:neo_n3_read_not_fresh" || p.NeoN3.Read.Status != "stale" || p.NeoN3.Config == nil || p.NeoX.Read.Status != "fresh" {
			t.Fatalf("stale side confirmed: %s", mustJSON(t, p))
		}
	}
	if mustJSON(t, first) != good {
		t.Fatal("an earlier snapshot changed")
	}

	// Recovery: everything fresh again.
	f.countErr = nil
	delete(f.n3, n3Key(mainnetN3Bridge, "getNativeBridge"))
	f.n3[n3Key(mainnetN3Bridge, "getNativeBridge")] = loadFake(t).n3[n3Key(mainnetN3Bridge, "getNativeBridge")]
	c.Refresh(context.Background())
	if s := c.Snapshot(); !s.Chains.NeoN3.LastCompleteSuccessAt.Equal(*s.Chains.NeoN3.LastAttemptAt) || s.Native.NeoN3.Read.Error != "" {
		t.Fatalf("not recovered: %+v", s.Chains.NeoN3)
	}
}

// Synthetic: both heights fail on the first refresh, so every read is
// unavailable, with no values and no confirmed pair.
func TestUnavailableAtStartup(t *testing.T) {
	f := loadFake(t)
	f.countErr, f.blockErr = errDown, errDown
	c := newTestCollector(f)
	c.Refresh(context.Background())
	s := c.Snapshot()
	for _, r := range []types.ConfigRead{s.Native.NeoN3.Read, s.Native.NeoX.Read, s.Message.NeoN3.Read, s.Message.NeoX.Read,
		s.Token.Registries.NeoN3.Read, s.Token.Registries.NeoX.Read} {
		if r.Status != "unavailable" || r.Error != "height_unavailable" || r.LastSuccessAt != nil || r.AsOf != nil {
			t.Fatalf("read: %+v", r)
		}
	}
	if s.Native.NeoX.Config != nil || s.Message.NeoN3.ContractState != nil || len(s.Token.Pairs) != 0 || s.Chains.NeoX.LastCompleteSuccessAt != nil {
		t.Fatalf("values without a read: %s", mustJSON(t, s))
	}
	if f.n3Calls+f.neoXCalls != 0 {
		t.Fatal("contracts read without a height")
	}
}

// Partial failure: one Neo X section fails at the pinned block while the
// others are fresh; values read in the same refresh are not mixed with it.
func TestPartialNeoXFailure(t *testing.T) {
	f := loadFake(t)
	// Synthetic: executionManager() fails, so the message section (both
	// calls at one block) is unavailable as a whole.
	f.neoX[neoXKey("0x1212000000000000000000000000000000000009", selExecutionManager)] = neoXAnswer{err: errDown}
	c := newTestCollector(f)
	c.Refresh(context.Background())
	s := c.Snapshot()
	if r := s.Message.NeoX.Read; r.Status != "unavailable" || r.Error != "rpc_error" || s.Message.NeoX.Config != nil || s.Message.NeoX.ContractState != nil {
		t.Fatalf("message: %+v", s.Message.NeoX)
	}
	if s.Native.NeoX.Read.Status != "fresh" || s.Chains.NeoX.LastCompleteSuccessAt != nil {
		t.Fatalf("chain: %+v", s.Chains.NeoX)
	}
	if got := consistency(pairBy(t, s, n3NEO, neoXNEO)); got != "consistent:both_name_each_other" {
		t.Fatal(got)
	}
}

func TestNeoXDiscovery(t *testing.T) {
	end := neoXKey(neoXBridge, selRegisteredTokens, big.NewInt(1).Bytes())
	for _, tc := range []struct {
		name   string
		answer neoXAnswer
		want   string
	}{
		{"rpc error", neoXAnswer{err: errDown}, "rpc_error"},
		{"node error", neoXAnswer{err: &rpcError{Code: -32000, Message: "header not found"}}, "rpc_error"},
		{"revert with data", neoXAnswer{err: &rpcError{Code: 3, Message: "execution reverted", Data: "0x4e487b710000000000000000000000000000000000000000000000000000000000000032"}}, "reverted_unexpected"},
		{"short result", neoXAnswer{out: make([]byte, 31)}, "decode_error"},
		{"not an address", neoXAnswer{out: append([]byte{1}, make([]byte, 31)...)}, "decode_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Synthetic: registeredTokens(1) fails as given.
			f := loadFake(t)
			f.neoX[end] = tc.answer
			c := newTestCollector(f)
			c.Refresh(context.Background())
			s := c.Snapshot()
			reg := s.Token.Registries.NeoX
			if reg.Discovery != "incomplete" || reg.DiscoveryError != tc.want || reg.Read.Status != "unavailable" || reg.Read.Error != "discovery_incomplete" || len(reg.Tokens) != 0 {
				t.Fatalf("registry: %+v", reg)
			}
			// The token found before the failure is read and can be
			// confirmed; the other N3 token's counterpart cannot be ruled out.
			if got := consistency(pairBy(t, s, n3NEO, neoXNEO)); got != "consistent:both_name_each_other" {
				t.Fatal(got)
			}
			p := pairBy(t, s, n3NDMEME, neoXNDMEME)
			if consistency(p) != "unknown:neo_x_registry_not_fresh_complete" || p.NeoX != nil {
				t.Fatalf("pair: %s", mustJSON(t, p))
			}

			// After a complete discovery, a failure keeps the list, stale.
			f2 := loadFake(t)
			c2 := newTestCollector(f2)
			c2.Refresh(context.Background())
			f2.neoX[end] = tc.answer
			c2.Refresh(context.Background())
			reg = c2.Snapshot().Token.Registries.NeoX
			if reg.Read.Status != "stale" || reg.DiscoveryError != tc.want || len(reg.Tokens) != 2 {
				t.Fatalf("registry: %+v", reg)
			}
			if p := pairBy(t, c2.Snapshot(), n3NDMEME, neoXNDMEME); consistency(p) != "consistent:both_name_each_other" {
				t.Fatalf("both sides still read: %s", consistency(p))
			}
		})
	}
}

// Synthetic: a registry that never ends stops at the bound.
func TestNeoXDiscoveryBound(t *testing.T) {
	f := loadFake(t)
	calls := 0
	f.neoXFallback = func(key string) (neoXAnswer, bool) {
		prefix := neoXKey(neoXBridge, selRegisteredTokens)
		switch {
		case strings.HasPrefix(key, prefix):
			calls++
			i, _ := new(big.Int).SetString(key[len(prefix):], 16)
			return neoXAnswer{out: word(0x1000 + i.Int64())}, true
		case strings.HasPrefix(key, neoXKey(neoXBridge, selTokenBridges)), strings.HasSuffix(key, ":0x95d89b41"), strings.HasSuffix(key, ":0x313ce567"):
			return neoXAnswer{err: errDown}, true
		}
		return neoXAnswer{}, false
	}
	for i := 0; i < 3; i++ { // the captured answers too
		delete(f.neoX, neoXKey(neoXBridge, selRegisteredTokens, big.NewInt(int64(i)).Bytes()))
	}
	c := newTestCollector(f)
	c.Refresh(context.Background())
	reg := c.Snapshot().Token.Registries.NeoX
	if reg.Discovery != "incomplete" || reg.DiscoveryError != "bound_reached" || reg.Read.Status != "unavailable" || calls != RegistryBound+1 {
		t.Fatalf("registry: %+v after %d calls", reg, calls)
	}
}

func TestN3Discovery(t *testing.T) {
	key := n3Key(mainnetN3Bridge, "getRegisteredTokens")
	many := make([]stackitem.Item, RegistryBound+1)
	for i := range many {
		many[i] = stackitem.NewByteArray(common.LeftPadBytes(big.NewInt(int64(i+1)).Bytes(), 20))
	}
	for _, tc := range []struct {
		name   string
		answer n3Answer
		want   string
	}{
		{"rpc error", n3Answer{err: errDown}, "rpc_error"},
		{"fault", n3Answer{res: &result.Invoke{State: "FAULT"}}, "reverted_unexpected"},
		{"not an array", n3Answer{res: &result.Invoke{State: "HALT", Stack: []stackitem.Item{stackitem.Null{}}}}, "decode_error"},
		{"not a hash", n3Answer{res: &result.Invoke{State: "HALT", Stack: []stackitem.Item{stackitem.NewArray([]stackitem.Item{stackitem.NewByteArray([]byte{1})})}}}, "decode_error"},
		{"over the bound", n3Answer{res: &result.Invoke{State: "HALT", Stack: []stackitem.Item{stackitem.NewArray(many)}}}, "bound_reached"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Synthetic: getRegisteredTokens answers as given.
			f := loadFake(t)
			f.n3[key] = tc.answer
			f.n3Fallback = func(string) (n3Answer, bool) { return n3Answer{err: errDown}, true }
			c := newTestCollector(f)
			c.Refresh(context.Background())
			reg := c.Snapshot().Token.Registries.NeoN3
			if reg.Discovery != "incomplete" || reg.DiscoveryError != tc.want || reg.Read.Status != "unavailable" || len(reg.Tokens) != 0 {
				t.Fatalf("registry: %+v", reg)
			}
		})
	}
}

// Synthetic: Neo X names NEO's N3 token as NDMEME's counterpart.
func TestPairMismatch(t *testing.T) {
	f := loadFake(t)
	k := neoXKey(neoXBridge, selTokenBridges, common.HexToAddress(neoXNDMEME).Bytes())
	out := append([]byte{}, f.neoX[k].out...)
	copy(out[5*32+12:6*32], common.HexToAddress(n3NEO).Bytes())
	f.neoX[k] = neoXAnswer{out: out}
	c := newTestCollector(f)
	c.Refresh(context.Background())
	s := c.Snapshot()
	for _, tc := range []struct{ n3, x, want string }{
		{n3NDMEME, neoXNDMEME, "mismatch:neo_x_names_other_n3_token"},
		{n3NEO, neoXNDMEME, "mismatch:neo_n3_names_other_neo_x_token"},
		{n3NEO, neoXNEO, "consistent:both_name_each_other"},
	} {
		if got := consistency(pairBy(t, s, tc.n3, tc.x)); got != tc.want {
			t.Fatalf("%s/%s: %s", tc.n3, tc.x, got)
		}
	}
	if len(s.Token.Pairs) != 3 {
		t.Fatalf("pairs: %d", len(s.Token.Pairs))
	}
}

// Synthetic: a third N3 token names a Neo X token Neo X does not register.
func TestPairOneSided(t *testing.T) {
	const extra, counterpart = "0x0000000000000000000000000000000000000abc", "0x0000000000000000000000000000000000000Def"
	f := loadFake(t)
	reg := f.n3[n3Key(mainnetN3Bridge, "getRegisteredTokens")].res.Stack[0].Value().([]stackitem.Item)
	extraHash := common.HexToAddress(extra).Bytes()
	slicesReverse(extraHash)
	f.n3[n3Key(mainnetN3Bridge, "getRegisteredTokens")] = n3Answer{res: &result.Invoke{State: "HALT",
		Stack: []stackitem.Item{stackitem.NewArray(append(append([]stackitem.Item{}, reg...), stackitem.NewByteArray(extraHash)))}}}
	// The NEO pair's answer, naming another Neo X token.
	neo := f.n3[n3Key(mainnetN3Bridge, "getTokenBridge", n3NEO)].res.Stack[0].Value().([]stackitem.Item)
	cfg := append([]stackitem.Item{}, neo[3].Value().([]stackitem.Item)...)
	cp := common.HexToAddress(counterpart).Bytes()
	slicesReverse(cp)
	cfg[0] = stackitem.NewByteArray(cp)
	f.n3[n3Key(mainnetN3Bridge, "getTokenBridge", extra)] = n3Answer{res: &result.Invoke{State: "HALT",
		Stack: []stackitem.Item{stackitem.NewArray([]stackitem.Item{neo[0], neo[1], neo[2], stackitem.NewArray(cfg)})}}}
	f.n3Fallback = func(key string) (n3Answer, bool) { return n3Answer{err: errDown}, strings.HasPrefix(key, extra) } // its metadata

	c := newTestCollector(f)
	c.Refresh(context.Background())
	p := pairBy(t, c.Snapshot(), extra, counterpart)
	if consistency(p) != "one_sided:not_registered_on_neo_x" || p.NeoX != nil || p.NeoN3 == nil {
		t.Fatalf("pair: %s", mustJSON(t, p))
	}
	// Unknown metadata stays unknown.
	if p.NeoN3.Metadata.Symbol != nil || p.NeoN3.Config.MinDeposit.Decimals != nil || p.NeoN3.Config.MinDeposit.Asset.Symbol != nil ||
		p.NeoN3.Config.DepositFee.Decimals == nil {
		t.Fatalf("metadata: %s", mustJSON(t, p.NeoN3))
	}

	// Synthetic: with the Neo X registry stale, absence is not confirmed.
	f.neoX[neoXKey(neoXBridge, selRegisteredTokens, big.NewInt(1).Bytes())] = neoXAnswer{err: errDown}
	c.Refresh(context.Background())
	if got := consistency(pairBy(t, c.Snapshot(), extra, counterpart)); got != "unknown:neo_x_registry_not_fresh_complete" {
		t.Fatal(got)
	}
}

func slicesReverse(b []byte) {
	for i, j := 0, len(b)-1; i < j; i, j = i+1, j-1 {
		b[i], b[j] = b[j], b[i]
	}
}

// Synthetic: values the contracts never return fail decoding instead of
// being misread.
func TestDecodeErrors(t *testing.T) {
	nativeKey := n3Key(mainnetN3Bridge, "getNativeBridge")
	alter := func(f *fakeChains, edit func(top []stackitem.Item)) {
		top := append([]stackitem.Item{}, f.n3[nativeKey].res.Stack[0].Value().([]stackitem.Item)...)
		edit(top)
		f.n3[nativeKey] = n3Answer{res: &result.Invoke{State: "HALT", Stack: []stackitem.Item{stackitem.NewArray(top)}}}
	}
	for name, edit := range map[string]func([]stackitem.Item){
		"paused 2":       func(top []stackitem.Item) { top[0] = stackitem.Make(2) },
		"negative total": func(top []stackitem.Item) { top[1] = stackitem.Make(-1) },
		"short root": func(top []stackitem.Item) {
			top[2] = stackitem.NewArray([]stackitem.Item{stackitem.Make(1), stackitem.NewByteArray(make([]byte, 31))})
		},
		// Non-integer values where an integer is expected (#63 review: these
		// once dereferenced nil).
		"max withdrawals as bytes": func(top []stackitem.Item) {
			cfg := append([]stackitem.Item{}, top[4].Value().([]stackitem.Item)...)
			cfg[3] = stackitem.NewByteArray([]byte{100})
			top[4] = stackitem.NewArray(cfg)
		},
		"nonce null": func(top []stackitem.Item) {
			top[2] = stackitem.NewArray([]stackitem.Item{stackitem.Null{}, stackitem.Null{}})
		},
		"config null": func(top []stackitem.Item) { top[4] = stackitem.Null{} },
		"extra field": func(top []stackitem.Item) {
			cfg := append(append([]stackitem.Item{}, top[4].Value().([]stackitem.Item)...), stackitem.Make(0))
			top[4] = stackitem.NewArray(cfg)
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := loadFake(t)
			alter(f, edit)
			c := newTestCollector(f)
			c.Refresh(context.Background())
			if s := c.Snapshot().Native.NeoN3; s.Read.Error != "decode_error" || s.Config != nil {
				t.Fatalf("native: %+v", s)
			}
		})
	}
	t.Run("neo x paused 2", func(t *testing.T) {
		f := loadFake(t)
		k := neoXKey(neoXBridge, selNativeBridge)
		out := append([]byte{}, f.neoX[k].out...)
		out[31] = 2
		f.neoX[k] = neoXAnswer{out: out}
		c := newTestCollector(f)
		c.Refresh(context.Background())
		if s := c.Snapshot().Native.NeoX; s.Read.Error != "decode_error" || s.Config != nil {
			t.Fatalf("native: %+v", s)
		}
	})
	t.Run("top level null", func(t *testing.T) {
		f := loadFake(t)
		f.n3[nativeKey] = n3Answer{res: &result.Invoke{State: "HALT", Stack: []stackitem.Item{stackitem.Null{}}}}
		c := newTestCollector(f)
		c.Refresh(context.Background())
		if s := c.Snapshot().Native.NeoN3; s.Read.Error != "decode_error" || s.Config != nil {
			t.Fatalf("native: %+v", s)
		}
	})
	t.Run("fault", func(t *testing.T) {
		f := loadFake(t)
		f.n3[nativeKey] = n3Answer{res: &result.Invoke{State: "FAULT"}}
		c := newTestCollector(f)
		c.Refresh(context.Background())
		if s := c.Snapshot().Native.NeoN3; s.Read.Error != "fault" {
			t.Fatalf("native: %+v", s.Read)
		}
	})
	t.Run("neo x revert", func(t *testing.T) {
		f := loadFake(t)
		f.neoX[neoXKey(neoXBridge, selNativeBridge)] = neoXAnswer{err: &rpcError{Code: 3, Message: "execution reverted", Data: "0x"}}
		c := newTestCollector(f)
		c.Refresh(context.Background())
		if s := c.Snapshot().Native.NeoX; s.Read.Error != "reverted" {
			t.Fatalf("native: %+v", s.Read)
		}
	})
}

// Synthetic: decimals() answers Null; the decimals stay unknown.
func TestMetadataNotAnInteger(t *testing.T) {
	f := loadFake(t)
	f.n3[n3Key("0xd2a4cff31913016155e38e474a2c06d08be276cf", "decimals")] = n3Answer{res: &result.Invoke{State: "HALT", Stack: []stackitem.Item{stackitem.Null{}}}}
	c := newTestCollector(f)
	c.Refresh(context.Background())
	if fee := c.Snapshot().Native.NeoN3.Config.DepositFee; fee.Decimals != nil {
		t.Fatalf("fee: %+v", fee)
	}
}

// Synthetic: N3 hangs until its deadline; Neo X, with its own deadline, is
// still read.
func TestChainDeadlinesIndependent(t *testing.T) {
	f := loadFake(t)
	c := newTestCollector(f)
	c.timeout = 50 * time.Millisecond
	chains := f.chains()
	c.chains.N3Count = func(ctx context.Context) (uint32, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	c.chains.NeoXBlock = func(ctx context.Context) (uint64, error) {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return chains.NeoXBlock(ctx)
	}
	c.Refresh(context.Background())
	s := c.Snapshot()
	if s.Native.NeoN3.Read.Error != "height_unavailable" || s.Native.NeoX.Read.Status != "fresh" {
		t.Fatalf("N3 %+v, Neo X %+v", s.Native.NeoN3.Read, s.Native.NeoX.Read)
	}
}

// Metadata is read until known, once per process.
func TestMetadataReadOnce(t *testing.T) {
	f := loadFake(t)
	gasDecimals := n3Key("0xd2a4cff31913016155e38e474a2c06d08be276cf", "decimals")
	saved := f.n3[gasDecimals]
	// Synthetic: GAS decimals() fails on the first refresh.
	f.n3[gasDecimals] = n3Answer{err: errDown}
	c := newTestCollector(f)
	c.Refresh(context.Background())
	if fee := c.Snapshot().Native.NeoN3.Config.DepositFee; fee.Decimals != nil || *fee.Asset.Symbol != "GAS" {
		t.Fatalf("fee: %+v", fee)
	}
	f.n3[gasDecimals] = saved
	c.Refresh(context.Background())
	if fee := c.Snapshot().Native.NeoN3.Config.DepositFee; fee.Decimals == nil || *fee.Decimals != 8 {
		t.Fatalf("fee: %+v", fee)
	}
	before := f.n3Calls + f.neoXCalls
	c.Refresh(context.Background())
	// N3: native, message (getMessageBridge and 3 pause getters), registry,
	// 2 pairs. Neo X: native, message (2), registry (2 tokens and its end),
	// 2 pairs.
	if got := f.n3Calls + f.neoXCalls - before; got != 8+8 {
		t.Fatalf("calls per refresh with known metadata: %d", got)
	}
}

// Synthetic: successive incomplete Neo X discoveries, the second ending
// before a token the first found. Its side is still read in every refresh,
// so a pair is judged on current values (#64 review).
func TestNeoXSuccessiveIncompleteDiscoveries(t *testing.T) {
	f := loadFake(t)
	f.neoX[neoXKey(neoXBridge, selRegisteredTokens, big.NewInt(2).Bytes())] = neoXAnswer{err: errDown}
	c := newTestCollector(f)
	c.Refresh(context.Background())
	if got := consistency(pairBy(t, c.Snapshot(), n3NDMEME, neoXNDMEME)); got != "consistent:both_name_each_other" {
		t.Fatal(got)
	}

	// The next discovery stops before NDMEME, whose bridge now names NEO.
	f.neoX[neoXKey(neoXBridge, selRegisteredTokens, big.NewInt(1).Bytes())] = neoXAnswer{err: errDown}
	k := neoXKey(neoXBridge, selTokenBridges, common.HexToAddress(neoXNDMEME).Bytes())
	original := f.neoX[k]
	out := append([]byte{}, original.out...)
	copy(out[5*32+12:6*32], common.HexToAddress(n3NEO).Bytes())
	f.neoX[k] = neoXAnswer{out: out}
	c.Refresh(context.Background())
	s := c.Snapshot()
	p := pairBy(t, s, n3NDMEME, neoXNDMEME)
	if consistency(p) != "mismatch:neo_x_names_other_n3_token" || !p.NeoX.Read.LastSuccessAt.Equal(*s.Chains.NeoX.LastAttemptAt) {
		t.Fatalf("old values used: %s", mustJSON(t, p))
	}

	// Its read fails: the side is stale and confirms nothing.
	f.neoX[k] = neoXAnswer{err: errDown}
	c.Refresh(context.Background())
	p = pairBy(t, c.Snapshot(), n3NDMEME, neoXNDMEME)
	if consistency(p) != "unknown:neo_x_read_not_fresh" || p.NeoX.Read.Status != "stale" {
		t.Fatalf("pair: %s", mustJSON(t, p))
	}
}

// Synthetic: the same on N3, where getRegisteredTokens decodes only partly.
func TestN3SuccessiveIncompleteDiscoveries(t *testing.T) {
	f := loadFake(t)
	key := n3Key(mainnetN3Bridge, "getRegisteredTokens")
	items := f.n3[key].res.Stack[0].Value().([]stackitem.Item) // NDMEME, NEO
	bad := stackitem.NewByteArray([]byte{1})
	registry := func(items ...stackitem.Item) n3Answer {
		return n3Answer{res: &result.Invoke{State: "HALT", Stack: []stackitem.Item{stackitem.NewArray(items)}}}
	}
	f.n3[key] = registry(items[0], items[1], bad)
	c := newTestCollector(f)
	c.Refresh(context.Background())
	if got := consistency(pairBy(t, c.Snapshot(), n3NEO, neoXNEO)); got != "consistent:both_name_each_other" {
		t.Fatal(got)
	}

	// The next discovery stops before NEO, whose bridge now names NDMEME.
	f.n3[key] = registry(items[0], bad)
	tk := n3Key(mainnetN3Bridge, "getTokenBridge", n3NEO)
	neo := f.n3[tk].res.Stack[0].Value().([]stackitem.Item)
	cfg := append([]stackitem.Item{}, neo[3].Value().([]stackitem.Item)...)
	cp := common.HexToAddress(neoXNDMEME).Bytes()
	slicesReverse(cp)
	cfg[0] = stackitem.NewByteArray(cp)
	f.n3[tk] = n3Answer{res: &result.Invoke{State: "HALT", Stack: []stackitem.Item{stackitem.NewArray([]stackitem.Item{neo[0], neo[1], neo[2], stackitem.NewArray(cfg)})}}}
	c.Refresh(context.Background())
	s := c.Snapshot()
	if reg := s.Token.Registries.NeoN3; reg.Discovery != "incomplete" || reg.DiscoveryError != "decode_error" {
		t.Fatalf("registry: %+v", reg)
	}
	if got := consistency(pairBy(t, s, n3NEO, neoXNEO)); got != "mismatch:neo_n3_names_other_neo_x_token" {
		t.Fatalf("old values used: %s", got)
	}
	if got := consistency(pairBy(t, s, n3NEO, neoXNDMEME)); got != "mismatch:neo_x_names_other_n3_token" {
		t.Fatal(got)
	}
}

// A side marked fresh but not read at its chain's latest attempt never
// confirms a pair, whatever its status says.
func TestAssessRequiresLatestAttempt(t *testing.T) {
	f := loadFake(t)
	c := newTestCollector(f)
	c.Refresh(context.Background())
	s := c.Snapshot()
	p := pairBy(t, s, n3NEO, neoXNEO)
	later := s.Chains.NeoX.LastAttemptAt.Add(time.Minute)
	chains := s.Chains
	chains.NeoX.LastAttemptAt = &later
	if got, reason := assess(*p.NeoN3Token, strings.ToLower(*p.NeoXToken), p.NeoN3, p.NeoX, &s.Token.Registries, &chains); got+":"+reason != "unknown:neo_x_read_not_fresh" {
		t.Fatalf("%s:%s", got, reason)
	}
	if got, _ := assess(*p.NeoN3Token, strings.ToLower(*p.NeoXToken), p.NeoN3, p.NeoX, &s.Token.Registries, &s.Chains); got != "consistent" {
		t.Fatal(got)
	}
}

// The N3 message pause flags are read with getMessageBridge as one section:
// independent values, and a flag that cannot be read never reads as false.
func TestN3MessagePauseFlags(t *testing.T) {
	halt := func(it stackitem.Item) n3Answer {
		return n3Answer{res: &result.Invoke{State: "HALT", Stack: []stackitem.Item{it}}}
	}
	t.Run("independent", func(t *testing.T) {
		// Synthetic: sending paused only, and executing paused as the
		// contracts' Integer 1 form; the bridge-wide flag stays false.
		f := loadFake(t)
		f.n3[n3Key(mainnetN3Message, "sendingIsPaused")] = halt(stackitem.NewBool(true))
		f.n3[n3Key(mainnetN3Message, "executingIsPaused")] = halt(stackitem.Make(1))
		c := newTestCollector(f)
		c.Refresh(context.Background())
		s := c.Snapshot().Message.NeoN3
		if st := s.ContractState; s.Read.Status != "fresh" || st.Paused || !st.SendingPaused || !st.ExecutingPaused {
			t.Fatalf("message: %s", mustJSON(t, s))
		}
	})
	for _, method := range []string{"isPaused", "sendingIsPaused", "executingIsPaused"} {
		for _, tc := range []struct {
			name   string
			answer n3Answer
			want   string
		}{
			{"rpc error", n3Answer{err: errDown}, "rpc_error"},
			{"fault", n3Answer{res: &result.Invoke{State: "FAULT"}}, "fault"},
			{"integer 2", halt(stackitem.Make(2)), "decode_error"},
			{"bytes", halt(stackitem.NewByteArray([]byte{0})), "decode_error"},
			{"null", halt(stackitem.Null{}), "decode_error"},
		} {
			t.Run(method+" "+tc.name, func(t *testing.T) {
				// Synthetic: one pause getter fails as given.
				f := loadFake(t)
				good := f.n3[n3Key(mainnetN3Message, method)]
				f.n3[n3Key(mainnetN3Message, method)] = tc.answer
				c := newTestCollector(f)
				c.Refresh(context.Background())
				s := c.Snapshot().Message.NeoN3
				if s.Read.Status != "unavailable" || s.Read.Error != tc.want || s.ContractState != nil || s.Config != nil {
					t.Fatalf("first refresh: %s", mustJSON(t, s))
				}
				// After a good read, a failure keeps the last good flags, stale.
				f.n3[n3Key(mainnetN3Message, method)] = good
				f.n3[n3Key(mainnetN3Message, "sendingIsPaused")] = halt(stackitem.NewBool(true))
				c.Refresh(context.Background())
				f.n3[n3Key(mainnetN3Message, method)] = tc.answer
				c.Refresh(context.Background())
				s = c.Snapshot().Message.NeoN3
				if s.Read.Status != "stale" || s.Read.Error != tc.want || s.ContractState == nil || !s.ContractState.SendingPaused ||
					!s.Read.LastAttemptAt.After(*s.Read.LastSuccessAt) {
					t.Fatalf("after a good read: %s", mustJSON(t, s))
				}
			})
		}
	}
}

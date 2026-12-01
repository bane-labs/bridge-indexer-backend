package monitor

import (
	"context"
	"slices"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	"github.com/bane-labs/bridge-indexer-backend/pkg/n3"
)

// PauseReader reads one chain's bridge pause flags with read-only contract
// calls on a scheduled check. tokens are that chain's token contracts of the
// stored token instances. The result holds the flags that could be read; an
// absent flag is unavailable, never unpaused.
type PauseReader func(ctx context.Context, tokens []string) map[string]bool

// Pause flags, per chain (bane-labs bridge contracts).
const (
	flagBridge      = "bridge"      // N3 NeoXBridge isPaused, Neo X Bridge bridgePaused
	flagDeposits    = "deposits"    // N3 NeoXBridge depositsArePaused
	flagWithdrawals = "withdrawals" // Neo X Bridge withdrawalsPaused
	flagNative      = "native"      // native bridge paused on either chain
	flagMessage     = "message"     // N3 MessageBridge isPaused, Neo X messageBridgePaused
	flagSending     = "sending"     // N3 sendingIsPaused, Neo X sendingPaused
)

func tokenFlag(token string) string { return "token:" + normalizeToken(token) }

func normalizeToken(t string) string {
	return strings.ToLower(strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(t), "0x"), "0X"))
}

type pauseRef struct{ chain, flag string }

// directionPauseFlags lists the flags that block a direction's request on
// its source chain or its arrival on its destination chain. Message
// execution pauses block neither and are not listed. Without both tokens a
// token direction lists only its bridge-level flags.
func directionPauseFlags(bt types.BridgeType, dir types.Direction, srcToken, dstToken *string) []pauseRef {
	n3, x := func(f string) pauseRef { return pauseRef{"neo_n3", f} }, func(f string) pauseRef { return pauseRef{"neo_x", f} }
	deposit := dir == types.DirectionDeposit
	switch bt {
	case types.BridgeTypeNative:
		if deposit { // N3 depositNative; Neo X depositNative relay
			return []pauseRef{n3(flagBridge), n3(flagDeposits), n3(flagNative), x(flagBridge), x(flagNative)}
		}
		// Neo X withdrawNative; N3 withdrawNative relay
		return []pauseRef{x(flagBridge), x(flagWithdrawals), x(flagNative), n3(flagBridge), n3(flagNative)}
	case types.BridgeTypeToken:
		var refs []pauseRef
		if deposit {
			refs = []pauseRef{n3(flagBridge), n3(flagDeposits), x(flagBridge)}
		} else {
			refs = []pauseRef{x(flagBridge), x(flagWithdrawals), n3(flagBridge)}
		}
		if srcToken != nil && dstToken != nil {
			src, dst := chainsOf(dir)
			refs = append(refs, pauseRef{src, tokenFlag(*srcToken)}, pauseRef{dst, tokenFlag(*dstToken)})
		}
		return refs
	default: // message: sending on the source, storeMessages on the destination
		src, dst := chainsOf(dir)
		return []pauseRef{{src, flagMessage}, {src, flagSending}, {dst, flagMessage}}
	}
}

// resolvePause is paused when any listed flag is set, unpaused when every
// one was read unset, and nil otherwise. by and unavailable name flags as
// chain:flag.
func resolvePause(refs []pauseRef, flags map[string]map[string]bool) (paused *bool, by, unavailable []string) {
	for _, r := range refs {
		v, ok := flags[r.chain][r.flag]
		switch {
		case !ok:
			unavailable = append(unavailable, r.chain+":"+r.flag)
		case v:
			by = append(by, r.chain+":"+r.flag)
		}
	}
	switch {
	case len(by) > 0:
		p := true
		return &p, by, unavailable
	case len(unavailable) == 0:
		p := false
		return &p, nil, nil
	}
	return nil, nil, unavailable
}

// NeoXPauseReader reads the Neo X Bridge and MessageBridge flags. A token
// is looked up as given and byte-reversed, and is read only once
// isRegisteredToken confirms it: an unregistered token reads as unpaused.
func NeoXPauseReader(call func(ctx context.Context, to common.Address, data []byte) ([]byte, error), bridge, message common.Address) PauseReader {
	sel := func(sig string) []byte { return crypto.Keccak256([]byte(sig))[:4] }
	word := func(ctx context.Context, to common.Address, data []byte) (bool, bool) {
		out, err := call(ctx, to, data)
		if err != nil || len(out) < 32 { // the flag is the first return word, alone or of a static tuple
			return false, false
		}
		return out[31] == 1, out[31] <= 1 && !slices.ContainsFunc(out[:31], func(b byte) bool { return b != 0 })
	}
	return func(ctx context.Context, tokens []string) map[string]bool {
		out := map[string]bool{}
		for flag, c := range map[string]struct {
			to  common.Address
			sig string
		}{flagBridge: {bridge, "bridgePaused()"}, flagWithdrawals: {bridge, "withdrawalsPaused()"}, flagNative: {bridge, "nativeBridge()"},
			flagMessage: {message, "messageBridgePaused()"}, flagSending: {message, "sendingPaused()"}} {
			if v, ok := word(ctx, c.to, sel(c.sig)); ok {
				out[flag] = v
			}
		}
		for _, t := range tokens {
			addr := common.HexToAddress(normalizeToken(t))
			for _, a := range []common.Address{addr, common.Address(reversed(addr))} {
				arg := common.LeftPadBytes(a.Bytes(), 32)
				if reg, ok := word(ctx, bridge, append(sel("isRegisteredToken(address)"), arg...)); !ok || !reg {
					continue
				}
				if v, ok := word(ctx, bridge, append(sel("tokenBridges(address)"), arg...)); ok {
					out[tokenFlag(t)] = v
				}
				break
			}
		}
		return out
	}
}

// N3PauseReader reads the N3 NeoXBridge and MessageBridge flags. Booleans
// are decoded as the deployed contracts return them (see n3.Bool: struct
// fields are Integer 0 or 1); anything else, a FAULT or an RPC error leaves
// the flag unavailable, never unpaused. A token is looked up as given (LE,
// the usual script hash notation) and as BE; an unregistered token returns
// no bridge and stays unavailable.
func N3PauseReader(invoke func(ctx context.Context, contract util.Uint160, method string, params []smartcontract.Parameter) (*result.Invoke, error), bridge, message util.Uint160) PauseReader {
	// read decodes a plain boolean getter (fields 0) or the paused field,
	// the first of a contract struct with exactly that many fields:
	// getNativeBridge (paused, totalDeposited, depositState, withdrawalState,
	// config) and getTokenBridge (paused, depositState, withdrawalState, config).
	read := func(ctx context.Context, fields int, contract util.Uint160, method string, params ...smartcontract.Parameter) (bool, bool) {
		res, err := invoke(ctx, contract, method, params)
		if err != nil || res == nil || res.State != vmstate.Halt.String() || len(res.Stack) != 1 {
			return false, false
		}
		item := res.Stack[0]
		if fields > 0 {
			f, ok := n3.Fields(item, fields)
			if !ok {
				return false, false
			}
			item = f[0]
		}
		return n3.Bool(item)
	}
	return func(ctx context.Context, tokens []string) map[string]bool {
		out := map[string]bool{}
		for flag, c := range map[string]struct {
			fields   int
			contract util.Uint160
			method   string
		}{flagBridge: {0, bridge, "isPaused"}, flagDeposits: {0, bridge, "depositsArePaused"}, flagNative: {5, bridge, "getNativeBridge"},
			flagMessage: {0, message, "isPaused"}, flagSending: {0, message, "sendingIsPaused"}} {
			if v, ok := read(ctx, c.fields, c.contract, c.method); ok {
				out[flag] = v
			}
		}
		for _, t := range tokens {
			for _, decode := range []func(string) (util.Uint160, error){util.Uint160DecodeStringLE, util.Uint160DecodeStringBE} {
				h, err := decode(normalizeToken(t))
				if err != nil {
					continue
				}
				if v, ok := read(ctx, 4, bridge, "getTokenBridge", smartcontract.Parameter{Type: smartcontract.Hash160Type, Value: h}); ok {
					out[tokenFlag(t)] = v
					break
				}
			}
		}
		return out
	}
}

func reversed(a common.Address) [20]byte {
	var r [20]byte
	for i := range a {
		r[19-i] = a[i]
	}
	return r
}

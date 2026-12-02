package bridgeconfig

import (
	"context"
	"encoding/hex"
	"errors"
	"math/big"
	"unicode/utf8"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	"github.com/bane-labs/bridge-indexer-backend/pkg/n3"
)

// Read failure codes (types.ConfigRead.Error); never RPC text.
const (
	errRPC        = "rpc_error"
	errReverted   = "reverted"
	errFault      = "fault"
	errDecode     = "decode_error"
	errHeight     = "height_unavailable"
	errDiscovery  = "discovery_incomplete"
	errUnexpected = "reverted_unexpected" // discovery only
	errBound      = "bound_reached"       // discovery only
)

// n3Invoke runs one read-only invocation and returns its single result item.
func (c *Collector) n3Invoke(ctx context.Context, contract util.Uint160, method string, params ...smartcontract.Parameter) (stackitem.Item, string) {
	res, err := c.chains.N3Invoke(ctx, contract, method, params)
	switch {
	case err != nil || res == nil:
		return nil, errRPC
	case res.State != vmstate.Halt.String():
		return nil, errFault
	case len(res.Stack) != 1:
		return nil, errDecode
	}
	return res.Stack[0], ""
}

func n3Int(it stackitem.Item) (*big.Int, bool) {
	if it == nil || it.Type() != stackitem.IntegerT {
		return nil, false
	}
	v, err := it.TryInteger()
	return v, err == nil && v.Sign() >= 0
}

func n3Uint(it stackitem.Item) (uint64, bool) {
	v, ok := n3Int(it)
	if !ok || !v.IsUint64() {
		return 0, false
	}
	return v.Uint64(), true
}

func n3Bytes(it stackitem.Item, n int) ([]byte, bool) {
	if it == nil || it.Type() != stackitem.ByteArrayT {
		return nil, false
	}
	b, err := it.TryBytes()
	return b, err == nil && len(b) == n
}

// n3Hash decodes a Hash160 as stored (little-endian) into its display form.
func n3Hash(it stackitem.Item) (string, bool) {
	b, ok := n3Bytes(it, 20)
	if !ok {
		return "", false
	}
	return n3Display(util.Uint160(b)), true
}

func n3Display(h util.Uint160) string { return "0x" + h.StringLE() }

// n3State decodes a [nonce, root] state.
func n3State(it stackitem.Item) (types.ContractChainState, bool) {
	if it == nil {
		return types.ContractChainState{}, false
	}
	f, ok := n3.Fields(it, 2)
	if !ok {
		return types.ContractChainState{}, false
	}
	nonce, ok1 := n3Uint(f[0])
	root, ok2 := n3Bytes(f[1], 32)
	return types.ContractChainState{Nonce: nonce, Root: "0x" + hex.EncodeToString(root)}, ok1 && ok2
}

// decoder collects the first decoding failure of a section.
type decoder struct{ ok bool }

func (d *decoder) check(ok bool) { d.ok = d.ok && ok }

func (d *decoder) int(it stackitem.Item) *big.Int {
	v, ok := n3Int(it)
	d.check(ok)
	return v
}

func (d *decoder) uint(it stackitem.Item) uint64 {
	v, ok := n3Uint(it)
	d.check(ok)
	return v
}

func (d *decoder) bool(it stackitem.Item) bool {
	if it == nil {
		d.check(false)
		return false
	}
	v, ok := n3.Bool(it)
	d.check(ok)
	return v
}

func (d *decoder) state(it stackitem.Item) types.ContractChainState {
	v, ok := n3State(it)
	d.check(ok)
	return v
}

func (d *decoder) hash(it stackitem.Item) string {
	v, ok := n3Hash(it)
	d.check(ok)
	return v
}

// fields returns a struct's n fields; on failure n nil items, which every
// decoder rejects, so a malformed result is never partly read.
func (d *decoder) fields(it stackitem.Item, n int) []stackitem.Item {
	if it == nil {
		d.check(false)
		return make([]stackitem.Item, n)
	}
	f, ok := n3.Fields(it, n)
	d.check(ok)
	if !ok {
		return make([]stackitem.Item, n)
	}
	return f
}

// --- Neo X ---

func selector(sig string) []byte { return crypto.Keccak256([]byte(sig))[:4] }

var (
	selNativeBridge      = selector("nativeBridge()")
	selRegisteredTokens  = selector("registeredTokens(uint256)")
	selTokenBridges      = selector("tokenBridges(address)")
	selMessageState      = selector("messageBridgeState()")
	selExecutionManager  = selector("executionManager()")
	selSymbol            = selector("symbol()")
	selDecimals          = selector("decimals()")
	errRevertEmpty       = errors.New("reverted without data")
	errRevertUnexplained = errors.New("reverted")
)

// neoXError classifies a failed eth_call: a revert (JSON-RPC code 3),
// errRevertEmpty when it carries no revert data, or an RPC failure.
func neoXError(err error) error {
	var re rpc.Error
	if !errors.As(err, &re) || re.ErrorCode() != 3 {
		return err
	}
	var de rpc.DataError
	if errors.As(err, &de) {
		switch d := de.ErrorData().(type) {
		case nil:
			return errRevertEmpty
		case string:
			if d == "" || d == "0x" {
				return errRevertEmpty
			}
		}
	}
	return errRevertUnexplained
}

func neoXCode(err error) string {
	switch neoXError(err) {
	case errRevertEmpty, errRevertUnexplained:
		return errReverted
	}
	return errRPC
}

// words splits a static ABI result of exactly n words.
func words(out []byte, n int) ([][]byte, bool) {
	if len(out) != 32*n {
		return nil, false
	}
	w := make([][]byte, n)
	for i := range w {
		w[i] = out[32*i : 32*i+32]
	}
	return w, true
}

func zeroes(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

func (d *decoder) wBool(w []byte) bool {
	d.check(zeroes(w[:31]) && w[31] <= 1)
	return w[31] == 1
}

func (d *decoder) wUint(w []byte) uint64 {
	v := new(big.Int).SetBytes(w)
	d.check(v.IsUint64())
	return v.Uint64()
}

func wInt(w []byte) *big.Int { return new(big.Int).SetBytes(w) }

func (d *decoder) wAddr(w []byte) common.Address {
	d.check(zeroes(w[:12]))
	return common.BytesToAddress(w[12:])
}

func wRoot(w []byte) string { return "0x" + hex.EncodeToString(w) }

// wString decodes an ABI-encoded string return value.
func wString(out []byte) (string, bool) {
	if len(out) < 64 || new(big.Int).SetBytes(out[:32]).Cmp(big.NewInt(32)) != 0 {
		return "", false
	}
	n := new(big.Int).SetBytes(out[32:64])
	if !n.IsUint64() || n.Uint64() > uint64(len(out)-64) {
		return "", false
	}
	s := out[64 : 64+n.Uint64()]
	return string(s), utf8.Valid(s)
}

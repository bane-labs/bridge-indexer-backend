package bridgeconfig

// Real responses: docs/fixtures/bridge-config-mainnet-capture.json holds read-only
// JSON-RPC exchanges with the deployed contracts on both mainnets (see its
// _source). fakeChains replays them; overrides replace single answers and
// are synthetic, as each test says.

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"math/big"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
)

const (
	mainnetN3Bridge  = "0xbb19cfc864b73159277e1fd39694b3fd5fc613d2"
	mainnetN3Message = "0xde9cc59df7484ae2f2d2c1ce7a66dccbd5c8bd11"
	n3NEO            = "0xef4073a0f2b305a38ec4050e4d3d28bc40ea63f5"
	n3NDMEME         = "0x57d1761945697a2257be76b756dcc9c19b512ff1"
	neoXNEO          = "0xc28736dc83f4fd43d6fb832fd93c3ee7bb26828f"
	neoXNDMEME       = "0xe816dee05cf6d0f2a57eb4c489241d8326b5d106"
)

type capture struct {
	N3 struct {
		BlockcountBefore uint32 `json:"blockcount_before"`
		Invocations      []struct {
			Contract string `json:"contract"`
			Method   string `json:"method"`
			Params   []struct {
				Value string `json:"value"`
			} `json:"params"`
			Result struct {
				State string            `json:"state"`
				Stack []json.RawMessage `json:"stack"`
			} `json:"result"`
		} `json:"invocations"`
	} `json:"neo_n3"`
	NeoX struct {
		Block string `json:"block"`
		Calls []struct {
			To     string    `json:"to"`
			Data   string    `json:"data"`
			Result *string   `json:"result"`
			Error  *rpcError `json:"error"`
		} `json:"calls"`
	} `json:"neo_x"`
}

// rpcError is a JSON-RPC error as go-ethereum returns it (rpc.Error and
// rpc.DataError).
type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data"`
}

func (e *rpcError) Error() string          { return e.Message }
func (e *rpcError) ErrorCode() int         { return e.Code }
func (e *rpcError) ErrorData() interface{} { return e.Data }

type n3Answer struct {
	res *result.Invoke
	err error
}

type neoXAnswer struct {
	out []byte
	err error
}

// fakeChains answers from the capture. Keys: N3 "contract.method" or
// "contract.method(param)"; Neo X "to:data" (lower case hex).
type fakeChains struct {
	t         *testing.T
	n3        map[string]n3Answer
	neoX      map[string]neoXAnswer
	count     uint32
	countErr  error
	block     uint64
	blockErr  error
	n3Calls   int
	neoXCalls int
	// Synthetic answers for requests the capture lacks; nil fails the test.
	n3Fallback   func(key string) (n3Answer, bool)
	neoXFallback func(key string) (neoXAnswer, bool)
}

func loadFake(t *testing.T) *fakeChains {
	t.Helper()
	raw, err := os.ReadFile("../../docs/fixtures/bridge-config-mainnet-capture.json")
	if err != nil {
		t.Fatal(err)
	}
	var c capture
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	f := &fakeChains{t: t, n3: map[string]n3Answer{}, neoX: map[string]neoXAnswer{}, count: c.N3.BlockcountBefore}
	for _, inv := range c.N3.Invocations {
		key := inv.Contract + "." + inv.Method
		if len(inv.Params) == 1 {
			key += "(" + inv.Params[0].Value + ")"
		}
		res := &result.Invoke{State: inv.Result.State}
		for _, s := range inv.Result.Stack {
			it, err := stackitem.FromJSONWithTypes(s)
			if err != nil {
				t.Fatal(err)
			}
			res.Stack = append(res.Stack, it)
		}
		f.n3[key] = n3Answer{res: res}
	}
	b, _ := new(big.Int).SetString(strings.TrimPrefix(c.NeoX.Block, "0x"), 16)
	f.block = b.Uint64()
	for _, call := range c.NeoX.Calls {
		a := neoXAnswer{}
		if call.Error != nil {
			a.err = call.Error
		} else {
			a.out = hexBytes(t, *call.Result)
		}
		f.neoX[strings.ToLower(call.To)+":"+strings.ToLower(call.Data)] = a
	}
	return f
}

func hexBytes(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.TrimPrefix(s, "0x"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (f *fakeChains) chains() Chains {
	h := func(s string) util.Uint160 {
		u, err := util.Uint160DecodeStringLE(strings.TrimPrefix(s, "0x"))
		if err != nil {
			f.t.Fatal(err)
		}
		return u
	}
	return Chains{
		N3Invoke: func(_ context.Context, contract util.Uint160, method string, params []smartcontract.Parameter) (*result.Invoke, error) {
			f.n3Calls++
			key := n3Display(contract) + "." + method
			if len(params) == 1 {
				key += "(" + n3Display(params[0].Value.(util.Uint160)) + ")"
			}
			a, ok := f.n3[key]
			if !ok && f.n3Fallback != nil {
				a, ok = f.n3Fallback(key)
			}
			if !ok {
				f.t.Fatalf("unexpected N3 invocation %s", key)
			}
			return a.res, a.err
		},
		N3Count: func(context.Context) (uint32, error) { return f.count, f.countErr },
		NeoXCall: func(_ context.Context, to common.Address, data []byte, block *big.Int) ([]byte, error) {
			f.neoXCalls++
			if block == nil || block.Uint64() != f.block {
				f.t.Fatalf("Neo X call at block %v, want %d", block, f.block)
			}
			key := strings.ToLower(to.Hex()) + ":0x" + hex.EncodeToString(data)
			a, ok := f.neoX[key]
			if !ok && f.neoXFallback != nil {
				a, ok = f.neoXFallback(key)
			}
			if !ok {
				f.t.Fatalf("unexpected Neo X call %s", key)
			}
			return a.out, a.err
		},
		NeoXBlock:   func(context.Context) (uint64, error) { return f.block, f.blockErr },
		N3Bridge:    h(mainnetN3Bridge),
		N3Message:   h(mainnetN3Message),
		NeoXBridge:  common.HexToAddress("0x1212000000000000000000000000000000000004"),
		NeoXMessage: common.HexToAddress("0x1212000000000000000000000000000000000009"),
	}
}

// newTestCollector uses a clock that advances one minute per reading.
func newTestCollector(f *fakeChains) *Collector {
	c := New(f.chains(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	clock := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	c.now = func() time.Time { clock = clock.Add(time.Minute); return clock }
	return c
}

// n3Key and neoXKey build fake keys.
func n3Key(contract, method string, param ...string) string {
	k := contract + "." + method
	if len(param) == 1 {
		k += "(" + param[0] + ")"
	}
	return k
}

func neoXKey(to string, data []byte, arg ...[]byte) string {
	for _, a := range arg {
		data = append(append([]byte{}, data...), common.LeftPadBytes(a, 32)...)
	}
	return strings.ToLower(to) + ":0x" + hex.EncodeToString(data)
}

func word(v int64) []byte { return common.LeftPadBytes(big.NewInt(v).Bytes(), 32) }

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.MarshalIndent(v, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

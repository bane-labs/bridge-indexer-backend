package monitor

// Real responses: testdata/n3_mainnet_pause_getters.json holds read-only
// invokefunction results of the deployed N3 bridge contracts from a neo-go
// and a C# mainnet node (see its _source).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

const (
	mainnetN3Bridge  = "bb19cfc864b73159277e1fd39694b3fd5fc613d2"
	mainnetN3Message = "de9cc59df7484ae2f2d2c1ce7a66dccbd5c8bd11"
)

type mainnetCapture struct {
	Nodes map[string]struct {
		Contracts map[string]struct {
			Name        string `json:"name"`
			NefChecksum uint32 `json:"nef_checksum"`
		} `json:"contracts"`
		Invocations map[string]json.RawMessage `json:"invocations"`
	} `json:"nodes"`
}

func loadMainnetCapture(t *testing.T) mainnetCapture {
	t.Helper()
	raw, err := os.ReadFile("testdata/n3_mainnet_pause_getters.json")
	if err != nil {
		t.Fatal(err)
	}
	var c mainnetCapture
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	if len(c.Nodes) != 2 {
		t.Fatalf("nodes: %d", len(c.Nodes))
	}
	return c
}

// mainnetInvoker answers calls from one node's captured results; override
// replaces a result by its key (e.g. "bridge.getNativeBridge").
type mainnetInvoker struct {
	results  map[string]json.RawMessage
	override map[string]*result.Invoke
	fail     map[string]error
}

func (m mainnetInvoker) key(contract util.Uint160, method string, params []smartcontract.Parameter) string {
	name := map[string]string{mainnetN3Bridge: "bridge", mainnetN3Message: "message"}[contract.StringLE()]
	if method == "getTokenBridge" {
		return fmt.Sprintf("%s.getTokenBridge(0x%s)", name, params[0].Value.(util.Uint160).StringLE())
	}
	return name + "." + method
}

func (m mainnetInvoker) invoke(_ context.Context, contract util.Uint160, method string, params []smartcontract.Parameter) (*result.Invoke, error) {
	k := m.key(contract, method, params)
	if err := m.fail[k]; err != nil {
		return nil, err
	}
	if r, ok := m.override[k]; ok {
		return r, nil
	}
	raw, ok := m.results[k]
	if !ok {
		return nil, errors.New("not captured: " + k)
	}
	var r result.Invoke
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func (m mainnetInvoker) item(t *testing.T, k string) stackitem.Item {
	t.Helper()
	var r result.Invoke
	if err := json.Unmarshal(m.results[k], &r); err != nil || len(r.Stack) != 1 {
		t.Fatalf("%s: %v", k, err)
	}
	return r.Stack[0]
}

// The registered tokens as stored token keys (LE script hash).
func (m mainnetInvoker) tokens() []string {
	var out []string
	for k := range m.results {
		if t, ok := strings.CutPrefix(k, "bridge.getTokenBridge(0x"); ok {
			out = append(out, strings.TrimSuffix(t, ")"))
		}
	}
	slices.Sort(out)
	return out
}

func bp(b bool) *bool { return &b }

func n3Hashes(t *testing.T) (util.Uint160, util.Uint160) {
	t.Helper()
	b, err := util.Uint160DecodeStringLE(mainnetN3Bridge)
	if err != nil {
		t.Fatal(err)
	}
	m, err := util.Uint160DecodeStringLE(mainnetN3Message)
	if err != nil {
		t.Fatal(err)
	}
	return b, m
}

// Both node implementations return the deployed contracts' structs as an
// Array whose paused field is Integer 0; every flag reads as unpaused.
func TestN3PauseReaderMainnetResponses(t *testing.T) {
	bridge, message := n3Hashes(t)
	for name, node := range loadMainnetCapture(t).Nodes {
		if node.Contracts["0x"+mainnetN3Bridge].NefChecksum != 3600761223 || node.Contracts["0x"+mainnetN3Message].NefChecksum != 4203820092 {
			t.Fatalf("%s: captured contracts are not releases 3.0.0 / 1.0.0: %+v", name, node.Contracts)
		}
		m := mainnetInvoker{results: node.Invocations}
		native := m.item(t, "bridge.getNativeBridge")
		if native.Type() != stackitem.ArrayT || native.Value().([]stackitem.Item)[0].Type() != stackitem.IntegerT {
			t.Fatalf("%s: getNativeBridge shape changed: %s", name, native.Type())
		}
		tokens := m.tokens()
		if len(tokens) == 0 {
			t.Fatalf("%s: no token responses", name)
		}
		want := map[string]bool{flagBridge: false, flagDeposits: false, flagNative: false, flagMessage: false, flagSending: false}
		for _, tok := range tokens {
			want[tokenFlag(tok)] = false
		}
		if got := N3PauseReader(m.invoke, bridge, message)(context.Background(), tokens); !maps.Equal(got, want) {
			t.Fatalf("%s: got %v, want %v", name, got, want)
		}
	}
}

// Paused and unpaused encodings are decoded; malformed results, missing or
// extra fields, FAULT, nulls and RPC failures stay unavailable.
func TestN3PauseReaderEncodings(t *testing.T) {
	bridge, message := n3Hashes(t)
	node := loadMainnetCapture(t).Nodes["neogo"]
	base := mainnetInvoker{results: node.Invocations}
	native := base.item(t, "bridge.getNativeBridge").Value().([]stackitem.Item)
	withFirst := func(first stackitem.Item, n int) stackitem.Item {
		f := slices.Clone(native)
		f[0] = first
		if n < len(f) {
			f = f[:n]
		}
		for len(f) < n {
			f = append(f, stackitem.Make(0))
		}
		return stackitem.NewArray(f)
	}
	halt := func(items ...stackitem.Item) *result.Invoke {
		return &result.Invoke{State: vmstate.Halt.String(), Stack: items}
	}
	for name, tc := range map[string]struct {
		key  string
		res  *result.Invoke
		err  error
		flag string
		want *bool // nil: unavailable
	}{
		"struct paused Integer 1":        {key: "bridge.getNativeBridge", res: halt(withFirst(stackitem.Make(1), 5)), flag: flagNative, want: bp(true)},
		"struct paused Boolean true":     {key: "bridge.getNativeBridge", res: halt(stackitem.NewStruct(slices.Clone(withFirst(stackitem.NewBool(true), 5).Value().([]stackitem.Item)))), flag: flagNative, want: bp(true)},
		"struct paused Boolean false":    {key: "bridge.getNativeBridge", res: halt(withFirst(stackitem.NewBool(false), 5)), flag: flagNative, want: bp(false)},
		"struct paused Integer 2":        {key: "bridge.getNativeBridge", res: halt(withFirst(stackitem.Make(2), 5)), flag: flagNative},
		"struct paused ByteString":       {key: "bridge.getNativeBridge", res: halt(withFirst(stackitem.NewByteArray([]byte{1}), 5)), flag: flagNative},
		"struct paused Null":             {key: "bridge.getNativeBridge", res: halt(withFirst(stackitem.Null{}, 5)), flag: flagNative},
		"struct missing a field":         {key: "bridge.getNativeBridge", res: halt(withFirst(stackitem.Make(0), 4)), flag: flagNative},
		"struct with an extra field":     {key: "bridge.getNativeBridge", res: halt(withFirst(stackitem.Make(0), 6)), flag: flagNative},
		"empty struct":                   {key: "bridge.getNativeBridge", res: halt(stackitem.NewArray(nil)), flag: flagNative},
		"Null result":                    {key: "bridge.getNativeBridge", res: halt(stackitem.Null{}), flag: flagNative},
		"bare Integer instead of struct": {key: "bridge.getNativeBridge", res: halt(stackitem.Make(0)), flag: flagNative},
		"FAULT":                          {key: "bridge.getNativeBridge", res: &result.Invoke{State: vmstate.Fault.String(), FaultException: "boom"}, flag: flagNative},
		"empty stack":                    {key: "bridge.getNativeBridge", res: halt(), flag: flagNative},
		"two results":                    {key: "bridge.getNativeBridge", res: halt(withFirst(stackitem.Make(0), 5), stackitem.Make(0)), flag: flagNative},
		"RPC failure":                    {key: "bridge.getNativeBridge", err: errors.New("connection reset"), flag: flagNative},
		"getter Integer 1":               {key: "bridge.isPaused", res: halt(stackitem.Make(1)), flag: flagBridge, want: bp(true)},
		"getter Boolean true":            {key: "bridge.isPaused", res: halt(stackitem.NewBool(true)), flag: flagBridge, want: bp(true)},
		"getter Integer 0":               {key: "message.isPaused", res: halt(stackitem.Make(0)), flag: flagMessage, want: bp(false)},
		"getter ByteString":              {key: "message.sendingIsPaused", res: halt(stackitem.NewByteArray([]byte{1})), flag: flagSending},
		"getter struct":                  {key: "bridge.depositsArePaused", res: halt(withFirst(stackitem.Make(1), 5)), flag: flagDeposits},
	} {
		m := mainnetInvoker{results: base.results, override: map[string]*result.Invoke{}, fail: map[string]error{}}
		if tc.err != nil {
			m.fail[tc.key] = tc.err
		} else {
			m.override[tc.key] = tc.res
		}
		got := N3PauseReader(m.invoke, bridge, message)(context.Background(), nil)
		v, ok := got[tc.flag]
		switch {
		case tc.want == nil && ok:
			t.Errorf("%s: %s read as %v, want unavailable", name, tc.flag, v)
		case tc.want != nil && (!ok || v != *tc.want):
			t.Errorf("%s: %s = %v (read %v), want %v", name, tc.flag, v, ok, *tc.want)
		}
		if len(got) != 4+map[bool]int{true: 1}[tc.want != nil] {
			t.Errorf("%s: other flags affected: %v", name, got)
		}
	}
	// A token bridge with a paused Integer 1, as pauseTokenBridge writes it.
	m := mainnetInvoker{results: base.results, override: map[string]*result.Invoke{}}
	tok := base.tokens()[0]
	tb := slices.Clone(base.item(t, "bridge.getTokenBridge(0x"+tok+")").Value().([]stackitem.Item))
	tb[0] = stackitem.Make(1)
	m.override["bridge.getTokenBridge(0x"+tok+")"] = halt(stackitem.NewArray(tb))
	if got := N3PauseReader(m.invoke, bridge, message)(context.Background(), []string{tok}); got[tokenFlag(tok)] != true {
		t.Fatalf("paused token: %v", got)
	}
}

// The health verdict from the real responses: all directions confirmed
// open (healthy); a paused native bridge pauses its directions; a malformed
// paused field makes them unavailable (unknown), never open.
func TestHealthWithMainnetPauseResponses(t *testing.T) {
	bridge, message := n3Hashes(t)
	node := loadMainnetCapture(t).Nodes["csharp"]
	m := mainnetInvoker{results: node.Invocations, override: map[string]*result.Invoke{}}
	f := newHealthFixture(t)
	f.m.observer["neo_n3"] = ChainObserver{Tip: f.m.observer["neo_n3"].Tip, Pauses: N3PauseReader(m.invoke, bridge, message)}

	h := f.eval()
	expect(t, h, types.OperationalHealthy)
	for _, b := range h.Bridges {
		for _, d := range b.Directions {
			if d.Paused == nil || *d.Paused || len(d.PauseUnavailable) != 0 {
				t.Fatalf("%s: %+v", b.BridgeType, d)
			}
		}
	}

	native := slices.Clone(m.item(t, "bridge.getNativeBridge").Value().([]stackitem.Item))
	native[0] = stackitem.Make(1)
	m.override["bridge.getNativeBridge"] = &result.Invoke{State: vmstate.Halt.String(), Stack: []stackitem.Item{stackitem.NewArray(native)}}
	h = f.eval()
	expect(t, h, types.OperationalHealthy)
	for _, d := range h.Bridges[0].Directions {
		if d.Paused == nil || !*d.Paused || !slices.Contains(d.PausedBy, "neo_n3:native") {
			t.Fatalf("paused native: %+v", d)
		}
	}

	native[0] = stackitem.Make(2)
	h = f.eval()
	expect(t, h, types.OperationalUnknown, "pause_unavailable", "pause_unavailable")
	if d := h.Bridges[0].Directions[0]; d.Paused != nil || !slices.Contains(d.PauseUnavailable, "neo_n3:native") {
		t.Fatalf("malformed native: %+v", d)
	}
}

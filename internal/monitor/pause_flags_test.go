package monitor

// Synthetic RPC responses shaped like the bane-labs bridge contract ABIs
// (Neo X BridgeImpl 3.0.0 / MessageBridge 1.0.0, N3 NeoXBridge 3.0.0 /
// MessageBridge 1.0.0 release artifacts).

import (
	"context"
	"errors"
	"maps"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"
)

func TestNeoXPauseReader(t *testing.T) {
	bridge, message := common.HexToAddress("0x1212000000000000000000000000000000000004"), common.HexToAddress("0x1212000000000000000000000000000000000009")
	token := common.HexToAddress("0x00000000000000000000000000000000000000a1")
	word := func(v byte, extra int) []byte { out := make([]byte, 32+extra); out[31] = v; return out }
	sel := func(sig string) string { return string(crypto.Keccak256([]byte(sig))[:4]) }
	calls := map[string][]byte{
		string(bridge.Bytes()) + sel("bridgePaused()"):         word(0, 0),
		string(bridge.Bytes()) + sel("withdrawalsPaused()"):    word(1, 0),
		string(bridge.Bytes()) + sel("nativeBridge()"):         word(0, 7*32), // static tuple, paused first
		string(message.Bytes()) + sel("messageBridgePaused()"): word(0, 0),
		// sendingPaused reverts: unavailable
		string(bridge.Bytes()) + sel("isRegisteredToken(address)") + string(common.LeftPadBytes(token.Bytes(), 32)): word(1, 0),
		string(bridge.Bytes()) + sel("tokenBridges(address)") + string(common.LeftPadBytes(token.Bytes(), 32)):      word(1, 7*32),
	}
	call := func(_ context.Context, to common.Address, data []byte) ([]byte, error) {
		if out, ok := calls[string(to.Bytes())+string(data)]; ok {
			return out, nil
		}
		if string(data[:4]) == sel("isRegisteredToken(address)") {
			return word(0, 0), nil
		}
		return nil, errors.New("execution reverted")
	}
	got := NeoXPauseReader(call, bridge, message)(context.Background(), []string{token.Hex(), "0x00000000000000000000000000000000000000b2"})
	want := map[string]bool{flagBridge: false, flagWithdrawals: true, flagNative: false, flagMessage: false, tokenFlag(token.Hex()): true}
	if !maps.Equal(got, want) {
		t.Fatalf("got %v, want %v (unregistered token and reverted call unavailable)", got, want)
	}
	// A malformed word is not a boolean.
	calls[string(bridge.Bytes())+sel("bridgePaused()")] = word(2, 0)
	if _, ok := NeoXPauseReader(call, bridge, message)(context.Background(), nil)[flagBridge]; ok {
		t.Fatal("non-boolean word read as a flag")
	}
}

func TestN3PauseReader(t *testing.T) {
	bridge, message := util.Uint160{1}, util.Uint160{2}
	token, err := util.Uint160DecodeStringLE("d2a4cff31913016155e38e474a2c06d08be276cf")
	if err != nil {
		t.Fatal(err)
	}
	halt := func(item stackitem.Item) *result.Invoke {
		return &result.Invoke{State: vmstate.Halt.String(), Stack: []stackitem.Item{item}}
	}
	invoke := func(_ context.Context, contract util.Uint160, method string, params []smartcontract.Parameter) (*result.Invoke, error) {
		switch {
		case contract == bridge && method == "isPaused":
			return halt(stackitem.NewBool(true)), nil
		case contract == bridge && method == "depositsArePaused":
			return halt(stackitem.NewBool(false)), nil
		case contract == bridge && method == "getNativeBridge": // a Struct with Boolean fields is accepted too
			return halt(stackitem.NewStruct([]stackitem.Item{stackitem.NewBool(false), stackitem.Make(0), stackitem.Null{}, stackitem.Null{}, stackitem.Null{}})), nil
		case contract == bridge && method == "getTokenBridge" && params[0].Value.(util.Uint160) == token:
			return halt(stackitem.NewStruct([]stackitem.Item{stackitem.NewBool(true), stackitem.Null{}, stackitem.Null{}, stackitem.Null{}})), nil
		case contract == bridge && method == "getTokenBridge":
			return halt(stackitem.Null{}), nil // unregistered
		case contract == message && method == "isPaused":
			return &result.Invoke{State: vmstate.Fault.String()}, nil
		case contract == message && method == "sendingIsPaused":
			return halt(stackitem.NewBool(false)), nil
		}
		return nil, errors.New("unexpected call " + method)
	}
	got := N3PauseReader(invoke, bridge, message)(context.Background(), []string{"0x" + token.StringLE(), "0000000000000000000000000000000000000003"})
	want := map[string]bool{flagBridge: true, flagDeposits: false, flagNative: false, flagSending: false, tokenFlag(token.StringLE()): true}
	if !maps.Equal(got, want) {
		t.Fatalf("got %v, want %v (faulted call and unregistered token unavailable)", got, want)
	}
}

// Flags blocking each direction's request (source) and arrival (destination).
func TestDirectionPauseFlags(t *testing.T) {
	src, dst := "0xA1", "0xb2"
	got := directionPauseFlags("token", "withdrawal", &src, &dst)
	want := []pauseRef{{"neo_x", flagBridge}, {"neo_x", flagWithdrawals}, {"neo_n3", flagBridge}, {"neo_x", "token:a1"}, {"neo_n3", "token:b2"}}
	if len(got) != len(want) {
		t.Fatalf("token withdrawal: %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("token withdrawal: %v", got)
		}
	}
	if got := directionPauseFlags("message", "deposit", nil, nil); len(got) != 3 || got[0] != (pauseRef{"neo_n3", flagMessage}) || got[2] != (pauseRef{"neo_x", flagMessage}) {
		t.Fatalf("message deposit: %v", got)
	}
	p, by, unavailable := resolvePause([]pauseRef{{"neo_x", flagBridge}, {"neo_n3", flagBridge}}, map[string]map[string]bool{"neo_x": {flagBridge: false}})
	if p != nil || by != nil || len(unavailable) != 1 {
		t.Fatalf("partial read: %v %v %v", p, by, unavailable)
	}
}

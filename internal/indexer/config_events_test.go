package indexer

import (
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"
)

// Every notification name of N3 Bridge 3.0.0 and MessageBridge 1.0.0, from
// their sources, classified.
func TestN3ConfigEventNames(t *testing.T) {
	config := []string{"BridgePause", "BridgeUnpause", "DepositPause", "DepositUnpause", "ExecutingPause", "ExecutingUnpause",
		"ExecutionManagerChange", "ExecutionWindowChange", "MaxMessageSizeChange", "MaxNativeDepositChange", "MaxNrMessagesChange",
		"MaxTokenDepositChange", "MaxTokenWithdrawalsChange", "MaxTotalDepositedNativeChange", "MinNativeDepositChange",
		"MinTokenDepositChange", "NativeBridgePause", "NativeBridgeSet", "NativeBridgeUnpause", "NativeDepositFeeChange", "Pause",
		"SendingFeeChange", "SendingPause", "SendingUnpause", "TokenBridgePause", "TokenBridgeUnpause", "TokenDepositFeeChange",
		"TokenRegister", "Unpause"}
	data := []string{"EvmToNeoRootUpdate", "Execution", "MessageSend", "NativeClaim", "NativeClaimable", "NativeDeposit",
		"NativeWithdrawal", "NativeWithdrawalRootUpdate", "Store", "TokenClaim", "TokenClaimable", "TokenDeposit", "TokenWithdrawal",
		"TokenWithdrawalRootUpdate", "GasDeposit", "GasWithdrawal"}
	for _, n := range config {
		if !isN3ConfigEvent(n) {
			t.Errorf("%s not reported", n)
		}
	}
	for _, n := range data {
		if isN3ConfigEvent(n) {
			t.Errorf("%s reported as configuration", n)
		}
	}
}

// The live N3 decode reports a configuration notification of a watched
// contract in a HALT execution, and nothing else.
func TestN3DecodeReportsConfigEvents(t *testing.T) {
	proc, _ := newTestProcessor(t)
	notified := 0
	idx := &N3Indexer{processor: proc, contracts: []util.Uint160{proc.neoXBridge, proc.messageBridge}, onConfigChange: func() { notified++ }}
	register := n3Event(proc.neoXBridge, "TokenRegister", n3Bytes(3, 20)).event
	pause := n3Event(proc.messageBridge, "SendingPause").event
	data := n3Event(proc.neoXBridge, "NativeWithdrawalRootUpdate", n3Int(9), n3Bytes(1, 32)).event
	other := n3Event(util.Uint160{9}, "TokenRegister").event // not a watched contract
	decode := func(vm vmstate.State, events ...state.NotificationEvent) {
		t.Helper()
		if _, _, err := idx.decodeN3Executions([]state.Execution{{VMState: vm, Events: events}}, 7_000_000, "block", "tx", time.Unix(100, 0)); err != nil {
			t.Fatal(err)
		}
	}
	decode(vmstate.Halt, data, other)
	decode(vmstate.Fault, register)
	if notified != 0 {
		t.Fatalf("reported without a configuration event: %d", notified)
	}
	decode(vmstate.Halt, data, register, pause)
	if notified != 2 {
		t.Fatalf("reported %d", notified)
	}
}

func TestNeoXConfigLogs(t *testing.T) {
	log := func(sig string) ethtypes.Log {
		return ethtypes.Log{Topics: []common.Hash{crypto.Keccak256Hash([]byte(sig))}}
	}
	for _, sig := range []string{"BridgePause()", "TokenBridgeUnpause(address,address)", "TokenWithdrawalFeeChange(address,uint256)",
		"MessageExecutionWindowChange(uint256)", "Upgraded(address)",
		"TokenRegister(address,(address,uint256,uint256,uint256,uint256,uint256))"} {
		if !isNeoXConfigLog(log(sig)) {
			t.Errorf("%s not reported", sig)
		}
	}
	for _, sig := range []string{"NativeDeposit(uint256,address,uint256)", "TokenWithdrawal(address,address,uint256,address,uint256,address,bytes32,bytes32)",
		"TokenClaimable(address,uint256,address,uint256)", "NativeDepositRootUpdate(uint256,bytes32)", "MessageSend(uint256,address,bytes,bytes,bytes32,bytes32)",
		"Store(uint256,bytes)", "Execution(uint256,(bool,bytes))", "Fund(uint256)"} {
		if isNeoXConfigLog(log(sig)) {
			t.Errorf("%s reported as configuration", sig)
		}
	}
	if isNeoXConfigLog(ethtypes.Log{Topics: []common.Hash{sigNeoToEvmRootUpdate}}) || isNeoXConfigLog(ethtypes.Log{}) {
		t.Error("root update or anonymous log reported")
	}
}

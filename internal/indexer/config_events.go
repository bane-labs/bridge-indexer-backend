package indexer

import (
	"strings"

	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
)

// Configuration events (#68): a token registration, a pause or unpause, or
// a configuration change on a watched bridge contract. The indexers report
// them so that GET /bridges/config is refreshed at once; the refresh reads
// chain state itself, so reporting early or twice is harmless.

// isN3ConfigEvent matches the N3 Bridge 3.0.0 and MessageBridge 1.0.0
// governance notifications: TokenRegister, NativeBridgeSet and every
// *Pause, *Unpause and *Change event.
func isN3ConfigEvent(name string) bool {
	return name == "TokenRegister" || name == "NativeBridgeSet" ||
		strings.HasSuffix(name, "Pause") || strings.HasSuffix(name, "Unpause") || strings.HasSuffix(name, "Change")
}

var sigFund = crypto.Keccak256Hash([]byte("Fund(uint256)"))

// neoXDataTopics are the Neo X bridge events that record transfers, relay
// and messages. Any other log of a watched contract is treated as a possible
// configuration change: a missed one would leave /bridges/config stale until
// the scheduled refresh, an extra one costs one rate-limited refresh.
var neoXDataTopics = map[common.Hash]bool{
	sigNativeDeposit: true, sigNativeWithdrawal: true, sigNativeClaimable: true, sigNativeClaim: true,
	sigGasDeposit: true, sigGasWithdrawal: true, sigGasClaimable: true, sigGasClaim: true,
	sigTokenDeposit: true, sigTokenWithdrawal: true, sigTokenClaimable: true, sigTokenClaim: true,
	sigNativeDepositRoot: true, sigGasDepositRoot: true, sigTokenDepositRoot: true, sigNeoToEvmRootUpdate: true,
	sigMessageSend: true, sigMessageStore: true, sigExecution: true, sigExecutionResult: true,
	sigFund: true, sigERC20Transfer: true,
}

func isNeoXConfigLog(l ethtypes.Log) bool {
	return len(l.Topics) > 0 && !neoXDataTopics[l.Topics[0]]
}

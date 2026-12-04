package indexer

import (
	"bytes"
	"fmt"
	"time"

	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// Token registrations (#69): registerToken initialises both of the pair's
// states on the registering chain at nonce 0 with a zero root, and emits
// TokenRegister naming the pair. Decoded as datastore.FactTokenRegistration
// observations, which the indexers split off and store as those states.

// sigTokenRegister is Neo X Bridge 3.0.0 TokenRegister(address indexed
// neoXToken, StorageTypes.TokenConfig tokenConfig) with TokenConfig
// (neoN3Token, fee, minAmount, maxAmount, maxDeposits,
// decimalScalingFactor); the deployed implementation contains this topic.
var sigTokenRegister = crypto.Keccak256Hash([]byte("TokenRegister(address,(address,uint256,uint256,uint256,uint256,uint256))"))

func registrationObservation(n3Token, neoXToken string, e datastore.LifecycleEvidence) datastore.LifecycleObservation {
	return datastore.LifecycleObservation{Fact: datastore.FactTokenRegistration, Evidence: e,
		Identity: datastore.OperationIdentity{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, SourceToken: n3Token, DestinationToken: neoXToken}}
}

// decodeN3TokenRegister reads N3 Bridge 3.0.0 TokenRegister(Hash160
// NeoN3Token, TokenConfig) with TokenConfig [neoXToken, fee, minAmount,
// maxAmount, maxWithdrawals, decimalScalingFactor]; tokens are formatted as
// on the N3 token operations.
func decodeN3TokenRegister(event state.NotificationEvent, position, blockHash, txHash string, height uint32, blockTime time.Time) (datastore.LifecycleObservation, error) {
	items, err := n3Items(event, 2)
	if err != nil {
		return datastore.LifecycleObservation{}, err
	}
	cfg, ok := items[1].Value().([]stackitem.Item)
	if !ok || (items[1].Type() != stackitem.ArrayT && items[1].Type() != stackitem.StructT) || len(cfg) != 6 {
		return datastore.LifecycleObservation{}, fmt.Errorf("TokenRegister: invalid token config")
	}
	n3Hash, err := n3Token(items, 0)
	if err != nil {
		return datastore.LifecycleObservation{}, fmt.Errorf("TokenRegister N3 token: %w", err)
	}
	neoXHash, err := n3Token(cfg, 0)
	if err != nil {
		return datastore.LifecycleObservation{}, fmt.Errorf("TokenRegister Neo X token: %w", err)
	}
	e, err := n3Evidence(event, position, blockHash, txHash, height, blockTime, nil)
	if err != nil {
		return datastore.LifecycleObservation{}, err
	}
	return registrationObservation(n3Hash, neoXHash, e), nil
}

// decodeNeoXTokenRegister reads the Neo X TokenRegister log; tokens are
// formatted as on the Neo X token operations.
func decodeNeoXTokenRegister(l ethtypes.Log, blockTime time.Time) (datastore.LifecycleObservation, error) {
	zero := make([]byte, 12)
	if len(l.Topics) != 2 || len(l.Data) != 6*32 || !bytes.Equal(l.Data[:12], zero) || !bytes.Equal(l.Topics[1][:12], zero) {
		return datastore.LifecycleObservation{}, fmt.Errorf("TokenRegister: unexpected layout")
	}
	neoXToken := common.BytesToAddress(l.Topics[1].Bytes()).Hex()
	n3Token := common.BytesToAddress(l.Data[:32]).Hex()
	return registrationObservation(n3Token, neoXToken, eventEvidence(l, blockTime, nil)), nil
}

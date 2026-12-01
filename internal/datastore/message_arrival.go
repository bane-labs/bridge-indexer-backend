package datastore

import (
	"encoding/hex"
	"errors"
	"strings"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	badger "github.com/dgraph-io/badger/v4"
)

// arrivalIsFinal reports whether op is a Neo X to N3 store-only or result
// message: it never executes, so its N3 arrival completes it.
func arrivalIsFinal(op *types.BridgeOperation) bool {
	return op.BridgeType == types.BridgeTypeMessage && op.Direction == types.DirectionWithdrawal &&
		types.MessageAMBTypeSkipsNeoXWithdrawalDest(op.AMBMessageType)
}

// arrivalCompletes reports whether settlement o completes its legacy
// record: the N3 arrival of a Neo X to N3 store-only or result message. The
// type is the stored source record's (from the Neo X MessageSend); without
// one, the N3 Store metadata in the settlement decides, and the completion
// is deferred until the source record is indexed.
func arrivalCompletes(txn *badger.Txn, o LifecycleObservation) (bool, error) {
	id := o.Identity
	if o.Fact != FactSettlement || id.BridgeType != types.BridgeTypeMessage || id.Direction != types.DirectionWithdrawal {
		return false, nil
	}
	var op types.BridgeOperation
	switch err := n3Read(txn, operationKey(id.BridgeType, id.Direction, id.Nonce), &op); {
	case err == nil && op.AMBMessageType != nil:
		return arrivalIsFinal(&op), nil
	case err != nil && !errors.Is(err, ErrNotFound):
		return false, err
	}
	raw := payloadMetadata(o.Evidence.Payload)
	b, err := hex.DecodeString(strings.TrimPrefix(raw, "0x"))
	if raw == "" || err != nil {
		return false, nil
	}
	typ, _ := DecodeMessageMetadata(o.Evidence.Chain, b)
	return typ == "store" || typ == "return", nil
}

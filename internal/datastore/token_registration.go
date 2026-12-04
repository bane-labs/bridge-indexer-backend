package datastore

import (
	"fmt"
	"strings"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
	badger "github.com/dgraph-io/badger/v4"
)

// FactTokenRegistration is a TokenRegister event (#69). It is not a fact of
// an operation: indexers split it from the decoded observations
// (SplitTokenRegistrations) before anything else reads them, and it is
// stored only as the directional states the registration initialised.
//
// Identity: BridgeType token, Direction deposit, Nonce 0, SourceToken the N3
// token and DestinationToken the Neo X token. Evidence.Chain is the chain
// that registered the pair.
const FactTokenRegistration LifecycleFact = "token_registration"

// zeroRoot is the root registerToken sets on both chains (32 zero bytes),
// in the unprefixed hex of indexed roots.
var zeroRoot = strings.Repeat("0", 64)

// SplitTokenRegistrations returns the observations without token
// registrations, and the registrations.
func SplitTokenRegistrations(observations []LifecycleObservation) (rest, registrations []LifecycleObservation) {
	for _, o := range observations {
		if o.Fact == FactTokenRegistration {
			registrations = append(registrations, o)
		} else {
			rest = append(rest, o)
		}
	}
	return rest, registrations
}

// TokenRegistrationWriteOps turns registrations into checkpoint write
// operations, applied in the checkpoint's transaction.
func TokenRegistrationWriteOps(registrations []LifecycleObservation) []WriteOp {
	out := make([]WriteOp, 0, len(registrations))
	for i := range registrations {
		out = append(out, WriteOp{Registration: &registrations[i]})
	}
	return out
}

// applyTokenRegistration stores what registerToken initialised on the
// registering chain: both of the pair's states there, at nonce 0 with the
// zero root, observed in the registration transaction. On N3 they are the
// N3 -> Neo X source (deposit state) and the Neo X -> N3 destination
// (withdrawal state); on Neo X the Neo X -> N3 source (withdrawal state) and
// the N3 -> Neo X destination (deposit state). A state is only raised: one
// already at a higher nonce, or the same initial state, is kept.
func applyTokenRegistration(txn *badger.Txn, o *LifecycleObservation) error {
	n3, x, e := o.Identity.SourceToken, o.Identity.DestinationToken, o.Evidence
	if o.Fact != FactTokenRegistration || o.Identity.BridgeType != types.BridgeTypeToken || o.Identity.Nonce != 0 ||
		normalizeTokenKeyPart(n3) == "unknown" || normalizeTokenKeyPart(x) == "unknown" || e.TxHash == "" {
		return fmt.Errorf("invalid token registration %+v", o.Identity)
	}
	n3ToX := types.DirectionalBridgeState{InstanceID: BuildInstanceID(string(types.BridgeTypeToken), "neo_n3", "neo_x", &n3, &x),
		BridgeType: types.BridgeTypeToken, SrcChain: "neo_n3", DstChain: "neo_x", SrcToken: &n3, DstToken: &x}
	xToN3 := types.DirectionalBridgeState{InstanceID: BuildInstanceID(string(types.BridgeTypeToken), "neo_x", "neo_n3", &x, &n3),
		BridgeType: types.BridgeTypeToken, SrcChain: "neo_x", DstChain: "neo_n3", SrcToken: &x, DstToken: &n3}
	var keys []string
	switch e.Chain {
	case "neo_n3":
		keys = []string{bridgeSrcPrefix + n3ToX.InstanceID, bridgeDstPrefix + xToN3.InstanceID}
	case "neo_x":
		keys = []string{bridgeSrcPrefix + xToN3.InstanceID, bridgeDstPrefix + n3ToX.InstanceID}
	default:
		return fmt.Errorf("token registration on unknown chain %q", e.Chain)
	}
	for _, meta := range []types.DirectionalBridgeState{n3ToX, xToN3} {
		if err := ensureBridgeMetadata(txn, meta); err != nil {
			return err
		}
	}
	for _, key := range keys {
		root := zeroRoot
		initial := &types.ChainState{Initial: true, Nonce: 0, Root: &root, BlockNumber: e.BlockHeight, TxHash: e.TxHash,
			ObservedAt: e.ObservedAt, IndexedAt: time.Now()}
		if err := raiseChainState(txn, key, initial, false); err != nil {
			return err
		}
	}
	return nil
}

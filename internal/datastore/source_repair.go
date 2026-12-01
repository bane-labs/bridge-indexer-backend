package datastore

import "github.com/bane-labs/bridge-indexer-backend/internal/types"

// SourceProvenanceRepair describes the message deposit (neo_n3->neo_x)
// source state planned or changed by RepairMessageDepositSourceProvenance.
type SourceProvenanceRepair struct {
	InstanceID string           `json:"instance_id"`
	Before     types.ChainState `json:"before"`
	After      types.ChainState `json:"after"`
	// restored: from the stored N3 source operation at the same nonce;
	// marked_unavailable: no usable source operation, kept as synthetic
	// bookkeeping with block, transaction and time unavailable.
	Action  string `json:"action"`
	Reason  string `json:"reason,omitempty"`
	Applied bool   `json:"applied"`
}

// RepairMessageDepositSourceProvenance repairs the one source state the Neo X
// root-update mirror could fabricate (block 0, no transaction, the Neo X
// block time). It reads only that state and the source operation at its
// nonce, and writes only that state when apply is set. Nil: nothing to repair.
func (bs *BridgeStateStore) RepairMessageDepositSourceProvenance(apply bool) (*SourceProvenanceRepair, error) {
	id := BuildInstanceID(string(types.BridgeTypeMessage), "neo_n3", "neo_x", nil, nil)
	var cs types.ChainState
	if err := bs.store.Get(bridgeSrcPrefix+id, &cs); err == ErrNotFound {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	if hasProvenance(&cs) {
		return nil, nil
	}
	r := &SourceProvenanceRepair{InstanceID: id, Before: cs}
	var op types.BridgeOperation
	err := bs.store.Get(operationKey(types.BridgeTypeMessage, types.DirectionDeposit, cs.Nonce), &op)
	if err != nil && err != ErrNotFound {
		return nil, err
	}
	next := BuildSourceChainState(&op)
	switch {
	case err == nil && op.SourceChain == "neo_n3" && op.DestinationChain == "neo_x" && op.Nonce == cs.Nonce && shouldReplaceChainState(&cs, next):
		r.After, r.Action = *next, "restored"
	case cs.Synthetic && cs.BlockNumber == 0 && cs.TxHash == "" && cs.ObservedAt.IsZero():
		return nil, nil // already marked unavailable
	default:
		r.After = types.ChainState{Synthetic: true, Nonce: cs.Nonce, Root: cs.Root, IndexedAt: cs.IndexedAt}
		r.Action, r.Reason = "marked_unavailable", "no N3 source operation stored at this nonce"
		if err == nil && op.SourceTxHash != "" && (op.Root == nil || *op.Root == "") {
			// As live indexing does, a rootless request does not replace a
			// rooted state: its root would be lost.
			r.Reason = "the stored N3 source operation at this nonce has no root"
		}
	}
	if apply {
		if err := bs.store.Set(bridgeSrcPrefix+id, &r.After); err != nil {
			return nil, err
		}
		r.Applied = true
	}
	return r, nil
}

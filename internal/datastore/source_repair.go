package datastore

import (
	"encoding/json"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// SourceProvenanceRepair describes the message deposit (neo_n3->neo_x)
// source state planned or changed by RepairMessageDepositSourceProvenance.
type SourceProvenanceRepair struct {
	InstanceID string           `json:"instance_id"`
	Before     types.ChainState `json:"before"`
	After      types.ChainState `json:"after"`
	// restored: from the stored N3 source operation at the same nonce;
	// marked_unavailable: no usable source operation, kept as synthetic
	// bookkeeping with block, transaction and time unavailable; none:
	// nothing to write (reason says why).
	Action string `json:"action"`
	Reason string `json:"reason,omitempty"`
	// Highest nonce among the stored N3 -> Neo X message source operations
	// with a source transaction; null when none is stored. Diagnostic only:
	// below the state's nonce it shows that the latest source request is not
	// stored. Never used as the provenance of another nonce.
	LatestStoredSourceNonce *uint64 `json:"latest_stored_source_nonce"`
	Applied                 bool    `json:"applied"`
}

// RepairMessageDepositSourceProvenance diagnoses and repairs the one source
// state the Neo X root-update mirror could leave without provenance. It
// reads only that state and the stored N3 -> Neo X message source
// operations, and writes only that state when apply is set and the action is
// not none. Nil: no such state is stored.
func (bs *BridgeStateStore) RepairMessageDepositSourceProvenance(apply bool) (*SourceProvenanceRepair, error) {
	id := BuildInstanceID(string(types.BridgeTypeMessage), "neo_n3", "neo_x", nil, nil)
	var cs types.ChainState
	if err := bs.store.Get(bridgeSrcPrefix+id, &cs); err == ErrNotFound {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	r := &SourceProvenanceRepair{InstanceID: id, Before: cs, After: cs, Action: "none"}
	if err := bs.store.ScanPrefix("op:message:deposit:", func(_ string, v []byte) error {
		var op types.BridgeOperation
		if json.Unmarshal(v, &op) == nil && op.SourceChain == "neo_n3" && op.DestinationChain == "neo_x" && op.SourceTxHash != "" &&
			(r.LatestStoredSourceNonce == nil || op.Nonce > *r.LatestStoredSourceNonce) {
			n := op.Nonce
			r.LatestStoredSourceNonce = &n
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if hasProvenance(&cs) {
		r.Reason = "the source state has source provenance"
		return r, nil
	}
	var op types.BridgeOperation
	err := bs.store.Get(operationKey(types.BridgeTypeMessage, types.DirectionDeposit, cs.Nonce), &op)
	if err != nil && err != ErrNotFound {
		return nil, err
	}
	next := BuildSourceChainState(&op)
	reason := "no N3 source operation stored at this nonce"
	if err == nil && op.SourceTxHash != "" && (op.Root == nil || *op.Root == "") {
		// As live indexing does, a rootless request does not replace a
		// rooted state: its root would be lost.
		reason = "the stored N3 source operation at this nonce has no root"
	}
	switch {
	case err == nil && op.SourceChain == "neo_n3" && op.DestinationChain == "neo_x" && op.Nonce == cs.Nonce && shouldReplaceChainState(&cs, next):
		r.After, r.Action = *next, "restored"
	case cs.Synthetic && cs.BlockNumber == 0 && cs.TxHash == "" && cs.ObservedAt.IsZero():
		r.Reason = "already marked unavailable: " + reason
		return r, nil
	default:
		r.After = types.ChainState{Synthetic: true, Nonce: cs.Nonce, Root: cs.Root, IndexedAt: cs.IndexedAt}
		r.Action, r.Reason = "marked_unavailable", reason
	}
	if apply {
		if err := bs.store.Set(bridgeSrcPrefix+id, &r.After); err != nil {
			return nil, err
		}
		r.Applied = true
	}
	return r, nil
}

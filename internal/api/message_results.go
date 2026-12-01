package api

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// ExecutionResult is the result the destination contract emitted when it
// executed the message, read from the indexed Execution evidence
// (lifecycle.execution keeps the raw event, including N3 chunks). It is
// shown as observed, whatever store_result says; its meaning is the
// target application's and is not interpreted.
type ExecutionResult struct {
	// Chain that executed the message: "neo_x" (N3 to Neo X messages) or
	// "neo_n3" (Neo X to N3 messages).
	Chain string `json:"chain" enums:"neo_x,neo_n3"`
	// Neo X only: the contract's success flag for the target call. False
	// when the call failed and the message allowed failure; the execution
	// is still committed. A failing call that was not allowed to fail
	// reverts the execution, which then does not happen.
	Success *bool `json:"success,omitempty"`
	// Neo X only: the call's raw return data (revert data when it failed),
	// hex with 0x prefix; "0x" is empty.
	ReturnData *string `json:"return_data,omitempty"`
	// N3 only: the value the target method returned, as a typed stack item
	// in neo-go typed JSON (ByteString and Buffer values base64; a void
	// method gives {"type":"Any"}). N3 has no success flag and none is
	// derived: a returned Boolean false is a successful call's value. A
	// target invocation that faults or aborts is not caught by the bridge,
	// so no execution is committed and there is no result.
	Result json.RawMessage `json:"result,omitempty" swaggertype:"object"`
	// N3 only: the number of Execution events. 1: the result was emitted
	// whole. More: its StdLib serialization exceeded the contract's
	// maxMessageSize, was emitted in chunks, and result is reassembled
	// from them.
	Chunks int `json:"chunks,omitempty"`
}

// ResultMessages lists the result messages sent back for an executable
// message. Sending one is optional: either contract's sendResultMessage
// lets anyone send the stored result back (only when store_result was
// set), any number of times; nothing sends it automatically. An empty list
// is never outstanding work.
type ResultMessages struct {
	// "complete": every result message sent from searched_chain up to
	// searched_through is listed. "incomplete": items may be missing (see
	// lookup_reason); the items found are still listed.
	Lookup       string `json:"lookup" enums:"complete,incomplete"`
	LookupReason string `json:"lookup_reason,omitempty"`
	// The chain result messages are sent from: the one that executed this
	// message.
	SearchedChain string `json:"searched_chain" enums:"neo_x,neo_n3"`
	// Block height through which the search is complete; with "complete".
	SearchedThrough *uint64 `json:"searched_through,omitempty"`
	// Result messages whose metadata names this message, by nonce.
	Items []ResultMessage `json:"items"`
}

// ResultMessage is one result message, a message operation in the opposite
// direction, with its relay status.
type ResultMessage struct {
	// Identity of the result message: bridge_type message, this direction
	// and nonce (GET /operations/{nonce}?bridge_type=message&direction=…).
	Direction types.Direction `json:"direction" enums:"deposit,withdrawal"`
	Nonce     uint64          `json:"nonce"`
	// Whether its operation record is stored.
	Found bool `json:"found"`
	// Where its related nonce was read: "source" (MessageSend) or
	// "destination_store" (Store metadata).
	MetadataSource string `json:"metadata_source" enums:"source,destination_store"`
	// Its arrival, as the operation's own settlementStatus: "settled", or
	// "not_settled" only on proven destination coverage. Absent: unknown.
	SettlementStatus *string `json:"settlementStatus,omitempty" enums:"settled,not_settled"`
	// Block time and transaction of its arrival; present when settled.
	SettledAt        *time.Time `json:"settledAt,omitempty" format:"date-time"`
	SettlementTxHash *string    `json:"settlement_tx_hash,omitempty"`
}

// RelatedMessage identifies the executable message a result message
// answers: the opposite direction and the nonce its metadata carries.
type RelatedMessage struct {
	Direction types.Direction `json:"direction" enums:"deposit,withdrawal"`
	Nonce     uint64          `json:"nonce"`
	// Whether the original's operation record is stored.
	Found bool `json:"found"`
}

func otherChain(chain string) string {
	if chain == "neo_x" {
		return "neo_n3"
	}
	return "neo_x"
}

// messageRelations adds the execution result, the result messages of an
// executable message, and the original of a result message. It reads only
// this operation's index entries and records, never all operations.
func (p *projector) messageRelations(out *Operation, op types.BridgeOperation, l *datastore.OperationLifecycle, cov datastore.DestinationCoverage) error {
	if op.BridgeType != types.BridgeTypeMessage {
		return nil
	}
	id := datastore.OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: op.Direction, Nonce: op.Nonce}
	if l.Execution != nil {
		if r := executionResult(l.Execution); r != nil {
			out.Message.ExecutionResult = r
		} else {
			out.Lifecycle.Unknown = append(out.Lifecycle.Unknown, "message.execution_result")
		}
	}
	typ := ""
	if out.Message.Type != nil {
		typ = *out.Message.Type
	}
	if l.Execution != nil {
		typ = "execute" // only executable messages execute
	}
	switch typ {
	case "execute", "":
		// Coverage before the index: index entries commit with their
		// checkpoint, so the listing is at least as new.
		back, err := p.coverageOf(otherChain(cov.Chain))
		if err != nil {
			return err
		}
		st, err := p.resultIndexState()
		if err != nil {
			return err
		}
		refs, err := p.opStore.ListResultMessages(id)
		if err != nil {
			return err
		}
		rm := &ResultMessages{Lookup: "complete", SearchedChain: cov.Chain, Items: []ResultMessage{}}
		switch {
		case !st.Complete:
			rm.Lookup, rm.LookupReason = "incomplete", "result message index is being reconciled with the stored records"
		case !cov.Proven:
			rm.Lookup, rm.LookupReason = "incomplete", cov.Chain+" coverage not proven: "+cov.Reason
		default:
			h := cov.ProvenThrough
			rm.SearchedThrough = &h
		}
		for _, r := range refs {
			rl, err := p.opStore.GetLifecycle(r.Identity)
			if err != nil && !errors.Is(err, datastore.ErrNotFound) {
				return err
			}
			// The index can hold entries an older build left stale until the
			// reconciliation removes them: list only what the result
			// message's own record still names.
			rel := datastore.ResultRelationOf(r.Identity, rl)
			if rel == nil || rel.Original != id {
				continue
			}
			item := ResultMessage{Direction: r.Identity.Direction, Nonce: r.Identity.Nonce, MetadataSource: rel.MetadataSource}
			if item.Found, err = p.hasOperation(r.Identity); err != nil {
				return err
			}
			switch {
			case rl != nil && rl.Settlement != nil:
				at := rl.Settlement.ObservedAt
				item.SettlementStatus, item.SettledAt, item.SettlementTxHash = strPtr("settled"), &at, strPtr(rl.Settlement.TxHash)
			case back.Proven:
				item.SettlementStatus = strPtr("not_settled")
			}
			rm.Items = append(rm.Items, item)
		}
		// A message that result messages answer was executable (only an
		// executed message's stored result can be sent back); with the type
		// unknown and none answering it, nothing is claimed.
		if typ == "" && len(rm.Items) == 0 {
			return nil
		}
		out.Message.ResultMessages = rm
	case "return":
		rel := datastore.ResultRelationOf(id, l)
		if rel == nil {
			out.Lifecycle.Unknown = append(out.Lifecycle.Unknown, "message.related_message")
			return nil
		}
		found, err := p.hasOperation(rel.Original)
		if err != nil {
			return err
		}
		out.Message.RelatedMessage = &RelatedMessage{Direction: rel.Original.Direction, Nonce: rel.Original.Nonce, Found: found}
	}
	return nil
}

func (p *projector) hasOperation(id datastore.OperationIdentity) (bool, error) {
	_, err := p.opStore.GetOperation(id.BridgeType, id.Direction, id.Nonce)
	if errors.Is(err, datastore.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

func (p *projector) resultIndexState() (datastore.ResultIndexState, error) {
	if p.resultIndex == nil {
		st, err := p.opStore.GetResultIndexState()
		if err != nil {
			return st, err
		}
		p.resultIndex = &st
	}
	return *p.resultIndex, nil
}

// executionResult reads the indexed Execution payload: Neo X {"success",
// "return_data"}; N3 {"result" (typed), "chunks" (null when emitted whole)}.
// Nil when the payload does not have that shape.
func executionResult(e *datastore.LifecycleEvidence) *ExecutionResult {
	var p struct {
		Success    *bool             `json:"success"`
		ReturnData *string           `json:"return_data"`
		Result     json.RawMessage   `json:"result"`
		Chunks     []json.RawMessage `json:"chunks"`
	}
	if json.Unmarshal(e.Payload, &p) != nil {
		return nil
	}
	switch e.Chain {
	case "neo_x":
		if p.Success == nil || p.ReturnData == nil {
			return nil
		}
		return &ExecutionResult{Chain: e.Chain, Success: p.Success, ReturnData: p.ReturnData}
	case "neo_n3":
		if len(p.Result) == 0 || string(p.Result) == "null" {
			return nil
		}
		return &ExecutionResult{Chain: e.Chain, Result: p.Result, Chunks: max(len(p.Chunks), 1)}
	}
	return nil
}

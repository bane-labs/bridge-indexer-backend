package api

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// Operation is a legacy operation record with the additive lifecycle
// projection of backend #29. All legacy fields are unchanged.
//
// The projection follows one rule: a field is published only when verified
// lifecycle evidence or proven coverage establishes it. An absent field is
// unknown. In particular executionStatus is absent when unknown and null
// when execution does not apply (store and result messages); settledAt,
// settlement_tx_hash and execution_tx_hash accompany their status and are
// null when the status is negative. lifecycle.unknown lists the fields that
// are absent for lack of evidence or coverage.
type Operation struct {
	types.BridgeOperation
	// "settled" or "not_settled". Absent: unknown.
	SettlementStatus *string `json:"settlementStatus,omitempty" enums:"settled,not_settled"`
	// Block time of the original destination arrival; null when not_settled.
	SettledAt *time.Time `json:"settledAt,omitempty" format:"date-time" extensions:"x-nullable"`
	// Original destination arrival (relay) transaction; null when not_settled.
	SettlementTxHash *string `json:"settlement_tx_hash,omitempty" extensions:"x-nullable"`
	// "executed", "not_executed", or null for store/result messages. Absent: unknown.
	ExecutionStatus *string `json:"executionStatus,omitempty" enums:"executed,not_executed" extensions:"x-nullable"`
	// Distribution, claim or message execution transaction; null unless executed.
	ExecutionTxHash *string `json:"execution_tx_hash,omitempty" extensions:"x-nullable"`
	// Whether the operation can still execute; always present. "executed"
	// (executionStatus executed, also after the deadline); "open" (not
	// executed and the request time is at or before executionDeadline);
	// "expired" (not executed, and indexed destination coverage reaches a
	// block after executionDeadline, so it can no longer execute); "unknown"
	// (execution, the deadline or expiry not established: coverage not
	// proven, not arrived, deadline not read yet, or the deadline passed but
	// coverage does not reach it yet); "not_applicable" (assets, store and
	// result messages). Never derived from the clock alone.
	ExecutionAvailability string `json:"executionAvailability" enums:"executed,open,expired,unknown,not_applicable"`
	// The execution deadline the destination contract recorded for this
	// message when it arrived (its ExecutableState; N3 keeps milliseconds).
	// Execution is accepted in a block whose time is at or before it. Null
	// when execution does not apply; absent when unknown. Provenance:
	// lifecycle.execution_deadline.
	ExecutionDeadline *time.Time `json:"executionDeadline,omitempty" format:"date-time" extensions:"x-nullable"`
	// Present for message operations.
	Message *MessageInfo `json:"message,omitempty"`
	// How to render the raw amount. Absent: unknown (messages, unlisted or
	// incomplete token pairs).
	AmountFormat *types.AmountFormat `json:"amount_format,omitempty"`
	// Evidence behind the projection.
	Lifecycle LifecycleInfo `json:"lifecycle"`

	executionNotApplicable bool
	deadlineNotApplicable  bool
}

// MessageInfo describes a message operation.
type MessageInfo struct {
	// "execute", "store" or "return". Absent: unknown.
	Type *string `json:"type,omitempty" enums:"execute,store,return"`
	// Where the type and metadata were read: the source MessageSend
	// ("source") or the destination Store event ("destination_store").
	MetadataSource string `json:"metadata_source,omitempty"`
	// Raw encoded metadata, hex with 0x prefix (ABI on Neo X, StdLib-serialized on N3).
	MetadataHex string `json:"metadata_hex,omitempty"`
	// Decoded metadata.
	Metadata *MessageMetadata `json:"metadata,omitempty"`
	// The raw message bytes (the MessageSend message argument, not its
	// metadata or any execution result), hex with 0x prefix. "0x" is an
	// observed empty message. Absent: unknown (not indexed yet).
	RawHex *string `json:"raw_hex,omitempty"`
	// The source MessageSend event raw_hex was read from (payload omitted).
	// Present with raw_hex.
	RawEvidence *Evidence `json:"raw_evidence,omitempty"`
}

// MessageMetadata is the decoded AMB message metadata.
type MessageMetadata struct {
	// Unix seconds when the message was sent. N3-origin metadata carries
	// milliseconds (Runtime.getTime); they are truncated to seconds here and
	// remain exact in metadata_hex.
	Timestamp *uint64 `json:"timestamp,omitempty"`
	Sender    string  `json:"sender,omitempty"` // Neo X address or N3 script hash (LE); only from source MessageSend metadata
	// Executable messages: whether the execution result is sent back.
	StoreResult *bool `json:"store_result,omitempty"`
	// Result messages: the nonce of the message the result belongs to.
	RelatedMessageNonce *string `json:"related_message_nonce,omitempty"`
}

// LifecycleInfo exposes the independent positive observations and the
// coverage that negative conclusions require.
type LifecycleInfo struct {
	// Destination arrival (relay) observation, or null.
	Settlement *Evidence `json:"settlement" extensions:"x-nullable"`
	// Distribution in the relay transaction, or null.
	Distribution *Evidence `json:"distribution" extensions:"x-nullable"`
	// Claimable outcome of the arrival, or null.
	Claimable *Evidence `json:"claimable" extensions:"x-nullable"`
	// Later successful claim, or null.
	Claim *Evidence `json:"claim" extensions:"x-nullable"`
	// Committed message execution with its result, or null.
	Execution *Evidence `json:"execution" extensions:"x-nullable"`
	// Where executionDeadline was read, or null.
	ExecutionDeadline *datastore.ExecutionDeadline `json:"execution_deadline" extensions:"x-nullable"`
	// Destination-chain coverage: negative conclusions are published only
	// when proven.
	Coverage datastore.DestinationCoverage `json:"coverage"`
	// Projection fields that are absent because they are unknown.
	Unknown []string `json:"unknown"`
}

// Evidence is one verified chain observation.
type Evidence struct {
	Kind           string          `json:"kind"` // event, notification, call
	Chain          string          `json:"chain"`
	Contract       string          `json:"contract"`
	Implementation string          `json:"implementation,omitempty"`
	BlockHeight    uint64          `json:"block_height"`
	BlockHash      string          `json:"block_hash"`
	TxHash         string          `json:"tx_hash"`
	ObservedAt     time.Time       `json:"observed_at"` // block time
	Position       string          `json:"position"`    // log index, notification index or call path
	Payload        json.RawMessage `json:"payload,omitempty" swaggertype:"object"`
}

// MarshalJSON keeps a status and its companions together: when a status is
// known, its time and transaction fields are emitted (null when negative);
// executionStatus is null when execution does not apply; when a status is
// unknown, all of its fields are absent.
func (o Operation) MarshalJSON() ([]byte, error) {
	type plain Operation
	b, err := json.Marshal(plain(o))
	if err != nil {
		return nil, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	null := json.RawMessage("null")
	if o.SettlementStatus != nil {
		for _, k := range []string{"settledAt", "settlement_tx_hash"} {
			if _, ok := m[k]; !ok {
				m[k] = null
			}
		}
	}
	if o.deadlineNotApplicable {
		m["executionDeadline"] = null
	}
	if o.executionNotApplicable {
		m["executionStatus"], m["execution_tx_hash"] = null, null
	} else if o.ExecutionStatus != nil {
		if _, ok := m["execution_tx_hash"]; !ok {
			m["execution_tx_hash"] = null
		}
	}
	return json.Marshal(m)
}

func evidenceView(e *datastore.LifecycleEvidence) *Evidence {
	if e == nil {
		return nil
	}
	return &Evidence{Kind: e.Kind, Chain: e.Chain, Contract: e.Contract, Implementation: e.Implementation, BlockHeight: e.BlockHeight,
		BlockHash: e.BlockHash, TxHash: e.TxHash, ObservedAt: e.ObservedAt, Position: e.Position, Payload: e.Payload}
}

func destinationChain(d types.Direction) string {
	if d == types.DirectionWithdrawal {
		return "neo_n3"
	}
	return "neo_x"
}

// projector projects one request's operations. Coverage is read once per
// destination chain; claim-gap lookups run only for claimables that could
// otherwise be published as not executed.
type projector struct {
	store    *datastore.Store
	opStore  *datastore.OperationStore
	coverage map[string]*datastore.DestinationCoverage
	n3Claims []datastore.UnresolvedN3TokenClaim // read once per request, on first need
	n3Read   bool
	neoxGaps []datastore.NeoXClaimTraceGap // read once per request, on first need
	gapsRead bool
	now      time.Time // request time: reference for an open execution window
}

func (p *projector) coverageOf(chain string) (datastore.DestinationCoverage, error) {
	if c, ok := p.coverage[chain]; ok {
		return *c, nil
	}
	c, err := p.opStore.DestinationCoverage(chain)
	if err != nil {
		return c, err
	}
	p.coverage[chain] = &c
	return c, nil
}

func strPtr(s string) *string { return &s }

func (p *projector) project(op types.BridgeOperation) (Operation, error) {
	out := Operation{BridgeOperation: op, AmountFormat: types.AmountFormatFor(op.BridgeType, op.SourceChain, op.TokenContract, op.DestTokenContract)}
	// Coverage first: evidence commits with its checkpoint, so the lifecycle
	// read after it is at least as new, and a negative never outruns it.
	cov, err := p.coverageOf(destinationChain(op.Direction))
	if err != nil {
		return out, err
	}
	l, identified, err := p.opStore.LifecycleForOperation(&op)
	if err != nil {
		return out, err
	}
	if l == nil {
		l = &datastore.OperationLifecycle{}
	}
	if !identified {
		// Evidence may exist under the real token pair: absence proves nothing.
		cov = datastore.DestinationCoverage{Chain: cov.Chain, Reason: "operation has no lifecycle identity (token pair missing)"}
	}
	out.Lifecycle = LifecycleInfo{Settlement: evidenceView(l.Settlement), Distribution: evidenceView(l.Distribution), Claimable: evidenceView(l.Claimable),
		Claim: evidenceView(l.Claim), Execution: evidenceView(l.Execution), Coverage: cov, Unknown: []string{}}

	// Settlement: only destination arrival evidence, never legacy status or
	// synthetic directional state.
	switch {
	case l.Settlement != nil:
		at := l.Settlement.ObservedAt
		out.SettlementStatus, out.SettledAt, out.SettlementTxHash = strPtr("settled"), &at, strPtr(l.Settlement.TxHash)
	case cov.Proven:
		out.SettlementStatus = strPtr("not_settled")
	default:
		out.Lifecycle.Unknown = append(out.Lifecycle.Unknown, "settlementStatus")
	}

	if op.BridgeType == types.BridgeTypeMessage {
		out.Message = messageInfo(l, op.Direction)
		if l.MessagePayload != nil {
			b, err := datastore.MessagePayloadBytes(l.MessagePayload)
			if err != nil {
				return out, err
			}
			raw, ev := "0x"+hex.EncodeToString(b), evidenceView(l.MessagePayload)
			ev.Payload = nil
			out.Message.RawHex, out.Message.RawEvidence = &raw, ev
		} else {
			out.Lifecycle.Unknown = append(out.Lifecycle.Unknown, "message.raw_hex")
		}
	}
	executed := func(e *datastore.LifecycleEvidence) {
		out.ExecutionStatus, out.ExecutionTxHash = strPtr("executed"), strPtr(e.TxHash)
	}
	switch {
	case op.BridgeType == types.BridgeTypeMessage && l.Execution != nil:
		executed(l.Execution) // a failed target result is still executed
		if out.Message.Type == nil {
			out.Lifecycle.Unknown = append(out.Lifecycle.Unknown, "message.type")
		}
	case op.BridgeType == types.BridgeTypeMessage && (out.Message.Type == nil):
		out.Lifecycle.Unknown = append(out.Lifecycle.Unknown, "message.type", "executionStatus")
	case op.BridgeType == types.BridgeTypeMessage && *out.Message.Type != "execute":
		out.executionNotApplicable = true
	case op.BridgeType == types.BridgeTypeMessage:
		switch {
		case cov.Proven:
			out.ExecutionStatus = strPtr("not_executed")
		default:
			out.Lifecycle.Unknown = append(out.Lifecycle.Unknown, "executionStatus")
		}
	default: // native and token assets
		switch {
		case l.Claim != nil:
			executed(l.Claim)
		case l.Distribution != nil:
			executed(l.Distribution)
		case cov.Proven && l.Settlement == nil:
			out.ExecutionStatus = strPtr("not_executed") // not relayed yet
		case cov.Proven && l.Claimable != nil:
			unclaimed, err := p.claimCoverage(op, l, cov)
			if err != nil {
				return out, err
			}
			if unclaimed {
				out.ExecutionStatus = strPtr("not_executed")
			} else {
				out.Lifecycle.Unknown = append(out.Lifecycle.Unknown, "executionStatus")
			}
		default:
			out.Lifecycle.Unknown = append(out.Lifecycle.Unknown, "executionStatus")
		}
	}
	return out, p.executionAvailability(&out, op, l, cov)
}

// executionAvailability projects whether an executable message can still
// execute. Its deadline is the one the destination contract recorded for
// the message (stored by the deadline reader, never read here), and the
// contract rejects execution in a block whose time is after it. Expired
// therefore needs proof that no execution happened up to that block:
// coverage proven through a block after the deadline. The clock only keeps
// a window open.
func (p *projector) executionAvailability(out *Operation, op types.BridgeOperation, l *datastore.OperationLifecycle, cov datastore.DestinationCoverage) error {
	if op.BridgeType != types.BridgeTypeMessage || out.executionNotApplicable {
		out.ExecutionAvailability, out.deadlineNotApplicable = "not_applicable", true
		return nil
	}
	d, err := p.opStore.GetExecutionDeadline(op.Direction, op.Nonce)
	if err != nil {
		return err
	}
	if d != nil {
		at := d.Deadline
		out.ExecutionDeadline, out.Lifecycle.ExecutionDeadline = &at, d
	} else {
		out.Lifecycle.Unknown = append(out.Lifecycle.Unknown, "executionDeadline")
	}
	switch {
	case out.ExecutionStatus != nil && *out.ExecutionStatus == "executed":
		out.ExecutionAvailability = "executed"
	case out.ExecutionStatus == nil || l.Settlement == nil || d == nil || d.ExecutedAtRead:
		// Unknown execution, not arrived (no deadline yet), deadline not read,
		// or the contract reports an execution that is not indexed.
		out.ExecutionAvailability = "unknown"
	case cov.ProvenThroughTime != nil && cov.ProvenThroughTime.After(d.Deadline):
		out.ExecutionAvailability = "expired"
	case !p.now.After(d.Deadline):
		out.ExecutionAvailability = "open"
	default: // past the deadline, but coverage does not reach it yet
		out.ExecutionAvailability = "unknown"
	}
	return nil
}

// claimCoverage reports whether the absence of a claim after the claimable
// is proven: no unresolved claim of this operation and, for Neo X token
// claims (which emit no bridge event), no claim gap since the claimable.
func (p *projector) claimCoverage(op types.BridgeOperation, l *datastore.OperationLifecycle, cov datastore.DestinationCoverage) (bool, error) {
	h := l.Claimable.BlockHeight
	if cov.Chain == "neo_x" {
		if op.BridgeType != types.BridgeTypeToken {
			return true, nil // native claims emit NativeClaim / GasClaim
		}
		if !p.gapsRead {
			gaps, err := p.store.ListNeoXClaimTraceGaps()
			if err != nil {
				return false, err
			}
			p.neoxGaps, p.gapsRead = gaps, true
		}
		for _, g := range p.neoxGaps {
			if g.FromHeight <= cov.ProvenThrough && g.ToHeight >= h {
				return false, nil
			}
		}
		id := datastore.OperationIdentity{BridgeType: op.BridgeType, Direction: op.Direction, Nonce: op.Nonce,
			SourceToken: derefString(op.TokenContract), DestinationToken: derefString(op.DestTokenContract)}
		unresolved, err := p.store.NeoXTokenClaimUnresolved(id)
		return !unresolved, err
	}
	if op.BridgeType != types.BridgeTypeToken {
		return true, nil // N3 native claims carry their nonce
	}
	if !p.n3Read {
		claims, err := p.store.ListUnresolvedN3TokenClaims()
		if err != nil {
			return false, err
		}
		p.n3Claims, p.n3Read = claims, true
	}
	return !datastore.N3TokenClaimUnresolvedAfter(p.n3Claims, op.Nonce, derefString(op.DestTokenContract), h), nil
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// messageInfo reads the message type and metadata from the source
// MessageSend evidence, or else from the destination Store event. Store
// metadata is relayer-encoded, but the destination contract acts on its type
// (only executable messages can execute), so the type is authoritative; its
// sender byte order is not, and is dropped below.
func messageInfo(l *datastore.OperationLifecycle, dir types.Direction) *MessageInfo {
	info := &MessageInfo{}
	var raw, chain string
	if l.MessageTypeEvidence != nil {
		raw, chain, info.MetadataSource = payloadMetadata(l.MessageTypeEvidence.Payload), l.MessageTypeEvidence.Chain, "source"
		if l.MessageType != nil {
			t := *l.MessageType
			info.Type = &t
		}
	}
	if raw == "" && l.Settlement != nil {
		if m := payloadMetadata(l.Settlement.Payload); m != "" {
			raw, chain, info.MetadataSource = m, l.Settlement.Chain, "destination_store"
		}
	}
	if raw == "" {
		info.MetadataSource = ""
		return info
	}
	b, err := hex.DecodeString(strings.TrimPrefix(raw, "0x"))
	if err != nil {
		return info
	}
	info.MetadataHex = "0x" + hex.EncodeToString(b)
	var md *MessageMetadata
	var typ string
	// Events carry metadata in their own chain's encoding: ABI on Neo X
	// (MessageSend and Store alike), StdLib serialization on N3.
	if chain == "neo_x" {
		typ, md = decodeEVMMetadata(b)
	} else {
		typ, md = decodeN3Metadata(b)
	}
	if md != nil && info.MetadataSource != "source" {
		// Destination Store metadata was re-encoded off-chain by the relayer;
		// the sender's byte order there is unverified.
		md.Sender = ""
	}
	// The unit follows the origin chain, whichever chain encoded the bytes:
	// N3 sets milliseconds, Neo X seconds, and the relayer copies the value.
	if md != nil && md.Timestamp != nil && dir == types.DirectionDeposit {
		s := *md.Timestamp / 1000
		md.Timestamp = &s
	}
	info.Metadata = md
	if info.Type == nil && typ != "" {
		info.Type = &typ
	}
	return info
}

func payloadMetadata(payload json.RawMessage) string {
	var p struct {
		Metadata string `json:"metadata"`
		Store    *struct {
			Metadata string `json:"metadata"`
		} `json:"store"`
	}
	if json.Unmarshal(payload, &p) != nil {
		return ""
	}
	if p.Metadata != "" {
		return p.Metadata
	}
	if p.Store != nil {
		return p.Store.Metadata
	}
	return ""
}

var messageTypes = []string{"execute", "store", "return"}

// decodeEVMMetadata reads AMBTypes metadata: words type, timestamp, sender,
// then storeResult (executable) or relatedMessageNonce (result).
func decodeEVMMetadata(b []byte) (string, *MessageMetadata) {
	if len(b) < 96 || len(b)%32 != 0 {
		return "", nil
	}
	word := func(i int) *big.Int { return new(big.Int).SetBytes(b[32*i : 32*i+32]) }
	t := word(0)
	if !t.IsUint64() || t.Uint64() > 2 {
		return "", nil
	}
	md := &MessageMetadata{Sender: "0x" + hex.EncodeToString(b[64+12:96])}
	if ts := word(1); ts.IsUint64() {
		v := ts.Uint64()
		md.Timestamp = &v
	}
	typ := messageTypes[t.Uint64()]
	if len(b) >= 128 {
		switch typ {
		case "execute":
			v := word(3).Sign() != 0
			md.StoreResult = &v
		case "return":
			v := word(3).String()
			md.RelatedMessageNonce = &v
		}
	}
	return typ, md
}

// decodeN3Metadata reads StdLib-serialized NeoMetadata: [type, timestamp,
// sender, storeResult | initialMessageNonce].
func decodeN3Metadata(b []byte) (string, *MessageMetadata) {
	item, err := stackitem.Deserialize(b)
	if err != nil {
		return "", nil
	}
	arr, ok := item.Value().([]stackitem.Item)
	if !ok || len(arr) < 3 {
		return "", nil
	}
	t, err := arr[0].TryInteger()
	if err != nil || !t.IsUint64() || t.Uint64() > 2 {
		return "", nil
	}
	md := &MessageMetadata{}
	if ts, err := arr[1].TryInteger(); err == nil && ts.IsUint64() {
		v := ts.Uint64()
		md.Timestamp = &v
	}
	if sb, err := arr[2].TryBytes(); err == nil && len(sb) == 20 {
		if h, err := util.Uint160DecodeBytesBE(sb); err == nil {
			md.Sender = h.StringLE()
		}
	}
	typ := messageTypes[t.Uint64()]
	if len(arr) >= 4 {
		switch typ {
		case "execute":
			if v, err := arr[3].TryBool(); err == nil {
				md.StoreResult = &v
			}
		case "return":
			if v, err := arr[3].TryInteger(); err == nil {
				s := v.String()
				md.RelatedMessageNonce = &s
			}
		}
	}
	return typ, md
}

func (p *projector) projectAll(ops []types.BridgeOperation) ([]Operation, error) {
	out := make([]Operation, 0, len(ops))
	for _, op := range ops {
		v, err := p.project(op)
		if err != nil {
			return nil, fmt.Errorf("project %s %s %d: %w", op.BridgeType, op.Direction, op.Nonce, err)
		}
		out = append(out, v)
	}
	return out, nil
}

package datastore

import (
	"encoding/hex"
	"encoding/json"
	"math/big"
	"strings"

	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
)

// MessageMetadata is decoded AMB message metadata, as the contract wrote it
// (the timestamp in the origin chain's unit, the sender as encoded).
type MessageMetadata struct {
	Timestamp           *uint64 `json:"timestamp,omitempty"`
	Sender              string  `json:"sender,omitempty"`
	StoreResult         *bool   `json:"store_result,omitempty"`
	RelatedMessageNonce *string `json:"related_message_nonce,omitempty"`
}

// MessageMetadataBytes returns a message's raw metadata: from its source
// MessageSend evidence ("source"), or else from its destination Store event
// ("destination_store"), with the chain whose encoding it uses (ABI on Neo
// X, StdLib serialization on N3). Nil when neither carries metadata.
func MessageMetadataBytes(l *OperationLifecycle) (b []byte, chain, source string) {
	for _, c := range []struct {
		e      *LifecycleEvidence
		source string
	}{{l.MessageTypeEvidence, "source"}, {l.Settlement, "destination_store"}} {
		if c.e == nil {
			continue
		}
		raw := payloadMetadata(c.e.Payload)
		if raw == "" {
			continue
		}
		b, err := hex.DecodeString(strings.TrimPrefix(raw, "0x"))
		if err != nil {
			return nil, "", ""
		}
		return b, c.e.Chain, c.source
	}
	return nil, "", ""
}

// DecodeMessageMetadata decodes metadata in chain's encoding. The type is
// "execute", "store" or "return"; "" and nil when the bytes are not metadata.
func DecodeMessageMetadata(chain string, b []byte) (string, *MessageMetadata) {
	if chain == "neo_x" {
		return decodeEVMMetadata(b)
	}
	return decodeN3Metadata(b)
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

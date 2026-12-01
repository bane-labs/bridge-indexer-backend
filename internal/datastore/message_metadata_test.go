package datastore

import (
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
)

// N3 StdLib-serialized metadata (synthetic items) decodes to type,
// timestamp, LE script hash and storeResult / related nonce.
func TestN3MetadataDecoding(t *testing.T) {
	sender := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20}
	ser := func(items ...stackitem.Item) []byte {
		b, err := stackitem.Serialize(stackitem.NewArray(items))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	typ, m := decodeN3Metadata(ser(stackitem.Make(0), stackitem.Make(1_700_000_000), stackitem.NewByteArray(sender), stackitem.NewBool(true)))
	if typ != "execute" || *m.Timestamp != 1_700_000_000 || m.Sender != "14131211100f0e0d0c0b0a090807060504030201" || !*m.StoreResult {
		t.Fatalf("executable %s %+v", typ, m)
	}
	if typ, m := decodeN3Metadata(ser(stackitem.Make(1), stackitem.Make(5), stackitem.NewByteArray(sender))); typ != "store" || m.StoreResult != nil || m.RelatedMessageNonce != nil {
		t.Fatalf("store %s %+v", typ, m)
	}
	if typ, m := decodeN3Metadata(ser(stackitem.Make(2), stackitem.Make(5), stackitem.NewByteArray(sender), stackitem.Make(42))); typ != "return" || *m.RelatedMessageNonce != "42" {
		t.Fatalf("result %s %+v", typ, m)
	}
	if typ, m := decodeN3Metadata(ser(stackitem.Make(3), stackitem.Make(5), stackitem.NewByteArray(sender))); typ != "" || m != nil {
		t.Fatal("invalid type accepted")
	}
}

// Neo X ABI metadata (synthetic bytes) decodes to type, timestamp, sender
// and storeResult.
func TestEVMMetadataDecoding(t *testing.T) {
	word := func(v uint64) []byte {
		b := make([]byte, 32)
		for i := 0; i < 8; i++ {
			b[31-i] = byte(v >> (8 * i))
		}
		return b
	}
	sender := make([]byte, 32)
	copy(sender[12:], []byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd})
	md := append(append(append(word(0), word(1_700_000_000)...), sender...), word(1)...)
	typ, m := decodeEVMMetadata(md)
	if typ != "execute" || m == nil || *m.Timestamp != 1_700_000_000 || m.Sender != "0xaabbccddeeff00112233445566778899aabbccdd" || m.StoreResult == nil || !*m.StoreResult {
		t.Fatalf("decoded %s %+v", typ, m)
	}
	result := append(append(append(word(2), word(5)...), sender...), word(42)...)
	if typ, m := decodeEVMMetadata(result); typ != "return" || *m.RelatedMessageNonce != "42" {
		t.Fatalf("result %s %+v", typ, m)
	}
	if typ, m := decodeEVMMetadata(append(word(9), make([]byte, 64)...)); typ != "" || m != nil {
		t.Fatal("invalid type accepted")
	}
}

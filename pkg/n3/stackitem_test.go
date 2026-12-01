package n3

import (
	"math/big"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
)

func TestBool(t *testing.T) {
	for name, tc := range map[string]struct {
		item      stackitem.Item
		value, ok bool
	}{
		"Boolean true":  {stackitem.NewBool(true), true, true},
		"Boolean false": {stackitem.NewBool(false), false, true},
		"Integer 1":     {stackitem.Make(1), true, true},
		"Integer 0":     {stackitem.Make(0), false, true},
		"Integer 2":     {stackitem.Make(2), false, false},
		"Integer -1":    {stackitem.Make(-1), false, false},
		"Integer 2^64":  {stackitem.NewBigInteger(new(big.Int).Lsh(big.NewInt(1), 64)), false, false},
		"ByteString 1":  {stackitem.NewByteArray([]byte{1}), false, false},
		"empty bytes":   {stackitem.NewByteArray(nil), false, false},
		"Null":          {stackitem.Null{}, false, false},
		"Array":         {stackitem.NewArray([]stackitem.Item{stackitem.Make(0)}), false, false},
	} {
		if v, ok := Bool(tc.item); v != tc.value || ok != tc.ok {
			t.Errorf("%s: %v %v", name, v, ok)
		}
	}
}

func TestFields(t *testing.T) {
	two := []stackitem.Item{stackitem.Make(0), stackitem.Make(1)}
	if f, ok := Fields(stackitem.NewArray(two), 2); !ok || len(f) != 2 {
		t.Fatal("Array")
	}
	if _, ok := Fields(stackitem.NewStruct(two), 2); !ok {
		t.Fatal("Struct")
	}
	for name, it := range map[string]stackitem.Item{
		"too few":    stackitem.NewArray(two[:1]),
		"too many":   stackitem.NewArray(append(two, stackitem.Make(2))),
		"empty":      stackitem.NewArray(nil),
		"Null":       stackitem.Null{},
		"ByteString": stackitem.NewByteArray([]byte{0, 1}),
		"Map":        stackitem.NewMap(),
	} {
		if _, ok := Fields(it, 2); ok {
			t.Errorf("%s accepted", name)
		}
	}
}

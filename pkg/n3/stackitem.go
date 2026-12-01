package n3

import "github.com/nspcc-dev/neo-go/pkg/vm/stackitem"

// Bool decodes a boolean as N3 contracts return it: a Boolean, or an
// Integer 0 or 1. The deployed bridge contracts (NeoXBridge 3.0.0,
// MessageBridge 1.0.0) contain no PUSHT/PUSHF: their compiler pushes
// booleans as PUSH0/PUSH1, so struct fields hold Integer 0 or 1. Any other
// value is not a boolean (ok is false).
func Bool(it stackitem.Item) (value, ok bool) {
	switch it.Type() {
	case stackitem.BooleanT:
		v, err := it.TryBool()
		return v, err == nil
	case stackitem.IntegerT:
		i, err := it.TryInteger()
		if err != nil || !i.IsInt64() || i.Int64() < 0 || i.Int64() > 1 {
			return false, false
		}
		return i.Int64() == 1, true
	}
	return false, false
}

// Fields returns the fields of a contract struct result, which the deployed
// contracts return as an Array (built with PACK); a Struct is accepted too.
// It must have exactly n fields, so another layout is never misread.
func Fields(it stackitem.Item, n int) ([]stackitem.Item, bool) {
	if it.Type() != stackitem.ArrayT && it.Type() != stackitem.StructT {
		return nil, false
	}
	fields, ok := it.Value().([]stackitem.Item)
	if !ok || len(fields) != n {
		return nil, false
	}
	return fields, true
}

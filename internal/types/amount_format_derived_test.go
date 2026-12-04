package types

import "testing"

// A configured pair keeps its entry (with display precision); an unlisted
// pair uses the derived decimals, without display precision; otherwise nil.
func TestAmountFormatDerivedFallback(t *testing.T) {
	t.Cleanup(func() { SetTokenAmountDecimals(nil) })
	neo, xneo, a, b := "ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5", "c28736dc83f4fd43d6fb832fd93c3ee7bb26828f", "0xaa", "0xbb"
	if AmountFormatFor(BridgeTypeToken, "neo_n3", &a, &b) != nil {
		t.Fatal("derived without a source")
	}
	var calls [][3]string
	SetTokenAmountDecimals(func(src, s, d string) (int, bool) {
		calls = append(calls, [3]string{src, s, d})
		return 6, s == a
	})
	if f := AmountFormatFor(BridgeTypeToken, "neo_n3", &neo, &xneo); f == nil || f.AmountDecimals != 0 || f.DisplayPrecision == nil || len(calls) != 0 {
		t.Fatalf("configured pair: %+v %v", f, calls)
	}
	if f := AmountFormatFor(BridgeTypeToken, "neo_x", &a, &b); f == nil || f.AmountDecimals != 6 || f.DisplayPrecision != nil || calls[0] != [3]string{"neo_x", a, b} {
		t.Fatalf("derived pair: %+v %v", f, calls)
	}
	if f := AmountFormatFor(BridgeTypeToken, "neo_n3", &b, &a); f != nil {
		t.Fatalf("underivable pair: %+v", f)
	}
	if f := AmountFormatFor(BridgeTypeToken, "neo_n3", nil, &a); f != nil {
		t.Fatal("incomplete pair")
	}
}

package types

import "testing"

func TestAmountFormatFor(t *testing.T) {
	s := func(v string) *string { return &v }
	const (
		neoN3      = "ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5"
		neoX       = "0xc28736dc83f4fd43d6fb832Fd93c3eE7bB26828f" // Neo X sources are indexed in checksum form
		neoXDest   = "c28736dc83f4fd43d6fb832fd93c3ee7bb26828f"   // N3 sources store the Neo X destination bare and lowercase
		ndmemeN3   = "57d1761945697a2257be76b756dcc9c19b512ff1"
		ndmemeNeoX = "0xE816deE05cf6D0F2a57EB4C489241D8326B5d106"
	)
	cases := []struct {
		name      string
		bt        BridgeType
		srcChain  string
		src, dst  *string
		decimals  int
		precision *int // nil: absent
		absent    bool
	}{
		{name: "GAS deposit", bt: BridgeTypeNative, srcChain: "neo_n3", decimals: 8},
		{name: "GAS withdrawal", bt: BridgeTypeNative, srcChain: "neo_x", decimals: 8},
		{name: "NEO deposit", bt: BridgeTypeToken, srcChain: "neo_n3", src: s(neoN3), dst: s(neoXDest), decimals: 0, precision: intPtr(0)},
		{name: "NEO withdrawal", bt: BridgeTypeToken, srcChain: "neo_x", src: s(neoX), dst: s("0xEf4073A0F2b305a38EC4050e4d3d28bC40eA63F5"), decimals: 0, precision: intPtr(0)},
		{name: "NDMEME deposit", bt: BridgeTypeToken, srcChain: "neo_n3", src: s(ndmemeN3), dst: s(ndmemeNeoX), decimals: 8},
		{name: "NDMEME withdrawal", bt: BridgeTypeToken, srcChain: "neo_x", src: s(ndmemeNeoX), dst: s(ndmemeN3), decimals: 8},
		{name: "message", bt: BridgeTypeMessage, srcChain: "neo_n3", absent: true},
		{name: "legacy record without destination token", bt: BridgeTypeToken, srcChain: "neo_n3", src: s(neoN3), absent: true},
		{name: "unknown pair", bt: BridgeTypeToken, srcChain: "neo_n3", src: s(neoN3), dst: s(ndmemeNeoX), absent: true},
		{name: "pair from the wrong source chain", bt: BridgeTypeToken, srcChain: "neo_x", src: s(neoN3), dst: s(neoX), absent: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := AmountFormatFor(c.bt, c.srcChain, c.src, c.dst)
			if c.absent {
				if f != nil {
					t.Fatalf("want absent, got %+v", f)
				}
				return
			}
			if f == nil || f.AmountDecimals != c.decimals {
				t.Fatalf("want amount_decimals %d, got %+v", c.decimals, f)
			}
			if (c.precision == nil) != (f.DisplayPrecision == nil) || (c.precision != nil && *c.precision != *f.DisplayPrecision) {
				t.Fatalf("want display_precision %v, got %v", c.precision, f.DisplayPrecision)
			}
		})
	}
}

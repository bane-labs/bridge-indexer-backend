package bridgeconfig

import (
	"context"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

// The mainnet pairs' derived event decimals equal the configured amount
// formats (types/amount_format.go): NEO 0, NDMEME 8, in both directions.
func TestAmountDecimalsMainnet(t *testing.T) {
	f := loadFake(t)
	c := newTestCollector(f)
	if _, ok := c.AmountDecimals("neo_n3", n3NEO, neoXNEO); ok {
		t.Fatal("derived before the first refresh")
	}
	c.Refresh(context.Background())
	for _, tc := range []struct {
		src, a, b string
		want      int
	}{
		{"neo_n3", n3NEO, neoXNEO, 0}, {"neo_x", neoXNEO, n3NEO, 0},
		{"neo_n3", n3NDMEME, neoXNDMEME, 8}, {"neo_x", neoXNDMEME, n3NDMEME, 8},
		{"neo_n3", "ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5", "C28736DC83F4FD43D6FB832FD93C3EE7BB26828F", 0}, // as stored on operations
	} {
		if d, ok := c.AmountDecimals(tc.src, tc.a, tc.b); !ok || d != tc.want {
			t.Fatalf("%s %s/%s: %d %v", tc.src, tc.a, tc.b, d, ok)
		}
	}
	for _, tc := range [][3]string{
		{"neo_n3", n3NEO, neoXNDMEME}, // not a pair
		{"neo_x", n3NEO, neoXNEO},     // tokens on the wrong chains
		{"neo_n3", "unknown", neoXNEO},
	} {
		if _, ok := c.AmountDecimals(tc[0], tc[1], tc[2]); ok {
			t.Fatalf("derived for %v", tc)
		}
	}
}

// Synthetic: values that do not agree or are unknown derive nothing.
func TestAmountDecimalsRequiresAgreement(t *testing.T) {
	ndmeme := neoXKey(neoXBridge, selTokenBridges, common.HexToAddress(neoXNDMEME).Bytes())
	for name, edit := range map[string]func(f *fakeChains){
		"exponents disagree": func(f *fakeChains) {
			out := append([]byte{}, f.neoX[ndmeme].out...)
			copy(out[10*32:], word(9)) // decimal scaling exponent 9 instead of 10
			f.neoX[ndmeme] = neoXAnswer{out: out}
		},
		"names another token": func(f *fakeChains) {
			out := append([]byte{}, f.neoX[ndmeme].out...)
			copy(out[5*32+12:6*32], common.HexToAddress(n3NEO).Bytes())
			f.neoX[ndmeme] = neoXAnswer{out: out}
		},
		"decimals unknown": func(f *fakeChains) {
			f.neoX[neoXKey(neoXNDMEME, selDecimals)] = neoXAnswer{err: errDown}
		},
		"side unread": func(f *fakeChains) {
			f.neoX[ndmeme] = neoXAnswer{err: errDown}
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := loadFake(t)
			edit(f)
			c := newTestCollector(f)
			c.Refresh(context.Background())
			if d, ok := c.AmountDecimals("neo_n3", n3NDMEME, neoXNDMEME); ok {
				t.Fatalf("derived %d", d)
			}
			if d, ok := c.AmountDecimals("neo_n3", n3NEO, neoXNEO); !ok || d != 0 {
				t.Fatalf("other pair: %d %v", d, ok)
			}
		})
	}
}

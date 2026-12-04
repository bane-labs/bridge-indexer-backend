package types

import (
	"strings"
	"sync/atomic"
)

// AmountFormat describes how to render a bridge operation's raw amount.
type AmountFormat struct {
	// Decimals of the raw amount as emitted by the source event: the shared
	// (smaller) decimals of the pair. Decimal value = amount / 10^amount_decimals.
	AmountDecimals int `json:"amount_decimals" minimum:"0" validate:"required"`
	// Configured fractional digits to display: exactly this many (padded with
	// zeros, trailing zeros kept, no decimal point when 0), rounded half up.
	// Absent: not configured; show the exact value without rounding, trailing
	// fractional zeros and a bare decimal point trimmed.
	DisplayPrecision *int `json:"display_precision,omitempty" minimum:"0"`
}

// Mainnet token pairs by source chain, source token and destination token
// (lowercase, no 0x, N3 hashes in display order as stored). Event decimals
// are token decimals() minus each bridge's decimalScalingFactor, read from
// chain state; see docs/amount-format.md.
var tokenAmountFormats = map[string]AmountFormat{
	// NEO: N3 0 decimals, Neo X 18 with scaling factor 18.
	"neo_n3|ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5|c28736dc83f4fd43d6fb832fd93c3ee7bb26828f": {AmountDecimals: 0, DisplayPrecision: intPtr(0)},
	"neo_x|c28736dc83f4fd43d6fb832fd93c3ee7bb26828f|ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5":  {AmountDecimals: 0, DisplayPrecision: intPtr(0)},
	// NDMEME: N3 8 decimals, Neo X 18 with scaling factor 10. Display precision pending a decision.
	"neo_n3|57d1761945697a2257be76b756dcc9c19b512ff1|e816dee05cf6d0f2a57eb4c489241d8326b5d106": {AmountDecimals: 8},
	"neo_x|e816dee05cf6d0f2a57eb4c489241d8326b5d106|57d1761945697a2257be76b756dcc9c19b512ff1":  {AmountDecimals: 8},
}

// tokenAmountDecimals derives a token pair's event decimals for pairs not in
// tokenAmountFormats; unset until the server registers its source.
var tokenAmountDecimals atomic.Pointer[func(srcChain, srcToken, dstToken string) (int, bool)]

// SetTokenAmountDecimals registers how to derive the event decimals of a
// token pair that has no configured amount format. It must not call a chain:
// it runs on requests.
func SetTokenAmountDecimals(derive func(srcChain, srcToken, dstToken string) (int, bool)) {
	tokenAmountDecimals.Store(&derive)
}

// AmountFormatFor returns the amount format of one directional instance, or
// nil when it is unknown (messages, incomplete token pairs, or an unlisted
// pair whose decimals cannot be derived).
func AmountFormatFor(bt BridgeType, srcChain string, srcToken, dstToken *string) *AmountFormat {
	switch bt {
	case BridgeTypeNative:
		// GAS: N3 8 decimals, Neo X 18 with scaling factor 10, so events carry 8.
		// Display precision pending a decision.
		return &AmountFormat{AmountDecimals: 8}
	case BridgeTypeToken:
		if srcToken == nil || dstToken == nil {
			return nil
		}
		f, ok := tokenAmountFormats[srcChain+"|"+tokenKey(*srcToken)+"|"+tokenKey(*dstToken)]
		if ok {
			return &f
		}
		// Unlisted pair (e.g. newly registered): derived from contract-read
		// state when available, without display precision.
		if derive := tokenAmountDecimals.Load(); derive != nil && *derive != nil {
			if d, ok := (*derive)(srcChain, *srcToken, *dstToken); ok {
				return &AmountFormat{AmountDecimals: d}
			}
		}
		return nil
	}
	return nil
}

func tokenKey(t string) string {
	return strings.TrimPrefix(strings.ToLower(strings.TrimSpace(t)), "0x")
}

func intPtr(v int) *int { return &v }

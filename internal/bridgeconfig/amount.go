package bridgeconfig

import "strings"

// AmountDecimals derives the event decimals of a token pair from the latest
// snapshot: each side's token decimals() minus its decimal scaling
// exponent. Both sides must name each other and agree; otherwise ok is
// false. The exponent has no setter and token decimals do not change, so
// the last good values serve. srcChain says which token is the N3 one. No
// chain call is made.
func (c *Collector) AmountDecimals(srcChain, srcToken, dstToken string) (int, bool) {
	n3, x := srcToken, dstToken
	if srcChain == "neo_x" {
		n3, x = dstToken, srcToken
	}
	for _, p := range c.snap.Load().Token.Pairs {
		sn, sx := p.NeoN3, p.NeoX
		if sn == nil || sx == nil || !sameToken(sn.Token, n3) || !sameToken(sx.Token, x) {
			continue
		}
		if sn.Config == nil || sx.Config == nil || !sameToken(sn.Config.CounterpartToken, x) || !sameToken(sx.Config.CounterpartToken, n3) ||
			sn.Metadata.Decimals == nil || sx.Metadata.Decimals == nil {
			return 0, false
		}
		d := *sn.Metadata.Decimals - int(sn.Config.DecimalScalingExponent)
		if d < 0 || d != *sx.Metadata.Decimals-int(sx.Config.DecimalScalingExponent) {
			return 0, false
		}
		return d, true
	}
	return 0, false
}

func sameToken(a, b string) bool {
	norm := func(s string) string { return strings.TrimPrefix(strings.ToLower(strings.TrimSpace(s)), "0x") }
	return norm(a) != "" && norm(a) == norm(b)
}

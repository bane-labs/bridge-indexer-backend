package monitor

import (
	"bytes"
	"encoding/hex"
	"log/slog"
	"sort"
	"strings"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// SyncComputer derives per-instance directional sync from persisted bridge state.
type SyncComputer struct {
	bridgeStateStore *datastore.BridgeStateStore
	logger           *slog.Logger
	// tokenPairs returns the latest contract-read token pairs (GET
	// /bridges/config, #72); nil: none.
	tokenPairs func() []types.TokenPair
}

// SetTokenPairs sets the contract-read token pairs that complete token
// sides without stored state. It must not call a chain: it runs on requests.
func (s *SyncComputer) SetTokenPairs(pairs func() []types.TokenPair) { s.tokenPairs = pairs }

func NewSyncComputer(bridgeStateStore *datastore.BridgeStateStore, logger *slog.Logger) *SyncComputer {
	return &SyncComputer{
		bridgeStateStore: bridgeStateStore,
		logger:           logger,
	}
}

func (s *SyncComputer) ComputeAll() ([]types.DirectionalInstanceSync, error) {
	states, err := s.bridgeStateStore.ListBridgeStates()
	if err != nil {
		return nil, err
	}
	if s.tokenPairs != nil {
		states = withContractInitialSides(states, s.tokenPairs())
	}

	result := make([]types.DirectionalInstanceSync, 0, len(states))
	for i := range states {
		result = append(result, s.computeOne(states[i]))
	}
	sort.Slice(result, func(i, j int) bool {
		return result[i].ID < result[j].ID
	})
	return result, nil
}

func (s *SyncComputer) computeOne(state types.DirectionalBridgeState) types.DirectionalInstanceSync {
	out := types.DirectionalInstanceSync{
		ID:         state.InstanceID,
		BridgeType: state.BridgeType,
		SrcChain:   state.SrcChain,
		DstChain:   state.DstChain,
		SrcToken:   state.SrcToken,
		DstToken:   state.DstToken,
	}
	out.AmountFormat = types.AmountFormatFor(state.BridgeType, state.SrcChain, state.SrcToken, state.DstToken)

	if src := state.SourceState; src != nil {
		out.SrcNonce = &src.Nonce
		out.SrcRoot = src.Root
		// Older message deposit source states mirrored from Neo X predate the
		// persisted synthetic marker: block 0, no transaction, Neo X time.
		mirrored := state.InstanceID == "message|neo_n3->neo_x" || state.BridgeType == types.BridgeTypeMessage && state.SrcChain == "neo_n3"
		out.SrcSynthetic = src.Synthetic || mirrored && src.TxHash == "" && src.BlockNumber == 0
		if !out.SrcSynthetic {
			out.SrcInitial, out.SrcInitialEvidence = src.Initial, initialEvidence(src)
		}
		if !out.SrcSynthetic && !src.ContractRead {
			out.SrcBlockNumber = &src.BlockNumber
			if !src.ObservedAt.IsZero() {
				out.SrcObservedAt = &src.ObservedAt
			}
		}
	}
	if dst := state.DestState; dst != nil {
		out.DstNonce = &dst.Nonce
		out.DstRoot = dst.Root
		// Older mirrored message states predate the persisted synthetic marker.
		src := state.SourceState
		out.DstSynthetic = dst.Synthetic || (state.BridgeType == types.BridgeTypeMessage &&
			state.SrcChain == "neo_x" && src != nil && dst.TxHash != "" &&
			dst.TxHash == src.TxHash && dst.BlockNumber == src.BlockNumber &&
			dst.Nonce == src.Nonce)
		if !out.DstSynthetic {
			out.DstInitial, out.DstInitialEvidence = dst.Initial, initialEvidence(dst)
		}
		if !out.DstSynthetic && !dst.ContractRead {
			out.DstBlockNumber = &dst.BlockNumber
			if !dst.ObservedAt.IsZero() {
				out.DstObservedAt = &dst.ObservedAt
			}
		}
	}
	// Synthetic destination bookkeeping is not an observed arrival: it never
	// makes a direction synced (or relayed at all).
	if state.SourceState == nil || state.DestState == nil || out.DstSynthetic {
		out.Status = types.DirectionalSyncStatusUnknown
		out.Reason = types.DirectionalSyncReasonMissingState
		return out
	}

	srcNonce := state.SourceState.Nonce
	dstNonce := state.DestState.Nonce
	delta := int64(srcNonce) - int64(dstNonce)
	out.DeltaNonce = &delta

	switch {
	case srcNonce == dstNonce && rootsEqual(state.SourceState.Root, state.DestState.Root):
		out.Status = types.DirectionalSyncStatusSynced
		out.Reason = types.DirectionalSyncReasonSynced
	case srcNonce > dstNonce:
		out.Status = types.DirectionalSyncStatusSourceAhead
		out.Reason = types.DirectionalSyncReasonSourceNonceGreater
	case srcNonce == dstNonce && (state.SourceState.Root == nil) != (state.DestState.Root == nil):
		out.Status = types.DirectionalSyncStatusUnknown
		out.Reason = types.DirectionalSyncReasonMissingRootAtEqualNonce
	case srcNonce == dstNonce:
		out.Status = types.DirectionalSyncStatusRootMismatch
		out.Reason = types.DirectionalSyncReasonRootMismatchAtEqualNonce
	default:
		// Destination should not be ahead. Mark unknown and log invariant.
		out.Status = types.DirectionalSyncStatusUnknown
		out.Reason = types.DirectionalSyncReasonInvariantViolation
		if s.logger != nil {
			s.logger.Warn(
				"Directional sync invariant violated: destination nonce ahead",
				"instance_id", state.InstanceID,
				"src_nonce", srcNonce,
				"dst_nonce", dstNonce,
			)
		}
	}
	return out
}

func rootsEqual(a, b *string) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	// Historical records use both prefixed and unprefixed hex. Compare root
	// bytes when possible without rewriting persisted source observations.
	first, firstErr := hex.DecodeString(strings.TrimPrefix(strings.TrimPrefix(*a, "0x"), "0X"))
	second, secondErr := hex.DecodeString(strings.TrimPrefix(strings.TrimPrefix(*b, "0x"), "0X"))
	if firstErr == nil && secondErr == nil {
		return bytes.Equal(first, second)
	}
	return *a == *b
}

func initialEvidence(cs *types.ChainState) string {
	switch {
	case !cs.Initial:
		return ""
	case cs.ContractRead:
		return "contract_state"
	}
	return "registration_event"
}

// withContractInitialSides completes token instances from contract-read
// state (#72), for registrations no indexed event covers (e.g. indexed
// before #69).
//
// A pair whose identity is known is always listed: both sides' last-read
// configurations name each other, which registration fixes. A side with no
// stored state is filled (confirmed) only from the pair's latest read when
// that read is consistent (both sides fresh in their chain's latest refresh
// and naming each other) and the side's own token bridge state reads nonce 0
// with the zero root, as registerToken set it. Otherwise it stays missing,
// so a stale or failed read leaves the direction unknown (MISSING_STATE)
// instead of hiding the pair or confirming anything. Stored sides are never
// replaced, and nothing is written.
func withContractInitialSides(states []types.DirectionalBridgeState, pairs []types.TokenPair) []types.DirectionalBridgeState {
	norm := func(t string) string { return strings.ToLower(strings.TrimPrefix(strings.TrimSpace(t), "0x")) }
	index := map[string]int{}
	for i := range states {
		index[states[i].InstanceID] = i
	}
	for _, p := range pairs {
		n3, x := p.NeoN3, p.NeoX
		if n3 == nil || x == nil || n3.Config == nil || x.Config == nil ||
			norm(n3.Config.CounterpartToken) != norm(x.Token) || norm(x.Config.CounterpartToken) != norm(n3.Token) {
			continue // identity not known
		}
		confirmed := p.Consistency == "consistent" && n3.Read.Status == "fresh" && x.Read.Status == "fresh" &&
			n3.ContractState != nil && x.ContractState != nil
		var n3State types.TokenN3State
		var xState types.NeoXBridgeState
		if confirmed {
			n3State, xState = *n3.ContractState, *x.ContractState
		}
		n3Token, xToken := norm(n3.Token), norm(x.Token)
		for _, d := range []struct {
			src, dst, srcToken, dstToken string
			srcState, dstState           types.ContractChainState
		}{
			// N3 deposit state: outgoing; Neo X deposit state: incoming.
			{"neo_n3", "neo_x", n3Token, xToken, n3State.DepositState, xState.DepositState},
			// Neo X withdrawal state: outgoing; N3 withdrawal state: incoming.
			{"neo_x", "neo_n3", xToken, n3Token, xState.WithdrawalState, n3State.WithdrawalState},
		} {
			id := datastore.BuildInstanceID(string(types.BridgeTypeToken), d.src, d.dst, &d.srcToken, &d.dstToken)
			i, ok := index[id]
			if !ok {
				srcToken, dstToken := d.srcToken, d.dstToken
				states = append(states, types.DirectionalBridgeState{InstanceID: id, BridgeType: types.BridgeTypeToken,
					SrcChain: d.src, DstChain: d.dst, SrcToken: &srcToken, DstToken: &dstToken})
				i = len(states) - 1
				index[id] = i
			}
			if states[i].SourceState == nil && confirmed && untouched(d.srcState) {
				states[i].SourceState = contractInitial()
			}
			if states[i].DestState == nil && confirmed && untouched(d.dstState) {
				states[i].DestState = contractInitial()
			}
		}
	}
	return states
}

// untouched reports a token bridge state as registerToken set it.
func untouched(cs types.ContractChainState) bool {
	root, err := hex.DecodeString(strings.TrimPrefix(cs.Root, "0x"))
	return err == nil && cs.Nonce == 0 && len(root) == 32 && bytes.Equal(root, make([]byte, 32))
}

func contractInitial() *types.ChainState {
	root := strings.Repeat("0", 64)
	return &types.ChainState{Initial: true, ContractRead: true, Nonce: 0, Root: &root}
}

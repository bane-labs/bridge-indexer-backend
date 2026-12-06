package types

import "time"

// DirectionalSyncStatus describes source/destination sync state per directional instance.
type DirectionalSyncStatus string

const (
	DirectionalSyncStatusSynced       DirectionalSyncStatus = "synced"
	DirectionalSyncStatusSourceAhead  DirectionalSyncStatus = "source_ahead"
	DirectionalSyncStatusRootMismatch DirectionalSyncStatus = "root_mismatch"
	DirectionalSyncStatusUnknown      DirectionalSyncStatus = "unknown"
)

// DirectionalSyncReason provides machine-readable reasons for status derivation.
type DirectionalSyncReason string

const (
	DirectionalSyncReasonSynced                   DirectionalSyncReason = "SYNCED"
	DirectionalSyncReasonSourceNonceGreater       DirectionalSyncReason = "SOURCE_NONCE_GREATER_THAN_DESTINATION"
	DirectionalSyncReasonRootMismatchAtEqualNonce DirectionalSyncReason = "ROOT_MISMATCH_AT_EQUAL_NONCE"
	DirectionalSyncReasonMissingState             DirectionalSyncReason = "MISSING_STATE"
	DirectionalSyncReasonInvariantViolation       DirectionalSyncReason = "INVARIANT_VIOLATION"
	// Equal nonces, but one side has no root: the roots cannot be compared.
	DirectionalSyncReasonMissingRootAtEqualNonce DirectionalSyncReason = "MISSING_ROOT_AT_EQUAL_NONCE"
)

// DirectionalInstanceSync contains derived sync for a single directional bridge instance.
type DirectionalInstanceSync struct {
	ID         string     `json:"id"`
	BridgeType BridgeType `json:"bridge_type"`
	SrcChain   string     `json:"src_chain"`
	DstChain   string     `json:"dst_chain"`
	SrcToken   *string    `json:"src_token,omitempty"`
	DstToken   *string    `json:"dst_token,omitempty"`
	// Present for token bridge instances when the server can resolve symbol() via RPC.
	SrcTokenSymbol *string               `json:"src_token_symbol,omitempty"`
	DstTokenSymbol *string               `json:"dst_token_symbol,omitempty"`
	Status         DirectionalSyncStatus `json:"status"`
	DeltaNonce     *int64                `json:"delta_nonce,omitempty"`
	SrcNonce       *uint64               `json:"src_nonce,omitempty"`
	DstNonce       *uint64               `json:"dst_nonce,omitempty"`
	SrcRoot        *string               `json:"src_root,omitempty"`
	DstRoot        *string               `json:"dst_root,omitempty"`
	// The source state is bookkeeping without an observed source request
	// (e.g. mirrored from the destination): src_block_number and
	// src_observed_at are absent, not zero.
	SrcSynthetic bool `json:"src_synthetic,omitempty"`
	// The destination state is bookkeeping without an observed arrival (a
	// Neo X to N3 store-only or result message's own send, stored by a
	// version before #54): dst_block_number and dst_observed_at are absent,
	// and the status is unknown (MISSING_STATE), never synced.
	DstSynthetic bool `json:"dst_synthetic,omitempty"`
	// The source / destination state is the one the token's registration
	// initialised (nonce 0, zero root): no request (source) or relay
	// (destination) has happened on that side yet. The first transfer clears
	// it. *_initial_evidence says how it is known.
	SrcInitial bool `json:"src_initial,omitempty"`
	DstInitial bool `json:"dst_initial,omitempty"`
	// Present only with *_initial. registration_event: the side's indexed
	// TokenRegister (#69); *_block_number and *_observed_at are the
	// registration transaction's on that side's chain. contract_state: no
	// registration event is indexed for the side, and the latest fresh,
	// consistent read of both token bridges (GET /bridges/config) shows it
	// at nonce 0 with the zero root (#72); the registration's block and time
	// are unknown, so *_block_number and *_observed_at are absent.
	SrcInitialEvidence string `json:"src_initial_evidence,omitempty" enums:"registration_event,contract_state"`
	DstInitialEvidence string `json:"dst_initial_evidence,omitempty" enums:"registration_event,contract_state"`
	// Side metadata is present only when the corresponding state has been observed.
	SrcBlockNumber *uint64               `json:"src_block_number,omitempty"`
	DstBlockNumber *uint64               `json:"dst_block_number,omitempty"`
	SrcObservedAt  *time.Time            `json:"src_observed_at,omitempty" format:"date-time"`
	DstObservedAt  *time.Time            `json:"dst_observed_at,omitempty" format:"date-time"`
	Reason         DirectionalSyncReason `json:"reason"`
	// How to render this instance's raw operation amounts. Absent: unknown.
	AmountFormat *AmountFormat `json:"amount_format,omitempty"`
}

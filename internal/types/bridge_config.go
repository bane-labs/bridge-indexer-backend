package types

import "time"

// BridgeConfig is GET /bridges/config: the bridge contracts' configuration
// and the contract-read state their configuration getters return, on both
// chains (#63). It is a snapshot a scheduled collector refreshes; requests
// never call a chain. Contract-read state is not indexed state. It is used
// only to confirm unused registered token sides in /sync/instances and
// /health (#72), and to derive amount formats of unlisted token pairs in
// /operations and /sync/instances (#68).
type BridgeConfig struct {
	APIVersion             string               `json:"api_version" enums:"v1"`
	RefreshIntervalSeconds int                  `json:"refresh_interval_seconds"`
	Chains                 BridgeConfigChains   `json:"chains"`
	Native                 NativeBridgeConfigs  `json:"native"`
	Message                MessageBridgeConfigs `json:"message"`
	Token                  TokenBridgeConfigs   `json:"token"`
}

// BridgeConfigChains is the latest refresh of each chain.
type BridgeConfigChains struct {
	NeoN3 ChainRefresh `json:"neo_n3"`
	NeoX  ChainRefresh `json:"neo_x"`
}

// ChainRefresh describes the latest refresh of one chain.
type ChainRefresh struct {
	// Start of the latest refresh attempt; null before the first.
	LastAttemptAt *time.Time `json:"last_attempt_at" format:"date-time" extensions:"x-nullable"`
	// Last refresh in which every section of this chain was read; null
	// before the first.
	LastCompleteSuccessAt *time.Time `json:"last_complete_success_at" format:"date-time" extensions:"x-nullable"`
	// Chain position of the latest attempt; null when unknown.
	AsOf *ReadPosition `json:"as_of" extensions:"x-nullable"`
}

// ConfigRead is the provenance of one section's values.
type ConfigRead struct {
	// fresh: read in this chain's latest refresh. stale: the latest refresh
	// failed for this section; the values are the last good ones.
	// unavailable: never read successfully; no values. pending: no refresh
	// has run yet.
	Status string `json:"status" enums:"fresh,stale,unavailable,pending"`
	// Latest refresh attempt of this section; null when pending.
	LastAttemptAt *time.Time `json:"last_attempt_at" format:"date-time" extensions:"x-nullable"`
	// When the values shown were read; null when there are none.
	LastSuccessAt *time.Time `json:"last_success_at" format:"date-time" extensions:"x-nullable"`
	// Why the latest attempt failed; never RPC text. Absent when fresh or
	// pending. discovery_incomplete: registries only, see discovery_error.
	Error string `json:"error,omitempty" enums:"rpc_error,reverted,fault,decode_error,height_unavailable,discovery_incomplete"`
	// Chain position of the values shown; null when there are none.
	AsOf *ReadPosition `json:"as_of" extensions:"x-nullable"`
}

// ReadPosition is where values were read. Neo X: every call of the refresh
// ran at exactly this block. Neo N3: invocations ran on the latest state when
// made, at this height or a later one (the lowest height of the configured
// N3 endpoints before the refresh).
type ReadPosition struct {
	Chain      string `json:"chain" enums:"neo_n3,neo_x"`
	Height     uint64 `json:"height"`
	HeightKind string `json:"height_kind" enums:"block,at_least"`
}

// Amount is an exact on-chain amount with its asset.
type Amount struct {
	// Exact base-10 integer as the contract stores it; never rounded.
	Raw   string   `json:"raw"`
	Asset AssetRef `json:"asset"`
	// Decimals of the asset; null when its metadata is unknown.
	Decimals *int `json:"decimals" extensions:"x-nullable"`
}

// AssetRef identifies an asset by chain and contract. A symbol never
// identifies an asset.
type AssetRef struct {
	Chain string `json:"chain" enums:"neo_n3,neo_x"`
	// native_coin: Neo X's native GAS, which has no contract.
	Kind string `json:"kind" enums:"nep17,erc20,native_coin"`
	// N3 script hash in display order (0x…) or Neo X checksummed address;
	// null only for native_coin.
	Contract *string `json:"contract" extensions:"x-nullable"`
	// Display only; null when unknown.
	Symbol *string `json:"symbol" extensions:"x-nullable"`
}

// ContractChainState is a nonce and root as the contract stores them.
type ContractChainState struct {
	Nonce uint64 `json:"nonce"`
	// 32-byte root, 0x-prefixed hex, bytes as stored.
	Root string `json:"root"`
}

// ExecutionWindow is a message execution window in the chain's own unit.
type ExecutionWindow struct {
	// Exact integer.
	Value string `json:"value"`
	Unit  string `json:"unit" enums:"milliseconds,seconds"`
}

// NativeBridgeConfigs holds the native (GAS) bridge on each chain.
type NativeBridgeConfigs struct {
	NeoN3 NativeN3Section   `json:"neo_n3"`
	NeoX  NativeNeoXSection `json:"neo_x"`
}

// NativeN3Section is N3 getNativeBridge. Config and state are null unless
// the section was read at least once.
type NativeN3Section struct {
	Contract      string          `json:"contract"`
	Read          ConfigRead      `json:"read"`
	Config        *NativeN3Config `json:"config" extensions:"x-nullable"`
	ContractState *NativeN3State  `json:"contract_state" extensions:"x-nullable"`
}

// NativeN3Config applies to N3 → Neo X deposits made on N3, and to the
// Neo X → N3 withdrawals relayed into N3.
type NativeN3Config struct {
	// Fee per N3 → Neo X deposit, paid in N3 GAS.
	DepositFee Amount `json:"deposit_fee"`
	// Per-deposit limits in native_token units, before scaling.
	MinDeposit Amount `json:"min_deposit"`
	MaxDeposit Amount `json:"max_deposit"`
	// Cap on contract_state.total_deposited.
	MaxTotalDeposited Amount `json:"max_total_deposited"`
	// Withdrawals per relayed batch arriving on N3.
	MaxWithdrawalsPerBatch uint64 `json:"max_withdrawals_per_batch"`
	// N3 token bridged as native (script hash).
	NativeToken string `json:"native_token"`
	// decimalScalingFactor: a base-10 exponent, not a multiplier. An amount
	// on this chain is the shared event amount × 10^exponent.
	DecimalScalingExponent uint64 `json:"decimal_scaling_exponent"`
}

// NativeN3State is the contract-read state of the N3 native bridge.
type NativeN3State struct {
	Paused         bool   `json:"paused"`
	TotalDeposited Amount `json:"total_deposited"`
	// Outgoing: deposits requested on N3.
	DepositState ContractChainState `json:"deposit_state"`
	// Incoming: withdrawals relayed from Neo X.
	WithdrawalState ContractChainState `json:"withdrawal_state"`
}

// NativeNeoXSection is Neo X nativeBridge().
type NativeNeoXSection struct {
	Contract      string            `json:"contract"`
	Read          ConfigRead        `json:"read"`
	Config        *NativeNeoXConfig `json:"config" extensions:"x-nullable"`
	ContractState *NeoXBridgeState  `json:"contract_state" extensions:"x-nullable"`
}

// NativeNeoXConfig applies to Neo X → N3 withdrawals made on Neo X, and to
// the N3 → Neo X deposits relayed into Neo X.
type NativeNeoXConfig struct {
	// Fee per Neo X → N3 withdrawal, in native GAS.
	WithdrawalFee Amount `json:"withdrawal_fee"`
	// Per-withdrawal limits in native GAS, before scaling; a withdrawal must
	// also be a multiple of 10^decimal_scaling_exponent.
	MinWithdrawal Amount `json:"min_withdrawal"`
	MaxWithdrawal Amount `json:"max_withdrawal"`
	// Deposits per relayed batch arriving on Neo X.
	MaxDepositsPerBatch uint64 `json:"max_deposits_per_batch"`
	// decimalScalingFactor: a base-10 exponent, not a multiplier.
	DecimalScalingExponent uint64 `json:"decimal_scaling_exponent"`
}

// NeoXBridgeState is the contract-read state of a Neo X native or token bridge.
type NeoXBridgeState struct {
	Paused bool `json:"paused"`
	// Incoming: deposits relayed from N3.
	DepositState ContractChainState `json:"deposit_state"`
	// Outgoing: withdrawals requested on Neo X.
	WithdrawalState ContractChainState `json:"withdrawal_state"`
}

// MessageBridgeConfigs holds the message bridge on each chain.
type MessageBridgeConfigs struct {
	NeoN3 MessageN3Section   `json:"neo_n3"`
	NeoX  MessageNeoXSection `json:"neo_x"`
}

// MessageConfig is a message bridge's configuration. The execution window
// is the current setting, for messages stored after it was set; each
// message's recorded deadline (executionDeadline on the operation) stays
// authoritative.
type MessageConfig struct {
	// Fee per message sent from this chain: N3 GAS, or native GAS on Neo X.
	SendingFee          Amount `json:"sending_fee"`
	MaxMessageSizeBytes uint64 `json:"max_message_size_bytes"`
	// Messages per relayed batch arriving on this chain.
	MaxMessagesPerBatch uint64 `json:"max_messages_per_batch"`
	// N3 script hash or Neo X address.
	ExecutionManager string          `json:"execution_manager"`
	ExecutionWindow  ExecutionWindow `json:"execution_window"`
}

// MessageN3Section is N3 getMessageBridge.
type MessageN3Section struct {
	Contract      string          `json:"contract"`
	Read          ConfigRead      `json:"read"`
	Config        *MessageConfig  `json:"config" extensions:"x-nullable"`
	ContractState *MessageN3State `json:"contract_state" extensions:"x-nullable"`
}

// MessageN3State is the contract-read state of the N3 message bridge:
// getMessageBridge and the three pause getters, read together as one section.
// The flags are independent; /health stays the pause assessment.
type MessageN3State struct {
	// isPaused(): no message can be sent, stored (arrive from Neo X) or
	// executed on N3.
	Paused bool `json:"paused"`
	// sendingIsPaused(): no message can be sent from N3.
	SendingPaused bool `json:"sending_paused"`
	// executingIsPaused(): messages arrived on N3 cannot be executed. Not a
	// relay pause: arrival (storeMessages) is governed by paused.
	ExecutingPaused bool `json:"executing_paused"`
	// Outgoing: messages sent from N3.
	NeoToEvmState ContractChainState `json:"neo_to_evm_state"`
	// Incoming: messages relayed from Neo X.
	EvmToNeoState ContractChainState `json:"evm_to_neo_state"`
}

// MessageNeoXSection is Neo X messageBridgeState() and executionManager().
type MessageNeoXSection struct {
	Contract      string            `json:"contract"`
	Read          ConfigRead        `json:"read"`
	Config        *MessageConfig    `json:"config" extensions:"x-nullable"`
	ContractState *MessageNeoXState `json:"contract_state" extensions:"x-nullable"`
}

// MessageNeoXState is the contract-read state of the Neo X message bridge.
type MessageNeoXState struct {
	// The paused field (messageBridgePaused()): no message can be sent or
	// stored (arrive from N3) on Neo X. Execution is governed by
	// executing_paused alone.
	Paused bool `json:"paused"`
	// The sendingPaused field: no message can be sent from Neo X.
	SendingPaused bool `json:"sending_paused"`
	// The executingPaused field: messages arrived on Neo X cannot be
	// executed. Not a relay pause.
	ExecutingPaused bool `json:"executing_paused"`
	// Incoming: messages relayed from N3.
	NeoToEvmState ContractChainState `json:"neo_to_evm_state"`
	// Outgoing: messages sent from Neo X.
	EvmToNeoState ContractChainState `json:"evm_to_neo_state"`
}

// TokenBridgeConfigs holds both token registries and every pair either names.
type TokenBridgeConfigs struct {
	Registries TokenRegistries `json:"registries"`
	Pairs      []TokenPair     `json:"pairs"`
}

// TokenRegistries holds each chain's token registry.
type TokenRegistries struct {
	NeoN3 TokenRegistry `json:"neo_n3"`
	NeoX  TokenRegistry `json:"neo_x"`
}

// TokenRegistry is a chain's registered tokens.
type TokenRegistry struct {
	Contract string     `json:"contract"`
	Read     ConfigRead `json:"read"`
	// Latest discovery. complete: the verified end was reached (N3: the
	// whole list in one call; Neo X: a revert with empty data at the next
	// index), and tokens is that list. incomplete: see discovery_error; the
	// read is then stale or unavailable and tokens is the last complete list.
	// Absent while pending.
	Discovery string `json:"discovery,omitempty" enums:"complete,incomplete"`
	// Why discovery is incomplete. An RPC failure or unexpected revert is
	// never taken as the end of the registry.
	DiscoveryError string `json:"discovery_error,omitempty" enums:"rpc_error,reverted_unexpected,decode_error,bound_reached"`
	// Registered tokens of the values shown (N3 script hashes or Neo X
	// addresses).
	Tokens []string `json:"tokens"`
	// At most this many tokens are enumerated.
	Bound int `json:"bound"`
}

// TokenPair is one (N3 token, Neo X token) pair named by either registry.
type TokenPair struct {
	// The exact pair: N3 script hash and Neo X address. Null when not known:
	// the side naming it has never been read.
	NeoN3Token *string `json:"neo_n3_token" extensions:"x-nullable"`
	NeoXToken  *string `json:"neo_x_token" extensions:"x-nullable"`
	// consistent: both sides fresh and naming each other. mismatch: both
	// fresh, one names a different counterpart. one_sided: one side fresh,
	// and the other chain's fresh complete registry lacks its counterpart.
	// unknown: anything else (a stale or unavailable side, an incomplete
	// registry). Stale and fresh values never confirm a pair.
	Consistency       string `json:"consistency" enums:"consistent,mismatch,one_sided,unknown"`
	ConsistencyReason string `json:"consistency_reason"`
	// Null when that chain does not register this side (or is not known to).
	NeoN3 *TokenN3Side   `json:"neo_n3" extensions:"x-nullable"`
	NeoX  *TokenNeoXSide `json:"neo_x" extensions:"x-nullable"`
}

// TokenMetadata is a token's symbol() and decimals(), read once per
// process; each is null until read. read_at is when the latest of the two
// was read.
type TokenMetadata struct {
	Symbol   *string    `json:"symbol" extensions:"x-nullable"`
	Decimals *int       `json:"decimals" extensions:"x-nullable"`
	ReadAt   *time.Time `json:"read_at" format:"date-time" extensions:"x-nullable"`
}

// TokenN3Side is N3 getTokenBridge(token).
type TokenN3Side struct {
	Token         string         `json:"token"`
	Read          ConfigRead     `json:"read"`
	Metadata      TokenMetadata  `json:"metadata"`
	Config        *TokenN3Config `json:"config" extensions:"x-nullable"`
	ContractState *TokenN3State  `json:"contract_state" extensions:"x-nullable"`
}

// TokenN3Config applies to N3 → Neo X deposits of this token, and to the
// Neo X → N3 withdrawals relayed into N3.
type TokenN3Config struct {
	// The Neo X token as this contract names it.
	CounterpartToken string `json:"counterpart_token"`
	// Fee per deposit, paid in N3 GAS (never the token).
	DepositFee Amount `json:"deposit_fee"`
	// Per-deposit limits in this token, before scaling.
	MinDeposit             Amount `json:"min_deposit"`
	MaxDeposit             Amount `json:"max_deposit"`
	MaxWithdrawalsPerBatch uint64 `json:"max_withdrawals_per_batch"`
	// decimalScalingFactor: a base-10 exponent, not a multiplier.
	DecimalScalingExponent uint64 `json:"decimal_scaling_exponent"`
}

// TokenN3State is the contract-read state of an N3 token bridge.
type TokenN3State struct {
	Paused bool `json:"paused"`
	// Outgoing: deposits requested on N3.
	DepositState ContractChainState `json:"deposit_state"`
	// Incoming: withdrawals relayed from Neo X.
	WithdrawalState ContractChainState `json:"withdrawal_state"`
}

// TokenNeoXSide is Neo X tokenBridges(token).
type TokenNeoXSide struct {
	Token         string           `json:"token"`
	Read          ConfigRead       `json:"read"`
	Metadata      TokenMetadata    `json:"metadata"`
	Config        *TokenNeoXConfig `json:"config" extensions:"x-nullable"`
	ContractState *NeoXBridgeState `json:"contract_state" extensions:"x-nullable"`
}

// TokenNeoXConfig applies to Neo X → N3 withdrawals of this token, and to
// the N3 → Neo X deposits relayed into Neo X.
type TokenNeoXConfig struct {
	// The N3 token as this contract names it.
	CounterpartToken string `json:"counterpart_token"`
	// Fee per withdrawal, paid in native GAS (never the token).
	WithdrawalFee Amount `json:"withdrawal_fee"`
	// Per-withdrawal limits in this token, before scaling.
	MinWithdrawal       Amount `json:"min_withdrawal"`
	MaxWithdrawal       Amount `json:"max_withdrawal"`
	MaxDepositsPerBatch uint64 `json:"max_deposits_per_batch"`
	// decimalScalingFactor: a base-10 exponent, not a multiplier.
	DecimalScalingExponent uint64 `json:"decimal_scaling_exponent"`
}

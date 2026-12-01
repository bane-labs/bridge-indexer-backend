package types

import "time"

// HealthStatus represents the overall health of a bridge type (PD §6).
type HealthStatus string

const (
	HealthStatusHealthy   HealthStatus = "healthy"
	HealthStatusDegraded  HealthStatus = "degraded"
	HealthStatusUnhealthy HealthStatus = "unhealthy"
)

// BridgeHealth represents health metrics for a single bridge type (PD §6 + §5.2).
type BridgeHealth struct {
	BridgeType        BridgeType   `json:"bridge_type"`
	Status            HealthStatus `json:"status"`
	DepositsPaused    bool         `json:"deposits_paused"`
	WithdrawalsPaused bool         `json:"withdrawals_paused"`
	AvgCompletion24h  *float64     `json:"avg_completion_24h_seconds,omitempty"`
	AvgCompletion7d   *float64     `json:"avg_completion_7d_seconds,omitempty"`
	UptimePercentage  *float64     `json:"uptime_percentage,omitempty"`
}

// OperationalStatus is the GET /health verdict.
type OperationalStatus string

const (
	OperationalHealthy   OperationalStatus = "healthy"
	OperationalDegraded  OperationalStatus = "degraded"
	OperationalUnhealthy OperationalStatus = "unhealthy"
	OperationalPaused    OperationalStatus = "paused"
	OperationalUnknown   OperationalStatus = "unknown"
)

// OperationalHealth is the GET /health response: the latest scheduled
// evaluation. Requests never trigger chain RPC.
type OperationalHealth struct {
	APIVersion    string            `json:"apiVersion" enums:"v1"`
	OverallStatus OperationalStatus `json:"overallStatus" enums:"healthy,degraded,unhealthy,paused,unknown"`
	// Time of the evaluation; null before the first one.
	CheckedAt *time.Time `json:"checkedAt" format:"date-time" extensions:"x-nullable"`
	Summary   string     `json:"summary"`
	// Number of issues; Issues lists at most the first 20 by severity.
	IssueCount int           `json:"issueCount"`
	Issues     []HealthIssue `json:"issues"`
	// Keyed by chain: neo_n3, neo_x. Empty before the first evaluation.
	Chains  map[string]ChainHealth    `json:"chains"`
	Bridges []BridgeOperationalHealth `json:"bridges"`
	// Absent before the first evaluation.
	Sync *SyncRollup `json:"sync,omitempty"`

	// Deprecated: the pre-v1 overall status (GET /health/bridges rules),
	// kept for existing consumers during the additive rollout. Computed per
	// request from stored state; absent if it cannot be computed.
	Status HealthStatus `json:"status,omitempty" enums:"healthy,degraded,unhealthy"`
	// Deprecated: time of the pre-v1 status; use checkedAt.
	UpdatedAt *time.Time `json:"updated_at,omitempty" format:"date-time"`
}

// HealthIssue is one condition that affects the verdict.
type HealthIssue struct {
	// rpc_unavailable, tip_unavailable, indexer_unobserved, indexer_stalled,
	// pause_unavailable, coverage_unavailable, root_mismatch,
	// destination_ahead, destination_ahead_unverified, sync_state_missing,
	// sync_root_unavailable,
	// relay_delayed, relay_assessment_unavailable, operations_stuck,
	// stuck_unverified, evaluation_failed.
	Code string `json:"code"`
	// critical (unhealthy), warning (degraded) or unknown.
	Severity   string     `json:"severity" enums:"critical,warning,unknown"`
	Message    string     `json:"message"`
	Chain      string     `json:"chain,omitempty"`
	BridgeType BridgeType `json:"bridgeType,omitempty"`
	Direction  Direction  `json:"direction,omitempty"`
	InstanceID string     `json:"instanceId,omitempty"`
	// When the condition was first observed, where its duration matters.
	Since *time.Time `json:"since,omitempty" format:"date-time"`
}

// ChainHealth is one chain's RPC and indexing state. Unavailable
// measurements are null.
type ChainHealth struct {
	// reachable or unreachable at the last evaluation.
	RPCStatus     string  `json:"rpcStatus" enums:"reachable,unreachable"`
	IndexedHeight *uint64 `json:"indexedHeight" extensions:"x-nullable"`
	TipHeight     *uint64 `json:"tipHeight" extensions:"x-nullable"`
	Gap           *uint64 `json:"gap" extensions:"x-nullable"`
	// Last time the indexed height was seen to advance.
	LastProgressAt *time.Time `json:"lastProgressAt" format:"date-time" extensions:"x-nullable"`
	// current (idle at the tip, gap of at most one block), catching_up
	// (behind and advancing), stalled (tip more than one block ahead, no
	// progress past the stall window) or unavailable (no tip or indexed
	// height).
	Indexing string `json:"indexing" enums:"current,catching_up,stalled,unavailable"`
}

// BridgeOperationalHealth is one bridge type's pause state and operations.
// Pending and the stuck counts are 0 until checkedAt is set.
type BridgeOperationalHealth struct {
	// Deprecated: the pre-v1 per-bridge fields (bridge_type, status,
	// deposits_paused, ...), kept for existing consumers during the additive
	// rollout; absent if they cannot be computed.
	*BridgeHealth
	BridgeType BridgeType        `json:"bridgeType"`
	Directions []DirectionHealth `json:"directions"`
	// Deprecated: operations in the legacy pending status. It includes
	// operations that arrived and await a claim or message execution, so it
	// is not a relay measure; use directions[].relay.
	Pending int `json:"pending"`
	// Relay overdue in both directions (the sum of directions[].relay.overdue).
	Stuck int `json:"stuck"`
	// Arrival unverified in both directions (the sum of
	// directions[].relay.unverified).
	StuckUnverified int `json:"stuckUnverified"`
}

// RelayCounts is what the relayer still owes one direction, from lifecycle
// evidence (arrival on the destination chain), not the legacy status.
// Operations that arrived are in none of them, whatever their claim or
// execution: those are recipient actions, shown in operation history.
type RelayCounts struct {
	// Requested on the source chain, not arrived yet, within the relay
	// threshold (STUCK_THRESHOLD_*): in flight, no action.
	Awaiting int `json:"awaiting"`
	// Not arrived past the relay threshold, and the destination chain's
	// evidence is complete (history verified, indexed to its tip): the
	// relayer has not delivered them; investigate the relayer.
	Overdue int `json:"overdue"`
	// Past the relay threshold without arrival evidence, but the destination
	// evidence is incomplete (unverified history, indexing behind, or an
	// operation without a lifecycle identity): whether they arrived is
	// unknown. Not an alert.
	Unverified int `json:"unverified"`
}

// DirectionHealth is one bridge direction's pause state, read from the
// bridge contracts of both chains on each scheduled check.
type DirectionHealth struct {
	SrcChain string `json:"srcChain"`
	DstChain string `json:"dstChain"`
	// true when a flag blocking requests on the source chain or arrival on
	// the destination chain is set; false when every such flag was read
	// unset; null when a flag could not be read and none is set (treated as
	// open). Token-pair flags are reported in pausedInstances.
	Paused *bool `json:"paused" extensions:"x-nullable"`
	// Set flags as chain:flag, e.g. neo_x:withdrawals.
	PausedBy []string `json:"pausedBy,omitempty"`
	// Flags that could not be read, as chain:flag.
	PauseUnavailable []string `json:"pauseUnavailable,omitempty"`
	// Token instances of an otherwise unpaused direction paused by a
	// token-pair flag.
	PausedInstances []string `json:"pausedInstances,omitempty"`
	// Relay obligations of this direction.
	Relay RelayCounts `json:"relay"`
}

// SyncRollup aggregates GET /sync/instances over every operated instance.
type SyncRollup struct {
	Counts SyncCounts `json:"counts"`
	Worst  SyncWorst  `json:"worst"`
}

type SyncCounts struct {
	Total        int `json:"total"`
	Synced       int `json:"synced"`
	SourceAhead  int `json:"source_ahead"`
	RootMismatch int `json:"root_mismatch"`
	Unknown      int `json:"unknown"`
}

type SyncWorst struct {
	// At most 10 instances with a positive nonce delta, by descending delta
	// then instance ID.
	ByDeltaNonce []SyncOffender `json:"byDeltaNonce"`
	// At most 10 root mismatches by instance ID; counts.root_mismatch has
	// the total.
	RootMismatches []SyncOffender `json:"rootMismatches"`
}

type SyncOffender struct {
	InstanceID string                `json:"instanceId"`
	BridgeType BridgeType            `json:"bridgeType"`
	SrcChain   string                `json:"srcChain"`
	DstChain   string                `json:"dstChain"`
	SrcToken   *string               `json:"srcToken,omitempty"`
	DstToken   *string               `json:"dstToken,omitempty"`
	Status     DirectionalSyncStatus `json:"status"`
	DeltaNonce *int64                `json:"deltaNonce,omitempty"`
	Reason     DirectionalSyncReason `json:"reason"`
}

package api

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/labstack/echo/v4"

	"github.com/bane-labs/bridge-indexer-backend/internal/bridgeconfig"
	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/monitor"
	"github.com/bane-labs/bridge-indexer-backend/internal/tokensymbol"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// IndexerStateResponse represents the indexer state for all chains.
type IndexerStateResponse struct {
	NeoN3 *types.IndexerState `json:"neo_n3"`
	NeoX  *types.IndexerState `json:"neo_x"`
}

// OperationsResponse represents the paginated operations list response.
type OperationsResponse struct {
	Operations []Operation `json:"operations"`
	Total      int         `json:"total"`
}

// ErrorResponse represents an API error response.
type ErrorResponse struct {
	Error string `json:"error"`
}

type Handler struct {
	store   *datastore.Store
	opStore *datastore.OperationStore
	health  *monitor.HealthAggregator
	sync    *monitor.SyncComputer
	symbols *tokensymbol.Resolver
	// operational serves GET /health; nil until set (startup snapshot).
	operational *monitor.OperationalHealthMonitor
	// bridgeConfig serves GET /bridges/config; nil until set.
	bridgeConfig *bridgeconfig.Collector
	now          func() time.Time // request clock; tests replace it
}

// SetOperationalHealth sets the scheduled evaluator GET /health serves.
func (h *Handler) SetOperationalHealth(m *monitor.OperationalHealthMonitor) { h.operational = m }

// SetBridgeConfig sets the scheduled collector GET /bridges/config serves.
func (h *Handler) SetBridgeConfig(c *bridgeconfig.Collector) { h.bridgeConfig = c }

func NewHandler(
	store *datastore.Store,
	opStore *datastore.OperationStore,
	health *monitor.HealthAggregator,
	sync *monitor.SyncComputer,
	symbols *tokensymbol.Resolver,
) *Handler {
	return &Handler{store: store, opStore: opStore, health: health, sync: sync, symbols: symbols, now: time.Now}
}

// projector reads lifecycle evidence for one request's operations.
func (h *Handler) projector() *projector {
	return &projector{store: h.store, opStore: h.opStore, coverage: map[string]*datastore.DestinationCoverage{}, now: h.now().UTC()}
}

func RegisterRoutes(e *echo.Echo, h *Handler) {
	e.GET("/health", h.GetHealth)
	e.GET("/health/bridges", h.GetHealthBridges)
	e.GET("/health/delays", h.GetHealthDelays)
	e.GET("/indexer/state", h.GetIndexerState)
	e.GET("/operations", h.GetOperations)
	e.GET("/operations/:nonce", h.GetOperationByNonce)
	e.GET("/sync/instances", h.GetSyncInstances)
	e.GET("/recovery/verification", h.GetRecoveryVerification)
	e.GET("/bridges/config", h.GetBridgeConfig)
}

// GetHealth godoc
// @Summary      Get operational bridge health
// @Description  Returns the latest scheduled health evaluation (HEALTH_CHECK_INTERVAL_SECONDS): verdict, issues,
// @Description  chain RPC and indexing state, pause state and operation counts per bridge, and the directional
// @Description  sync rollup. Requests never trigger chain RPC. Always 200 with a valid body, including unhealthy,
// @Description  paused and unknown verdicts; before the first evaluation overallStatus is unknown and checkedAt null.
// @Description  Deprecated pre-v1 fields (status, updated_at, and bridge_type, status, deposits_paused, withdrawals_paused
// @Description  and averages in each bridges entry) are still returned for existing consumers.
// @Tags         health
// @Produce      json
// @Success      200  {object}  types.OperationalHealth
// @Router       /health [get]
func (h *Handler) GetHealth(c echo.Context) error {
	out := h.operational.Snapshot()
	// Pre-v1 fields keep existing consumers working during the additive rollout.
	legacy, err := h.health.GetOverallHealth()
	if err != nil {
		c.Logger().Warnf("legacy health fields unavailable: %v", err)
		return c.JSON(http.StatusOK, out)
	}
	out.Status, out.UpdatedAt = legacy.Status, &legacy.UpdatedAt
	bridges := slices.Clone(out.Bridges) // the snapshot is shared
	for i := range legacy.Bridges {
		lb := &legacy.Bridges[i]
		j := slices.IndexFunc(bridges, func(b types.BridgeOperationalHealth) bool { return b.BridgeType == lb.BridgeType })
		if j < 0 {
			bridges = append(bridges, types.BridgeOperationalHealth{BridgeType: lb.BridgeType, Directions: []types.DirectionHealth{}})
			j = len(bridges) - 1
		}
		bridges[j].BridgeHealth = lb
	}
	out.Bridges = bridges
	return c.JSON(http.StatusOK, out)
}

// GetHealthBridges godoc
// @Summary      Get per-bridge health details
// @Description  Returns health metrics for each bridge type (native, token, message)
// @Tags         health
// @Produce      json
// @Success      200  {array}   types.BridgeHealth
// @Failure      500  {object}  ErrorResponse
// @Router       /health/bridges [get]
func (h *Handler) GetHealthBridges(c echo.Context) error {
	bridges, err := h.health.ComputeHealth()
	if err != nil {
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
	return c.JSON(http.StatusOK, bridges)
}

// GetHealthDelays godoc
// @Summary      Get average completion delays
// @Description  Returns average completion times per bridge type for 24h and 7d windows
// @Tags         health
// @Produce      json
// @Success      200  {object}  types.DelayMetrics
// @Failure      500  {object}  ErrorResponse
// @Router       /health/delays [get]
func (h *Handler) GetHealthDelays(c echo.Context) error {
	delays, err := h.health.GetDelays()
	if err != nil {
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
	return c.JSON(http.StatusOK, delays)
}

// GetIndexerState godoc
// @Summary      Get indexer sync state
// @Description  Returns current indexed block height and sync status for each chain
// @Tags         indexer
// @Produce      json
// @Success      200  {object}  IndexerStateResponse
// @Router       /indexer/state [get]
func (h *Handler) GetIndexerState(c echo.Context) error {
	n3State, err := h.store.GetIndexerState("neo_n3")
	if err != nil && !errors.Is(err, datastore.ErrNotFound) {
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
	neoxState, err := h.store.GetIndexerState("neo_x")
	if err != nil && !errors.Is(err, datastore.ErrNotFound) {
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}

	result := map[string]interface{}{
		"neo_n3": n3State,
		"neo_x":  neoxState,
	}
	return c.JSON(http.StatusOK, result)
}

// GetOperations godoc
// @Summary      List bridge operations
// @Description  Returns bridge operations with optional filtering by type, direction, status, and pagination.
// @Description  Each operation keeps every legacy field and adds the lifecycle projection: settlementStatus,
// @Description  settledAt, settlement_tx_hash, executionStatus, execution_tx_hash, message and lifecycle.
// @Description  A projection field is present only when verified evidence or proven coverage establishes it;
// @Description  absent means unknown (listed in lifecycle.unknown). executionStatus is null when execution
// @Description  does not apply (store and result messages).
// @Description  executionAvailability says whether an unexecuted executable message can still execute:
// @Description  "open" until the executionDeadline its destination contract recorded, "expired" once indexed
// @Description  destination blocks after the deadline show no execution, otherwise "unknown"; "executed" when
// @Description  executionStatus is executed (also after the deadline); "not_applicable" for assets, store and
// @Description  result messages.
// @Tags         operations
// @Produce      json
// @Param        bridge_type  query  string  false  "Filter by bridge type"   Enums(native, token, message)
// @Param        direction    query  string  false  "Filter by direction"     Enums(deposit, withdrawal)
// @Param        status       query  string  false  "Filter by status"        Enums(pending, completed, stuck)
// @Param        limit        query  int     false  "Page size (default: 50)"
// @Param        offset       query  int     false  "Page offset (default: 0)"
// @Success      200  {object}  OperationsResponse
// @Failure      500  {object}  ErrorResponse
// @Router       /operations [get]
func (h *Handler) GetOperations(c echo.Context) error {
	filter := datastore.OperationFilter{}

	if bt := c.QueryParam("bridge_type"); bt != "" {
		bridgeType := types.BridgeType(bt)
		filter.BridgeType = &bridgeType
	}
	if dir := c.QueryParam("direction"); dir != "" {
		direction := types.Direction(dir)
		filter.Direction = &direction
	}
	if st := c.QueryParam("status"); st != "" {
		status := types.OperationStatus(st)
		filter.Status = &status
	}
	if lim := c.QueryParam("limit"); lim != "" {
		if v, err := strconv.Atoi(lim); err == nil && v > 0 {
			filter.Limit = v
		}
	}
	if off := c.QueryParam("offset"); off != "" {
		if v, err := strconv.Atoi(off); err == nil && v >= 0 {
			filter.Offset = v
		}
	}

	ops, total, err := h.opStore.ListOperations(filter)
	if err != nil {
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
	projected, err := h.projector().projectAll(ops)
	if err != nil {
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}

	return c.JSON(http.StatusOK, OperationsResponse{Operations: projected, Total: total})
}

// GetOperationByNonce godoc
// @Summary      Get operations by nonce
// @Description  Returns all bridge operations matching the given nonce across all bridge types, directions and token pairs,
// @Description  each with the lifecycle projection described for GET /operations. A nonce alone is not an identity:
// @Description  every bridge type and direction has its own nonces. With bridge_type and direction (both required
// @Description  together) it returns that identity only (every token pair of a token nonce), read by key without
// @Description  scanning other operations; use them to follow message.result_messages and message.related_message.
// @Tags         operations
// @Produce      json
// @Param        nonce        path   int     true   "Operation nonce"
// @Param        bridge_type  query  string  false  "Exact identity: bridge type (with direction)"  Enums(native, token, message)
// @Param        direction    query  string  false  "Exact identity: direction (with bridge_type)"  Enums(deposit, withdrawal)
// @Success      200  {array}   Operation
// @Failure      400  {object}  ErrorResponse
// @Failure      404  {object}  ErrorResponse
// @Router       /operations/{nonce} [get]
func (h *Handler) GetOperationByNonce(c echo.Context) error {
	nonceStr := c.Param("nonce")
	nonce, err := strconv.ParseUint(nonceStr, 10, 64)
	if err != nil {
		return c.JSON(http.StatusBadRequest, map[string]string{"error": "invalid nonce"})
	}

	bt, dir := types.BridgeType(c.QueryParam("bridge_type")), types.Direction(c.QueryParam("direction"))
	if (bt != "" || dir != "") && ((bt != types.BridgeTypeNative && bt != types.BridgeTypeToken && bt != types.BridgeTypeMessage) ||
		(dir != types.DirectionDeposit && dir != types.DirectionWithdrawal)) {
		return c.JSON(http.StatusBadRequest, map[string]string{"error": "bridge_type (native, token, message) and direction (deposit, withdrawal) are required together"})
	}
	results, err := h.lookupOperations(nonce, bt, dir)
	if err != nil {
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
	if len(results) == 0 {
		return c.JSON(http.StatusNotFound, map[string]string{"error": "no operations found for nonce"})
	}
	return c.JSON(http.StatusOK, results)
}

func (h *Handler) lookupOperations(nonce uint64, bt types.BridgeType, dir types.Direction) ([]Operation, error) {
	var results []types.BridgeOperation
	var err error
	if bt == "" && dir == "" {
		results, err = h.opStore.GetOperationsByNonce(nonce)
	} else {
		results, err = h.opStore.GetOperationsByIdentity(bt, dir, nonce)
	}
	if err != nil {
		return nil, err
	}
	return h.projector().projectAll(results)
}

// GetSyncInstances godoc
// @Summary      List per-instance directional sync
// @Description  Returns directional sync status derived from persisted source/destination bridge state. A token side
// @Description  with no stored state is filled from the bridge configuration snapshot (GET /bridges/config) only when
// @Description  its pair's latest read is consistent and that side's token bridge reads nonce 0 with the zero root: the
// @Description  registration's initial state, reported with src_initial_evidence / dst_initial_evidence contract_state
// @Description  and no block or time (#72). A pair whose sides name each other stays listed while its read is stale or
// @Description  failed, with its unconfirmed directions unknown (MISSING_STATE). Requests never call a chain.
// @Tags         sync
// @Produce      json
// @Success      200  {array}   types.DirectionalInstanceSync
// @Failure      500  {object}  ErrorResponse
// @Router       /sync/instances [get]
func (h *Handler) GetSyncInstances(c echo.Context) error {
	syncs, err := h.syncInstances()
	if err != nil {
		return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
	if h.symbols != nil {
		ctx := c.Request().Context()
		enrichInstanceTokenSymbols(ctx, h.symbols, syncs)
	}
	return c.JSON(http.StatusOK, syncs)
}

func (h *Handler) syncInstances() ([]types.DirectionalInstanceSync, error) {
	if h.sync == nil {
		return nil, errors.New("sync computer not configured")
	}
	return h.sync.ComputeAll()
}

func enrichInstanceTokenSymbols(ctx context.Context, r *tokensymbol.Resolver, syncs []types.DirectionalInstanceSync) {
	if r == nil {
		return
	}
	for i := range syncs {
		if syncs[i].BridgeType != types.BridgeTypeToken {
			continue
		}
		if sym := tokenSymbolIfResolved(ctx, r, syncs[i].SrcChain, syncs[i].SrcToken); sym != nil {
			syncs[i].SrcTokenSymbol = sym
		}
		if sym := tokenSymbolIfResolved(ctx, r, syncs[i].DstChain, syncs[i].DstToken); sym != nil {
			syncs[i].DstTokenSymbol = sym
		}
	}
}

func tokenSymbolIfResolved(ctx context.Context, r *tokensymbol.Resolver, chain string, token *string) *string {
	if token == nil {
		return nil
	}
	t := *token
	if t == "" || t == "unknown" {
		return nil
	}
	s := r.ResolveOnChain(ctx, chain, t)
	if s == "" {
		return nil
	}
	return &s
}

// VerificationResponse is the N3 verification progress (#46).
type VerificationResponse struct {
	// Null before the first verification run.
	Verification    *datastore.VerificationState `json:"verification" extensions:"x-nullable"`
	BlocksPerSecond float64                      `json:"blocks_per_second"`
	// The N3 recovery manifest status; null without a manifest.
	Recovery *datastore.RecoveryStatus `json:"recovery" extensions:"x-nullable"`
}

// GetRecoveryVerification godoc
// @Summary      N3 recovery verification progress
// @Description  Progress of the opt-in N3 verification worker (N3_VERIFY_ENABLED): phase, contract-state anchor,
// @Description  per-sequence completeness, gaps with their block brackets and scan cursors, scanned blocks and rate,
// @Description  and the N3 recovery status (unverified, reconciled, handoff). Read-only.
// @Tags         recovery
// @Produce      json
// @Success      200  {object}  VerificationResponse
// @Failure      500  {object}  ErrorResponse
// @Router       /recovery/verification [get]
func (h *Handler) GetRecoveryVerification(c echo.Context) error {
	var out VerificationResponse
	st, err := h.opStore.GetVerificationState()
	switch {
	case err == nil:
		out.Verification, out.BlocksPerSecond = st, st.BlocksPerSecond()
	case !errors.Is(err, datastore.ErrNotFound):
		return c.JSON(http.StatusInternalServerError, ErrorResponse{Error: err.Error()})
	}
	rs, err := h.opStore.RecoveryStatus("neo_n3")
	switch {
	case err == nil:
		out.Recovery = rs
	case !errors.Is(err, datastore.ErrNotFound):
		return c.JSON(http.StatusInternalServerError, ErrorResponse{Error: err.Error()})
	}
	return c.JSON(http.StatusOK, out)
}

// GetBridgeConfig godoc
// @Summary      Bridge contract configuration and contract-read state
// @Description  Configuration of the native, token and message bridges on Neo N3 and Neo X, and the contract-read state
// @Description  their configuration getters return, from a snapshot refreshed at startup and every 5 minutes. Requests
// @Description  never call a chain. Contract-read state is not indexed state. It is used only to confirm unused
// @Description  registered token sides in /sync/instances and /health (#72), and to derive amount formats of unlisted
// @Description  token pairs in /operations and /sync/instances (#68); /health stays the pause and relay assessment. Each section has its own read: fresh, stale (last good values kept after
// @Description  a failed refresh), unavailable or pending. Amounts are exact integer strings with their asset (chain,
// @Description  kind, contract) and decimals; a symbol never identifies an asset, and unknown metadata is null. Neo X
// @Description  values of one refresh are read at one block; N3 values at the stated height or later; the two chains are
// @Description  never read atomically together. execution_window is the current setting: each message's recorded deadline
// @Description  stays authoritative. Always 200 once the server runs; before the first refresh every read is pending.
// @Tags         bridges
// @Produce      json
// @Success      200  {object}  types.BridgeConfig
// @Failure      503  {object}  ErrorResponse
// @Router       /bridges/config [get]
func (h *Handler) GetBridgeConfig(c echo.Context) error {
	if h.bridgeConfig == nil {
		return c.JSON(http.StatusServiceUnavailable, ErrorResponse{Error: "bridge configuration collector not configured"})
	}
	return c.JSON(http.StatusOK, h.bridgeConfig.Snapshot())
}

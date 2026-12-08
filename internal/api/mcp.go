package api

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"golang.org/x/time/rate"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

const (
	mcpVersion       = "2025-11-25"
	mcpBodyLimit     = 64 << 10
	mcpReadTimeout   = 5 * time.Second
	mcpPeerIdle      = 3 * time.Minute
	mcpMaxPeers      = 4096
	mcpVersionHeader = "MCP-Protocol-Version"
	mcpEmptyInput    = `{"type":"object","additionalProperties":false}`
	mcpNoncePattern  = `^[0-9]{1,20}$`
)

var mcpNonce = regexp.MustCompile(mcpNoncePattern)

type mcpTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
	Annotations map[string]bool `json:"annotations"`
}

var mcpTools = []mcpTool{
	{
		Name:        "lookup_bridge_operation",
		Description: "Look up every indexed token pair matching a nonce and direction. Deposit is Neo N3 to Neo X, and withdrawal is Neo X to Neo N3. An empty operations array means no indexed token row matched. Native and message bridges are outside this search. An absent settlementStatus or executionStatus means unknown. Only explicit not_settled or not_executed values are negative results. executionAvailability is not_applicable for token transfers. Legacy status (pending, completed, stuck) is independent of settlement and execution. amount_format may be derived for a newly registered pair outside the static list.",
		InputSchema: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["nonce","direction"],"properties":{"nonce":{"type":"string","pattern":"` + mcpNoncePattern + `"},"direction":{"type":"string","enum":["deposit","withdrawal"]}}}`),
		Annotations: map[string]bool{"readOnlyHint": true},
	},
	{
		Name:        "get_bridge_sync",
		Description: "Compute directional bridge sync from indexed state and the cached bridge configuration. src_initial and dst_initial mark registration state at nonce 0 with a zero root, including unused registered pairs without indexed events. src_initial_evidence and dst_initial_evidence identify registration_event or contract_state. Use get_bridge_config to inspect the contract snapshot. A synthetic destination has status unknown and reason MISSING_STATE. Token symbols are omitted. amount_format may be present, including for a newly registered pair outside the static list.",
		InputSchema: json.RawMessage(mcpEmptyInput),
		Annotations: map[string]bool{"readOnlyHint": true},
	},
	{
		Name:        "get_bridge_health",
		Description: "Read the latest scheduled GET /health snapshot without running a health check or calling a chain. Before the first evaluation, overallStatus is unknown and checkedAt is null. Relay counts include Neo X to Neo N3 store-only and result messages until their N3 arrival. Verdicts such as paused and unhealthy are successful results.",
		InputSchema: json.RawMessage(mcpEmptyInput),
		Annotations: map[string]bool{"readOnlyHint": true},
	},
	{
		Name:        "get_bridge_config",
		Description: "Read the cached GET /bridges/config snapshot for the native, token and message bridges on Neo N3 and Neo X. Sections report fresh, stale, unavailable or pending reads. Contract-read state is separate from indexed state. Fresh, consistent token-bridge reads can confirm unused registered sides in sync output and the snapshot can supply amount formats for unlisted pairs. This call does not refresh the snapshot or call a chain.",
		InputSchema: json.RawMessage(mcpEmptyInput),
		Annotations: map[string]bool{"readOnlyHint": true},
	},
}

type mcpRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type mcpRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type mcpText struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type mcpToolResult struct {
	Content           []mcpText       `json:"content"`
	StructuredContent json.RawMessage `json:"structuredContent,omitempty"`
	IsError           bool            `json:"isError,omitempty"`
}

type mcpPeerLimit struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

type mcpRateLimits struct {
	mu        sync.Mutex
	peers     map[string]mcpPeerLimit
	nextPrune time.Time
}

// mcpPeerKey groups IPv6 peers by /64, the smallest prefix usually assigned
// to one client, so a single host cannot multiply its allowance by rotating
// addresses within its own prefix.
func mcpPeerKey(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	addr = addr.WithZone("").Unmap()
	if addr.Is6() {
		if prefix, err := addr.Prefix(64); err == nil {
			return prefix.String()
		}
	}
	return addr.String()
}

func (l *mcpRateLimits) allow(remoteAddr string, now time.Time) bool {
	peer := mcpPeerKey(remoteAddr)
	l.mu.Lock()
	defer l.mu.Unlock()
	if !now.Before(l.nextPrune) {
		for key, entry := range l.peers {
			if now.Sub(entry.lastSeen) >= mcpPeerIdle {
				delete(l.peers, key)
			}
		}
		l.nextPrune = now.Add(mcpPeerIdle / 4)
	}
	entry, exists := l.peers[peer]
	if !exists {
		if len(l.peers) >= mcpMaxPeers {
			// Evict the least recently seen peer so a full table never locks
			// out new clients.
			var oldest string
			var oldestSeen time.Time
			for key, candidate := range l.peers {
				if oldest == "" || candidate.lastSeen.Before(oldestSeen) {
					oldest, oldestSeen = key, candidate.lastSeen
				}
			}
			delete(l.peers, oldest)
		}
		entry.limiter = rate.NewLimiter(25, 50)
	}
	entry.lastSeen = now
	l.peers[peer] = entry
	return entry.limiter.AllowN(now, 1)
}

func RegisterMCP(e *echo.Echo, h *Handler, allowedOrigins []string) {
	origins := make(map[string]bool, len(allowedOrigins))
	var exactOrigins []string
	for _, origin := range allowedOrigins {
		u, err := url.Parse(origin)
		if err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" &&
			!strings.Contains(u.Host, "*") && origin == u.Scheme+"://"+u.Host {
			origins[origin] = true
			exactOrigins = append(exactOrigins, origin)
		}
	}
	limits := &mcpRateLimits{peers: make(map[string]mcpPeerLimit)}
	boundRead := func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			controller := http.NewResponseController(c.Response())
			if err := controller.SetReadDeadline(time.Now().Add(mcpReadTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
				return mcpError(c, http.StatusInternalServerError, nil, -32603, "Could not set request read deadline")
			}
			return next(c)
		}
	}
	checkOrigin := func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			values := c.Request().Header.Values("Origin")
			if len(values) > 0 && (len(values) != 1 || !origins[values[0]]) {
				return c.NoContent(http.StatusForbidden)
			}
			return next(c)
		}
	}
	serve := func(c echo.Context) error {
		version := c.Request().Header.Get(mcpVersionHeader)
		if version != "" && version != mcpVersion {
			return mcpError(c, http.StatusBadRequest, nil, -32600, "Unsupported MCP protocol version")
		}
		if c.Request().Method != http.MethodPost {
			c.Response().Header().Set("Allow", http.MethodPost)
			return c.NoContent(http.StatusMethodNotAllowed)
		}
		return h.serveMCP(c, limits)
	}
	chain := []echo.MiddlewareFunc{boundRead, checkOrigin}
	if len(exactOrigins) > 0 {
		chain = append(chain, middleware.CORSWithConfig(middleware.CORSConfig{
			AllowOrigins: exactOrigins,
			AllowMethods: []string{http.MethodPost, http.MethodGet, http.MethodDelete},
			AllowHeaders: []string{echo.HeaderContentType, echo.HeaderAccept, echo.HeaderAuthorization, mcpVersionHeader},
		}))
	}
	for _, method := range []string{http.MethodPost, http.MethodGet, http.MethodDelete, http.MethodOptions} {
		e.Add(method, "/mcp", serve, chain...)
	}
}

func (h *Handler) serveMCP(c echo.Context, limits *mcpRateLimits) error {
	r := c.Request()
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return mcpError(c, http.StatusUnsupportedMediaType, nil, -32600, "Expected application/json")
	}
	body, err := io.ReadAll(http.MaxBytesReader(c.Response(), r.Body, mcpBodyLimit))
	if err != nil {
		var limit *http.MaxBytesError
		if errors.As(err, &limit) {
			return mcpError(c, http.StatusRequestEntityTooLarge, nil, -32600, "Request exceeds 64 KiB")
		}
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			return mcpError(c, http.StatusRequestTimeout, nil, -32600, "Request body read timed out")
		}
		return mcpError(c, http.StatusBadRequest, nil, -32700, "Could not read request")
	}
	controller := http.NewResponseController(c.Response())
	if err := controller.SetReadDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return mcpError(c, http.StatusInternalServerError, nil, -32603, "Could not clear request read deadline")
	}
	if !json.Valid(body) {
		return mcpError(c, http.StatusBadRequest, nil, -32700, "Invalid JSON")
	}
	var req mcpRequest
	if err := json.Unmarshal(body, &req); err != nil || req.JSONRPC != "2.0" || req.Method == "" || !validMCPID(req.ID) {
		return mcpError(c, http.StatusBadRequest, nil, -32600, "Invalid JSON-RPC request")
	}
	if len(req.ID) == 0 {
		if strings.HasPrefix(req.Method, "notifications/") {
			return c.NoContent(http.StatusAccepted)
		}
		return c.NoContent(http.StatusBadRequest)
	}

	var result any
	switch req.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil || params.ProtocolVersion == "" {
			return mcpError(c, http.StatusOK, req.ID, -32602, "protocolVersion is required")
		}
		result = map[string]any{
			"protocolVersion": mcpVersion,
			"capabilities":    map[string]any{"tools": map[string]bool{"listChanged": false}},
			"serverInfo":      map[string]string{"name": "neo-bridge-indexer", "version": "1.0.0"},
		}
	case "ping":
		result = struct{}{}
	case "tools/list":
		result = map[string]any{"tools": mcpTools}
	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil || params.Name == "" {
			return mcpError(c, http.StatusOK, req.ID, -32602, "A tool name is required")
		}
		if !limits.allow(r.RemoteAddr, time.Now()) {
			c.Response().Header().Set("Retry-After", "1")
			return mcpError(c, http.StatusTooManyRequests, req.ID, -32000, "Tool call rate exceeded. Retry shortly.")
		}
		toolResult, found := h.callMCPTool(c, params.Name, params.Arguments)
		if !found {
			return mcpError(c, http.StatusOK, req.ID, -32602, "Unknown tool")
		}
		result = toolResult
	default:
		return mcpError(c, http.StatusOK, req.ID, -32601, "Method not found")
	}
	return c.JSON(http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
}

func validMCPID(id json.RawMessage) bool {
	if len(id) == 0 {
		return true
	}
	return id[0] == '"' || id[0] == '-' || (id[0] >= '0' && id[0] <= '9')
}

func mcpError(c echo.Context, status int, id json.RawMessage, code int, message string) error {
	return c.JSON(status, map[string]any{"jsonrpc": "2.0", "id": id, "error": mcpRPCError{code, message}})
}

func mcpToolError(message string) mcpToolResult {
	return mcpToolResult{Content: []mcpText{{Type: "text", Text: message}}, IsError: true}
}

func (h *Handler) callMCPTool(c echo.Context, name string, arguments json.RawMessage) (mcpToolResult, bool) {
	if !slices.ContainsFunc(mcpTools, func(tool mcpTool) bool { return tool.Name == name }) {
		return mcpToolResult{}, false
	}
	var args map[string]json.RawMessage
	if len(arguments) > 0 && (json.Unmarshal(arguments, &args) != nil || args == nil) {
		return mcpToolError("Arguments must be a JSON object."), true
	}
	var data any
	var err error
	switch name {
	case "lookup_bridge_operation":
		var nonceText string
		var direction types.Direction
		if len(args) != 2 || json.Unmarshal(args["nonce"], &nonceText) != nil || !mcpNonce.MatchString(nonceText) ||
			json.Unmarshal(args["direction"], &direction) != nil || (direction != types.DirectionDeposit && direction != types.DirectionWithdrawal) {
			return mcpToolError("Provide nonce as a decimal string and direction as deposit or withdrawal."), true
		}
		nonce, parseErr := strconv.ParseUint(nonceText, 10, 64)
		if parseErr != nil {
			return mcpToolError("Nonce must be between 0 and 18446744073709551615."), true
		}
		var operations []Operation
		operations, err = h.lookupOperations(nonce, types.BridgeTypeToken, direction)
		data = map[string]any{"operations": operations}
	case "get_bridge_sync", "get_bridge_health", "get_bridge_config":
		if len(args) != 0 {
			return mcpToolError("This tool accepts no arguments."), true
		}
		switch name {
		case "get_bridge_health":
			data = map[string]any{"health": mcpHealthSnapshot(h.operational.Snapshot())}
		case "get_bridge_config":
			if h.bridgeConfig == nil {
				return mcpToolError("Bridge configuration is unavailable."), true
			}
			data = map[string]any{"config": h.bridgeConfig.Snapshot()}
		case "get_bridge_sync":
			var instances []types.DirectionalInstanceSync
			instances, err = h.syncInstances()
			if instances == nil {
				instances = []types.DirectionalInstanceSync{}
			}
			data = map[string]any{"instances": instances}
		}
	}
	if err != nil {
		c.Logger().Errorf("MCP tool %s failed: %v", name, err)
		return mcpToolError("Bridge query failed. Retry shortly."), true
	}
	encoded, err := json.Marshal(data)
	if err != nil {
		c.Logger().Errorf("MCP tool %s response encoding failed: %v", name, err)
		return mcpToolError("Could not encode the bridge query result."), true
	}
	return mcpToolResult{Content: []mcpText{{Type: "text", Text: string(encoded)}}, StructuredContent: encoded}, true
}

func mcpHealthSnapshot(snapshot types.OperationalHealth) types.OperationalHealth {
	snapshot.Issues = slices.Clone(snapshot.Issues)
	for i := range snapshot.Issues {
		issue := &snapshot.Issues[i]
		var publicMessage string
		switch issue.Code {
		case "evaluation_failed":
			publicMessage = "Health evaluation failed."
		case "coverage_unavailable":
			publicMessage = "History coverage could not be read."
		default:
			continue
		}
		if i == 0 && (snapshot.Summary == issue.Message || strings.HasPrefix(snapshot.Summary, issue.Message+" (")) {
			snapshot.Summary = publicMessage
			if snapshot.IssueCount > 1 {
				snapshot.Summary += " (" + strconv.Itoa(snapshot.IssueCount) + " issues)"
			}
		}
		issue.Message = publicMessage
	}
	return snapshot
}

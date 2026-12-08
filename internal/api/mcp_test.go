package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/labstack/echo/v4"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

func postMCP(e *echo.Echo, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set(mcpVersionHeader, mcpVersion)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

func mcpResult(t *testing.T, e *echo.Echo, method, params string) json.RawMessage {
	t.Helper()
	rec := postMCP(e, `{"jsonrpc":"2.0","id":"test","method":"`+method+`","params":`+params+`}`)
	var response struct {
		ID     string
		Result json.RawMessage
	}
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &response) != nil || response.ID != "test" || response.Result == nil {
		t.Fatalf("MCP %s: %d %s", method, rec.Code, rec.Body.String())
	}
	return response.Result
}

func mcpCall(t *testing.T, e *echo.Echo, name, args string) mcpToolResult {
	t.Helper()
	var result mcpToolResult
	if err := json.Unmarshal(mcpResult(t, e, "tools/call", `{"name":"`+name+`","arguments":`+args+`}`), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Content) != 1 || result.Content[0].Type != "text" {
		t.Fatalf("invalid tool content: %+v", result)
	}
	if !result.IsError {
		var structured, text any
		if json.Unmarshal(result.StructuredContent, &structured) != nil || json.Unmarshal([]byte(result.Content[0].Text), &text) != nil || !reflect.DeepEqual(structured, text) {
			t.Fatalf("mismatched content: %+v", result)
		}
	}
	return result
}

func TestBridgeMCPLookupMatchesREST(t *testing.T) {
	f := newFixture(t)
	RegisterMCP(f.e, f.h, nil)
	f.op(types.BridgeTypeToken, types.DirectionDeposit, 108, "aa", "bb", types.StatusCompleted)
	f.op(types.BridgeTypeToken, types.DirectionDeposit, 108, "cc", "dd", types.StatusCompleted)
	f.op(types.BridgeTypeToken, types.DirectionWithdrawal, 108, "ee", "ff", types.StatusCompleted)
	f.op(types.BridgeTypeNative, types.DirectionDeposit, 108, "", "", types.StatusCompleted)
	identity := datastore.OperationIdentity{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, Nonce: 108, SourceToken: "aa", DestinationToken: "bb"}
	f.observe(
		datastore.LifecycleObservation{Identity: identity, Fact: datastore.FactSettlement, Evidence: evidence("neo_x", "relay", 20, "")},
		datastore.LifecycleObservation{Identity: identity, Fact: datastore.FactClaimable, Evidence: evidence("neo_x", "relay", 20, "")},
	)
	result := mcpCall(t, f.e, "lookup_bridge_operation", `{"nonce":"108","direction":"deposit"}`)
	var data struct{ Operations []map[string]any }
	if err := json.Unmarshal(result.StructuredContent, &data); err != nil || len(data.Operations) != 2 {
		t.Fatalf("expected two token pairs: %s", result.StructuredContent)
	}
	rest := httptest.NewRecorder()
	f.e.ServeHTTP(rest, httptest.NewRequest(http.MethodGet, "/operations/108?bridge_type=token&direction=deposit", nil))
	var restOps []map[string]any
	if rest.Code != http.StatusOK || json.Unmarshal(rest.Body.Bytes(), &restOps) != nil || !reflect.DeepEqual(restOps, data.Operations) {
		t.Fatalf("REST and MCP differ: %s / %s", rest.Body.String(), result.StructuredContent)
	}
	claimable := find(t, data.Operations, types.BridgeTypeToken, types.DirectionDeposit, "bb")
	if claimable["settlement_tx_hash"] != "relay" || claimable["executionStatus"] != nil || claimable["lifecycle"].(map[string]any)["claimable"] == nil {
		t.Fatalf("claimable evidence: %v", claimable)
	}
	unknown := find(t, data.Operations, types.BridgeTypeToken, types.DirectionDeposit, "dd")
	if _, ok := unknown["settlementStatus"]; ok {
		t.Fatalf("settlement inferred without evidence or coverage: %v", unknown)
	}
	f.observe(datastore.LifecycleObservation{Identity: identity, Fact: datastore.FactClaim, Evidence: evidence("neo_x", "claim", 45, "")})
	claimed := mcpCall(t, f.e, "lookup_bridge_operation", `{"nonce":"108","direction":"deposit"}`)
	if err := json.Unmarshal(claimed.StructuredContent, &data); err != nil {
		t.Fatal(err)
	}
	operation := find(t, data.Operations, types.BridgeTypeToken, types.DirectionDeposit, "bb")
	if operation["settlement_tx_hash"] != "relay" || operation["executionStatus"] != "executed" || operation["execution_tx_hash"] != "claim" {
		t.Fatalf("claim replaced relay or lost execution evidence: %v", operation)
	}
	if miss := mcpCall(t, f.e, "lookup_bridge_operation", `{"nonce":"18446744073709551615","direction":"withdrawal"}`); string(miss.StructuredContent) != `{"operations":[]}` {
		t.Fatalf("lookup miss: %+v", miss)
	}
	for _, args := range []string{`{"nonce":"18446744073709551616","direction":"deposit"}`, `{"nonce":108,"direction":"deposit"}`, `{"nonce":"108","direction":"invalid"}`} {
		if result := mcpCall(t, f.e, "lookup_bridge_operation", args); !result.IsError {
			t.Fatalf("invalid argument accepted: %s", args)
		}
	}
}

func TestBridgeMCPLifecycleAndReadTools(t *testing.T) {
	e, h, _ := setup(t)
	RegisterMCP(e, h, []string{"https://example.test", "*"})
	init := mcpResult(t, e, "initialize", `{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"test","version":"1"}}`)
	if !strings.Contains(string(init), `"protocolVersion":"2025-11-25"`) {
		t.Fatalf("initialize: %s", init)
	}
	legacy := mcpResult(t, e, "initialize", `{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"legacy","version":"1"}}`)
	if !strings.Contains(string(legacy), `"protocolVersion":"2025-11-25"`) {
		t.Fatalf("legacy negotiation: %s", legacy)
	}
	if rec := postMCP(e, `{"jsonrpc":"2.0","method":"notifications/initialized"}`); rec.Code != http.StatusAccepted || rec.Body.Len() != 0 {
		t.Fatalf("initialized: %d %s", rec.Code, rec.Body.String())
	}
	var list struct{ Tools []mcpTool }
	if err := json.Unmarshal(mcpResult(t, e, "tools/list", `{}`), &list); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tool := range list.Tools {
		names = append(names, tool.Name)
		if !tool.Annotations["readOnlyHint"] || !json.Valid(tool.InputSchema) {
			t.Fatalf("bad definition: %+v", tool)
		}
	}
	if !slices.Equal(names, []string{"lookup_bridge_operation", "get_bridge_sync", "get_bridge_health", "get_bridge_config"}) {
		t.Fatalf("tools: %v", names)
	}
	if sync := mcpCall(t, e, "get_bridge_sync", `{}`); string(sync.StructuredContent) != `{"instances":[]}` {
		t.Fatalf("sync: %+v", sync)
	}
	if health := mcpCall(t, e, "get_bridge_health", `{}`); !strings.Contains(string(health.StructuredContent), `"overallStatus":"unknown","checkedAt":null`) {
		t.Fatalf("startup health: %+v", health)
	}
	if result := mcpCall(t, e, "get_bridge_health", `{"unexpected":true}`); !result.IsError {
		t.Fatal("unexpected arguments accepted")
	}
	if rec := postMCP(e, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"unknown"}}`); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"code":-32602`) {
		t.Fatalf("unknown tool: %d %s", rec.Code, rec.Body.String())
	}
	for _, test := range []struct {
		method, origin, version string
		status                  int
	}{
		{http.MethodGet, "", "", http.StatusMethodNotAllowed},
		{http.MethodGet, "", "invalid", http.StatusBadRequest},
		{http.MethodPost, "", "2025-03-26", http.StatusBadRequest},
		{http.MethodPost, "https://other.test", "", http.StatusForbidden},
		{http.MethodOptions, "https://other.test", "", http.StatusForbidden},
		{http.MethodOptions, "https://example.test", "", http.StatusNoContent},
	} {
		req := httptest.NewRequest(test.method, "/mcp", nil)
		if test.origin != "" {
			req.Header.Set("Origin", test.origin)
		}
		if test.version != "" {
			req.Header.Set(mcpVersionHeader, test.version)
		}
		req.Header.Set("Access-Control-Request-Method", http.MethodPost)
		req.Header.Set("Access-Control-Request-Headers", mcpVersionHeader+", Authorization")
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		headers := rec.Header().Get("Access-Control-Allow-Headers")
		if rec.Code != test.status || (rec.Code == http.StatusNoContent &&
			(!strings.Contains(headers, mcpVersionHeader) || !strings.Contains(headers, "Authorization"))) {
			t.Fatalf("%+v: %d %s (%v)", test, rec.Code, rec.Body.String(), rec.Header())
		}
	}
}

func TestBridgeMCPRateLimitsByPeer(t *testing.T) {
	limits := &mcpRateLimits{peers: make(map[string]mcpPeerLimit)}
	now := time.Unix(0, 0)
	for i := 0; i < 50; i++ {
		if !limits.allow("192.0.2.1:1234", now) {
			t.Fatalf("call %d denied before burst limit", i+1)
		}
	}
	if limits.allow("192.0.2.1:4321", now) || !limits.allow("192.0.2.2:1234", now) {
		t.Fatal("limits must apply across ports and independently across IPs")
	}
	if limits.allow("[::ffff:192.0.2.1]:1234", now) {
		t.Fatal("IPv4-mapped IPv6 address must share the IPv4 limit")
	}
	for i := 0; i < 50; i++ {
		if !limits.allow("[2001:db8::1]:1234", now) {
			t.Fatalf("IPv6 call %d denied before burst limit", i+1)
		}
	}
	if limits.allow("[2001:db8::ffff:2]:1234", now) || !limits.allow("[2001:db8:0:1::1]:1234", now) {
		t.Fatal("IPv6 limits must apply per /64 prefix")
	}
	for i := len(limits.peers); i < mcpMaxPeers; i++ {
		limits.peers[time.Unix(int64(i), 0).String()] = mcpPeerLimit{lastSeen: now.Add(-time.Second)}
	}
	if !limits.allow("192.0.2.3:1234", now) || len(limits.peers) != mcpMaxPeers {
		t.Fatal("a full peer table must admit a new peer by evicting the oldest entry")
	}
	if limits.allow("192.0.2.1:1234", now) {
		t.Fatal("eviction removed a recently seen peer instead of the oldest")
	}
	if !limits.allow("192.0.2.3:1234", now.Add(mcpPeerIdle)) || len(limits.peers) != 1 {
		t.Fatal("expired peer entries were not removed")
	}
}

type mcpDeadlineRecorder struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func (r *mcpDeadlineRecorder) SetReadDeadline(deadline time.Time) error {
	r.deadlines = append(r.deadlines, deadline)
	return nil
}

type mcpTimedOutBody struct{}

func (mcpTimedOutBody) Read([]byte) (int, error) { return 0, os.ErrDeadlineExceeded }

func TestBridgeMCPReadDeadline(t *testing.T) {
	e, h, _ := setup(t)
	RegisterMCP(e, h, nil)
	for _, tc := range []struct {
		body   io.Reader
		status int
	}{
		{strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`), http.StatusOK},
		{mcpTimedOutBody{}, http.StatusRequestTimeout},
	} {
		req := httptest.NewRequest(http.MethodPost, "/mcp", tc.body)
		req.Header.Set("Content-Type", "application/json")
		rec := &mcpDeadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
		before := time.Now()
		e.ServeHTTP(rec, req)
		if rec.Code != tc.status || len(rec.deadlines) == 0 || rec.deadlines[0].Before(before.Add(mcpReadTimeout)) {
			t.Fatalf("status %d, read deadlines %v", rec.Code, rec.deadlines)
		}
		if tc.status == http.StatusOK && (len(rec.deadlines) != 2 || !rec.deadlines[1].IsZero()) {
			t.Fatalf("successful read retained its deadline: %v", rec.deadlines)
		}
	}
}

func TestBridgeMCPHealthRedactsInternalErrors(t *testing.T) {
	for _, code := range []string{"evaluation_failed", "coverage_unavailable"} {
		internal := "internal datastore detail"
		snapshot := types.OperationalHealth{
			OverallStatus: types.OperationalUnknown,
			IssueCount:    2,
			Issues:        []types.HealthIssue{{Code: code, Message: internal}, {Code: "indexer_stalled", Message: "Indexer stalled."}},
			Summary:       internal + " (2 issues)",
		}
		clean := mcpHealthSnapshot(snapshot)
		if strings.Contains(clean.Summary, internal) || strings.Contains(clean.Issues[0].Message, internal) ||
			clean.Summary != clean.Issues[0].Message+" (2 issues)" || clean.OverallStatus != snapshot.OverallStatus ||
			clean.Issues[0].Code != code || clean.Issues[1] != snapshot.Issues[1] || snapshot.Issues[0].Message != internal {
			t.Fatalf("unexpected sanitized snapshot for %s: %+v", code, clean)
		}
	}
}

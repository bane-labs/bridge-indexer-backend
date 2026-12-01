package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/labstack/echo/v4"

	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/monitor"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

func setup(t *testing.T) (*echo.Echo, *Handler, *datastore.OperationStore) {
	t.Helper()
	opts := badger.DefaultOptions("").WithInMemory(true)
	opts.Logger = nil
	db, err := badger.Open(opts)
	if err != nil {
		t.Fatalf("open badger: %v", err)
	}
	t.Cleanup(func() { db.Close() })

	store := datastore.NewStoreFromDB(db, slog.Default())
	opStore := datastore.NewOperationStore(store, nil)
	pause := monitor.NewPauseDetector(store, slog.Default())
	health := monitor.NewHealthAggregator(opStore, pause, slog.Default())
	syncComputer := monitor.NewSyncComputer(datastore.NewBridgeStateStore(store), slog.Default())
	handler := NewHandler(store, opStore, health, syncComputer, nil)

	e := echo.New()
	RegisterRoutes(e, handler)
	return e, handler, opStore
}

// GET /health serves the scheduled evaluation: always 200, unknown with a
// null checkedAt before the first one, and the issue #15 contract after.
func TestGetHealth(t *testing.T) {
	e, h, _ := setup(t)
	get := func() map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		return out
	}
	start := get()
	if checked, ok := start["checkedAt"]; !ok || checked != nil || start["overallStatus"] != "unknown" || start["apiVersion"] != "v1" {
		t.Fatalf("startup: %v", start)
	}
	// Pre-v1 fields stay for existing consumers, before and after the first evaluation.
	legacy := func(body map[string]any) {
		t.Helper()
		bridges := body["bridges"].([]any)
		if body["status"] != "healthy" || body["updated_at"] == nil || len(bridges) != 3 {
			t.Fatalf("legacy fields: %v", body)
		}
		for _, b := range bridges {
			if m := b.(map[string]any); m["bridge_type"] != m["bridgeType"] || m["status"] == nil || m["deposits_paused"] == nil {
				t.Fatalf("legacy bridge fields: %v", m)
			}
		}
	}
	legacy(start)

	// Synthetic chain tips, no pause reader; the snapshot is evaluated
	// outside the request, and requests make no RPC calls.
	var rpcCalls atomic.Int32
	tip := func(context.Context) (uint64, error) { rpcCalls.Add(1); return 0, nil }
	m := monitor.NewOperationalHealthMonitor(h.store, h.opStore, monitor.NewSyncComputer(datastore.NewBridgeStateStore(h.store), nil),
		map[string]monitor.ChainObserver{"neo_n3": {Tip: tip}, "neo_x": {Tip: tip}},
		monitor.OperationalHealthConfig{Interval: time.Second, RPCFailureWindow: time.Minute, StallWindow: time.Minute, RelayWindow: time.Minute}, nil)
	m.Evaluate(context.Background())
	h.SetOperationalHealth(m)
	calls := rpcCalls.Load()
	got := get()
	get()
	if rpcCalls.Load() != calls {
		t.Fatal("a request made RPC calls")
	}
	if got["checkedAt"] == nil || got["overallStatus"] != "unknown" || got["issueCount"].(float64) < 1 {
		t.Fatalf("evaluated: %v", got)
	}
	chain := got["chains"].(map[string]any)["neo_x"].(map[string]any)
	for _, k := range []string{"rpcStatus", "indexedHeight", "tipHeight", "gap", "lastProgressAt", "indexing"} {
		if _, ok := chain[k]; !ok {
			t.Fatalf("chain field %s missing: %v", k, chain)
		}
	}
	if chain["indexedHeight"] != nil || chain["indexing"] != "unavailable" {
		t.Fatalf("unobserved indexer: %v", chain)
	}
	bridge := got["bridges"].([]any)[0].(map[string]any)
	direction := bridge["directions"].([]any)[0].(map[string]any)
	if p, ok := direction["paused"]; !ok || p != nil || direction["pauseUnavailable"] == nil || bridge["bridgeType"] != "native" || bridge["pending"] != float64(0) {
		t.Fatalf("bridge: %v", bridge)
	}
	counts := got["sync"].(map[string]any)["counts"].(map[string]any)
	if counts["total"] != float64(4) || counts["unknown"] != float64(4) {
		t.Fatalf("sync counts: %v", counts)
	}
	if _, ok := counts["source_ahead"]; !ok {
		t.Fatalf("sync count keys: %v", counts)
	}
	legacy(got)

	// The pre-v1 response type (used by the status command) still decodes.
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	var old types.OverallHealth
	if err := json.Unmarshal(rec.Body.Bytes(), &old); err != nil || old.Status != types.HealthStatusHealthy || len(old.Bridges) != 3 ||
		old.Bridges[0].BridgeType != types.BridgeTypeNative || old.UpdatedAt.IsZero() {
		t.Fatalf("pre-v1 decode: %v %+v", err, old)
	}
}

func TestGetHealthBridges(t *testing.T) {
	e, _, _ := setup(t)

	req := httptest.NewRequest(http.MethodGet, "/health/bridges", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	var result []types.BridgeHealth
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(result) != 3 {
		t.Fatalf("expected 3 bridge types, got %d", len(result))
	}
}

func TestGetHealthDelays(t *testing.T) {
	e, _, _ := setup(t)

	req := httptest.NewRequest(http.MethodGet, "/health/delays", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
}

func TestGetIndexerState(t *testing.T) {
	e, _, _ := setup(t)

	req := httptest.NewRequest(http.MethodGet, "/indexer/state", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
}

func TestGetOperations(t *testing.T) {
	e, _, opStore := setup(t)

	op := &types.BridgeOperation{
		BridgeType: types.BridgeTypeNative, Direction: types.DirectionDeposit, Nonce: 1,
		SourceChain: "neo_n3", DestinationChain: "neo_x", SourceBlockHeight: 100,
		SourceTxHash: "0xtx", FromAddress: "f", ToAddress: "t",
		Timestamp: time.Now(), Status: types.StatusPending,
	}
	_ = opStore.SaveOperation(op)

	req := httptest.NewRequest(http.MethodGet, "/operations?bridge_type=native&status=pending", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	var result map[string]interface{}
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	total := result["total"].(float64)
	if total != 1 {
		t.Fatalf("expected 1 operation, got %v", total)
	}
}

func TestGetOperationByNonce(t *testing.T) {
	e, _, opStore := setup(t)

	op := &types.BridgeOperation{
		BridgeType: types.BridgeTypeNative, Direction: types.DirectionDeposit, Nonce: 42,
		SourceChain: "neo_n3", DestinationChain: "neo_x", SourceBlockHeight: 100,
		SourceTxHash: "0xtx", FromAddress: "f", ToAddress: "t",
		Timestamp: time.Now(), Status: types.StatusPending,
	}
	_ = opStore.SaveOperation(op)

	req := httptest.NewRequest(http.MethodGet, "/operations/42", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	var result []types.BridgeOperation
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(result) != 1 || result[0].Nonce != 42 {
		t.Fatalf("expected nonce 42, got %v", result)
	}
}

func TestGetOperationByNonce_NotFound(t *testing.T) {
	e, _, _ := setup(t)

	req := httptest.NewRequest(http.MethodGet, "/operations/999", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
}

func TestGetOperationByNonce_InvalidNonce(t *testing.T) {
	e, _, _ := setup(t)

	req := httptest.NewRequest(http.MethodGet, "/operations/abc", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestGetIndexerState_NotFound(t *testing.T) {
	e, _, _ := setup(t)

	// Fresh database has no indexer state, should return null values
	req := httptest.NewRequest(http.MethodGet, "/indexer/state", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	var result map[string]interface{}
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	// Both states should be nil when not found
	if result["neo_n3"] != nil || result["neo_x"] != nil {
		t.Fatalf("expected nil states for fresh indexer, got %v", result)
	}
}

func TestGetOperationByNonce_MultipleResults(t *testing.T) {
	e, _, opStore := setup(t)

	// Save operations with same nonce but different bridge types/directions
	op1 := &types.BridgeOperation{
		BridgeType: types.BridgeTypeNative, Direction: types.DirectionDeposit, Nonce: 100,
		SourceChain: "neo_n3", DestinationChain: "neo_x", SourceBlockHeight: 100,
		SourceTxHash: "0xtx1", FromAddress: "f", ToAddress: "t",
		Timestamp: time.Now(), Status: types.StatusPending,
	}
	op2 := &types.BridgeOperation{
		BridgeType: types.BridgeTypeToken, Direction: types.DirectionWithdrawal, Nonce: 100,
		SourceChain: "neo_x", DestinationChain: "neo_n3", SourceBlockHeight: 200,
		SourceTxHash: "0xtx2", FromAddress: "f", ToAddress: "t",
		Timestamp: time.Now(), Status: types.StatusCompleted,
	}
	_ = opStore.SaveOperation(op1)
	_ = opStore.SaveOperation(op2)

	req := httptest.NewRequest(http.MethodGet, "/operations/100", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	var result []types.BridgeOperation
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(result) != 2 {
		t.Fatalf("expected 2 operations, got %d", len(result))
	}
}

func TestGetSyncInstances(t *testing.T) {
	e, _, _ := setup(t)

	req := httptest.NewRequest(http.MethodGet, "/sync/instances", nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	var result []types.DirectionalInstanceSync
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
}

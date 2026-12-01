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

// The amount_format contract shared with the frontend (issue #32).
func TestAmountFormatContract(t *testing.T) {
	e, h, opStore := setup(t)
	s := func(v string) *string { return &v }
	ops := []*types.BridgeOperation{
		{BridgeType: types.BridgeTypeNative, Direction: types.DirectionWithdrawal, Nonce: 7, SourceChain: "neo_x", DestinationChain: "neo_n3",
			SourceTxHash: "0xa", Amount: s("12340000000"), Timestamp: time.Unix(1, 0), Status: types.StatusPending},
		{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, Nonce: 7, SourceChain: "neo_n3", DestinationChain: "neo_x",
			SourceTxHash: "0xb", TokenContract: s("ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5"), DestTokenContract: s("c28736dc83f4fd43d6fb832fd93c3ee7bb26828f"),
			Amount: s("5"), Timestamp: time.Unix(1, 0), Status: types.StatusPending},
		{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 7, SourceChain: "neo_n3", DestinationChain: "neo_x",
			SourceTxHash: "0xc", Timestamp: time.Unix(1, 0), Status: types.StatusPending},
	}
	for _, op := range ops {
		if err := opStore.SaveOperation(op); err != nil {
			t.Fatal(err)
		}
	}
	want := map[types.BridgeType]string{
		types.BridgeTypeNative:  `{"amount_decimals":8}`,
		types.BridgeTypeToken:   `{"amount_decimals":0,"display_precision":0}`,
		types.BridgeTypeMessage: ``,
	}
	check := func(bt types.BridgeType, raw map[string]json.RawMessage) {
		t.Helper()
		if got := string(raw["amount_format"]); got != want[bt] {
			t.Errorf("%s amount_format = %q, want %q", bt, got, want[bt])
		}
	}

	for _, path := range []string{"/operations", "/operations/7"} {
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		var list []map[string]json.RawMessage
		if path == "/operations" {
			var body struct{ Operations []map[string]json.RawMessage }
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			list = body.Operations
		} else if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
			t.Fatal(err)
		}
		if len(list) != 3 {
			t.Fatalf("%s: got %d operations", path, len(list))
		}
		for _, op := range list {
			var bt types.BridgeType
			_ = json.Unmarshal(op["bridge_type"], &bt)
			check(bt, op)
			if bt != types.BridgeTypeMessage && string(op["amount"]) != map[types.BridgeType]string{types.BridgeTypeNative: `"12340000000"`, types.BridgeTypeToken: `"5"`}[bt] {
				t.Errorf("%s: raw amount changed: %s", path, op["amount"])
			}
		}
	}

	bs := datastore.NewBridgeStateStore(h.store)
	for _, st := range []*types.DirectionalBridgeState{
		{InstanceID: "native:neo_x:neo_n3", BridgeType: types.BridgeTypeNative, SrcChain: "neo_x", DstChain: "neo_n3"},
		{InstanceID: "token:neo_n3:neo_x:neo", BridgeType: types.BridgeTypeToken, SrcChain: "neo_n3", DstChain: "neo_x",
			SrcToken: s("ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5"), DstToken: s("0xc28736dc83f4fd43d6fb832Fd93c3eE7bB26828f")},
		{InstanceID: "message:neo_n3:neo_x", BridgeType: types.BridgeTypeMessage, SrcChain: "neo_n3", DstChain: "neo_x"},
	} {
		if err := bs.SaveBridgeState(st); err != nil {
			t.Fatal(err)
		}
	}
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/sync/instances", nil))
	var instances []map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &instances); err != nil {
		t.Fatal(err)
	}
	if len(instances) != 3 {
		t.Fatalf("got %d instances: %s", len(instances), rec.Body.String())
	}
	for _, in := range instances {
		var bt types.BridgeType
		_ = json.Unmarshal(in["bridge_type"], &bt)
		check(bt, in)
	}
}

// GET /recovery/verification reports nulls before any run, then the
// persisted progress.
func TestGetRecoveryVerification(t *testing.T) {
	e, _, opStore := setup(t)
	get := func() map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/recovery/verification", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if out := get(); out["verification"] != nil || out["recovery"] != nil {
		t.Fatalf("empty: %v", out)
	}
	if err := opStore.SaveVerificationState(&datastore.VerificationState{Phase: "blocked", ScannedBlocks: 50, ScanSeconds: 10}); err != nil {
		t.Fatal(err)
	}
	if out := get(); out["verification"].(map[string]any)["phase"] != "blocked" || out["blocks_per_second"] != float64(5) {
		t.Fatalf("state: %v", out)
	}
}

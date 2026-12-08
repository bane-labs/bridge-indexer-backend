package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"

	"github.com/bane-labs/bridge-indexer-backend/internal/bridgeconfig"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// GET /bridges/config serves the collector's snapshot and never calls a
// chain. Synthetic: every chain call fails, so the reads are unavailable.
func TestGetBridgeConfig(t *testing.T) {
	e, h, _ := setup(t)
	RegisterMCP(e, h, nil)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/bridges/config", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("without a collector: %d", rec.Code)
	}
	if mcp := mcpCall(t, e, "get_bridge_config", "{}"); !mcp.IsError {
		t.Fatal("MCP config succeeded without a collector")
	}

	calls := 0
	down := errors.New("down")
	c := bridgeconfig.New(bridgeconfig.Chains{
		N3Invoke: func(context.Context, util.Uint160, string, []smartcontract.Parameter) (*result.Invoke, error) {
			calls++
			return nil, down
		},
		N3Count: func(context.Context) (uint32, error) { calls++; return 10, nil },
		NeoXCall: func(context.Context, common.Address, []byte, *big.Int) ([]byte, error) {
			calls++
			return nil, down
		},
		NeoXBlock: func(context.Context) (uint64, error) { calls++; return 0, down },
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	h.SetBridgeConfig(c)

	get := func() types.BridgeConfig {
		t.Helper()
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/bridges/config", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d", rec.Code)
		}
		var out types.BridgeConfig
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		mcp := mcpCall(t, e, "get_bridge_config", "{}")
		var response struct{ Config types.BridgeConfig }
		if mcp.IsError || json.Unmarshal(mcp.StructuredContent, &response) != nil || !reflect.DeepEqual(response.Config, out) {
			t.Fatalf("MCP config differs from REST: %s", mcp.StructuredContent)
		}
		return out
	}
	if s := get(); s.Native.NeoN3.Read.Status != "pending" || s.APIVersion != "v1" || calls != 0 {
		t.Fatalf("before the first refresh: %+v, %d calls", s.Native.NeoN3.Read, calls)
	}
	c.Refresh(context.Background())
	before := calls
	s := get()
	if s.Native.NeoN3.Read.Status != "unavailable" || s.Native.NeoN3.Read.Error != "rpc_error" || s.Native.NeoX.Read.Error != "height_unavailable" {
		t.Fatalf("after a failed refresh: %+v %+v", s.Native.NeoN3.Read, s.Native.NeoX.Read)
	}
	if calls != before {
		t.Fatal("a request called a chain")
	}
}

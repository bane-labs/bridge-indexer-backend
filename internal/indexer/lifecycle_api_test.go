package indexer

// Request-path tests of the lifecycle projection over recorded mainnet
// evidence (docs/fixtures/recovery-incidents.json), replayed through the
// recovery decoders. Where the fixture holds no source record for an
// operation, a legacy source record is synthesized and marked as such.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/labstack/echo/v4"

	"github.com/bane-labs/bridge-indexer-backend/internal/api"
	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

func serveOperations(t *testing.T, store *datastore.Store, opStore *datastore.OperationStore, nonce uint64) []map[string]any {
	t.Helper()
	e := echo.New()
	api.RegisterRoutes(e, api.NewHandler(store, opStore, nil, nil, nil))
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/operations/%d", nonce), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var out []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func pick(t *testing.T, ops []map[string]any, bt types.BridgeType, dir types.Direction) map[string]any {
	t.Helper()
	for _, op := range ops {
		if op["bridge_type"] == string(bt) && op["direction"] == string(dir) {
			return op
		}
	}
	t.Fatalf("no %s %s operation in %v", bt, dir, ops)
	return nil
}

// synthesizedSource stores a legacy source record for an operation whose
// source event is not in the fixture. Test data, not chain evidence.
func synthesizedSource(t *testing.T, opStore *datastore.OperationStore, op types.BridgeOperation) {
	t.Helper()
	op.SourceTxHash, op.FromAddress, op.ToAddress = "synthesized-source", "synthesized", "synthesized"
	op.Timestamp, op.Status = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), types.StatusPending
	if err := opStore.SaveOperation(&op); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleAPIOverRecordedMainnetEvidence(t *testing.T) {
	f := loadRecoveryFixture(t)

	t.Run("immediate distribution (NDMEME deposit 27)", func(t *testing.T) {
		store, opStore := openRecoveryStore(t)
		replayRecoveryCase(t, f, "ndmeme_27_neox_dest", store, opStore)
		replayRecoveryCase(t, f, "ndmeme_27_n3_source", store, opStore)
		op := pick(t, serveOperations(t, store, opStore, 27), types.BridgeTypeToken, types.DirectionDeposit)
		if op["settlementStatus"] != "settled" || !sameHash(op["settlement_tx_hash"].(string), ndmemeDestTx) || op["executionStatus"] != "executed" || op["execution_tx_hash"] != op["settlement_tx_hash"] {
			t.Fatalf("projection: %v", op)
		}
		if op["status"] != "completed" || !sameHash(op["source_tx_hash"].(string), ndmemeSourceTx) || op["token_contract"] != "57d1761945697a2257be76b756dcc9c19b512ff1" {
			t.Fatalf("legacy fields: %v", op)
		}
		// Token identity as decoded from the recorded N3 event selects NDMEME's event units.
		if af, _ := op["amount_format"].(map[string]any); af["amount_decimals"] != float64(8) || af["display_precision"] != nil {
			t.Fatalf("amount_format: %v", op["amount_format"])
		}
		lc := op["lifecycle"].(map[string]any)
		if lc["distribution"].(map[string]any)["position"] != "2" || lc["settlement"].(map[string]any)["block_height"] != float64(ndmemeDestBlk) {
			t.Fatalf("evidence: %v", lc)
		}
	})

	t.Run("token claim after relay (nonce 108)", func(t *testing.T) {
		store, opStore := openRecoveryStore(t)
		replayRecoveryCase(t, f, "neox_token_claim_108", store, opStore)
		src, dst := "ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5", "0xc28736dc83f4fd43d6fb832fd93c3ee7bb26828f"
		synthesizedSource(t, opStore, types.BridgeOperation{BridgeType: types.BridgeTypeToken, Direction: types.DirectionDeposit, Nonce: 108,
			SourceChain: "neo_n3", DestinationChain: "neo_x", TokenContract: &src, DestTokenContract: &dst})
		op := pick(t, serveOperations(t, store, opStore, 108), types.BridgeTypeToken, types.DirectionDeposit)
		if !sameHash(op["settlement_tx_hash"].(string), "0xf81aeb05ae05142e69eb61414cfdfcc8b947ac0019357ce9dddb3d1fb64c29f3") ||
			!sameHash(op["execution_tx_hash"].(string), "0xeba5f8409858a106934f567f9562e5ab9269835d938a6f64d0031a3ccfb04ab4") || op["executionStatus"] != "executed" {
			t.Fatalf("relay and claim: %v", op)
		}
		if claim := op["lifecycle"].(map[string]any)["claim"].(map[string]any); claim["kind"] != "call" || claim["position"] != "top-level" {
			t.Fatalf("claim evidence: %v", claim)
		}
	})

	t.Run("relayed and awaiting claim (GasClaimable 958)", func(t *testing.T) {
		store, opStore := openRecoveryStore(t)
		replayRecoveryCase(t, f, "neox_gas_claimable_958", store, opStore)
		synthesizedSource(t, opStore, types.BridgeOperation{BridgeType: types.BridgeTypeNative, Direction: types.DirectionDeposit, Nonce: 958, SourceChain: "neo_n3", DestinationChain: "neo_x"})
		op := pick(t, serveOperations(t, store, opStore, 958), types.BridgeTypeNative, types.DirectionDeposit)
		if op["settlementStatus"] != "settled" || op["lifecycle"].(map[string]any)["claimable"] == nil {
			t.Fatalf("claimable: %v", op)
		}
		if _, ok := op["executionStatus"]; ok {
			t.Fatalf("claim outcome published without coverage: %v", op)
		}
	})

	t.Run("distribution to a stuck legacy record (NEO withdrawal 11)", func(t *testing.T) {
		store, opStore := openRecoveryStore(t)
		// Synthesized legacy source record (stuck), not chain evidence; its
		// token pair is the one recorded in the N3 evidence.
		stuck := &types.BridgeOperation{BridgeType: types.BridgeTypeToken, Direction: types.DirectionWithdrawal, Nonce: 11, SourceChain: "neo_x", DestinationChain: "neo_n3",
			TokenContract: &neoWithdrawal11.SourceToken, DestTokenContract: &neoWithdrawal11.DestinationToken, Status: types.StatusStuck}
		if err := opStore.SaveOperation(stuck); err != nil {
			t.Fatal(err)
		}
		replayRecoveryCase(t, f, "neo_withdrawal_11_n3", store, opStore)
		op := pick(t, serveOperations(t, store, opStore, 11), types.BridgeTypeToken, types.DirectionWithdrawal)
		if op["executionStatus"] != "executed" || !sameHash(op["execution_tx_hash"].(string), neo11Tx) || op["settlementStatus"] != "settled" {
			t.Fatalf("projection: %v", op)
		}
	})

	t.Run("executable message relayed, awaiting execution (message 15)", func(t *testing.T) {
		store, opStore := openRecoveryStore(t)
		synthesizedSource(t, opStore, types.BridgeOperation{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionWithdrawal, Nonce: 15,
			SourceChain: "neo_x", DestinationChain: "neo_n3"})
		replayRecoveryCase(t, f, "message_withdrawal_15_n3", store, opStore)
		op := pick(t, serveOperations(t, store, opStore, 15), types.BridgeTypeMessage, types.DirectionWithdrawal)
		if op["settlementStatus"] != "settled" || !sameHash(op["settlement_tx_hash"].(string), "def33b868178c301b2f2ebd874e45f12e89a911b0aca4fc29828d3808528924e") {
			t.Fatalf("settlement: %v", op)
		}
		msg := op["message"].(map[string]any)
		md := msg["metadata"].(map[string]any)
		if msg["type"] != "execute" || msg["metadata_source"] != "destination_store" || !strings.HasPrefix(msg["metadata_hex"].(string), "0x4004") || md["timestamp"] == nil {
			t.Fatalf("message: %v", msg)
		}
		// N3 Store metadata of a Neo X-origin message keeps Neo X seconds.
		if ts := metadataTime(t, msg); ts != "2026-11-08T10:05:02Z" {
			t.Fatalf("metadata timestamp %s", ts)
		}
		if _, ok := md["sender"]; ok {
			t.Fatalf("sender published from relayer-encoded Store metadata: %v", md)
		}
		if _, ok := op["executionStatus"]; ok {
			t.Fatalf("execution outcome published without coverage: %v", op)
		}
	})
}

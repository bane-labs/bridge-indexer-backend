package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"slices"
	"testing"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"

	"github.com/bane-labs/bridge-indexer-backend/internal/bridgeconfig"
	"github.com/bane-labs/bridge-indexer-backend/internal/datastore"
	"github.com/bane-labs/bridge-indexer-backend/internal/monitor"
	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

type recordingReporter struct{ notify func(string, uint64) }

func (r *recordingReporter) SetConfigChangeNotifier(n func(string, uint64)) { r.notify = n }

// Every indexer gets the collector's notifier, and unlisted token pairs ask
// the collector for their amount decimals (synthetic chains: all down).
func TestConnectBridgeConfig(t *testing.T) {
	t.Cleanup(func() { types.SetTokenAmountDecimals(nil) })
	down := errors.New("down")
	var counts int
	c := bridgeconfig.New(bridgeconfig.Chains{
		N3Invoke: func(context.Context, util.Uint160, string, []smartcontract.Parameter) (*result.Invoke, error) {
			return nil, down
		},
		N3Count:   func(context.Context) (uint32, error) { counts++; return 0, down },
		NeoXCall:  func(context.Context, common.Address, []byte, *big.Int) ([]byte, error) { return nil, down },
		NeoXBlock: func(context.Context) (uint64, error) { return 0, down },
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	// A previous source that derives 7 for any pair: connecting replaces it.
	types.SetTokenAmountDecimals(func(string, string, string) (int, bool) { return 7, true })
	n3, neox := &recordingReporter{}, &recordingReporter{}
	connectBridgeConfig(c, monitor.NewSyncComputer(datastore.NewBridgeStateStore(memStore(t)), nil), n3, neox)
	if n3.notify == nil || neox.notify == nil {
		t.Fatal("an indexer is not connected")
	}
	n3.notify("neo_n3", 5) // must not block without a running collector
	neox.notify("neo_x", 5)
	a, b := "0xaa", "0xbb"
	// The collector, which knows no pairs, answers: no format, and no chain
	// call.
	if f := types.AmountFormatFor(types.BridgeTypeToken, "neo_n3", &a, &b); f != nil || counts != 0 {
		t.Fatalf("format %+v, chain calls %d", f, counts)
	}
}

func memStore(t *testing.T) *datastore.Store {
	t.Helper()
	opts := badger.DefaultOptions("").WithInMemory(true)
	opts.Logger = nil
	db, err := badger.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return datastore.NewStoreFromDB(db, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

type revert struct{}

func (revert) Error() string          { return "execution reverted" }
func (revert) ErrorCode() int         { return 3 }
func (revert) ErrorData() interface{} { return "0x" }

// The collector confirms an unused registered pair for the shared sync
// computation once connected, from its latest refresh (#72). Synthetic chains: one token registered
// on both, both token bridges at nonce 0 with the zero root, every other
// getter failing; nothing is stored.
func TestConnectBridgeConfigConfirmsUnusedPairs(t *testing.T) {
	n3Token, _ := util.Uint160DecodeStringLE("ef4073a0f2b305a38ec4050e4d3d28bc40ea63f5")
	xToken := common.HexToAddress("0xc28736dc83f4fd43d6fb832fd93c3ee7bb26828f")
	down := errors.New("down")
	neoXDown := false
	zero := stackitem.NewByteArray(make([]byte, 32))
	state := func() stackitem.Item { return stackitem.NewArray([]stackitem.Item{stackitem.Make(0), zero}) }
	sel := func(sig string) []byte { return crypto.Keccak256([]byte(sig))[:4] }
	word := func(b []byte) []byte { return common.LeftPadBytes(b, 32) }
	c := bridgeconfig.New(bridgeconfig.Chains{
		N3Count: func(context.Context) (uint32, error) { return 1000, nil },
		N3Invoke: func(_ context.Context, _ util.Uint160, method string, _ []smartcontract.Parameter) (*result.Invoke, error) {
			var it stackitem.Item
			switch method {
			case "getRegisteredTokens":
				it = stackitem.NewArray([]stackitem.Item{stackitem.NewByteArray(n3Token.BytesBE())})
			case "getTokenBridge":
				cp := slices.Clone(xToken.Bytes())
				slices.Reverse(cp)
				it = stackitem.NewArray([]stackitem.Item{stackitem.Make(1), state(), state(),
					stackitem.NewArray([]stackitem.Item{stackitem.NewByteArray(cp), stackitem.Make(1), stackitem.Make(1), stackitem.Make(9), stackitem.Make(100), stackitem.Make(0)})})
			default:
				return nil, down
			}
			return &result.Invoke{State: "HALT", Stack: []stackitem.Item{it}}, nil
		},
		NeoXBlock: func(context.Context) (uint64, error) {
			if neoXDown {
				return 0, down
			}
			return 500, nil
		},
		NeoXCall: func(_ context.Context, _ common.Address, data []byte, _ *big.Int) ([]byte, error) {
			switch {
			case bytes.HasPrefix(data, sel("registeredTokens(uint256)")):
				if new(big.Int).SetBytes(data[4:]).Sign() == 0 {
					return word(xToken.Bytes()), nil
				}
				return nil, revert{} // the verified end
			case bytes.HasPrefix(data, sel("tokenBridges(address)")):
				out := word([]byte{1})                   // paused
				out = append(out, make([]byte, 4*32)...) // deposit and withdrawal state: nonce 0, zero root
				display := slices.Clone(n3Token.BytesBE())
				slices.Reverse(display) // the N3 hash in display order
				out = append(out, word(display)...)
				for _, v := range []int64{1, 1, 9, 100, 0} {
					out = append(out, word(big.NewInt(v).Bytes())...)
				}
				return out, nil
			}
			return nil, down
		},
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() { types.SetTokenAmountDecimals(nil) })
	// Connected before the first refresh, as at startup: nothing is
	// confirmed until a refresh has read the pair.
	sc := monitor.NewSyncComputer(datastore.NewBridgeStateStore(memStore(t)), nil)
	connectBridgeConfig(c, sc)
	if rows, err := sc.ComputeAll(); err != nil || len(rows) != 0 {
		t.Fatalf("before the first refresh: %v %+v", err, rows)
	}
	c.Refresh(context.Background())
	rows, err := sc.ComputeAll()
	if err != nil || len(rows) != 2 {
		t.Fatalf("%v %+v (pairs %+v)", err, rows, c.TokenPairs())
	}
	for _, r := range rows {
		if r.Status != types.DirectionalSyncStatusSynced || !r.SrcInitial || !r.DstInitial ||
			r.SrcInitialEvidence != "contract_state" || r.DstInitialEvidence != "contract_state" || r.SrcBlockNumber != nil || r.DstObservedAt != nil {
			t.Fatalf("%+v", r)
		}
	}

	// A refresh whose Neo X reads fail: the pair stays listed, unconfirmed.
	neoXDown = true
	c.Refresh(context.Background())
	if rows, err = sc.ComputeAll(); err != nil || len(rows) != 2 {
		t.Fatalf("after a stale refresh: %v %+v", err, rows)
	}
	for _, r := range rows {
		if r.Status != types.DirectionalSyncStatusUnknown || r.Reason != types.DirectionalSyncReasonMissingState || r.SrcInitial || r.DstInitial {
			t.Fatalf("after a stale refresh: %+v", r)
		}
	}
}

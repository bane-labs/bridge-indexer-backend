package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"

	"github.com/bane-labs/bridge-indexer-backend/internal/bridgeconfig"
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
	connectBridgeConfig(c, n3, neox)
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

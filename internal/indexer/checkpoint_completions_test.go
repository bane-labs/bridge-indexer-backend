package indexer

import (
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	ethtypes "github.com/ethereum/go-ethereum/core/types"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// The live Neo X processor records N3 deposit completions instead of writing
// them; the Neo X indexer picks the recorder up from its processor and its
// checkpoint applies them. Synthetic log and record.
func TestLiveNeoXCompletionsCommitWithCheckpoint(t *testing.T) {
	store, opStore := openRecoveryStore(t)
	deposit := &types.BridgeOperation{BridgeType: types.BridgeTypeNative, Direction: types.DirectionDeposit, Nonce: 5, SourceChain: chainN3, DestinationChain: chainNeoX,
		SourceTxHash: "0xn3", Timestamp: time.Unix(1_765_000_000, 0), Status: types.StatusPending}
	if err := opStore.SaveOperation(deposit); err != nil {
		t.Fatal(err)
	}
	rec := NewCheckpointCompletions(opStore)
	proc := NewNeoXEventProcessor(rec, testTokenBridgeAddr, testMessageBridgeAddr, nil)
	idx := NewNeoXIndexer(nil, store, opStore, nil, proc, nil, 0, 1, nil, nil)
	if idx.completions != rec {
		t.Fatal("indexer did not take the processor's recorder")
	}
	log := ethtypes.Log{Address: common.HexToAddress(testTokenBridgeAddr), Topics: []common.Hash{sigNativeDeposit, padUint256(5), padAddress(common.HexToAddress("0x01"))},
		BlockNumber: 700, TxHash: common.HexToHash("0xdist")}
	if _, _, err := proc.ProcessLog(log, time.Unix(1_765_000_100, 0)); err != nil {
		t.Fatal(err)
	}
	if got, _ := opStore.GetOperation(types.BridgeTypeNative, types.DirectionDeposit, 5); got.Status != types.StatusPending {
		t.Fatalf("written outside the checkpoint: %+v", got)
	}
	completions := rec.take()
	if len(completions) != 1 || completions[0].Nonce != 5 || completions[0].DestBlock != 700 {
		t.Fatalf("recorded: %+v", completions)
	}
	if err := store.SaveNeoXCheckpoint(&types.IndexerState{Chain: chainNeoX, LastBlockHeight: 700}, nil, nil, nil, completions); err != nil {
		t.Fatal(err)
	}
	got, _ := opStore.GetOperation(types.BridgeTypeNative, types.DirectionDeposit, 5)
	if got.Status != types.StatusCompleted || got.DestTxHash == nil || *got.DestTxHash != common.HexToHash("0xdist").Hex() {
		t.Fatalf("checkpoint: %+v", got)
	}
}

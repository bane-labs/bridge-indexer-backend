package datastore

// Synthetic records: the Neo X NeoToEvmRootUpdate mirror and N3 MessageSend
// source operations are built in memory.

import (
	"log/slog"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

var (
	n3SendTime     = time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC) // N3 block time of MessageSend 15
	neoxRelayTime  = time.Date(2026, 3, 1, 10, 4, 0, 0, time.UTC) // Neo X block time of its root update
	messageDeposit = BuildInstanceID("message", "neo_n3", "neo_x", nil, nil)
)

func messageSend(nonce uint64, height uint64, tx string, at time.Time, root string) *types.BridgeOperation {
	return &types.BridgeOperation{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: nonce,
		SourceChain: "neo_n3", DestinationChain: "neo_x", SourceBlockHeight: height, SourceTxHash: tx, Root: &root,
		FromAddress: "unknown", Timestamp: at, Status: types.StatusPending}
}

func newProvenanceStores(t *testing.T) (*Store, *BridgeStateStore, *OperationStore) {
	t.Helper()
	s := newTestStore(t)
	bs := NewBridgeStateStore(s)
	return s, bs, NewOperationStore(s, bs)
}

// The Neo X root update for nonce 15 is indexed before the N3 MessageSend
// it relays: the real N3 source evidence must still become the source state.
func TestMirrorBeforeSourceKeepsSourceProvenance(t *testing.T) {
	s, bs, opStore := newProvenanceStores(t)
	if err := opStore.UpdateMessageDepositMirror(15, "aa", 5000, "0xrelay", neoxRelayTime); err != nil {
		t.Fatal(err)
	}
	send := messageSend(15, 2400, "0xsend", n3SendTime, "aa")
	ops, err := bs.BuildSourceStateWriteOps([]*types.BridgeOperation{send})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.BatchWrite(ops); err != nil {
		t.Fatal(err)
	}
	st, err := bs.GetBridgeState(messageDeposit)
	if err != nil {
		t.Fatal(err)
	}
	if src := st.SourceState; src.BlockNumber != 2400 || src.TxHash != "0xsend" || !src.ObservedAt.Equal(n3SendTime) || src.Synthetic {
		t.Fatalf("source state: %+v", src)
	}
	if dst := st.DestState; dst.BlockNumber != 5000 || !dst.ObservedAt.Equal(neoxRelayTime) {
		t.Fatalf("destination state: %+v", dst)
	}
}

// legacyMirror stores the source and destination states the mirror wrote
// before this change: the source had block 0, no transaction and the Neo X
// block time.
func legacyMirror(t *testing.T, s *Store, nonce uint64, root string) {
	t.Helper()
	if err := s.Set(bridgeStateKey(messageDeposit), &types.DirectionalBridgeState{InstanceID: messageDeposit, BridgeType: types.BridgeTypeMessage, SrcChain: "neo_n3", DstChain: "neo_x"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(bridgeSrcPrefix+messageDeposit, &types.ChainState{Nonce: nonce, Root: &root, ObservedAt: neoxRelayTime}); err != nil {
		t.Fatal(err)
	}
	if err := s.Set(bridgeDstPrefix+messageDeposit, BuildDestChainState(nonce, 5000, "0xrelay", neoxRelayTime, &root)); err != nil {
		t.Fatal(err)
	}
}

func sourceState(t *testing.T, bs *BridgeStateStore) *types.ChainState {
	t.Helper()
	st, err := bs.GetBridgeState(messageDeposit)
	if err != nil {
		t.Fatal(err)
	}
	return st.SourceState
}

// The mirror only writes source bookkeeping: no N3 block, transaction or
// time, and the Neo X observation stays on the destination side.
func TestMirrorSeparatesSourceAndDestinationProvenance(t *testing.T) {
	_, bs, opStore := newProvenanceStores(t)
	if err := opStore.UpdateMessageDepositMirror(15, "aa", 5000, "0xrelay", neoxRelayTime); err != nil {
		t.Fatal(err)
	}
	st, _ := bs.GetBridgeState(messageDeposit)
	if src := st.SourceState; !src.Synthetic || src.BlockNumber != 0 || src.TxHash != "" || !src.ObservedAt.IsZero() || *src.Root != "aa" {
		t.Fatalf("source bookkeeping: %+v", src)
	}
	if dst := st.DestState; dst.Synthetic || dst.BlockNumber != 5000 || dst.TxHash != "0xrelay" || !dst.ObservedAt.Equal(neoxRelayTime) {
		t.Fatalf("destination: %+v", dst)
	}
}

// Equal nonces: verified evidence replaces bookkeeping, never the reverse.
func TestEqualNonceSourceReplacement(t *testing.T) {
	write := func(t *testing.T, s *Store, bs *BridgeStateStore, op *types.BridgeOperation) {
		t.Helper()
		ops, err := bs.BuildSourceStateWriteOps([]*types.BridgeOperation{op})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.BatchWrite(ops); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("source first, then mirror", func(t *testing.T) {
		s, bs, opStore := newProvenanceStores(t)
		send := messageSend(15, 2400, "0xsend", n3SendTime, "aa")
		send.Root = nil // a MessageSend without a root is still the observed request
		write(t, s, bs, send)
		if err := opStore.UpdateMessageDepositMirror(15, "aa", 5000, "0xrelay", neoxRelayTime); err != nil {
			t.Fatal(err)
		}
		if src := sourceState(t, bs); src.BlockNumber != 2400 || src.TxHash != "0xsend" || src.Synthetic {
			t.Fatalf("source replaced by the mirror: %+v", src)
		}
	})
	t.Run("legacy mirror, then source", func(t *testing.T) {
		s, bs, _ := newProvenanceStores(t)
		legacyMirror(t, s, 15, "aa")
		write(t, s, bs, messageSend(15, 2400, "0xsend", n3SendTime, "aa"))
		if src := sourceState(t, bs); src.BlockNumber != 2400 || !src.ObservedAt.Equal(n3SendTime) {
			t.Fatalf("legacy mirror kept: %+v", src)
		}
	})
	t.Run("rootless source does not drop the root", func(t *testing.T) {
		s, bs, opStore := newProvenanceStores(t)
		if err := opStore.UpdateMessageDepositMirror(15, "aa", 5000, "0xrelay", neoxRelayTime); err != nil {
			t.Fatal(err)
		}
		send := messageSend(15, 2400, "0xsend", n3SendTime, "aa")
		send.Root = nil
		write(t, s, bs, send)
		if src := sourceState(t, bs); !src.Synthetic || src.Root == nil {
			t.Fatalf("root lost: %+v", src)
		}
	})
	t.Run("mirror ahead stays bookkeeping", func(t *testing.T) {
		s, bs, opStore := newProvenanceStores(t)
		write(t, s, bs, messageSend(14, 2390, "0xsend14", n3SendTime, "a1"))
		if err := opStore.UpdateMessageDepositMirror(15, "aa", 5000, "0xrelay", neoxRelayTime); err != nil {
			t.Fatal(err)
		}
		if src := sourceState(t, bs); src.Nonce != 15 || !src.Synthetic || !src.ObservedAt.IsZero() {
			t.Fatalf("mirror ahead: %+v", src)
		}
	})
}

// A restart rebuild neither fabricates provenance nor replaces it: it
// keeps observed sources, does not repair legacy mirrors on its own, and
// leaves an unknown completion time unavailable.
func TestRebuildKeepsProvenance(t *testing.T) {
	s, bs, opStore := newProvenanceStores(t)
	send := messageSend(15, 2400, "0xsend", n3SendTime, "aa")
	if err := opStore.SaveOperation(send); err != nil {
		t.Fatal(err)
	}
	legacyMirror(t, s, 15, "aa")
	if err := bs.RebuildFromOperations(slog.Default()); err != nil {
		t.Fatal(err)
	}
	if src := sourceState(t, bs); src.BlockNumber != 0 || src.TxHash != "" {
		t.Fatalf("rebuild rewrote the stored source: %+v", src)
	}
	// An observed source survives a rebuild unchanged.
	if err := s.Set(bridgeSrcPrefix+messageDeposit, BuildSourceChainState(send)); err != nil {
		t.Fatal(err)
	}
	if err := bs.RebuildFromOperations(slog.Default()); err != nil {
		t.Fatal(err)
	}
	if src := sourceState(t, bs); src.BlockNumber != 2400 || !src.ObservedAt.Equal(n3SendTime) {
		t.Fatalf("rebuild of an observed source: %+v", src)
	}

	// A completed operation without a completion time: no restart time.
	_, gbs, gopStore := newProvenanceStores(t)
	dstTx, dstBlock := "0xdst", uint64(7)
	done := &types.BridgeOperation{BridgeType: types.BridgeTypeNative, Direction: types.DirectionDeposit, Nonce: 3, SourceChain: "neo_n3", DestinationChain: "neo_x",
		SourceBlockHeight: 10, SourceTxHash: "0xs", Timestamp: n3SendTime, Status: types.StatusCompleted, DestTxHash: &dstTx, DestBlockHeight: &dstBlock}
	if err := gopStore.SaveOperation(done); err != nil {
		t.Fatal(err)
	}
	if err := gbs.RebuildFromOperations(nil); err != nil {
		t.Fatal(err)
	}
	st, _ := gbs.GetBridgeState(BuildInstanceID("native", "neo_n3", "neo_x", nil, nil))
	if !st.DestState.ObservedAt.IsZero() || st.DestState.BlockNumber != 7 || !st.SourceState.ObservedAt.Equal(n3SendTime) {
		t.Fatalf("rebuilt states: %+v %+v", st.SourceState, st.DestState)
	}
}

// A recovered N3 MessageSend replaces the bookkeeping at its nonce.
func TestRecoveredSourceReplacesMirror(t *testing.T) {
	s, bs, opStore := newProvenanceStores(t)
	legacyMirror(t, s, 15, "aa")
	if err := opStore.BeginRecovery(recoveryManifest("neo_n3", 2000, 2500)); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, opStore, recoveryRange("neo_n3", 2000, 2500), RecoveryBatch{Operations: []*types.BridgeOperation{messageSend(15, 2400, "0xsend", n3SendTime, "aa")}})
	if src := sourceState(t, bs); src.BlockNumber != 2400 || src.TxHash != "0xsend" || !src.ObservedAt.Equal(n3SendTime) || src.Synthetic {
		t.Fatalf("recovered source: %+v", src)
	}
}

// The same rule on the destination side: evidence replaces synthetic
// bookkeeping at the same nonce, never the reverse.
func TestEqualNonceDestinationReplacement(t *testing.T) {
	root := "aa"
	synthetic := &types.ChainState{Synthetic: true, Nonce: 3, Root: &root, BlockNumber: 42, TxHash: "0xsource"}
	evidence := &types.ChainState{Nonce: 3, BlockNumber: 900, TxHash: "0xarrival"}
	if !shouldReplaceChainState(synthetic, &types.ChainState{Nonce: 3, Root: &root, BlockNumber: 900, TxHash: "0xarrival"}) {
		t.Fatal("evidence did not replace synthetic bookkeeping")
	}
	if shouldReplaceChainState(evidence, synthetic) {
		t.Fatal("synthetic bookkeeping replaced evidence")
	}
	if shouldReplaceChainState(synthetic, evidence) {
		t.Fatal("rootless evidence dropped the root")
	}
}

package datastore

import (
	"fmt"
	"testing"
	"time"
)

func TestRepairMessageDepositSourceProvenance(t *testing.T) {
	// Restored from the stored source operation; a dry run writes nothing.
	s, bs, opStore := newProvenanceStores(t)
	if r, err := bs.RepairMessageDepositSourceProvenance(false); r != nil || err != nil {
		t.Fatalf("absent state: %+v %v", r, err)
	}
	legacyMirror(t, s, 15, "aa")
	if err := opStore.SaveOperation(messageSend(15, 2400, "0xsend", n3SendTime, "aa")); err != nil {
		t.Fatal(err)
	}
	r, err := bs.RepairMessageDepositSourceProvenance(false)
	if err != nil || r.Action != "restored" || r.Applied || r.After.BlockNumber != 2400 || !r.After.ObservedAt.Equal(n3SendTime) {
		t.Fatalf("dry run: %+v %v", r, err)
	}
	if src := sourceState(t, bs); src.TxHash != "" {
		t.Fatal("dry run wrote")
	}
	if r, err = bs.RepairMessageDepositSourceProvenance(true); err != nil || !r.Applied {
		t.Fatalf("apply: %+v %v", r, err)
	}
	if r, err = bs.RepairMessageDepositSourceProvenance(true); err != nil || r.Action != "none" || r.Applied || r.Reason != "the source state has source provenance" {
		t.Fatalf("second run: %+v %v", r, err)
	}

	// No source operation at that nonce: marked unavailable, root kept.
	s2, bs2, _ := newProvenanceStores(t)
	legacyMirror(t, s2, 15, "aa")
	r, err = bs2.RepairMessageDepositSourceProvenance(true)
	if err != nil || r.Action != "marked_unavailable" || !r.After.Synthetic || !r.After.ObservedAt.IsZero() || *r.After.Root != "aa" {
		t.Fatalf("unavailable: %+v %v", r, err)
	}
	if st, _ := bs2.GetBridgeState(messageDeposit); !st.DestState.ObservedAt.Equal(neoxRelayTime) {
		t.Fatalf("destination touched: %+v", st.DestState)
	}
	if r, err = bs2.RepairMessageDepositSourceProvenance(true); err != nil || r.Action != "none" || r.Applied ||
		r.Reason != "already marked unavailable: no N3 source operation stored at this nonce" {
		t.Fatalf("idempotent: %+v %v", r, err)
	}

	// A stored source operation without a root does not replace a rooted
	// state (as in live indexing): marked unavailable, with the reason.
	s4, bs4, opStore4 := newProvenanceStores(t)
	legacyMirror(t, s4, 15, "aa")
	rootless := messageSend(15, 2400, "0xsend", n3SendTime, "")
	rootless.Root = nil
	if err := opStore4.SaveOperation(rootless); err != nil {
		t.Fatal(err)
	}
	r, err = bs4.RepairMessageDepositSourceProvenance(false)
	if err != nil || r.Action != "marked_unavailable" || r.Reason != "the stored N3 source operation at this nonce has no root" {
		t.Fatalf("rootless operation: %+v %v", r, err)
	}

	// An observed source at block 0 (a valid height) is left alone.
	s3, bs3, _ := newProvenanceStores(t)
	if err := s3.Set(bridgeSrcPrefix+messageDeposit, BuildSourceChainState(messageSend(15, 0, "0xgenesis", n3SendTime, "aa"))); err != nil {
		t.Fatal(err)
	}
	if r, err = bs3.RepairMessageDepositSourceProvenance(true); err != nil || r.Action != "none" || r.Applied {
		t.Fatalf("block 0 with a transaction: %+v %v", r, err)
	}
}

// #66: a source state marked synthetic after #50 while the N3 request of its
// nonce is not stored, although earlier requests are. The preview says so
// (the latest stored request is below the state's nonce) and never borrows
// that request's provenance; once the request is stored, it is restored.
func TestSourceProvenancePreviewLatestRequestNotStored(t *testing.T) {
	_, bs, opStore := newProvenanceStores(t)
	// Nonces 9 to 11: their keys sort as text (10, 11, 9), so only a
	// numeric maximum finds 11.
	for nonce := uint64(9); nonce <= 11; nonce++ {
		if err := opStore.SaveOperation(messageSend(nonce, 2300+nonce, fmt.Sprintf("0xsend%d", nonce), n3SendTime, "bb")); err != nil {
			t.Fatal(err)
		}
	}
	// The live Neo X mirror (since #50) for nonce 12: synthetic source
	// bookkeeping.
	if err := opStore.UpdateMessageDepositMirror(12, "cc", 5012, "0xrelay12", neoxRelayTime); err != nil {
		t.Fatal(err)
	}
	r, err := bs.RepairMessageDepositSourceProvenance(true)
	if err != nil || r.Action != "none" || r.Applied || r.LatestStoredSourceNonce == nil || *r.LatestStoredSourceNonce != 11 ||
		r.Reason != "already marked unavailable: no N3 source operation stored at this nonce" {
		t.Fatalf("preview: %+v %v", r, err)
	}
	if after := sourceState(t, bs); !after.Synthetic || after.Nonce != 12 || after.TxHash != "" || after.BlockNumber != 0 || !after.ObservedAt.IsZero() {
		t.Fatalf("another nonce's provenance used: %+v", after)
	}

	// Test-only setup: the request of nonce 12 becomes a stored operation
	// without raising the state (live indexing or recovery would raise it
	// themselves). The preview restores from it, and only from it.
	if err := opStore.SaveOperation(messageSend(12, 2312, "0xsend12", n3SendTime.Add(time.Minute), "cc")); err != nil {
		t.Fatal(err)
	}
	r, err = bs.RepairMessageDepositSourceProvenance(false)
	if err != nil || r.Action != "restored" || r.After.TxHash != "0xsend12" || r.After.BlockNumber != 2312 || *r.LatestStoredSourceNonce != 12 {
		t.Fatalf("restorable: %+v %v", r, err)
	}
}

package datastore

import "testing"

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
	if r, err = bs.RepairMessageDepositSourceProvenance(true); r != nil || err != nil {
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
	if r, err = bs2.RepairMessageDepositSourceProvenance(true); r != nil || err != nil {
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
	if r, err = bs3.RepairMessageDepositSourceProvenance(true); r != nil || err != nil {
		t.Fatalf("block 0 with a transaction: %+v %v", r, err)
	}
}

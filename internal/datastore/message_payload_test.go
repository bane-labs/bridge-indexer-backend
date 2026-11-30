package datastore

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

// Synthetic evidence. A message record stored before message payloads were
// captured (type only) gains the payload when recovery replays the same
// MessageSend, without conflicting with its stored type evidence; live
// re-processing afterwards is idempotent; different bytes conflict.
func TestMessagePayloadReplayOverExistingRecord(t *testing.T) {
	s := newTestStore(t)
	os := NewOperationStore(s, nil)
	id := OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 9}
	typeEv := lifecycleEvidence("neo_n3", "send-9", 20)
	typeEv.Payload = json.RawMessage(`{"metadata":"40"}`)
	typeObs := LifecycleObservation{Identity: id, Fact: FactMessageType, Evidence: typeEv, MessageType: "execute"}
	payloadEv := typeEv
	payloadEv.Payload = json.RawMessage(`{"message":"0xcafe"}`)
	payloadObs := LifecycleObservation{Identity: id, Fact: FactMessagePayload, Evidence: payloadEv}

	// Record as written before this change.
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 30}, nil, nil, []LifecycleObservation{typeObs}); err != nil {
		t.Fatal(err)
	}
	if l, _ := os.GetLifecycle(id); l.MessagePayload != nil {
		t.Fatal("payload invented for an existing record")
	}
	// Recovery replays the same MessageSend: type again plus the payload.
	if err := os.BeginRecovery(recoveryManifest("neo_n3", 0, 30)); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, os, recoveryRange("neo_n3", 0, 30), RecoveryBatch{Observations: []LifecycleObservation{typeObs, payloadObs}})
	l, err := os.GetLifecycle(id)
	if err != nil || l.MessagePayload == nil || string(l.MessageTypeEvidence.Payload) != `{"metadata":"40"}` {
		t.Fatalf("after replay: %+v %v", l, err)
	}
	if b, err := MessagePayloadBytes(l.MessagePayload); err != nil || string(b) != "\xca\xfe" {
		t.Fatalf("payload bytes %x %v", b, err)
	}
	// Live re-processing of the same block is idempotent.
	if err := s.SaveN3LifecycleCheckpoint(&types.IndexerState{Chain: "neo_n3", LastBlockHeight: 31}, nil, nil, []LifecycleObservation{typeObs, payloadObs}); err != nil {
		t.Fatalf("idempotent retry: %v", err)
	}
	// Different bytes for the same message conflict and change nothing.
	other := payloadObs
	other.Evidence.Payload = json.RawMessage(`{"message":"0x"}`)
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{other}); err == nil || !strings.Contains(err.Error(), "conflicting message_payload") {
		t.Fatalf("conflict: %v", err)
	}
	if l, _ := os.GetLifecycle(id); string(l.MessagePayload.Payload) != `{"message":"0xcafe"}` {
		t.Fatalf("payload replaced: %s", l.MessagePayload.Payload)
	}
}

func TestMessagePayloadValidationAndIsolation(t *testing.T) {
	os := NewOperationStore(newTestStore(t), nil)
	ev := func(chain, payload string) LifecycleEvidence {
		e := lifecycleEvidence(chain, "send", 5)
		e.Payload = json.RawMessage(payload)
		return e
	}
	deposit := OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 3}
	withdrawal := OperationIdentity{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionWithdrawal, Nonce: 3}
	for name, o := range map[string]LifecycleObservation{
		"non-message":       {Identity: tokenID(types.DirectionDeposit, 3, "aa", "bb"), Fact: FactMessagePayload, Evidence: ev("neo_n3", `{"message":"0x01"}`)},
		"destination chain": {Identity: deposit, Fact: FactMessagePayload, Evidence: ev("neo_x", `{"message":"0x01"}`)},
		"missing message":   {Identity: deposit, Fact: FactMessagePayload, Evidence: ev("neo_n3", `{"metadata":"01"}`)},
		"no 0x prefix":      {Identity: deposit, Fact: FactMessagePayload, Evidence: ev("neo_n3", `{"message":"01"}`)},
		"not hex":           {Identity: deposit, Fact: FactMessagePayload, Evidence: ev("neo_n3", `{"message":"0xzz"}`)},
	} {
		if err := os.ApplyLifecycleObservations([]LifecycleObservation{o}); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	// Same nonce, other direction: separate records.
	if err := os.ApplyLifecycleObservations([]LifecycleObservation{
		{Identity: deposit, Fact: FactMessagePayload, Evidence: ev("neo_n3", `{"message":"0x"}`)},
		{Identity: withdrawal, Fact: FactMessagePayload, Evidence: ev("neo_x", `{"message":"0x02"}`)},
	}); err != nil {
		t.Fatal(err)
	}
	d, _ := os.GetLifecycle(deposit)
	w, _ := os.GetLifecycle(withdrawal)
	if b, err := MessagePayloadBytes(d.MessagePayload); err != nil || b == nil || len(b) != 0 {
		t.Fatalf("observed empty message: %x %v", b, err)
	}
	if string(w.MessagePayload.Payload) != `{"message":"0x02"}` {
		t.Fatalf("direction mixed: %s", w.MessagePayload.Payload)
	}
}

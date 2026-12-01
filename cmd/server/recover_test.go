package main

import (
	"errors"
	"testing"
	"time"

	"github.com/bane-labs/bridge-indexer-backend/internal/types"
)

func TestResolveTargetHeight(t *testing.T) {
	head := func() (uint64, error) { return 8_400_000, nil }
	checkpoint := func() (uint64, error) { return 8_399_000, nil }
	for spec, want := range map[string]uint64{"123": 123, "head": 8_400_000, "checkpoint": 8_399_000} {
		if got, err := resolveTargetHeight(spec, head, checkpoint); err != nil || got != want {
			t.Fatalf("%s: %d %v", spec, got, err)
		}
	}
	if _, err := resolveTargetHeight("-1", head, checkpoint); err == nil {
		t.Fatal("negative target accepted")
	}
	missing := errors.New("no checkpoint")
	if _, err := resolveTargetHeight("checkpoint", head, func() (uint64, error) { return 0, missing }); !errors.Is(err, missing) {
		t.Fatalf("missing checkpoint: %v", err)
	}
}

// Neo X root updates are not counted as N3 MessageSend requests, so a gap
// in the N3 source group stays visible.
func TestCacheValidateSeparatesMirrorFromSource(t *testing.T) {
	c := newNonceCollector()
	s := &cacheValidationStorer{collector: c}
	c.addSource(&types.BridgeOperation{BridgeType: types.BridgeTypeMessage, Direction: types.DirectionDeposit, Nonce: 1, SourceChain: "neo_n3"})
	if err := s.UpdateMessageDepositMirror(2, "aa", 10, "0x", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.groups["message|deposit|source|neo_n3"][2]; ok || len(c.groups[messageDepositMirrorGroup]) != 1 {
		t.Fatalf("groups: %v", c.groups)
	}
}

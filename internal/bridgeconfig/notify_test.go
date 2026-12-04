package bridgeconfig

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// runCounted runs the collector with an N3 chain that grows one block per
// refresh (synthetic), and counts the refreshes.
func runCounted(t *testing.T) (*Collector, *atomic.Int32, uint64, func(n int32)) {
	t.Helper()
	f := loadFake(t)
	c := newTestCollector(f)
	c.minGap = 10 * time.Millisecond
	base := f.count
	var refreshes atomic.Int32
	c.chains.N3Count = func(context.Context) (uint32, error) { return base + uint32(refreshes.Add(1)) - 1, nil }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	wait := func(n int32) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for refreshes.Load() < n && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(150 * time.Millisecond) // nothing more may follow
		if got := refreshes.Load(); got != n {
			t.Fatalf("refreshes: %d, want %d", got, n)
		}
	}
	// The first refresh reads N3 at least at height base-1.
	return c, &refreshes, uint64(base) - 1, wait
}

// A configuration event above what the last refresh covered refreshes until
// a complete refresh reads at or above it: with several N3 endpoints the
// first refresh may reach a node still below the event. Signals are
// coalesced, and an event already covered needs no refresh.
func TestNotifyRefreshesUntilCovered(t *testing.T) {
	c, _, first, wait := runCounted(t)
	wait(1)
	c.Notify("neo_n3", first)
	c.Notify("neo_n3", first-10) // e.g. decoded while catching up
	c.Notify("neo_x", 1)
	wait(1)
	// An event 3 blocks above: the refreshes read first+1, first+2, first+3.
	c.Notify("neo_n3", first+3)
	c.Notify("neo_n3", first+2)
	c.Notify("neo_n3", first+3)
	wait(4)
	c.Notify("neo_n3", first+3)
	wait(4)
}

// An event no refresh reaches (e.g. a chain stuck below it) is retried a
// bounded number of times; the schedule then continues alone.
func TestNotifyRetriesAreBounded(t *testing.T) {
	c, _, _, wait := runCounted(t)
	wait(1)
	c.Notify("neo_x", 1<<40) // the fixture's Neo X block never reaches it
	wait(1 + notifyAttempts)
}

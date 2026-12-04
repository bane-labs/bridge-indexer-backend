package bridgeconfig

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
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
	c.Notify("neo_n3", first+2) // a lower height never replaces a pending higher one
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

// Retries continue while the chain's refreshes are incomplete, even once
// they read at or above the event (synthetic: one N3 section fails, then
// recovers).
func TestNotifyRetriesUntilComplete(t *testing.T) {
	f := loadFake(t)
	c := newTestCollector(f)
	c.minGap = 10 * time.Millisecond
	var refreshes atomic.Int32
	var failing atomic.Bool
	count := c.chains.N3Count
	c.chains.N3Count = func(ctx context.Context) (uint32, error) { refreshes.Add(1); return count(ctx) }
	invoke := c.chains.N3Invoke
	c.chains.N3Invoke = func(ctx context.Context, h util.Uint160, method string, p []smartcontract.Parameter) (*result.Invoke, error) {
		if method == "getMessageBridge" && failing.Load() {
			return nil, errDown
		}
		return invoke(ctx, h, method, p)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() { cancel(); <-done })
	failing.Store(true)
	go func() { c.Run(ctx); close(done) }()
	for refreshes.Load() < 1 {
		time.Sleep(time.Millisecond)
	}
	// Read at the fixture's height, but incomplete: an event at that height
	// was read already (no refresh), one above it is retried.
	at := uint64(f.count) - 1
	time.Sleep(50 * time.Millisecond)
	c.Notify("neo_n3", at)
	time.Sleep(100 * time.Millisecond)
	if got := refreshes.Load(); got != 1 {
		t.Fatalf("refreshes for an event already read: %d", got)
	}
	f.count++ // the chain grows one block, still failing
	c.Notify("neo_n3", at+1)
	deadline := time.Now().Add(5 * time.Second)
	for refreshes.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if refreshes.Load() < 4 {
		t.Fatalf("not retried while incomplete: %d", refreshes.Load())
	}
	failing.Store(false) // complete again: the event is covered, retries stop
	time.Sleep(100 * time.Millisecond)
	n := refreshes.Load()
	time.Sleep(150 * time.Millisecond)
	if got := refreshes.Load(); got != n || n > 1+notifyAttempts {
		t.Fatalf("retries after the event was covered: %d then %d", n, got)
	}
}

// A later, higher event gets its own retries, not what is left of an
// earlier one's.
func TestNotifyHigherEventGetsOwnRetries(t *testing.T) {
	c, refreshes, _, wait := runCounted(t)
	wait(1)
	c.Notify("neo_x", 1<<40) // never reached
	deadline := time.Now().Add(5 * time.Second)
	for refreshes.Load() < notifyAttempts-1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	at := refreshes.Load()
	c.Notify("neo_x", 1<<41) // late in the first event's retries
	stable := refreshes.Load()
	for {
		time.Sleep(150 * time.Millisecond)
		if n := refreshes.Load(); n == stable {
			break
		} else {
			stable = n
		}
	}
	if stable-at < notifyAttempts-1 {
		t.Fatalf("the later event got %d refreshes, want at least %d", stable-at, notifyAttempts-1)
	}
}

package bridgeconfig

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// Notify refreshes soon after an indexed configuration event, coalescing
// signals; the schedule alone would wait five minutes.
func TestNotifyRefreshes(t *testing.T) {
	f := loadFake(t)
	c := newTestCollector(f)
	c.minGap = 20 * time.Millisecond
	var refreshes atomic.Int32
	count := c.chains.N3Count
	c.chains.N3Count = func(ctx context.Context) (uint32, error) { refreshes.Add(1); return count(ctx) }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx); close(done) }()
	wait := func(n int32) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for refreshes.Load() < n && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(100 * time.Millisecond) // nothing more may follow
		if got := refreshes.Load(); got != n {
			t.Fatalf("refreshes: %d, want %d", got, n)
		}
	}
	wait(1) // at startup
	c.Notify()
	c.Notify()
	c.Notify()
	wait(2)
	c.Notify()
	wait(3)
	cancel()
	<-done
}

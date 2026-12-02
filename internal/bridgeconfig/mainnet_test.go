package bridgeconfig

import (
	"context"
	"os"
	"testing"
)

// TestMainnetSnapshot replays the mainnet capture and compares the whole
// snapshot with docs/fixtures/bridge-config-mainnet-response.json, the response
// GET /bridges/config gives for it (UPDATE_GOLDEN=1 rewrites it).
func TestMainnetSnapshot(t *testing.T) {
	f := loadFake(t)
	c := newTestCollector(f)
	c.Refresh(context.Background())
	got := mustJSON(t, c.Snapshot()) + "\n"
	const golden = "../../docs/fixtures/bridge-config-mainnet-response.json"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Fatalf("snapshot differs from %s:\n%s", golden, got)
	}
}

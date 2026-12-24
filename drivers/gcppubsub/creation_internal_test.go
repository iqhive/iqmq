package gcppubsub

import (
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/gcppubsub/internal/psfake"
)

// TestAnOpenThatHasEndedIsForgotten: the backend keeps the opens under way, so
// that one is told when another overtakes it ([opening]). A service opens and
// closes consumers for as long as it runs, so one kept after its end, or a
// creation, would be a leak.
func TestAnOpenThatHasEndedIsForgotten(t *testing.T) {
	srv := psfake.New("iqmq-test")
	b, err := BackendWithAPI(t.Context(), srv, driverkit.ClientOwned, Config{ProjectID: "iqmq-test", AutoCreate: true})
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	srv.CreateRetainedTopic("retained", time.Hour)
	for _, start := range []mq.StartPosition{mq.StartEarliest(), mq.StartLatest()} {
		src, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: "retained", Subscription: "s", Start: start, Prefetch: 1})
		if err != nil {
			t.Fatalf("OpenSource at %v: %v", start.Kind(), err)
		}
		_ = src.Close()
	}
	if _, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: "plain", Subscription: "s", Start: mq.StartEarliest(), Prefetch: 1}); err == nil {
		t.Fatal("setup: an open at StartEarliest succeeded on a topic that retains nothing")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.opening) != 0 || len(b.creating) != 0 {
		t.Errorf("the backend keeps %d opens and %d creations after all of them have ended", len(b.opening), len(b.creating))
	}
}

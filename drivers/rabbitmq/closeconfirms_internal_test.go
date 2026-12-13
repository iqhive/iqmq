package rabbitmq

import (
	"sync/atomic"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
	"github.com/iqhive/iqmq/internal/rabbit/confirm"
)

// TestAConfirmReadWhileClosingSettlesItsPublication: Close wakes the publisher's
// loop and then resolves what is unconfirmed as ambiguous. The loop dropped the
// confirms it read in between, so messages the broker had confirmed were reported
// ambiguous, and a caller that publishes those again duplicated them.
//
// The test holds the sink's lock, which keeps Close at that point, while the
// confirms of every publication arrive. The loop may have taken one it has not
// applied when Close gets the lock, so one may still be ambiguous.
func TestAConfirmReadWhileClosingSettlesItsPublication(t *testing.T) {
	const n = 64
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	b, err := newBackend(Config{
		Addrs: []string{"localhost:5672"}, Declare: true, ConfirmKind: confirm.Windowed, ConfirmWindow: n,
	})
	if err != nil {
		t.Fatal(err)
	}
	b.dial = broker.Dialer()
	if err := b.start(t.Context(), driverkit.ClientOwned); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	opened, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	s, ok := opened.(*sink)
	if !ok {
		t.Fatalf("OpenSink returned %T", opened)
	}
	channels := broker.Channels()
	ch := channels[len(channels)-1]
	ch.SetConfirmScript(rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual})
	var stored, ambiguous atomic.Int64
	for range n {
		if err := s.PublishAsync(t.Context(), &mq.Message{Body: []byte("order")}, nil, func(err error) {
			if err == nil {
				stored.Add(1)
				return
			}
			ambiguous.Add(1)
		}); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(ch.PendingConfirms()); got != n {
		t.Fatalf("%d publications wait for their confirm, want %d", got, n)
	}

	s.mu.Lock()
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	<-s.closed
	ch.AckPublicationsThrough(n)
	ch.Sync()
	// Long enough for a loop that drops them to have read them all.
	time.Sleep(50 * time.Millisecond)
	s.mu.Unlock()
	if err := <-closed; err != nil {
		t.Errorf("Close: %v", err)
	}
	if got, lost := stored.Load(), ambiguous.Load(); lost > 1 || got+lost != n {
		t.Errorf("%d of %d confirmed publications were reported stored and %d ambiguous, want at most 1 ambiguous", got, n, lost)
	}
}

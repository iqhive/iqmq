package kafka_test

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	kq "github.com/iqhive/iqmq/drivers/kafka"
)

// TestAReceiveDuringARevocationEndsWithItsContext: a revocation waits for the
// deliveries its partition still has out, and franz-go holds every poll
// meanwhile, whatever the poll's context does. A Receive with a deadline
// returned only once the wait was over, RevokeWait later, so a caller that
// settles on the goroutine it receives on could not settle in time. The
// deliveries are settled here after such Receives, which is accepted only
// while the revocation still waits.
func TestAReceiveDuringARevocationEndsWithItsContext(t *testing.T) {
	// Serial: it counts the goroutines of the process.
	topic := newTopic("revoke-receive")
	cl := cluster(t, 2, []string{topic})
	const sub = "g-revoke-receive"
	c, b := openPair(t, cl, func(cfg *kq.Config) {
		cfg.RevokeWait = 20 * time.Second
		cfg.RebalanceTimeout = 40 * time.Second
	})
	first := consumerOn(t, c, topic, sub)
	for p := range 2 {
		publishTo(t, c, topic, p, "before")
	}
	out := receiveEach(t, first, 2, 15*time.Second)
	if len(out) != 2 {
		t.Fatalf("received %d deliveries, want 2", len(out))
	}
	second := consumerOn(t, openOn(t, cl), topic, sub)
	waitFor(t, 30*time.Second, "a revocation to begin", func() bool { return b.Rebalances() > 0 })

	goroutines := runtime.NumGoroutine()
	for range 10 {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		start := time.Now()
		n, err := first.Receive(ctx, make([]mq.Delivery, 1))
		took := time.Since(start)
		cancel()
		if n != 0 || !errors.Is(err, context.DeadlineExceeded) || took > 5*time.Second {
			t.Fatalf("Receive with a 50ms deadline during a revocation = (%d, %v) after %v, want its deadline", n, err, took)
		}
	}
	if grown := runtime.NumGoroutine() - goroutines; grown > 5 {
		t.Errorf("10 Receives during one revocation left %d more goroutines running", grown)
	}
	for i := range out {
		if err := out[i].Ack(); err != nil {
			t.Fatalf("Ack of a delivery received before the revocation: %v, want it accepted while the revocation waits", err)
		}
	}

	// Each consumer has one partition from here, and the settled records do
	// not come back. The first one's next Receive takes over the poll the
	// last of its Receives left behind.
	for p := range 2 {
		publishTo(t, c, topic, p, "after")
	}
	took := map[int32]bool{}
	for _, h := range []*mq.ConsumerHandle{first, second} {
		d := receiveOne(t, h, 20*time.Second)
		partition := d.Info().Partition
		if string(d.Body) != "after" || took[partition] {
			t.Errorf("received %q from partition %d after the handover, want each partition's new record once", d.Body, partition)
		}
		took[partition] = true
		if err := d.Ack(); err != nil {
			t.Errorf("Ack: %v", err)
		}
	}
}

// TestCloseEndsAPollGivenUpDuringARevocation: a Receive that gave up during a
// revocation leaves its poll waiting for franz-go, and Close ends the
// revocation's wait and the poll with it. The package's goroutine check is
// what fails when the poll outlives the source.
func TestCloseEndsAPollGivenUpDuringARevocation(t *testing.T) {
	topic := newTopic("revoke-close")
	cl := cluster(t, 2, []string{topic})
	const sub = "g-revoke-close"
	c, b := openPair(t, cl, func(cfg *kq.Config) {
		cfg.RevokeWait = 20 * time.Second
		cfg.RebalanceTimeout = 40 * time.Second
	})
	first := consumerOn(t, c, topic, sub)
	for p := range 2 {
		publishTo(t, c, topic, p, "before")
	}
	if out := receiveEach(t, first, 2, 15*time.Second); len(out) != 2 {
		t.Fatalf("received %d deliveries, want 2", len(out))
	}
	consumerOn(t, openOn(t, cl), topic, sub)
	waitFor(t, 30*time.Second, "a revocation to begin", func() bool { return b.Rebalances() > 0 })
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	if n, err := first.Receive(ctx, make([]mq.Delivery, 1)); n != 0 || err == nil {
		t.Fatalf("Receive during a revocation = (%d, %v), want its deadline", n, err)
	}
	_ = first.Close()
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("the Receive and Close took %v, want Close to end the revocation's wait", took)
	}
}

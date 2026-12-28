package nats_test

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	mq "github.com/iqhive/iqmq"
	nq "github.com/iqhive/iqmq/drivers/nats"
)

// TestTheCoreDeadLetterRouteTakesAnUnknownReservedHeader: a message the
// JetStream driver published with a reply address carries it as iqmq-reply-to,
// which this driver does not know. Decode hands the header to the consumer and
// Representable refuses the key from a publisher. The core's dead-letter copy
// kept it, so the copy was refused before any I/O, and the message was lost:
// NATS Core redelivers nothing. The core publishes such a copy once more
// without the header.
func TestTheCoreDeadLetterRouteTakesAnUnknownReservedHeader(t *testing.T) {
	if v, old := routeKeepsReservedHeaders(t); old {
		t.Skipf("built with root module %s: a dead-letter copy goes without the reserved headers its driver refuses from v1.2.0", v)
	}
	const unknown = mq.ReservedHeaderPrefix + "reply-to"
	addr := serverURL(t)
	c, err := nq.Open(t.Context(), nq.Config{Addrs: []string{addr}})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	topic := newTopic("dl-unknown")
	dlq := newTopic("dl-unknown-dlq")
	dlqCons := consumerOn(t, c, dlq, "audit")
	cons := consumerOn(t, c, topic, "billing")
	raw, err := natsgo.Connect(addr)
	if err != nil {
		t.Fatalf("a raw client: %v", err)
	}
	t.Cleanup(raw.Close)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	carried := make(chan bool, 1)
	done := make(chan error, 1)
	go func() {
		done <- cons.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
			_, ok := d.Headers.Get(unknown)
			select {
			case carried <- ok:
			default:
			}
			return errors.New("still poison")
		}), mq.WithDeadLetter(dlq), mq.WithMaxAttempts(1), mq.WithOrderingByKey(mq.OrderingStrict))
	}()
	// A subject keeps nothing for a subscription that is not there yet, so
	// the message is published until the route has dealt with one.
	var st mq.ConsumerStats
	for st.DeadLetterPublished == 0 && st.DeadLetterFailures == 0 {
		if err := ctx.Err(); err != nil {
			t.Fatalf("no message reached the route: %v", err)
		}
		msg := natsgo.NewMsg(topic)
		msg.Data = []byte("poison")
		msg.Header["content-kind"] = []string{"order"}
		msg.Header[unknown] = []string{"answers"}
		if err := raw.PublishMsg(msg); err != nil {
			t.Fatalf("publishing: %v", err)
		}
		if err := raw.Flush(); err != nil {
			t.Fatalf("flushing: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
		st = cons.Stats()
	}
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Run: %v", err)
	}
	if st.DeadLetterFailures != 0 {
		t.Fatalf("DeadLetterFailures = %d: the route's copy was refused, and the message is lost", st.DeadLetterFailures)
	}
	if !<-carried {
		t.Errorf("the message reached the handler without %s: nothing here tests the copy", unknown)
	}
	got := receiveOne(t, dlqCons, 10*time.Second)
	if v, ok := got.Headers.Get(unknown); ok {
		t.Errorf("the dead-letter copy carries %s=%q, which Representable refuses", unknown, v)
	}
	if v, _ := got.Headers.Get("content-kind"); string(v) != "order" || string(got.Body) != "poison" {
		t.Errorf("the dead-letter copy has body %q and content-kind %q, want the message's own", got.Body, v)
	}
	for _, k := range provenance {
		if _, ok := got.Headers.Get(k); !ok {
			t.Errorf("the dead-letter copy carries no %s", k)
		}
	}
}

// routeKeepsReservedHeaders reports the release of the root module this test
// binary was built with, and whether it is one before v1.2.0, whose
// dead-letter route keeps a reserved header the driver refuses. CI also builds
// this module with GOWORK=off against the root release its go.mod requires; a
// workspace build uses the root module in the tree, which is (devel).
func routeKeepsReservedHeaders(t testing.TB) (string, bool) {
	t.Helper()
	info, ok := debug.ReadBuildInfo()
	if !ok {
		t.Fatal("this test binary carries no build information")
	}
	for _, dep := range info.Deps {
		if dep.Path != "github.com/iqhive/iqmq" {
			continue
		}
		if dep.Replace != nil {
			dep = dep.Replace
		}
		var major, minor, patch int
		if _, err := fmt.Sscanf(dep.Version, "v%d.%d.%d", &major, &minor, &patch); err != nil {
			return dep.Version, false
		}
		return dep.Version, slices.Compare([]int{major, minor, patch}, []int{1, 1, 7}) < 0
	}
	t.Fatal("this test binary's build information does not list the root module")
	return "", false
}

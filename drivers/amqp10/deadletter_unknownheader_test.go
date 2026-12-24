package amqp10_test

import (
	"context"
	"errors"
	"testing"

	mq "github.com/iqhive/iqmq"
	aq "github.com/iqhive/iqmq/drivers/amqp10"
	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
)

// TestTheCoreDeadLetterRouteTakesAnUnknownReservedHeader: Decode hands the
// consumer an application property under the reserved prefix that this driver
// does not know, one a newer iqmq or a raw client wrote, and the mapping
// refuses the same key from a publisher. The core's dead-letter copy kept it,
// so every copy was refused before any I/O, and the message was redelivered to
// its handler for ever. The core publishes such a copy once more without the
// header.
func TestTheCoreDeadLetterRouteTakesAnUnknownReservedHeader(t *testing.T) {
	if v, old := rootModuleBefore(t, "v1.1.7"); old {
		t.Skipf("built with root module %s: a dead-letter copy goes without the reserved headers its driver refuses from v1.1.7", v)
	}
	const unknown = mq.ReservedHeaderPrefix + "shard"
	f := open(t, testProfile(), aq.Config{})
	cons, err := mq.NewClient(f.b).Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "billing"})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	defer func() { _ = cons.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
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
		}), mq.WithDeadLetter("orders.dlq"), mq.WithMaxAttempts(1))
	}()
	rcv := f.receiver(budget)
	m := message("tag-1", "poison")
	m.ApplicationProperties = map[string]any{"content-kind": "order", unknown: "7"}
	rcv.Deliver(m)
	waitFor(t, budget, "the route to settle the message", func() bool { return len(rcv.Dispositions()) > 0 })
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Run: %v", err)
	}
	st := cons.Stats()
	if got := rcv.Dispositions()[0].Disposition.Outcome; got != client.OutcomeAccepted || st.DeadLetterPublished != 1 || st.DeadLetterFailures != 0 {
		t.Fatalf("the message was settled with %v, DeadLetterPublished = %d and DeadLetterFailures = %d: want it accepted behind its copy",
			got, st.DeadLetterPublished, st.DeadLetterFailures)
	}
	if !<-carried {
		t.Errorf("the message reached the handler without %s: nothing here tests the copy", unknown)
	}
	sent := f.sender(budget).Sent()
	if len(sent) != 1 {
		t.Fatalf("%d copies reached the peer, want 1", len(sent))
	}
	props := sent[0].ApplicationProperties
	if v, ok := props[unknown]; ok {
		t.Errorf("the dead-letter copy carries %s=%v, which the mapping refuses", unknown, v)
	}
	for _, k := range append([]string{"content-kind"}, provenance[:]...) {
		if _, ok := props[k]; !ok {
			t.Errorf("the dead-letter copy carries no %s: %v", k, props)
		}
	}
}

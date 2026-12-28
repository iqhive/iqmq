package jetstream_test

import (
	"context"
	"errors"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	mq "github.com/iqhive/iqmq"
)

// TestTheCoreDeadLetterRouteTakesAnUnknownReservedHeader: Decode hands the
// consumer a header under the reserved prefix that this driver does not know,
// one a newer iqmq or a raw client wrote, and Representable refuses the same
// key from a publisher. The core's dead-letter copy kept it, so every copy was
// refused before any I/O, and the message was redelivered to its handler for
// ever. The core publishes such a copy once more without the header.
func TestTheCoreDeadLetterRouteTakesAnUnknownReservedHeader(t *testing.T) {
	if v, old := rootModuleBefore(t, "v1.2.0"); old {
		t.Skipf("built with root module %s: a dead-letter copy goes without the reserved headers its driver refuses from v1.2.0", v)
	}
	const unknown = mq.ReservedHeaderPrefix + "shard"
	b, cfg := openBackendCfg(t)
	c := mq.NewClient(b)
	topic := newTopic("unknown")
	dlq := newTopic("unknown-dlq")
	cons := consumerOn(t, c, topic, "workers")
	dlqCons := consumerOn(t, c, dlq, "audit")
	raw := natsConn(t)
	msg := natsgo.NewMsg(cfg.SubjectPrefix + "." + topic)
	msg.Data = []byte("poison")
	msg.Header["content-kind"] = []string{"order"}
	msg.Header[unknown] = []string{"7"}
	if err := raw.PublishMsg(msg); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	if err := raw.Flush(); err != nil {
		t.Fatalf("flushing: %v", err)
	}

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
		}), mq.WithDeadLetter(dlq), mq.WithMaxAttempts(1), mq.WithRetryBackoff(mq.ConstantBackoff(time.Second)))
	}()
	var st mq.ConsumerStats
	for st.DeadLetterPublished == 0 && st.DeadLetterFailures == 0 && ctx.Err() == nil {
		time.Sleep(5 * time.Millisecond)
		st = cons.Stats()
	}
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Run: %v", err)
	}
	if st.DeadLetterPublished != 1 || st.DeadLetterFailures != 0 {
		t.Fatalf("DeadLetterPublished = %d and DeadLetterFailures = %d, want 1 and 0", st.DeadLetterPublished, st.DeadLetterFailures)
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
	if err := got.Ack(); err != nil {
		t.Errorf("acking the dead-letter copy: %v", err)
	}
}

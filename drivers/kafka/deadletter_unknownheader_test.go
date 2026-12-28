package kafka_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	mq "github.com/iqhive/iqmq"
)

// TestTheCoreDeadLetterRouteTakesAnUnknownReservedHeader: Decode hands the
// consumer a header under the reserved prefix that this driver does not know,
// one a newer iqmq or a raw client wrote, and Representable refuses the same
// key from a publisher. The core's dead-letter copy kept it, so every copy was
// refused before any I/O, and the record blocked its partition while its
// handler ran again for ever. The core publishes such a copy once more without
// the header, and the record behind it is handled.
func TestTheCoreDeadLetterRouteTakesAnUnknownReservedHeader(t *testing.T) {
	if v, old := rootModuleBefore(t, "v1.2.0"); old {
		t.Skipf("built with root module %s: a dead-letter copy goes without the reserved headers its driver refuses from v1.2.0", v)
	}
	const unknown = mq.ReservedHeaderPrefix + "shard"
	topic := newTopic("dlunknown")
	dlq := topic + ".runner-dlq"
	cl := cluster(t, 1, []string{topic, dlq})
	c := openOn(t, cl)
	cons := consumerFrom(t, c, topic, "g-dlunknown", mq.StartEarliest())
	dlqCons := consumerFrom(t, c, dlq, "g-dlunknown-dlq", mq.StartEarliest())
	raw, err := kgo.NewClient(kgo.SeedBrokers(cl.ListenAddrs()...))
	if err != nil {
		t.Fatalf("a raw client: %v", err)
	}
	defer raw.Close()
	if err := raw.ProduceSync(t.Context(),
		&kgo.Record{Topic: topic, Value: []byte("poison"), Headers: []kgo.RecordHeader{
			{Key: "content-kind", Value: []byte("order")}, {Key: unknown, Value: []byte("7")},
		}},
		&kgo.Record{Topic: topic, Value: []byte("healthy")},
	).FirstErr(); err != nil {
		t.Fatalf("producing: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	carried := make(chan bool, 1)
	healthy := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- cons.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
			if string(d.Body) == "healthy" {
				close(healthy)
				return nil
			}
			_, ok := d.Headers.Get(unknown)
			select {
			case carried <- ok:
			default:
			}
			return errors.New("still poison")
		}), mq.WithDeadLetter(dlq), mq.WithMaxAttempts(1), mq.WithRetryBackoff(mq.ConstantBackoff(10*time.Millisecond)))
	}()
	select {
	case <-healthy:
	case <-time.After(10 * time.Second):
		t.Error("the record behind the poison one was never handled")
	}
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Run: %v", err)
	}
	if st := cons.Stats(); st.DeadLetterPublished != 1 || st.DeadLetterFailures != 0 {
		t.Fatalf("DeadLetterPublished = %d and DeadLetterFailures = %d, want 1 and 0", st.DeadLetterPublished, st.DeadLetterFailures)
	}
	if !<-carried {
		t.Errorf("the record reached the handler without %s: nothing here tests the copy", unknown)
	}
	got := receiveOne(t, dlqCons, 10*time.Second)
	if v, ok := got.Headers.Get(unknown); ok {
		t.Errorf("the dead-letter copy carries %s=%q, which Representable refuses", unknown, v)
	}
	if v, _ := got.Headers.Get("content-kind"); string(v) != "order" || string(got.Body) != "poison" {
		t.Errorf("the dead-letter copy has body %q and content-kind %q, want the record's own", got.Body, v)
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

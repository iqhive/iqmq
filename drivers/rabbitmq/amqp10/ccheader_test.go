package amqp10_test

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	rmq10 "github.com/iqhive/iqmq/drivers/rabbitmq/amqp10"
	"github.com/iqhive/iqmq/dsn"
)

// TestACCHeaderIsCarriedInTheEnvelopeOnABroker is TestACCOrBCCHeaderIsNotCarriedNatively
// on RabbitMQ 4.3, for the modes the scripted peer cannot reach:
// MetadataAdaptive carries a `CC` header in the envelope and it comes back,
// MetadataLenientDrop drops it, and a delivery's own `CC` application
// property, from a producer that is not iqmq, is left out of the message.
func TestACCHeaderIsCarriedInTheEnvelopeOnABroker(t *testing.T) {
	addr, container := os.Getenv("IQMQ_RABBITMQ_ADDR"), os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if addr == "" || container == "" {
		t.Skip("set IQMQ_RABBITMQ_ADDR and IQMQ_RABBITMQ_CONTAINER to run this against RabbitMQ 4.3")
	}
	prefix := "iqmq-test-ccheader-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
	queue := undecodableQueue(t, container, prefix, "quorum")
	cl, err := rmq10.Open(t.Context(), rmq10.Config{
		Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
		InsecurePlainSASL: true, Prefix: prefix,
	})
	if err != nil {
		t.Fatalf("opening a client: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{
		Topic: "orders", Subscription: "workers", Metadata: mq.MetadataAdaptive,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cons.Close() })
	receive := func() mq.Delivery {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		out := make([]mq.Delivery, 1)
		if n, err := cons.Receive(ctx, out); n != 1 {
			t.Fatalf("Receive: %d deliveries, %v", n, err)
		}
		if err := out[0].Ack(); err != nil {
			t.Fatalf("Ack: %v", err)
		}
		return out[0]
	}
	for _, tc := range []struct {
		mode mq.MetadataMode
		want string
	}{
		{mq.MetadataAdaptive, "audit"},
		{mq.MetadataLenientDrop, ""},
	} {
		pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: tc.mode})
		if err != nil {
			t.Fatal(err)
		}
		m := &mq.Message{Body: []byte(tc.mode.String())}
		m.Headers.Add("CC", []byte("audit"))
		if err := pub.Publish(t.Context(), m); err != nil {
			t.Fatalf("%v: publishing a CC header: %v", tc.mode, err)
		}
		_ = pub.Close()
		d := receive()
		if got, _ := d.Headers.Get("CC"); string(d.Body) != tc.mode.String() || string(got) != tc.want {
			t.Errorf("%v: the delivery is %q with CC %q, want %q with %q", tc.mode, d.Body, got, tc.mode.String(), tc.want)
		}
	}
	send(t, plainSession(t, addr, "guest"), queue, &amqp.Message{
		ApplicationProperties: map[string]any{"CC": "audit", "tenant": "acme"},
		Data:                  [][]byte{[]byte("foreign")},
	})
	d := receive()
	if _, ok := d.Headers.Get("CC"); ok || string(d.Body) != "foreign" {
		t.Errorf("a foreign delivery's CC application property reached the message (%v), body %q", ok, d.Body)
	}
	if got, _ := d.Headers.Get("tenant"); string(got) != "acme" {
		t.Errorf("a foreign delivery's tenant header is %q, want acme", got)
	}
}

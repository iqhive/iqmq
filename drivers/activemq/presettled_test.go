package activemq_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	amq "github.com/iqhive/iqmq/drivers/activemq"
	"github.com/iqhive/iqmq/testkit"
)

// TestAPreSettledMessageOfManyFramesArrivesOnABroker publishes messages larger
// than the broker's frame of 128 KiB under ConfirmNone.
//
// Both brokers take such a message whether every frame is marked as settled, as
// go-amqp does since v1.9.0, or the last one alone.
func TestAPreSettledMessageOfManyFramesArrivesOnABroker(t *testing.T) {
	cfg := brokerAt(t, "iqmq.settled.")
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if err := amq.Provision(ctx, cfg, testkit.Need{Topic: "orders", Subscriptions: []string{"workers"}}); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	b, err := amq.OpenBackend(ctx, cfg)
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	defer func() { _ = b.Close() }()
	src := openSource(t, b, "orders", "workers", 1)
	snk := openSink(t, b, "orders", mq.ConfirmNone)
	const messages, size = 50, 200_000
	body := func(i int) []byte { return bytes.Repeat([]byte{byte(i)}, size) }
	for i := range messages {
		if err := snk.Publish(ctx, &mq.Message{Body: body(i)}, nil); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	for i := range messages {
		d := fetchOne(t, src, 10*time.Second)
		if !bytes.Equal(d.Message.Body, body(i)) {
			t.Errorf("message %d arrived with %d bytes that are not its own", i, len(d.Message.Body))
		}
		if err := src.Settler().Ack(ctx, &d); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
}

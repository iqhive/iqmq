package amqp10_test

import (
	"bytes"
	"context"
	"strconv"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
)

// TestAPreSettledMessageOfManyFramesArrivesOnABroker publishes messages larger
// than RabbitMQ's frame of 128 KiB under ConfirmNone.
//
// go-amqp v1.8.0 marked such a message as settled in its last frame only.
// RabbitMQ dropped it and detached the link, and Publish had returned nil for
// most of them.
func TestAPreSettledMessageOfManyFramesArrivesOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.1.7"); old {
		t.Skipf("the go-amqp of drivers/amqp10 %s marks only the last frame as settled", v)
	}
	const messages, size = 50, 200_000
	body := func(i int) []byte { return bytes.Repeat([]byte{byte(i)}, size) }
	for _, qtype := range []string{"quorum", "classic"} {
		t.Run(qtype, func(t *testing.T) {
			prefix := "iqmq-test-settled-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
			undecodableQueue(t, container, prefix, qtype)
			b, cons := pacedConsumer(t, addr, prefix, mq.MetadataNativeStrict)
			snk, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: "orders", Confirmation: mq.ConfirmNone})
			if err != nil {
				t.Fatalf("OpenSink: %v", err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			var (
				sent, arrived int
				failed        error
			)
			for i := range messages {
				if err := snk.Publish(ctx, &mq.Message{Body: body(i)}, nil); err != nil {
					failed = err
					continue
				}
				sent++
			}
			ds := make([]mq.Delivery, 1)
			for ; arrived < sent; arrived++ {
				rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
				_, err := cons.Receive(rctx, ds)
				rcancel()
				if err != nil {
					break
				}
				if !bytes.Equal(ds[0].Body, body(arrived)) {
					t.Errorf("message %d arrived with %d bytes that are not its own", arrived, len(ds[0].Body))
				}
				if err := ds[0].Ack(); err != nil {
					t.Fatalf("Ack: %v", err)
				}
			}
			if sent != messages || arrived != messages {
				t.Errorf("of %d messages %d were reported sent and %d arrived (%v)", messages, sent, arrived, failed)
			}
		})
	}
}

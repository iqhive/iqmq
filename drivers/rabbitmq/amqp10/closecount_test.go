package amqp10_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	rmq10 "github.com/iqhive/iqmq/drivers/rabbitmq/amqp10"
	"github.com/iqhive/iqmq/dsn"
)

// TestAClosedConsumerCountsOnceOnABroker has three consumers one after another take
// one message each and close with the rest of the queue in their prefetch, and reads
// what RabbitMQ counts against a message that is left.
//
// Each close counted twice against it on a quorum queue of RabbitMQ 4.0 to 4.2, so
// a message was gone after 11 of them. On a classic queue of 4.3 each was a failed
// attempt, although no handler had seen the message.
func TestAClosedConsumerCountsOnceOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.1.7"); old {
		t.Skipf("drivers/amqp10 %s releases what it holds while the link has credit left", v)
	}
	const consumers = 3
	for _, qtype := range []string{"quorum", "classic"} {
		t.Run(qtype, func(t *testing.T) {
			prefix := "iqmq-test-close-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
			queue := undecodableQueue(t, container, prefix, qtype)
			sess := plainSession(t, addr, "guest")
			for range consumers + 1 {
				send(t, sess, queue, &amqp.Message{Header: &amqp.MessageHeader{Durable: true}, Data: [][]byte{[]byte("x")}})
			}
			cl, err := rmq10.Open(t.Context(), rmq10.Config{
				Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
				InsecurePlainSASL: true, Prefix: prefix,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = cl.Close() }()
			for range consumers {
				cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers"})
				if err != nil {
					t.Fatalf("Consumer: %v", err)
				}
				d := receiveWithin(t, cons)
				if err := d.Ack(); err != nil {
					t.Fatalf("Ack: %v", err)
				}
				time.Sleep(20 * time.Millisecond) // for the rest of the queue to arrive
				if err := cons.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			}
			rcv, err := sess.NewReceiver(t.Context(), "/queues/"+queue, nil)
			if err != nil {
				t.Fatalf("receiver: %v", err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			m, err := rcv.Receive(ctx, nil)
			if err != nil {
				t.Fatalf("Receive: %v", err)
			}
			if m.Header != nil && m.Header.DeliveryCount != 0 {
				t.Errorf("RabbitMQ counts %d failed attempts, and no handler has seen the message", m.Header.DeliveryCount)
			}
			returns, _ := m.Annotations["x-delivery-count"].(int64)
			if returns > consumers {
				t.Errorf("RabbitMQ counts %d returns after %d consumers have closed", returns, consumers)
			}
			if err := rcv.AcceptMessage(ctx, m); err != nil {
				t.Errorf("accepting the message: %v", err)
			}
		})
	}
}

package amqp10_test

import (
	"slices"
	"strconv"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	rmq10 "github.com/iqhive/iqmq/drivers/rabbitmq/amqp10"
	"github.com/iqhive/iqmq/dsn"
)

// TestAMessageWithoutAPriorityWaitsItsTurnOnABroker publishes through this driver
// and with go-amqp alone, in turn and without a priority. The messages arrive in
// the order they were published in.
//
// The driver gave its own priority zero. A quorum queue of RabbitMQ 4.3 goes by
// priority and takes a message without one for a 4, so all of the other producer's
// came first.
func TestAMessageWithoutAPriorityWaitsItsTurnOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.1.7"); old {
		t.Skipf("drivers/amqp10 %s gives a message without a priority the lowest", v)
	}
	for _, qtype := range []string{"quorum", "classic"} {
		t.Run(qtype, func(t *testing.T) {
			prefix := "iqmq-test-priority-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
			queue := undecodableQueue(t, container, prefix, qtype)
			sess := plainSession(t, addr, "guest")
			cl, err := rmq10.Open(t.Context(), rmq10.Config{
				Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
				InsecurePlainSASL: true, Prefix: prefix,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = cl.Close() }()
			want := []string{"1", "2", "3", "4"}
			for i, body := range want {
				if i%2 == 0 {
					err := cl.Publish(t.Context(), "orders", &mq.Message{Body: []byte(body)})
					if err != nil {
						t.Fatalf("Publish: %v", err)
					}
					continue
				}
				// go-amqp leaves the field out at 4.
				send(t, sess, queue, &amqp.Message{
					Header: &amqp.MessageHeader{Durable: true, Priority: 4}, Data: [][]byte{[]byte(body)},
				})
			}
			cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers"})
			if err != nil {
				t.Fatalf("Consumer: %v", err)
			}
			got := make([]string, 0, len(want))
			for range want {
				d := receiveWithin(t, cons)
				got = append(got, string(d.Body))
				if err := d.Ack(); err != nil {
					t.Fatalf("Ack: %v", err)
				}
			}
			if !slices.Equal(got, want) {
				t.Errorf("the messages arrived as %q, want them in the order they were published in", got)
			}
		})
	}
}

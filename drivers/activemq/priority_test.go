package activemq_test

import (
	"context"
	"slices"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	amq "github.com/iqhive/iqmq/drivers/activemq"
	"github.com/iqhive/iqmq/internal/activemq"
	"github.com/iqhive/iqmq/testkit"
)

// TestAMessageWithoutAPriorityWaitsItsTurnOnABroker publishes through this driver
// and with go-amqp alone, in turn and without a priority, on the broker that
// [TestACutPublishLeavesTheConnectionOnABroker] uses. The messages arrive in the
// order they were published in, and on Artemis one with a priority of zero after
// them. A Classic whose queues go by priority does the same.
//
// The driver gave its own priority zero, so all of the other producer's came first.
func TestAMessageWithoutAPriorityWaitsItsTurnOnABroker(t *testing.T) {
	cfg := brokerAt(t, "iqmq.priority.")
	if v, old := coreBefore(t, "v1.2.0"); old {
		t.Skipf("drivers/amqp10 %s gives a message without a priority the lowest", v)
	}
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
	snk := openSink(t, b, "orders", mq.ConfirmAccepted)
	publish := func(body string, o *mq.PublishOptions) {
		if err := snk.Publish(ctx, &mq.Message{Body: []byte(body)}, o); err != nil {
			t.Fatalf("Publish %s: %v", body, err)
		}
	}
	to, _ := addresses(t, cfg, "orders", "workers")

	publish("zero", &mq.PublishOptions{PrioritySet: true})
	publish("1", nil)
	// go-amqp leaves the field out at 4.
	sendRaw(ctx, t, cfg, to, &amqp.Message{
		Header: &amqp.MessageHeader{Durable: true, Priority: 4}, Data: [][]byte{[]byte("2")},
	})
	publish("3", nil)

	src := openSource(t, b, "orders", "workers", 4)
	var got []string
	for range 4 {
		d := fetchOne(t, src, 10*time.Second)
		got = append(got, string(d.Message.Body))
		if err := src.Settler().Ack(ctx, &d); err != nil {
			t.Errorf("Ack: %v", err)
		}
	}
	if cfg.Broker == activemq.Artemis && got[3] != "zero" {
		t.Errorf("received %q, want the message with a priority of zero last", got)
	}
	got = slices.DeleteFunc(got, func(s string) bool { return s == "zero" })
	if !slices.Equal(got, []string{"1", "2", "3"}) {
		t.Errorf("the messages without a priority arrived as %q, want them in the order they were published in", got)
	}
}

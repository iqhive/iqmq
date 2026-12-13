package amqp10_test

import (
	"testing"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	aq "github.com/iqhive/iqmq/drivers/amqp10"
)

// TestAForwardedDeliveryCanBeForwardedAgain: RabbitMQ annotates each delivery
// with the exchange and routing key it came by, and with its deaths. A copy of
// the delivery carried those as application properties, the next delivery had
// each twice, and publishing that one was refused. Each delivery has one of
// each, the broker's latest.
func TestAForwardedDeliveryCanBeForwardedAgain(t *testing.T) {
	stamps := []string{
		"x-exchange", "x-routing-key", "x-first-death-exchange", "x-first-death-queue", "x-first-death-reason",
		"x-last-death-exchange", "x-last-death-queue", "x-last-death-reason",
	}
	m := mapperFor(t, mq.MetadataNativeStrict)
	wire := &amqp.Message{Data: [][]byte{[]byte("order")}, ApplicationProperties: map[string]any{"tenant": "acme"}}
	for _, hop := range []string{"first", "second", "third"} {
		wire.Annotations = amqp.Annotations{}
		for _, k := range stamps {
			wire.Annotations[amqp.Symbol(k)] = hop
		}
		var got mq.Message
		if _, err := m.Decode(&got, wire); err != nil {
			t.Fatal(err)
		}
		for _, k := range stamps {
			n := 0
			for key, v := range got.Headers.All() {
				if key != k {
					continue
				}
				if n++; string(v) != hop {
					t.Errorf("the %s delivery's %s is %q", hop, k, v)
				}
			}
			if n != 1 {
				t.Errorf("the %s delivery has %s %d times, want once", hop, k, n)
			}
		}
		if v, _ := got.Headers.Get("tenant"); string(v) != "acme" {
			t.Errorf("the %s delivery's own header is %q", hop, v)
		}
		out, err := m.Encode(aq.NewBuf(), &got, nil)
		if err != nil {
			t.Fatalf("publishing the %s delivery again: %v", hop, err)
		}
		wire = &amqp.Message{Data: out.Data, ApplicationProperties: out.ApplicationProperties}
	}
	// With no annotation of the name, the property is the producer's, or the
	// last broker's that stamped it, and is kept.
	var got mq.Message
	if _, err := m.Decode(&got, wire); err != nil {
		t.Fatal(err)
	}
	if v, _ := got.Headers.Get("x-first-death-queue"); string(v) != "third" {
		t.Errorf("a property with no annotation over it came back as %q", v)
	}
}

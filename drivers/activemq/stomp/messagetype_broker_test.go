package stomp_test

import (
	"context"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	stomp "github.com/iqhive/iqmq/drivers/activemq/stomp"
	"github.com/iqhive/iqmq/internal/activemq"
	"github.com/iqhive/iqmq/testkit"
)

// TestMessageTypesOnABroker publishes each of messageTypes to the brokers the
// environment names, in each metadata mode, and reads back all that the driver
// sent. Up to v1.1.6 the reading ended at the first body Classic changed, and
// with it every other consumer of the queue.
func TestMessageTypesOnABroker(t *testing.T) {
	for name, cfg := range brokersAt(t) {
		for _, mode := range metadataModes {
			t.Run(name+"/"+mode.String(), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				cfg := cfg
				cfg.Metadata = mode
				cfg.Prefix += mode.String() + "."
				if err := stomp.Provision(ctx, cfg, testkit.Need{Topic: "orders", Subscriptions: []string{"workers"}}); err != nil {
					t.Fatalf("Provision: %v", err)
				}
				b := collisionBackend(ctx, t, cfg)
				snk := openSink(t, b, "orders", mq.ConfirmAccepted)
				src := sourceOn(ctx, t, b, "orders", len(messageTypes))
				var sent []messageType
				for _, tc := range messageTypes {
					tc.kept = tc.kept || cfg.Broker != activemq.Classic
					err := snk.Publish(ctx, typed(tc.kind, tc.body), nil)
					if !tc.kept && mode == mq.MetadataNativeStrict {
						requireTextRefused(t, err)
						continue
					}
					if err != nil {
						t.Fatalf("Publish %q as %s: %v", tc.body, tc.kind, err)
					}
					sent = append(sent, tc)
				}
				for i, d := range fetchAll(ctx, t, src, len(sent)) {
					tc := sent[i]
					requireTyped(t, d.Message, tc.kind, tc.body, tc.kept || mode != mq.MetadataLenientDrop)
					if err := src.Settler().Ack(ctx, &d); err != nil {
						t.Errorf("Ack: %v", err)
					}
				}
				if n := b.Reconnects(); n != 0 {
					t.Errorf("the backend reconnected %d times", n)
				}
			})
		}
	}
}

// TestATypedAMQPMessageIsDeadLetteredOnABroker has an AMQP 1.0 producer send
// Classic a message with the application property `amq-msg-type`, which Classic
// copies into the frame header of that name, dead-letters it by the driver's
// route and by the runner's, and reads the copy.
//
// With the property `text`, up to v1.1.6, the original was acknowledged and no
// consumer of the dead-letter topic could read the copy.
func TestATypedAMQPMessageIsDeadLetteredOnABroker(t *testing.T) {
	for route, option := range deadLetterRoutes {
		for _, kind := range []string{"text", "map"} {
			t.Run(route+"/"+kind, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				cfg, amqp := classicWithAMQP(ctx, t, "typed "+route+" "+kind)
				b := collisionBackend(ctx, t, cfg)
				deadLetterOne(ctx, t, b, option, func() {
					amqpPublish(t, amqp, cfg, []string{amqpProperties("amq-msg-type", kind, "tenant", "acme") + amqpData("a\xffz")})
				})
				copied := fetchAll(ctx, t, sourceOn(ctx, t, b, "poison", 1), 1)[0]
				requireTyped(t, copied.Message, kind, "a\xffz", false)
				if left := emptied(t, cfg, "orders", 1); len(left) != 0 {
					t.Errorf("the queue still holds %q, want the original acknowledged", left)
				}
			})
		}
	}
}

// amqpProperties is an AMQP 1.0 application-properties section of strings, a
// name and then its value.
func amqpProperties(pairs ...string) string {
	var body strings.Builder
	for _, s := range pairs {
		body.WriteString(amqpString(s))
	}
	head := binary.BigEndian.AppendUint32([]byte{0xd1}, uint32(body.Len()+4))
	return amqpDescribed(0x74, string(binary.BigEndian.AppendUint32(head, uint32(len(pairs))))+body.String())
}

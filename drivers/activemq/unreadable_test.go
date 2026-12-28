package activemq_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	amq "github.com/iqhive/iqmq/drivers/activemq"
	"github.com/iqhive/iqmq/internal/activemq"
	"github.com/iqhive/iqmq/testkit"
)

// unreadable are messages that go-amqp cannot decode and both brokers let
// through, as they are encoded behind their header, with mark in each. An array
// of lists has no Go type in go-amqp, and a list is not a Go map key.
func unreadable(t *testing.T, mark string) map[string][]byte {
	t.Helper()
	encoded := func(m amqp.Message) string {
		b, err := m.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	text := encoded(amqp.Message{Data: [][]byte{[]byte(mark)}})
	named := encoded(amqp.Message{ApplicationProperties: map[string]any{"name": mark}})
	return map[string][]byte{
		"an annotation":           []byte("\x00\x53\x72\xc1\x0a\x02\xa3\x03x-a\xe0\x02\x01\x45" + text),
		"an application property": []byte("\x00\x53\x74\xc1\x08\x02\xa1\x01k\xe0\x02\x01\x45" + text),
		"a value":                 []byte(named + "\x00\x53\x77\xc1\x03\x02\x45\x40"),
		"a footer":                []byte(text + "\x00\x53\x78\xc1\x03\x02\x45\x40"),
	}
}

// TestAMessageGoAMQPCannotDecodeDoesNotStopTheConsumerOnABroker puts such
// messages in front of an ordinary one. The consumer receives the ordinary
// message, and the others are where the driver's page says they go, as they were
// sent: in the queue on Artemis, and in ActiveMQ.DLQ on Classic.
//
// go-amqp used to close the link over each of them. The broker then offered the
// message again on the next link, and nothing behind it arrived.
func TestAMessageGoAMQPCannotDecodeDoesNotStopTheConsumerOnABroker(t *testing.T) {
	cfg := brokerAt(t, "iqmq.unreadable.")
	if v, old := coreBefore(t, "v1.2.0"); old {
		t.Skipf("drivers/amqp10 %s cannot settle a message go-amqp cannot decode", v)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := amq.Provision(ctx, cfg, testkit.Need{Topic: "orders", Subscriptions: []string{"workers"}}); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	b, err := amq.OpenBackend(ctx, cfg)
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	defer func() { _ = b.Close() }()
	src, err := b.OpenSource(ctx, mq.SourceConfig{Topic: "orders", Subscription: "workers", Prefetch: 1})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	defer func() { _ = src.Close() }()
	to, from := addresses(t, cfg, "orders", "workers")
	payloads := unreadable(t, cfg.Prefix)
	for name, payload := range payloads {
		// go-amqp sends on what it could not decode.
		var m amqp.Message
		if err := m.UnmarshalBinary(payload); err == nil {
			t.Fatalf("go-amqp can decode the message with %s now", name)
		}
		// Classic drops a message it would dead-letter that is not durable, and
		// Artemis delivers one with a priority below the default of 4 last.
		m.Header = &amqp.MessageHeader{Durable: true, Priority: 4}
		sendRaw(ctx, t, cfg, to, &m)
	}
	sendRaw(ctx, t, cfg, to, amqp.NewMessage([]byte("behind")))

	d := fetchOne(t, src, 10*time.Second)
	if string(d.Message.Body) != "behind" {
		t.Errorf("received %q, want the message behind", d.Message.Body)
	}
	if err := src.Settler().Ack(ctx, &d); err != nil {
		t.Errorf("Ack: %v", err)
	}
	if err := src.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if s := b.Stats(); s.Undecodable != uint64(len(payloads)) || s.Losses != 0 {
		t.Errorf("Stats() = %+v, want %d undecodable on one connection", s, len(payloads))
	}
	if cfg.Broker == activemq.Classic {
		from = "queue://ActiveMQ.DLQ"
	}
	left := readRaw(ctx, t, cfg, from, cfg.Prefix, len(payloads))
	for name, payload := range payloads {
		if !slices.ContainsFunc(left, func(b []byte) bool { return bytes.HasSuffix(b, payload) }) {
			t.Errorf("the message with %s is not in %s as it was sent: %q", name, from, left)
		}
	}
}

// readRaw takes the messages with mark in them from address with go-amqp alone,
// up to want of them, and returns them as they are encoded. It stops after five
// seconds of silence and leaves every other message where it was.
func readRaw(ctx context.Context, t *testing.T, cfg amq.Config, address, mark string, want int) [][]byte {
	t.Helper()
	conn, err := amqp.Dial(ctx, "amqp://"+cfg.Addrs[0], &amqp.ConnOptions{
		SASLType: amqp.SASLTypePlain(cfg.Username, string(cfg.Password)),
	})
	if err != nil {
		t.Fatalf("dialling the broker: %v", err)
	}
	defer func() { _ = conn.Close() }()
	sess, err := conn.NewSession(ctx, nil)
	if err != nil {
		t.Fatalf("opening a session: %v", err)
	}
	rcv, err := sess.NewReceiver(ctx, address, &amqp.ReceiverOptions{Credit: 1000, DeliverUndecodable: true})
	if err != nil {
		t.Fatalf("attaching a receiver to %s: %v", address, err)
	}
	var got [][]byte
	for len(got) < want {
		rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		m, err := rcv.Receive(rctx, nil)
		cancel()
		if bad, ok := errors.AsType[*amqp.DecodeError](err); ok {
			m = bad.Message
		}
		if m == nil {
			t.Logf("%s: %v", address, err)
			break
		}
		b, err := m.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(b, []byte(mark)) {
			got = append(got, b)
			if err := rcv.AcceptMessage(ctx, m); err != nil {
				t.Fatalf("accepting a message of %s: %v", address, err)
			}
		}
	}
	return got
}

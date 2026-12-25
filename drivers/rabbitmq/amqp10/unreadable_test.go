package amqp10_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	core "github.com/iqhive/iqmq/drivers/amqp10"
	rmq10 "github.com/iqhive/iqmq/drivers/rabbitmq/amqp10"
	"github.com/iqhive/iqmq/dsn"
)

// unreadable are messages that go-amqp cannot decode and that RabbitMQ lets
// through: front, and rest behind it. RabbitMQ writes the annotations anew and
// leaves everything behind them as it was sent, so kept is what each ends with
// wherever it goes. The first is the only one that go-amqp can decode without
// its annotations.
//
// An array of lists has no Go type in go-amqp, and a list is not a Go map key.
var unreadable = []struct {
	name       string
	front      amqp.Message
	rest, kept string
}{
	{
		name: "an annotation",
		rest: "\x00\x53\x72\xc1\x0a\x02" + unreadableAnnotation + "\x00\x53\x75\xa0\x04text",
		kept: "\x00\x53\x75\xa0\x04text",
	},
	{
		name:  "an application property, from another user",
		front: amqp.Message{Properties: &amqp.MessageProperties{UserID: []byte(unreadableProducer)}},
		rest:  "\x00\x53\x74\xc1\x08\x02\xa1\x01k\xe0\x02\x01\x45" + "\x00\x53\x75\xa0\x04text",
		kept:  "\x00\x53\x74\xc1\x08\x02\xa1\x01k\xe0\x02\x01\x45" + "\x00\x53\x75\xa0\x04text",
	},
	{
		name:  "a value",
		front: amqp.Message{ApplicationProperties: map[string]any{"k": "v"}},
		rest:  "\x00\x53\x77\xc1\x03\x02\x45\x40",
		kept:  "\xa1\x01k\xa1\x01v" + "\x00\x53\x77\xc1\x03\x02\x45\x40",
	},
	{
		name:  "a footer",
		front: amqp.Message{Data: [][]byte{[]byte("text")}},
		rest:  "\x00\x53\x78\xc1\x03\x02\x45\x40",
		kept:  "\x00\x53\x75\xa0\x04text" + "\x00\x53\x78\xc1\x03\x02\x45\x40",
	},
}

// unreadableAnnotation holds an array of one empty list. RabbitMQ 4.2 writes the
// list in its longest form when it dead-letters the message, and 4.3 leaves it.
const (
	unreadableAnnotation = "\xa3\x03x-a\xe0\x02\x01\x45"
	writtenAnew          = "\xa3\x03x-a\xe0\x0a\x01\xd0\x00\x00\x00\x04\x00\x00\x00\x00"
	unreadableProducer   = "iqmq-unreadable-producer"
)

// sendUnreadable publishes each of [unreadable] straight to queue.
func sendUnreadable(t *testing.T, sess *amqp.Session, queue string) {
	t.Helper()
	for i := range unreadable {
		u := &unreadable[i]
		front, err := u.front.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		// go-amqp sends on what it could not decode.
		var m amqp.Message
		if err := m.UnmarshalBinary(append(front, u.rest...)); err == nil {
			t.Fatalf("go-amqp can decode the message with %s now", u.name)
		}
		send(t, sess, queue, &m)
	}
}

// encodedIn takes every message left in queue and returns them as they are
// encoded.
func encodedIn(t *testing.T, sess *amqp.Session, queue string) [][]byte {
	t.Helper()
	rcv, err := sess.NewReceiver(t.Context(), "/queues/"+queue, &amqp.ReceiverOptions{Credit: 100, DeliverUndecodable: true})
	if err != nil {
		t.Fatalf("receiver: %v", err)
	}
	defer func() { _ = rcv.Close(t.Context()) }()
	var out [][]byte
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		m, err := rcv.Receive(ctx, nil)
		cancel()
		if bad, ok := errors.AsType[*amqp.DecodeError](err); ok {
			m = bad.Message
		}
		if m == nil {
			return out
		}
		b, err := m.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, b)
		_ = rcv.AcceptMessage(t.Context(), m)
	}
}

// TestAMessageGoAMQPCannotDecodeDoesNotStopTheConsumerOnABroker puts such
// messages in front of an ordinary one, on a queue without a dead-letter
// exchange and on one with it. The consumer receives the ordinary message, and
// the others are in the queue, or in the dead-letter queue, as they were sent.
// The exception is the message that go-amqp can decode without its annotations:
// the move to the back of the queue leaves those out, and the consumer receives
// it.
//
// go-amqp used to close the link over each of them. RabbitMQ then offered the
// message again on the next link, and nothing behind it arrived.
func TestAMessageGoAMQPCannotDecodeDoesNotStopTheConsumerOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.1.7"); old {
		t.Skipf("drivers/amqp10 %s cannot settle a message go-amqp cannot decode", v)
	}
	const consumer = "iqmq-unreadable-consumer"
	userOn(t, container, unreadableProducer)
	userOn(t, container, consumer)
	for _, qtype := range []string{"quorum", "classic"} {
		for _, deadLetter := range []bool{false, true} {
			t.Run(qtype+", dead-letter "+strconv.FormatBool(deadLetter), func(t *testing.T) {
				prefix := "iqmq-test-unreadable-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
				queue := undecodableQueue(t, container, prefix, qtype)
				from := queue
				if deadLetter {
					from = deadLettersOf(t, container, prefix, queue)
				}
				sess := plainSession(t, addr, unreadableProducer)
				sendUnreadable(t, sess, queue)
				send(t, sess, queue, &amqp.Message{Data: [][]byte{[]byte("behind")}})
				b, cons := consumerWith(t, rmq10.Config{
					Addrs: []string{addr}, Username: consumer, Password: dsn.Secret(consumer),
					InsecurePlainSASL: true, Prefix: prefix, DeadLetter: deadLetter,
				}, 1)
				want, stay := []string{"behind"}, unreadable
				if !deadLetter {
					want, stay = append(want, "text"), unreadable[1:]
				}
				for _, body := range want {
					d := receiveWithin(t, cons)
					if string(d.Body) != body {
						t.Errorf("received %q, want %q", d.Body, body)
					}
					if err := d.Ack(); err != nil {
						t.Errorf("Ack: %v", err)
					}
				}
				if err := cons.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
				if s := b.Stats(); s.Undecodable < uint64(len(unreadable)) || s.MovesAbandoned != 0 || s.Losses != 0 {
					t.Errorf("Stats() = %+v, want at least %d undecodable, every one moved, on one connection", s, len(unreadable))
				}
				left := encodedIn(t, sess, from)
				if len(left) != len(stay) {
					t.Errorf("%d messages are in %s, want %d", len(left), from, len(stay))
				}
				for _, u := range stay {
					if !slices.ContainsFunc(left, func(b []byte) bool { return bytes.HasSuffix(b, []byte(u.kept)) }) {
						t.Errorf("the message with %s is not in %s as it was sent: %q", u.name, from, left)
					}
				}
				if deadLetter && !slices.ContainsFunc(left, func(b []byte) bool {
					return bytes.Contains(b, []byte(unreadableAnnotation)) || bytes.Contains(b, []byte(writtenAnew))
				}) {
					t.Errorf("the message with an annotation is in %s without it: %q", from, left)
				}
			})
		}
	}
}

// TestAMessageWithAnUnreadableAnnotationDoesNotMultiplyOnABroker publishes one
// message to three queues, by the additional routing keys that RabbitMQ keeps in
// an annotation, beside one that go-amqp cannot decode. A consumer reads two of
// the queues. Each has one message whatever its consumer does with it: receive
// it, or move it to the back when go-amqp cannot decode the body either.
//
// The copy that went to the back used to have the annotations as they came.
// RabbitMQ routed it to every queue they name, each consumer of those moved what
// it got, and one message became 512 in 49 seconds.
func TestAMessageWithAnUnreadableAnnotationDoesNotMultiplyOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.1.7"); old {
		t.Skipf("drivers/amqp10 %s cannot settle a message go-amqp cannot decode", v)
	}
	// go-amqp decodes 64 levels, and RabbitMQ takes more from either protocol.
	deep, deepJSON := any("x"), `"x"`
	for range 70 {
		deep, deepJSON = []any{deep}, "["+deepJSON+"]"
	}
	for _, tc := range []struct {
		name    string
		publish func(t *testing.T, sess *amqp.Session, queues []string)
		body    string // empty when go-amqp cannot decode it
	}{
		{"over AMQP 1.0", func(t *testing.T, sess *amqp.Session, queues []string) {
			send(t, sess, queues[0], &amqp.Message{
				Annotations: amqp.Annotations{"x-a": deep, "x-cc": []any{queues[0], queues[1], queues[2]}},
				Data:        [][]byte{[]byte("text")},
			})
		}, "text"},
		{"over AMQP 1.0, with such a body", func(t *testing.T, sess *amqp.Session, queues []string) {
			send(t, sess, queues[0], &amqp.Message{
				Annotations: amqp.Annotations{"x-a": deep, "x-cc": []any{queues[0], queues[1], queues[2]}},
				Value:       deep,
			})
		}, ""},
		// rabbitmqadmin publishes over AMQP 0-9-1.
		{"over AMQP 0-9-1", func(t *testing.T, _ *amqp.Session, queues []string) {
			docker(t, container, "rabbitmqadmin", "publish", "message", "--routing-key", queues[0], "--payload", "text",
				"--properties", `{"headers":{"x-a":`+deepJSON+`,"CC":["`+queues[1]+`"],"BCC":["`+queues[2]+`"]}}`)
		}, "text"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := "iqmq-test-copies-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
			queues := []string{
				undecodableQueue(t, container, prefix+"quorum.", "quorum"),
				undecodableQueue(t, container, prefix+"classic.", "classic"),
				undecodableQueue(t, container, prefix+"unread.", "quorum"),
			}
			sess := plainSession(t, addr, "guest")
			tc.publish(t, sess, queues)

			var consuming sync.WaitGroup
			for _, qtype := range []string{"quorum", "classic"} {
				b, cons := pacedConsumer(t, addr, prefix+qtype+".", mq.MetadataNativeStrict)
				consuming.Go(func() {
					defer func() { _ = cons.Close() }()
					ds, n := make([]mq.Delivery, 1), 0
					for start := time.Now(); n == 0 && b.Stats().Undecodable < 3 && time.Since(start) < 6*time.Second; {
						ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
						n, _ = cons.Receive(ctx, ds)
						cancel()
					}
					if n == 1 {
						_ = ds[0].Ack()
					}
					if got := string(ds[0].Body); got != tc.body {
						t.Errorf("the consumer of the %s queue received %q, want %q", qtype, got, tc.body)
					}
				})
			}
			consuming.Wait()
			for i, queue := range queues {
				left, want := encodedIn(t, sess, queue), 1
				if i < 2 && tc.body != "" {
					want = 0
				}
				if len(left) != want {
					t.Errorf("%d messages are in %s, want %d", len(left), queue, want)
				}
				if i < 2 && slices.ContainsFunc(left, func(b []byte) bool { return bytes.Contains(b, []byte("x-cc")) }) {
					t.Errorf("a copy in %s names the other queues: %q", queue, left)
				}
			}
		})
	}
}

// deadLettersOf gives queue a dead-letter exchange until the test ends, and
// returns the queue behind it.
func deadLettersOf(t *testing.T, container, prefix, queue string) string {
	t.Helper()
	dlx, dlq, policy := prefix+"dlx", prefix+"dlq", prefix+"dead-letter"
	docker(t, container, "rabbitmqadmin", "declare", "exchange", "--name", dlx, "--type", "fanout", "--durable", "true")
	docker(t, container, "rabbitmqadmin", "declare", "queue", "--name", dlq, "--type", "quorum", "--durable", "true")
	docker(t, container, "rabbitmqadmin", "declare", "binding", "--source", dlx,
		"--destination-type", "queue", "--destination", dlq, "--routing-key", "")
	docker(t, container, "rabbitmqctl", "set_policy", policy, "^"+queue+"$",
		`{"dead-letter-exchange":"`+dlx+`"}`, "--apply-to", "queues")
	t.Cleanup(func() {
		docker(t, container, "rabbitmqctl", "clear_policy", policy)
		docker(t, container, "rabbitmqadmin", "delete", "queue", "--name", dlq)
		docker(t, container, "rabbitmqadmin", "delete", "exchange", "--name", dlx)
	})
	return dlq
}

// consumerWith opens a client and its consumer of orders.workers.
func consumerWith(t *testing.T, cfg rmq10.Config, prefetch int) (*core.Backend, *mq.ConsumerHandle) {
	t.Helper()
	b, err := rmq10.OpenBackend(t.Context(), cfg)
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	cl := mq.NewClient(b)
	t.Cleanup(func() { _ = cl.Close() })
	cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers", Prefetch: prefetch})
	if err != nil {
		t.Fatal(err)
	}
	return b, cons
}

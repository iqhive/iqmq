package amqp10_test

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	rmq10 "github.com/iqhive/iqmq/drivers/rabbitmq/amqp10"
	"github.com/iqhive/iqmq/dsn"
)

// farBroker is an address that forwards to the broker at to, each byte oneWay
// later in either direction.
func farBroker(t *testing.T, to string, oneWay time.Duration) string {
	t.Helper()
	if oneWay == 0 {
		return to
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", to)
			if err != nil {
				_ = in.Close()
				continue
			}
			go carry(out, in, oneWay)
			go carry(in, out, oneWay)
		}
	}()
	return ln.Addr().String()
}

// carry writes to dst what src sends, each piece after the time given, and
// closes dst when src has ended.
func carry(dst, src net.Conn, after time.Duration) {
	type piece struct {
		due time.Time
		b   []byte
	}
	line := make(chan piece, 1024)
	go func() {
		defer close(line)
		for {
			b := make([]byte, 32<<10)
			n, err := src.Read(b)
			if n > 0 {
				line <- piece{due: time.Now().Add(after), b: b[:n]}
			}
			if err != nil {
				return
			}
		}
	}()
	for p := range line {
		time.Sleep(time.Until(p.due))
		_, _ = dst.Write(p.b)
	}
	_ = dst.Close()
}

// TestAnUndecodableMessageOutlivesShortWorkersOnABroker has 60 workers one after
// another on a queue whose first message none of them can decode. Each takes the
// message behind it, or finds none, and closes while the undecodable one is on
// its way to the back of the queue or waits for its next move.
//
// A close that cut the move while its link was attaching gave the message back
// as a failed move, and it was gone after 21 workers. One that ends the wait
// releases the message, which RabbitMQ 4.0 to 4.2 counts towards a quorum queue's
// delivery limit as well.
func TestAnUndecodableMessageOutlivesShortWorkersOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	const workers = 60
	for _, qtype := range []string{"quorum", "classic"} {
		for _, tc := range []struct {
			name   string
			oneWay time.Duration
			// poll is how long a worker waits when there is nothing to take, or
			// zero when there is.
			poll time.Duration
		}{
			{name: "beside the broker"},
			{name: "10 ms from the broker and back", oneWay: 5 * time.Millisecond},
			{name: "that find nothing else", poll: 30 * time.Millisecond},
		} {
			t.Run(qtype+", "+tc.name, func(t *testing.T) {
				prefix := "iqmq-test-workers-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
				queue := undecodableQueue(t, container, prefix, qtype)
				sess := plainSession(t, addr, "guest")
				send(t, sess, queue, &amqp.Message{Header: &amqp.MessageHeader{Durable: true}, Value: int64(1)})
				b, err := rmq10.OpenBackend(t.Context(), rmq10.Config{
					Addrs: []string{farBroker(t, addr, tc.oneWay)}, Username: "guest", Password: dsn.Secret("guest"),
					InsecurePlainSASL: true, Prefix: prefix,
				})
				if err != nil {
					t.Fatalf("OpenBackend: %v", err)
				}
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				for i := range workers {
					job := strconv.Itoa(i)
					if tc.poll == 0 {
						send(t, sess, queue, &amqp.Message{Header: &amqp.MessageHeader{Durable: true}, Data: [][]byte{[]byte(job)}})
					}
					cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers"})
					if err != nil {
						t.Fatalf("Consumer: %v", err)
					}
					if tc.poll == 0 {
						d := receiveWithin(t, cons)
						if string(d.Body) != job {
							t.Errorf("worker %d received %q", i+1, d.Body)
						}
						if err := d.Ack(); err != nil {
							t.Fatalf("Ack: %v", err)
						}
					} else {
						ctx, cancel := context.WithTimeout(t.Context(), tc.poll)
						if n, _ := cons.Receive(ctx, make([]mq.Delivery, 1)); n != 0 {
							t.Errorf("worker %d received the undecodable message", i+1)
						}
						cancel()
					}
					if err := cons.Close(); err != nil {
						t.Fatalf("consumer Close: %v", err)
					}
					if n := b.Stats().MovesAbandoned; n > 0 {
						t.Fatalf("the undecodable message was given up after %d workers", i+1)
					}
				}
				if left := drain(t, sess, queue); left != 1 {
					t.Errorf("the queue holds the undecodable message %d times after %d workers, want once", left, workers)
				}
			})
		}
	}
}

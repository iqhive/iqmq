package amqp10_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	core "github.com/iqhive/iqmq/drivers/amqp10"
	rmq10 "github.com/iqhive/iqmq/drivers/rabbitmq/amqp10"
	"github.com/iqhive/iqmq/dsn"
)

// sessionLimit is how many sessions RabbitMQ allows an AMQP 1.0 connection by
// default.
const sessionLimit = 64

// openSinks opens n sinks on b, each of which takes a session of its own when it
// first publishes.
func openSinks(t *testing.T, b *core.Backend, n int, metadata mq.MetadataMode) []mq.Sink {
	t.Helper()
	sinks := make([]mq.Sink, n)
	for i := range sinks {
		var err error
		if sinks[i], err = b.OpenSink(t.Context(), mq.SinkConfig{Topic: "orders", Metadata: metadata}); err != nil {
			t.Fatalf("OpenSink %d: %v", i+1, err)
		}
	}
	return sinks
}

// publishOn publishes one message on snk within 10 s.
func publishOn(t *testing.T, snk mq.Sink) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	return snk.Publish(ctx, &mq.Message{Body: []byte("x")}, nil)
}

// TestALinkOverTheSessionLimitIsRefusedOnABroker publishes on one sink more
// than RabbitMQ allows a connection sessions.
//
// go-amqp v1.8.0 closed the connection over it, and hung for good when an answer
// to another session was on its way.
func TestALinkOverTheSessionLimitIsRefusedOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.1.7"); old {
		t.Skipf("the go-amqp of drivers/amqp10 %s closes the connection at its session limit", v)
	}
	prefix := "iqmq-test-sessions-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
	undecodableQueue(t, container, prefix, "quorum")
	b, err := rmq10.OpenBackend(t.Context(), rmq10.Config{
		Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
		InsecurePlainSASL: true, Prefix: prefix,
	})
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	defer func() { _ = b.Close() }()
	sinks := openSinks(t, b, sessionLimit+1, mq.MetadataNativeStrict)
	within, over := sinks[:sessionLimit], sinks[sessionLimit]
	for i, snk := range within {
		if err := publishOn(t, snk); err != nil {
			t.Fatalf("a publication on sink %d of %d: %v", i+1, sessionLimit, err)
		}
	}
	if err := publishOn(t, over); mq.CodeOf(err) != mq.CodeResourceExhausted || mq.IsAmbiguous(err) {
		t.Errorf("a publication on a sink over the limit: %v, ambiguous %v, want %v",
			err, mq.IsAmbiguous(err), mq.CodeResourceExhausted)
	}
	for i, snk := range within {
		if err := publishOn(t, snk); err != nil {
			t.Errorf("a publication on sink %d afterwards: %v", i+1, err)
		}
	}
	if err := within[0].Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := publishOn(t, over); err != nil {
		t.Errorf("a publication once another sink has closed: %v", err)
	}
	if n := b.Stats().Losses; n != 0 {
		t.Errorf("the client lost its connection %d time(s)", n)
	}
}

// TestAMessageWaitsForASessionToBeMovedOnABroker has a consumer meet a message
// it cannot decode while the client's other links use every session RabbitMQ
// allows it, so that no link can be attached for the move.
//
// The consumer goes on, and the message stays in the queue until a session is
// free. A failed move gives it back 20 times, after which RabbitMQ drops it from
// a queue without a dead-letter exchange.
func TestAMessageWaitsForASessionToBeMovedOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.1.7"); old {
		t.Skipf("the go-amqp of drivers/amqp10 %s closes the connection at its session limit", v)
	}
	for _, qtype := range []string{"quorum", "classic"} {
		t.Run(qtype, func(t *testing.T) {
			prefix := "iqmq-test-full-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
			queue := undecodableQueue(t, container, prefix, qtype)
			b, cons := pacedConsumer(t, addr, prefix, mq.MetadataPortableEnvelope)
			sinks := openSinks(t, b, sessionLimit-1, mq.MetadataPortableEnvelope)
			round := func() {
				t.Helper()
				for i, snk := range sinks {
					if err := publishOn(t, snk); err != nil {
						t.Fatalf("a publication on sink %d: %v", i+1, err)
					}
					d := receiveWithin(t, cons)
					if err := d.Ack(); err != nil {
						t.Fatalf("Ack: %v", err)
					}
				}
			}
			round()
			docker(t, container, "rabbitmqadmin", "publish", "message", "--routing-key", queue, "--payload", "plain")
			round()
			if got := b.Stats(); got.Undecodable != 1 || got.MovesAbandoned != 0 {
				t.Errorf("Stats() = %+v, want the message met once and its move not abandoned", got)
			}
			if h := b.Health(); h.State != mq.HealthDegraded || mq.CodeOf(h.Err) != mq.CodeResourceExhausted {
				t.Errorf("Health() = %+v while the message waits, want Degraded and %v", h, mq.CodeResourceExhausted)
			}
			if err := sinks[0].Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			for until := time.Now().Add(10 * time.Second); b.Stats().Undecodable < 2; {
				if time.Now().After(until) {
					t.Fatal("the message has not come round again 10 s after a session became free")
				}
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
				_, _ = cons.Receive(ctx, make([]mq.Delivery, 1))
				cancel()
			}
			if got := b.Stats(); got.Losses != 0 || got.MovesAbandoned != 0 {
				t.Errorf("Stats() = %+v, want the connection kept and no move abandoned", got)
			}
			if h := b.Health(); h.State != mq.HealthReady {
				t.Errorf("Health() = %+v once the message has been moved, want Ready", h)
			}
		})
	}
}

// atTheSessionLimit opens a consumer on a quorum queue whose consumer timeout is
// timeout, for the broker and for the driver, and sinks that take every other
// session RabbitMQ allows the client. It returns the queue's name with them.
func atTheSessionLimit(t *testing.T, addr, container string, prefetch int, timeout time.Duration) (*core.Backend, *mq.ConsumerHandle, []mq.Sink, string) {
	t.Helper()
	prefix := "iqmq-test-waited-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
	queue := undecodableQueue(t, container, prefix, "quorum")
	policy := prefix + "consumer-timeout"
	docker(t, container, "rabbitmqctl", "set_policy", policy, "^"+queue+"$",
		`{"consumer-timeout":`+strconv.FormatInt(timeout.Milliseconds(), 10)+`}`, "--apply-to", "queues")
	t.Cleanup(func() { docker(t, container, "rabbitmqctl", "clear_policy", policy) })
	b, err := rmq10.OpenBackend(t.Context(), rmq10.Config{
		Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
		InsecurePlainSASL: true, Prefix: prefix, ConsumerTimeout: timeout,
	})
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	cl := mq.NewClient(b)
	t.Cleanup(func() { _ = cl.Close() })
	cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{
		Topic: "orders", Subscription: "workers", Prefetch: prefetch, Metadata: mq.MetadataPortableEnvelope,
	})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	sinks := openSinks(t, b, sessionLimit-1, mq.MetadataPortableEnvelope)
	for _, snk := range sinks {
		passOne(t, snk, cons)
	}
	return b, cons, sinks, queue
}

// passOne publishes a message on snk, and has cons receive and settle it.
func passOne(t *testing.T, snk mq.Sink, cons *mq.ConsumerHandle) {
	t.Helper()
	if err := publishOn(t, snk); err != nil {
		t.Fatalf("a publication: %v", err)
	}
	d := receiveWithin(t, cons)
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

// TestAWaitForASessionEndsBeforeTheConsumerTimeoutOnABroker has a message wait
// for a session for twice as long as RabbitMQ lets a consumer hold one, while
// others arrive behind it.
//
// RabbitMQ 4.3 took the message back at the timeout and sent the consumer nothing
// more until a session was free. The move went out then, and the message was in
// the queue twice.
func TestAWaitForASessionEndsBeforeTheConsumerTimeoutOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.1.7"); old {
		t.Skipf("the go-amqp of drivers/amqp10 %s closes the connection at its session limit", v)
	}
	const timeout = 5 * time.Second
	b, cons, sinks, queue := atTheSessionLimit(t, addr, container, 1, timeout)
	docker(t, container, "rabbitmqadmin", "publish", "message", "--routing-key", queue, "--payload", "plain")
	for i, start := 0, time.Now(); time.Since(start) < 2*timeout; i++ {
		passOne(t, sinks[i%len(sinks)], cons)
		time.Sleep(50 * time.Millisecond)
	}
	if got := b.Stats(); got.Undecodable < 2 || got.MovesAbandoned != 0 || got.Losses != 0 {
		t.Errorf("Stats() = %+v, want the message given back and met again, on one connection", got)
	}
	if err := cons.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if n := drain(t, plainSession(t, addr, "guest"), queue); n != 1 {
		t.Errorf("%d messages are left in the queue, want the one that waited", n)
	}
}

// TestAWaitThatStartsLateDoesNotStopAnIdleConsumerOnABroker has a message lie in
// the prefetch, behind one whose handler takes most of the consumer timeout, and
// wait for a session after that.
//
// The consumer gives it back when the timeout has passed, and RabbitMQ 4.3 has
// taken it by then. A consumer with nothing else to settle received no message any
// more until it closed.
func TestAWaitThatStartsLateDoesNotStopAnIdleConsumerOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.1.7"); old {
		t.Skipf("the go-amqp of drivers/amqp10 %s closes the connection at its session limit", v)
	}
	const timeout = 5 * time.Second
	b, cons, sinks, queue := atTheSessionLimit(t, addr, container, 2, timeout)
	sess := plainSession(t, addr, "guest")
	if err := publishOn(t, sinks[0]); err != nil {
		t.Fatalf("a publication: %v", err)
	}
	send(t, sess, queue, &amqp.Message{Header: &amqp.MessageHeader{Durable: true}, Data: [][]byte{[]byte("plain")}})
	d := receiveWithin(t, cons)
	time.Sleep(timeout * 7 / 10)
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	// The wait begins with this call and ends half a timeout later, and the call
	// goes on until the next message.
	next := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(t.Context(), 3*timeout)
		defer cancel()
		ds := make([]mq.Delivery, 1)
		_, err := cons.Receive(ctx, ds)
		if err == nil {
			err = ds[0].Ack()
		}
		next <- err
	}()
	time.Sleep(timeout * 7 / 10)
	if err := publishOn(t, sinks[0]); err != nil {
		t.Fatalf("a publication: %v", err)
	}
	if err := <-next; err != nil {
		t.Errorf("a message published once the other had gone back: %v", err)
	}
	if got := b.Stats(); got.MovesAbandoned != 0 || got.Losses != 0 {
		t.Errorf("Stats() = %+v, want no move abandoned, on one connection", got)
	}
	if err := cons.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if n := drain(t, sess, queue); n != 1 {
		t.Errorf("%d messages are left in the queue, want the one that waited", n)
	}
}

package amqp10_test

import (
	"context"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	core "github.com/iqhive/iqmq/drivers/amqp10"
	rmq10 "github.com/iqhive/iqmq/drivers/rabbitmq/amqp10"
	"github.com/iqhive/iqmq/dsn"
)

// pacedConsumer opens a client and a consumer with a prefetch of 1 on the
// subscription [undecodableQueue] declares under prefix.
func pacedConsumer(t *testing.T, addr, prefix string, metadata mq.MetadataMode) (*core.Backend, *mq.ConsumerHandle) {
	t.Helper()
	b, err := rmq10.OpenBackend(t.Context(), rmq10.Config{
		Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
		InsecurePlainSASL: true, Prefix: prefix,
	})
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	cl := mq.NewClient(b)
	t.Cleanup(func() { _ = cl.Close() })
	cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{
		Topic: "orders", Subscription: "workers", Prefetch: 1, Metadata: metadata,
	})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	return b, cons
}

// TestAnUndecodableMessageGoesRoundAtAPaceOnABroker has a message the consumer
// cannot decode go round its queue for three seconds, with no dead-letter
// route, while ordinary messages arrive behind it.
//
// Each move to the back used to follow the one before at once: the same message
// was moved about 570 times a second on a quorum queue and 3,000 times on a
// classic one.
func TestAnUndecodableMessageGoesRoundAtAPaceOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.2.0"); old {
		t.Skipf("drivers/amqp10 %s moves the message again as soon as it is back", v)
	}
	for _, qtype := range []string{"quorum", "classic"} {
		t.Run(qtype, func(t *testing.T) {
			prefix := "iqmq-test-pace-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
			queue := undecodableQueue(t, container, prefix, qtype)
			sess := plainSession(t, addr, "guest")
			send(t, sess, queue, &amqp.Message{Value: map[string]any{"a": int64(1)}})
			b, cons := pacedConsumer(t, addr, prefix, mq.MetadataNativeStrict)
			for start, i := time.Now(), 0; time.Since(start) < 3*time.Second; i++ {
				want := strconv.Itoa(i)
				send(t, sess, queue, &amqp.Message{Data: [][]byte{[]byte(want)}})
				sent := time.Now()
				d := receiveWithin(t, cons)
				if string(d.Body) != want {
					t.Fatalf("received %q, want %q", d.Body, want)
				}
				if took := time.Since(sent); took > time.Second {
					t.Errorf("a message behind the undecodable one took %v to arrive", took)
				}
				if err := d.Ack(); err != nil {
					t.Fatalf("Ack: %v", err)
				}
				time.Sleep(20 * time.Millisecond)
			}
			// At once, and then after 100, 200, 400, 800 and 1,600 ms.
			rounds := b.Stats().Undecodable
			if rounds < 3 || rounds > 7 {
				t.Errorf("the consumer met the undecodable message %d times in 3 s, want about 6", rounds)
			}
			if err := cons.Close(); err != nil {
				t.Fatalf("consumer Close: %v", err)
			}
			rcv, err := sess.NewReceiver(t.Context(), "/queues/"+queue, &amqp.ReceiverOptions{Credit: 10})
			if err != nil {
				t.Fatalf("receiver: %v", err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			m, err := rcv.Receive(ctx, nil)
			if err != nil {
				t.Fatalf("the undecodable message is not in its queue after the consumer closed: %v", err)
			}
			_ = rcv.AcceptMessage(ctx, m)
			// The last time round it may still have been waiting for its move.
			moves, _ := m.Annotations["x-iqmq-undecodable-moves"].(int64)
			if body, _ := m.Value.(map[string]any); body["a"] != int64(1) || moves < int64(rounds)-1 || moves > int64(rounds) {
				t.Errorf("the queue holds %v with a count of %v, want the message that was moved after %d rounds",
					m.Value, m.Annotations["x-iqmq-undecodable-moves"], rounds)
			}
			if left := drain(t, sess, queue); left != 0 {
				t.Errorf("%d more messages are in the queue, want none", left)
			}
		})
	}
}

// TestTheCountOfMovesIsReadAcrossProtocolsOnABroker publishes a message over
// AMQP 0-9-1 with a count of five moves in a header, as drivers/rabbitmq writes
// it, to a consumer here that cannot decode it. The consumer waits as long as
// the sixth move asks, and the copy carries the count back to AMQP 0-9-1.
//
// rabbitmqadmin publishes and reads over AMQP 0-9-1.
func TestTheCountOfMovesIsReadAcrossProtocolsOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.2.0"); old {
		t.Skipf("drivers/amqp10 %s counts no moves", v)
	}
	const pause = 1600 * time.Millisecond
	for _, qtype := range []string{"quorum", "classic"} {
		t.Run(qtype, func(t *testing.T) {
			prefix := "iqmq-test-count-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
			queue := undecodableQueue(t, container, prefix, qtype)
			docker(t, container, "rabbitmqadmin", "publish", "message", "--routing-key", queue, "--payload", "plain",
				"--properties", `{"headers":{"x-iqmq-undecodable-moves":5}}`)
			b, cons := pacedConsumer(t, addr, prefix, mq.MetadataPortableEnvelope)
			met := func(n uint64) time.Time {
				for until := time.Now().Add(10 * time.Second); b.Stats().Undecodable < n; {
					if time.Now().After(until) {
						t.Fatalf("the consumer has met the plain message %d times in 10 s, want %d", b.Stats().Undecodable, n)
					}
					ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
					_, _ = cons.Receive(ctx, make([]mq.Delivery, 1))
					cancel()
				}
				return time.Now()
			}
			first := met(1)
			if took := met(2).Sub(first); took < pause-200*time.Millisecond || took > pause+2*time.Second {
				t.Errorf("the message came round again after %v, want about %v", took, pause)
			}
			if err := cons.Close(); err != nil {
				t.Fatalf("consumer Close: %v", err)
			}
			out, err := exec.Command("docker", "exec", container, "rabbitmqadmin", "--non-interactive",
				"get", "messages", "--queue", queue).CombinedOutput()
			if err != nil || !strings.Contains(string(out), `"x-iqmq-undecodable-moves":6`) || !strings.Contains(string(out), "plain") {
				t.Errorf("over AMQP 0-9-1 the queue holds %q (%v), want the plain message with a count of 6", out, err)
			}
		})
	}
}

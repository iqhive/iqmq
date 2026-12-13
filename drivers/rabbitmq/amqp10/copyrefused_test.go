package amqp10_test

import (
	"bytes"
	"context"
	"errors"
	"os"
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

// RabbitMQ's answers to what a consumer sends back for a message: a copy that
// names another user, and a rejection whose reason is larger than a frame. The
// core's own tests hold the same rules against its scripted peer; these are the
// broker's word for them, on IQMQ_RABBITMQ_ADDR in IQMQ_RABBITMQ_CONTAINER.

// brokerOrSkip is the broker's address and container.
func brokerOrSkip(t *testing.T) (addr, container string) {
	t.Helper()
	addr, container = os.Getenv("IQMQ_RABBITMQ_ADDR"), os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if addr == "" || container == "" {
		t.Skip("set IQMQ_RABBITMQ_ADDR and IQMQ_RABBITMQ_CONTAINER to run this against RabbitMQ 4.3")
	}
	return addr, container
}

// userOn adds a user with every permission, whose password is its name.
func userOn(t *testing.T, container, name string) {
	t.Helper()
	_ = exec.Command("docker", "exec", container, "rabbitmqctl", "add_user", name, name).Run()
	docker(t, container, "rabbitmqctl", "set_permissions", "-p", "/", name, ".*", ".*", ".*")
	t.Cleanup(func() { _ = exec.Command("docker", "exec", container, "rabbitmqctl", "delete_user", name).Run() })
}

// consumerAs opens a consumer of orders.workers under prefix as user.
func consumerAs(t *testing.T, addr, prefix, user string, prefetch int) (*core.Backend, *mq.ConsumerHandle) {
	t.Helper()
	b, err := rmq10.OpenBackend(t.Context(), rmq10.Config{
		Addrs: []string{addr}, Username: user, Password: dsn.Secret(user),
		InsecurePlainSASL: true, Prefix: prefix,
	})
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

// receiveWithin receives one delivery within 10 s.
func receiveWithin(t *testing.T, cons *mq.ConsumerHandle) mq.Delivery {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ds := make([]mq.Delivery, 1)
	if n, err := cons.Receive(ctx, ds); n != 1 {
		t.Fatalf("Receive: %d, %v", n, err)
	}
	return ds[0]
}

// TestAnotherUsersUserIDDoesNotDropUndecodablesOnABroker: the first
// undecodable message carries its producer's user-id, and the consumer is
// another user, who may publish to the queue. RabbitMQ refused the copy that
// kept the property, and the consumer then dropped that message and the second,
// which has no user-id. Both stay in the queue.
func TestAnotherUsersUserIDDoesNotDropUndecodablesOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	const producer, consumer = "iqmq-userid-producer", "iqmq-userid-consumer"
	userOn(t, container, producer)
	userOn(t, container, consumer)
	for _, qtype := range []string{"classic", "quorum"} {
		t.Run(qtype, func(t *testing.T) {
			prefix := "iqmq-test-userid-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
			queue := undecodableQueue(t, container, prefix, qtype)
			sess := plainSession(t, addr, producer)
			send(t, sess, queue, &amqp.Message{Value: int64(1), Properties: &amqp.MessageProperties{UserID: []byte(producer)}})
			send(t, sess, queue, &amqp.Message{Value: int64(2)})
			send(t, sess, queue, &amqp.Message{Data: [][]byte{[]byte("good")}})
			b, cons := consumerAs(t, addr, prefix, consumer, 1)
			d := receiveWithin(t, cons)
			if err := d.Ack(); err != nil {
				t.Fatal(err)
			}
			if err := cons.Close(); err != nil {
				t.Fatal(err)
			}
			if left, n := drain(t, sess, queue), b.Stats().MovesAbandoned; left != 2 || n != 0 {
				t.Errorf("%d of 2 undecodable messages left in the queue and %d move(s) abandoned, want 2 and 0", left, n)
			}
		})
	}
}

// TestRunDeadLettersWhatRabbitMQRefusedOnABroker: a dead-letter copy with the
// producer's user-id, and one whose correlation-id was an AMQP binary, were
// refused every time. Run gave the message back until the quorum queue's
// delivery limit dropped it, and it was in neither the queue nor the
// dead-letter topic. A user-id that is the consumer's own was never refused, and
// the copy keeps it.
func TestRunDeadLettersWhatRabbitMQRefusedOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	const other, consumer = "iqmq-dlq-producer", "iqmq-dlq-consumer"
	userOn(t, container, other)
	userOn(t, container, consumer)
	t.Run("another user", func(t *testing.T) { deadLettersOnABroker(t, addr, container, other, consumer) })
	t.Run("the same user", func(t *testing.T) { deadLettersOnABroker(t, addr, container, consumer, consumer) })
}

// deadLettersOnABroker has producer publish a message with its user-id and a
// binary correlation-id, has consumer's Run dead-letter it, and checks the copy.
func deadLettersOnABroker(t *testing.T, addr, container, producer, consumer string) {
	t.Helper()
	binary := []byte{0xff, 0xfe, 1}
	prefix := "iqmq-test-dlq-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
	queue := undecodableQueue(t, container, prefix, "quorum")
	dlx := prefix + "failed"
	dlq := dlx + ".workers"
	docker(t, container, "rabbitmqadmin", "declare", "exchange", "--name", dlx, "--type", "topic", "--durable", "true")
	docker(t, container, "rabbitmqadmin", "declare", "queue", "--name", dlq, "--type", "quorum", "--durable", "true")
	docker(t, container, "rabbitmqadmin", "declare", "binding", "--source", dlx,
		"--destination-type", "queue", "--destination", dlq, "--routing-key", "#")
	t.Cleanup(func() {
		docker(t, container, "rabbitmqadmin", "delete", "queue", "--name", dlq)
		docker(t, container, "rabbitmqadmin", "delete", "exchange", "--name", dlx)
	})
	sess := plainSession(t, addr, producer)
	send(t, sess, queue, &amqp.Message{
		Properties: &amqp.MessageProperties{UserID: []byte(producer), CorrelationID: binary},
		Data:       [][]byte{[]byte("order")},
	})
	_, cons := consumerAs(t, addr, prefix, consumer, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ran := make(chan struct{})
	go func() {
		defer close(ran)
		_ = cons.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			return errors.New("cannot handle it")
		}), mq.WithMaxAttempts(2), mq.WithDeadLetter("failed"),
			mq.WithRetryBackoff(mq.ExponentialBackoff{Base: time.Millisecond, Max: time.Millisecond}))
	}()
	rcv, err := sess.NewReceiver(t.Context(), "/queues/"+dlq, nil)
	if err != nil {
		t.Fatal(err)
	}
	rctx, rcancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer rcancel()
	m, err := rcv.Receive(rctx, nil)
	cancel()
	<-ran
	if err != nil {
		t.Fatalf("no dead-letter copy arrived (%v) after %d failed dead-letterings", err, cons.Stats().DeadLetterFailures)
	}
	if err := rcv.AcceptMessage(t.Context(), m); err != nil {
		t.Fatal(err)
	}
	user, origin := string(m.Properties.UserID), m.ApplicationProperties[core.HeaderOriginUserID]
	if same := producer == consumer; same && (user != producer || origin != nil) || !same && (user != "" || origin != producer) {
		t.Errorf("the copy has user-id %q and origin %v, for a message from %q and a consumer logged in as %q",
			user, origin, producer, consumer)
	}
	if got, _ := m.Properties.CorrelationID.([]byte); !bytes.Equal(got, binary) {
		t.Errorf("the copy's correlation-id is %v, want the binary %v", m.Properties.CorrelationID, binary)
	}
	if n := cons.Stats().DeadLetterFailures; n != 0 {
		t.Errorf("%d dead-letterings failed, want none", n)
	}
}

// TestALongNackReasonDoesNotCloseTheConnectionOnABroker: RabbitMQ takes frames
// up to 128 KiB, and a rejection with a 140 KiB reason was one frame larger
// than that. go-amqp closed the connection, and the consumer's other delivery
// was lost with it.
func TestALongNackReasonDoesNotCloseTheConnectionOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	prefix := "iqmq-test-reason-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
	queue := undecodableQueue(t, container, prefix, "quorum")
	sess := plainSession(t, addr, "guest")
	for range 2 {
		send(t, sess, queue, &amqp.Message{Data: [][]byte{[]byte("good")}})
	}
	b, cons := consumerAs(t, addr, prefix, "guest", 2)
	one, two := receiveWithin(t, cons), receiveWithin(t, cons)
	if err := one.Nack(mq.NackDrop(), mq.NackReason(strings.Repeat("x", 140<<10))); err != nil {
		t.Errorf("Nack with a 140 KiB reason: %v", err)
	}
	if err := two.Ack(); err != nil {
		t.Errorf("Ack of the other delivery: %v", err)
	}
	if n := b.Stats().Losses; n != 0 {
		t.Errorf("the connection was lost %d time(s), want none", n)
	}
}

// TestRunDeadLettersASecondTimeOnABroker: a message Run dead-lettered is
// dead-lettered again by a Run over the dead-letter topic. RabbitMQ's x-exchange
// and x-routing-key came twice on that second delivery, the copy was refused
// every time, and the quorum queue dropped the message at its delivery limit.
func TestRunDeadLettersASecondTimeOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	prefix := "iqmq-test-hops-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
	queue := undecodableQueue(t, container, prefix, "quorum")
	queues := []string{queue, prefix + "failed.workers", prefix + "buried.workers"}
	for i, topic := range []string{"failed", "buried"} {
		q := queues[i+1]
		docker(t, container, "rabbitmqadmin", "declare", "exchange", "--name", prefix+topic, "--type", "topic", "--durable", "true")
		docker(t, container, "rabbitmqadmin", "declare", "queue", "--name", q, "--type", "quorum", "--durable", "true")
		docker(t, container, "rabbitmqadmin", "declare", "binding", "--source", prefix+topic,
			"--destination-type", "queue", "--destination", q, "--routing-key", "#")
		t.Cleanup(func() {
			docker(t, container, "rabbitmqadmin", "delete", "queue", "--name", q)
			docker(t, container, "rabbitmqadmin", "delete", "exchange", "--name", prefix+topic)
		})
	}
	sess := plainSession(t, addr, "guest")
	send(t, sess, queue, &amqp.Message{Data: [][]byte{[]byte("order")}})
	b, first := consumerAs(t, addr, prefix, "guest", 1)
	second, err := mq.NewClient(b).Consumer(t.Context(), mq.ConsumerConfig{Topic: "failed", Subscription: "workers", Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ran := make(chan struct{})
	for _, hop := range []struct {
		cons *mq.ConsumerHandle
		to   string
	}{{first, "failed"}, {second, "buried"}} {
		go func() {
			defer func() { ran <- struct{}{} }()
			_ = hop.cons.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				return errors.New("cannot handle it")
			}), mq.WithMaxAttempts(1), mq.WithDeadLetter(hop.to),
				mq.WithRetryBackoff(mq.ExponentialBackoff{Base: time.Millisecond, Max: time.Millisecond}))
		}()
	}
	// The second hop has either arrived or failed until the broker gave up.
	for ctx.Err() == nil && second.Stats().DeadLetterPublished == 0 && second.Stats().DeadLetterFailures < 20 {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	cancel()
	<-ran
	<-ran
	_, _ = first.Close(), second.Close()
	left := make([]int, len(queues))
	for i, q := range queues {
		left[i] = drain(t, sess, q)
	}
	if left[0] != 0 || left[1] != 0 || left[2] != 1 {
		t.Errorf("the message is in %v of %v, want the last one alone; the second dead-lettering failed %d times",
			left, queues, second.Stats().DeadLetterFailures)
	}
}

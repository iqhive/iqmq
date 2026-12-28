package rabbitmq_test

import (
	"context"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
)

// operator is a channel of the test's own, for the topology a client with
// Config.Declare off leaves to its operator.
type operator interface {
	ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error
	ExchangeDelete(name string, ifUnused, noWait bool) error
	QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error)
	QueueDeclarePassive(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error)
	QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error
	QueueDelete(name string, ifUnused, ifEmpty, noWait bool) (int, error)
	ConsumeWithContext(ctx context.Context, queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (<-chan amqp.Delivery, error)
	Cancel(consumer string, noWait bool) error
	Reject(tag uint64, requeue bool) error
}

// operatorOn is an operator's channel on the fake.
func operatorOn(t *testing.T, b *rabbitfake.Broker) operator {
	t.Helper()
	cn, err := b.Dialer().Dial(t.Context(), []string{"amqp://fake/"}, client.DialConfig{})
	if err != nil {
		t.Fatalf("dialling the fake as an operator: %v", err)
	}
	t.Cleanup(func() { _ = cn.Close() })
	ch, err := cn.Channel()
	if err != nil {
		t.Fatalf("opening an operator's channel: %v", err)
	}
	return ch
}

// provision declares exchange and a queue bound to it, both named after
// exchange.
func provision(t *testing.T, op operator, exchange string) {
	t.Helper()
	if err := op.ExchangeDeclare(exchange, amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
		t.Fatalf("declaring %s: %v", exchange, err)
	}
	if _, err := op.QueueDeclare(exchange+".all", true, false, false, false, nil); err != nil {
		t.Fatalf("declaring %s.all: %v", exchange, err)
	}
	if err := op.QueueBind(exchange+".all", "#", exchange, false, nil); err != nil {
		t.Fatalf("binding %s.all: %v", exchange, err)
	}
}

// clientPublishReplaces finishes the publisher Client.Publish keeps for a topic:
// somebody declares the topic's exchange again with another type, and the
// client reconnects, where the broker refuses it that exchange. Then the
// operator puts the exchange right. reconnect returns the operator's channel.
func clientPublishReplaces(t *testing.T, cl *mq.Client, op operator, exchange string, reconnect func() operator) {
	t.Helper()
	if _, old := rootModuleBefore(t, "v1.2.0"); old {
		t.Skip("Client.Publish replaces a publisher that has finished from iqmq v1.2.0")
	}
	publish := func(body string) error {
		ctx, cancel := contextWithTimeout(t, 10*time.Second)
		defer cancel()
		return cl.Publish(ctx, "orders", &mq.Message{Body: []byte(body)})
	}
	if err := publish("before"); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	if err := op.ExchangeDelete(exchange, false, false); err != nil {
		t.Fatalf("deleting the exchange: %v", err)
	}
	if err := op.ExchangeDeclare(exchange, amqp.ExchangeFanout, true, false, false, false, nil); err != nil {
		t.Fatalf("declaring the exchange again with another type: %v", err)
	}
	op = reconnect()
	waitFor(t, 30*time.Second, func() bool {
		snap := cl.Health()
		return snap.State == mq.HealthDegraded && snap.Err != nil && contains(snap.Err.Error(), "re-attach attempt failed")
	})
	if err := publish("finished"); mq.CodeOf(err) != mq.CodeUnavailable || mq.IsRetryable(err) {
		t.Fatalf("the publisher the broker refused reported %v, want Unavailable and not retryable", err)
	}
	if err := publish("refused"); mq.CodeOf(err) != mq.CodeConflict {
		t.Fatalf("publishing while the exchange has another type = %v, want the broker's Conflict", err)
	}
	if err := op.ExchangeDelete(exchange, false, false); err != nil {
		t.Fatalf("deleting the exchange of another type: %v", err)
	}
	provision(t, op, exchange)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		err := publish("after")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Client.Publish still refuses the topic 5 s after its exchange was put right: %v", err)
		}
	}
	waitFor(t, 5*time.Second, func() bool { return cl.Health().State == mq.HealthReady })
}

// TestClientPublishReplacesAPublisherTheBrokerRefused changes the type of an
// exchange under the publisher Client.Publish keeps for its topic, and changes
// it back.
//
// The broker refuses that publisher at the next reconnection, and nothing
// attaches it again while the connection lasts. Its refusal says to close it
// and open another, and a caller of Client.Publish has nothing to close, so
// every message to the topic was refused until the client was closed, with
// Health Degraded, however long the exchange had been right again.
func TestClientPublishReplacesAPublisherTheBrokerRefused(t *testing.T) {
	broker, cl := openFake(t, declaring)
	conn, op := broker.LastConnection(), operatorOn(t, broker)
	clientPublishReplaces(t, cl, op, "orders", func() operator {
		loseConnection(t, broker, cl, conn, func() {})
		return op
	})
}

// TestClientPublishReplacesAPublisherTheBrokerRefusedOnABroker is
// TestClientPublishReplacesAPublisherTheBrokerRefused on RabbitMQ.
func TestClientPublishReplacesAPublisherTheBrokerRefusedOnABroker(t *testing.T) {
	container := os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if container == "" {
		t.Skip("set IQMQ_RABBITMQ_CONTAINER to the broker's docker container, to close its connections with rabbitmqctl")
	}
	cl, op, cfg := openWithOperator(t, []string{"orders.all"}, []string{"orders"})
	clientPublishReplaces(t, cl, op, cfg.Prefix+"orders", func() operator {
		rabbitmqctl(t, container, "close_all_connections", "a test closing every connection")
		return rawChannel(t, cfg)
	})
}

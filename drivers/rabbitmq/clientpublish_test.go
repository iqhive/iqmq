package rabbitmq_test

import (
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
	QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error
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

// clientPublishRecovers takes away the exchange of a topic Client.Publish keeps
// a publisher for, waits until that publisher has finished, and has the
// operator provision the topic again. lose ends with the exchange gone and the
// client on a live connection, and returns the operator's channel.
func clientPublishRecovers(t *testing.T, cl *mq.Client, op operator, exchange string, lose func() operator) {
	t.Helper()
	if _, old := rootModuleBefore(t, "v1.1.7"); old {
		t.Skip("Client.Publish replaces a publisher that has finished from iqmq v1.1.7")
	}
	publish := func(body string) error {
		ctx, cancel := contextWithTimeout(t, 10*time.Second)
		defer cancel()
		return cl.Publish(ctx, "orders", &mq.Message{Body: []byte(body)})
	}
	provision(t, op, exchange)
	if err := publish("before"); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	op = lose()
	waitFor(t, 10*time.Second, func() bool {
		snap := cl.Health()
		return snap.State == mq.HealthDegraded && snap.Err != nil && contains(snap.Err.Error(), "re-attach attempt failed")
	})
	if err := publish("finished"); mq.CodeOf(err) != mq.CodeUnavailable || mq.IsRetryable(err) {
		t.Fatalf("the publisher whose repair failed reported %v, want Unavailable and not retryable", err)
	}
	if err := publish("missing"); mq.CodeOf(err) != mq.CodeNotFound {
		t.Fatalf("publishing while the exchange is missing = %v, want the broker's NotFound", err)
	}
	provision(t, op, exchange)
	var last error
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if last = publish("after"); last == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Client.Publish still refuses the topic 5 s after its exchange came back: %v", last)
		}
	}
	waitFor(t, 5*time.Second, func() bool { return cl.Health().State == mq.HealthReady })
}

// TestClientPublishRecoversOnceADeletedExchangeIsBack deletes an exchange under
// the publisher Client.Publish keeps for its topic, and makes it again.
//
// The publisher's one repair fails while the exchange is missing, and nothing
// attaches it again while the connection lasts. Its refusal says to close it
// and open another, and a caller of Client.Publish has nothing to close, so
// every message to the topic was refused until the client was closed, with
// Health Degraded, however long the exchange had been back.
func TestClientPublishRecoversOnceADeletedExchangeIsBack(t *testing.T) {
	for _, tc := range []struct {
		name string
		lose func(*testing.T, *rabbitfake.Broker, *mq.Client)
	}{
		{"deleted under a publication", func(t *testing.T, _ *rabbitfake.Broker, cl *mq.Client) {
			if err := cl.Publish(t.Context(), "orders", &mq.Message{Body: []byte("into nothing")}); err == nil {
				t.Fatal("a publication to a deleted exchange succeeded")
			}
		}},
		{"missing at a reconnection", func(_ *testing.T, broker *rabbitfake.Broker, _ *mq.Client) {
			broker.Connection(0).CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "the node restarted", Server: true})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker, cl := openFake(t, nil)
			op := operatorOn(t, broker)
			clientPublishRecovers(t, cl, op, "orders", func() operator {
				if err := op.ExchangeDelete("orders", false, false); err != nil {
					t.Fatalf("deleting the exchange: %v", err)
				}
				tc.lose(t, broker, cl)
				return op
			})
		})
	}
}

// TestClientPublishRecoversOnceADeletedExchangeIsBackOnABroker is
// TestClientPublishRecoversOnceADeletedExchangeIsBack on RabbitMQ.
func TestClientPublishRecoversOnceADeletedExchangeIsBackOnABroker(t *testing.T) {
	for _, reconnect := range []bool{false, true} {
		name := "deleted under a publication"
		if reconnect {
			name = "missing at a reconnection"
		}
		t.Run(name, func(t *testing.T) {
			cfg := brokerConfig(t)
			cfg.Declare = false
			container := os.Getenv("IQMQ_RABBITMQ_CONTAINER")
			if reconnect && container == "" {
				t.Skip("set IQMQ_RABBITMQ_CONTAINER to the broker's docker container, to close its connections with rabbitmqctl")
			}
			exchange := cfg.Prefix + "orders"
			t.Cleanup(func() {
				ch := rawChannel(t, cfg)
				_, _ = ch.QueueDelete(exchange+".all", false, false, false)
				_ = ch.ExchangeDelete(exchange, false, false)
			})
			cl := openBroker(t, cfg)
			t.Cleanup(func() { _ = cl.Close() })
			op := operator(rawChannel(t, cfg))
			clientPublishRecovers(t, cl, op, exchange, func() operator {
				if err := op.ExchangeDelete(exchange, false, false); err != nil {
					t.Fatalf("deleting the exchange: %v", err)
				}
				if reconnect {
					rabbitmqctl(t, container, "close_all_connections", "a test closing every connection")
					return rawChannel(t, cfg)
				}
				if err := cl.Publish(t.Context(), "orders", &mq.Message{Body: []byte("into nothing")}); err == nil {
					t.Fatal("a publication to a deleted exchange succeeded")
				}
				return op
			})
		})
	}
}

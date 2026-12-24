package rabbitmq

import (
	"context"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
)

// watchedContext is a context that says when somebody first waits on it.
type watchedContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *watchedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

// answerFrom declares topic with one queue, and answers the requests that arrive
// there on a connection of its own.
func answerFrom(t *testing.T, broker *rabbitfake.Broker, topic string) client.Channel {
	t.Helper()
	cn, err := broker.Dialer().Dial(t.Context(), []string{"amqp://fake/"}, client.DialConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cn.Close() })
	ch, err := cn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.ExchangeDeclare(topic, amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDeclare(topic+".workers", true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(topic+".workers", topic, topic, false, nil); err != nil {
		t.Fatal(err)
	}
	requests, err := ch.ConsumeWithContext(t.Context(), topic+".workers", "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for d := range requests {
			_ = ch.PublishWithContext(context.Background(), "", d.ReplyTo, false, false, amqp.Publishing{CorrelationId: d.CorrelationId})
		}
	}()
	return ch
}

// TestARequestThatWaitedForItsTurnDoesNotFollowItsReplyChannel has a request wait
// for its turn to be written while the reply channel it was ready for closes over
// the exchange it goes to, and another request opens the next. Written on that
// one, it closed it under the other request as well.
func TestARequestThatWaitedForItsTurnDoesNotFollowItsReplyChannel(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	op := answerFrom(t, broker, "orders")
	answerFrom(t, broker, "audit")
	b, err := newBackend(Config{Addrs: []string{"localhost:5672"}, Declare: true})
	if err != nil {
		t.Fatal(err)
	}
	b.dial = broker.Dialer()
	if err := b.start(t.Context(), driverkit.ClientOwned); err != nil {
		t.Fatalf("opening: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	request := func(ctx context.Context, topic string) error {
		_, err := b.RequestNative(ctx, topic, &mq.Message{Body: []byte("ping")})
		return err
	}
	for _, topic := range []string{"orders", "audit"} {
		if err := request(ctx, topic); err != nil {
			t.Fatalf("a request to %s: %v", topic, err)
		}
	}
	rq := b.endpoint()
	replyChannel := func() client.ChannelAlias {
		rq.mu.Lock()
		defer rq.mu.Unlock()
		return rq.ch
	}
	await := func(what string, cond func() bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s, after 5 s", what)
			}
		}
	}

	rq.turn <- struct{}{}
	held := &watchedContext{Context: ctx, waiting: make(chan struct{})}
	orders, audit := make(chan error, 1), make(chan error, 1)
	go func() { orders <- request(held, "orders") }()
	select {
	case <-held.waiting:
	case <-ctx.Done():
		t.Fatal("the request to orders never waited for its turn")
	}
	if err := op.ExchangeDelete("orders", false, false); err != nil {
		t.Fatal(err)
	}
	// Somebody else's request met it.
	first := replyChannel()
	if err := first.PublishWithContext(ctx, "orders", "orders", false, false, amqp.Publishing{}); err != nil {
		t.Fatal(err)
	}
	await("the client still has the reply channel the broker closed", func() bool { return replyChannel() == nil })
	go func() { audit <- request(ctx, "audit") }()
	await("no request has opened another reply channel", func() bool { return replyChannel() != nil })
	second := replyChannel()
	rq.turn.give()

	if err := <-orders; mq.CodeOf(err) != mq.CodeNotFound {
		t.Errorf("the request to the deleted exchange reported %v, want NotFound", err)
	}
	if err := <-audit; err != nil {
		t.Errorf("the request on the reply channel opened since: %v", err)
	}
	if second.IsClosed() {
		t.Error("the request to the deleted exchange was written on the reply channel opened since, and closed it")
	}
}

package rabbitmq_test

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
	"github.com/iqhive/iqmq/internal/rabbit/confirm"
)

// These tests delete the exchange of a topic somebody publishes to, as an
// operator does by mistake. The broker deletes every binding with the exchange
// and leaves the queues and their consumers connected, and nobody tells them. A
// publisher that declared the exchange again would have the broker confirm
// publications that no subscription receives.

// publishOrders publishes one message to the topic orders.
type publishOrders func(context.Context, *mq.Message) error

// ordersPublishers are the two ways to publish to a topic.
var ordersPublishers = []struct {
	name string
	open func(*testing.T, *mq.Client) publishOrders
}{
	{"a publisher", func(t *testing.T, cl *mq.Client) publishOrders { return publishingWith(publishOn(t, cl, "orders")) }},
	{"Client.Publish", func(_ *testing.T, cl *mq.Client) publishOrders {
		return func(ctx context.Context, m *mq.Message) error { return cl.Publish(ctx, "orders", m) }
	}},
}

func publishingWith(pub *mq.PublisherHandle) publishOrders {
	return func(ctx context.Context, m *mq.Message) error { return pub.Publish(ctx, m) }
}

// send publishes one message, with a bound far past anything these tests wait
// for.
func (publish publishOrders) send(t *testing.T, body string) error {
	t.Helper()
	ctx, cancel := contextWithTimeout(t, 10*time.Second)
	defer cancel()
	return publish(ctx, &mq.Message{Body: []byte(body)})
}

// goesOn publishes body until the publisher takes it, which it must within 5 s,
// and fails the test if it is refused for anything but the deleted exchange
// before that.
func (publish publishOrders) goesOn(t *testing.T, body string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		err := publish.send(t, body)
		if err == nil {
			return
		}
		wantDeleted(t, err)
		if time.Now().After(deadline) {
			t.Fatalf("the publisher still refuses its topic 5 s after the exchange came back: %v", err)
		}
	}
}

// wantDeleted fails the test unless err is what a publication reports while its
// topic's exchange is deleted: NotFound, which nothing repeats by itself, with
// the broker's 404 and what to do about it.
func wantDeleted(t *testing.T, err error) {
	t.Helper()
	code, _ := rq.ReplyCode(err)
	if mq.CodeOf(err) != mq.CodeNotFound || mq.IsRetryable(err) || mq.IsAmbiguous(err) || code != amqp.NotFound ||
		!contains(err.Error(), "exchange was deleted, and its bindings with it") {
		t.Fatalf("a publication to a deleted exchange = %v (code %v, retryable %v, ambiguous %v), want NotFound, not "+
			"retryable and not ambiguous, with the broker's 404 and the bindings that went with the exchange",
			err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
	}
}

// ordersTopology is a client that publishes to orders, and the clients whose
// consumers read its two subscriptions, which may be that client too.
type ordersTopology struct {
	publisher *mq.Client
	owners    map[string]*mq.Client
	consumers map[string]*mq.ConsumerHandle
	op        operator
	exchange  string
	// exists asks the broker for the exchange.
	exists func() bool
}

func (o *ordersTopology) openConsumers(t *testing.T) {
	t.Helper()
	o.consumers = map[string]*mq.ConsumerHandle{}
	for sub, cl := range o.owners {
		o.consumers[sub] = consumeOn(t, cl, "orders", sub)
	}
}

// received takes one message from each subscription, which must be body.
func (o *ordersTopology) received(t *testing.T, body string) {
	t.Helper()
	for sub, cons := range o.consumers {
		d := receiveOne(t, cons)
		if string(d.Body) != body {
			t.Fatalf("%s received %q, want %q", sub, d.Body, body)
		}
		if err := d.Ack(); err != nil {
			t.Fatal(err)
		}
	}
}

// waysBack are what the error tells its reader to do once somebody has deleted
// the exchange of a topic that has subscriptions.
var waysBack = []struct {
	name string
	do   func(*testing.T, *ordersTopology)
}{
	{"open the consumers again", func(t *testing.T, o *ordersTopology) {
		for _, cons := range o.consumers {
			if err := cons.Close(); err != nil {
				t.Fatalf("closing a consumer: %v", err)
			}
		}
		o.openConsumers(t)
	}},
	{"EnsureSubscription", func(t *testing.T, o *ordersTopology) {
		for sub, cl := range o.owners {
			ensureOrders(t, cl, sub)
		}
	}},
}

func clientAdmin(t *testing.T, cl *mq.Client) mq.Admin {
	t.Helper()
	admin, err := cl.Admin()
	if err != nil {
		t.Fatal(err)
	}
	return admin
}

// ensureOrders calls EnsureSubscription for sub of orders.
func ensureOrders(t *testing.T, cl *mq.Client, sub string) {
	t.Helper()
	if err := clientAdmin(t, cl).EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: "orders", Name: sub}); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
}

// deleteOwnOrders has a client delete the topic orders itself.
func deleteOwnOrders(t *testing.T, cl *mq.Client) {
	t.Helper()
	if err := clientAdmin(t, cl).DeleteTopic(t.Context(), "orders"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}
}

// eachDeletedExchange runs [reportsADeletedExchange] for both ways to publish
// and both ways back, with the consumers on the publisher's client and with each
// on a client of its own. A client's own bindings coming back with its publisher
// would hide that the others' have not. setUp makes the first client, and more
// makes another.
func eachDeletedExchange(t *testing.T, setUp func(*testing.T) (o *ordersTopology, more func() *mq.Client)) {
	t.Helper()
	for _, shared := range []bool{false, true} {
		clients := "each consumer on a client of its own"
		if shared {
			clients = "the consumers on the publisher's client"
		}
		for _, p := range ordersPublishers {
			for _, back := range waysBack {
				t.Run(clients+"/"+p.name+"/"+back.name, func(t *testing.T) {
					o, more := setUp(t)
					o.owners = map[string]*mq.Client{"workers": o.publisher, "audit": o.publisher}
					if !shared {
						o.owners = map[string]*mq.Client{"workers": more(), "audit": more()}
					}
					reportsADeletedExchange(t, o, p.open, back.do)
				})
			}
		}
	}
}

func reportsADeletedExchange(t *testing.T, o *ordersTopology, open func(*testing.T, *mq.Client) publishOrders, back func(*testing.T, *ordersTopology)) {
	t.Helper()
	o.openConsumers(t)
	publish := open(t, o.publisher)
	if err := publish.send(t, "before"); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	o.received(t, "before")
	for range 2 {
		if err := o.op.ExchangeDelete(o.exchange, false, false); err != nil {
			t.Fatalf("deleting the exchange: %v", err)
		}
		for start := time.Now(); time.Since(start) < 250*time.Millisecond; time.Sleep(5 * time.Millisecond) {
			err := publish.send(t, "into nothing")
			wantDeleted(t, err)
			if !contains(err.Error(), "open the consumers again or call EnsureSubscription") {
				t.Fatalf("%v does not say what to do", err)
			}
		}
		if o.exists() {
			t.Fatal("the publisher declared the deleted exchange again, with none of its bindings")
		}
		back(t, o)
		publish.goesOn(t, "after")
		o.received(t, "after")
	}
}

// TestAPublisherReportsItsDeletedExchangeUntilItIsBack is a topic with two
// subscriptions whose exchange is deleted under its publisher, twice.
//
// Up to v1.1.6 every publication met the broker's 404 and was reported as
// ambiguous, until the connection was replaced: the client's record of its
// topology had the exchange, so nothing in the client asked for it, and opening
// a consumer again did not put it back.
func TestAPublisherReportsItsDeletedExchangeUntilItIsBack(t *testing.T) {
	eachDeletedExchange(t, func(t *testing.T) (*ordersTopology, func() *mq.Client) {
		t.Parallel()
		broker, cl := openFake(t, declaring)
		exists := func() bool {
			_, ok := broker.Exchange("orders")
			return ok
		}
		more := func() *mq.Client {
			cfg := base()
			declaring(&cfg)
			other, err := rq.OpenWithDialer(t.Context(), broker.Dialer(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = other.Close() })
			return other
		}
		restores := rq.RestoresForTest(backendOf(t, cl))
		t.Cleanup(func() {
			if n := rq.RestoresForTest(backendOf(t, cl)) - restores; n != 0 {
				t.Errorf("the client reconnected %d times, want none: a publisher goes on without", n)
			}
		})
		return &ordersTopology{publisher: cl, op: operatorOn(t, broker), exchange: "orders", exists: exists}, more
	})
}

// TestAPublisherReportsItsDeletedExchangeUntilItIsBackOnABroker is
// TestAPublisherReportsItsDeletedExchangeUntilItIsBack on RabbitMQ.
func TestAPublisherReportsItsDeletedExchangeUntilItIsBackOnABroker(t *testing.T) {
	eachDeletedExchange(t, func(t *testing.T) (*ordersTopology, func() *mq.Client) {
		cl, op, cfg := openWithOperator(t, []string{"orders.workers", "orders.audit"}, []string{"orders"})
		exchange := cfg.Prefix + "orders"
		more := func() *mq.Client {
			other := openBroker(t, cfg)
			t.Cleanup(func() { _ = other.Close() })
			return other
		}
		exists := func() bool { return exchangeExists(t, cfg, exchange) }
		return &ordersTopology{publisher: cl, op: op, exchange: exchange, exists: exists}, more
	})
}

// exchangeExists asks RabbitMQ for an exchange, on a connection of its own.
func exchangeExists(t *testing.T, cfg rq.Config, exchange string) bool {
	t.Helper()
	err := rawChannel(t, cfg).ExchangeDeclarePassive(exchange, amqp.ExchangeTopic, true, false, false, false, nil)
	if code, _ := rq.ReplyCode(err); err != nil && code != amqp.NotFound {
		t.Fatalf("asking for %s: %v", exchange, err)
	}
	return err == nil
}

// goesOnOnceProvisioned deletes an exchange that an operator provisions, and
// provisions it again. lose ends with the client on a live connection and its
// publisher without the exchange, and returns the operator's channel.
func goesOnOnceProvisioned(t *testing.T, cl *mq.Client, op operator, exchange string, publish publishOrders, lose func() operator) {
	t.Helper()
	if err := publish.send(t, "before"); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	if err := op.ExchangeDelete(exchange, false, false); err != nil {
		t.Fatalf("deleting the exchange: %v", err)
	}
	op = lose()
	for start := time.Now(); time.Since(start) < 250*time.Millisecond; time.Sleep(5 * time.Millisecond) {
		err := publish.send(t, "into nothing")
		wantDeleted(t, err)
		if !contains(err.Error(), "Config.Declare is off") {
			t.Fatalf("%v does not say what to do", err)
		}
	}
	if snap := cl.Health(); snap.State != mq.HealthDegraded {
		t.Fatalf("Health = %v (%v) while a publisher has no exchange, want degraded", snap.State, snap.Err)
	}
	provision(t, op, exchange)
	publish.goesOn(t, "after")
	waitFor(t, 5*time.Second, func() bool { return cl.Health().State == mq.HealthReady })
}

// TestAPublisherGoesOnOnceItsExchangeIsProvisionedAgain is a client that may
// not declare topology. Its publisher's one repair failed while the exchange was
// missing, and nothing attached it again while the connection lasted, however
// long the exchange had been back.
func TestAPublisherGoesOnOnceItsExchangeIsProvisionedAgain(t *testing.T) {
	for _, p := range ordersPublishers {
		t.Run(p.name+"/deleted under it", func(t *testing.T) {
			broker, cl := openFake(t, nil)
			op := operatorOn(t, broker)
			provision(t, op, "orders")
			goesOnOnceProvisioned(t, cl, op, "orders", p.open(t, cl), func() operator { return op })
		})
		t.Run(p.name+"/missing at a reconnection", func(t *testing.T) {
			broker, cl := openFake(t, nil)
			conn, op := broker.LastConnection(), operatorOn(t, broker)
			provision(t, op, "orders")
			goesOnOnceProvisioned(t, cl, op, "orders", p.open(t, cl), func() operator {
				loseConnection(t, broker, cl, conn, func() {})
				return op
			})
		})
	}
}

// TestAPublisherGoesOnOnceItsExchangeIsProvisionedAgainOnABroker is
// TestAPublisherGoesOnOnceItsExchangeIsProvisionedAgain on RabbitMQ.
func TestAPublisherGoesOnOnceItsExchangeIsProvisionedAgainOnABroker(t *testing.T) {
	setUp := func(t *testing.T) (*mq.Client, operator, rq.Config) {
		t.Helper()
		cl, op, cfg := openWithOperator(t, []string{"orders.all"}, []string{"orders"}, func(c *rq.Config) { c.Declare = false })
		provision(t, op, cfg.Prefix+"orders")
		return cl, op, cfg
	}
	for _, p := range ordersPublishers {
		t.Run(p.name+"/deleted under it", func(t *testing.T) {
			cl, op, cfg := setUp(t)
			goesOnOnceProvisioned(t, cl, op, cfg.Prefix+"orders", p.open(t, cl), func() operator { return op })
		})
		t.Run(p.name+"/missing at a reconnection", func(t *testing.T) {
			container := os.Getenv("IQMQ_RABBITMQ_CONTAINER")
			if container == "" {
				t.Skip("set IQMQ_RABBITMQ_CONTAINER to the broker's docker container, to close its connections with rabbitmqctl")
			}
			cl, op, cfg := setUp(t)
			goesOnOnceProvisioned(t, cl, op, cfg.Prefix+"orders", p.open(t, cl), func() operator {
				restores := rq.RestoresForTest(backendOf(t, cl))
				rabbitmqctl(t, container, "close_all_connections", "a test closing every connection")
				waitFor(t, 30*time.Second, func() bool { return rq.RestoresForTest(backendOf(t, cl)) > restores })
				waitFor(t, 5*time.Second, func() bool { return cl.Health().State == mq.HealthDegraded })
				return rawChannel(t, cfg)
			})
		})
	}
}

// loseConnection breaks the client's connection, runs meanwhile while it cannot
// reconnect, and waits for it to come back.
func loseConnection(t *testing.T, broker *rabbitfake.Broker, cl *mq.Client, conn *rabbitfake.ConnHandle, meanwhile func()) {
	t.Helper()
	b := backendOf(t, cl)
	restores, dials := rq.RestoresForTest(b), len(broker.Dials())
	broker.SetDown(true)
	conn.CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "the node restarted", Server: true})
	waitFor(t, 10*time.Second, func() bool { return len(broker.Dials()) > dials })
	meanwhile()
	broker.SetDown(false)
	waitFor(t, 10*time.Second, func() bool { return rq.RestoresForTest(b) > restores })
	waitFor(t, 5*time.Second, func() bool { return cl.Health().State != mq.HealthConnecting })
}

// noPublisherDeclares publishes to orders, whose exchange is deleted, on
// publishers new and old, and checks that none of them put it back. With no
// publisher open before, old is nil.
func noPublisherDeclares(t *testing.T, cl *mq.Client, exists func() bool, old publishOrders) {
	t.Helper()
	gone := func(who string) {
		t.Helper()
		if exists() {
			t.Fatalf("%s put the deleted exchange back, with none of the bindings other clients had made", who)
		}
	}
	gone("something before the first publisher")
	pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders"})
	if err != nil {
		t.Fatalf("opening a publisher on a topic this client knows: %v", err)
	}
	wantDeleted(t, publishingWith(pub).send(t, "into nothing"))
	gone("a new publisher")
	wantDeleted(t, cl.Publish(t.Context(), "orders", &mq.Message{Body: []byte("into nothing")}))
	gone("Client.Publish")
	if old != nil {
		wantDeleted(t, old.send(t, "into nothing"))
		gone("the publisher that was open")
	}
	if err := pub.Close(); err != nil {
		t.Errorf("closing a publisher that waits for its exchange: %v", err)
	}
}

// requestOrders makes one request to orders, for [answerRequests] to answer.
func requestOrders(t *testing.T, cl *mq.Client) error {
	t.Helper()
	ctx, cancel := contextWithTimeout(t, 5*time.Second)
	defer cancel()
	_, err := backendOf(t, cl).RequestNative(ctx, "orders", &mq.Message{Body: []byte("ping")})
	return err
}

// answerRequests answers a request and leaves any other message alone, for
// [respondOn].
func answerRequests(d mq.Delivery) *mq.Message {
	if d.Properties.ReplyTo == "" {
		return nil
	}
	return &mq.Message{}
}

// exchangeLosses are the ways a client learns that somebody has deleted the
// exchange of orders. Each of them has the client's record of its topology say
// that the exchange is not made, or not say anything of it, and the next
// publisher to attach took that for an exchange to declare.
var exchangeLosses = []struct {
	name string
	lose func(t *testing.T, cl *mq.Client, op operator, exchange string)
}{
	{"a publication met it", func(t *testing.T, _ *mq.Client, op operator, exchange string) {
		if err := op.ExchangeDelete(exchange, false, false); err != nil {
			t.Fatal(err)
		}
	}},
	{"a request met it", func(t *testing.T, cl *mq.Client, op operator, exchange string) {
		respondOn(t, cl, "orders", "workers", answerRequests)
		if err := requestOrders(t, cl); err != nil {
			t.Fatalf("a request: %v", err)
		}
		if err := op.ExchangeDelete(exchange, false, false); err != nil {
			t.Fatal(err)
		}
		if err := requestOrders(t, cl); err == nil {
			t.Fatal("a request to a deleted exchange was answered")
		}
	}},
	{"the client deleted it", func(t *testing.T, cl *mq.Client, _ operator, _ string) { deleteOwnOrders(t, cl) }},
}

// openOnOrders opens a publisher on orders and publishes one message.
func openOnOrders(t *testing.T, cl *mq.Client) publishOrders {
	t.Helper()
	publish := ordersPublishers[0].open(t, cl)
	if err := publish.send(t, "before"); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	return publish
}

// TestNoPublisherPutsADeletedExchangeBack has the client learn in every way that
// the exchange is gone.
func TestNoPublisherPutsADeletedExchangeBack(t *testing.T) {
	existsOn := func(broker *rabbitfake.Broker) func() bool {
		return func() bool {
			_, ok := broker.Exchange("orders")
			return ok
		}
	}
	for _, loss := range exchangeLosses {
		t.Run(loss.name, func(t *testing.T) {
			broker, cl := openFake(t, declaring)
			conn, op := broker.LastConnection(), operatorOn(t, broker)
			old := openOnOrders(t, cl)
			loss.lose(t, cl, op, "orders")
			wantDeleted(t, old.send(t, "into nothing"))
			noPublisherDeclares(t, cl, existsOn(broker), old)
			if loss.name != "the client deleted it" {
				return
			}
			// A reconnection declares again what the client declared, which
			// this exchange is no longer part of.
			loseConnection(t, broker, cl, conn, func() {})
			noPublisherDeclares(t, cl, existsOn(broker), old)
		})
	}
	refused := func(t *testing.T, stays bool) {
		broker, cl := openFake(t, func(c *rq.Config) {
			c.Declare = true
			c.ReconnectBase, c.ReconnectMax = time.Millisecond, time.Millisecond
		})
		conn, op := broker.LastConnection(), operatorOn(t, broker)
		pub := publishOn(t, cl, "orders")
		old := publishingWith(pub)
		if err := old.send(t, "before"); err != nil {
			t.Fatalf("publishing: %v", err)
		}
		if !stays {
			if err := pub.Close(); err != nil {
				t.Fatalf("closing the publisher: %v", err)
			}
			old = nil
		}
		loseConnection(t, broker, cl, conn, func() {
			if err := op.ExchangeDelete("orders", false, false); err != nil {
				t.Fatal(err)
			}
			gate := broker.HoldDeclarations()
			t.Cleanup(gate.Release)
			broker.SetDown(false)
			waitFor(t, 10*time.Second, func() bool { return gate.Parked() == 1 })
			broker.LastChannel().FailNextDeclare(&amqp.Error{Code: amqp.AccessRefused, Reason: "ACCESS_REFUSED - test", Server: true})
			gate.Release()
		})
		noPublisherDeclares(t, cl, existsOn(broker), old)
	}
	t.Run("a reconnection was refused it", func(t *testing.T) { refused(t, true) })
	t.Run("a reconnection was refused it and no publisher was open", func(t *testing.T) { refused(t, false) })
	t.Run("a consumer was repaired after a request met it", func(t *testing.T) {
		broker, cl := openFakeWith(t, rabbitfake.Config{DelayedMessagePlugin: true}, func(c *rq.Config) {
			c.Declare, c.DetectDelayPlugin = true, true
		})
		op := operatorOn(t, broker)
		audit := consumeOn(t, cl, "orders", "audit")
		old := openOnOrders(t, cl)
		held := receiveOne(t, audit)
		respondOn(t, cl, "orders", "workers", answerRequests)
		if err := requestOrders(t, cl); err != nil {
			t.Fatalf("a request: %v", err)
		}
		for _, exchange := range []string{"orders", "orders.delayed.direct"} {
			if err := op.ExchangeDelete(exchange, false, false); err != nil {
				t.Fatal(err)
			}
		}
		if err := requestOrders(t, cl); err == nil {
			t.Fatal("a request to a deleted exchange was answered")
		}
		// The delayed nack finds its own exchange deleted, and the consumer's
		// repair declares that one again.
		if err := held.Nack(mq.NackDelay(time.Second)); err == nil {
			t.Fatal("a delayed nack through a deleted exchange succeeded")
		}
		waitFor(t, 5*time.Second, func() bool {
			_, ok := broker.Exchange("orders.delayed.direct")
			return ok
		})
		if d := receiveOne(t, audit); d.Ack() != nil {
			t.Fatal("the repaired consumer could not acknowledge")
		}
		noPublisherDeclares(t, cl, existsOn(broker), old)
	})
}

// TestNoPublisherPutsADeletedExchangeBackOnABroker is
// TestNoPublisherPutsADeletedExchangeBack on RabbitMQ, for the losses that need
// nothing of the fake.
func TestNoPublisherPutsADeletedExchangeBackOnABroker(t *testing.T) {
	for _, loss := range exchangeLosses {
		t.Run(loss.name, func(t *testing.T) {
			cl, op, cfg := openWithOperator(t, []string{"orders.workers"}, []string{"orders"})
			exchange := cfg.Prefix + "orders"
			old := openOnOrders(t, cl)
			loss.lose(t, cl, op, exchange)
			wantDeleted(t, old.send(t, "into nothing"))
			noPublisherDeclares(t, cl, func() bool { return exchangeExists(t, cfg, exchange) }, old)
		})
	}
}

// ordersSenders are the two things of a client that wait for the exchange of
// orders once they have met its deletion.
var ordersSenders = []struct {
	name string
	open func(*testing.T, *mq.Client) publishOrders
}{ordersPublishers[0], {"native requests", requestingOrders}}

// meetsADeletion deletes the exchange of orders under send, which has met the
// deletion when this returns.
func (b *testBroker) meetsADeletion(t *testing.T, send publishOrders) {
	t.Helper()
	if err := send.send(t, "before"); err != nil {
		t.Fatalf("before the deletion: %v", err)
	}
	losingExchange("orders")(t, b)
	if err := send.send(t, "into nothing"); err == nil {
		t.Fatal("the broker took a publication to a deleted exchange")
	}
	wantDeleted(t, send.send(t, "into nothing"))
}

// TestASubscriptionIsBoundAgainOnceAnotherClientHasPutTheExchangeBack deletes the
// exchange of a topic that one client both sends to and reads from, and has
// another client put it back. Nobody tells a client either. This one asks for the
// exchange because it sends to it, and it went on sending while its own
// subscription stayed unbound, with Health Ready.
func TestASubscriptionIsBoundAgainOnceAnotherClientHasPutTheExchangeBack(t *testing.T) {
	bindsAgainOnceTheExchangeIsBack(t, onTheFake)
}

// TestASubscriptionIsBoundAgainOnceAnotherClientHasPutTheExchangeBackOnABroker is
// TestASubscriptionIsBoundAgainOnceAnotherClientHasPutTheExchangeBack on RabbitMQ.
func TestASubscriptionIsBoundAgainOnceAnotherClientHasPutTheExchangeBackOnABroker(t *testing.T) {
	bindsAgainOnceTheExchangeIsBack(t, onRabbitMQ)
}

func bindsAgainOnceTheExchangeIsBack(t *testing.T, on func(*testing.T) *testBroker) {
	t.Helper()
	for _, sender := range ordersSenders {
		t.Run(sender.name, func(t *testing.T) {
			b := on(t)
			cl, other := b.open(), b.open()
			received := make(chan string, 8)
			respondOn(t, cl, "orders", "workers", func(d mq.Delivery) *mq.Message {
				received <- string(d.Body)
				return answerRequests(d)
			})
			send := sender.open(t, cl)
			b.meetsADeletion(t, send)
			ensureOrders(t, other, "audit")
			send.goesOn(t, "after")
			for _, want := range []string{"before", "after"} {
				select {
				case body := <-received:
					if body != want {
						t.Fatalf("the client's own subscription received %q, want %q", body, want)
					}
				case <-time.After(5 * time.Second):
					t.Fatalf("the client's own subscription never received %q, which the broker had confirmed", want)
				}
			}
		})
	}
}

// TestAReconnectionDoesNotPutBackAnExchangeItHasNoBindingTo deletes the exchange
// of a topic that a client sends to and another reads from, and breaks the first
// one's connection once it has met the deletion.
//
// A client declares its topology again when it reconnects, which for this topic
// was the exchange alone. What it published from then on was confirmed, and the
// topic's subscriptions received none of it.
func TestAReconnectionDoesNotPutBackAnExchangeItHasNoBindingTo(t *testing.T) {
	reconnectsWithoutADeletedExchange(t, onTheFake)
}

// TestAReconnectionDoesNotPutBackAnExchangeItHasNoBindingToOnABroker is
// TestAReconnectionDoesNotPutBackAnExchangeItHasNoBindingTo on RabbitMQ.
func TestAReconnectionDoesNotPutBackAnExchangeItHasNoBindingToOnABroker(t *testing.T) {
	reconnectsWithoutADeletedExchange(t, onRabbitMQ)
}

func reconnectsWithoutADeletedExchange(t *testing.T, on func(*testing.T) *testBroker) {
	t.Helper()
	for _, sender := range ordersSenders {
		t.Run(sender.name, func(t *testing.T) {
			b := on(t)
			reader := b.open()
			responder := respondOn(t, reader, "orders", "workers", answerRequests)
			cl := b.open()
			reconnect := b.reconnects(t, cl)
			send := sender.open(t, cl)
			b.meetsADeletion(t, send)
			responder.close()
			if err := reader.Close(); err != nil {
				t.Fatalf("closing the client that reads: %v", err)
			}
			reconnect()
			if b.exists(b.prefix + "orders") {
				t.Fatal("the reconnection put the deleted exchange back, bound to nothing")
			}
			wantDeleted(t, send.send(t, "into nothing"))
			respondOn(t, b.open(), "orders", "workers", answerRequests)
			send.goesOn(t, "after")
		})
	}
}

// TestAReconnectionDoesNotPutBackATopicItsClientDeleted breaks the connection of
// a client that has deleted a topic itself and has not published to it since. Its
// publisher attaches again to the new connection, and does not make the exchange
// that it finds missing.
func TestAReconnectionDoesNotPutBackATopicItsClientDeleted(t *testing.T) {
	reconnectsWithoutItsOwnDeletedTopic(t, onTheFake)
}

// TestAReconnectionDoesNotPutBackATopicItsClientDeletedOnABroker is
// TestAReconnectionDoesNotPutBackATopicItsClientDeleted on RabbitMQ.
func TestAReconnectionDoesNotPutBackATopicItsClientDeletedOnABroker(t *testing.T) {
	reconnectsWithoutItsOwnDeletedTopic(t, onRabbitMQ)
}

func reconnectsWithoutItsOwnDeletedTopic(t *testing.T, on func(*testing.T) *testBroker) {
	t.Helper()
	b := on(t)
	cl := b.open()
	reconnect := b.reconnects(t, cl)
	publish := openOnOrders(t, cl)
	deleteOwnOrders(t, cl)
	reconnect()
	if b.exists(b.prefix + "orders") {
		t.Fatal("the reconnection made the exchange of a topic that the client had deleted itself")
	}
	wantDeleted(t, publish.send(t, "into nothing"))
	if snap := cl.Health(); snap.State != mq.HealthReady {
		t.Fatalf("Health = %v (%v), want ready: the client deleted the topic itself", snap.State, snap.Err)
	}
}

// TestAPublisherIsRefusedATopicThatWasNeverProvisioned opens a publisher on a
// topic with no exchange, with Config.Declare off. The open reports it. A
// publisher that waited for the exchange, as one does whose exchange was deleted,
// would hide a misspelt topic.
func TestAPublisherIsRefusedATopicThatWasNeverProvisioned(t *testing.T) {
	refusesAnUnprovisionedTopic(t, onTheFake)
}

// TestAPublisherIsRefusedATopicThatWasNeverProvisionedOnABroker is
// TestAPublisherIsRefusedATopicThatWasNeverProvisioned on RabbitMQ.
func TestAPublisherIsRefusedATopicThatWasNeverProvisionedOnABroker(t *testing.T) {
	refusesAnUnprovisionedTopic(t, onRabbitMQ)
}

func refusesAnUnprovisionedTopic(t *testing.T, on func(*testing.T) *testBroker) {
	t.Helper()
	cl := on(t).open(func(c *rq.Config) { c.Declare = false })
	pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders"})
	if code, _ := rq.ReplyCode(err); code != amqp.NotFound || mq.CodeOf(err) != mq.CodeNotFound {
		t.Fatalf("opening a publisher on a topic nobody provisioned = %v, %v, want NotFound with the broker's 404", pub, err)
	}
	if snap := cl.Health(); snap.State != mq.HealthReady {
		t.Fatalf("Health = %v (%v) with no publisher open, want ready", snap.State, snap.Err)
	}
}

// clientWaysBack are how a client has the exchange of orders declared again.
var clientWaysBack = []struct {
	name string
	do   func(*testing.T, *mq.Client)
}{
	{"EnsureTopic", func(t *testing.T, cl *mq.Client) {
		if err := clientAdmin(t, cl).EnsureTopic(t.Context(), mq.TopicSpec{Name: "orders"}); err != nil {
			t.Fatalf("EnsureTopic: %v", err)
		}
	}},
	{"EnsureSubscription", func(t *testing.T, cl *mq.Client) { ensureOrders(t, cl, "workers") }},
	{"a new consumer", func(t *testing.T, cl *mq.Client) { consumeOn(t, cl, "orders", "workers") }},
}

// passesOverItsOwnDeletion has a client delete a topic it publishes to, have it
// back, and lose it to somebody else.
func passesOverItsOwnDeletion(t *testing.T, cl *mq.Client, op operator, exchange string, publish publishOrders, back func(*testing.T, *mq.Client)) {
	t.Helper()
	if err := publish.send(t, "before"); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	deleteOwnOrders(t, cl)
	for range 3 {
		wantDeleted(t, publish.send(t, "into nothing"))
		if snap := cl.Health(); snap.State != mq.HealthReady {
			t.Fatalf("Health = %v (%v) after a publication to a topic the client deleted itself, want ready", snap.State, snap.Err)
		}
	}
	back(t, cl)
	if err := publish.send(t, "after"); err != nil {
		t.Fatalf("the first publication once the client had its topic back: %v", err)
	}
	if err := op.ExchangeDelete(exchange, false, false); err != nil {
		t.Fatalf("deleting the exchange: %v", err)
	}
	wantDeleted(t, publish.send(t, "into nothing"))
	if code, _ := rq.ReplyCode(cl.Health().Err); cl.Health().State != mq.HealthDegraded || code != amqp.NotFound {
		t.Fatalf("Health = %v (%v) once somebody else had deleted the topic, want degraded with the broker's 404",
			cl.Health().State, cl.Health().Err)
	}
}

// TestHealthPassesOverATopicItsClientDeleted publishes one more message to a
// topic after the client has deleted it. The publisher Client.Publish keeps has
// nobody to close it, so a Health that counted it would be Degraded for the
// life of the client. Up to v1.1.6 the publisher's repair made the exchange
// again, bound to nothing.
func TestHealthPassesOverATopicItsClientDeleted(t *testing.T) {
	for _, p := range ordersPublishers {
		for _, back := range clientWaysBack {
			t.Run(p.name+"/"+back.name, func(t *testing.T) {
				broker, cl := openFake(t, declaring)
				passesOverItsOwnDeletion(t, cl, operatorOn(t, broker), "orders", p.open(t, cl), back.do)
			})
		}
	}
	t.Run("a new publisher", func(t *testing.T) {
		broker, cl := openFake(t, declaring)
		pub := publishOn(t, cl, "orders")
		publish := func(ctx context.Context, m *mq.Message) error { return pub.Publish(ctx, m) }
		passesOverItsOwnDeletion(t, cl, operatorOn(t, broker), "orders", publish, func(t *testing.T, cl *mq.Client) {
			if err := pub.Close(); err != nil {
				t.Fatal(err)
			}
			pub = publishOn(t, cl, "orders")
		})
	})
}

// TestHealthPassesOverATopicItsClientDeletedOnABroker is
// TestHealthPassesOverATopicItsClientDeleted on RabbitMQ.
func TestHealthPassesOverATopicItsClientDeletedOnABroker(t *testing.T) {
	for _, p := range ordersPublishers {
		for _, back := range clientWaysBack {
			t.Run(p.name+"/"+back.name, func(t *testing.T) {
				cl, op, cfg := openWithOperator(t, []string{"orders.workers"}, []string{"orders"})
				passesOverItsOwnDeletion(t, cl, op, cfg.Prefix+"orders", p.open(t, cl), back.do)
			})
		}
	}
}

// TestAClientIsReadyOnceItHasRetiredATopicToo publishes once more to a topic that
// another client has deleted for good. Nothing says that the deletion was meant,
// so the client is Degraded until it deletes the topic as well, which is what the
// driver page tells its reader to do.
func TestAClientIsReadyOnceItHasRetiredATopicToo(t *testing.T) { retiresATopicToo(t, onTheFake) }

// TestAClientIsReadyOnceItHasRetiredATopicTooOnABroker is
// TestAClientIsReadyOnceItHasRetiredATopicToo on RabbitMQ.
func TestAClientIsReadyOnceItHasRetiredATopicTooOnABroker(t *testing.T) {
	retiresATopicToo(t, onRabbitMQ)
}

func retiresATopicToo(t *testing.T, on func(*testing.T) *testBroker) {
	t.Helper()
	for _, p := range ordersPublishers {
		t.Run(p.name, func(t *testing.T) {
			b := on(t)
			cl, other := b.open(), b.open()
			publish := p.open(t, cl)
			if err := publish.send(t, "before"); err != nil {
				t.Fatalf("publishing: %v", err)
			}
			deleteOwnOrders(t, other)
			wantDeleted(t, publish.send(t, "into nothing"))
			if snap := cl.Health(); snap.State != mq.HealthDegraded {
				t.Fatalf("Health = %v (%v) while a publisher's topic is gone, want degraded", snap.State, snap.Err)
			}
			deleteOwnOrders(t, cl)
			if snap := cl.Health(); snap.State != mq.HealthReady {
				t.Fatalf("Health = %v (%v) once the client had deleted the topic too, want ready", snap.State, snap.Err)
			}
		})
	}
}

// TestClientPublishDoesNotDeclareADeletedExchangeWhenItOpensAnotherPublisher
// deletes the exchange while the publisher Client.Publish keeps has finished
// for another reason, so that the next one is opened on a topic that is gone.
func TestClientPublishDoesNotDeclareADeletedExchangeWhenItOpensAnotherPublisher(t *testing.T) {
	if _, old := rootModuleBefore(t, "v1.1.7"); old {
		t.Skip("Client.Publish replaces a publisher that has finished from iqmq v1.1.7")
	}
	c := openStopped(t)
	publish := ordersPublishers[1].open(t, c.Client)
	if err := publish.send(t, "before"); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	c.dialer.refuseChannels(1)
	publisherChannel(t, c.broker).CloseWith(&amqp.Error{Code: amqp.PreconditionFailed, Reason: "test: a channel exception", Server: true})
	waitFor(t, 5*time.Second, func() bool {
		snap := c.Health()
		return snap.Err != nil && contains(snap.Err.Error(), "re-attach attempt failed")
	})
	if err := c.op.ExchangeDelete("orders", false, false); err != nil {
		t.Fatal(err)
	}
	if err := publish.send(t, "finished"); mq.CodeOf(err) != mq.CodeUnavailable {
		t.Fatalf("the publisher whose repair failed reported %v, want Unavailable", err)
	}
	wantDeleted(t, publish.send(t, "into nothing"))
	wantDeleted(t, publish.send(t, "into nothing"))
	asked := c.dialer.opens.Load()
	for range 20 {
		wantDeleted(t, publish.send(t, "into nothing"))
	}
	if n := c.dialer.opens.Load(); n != asked {
		t.Errorf("20 publications opened %d channel(s) before any time had passed, want none", n-asked)
	}
	if _, ok := c.broker.Exchange("orders"); ok {
		t.Fatal("Client.Publish declared the deleted exchange as it opened another publisher")
	}
	provision(t, c.op, "orders")
	c.clock.Advance(time.Second)
	if err := publish.send(t, "after"); err != nil {
		t.Fatalf("publishing once the exchange was back: %v", err)
	}
}

// TestAPublicationInFlightWhenItsExchangeIsDeletedIsNotFoundOnlyIfNoOtherFollows
// leaves two publications unconfirmed when a third finds the exchange deleted.
// The broker reads a channel's publications in order and drops all that follow
// the one it refuses, so it cannot have stored the last. It may have stored the
// two before it.
func TestAPublicationInFlightWhenItsExchangeIsDeletedIsNotFoundOnlyIfNoOtherFollows(t *testing.T) {
	broker, cl := openFakeWith(t,
		rabbitfake.Config{Confirms: rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual}},
		func(c *rq.Config) {
			c.Declare = true
			c.ConfirmKind, c.ConfirmWindow = confirm.Async, 8
		})
	pub := publishOn(t, cl, "orders")
	outcomes := make([]chan error, 3)
	for i := range outcomes {
		outcomes[i] = make(chan error, 1)
	}
	send := func(i int) {
		t.Helper()
		if err := pub.PublishAsync(t.Context(), &mq.Message{Body: []byte(strconv.Itoa(i))},
			func(r mq.PublishResult) { outcomes[i] <- r.Err }); err != nil {
			t.Fatalf("publication %d: %v", i, err)
		}
	}
	send(0)
	send(1)
	if err := operatorOn(t, broker).ExchangeDelete("orders", false, false); err != nil {
		t.Fatal(err)
	}
	send(2)
	for i, outcome := range outcomes {
		select {
		case err := <-outcome:
			if i == 2 {
				wantDeleted(t, err)
				continue
			}
			if code, _ := rq.ReplyCode(err); mq.CodeOf(err) != mq.CodeAmbiguous || code != amqp.NotFound {
				t.Errorf("publication %d, which the broker may have stored, resolved with %v, want an ambiguous "+
					"outcome that carries the broker's 404", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("publication %d never resolved", i)
		}
	}
}

// TestNoPublicationReportedNotFoundWasStoredOnABroker deletes an exchange while
// a publisher sends bursts of asynchronous publications, and compares what it
// was told about each with what is in the queue. A publication that is
// confirmed and not in the queue is no failure: RabbitMQ deletes the bindings
// before the exchange, and confirms what it takes in between.
func TestNoPublicationReportedNotFoundWasStoredOnABroker(t *testing.T) {
	cl, op, cfg := openWithOperator(t, []string{"orders.all"}, []string{"orders"}, func(c *rq.Config) {
		c.ConfirmKind, c.ConfirmWindow = confirm.Async, 64
	})
	exchange := cfg.Prefix + "orders"
	notFound := 0
	for round := range 20 {
		provision(t, op, exchange)
		if _, err := rawChannel(t, cfg).QueuePurge(exchange+".all", false); err != nil {
			t.Fatal(err)
		}
		pub := publishOn(t, cl, "orders")
		deleted := make(chan error, 1)
		// refused are the outcomes that say the broker has not got the message.
		refused, sent := map[string]error{}, 0
		for lost := false; !lost; {
			if sent == 40 {
				go func() { deleted <- op.ExchangeDelete(exchange, false, false) }()
			}
			answers := make(chan mq.PublishResult, 8)
			inFlight := 0
			for range cap(answers) {
				body := strconv.Itoa(sent)
				sent++
				if err := pub.PublishAsync(t.Context(), &mq.Message{Body: []byte(body)}, func(r mq.PublishResult) { answers <- r }); err != nil {
					refused[body], lost = err, true
					continue
				}
				inFlight++
			}
			for range inFlight {
				r := <-answers
				if r.Err == nil {
					continue
				}
				lost = true
				if mq.IsAmbiguous(r.Err) {
					continue
				}
				refused[string(r.Message.Body)] = r.Err
				if mq.CodeOf(r.Err) == mq.CodeNotFound {
					notFound++
				}
			}
		}
		if err := <-deleted; err != nil {
			t.Fatalf("round %d: deleting the exchange: %v", round, err)
		}
		raw := rawChannel(t, cfg)
		for {
			d, ok, err := raw.Get(exchange+".all", true)
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
			if err := refused[string(d.Body)]; err != nil {
				t.Errorf("round %d: publication %s is in the queue and was reported as %v", round, d.Body, err)
			}
		}
		_ = pub.Close()
	}
	if notFound == 0 {
		t.Error("no publication in flight was reported NotFound in 20 rounds, so this proves nothing")
	}
}

// TestAnUnconfirmedPublisherReportsItsDeletedExchange publishes with
// ConfirmNone. The broker answers none of its publications, so each of them
// succeeded while the exchange was missing. Once the 404 has closed the
// channel, the publisher knows.
func TestAnUnconfirmedPublisherReportsItsDeletedExchange(t *testing.T) {
	broker, cl := openFake(t, declaring)
	op := operatorOn(t, broker)
	pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Confirmation: mq.ConfirmNone})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pub.Close() })
	publish := publishingWith(pub)
	if err := op.ExchangeDelete("orders", false, false); err != nil {
		t.Fatal(err)
	}
	if err := publish.send(t, "into nothing"); err != nil {
		t.Fatalf("an unconfirmed publication reported %v, want the socket's word", err)
	}
	waitFor(t, 5*time.Second, func() bool { return cl.Health().State == mq.HealthDegraded })
	for range 20 {
		wantDeleted(t, publish.send(t, "into nothing"))
	}
	provision(t, op, "orders")
	publish.goesOn(t, "after")
	waitFor(t, 5*time.Second, func() bool { return len(broker.Ready("orders.all")) == 1 })
}

// TestAReconnectionAttachesAPublisherWhoseExchangeWasDeleted loses the
// connection under a publisher that waits for its exchange. The reconnection
// declares the client's topology again, its bindings with it, and the publisher
// goes on.
func TestAReconnectionAttachesAPublisherWhoseExchangeWasDeleted(t *testing.T) {
	broker, cl := openFake(t, declaring)
	conn := broker.LastConnection()
	cons := consumeOn(t, cl, "orders", "workers")
	publish := ordersPublishers[0].open(t, cl)
	if err := operatorOn(t, broker).ExchangeDelete("orders", false, false); err != nil {
		t.Fatal(err)
	}
	wantDeleted(t, publish.send(t, "into nothing"))
	loseConnection(t, broker, cl, conn, func() {
		if err := publish.send(t, "during"); !mq.IsRetryable(err) || mq.IsAmbiguous(err) {
			t.Errorf("a publication during the outage = %v, want a retryable refusal: a channel is coming", err)
		}
	})
	if err := publish.send(t, "after"); err != nil {
		t.Fatalf("publishing after the reconnection: %v", err)
	}
	if d := receiveOne(t, cons); string(d.Body) != "after" {
		t.Fatalf("received %q, want %q", d.Body, "after")
	}
}

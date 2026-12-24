package rabbitmq_test

import (
	"errors"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
	"github.com/iqhive/iqmq/dsn"
)

// These tests delete part of a client's topology at the broker, as an operator
// or another client would, with Config.Declare on. The client has a record of
// what it declared, so that nothing is declared twice, and went by it for as
// long as the connection lasted.

// TestEnsureDeclaresWhatWasDeleted asks the admin surface for a topic and a
// subscription the client declared before and somebody has deleted since. Both
// calls went by the client's record and returned nil with nothing there.
func TestEnsureDeclaresWhatWasDeleted(t *testing.T) {
	broker, cl := openFake(t, declaring)
	op := operatorOn(t, broker)
	cons := consumeOn(t, cl, "orders", "workers")
	admin, err := cl.Admin()
	if err != nil {
		t.Fatal(err)
	}
	received := func(body string) {
		t.Helper()
		if err := cl.Publish(t.Context(), "orders", &mq.Message{Body: []byte(body)}); err != nil {
			t.Fatalf("publishing: %v", err)
		}
		d := receiveOne(t, cons)
		if string(d.Body) != body {
			t.Fatalf("received %q, want %q", d.Body, body)
		}
		if err := d.Ack(); err != nil {
			t.Fatal(err)
		}
	}
	received("before")

	if err := op.ExchangeDelete("orders", false, false); err != nil {
		t.Fatal(err)
	}
	if err := admin.EnsureTopic(t.Context(), mq.TopicSpec{Name: "orders"}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	received("after EnsureTopic")

	if err := op.ExchangeDelete("orders", false, false); err != nil {
		t.Fatal(err)
	}
	deleteQueue(t, broker, "orders.workers")
	if err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: "orders", Name: "workers"}); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	cons = consumeOn(t, cl, "orders", "workers")
	received("after EnsureSubscription")
}

// TestASubscriptionsQueueIsDeclaredBeforeItsTopicsExchange looks at the order of
// a client's declarations. A publisher of another client that waits for a deleted
// exchange goes on as soon as it is there, and what it publishes until the queue
// is bound is confirmed and not in the queue.
func TestASubscriptionsQueueIsDeclaredBeforeItsTopicsExchange(t *testing.T) {
	_, cl := openFake(t, declaring)
	consumeOn(t, cl, "orders", "workers")
	want := []string{"q:orders.workers", "x:orders", "b:orders\x00orders\x00orders.workers"}
	if got := rq.TopologyForTest(backendOf(t, cl)); !slices.Equal(got, want) {
		t.Errorf("the client declared %q, want %q", got, want)
	}
}

// TestANewConsumerDeclaresADeletedQueueAgain opens another consumer on a
// subscription whose queue was deleted under the last one, which is how a
// caller goes on from there. Its open declared nothing, because the client's
// record had the queue, and its first Receive reported the queue gone.
func TestANewConsumerDeclaresADeletedQueueAgain(t *testing.T) {
	broker, cl := openFake(t, declaring)
	cons := consumeOn(t, cl, "orders", "workers")
	if err := cl.Publish(t.Context(), "orders", &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatal(err)
	}
	d := receiveOne(t, cons)
	if err := d.Ack(); err != nil {
		t.Fatal(err)
	}
	deleteQueue(t, broker, "orders.workers")
	readsFromANewQueue(t, cl, cons)
}

// readsFromANewQueue closes cons, a consumer whose queue has been deleted, and
// returns another on the subscription, which has received a message.
func readsFromANewQueue(t *testing.T, cl *mq.Client, cons *mq.ConsumerHandle) *mq.ConsumerHandle {
	t.Helper()
	closeOnceItsQueueHasGone(t, cons)
	cons = consumeOn(t, cl, "orders", "workers")
	handlesOne(t, cl, cons, "after", (*mq.Delivery).Ack)
	return cons
}

// closeOnceItsQueueHasGone waits for cons to say that its queue was deleted,
// and closes it.
func closeOnceItsQueueHasGone(t *testing.T, cons *mq.ConsumerHandle) {
	t.Helper()
	ctx, cancel := contextWithTimeout(t, 10*time.Second)
	defer cancel()
	if _, err := cons.Receive(ctx, make([]mq.Delivery, 1)); mq.CodeOf(err) != mq.CodeNotFound {
		t.Fatalf("the consumer of a deleted queue reported %v, want NotFound", err)
	}
	if err := cons.Close(); err != nil {
		t.Fatalf("closing it: %v", err)
	}
}

// handlesOne publishes body to orders, which cons receives and settles.
func handlesOne(t *testing.T, cl *mq.Client, cons *mq.ConsumerHandle, body string, settle func(*mq.Delivery) error) {
	t.Helper()
	if err := cl.Publish(t.Context(), "orders", &mq.Message{Body: []byte(body)}); err != nil {
		t.Fatalf("publishing %q: %v", body, err)
	}
	d := receiveOne(t, cons)
	if string(d.Body) != body {
		t.Fatalf("received %q, want %q", d.Body, body)
	}
	if err := settle(&d); err != nil {
		t.Fatalf("settling %q: %v", body, err)
	}
}

// testBroker is the broker a test runs on: the fake, or RabbitMQ with every name
// under a prefix of the test's own.
type testBroker struct {
	prefix string
	op     operator
	// open opens a client with Config.Declare on, unless shape turns it off. It
	// dials with dialer, which a test may put a gate in front of.
	open   func(shape ...func(*rq.Config)) *mq.Client
	dialer client.Dialer
	cfg    rq.Config
	// unbind is an operator's `queue.unbind`, and exists asks for an exchange.
	unbind func(queue, key, exchange string) error
	exists func(exchange string) bool
	// fake is the broker itself, or nil on RabbitMQ.
	fake *rabbitfake.Broker
}

func onTheFake(t *testing.T) *testBroker {
	t.Helper()
	fake := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = fake.Close() })
	cfg := base()
	cfg.Declare = true
	b := &testBroker{
		op: operatorOn(t, fake), fake: fake, dialer: fake.Dialer(),
		unbind: func(queue, key, exchange string) error {
			if !fake.Unbind(exchange, queue, key) {
				return errors.New("there is no such binding")
			}
			return nil
		},
		exists: func(exchange string) bool {
			_, ok := fake.Exchange(exchange)
			return ok
		},
	}
	b.opensWith(t, cfg)
	return b
}

// opensWith has open start from cfg.
func (b *testBroker) opensWith(t *testing.T, cfg rq.Config) {
	b.cfg = cfg
	b.open = func(shape ...func(*rq.Config)) *mq.Client {
		t.Helper()
		cfg := cfg
		for _, set := range shape {
			set(&cfg)
		}
		cl, err := rq.OpenWithDialer(t.Context(), b.dialer, cfg)
		if err != nil {
			t.Fatalf("opening a client: %v", err)
		}
		t.Cleanup(func() { _ = cl.Close() })
		return cl
	}
}

func onRabbitMQ(t *testing.T) *testBroker {
	t.Helper()
	cfg := brokerConfig(t)
	op := rawChannel(t, cfg)
	t.Cleanup(func() {
		ch := rawChannel(t, cfg)
		for _, q := range []string{"orders.workers", "orders.workers.dlq", "orders.audit", "audit.workers"} {
			_, _ = ch.QueueDelete(cfg.Prefix+q, false, false, false)
		}
		for _, x := range []string{"orders", "orders.workers.dlx", "audit", "dead"} {
			_ = ch.ExchangeDelete(cfg.Prefix+x, false, false)
		}
	})
	b := &testBroker{
		prefix: cfg.Prefix, op: op, dialer: client.Real{},
		unbind: func(queue, key, exchange string) error { return op.QueueUnbind(queue, key, exchange, nil) },
		exists: func(exchange string) bool { return exchangeExists(t, cfg, exchange) },
	}
	b.opensWith(t, cfg)
	return b
}

// reconnects returns what breaks the connection of cl, the last client to have
// opened one, and waits until cl has another. On RabbitMQ it breaks every
// connection there is.
func (b *testBroker) reconnects(t *testing.T, cl *mq.Client) func() {
	t.Helper()
	if b.fake != nil {
		conn := b.fake.LastConnection()
		return func() { loseConnection(t, b.fake, cl, conn, func() {}) }
	}
	container := os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if container == "" {
		t.Skip("set IQMQ_RABBITMQ_CONTAINER to the broker's docker container, to close its connections with rabbitmqctl")
	}
	return func() {
		restores := rq.RestoresForTest(backendOf(t, cl))
		rabbitmqctl(t, container, "close_all_connections", "a test closing every connection")
		waitFor(t, 30*time.Second, func() bool { return rq.RestoresForTest(backendOf(t, cl)) > restores })
		waitFor(t, 5*time.Second, func() bool { return cl.Health().State != mq.HealthConnecting })
		b.op = rawChannel(t, b.cfg)
	}
}

// holds waits until queue, named without the prefix, has n messages to deliver.
func (b *testBroker) holds(t *testing.T, queue string, n int) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		q, err := b.op.QueueDeclarePassive(b.prefix+queue, true, false, false, false, nil)
		if err != nil {
			t.Fatalf("asking for %s: %v", queue, err)
		}
		if q.Messages == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s holds %d messages after 5 s, want %d", queue, q.Messages, n)
		}
	}
}

func deadLettering(c *rq.Config) { c.DeadLetter = true }

// losingQueue and losingExchange delete a queue and an exchange, named without
// the prefix.
func losingQueue(name string) func(*testing.T, *testBroker) {
	return func(t *testing.T, b *testBroker) {
		t.Helper()
		if _, err := b.op.QueueDelete(b.prefix+name, false, false, false); err != nil {
			t.Fatalf("deleting the queue %s: %v", name, err)
		}
	}
}

func losingExchange(name string) func(*testing.T, *testBroker) {
	return func(t *testing.T, b *testBroker) {
		t.Helper()
		if err := b.op.ExchangeDelete(b.prefix+name, false, false); err != nil {
			t.Fatalf("deleting the exchange %s: %v", name, err)
		}
	}
}

// routeLosses are what somebody can delete of a subscription's route.
var routeLosses = []struct {
	name string
	// ends says that the consumer's queue goes with it.
	ends bool
	lose func(*testing.T, *testBroker)
}{
	{"the whole subscription", true, func(t *testing.T, b *testBroker) {
		t.Helper()
		other := clientAdmin(t, b.open(deadLettering))
		if err := other.DeleteSubscription(t.Context(), "orders", "workers"); err != nil {
			t.Fatalf("another client's DeleteSubscription: %v", err)
		}
	}},
	{"its queue", true, losingQueue("orders.workers")},
	{"its dead-letter queue", false, losingQueue("orders.workers.dlq")},
	{"its dead-letter exchange", false, losingExchange("orders.workers.dlx")},
	{"its topic's exchange", false, losingExchange("orders")},
	{"its binding", false, func(t *testing.T, b *testBroker) {
		t.Helper()
		if err := b.unbind(b.prefix+"orders.workers", "orders", b.prefix+"orders"); err != nil {
			t.Fatalf("unbinding the queue: %v", err)
		}
	}},
}

// routeRepairs are the calls that ask for the route. Each has a message
// dead-lettered once it is made.
var routeRepairs = []struct {
	name string
	do   func(*testing.T, *testBroker, *mq.Client)
}{
	{"a new consumer", func(t *testing.T, _ *testBroker, cl *mq.Client) {
		t.Helper()
		handlesOne(t, cl, consumeOn(t, cl, "orders", "workers"), "after", func(d *mq.Delivery) error { return d.Nack(mq.NackDeadLetter()) })
	}},
	{"EnsureSubscription", func(t *testing.T, b *testBroker, cl *mq.Client) {
		t.Helper()
		ensureOrders(t, cl, "workers")
		if err := cl.Publish(t.Context(), "orders", &mq.Message{Body: []byte("after")}); err != nil {
			t.Fatalf("publishing: %v", err)
		}
		b.rejectsOne(t, "orders.workers", "after")
	}},
}

// rejectsOne has the operator consume body from queue, named without the prefix,
// and reject it into the queue's dead-letter route. No client asks for the
// route again.
func (b *testBroker) rejectsOne(t *testing.T, queue, body string) {
	t.Helper()
	ctx, cancel := contextWithTimeout(t, 10*time.Second)
	defer cancel()
	arrived, err := b.op.ConsumeWithContext(ctx, b.prefix+queue, "operator", false, false, false, false, nil)
	if err != nil {
		t.Fatalf("consuming from %s: %v", queue, err)
	}
	select {
	case d := <-arrived:
		if string(d.Body) != body {
			t.Fatalf("%s delivered %q, want %q", queue, d.Body, body)
		}
		if err := b.op.Reject(d.DeliveryTag, false); err != nil {
			t.Fatalf("rejecting it: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s had nothing to deliver after 5 s, want %q", queue, body)
	}
	if err := b.op.Cancel("operator", false); err != nil {
		t.Fatalf("cancelling the operator's consumer: %v", err)
	}
}

// TestASubscriptionsWholeRouteComesBack deletes part of a subscription's route
// with Config.DeadLetter on, and asks for the subscription again.
//
// A queue that came back alone still pointed at the dead-letter route that had
// been deleted with it, and RabbitMQ drops what is dead-lettered into an
// exchange that is not there without a word: the nack returned nil and the
// message was gone.
func TestASubscriptionsWholeRouteComesBack(t *testing.T) { wholeRouteComesBack(t, onTheFake) }

// TestASubscriptionsWholeRouteComesBackOnABroker is
// TestASubscriptionsWholeRouteComesBack on RabbitMQ.
func TestASubscriptionsWholeRouteComesBackOnABroker(t *testing.T) { wholeRouteComesBack(t, onRabbitMQ) }

func wholeRouteComesBack(t *testing.T, on func(*testing.T) *testBroker) {
	t.Helper()
	for _, loss := range routeLosses {
		for _, back := range routeRepairs {
			t.Run(loss.name+"/"+back.name, func(t *testing.T) {
				b := on(t)
				cl := b.open(deadLettering)
				cons := consumeOn(t, cl, "orders", "workers")
				handlesOne(t, cl, cons, "before", (*mq.Delivery).Ack)
				loss.lose(t, b)
				if loss.ends {
					closeOnceItsQueueHasGone(t, cons)
				} else if err := cons.Close(); err != nil {
					t.Fatalf("closing the consumer: %v", err)
				}
				back.do(t, b, cl)
				b.holds(t, "orders.workers.dlq", 1)
			})
		}
	}
}

// TestAConsumerOpensOnTheQueueAnOperatorPutInItsPlace deletes a subscription's
// queue and declares it again with an argument more than the client's. The
// client's next consumers open on it and leave it as it is. They were refused
// with the broker's 406, one after the other, because the client declared the
// queue it had found deleted without asking for it first.
func TestAConsumerOpensOnTheQueueAnOperatorPutInItsPlace(t *testing.T) {
	opensOnAReplacedQueue(t, onTheFake)
}

// TestAConsumerOpensOnTheQueueAnOperatorPutInItsPlaceOnABroker is
// TestAConsumerOpensOnTheQueueAnOperatorPutInItsPlace on RabbitMQ.
func TestAConsumerOpensOnTheQueueAnOperatorPutInItsPlaceOnABroker(t *testing.T) {
	opensOnAReplacedQueue(t, onRabbitMQ)
}

func opensOnAReplacedQueue(t *testing.T, on func(*testing.T) *testBroker) {
	t.Helper()
	for _, order := range []struct {
		name  string
		first bool
	}{
		{"before the consumer has heard of the deletion", true},
		{"once the consumer has heard of the deletion", false},
	} {
		t.Run(order.name, func(t *testing.T) {
			b := on(t)
			cl := b.open()
			cons := consumeOn(t, cl, "orders", "workers")
			handlesOne(t, cl, cons, "before", (*mq.Delivery).Ack)
			losingQueue("orders.workers")(t, b)
			if order.first {
				b.replaceQueue(t)
			}
			closeOnceItsQueueHasGone(t, cons)
			if !order.first {
				b.replaceQueue(t)
			}
			for range 2 {
				cons = consumeOn(t, cl, "orders", "workers")
				handlesOne(t, cl, cons, "after", (*mq.Delivery).Ack)
				if err := cons.Close(); err != nil {
					t.Fatalf("closing the consumer: %v", err)
				}
			}
			b.replaceQueue(t)
		})
	}
}

// replaceQueue declares the queue of orders/workers as no client of these tests
// does, and binds it to its topic. The broker refuses it with 406 if somebody
// has declared the queue in another way since.
func (b *testBroker) replaceQueue(t *testing.T) {
	t.Helper()
	args := amqp.Table{"x-queue-type": "quorum", "x-max-length": int64(1000)}
	if _, err := b.op.QueueDeclare(b.prefix+"orders.workers", true, false, false, false, args); err != nil {
		t.Fatalf("declaring the operator's queue: %v", err)
	}
	if err := b.op.QueueBind(b.prefix+"orders.workers", "orders", b.prefix+"orders", false, nil); err != nil {
		t.Fatalf("binding the operator's queue: %v", err)
	}
}

// TestAConsumerOpensOnTheQueueItCouldNotDeclare is a client whose user has lost
// the permission to declare. The queue is deleted, and the client's consumer
// cannot put it back. Once an operator has, in a way of their own, the client
// asks for it before it declares it again, and opens. A reconnection in between
// has the broker refuse the client's own declaration of it.
func TestAConsumerOpensOnTheQueueItCouldNotDeclare(t *testing.T) {
	t.Run("on the same connection", func(t *testing.T) {
		b := onTheFake(t)
		opensOnTheQueueItCouldNotDeclare(t, b, b.open(), b.allowDeclarations, func() {})
	})
	t.Run("after a reconnection", func(t *testing.T) {
		b := onTheFake(t)
		cl := b.open()
		conn := b.fake.LastConnection()
		opensOnTheQueueItCouldNotDeclare(t, b, cl, b.allowDeclarations, func() {
			loseConnection(t, b.fake, cl, conn, func() {})
		})
	})
}

// allowDeclarations says whether the fake broker lets anybody declare.
func (b *testBroker) allowDeclarations(allowed bool) {
	if allowed {
		b.fake.RefuseDeclarations(nil)
		return
	}
	b.fake.RefuseDeclarations(func(name string) *amqp.Error {
		return &amqp.Error{
			Code: amqp.AccessRefused, Server: true,
			Reason: "ACCESS_REFUSED - access to '" + name + "' in vhost '/' refused for user 'app'",
		}
	})
}

// TestAPublisherUsesTheExchangeItsClientCouldNotDeclare deletes the exchange
// while the client may not put it back, and has an operator declare another
// there, of another type. A publisher opened after that takes it as it is, and
// what it publishes reaches the client's own subscription, whose binding went
// with the exchange that was deleted.
func TestAPublisherUsesTheExchangeItsClientCouldNotDeclare(t *testing.T) {
	b := onTheFake(t)
	cl := b.open()
	cons := consumeOn(t, cl, "orders", "workers")
	handlesOne(t, cl, cons, "before", (*mq.Delivery).Ack)
	b.allowDeclarations(false)
	losingExchange("orders")(t, b)
	err := clientAdmin(t, cl).EnsureTopic(t.Context(), mq.TopicSpec{Name: "orders"})
	if code, _ := rq.ReplyCode(err); code != amqp.AccessRefused {
		t.Fatalf("EnsureTopic by a client that may not declare = %v, want the broker's 403", err)
	}
	b.allowDeclarations(true)
	if err := b.op.ExchangeDeclare("orders", amqp.ExchangeDirect, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	pub := publishOn(t, cl, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("after")}); err != nil {
		t.Fatalf("publishing to the operator's exchange: %v", err)
	}
	if d := receiveOne(t, cons); string(d.Body) != "after" {
		t.Fatalf("received %q, want %q", d.Body, "after")
	}
}

// TestAConsumerOpensOnTheQueueItCouldNotDeclareOnABroker is
// TestAConsumerOpensOnTheQueueItCouldNotDeclare on RabbitMQ. It needs
// IQMQ_RABBITMQ_CONTAINER, to add the user with rabbitmqctl.
func TestAConsumerOpensOnTheQueueItCouldNotDeclareOnABroker(t *testing.T) {
	container := os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	b := onRabbitMQ(t)
	if container == "" {
		t.Skip("set IQMQ_RABBITMQ_CONTAINER to the broker's docker container, to add a user with rabbitmqctl")
	}
	user, own := "iqmq-test-"+strconv.FormatInt(time.Now().UnixNano(), 36), "^"+regexp.QuoteMeta(b.prefix)
	rabbitmqctl(t, container, "add_user", user, "pw")
	t.Cleanup(func() { _ = exec.Command("docker", "exec", container, "rabbitmqctl", "delete_user", user).Run() })
	rabbitmqctl(t, container, "set_permissions", "-p", "/", user, own, own, own)
	cl := b.open(func(c *rq.Config) { c.Username, c.Password = user, dsn.Secret("pw") })
	opensOnTheQueueItCouldNotDeclare(t, b, cl, func(allowed bool) {
		if !allowed {
			rabbitmqctl(t, container, "set_permissions", "-p", "/", user, "^$", own, own)
		}
	}, func() {})
}

// opensOnTheQueueItCouldNotDeclare has allow say whether cl may declare. The
// operator's queue comes after it may again, for a broker that cannot tell the
// two apart, and meanwhile happens before the client opens a consumer on it.
func opensOnTheQueueItCouldNotDeclare(t *testing.T, b *testBroker, cl *mq.Client, allow func(bool), meanwhile func()) {
	t.Helper()
	cons := consumeOn(t, cl, "orders", "workers")
	handlesOne(t, cl, cons, "before", (*mq.Delivery).Ack)
	allow(false)
	losingQueue("orders.workers")(t, b)
	closeOnceItsQueueHasGone(t, cons)
	_, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers"})
	if code, _ := rq.ReplyCode(err); code != amqp.AccessRefused {
		t.Fatalf("a consumer of a deleted queue its client may not declare = %v, want the broker's 403", err)
	}
	allow(true)
	b.replaceQueue(t)
	meanwhile()
	handlesOne(t, cl, consumeOn(t, cl, "orders", "workers"), "after", (*mq.Delivery).Ack)
	b.replaceQueue(t)
}

// TestADeadLetterTopicsExchangeStaysDeleted deletes the exchange of
// Config.DeadLetterTopic, and asks for a subscription that sends its dead
// letters there, before and after a publisher of the client has met the deletion.
// It is another topic's exchange, whose own subscriptions the call knows nothing
// of: put back without them, it would have the publications to that topic
// confirmed and received by nobody.
func TestADeadLetterTopicsExchangeStaysDeleted(t *testing.T) {
	deadLetterTopicStaysDeleted(t, onTheFake)
}

// TestADeadLetterTopicsExchangeStaysDeletedOnABroker is
// TestADeadLetterTopicsExchangeStaysDeleted on RabbitMQ.
func TestADeadLetterTopicsExchangeStaysDeletedOnABroker(t *testing.T) {
	deadLetterTopicStaysDeleted(t, onRabbitMQ)
}

func deadLetterTopicStaysDeleted(t *testing.T, on func(*testing.T) *testBroker) {
	t.Helper()
	for _, met := range []bool{false, true} {
		for _, back := range routeRepairs {
			name := back.name
			if met {
				name += " once a publisher has met it"
			}
			t.Run(name, func(t *testing.T) {
				b := on(t)
				cl := b.open(deadLettering, func(c *rq.Config) { c.DeadLetterTopic = "dead" })
				cons := consumeOn(t, cl, "orders", "workers")
				handlesOne(t, cl, cons, "before", (*mq.Delivery).Ack)
				publish := publishingWith(publishOn(t, cl, "dead"))
				losingExchange("dead")(t, b)
				if met {
					wantDeleted(t, publish.send(t, "into nothing"))
				}
				if err := cons.Close(); err != nil {
					t.Fatalf("closing the consumer: %v", err)
				}
				back.do(t, b, cl)
				if b.exists(b.prefix + "dead") {
					t.Fatal("asking for a subscription of orders declared the deleted exchange of the topic dead again")
				}
				if err := clientAdmin(t, cl).EnsureTopic(t.Context(), mq.TopicSpec{Name: "dead"}); err != nil {
					t.Fatalf("EnsureTopic: %v", err)
				}
				if !b.exists(b.prefix + "dead") {
					t.Fatal("EnsureTopic did not declare the deleted exchange again")
				}
				publish.goesOn(t, "after")
			})
		}
	}
}

// openWithOperator opens a client with Config.Declare on and an operator's
// channel on RabbitMQ, and deletes the queues and exchanges the test names,
// without the prefix, once it is over.
func openWithOperator(t *testing.T, queues, exchanges []string, shape ...func(*rq.Config)) (cl *mq.Client, op operator, cfg rq.Config) {
	t.Helper()
	cfg = brokerConfig(t)
	for _, set := range shape {
		set(&cfg)
	}
	t.Cleanup(func() {
		ch := rawChannel(t, cfg)
		for _, q := range queues {
			_, _ = ch.QueueDelete(cfg.Prefix+q, false, false, false)
		}
		for _, x := range exchanges {
			_ = ch.ExchangeDelete(cfg.Prefix+x, false, false)
		}
	})
	cl = openBroker(t, cfg)
	t.Cleanup(func() { _ = cl.Close() })
	return cl, rawChannel(t, cfg), cfg
}

// TestANewConsumerDeclaresADeletedQueueAgainOnABroker is
// TestANewConsumerDeclaresADeletedQueueAgain on RabbitMQ, three times over.
func TestANewConsumerDeclaresADeletedQueueAgainOnABroker(t *testing.T) {
	cl, op, cfg := openWithOperator(t, []string{"orders.workers"}, []string{"orders"})
	cons := consumeOn(t, cl, "orders", "workers")
	if err := cl.Publish(t.Context(), "orders", &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatal(err)
	}
	d := receiveOne(t, cons)
	if err := d.Ack(); err != nil {
		t.Fatal(err)
	}
	for round := range 3 {
		if _, err := op.QueueDelete(cfg.Prefix+"orders.workers", false, false, false); err != nil {
			t.Fatalf("round %d: deleting the queue: %v", round, err)
		}
		cons = readsFromANewQueue(t, cl, cons)
	}
}

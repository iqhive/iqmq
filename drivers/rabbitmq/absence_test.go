package rabbitmq_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
	"github.com/iqhive/iqmq/testkit"
)

// These tests are about when a publisher whose exchange has been deleted asks
// the broker for it, and what a publication does meanwhile. Most of them stop
// the client's clock.

// stoppedClient is a client over a fake broker whose clock only the test moves,
// and what it asks of the broker.
type stoppedClient struct {
	*mq.Client
	broker *rabbitfake.Broker
	dialer *channelGateDialer
	clock  *testkit.Clock
	op     operator
}

func openStopped(t *testing.T, shape ...func(*rq.Config)) *stoppedClient {
	t.Helper()
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	c := &stoppedClient{
		broker: broker,
		dialer: newChannelGateDialer(t, broker.Dialer()),
		clock:  testkit.NewClock(time.Time{}),
		op:     operatorOn(t, broker),
	}
	cfg := base()
	declaring(&cfg)
	cfg.Clock = c.clock
	for _, set := range shape {
		set(&cfg)
	}
	cl, err := rq.OpenWithDialer(t.Context(), c.dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	c.Client = cl
	closeBounded(t, cl)
	return c
}

// loseExchange deletes the exchange of orders under publish, and returns once
// the publisher has asked the broker for it and been told that it is gone.
func (c *stoppedClient) loseExchange(t *testing.T, publish publishOrders) {
	t.Helper()
	if err := publish.send(t, "before"); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	if err := c.op.ExchangeDelete("orders", false, false); err != nil {
		t.Fatalf("deleting the exchange: %v", err)
	}
	// The second one waits for the question that the first one's 404 raised.
	wantDeleted(t, publish.send(t, "into nothing"))
	wantDeleted(t, publish.send(t, "into nothing"))
}

// TestAPublisherAsksForItsDeletedExchangeWithinABackoff counts what a publisher
// that keeps failing asks of the broker. Each publication to a deleted exchange
// used to cost two channels: the one it closed and the one that replaced it.
func TestAPublisherAsksForItsDeletedExchangeWithinABackoff(t *testing.T) {
	for _, p := range ordersPublishers {
		t.Run(p.name, func(t *testing.T) {
			c := openStopped(t)
			publish := p.open(t, c.Client)
			c.loseExchange(t, publish)
			asked := c.dialer.opens.Load()
			many := func() {
				t.Helper()
				for range 20 {
					wantDeleted(t, publish.send(t, "into nothing"))
				}
			}
			for _, wait := range []time.Duration{100, 200, 400, 800, 1000, 1000} {
				wait *= time.Millisecond
				c.clock.Advance(wait - time.Millisecond)
				many()
				if n := c.dialer.opens.Load(); n != asked {
					t.Fatalf("20 publications opened %d channel(s) less than %v after the broker's last answer, want none", n-asked, wait)
				}
				c.clock.Advance(time.Millisecond)
				many()
				if n := c.dialer.opens.Load(); n != asked+1 {
					t.Fatalf("20 publications opened %d channel(s) %v after the broker's last answer, want one", n-asked, wait)
				}
				asked++
			}
		})
	}
}

// TestPublicationsGoThroughTheMomentADeletedExchangeIsAskedForAgain publishes
// from eight goroutines to a topic whose exchange has been back for a while,
// when nobody had published meanwhile. All of them wait for the one question the
// first one raises, and none fails on the old answer.
func TestPublicationsGoThroughTheMomentADeletedExchangeIsAskedForAgain(t *testing.T) {
	for _, p := range ordersPublishers {
		t.Run(p.name, func(t *testing.T) {
			c := openStopped(t)
			publish := p.open(t, c.Client)
			c.loseExchange(t, publish)
			provision(t, c.op, "orders")
			c.clock.Advance(time.Second)
			var senders sync.WaitGroup
			errs := make([]error, 8)
			for i := range errs {
				senders.Go(func() { errs[i] = publish.send(t, "after") })
			}
			senders.Wait()
			for i, err := range errs {
				if err != nil {
					t.Errorf("publication %d, a second after the broker's last answer = %v", i, err)
				}
			}
			if n := len(c.broker.Ready("orders.all")); n != len(errs) {
				t.Errorf("the queue holds %d messages, want %d", n, len(errs))
			}
		})
	}
}

// TestHealthClearsOnceADeletedExchangeIsBack publishes nothing more once the
// exchange is back. A service that gates its traffic on Health publishes again
// only when Health says so.
func TestHealthClearsOnceADeletedExchangeIsBack(t *testing.T) {
	c := openStopped(t)
	publish := ordersPublishers[0].open(t, c.Client)
	c.loseExchange(t, publish)
	snap := c.Health()
	if code, _ := rq.ReplyCode(snap.Err); snap.State != mq.HealthDegraded || code != amqp.NotFound {
		t.Fatalf("Health = %v (%v) while a publisher's exchange is deleted, want degraded with the broker's 404", snap.State, snap.Err)
	}
	provision(t, c.op, "orders")
	// Alone, the publisher asks once every 30 s.
	asked := c.dialer.opens.Load()
	c.waitAlone(t)
	c.clock.Advance(30*time.Second - time.Millisecond)
	if n := c.dialer.opens.Load(); n != asked {
		t.Fatalf("a publisher nobody uses opened %d channel(s) within 30 s of the broker's last answer, want none", n-asked)
	}
	c.clock.Advance(time.Millisecond)
	waitFor(t, 5*time.Second, func() bool { return c.Health().State == mq.HealthReady })
	if err := publish.send(t, "after"); err != nil {
		t.Fatalf("publishing once Health was ready again: %v", err)
	}
	// The publisher asks no more.
	waitFor(t, 5*time.Second, func() bool { return c.clock.Timers() == 0 })
}

// waitAlone waits until the client's one timer is its publisher's next question.
// No other question may be on its way: its channel open has a timer as well.
func (c *stoppedClient) waitAlone(t *testing.T) {
	t.Helper()
	waitFor(t, 5*time.Second, func() bool { return c.clock.Timers() == 1 })
}

// TestNobodyAsksForATopicItsClientDeletedUntilItIsPublishedTo leaves a
// publisher alone for five minutes on a topic its own client has deleted. Its
// questions have nothing to clear in Health, and the broker logs an error for
// each.
func TestNobodyAsksForATopicItsClientDeletedUntilItIsPublishedTo(t *testing.T) {
	for _, p := range ordersPublishers {
		t.Run(p.name, func(t *testing.T) {
			c := openStopped(t)
			publish := p.open(t, c.Client)
			if err := publish.send(t, "before"); err != nil {
				t.Fatalf("publishing: %v", err)
			}
			deleteOwnOrders(t, c.Client)
			// The second one waits for the question that the first one's 404
			// raised.
			wantDeleted(t, publish.send(t, "into nothing"))
			wantDeleted(t, publish.send(t, "into nothing"))
			asked := c.dialer.opens.Load()
			for range 10 {
				c.waitAlone(t)
				c.clock.Advance(30 * time.Second)
			}
			c.waitAlone(t)
			if n := c.dialer.opens.Load(); n != asked {
				t.Errorf("the publisher opened %d channel(s) in five minutes with nobody publishing, want none", n-asked)
			}
			provision(t, c.op, "orders")
			if err := publish.send(t, "after"); err != nil {
				t.Fatalf("publishing once somebody else had made the topic again: %v", err)
			}
		})
	}
}

// TestAPublicationGoesThroughAsSoonAsItsClientHasTheExchangeBack does what the
// error says, on the client that publishes, and publishes again. No time passes
// on the client's clock, so the publication would be refused on the broker's
// last answer, from before the exchange was declared again.
func TestAPublicationGoesThroughAsSoonAsItsClientHasTheExchangeBack(t *testing.T) {
	for _, p := range ordersPublishers {
		for _, back := range clientWaysBack {
			t.Run(p.name+"/"+back.name, func(t *testing.T) {
				c := openStopped(t)
				publish := p.open(t, c.Client)
				c.loseExchange(t, publish)
				back.do(t, c.Client)
				if err := publish.send(t, "after"); err != nil {
					t.Fatalf("the first publication after %s: %v", back.name, err)
				}
			})
		}
	}
	t.Run("a new publisher with Config.Declare off", func(t *testing.T) {
		c := openStopped(t, func(cfg *rq.Config) { cfg.Declare = false })
		provision(t, c.op, "orders")
		publish := ordersPublishers[0].open(t, c.Client)
		c.loseExchange(t, publish)
		provision(t, c.op, "orders")
		publishOn(t, c.Client, "orders")
		if err := publish.send(t, "after"); err != nil {
			t.Fatalf("the first publication after another publisher found the exchange: %v", err)
		}
	})
}

// TestAnAnswerFromBeforeTheExchangeWasBackIsAskedForAgain declares the exchange
// again after the broker has answered the publisher's question, and before the
// publisher has read the answer. A publication made after that is not refused
// with it.
func TestAnAnswerFromBeforeTheExchangeWasBackIsAskedForAgain(t *testing.T) {
	c := openStopped(t)
	pub := publishOn(t, c.Client, "orders")
	publish := publishingWith(pub)
	if err := publish.send(t, "before"); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	if err := c.op.ExchangeDelete("orders", false, false); err != nil {
		t.Fatal(err)
	}
	// The question ends with the close of the channel it was refused on.
	c.dialer.armClose()
	wantDeleted(t, publish.send(t, "into nothing"))
	c.dialer.waitCloseReached(t)
	ensureOrders(t, c.Client, "workers")
	published := make(chan error, 1)
	go func() { published <- publish(t.Context(), &mq.Message{Body: []byte("after")}) }()
	select {
	case err := <-published:
		t.Fatalf("a publication made while the publisher had yet to read an answer = %v, want it to wait", err)
	case <-time.After(20 * time.Millisecond):
	}
	c.dialer.releaseClose()
	if err := receiveWithinBound(t, published); err != nil {
		t.Fatalf("the publication made once EnsureSubscription had returned: %v", err)
	}
}

// bindings counts the bindings of the exchange orders.
func (c *stoppedClient) bindings() int {
	x, _ := c.broker.Exchange("orders")
	return len(x.Bindings)
}

// TestNothingIsConfirmedUntilADeletedSubscriptionIsBack deletes a topic's
// exchange and the queue of one of its two subscriptions, and has a client bring
// that subscription back. A publisher of the client that waits for the exchange
// is published to ahead of each declaration this takes.
//
// The publisher went on as soon as the exchange was back and bound to the other
// queue. What it published until the deleted queue was bound again was confirmed,
// and missing from that queue.
func TestNothingIsConfirmedUntilADeletedSubscriptionIsBack(t *testing.T) {
	confirmsNothingUntilASubscriptionIsBack(t, onTheFake)
}

// TestNothingIsConfirmedUntilADeletedSubscriptionIsBackOnABroker is
// TestNothingIsConfirmedUntilADeletedSubscriptionIsBack on RabbitMQ.
func TestNothingIsConfirmedUntilADeletedSubscriptionIsBackOnABroker(t *testing.T) {
	confirmsNothingUntilASubscriptionIsBack(t, onRabbitMQ)
}

func confirmsNothingUntilASubscriptionIsBack(t *testing.T, on func(*testing.T) *testBroker) {
	t.Helper()
	const (
		used  = "deleted by somebody else"
		fresh = "deleted by somebody else before the client used it"
		own   = "deleted by the client itself"
	)
	for _, was := range []string{used, fresh, own} {
		for _, back := range clientWaysBack[1:] {
			t.Run(was+"/"+back.name, func(t *testing.T) {
				b := on(t)
				subscriber := b.open()
				gate, clock := newChannelGateDialer(t, b.dialer), testkit.NewClock(time.Time{})
				b.dialer = gate
				cl := b.open(func(c *rq.Config) { c.Clock = clock })
				if was != fresh {
					subscriber = cl
				}
				ensureOrders(t, subscriber, "workers")
				ensureOrders(t, cl, "audit")
				publish := openOnOrders(t, cl)
				if was == own {
					if err := clientAdmin(t, cl).DeleteSubscription(t.Context(), "orders", "workers"); err != nil {
						t.Fatalf("DeleteSubscription: %v", err)
					}
					deleteOwnOrders(t, cl)
				} else {
					losingQueue("orders.workers")(t, b)
					losingExchange("orders")(t, b)
				}
				// The second one waits for the question that the first one's
				// 404 raised.
				wantDeleted(t, publish.send(t, "into nothing"))
				wantDeleted(t, publish.send(t, "into nothing"))

				var publishing atomic.Bool
				tried, confirmed := 0, 0
				halfway := func() {
					if !publishing.CompareAndSwap(false, true) {
						return // the publisher's own declaration
					}
					defer publishing.Store(false)
					tried++
					clock.Advance(time.Second)
					if publish.send(t, "halfway") == nil {
						confirmed++
					}
				}
				gate.declaring.Store(&halfway)
				back.do(t, cl)
				gate.declaring.Store(nil)
				if tried < 3 {
					t.Fatalf("the client made %d declaration(s), want a queue, an exchange and a binding at least", tried)
				}
				t.Logf("%d publication(s) were confirmed before the subscription was back", confirmed)
				b.holds(t, "orders.workers", confirmed)
				if err := publish.send(t, "after"); err != nil {
					t.Fatalf("the first publication once the subscription was back: %v", err)
				}
				b.holds(t, "orders.workers", confirmed+1)
			})
		}
	}
}

// halfBack is a client whose EnsureSubscription has stopped halfway through
// bringing back a deleted exchange for one subscription, workers, which another
// client had declared. The client has another subscription, audit, a publisher
// that waits for the exchange, and one that has heard nothing.
type halfBack struct {
	*stoppedClient
	waiting *mq.PublisherHandle
	idle    *mq.PublisherHandle
	ensured chan error
	goOn    func()
}

// The declarations [stopHalfBack] can stop ahead of. The first one is the queue's.
const (
	exchangeNext int32 = iota + 2
	firstBindingNext
	lastBindingNext
)

// stopHalfBack stops the call ahead of a declaration, and runs before, with the
// exchange deleted, ahead of the call.
func stopHalfBack(t *testing.T, next int32, before func(*halfBack)) *halfBack {
	t.Helper()
	stopped, goOn := make(chan struct{}), make(chan struct{})
	c := &halfBack{stoppedClient: openStopped(t), ensured: make(chan error, 1), goOn: sync.OnceFunc(func() { close(goOn) })}
	t.Cleanup(c.goOn)
	other, err := rq.OpenWithDialer(t.Context(), c.broker.Dialer(), rq.Config{Addrs: base().Addrs, Declare: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Close() })
	ensureOrders(t, other, "workers")
	ensureOrders(t, c.Client, "audit")
	c.waiting = publishOn(t, c.Client, "orders")
	c.idle = publishOn(t, c.Client, "orders")
	c.loseExchange(t, publishingWith(c.waiting))
	if before != nil {
		before(c)
	}
	var declaring atomic.Int32
	stop := func() {
		if declaring.Add(1) == next {
			close(stopped)
			<-goOn
		}
	}
	c.dialer.declaring.Store(&stop)
	admin := clientAdmin(t, c.Client)
	go func() {
		c.ensured <- admin.EnsureSubscription(context.Background(), mq.SubscriptionSpec{Topic: "orders", Name: "workers"})
	}()
	select {
	case <-stopped:
	case err := <-c.ensured:
		t.Fatalf("EnsureSubscription returned %v with %d declaration(s) made", err, declaring.Load())
	}
	bound := max(int(next-firstBindingNext), 0)
	if _, back := c.broker.Exchange("orders"); back != (next > exchangeNext) || c.bindings() != bound {
		t.Fatalf("EnsureSubscription stopped with the exchange back: %v, and %d binding(s)", back, c.bindings())
	}
	return c
}

// finish lets the call go on.
func (c *halfBack) finish(t *testing.T) {
	t.Helper()
	c.goOn()
	if err := receiveWithinBound(t, c.ensured); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
}

// received checks that both subscriptions have body, behind the message from
// before the deletion.
func (c *halfBack) received(t *testing.T, body string) {
	t.Helper()
	for _, queue := range []string{"orders.audit", "orders.workers"} {
		ready := c.broker.Ready(queue)
		bodies := make([]string, len(ready))
		for i := range ready {
			bodies[i] = string(ready[i].Body)
		}
		if want := []string{"before", body}; !slices.Equal(bodies, want) {
			t.Errorf("%s has %q, want %q", queue, bodies, want)
		}
	}
}

// TestNothingIsPublishedBeforeTheClientHasBoundItsSubscriptionsAgain stops
// EnsureSubscription after it has declared a deleted exchange again and before
// it has bound a queue to it. A publication let through there is confirmed, and
// the topic's subscriptions never receive it.
//
// The publisher that waits for the exchange is refused until then, and one that
// attaches meanwhile waits. That one bound the queues the client had bound before
// and went on, and what it published was missing from the subscription that
// EnsureSubscription was called for.
func TestNothingIsPublishedBeforeTheClientHasBoundItsSubscriptionsAgain(t *testing.T) {
	t.Run("the publisher that waits", func(t *testing.T) {
		c := stopHalfBack(t, firstBindingNext, nil)
		c.clock.Advance(time.Second)
		waiting := publishingWith(c.waiting)
		if err := waiting.send(t, "halfway"); mq.CodeOf(err) != mq.CodeNotFound {
			t.Fatalf("a publication before the queues were bound again = %v, want NotFound", err)
		}
		c.finish(t)
		if err := waiting.send(t, "after"); err != nil {
			t.Fatalf("the first publication after EnsureSubscription: %v", err)
		}
		c.received(t, "after")
	})
	// open publishes on a new publisher.
	open := func(t *testing.T, c *halfBack) error {
		pub, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders"})
		if err != nil {
			return err
		}
		defer func() { _ = pub.Close() }()
		return pub.Publish(t.Context(), &mq.Message{Body: []byte("halfway")})
	}
	waits := func(t *testing.T, sent <-chan error) {
		t.Helper()
		select {
		case err := <-sent:
			t.Fatalf("a publication before the queues were bound again = %v, want it to wait", err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	attaches := func(t *testing.T, c *halfBack, published <-chan error) {
		t.Helper()
		waits(t, published)
		c.finish(t)
		if err := receiveWithinBound(t, published); err != nil {
			t.Fatalf("the publication that waited for EnsureSubscription: %v", err)
		}
		c.received(t, "halfway")
	}
	t.Run("a publisher opened then", func(t *testing.T) {
		c, published := stopHalfBack(t, firstBindingNext, nil), make(chan error, 1)
		go func() { published <- open(t, c) }()
		attaches(t, c, published)
	})
	for name, next := range map[string]int32{
		"a publisher opened then, and none that waits":                         firstBindingNext,
		"a publisher opened with one of two queues bound, and none that waits": lastBindingNext,
	} {
		t.Run(name, func(t *testing.T) {
			c := stopHalfBack(t, next, func(c *halfBack) {
				if err := c.waiting.Close(); err != nil {
					t.Fatal(err)
				}
			})
			published := make(chan error, 1)
			go func() { published <- open(t, c) }()
			attaches(t, c, published)
		})
	}
	t.Run("a publisher opened before the exchange is back", func(t *testing.T) {
		c, published := stopHalfBack(t, exchangeNext, nil), make(chan error, 1)
		go func() { published <- open(t, c) }()
		attaches(t, c, published)
	})
	t.Run("a publisher that was asking for the exchange by then", func(t *testing.T) {
		published, goOn := make(chan error, 1), make(chan struct{})
		c := stopHalfBack(t, firstBindingNext, func(c *halfBack) {
			var held atomic.Bool
			asking := make(chan struct{})
			hold := func() {
				if held.CompareAndSwap(false, true) {
					close(asking)
					<-goOn
				}
			}
			c.dialer.asking.Store(&hold)
			go func() { published <- open(t, c) }()
			select {
			case <-asking:
			case err := <-published:
				t.Fatalf("a new publisher's publication = %v, and it had not asked for the deleted exchange", err)
			}
		})
		close(goOn)
		attaches(t, c, published)
	})
	t.Run("a publisher repaired then", func(t *testing.T) {
		c, published := stopHalfBack(t, firstBindingNext, nil), make(chan error, 1)
		publisherChannel(t, c.broker).CloseWith(&amqp.Error{Code: amqp.PreconditionFailed, Reason: "test: a channel exception", Server: true})
		waitFor(t, 5*time.Second, func() bool { return c.Health().State == mq.HealthDegraded && confirmingChannels(c.broker) == 0 })
		go func() { published <- publishRetrying(t.Context(), c.idle, "halfway") }()
		attaches(t, c, published)
	})
	t.Run("the first native request", func(t *testing.T) {
		c, answered := stopHalfBack(t, firstBindingNext, nil), make(chan error, 1)
		request := requestingOrders(t, c.Client)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { answered <- request(ctx, &mq.Message{Body: []byte("halfway")}) }()
		waits(t, answered)
		c.finish(t)
		waitFor(t, 5*time.Second, func() bool { return len(c.broker.Ready("orders.workers")) == 2 })
		c.received(t, "halfway")
		cancel()
		if err := receiveWithinBound(t, answered); !errors.Is(err, context.Canceled) {
			t.Fatalf("a request that nobody answers, once it is cancelled = %v", err)
		}
	})
}

// TestAPublisherOpenedWhileItsTopicComesBackWaitsUnderItsOwnContext cancels the
// open of a publisher that waits for EnsureSubscription to finish.
func TestAPublisherOpenedWhileItsTopicComesBackWaitsUnderItsOwnContext(t *testing.T) {
	c := stopHalfBack(t, firstBindingNext, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	opened := make(chan error, 1)
	go func() {
		_, err := c.Publisher(ctx, mq.PublisherConfig{Topic: "orders"})
		opened <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	if err := receiveWithinBound(t, opened); !errors.Is(err, context.Canceled) {
		t.Fatalf("the open whose context was cancelled = %v, want context.Canceled", err)
	}
	c.finish(t)
}

// TestAReconnectionBindsBeforeAPublisherGoesOn has a publisher ask for its
// deleted exchange while a reconnection is declaring the client's topology
// again, one declaration at a time: the queue of one of its ten subscriptions,
// the exchange, that queue's binding, and then a queue and a binding for each of
// the others. The question is answered somewhere behind the exchange.
func TestAReconnectionBindsBeforeAPublisherGoesOn(t *testing.T) {
	c := openStopped(t)
	const subs = 10
	for i := range subs {
		consumeOn(t, c.Client, "orders", "s"+strconv.Itoa(i))
	}
	publish := ordersPublishers[0].open(t, c.Client)
	conn := publisherChannel(t, c.broker).Connection()
	c.loseExchange(t, publish)
	c.waitAlone(t)

	gate := c.broker.HoldDeclarations()
	t.Cleanup(gate.Release)
	conn.CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "the node restarted", Server: true})
	waitFor(t, 10*time.Second, func() bool { return gate.Parked() == 1 })
	for passed := 1; passed <= 2; passed++ {
		gate.Step()
		waitFor(t, 5*time.Second, func() bool { return gate.Passed() == passed && gate.Parked() == 1 })
	}
	if _, ok := c.broker.Exchange("orders"); !ok {
		t.Fatal("the reconnection has not declared the exchange with its first two declarations")
	}
	c.clock.Advance(30 * time.Second)
	waitFor(t, 5*time.Second, func() bool { return gate.Parked() == 2 })
	for range 2*subs - 2 {
		passed := gate.Passed()
		gate.Step()
		waitFor(t, 5*time.Second, func() bool { return gate.Passed() == passed+1 })
	}
	for start := time.Now(); time.Since(start) < 50*time.Millisecond; time.Sleep(time.Millisecond) {
		if n := confirmingChannels(c.broker); n != 0 && c.bindings() < subs {
			t.Fatalf("the publisher has a channel with %d of the client's %d bindings made", c.bindings(), subs)
		}
	}
	gate.Release()
	waitFor(t, 10*time.Second, func() bool { return c.Health().State == mq.HealthReady })
	if err := publish.send(t, "after"); err != nil {
		t.Fatalf("publishing after the reconnection: %v", err)
	}
	if n := c.bindings(); n != subs {
		t.Errorf("the exchange has %d bindings after the reconnection, want %d", n, subs)
	}
}

// waitForDeletedExchange deletes the exchange of orders under pub, holds the
// publisher's question to the broker at its channel open, and returns the
// outcome of a publication made with ctx that waits for the answer.
func waitForDeletedExchange(ctx context.Context, t *testing.T, c *stoppedClient, pub *mq.PublisherHandle) <-chan error {
	t.Helper()
	publish := publishingWith(pub)
	if err := publish.send(t, "before"); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	if err := c.op.ExchangeDelete("orders", false, false); err != nil {
		t.Fatal(err)
	}
	c.dialer.arm()
	wantDeleted(t, publish.send(t, "into nothing"))
	c.dialer.waitReached(t)
	started, waiting := make(chan struct{}), make(chan error, 1)
	go func() {
		close(started)
		waiting <- publish(ctx, &mq.Message{Body: []byte("waiting")})
	}()
	<-started
	select {
	case err := <-waiting:
		t.Fatalf("a publication made while the publisher asked for its exchange = %v, before the broker had answered", err)
	case <-time.After(20 * time.Millisecond):
	}
	return waiting
}

// TestClosingEndsAPublicationThatWaitsForItsExchange closes a publisher, and a
// client, while the publisher asks the broker for its deleted exchange and a
// publication waits for the answer.
func TestClosingEndsAPublicationThatWaitsForItsExchange(t *testing.T) {
	for _, closing := range []string{"the publisher", "the client"} {
		t.Run(closing, func(t *testing.T) {
			c := openStopped(t)
			pub := publishOn(t, c.Client, "orders")
			waiting := waitForDeletedExchange(t.Context(), t, c, pub)
			closed := make(chan error, 1)
			go func() {
				if closing == "the client" {
					closed <- c.Close()
					return
				}
				closed <- pub.Close()
			}()
			if err := receiveWithinBound(t, closed); err != nil {
				t.Errorf("Close: %v", err)
			}
			if err := receiveWithinBound(t, waiting); mq.CodeOf(err) != mq.CodeClosed {
				t.Errorf("the publication that was waiting = %v, want ErrClosed", err)
			}
		})
	}
}

// TestAPublicationThatComesAsItsClientClosesWaitsForNoAnswer publishes to a
// deleted exchange once the client has begun to close, when nobody asks the
// broker for the exchange any more.
func TestAPublicationThatComesAsItsClientClosesWaitsForNoAnswer(t *testing.T) {
	c := openStopped(t)
	pub := publishOn(t, c.Client, "orders")
	c.loseExchange(t, publishingWith(pub))
	b := backendOf(t, c.Client)
	b.BeginClose()
	rq.AwaitHandleLoopsForTest(b)
	c.clock.Advance(time.Second)
	published := make(chan error, 1)
	go func() { published <- pub.Publish(t.Context(), &mq.Message{Body: []byte("late")}) }()
	if err := receiveWithinBound(t, published); mq.CodeOf(err) != mq.CodeClosed {
		t.Errorf("a publication after the client had begun to close = %v, want ErrClosed", err)
	}
}

// TestAPublicationWaitsForItsExchangeUnderItsOwnContext cancels a publication
// that waits for the broker's answer. The last answer stands.
func TestAPublicationWaitsForItsExchangeUnderItsOwnContext(t *testing.T) {
	c := openStopped(t)
	pub := publishOn(t, c.Client, "orders")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiting := waitForDeletedExchange(ctx, t, c, pub)
	cancel()
	wantDeleted(t, receiveWithinBound(t, waiting))
	c.dialer.release()
	provision(t, c.op, "orders")
	c.clock.Advance(time.Second)
	if err := publishingWith(pub).send(t, "after"); err != nil {
		t.Fatalf("publishing once the exchange was back: %v", err)
	}
}

// TestAnAlarmEndsTheWaitForADeletedExchange blocks the connection while the
// publisher asks for its exchange. The broker answers nothing until the alarm
// clears, so the last answer stands until then, and nothing more is asked.
func TestAnAlarmEndsTheWaitForADeletedExchange(t *testing.T) {
	c := openStopped(t)
	pub := publishOn(t, c.Client, "orders")
	conn := publisherChannel(t, c.broker).Connection()
	waiting := waitForDeletedExchange(t.Context(), t, c, pub)
	blockConnection(t, conn, backendOf(t, c.Client), "low on memory")
	wantDeleted(t, receiveWithinBound(t, waiting))
	published := make(chan error, 1)
	go func() { published <- pub.Publish(t.Context(), &mq.Message{Body: []byte("during")}) }()
	wantDeleted(t, receiveWithinBound(t, published))

	// The question ends with the close of the channel it was asked on.
	closes := c.dialer.closes.Load()
	c.dialer.release()
	waitFor(t, 5*time.Second, func() bool { return c.dialer.closes.Load() > closes })
	c.waitAlone(t)
	asked := c.dialer.opens.Load()
	provision(t, c.op, "orders")
	c.clock.Advance(30 * time.Second)
	c.waitAlone(t)
	wantDeleted(t, publishingWith(pub).send(t, "during"))
	if n := c.dialer.opens.Load(); n != asked {
		t.Errorf("the publisher opened %d channel(s) during the alarm, want none", n-asked)
	}
	conn.Unblock()
	waitFor(t, 5*time.Second, func() bool { return !backendOf(t, c.Client).Blocked() })
	if err := publishingWith(pub).send(t, "after"); err != nil {
		t.Fatalf("publishing once the alarm had cleared: %v", err)
	}
}

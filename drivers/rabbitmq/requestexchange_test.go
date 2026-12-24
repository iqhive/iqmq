package rabbitmq_test

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
)

// These tests delete the exchange of a topic somebody makes requests to. Every
// request goes out on the client's one reply channel, which the broker closes
// over a missing exchange, and a requester has no binding of its own to bring
// back with one.

// requestingOrders makes each message a request to orders.
func requestingOrders(t *testing.T, cl *mq.Client) publishOrders {
	t.Helper()
	b := backendOf(t, cl)
	return func(ctx context.Context, m *mq.Message) error {
		_, err := b.RequestNative(ctx, "orders", m)
		return err
	}
}

// TestARequestReportsItsDeletedExchangeUntilItIsBack deletes the exchange of a
// topic that one client answers, another makes requests to and a third publishes
// to.
//
// The second request after the deletion declared the exchange again. It was
// bound to nothing, so every request timed out, and the third client's
// publications were confirmed and received by nobody.
func TestARequestReportsItsDeletedExchangeUntilItIsBack(t *testing.T) {
	requestsReportADeletedExchange(t, onTheFake)
}

// TestARequestReportsItsDeletedExchangeUntilItIsBackOnABroker is
// TestARequestReportsItsDeletedExchangeUntilItIsBack on RabbitMQ.
func TestARequestReportsItsDeletedExchangeUntilItIsBackOnABroker(t *testing.T) {
	requestsReportADeletedExchange(t, onRabbitMQ)
}

func requestsReportADeletedExchange(t *testing.T, on func(*testing.T) *testBroker) {
	t.Helper()
	for _, declare := range []bool{true, false} {
		t.Run("Config.Declare "+strconv.FormatBool(declare), func(t *testing.T) {
			b := on(t)
			answering := b.open()
			respondOn(t, answering, "orders", "workers", answerRequests)
			request := requestingOrders(t, b.open(func(c *rq.Config) { c.Declare = declare }))
			if err := request.send(t, "before"); err != nil {
				t.Fatalf("the first request: %v", err)
			}
			publish := openOnOrders(t, b.open())
			for range 2 {
				losingExchange("orders")(t, b)
				if err := request.send(t, "into nothing"); err == nil {
					t.Fatal("a request to a deleted exchange was answered")
				}
				for start := time.Now(); time.Since(start) < 250*time.Millisecond; time.Sleep(5 * time.Millisecond) {
					wantDeleted(t, request.send(t, "into nothing"))
				}
				if b.exists(b.prefix + "orders") {
					t.Fatal("a request declared the deleted exchange again, with none of its bindings")
				}
				wantDeleted(t, publish.send(t, "into nothing"))
				ensureOrders(t, answering, "workers")
				request.goesOn(t, "after")
				publish.goesOn(t, "after")
			}
		})
	}
}

// TestRequestsToADeletedExchangeLeaveOtherRequestsAlone has a request to another
// topic in flight while requests to a deleted exchange go on. Each of those used
// to close the channel the other's reply would have come back on.
func TestRequestsToADeletedExchangeLeaveOtherRequestsAlone(t *testing.T) {
	otherRequestsAreLeftAlone(t, onTheFake)
}

// TestRequestsToADeletedExchangeLeaveOtherRequestsAloneOnABroker is
// TestRequestsToADeletedExchangeLeaveOtherRequestsAlone on RabbitMQ.
func TestRequestsToADeletedExchangeLeaveOtherRequestsAloneOnABroker(t *testing.T) {
	otherRequestsAreLeftAlone(t, onRabbitMQ)
}

func otherRequestsAreLeftAlone(t *testing.T, on func(*testing.T) *testBroker) {
	t.Helper()
	b := on(t)
	answering, asking := b.open(), b.open()
	arrived, answer := make(chan struct{}, 1), make(chan struct{})
	release := sync.OnceFunc(func() { close(answer) })
	defer release()
	respondOn(t, answering, "orders", "workers", answerRequests)
	respondOn(t, answering, "audit", "workers", func(d mq.Delivery) *mq.Message {
		if string(d.Body) == "slow" {
			arrived <- struct{}{}
			<-answer
		}
		return answerRequests(d)
	})
	audit := func(body string) error {
		ctx, cancel := contextWithTimeout(t, 20*time.Second)
		defer cancel()
		_, err := backendOf(t, asking).RequestNative(ctx, "audit", &mq.Message{Body: []byte(body)})
		return err
	}
	request := requestingOrders(t, asking)
	if err := request.send(t, "before"); err != nil {
		t.Fatalf("the first request to orders: %v", err)
	}
	losingExchange("orders")(t, b)
	if err := request.send(t, "into nothing"); err == nil {
		t.Fatal("a request to a deleted exchange was answered")
	}
	slow := make(chan error, 1)
	go func() { slow <- audit("slow") }()
	<-arrived
	for start := time.Now(); time.Since(start) < 250*time.Millisecond; time.Sleep(5 * time.Millisecond) {
		wantDeleted(t, request.send(t, "into nothing"))
	}
	release()
	if err := <-slow; err != nil {
		t.Fatalf("a request to another topic, in flight while requests met the deleted exchange: %v", err)
	}
}

// TestABindingRemovedOnPurposeStaysAwayAfterARequestMetADeletedExchange has an
// operator pause a subscription of one topic by removing its binding, and
// somebody delete the exchange of another. The broker's answer to a request
// there does not say which of the exchanges it was, and the client took none of
// them as made any more, so the next request to the healthy topic, or publisher
// of it, bound the paused queue again.
func TestABindingRemovedOnPurposeStaysAwayAfterARequestMetADeletedExchange(t *testing.T) {
	broker, cl := openFake(t, declaring)
	op := operatorOn(t, broker)
	b := backendOf(t, cl)
	respondOn(t, cl, "orders", "answering", answerRequests)
	respondOn(t, cl, "audit", "workers", answerRequests)
	ensureOrders(t, cl, "workers")
	audit := func() error {
		ctx, cancel := contextWithTimeout(t, 10*time.Second)
		defer cancel()
		_, err := b.RequestNative(ctx, "audit", &mq.Message{Body: []byte("ping")})
		return err
	}
	if err := audit(); err != nil {
		t.Fatalf("a request to audit: %v", err)
	}
	if err := requestOrders(t, cl); err != nil {
		t.Fatalf("a request to orders: %v", err)
	}
	if !broker.Unbind("orders", "orders.workers", "orders") {
		t.Fatal("there was no binding to remove")
	}
	if err := op.ExchangeDelete("audit", false, false); err != nil {
		t.Fatal(err)
	}
	if err := audit(); err == nil {
		t.Fatal("a request to a deleted exchange was answered")
	}
	if err := requestOrders(t, cl); err != nil {
		t.Fatalf("a request to the healthy topic: %v", err)
	}
	publishOn(t, cl, "orders")
	info, _ := broker.Exchange("orders")
	for _, bound := range info.Bindings {
		if bound.Queue == "orders.workers" {
			t.Fatal("a queue of the healthy topic is bound again whose binding had been removed on purpose")
		}
	}
}

// loseRequestedExchange deletes the exchange of orders under request, and
// returns once a request has asked the broker for it and been told that it is
// gone.
func (c *stoppedClient) loseRequestedExchange(t *testing.T, request publishOrders) {
	t.Helper()
	if err := request.send(t, "before"); err != nil {
		t.Fatalf("the first request: %v", err)
	}
	if err := c.op.ExchangeDelete("orders", false, false); err != nil {
		t.Fatalf("deleting the exchange: %v", err)
	}
	if err := request.send(t, "into nothing"); err == nil {
		t.Fatal("a request to a deleted exchange was answered")
	}
	wantDeleted(t, request.send(t, "into nothing"))
}

// TestRequestsAskForTheirDeletedExchangeWithinABackoff counts what requests to a
// deleted exchange ask of the broker: one question, on a channel of its own, for
// each of the waits a publisher keeps to.
func TestRequestsAskForTheirDeletedExchangeWithinABackoff(t *testing.T) {
	c := openStopped(t)
	respondOn(t, c.Client, "orders", "workers", answerRequests)
	request := requestingOrders(t, c.Client)
	c.loseRequestedExchange(t, request)
	asked := c.dialer.opens.Load()
	many := func() {
		t.Helper()
		for range 20 {
			wantDeleted(t, request.send(t, "into nothing"))
		}
	}
	for _, wait := range []time.Duration{100, 200, 400, 800, 1000, 1000} {
		wait *= time.Millisecond
		c.clock.Advance(wait - time.Millisecond)
		many()
		if n := c.dialer.opens.Load(); n != asked {
			t.Fatalf("20 requests opened %d channel(s) less than %v after the broker's last answer, want none", n-asked, wait)
		}
		c.clock.Advance(time.Millisecond)
		many()
		if n := c.dialer.opens.Load(); n != asked+1 {
			t.Fatalf("20 requests opened %d channel(s) %v after the broker's last answer, want one", n-asked, wait)
		}
		asked++
	}
}

// TestOneRequestAtATimeAsksForItsDeletedExchange has requests come while the one
// that asks the broker waits for its answer.
func TestOneRequestAtATimeAsksForItsDeletedExchange(t *testing.T) {
	c := openStopped(t)
	respondOn(t, c.Client, "orders", "workers", answerRequests)
	request := requestingOrders(t, c.Client)
	c.loseRequestedExchange(t, request)
	c.clock.Advance(100 * time.Millisecond)
	asked := c.dialer.opens.Load()
	c.dialer.arm()
	asking := make(chan error, 1)
	go func() { asking <- request(t.Context(), &mq.Message{Body: []byte("into nothing")}) }()
	c.dialer.waitReached(t)
	for range 20 {
		wantDeleted(t, request.send(t, "into nothing"))
	}
	c.dialer.release()
	wantDeleted(t, receiveWithinBound(t, asking))
	if n := c.dialer.opens.Load(); n != asked+1 {
		t.Errorf("21 requests opened %d channels, want one", n-asked)
	}
}

// TestNoRequestAsksForItsExchangeDuringAnAlarm makes requests to a deleted
// exchange, and to one that the same 404 has left in doubt, while the broker
// does not read the connection. A question would open a channel, which waits for
// the alarm to clear, and a request each second would use the connection's
// channels up. The first are refused on the last answer, and the others wait as
// a publication does.
func TestNoRequestAsksForItsExchangeDuringAnAlarm(t *testing.T) {
	c := openStopped(t)
	b, conn := backendOf(t, c.Client), c.broker.LastConnection()
	respondOn(t, c.Client, "orders", "workers", answerRequests)
	respondOn(t, c.Client, "audit", "workers", answerRequests)
	audit := func(ctx context.Context) error {
		_, err := b.RequestNative(ctx, "audit", &mq.Message{Body: []byte("ping")})
		return err
	}
	if err := audit(t.Context()); err != nil {
		t.Fatalf("a request to audit: %v", err)
	}
	request := requestingOrders(t, c.Client)
	c.loseRequestedExchange(t, request)

	raiseAlarm(t, conn, b, publishOn(t, c.Client, "audit"))
	asked := c.dialer.opens.Load()
	c.clock.Advance(30 * time.Second)
	waiting := make(chan error, 5)
	for range cap(waiting) {
		wantDeleted(t, request.send(t, "during the alarm"))
		go func() { waiting <- audit(t.Context()) }()
	}
	select {
	case err := <-waiting:
		t.Fatalf("a request to the exchange in doubt returned %v during the alarm", err)
	case <-time.After(50 * time.Millisecond):
	}
	// The first wait of an alarm opens one, to hear of its end.
	if n := c.dialer.opens.Load() - asked; n > 1 {
		t.Errorf("the requests opened %d channels during the alarm", n-1)
	}
	conn.ClearAlarm()
	for range cap(waiting) {
		if err := receiveWithinBound(t, waiting); err != nil {
			t.Errorf("a request that waited for the alarm to clear: %v", err)
		}
	}
}

// TestARequestGoesThroughOnceItsClientHasReconnected loses the connection of a
// client whose requests are refused. The reconnection declares the exchange
// again, and no time passes on the client's clock.
func TestARequestGoesThroughOnceItsClientHasReconnected(t *testing.T) {
	c := openStopped(t)
	b, conn := backendOf(t, c.Client), c.broker.LastConnection()
	respondOn(t, c.Client, "orders", "workers", answerRequests)
	request := requestingOrders(t, c.Client)
	c.loseRequestedExchange(t, request)
	restores := rq.RestoresForTest(b)
	conn.CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "the node restarted", Server: true})
	waitFor(t, 10*time.Second, func() bool {
		return rq.RestoresForTest(b) > restores && c.Health().State == mq.HealthReady
	})
	if err := request.send(t, "after"); err != nil {
		t.Fatalf("the first request after the reconnection: %v", err)
	}
}

// TestARequestGoesThroughAsSoonAsItsClientHasTheExchangeBack has the client that
// makes the requests declare the exchange again. No time passes on its clock, so
// the request would be refused on the broker's last answer.
func TestARequestGoesThroughAsSoonAsItsClientHasTheExchangeBack(t *testing.T) {
	for _, back := range clientWaysBack {
		t.Run(back.name, func(t *testing.T) {
			c := openStopped(t)
			respondOn(t, c.Client, "orders", "workers", answerRequests)
			request := requestingOrders(t, c.Client)
			c.loseRequestedExchange(t, request)
			back.do(t, c.Client)
			if err := request.send(t, "after"); err != nil {
				t.Fatalf("the first request after %s: %v", back.name, err)
			}
		})
	}
}

// TestARequestIsNotRefusedOnAnAnswerFromBeforeTheExchangeWasBack declares the
// exchange again after the broker has answered a request's question, and before
// the request has read the answer.
func TestARequestIsNotRefusedOnAnAnswerFromBeforeTheExchangeWasBack(t *testing.T) {
	c := openStopped(t)
	respondOn(t, c.Client, "orders", "workers", answerRequests)
	request := requestingOrders(t, c.Client)
	c.loseRequestedExchange(t, request)
	c.clock.Advance(100 * time.Millisecond)
	// The question ends with the close of the channel it was refused on.
	c.dialer.armClose()
	answered := make(chan error, 1)
	go func() { answered <- request(t.Context(), &mq.Message{Body: []byte("after")}) }()
	c.dialer.waitCloseReached(t)
	ensureOrders(t, c.Client, "workers")
	c.dialer.releaseClose()
	if err := receiveWithinBound(t, answered); err != nil {
		t.Fatalf("a request that asked before EnsureSubscription, and read the answer after it: %v", err)
	}
}

// TestARequestCutShortLeavesItsQuestionToTheNext ends the context of the request
// that asks for the exchange, once another client has put that back. The next
// request asks for itself, rather than be refused on the answer before.
func TestARequestCutShortLeavesItsQuestionToTheNext(t *testing.T) {
	c := openStopped(t)
	ops, err := rq.OpenWithDialer(t.Context(), c.broker.Dialer(), withCfg(declaring))
	if err != nil {
		t.Fatalf("opening the client that answers: %v", err)
	}
	t.Cleanup(func() { _ = ops.Close() })
	respondOn(t, ops, "orders", "workers", answerRequests)
	request := requestingOrders(t, c.Client)
	c.loseRequestedExchange(t, request)
	ensureOrders(t, ops, "workers")
	c.clock.Advance(100 * time.Millisecond)

	c.dialer.arm()
	ctx, cancel := context.WithCancel(t.Context())
	cut := make(chan error, 1)
	go func() { cut <- request(ctx, &mq.Message{Body: []byte("cut short")}) }()
	c.dialer.waitReached(t)
	cancel()
	if err := receiveWithinBound(t, cut); err == nil {
		t.Fatal("a request whose context had ended was answered")
	}
	c.dialer.release()
	if err := request.send(t, "after"); err != nil {
		t.Fatalf("the request after the one that was cut short: %v", err)
	}
}

// TestARequestDoesNotDeclareATopicItsClientDeleted has the client that makes the
// requests delete the topic itself.
func TestARequestDoesNotDeclareATopicItsClientDeleted(t *testing.T) {
	broker, cl := openFake(t, declaring)
	respondOn(t, cl, "orders", "workers", answerRequests)
	if err := requestOrders(t, cl); err != nil {
		t.Fatalf("the first request: %v", err)
	}
	deleteOwnOrders(t, cl)
	if err := requestOrders(t, cl); err == nil {
		t.Fatal("a request to a deleted exchange was answered")
	}
	wantDeleted(t, requestOrders(t, cl))
	if _, ok := broker.Exchange("orders"); ok {
		t.Fatal("a request declared the exchange again that its own client had deleted")
	}
}

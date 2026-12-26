package iqmq_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mq "github.com/iqhive/iqmq"
)

// This file is the shutdown order for a client, which is the order the
// whole project keeps getting wrong: "stop accepting publications → stop
// fetching → flush admitted async publications → wait for in-flight handlers
// within DrainTimeout → settle/requeue/let leases expire per policy → commit
// safe offset boundaries → close native clients".
//
// The fake broker's event log is what makes an ORDER checkable at all: a test
// that only asserted the end state would pass for a client that closed the
// backend first and cleaned up afterwards.

// indexOfEvent is the first position of name in the log, or -1.
func indexOfEvent(log []string, name string) int { return slices.Index(log, name) }

// lastIndexOfEvent is the last position of name in the log, or -1.
func lastIndexOfEvent(log []string, name string) int {
	last := -1
	for i, e := range log {
		if e == name {
			last = i
		}
	}
	return last
}

// TestClientShutdownClosesInOrder is end to end: a handler holds a
// delivery while the client is shut down, and every step happens in the order
// the specification names — the settlement leaves the driver, the consumer's
// source closes, the publisher's sink closes, and the backend closes last.
func TestClientShutdownClosesInOrder(t *testing.T) {
	b := newFakeBroker(fakeConfig{}, "orders")
	cl := mq.NewClient(b)
	p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"})
	if err != nil {
		t.Fatalf("opening the publisher: %v", err)
	}
	c, err := cl.Consumer(context.Background(), mq.ConsumerConfig{Topic: "orders", Subscription: "billing"})
	if err != nil {
		t.Fatalf("opening the consumer: %v", err)
	}
	if err := p.Publish(context.Background(), &mq.Message{ID: "1", Body: []byte("b")}); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			close(entered)
			<-release
			return nil
		}))
	}()
	select {
	case <-entered:
	case <-time.After(runWait):
		t.Fatal("the handler never ran")
	}

	shutdown := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), runWait)
		defer cancel()
		shutdown <- cl.Shutdown(ctx)
	}()
	// The shutdown must be waiting for the handler: the specification drains in-flight
	// handlers rather than interrupting them.
	select {
	case err := <-shutdown:
		t.Fatalf("Shutdown returned %v while a handler still held a delivery", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-shutdown:
		if err != nil {
			t.Fatalf("Shutdown = %v, want nil", err)
		}
	case <-time.After(runWait):
		t.Fatal("Shutdown never returned")
	}
	if err := <-done; !errors.Is(err, mq.ErrClosed) {
		t.Fatalf("Run = %v, want ErrClosed", err)
	}

	log := b.eventLog()
	settle := lastIndexOfEvent(log, "settle-leave")
	sink := indexOfEvent(log, "sink-close")
	source := indexOfEvent(log, "source-close")
	backend := indexOfEvent(log, "backend-close")
	switch {
	case settle < 0 || sink < 0 || source < 0 || backend < 0:
		t.Fatalf("the event log is %v, want a settlement, a sink close, a source close and a backend close", log)
	case settle > source:
		t.Fatalf("the source closed before the settlement left the driver: %v", log)
	case sink < source:
		t.Fatalf("the publisher closed before the consumer drained: a draining handler may still publish: %v", log)
	case backend < source || backend < sink:
		t.Fatalf("the backend closed before its handles: the specification closes native clients last: %v", log)
	}
	if got := c.Stats().InFlight; got != 0 {
		t.Fatalf("InFlight = %d after the shutdown, want 0", got)
	}
	if counts := b.counts("orders", "billing"); counts.acked != 1 || !counts.conserved() {
		t.Fatalf("counts = %+v, want the held delivery acked and conserved", counts)
	}
}

// TestClientCloseClosesTheBackendLast is the prompt half of the same rule:
// Close waits for nothing, but it still closes the backend after the handles
// that are using it.
func TestClientCloseClosesTheBackendLast(t *testing.T) {
	b := newFakeBroker(fakeConfig{}, "orders")
	cl := mq.NewClient(b)
	if _, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"}); err != nil {
		t.Fatalf("opening the publisher: %v", err)
	}
	if _, err := cl.Consumer(context.Background(), mq.ConsumerConfig{Topic: "orders", Subscription: "billing"}); err != nil {
		t.Fatalf("opening the consumer: %v", err)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	log := b.eventLog()
	sink := indexOfEvent(log, "sink-close")
	source := indexOfEvent(log, "source-close")
	backend := indexOfEvent(log, "backend-close")
	if sink < 0 || source < 0 || backend < 0 {
		t.Fatalf("the event log is %v, want every handle and the backend closed", log)
	}
	if backend < sink || backend < source {
		t.Fatalf("the backend closed before its handles: %v", log)
	}
	// Idempotent, and a second close does not close the backend twice.
	if err := cl.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
	if n := len(b.eventLog()) - len(log); n != 0 {
		t.Fatalf("a second Close produced %d more driver events, want 0", n)
	}
}

// TestRunnerClosesTheDeadLetterPublisherAfterTheHandlersDrained is the
// runner's own half of the order: a handler still draining may need to
// dead-letter its delivery, so the dead-letter publisher outlives the drain.
func TestRunnerClosesTheDeadLetterPublisherAfterTheHandlersDrained(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders", "dead")
	c := consume(t, cl, mq.ConsumerConfig{})
	// A subscription on the dead-letter topic, because the fake broker
	// counts a publication against the subscriptions that will receive it.
	consumeOn(t, cl, "dead", "audit")
	publishN(t, cl, 1)
	ctx, cancel := context.WithCancel(context.Background())
	entered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			close(entered)
			// The runner's context is cancelled while this handler runs, so
			// the dead-letter publication below happens during the drain.
			<-ctx.Done()
			return mq.DeadLetter(errors.New("during the drain"))
		}), mq.WithDeadLetter("dead"))
	}()
	select {
	case <-entered:
	case <-time.After(runWait):
		t.Fatal("the handler never ran")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(runWait):
		t.Fatal("Run never returned")
	}
	if got := b.counts("dead", "audit").published; got != 1 {
		t.Fatalf("the dead-letter topic holds %d messages, want 1: the publisher closed before the handler drained", got)
	}
	if counts := b.counts("orders", "billing"); counts.acked != 1 {
		t.Fatalf("counts = %+v, want the dead-lettered original acked", counts)
	}
}

// TestClientShutdownKeepsTheDeadLetterPublisherOpenForTheDrain is the client's
// half of the same rule: the runner's dead-letter publisher is one of the
// client's children, and Client.Shutdown used to close it before the
// consumers drained, so a handler dead-lettering during the drain was refused
// with ErrClosed and its delivery requeued.
func TestClientShutdownKeepsTheDeadLetterPublisherOpenForTheDrain(t *testing.T) {
	b := newFakeBroker(fakeConfig{}, "orders", "dead")
	cl := mq.NewClient(b)
	c := consume(t, cl, mq.ConsumerConfig{})
	// The dead-letter topic's subscription is another process's. The
	// client's own consumers all close as its drain begins, and the fake
	// broker stops counting publications against a subscription whose
	// source has closed.
	audit := mq.NewClient(b)
	defer func() { _ = audit.Close() }()
	consumeOn(t, audit, "dead", "audit")
	publishN(t, cl, 1)
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			close(entered)
			<-release
			return mq.DeadLetter(errors.New("during the drain"))
		}), mq.WithDeadLetter("dead"))
	}()
	select {
	case <-entered:
	case <-time.After(runWait):
		t.Fatal("the handler never ran")
	}
	shutdown := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), runWait)
		defer cancel()
		shutdown <- cl.Shutdown(ctx)
	}()
	// Give the shutdown time to reach the drain, where the bug closed the
	// dead-letter publisher, before the handler dead-letters.
	time.Sleep(100 * time.Millisecond)
	close(release)
	select {
	case err := <-shutdown:
		if err != nil {
			t.Fatalf("Shutdown = %v, want nil", err)
		}
	case <-time.After(runWait):
		t.Fatal("Shutdown never returned")
	}
	if err := <-done; !errors.Is(err, mq.ErrClosed) {
		t.Fatalf("Run = %v, want ErrClosed", err)
	}
	if got := b.counts("dead", "audit").published; got != 1 {
		t.Fatalf("the dead-letter topic holds %d messages, want 1: the client closed the dead-letter publisher before the handler drained", got)
	}
	if counts := b.counts("orders", "billing"); counts.acked != 1 {
		t.Fatalf("counts = %+v, want the dead-lettered original acked", counts)
	}
}

// TestClientShutdownIsIdempotentUnderConcurrency is the specification's "idempotent,
// concurrency-safe": four goroutines closing at once observe one outcome and
// the driver is closed once.
func TestClientShutdownIsIdempotentUnderConcurrency(t *testing.T) {
	b := newFakeBroker(fakeConfig{}, "orders")
	cl := mq.NewClient(b)
	if _, err := cl.Consumer(context.Background(), mq.ConsumerConfig{Topic: "orders", Subscription: "billing"}); err != nil {
		t.Fatalf("opening the consumer: %v", err)
	}
	errs := make(chan error, 4)
	for i := range 4 {
		go func() {
			if i%2 == 0 {
				ctx, cancel := context.WithTimeout(context.Background(), runWait)
				defer cancel()
				errs <- cl.Shutdown(ctx)
				return
			}
			errs <- cl.Close()
		}()
	}
	for range 4 {
		if err := <-errs; err != nil {
			t.Fatalf("a concurrent close reported %v, want nil", err)
		}
	}
	log := b.eventLog()
	n := 0
	for _, e := range log {
		if e == "backend-close" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("the backend was closed %d times, want 1: %v", n, log)
	}
}

// hangSink is a driver whose broker never answers: a publication parks until
// its context ends or the sink is closed, which is what a native client does
// when the connection under it is torn down.
type hangSink struct {
	entered chan struct{}
	closed  chan struct{}
	once    sync.Once
}

func (s *hangSink) Publish(ctx context.Context, _ *mq.Message, _ *mq.PublishOptions) error {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.closed:
		return mq.ErrClosed
	}
}

func (s *hangSink) Close() error {
	s.once.Do(func() { close(s.closed) })
	return nil
}

// TestCloseReturnsWhileAPublishIsParkedInTheDriver is "Close never waits
// indefinitely" for a publisher: a synchronous Publish whose broker never
// answers holds its admission ticket, and a prompt Close must still return
// rather than wait for that ticket before the sink close that would release
// it.
func TestCloseReturnsWhileAPublishIsParkedInTheDriver(t *testing.T) {
	for _, closer := range []string{"publisher", "client"} {
		t.Run(closer, func(t *testing.T) {
			sink := &hangSink{entered: make(chan struct{}, 1), closed: make(chan struct{})}
			b := newAdvBroker(func(*advBroker, mq.SinkConfig) mq.Sink { return sink })
			cl := mq.NewClient(b)
			p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"})
			if err != nil {
				t.Fatalf("opening the publisher: %v", err)
			}
			published := make(chan error, 1)
			go func() {
				published <- p.Publish(context.Background(), &mq.Message{Body: []byte("x")})
			}()
			select {
			case <-sink.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the publication never reached the driver")
			}
			closed := make(chan error, 1)
			go func() {
				if closer == "client" {
					closed <- cl.Close()
					return
				}
				closed <- p.Close()
			}()
			select {
			case err := <-closed:
				if err != nil {
					t.Fatalf("Close: %v", err)
				}
			case <-time.After(5 * time.Second):
				// Release the driver so the test's goroutines end.
				_ = sink.Close()
				t.Fatal("Close did not return while a publication was parked in the driver")
			}
			select {
			case err := <-published:
				if err == nil {
					t.Fatal("the parked publication reported success after Close")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the parked publication never returned")
			}
			_ = cl.Close()
		})
	}
}

// parkedConn is a driver's native connection with a publication parked in a
// write the broker has stopped reading: RabbitMQ under a resource alarm, with
// the socket full and amqp091's connection-wide write lock held. Neither the
// publication's context nor its sink's Close ends that write; only the broker
// reading again or the connection closing does.
type parkedConn struct {
	entered chan struct{}
	closed  chan struct{}
	once    sync.Once
	mu      sync.Mutex
	log     []string
}

func newParkedConn() *parkedConn {
	return &parkedConn{entered: make(chan struct{}, 1), closed: make(chan struct{})}
}

func (c *parkedConn) event(name string) {
	c.mu.Lock()
	c.log = append(c.log, name)
	c.mu.Unlock()
}

func (c *parkedConn) events() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.log)
}

// close ends the parked write, as closing the connection does.
func (c *parkedConn) close() { c.once.Do(func() { close(c.closed) }) }

type parkedConnSink struct{ conn *parkedConn }

func (s *parkedConnSink) Publish(context.Context, *mq.Message, *mq.PublishOptions) error {
	select {
	case s.conn.entered <- struct{}{}:
	default:
	}
	<-s.conn.closed
	return &mq.OpError{Operation: mq.OpPublish, Code: mq.CodeSettlementUnknown, Ambiguous: true, Err: mq.ErrClosed}
}

func (s *parkedConnSink) Close() error {
	s.conn.event("sink-close")
	return nil
}

// parkedConnBackend closes its connection in Close, as every driver does.
type parkedConnBackend struct {
	*advBroker
	conn *parkedConn
}

func newParkedConnBackend(conn *parkedConn) *parkedConnBackend {
	return &parkedConnBackend{
		advBroker: newAdvBroker(func(*advBroker, mq.SinkConfig) mq.Sink { return &parkedConnSink{conn: conn} }),
		conn:      conn,
	}
}

func (b *parkedConnBackend) Close() error {
	b.conn.event("backend-close")
	b.conn.close()
	return nil
}

// beginClosingBackend is parkedConnBackend with the ClosingBackend step: it
// closes its connection as the client's close begins.
type beginClosingBackend struct{ *parkedConnBackend }

func (b *beginClosingBackend) BeginClose() {
	b.conn.event("begin-close")
	b.conn.close()
}

// TestClientCloseLetsTheBackendEndAParkedWriteFirst is rmq-2's publisher
// half. A publication parked in a write only the connection's close ends held
// the publisher's Close, which closes the sink and then waits for the
// publication to return, and Client.Close closes every publisher before the
// backend that could end the write: it waited for as long as the broker did.
// A backend that implements ClosingBackend is now told first, and Client.Close
// returns at once. One that does not still waits, as before, until the broker
// reads again.
func TestClientCloseLetsTheBackendEndAParkedWriteFirst(t *testing.T) {
	park := func(t *testing.T, b mq.Backend, conn *parkedConn) (*mq.Client, chan error) {
		t.Helper()
		cl := mq.NewClient(b)
		p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"})
		if err != nil {
			t.Fatalf("opening the publisher: %v", err)
		}
		published := make(chan error, 1)
		go func() { published <- p.Publish(context.Background(), &mq.Message{Body: []byte("x")}) }()
		select {
		case <-conn.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the publication never reached the driver")
		}
		return cl, published
	}

	t.Run("ClosingBackend", func(t *testing.T) {
		conn := newParkedConn()
		t.Cleanup(conn.close)
		cl, published := park(t, &beginClosingBackend{newParkedConnBackend(conn)}, conn)
		closed := make(chan error, 1)
		began := time.Now()
		go func() { closed <- cl.Close() }()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatalf("Client.Close = %v, want nil", err)
			}
		case <-time.After(3 * time.Second):
			conn.close() // the broker reads again
			t.Fatalf("Client.Close was still waiting 3s after it began, behind a publication parked in the connection, "+
				"and returned %v only once the write was released (%v)", <-closed, time.Since(began))
		}
		if err := <-published; !mq.IsAmbiguous(err) {
			t.Fatalf("the parked publication returned %v, want the ambiguous outcome of a write the connection's close ended", err)
		}
		if err := cl.Close(); err != nil {
			t.Fatalf("a second Client.Close = %v, want nil", err)
		}
		want := []string{"begin-close", "sink-close", "backend-close"}
		if got := conn.events(); !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v: BeginClose once, before the handles and the backend close", got, want)
		}
	})

	t.Run("without it", func(t *testing.T) {
		conn := newParkedConn()
		t.Cleanup(conn.close)
		cl, published := park(t, newParkedConnBackend(conn), conn)
		closed := make(chan error, 1)
		go func() { closed <- cl.Close() }()
		select {
		case err := <-closed:
			t.Fatalf("Client.Close = %v while the write was still parked: a backend without BeginClose closes after its handles, as before", err)
		case <-time.After(300 * time.Millisecond):
		}
		conn.close() // the broker reads again
		if err := <-closed; err != nil {
			t.Fatalf("Client.Close = %v, want nil", err)
		}
		if err := <-published; !mq.IsAmbiguous(err) {
			t.Fatalf("the parked publication returned %v, want the ambiguous outcome of a write the connection's close ended", err)
		}
		if got, want := conn.events(), []string{"sink-close", "backend-close"}; !slices.Equal(got, want) {
			t.Fatalf("events = %v, want %v", got, want)
		}
	})
}

// TestClientShutdownBeginsTheBackendsCloseAfterTheDrain: a graceful
// Shutdown flushes, drains and shuts down its handles first and tells a
// ClosingBackend only then, right before it closes the backend. Told first,
// the backend would close its connection under the publications the flush is
// completing.
func TestClientShutdownBeginsTheBackendsCloseAfterTheDrain(t *testing.T) {
	conn := newParkedConn()
	t.Cleanup(conn.close)
	cl := mq.NewClient(&beginClosingBackend{newParkedConnBackend(conn)})
	if _, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"}); err != nil {
		t.Fatalf("opening the publisher: %v", err)
	}
	if err := cl.Shutdown(context.Background()); err != nil {
		t.Fatalf("Client.Shutdown = %v, want nil", err)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("Client.Close after Shutdown = %v, want nil", err)
	}
	want := []string{"sink-close", "begin-close", "backend-close"}
	if got := conn.events(); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v: the publisher shut down first, then BeginClose once, then the backend", got, want)
	}
}

// --- the drain's bound ---------------------------------------------------
//
// The tests below run in a testing/synctest bubble, because what they check
// is WHEN things happen: when Shutdown returns and when a handler's context
// is cancelled, measured against the run's drain timeout and the deadline of
// the context Shutdown was given.

// drainingShutdowns are the two graceful shutdowns that drain a runner: the
// consumer's own, and the client's, which drains every consumer it opened.
var drainingShutdowns = []struct {
	name     string
	shutdown func(ctx context.Context, cl *mq.Client, c *mq.ConsumerHandle) error
}{
	{"consumer", func(ctx context.Context, _ *mq.Client, c *mq.ConsumerHandle) error { return c.Shutdown(ctx) }},
	{"client", func(ctx context.Context, cl *mq.Client, _ *mq.ConsumerHandle) error { return cl.Shutdown(ctx) }},
}

// cancelledAfter is a handler that waits for its context and reports how
// long after start the context was cancelled. It returns the context's
// error, so the runner gives its delivery back.
func cancelledAfter(start *time.Time, entered chan<- struct{}, after chan<- time.Duration) mq.Handler {
	return mq.HandlerFunc(func(ctx context.Context, _ *mq.Delivery) error {
		entered <- struct{}{}
		<-ctx.Done()
		after <- time.Since(*start)
		return ctx.Err()
	})
}

// TestShutdownLetsAHandlerFinishWithinTheRunsDrainTimeout is WithDrainTimeout
// as the shutdown's bound: a handler the run allows a minute gets a minute.
// Shutdown used to stop waiting at the lifecycle's own 30 seconds whatever
// the run said, and close the source under the handler, so the ack it made
// at 45 seconds was refused and the message it had processed was delivered
// again.
func TestShutdownLetsAHandlerFinishWithinTheRunsDrainTimeout(t *testing.T) {
	for _, s := range drainingShutdowns {
		t.Run(s.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: -1}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				entered := make(chan struct{})
				acked := make(chan error, 1)
				done := make(chan error, 1)
				go func() {
					done <- c.Run(context.Background(), mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
						close(entered)
						select {
						case <-time.After(45 * time.Second):
						case <-ctx.Done():
						}
						acked <- d.Ack()
						return nil
					}), mq.WithDrainTimeout(time.Minute))
				}()
				<-entered
				start := time.Now()
				err := s.shutdown(context.Background(), cl, c)
				if elapsed := time.Since(start); err != nil || elapsed != 45*time.Second {
					t.Errorf("Shutdown = %v after %v, want nil once the handler finished at 45s", err, elapsed)
				}
				if err := <-acked; err != nil {
					t.Errorf("the handler's Ack = %v, want nil: the source closed under it", err)
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
				if counts := b.counts("orders", "billing"); counts.acked != 1 || counts.requeued != 0 || !counts.conserved() {
					t.Errorf("counts = %+v, want the message acked once and never requeued", counts)
				}
			})
		})
	}
}

// TestShutdownCancelsTheHandlersAtTheRunsDrainTimeout is the other edge of
// the same bound: a handler still running when the run's drain timeout
// passes has its context cancelled then, and Shutdown reports the timeout.
// It used to report it at 30 seconds, with the handler still running under a
// live context for another 30.
func TestShutdownCancelsTheHandlersAtTheRunsDrainTimeout(t *testing.T) {
	for _, s := range drainingShutdowns {
		t.Run(s.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: -1}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				var start time.Time
				entered := make(chan struct{}, 1)
				after := make(chan time.Duration, 1)
				done := make(chan error, 1)
				go func() {
					done <- c.Run(context.Background(), cancelledAfter(&start, entered, after), mq.WithDrainTimeout(time.Minute))
				}()
				<-entered
				start = time.Now()
				err := s.shutdown(context.Background(), cl, c)
				if elapsed := time.Since(start); mq.CodeOf(err) != mq.CodeDeadlineExceeded || elapsed != time.Minute {
					t.Errorf("Shutdown = %v after %v, want the drain timeout reported at 1m0s", err, elapsed)
				}
				if got := <-after; got != time.Minute {
					t.Errorf("the handler's context was cancelled after %v, want 1m0s", got)
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
				// Shutdown returned at its bound, and the close goes on behind
				// it: the cancelled handler's nack may still have been inside
				// the driver. Close waits for that close to finish.
				_ = c.Close()
				if counts := b.counts("orders", "billing"); counts.ready != 1 || !counts.conserved() {
					t.Errorf("counts = %+v, want the message given back", counts)
				}
			})
		})
	}
}

// TestShutdownAbandonsAHandlerThatIgnoresItsContext is the drain timeout as a
// bound on Shutdown itself: a handler that does not stop when its context is
// cancelled is abandoned there, its delivery goes back to the broker, and
// Shutdown returns rather than wait for it. Run still waits for it.
//
// With more than one worker, the idle ones wait for that handler too. They
// used to poll for it, never durably blocked, so this bubble's clock never
// reached the handler's wake-up and the test never ended (internal/dispatch's
// TestCloseParksTheIdleWorkersWhileAHandlerRuns fails at once on that).
func TestShutdownAbandonsAHandlerThatIgnoresItsContext(t *testing.T) {
	for _, s := range drainingShutdowns {
		for _, workers := range []int{1, 4} {
			t.Run(fmt.Sprintf("%s, concurrency %d", s.name, workers), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := newFakeBroker(fakeConfig{lease: -1}, "orders")
					cl := mq.NewClient(b)
					defer func() { _ = cl.Close() }()
					c := consume(t, cl, mq.ConsumerConfig{})
					publishN(t, cl, 1)
					entered := make(chan struct{})
					acked := make(chan error, 1)
					done := make(chan error, 1)
					go func() {
						done <- c.Run(context.Background(), mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
							close(entered)
							time.Sleep(90 * time.Second)
							acked <- d.Ack()
							return nil
						}), mq.WithDrainTimeout(time.Minute), mq.WithConcurrency(workers))
					}()
					<-entered
					start := time.Now()
					err := s.shutdown(context.Background(), cl, c)
					if elapsed := time.Since(start); mq.CodeOf(err) != mq.CodeDeadlineExceeded || elapsed != time.Minute {
						t.Errorf("Shutdown = %v after %v, want the drain timeout reported at 1m0s", err, elapsed)
					}
					if err := <-acked; !errors.Is(err, mq.ErrClosed) {
						t.Errorf("the abandoned handler's Ack = %v, want ErrClosed", err)
					}
					if err := <-done; !errors.Is(err, mq.ErrClosed) {
						t.Errorf("Run = %v, want ErrClosed", err)
					}
					if elapsed := time.Since(start); elapsed != 90*time.Second {
						t.Errorf("Run returned after %v, want 1m30s, when the handler did", elapsed)
					}
					if counts := b.counts("orders", "billing"); counts.requeued != 1 || counts.ready != 1 || !counts.conserved() {
						t.Errorf("counts = %+v, want the abandoned delivery requeued", counts)
					}
				})
			})
		}
	}
}

// TestShutdownDeadlineCancelsTheHandlersContexts is "or earlier, if you passed
// Shutdown a context with a nearer deadline": when the caller's deadline
// passes first, the source closes and the delivery goes back, so the handler
// must be told then. Its context used to stay live until the run's own drain
// timeout, half a minute later, while it worked on a message already
// requeued.
func TestShutdownDeadlineCancelsTheHandlersContexts(t *testing.T) {
	for _, s := range drainingShutdowns {
		t.Run(s.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: -1}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				var start time.Time
				entered := make(chan struct{}, 1)
				after := make(chan time.Duration, 1)
				done := make(chan error, 1)
				go func() { done <- c.Run(context.Background(), cancelledAfter(&start, entered, after)) }()
				<-entered
				start = time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				err := s.shutdown(ctx, cl, c)
				if elapsed := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || elapsed != time.Second {
					t.Errorf("Shutdown = %v after %v, want context.DeadlineExceeded at 1s", err, elapsed)
				}
				if got := <-after; got != time.Second {
					t.Errorf("the handler's context was cancelled after %v, want 1s, when Shutdown gave up on it", got)
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
				// Shutdown returned at the caller's deadline, and the close
				// goes on behind it: the cancelled handler's nack may still
				// have been inside the driver. Close waits for that close to
				// finish.
				_ = c.Close()
				if counts := b.counts("orders", "billing"); counts.ready != 1 || !counts.conserved() {
					t.Errorf("counts = %+v, want the message given back", counts)
				}
			})
		})
	}
}

// TestClientShutdownStopsEveryConsumerFetchingFirst is the order for a client
// with more than one consumer: every consumer stops fetching as the drain
// begins, before any of them is waited for, so the set to drain is finite.
// The client used to shut its consumers down one at a time, and a consumer
// whose turn had not come kept fetching, here a message that arrived while
// another consumer drained.
func TestClientShutdownStopsEveryConsumerFetchingFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newFakeBroker(fakeConfig{lease: -1}, "orders", "refunds")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		orders := consume(t, cl, mq.ConsumerConfig{})
		refunds := consumeOn(t, cl, "refunds", "billing")
		publishN(t, cl, 1)
		entered := make(chan struct{})
		ordersDone := make(chan error, 1)
		go func() {
			ordersDone <- orders.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				close(entered)
				time.Sleep(25 * time.Second)
				return nil
			}))
		}()
		handled := make(chan string, 1)
		refundsDone := make(chan error, 1)
		go func() {
			refundsDone <- refunds.Run(context.Background(), mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
				handled <- d.ID
				return nil
			}))
		}()
		<-entered
		start := time.Now()
		shutdown := make(chan error, 1)
		go func() { shutdown <- cl.Shutdown(context.Background()) }()
		// Another process publishes a refund while the orders consumer
		// drains, through a client of its own: this one is closing.
		time.Sleep(10 * time.Second)
		elsewhere := mq.NewClient(b)
		defer func() { _ = elsewhere.Close() }()
		if err := elsewhere.Publish(context.Background(), "refunds", &mq.Message{ID: "late", Body: []byte("b")}); err != nil {
			t.Fatalf("publishing the refund: %v", err)
		}
		if err := <-shutdown; err != nil {
			t.Errorf("Shutdown = %v, want nil", err)
		}
		if elapsed := time.Since(start); elapsed != 25*time.Second {
			t.Errorf("Shutdown took %v, want 25s, the orders handler's time", elapsed)
		}
		select {
		case id := <-handled:
			t.Errorf("the refunds consumer handled %q after the client began shutting down", id)
		default:
		}
		for name, done := range map[string]chan error{"orders": ordersDone, "refunds": refundsDone} {
			if err := <-done; !errors.Is(err, mq.ErrClosed) {
				t.Errorf("the %s Run = %v, want ErrClosed", name, err)
			}
		}
		if counts := b.counts("refunds", "billing"); counts.acked != 0 || counts.requeued != 0 || counts.inflight != 0 {
			t.Errorf("refunds counts = %+v, want the late refund never fetched", counts)
		}
	})
}

// TestClientShutdownDrainsItsConsumersSideBySide is the bound a client's
// consumers drain under: one, the same for each, so every handler still
// running at its end is cancelled then. Draining them one after another, the
// second consumer's drain began only once the first had used up the bound,
// and the source closed under its handler while the handler's context stayed
// live for a whole drain timeout more.
func TestClientShutdownDrainsItsConsumersSideBySide(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newFakeBroker(fakeConfig{lease: -1}, "orders", "refunds")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		consumers := []*mq.ConsumerHandle{
			consume(t, cl, mq.ConsumerConfig{}),
			consumeOn(t, cl, "refunds", "billing"),
		}
		publishN(t, cl, 1)
		if err := cl.Publish(context.Background(), "refunds", &mq.Message{ID: "r", Body: []byte("b")}); err != nil {
			t.Fatalf("publishing the refund: %v", err)
		}
		var start time.Time
		entered := make(chan struct{}, len(consumers))
		after := make(chan time.Duration, len(consumers))
		done := make(chan error, len(consumers))
		for _, c := range consumers {
			go func() { done <- c.Run(context.Background(), cancelledAfter(&start, entered, after)) }()
		}
		for range consumers {
			<-entered
		}
		start = time.Now()
		err := cl.Shutdown(context.Background())
		if elapsed := time.Since(start); mq.CodeOf(err) != mq.CodeDeadlineExceeded || elapsed != mq.DefaultDrainTimeout {
			t.Errorf("Shutdown = %v after %v, want the drain timeout reported after one DefaultDrainTimeout", err, elapsed)
		}
		for range consumers {
			if got := <-after; got != mq.DefaultDrainTimeout {
				t.Errorf("a handler's context was cancelled after %v, want %v for each consumer", got, mq.DefaultDrainTimeout)
			}
			if err := <-done; !errors.Is(err, mq.ErrClosed) {
				t.Errorf("Run = %v, want ErrClosed", err)
			}
		}
	})
}

// promptCloses are the two prompt closes that close a consumer's source under
// its runner: the consumer's own, and the client's, which closes every
// consumer it opened.
var promptCloses = []struct {
	name  string
	close func(cl *mq.Client, c *mq.ConsumerHandle) error
}{
	{"consumer", func(_ *mq.Client, c *mq.ConsumerHandle) error { return c.Close() }},
	{"client", func(cl *mq.Client, _ *mq.ConsumerHandle) error { return cl.Close() }},
}

// TestCloseCancelsTheHandlersContexts is the prompt close's half of
// TestShutdownDeadlineCancelsTheHandlersContexts: Close waits for no handler,
// so the source closes under every one still running and its delivery goes
// back, and the handler must be told then.
// Its context used to stay live for the run's whole drain timeout, here ten
// minutes, while it worked on a message the broker already had back.
func TestCloseCancelsTheHandlersContexts(t *testing.T) {
	for _, s := range promptCloses {
		t.Run(s.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: -1}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				var start time.Time
				entered := make(chan struct{}, 1)
				after := make(chan time.Duration, 1)
				done := make(chan error, 1)
				go func() {
					done <- c.Run(context.Background(), cancelledAfter(&start, entered, after), mq.WithDrainTimeout(10*time.Minute))
				}()
				<-entered
				start = time.Now()
				if err := s.close(cl, c); err != nil {
					t.Errorf("Close = %v, want nil", err)
				}
				if got := <-after; got != 0 {
					t.Errorf("the handler's context was cancelled after %v, want at once, when Close closed the source under it", got)
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
				// More than once, if the run fetches it again before the source is
				// closed.
				if counts := b.counts("orders", "billing"); counts.ready != 1 || counts.requeued == 0 || !counts.conserved() {
					t.Errorf("counts = %+v, want the message given back", counts)
				}
			})
		})
	}
}

// TestCloseDoesNotCountAHandlersCancellationAsAFailure is a handler that
// returns its context's error when Close cancels it, under the options that
// stop a runner on a failure: OrderingStopOnFailure, a delivery on its last
// attempt, and a strict retry with no backoff. The close cut the handler
// short, so the runner gives the delivery back and Run reports ErrClosed. It
// used to count the cancellation against the message and return a
// *PoisonError naming a message nothing was wrong with, and the strict run
// called the handler again, once for each attempt left, on a message the
// broker already had back.
func TestCloseDoesNotCountAHandlersCancellationAsAFailure(t *testing.T) {
	options := []struct {
		name string
		opts []mq.RunOption
	}{
		{"StopOnFailure", []mq.RunOption{mq.WithOrderingByKey(mq.OrderingStopOnFailure)}},
		{"LastAttempt", []mq.RunOption{mq.WithMaxAttempts(1)}},
		{"StrictWithNoBackoff", []mq.RunOption{mq.WithOrderingByKey(), mq.WithRetryBackoff(mq.ConstantBackoff(0)), mq.WithMaxAttempts(5)}},
	}
	for _, s := range promptCloses {
		for _, o := range options {
			t.Run(s.name+"/"+o.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := newFakeBroker(fakeConfig{lease: -1}, "orders")
					cl := mq.NewClient(b)
					defer func() { _ = cl.Close() }()
					c := consume(t, cl, mq.ConsumerConfig{})
					publishN(t, cl, 1)
					var calls atomic.Int64
					entered := make(chan struct{}, 8)
					done := make(chan error, 1)
					go func() {
						done <- c.Run(context.Background(), mq.HandlerFunc(func(ctx context.Context, _ *mq.Delivery) error {
							calls.Add(1)
							entered <- struct{}{}
							<-ctx.Done()
							return ctx.Err()
						}), o.opts...)
					}()
					<-entered
					if err := s.close(cl, c); err != nil {
						t.Errorf("Close = %v, want nil", err)
					}
					err := <-done
					var pe *mq.PoisonError
					if errors.As(err, &pe) || !errors.Is(err, mq.ErrClosed) {
						t.Errorf("Run = %v, want ErrClosed: the close cancelled the handler", err)
					}
					if got := calls.Load(); got != 1 {
						t.Errorf("the handler was called %d times, want once", got)
					}
					if counts := b.counts("orders", "billing"); counts.ready != 1 || !counts.conserved() {
						t.Errorf("counts = %+v, want the message given back", counts)
					}
				})
			})
		}
	}
}

// TestShutdownLetsTheSettlementsInFlightFinish is a graceful Shutdown of a
// consumer driven by Receive while the caller's Ack is inside the driver.
// Shutdown waits for it, as its documentation says. It used to cancel the
// context of every settlement in flight before it waited for any, and with no
// runner nothing had waited before that, so the Ack was refused with
// context.Canceled and the message the caller had processed was delivered
// again.
func TestShutdownLetsTheSettlementsInFlightFinish(t *testing.T) {
	for _, s := range drainingShutdowns {
		t.Run(s.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: -1}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				d := receiveOne(t, c)
				g := &settleGate{entered: make(chan uint64, 1), release: make(chan struct{})}
				b.setGate(g)
				acked := make(chan error, 1)
				go func() { acked <- d.Ack() }()
				<-g.entered
				shut := make(chan error, 1)
				go func() { shut <- s.shutdown(context.Background(), cl, c) }()
				// The broker answers the ack a second after Shutdown began.
				time.Sleep(time.Second)
				close(g.release)
				if err := <-acked; err != nil {
					t.Errorf("the Ack in flight as Shutdown began = %v, want nil", err)
				}
				if err := <-shut; err != nil {
					t.Errorf("Shutdown = %v, want nil", err)
				}
				if counts := b.counts("orders", "billing"); counts.acked != 1 || counts.requeued != 0 || !counts.conserved() {
					t.Errorf("counts = %+v, want the message acked once and never requeued", counts)
				}
			})
		})
	}
}

// TestShutdownReportsTheBoundThatCutASettlementShort is a graceful Shutdown
// whose bound passes while a settlement is still inside the driver. The
// settlement is cancelled there and the source closes under it, so the
// shutdown did not finish within its bound, and every caller is told so: the
// Shutdown and a Close after it. The run that finished as the bound passed
// used to report nil, and Shutdown returned that or the bound at random.
func TestShutdownReportsTheBoundThatCutASettlementShort(t *testing.T) {
	bounds := []struct {
		name  string
		ctx   func() (context.Context, context.CancelFunc)
		after time.Duration
	}{
		{"CallersDeadline", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 2*time.Second)
		}, 2 * time.Second},
		{"DrainTimeout", func() (context.Context, context.CancelFunc) {
			return context.WithCancel(context.Background())
		}, mq.DefaultDrainTimeout},
	}
	for _, s := range drainingShutdowns {
		for _, bound := range bounds {
			t.Run(s.name+"/"+bound.name, func(t *testing.T) {
				// The run's answer and the caller's bound used to race, so
				// one round proves little either way.
				for round := range 20 {
					synctest.Test(t, func(t *testing.T) {
						b := newFakeBroker(fakeConfig{lease: -1}, "orders")
						cl := mq.NewClient(b)
						defer func() { _ = cl.Close() }()
						c := consume(t, cl, mq.ConsumerConfig{})
						publishN(t, cl, 1)
						d := receiveOne(t, c)
						g := &settleGate{entered: make(chan uint64, 1), release: make(chan struct{})}
						b.setGate(g)
						acked := make(chan error, 1)
						go func() { acked <- d.Ack() }()
						<-g.entered
						ctx, cancel := bound.ctx()
						defer cancel()
						start := time.Now()
						err := s.shutdown(ctx, cl, c)
						if elapsed := time.Since(start); mq.CodeOf(err) != mq.CodeDeadlineExceeded || elapsed != bound.after {
							t.Errorf("round %d: Shutdown = %v after %v, want the bound reported at %v", round, err, elapsed, bound.after)
						}
						if err := <-acked; !errors.Is(err, context.Canceled) {
							t.Errorf("round %d: the Ack still inside the driver at the bound = %v, want context.Canceled", round, err)
						}
						// The consumer's run reports the bound it was given:
						// its own, or under a client's Shutdown the client's
						// context, which the client's bound cancels.
						if err := c.Close(); err == nil {
							t.Errorf("round %d: Close after the Shutdown = nil, want the bound reported", round)
						}
					})
				}
			})
		}
	}
}

// TestCloseBehindAShutdownIsStillPrompt is Close called while a graceful
// Shutdown waits, for a settlement inside the driver or for a handler. Close
// is the prompt one: it cancels both at once and returns, and the Shutdown
// ends with it. It used to join the Shutdown and wait for it, up to the
// Shutdown's whole bound.
func TestCloseBehindAShutdownIsStillPrompt(t *testing.T) {
	t.Run("SettlementInFlight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := newFakeBroker(fakeConfig{lease: -1}, "orders")
			cl := mq.NewClient(b)
			defer func() { _ = cl.Close() }()
			c := consume(t, cl, mq.ConsumerConfig{})
			publishN(t, cl, 1)
			d := receiveOne(t, c)
			g := &settleGate{entered: make(chan uint64, 1), release: make(chan struct{})}
			b.setGate(g)
			acked := make(chan error, 1)
			go func() { acked <- d.Ack() }()
			<-g.entered
			shut := make(chan error, 1)
			go func() { shut <- c.Shutdown(context.Background()) }()
			time.Sleep(time.Second)
			start := time.Now()
			_ = c.Close()
			if elapsed := time.Since(start); elapsed != 0 {
				t.Errorf("Close behind the Shutdown returned after %v, want at once", elapsed)
			}
			if err := <-acked; !errors.Is(err, context.Canceled) {
				t.Errorf("the Ack inside the driver = %v, want context.Canceled by the Close", err)
			}
			// The Shutdown ends with the Close that overtook it, before its
			// own bound, so it has no bound to report.
			if err := <-shut; err != nil {
				t.Errorf("Shutdown = %v, want nil", err)
			}
			if counts := b.counts("orders", "billing"); counts.ready != 1 || !counts.conserved() {
				t.Errorf("counts = %+v, want the message given back", counts)
			}
		})
	})
	// The handler reports when its context ended, and the test measures that
	// against its own clock reading: nothing the test writes is read by the
	// handler, so a Close that does not cut it fails the assertions and not
	// the race detector.
	cancelledAt := func(entered chan<- struct{}, at chan<- time.Time) mq.Handler {
		return mq.HandlerFunc(func(ctx context.Context, _ *mq.Delivery) error {
			entered <- struct{}{}
			<-ctx.Done()
			at <- time.Now()
			return ctx.Err()
		})
	}
	t.Run("HandlerInFlight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := newFakeBroker(fakeConfig{lease: -1}, "orders")
			cl := mq.NewClient(b)
			defer func() { _ = cl.Close() }()
			c := consume(t, cl, mq.ConsumerConfig{})
			publishN(t, cl, 1)
			entered := make(chan struct{}, 1)
			at := make(chan time.Time, 1)
			done := make(chan error, 1)
			go func() {
				done <- c.Run(context.Background(), cancelledAt(entered, at), mq.WithDrainTimeout(10*time.Minute))
			}()
			<-entered
			shut := make(chan error, 1)
			go func() { shut <- c.Shutdown(context.Background()) }()
			time.Sleep(time.Second)
			start := time.Now()
			_ = c.Close()
			if elapsed := time.Since(start); elapsed != 0 {
				t.Errorf("Close behind the Shutdown returned after %v, want at once", elapsed)
			}
			if got := (<-at).Sub(start); got != 0 {
				t.Errorf("the handler's context was cancelled %v after the Close, want at once", got)
			}
			if err := <-done; !errors.Is(err, mq.ErrClosed) {
				t.Errorf("Run = %v, want ErrClosed", err)
			}
			if err := <-shut; err != nil {
				t.Errorf("Shutdown = %v, want nil", err)
			}
			if counts := b.counts("orders", "billing"); counts.ready != 1 || !counts.conserved() {
				t.Errorf("counts = %+v, want the message given back", counts)
			}
		})
	})
	// A handler that calls Shutdown while one begun elsewhere is under way
	// only joins it, and that Shutdown has a caller waiting for it, so a
	// Close still cuts it short. Only a Shutdown a handler began makes a
	// Close wait. A handler that merely joined used to be taken for the one
	// that began it, and the Close waited for the whole drain timeout.
	t.Run("HandlerJoinedTheShutdown", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := newFakeBroker(fakeConfig{lease: -1}, "orders")
			cl := mq.NewClient(b)
			defer func() { _ = cl.Close() }()
			c := consume(t, cl, mq.ConsumerConfig{})
			publishN(t, cl, 1)
			entered := make(chan struct{})
			join := make(chan struct{})
			joined := make(chan error, 1)
			done := make(chan error, 1)
			go func() {
				done <- c.Run(context.Background(), mq.HandlerFunc(func(ctx context.Context, _ *mq.Delivery) error {
					close(entered)
					<-join
					joined <- c.Shutdown(ctx)
					<-ctx.Done()
					return ctx.Err()
				}), mq.WithDrainTimeout(10*time.Minute))
			}()
			<-entered
			shut := make(chan error, 1)
			go func() { shut <- c.Shutdown(context.Background()) }()
			time.Sleep(time.Second)
			close(join)
			if err := <-joined; err != nil {
				t.Errorf("the handler's Shutdown = %v, want nil", err)
			}
			start := time.Now()
			_ = c.Close()
			if elapsed := time.Since(start); elapsed != 0 {
				t.Errorf("Close behind a Shutdown the handler only joined returned after %v, want at once", elapsed)
			}
			if err := <-done; !errors.Is(err, mq.ErrClosed) {
				t.Errorf("Run = %v, want ErrClosed", err)
			}
			if err := <-shut; err != nil {
				t.Errorf("Shutdown = %v, want nil", err)
			}
		})
	})
}

// TestCloseAfterACutShutdownNamesTheBound is a Close after a graceful
// Shutdown that the drain timeout cut short while an Ack was inside the
// driver, from a caller that cancels its context as Shutdown returns, as a
// deferred cancel does. The Close reports the drain timeout. It used to
// report that later cancellation about one time in six, because the run
// named its bound only once the Ack had left.
func TestCloseAfterACutShutdownNamesTheBound(t *testing.T) {
	for round := range 40 {
		synctest.Test(t, func(t *testing.T) {
			b := newFakeBroker(fakeConfig{lease: -1}, "orders")
			cl := mq.NewClient(b)
			defer func() { _ = cl.Close() }()
			c := consume(t, cl, mq.ConsumerConfig{})
			publishN(t, cl, 1)
			d := receiveOne(t, c)
			g := &settleGate{entered: make(chan uint64, 1), release: make(chan struct{})}
			b.setGate(g)
			acked := make(chan error, 1)
			go func() { acked <- d.Ack() }()
			<-g.entered
			ctx, cancel := context.WithCancel(context.Background())
			err := c.Shutdown(ctx)
			cancel()
			if mq.CodeOf(err) != mq.CodeDeadlineExceeded {
				t.Errorf("round %d: Shutdown = %v, want the drain timeout", round, err)
			}
			if err := <-acked; !errors.Is(err, context.Canceled) {
				t.Errorf("round %d: the Ack cut short at the bound = %v, want context.Canceled", round, err)
			}
			if err := c.Close(); mq.CodeOf(err) != mq.CodeDeadlineExceeded || errors.Is(err, context.Canceled) {
				t.Errorf("round %d: Close after the cut Shutdown = %v, want the drain timeout", round, err)
			}
		})
	}
}

// TestAnEndedContextIsReportedOnlyWhenItCutAWaitShort is the other side of
// TestCloseAfterACutShutdownNamesTheBound: a graceful Shutdown reports its
// bound when the bound cut a wait short, and a Close after it reports the same
// outcome, but a shutdown with nothing to wait for has nothing to report,
// whatever its context says, as a consumer's with no runner already had.
// Nothing to wait for means here a publisher that does not batch, over the
// fake, whose sink has no flush of its own: a batching publisher's flusher, a
// runner's stop and a driver's flush that checks its context first are short
// waits an ended context still cuts. An idle publisher's flush picked at
// random between its free turn and the ended context, so a Flush, a
// publisher's Shutdown and a client's Shutdown with a context that had
// already ended, and every Close after them, answered nil or the deadline at
// random: the deadline about three times in four for a client with a
// publisher, which FuzzShutdown's weekly campaign found.
func TestAnEndedContextIsReportedOnlyWhenItCutAWaitShort(t *testing.T) {
	const rounds = 100
	ended := func() context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), 0)
		cancel() // the deadline has passed already, and it stays the error
		return ctx
	}
	t.Run("Flush", func(t *testing.T) {
		cl := mq.NewClient(newFakeBroker(fakeConfig{}, "orders"))
		defer func() { _ = cl.Close() }()
		p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"})
		if err != nil {
			t.Fatal(err)
		}
		failed := 0
		var last error
		for range rounds {
			if err := p.Flush(ended()); err != nil {
				failed++
				last = err
			}
		}
		if failed > 0 {
			t.Errorf("Flush with an ended context and nothing to flush = %v in %d of %d rounds, want nil", last, failed, rounds)
		}
	})
	t.Run("publisher Shutdown then Close", func(t *testing.T) {
		failed := 0
		var last error
		for range rounds {
			cl := mq.NewClient(newFakeBroker(fakeConfig{}, "orders"))
			p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"})
			if err != nil {
				t.Fatal(err)
			}
			for _, err := range []error{p.Shutdown(ended()), p.Close(), cl.Close()} {
				if err != nil {
					failed++
					last = err
					break
				}
			}
		}
		if failed > 0 {
			t.Errorf("an idle publisher's Shutdown with an ended context, its Close or the client's Close = %v in %d of %d rounds, want nil from each", last, failed, rounds)
		}
	})
	t.Run("client Shutdown then Close", func(t *testing.T) {
		failed := 0
		var last error
		for range rounds {
			b := newFakeBroker(fakeConfig{extend: true, deadLetter: true}, "orders", "dead")
			cl := mq.NewClient(b)
			if _, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"}); err != nil {
				t.Fatal(err)
			}
			consume(t, cl, mq.ConsumerConfig{})
			for _, err := range []error{cl.Shutdown(ended()), cl.Close()} {
				if err != nil {
					failed++
					last = err
					break
				}
			}
		}
		if failed > 0 {
			t.Errorf("an idle client's Shutdown with an ended context, or its Close after it, = %v in %d of %d rounds, want nil from both", last, failed, rounds)
		}
	})
}

// TestAJoiningShutdownIsNotToldTheBeginnersCancellation is two Shutdowns of
// a consumer whose handler is in flight. A begins the shutdown with a
// context it cancels while the drain waits for the handler; B joins with a
// live context. The drain step returned A's cancellation, and B was told it
// too: only a barrier's cut was kept from a joiner, and the drain is the
// usual way a beginner's context ends a graceful shutdown. A client's
// Shutdown is the same, through the outcome its consumer reports to it.
func TestAJoiningShutdownIsNotToldTheBeginnersCancellation(t *testing.T) {
	for _, of := range []string{"consumer", "client"} {
		t.Run(of, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: -1}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				shutdown := c.Shutdown
				if of == "client" {
					shutdown = cl.Shutdown
				}
				publishN(t, cl, 1)
				entered := make(chan struct{})
				done := make(chan error, 1)
				go func() {
					done <- c.Run(context.Background(), mq.HandlerFunc(func(ctx context.Context, _ *mq.Delivery) error {
						close(entered)
						<-ctx.Done()
						return ctx.Err()
					}), mq.WithDrainTimeout(10*time.Minute))
				}()
				<-entered
				ctxA, cancelA := context.WithCancel(context.Background())
				began := make(chan error, 1)
				go func() { began <- shutdown(ctxA) }()
				synctest.Wait()
				joined := make(chan error, 1)
				go func() { joined <- shutdown(context.Background()) }()
				synctest.Wait()
				time.Sleep(time.Second)
				cancelA()
				if err := <-began; !errors.Is(err, context.Canceled) {
					t.Errorf("Shutdown A, which began the shutdown and cancelled its context, = %v, want context.Canceled", err)
				}
				if err := <-joined; errors.Is(err, context.Canceled) {
					t.Errorf("Shutdown B, which joined with a live context, = %v: it was told the beginner's cancellation", err)
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
			})
		})
	}
}

// cancelWrappingFlushSink is a sink whose driver flush waits on its context
// and answers the way a real driver does when that context ends: an
// *mq.OpError with CodeCanceled wrapping the context's error, as kafka's Flush
// and driverkit's error mapping do.
type cancelWrappingFlushSink struct {
	advSink
	entered chan struct{}
	once    sync.Once
}

func (s *cancelWrappingFlushSink) Flush(ctx context.Context) error {
	s.once.Do(func() { close(s.entered) })
	<-ctx.Done()
	return &mq.OpError{Driver: "adv", Operation: mq.OpPublish, Topic: "orders", Code: mq.CodeCanceled, Err: ctx.Err()}
}

// TestAJoiningPublisherShutdownIsNotToldADriverWrappedCancellation is the
// joiner's rule through a driver: Shutdown A begins a publisher's shutdown
// and is cancelled while the driver flushes, and Shutdown B joined it with a
// live context. The driver's flush answers with the cancellation wrapped in
// an *mq.OpError, and the joiner was told it, because only an unwrapped
// context error was kept from a joiner.
func TestAJoiningPublisherShutdownIsNotToldADriverWrappedCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		b := newAdvBroker(func(b *advBroker, cfg mq.SinkConfig) mq.Sink {
			return &cancelWrappingFlushSink{advSink: advSink{b: b, receipts: cfg.Receipts}, entered: entered}
		})
		p := advPublisher(t, b, mq.PublisherConfig{})
		ctxA, cancelA := context.WithCancel(context.Background())
		began := make(chan error, 1)
		go func() { began <- p.Shutdown(ctxA) }()
		<-entered
		joined := make(chan error, 1)
		go func() { joined <- p.Shutdown(context.Background()) }()
		synctest.Wait()
		cancelA()
		if err := <-began; !errors.Is(err, context.Canceled) {
			t.Errorf("Shutdown A, which began the shutdown and cancelled its context, = %v, want context.Canceled", err)
		}
		if err := <-joined; errors.Is(err, context.Canceled) {
			t.Errorf("Shutdown B, which joined with a live context, = %v: it was told the beginner's cancellation through the driver's flush", err)
		}
	})
}

// heldFlushSink is a sink whose driver flush waits until the test releases
// it, which holds a publisher's own graceful Shutdown, or a client's flush
// step, in the driver flush. Closing the sink ends a held flush with
// ErrClosed, as a real driver's flush ends once its client is closed.
type heldFlushSink struct {
	advSink
	entered   chan struct{}
	release   chan struct{}
	closing   chan struct{}
	once      sync.Once
	closeOnce sync.Once
}

// newHeldFlushBroker is a broker whose sinks are heldFlushSinks that signal
// entered and wait for release.
func newHeldFlushBroker(entered, release chan struct{}) *advBroker {
	return newAdvBroker(func(b *advBroker, cfg mq.SinkConfig) mq.Sink {
		return &heldFlushSink{
			advSink: advSink{b: b, receipts: cfg.Receipts},
			entered: entered, release: release, closing: make(chan struct{}),
		}
	})
}

func (s *heldFlushSink) Flush(ctx context.Context) error {
	s.once.Do(func() { close(s.entered) })
	select {
	case <-s.release:
		return nil
	case <-s.closing:
		return mq.ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *heldFlushSink) Close() error {
	s.closeOnce.Do(func() { close(s.closing) })
	return s.advSink.Close()
}

// TestClientShutdownBesideAPublisherShuttingDownCleanly: a client's Shutdown
// flushes every publisher it lists, and a publisher stays listed until its
// own Shutdown has finished. The Flush of a publisher already shutting down
// answers ErrClosed, and the client's Shutdown reported that ErrClosed,
// although its drain step then joined the publisher's Shutdown and saw it
// finish cleanly: a client that was not closed before, and a shutdown in
// which nothing failed, answered as if it had been.
func TestClientShutdownBesideAPublisherShuttingDownCleanly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		cl := mq.NewClient(newHeldFlushBroker(entered, release))
		t.Cleanup(func() { _ = cl.Close() })
		p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Publish(context.Background(), &mq.Message{Body: []byte("m")}); err != nil {
			t.Fatal(err)
		}
		own := make(chan error, 1)
		go func() { own <- p.Shutdown(context.Background()) }()
		<-entered
		client := make(chan error, 1)
		go func() { client <- cl.Shutdown(context.Background()) }()
		// The client's Shutdown has flushed its publishers and is joining the
		// publisher's own Shutdown, which is still in the driver flush.
		synctest.Wait()
		close(release)
		if err := <-own; err != nil {
			t.Fatalf("the publisher's own Shutdown = %v, want nil", err)
		}
		if err := <-client; err != nil {
			t.Errorf("Client.Shutdown = %v (errors.Is ErrClosed: %v), want nil: the one thing it met was a publisher shutting down cleanly", err, errors.Is(err, mq.ErrClosed))
		}
	})
}

// TestClientShutdownBesideAPublisherClosedDuringItsFlush is the same answer
// when the publisher's own Close begins after the client's flush step has
// called its Flush: the publisher was live when the step began, and the
// driver's flush, ended by the sink's close, answers ErrClosed. That is why
// the client asks whether the publisher is closing after its Flush returns
// and not before calling it.
func TestClientShutdownBesideAPublisherClosedDuringItsFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		cl := mq.NewClient(newHeldFlushBroker(entered, make(chan struct{})))
		t.Cleanup(func() { _ = cl.Close() })
		p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Publish(context.Background(), &mq.Message{Body: []byte("m")}); err != nil {
			t.Fatal(err)
		}
		client := make(chan error, 1)
		go func() { client <- cl.Shutdown(context.Background()) }()
		// The client's flush step is in the publisher's driver flush.
		<-entered
		if err := p.Close(); err != nil {
			t.Fatalf("the publisher's own Close = %v, want nil", err)
		}
		if err := <-client; err != nil {
			t.Errorf("Client.Shutdown = %v (errors.Is ErrClosed: %v), want nil: the publisher it met had been closed on its own during the flush", err, errors.Is(err, mq.ErrClosed))
		}
	})
}

// selfShuttingRuns are the two runners a handler can shut its own consumer
// down from: Run's, and RunBatch's, whose handler is given its deliveries
// together. Each calls handle on every delivery it is given, with the
// handler's own context, and then returns nil, which acks whatever handle
// left unsettled.
var selfShuttingRuns = []struct {
	name string
	run  func(c *mq.ConsumerHandle, handle func(ctx context.Context, d *mq.Delivery), opts ...mq.RunOption) error
}{
	{"Run", func(c *mq.ConsumerHandle, handle func(ctx context.Context, d *mq.Delivery), opts ...mq.RunOption) error {
		return c.Run(context.Background(), mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
			handle(ctx, d)
			return nil
		}), opts...)
	}},
	{"RunBatch", func(c *mq.ConsumerHandle, handle func(ctx context.Context, d *mq.Delivery), opts ...mq.RunOption) error {
		return c.RunBatch(context.Background(), mq.BatchHandlerFunc(func(ctx context.Context, ds []*mq.Delivery) error {
			for _, d := range ds {
				handle(ctx, d)
			}
			return nil
		}), opts...)
	}},
}

// TestShutdownFromInsideAHandlerLetsItsAckThrough is a handler that shuts down
// its own consumer, or the client the consumer belongs to. The shutdown
// drains the handlers in flight, so called from inside one it waited for
// itself: for the run's whole drain timeout, here an hour. The source then
// closed under the handler, its Ack was refused and the message it had
// processed was delivered again. From there the shutdown begins and returns,
// and the drain waits for the handler instead.
//
// The handler passes Shutdown its own context, as a handler does. That
// context ends as the drain does, a moment before the shutdown sees the
// drain end, and a shutdown it bounded reported the clean drain as
// cancelled to every Shutdown and Close after it.
func TestShutdownFromInsideAHandlerLetsItsAckThrough(t *testing.T) {
	for _, s := range drainingShutdowns {
		for _, run := range selfShuttingRuns {
			t.Run(s.name+"/"+run.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := newFakeBroker(fakeConfig{lease: -1}, "orders")
					cl := mq.NewClient(b)
					defer func() { _ = cl.Close() }()
					c := consume(t, cl, mq.ConsumerConfig{})
					publishN(t, cl, 1)
					type outcome struct {
						shutdown, ack error
						took          time.Duration
					}
					got := make(chan outcome, 1)
					done := make(chan error, 1)
					go func() {
						done <- run.run(c, func(ctx context.Context, d *mq.Delivery) {
							start := time.Now()
							err := s.shutdown(ctx, cl, c)
							took := time.Since(start)
							got <- outcome{shutdown: err, ack: d.Ack(), took: took}
						}, mq.WithDrainTimeout(time.Hour))
					}()
					o := <-got
					if o.shutdown != nil || o.took != 0 {
						t.Errorf("Shutdown from inside the handler = %v after %v, want nil at once", o.shutdown, o.took)
					}
					if o.ack != nil {
						t.Errorf("the handler's Ack = %v, want nil: the source closed under it", o.ack)
					}
					if err := <-done; !errors.Is(err, mq.ErrClosed) {
						t.Errorf("Run = %v, want ErrClosed", err)
					}
					// The shutdown the handler began goes on behind it, and a
					// Shutdown from outside waits for it and reports how it went.
					if err := s.shutdown(context.Background(), cl, c); err != nil {
						t.Errorf("Shutdown afterwards = %v, want nil", err)
					}
					if counts := b.counts("orders", "billing"); counts.acked != 1 || counts.requeued != 0 || !counts.conserved() {
						t.Errorf("counts = %+v, want the message acked once and never requeued", counts)
					}
				})
			})
		}
	}
}

// handlerDeadlines are the two run options that give each handler a context
// of its own, which the runner cancels as the handler returns:
// WithHandlerTimeout, and WithLeaseDeadline on a broker that grants a lease.
var handlerDeadlines = []struct {
	name   string
	broker fakeConfig
	opt    mq.RunOption
}{
	{"WithHandlerTimeout", fakeConfig{lease: -1}, mq.WithHandlerTimeout(time.Hour)},
	{"WithLeaseDeadline", fakeConfig{lease: time.Hour}, mq.WithLeaseDeadline()},
}

// TestShutdownFromInsideAHandlerLetsTheOtherHandlersFinish is a handler that
// shuts down its own consumer, or its client, with its own context while
// another handler is still working. Under WithHandlerTimeout or
// WithLeaseDeadline that context is cancelled as the calling handler returns,
// and the shutdown it began was bounded by it. The drain gave up at once and
// cancelled the other handler's context, the source closed under that
// handler, its Ack was refused and the message it had processed was
// delivered again.
func TestShutdownFromInsideAHandlerLetsTheOtherHandlersFinish(t *testing.T) {
	for _, s := range drainingShutdowns {
		for _, dl := range handlerDeadlines {
			t.Run(s.name+"/"+dl.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := newFakeBroker(dl.broker, "orders")
					cl := mq.NewClient(b)
					defer func() { _ = cl.Close() }()
					c := consume(t, cl, mq.ConsumerConfig{})
					publishN(t, cl, 2)
					type outcome struct {
						ctx, ack error
						took     time.Duration
					}
					var handlers atomic.Int32
					working := make(chan struct{})
					other := make(chan outcome, 1)
					begun := make(chan error, 1)
					done := make(chan error, 1)
					go func() {
						done <- c.Run(context.Background(), mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
							if handlers.Add(1) == 1 {
								close(working)
								start := time.Now()
								select {
								case <-time.After(10 * time.Second):
								case <-ctx.Done():
								}
								other <- outcome{ctx: ctx.Err(), ack: d.Ack(), took: time.Since(start)}
								return nil
							}
							<-working
							begun <- s.shutdown(ctx, cl, c)
							return d.Ack()
						}), mq.WithConcurrency(2), mq.WithDrainTimeout(time.Hour), dl.opt)
					}()
					if err := <-begun; err != nil {
						t.Errorf("Shutdown from inside the handler = %v, want nil", err)
					}
					o := <-other
					if o.ctx != nil || o.took != 10*time.Second {
						t.Errorf("the other handler's context ended with %v after %v, want it live for the handler's 10s of work", o.ctx, o.took)
					}
					if o.ack != nil {
						t.Errorf("the other handler's Ack = %v, want nil: the source closed under it", o.ack)
					}
					if err := <-done; !errors.Is(err, mq.ErrClosed) {
						t.Errorf("Run = %v, want ErrClosed", err)
					}
					if err := s.shutdown(context.Background(), cl, c); err != nil {
						t.Errorf("Shutdown afterwards = %v, want nil", err)
					}
					if counts := b.counts("orders", "billing"); counts.acked != 2 || counts.requeued != 0 || !counts.conserved() {
						t.Errorf("counts = %+v, want both messages acked once and never requeued", counts)
					}
				})
			})
		}
	}
}

// TestClientCloseWaitsForAShutdownBegunInsideAHandler is the client's half of
// a shutdown that a handler began and did not wait for. The client lists the
// consumer until that shutdown has closed the source, so a Close of the
// client waits for it, and the backend still closes last. Had the consumer
// been dropped from the list as the handler's Shutdown returned, the client
// would have closed the backend under a source still draining.
func TestClientCloseWaitsForAShutdownBegunInsideAHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newFakeBroker(fakeConfig{lease: -1}, "orders")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		begun := make(chan error, 1)
		acked := make(chan error, 1)
		done := make(chan error, 1)
		go func() {
			done <- c.Run(context.Background(), mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
				begun <- c.Shutdown(context.Background())
				time.Sleep(10 * time.Second)
				acked <- d.Ack()
				return nil
			}))
		}()
		if err := <-begun; err != nil {
			t.Fatalf("Shutdown from inside the handler = %v, want nil", err)
		}
		start := time.Now()
		if err := cl.Close(); err != nil {
			t.Errorf("the client's Close = %v, want nil", err)
		}
		if elapsed := time.Since(start); elapsed != 10*time.Second {
			t.Errorf("the client's Close returned after %v, want 10s, once the handler had finished", elapsed)
		}
		if err := <-acked; err != nil {
			t.Errorf("the handler's Ack = %v, want nil", err)
		}
		if err := <-done; !errors.Is(err, mq.ErrClosed) {
			t.Errorf("Run = %v, want ErrClosed", err)
		}
		log := b.eventLog()
		if source, backend := indexOfEvent(log, "source-close"), indexOfEvent(log, "backend-close"); source < 0 || backend < source {
			t.Errorf("the event log is %v, want the source closed before the backend", log)
		}
		if counts := b.counts("orders", "billing"); counts.acked != 1 || counts.requeued != 0 || !counts.conserved() {
			t.Errorf("counts = %+v, want the message acked once and never requeued", counts)
		}
	})
}

// TestCloseFromInsideAHandlerDoesNotWaitForTheShutdownItBegan is a handler
// that shuts down its own consumer and then closes it, or its client. A
// Close joins the shutdown already under way and waits for it, and that one
// waits for the handler, so the Close waited for itself: for the run's whole
// drain timeout, here an hour. The source then closed under the handler, its
// Ack was refused and the message it had processed was delivered again.
func TestCloseFromInsideAHandlerDoesNotWaitForTheShutdownItBegan(t *testing.T) {
	for _, s := range promptCloses {
		t.Run(s.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: -1}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				type outcome struct {
					shutdown, close, ack error
					took                 time.Duration
				}
				got := make(chan outcome, 1)
				done := make(chan error, 1)
				go func() {
					done <- c.Run(context.Background(), mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
						shutdown := c.Shutdown(ctx)
						start := time.Now()
						err := s.close(cl, c)
						took := time.Since(start)
						got <- outcome{shutdown: shutdown, close: err, ack: d.Ack(), took: took}
						return nil
					}), mq.WithDrainTimeout(time.Hour))
				}()
				o := <-got
				if o.shutdown != nil {
					t.Errorf("Shutdown from inside the handler = %v, want nil", o.shutdown)
				}
				if o.close != nil || o.took != 0 {
					t.Errorf("Close from inside the handler = %v after %v, want nil at once", o.close, o.took)
				}
				if o.ack != nil {
					t.Errorf("the handler's Ack = %v, want nil: the source closed under it", o.ack)
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
				if err := s.close(cl, c); err != nil {
					t.Errorf("Close afterwards = %v, want nil", err)
				}
				if counts := b.counts("orders", "billing"); counts.acked != 1 || counts.requeued != 0 || !counts.conserved() {
					t.Errorf("counts = %+v, want the message acked once and never requeued", counts)
				}
			})
		})
	}
}

// TestShutdownFromInsideAHandlerWaitsForAConsumerWithNoRunner is a handler
// that shuts down another consumer, one driven by Receive. That consumer has
// no handlers for its drain to wait for, so its Shutdown cannot be waiting
// for the caller, and it returns once the consumer's source is closed. It
// used to return at once, as it does for a consumer with a runner, with the
// source still open and the delivery the caller had received still counted
// in flight.
func TestShutdownFromInsideAHandlerWaitsForAConsumerWithNoRunner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newFakeBroker(fakeConfig{lease: -1}, "orders")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		c := consume(t, cl, mq.ConsumerConfig{})
		received := consume(t, cl, mq.ConsumerConfig{Subscription: "audit"})
		publishN(t, cl, 1)
		buf := make([]mq.Delivery, 1)
		if n, err := received.Receive(context.Background(), buf); n != 1 || err != nil {
			t.Fatalf("Receive = %d, %v, want the one message", n, err)
		}
		type outcome struct {
			shutdown error
			closed   bool
			inFlight int64
		}
		got := make(chan outcome, 1)
		done := make(chan error, 1)
		go func() {
			done <- c.Run(context.Background(), mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
				err := received.Shutdown(ctx)
				got <- outcome{
					shutdown: err,
					closed:   slices.Contains(b.eventLog(), "source-close"),
					inFlight: received.Stats().InFlight,
				}
				return d.Ack()
			}))
		}()
		o := <-got
		if o.shutdown != nil {
			t.Errorf("Shutdown of the other consumer = %v, want nil", o.shutdown)
		}
		if !o.closed || o.inFlight != 0 {
			t.Errorf("as Shutdown returned, the source was closed: %v, and InFlight was %d, want closed and 0", o.closed, o.inFlight)
		}
		if err := c.Shutdown(context.Background()); err != nil {
			t.Errorf("the running consumer's Shutdown = %v, want nil", err)
		}
		if err := <-done; !errors.Is(err, mq.ErrClosed) {
			t.Errorf("Run = %v, want ErrClosed", err)
		}
	})
}

// TestDrainFromInsideAHandlerReturnsAtOnce is Drain called from inside a
// handler. Drain waits for the handlers in flight and has no drain timeout of
// its own, so from inside one it waited for itself until its ctx ended, here
// a minute, and for ever under context.Background. From there it stops the
// run and returns, and Run returns once the calling handler has finished.
func TestDrainFromInsideAHandlerReturnsAtOnce(t *testing.T) {
	for _, run := range selfShuttingRuns {
		t.Run(run.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: -1}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				type outcome struct {
					drain, ack error
					took       time.Duration
				}
				got := make(chan outcome, 1)
				done := make(chan error, 1)
				go func() {
					done <- run.run(c, func(_ context.Context, d *mq.Delivery) {
						ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
						defer cancel()
						start := time.Now()
						err := c.Drain(ctx)
						took := time.Since(start)
						got <- outcome{drain: err, ack: d.Ack(), took: took}
					})
				}()
				o := <-got
				if o.drain != nil || o.took != 0 {
					t.Errorf("Drain from inside the handler = %v after %v, want nil at once", o.drain, o.took)
				}
				if o.ack != nil {
					t.Errorf("the handler's Ack = %v, want nil", o.ack)
				}
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Errorf("Run = %v, want the drain to have ended it", err)
				}
				if counts := b.counts("orders", "billing"); counts.acked != 1 || counts.requeued != 0 || !counts.conserved() {
					t.Errorf("counts = %+v, want the message acked once and never requeued", counts)
				}
			})
		})
	}
}

// --- the bound against a driver that ignores its context ------------------
//
// A graceful Shutdown waits for what is inside the driver, and a driver call
// is bounded only by the native client. The tests below are the shutdown's
// bound holding anyway: Shutdown returns at the run's drain timeout and
// reports it, and the close goes on behind it.

// heldAck is the fake broker with every acknowledgement held inside the
// driver until release is closed, whatever its context does: a native ack
// parked on a connection that has stopped answering.
type heldAck struct {
	*fakeBroker
	release chan struct{}
}

// OpenSource wraps the fake's source so that its acknowledgements are held.
func (b heldAck) OpenSource(ctx context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	src, err := b.fakeBroker.OpenSource(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return heldAckSource{Source: src, release: b.release}, nil
}

// heldAckSource is a fake source whose settler holds its acknowledgements.
type heldAckSource struct {
	mq.Source
	release chan struct{}
}

// Settler wraps the fake's settler.
func (s heldAckSource) Settler() mq.Settler {
	return heldAckSettler{Settler: s.Source.Settler(), release: s.release}
}

// heldAckSettler is a fake settler whose Ack does not honour its context.
type heldAckSettler struct {
	mq.Settler
	release chan struct{}
}

// Ack waits for the release and then acknowledges as the fake does, under a
// context of its own: the one it was given may have been cancelled
// meanwhile, and this driver does not look.
func (st heldAckSettler) Ack(_ context.Context, d *mq.DriverDelivery) error {
	<-st.release
	return st.Settler.Ack(context.Background(), d)
}

// deafFetch is the fake broker with a Fetch that does not honour its
// context: a native receive that returns with a delivery or when its source
// closes, and not when it is told to stop.
type deafFetch struct{ *fakeBroker }

// OpenSource wraps the fake's source so that its Fetch ignores its context.
func (b deafFetch) OpenSource(ctx context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	src, err := b.fakeBroker.OpenSource(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return deafSource{Source: src}, nil
}

// deafSource is a fake source whose Fetch does not honour its context.
type deafSource struct{ mq.Source }

// Fetch fetches as the fake does, under a context of its own.
func (s deafSource) Fetch(_ context.Context, dst []mq.DriverDelivery) (int, error) {
	return s.Source.Fetch(context.Background(), dst)
}

// TestShutdownReturnsAtItsBoundWhileAnAckIgnoresItsContext is the bound
// holding behind the drain: the runner's acknowledgement is parked in a
// driver that ignores its context, so the Committing barrier waits for it,
// and Shutdown returns at the run's drain timeout and reports it. The ack
// still lands once the driver lets it go, before the source closes. With no
// bound of the lifecycle's own, the barrier never reported itself and
// Shutdown waited as long as the driver did.
func TestShutdownReturnsAtItsBoundWhileAnAckIgnoresItsContext(t *testing.T) {
	for _, s := range drainingShutdowns {
		t.Run(s.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := heldAck{fakeBroker: newFakeBroker(fakeConfig{lease: -1}, "orders"), release: make(chan struct{})}
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				entered := make(chan struct{})
				done := make(chan error, 1)
				go func() {
					done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
						close(entered)
						return nil
					}), mq.WithDrainTimeout(time.Minute))
				}()
				<-entered
				// The driver lets the ack go long after any bound, so that a
				// Shutdown that waited for it says how long it waited.
				go func() {
					time.Sleep(10 * time.Minute)
					close(b.release)
				}()
				start := time.Now()
				err := s.shutdown(context.Background(), cl, c)
				if elapsed := time.Since(start); mq.CodeOf(err) != mq.CodeDeadlineExceeded || elapsed != time.Minute {
					t.Errorf("Shutdown = %v after %v, want the drain timeout reported at 1m0s", err, elapsed)
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
				if counts := b.counts("orders", "billing"); counts.acked != 1 || counts.requeued != 0 || !counts.conserved() {
					t.Errorf("counts = %+v, want the held ack landed before the source closed", counts)
				}
			})
		})
	}
}

// TestShutdownReturnsAtItsBoundWhileAFetchIgnoresItsContext is the bound
// holding in the drain itself: the runner's fetch is parked in a driver that
// ignores its context, on a subscription with nothing to deliver, so the
// fetch loop does not end when it is told to stop and only closing the source
// ends it. Shutdown returns at the run's drain timeout and reports it, and
// the close ends the fetch. With no bound of the lifecycle's own, the drain
// waited for a fetch loop that only the close could end, and the close came
// after the drain.
func TestShutdownReturnsAtItsBoundWhileAFetchIgnoresItsContext(t *testing.T) {
	for _, s := range drainingShutdowns {
		t.Run(s.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: -1}, "orders")
				cl := mq.NewClient(deafFetch{b})
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				done := make(chan error, 1)
				go func() {
					done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
						return nil
					}), mq.WithDrainTimeout(time.Minute))
				}()
				// The runner is parked in the driver's Fetch.
				synctest.Wait()
				// Long after any bound, another process publishes, which is
				// the one thing besides the close that ends the parked fetch,
				// so that a Shutdown that waited for it says how long it
				// waited.
				elsewhere := mq.NewClient(b)
				defer func() { _ = elsewhere.Close() }()
				woken := make(chan struct{})
				go func() {
					defer close(woken)
					time.Sleep(10 * time.Minute)
					_ = elsewhere.Publish(context.Background(), "orders", &mq.Message{ID: "wake", Body: []byte("b")})
				}()
				start := time.Now()
				err := s.shutdown(context.Background(), cl, c)
				if elapsed := time.Since(start); mq.CodeOf(err) != mq.CodeDeadlineExceeded || elapsed != time.Minute {
					t.Errorf("Shutdown = %v after %v, want the drain timeout reported at 1m0s", err, elapsed)
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
				<-woken
			})
		})
	}
}

// TestAShutdownJoiningOneUnderWayReturnsAtItsOwnBound is a graceful Shutdown
// that joins a shutdown another caller began with a longer bound. It waited
// for that shutdown's whole drain, whatever its own ctx said, because only a
// phase barrier outliving the bound of the caller that began the run released
// anyone early. A Client.Shutdown over a consumer already shutting down, from
// runner.Run's stop or from a handler, ran for the other caller's drain and
// closed the backend only then. The handler below holds its delivery for ten
// minutes under an hour's drain timeout, and the joining Shutdown has one
// second: it returns at that second and reports it, and the shutdown it
// joined goes on.
func TestAShutdownJoiningOneUnderWayReturnsAtItsOwnBound(t *testing.T) {
	cases := []struct {
		name string
		// begin starts the first shutdown, from inside the handler when
		// fromHandler is set; join is the bounded one.
		begin       func(c *mq.ConsumerHandle, hctx context.Context) error
		join        func(ctx context.Context, cl *mq.Client, c *mq.ConsumerHandle) error
		fromHandler bool
	}{
		{
			name:  "consumer Shutdown joining a consumer Shutdown",
			begin: func(c *mq.ConsumerHandle, _ context.Context) error { return c.Shutdown(context.Background()) },
			join:  func(ctx context.Context, _ *mq.Client, c *mq.ConsumerHandle) error { return c.Shutdown(ctx) },
		},
		{
			name:  "client Shutdown over a consumer already shutting down",
			begin: func(c *mq.ConsumerHandle, _ context.Context) error { return c.Shutdown(context.Background()) },
			join:  func(ctx context.Context, cl *mq.Client, _ *mq.ConsumerHandle) error { return cl.Shutdown(ctx) },
		},
		{
			name:        "client Shutdown over a consumer a handler began shutting down",
			begin:       func(c *mq.ConsumerHandle, hctx context.Context) error { return c.Shutdown(hctx) },
			join:        func(ctx context.Context, cl *mq.Client, _ *mq.ConsumerHandle) error { return cl.Shutdown(ctx) },
			fromHandler: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: -1}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				entered := make(chan struct{})
				begun := make(chan error, 1)
				done := make(chan error, 1)
				go func() {
					done <- c.Run(context.Background(), mq.HandlerFunc(func(hctx context.Context, d *mq.Delivery) error {
						if tc.fromHandler {
							begun <- tc.begin(c, hctx)
						}
						close(entered)
						time.Sleep(10 * time.Minute)
						return d.Ack()
					}), mq.WithDrainTimeout(time.Hour))
				}()
				<-entered
				if !tc.fromHandler {
					go func() { begun <- tc.begin(c, nil) }()
				}
				synctest.Wait()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				start := time.Now()
				err := tc.join(ctx, cl, c)
				if took := time.Since(start); took > time.Second || !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("the Shutdown with a 1s ctx returned %v after %v, want its own deadline at 1s: it waited for the other shutdown's drain", err, took)
				}
				// The shutdown it joined goes on, and ends with the drain.
				t.Logf("the shutdown it joined returned %v", <-begun)
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
			})
		})
	}
}

// TestClientShutdownOverAPublishersLongerShutdownReturnsAtItsBound is the
// publisher's half of TestAShutdownJoiningOneUnderWayReturnsAtItsOwnBound: the
// publisher's own Shutdown, with no deadline, is held in the driver's flush
// for ten minutes, and a Client.Shutdown with one second joins it as it shuts
// its publishers down. It waited the ten minutes and then reported the
// publisher's drain timeout, not its own.
func TestClientShutdownOverAPublishersLongerShutdownReturnsAtItsBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		cl := mq.NewClient(newHeldFlushBroker(entered, release))
		t.Cleanup(func() { _ = cl.Close() })
		p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Publish(context.Background(), &mq.Message{Body: []byte("m")}); err != nil {
			t.Fatal(err)
		}
		own := make(chan error, 1)
		go func() { own <- p.Shutdown(context.Background()) }()
		<-entered
		stop := make(chan struct{})
		defer close(stop)
		go func() {
			select {
			case <-time.After(10 * time.Minute):
			case <-stop:
			}
			close(release)
		}()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		err = cl.Shutdown(ctx)
		if took := time.Since(start); took > time.Second || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Client.Shutdown with a 1s ctx returned %v after %v, want its own deadline at 1s: it waited for the publisher's own Shutdown", err, took)
		}
		// The publisher's own Shutdown goes on until the driver's flush ends.
		t.Logf("the publisher's own Shutdown returned %v", <-own)
	})
}

// TestShutdownReturnsAtItsBoundBehindABatchParkedInTheConnection is rmq-2's
// parked write reached through the batching flusher, under a graceful
// Shutdown with one second. The flusher's send is parked in a write only the
// connection's close ends; neither its context nor the sink's Close does. A
// synchronous Publish parked the same way holds its admission ticket, so the
// StopAccept barrier reports itself at the bound and Shutdown returns there.
// The flusher sends outside any ticket, and the publisher's close step waited
// for it with no bound: Shutdown waited for as long as the broker held the
// write, and Client.Shutdown never reached BeginClose, the one call that ends
// it. Shutdown returns at its bound now, and the client's then tells the
// backend, which ends the write.
func TestShutdownReturnsAtItsBoundBehindABatchParkedInTheConnection(t *testing.T) {
	for _, of := range []string{"client", "publisher"} {
		t.Run(of, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := newParkedConn()
				defer conn.close()
				cl := mq.NewClient(&beginClosingBackend{newParkedConnBackend(conn)})
				p, err := cl.Publisher(context.Background(), mq.PublisherConfig{
					Topic:    "orders",
					Batching: mq.BatchingConfig{MaxMessages: 1},
				})
				if err != nil {
					t.Fatalf("opening the publisher: %v", err)
				}
				results := make(chan mq.PublishResult, 1)
				if err := p.PublishAsync(context.Background(), &mq.Message{Body: []byte("x")}, func(r mq.PublishResult) { results <- r }); err != nil {
					t.Fatalf("PublishAsync = %v", err)
				}
				<-conn.entered
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				done := make(chan error, 1)
				start := time.Now()
				go func() {
					if of == "client" {
						done <- cl.Shutdown(ctx)
						return
					}
					done <- p.Shutdown(ctx)
				}()
				time.Sleep(10 * time.Minute)
				select {
				case err := <-done:
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("%s Shutdown = %v, want its own deadline", of, err)
					}
				default:
					t.Errorf("%s Shutdown with a 1s ctx is still waiting after %v, behind a batch parked in the connection; events so far %v",
						of, time.Since(start), conn.events())
					conn.close() // the broker reads again
					t.Logf("it returned %v only once the write was released", <-done)
				}
				want := []string{"sink-close"}
				if of == "client" {
					// The client's Shutdown told the backend, which ended the
					// parked write, and then closed it.
					want = []string{"sink-close", "begin-close", "backend-close"}
				}
				if got := conn.events(); !slices.Equal(got, want) {
					t.Errorf("events = %v, want %v", got, want)
				}
				conn.close()
				if r := <-results; !mq.IsAmbiguous(r.Err) {
					t.Errorf("the parked publication's outcome = %v, want the ambiguous outcome of a write the connection's close ended", r.Err)
				}
				_ = cl.Close()
			})
		})
	}
}

// TestClientCloseClosesAPublisherItsShutdownLeftClosing is
// TestTheBackendClosesAfterAShutdownAJoinerLeftGoing for a publisher. Its own
// Shutdown, with no deadline, is held in the driver's flush, and a second
// Shutdown with one second returns at that second. That Shutdown dropped the
// publisher from the client's list as it returned, so a Client.Close after it
// neither closed the publisher nor waited for it, and closed the backend
// under its open sink. The publisher's sink is closed by the time
// Client.Close returns now.
func TestClientCloseClosesAPublisherItsShutdownLeftClosing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		b := newHeldFlushBroker(entered, make(chan struct{}))
		cl := mq.NewClient(b)
		p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Publish(context.Background(), &mq.Message{Body: []byte("m")}); err != nil {
			t.Fatal(err)
		}
		own := make(chan error, 1)
		go func() { own <- p.Shutdown(context.Background()) }()
		<-entered
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := p.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the joining Shutdown = %v, want its own deadline", err)
		}
		_ = cl.Close()
		b.mu.Lock()
		sink, _ := b.sink.(*heldFlushSink)
		b.mu.Unlock()
		select {
		case <-sink.closing:
		default:
			t.Error("Client.Close returned with the publisher's sink still open: the backend closed under it")
		}
		t.Logf("the publisher's own Shutdown returned %v", <-own)
	})
}

// TestASecondClientShutdownDuringTheDrainIsBoundedLikeTheFirst: a client's
// Shutdown is bounded by the longest drain timeout of its consumers' runs, and
// a second one that joins it once the drain has begun is bounded the same
// way. The drain takes the consumers off the client's list, and the second
// Shutdown, finding none, was bounded by DefaultDrainTimeout: it reported the
// drain deadline at 30s while the run's five minutes still had a handler to
// wait for.
func TestASecondClientShutdownDuringTheDrainIsBoundedLikeTheFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newFakeBroker(fakeConfig{lease: -1}, "orders")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		entered := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				close(entered)
				time.Sleep(2 * time.Minute)
				return nil
			}), mq.WithDrainTimeout(5*time.Minute))
		}()
		<-entered
		first := make(chan error, 1)
		go func() { first <- cl.Shutdown(context.Background()) }()
		synctest.Wait()
		start := time.Now()
		err := cl.Shutdown(context.Background())
		if took := time.Since(start); took != 2*time.Minute || err != nil {
			t.Errorf("the second Client.Shutdown = %v after %v, want nil once the handler finished at 2m0s, within the run's drain timeout", err, took)
		}
		if err := <-first; err != nil {
			t.Errorf("the first Client.Shutdown = %v, want nil", err)
		}
		if err := <-done; !errors.Is(err, mq.ErrClosed) {
			t.Errorf("Run = %v, want ErrClosed", err)
		}
	})
}

// TestTheBackendClosesAfterAShutdownAJoinerLeftGoing is the other half of
// TestAShutdownJoiningOneUnderWayReturnsAtItsOwnBound: the joining Shutdown
// returns at its own bound, and the backend still closes last. A consumer's
// shutdown is begun with an hour's drain while its handler holds a delivery
// for ten minutes, and then, with one second, either the consumer's own
// Shutdown and a Client.Close after it, the usual pair of defers, or a
// Client.Shutdown. Both closed the backend under the consumer still draining
// once the joining Shutdown returned early: the consumer's Shutdown dropped
// it from the client's list, so Client.Close neither closed it nor waited for
// it, and Client.Shutdown closed the backend at its bound. The handler's
// settlement, the requeue and the source's close then reached a closed
// connection.
func TestTheBackendClosesAfterAShutdownAJoinerLeftGoing(t *testing.T) {
	for _, name := range []string{"consumer Shutdown then Client.Close", "Client.Shutdown"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: -1}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				entered := make(chan struct{})
				acked := make(chan error, 1)
				done := make(chan error, 1)
				go func() {
					done <- c.Run(context.Background(), mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
						close(entered)
						time.Sleep(10 * time.Minute)
						acked <- d.Ack()
						return nil
					}), mq.WithDrainTimeout(time.Hour))
				}()
				<-entered
				first := make(chan error, 1)
				go func() { first <- c.Shutdown(context.Background()) }()
				synctest.Wait()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				start := time.Now()
				if name == "Client.Shutdown" {
					err := cl.Shutdown(ctx)
					if took := time.Since(start); took != time.Second || !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("Client.Shutdown = %v after %v, want its own deadline at 1s", err, took)
					}
					// The consumer drains on under the first shutdown, over a
					// backend that is still open.
					if err := <-acked; err != nil {
						t.Errorf("the handler's Ack after the joining Shutdown returned = %v, want nil", err)
					}
				} else {
					err := c.Shutdown(ctx)
					if took := time.Since(start); took != time.Second || !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("the consumer's Shutdown = %v after %v, want its own deadline at 1s", err, took)
					}
					// Close cuts the handler short and waits for the consumer.
					if err := cl.Close(); err != nil {
						t.Errorf("Client.Close = %v, want nil", err)
					}
					t.Logf("the handler's Ack after Close = %v", <-acked)
				}
				t.Logf("the first Shutdown = %v", <-first)
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
				// Close waits for the client's close to finish. After the
				// Shutdown it reports that run's outcome, the bound that cut it.
				if err := cl.Close(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Client.Close = %v, want nil or the Shutdown's deadline", err)
				}
				log := b.eventLog()
				if src, backend := indexOfEvent(log, "source-close"), indexOfEvent(log, "backend-close"); src < 0 || backend < src {
					t.Errorf("events %v: the backend closed before the consumer's source", log)
				}
				if counts := b.counts("orders", "billing"); !counts.conserved() {
					t.Errorf("counts = %+v, want every message accounted for", counts)
				}
			})
		})
	}
}

// TestTheBackendClosesUnderAHandleStuckPastItsBound is the limit of
// TestTheBackendClosesAfterAShutdownAJoinerLeftGoing: the client waits before
// its backend's close for a handle still closing, but not for one stuck on an
// operation only that close ends. A synchronous Publish is parked in a write
// the broker has stopped reading, on a backend that has no BeginClose (every
// driver but RabbitMQ), and the broker reads again only after ten minutes.
// Client.Shutdown with one second returns at that second, as the publisher's
// StopAccept barrier reports itself. Its close then waited for the publisher
// before closing the backend, the one thing that ends the write, so a
// Client.Close after it, the usual deferred one, waited for the broker.
func TestTheBackendClosesUnderAHandleStuckPastItsBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := newParkedConn()
		cl := mq.NewClient(newParkedConnBackend(conn))
		p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"})
		if err != nil {
			t.Fatal(err)
		}
		published := make(chan error, 1)
		go func() { published <- p.Publish(context.Background(), &mq.Message{Body: []byte("x")}) }()
		<-conn.entered
		stop := make(chan struct{})
		defer close(stop)
		go func() {
			select {
			case <-time.After(10 * time.Minute): // the broker reads again
			case <-stop:
			}
			conn.close()
		}()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		if err := cl.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Client.Shutdown = %v, want its own deadline", err)
		}
		if took := time.Since(start); took != time.Second {
			t.Errorf("Client.Shutdown returned after %v, want 1s", took)
		}
		if err := cl.Close(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Client.Close after the Shutdown = %v, want nil or the Shutdown's deadline", err)
		}
		if took := time.Since(start); took != time.Second {
			t.Errorf("Client.Close after the Shutdown returned %v after it began, want at once: the backend's close, which ends the write, waited for the publisher whose write only it ends; events %v", took, conn.events())
		}
		// The publisher's Interrupt step closes its sink on the publisher's
		// own goroutine, after the stuck report that lets the client's close go
		// on, so the backend may close first, and the sink's close may even
		// come after Client.Close has returned. Either order ends the write.
		synctest.Wait()
		if got := conn.events(); len(got) != 2 || !slices.Contains(got, "sink-close") || !slices.Contains(got, "backend-close") {
			t.Errorf("events = %v, want sink-close and backend-close, once each", got)
		}
		if err := <-published; !mq.IsAmbiguous(err) {
			t.Errorf("the parked Publish = %v, want the ambiguous outcome of a write the connection's close ended", err)
		}
	})
}

// connHeldAck is heldAck on a connection that the backend's close ends: an
// acknowledgement parked on a connection that has stopped answering returns
// when the broker answers again (release) or when the connection closes,
// which Backend.Close does, whatever its context says. entered hears each
// acknowledgement as it parks.
type connHeldAck struct {
	*fakeBroker
	release chan struct{}
	entered chan struct{}
	gone    chan struct{}
	once    sync.Once
}

func newConnHeldAck(topics ...string) *connHeldAck {
	return &connHeldAck{
		fakeBroker: newFakeBroker(fakeConfig{lease: -1}, topics...),
		release:    make(chan struct{}),
		entered:    make(chan struct{}, 1),
		gone:       make(chan struct{}),
	}
}

// OpenSource wraps the fake's source so that its acknowledgements park.
func (b *connHeldAck) OpenSource(ctx context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	src, err := b.fakeBroker.OpenSource(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return connHeldAckSource{Source: src, b: b}, nil
}

// Close closes the connection, which ends a parked acknowledgement.
func (b *connHeldAck) Close() error {
	b.once.Do(func() { close(b.gone) })
	return b.fakeBroker.Close()
}

// connHeldAckSource is a fake source whose settler parks its acknowledgements.
type connHeldAckSource struct {
	mq.Source
	b *connHeldAck
}

// Settler wraps the fake's settler.
func (s connHeldAckSource) Settler() mq.Settler {
	return connHeldAckSettler{Settler: s.Source.Settler(), b: s.b}
}

// connHeldAckSettler is a fake settler whose Ack does not honour its context.
type connHeldAckSettler struct {
	mq.Settler
	b *connHeldAck
}

// Ack parks until the broker answers or the connection closes. An ack the
// connection's close ended may or may not have reached the broker.
func (st connHeldAckSettler) Ack(_ context.Context, d *mq.DriverDelivery) error {
	select {
	case st.b.entered <- struct{}{}:
	default:
	}
	select {
	case <-st.b.gone:
		return &mq.OpError{Operation: mq.OpAck, Code: mq.CodeSettlementUnknown, Ambiguous: true, Err: mq.ErrClosed}
	case <-st.b.release:
		return st.Settler.Ack(context.Background(), d)
	}
}

// TestClientCloseClosesTheBackendUnderAHandleStuckPastItsOwnBound is
// TestTheBackendClosesUnderAHandleStuckPastItsBound for a handle's own
// Shutdown. A synchronous Publish parked in a write the broker has stopped
// reading, or the runner's acknowledgement parked on a connection that has
// stopped answering, on a backend without BeginClose, holds the handle's
// shutdown past its bound, and only the backend's close ends it. The handle's
// Shutdown with one second returns at that second, as runner.Run's stop and a
// deferred Shutdown do, and the handle stays listed because its close is not
// done. Client.Close, the usual one after it, then closed that handle first
// and waited for it, and so for the operation only the backend's close that
// came next could end: it waited for the broker. It now closes the backend
// under a handle once that handle's own bound has passed, as Client.Shutdown
// does, including when the handle's Shutdown is still waiting as Client.Close
// begins.
func TestClientCloseClosesTheBackendUnderAHandleStuckPastItsOwnBound(t *testing.T) {
	parkPublish := func(t *testing.T) (*mq.Client, *mq.PublisherHandle, *parkedConn, chan error) {
		t.Helper()
		conn := newParkedConn()
		cl := mq.NewClient(newParkedConnBackend(conn))
		p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders"})
		if err != nil {
			t.Fatal(err)
		}
		published := make(chan error, 1)
		go func() { published <- p.Publish(context.Background(), &mq.Message{Body: []byte("x")}) }()
		<-conn.entered
		// The broker reads again after ten minutes, so that a Close that
		// waited for it says how long it waited.
		stop := make(chan struct{})
		t.Cleanup(func() { close(stop) })
		go func() {
			select {
			case <-time.After(10 * time.Minute):
			case <-stop:
			}
			conn.close()
		}()
		return cl, p, conn, published
	}

	t.Run("publisher Shutdown then Client.Close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cl, p, conn, published := parkPublish(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			start := time.Now()
			if err := p.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("PublisherHandle.Shutdown = %v, want its own deadline", err)
			}
			// The publisher's Interrupt step closes its sink after the report
			// that released its Shutdown, maybe on another P after the
			// Shutdown has returned. Without this wait, Client.Close closed
			// the backend first in about 1 in 7500 runs. Either order ends
			// the write, but the events below are read in this one.
			synctest.Wait()
			if err := cl.Close(); err != nil {
				t.Errorf("Client.Close = %v, want nil", err)
			}
			if took := time.Since(start); took != time.Second {
				t.Errorf("Client.Close after the publisher's Shutdown returned %v after it began, want at once at 1s: "+
					"it waited for the publisher, whose write only the backend's close ends; events %v", took, conn.events())
			}
			if got, want := conn.events(), []string{"sink-close", "backend-close"}; !slices.Equal(got, want) {
				t.Errorf("events = %v, want %v", got, want)
			}
			if err := <-published; !mq.IsAmbiguous(err) {
				t.Errorf("the parked Publish = %v, want the ambiguous outcome of a write the connection's close ended", err)
			}
		})
	})

	t.Run("Client.Close during the publisher's Shutdown", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cl, p, conn, published := parkPublish(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			start := time.Now()
			own := make(chan error, 1)
			go func() { own <- p.Shutdown(ctx) }()
			synctest.Wait()
			if err := cl.Close(); err != nil {
				t.Errorf("Client.Close = %v, want nil", err)
			}
			if took := time.Since(start); took != time.Second {
				t.Errorf("Client.Close during the publisher's Shutdown returned after %v, want 1s, as the publisher's bound passed: "+
					"it waited for the write only the backend's close ends; events %v", took, conn.events())
			}
			if err := <-own; !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("PublisherHandle.Shutdown = %v, want its own deadline", err)
			}
			if err := <-published; !mq.IsAmbiguous(err) {
				t.Errorf("the parked Publish = %v, want the ambiguous outcome of a write the connection's close ended", err)
			}
		})
	})

	// The consumer's shapes: its own Shutdown, as runner.Run's stop, and the
	// client's, whose drain now waits for a consumer before its publishers
	// close, and must not wait for one stuck on an ack only the backend's
	// close ends.
	for _, s := range drainingShutdowns {
		t.Run(s.name+" Shutdown then Client.Close", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newConnHeldAck("orders")
				cl := mq.NewClient(b)
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				done := make(chan error, 1)
				go func() {
					done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
						return nil
					}), mq.WithDrainTimeout(time.Hour))
				}()
				<-b.entered // the runner's ack is parked on the connection
				stop := make(chan struct{})
				defer close(stop)
				go func() {
					select {
					case <-time.After(10 * time.Minute): // the broker answers again
					case <-stop:
					}
					close(b.release)
				}()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				start := time.Now()
				if err := s.shutdown(ctx, cl, c); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("%s Shutdown = %v, want its own deadline", s.name, err)
				}
				if err := cl.Close(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Client.Close = %v, want nil or the client's Shutdown's deadline", err)
				}
				if took := time.Since(start); took != time.Second {
					t.Errorf("Client.Close after the %s Shutdown returned %v after it began, want at once at 1s: "+
						"it waited for the consumer, whose ack only the backend's close ends; events %v", s.name, took, b.eventLog())
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
				synctest.Wait()
				if counts := b.counts("orders", "billing"); !counts.conserved() {
					t.Errorf("counts = %+v, want every message accounted for", counts)
				}
			})
		})
	}
}

// TestClientShutdownKeepsItsPublishersOpenForADrainItLeftGoing is the
// publishers' half of TestTheBackendClosesAfterAShutdownAJoinerLeftGoing. A
// consumer's shutdown is begun with an hour's drain while its handler holds a
// delivery for ten minutes, then publishes downstream and dead-letters the
// delivery. Client.Shutdown with one second returns at that second, leaving
// the consumer draining under the hour. It then shut down every publisher,
// the handler's and the runner's dead-letter publisher among them, while the
// handler was still running: the handler's publication failed with ErrClosed,
// and the dead-letter route was refused, so the delivery went back to the
// broker instead. The publishers now close once that consumer has finished.
func TestClientShutdownKeepsItsPublishersOpenForADrainItLeftGoing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newFakeBroker(fakeConfig{lease: -1}, "orders", "out", "dead")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		out, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "out"})
		if err != nil {
			t.Fatal(err)
		}
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		entered := make(chan struct{})
		published := make(chan error, 1)
		done := make(chan error, 1)
		go func() {
			done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				close(entered)
				time.Sleep(10 * time.Minute)
				published <- out.Publish(context.Background(), &mq.Message{Body: []byte("downstream")})
				return mq.DeadLetter(errors.New("poison"))
			}), mq.WithDrainTimeout(time.Hour), mq.WithDeadLetter("dead"))
		}()
		<-entered
		first := make(chan error, 1)
		go func() { first <- c.Shutdown(context.Background()) }()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		err = cl.Shutdown(ctx)
		if took := time.Since(start); took != time.Second || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Client.Shutdown = %v after %v, want its own deadline at 1s", err, took)
		}
		if err := <-published; err != nil {
			t.Errorf("the draining handler's Publish = %v, want nil: the client shut its publishers down under a handler still draining", err)
		}
		if err := <-first; err != nil {
			t.Errorf("the consumer's own Shutdown = %v, want nil", err)
		}
		if err := <-done; !errors.Is(err, mq.ErrClosed) {
			t.Errorf("Run = %v, want ErrClosed", err)
		}
		if st := c.Stats(); st.DeadLetterPublished != 1 || st.DeadLetterFailures != 0 {
			t.Errorf("DeadLetterPublished = %d, DeadLetterFailures = %d, want 1 and 0: the dead-letter publisher was closed under the draining handler",
				st.DeadLetterPublished, st.DeadLetterFailures)
		}
		if counts := b.counts("orders", "billing"); counts.acked != 1 || !counts.conserved() {
			t.Errorf("counts = %+v, want the dead-lettered original acked", counts)
		}
	})
}

// parkedOutBroker is the fake broker with every publication to "out" parked
// in a write the broker has stopped reading, until the connection closes,
// which Backend.Close does. It has no BeginClose, as every driver but
// RabbitMQ.
type parkedOutBroker struct {
	*fakeBroker
	conn *parkedConn
}

// OpenSink parks the publications to "out" on the connection.
func (b *parkedOutBroker) OpenSink(ctx context.Context, cfg mq.SinkConfig) (mq.Sink, error) {
	if cfg.Topic == "out" {
		return &parkedConnSink{conn: b.conn}, nil
	}
	return b.fakeBroker.OpenSink(ctx, cfg)
}

// Close closes the connection, which ends a parked write.
func (b *parkedOutBroker) Close() error {
	b.conn.event("backend-close")
	b.conn.close()
	return b.fakeBroker.Close()
}

// drainOutBatch opens n batching publishers on "out", whose Linger is an
// hour, so that only a flush sends what they hold, and a consumer whose
// handler, at after into its delivery, publishes asynchronously through each
// of them and then holds the delivery until hold. The run's drain timeout is
// an hour. result hears each publication's outcome, or its refusal at
// admission.
func drainOutBatch(t *testing.T, cl *mq.Client, n int, after, hold time.Duration) (c *mq.ConsumerHandle, result, done chan error) {
	t.Helper()
	outs := make([]*mq.PublisherHandle, n)
	for i := range outs {
		out, err := cl.Publisher(context.Background(), mq.PublisherConfig{
			Topic:    "out",
			Batching: mq.BatchingConfig{MaxMessages: 100, Linger: time.Hour},
		})
		if err != nil {
			t.Fatal(err)
		}
		outs[i] = out
	}
	c = consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	entered := make(chan struct{})
	result = make(chan error, n)
	done = make(chan error, 1)
	go func() {
		done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			close(entered)
			time.Sleep(after)
			for _, out := range outs {
				if err := out.PublishAsync(context.Background(), &mq.Message{Body: []byte("downstream")},
					func(r mq.PublishResult) { result <- r.Err }); err != nil {
					result <- fmt.Errorf("refused at admission: %w", err)
				}
			}
			time.Sleep(hold - after)
			return nil
		}), mq.WithDrainTimeout(time.Hour))
	}()
	<-entered
	return c, result, done
}

// TestClientShutdownGivesThePublishersABoundOfTheirOwnBehindADrainItWaitedOut
// follows TestClientShutdownKeepsItsPublishersOpenForADrainItLeftGoing to the
// end. A consumer's shutdown is begun with an hour's drain while its handler
// holds a delivery for ten minutes and then publishes asynchronously into a
// batch that only a flush sends. Client.Shutdown with one second returns at
// that second, and the publishers stay open for the handler. Their own
// Shutdown, after the consumer had finished, then ran under the client's
// bound, which had long passed: the flush was cut at once, and the batch the
// handler had seen admitted failed with ErrClosed in its callback. The
// publishers now get a bound of their own there, DefaultDrainTimeout, so the
// batch is sent; and a write the broker is not reading holds a Close joined
// behind the shutdown only until that bound, when the publisher reports
// itself stuck and the backend closes under it.
func TestClientShutdownGivesThePublishersABoundOfTheirOwnBehindADrainItWaitedOut(t *testing.T) {
	t.Run("the draining handler's last batch is sent", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := newFakeBroker(fakeConfig{lease: -1}, "orders", "out")
			cl := mq.NewClient(b)
			defer func() { _ = cl.Close() }()
			c, result, done := drainOutBatch(t, cl, 1, 10*time.Minute, 10*time.Minute)
			first := make(chan error, 1)
			go func() { first <- c.Shutdown(context.Background()) }()
			synctest.Wait()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			start := time.Now()
			err := cl.Shutdown(ctx)
			if took := time.Since(start); took != time.Second || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Client.Shutdown = %v after %v, want its own deadline at 1s", err, took)
			}
			if err := <-result; err != nil {
				t.Errorf("the draining handler's PublishAsync reported %v, want nil: the publishers' flush behind the drain was cut by a bound that had already passed", err)
			}
			if err := <-first; err != nil {
				t.Errorf("the consumer's own Shutdown = %v, want nil", err)
			}
			if err := <-done; !errors.Is(err, mq.ErrClosed) {
				t.Errorf("Run = %v, want ErrClosed", err)
			}
		})
	})

	// With a write parked in each of several publishers' flushes, their
	// bounds run side by side: a Close joined behind the shutdown waits one
	// bound, not one per publisher. Shut down one after another, each
	// publisher's bound began only once the one before had reported itself
	// stuck, and the Close waited 30 seconds more for each.
	for _, n := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("writes parked in %d publishers' flushes are closed under at their bound", n), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := newParkedConn()
				cl := mq.NewClient(&parkedOutBroker{fakeBroker: newFakeBroker(fakeConfig{lease: -1}, "orders"), conn: conn})
				c, result, done := drainOutBatch(t, cl, n, 10*time.Minute, 10*time.Minute)
				// The broker reads again only after an hour.
				stop := make(chan struct{})
				defer close(stop)
				go func() {
					select {
					case <-time.After(time.Hour):
					case <-stop:
					}
					conn.close()
				}()
				first := make(chan error, 1)
				go func() { first <- c.Shutdown(context.Background()) }()
				synctest.Wait()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				start := time.Now()
				err := cl.Shutdown(ctx)
				if took := time.Since(start); took != time.Second || !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Client.Shutdown = %v after %v, want its own deadline at 1s", err, took)
				}
				_ = cl.Close()
				if took, want := time.Since(start), 10*time.Minute+mq.DefaultDrainTimeout; took != want {
					t.Errorf("Client.Close joined behind the Shutdown returned %v after it began, want %v: the handler's ten minutes, then the publishers' own bound, once for all of them, for the writes parked in their flushes; events %v",
						took, want, conn.events())
				}
				want := append(slices.Repeat([]string{"sink-close"}, n), "backend-close")
				if got := conn.events(); !slices.Equal(got, want) {
					t.Errorf("events = %v, want %v", got, want)
				}
				for range n {
					if err := <-result; !mq.IsAmbiguous(err) {
						t.Errorf("a parked batch's PublishAsync reported %v, want the ambiguous outcome of a write the connection's close ended", err)
					}
				}
				if err := <-first; err != nil {
					t.Errorf("the consumer's own Shutdown = %v, want nil", err)
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
			})
		})
	}

	// The other caller's drain ends at the very instant the client's bound
	// passes, so the client's wait may end either way. Shutdown must return
	// at its bound whichever it is: the publishers get their own bound only
	// once the wait has reported this one, which has released Shutdown's
	// caller. Taken from the context having ended instead, a drain that
	// finished first held Shutdown for the publishers' bound as well.
	t.Run("a drain that ends as the bound passes", func(t *testing.T) {
		const rounds = 50
		sent := 0
		for round := range rounds {
			synctest.Test(t, func(t *testing.T) {
				conn := newParkedConn()
				cl := mq.NewClient(&parkedOutBroker{fakeBroker: newFakeBroker(fakeConfig{lease: -1}, "orders"), conn: conn})
				c, result, done := drainOutBatch(t, cl, 1, time.Second, time.Second)
				stop := make(chan struct{})
				defer close(stop)
				go func() {
					select {
					case <-time.After(time.Hour): // the broker reads again
					case <-stop:
					}
					conn.close()
				}()
				first := make(chan error, 1)
				go func() { first <- c.Shutdown(context.Background()) }()
				synctest.Wait()
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				start := time.Now()
				err := cl.Shutdown(ctx)
				if took := time.Since(start); took != time.Second {
					t.Errorf("round %d: Client.Shutdown = %v after %v, want it at its bound, 1s", round, err, took)
				}
				_ = cl.Close()
				// The batch's outcome is the race's: sent, and ended by the
				// connection's close, or cut before it was sent.
				if mq.IsAmbiguous(<-result) {
					sent++
				}
				if err := <-first; err != nil {
					t.Errorf("round %d: the consumer's own Shutdown = %v, want nil", round, err)
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("round %d: Run = %v, want ErrClosed", round, err)
				}
			})
		}
		t.Logf("the batch was sent, and its write ended by the connection's close, in %d of %d rounds", sent, rounds)
	})
}

// TestClientShutdownKeepsItsBoundForThePublishersAfterItsOwnDrain is the
// limit of TestClientShutdownGivesThePublishersABoundOfTheirOwnBehindADrainItWaitedOut:
// a drain the client's own Shutdown used its bound up on keeps that bound for
// the publishers, because its handlers were cut there. A handler publishes
// asynchronously into a batch half a second into Client.Shutdown(1s) and then
// ignores its context. The batch's write parks in a connection the broker is
// not reading. The publishers' flush is cut at the bound, the publisher
// reports itself stuck and the backend closes under it, so a Close after the
// Shutdown returns at that second and not 30 seconds later.
func TestClientShutdownKeepsItsBoundForThePublishersAfterItsOwnDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := newParkedConn()
		cl := mq.NewClient(&parkedOutBroker{fakeBroker: newFakeBroker(fakeConfig{lease: -1}, "orders"), conn: conn})
		_, _, done := drainOutBatch(t, cl, 1, 500*time.Millisecond, 10*time.Minute)
		stop := make(chan struct{})
		defer close(stop)
		go func() {
			select {
			case <-time.After(time.Hour): // the broker reads again
			case <-stop:
			}
			conn.close()
		}()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		err := cl.Shutdown(ctx)
		if took := time.Since(start); took != time.Second || err == nil {
			t.Errorf("Client.Shutdown = %v after %v, want its bound reported at 1s", err, took)
		}
		_ = cl.Close()
		if took := time.Since(start); took != time.Second {
			t.Errorf("Client.Close after the Shutdown returned %v after it began, want at once at 1s: the publishers' flush after the client's own drain had a bound of its own; events %v",
				took, conn.events())
		}
		t.Logf("Run = %v", <-done)
	})
}

// closingConnHeldAck is connHeldAck with the ClosingBackend step: BeginClose
// closes the connection, as RabbitMQ's does under a resource alarm, which
// ends a parked acknowledgement.
type closingConnHeldAck struct{ *connHeldAck }

func (b closingConnHeldAck) BeginClose() {
	b.event("begin-close")
	b.once.Do(func() { close(b.gone) })
}

// closingParkedOutBroker is parkedOutBroker with the ClosingBackend step:
// BeginClose closes the connection, which ends a parked write.
type closingParkedOutBroker struct{ *parkedOutBroker }

func (b closingParkedOutBroker) BeginClose() {
	b.conn.event("begin-close")
	b.conn.close()
}

// TestClientShutdownTellsAClosingBackendBehindAHandlesOwnPromptClose: a
// handle whose own prompt Close is under way, or arrives while the client
// waits, has an acknowledgement or a write parked on a connection only the
// backend's BeginClose ends, as on RabbitMQ under a resource alarm, and the
// broker answers again only after ten minutes or an hour. Client.Shutdown(1s)
// returns at its bound. It then waited for that handle before it told the
// backend: for a consumer, because it keeps the publishers open for a drain
// another caller began, and for a publisher, behind such a drain, because it
// gives the publishers a bound of their own there. A prompt close never
// reports itself stuck, so the Close joined behind the Shutdown waited for
// the broker. A prompt close has no drain to keep the publishers open for and
// no flush the client owes, so the backend is now told first, which ends the
// operation, and the Close returns. v1.1.2 did the same.
func TestClientShutdownTellsAClosingBackendBehindAHandlesOwnPromptClose(t *testing.T) {
	// answersAfter has the broker answer again after d.
	answersAfter := func(t *testing.T, d time.Duration, answer func()) {
		stop := make(chan struct{})
		t.Cleanup(func() { close(stop) })
		go func() {
			select {
			case <-time.After(d):
			case <-stop:
			}
			answer()
		}()
	}
	// shutdownThenClose runs Client.Shutdown(1s), which must return its
	// deadline at 1s, then starts during, if any, and the Client.Close joined
	// behind the Shutdown. It returns how long after the Shutdown began that
	// Close returned.
	shutdownThenClose := func(t *testing.T, cl *mq.Client, during func()) time.Duration {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		err := cl.Shutdown(ctx)
		if took := time.Since(start); took != time.Second || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Client.Shutdown = %v after %v, want its own deadline at 1s", err, took)
		}
		if during != nil {
			go during()
		}
		_ = cl.Close()
		return time.Since(start)
	}

	t.Run("a consumer's own Close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b := closingConnHeldAck{newConnHeldAck("orders")}
			cl := mq.NewClient(b)
			c := consume(t, cl, mq.ConsumerConfig{})
			publishN(t, cl, 1)
			d := receiveOne(t, c)
			acked := make(chan error, 1)
			go func() { acked <- d.Ack() }()
			<-b.entered // the ack is parked on the connection
			answersAfter(t, 10*time.Minute, func() { close(b.release) })
			own := make(chan error, 1)
			go func() { own <- c.Close() }() // a deferred consumer Close, say
			synctest.Wait()
			if took := shutdownThenClose(t, cl, nil); took != time.Second {
				t.Errorf("Client.Close joined behind the Shutdown returned %v after it began, want at once at 1s: "+
					"the backend was told only once the consumer's own prompt Close had finished, and only its BeginClose "+
					"ends the ack that Close waits for; events %v", took, b.eventLog())
			}
			if log := b.eventLog(); indexOfEvent(log, "begin-close") < 0 || indexOfEvent(log, "begin-close") > indexOfEvent(log, "backend-close") {
				t.Errorf("events %v, want begin-close before backend-close", log)
			}
			if err := <-acked; !mq.IsAmbiguous(err) {
				t.Errorf("the parked Ack = %v, want the ambiguous outcome of an ack the connection's close ended", err)
			}
			t.Logf("the consumer's Close = %v", <-own)
		})
	})

	// The runner's ack is parked under a drain another caller began with an
	// hour, runner.Run's stop say, and a Close cuts that drain short: before
	// the client's Shutdown comes to the consumer, or while the client waits
	// for it.
	for _, late := range []bool{false, true} {
		name := "a Close that cut short another caller's drain"
		if late {
			name = "a Close that cuts it short while the client waits"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := closingConnHeldAck{newConnHeldAck("orders")}
				cl := mq.NewClient(b)
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				done := make(chan error, 1)
				go func() {
					done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
						return nil
					}), mq.WithDrainTimeout(time.Hour))
				}()
				<-b.entered // the runner's ack is parked on the connection
				answersAfter(t, 10*time.Minute, func() { close(b.release) })
				first := make(chan error, 1)
				go func() {
					ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
					defer cancel()
					first <- c.Shutdown(ctx)
				}()
				own := make(chan error, 1)
				closeIt := func() { own <- c.Close() }
				var during func()
				want := time.Second
				if late {
					want = 5 * time.Minute
					during = func() {
						time.Sleep(want - time.Second)
						closeIt()
					}
				} else {
					go closeIt()
				}
				synctest.Wait()
				if took := shutdownThenClose(t, cl, during); took != want {
					t.Errorf("Client.Close joined behind the Shutdown returned %v after it began, want %v, when the consumer's own "+
						"Close cut its drain short: the client went on waiting for that consumer, whose ack only BeginClose ends, "+
						"before it told the backend; events %v", took, want, b.eventLog())
				}
				if err := <-done; !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want ErrClosed", err)
				}
				t.Logf("the first Shutdown = %v, the consumer's Close = %v", <-first, <-own)
				synctest.Wait()
				if counts := b.counts("orders", "billing"); !counts.conserved() {
					t.Errorf("counts = %+v, want every message accounted for", counts)
				}
			})
		})
	}

	// A publisher's own Close is parked on a write while a consumer drains
	// for ten minutes under runner.Run's stop. The client waits that drain
	// out, then gives the publishers it shuts down a bound of their own, and
	// it waited for this one too before it told the backend.
	t.Run("a publisher's own Close behind a drain the client waited out", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			conn := newParkedConn()
			b := closingParkedOutBroker{&parkedOutBroker{fakeBroker: newFakeBroker(fakeConfig{lease: -1}, "orders"), conn: conn}}
			cl := mq.NewClient(b)
			out, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "out"})
			if err != nil {
				t.Fatal(err)
			}
			published := make(chan error, 1)
			go func() { published <- out.Publish(context.Background(), &mq.Message{Body: []byte("x")}) }()
			<-conn.entered // the publication is parked on the connection
			answersAfter(t, time.Hour, conn.close)
			own := make(chan error, 1)
			go func() { own <- out.Close() }()
			c := consume(t, cl, mq.ConsumerConfig{})
			publishN(t, cl, 1)
			entered := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
					close(entered)
					time.Sleep(10 * time.Minute)
					return nil
				}), mq.WithDrainTimeout(time.Hour))
			}()
			<-entered
			first := make(chan error, 1)
			go func() { first <- c.Shutdown(context.Background()) }()
			synctest.Wait()
			if took := shutdownThenClose(t, cl, nil); took != 10*time.Minute {
				t.Errorf("Client.Close joined behind the Shutdown returned %v after it began, want 10m0s, when the drain ended: "+
					"the client waited for the publisher's own prompt Close, whose write only BeginClose ends, before it told "+
					"the backend; events %v", took, conn.events())
			}
			if err := <-published; !mq.IsAmbiguous(err) {
				t.Errorf("the parked Publish = %v, want the ambiguous outcome of a write the connection's close ended", err)
			}
			if err := <-first; err != nil {
				t.Errorf("the consumer's own Shutdown = %v, want nil", err)
			}
			if err := <-done; !errors.Is(err, mq.ErrClosed) {
				t.Errorf("Run = %v, want ErrClosed", err)
			}
			t.Logf("the publisher's Close = %v; events %v", <-own, conn.events())
		})
	})
}

// TestClientShutdownStopsWaitingForADrainStuckPastItsOwnBound: Client.Shutdown
// waits for a consumer draining under another caller's longer bound, so that
// its publishers stay open for that drain, until the drain finishes or
// reports itself stuck. Here the drain's ack is parked on a connection only
// the backend's close ends, on a backend without BeginClose, and the other
// caller's bound is five minutes. At five minutes the consumer is stuck, the
// client stops waiting, and its close goes on and closes the backend under
// the consumer, which ends the ack. Waited for until it finished, the Close
// joined behind the Shutdown waited for the broker, here ten minutes.
func TestClientShutdownStopsWaitingForADrainStuckPastItsOwnBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newConnHeldAck("orders")
		cl := mq.NewClient(b)
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		done := make(chan error, 1)
		go func() {
			done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				return nil
			}), mq.WithDrainTimeout(time.Hour))
		}()
		<-b.entered // the runner's ack is parked on the connection
		stop := make(chan struct{})
		defer close(stop)
		go func() {
			select {
			case <-time.After(10 * time.Minute): // the broker answers again
			case <-stop:
			}
			close(b.release)
		}()
		first := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			first <- c.Shutdown(ctx)
		}()
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		err := cl.Shutdown(ctx)
		if took := time.Since(start); took != time.Second || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Client.Shutdown = %v after %v, want its own deadline at 1s", err, took)
		}
		_ = cl.Close()
		if took := time.Since(start); took != 5*time.Minute {
			t.Errorf("Client.Close joined behind the Shutdown returned %v after it began, want 5m0s, when the drain it waited "+
				"for outlived its own bound: the client went on waiting for a consumer only the backend's close could end; "+
				"events %v", took, b.eventLog())
		}
		if err := <-first; !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the consumer's own Shutdown = %v, want its five-minute deadline", err)
		}
		if err := <-done; !errors.Is(err, mq.ErrClosed) {
			t.Errorf("Run = %v, want ErrClosed", err)
		}
		synctest.Wait()
		if counts := b.counts("orders", "billing"); !counts.conserved() {
			t.Errorf("counts = %+v, want every message accounted for", counts)
		}
	})
}

// slowClose is how long a driver takes over a close, and what the close comes
// to.
type slowClose struct {
	d   time.Duration
	err error
}

// slowCloseBroker is a fake broker whose closes take a while, as those of a
// client library that waits for its own timeouts do. A close takes no context,
// so nothing cuts one short. Each is logged by the fake broker as it ends.
type slowCloseBroker struct {
	*fakeBroker
	sink, source, backend slowClose
}

type slowCloseSink struct {
	mq.Sink
	c slowClose
}

type slowCloseSource struct {
	mq.Source
	c slowClose
}

func (s *slowCloseSink) Close() error {
	time.Sleep(s.c.d)
	return errors.Join(s.c.err, s.Sink.Close())
}

func (s *slowCloseSource) Close() error {
	time.Sleep(s.c.d)
	return errors.Join(s.c.err, s.Source.Close())
}

func (b *slowCloseBroker) OpenSink(ctx context.Context, cfg mq.SinkConfig) (mq.Sink, error) {
	s, err := b.fakeBroker.OpenSink(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &slowCloseSink{s, b.sink}, nil
}

func (b *slowCloseBroker) OpenSource(ctx context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	s, err := b.fakeBroker.OpenSource(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &slowCloseSource{s, b.source}, nil
}

func (b *slowCloseBroker) Close() error {
	time.Sleep(b.backend.d)
	return errors.Join(b.backend.err, b.fakeBroker.Close())
}

// saysUnfinished reports whether err tells its reader that the close goes on.
func saysUnfinished(err error) bool {
	return err != nil && strings.Contains(err.Error(), "the close has not finished")
}

// TestShutdownReturnsWhileTheDriverStillCloses: a driver's Close takes no
// context, and some wait half a minute or more in their client library. The
// client's Shutdown, and each handle's, waited for it whatever their context
// said, and returned nil at the end of it. They return within a second of the
// context's end now, and say that the close has not finished. The close goes
// on behind them: the backend still closes after the sources and sinks, and a
// Close after the Shutdown waits for all of it and reports what the driver's
// close came to.
func TestShutdownReturnsWhileTheDriverStillCloses(t *testing.T) {
	const (
		bound = time.Second
		grace = time.Second // what a close is given past the bound
	)
	errClose := errors.New("the driver's close failed")
	slow := slowClose{time.Minute, errClose}
	for _, tc := range []struct {
		name  string
		b     slowCloseBroker
		sinks int
		who   string
		want  time.Duration
		// closed is when everything has closed.
		closed time.Duration
	}{
		{"a sink", slowCloseBroker{sink: slow}, 1, "publisher", bound + grace, time.Minute},
		{"a source", slowCloseBroker{source: slow}, 1, "consumer", bound + grace, time.Minute},
		// The sinks close side by side, so three take no longer than one.
		{"three sinks", slowCloseBroker{sink: slow}, 3, "client", bound + grace, time.Minute},
		{"a source", slowCloseBroker{source: slow}, 1, "client", bound + grace, time.Minute},
		{"the backend", slowCloseBroker{backend: slow}, 1, "client", bound + grace, time.Minute},
		// The sinks close behind the sources, and are given their own second.
		{"everything", slowCloseBroker{sink: slow, source: slow, backend: slow}, 3, "client", bound + 2*grace, 2*time.Minute + bound + grace},
	} {
		t.Run(tc.name+", under the "+tc.who+"'s Shutdown", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := tc.b
				b.fakeBroker = newFakeBroker(fakeConfig{}, "orders")
				cl := mq.NewClient(&b)
				var p *mq.PublisherHandle
				for range tc.sinks {
					var err error
					if p, err = cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders"}); err != nil {
						t.Fatal(err)
					}
				}
				c := consume(t, cl, mq.ConsumerConfig{})
				ctx, cancel := context.WithTimeout(t.Context(), bound)
				defer cancel()
				shutdown := map[string]func(context.Context) error{
					"publisher": p.Shutdown, "consumer": c.Shutdown, "client": cl.Shutdown,
				}[tc.who]
				start := time.Now()
				err := shutdown(ctx)
				if took := time.Since(start); took != tc.want {
					t.Errorf("Shutdown returned after %v, want %v", took, tc.want)
				}
				if !errors.Is(err, context.DeadlineExceeded) || !saysUnfinished(err) {
					t.Errorf("Shutdown = %v, want its context's error, saying that the close has not finished", err)
				}
				if log := b.eventLog(); indexOfEvent(log, "backend-close") >= 0 {
					t.Errorf("events %v: the backend had closed while a close was still going", log)
				}
				// Close waits for the close and reports it.
				err = cl.Close()
				if took := time.Since(start); took != tc.closed {
					t.Errorf("Client.Close returned after %v, want %v, once everything had closed", took, tc.closed)
				}
				if !errors.Is(err, errClose) || errors.Is(err, context.DeadlineExceeded) || saysUnfinished(err) {
					t.Errorf("Client.Close = %v, want what the driver's close came to, and no bound: it cut nothing short", err)
				}
				log := b.eventLog()
				last := max(lastIndexOfEvent(log, "sink-close"), lastIndexOfEvent(log, "source-close"))
				if backend := indexOfEvent(log, "backend-close"); last < 0 || backend < last {
					t.Errorf("events %v: the backend closed under a source or sink still closing", log)
				}
			})
		})
	}
}

// TestShutdownWaitsForAnOrdinaryCloseBehindADrainThatUsedUpItsContext is the
// limit of TestShutdownReturnsWhileTheDriverStillCloses. A handler uses up the
// whole of the context, so every close begins after it has ended, and each
// takes a moment, as closing over a network does. Shutdown waits for them and
// reports the drain it cut, and nothing about the close, which has finished.
// The handler stays past its own context, so that it is not settling its
// message as the bound passes: Shutdown does not wait out a settlement.
func TestShutdownWaitsForAnOrdinaryCloseBehindADrainThatUsedUpItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		moment := slowClose{d: 300 * time.Millisecond}
		b := &slowCloseBroker{fakeBroker: newFakeBroker(fakeConfig{}, "orders"), sink: moment, source: moment, backend: moment}
		cl := mq.NewClient(b)
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		entered, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				close(entered)
				<-release
				return nil
			}))
		}()
		<-entered
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		err := cl.Shutdown(ctx)
		close(release)
		if took, want := time.Since(start), time.Second+3*moment.d; took != want {
			t.Errorf("Shutdown returned after %v, want %v, once the source, the sink and the backend had closed", took, want)
		}
		if !errors.Is(err, context.DeadlineExceeded) || saysUnfinished(err) {
			t.Errorf("Shutdown = %v, want the deadline that cut the drain, and nothing of an unfinished close", err)
		}
		if log := b.eventLog(); indexOfEvent(log, "backend-close") < 0 {
			t.Errorf("events %v: Shutdown returned before the backend had closed", log)
		}
		if err := <-done; !errors.Is(err, mq.ErrClosed) {
			t.Errorf("Run = %v, want ErrClosed", err)
		}
	})
}

// TestAShutdownWithTheTimeForItReportsADriversLateClose: a Shutdown that joins
// one whose context has ended is still bounded by its own. One with the time
// for the driver's close waits for it and hears what it came to, and not the
// other caller's deadline; one without it is told at its own bound that the
// close has not finished.
func TestAShutdownWithTheTimeForItReportsADriversLateClose(t *testing.T) {
	errClose := errors.New("the driver's close failed")
	for _, tc := range []struct {
		name string
		b    slowCloseBroker
	}{
		{"a source", slowCloseBroker{source: slowClose{10 * time.Second, errClose}}},
		{"the backend", slowCloseBroker{backend: slowClose{10 * time.Second, errClose}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := tc.b
				b.fakeBroker = newFakeBroker(fakeConfig{}, "orders")
				cl := mq.NewClient(&b)
				consume(t, cl, mq.ConsumerConfig{})
				within := func(d time.Duration) (time.Duration, error) {
					ctx, cancel := context.WithTimeout(context.Background(), d)
					defer cancel()
					start := time.Now()
					err := cl.Shutdown(ctx)
					return time.Since(start), err
				}
				var wg sync.WaitGroup
				wg.Go(func() {
					if took, err := within(time.Second); took != 2*time.Second || !saysUnfinished(err) {
						t.Errorf("the first Shutdown = %v after %v, want an unfinished close a second past its 1s", err, took)
					}
				})
				synctest.Wait()
				wg.Go(func() {
					if took, err := within(5 * time.Second); took != 5*time.Second || !saysUnfinished(err) {
						t.Errorf("a Shutdown with 5s = %v after %v, want an unfinished close at its own bound", err, took)
					}
				})
				took, err := within(time.Minute)
				if took != 10*time.Second || !errors.Is(err, errClose) {
					t.Errorf("a Shutdown with a minute = %v after %v, want what the close came to at 10s", err, took)
				}
				if errors.Is(err, context.DeadlineExceeded) || saysUnfinished(err) {
					t.Errorf("a Shutdown with a minute = %v, which names a deadline that is not its own", err)
				}
				wg.Wait()
			})
		})
	}
}

// lateCloseSink is parkedConnSink with a Close that takes a while, and still
// does not end the write.
type lateCloseSink struct {
	parkedConnSink
	takes time.Duration
}

func (s *lateCloseSink) Close() error {
	time.Sleep(s.takes)
	return s.parkedConnSink.Close()
}

// lateCloseBroker is a fake broker with lateCloseSinks.
type lateCloseBroker struct {
	*fakeBroker
	conn  *parkedConn
	takes time.Duration
}

func (b *lateCloseBroker) OpenSink(context.Context, mq.SinkConfig) (mq.Sink, error) {
	return &lateCloseSink{parkedConnSink{conn: b.conn}, b.takes}, nil
}

func (b *lateCloseBroker) Close() error {
	b.conn.close()
	return b.fakeBroker.Close()
}

// TestTheBackendClosesUnderASinkWhoseLateCloseLeavesASendParked: the client
// waits for a driver that is slow to close a sink before it closes the
// backend, but not for the send that close did not end, which only the
// backend's close does. The outcome names the bound, because the send was cut.
func TestTheBackendClosesUnderASinkWhoseLateCloseLeavesASendParked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := newParkedConn()
		defer conn.close()
		b := newParkedConnBackend(conn)
		b.advBroker = newAdvBroker(func(*advBroker, mq.SinkConfig) mq.Sink {
			return &lateCloseSink{parkedConnSink{conn: conn}, 5 * time.Second}
		})
		cl := mq.NewClient(b)
		p, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders", Batching: mq.BatchingConfig{MaxMessages: 1}})
		if err != nil {
			t.Fatal(err)
		}
		results := make(chan mq.PublishResult, 1)
		if err := p.PublishAsync(context.Background(), &mq.Message{Body: []byte("x")}, func(r mq.PublishResult) { results <- r }); err != nil {
			t.Fatal(err)
		}
		<-conn.entered
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		if err := cl.Shutdown(ctx); time.Since(start) != 2*time.Second || !errors.Is(err, context.DeadlineExceeded) || !saysUnfinished(err) {
			t.Errorf("Shutdown = %v after %v, want an unfinished close a second past its 1s", err, time.Since(start))
		}
		err = cl.Close()
		if took := time.Since(start); took != 6*time.Second || !errors.Is(err, context.DeadlineExceeded) || saysUnfinished(err) {
			t.Errorf("Close = %v after %v, want the deadline that cut the send, once the sink's close ended at 6s", err, took)
		}
		if err != nil && strings.Contains(err.Error(), "drain deadline") {
			t.Errorf("Close = %v, which names the drain deadline: the context ended first", err)
		}
		if got, want := conn.events(), []string{"sink-close", "backend-close"}; !slices.Equal(got, want) {
			t.Errorf("events = %v, want %v", got, want)
		}
		select {
		case r := <-results:
			if !mq.IsAmbiguous(r.Err) {
				t.Errorf("the parked publication's outcome = %v, want an ambiguous one", r.Err)
			}
		default:
			t.Error("Close returned before the parked publication's callback had run")
		}
	})
}

// TestTheClientNamesTheBoundOfASendCutUnderAnothersShutdown: a publisher's own
// Shutdown has cut its flush, and the driver is still closing the sink when the
// client's Shutdown, joined to it, stops waiting. That close leaves the send
// parked, and the client closes the backend under it. Nothing but the client's
// close says so to its caller: it names the caller's context once that has
// ended, and a drain deadline before.
func TestTheClientNamesTheBoundOfASendCutUnderAnothersShutdown(t *testing.T) {
	const cut, bound = time.Second, 50 * time.Second
	for _, ends := range []time.Duration{bound - 10*time.Second, 2 * bound} {
		t.Run("the sink's close ends at "+ends.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := newParkedConn()
				defer conn.close()
				cl := mq.NewClient(&lateCloseBroker{newFakeBroker(fakeConfig{}, "orders"), conn, ends - cut})
				// The run's drain timeout is the client's, and longer than the
				// publisher's 30 seconds.
				c := consume(t, cl, mq.ConsumerConfig{})
				go func() {
					_ = c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return nil }), mq.WithDrainTimeout(time.Minute))
				}()
				p, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Batching: mq.BatchingConfig{MaxMessages: 1}})
				if err != nil {
					t.Fatal(err)
				}
				if err := p.PublishAsync(t.Context(), &mq.Message{Body: []byte("x")}, nil); err != nil {
					t.Fatal(err)
				}
				<-conn.entered
				start := time.Now()
				own, cancel := context.WithTimeout(t.Context(), cut)
				defer cancel()
				go func() { _ = p.Shutdown(own) }()
				synctest.Wait()
				ctx, cancel := context.WithTimeout(t.Context(), bound)
				defer cancel()
				if err := cl.Shutdown(ctx); time.Since(start) != min(ends, bound) || err == nil {
					t.Errorf("Shutdown = %v after %v, want an error at %v", err, time.Since(start), min(ends, bound))
				}
				err = cl.Close()
				if took := time.Since(start); took != ends {
					t.Errorf("Close returned after %v, want %v", took, ends)
				}
				drain := err != nil && strings.Contains(err.Error(), "drain deadline")
				if mq.CodeOf(err) != mq.CodeDeadlineExceeded || drain != (ends < bound) {
					t.Errorf("Close = %v, want the context's end when that came first, and a drain deadline otherwise", err)
				}
			})
		})
	}
}

// laterBroker is a fake broker that confirms an asynchronous publication a
// while after it was made, as one at the other end of a connection does.
type laterBroker struct {
	*fakeBroker
	// takes is how long a confirmation takes on a topic, when it is not
	// laterTakes.
	takes map[string]time.Duration
}

const laterTakes = 20 * time.Millisecond

type laterSink struct {
	mq.Sink
	b     *laterBroker
	topic string
}

func (s *laterSink) PublishAsync(ctx context.Context, m *mq.Message, o *mq.PublishOptions, done func(error)) error {
	takes, ok := s.b.takes[s.topic]
	if !ok {
		takes = laterTakes
	}
	sent := *m
	time.AfterFunc(takes, func() { done(s.Publish(context.WithoutCancel(ctx), &sent, o)) })
	return nil
}

func (b *laterBroker) OpenSink(ctx context.Context, cfg mq.SinkConfig) (mq.Sink, error) {
	s, err := b.fakeBroker.OpenSink(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &laterSink{s, b, cfg.Topic}, nil
}

// put puts a message in the topic orders without a publisher of the client.
func (b *fakeBroker) put(t *testing.T) {
	t.Helper()
	s, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Publish(t.Context(), &mq.Message{Body: []byte("m")}, &mq.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
}

// newLaterBroker returns a laterBroker with a topic for each rune of topics,
// and a client with a publisher on each, opened in that order with cfg.
func newLaterBroker(t *testing.T, topics string, cfg mq.PublisherConfig) (*laterBroker, *mq.Client, map[string]*mq.PublisherHandle) {
	t.Helper()
	names := strings.Split(topics, "")
	b := &laterBroker{newFakeBroker(fakeConfig{}, append(names, "orders")...), map[string]time.Duration{}}
	cl := mq.NewClient(b)
	pubs := map[string]*mq.PublisherHandle{}
	for _, topic := range names {
		cfg.Topic = topic
		p, err := cl.Publisher(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		pubs[topic] = p
	}
	return b, cl, pubs
}

// publishChain publishes on the first of topics, and from the callback of each
// publication on the topic after it. sent counts those the broker confirmed.
func publishChain(t *testing.T, pubs map[string]*mq.PublisherHandle, topics []string, sent *atomic.Int32) error {
	return pubs[topics[0]].PublishAsync(context.Background(), &mq.Message{Body: []byte("m")}, func(r mq.PublishResult) {
		if r.Err != nil {
			t.Errorf("the publication on %s = %v", topics[0], r.Err)
			return
		}
		sent.Add(1)
		if len(topics) == 1 {
			return
		}
		if err := publishChain(t, pubs, topics[1:], sent); err != nil {
			t.Errorf("publishing on %s from the callback of %s = %v", topics[1], topics[0], err)
		}
	})
}

// TestACallbackPublishesOnAnotherPublisherDuringShutdown: a handler that is
// still draining publishes on one publisher, whose callback publishes on the
// next, and so on. The client began the shutdown of every publisher at once, so
// the second refused what the first one's callback published, with most of the
// bound to spare. They all accept until the chain has been sent, in whatever
// order they were opened, through batches that only a flush sends, and beside a
// send that uses the whole bound up.
func TestACallbackPublishesOnAnotherPublisherDuringShutdown(t *testing.T) {
	// The chain goes through a, b and c in that order, and s has the send that
	// is stuck.
	for _, opened := range []string{"ab", "ba", "abc", "acb", "bac", "bca", "cab", "cba", "sabc", "scba"} {
		for _, batching := range []mq.BatchingConfig{{}, {MaxMessages: 10}} {
			chain, stuck := strings.Split("abc"[:len(strings.TrimPrefix(opened, "s"))], ""), strings.HasPrefix(opened, "s")
			if stuck && batching.MaxMessages > 0 {
				// A batch is not sent again while a flush waits for the stuck
				// send, and at the bound it is cut.
				continue
			}
			t.Run(fmt.Sprintf("opened %s, batches of %d", opened, batching.MaxMessages), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b, cl, pubs := newLaterBroker(t, opened, mq.PublisherConfig{Batching: batching})
					b.takes["s"] = 30 * time.Second
					c := consume(t, cl, mq.ConsumerConfig{})
					b.put(t)
					var sent atomic.Int32
					entered := make(chan struct{})
					done := make(chan error, 1)
					go func() {
						done <- c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
							close(entered)
							time.Sleep(time.Second) // the shutdown begins meanwhile
							if stuck {
								if err := pubs["s"].PublishAsync(context.Background(), &mq.Message{Body: []byte("m")}, nil); err != nil {
									t.Errorf("publishing on s = %v", err)
								}
							}
							return publishChain(t, pubs, chain, &sent)
						}))
					}()
					<-entered
					ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
					defer cancel()
					if err := cl.Shutdown(ctx); stuck != errors.Is(err, context.DeadlineExceeded) || (err != nil) != stuck {
						t.Errorf("Shutdown = %v, want its deadline only beside a stuck send (%v)", err, stuck)
					}
					if int(sent.Load()) != len(chain) {
						t.Errorf("%d of the chain's %d publications were sent", sent.Load(), len(chain))
					}
					if err := cl.Close(); stuck != errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("Close = %v", err)
					}
					if err := <-done; !errors.Is(err, mq.ErrClosed) {
						t.Errorf("Run = %v, want ErrClosed", err)
					}
					time.Sleep(time.Minute) // the stuck send ends before the bubble does
				})
			})
		}
	}
}

// slowIDs takes a while to make an ID, as a generator that asks a service for
// one does.
type slowIDs struct{}

func (slowIDs) NextID() string { time.Sleep(50 * time.Millisecond); return "id" }

// TestShutdownWaitsForAFollowUpThatIsStillGettingItsID: the publishers are
// flushed together just as the callback of a's publication publishes on b, and
// that publication has its place in b's buffer but not its ID yet. A flush of b
// did not wait for it, nothing had been given a place since the flush began, so
// it looked as if nothing were left. Then c refused what b's callback published,
// with most of the bound to spare.
func TestShutdownWaitsForAFollowUpThatIsStillGettingItsID(t *testing.T) {
	for _, opened := range []string{"abc", "cba"} {
		t.Run("opened "+opened, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b, cl, pubs := newLaterBroker(t, opened, mq.PublisherConfig{AutoID: slowIDs{}})
				c := consume(t, cl, mq.ConsumerConfig{})
				b.put(t)
				var sent atomic.Int32
				entered := make(chan struct{})
				go func() {
					_ = c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
						close(entered)
						time.Sleep(time.Second) // the shutdown begins meanwhile
						err := publishChain(t, pubs, []string{"a", "b", "c"}, &sent)
						time.Sleep(laterTakes + 10*time.Millisecond) // a's callback is publishing on b
						return err
					}))
				}()
				<-entered
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				if err := cl.Shutdown(ctx); err != nil || sent.Load() != 3 {
					t.Errorf("Shutdown = %v with %d of the chain's three publications sent, want nil and all", err, sent.Load())
				}
			})
		})
	}
}

// TestShutdownSendsTheFollowUpsOfWhatIsStillBeingPublished: a goroutine of the
// application publishes on a until a refuses it, and each callback publishes on
// b, which was opened after a. The publishers all stopped accepting at once
// after the flush they have together, so b refused the callbacks of what a had
// taken since.
func TestShutdownSendsTheFollowUpsOfWhatIsStillBeingPublished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cl, pubs := newLaterBroker(t, "ab", mq.PublisherConfig{})
		var sent atomic.Int32
		taken := make(chan int32, 1)
		go func() {
			n := int32(0)
			for publishChain(t, pubs, []string{"a", "b"}, &sent) == nil {
				n++
				time.Sleep(time.Millisecond)
			}
			taken <- n
		}()
		time.Sleep(5 * laterTakes)
		if err := cl.Shutdown(t.Context()); err != nil {
			t.Errorf("Shutdown = %v", err)
		}
		if n := <-taken; sent.Load() != 2*n {
			t.Errorf("%d publications sent, want the %d that a took and a follow-up of each", sent.Load(), n)
		}
	})
}

// TestACallbackThatAlwaysPublishesAgainDoesNotHoldShutdown: the callbacks of two
// publishers publish on each other for as long as they are let. Shutdown flushes
// the publishers together once for each, and then they stop accepting.
func TestACallbackThatAlwaysPublishesAgainDoesNotHoldShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cl, pubs := newLaterBroker(t, "ab", mq.PublisherConfig{})
		other := map[string]string{"a": "b", "b": "a"}
		var refused atomic.Int32
		var again func(topic string)
		again = func(topic string) {
			err := pubs[topic].PublishAsync(context.Background(), &mq.Message{Body: []byte("m")}, func(mq.PublishResult) { again(other[topic]) })
			if errors.Is(err, mq.ErrClosed) {
				refused.Add(1)
			}
		}
		again("a")
		again("b")
		time.Sleep(time.Second)
		start := time.Now()
		err := cl.Shutdown(t.Context())
		// One flush of each in turn, two together, and each one's last.
		if took, most := time.Since(start), 6*laterTakes; err != nil || took > most {
			t.Errorf("Shutdown = %v after %v, want nil within %v", err, took, most)
		}
		if n := refused.Load(); n != 2 {
			t.Errorf("%d publications were refused, want the last one of each callback", n)
		}
	})
}

// TestAStuckSendHoldsShutdownForItsBoundOnly: the publishers are flushed
// together under the shutdown's own bound, so a send that never ends holds them
// no longer than that, also when the caller's context has no deadline.
func TestAStuckSendHoldsShutdownForItsBoundOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, cl, pubs := newLaterBroker(t, "ab", mq.PublisherConfig{})
		b.takes["a"] = time.Hour
		c := consume(t, cl, mq.ConsumerConfig{})
		b.put(t)
		entered := make(chan struct{})
		var sent atomic.Bool
		go func() {
			_ = c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				close(entered)
				time.Sleep(time.Second) // past the flush that comes before the drain
				return errors.Join(
					pubs["a"].PublishAsync(context.Background(), &mq.Message{Body: []byte("m")}, nil),
					pubs["b"].PublishAsync(context.Background(), &mq.Message{Body: []byte("m")}, func(r mq.PublishResult) { sent.Store(r.Err == nil) }),
				)
			}))
		}()
		<-entered
		start := time.Now()
		err := cl.Shutdown(context.Background())
		if took := time.Since(start); took != mq.DefaultDrainTimeout || mq.CodeOf(err) != mq.CodeDeadlineExceeded {
			t.Errorf("Shutdown = %v after %v, want the drain deadline after %v", err, took, mq.DefaultDrainTimeout)
		}
		if !sent.Load() {
			t.Error("the publication beside the stuck one was not sent")
		}
		_ = cl.Close()
		time.Sleep(time.Hour) // the stuck send ends before the bubble does
	})
}

// onceFlushSink is a laterSink whose Flush reports what the publications since
// the last Flush failed with, once, as a client library's does that keeps the
// error for whoever asks next.
type onceFlushSink struct {
	laterSink
	mu     sync.Mutex
	failed error
}

func (s *onceFlushSink) PublishAsync(_ context.Context, _ *mq.Message, _ *mq.PublishOptions, done func(error)) error {
	time.AfterFunc(laterTakes, func() {
		err := errors.New("the broker refused it")
		s.mu.Lock()
		s.failed = err
		s.mu.Unlock()
		done(err)
	})
	return nil
}

func (s *onceFlushSink) Flush(context.Context) error {
	time.Sleep(2 * laterTakes) // until what was sent before it has failed
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.failed
	s.failed = nil
	return err
}

type onceFlushBroker struct{ *laterBroker }

func (b onceFlushBroker) OpenSink(ctx context.Context, cfg mq.SinkConfig) (mq.Sink, error) {
	s, err := b.laterBroker.OpenSink(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &onceFlushSink{laterSink: *s.(*laterSink)}, nil
}

// TestShutdownReportsAFlushThatFailedOnlyOnce: the flush that comes before the
// publishers' own shutdowns may be the one a driver reports a failure to, and
// theirs then find nothing wrong. Shutdown reports it.
func TestShutdownReportsAFlushThatFailedOnlyOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := onceFlushBroker{&laterBroker{fakeBroker: newFakeBroker(fakeConfig{}, "a", "orders")}}
		cl := mq.NewClient(b)
		p, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "a"})
		if err != nil {
			t.Fatal(err)
		}
		c := consume(t, cl, mq.ConsumerConfig{})
		b.put(t)
		entered := make(chan struct{})
		go func() {
			_ = c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				close(entered)
				time.Sleep(time.Second) // past the flush that comes before the drain
				return p.PublishAsync(context.Background(), &mq.Message{Body: []byte("m")}, nil)
			}))
		}()
		<-entered
		if err := cl.Shutdown(t.Context()); err == nil || !strings.Contains(err.Error(), "the broker refused it") {
			t.Errorf("Shutdown = %v, want the failure the driver's flush reported", err)
		}
	})
}

// TestClientShutdownBesideAPublisherClosingOnItsOwn: that flush also meets a
// publisher whose own Close is under way, and is answered ErrClosed. The close
// it then joins ends well, and so does the shutdown.
func TestClientShutdownBesideAPublisherClosingOnItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &slowCloseBroker{fakeBroker: newFakeBroker(fakeConfig{}, "a", "orders"), sink: slowClose{d: time.Second}}
		cl := mq.NewClient(b)
		open := func(topic string) *mq.PublisherHandle {
			p, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
			if err != nil {
				t.Fatal(err)
			}
			return p
		}
		live, closing := open("a"), open("orders")
		if err := live.PublishAsync(t.Context(), &mq.Message{Body: []byte("m")}, nil); err != nil {
			t.Fatal(err)
		}
		go func() { _ = closing.Close() }()
		synctest.Wait()
		if err := cl.Shutdown(t.Context()); err != nil {
			t.Errorf("Shutdown = %v, want nil: the one thing it met was a publisher closing on its own", err)
		}
	})
}

// TestTheBackendsCloseErrorIsReportedBesideAnothers: the close of a sink or a
// source and the backend's both fail. The outcome names both, however long the
// first took: behind one that outlived the bound, the backend's was lost.
func TestTheBackendsCloseErrorIsReportedBesideAnothers(t *testing.T) {
	errChild, errBackend := errors.New("the driver's close failed"), errors.New("the connection's close failed")
	for _, takes := range []time.Duration{0, time.Minute} {
		for _, tc := range []struct {
			name string
			b    slowCloseBroker
		}{
			{"a sink", slowCloseBroker{sink: slowClose{takes, errChild}}},
			{"a source", slowCloseBroker{source: slowClose{takes, errChild}}},
		} {
			for _, graceful := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s closing for %v, graceful %v", tc.name, takes, graceful), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						b := tc.b
						b.fakeBroker, b.backend.err = newFakeBroker(fakeConfig{}, "orders"), errBackend
						cl := mq.NewClient(&b)
						consume(t, cl, mq.ConsumerConfig{})
						publishN(t, cl, 1)
						if graceful {
							ctx, cancel := context.WithTimeout(t.Context(), time.Second)
							defer cancel()
							if err := cl.Shutdown(ctx); saysUnfinished(err) != (takes > 0) {
								t.Errorf("Shutdown = %v, want an unfinished close only behind a slow one", err)
							}
						}
						if err := cl.Close(); !errors.Is(err, errChild) || !errors.Is(err, errBackend) {
							t.Errorf("Close = %v, want both %v and %v", err, errChild, errBackend)
						}
					})
				})
			}
		}
	}
}

// TestShutdownWaitsForAnOrdinaryCloseOfARunsDeadLetterPublisher: a run closes
// its dead-letter publisher itself, promptly, so no Shutdown of that publisher
// has given its driver a second past the bound. The client's does: it left at
// its bound, and reported a close of 50 milliseconds as unfinished.
func TestShutdownWaitsForAnOrdinaryCloseOfARunsDeadLetterPublisher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &slowCloseBroker{
			fakeBroker: newFakeBroker(fakeConfig{}, "orders", "orders.dlq"),
			sink:       slowClose{d: 50 * time.Millisecond},
			source:     slowClose{d: 10 * time.Millisecond},
		}
		cl := mq.NewClient(b)
		c := consume(t, cl, mq.ConsumerConfig{})
		b.put(t)
		entered := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- c.Run(context.Background(), mq.HandlerFunc(func(ctx context.Context, _ *mq.Delivery) error {
				close(entered)
				<-ctx.Done()
				return ctx.Err()
			}), mq.WithDeadLetter("orders.dlq"))
		}()
		<-entered
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := cl.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) || saysUnfinished(err) {
			t.Errorf("Shutdown = %v, want the deadline that cut the drain, and nothing of an unfinished close", err)
		}
		if log := b.eventLog(); indexOfEvent(log, "backend-close") < 0 {
			t.Errorf("events %v: Shutdown returned before the backend had closed", log)
		}
		if err := <-done; !errors.Is(err, mq.ErrClosed) {
			t.Errorf("Run = %v, want ErrClosed", err)
		}
	})
}

// TestRunReturnsWhileItsDeadLetterSinkStillCloses: every handler has finished,
// and the driver takes a minute to close the dead-letter publisher's sink. Run
// waited for all of it, whatever its drain timeout said. It waits until the
// timeout, which the handlers' time counts towards, and a second more, or a
// second when a Close has cut the drain short, and the close goes on behind it:
// the client waits for that before it closes the backend.
func TestRunReturnsWhileItsDeadLetterSinkStillCloses(t *testing.T) {
	const drain = 5 * time.Second
	for _, tc := range []struct {
		name string
		// handles is how long the handler takes, and takes the sink's close.
		handles, takes time.Duration
		stop           func(cl *mq.Client, c *mq.ConsumerHandle, cancel func())
		// want is when Run returns, from when it is stopped.
		want time.Duration
	}{
		{"Run's context ends", 0, time.Minute, func(_ *mq.Client, _ *mq.ConsumerHandle, cancel func()) { cancel() }, drain + time.Second},
		{"the consumer is shut down", 0, time.Minute, func(_ *mq.Client, c *mq.ConsumerHandle, _ func()) { _ = c.Shutdown(context.Background()) }, drain + time.Second},
		{"the consumer is closed", 0, time.Minute, func(_ *mq.Client, c *mq.ConsumerHandle, _ func()) { _ = c.Close() }, time.Second},
		{"the client is shut down", 0, time.Minute, func(cl *mq.Client, _ *mq.ConsumerHandle, _ func()) { _ = cl.Shutdown(context.Background()) }, drain + time.Second},
		{"a handler takes half of the timeout", drain / 2, time.Minute, func(_ *mq.Client, _ *mq.ConsumerHandle, cancel func()) { cancel() }, drain + time.Second},
		{"a close within the timeout", 0, drain / 2, func(_ *mq.Client, _ *mq.ConsumerHandle, cancel func()) { cancel() }, drain / 2},
		{"a close within the second after it", 0, drain + time.Second/2, func(_ *mq.Client, _ *mq.ConsumerHandle, cancel func()) { cancel() }, drain + time.Second/2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &slowCloseBroker{fakeBroker: newFakeBroker(fakeConfig{}, "orders", "orders.dlq"), sink: slowClose{d: tc.takes}}
				cl := mq.NewClient(b)
				c := consume(t, cl, mq.ConsumerConfig{})
				b.put(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var start time.Time
				var took time.Duration
				done := make(chan struct{})
				go func() {
					defer close(done)
					_ = c.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error { time.Sleep(tc.handles); return nil }),
						mq.WithDeadLetter("orders.dlq"), mq.WithDrainTimeout(drain))
					took = time.Since(start)
				}()
				synctest.Wait()
				start = time.Now()
				tc.stop(cl, c, cancel)
				<-done
				if took != tc.want {
					t.Errorf("Run returned after %v, want %v", took, tc.want)
				}
				// The client's own Shutdown reports the drain that waited for Run.
				if err := cl.Close(); err != nil && mq.CodeOf(err) != mq.CodeDeadlineExceeded {
					t.Errorf("Client.Close = %v", err)
				}
				if took, want := time.Since(start), tc.handles+tc.takes; took != want {
					t.Errorf("Client.Close returned after %v, want %v, as the sink had closed", took, want)
				}
				log := b.eventLog()
				if sink, backend := indexOfEvent(log, "sink-close"), indexOfEvent(log, "backend-close"); sink < 0 || backend < sink {
					t.Errorf("events %v: the backend closed under a sink still closing", log)
				}
			})
		})
	}
}

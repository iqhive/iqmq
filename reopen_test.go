package iqmq_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/internal/clock"
	"github.com/iqhive/iqmq/internal/errcode"
)

// errFinished is a driver's refusal from a publisher that will never send
// anything again, as drivers/rabbitmq answers once the one repair of a
// publisher's channel has failed.
var errFinished = &mq.OpError{
	Driver: "adv", Operation: mq.OpPublish, Topic: "orders", Code: mq.CodeUnavailable,
	Err: errors.New("the channel closed and its one repair failed"),
}

// errMissing is a driver's answer to a publisher opened on a topic that is not
// there.
var errMissing = &mq.OpError{
	Driver: "adv", Operation: mq.OpOpen, Topic: "orders", Code: mq.CodeNotFound,
	Err: errors.New("no such topic"),
}

// lapsingBroker is a driver whose topic can go missing. A publisher that meets
// that has finished: it refuses every message from then on, the topic back or
// not. None can be opened meanwhile.
type lapsingBroker struct {
	*advBroker
	missing atomic.Bool
	// each, when it is set, is how many messages a publisher sends before it
	// finishes.
	each  atomic.Int64
	opens atomic.Int64
	// hold, when it is set, is what OpenSink waits for.
	hold atomic.Pointer[chan struct{}]

	mu    sync.Mutex
	sinks []*lapsingSink
}

func openLapsing(t *testing.T, opts ...mq.ClientOption) (*mq.Client, *lapsingBroker) {
	t.Helper()
	b := &lapsingBroker{advBroker: newAdvBroker(openPlain)}
	cl := mq.NewClient(b, opts...)
	t.Cleanup(func() { _ = cl.Close() })
	return cl, b
}

func (b *lapsingBroker) OpenSink(ctx context.Context, _ mq.SinkConfig) (mq.Sink, error) {
	b.opens.Add(1)
	if hold := b.hold.Load(); hold != nil {
		select {
		case <-*hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if b.missing.Load() {
		return nil, errMissing
	}
	s := &lapsingSink{b: b}
	b.mu.Lock()
	b.sinks = append(b.sinks, s)
	b.mu.Unlock()
	return s, nil
}

func (b *lapsingBroker) opened(i int) *lapsingSink {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sinks[i]
}

// open counts the publishers that nobody has closed.
func (b *lapsingBroker) open() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, s := range b.sinks {
		if !s.closed.Load() {
			n++
		}
	}
	return n
}

type lapsingSink struct {
	b                *lapsingBroker
	finished, closed atomic.Bool
	given            atomic.Int64
}

func (s *lapsingSink) Publish(_ context.Context, m *mq.Message, o *mq.PublishOptions) error {
	if s.closed.Load() {
		return mq.ErrClosed
	}
	if each := s.b.each.Load(); s.b.missing.Load() || each > 0 && s.given.Add(1) > each {
		s.finished.Store(true)
	}
	if s.finished.Load() {
		return errFinished
	}
	return s.b.accept(m, o, false)
}

func (s *lapsingSink) Close() error {
	s.closed.Store(true)
	return nil
}

func publishBody(cl *mq.Client, body string) error {
	return cl.Publish(context.Background(), "orders", &mq.Message{Body: []byte(body)})
}

// TestClientPublishReplacesAPublisherThatHasFinished puts a topic right after
// the publisher Client.Publish keeps for it has finished.
//
// The caller has no publisher to close, and the client went on using the
// finished one, so Client.Publish refused every message to the topic until the
// client was closed, while a publisher the caller opened itself worked.
func TestClientPublishReplacesAPublisherThatHasFinished(t *testing.T) {
	cl, b := openLapsing(t)
	if err := publishBody(cl, "one"); err != nil {
		t.Fatal(err)
	}
	b.missing.Store(true)
	if err := publishBody(cl, "refused"); !errors.Is(err, errFinished) {
		t.Fatalf("publishing to a topic that has gone = %v, want the driver's refusal", err)
	}
	b.missing.Store(false)
	if err := publishBody(cl, "two"); err != nil {
		t.Fatalf("publishing once the topic is back = %v", err)
	}
	if got := b.bodies(); !slices.Equal(got, []string{"one", "two"}) {
		t.Errorf("the driver was given %q, want the refused message sent by nobody again", got)
	}
	if n := b.opens.Load(); n != 2 {
		t.Errorf("the client opened %d publishers, want 2", n)
	}
	waitFor(t, "the finished publisher to close", func() bool { return b.opened(0).closed.Load() })
	if b.opened(1).closed.Load() {
		t.Error("the publisher that replaced it was closed")
	}
}

// TestClientPublishWaitsBetweenAttemptsToOpenAPublisher publishes without a
// pause to a topic that stays missing. A publisher is opened at once after the
// one that finished, and then after 100 ms, 200 ms and so on up to a second,
// however many messages come, and each of those is told why meanwhile.
func TestClientPublishWaitsBetweenAttemptsToOpenAPublisher(t *testing.T) {
	fc := clock.NewFake(time.Unix(1_700_000_000, 0))
	cl, b := openLapsing(t, mq.WithClock(clockAdapter{fc}))
	if err := publishBody(cl, "one"); err != nil {
		t.Fatal(err)
	}
	refused := func(want error, opens int64) {
		t.Helper()
		for range 50 {
			if err := publishBody(cl, "refused"); !errors.Is(err, want) {
				t.Fatalf("publishing while the topic is missing = %v, want %v", err, want)
			}
		}
		if n := b.opens.Load(); n != opens {
			t.Fatalf("%v in, the client has tried to open %d publishers, want %d", fc.Now().Sub(time.Unix(1_700_000_000, 0)), n, opens)
		}
	}
	for round := range 2 {
		b.missing.Store(true)
		if err := publishBody(cl, "refused"); !errors.Is(err, errFinished) {
			t.Fatalf("publishing to a topic that has gone = %v, want the driver's refusal", err)
		}
		opens := b.opens.Load() + 1
		refused(errMissing, opens)
		for _, wait := range []time.Duration{100, 200, 400, 800, 1000, 1000} {
			fc.Advance(wait*time.Millisecond - 1)
			refused(errMissing, opens)
			fc.Advance(1)
			opens++
			refused(errMissing, opens)
		}
		b.missing.Store(false)
		fc.Advance(time.Second)
		// The next round starts over, because this publisher has worked.
		if err := publishBody(cl, "round "+strconv.Itoa(round)); err != nil {
			t.Fatalf("publishing once the topic is back and the wait is over = %v", err)
		}
	}
	if got := b.bodies(); !slices.Equal(got, []string{"one", "round 0", "round 1"}) {
		t.Errorf("the driver was given %q", got)
	}
}

// TestAPublisherThatFinishesAtOnceIsReplacedAfterAWait is a driver whose
// publishers open without asking the broker, and finish at their first message.
func TestAPublisherThatFinishesAtOnceIsReplacedAfterAWait(t *testing.T) {
	fc := clock.NewFake(time.Unix(1_700_000_000, 0))
	b := newAdvBroker(openPlain)
	b.setFail(func(int, *mq.Message) error { return errFinished })
	opens := 0
	b.open = func(b *advBroker, cfg mq.SinkConfig) mq.Sink {
		opens++
		return openPlain(b, cfg)
	}
	cl := mq.NewClient(b, mq.WithClock(clockAdapter{fc}))
	t.Cleanup(func() { _ = cl.Close() })
	for i, want := range []int{2, 3, 4} {
		for range 50 {
			if err := publishBody(cl, "refused"); !errors.Is(err, errFinished) {
				t.Fatalf("publishing = %v, want the driver's refusal", err)
			}
		}
		if opens != want {
			t.Fatalf("after %d waits the client has opened %d publishers, want %d", i, opens, want)
		}
		fc.Advance(100 * time.Millisecond << i)
	}
}

// TestClientPublishKeepsAPublisherThatHasNotFinished is every other failure. A
// publisher dropped for one of them costs an open per failed message.
func TestClientPublishKeepsAPublisherThatHasNotFinished(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"unavailable for now", &mq.OpError{Code: mq.CodeUnavailable, Retryable: true}},
		{"a lost connection that may have taken the message", &mq.OpError{Code: mq.CodeUnavailable, Ambiguous: true}},
		{"unavailable with no judgement", errcode.New(errcode.Unavailable, "not connected")},
		{"no such topic", errMissing},
		{"refused", &mq.OpError{Code: mq.CodeForbidden}},
		{"closed by the driver", mq.ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl, b := openLapsing(t)
			b.setFail(func(int, *mq.Message) error { return tc.err })
			for range 3 {
				if err := publishBody(cl, "x"); !errors.Is(err, tc.err) {
					t.Fatalf("publishing = %v, want %v", err, tc.err)
				}
			}
			b.setFail(nil)
			if err := publishBody(cl, "x"); err != nil {
				t.Fatal(err)
			}
			if n := b.opens.Load(); n != 1 {
				t.Errorf("the client opened %d publishers, want 1", n)
			}
		})
	}
}

// TestConcurrentPublicationsWaitForOneReplacement has several goroutines
// publish at once after a publisher has finished. One of them opens the next,
// and the others wait for it, each for as long as its context allows.
func TestConcurrentPublicationsWaitForOneReplacement(t *testing.T) {
	cl, b := openLapsing(t)
	if err := publishBody(cl, "one"); err != nil {
		t.Fatal(err)
	}
	b.missing.Store(true)
	_ = publishBody(cl, "refused")
	b.missing.Store(false)
	hold := make(chan struct{})
	b.hold.Store(&hold)
	const n = 8
	outcomes := make(chan error, n)
	for i := range n {
		go func() { outcomes <- publishBody(cl, strconv.Itoa(i)) }()
	}
	waitFor(t, "another publisher to be opened", func() bool { return b.opens.Load() == 2 })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := cl.Publish(ctx, "orders", &mq.Message{}); mq.CodeOf(err) != mq.CodeDeadlineExceeded {
		t.Errorf("a publication with a deadline of 20 ms = %v while another opens the publisher, want its deadline", err)
	}
	close(hold)
	for range n {
		if err := <-outcomes; err != nil {
			t.Errorf("a publication that waited for the publisher = %v", err)
		}
	}
	if got := b.opens.Load(); got != 2 {
		t.Errorf("the client opened %d publishers for %d publications at once, want 2 in all", got, n)
	}
}

// TestAnAttemptItsCallerCutShortAnswersForNobodyElse has the one publication
// that opens the next publisher run out of time, with the topic back. That says
// nothing about the topic, and the others had time left, but they were given
// the failure before it, which is not retryable. They try again.
func TestAnAttemptItsCallerCutShortAnswersForNobodyElse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cl, b := openLapsing(t)
		if err := publishBody(cl, "one"); err != nil {
			t.Fatal(err)
		}
		b.missing.Store(true)
		_ = publishBody(cl, "refused")
		b.missing.Store(false)
		hold := make(chan struct{})
		b.hold.Store(&hold)
		publishWithin := func(d time.Duration) <-chan error {
			outcome := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(t.Context(), d)
				defer cancel()
				outcome <- cl.Publish(ctx, "orders", &mq.Message{Body: []byte("two")})
			}()
			synctest.Wait()
			return outcome
		}
		short := publishWithin(20 * time.Millisecond)
		patient := make([]<-chan error, 0, 9)
		for range 8 {
			patient = append(patient, publishWithin(5*time.Second))
		}
		if err := <-short; mq.CodeOf(err) != mq.CodeDeadlineExceeded {
			t.Fatalf("the publication that opened the publisher = %v, want its deadline", err)
		}
		patient = append(patient, publishWithin(5*time.Second))
		close(hold)
		for i, outcome := range patient {
			if err := <-outcome; err != nil {
				t.Errorf("publication %d, with 5 s left = %v (retryable %v), want it sent", i, err, mq.IsRetryable(err))
			}
		}
		if n := b.opens.Load(); n != 3 {
			t.Errorf("the client has tried to open %d publishers, want 3", n)
		}
	})
}

// TestAttemptsTheirCallersCutShortComeOneWaitApart publishes every five
// milliseconds with deadlines shorter than the driver takes to open a
// publisher. Without a wait between the attempts, each publication would open
// a publisher of its own.
func TestAttemptsTheirCallersCutShortComeOneWaitApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cl, b := openLapsing(t)
		if err := publishBody(cl, "one"); err != nil {
			t.Fatal(err)
		}
		b.missing.Store(true)
		_ = publishBody(cl, "refused")
		b.missing.Store(false)
		hold := make(chan struct{})
		b.hold.Store(&hold)
		var wg sync.WaitGroup
		var otherwise atomic.Int64
		for range 200 {
			wg.Go(func() {
				const allowed = 20 * time.Millisecond
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), allowed)
				defer cancel()
				err := cl.Publish(ctx, "orders", &mq.Message{})
				if mq.CodeOf(err) != mq.CodeDeadlineExceeded || time.Since(start) != allowed {
					otherwise.Add(1)
				}
			})
			time.Sleep(5 * time.Millisecond)
		}
		wg.Wait()
		if n := otherwise.Load(); n > 0 {
			t.Errorf("%d of 200 publications with 20 ms did not end at their deadlines", n)
		}
		if n := b.opens.Load() - 1; n < 5 || n > 10 {
			t.Errorf("200 publications in a second made the client try to open %d publishers, want one about every 100 ms", n)
		}
		close(hold)
		if err := publishBody(cl, "two"); err != nil {
			t.Errorf("publishing once a publisher opens in time = %v", err)
		}
	})
}

// TestAPublicationWithNoTimeLeftHoldsUpNobody publishes first with a context
// that has ended, once a publisher has finished. That is no attempt to open the
// next one, so the publication behind it has no wait to sit out.
func TestAPublicationWithNoTimeLeftHoldsUpNobody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cl, b := openLapsing(t)
		if err := publishBody(cl, "one"); err != nil {
			t.Fatal(err)
		}
		b.missing.Store(true)
		_ = publishBody(cl, "refused")
		b.missing.Store(false)
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		if err := cl.Publish(ended, "orders", &mq.Message{}); mq.CodeOf(err) != mq.CodeCanceled {
			t.Errorf("a publication whose context has ended = %v, want that", err)
		}
		if n := b.opens.Load(); n != 1 {
			t.Errorf("it made the client try to open publisher %d", n)
		}
		start := time.Now()
		if err := publishBody(cl, "two"); err != nil {
			t.Errorf("the publication behind it = %v", err)
		}
		if waited := time.Since(start); waited > 0 {
			t.Errorf("the publication behind it waited %v", waited)
		}
	})
}

// TestAPublicationInFlightOutlivesItsPublishersReplacement has the driver
// refuse one message for good while it holds two others. The publisher is closed
// once they are done. One of them is refused as well by then, which says nothing
// about the publisher in use since.
func TestAPublicationInFlightOutlivesItsPublishersReplacement(t *testing.T) {
	cl, b := openLapsing(t)
	reached, release := make(chan struct{}), make(chan struct{})
	b.setFail(func(_ int, m *mq.Message) error {
		switch string(m.Body) {
		case "slow":
			reached <- struct{}{}
			<-release
		case "late":
			reached <- struct{}{}
			<-release
			return errFinished
		case "refused":
			return errFinished
		}
		return nil
	})
	slow, late := make(chan error, 1), make(chan error, 1)
	// One after the other: two first publications may each open a publisher.
	go func() { slow <- publishBody(cl, "slow") }()
	<-reached
	go func() { late <- publishBody(cl, "late") }()
	<-reached
	if err := publishBody(cl, "refused"); !errors.Is(err, errFinished) {
		t.Fatalf("publishing = %v, want the driver's refusal", err)
	}
	if err := publishBody(cl, "next"); err != nil {
		t.Fatalf("the publication after it = %v", err)
	}
	if b.opened(0).closed.Load() {
		t.Error("the publisher was closed with a publication in flight")
	}
	close(release)
	if err := <-slow; err != nil {
		t.Errorf("the publication in flight = %v", err)
	}
	if err := <-late; !errors.Is(err, errFinished) {
		t.Errorf("the publication in flight that the driver refused = %v, want its refusal", err)
	}
	if err := publishBody(cl, "last"); err != nil {
		t.Errorf("the publication after both = %v", err)
	}
	if n := b.opens.Load(); n != 2 {
		t.Errorf("the client opened %d publishers, want 2", n)
	}
	if err := cl.Close(); err != nil {
		t.Errorf("Close = %v", err)
	}
	if !b.opened(0).closed.Load() {
		t.Error("Client.Close returned with the dropped publisher open")
	}
}

// TestAPublisherTheClientDroppedClosesWithTheClient has a publication stuck in
// the driver on a publisher that Client.Publish has replaced since. Nothing but
// a bound of its own, 30 seconds, ended that publisher's close, and the
// client's prompt Close waited for it, on its own and after a Shutdown whose
// bound had passed.
func TestAPublisherTheClientDroppedClosesWithTheClient(t *testing.T) {
	for _, tc := range []struct {
		name     string
		shutdown time.Duration
	}{
		{"Close", 0},
		{"Close after a Shutdown that left at its bound", 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cl, b := openLapsing(t)
				b.setFail(func(_ int, m *mq.Message) error {
					switch string(m.Body) {
					case "stuck":
						time.Sleep(10 * time.Minute)
					case "refused":
						return errFinished
					}
					return nil
				})
				var stuck sync.WaitGroup
				stuck.Go(func() { _ = publishBody(cl, "stuck") })
				synctest.Wait()
				if err := publishBody(cl, "refused"); !errors.Is(err, errFinished) {
					t.Fatalf("publishing = %v, want the driver's refusal", err)
				}
				if tc.shutdown > 0 {
					ctx, cancel := context.WithTimeout(t.Context(), tc.shutdown)
					defer cancel()
					if err := cl.Shutdown(ctx); mq.CodeOf(err) != mq.CodeDeadlineExceeded {
						t.Fatalf("Shutdown = %v, want its bound", err)
					}
				}
				start := time.Now()
				_ = cl.Close()
				if took := time.Since(start); took > time.Second {
					t.Errorf("Close took %v behind a publisher the client had dropped, want a second at most", took)
				}
				stuck.Wait()
			})
		})
	}
}

// TestNoPublicationIsRefusedForAPublisherDroppedUnderIt publishes from several
// goroutines on publishers that each finish after a few messages. One goroutine
// finds a publisher in the cache and another drops it before the first is
// admitted: the first was told ErrClosed, of a client that is open.
func TestNoPublicationIsRefusedForAPublisherDroppedUnderIt(t *testing.T) {
	cl, b := openLapsing(t)
	b.each.Store(5)
	const workers, each = 8, 300
	var accepted, refused atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range each {
				err := publishBody(cl, "x")
				switch {
				case err == nil:
					accepted.Add(1)
				case errors.Is(err, errFinished):
					refused.Add(1)
				default:
					t.Errorf("publishing = %v, want nil or the driver's refusal", err)
				}
			}
		})
	}
	wg.Wait()
	if sent := int64(len(b.bodies())); accepted.Load() != sent || sent+refused.Load() != workers*each {
		t.Errorf("%d accepted and %d refused of %d, and the driver took %d", accepted.Load(), refused.Load(), workers*each, sent)
	}
	waitFor(t, "every publisher but the one in use to close", func() bool { return b.open() <= 1 })
}

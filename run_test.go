package iqmq_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	mq "github.com/iqhive/iqmq"
)

// runWait is how long a test waits for the runner to do something before it
// calls the runner stuck. It is generous because the fake driver parks a
// fetch until a message arrives, and a stuck runner fails the test either
// way — the number only decides how long a broken build takes to say so.
const runWait = 10 * time.Second

// --- the harness ----------------------------------------------------------

// openFakeWith builds a client over a fake broker holding the named topics.
// openFake in spi_test.go creates one topic; a dead-letter test needs two,
// and a publication to a topic the fake does not hold is ErrTopicNotFound.
func openFakeWith(tb testing.TB, cfg fakeConfig, topics ...string) (*mq.Client, *fakeBroker) {
	tb.Helper()
	b := newFakeBroker(cfg, topics...)
	cl := mq.NewClient(b)
	tb.Cleanup(func() {
		if err := cl.Close(); err != nil {
			tb.Errorf("closing the client: %v", err)
		}
	})
	return cl, b
}

// runHandle is one Run in flight: the context that stops it and the error it
// returned.
type runHandle struct {
	tb     testing.TB
	cancel context.CancelFunc
	done   chan error
	once   sync.Once
	err    error
}

// startRun starts a runner on its own goroutine. The test's cleanup stops it,
// so a test that forgets does not hang the package.
func startRun(tb testing.TB, c *mq.ConsumerHandle, h mq.Handler, opts ...mq.RunOption) *runHandle {
	tb.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &runHandle{tb: tb, cancel: cancel, done: make(chan error, 1)}
	go func() { r.done <- c.Run(ctx, h, opts...) }()
	tb.Cleanup(func() { _ = r.stop() })
	return r
}

// wait returns what Run returned, failing the test if it never returns.
func (r *runHandle) wait() error {
	r.once.Do(func() {
		select {
		case r.err = <-r.done:
		case <-time.After(runWait):
			r.tb.Error("Run did not return")
		}
	})
	return r.err
}

// returned reports whether Run has already returned, without waiting for it.
func (r *runHandle) returned() bool {
	select {
	case err := <-r.done:
		r.done <- err
		return true
	default:
		return false
	}
}

// stop cancels the runner's context and returns what Run returned.
func (r *runHandle) stop() error {
	r.cancel()
	return r.wait()
}

// waitFor polls cond until it holds or the test gives up.
func waitFor(tb testing.TB, what string, cond func() bool) {
	tb.Helper()
	deadline := time.Now().Add(runWait)
	for !cond() {
		if time.Now().After(deadline) {
			tb.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// collector is a handler that counts calls and lets a test wait for the nth.
type collector struct {
	mu   sync.Mutex
	ids  []string
	fn   func(n int, d *mq.Delivery) error
	seen atomic.Int64
}

// Handle implements mq.Handler.
func (c *collector) Handle(_ context.Context, d *mq.Delivery) error {
	n := int(c.seen.Add(1))
	c.mu.Lock()
	c.ids = append(c.ids, d.ID)
	c.mu.Unlock()
	if c.fn != nil {
		return c.fn(n, d)
	}
	return nil
}

// count is how many deliveries the handler has been given.
func (c *collector) count() int { return int(c.seen.Load()) }

// seenIDs is a copy of the message identifiers, in handling order.
func (c *collector) seenIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, len(c.ids))
	copy(out, c.ids)
	return out
}

// --- the loop -------------------------------------------------------------

// TestRunAcksEveryDeliveryTheHandlerAccepted is the runner's whole point: a
// handler that returns nil has its delivery acked, and the runner keeps
// fetching until its context is done.
func TestRunAcksEveryDeliveryTheHandlerAccepted(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 3)
	h := &collector{}
	run := startRun(t, c, h)
	waitFor(t, "three deliveries", func() bool { return h.count() == 3 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled (Run returns ctx.Err() after drain)", err)
	}
	counts := b.counts("orders", "billing")
	if counts.acked != 3 {
		t.Fatalf("acked = %d, want 3", counts.acked)
	}
	if !counts.conserved() {
		t.Fatalf("The specification conservation broken: %+v", counts)
	}
	if got := h.seenIDs(); len(got) != 3 {
		t.Fatalf("handled %v, want three messages", got)
	}
}

// TestRunReturnsClosedWhenTheConsumerCloses pins the other way a runner ends:
// the consumer went away under it. It must return rather than spin on a
// source that answers ErrClosed for ever.
func TestRunReturnsClosedWhenTheConsumerCloses(t *testing.T) {
	cl, _ := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	h := &collector{}
	run := startRun(t, c, h)
	waitFor(t, "the first delivery", func() bool { return h.count() == 1 })
	if err := c.Close(); err != nil {
		t.Fatalf("closing the consumer: %v", err)
	}
	if err := run.wait(); !errors.Is(err, mq.ErrClosed) {
		t.Fatalf("Run = %v, want ErrClosed", err)
	}
}

// TestRunRefusesASecondRunner is the double-owner rejection. Two runners on one handle would interleave their fetches and share
// one in-flight bound, so the API refuses instead of letting a user discover
// it as a fairness bug.
func TestRunRefusesASecondRunner(t *testing.T) {
	cl, _ := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	first := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return nil }))
	// The first runner has to be inside Run before the second is refused for
	// the right reason, and the only thing it does with no messages is park
	// in the fetch. Publishing one and waiting for it is what proves it got
	// that far.
	publishN(t, cl, 1)
	waitFor(t, "the first runner to fetch", func() bool {
		return c.Stats().Acked == 1
	})
	// The second Run is given a bounded context on purpose: a runner that
	// was NOT refused would park in the fetch and the test would hang
	// instead of failing, and a test that hangs when the guard is removed
	// is a test nobody can watch fail.
	secondCtx, secondCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer secondCancel()
	err := c.Run(secondCtx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return nil }))
	if err == nil {
		t.Fatal("a second Run on one consumer was allowed; the specification has one runner per consumer")
	}
	if got := mq.CodeOf(err); got != mq.CodeConflict {
		t.Fatalf("CodeOf(second Run) = %v, want CodeConflict: %v", got, err)
	}
	if serr := first.stop(); !errors.Is(serr, context.Canceled) {
		t.Fatalf("first Run = %v, want context.Canceled", serr)
	}
	// The refusal is for the life of a Run and not of the consumer: a caller
	// restarting after a halt must be able to.
	second := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return nil }))
	publishN(t, cl, 1)
	waitFor(t, "the restarted runner", func() bool { return c.Stats().Acked == 2 })
	if serr := second.stop(); !errors.Is(serr, context.Canceled) {
		t.Fatalf("restarted Run = %v, want context.Canceled", serr)
	}
}

// --- panics ---------------------------------------------------------------

// TestRunTurnsAHandlerPanicIntoAPanicError pins ADR-011's the panic
// is recovered and becomes a *PanicError, which then takes the configured
// failure policy exactly as a returned error would. "No panic may silently
// ack" is the half that matters — a runner that recovered and then acked
// would destroy the message.
//
// The conversion is observed through the halt, because the recovery wraps the
// whole middleware chain: a middleware cannot see it (Recover sits at
// the head of the chain and sees what is INSIDE it), and the failure policy
// is where the converted error surfaces to a caller.
func TestRunTurnsAHandlerPanicIntoAPanicError(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	boom := errors.New("handler exploded")
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
		panic(boom)
	}), mq.WithMaxAttempts(1))
	err := run.wait()
	var pe *mq.PanicError
	if !errors.As(err, &pe) {
		t.Fatalf("Run = %#v, want a chain carrying a *mq.PanicError", err)
	}
	if pe.Value != any(boom) {
		t.Fatalf("PanicError.Value = %v, want the panicked value", pe.Value)
	}
	if len(pe.Stack) == 0 {
		t.Fatal("PanicError.Stack is empty; the stack is the only thing that says where the panic was")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("Run = %v, does not unwrap to the panicked error", err)
	}
	if counts := b.counts("orders", "billing"); counts.acked != 0 {
		t.Fatalf("acked = %d after a handler panic, want 0: no panic may silently ack", counts.acked)
	}
}

// TestRunKeepsRunningAfterAHandlerPanic is the other half the
// delivery takes the failure policy and the RUNNER survives. A panic that
// escaped to the fetch or worker goroutine would take the consumer with it.
func TestRunKeepsRunningAfterAHandlerPanic(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	h := &collector{fn: func(n int, _ *mq.Delivery) error {
		if n == 1 {
			panic("boom")
		}
		// Reaching here at all is the assertion: the runner fetched again
		// after the panic and the redelivery arrived.
		return nil
	}}
	run := startRun(t, c, h, mq.WithRetryBackoff(mq.ConstantBackoff(0)))
	waitFor(t, "the redelivery after the panic", func() bool { return h.count() >= 2 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	counts := b.counts("orders", "billing")
	if counts.acked != 1 {
		t.Fatalf("acked = %d, want 1: the panicking delivery must not ack and its retry must", counts.acked)
	}
	if counts.requeued == 0 {
		t.Fatal("the panicking delivery was never requeued")
	}
}

// TestRunPanicDoesNotStopTheSiblingLanes is the second rule. Recovery lives
// inside the item and not around the worker loop, so a lane whose handler
// panics settles its own delivery and every other lane keeps working. A
// runner that let the panic reach dispatch's worker would lose that worker
// and every lane it owns.
func TestRunPanicDoesNotStopTheSiblingLanes(t *testing.T) {
	cl, _ := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	const (
		lanes = 4
		good  = 64
	)
	ctx := context.Background()
	// One key panics for ever; the others must still be handled.
	for i := range good {
		m := &mq.Message{ID: strconv.Itoa(i), Key: []byte("ok-" + strconv.Itoa(i)), Body: []byte("b")}
		if err := cl.Publish(ctx, "orders", m); err != nil {
			t.Fatalf("publishing %d: %v", i, err)
		}
	}
	if err := cl.Publish(ctx, "orders", &mq.Message{ID: "boom", Key: []byte("boom"), Body: []byte("b")}); err != nil {
		t.Fatalf("publishing the poison message: %v", err)
	}
	var ok atomic.Int64
	var panics atomic.Int64
	run := startRun(t, c, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		if d.ID == "boom" {
			panics.Add(1)
			panic("boom")
		}
		ok.Add(1)
		return nil
	}),
		mq.WithConcurrency(lanes),
		mq.WithRetryBackoff(mq.ConstantBackoff(0)),
		// The panicking key must never halt the runner, or the test would
		// be measuring the halt rather than the lane isolation.
		mq.WithFailurePolicy(mq.FailureInfiniteRequeue),
	)
	waitFor(t, "every non-panicking message", func() bool { return ok.Load() >= good })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if panics.Load() == 0 {
		t.Fatal("the panicking handler never ran, so the test proves nothing")
	}
}

// --- retry ----------------------------------------------------------------

// TestRunRetriesByNackAndCountsTheBrokersAttempts pins the retry shape:
// a failed delivery is nacked, the broker redelivers it
// with the next attempt number, and the runner reads that number rather than
// keeping a count of its own.
func TestRunRetriesByNackAndCountsTheBrokersAttempts(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	var attempts []int
	var mu sync.Mutex
	h := &collector{fn: func(n int, d *mq.Delivery) error {
		mu.Lock()
		attempts = append(attempts, d.Attempt)
		mu.Unlock()
		if n < 3 {
			return errors.New("try again")
		}
		return nil
	}}
	run := startRun(t, c, h, mq.WithRetryBackoff(mq.ConstantBackoff(0)))
	waitFor(t, "the third attempt to succeed", func() bool { return b.counts("orders", "billing").acked == 1 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(attempts) < 3 {
		t.Fatalf("attempts = %v, want at least three deliveries", attempts)
	}
	for i, a := range attempts[:3] {
		if a != i+1 {
			t.Fatalf("attempts = %v, want the broker's 1,2,3 (the runner keeps no count of its own)", attempts)
		}
	}
}

// TestRunRetryAfterOverridesTheBackoffAndNotTheBound pins RetryAfter:
// it replaces the wait, not the attempt limit, so a handler cannot retry for
// ever by returning it.
func TestRunRetryAfterOverridesTheBackoffAndNotTheBound(t *testing.T) {
	cl, _ := openFakeWith(t, fakeConfig{}, "orders", "orders.dlq")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	h := &collector{fn: func(_ int, _ *mq.Delivery) error {
		return mq.RetryAfter(errors.New("later"), time.Millisecond)
	}}
	run := startRun(t, c, h,
		mq.WithMaxAttempts(2),
		mq.WithDeadLetter("orders.dlq"),
	)
	waitFor(t, "the message to be dead-lettered", func() bool {
		return c.Stats().Acked == 1
	})
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if got := h.count(); got != 2 {
		t.Fatalf("handler ran %d times, want 2 (WithMaxAttempts bounds RetryAfter too)", got)
	}
}

// refusing is a middleware that postpones the first n deliveries it is given
// without calling the handler, the way a rate limit or an open circuit does.
func refusing(n int64, delay time.Duration) (mq.Middleware, *atomic.Int64) {
	var seen atomic.Int64
	return func(next mq.Handler) mq.Handler {
		return mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
			if seen.Add(1) <= n {
				return mq.Postpone(errors.New("not now"), delay)
			}
			return next.Handle(ctx, d)
		})
	}, &seen
}

// TestRunPostponeIsNotAnAttempt pins Postpone against the bound: a message
// postponed more often than WithMaxAttempts allows is never exhausted by it,
// because the handler never ran. Under the default relaxed ordering a wait
// well inside the lease is held on the worker, so the broker hears of none of
// them and has nothing to count.
func TestRunPostponeIsNotAnAttempt(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders", "orders.dlq")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	mw, refused := refusing(5, time.Millisecond)
	h := &collector{}
	run := startRun(t, c, h,
		mq.WithMiddleware(mw),
		mq.WithMaxAttempts(2),
		mq.WithDeadLetter("orders.dlq"),
		mq.WithFailurePolicy(mq.FailureSkip),
	)
	waitFor(t, "the handler to run once the refusals stop", func() bool { return h.count() == 1 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if got := refused.Load(); got != 6 {
		t.Fatalf("the chain ran %d times, want 6: five postponements and the delivery that was handled", got)
	}
	counts := b.counts("orders", "billing")
	if counts.requeued != 0 || counts.acked != 1 {
		t.Fatalf("counts = %+v, want the postponements held and one ack", counts)
	}
	if s := c.Stats(); s.DeadLetterFailures != 0 {
		t.Fatalf("stats = %+v, want nothing dead-lettered", s)
	}
}

// TestRunRelaxedOrderingHoldsAPostponementWhileTheLeaseAllows is where a
// relaxed run waits out a postponement. A delivery given back to the broker
// comes back counted, so the runner holds it on its worker whenever holding
// cannot outlive the lease, and gives back only a wait that would take more
// than half of what is left of it: a delivery held past its lease is
// redelivered underneath the worker holding it.
func TestRunRelaxedOrderingHoldsAPostponementWhileTheLeaseAllows(t *testing.T) {
	const lease = 100 * time.Millisecond
	cases := []struct {
		name     string
		cfg      fakeConfig
		opts     []mq.RunOption
		delay    time.Duration
		requeued int
	}{
		{name: "AWaitInsideHalfTheLease", cfg: fakeConfig{lease: time.Second}, delay: 10 * time.Millisecond},
		{name: "AWaitLongerThanHalfTheLease", cfg: fakeConfig{lease: lease}, delay: lease * 3 / 4, requeued: 1},
		{
			name:  "ALeaseTheRunnerExtends",
			cfg:   fakeConfig{lease: lease, extend: true},
			opts:  []mq.RunOption{mq.WithLeaseExtension(lease / 4)},
			delay: lease * 3 / 4,
		},
		{name: "NoLease", cfg: fakeConfig{lease: -1}, delay: lease * 3 / 4},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cl, b := openFakeWith(t, tc.cfg, "orders")
			c := consume(t, cl, mq.ConsumerConfig{})
			publishN(t, cl, 1)
			mw, _ := refusing(1, tc.delay)
			h := &collector{}
			run := startRun(t, c, h, append([]mq.RunOption{mq.WithMiddleware(mw)}, tc.opts...)...)
			waitFor(t, "the handler to run after the postponement", func() bool { return h.count() == 1 })
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled", err)
			}
			if counts := b.counts("orders", "billing"); counts.requeued != tc.requeued || counts.acked != 1 {
				t.Fatalf("counts = %+v, want %d given back and one ack", counts, tc.requeued)
			}
		})
	}
}

// TestRunRelaxedOrderingGivesBackAPostponementWhoseLeaseIsNoLongerKept is a
// relaxed run under WithLeaseExtension whose extension the driver refused.
// The scheduler stops extending a lease once an extension of it fails, so the
// runner holds a postponement of that delivery only while the lease the
// driver granted allows, as it does with no scheduler at all. It used to hold
// every postponement on a run with the scheduler on, here past the lease, and
// the broker would redeliver the message underneath the worker holding it.
func TestRunRelaxedOrderingGivesBackAPostponementWhoseLeaseIsNoLongerKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lease = time.Minute
		b := newFakeBroker(fakeConfig{lease: lease, extend: true}, "orders")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		// The scheduler's first extension is refused.
		b.mu.Lock()
		b.settlerFails = 1
		b.mu.Unlock()
		var offered atomic.Int64
		mw := func(next mq.Handler) mq.Handler {
			return mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
				if offered.Add(1) == 1 {
					// The scheduler asks for the extension a quarter of the
					// lease before it ends, and is refused, while this waits.
					time.Sleep(lease * 7 / 8)
					return mq.Postpone(errors.New("not now"), lease/4)
				}
				return next.Handle(ctx, d)
			})
		}
		handled := make(chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- c.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				close(handled)
				return nil
			}), mq.WithMiddleware(mw), mq.WithLeaseExtension(lease/4))
		}()
		<-handled
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want context.Canceled", err)
		}
		if got := c.Stats().LeaseExtensionFailures; got != 1 {
			t.Errorf("LeaseExtensionFailures = %d, want the one refused extension", got)
		}
		if counts := b.counts("orders", "billing"); counts.requeued != 1 || counts.acked != 1 {
			t.Errorf("counts = %+v, want the postponement given back and the redelivery acked", counts)
		}
	})
}

// TestRunRelaxedOrderingGivesBackAHeldPostponementWhenItsLeaseIsRefused is
// the same refusal arriving while the runner holds the postponement: the
// scheduler was keeping the lease when the hold began, and the driver refuses
// its next extension a quarter of the lease before the lease ends. The runner
// gives the delivery back then, while the lease still has that quarter left,
// and the redelivery is handled at once. It used to read the scheduler once,
// as the hold began, and held the delivery past the lease the broker then
// took back.
func TestRunRelaxedOrderingGivesBackAHeldPostponementWhenItsLeaseIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lease = time.Minute
		b := newFakeBroker(fakeConfig{lease: lease, extend: true}, "orders")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		b.mu.Lock()
		b.settlerFails = 1
		b.mu.Unlock()
		mw, _ := refusing(1, 2*lease)
		start := time.Now()
		handledAt := make(chan time.Duration, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- c.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				handledAt <- time.Since(start)
				return nil
			}), mq.WithMiddleware(mw), mq.WithLeaseExtension(lease/4))
		}()
		if at := <-handledAt; at >= lease {
			t.Errorf("the handler ran %v after the delivery, past its %v lease, want it given back when the extension was refused", at, lease)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want context.Canceled", err)
		}
		if counts := b.counts("orders", "billing"); counts.requeued != 1 || counts.acked != 1 {
			t.Errorf("counts = %+v, want the held postponement given back and the redelivery acked", counts)
		}
	})
}

// TestRunPostponeWaitsEvenWithNoBackoff is a postponement that names no
// delay on a run configured with no backoff, as Dedup's refusal of a duplicate
// still in flight is under mq.ConstantBackoff(0). Offered again at once, it
// was refused again at once, and its worker spun for as long as the first
// copy stayed in its handler.
func TestRunPostponeWaitsEvenWithNoBackoff(t *testing.T) {
	clk := newFixedClock()
	cl, _ := openFakeClocked(t, fakeConfig{lease: -1}, clk, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	mw, offered := refusing(1, 0)
	h := &collector{}
	run := startRun(t, c, h, mq.WithMiddleware(mw), mq.WithRetryBackoff(mq.ConstantBackoff(0)))
	waitFor(t, "the postponement to wait on the clock, or the handler to run", func() bool {
		return clk.liveTimers() > 0 || h.count() > 0
	})
	if got := offered.Load(); got != 1 || h.count() != 0 {
		t.Fatalf("the chain was offered the delivery %d times before the clock moved, want once", got)
	}
	clk.advance(time.Millisecond)
	waitFor(t, "the handler after the wait", func() bool { return h.count() == 1 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
}

// TestRunStrictOrderingPostponesInPlaceWithoutCounting is Postpone under
// OrderingStrict: the delivery is held on its lane and the chain is called
// again, so the broker is told nothing, and the postponements leave the
// runner's own count alone. The handler then gets every one of its attempts.
func TestRunStrictOrderingPostponesInPlaceWithoutCounting(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishKeyed(t, cl, "acct", 1)
	mw, _ := refusing(10, time.Millisecond)
	h := &collector{fn: func(int, *mq.Delivery) error { return errors.New("no") }}
	run := startRun(t, c, h,
		mq.WithOrderingByKey(),
		mq.WithMiddleware(mw),
		mq.WithMaxAttempts(3),
		mq.WithRetryBackoff(mq.ConstantBackoff(0)))
	var pe *mq.PoisonError
	if err := run.wait(); !errors.As(err, &pe) {
		t.Fatalf("Run = %v, want a *PoisonError once the handler's attempts ran out", err)
	}
	if got := h.count(); got != 3 {
		t.Fatalf("the handler ran %d times, want 3: ten postponements spent none of WithMaxAttempts(3)", got)
	}
	if pe.Attempt != 3 {
		t.Fatalf("PoisonError.Attempt = %d, want 3", pe.Attempt)
	}
	if counts := b.counts("orders", "billing"); counts.requeued != 1 {
		t.Fatalf("requeued = %d, want 1: only the halt gives the message back", counts.requeued)
	}
}

// TestRunStopOnFailureHoldsAPostponementInsteadOfStopping is Postpone under
// OrderingStopOnFailure. A postponement is not a failure, so it does not stop
// the runner, and the delivery is held on its lane so that nothing overtakes
// it.
func TestRunStopOnFailureHoldsAPostponementInsteadOfStopping(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishKeyed(t, cl, "acct", 2)
	mw, _ := refusing(3, time.Millisecond)
	h := &collector{}
	run := startRun(t, c, h,
		mq.WithConcurrency(1),
		mq.WithOrderingByKey(mq.OrderingStopOnFailure),
		mq.WithMiddleware(mw))
	waitFor(t, "both messages", func() bool { return h.count() == 2 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if got, want := h.seenIDs(), []string{"acct-0", "acct-1"}; !equalIDs(got, want) {
		t.Fatalf("handled %v, want %v", got, want)
	}
	if counts := b.counts("orders", "billing"); counts.requeued != 0 || counts.acked != 2 {
		t.Fatalf("counts = %+v, want nothing given back and both acked", counts)
	}
}

// TestRunBatchGivesAPostponedDeliveryBack is Postpone from a batch handler. A
// batch runner cannot call its handler again for one delivery of a batch, so
// even under OrderingStopOnFailure the delivery goes back to the broker; it is
// neither left unsettled nor taken for a failure that stops the runner.
func TestRunBatchGivesAPostponedDeliveryBack(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishKeyed(t, cl, "acct", 1)
	var calls atomic.Int64
	h := mq.BatchHandlerFunc(func(context.Context, []*mq.Delivery) error {
		if calls.Add(1) == 1 {
			return mq.Postpone(errors.New("not now"), time.Millisecond)
		}
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.RunBatch(ctx, h, mq.WithOrderingByKey(mq.OrderingStopOnFailure)) }()
	waitFor(t, "the postponed delivery to be handled again", func() bool { return calls.Load() == 2 })
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("RunBatch = %v, want context.Canceled", err)
	}
	if counts := b.counts("orders", "billing"); counts.requeued != 1 || counts.acked != 1 {
		t.Fatalf("counts = %+v, want the postponement given back once and the redelivery acked", counts)
	}
}

// TestRunManualSettlementHonoursAPostponement is Postpone under
// SettlementManual. The caller owns the settlement of what its handler is
// given, and a postponed delivery never reached the handler, so the runner
// holds it or gives it back as it does under SettlementAuto. It returned
// without reading the directive, and the delivery stayed in flight until its
// lease ran out, or for ever on a driver with no lease.
func TestRunManualSettlementHonoursAPostponement(t *testing.T) {
	const lease = 100 * time.Millisecond
	cases := []struct {
		name     string
		cfg      fakeConfig
		delay    time.Duration
		requeued int
	}{
		{name: "HeldWhileTheLeaseAllows", cfg: fakeConfig{lease: time.Second}, delay: time.Millisecond},
		{name: "GivenBackWhenItWouldOutliveHalfTheLease", cfg: fakeConfig{lease: lease}, delay: lease * 3 / 4, requeued: 1},
		{name: "HeldWithNoLease", cfg: fakeConfig{lease: -1}, delay: time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cl, b := openFakeWith(t, tc.cfg, "orders")
			c := consume(t, cl, mq.ConsumerConfig{})
			publishN(t, cl, 1)
			mw, _ := refusing(1, tc.delay)
			h := &collector{fn: func(_ int, d *mq.Delivery) error { return d.Ack() }}
			run := startRun(t, c, h, mq.WithMiddleware(mw), mq.WithSettlement(mq.SettlementManual))
			waitFor(t, "the handler to be given the postponed delivery", func() bool { return h.count() == 1 })
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled", err)
			}
			if counts := b.counts("orders", "billing"); counts.requeued != tc.requeued || counts.acked != 1 || counts.inflight != 0 {
				t.Fatalf("counts = %+v, want %d given back and the handler's own ack", counts, tc.requeued)
			}
		})
	}
}

// TestRunBatchManualSettlementGivesAPostponedDeliveryBack is Postpone from a
// batch handler under SettlementManual, for one entry of a *BatchError. That
// delivery never reached the handler and goes back to the broker; the ones
// the handler settled are left to it.
func TestRunBatchManualSettlementGivesAPostponedDeliveryBack(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishDistinctKeys(t, cl, 4)
	h := &batchCollector{fn: func(n int, ds []*mq.Delivery) error {
		if n == 1 && len(ds) != 4 {
			return fmt.Errorf("the first batch held %d deliveries, want 4", len(ds))
		}
		errs := make([]error, len(ds))
		for i, d := range ds {
			if n == 1 && i == 1 {
				errs[i] = mq.Postpone(errors.New("not now"), time.Millisecond)
				continue
			}
			errs[i] = d.Ack()
		}
		return &mq.BatchError{Errs: errs}
	}}
	run := startRunBatch(t, c, h,
		mq.WithOrdering(mq.OrderingUnordered),
		mq.WithSettlement(mq.SettlementManual))
	waitFor(t, "every message to be acked, the postponed one after it was given back", func() bool {
		return b.counts("orders", "billing").acked == 4
	})
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("RunBatch = %v, want context.Canceled", err)
	}
	if counts := b.counts("orders", "billing"); counts.requeued != 1 {
		t.Fatalf("requeued = %d, want exactly the postponed delivery", counts.requeued)
	}
}

// TestRunOrderedPostponementLeavesTheHandlerALiveLease is a postponement
// longer than the lease under OrderingStrict and OrderingStopOnFailure with
// WithLeaseDeadline. Held on the lane, it ended with the lease gone, and the
// handler called afterwards was given a context that had already ended: its
// failure was counted, so a postponement exhausted a message (or stopped the
// runner) that no handler had a chance to handle. The runner gives that
// delivery back to the broker instead, and holds a wait that leaves the
// handler half its lease.
func TestRunOrderedPostponementLeavesTheHandlerALiveLease(t *testing.T) {
	const lease = time.Second
	cases := []struct {
		name     string
		mode     mq.OrderingMode
		delay    time.Duration
		requeued int
	}{
		{name: "StrictGivesBackAWaitLongerThanTheLease", mode: mq.OrderingStrict, delay: lease * 3 / 2, requeued: 1},
		{name: "StopOnFailureGivesBackAWaitLongerThanTheLease", mode: mq.OrderingStopOnFailure, delay: lease * 3 / 2, requeued: 1},
		{name: "StrictHoldsAWaitInsideHalfTheLease", mode: mq.OrderingStrict, delay: 10 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cl, b := openFakeWith(t, fakeConfig{lease: lease}, "orders")
			c := consume(t, cl, mq.ConsumerConfig{})
			publishKeyed(t, cl, "acct", 1)
			mw, _ := refusing(1, tc.delay)
			var handled atomic.Int64
			h := mq.HandlerFunc(func(ctx context.Context, _ *mq.Delivery) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				handled.Add(1)
				return nil
			})
			run := startRun(t, c, h,
				mq.WithOrderingByKey(tc.mode),
				mq.WithLeaseDeadline(),
				mq.WithMiddleware(mw),
				mq.WithMaxAttempts(3),
				mq.WithRetryBackoff(mq.ConstantBackoff(0)))
			waitFor(t, "the handler to run inside a live lease", func() bool { return handled.Load() == 1 || run.returned() })
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v after the handler ran %d times inside a live lease, want context.Canceled", err, handled.Load())
			}
			if counts := b.counts("orders", "billing"); counts.requeued != tc.requeued || counts.acked != 1 {
				t.Fatalf("counts = %+v, want %d given back and one ack", counts, tc.requeued)
			}
		})
	}
}

// --- directives -----------------------------------------------------------

// TestRunDiscardAcksWithoutSuccess pins Discard: the message is acked
// and gone. It is reachable only by a handler asking for it by name, which is
// the whole of "never skip by default".
func TestRunDiscardAcksWithoutSuccess(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	h := &collector{fn: func(_ int, _ *mq.Delivery) error {
		return mq.Discard(errors.New("not for us"))
	}}
	run := startRun(t, c, h)
	waitFor(t, "the discard", func() bool { return b.counts("orders", "billing").acked == 1 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if got := h.count(); got != 1 {
		t.Fatalf("handler ran %d times, want 1: a discard is terminal", got)
	}
}

// TestRunHaltStopsTheRunnerAndRequeuesTheMessage pins Halt. The
// handler's own error is what Run reports, and the message goes back first —
// halting must not be a way to lose one.
func TestRunHaltStopsTheRunnerAndRequeuesTheMessage(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	boom := errors.New("stop the line")
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
		return mq.Halt(boom)
	}))
	err := run.wait()
	if !errors.Is(err, boom) {
		t.Fatalf("Run = %v, want the handler's own error", err)
	}
	if d, _ := mq.DirectiveOf(err); d != mq.DirectiveHalt {
		t.Fatalf("DirectiveOf(Run) = %v, want DirectiveHalt", d)
	}
	counts := b.counts("orders", "billing")
	if counts.acked != 0 {
		t.Fatalf("acked = %d, want 0: a halt must not ack", counts.acked)
	}
	if counts.requeued == 0 {
		t.Fatal("the halted message was never requeued, so it is only redeliverable on a lease expiry")
	}
}

// --- the failure policy ---------------------------------------------------

// TestRunHaltsWhenAttemptsRunOutWithNoDeadLetter is ADR-011's default and
// ADR-010's "never skip": a message nobody can dead-letter stops the consumer
// rather than being dropped, and the caller is told which message and why.
func TestRunHaltsWhenAttemptsRunOutWithNoDeadLetter(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	boom := errors.New("cannot process this")
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return boom }),
		mq.WithMaxAttempts(2),
		mq.WithRetryBackoff(mq.ConstantBackoff(0)),
	)
	err := run.wait()
	if !errors.Is(err, mq.ErrPoisonMessage) {
		t.Fatalf("Run = %v, want ErrPoisonMessage", err)
	}
	if !errors.Is(err, boom) {
		t.Fatalf("Run = %v, does not carry the handler's own error", err)
	}
	if got := mq.CodeOf(err); got != mq.CodePoisonMessage {
		t.Fatalf("CodeOf(Run) = %v, want CodePoisonMessage", got)
	}
	var pe *mq.PoisonError
	if !errors.As(err, &pe) {
		t.Fatalf("Run = %#v, want a *mq.PoisonError naming the delivery", err)
	}
	if pe.Topic != "orders" || pe.Subscription != "billing" || pe.Attempt != 2 {
		t.Fatalf("PoisonError = %+v, want the orders/billing delivery on attempt 2", pe)
	}
	counts := b.counts("orders", "billing")
	if counts.acked != 0 || counts.dropped != 0 {
		t.Fatalf("counts = %+v, want the message neither acked nor dropped", counts)
	}
}

// TestRunSkipOnlyWhenAskedForByName pins the one destructive policy. It is
// here so that "never skip by default" has something to be the opposite of:
// the same handler and the same attempts halt without this option.
func TestRunSkipOnlyWhenAskedForByName(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
		return errors.New("no")
	}),
		mq.WithMaxAttempts(1),
		mq.WithFailurePolicy(mq.FailureSkip),
	)
	waitFor(t, "the skip", func() bool { return b.counts("orders", "billing").acked == 1 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
}

// --- dead-lettering -------------------------------------------------------

// TestRunDeadLettersWithProvenanceHeaders pins the dead-letter route: the
// message reaches the dead-letter topic with the five provenance headers, and
// the original is acked afterwards.
func TestRunDeadLettersWithProvenanceHeaders(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders", "orders.dlq")
	c := consume(t, cl, mq.ConsumerConfig{})
	dlq := consumeOn(t, cl, "orders.dlq", "audit")
	publishN(t, cl, 1)
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
		return errors.New("undecodable")
	}),
		mq.WithMaxAttempts(1),
		mq.WithDeadLetter("orders.dlq"),
	)
	waitFor(t, "the original to be acked", func() bool { return b.counts("orders", "billing").acked == 1 })
	d := receiveOne(t, dlq)
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	want := map[string]string{
		mq.HeaderOriginTopic:        "orders",
		mq.HeaderOriginSubscription: "billing",
		mq.HeaderAttempts:           "1",
		mq.HeaderFailure:            "undecodable",
	}
	for k, v := range want {
		got, ok := d.Headers.Get(k)
		if !ok {
			t.Fatalf("the dead-lettered message has no %s header", k)
		}
		if string(got) != v {
			t.Fatalf("%s = %q, want %q", k, got, v)
		}
	}
	if _, ok := d.Headers.Get(mq.HeaderFirstDeliveredAt); !ok {
		t.Fatalf("the dead-lettered message has no %s header on its first attempt", mq.HeaderFirstDeliveredAt)
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("acking the dead-lettered message: %v", err)
	}
}

// TestRunLeavesFirstDeliveredAtOffAnUncountedRedelivery is a broker that
// counts no attempts dead-lettering a redelivery. Attempt zero says only
// that nothing was counted, so this receive time is not the first
// delivery's and the header must be absent rather than false; the first
// delivery, which the broker did not flag as a redelivery, still carries it.
func TestRunLeavesFirstDeliveredAtOffAnUncountedRedelivery(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failing int
		want    bool
	}{
		{"first delivery", 0, true},
		{"redelivery", 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl, b := openFakeWith(t, fakeConfig{countless: true}, "orders", "orders.dlq")
			c := consume(t, cl, mq.ConsumerConfig{})
			dlq := consumeOn(t, cl, "orders.dlq", "audit")
			publishN(t, cl, 1)
			var calls atomic.Int64
			run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				if int(calls.Add(1)) <= tc.failing {
					return errors.New("not yet")
				}
				return mq.DeadLetter(errors.New("undecodable"))
			}),
				mq.WithDeadLetter("orders.dlq"),
				mq.WithRetryBackoff(mq.ConstantBackoff(0)),
			)
			waitFor(t, "the original to be acked", func() bool { return b.counts("orders", "billing").acked == 1 })
			d := receiveOne(t, dlq)
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled", err)
			}
			if _, ok := d.Headers.Get(mq.HeaderFirstDeliveredAt); ok != tc.want {
				t.Fatalf("%s present = %v, want %v", mq.HeaderFirstDeliveredAt, ok, tc.want)
			}
			if err := d.Ack(); err != nil {
				t.Fatalf("acking the dead-lettered message: %v", err)
			}
		})
	}
}

// TestRunDeadLetterCopyKeepsNoProvenanceTheRunnerDidNotWrite: the
// dead-letter copy is a clone of the delivery, so it starts with whatever
// provenance headers the delivery carried: a publisher's own (a caller may
// set the five), or an earlier route's on a dead-letter copy an operator sent
// back to the origin topic. The runner left HeaderFailure out for a reason
// with nothing printable in it, and HeaderFirstDeliveredAt out on a
// redelivery, without removing the ones already there, so the copy carried a
// forged failure and a stale first delivery as the runner's.
func TestRunDeadLetterCopyKeepsNoProvenanceTheRunnerDidNotWrite(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failing int
	}{
		{"first delivery", 0},
		{"redelivery", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl, b := openFakeWith(t, fakeConfig{}, "orders", "orders.dlq")
			c := consume(t, cl, mq.ConsumerConfig{})
			dlq := consumeOn(t, cl, "orders.dlq", "audit")
			m := &mq.Message{Body: []byte("body")}
			m.Headers.Set(mq.HeaderFailure, []byte("forged by the publisher"))
			m.Headers.Set(mq.HeaderFirstDeliveredAt, []byte("2001-01-01T00:00:00Z"))
			if err := cl.Publish(context.Background(), "orders", m); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			// Each attempt fails with nothing printable, so the route writes
			// no HeaderFailure, and the last attempt allowed is dead-lettered.
			run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				return errors.New("\r\n\t")
			}),
				mq.WithMaxAttempts(tc.failing+1),
				mq.WithDeadLetter("orders.dlq"),
				mq.WithRetryBackoff(mq.ConstantBackoff(0)),
			)
			waitFor(t, "the original to be acked", func() bool { return b.counts("orders", "billing").acked == 1 })
			d := receiveOne(t, dlq)
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled", err)
			}
			if v, ok := d.Headers.Get(mq.HeaderFailure); ok {
				t.Errorf("the dead-letter copy carries %s=%q, which the runner did not write", mq.HeaderFailure, v)
			}
			v, ok := d.Headers.Get(mq.HeaderFirstDeliveredAt)
			switch {
			case tc.failing == 0 && (!ok || string(v) == "2001-01-01T00:00:00Z"):
				t.Errorf("%s = %q (present=%v), want the runner's own on a first delivery", mq.HeaderFirstDeliveredAt, v, ok)
			case tc.failing > 0 && ok:
				t.Errorf("the dead-letter copy of a redelivery carries %s=%q, which the runner did not write", mq.HeaderFirstDeliveredAt, v)
			}
			if err := d.Ack(); err != nil {
				t.Fatalf("acking the dead-lettered message: %v", err)
			}
		})
	}
}

// TestRunDeadLetterCopyKeepsNoEarlierHopsProvenance: a message a driver
// moved or dead-lettered itself carries that hop's provenance, Kafka's
// iqmq-origin-partition and iqmq-origin-offset, JetStream's and ActiveMQ
// STOMP's iqmq-dead-letter-* or SQS's iqmq-dlq-origin and iqmq-dlq-reason.
// Kafka and JetStream refuse such a key from a caller, and on SQS the two
// can take the copy past the ten message attributes. The route's copy kept
// them, so there it was refused before any I/O and the message was requeued
// on every delivery. The copy now carries
// the route's provenance and not the earlier hop's; every other header is
// the message's and stays, a driver's own mapped name under the prefix
// among them.
func TestRunDeadLetterCopyKeepsNoEarlierHopsProvenance(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders.retry.1", "orders.dlq")
	c := consumeOn(t, cl, "orders.retry.1", "billing")
	dlq := consumeOn(t, cl, "orders.dlq", "audit")
	earlier := []string{
		mq.ReservedHeaderPrefix + "origin-partition",
		mq.ReservedHeaderPrefix + "origin-offset",
		mq.ReservedHeaderPrefix + "dead-letter-from",
		mq.ReservedHeaderPrefix + "dead-letter-reason",
		mq.ReservedHeaderPrefix + "dead-letter-attempt",
		mq.ReservedHeaderPrefix + "dlq-origin",
		mq.ReservedHeaderPrefix + "dlq-reason",
	}
	m := &mq.Message{Body: []byte("body")}
	m.Headers.Set("content-kind", []byte("order"))
	m.Headers.Set(mq.HeaderOriginTopic, []byte("orders"))
	for _, k := range earlier {
		m.Headers.Set(k, []byte("an earlier hop's"))
	}
	m.Headers.Set(mq.ReservedHeaderPrefix+"amqp-subject", []byte("orders.created"))
	if err := cl.Publish(context.Background(), "orders.retry.1", m); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
		return errors.New("still failing")
	}), mq.WithMaxAttempts(1), mq.WithDeadLetter("orders.dlq"))
	waitFor(t, "the original to be acked", func() bool { return b.counts("orders.retry.1", "billing").acked == 1 })
	d := receiveOne(t, dlq)
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	for _, k := range earlier {
		if v, ok := d.Headers.Get(k); ok {
			t.Errorf("the dead-letter copy carries %s=%q, an earlier hop's provenance", k, v)
		}
	}
	if v, _ := d.Headers.Get(mq.HeaderOriginTopic); string(v) != "orders.retry.1" {
		t.Errorf("%s = %q, want the topic the route consumed it from", mq.HeaderOriginTopic, v)
	}
	for k, want := range map[string]string{"content-kind": "order", mq.ReservedHeaderPrefix + "amqp-subject": "orders.created"} {
		if v, ok := d.Headers.Get(k); !ok || string(v) != want {
			t.Errorf("the dead-letter copy carries %s=%q (present %v), want the message's %q", k, v, ok, want)
		}
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("acking the dead-lettered message: %v", err)
	}
}

// TestRunDeadLetterCopyFitsTheHeaderLimit: the route adds up to five
// provenance headers to the message's own, and the publisher refuses a copy
// with more headers than the driver's MaxHeaderCount before any I/O. SQS
// advertises nine, so a message with six or more headers of its own was
// refused there and requeued on every delivery, and one with five on its
// first delivery, whose copy carries HeaderFirstDeliveredAt. The route now
// gives up its provenance, the last written first, until the copy fits, and
// keeps every header of the message's own.
func TestRunDeadLetterCopyFitsTheHeaderLimit(t *testing.T) {
	const limit = 9
	written := []string{
		mq.HeaderOriginTopic, mq.HeaderOriginSubscription, mq.HeaderAttempts, mq.HeaderFailure, mq.HeaderFirstDeliveredAt,
	}
	for _, own := range []int{4, 5, 6, limit} {
		t.Run(strconv.Itoa(own)+" headers of its own", func(t *testing.T) {
			cl, b := openFakeWith(t, fakeConfig{maxHeaders: limit}, "orders", "orders.dlq")
			c := consume(t, cl, mq.ConsumerConfig{})
			dlq := consumeOn(t, cl, "orders.dlq", "audit")
			m := &mq.Message{Body: []byte("body")}
			for i := range own {
				m.Headers.Set("h"+strconv.Itoa(i), []byte("v"))
			}
			if err := cl.Publish(context.Background(), "orders", m); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				return errors.New("broken")
			}), mq.WithMaxAttempts(1), mq.WithDeadLetter("orders.dlq"))
			waitFor(t, "the original to be acked", func() bool { return b.counts("orders", "billing").acked == 1 })
			d := receiveOne(t, dlq)
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled", err)
			}
			if st := c.Stats(); st.DeadLetterFailures != 0 || st.DeadLetterPublished != 1 {
				t.Errorf("DeadLetterFailures = %d and DeadLetterPublished = %d, want 0 and 1", st.DeadLetterFailures, st.DeadLetterPublished)
			}
			if n := d.Headers.Len(); n > limit {
				t.Errorf("the copy carries %d headers, more than the limit of %d", n, limit)
			}
			for i := range own {
				if _, ok := d.Headers.Get("h" + strconv.Itoa(i)); !ok {
					t.Errorf("the copy lost the message's own header h%d", i)
				}
			}
			kept := min(len(written), limit-own)
			for i, k := range written {
				if _, ok := d.Headers.Get(k); ok != (i < kept) {
					t.Errorf("%s present = %v, want %v: the route gives up its provenance from the last written, and only as far as the limit needs",
						k, ok, i < kept)
				}
			}
			if err := d.Ack(); err != nil {
				t.Fatalf("acking the dead-lettered message: %v", err)
			}
		})
	}
}

// TestRunDeadLetterFailureFitsEveryDriver: the route's publisher publishes in
// MetadataNativeStrict, and Pub/Sub refuses an attribute value over 1,024
// bytes or one that is not valid UTF-8 there, so a handler whose error was
// long or carried arbitrary bytes had its dead-letter copy refused and its
// message redelivered for ever. The copy's HeaderFailure is now valid UTF-8,
// at most 1,024 bytes, and ends in "..." when the reason was cut.
func TestRunDeadLetterFailureFitsEveryDriver(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders", "orders.dlq")
	c := consume(t, cl, mq.ConsumerConfig{})
	dlq := consumeOn(t, cl, "orders.dlq", "audit")
	publishN(t, cl, 1)
	cause := errors.New("decode failed: \xff\xfe " + strings.Repeat("é", 800))
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return cause }),
		mq.WithMaxAttempts(1),
		mq.WithDeadLetter("orders.dlq"),
	)
	waitFor(t, "the original to be acked", func() bool { return b.counts("orders", "billing").acked == 1 })
	d := receiveOne(t, dlq)
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	v, ok := d.Headers.Get(mq.HeaderFailure)
	if !ok {
		t.Fatalf("the dead-letter copy carries no %s", mq.HeaderFailure)
	}
	if len(v) > 1024 || !utf8.Valid(v) || !bytes.HasSuffix(v, []byte("...")) || !bytes.HasPrefix(v, []byte("decode failed: � ")) {
		t.Errorf("%s is %d bytes, valid UTF-8 = %v, starting %q and ending %q: want at most 1,024 bytes of valid UTF-8, "+
			"the invalid bytes replaced and the cut marked", mq.HeaderFailure, len(v), utf8.Valid(v), v[:min(len(v), 20)], v[max(0, len(v)-5):])
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("acking the dead-lettered message: %v", err)
	}
}

// --- requeues the driver cannot delay ---------------------------------------

// callLog records when, measured from start, each handler call began.
type callLog struct {
	mu    sync.Mutex
	start time.Time
	at    []time.Duration
}

// add records one call and returns how many there have been.
func (l *callLog) add() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.at = append(l.at, time.Since(l.start))
	return len(l.at)
}

func (l *callLog) calls() []time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.at)
}

// TestRunHoldsARetryTheDriverCannotDelay: a relaxed retry goes back to the
// broker after the backoff, and a driver that cannot delay a redelivery,
// because it has no delayed redelivery or refuses this delay as unsupported,
// was asked for an immediate one instead. The message came straight back and
// failed again as fast as the broker could deliver it, for ever on a broker
// that counts no attempts. The runner now holds the delivery for the backoff
// and gives it back then: one handler call per backoff.
func TestRunHoldsARetryTheDriverCannotDelay(t *testing.T) {
	const backoff = 100 * time.Millisecond
	for _, tc := range []struct {
		name string
		cfg  fakeConfig
		// refusals is how many SettleFailures the driver's refusals count
		// per retry: a driver never asked for a delay refuses none.
		refusals int64
	}{
		{"no delayed redelivery", fakeConfig{countless: true}, 0},
		{"a delay the driver refuses", fakeConfig{countless: true, delayed: true, delayCeiling: time.Millisecond}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(tc.cfg, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				log := &callLog{start: time.Now()}
				done := make(chan error, 1)
				go func() {
					done <- c.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
						if log.add() >= 30 {
							cancel() // a loop that never waits is stopped here
						}
						return errors.New("not yet")
					}), mq.WithOrderingByKey(mq.OrderingRelaxed), mq.WithRetryBackoff(mq.ConstantBackoff(backoff)))
				}()
				time.Sleep(10*backoff + backoff/2)
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Errorf("Run = %v, want context.Canceled", err)
				}
				calls := log.calls()
				want := make([]time.Duration, 11)
				for i := range want {
					want[i] = time.Duration(i) * backoff
				}
				if !slices.Equal(calls, want) {
					t.Errorf("the handler was called %d times, at %v; want once per backoff, at %v", len(calls), calls, want)
				}
				// Every hold ended in one requeue, the last when the run
				// stopped, and the stop left nothing in flight.
				if got := b.counts("orders", "billing"); got.requeued != len(calls) || got.inflight != 0 {
					t.Errorf("counts = %+v, want %d requeues and nothing in flight", got, len(calls))
				}
				st := c.Stats()
				if st.Nacked != int64(len(calls)) || st.InFlight != 0 || st.SettleFailures != tc.refusals*int64(len(calls)) {
					t.Errorf("Stats = %+v, want Nacked %d, InFlight 0 and SettleFailures %d", st, len(calls), tc.refusals*int64(len(calls)))
				}
			})
		})
	}
}

// TestRunHoldsARetryTheDriverCannotDelayWithinTheBound is the same on a
// broker that counts attempts, a RabbitMQ quorum queue say: the attempts used
// to run out within milliseconds of the first failure, and now take the
// backoff between them.
func TestRunHoldsARetryTheDriverCannotDelayWithinTheBound(t *testing.T) {
	const backoff = 100 * time.Millisecond
	synctest.Test(t, func(t *testing.T) {
		b := newFakeBroker(fakeConfig{delayed: true, delayCeiling: time.Millisecond}, "orders")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		log := &callLog{start: time.Now()}
		err := c.Run(context.Background(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			log.add()
			return errors.New("broken")
		}), mq.WithOrderingByKey(mq.OrderingRelaxed), mq.WithRetryBackoff(mq.ConstantBackoff(backoff)), mq.WithMaxAttempts(5))
		if !errors.Is(err, mq.ErrPoisonMessage) {
			t.Errorf("Run = %v, want the poison halt once the attempts are spent", err)
		}
		want := []time.Duration{0, backoff, 2 * backoff, 3 * backoff, 4 * backoff}
		if got := log.calls(); !slices.Equal(got, want) {
			t.Errorf("the handler was called at %v, want at %v", got, want)
		}
	})
}

// TestRunHoldsADeliveryOffItsWorkerAndInItsSlot: a held delivery does not
// keep its worker, so the next delivery is handled at once on the one worker
// there is; it does keep its admission slot, so with one slot the runner
// fetches nothing more until the hold ends.
func TestRunHoldsADeliveryOffItsWorkerAndInItsSlot(t *testing.T) {
	const backoff = time.Second
	for _, tc := range []struct {
		name     string
		inFlight int
		// want is when the handler was called, in order.
		want []time.Duration
	}{
		// Two slots: both first attempts at once on the one worker, then
		// the two redeliveries after the backoff.
		{"its worker moves on", 2, []time.Duration{0, 0, backoff, backoff}},
		// One slot: the second message waits for the first's hold.
		{"its slot stays taken", 1, []time.Duration{0, backoff, backoff, 2 * backoff}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{Prefetch: 2})
				publishN(t, cl, 2)
				log := &callLog{start: time.Now()}
				run := startRun(t, c, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
					log.add()
					if d.Attempt == 1 {
						return errors.New("first attempt fails")
					}
					return nil
				}), mq.WithConcurrency(1), mq.WithMaxInFlight(tc.inFlight),
					mq.WithOrderingByKey(mq.OrderingRelaxed), mq.WithRetryBackoff(mq.ConstantBackoff(backoff)))
				time.Sleep(3 * backoff)
				synctest.Wait()
				if err := run.stop(); !errors.Is(err, context.Canceled) {
					t.Errorf("Run = %v, want context.Canceled", err)
				}
				if got := log.calls(); !slices.Equal(got, tc.want) {
					t.Errorf("the handler was called at %v, want at %v", got, tc.want)
				}
				if got := b.counts("orders", "billing"); got.acked != 2 || got.requeued != 2 {
					t.Errorf("counts = %+v, want both messages requeued once and then acked", got)
				}
			})
		})
	}
}

// TestRunGivesBackItsHeldDeliveriesWhenItStops: whatever stops the run, a
// delivery it holds for a backoff goes back to the broker at once, before
// the consumer's source and the backend close, and the stop does not wait
// for the backoff.
func TestRunGivesBackItsHeldDeliveriesWhenItStops(t *testing.T) {
	for _, stop := range []string{"Run's context", "consumer Shutdown", "consumer Close", "client Shutdown", "client Close"} {
		t.Run(stop, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 3)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var failed atomic.Int64
				done := make(chan error, 1)
				go func() {
					done <- c.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
						if d.Attempt == 1 {
							failed.Add(1)
							return errors.New("first attempt fails")
						}
						return nil
					}), mq.WithConcurrency(1), mq.WithOrderingByKey(mq.OrderingRelaxed),
						mq.WithRetryBackoff(mq.ConstantBackoff(time.Hour)))
				}()
				synctest.Wait()
				if n := failed.Load(); n != 3 {
					t.Fatalf("%d first attempts failed before the stop, want 3", n)
				}
				start := time.Now()
				sctx, scancel := context.WithTimeout(context.Background(), time.Minute)
				defer scancel()
				switch stop {
				case "Run's context":
					cancel()
				case "consumer Shutdown":
					_ = c.Shutdown(sctx)
				case "consumer Close":
					_ = c.Close()
				case "client Shutdown":
					_ = cl.Shutdown(sctx)
				case "client Close":
					_ = cl.Close()
				}
				if err := <-done; !errors.Is(err, context.Canceled) && !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want context.Canceled or ErrClosed", err)
				}
				if took := time.Since(start); took != 0 {
					t.Errorf("the stop took %v: it waited for the backoff of a held delivery", took)
				}
				if got := b.counts("orders", "billing"); got.requeued != 3 || got.acked != 0 || got.inflight != 0 {
					t.Errorf("counts = %+v, want the three held deliveries requeued and nothing acked or in flight", got)
				}
				log := b.eventLog()
				last := lastIndexOfEvent(log, "requeue")
				for _, closed := range []string{"source-close", "backend-close"} {
					if at := indexOfEvent(log, closed); at >= 0 && at < last {
						t.Errorf("events %v: %s came before the last requeue", log, closed)
					}
				}
				// A prompt Close has cancelled the consumer's settlements by
				// the time the run gives the deliveries back, as it does a
				// handler's, and the source's close returns them to the
				// broker instead: it holds nothing, as InFlight says.
				st := c.Stats()
				prompt := strings.HasSuffix(stop, "Close")
				if st.InFlight != 0 || st.Acked != 0 || !prompt && st.Nacked != 3 {
					t.Errorf("Stats = %+v, want nothing in flight or acked, and Nacked 3 unless the Close was prompt", st)
				}
			})
		})
	}
}

// slowNack is the fake broker with a negative settlement that takes took to
// answer: a broker round trip, an SQS ChangeMessageVisibility say.
type slowNack struct {
	*fakeBroker
	took time.Duration
}

// OpenSource wraps the fake's source so that its requeues are slow.
func (b slowNack) OpenSource(ctx context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	src, err := b.fakeBroker.OpenSource(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return slowNackSource{Source: src, took: b.took}, nil
}

// slowNackSource is a fake source whose settler requeues slowly.
type slowNackSource struct {
	mq.Source
	took time.Duration
}

// Settler wraps the fake's settler.
func (s slowNackSource) Settler() mq.Settler {
	return slowNackSettler{Settler: s.Source.Settler(), took: s.took}
}

// slowNackSettler is a fake settler whose Nack takes took.
type slowNackSettler struct {
	mq.Settler
	took time.Duration
}

// Nack waits took, or for its context, and then requeues as the fake does.
func (s slowNackSettler) Nack(ctx context.Context, d *mq.DriverDelivery, o mq.NackOptions) error {
	t := time.NewTimer(s.took)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.Settler.Nack(ctx, d, o)
}

// TestRunDrainTimeoutRunsWhileTheHeldDeliveriesGoBack: WithDrainTimeout says
// a stopping runner waits at most that long for the handlers in flight, and
// then cancels their contexts. Its timer started only once the park had given
// back every held delivery, one requeue at a time, so a handler in flight was
// cut, and Run returned, a requeue round trip late for every held delivery.
// The patience now runs from the stop.
func TestRunDrainTimeoutRunsWhileTheHeldDeliveriesGoBack(t *testing.T) {
	const (
		held  = 10
		took  = time.Second
		drain = 2 * time.Second
	)
	for _, stop := range []string{"Run's context", "ConsumerHandle.Drain"} {
		t.Run(stop, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fb := newFakeBroker(fakeConfig{countless: true, lease: -1}, "orders")
				cl := mq.NewClient(slowNack{fakeBroker: fb, took: took})
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{Prefetch: 16, MaxInFlight: 16})
				for i := range held {
					m := &mq.Message{Key: []byte{'p', byte('a' + i)}, Body: []byte("poison")}
					if err := cl.Publish(context.Background(), "orders", m); err != nil {
						t.Fatal(err)
					}
				}
				if err := cl.Publish(context.Background(), "orders", &mq.Message{Key: []byte("slow"), Body: []byte("slow")}); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var failed atomic.Int32
				slowStarted := make(chan struct{})
				var cutAt atomic.Int64
				done := make(chan error, 1)
				start := time.Now()
				go func() {
					done <- c.Run(ctx, mq.HandlerFunc(func(hctx context.Context, d *mq.Delivery) error {
						if string(d.Key) == "slow" {
							close(slowStarted)
							<-hctx.Done()
							cutAt.Store(int64(time.Since(start)))
							return hctx.Err()
						}
						failed.Add(1)
						return errors.New("not yet")
					}),
						mq.WithOrderingByKey(mq.OrderingRelaxed),
						mq.WithConcurrency(4),
						mq.WithRetryBackoff(mq.ConstantBackoff(time.Hour)),
						mq.WithDrainTimeout(drain))
				}()
				<-slowStarted
				synctest.Wait()
				if got := failed.Load(); got != held {
					t.Fatalf("%d deliveries handled and held before the stop, want %d", got, held)
				}
				stoppedAt := time.Since(start)
				switch stop {
				case "Run's context":
					cancel()
				case "ConsumerHandle.Drain":
					dctx, dcancel := context.WithTimeout(context.Background(), time.Hour)
					defer dcancel()
					_ = c.Drain(dctx)
				}
				if err := <-done; !errors.Is(err, context.Canceled) && !errors.Is(err, mq.ErrClosed) {
					t.Errorf("Run = %v, want context.Canceled or ErrClosed", err)
				}
				if cut := time.Duration(cutAt.Load()) - stoppedAt; cut != drain {
					t.Errorf("the handler in flight was cut %v after the stop, want WithDrainTimeout's %v: the drain's "+
						"timer started only after the %d held deliveries went back, %v each", cut, drain, held, took)
				}
				if got := fb.counts("orders", "billing"); got.requeued != held+1 {
					t.Errorf("counts = %+v, want the %d held deliveries and the cut one requeued", got, held)
				}
			})
		})
	}
}

// TestRunHoldsOnlyADeliveryItCanStillRequeue: a source with no settlement at
// all, NATS Core's, can requeue nothing, so a delivery whose retry it cannot
// delay is not held for the delay either: its slot would be taken for the
// whole backoff by a delivery nothing can give back. With one slot, the next
// message is handled at once.
func TestRunHoldsOnlyADeliveryItCanStillRequeue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newFakeBroker(fakeConfig{noSettler: true}, "orders")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 2)
		log := &callLog{start: time.Now()}
		run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			log.add()
			return errors.New("fails")
		}), mq.WithMaxInFlight(1), mq.WithOrderingByKey(mq.OrderingRelaxed),
			mq.WithRetryBackoff(mq.ConstantBackoff(time.Hour)))
		time.Sleep(time.Minute)
		synctest.Wait()
		if err := run.stop(); !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want context.Canceled", err)
		}
		if got, want := log.calls(), []time.Duration{0, 0}; !slices.Equal(got, want) {
			t.Errorf("the handler was called at %v, want both messages at once, at %v", got, want)
		}
	})
}

// TestRunHoldEndsQuietlyWhenTheBrokerTookTheDeliveryBack: a broker can end a
// held delivery's lease the driver never reported, as RabbitMQ's consumer
// timeout does, and redeliver the message while the runner holds it. The
// redelivery is handled at once, and when the hold ends the requeue is
// answered ErrLeaseLost: one settlement failure, no retry and no requeue
// counted, and nothing left in flight for that delivery.
func TestRunHoldEndsQuietlyWhenTheBrokerTookTheDeliveryBack(t *testing.T) {
	const backoff, timeout = time.Hour, 30 * time.Minute
	synctest.Test(t, func(t *testing.T) {
		// No lease is reported, so nothing cuts the hold short.
		b := newFakeBroker(fakeConfig{lease: -1}, "orders")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		log := &callLog{start: time.Now()}
		run := startRun(t, c, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
			log.add()
			if d.Attempt <= 2 {
				return errors.New("fails")
			}
			return nil
		}), mq.WithOrderingByKey(mq.OrderingRelaxed), mq.WithRetryBackoff(mq.ConstantBackoff(backoff)))
		synctest.Wait()
		// The broker's consumer timeout takes the held delivery back and
		// redelivers it, and the redelivery fails and is held in its turn.
		time.Sleep(timeout)
		b.expire("orders", "billing")
		synctest.Wait()
		// The first hold ends.
		time.Sleep(backoff - timeout)
		synctest.Wait()
		st := c.Stats()
		if st.SettleFailures != 1 || st.Nacked != 0 || st.InFlight != 1 {
			t.Errorf("after the first hold ended Stats were %+v, want one settlement failure (its requeue answered "+
				"ErrLeaseLost), nothing requeued and only the second hold in flight", st)
		}
		if got := countEvents(b.eventLog(), "settle-enter"); got != 1 {
			t.Errorf("%d settlements reached the driver, want the one requeue of the first hold, offered once", got)
		}
		// The second hold ends and its requeue is accepted; the third
		// delivery succeeds.
		time.Sleep(backoff)
		synctest.Wait()
		if err := run.stop(); !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want context.Canceled", err)
		}
		if got, want := log.calls(), []time.Duration{0, timeout, timeout + backoff}; !slices.Equal(got, want) {
			t.Errorf("the handler was called at %v, want at %v", got, want)
		}
		if st := c.Stats(); st.Nacked != 1 || st.Acked != 1 || st.SettleFailures != 1 || st.InFlight != 0 {
			t.Errorf("Stats = %+v, want one requeue, one ack and the one lost requeue counted", st)
		}
	})
}

// countEvents is how many times name is in the log.
func countEvents(log []string, name string) int {
	n := 0
	for _, e := range log {
		if e == name {
			n++
		}
	}
	return n
}

// TestRunEndsTheOtherHoldsWhileARefusedRequeueWaitsForItsRetry: two
// deliveries are held because the driver has no delayed redelivery, each cut
// to half of its 30s lease, and the driver refuses the first requeue that
// ends a hold, once and definitely. That requeue is offered again a backoff
// later, as any refused settlement is, and the other hold ends at its cut.
// The park used to sit out the retry's pause on its one goroutine before it
// ended any other hold, so the other delivery went back a backoff late and
// past its lease, which is what the cut exists to prevent.
func TestRunEndsTheOtherHoldsWhileARefusedRequeueWaitsForItsRetry(t *testing.T) {
	const backoff = time.Minute
	synctest.Test(t, func(t *testing.T) {
		b := newFakeBroker(fakeConfig{}, "orders")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		c := consume(t, cl, mq.ConsumerConfig{Prefetch: 2})
		publishN(t, cl, 2)
		log := &callLog{start: time.Now()}
		run := startRun(t, c, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
			log.add()
			if d.Attempt == 1 {
				return errors.New("first attempt fails")
			}
			return nil
		}), mq.WithMaxInFlight(2), mq.WithOrderingByKey(mq.OrderingRelaxed),
			mq.WithRetryBackoff(mq.ConstantBackoff(backoff)))
		synctest.Wait()
		// Both deliveries are held now.
		b.mu.Lock()
		b.settlerFails = 1
		b.mu.Unlock()
		time.Sleep(3 * backoff)
		synctest.Wait()
		if err := run.stop(); !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want context.Canceled", err)
		}
		const cut = fakeLease / 2
		if got, want := log.calls(), []time.Duration{0, 0, cut, cut + backoff}; !slices.Equal(got, want) {
			t.Errorf("the handler was called at %v, want at %v: the hold whose requeue the driver took ends at its cut, "+
				"and the refused requeue is offered again a backoff later", got, want)
		}
		if st := c.Stats(); st.SettleFailures != 1 || st.Nacked != 2 || st.Acked != 2 || st.InFlight != 0 {
			t.Errorf("Stats = %+v, want the one refused requeue, both deliveries requeued and both redeliveries acked", st)
		}
	})
}

// stepBackoff waits attempt times its step, so a test can tell which
// attempt a wait was asked for.
type stepBackoff time.Duration

// Delay implements mq.Backoff.
func (b stepBackoff) Delay(attempt int) time.Duration {
	return time.Duration(attempt) * time.Duration(b)
}

// TestRunRetriesAHoldsRefusedRequeueOnTheBackoff: the requeue that ends a
// hold is retried as any refused settlement is: offered again after the
// backoff of attempts 2 and 3, and given up as lost after those two retries.
// A run that stops while the retry waits makes its retries at once, a
// refusal of one included.
func TestRunRetriesAHoldsRefusedRequeueOnTheBackoff(t *testing.T) {
	const step = time.Minute
	const cut = fakeLease / 2
	start := func(t *testing.T, fails int) (*fakeBroker, *mq.ConsumerHandle, *runHandle) {
		b := newFakeBroker(fakeConfig{}, "orders")
		cl := mq.NewClient(b)
		t.Cleanup(func() { _ = cl.Close() })
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			return errors.New("fails")
		}), mq.WithOrderingByKey(mq.OrderingRelaxed), mq.WithRetryBackoff(stepBackoff(step)))
		synctest.Wait()
		b.mu.Lock()
		b.settlerFails = fails
		b.mu.Unlock()
		time.Sleep(cut)
		synctest.Wait()
		if st := c.Stats(); st.SettleFailures != 1 || st.InFlight != 1 {
			t.Fatalf("when the hold ended Stats were %+v, want its requeue refused once and the delivery still in flight", st)
		}
		return b, c, run
	}
	t.Run("its retries run out", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			b, c, run := start(t, 3) // the requeue and both its retries
			for i, pause := range []time.Duration{2 * step, 3 * step} {
				time.Sleep(pause - time.Second)
				synctest.Wait()
				if got := c.Stats().SettleFailures; got != int64(i+1) {
					t.Fatalf("a second before retry %d was due, SettleFailures = %d, want %d", i+1, got, i+1)
				}
				time.Sleep(time.Second)
				synctest.Wait()
				if got := c.Stats().SettleFailures; got != int64(i+2) {
					t.Fatalf("when retry %d was due, SettleFailures = %d, want %d", i+1, got, i+2)
				}
			}
			if st := c.Stats(); st.InFlight != 0 || st.Nacked != 0 {
				t.Errorf("Stats = %+v, want the delivery given up after its retries", st)
			}
			if got := b.counts("orders", "billing"); got.inflight != 1 || got.requeued != 0 {
				t.Errorf("counts = %+v, want the message still the broker's to redeliver", got)
			}
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Errorf("Run = %v, want context.Canceled", err)
			}
		})
	})
	t.Run("the run stops while the retry waits", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// The retry the stop makes is refused too, and the last one
			// is placed.
			b, c, run := start(t, 2)
			time.Sleep(step)
			synctest.Wait()
			begin := time.Now()
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Errorf("Run = %v, want context.Canceled", err)
			}
			if took := time.Since(begin); took != 0 {
				t.Errorf("the stop took %v: it waited for the retries' backoff", took)
			}
			if got := b.counts("orders", "billing"); got.requeued != 1 || got.inflight != 0 {
				t.Errorf("counts = %+v, want the delivery requeued by the last retry the stop made", got)
			}
			if st := c.Stats(); st.Nacked != 1 || st.SettleFailures != 2 || st.InFlight != 0 {
				t.Errorf("Stats = %+v, want two refused requeues and the last retry placed", st)
			}
		})
	})
}

// TestRunDoesNotHoldADeliveryAnEmulatedNackPutsBack: a driver whose negative
// settlement is emulated, Kafka's or Redis Streams', does more than put the
// delivery back: Kafka's Stop strategy stops the partition behind it, its
// RetryTopic strategy moves the message on, and the Redis stop arm holds the
// stream's entries behind it. A hold in the runner breaks all three: the
// entries behind it are handed out and the offset stays uncommitted while it
// lasts. So such a driver keeps the immediate requeue, delay or not.
func TestRunDoesNotHoldADeliveryAnEmulatedNackPutsBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newFakeBroker(fakeConfig{countless: true, emulatedNack: true}, "orders")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		log := &callLog{start: time.Now()}
		done := make(chan error, 1)
		go func() {
			done <- c.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				if log.add() >= 3 {
					cancel()
				}
				return errors.New("not yet")
			}), mq.WithOrderingByKey(mq.OrderingRelaxed), mq.WithRetryBackoff(mq.ConstantBackoff(time.Hour)))
		}()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want context.Canceled", err)
		}
		// A fourth call may come: the fetch waiting when the third call
		// cancelled Run's context can already have taken the requeued
		// delivery, and Run handles every delivery it has accepted. What
		// matters is that no call waited for the backoff.
		got := log.calls()
		if len(got) < 3 || slices.ContainsFunc(got, func(d time.Duration) bool { return d != 0 }) {
			t.Errorf("the handler was called at %v, want each requeue at once: three calls or more, all at 0s", got)
		}
	})
}

// TestRunEndsAHoldWhenItsLeaseExtensionIsRefused: under WithLeaseExtension the
// runner holds a delivery for its whole delay, because it keeps the lease
// alive. A driver refuses an extension past its own ceiling, NSQ's touch cap,
// SQS's twelve hours, Pub/Sub's MaxExtension, and the hold used to go on
// regardless: the broker redelivered the message when the lease ran out, and
// the stale copy kept its slot until the full delay. The refusal now ends the
// hold, and the delivery goes back while the lease still has a lead left.
func TestRunEndsAHoldWhenItsLeaseExtensionIsRefused(t *testing.T) {
	const lease, lead, backoff = time.Minute, 15 * time.Second, time.Hour
	for _, tc := range []struct {
		name string
		opts []mq.RunOption
		// refused is when the driver refuses the runner's extension.
		refused time.Duration
	}{
		{"under WithLeaseExtension", []mq.RunOption{mq.WithOrderingByKey(mq.OrderingRelaxed), mq.WithLeaseExtension(lead)}, lease - lead},
		// An ordered run extends a lease without the option, a quarter of it
		// before its end.
		{"in an ordered run", requeuesExhausted(), lease * 3 / 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(fakeConfig{lease: lease, extend: true}, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				log := &callLog{start: time.Now()}
				run := startRun(t, c, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
					log.add()
					if d.Attempt == 1 {
						return errors.New("first attempt fails")
					}
					return nil
				}), append(tc.opts, mq.WithRetryBackoff(mq.ConstantBackoff(backoff)))...)
				synctest.Wait()
				// The delivery is held now, on the strength of the lease the
				// runner extends, and the driver refuses the next extension.
				b.mu.Lock()
				b.settlerFails = 1
				b.mu.Unlock()
				time.Sleep(2 * lease)
				synctest.Wait()
				if err := run.stop(); !errors.Is(err, context.Canceled) {
					t.Errorf("Run = %v, want context.Canceled", err)
				}
				if got, want := log.calls(), []time.Duration{0, tc.refused}; !slices.Equal(got, want) {
					t.Errorf("the handler was called at %v, want the held delivery back when its extension was refused, at %v", got, want)
				}
				if st := c.Stats(); st.LeaseExtensionFailures != 1 || st.Nacked != 1 || st.Acked != 1 || st.InFlight != 0 {
					t.Errorf("Stats = %+v, want the refused extension, the requeue it ended the hold with and the ack", st)
				}
			})
		})
	}
}

// requeuesExhausted is a strictly ordered run that holds off its worker, for
// the backoff, a message whose one attempt has failed.
func requeuesExhausted() []mq.RunOption {
	return []mq.RunOption{mq.WithOrderingByKey(), mq.WithMaxAttempts(1), mq.WithFailurePolicy(mq.FailureInfiniteRequeue)}
}

// TestRunHoldsADeliveryWithinItsLease: a delivery held for a delay the driver
// could not make goes back while the broker still holds it for this
// consumer. With a lease the runner is not keeping alive, a hold longer than
// half of what is left of the lease is cut to that half, as a postponement
// is; held to its end, the delivery would be redelivered underneath the hold.
// With WithLeaseExtension, and in an ordered run, the runner goes on extending
// the lease while it holds the delivery, and the hold lasts its whole delay,
// but only on a driver that claims FeatureExtendLease. One that does not is not
// extended, whatever its settler offers, and its hold is cut as a lease nobody
// extends.
func TestRunHoldsADeliveryWithinItsLease(t *testing.T) {
	const lease, backoff = time.Minute, time.Hour
	for _, tc := range []struct {
		name string
		cfg  fakeConfig
		opts []mq.RunOption
		// back is when the held delivery was handled again.
		back time.Duration
		// extended reports whether the runner extended the lease.
		extended bool
	}{
		{"a lease nobody extends", fakeConfig{lease: lease}, nil, lease / 2, false},
		{"a lease the runner extends", fakeConfig{lease: lease, extend: true}, []mq.RunOption{mq.WithLeaseExtension(lease / 4)}, backoff, true},
		{
			"a lease the driver does not claim to extend",
			fakeConfig{lease: lease, extend: true, extendUnclaimed: true},
			[]mq.RunOption{mq.WithLeaseExtension(lease / 4)},
			lease / 2, false,
		},
		{"an ordered run, and a lease nobody extends", fakeConfig{lease: lease}, requeuesExhausted(), lease / 2, false},
		{"an ordered run, which extends the lease", fakeConfig{lease: lease, extend: true}, requeuesExhausted(), backoff, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newFakeBroker(tc.cfg, "orders")
				cl := mq.NewClient(b)
				defer func() { _ = cl.Close() }()
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				log := &callLog{start: time.Now()}
				opts := append([]mq.RunOption{mq.WithOrderingByKey(mq.OrderingRelaxed), mq.WithRetryBackoff(mq.ConstantBackoff(backoff))}, tc.opts...)
				run := startRun(t, c, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
					log.add()
					if d.Attempt == 1 {
						return errors.New("first attempt fails")
					}
					return nil
				}), opts...)
				for range 4 {
					// The broker's own sweep, every quarter of the lease: it
					// takes the delivery back only if its lease has run out.
					time.Sleep(lease / 4)
					synctest.Wait()
					if took := b.expireLeases("orders", "billing"); took != 0 {
						t.Errorf("the broker took back %d held deliveries whose lease had run out", took)
					}
				}
				time.Sleep(backoff)
				synctest.Wait()
				if err := run.stop(); !errors.Is(err, context.Canceled) {
					t.Errorf("Run = %v, want context.Canceled", err)
				}
				if got, want := log.calls(), []time.Duration{0, tc.back}; !slices.Equal(got, want) {
					t.Errorf("the handler was called at %v, want at %v", got, want)
				}
				if got := b.counts("orders", "billing"); got.requeued != 1 || got.acked != 1 || (got.extended > 0) != tc.extended {
					t.Errorf("counts = %+v, want one requeue, by the hold, the redelivery acked, and the lease extended: %t", got, tc.extended)
				}
				// The hold's lease ticket goes before its requeue (endHold), so
				// no extension falls due at the instant the hold ends and meets
				// the requeue.
				if st := c.Stats(); (st.LeaseExtensions > 0) != tc.extended || st.LeaseExtensionFailures != 0 {
					t.Errorf("Stats = %+v, want lease extensions counted: %t, and none refused", st, tc.extended)
				}
			})
		})
	}
}

// TestRunNeverAcksAfterAFailedDeadLetterPublish is the single worst defect
// this increment could ship: an ack after a dead-letter publication that did
// not happen destroys the message in exactly the case the dead-letter topic
// exists for. The specification and ADR-011 fix the order — publish, confirm, then settle
// — and this is the negative half of it.
func TestRunNeverAcksAfterAFailedDeadLetterPublish(t *testing.T) {
	testDeadLetterPublishFailure(t, errors.New("the dead-letter broker is down"))
}

// TestRunNeverAcksAfterAnAmbiguousDeadLetterPublish is the same rule for the
// outcome nobody can resolve. An ambiguous publication may have landed, so
// acking would lose the message half the time and keeping it produces a
// duplicate in the dead-letter topic — and the at-least-once boundary makes
// the duplicate the recoverable half.
func TestRunNeverAcksAfterAnAmbiguousDeadLetterPublish(t *testing.T) {
	testDeadLetterPublishFailure(t, mq.ErrSettlementUnknown)
}

// testDeadLetterPublishFailure runs one dead-letter publication failure and
// asserts that nothing was acked and that the message is still the broker's.
func testDeadLetterPublishFailure(t *testing.T, refuse error) {
	t.Helper()
	cl, b := openFakeWith(t, fakeConfig{}, "orders", "orders.dlq")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	var refused atomic.Int64
	b.setRefuse(func(_ int, m *mq.Message) error {
		if m.Topic == "orders.dlq" {
			refused.Add(1)
			return refuse
		}
		return nil
	})
	h := &collector{fn: func(_ int, _ *mq.Delivery) error { return errors.New("undecodable") }}
	run := startRun(t, c, h,
		mq.WithMaxAttempts(1),
		mq.WithDeadLetter("orders.dlq"),
		mq.WithRetryBackoff(mq.ConstantBackoff(0)),
	)
	// The failed publication requeues the original, so the handler sees it
	// again; three rounds is enough to show the loop is a retry loop and not
	// a silent ack.
	waitFor(t, "three refused dead-letter publications", func() bool { return refused.Load() >= 3 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	counts := b.counts("orders", "billing")
	if counts.acked != 0 {
		t.Fatalf("acked = %d after a failed dead-letter publish, want 0: the specification acks only after a confirmed publish", counts.acked)
	}
	if counts.dropped != 0 || counts.deadLettered != 0 {
		t.Fatalf("counts = %+v, want the message neither dropped nor dead-lettered", counts)
	}
	if counts.ready+counts.inflight != 1 {
		t.Fatalf("counts = %+v, want the one message still redeliverable", counts)
	}
	if !counts.conserved() {
		t.Fatalf("The specification conservation broken: %+v", counts)
	}

	if got := c.Stats().DeadLetterFailures; got < refused.Load() {
		t.Fatalf("DeadLetterFailures = %d after %d refused publications, want at least that many", got, refused.Load())
	}
}

// TestRunDeadLetterDirectiveHaltsWhenThereIsNoDestination pins the other half
// of DeadLetter: a handler may ask for it, and a runner with nowhere
// to put the message halts rather than dropping it.
func TestRunDeadLetterDirectiveHaltsWhenThereIsNoDestination(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
		return mq.DeadLetter(errors.New("poison"))
	}))
	err := run.wait()
	if !errors.Is(err, mq.ErrPoisonMessage) {
		t.Fatalf("Run = %v, want ErrPoisonMessage", err)
	}
	if counts := b.counts("orders", "billing"); counts.acked != 0 {
		t.Fatalf("acked = %d, want 0", counts.acked)
	}
}

// --- settlement modes and admission --------------------------------------

// TestRunManualSettlementSettlesNothing pins Manual mode: the handler
// owns the delivery and the runner never touches it.
func TestRunManualSettlementSettlesNothing(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 2)
	h := &collector{fn: func(n int, d *mq.Delivery) error {
		if n == 1 {
			return d.Ack()
		}
		return nil
	}}
	run := startRun(t, c, h, mq.WithSettlement(mq.SettlementManual))
	waitFor(t, "both deliveries", func() bool { return h.count() == 2 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	counts := b.counts("orders", "billing")
	if counts.acked != 1 {
		t.Fatalf("acked = %d, want 1: only the delivery the handler settled", counts.acked)
	}
}

// TestRunManualSettlementLeavesAKeptDeliveryItsOwn is a handler under
// SettlementManual that keeps its delivery to settle later, which is what the
// mode is for. The runner reused the storage behind the *Delivery it had
// handed over for the next delivery as soon as the handler returned, so the
// kept pointer named the next message, its Ack settled that one before its
// handler had decided, and the message the handler kept stayed in flight.
func TestRunManualSettlementLeavesAKeptDeliveryItsOwn(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{lease: -1}, "orders")
	// One slot, so the second delivery is fetched into the first one's.
	c := consume(t, cl, mq.ConsumerConfig{Prefetch: 1, MaxInFlight: 1})
	publishN(t, cl, 2)
	var kept *mq.Delivery
	inSecond := make(chan struct{})
	release := make(chan struct{})
	secondSettled := make(chan bool, 1)
	h := &collector{fn: func(n int, d *mq.Delivery) error {
		if n == 1 {
			kept = d
			return nil
		}
		close(inSecond)
		<-release
		secondSettled <- d.Settled()
		return nil
	}}
	run := startRun(t, c, h, mq.WithSettlement(mq.SettlementManual))
	<-inSecond
	id := kept.ID
	err := kept.Ack()
	close(release)
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if id != "0" || err != nil {
		t.Fatalf("the kept delivery named message %q and its Ack = %v, want message \"0\" acked", id, err)
	}
	if <-secondSettled {
		t.Fatal("the second delivery was settled before its handler returned: the kept delivery's Ack reached it")
	}
	if counts := b.counts("orders", "billing"); counts.acked != 1 || counts.inflight != 1 {
		t.Fatalf("counts = %+v, want the kept message acked and the second left to its handler", counts)
	}
}

// settlementModes are the two settlement modes, named for subtests.
var settlementModes = []struct {
	name string
	mode mq.SettlementMode
}{
	{"Auto", mq.SettlementAuto},
	{"Manual", mq.SettlementManual},
}

// TestHandlerSettlesNamesWhoSettlesTheDelivery is the signal a middleware
// that records a delivery as handled reads as the handler returns. Under
// SettlementManual a delivery the handler left unsettled is one it kept, and
// may still nack, so a record made then drops the redelivery as a duplicate;
// under SettlementAuto the same delivery is a success the runner acks next.
// Nothing told the two apart: the runner put the mode nowhere a middleware
// could read it.
func TestHandlerSettlesNamesWhoSettlesTheDelivery(t *testing.T) {
	for _, m := range settlementModes {
		want := m.mode == mq.SettlementManual
		t.Run("Run/"+m.name, func(t *testing.T) {
			cl, _ := openFakeWith(t, fakeConfig{lease: -1}, "orders")
			c := consume(t, cl, mq.ConsumerConfig{})
			publishN(t, cl, 1)
			got := make(chan bool, 1)
			h := &collector{fn: func(_ int, d *mq.Delivery) error {
				got <- d.HandlerSettles()
				return d.Ack()
			}}
			run := startRun(t, c, h, mq.WithSettlement(m.mode))
			if g := <-got; g != want {
				t.Fatalf("HandlerSettles = %v for a delivery a runner under %v handed over, want %v", g, m.mode, want)
			}
			_ = run.stop()
		})
		t.Run("RunBatch/"+m.name, func(t *testing.T) {
			cl, _ := openFakeWith(t, fakeConfig{lease: -1}, "orders")
			c := consume(t, cl, mq.ConsumerConfig{})
			publishN(t, cl, 4)
			var seen, wrong atomic.Int64
			h := mq.BatchHandlerFunc(func(_ context.Context, ds []*mq.Delivery) error {
				for _, d := range ds {
					seen.Add(1)
					if d.HandlerSettles() != want {
						wrong.Add(1)
					}
					_ = d.Ack()
				}
				return nil
			})
			run := startRunBatch(t, c, h, mq.WithSettlement(m.mode))
			waitFor(t, "every delivery", func() bool { return seen.Load() == 4 })
			_ = run.stop()
			if n := wrong.Load(); n != 0 {
				t.Fatalf("HandlerSettles was not %v for %d of 4 deliveries a batch runner under %v handed over", want, n, m.mode)
			}
		})
	}
	// A source with no settlement (NATS Core): nobody can settle the
	// delivery and its message cannot come back, so the handler does not
	// settle it either. Dedup and x/idempotency read HandlerSettles as "kept
	// to be settled later" and de-duplicated nothing on such a source under
	// SettlementManual.
	t.Run("Run/Manual/no settlement", func(t *testing.T) {
		cl, _ := openFakeWith(t, fakeConfig{lease: -1, noSettler: true}, "orders")
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		got := make(chan bool, 1)
		h := &collector{fn: func(_ int, d *mq.Delivery) error {
			got <- d.HandlerSettles()
			return nil
		}}
		run := startRun(t, c, h, mq.WithSettlement(mq.SettlementManual))
		if <-got {
			t.Fatal("HandlerSettles = true for a delivery from a source with no settlement, which no one can settle")
		}
		_ = run.stop()
	})
	t.Run("RunBatch/Manual/no settlement", func(t *testing.T) {
		cl, _ := openFakeWith(t, fakeConfig{lease: -1, noSettler: true}, "orders")
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 4)
		var seen, wrong atomic.Int64
		h := mq.BatchHandlerFunc(func(_ context.Context, ds []*mq.Delivery) error {
			for _, d := range ds {
				seen.Add(1)
				if d.HandlerSettles() {
					wrong.Add(1)
				}
			}
			return nil
		})
		run := startRunBatch(t, c, h, mq.WithSettlement(mq.SettlementManual))
		waitFor(t, "every delivery", func() bool { return seen.Load() == 4 })
		_ = run.stop()
		if n := wrong.Load(); n != 0 {
			t.Fatalf("HandlerSettles was true for %d of 4 deliveries from a source with no settlement", n)
		}
	})
	t.Run("Receive", func(t *testing.T) {
		cl, _ := openFakeWith(t, fakeConfig{lease: -1}, "orders")
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		dst := make([]mq.Delivery, 1)
		ctx, cancel := context.WithTimeout(context.Background(), runWait)
		defer cancel()
		n, err := c.Receive(ctx, dst)
		if err != nil || n != 1 {
			t.Fatalf("Receive = %d, %v, want one delivery", n, err)
		}
		if dst[0].HandlerSettles() {
			t.Fatal("HandlerSettles = true for a delivery from Receive, whose caller settles it")
		}
		_ = dst[0].Ack()
	})
	t.Run("hand-built", func(t *testing.T) {
		var d mq.Delivery
		if d.HandlerSettles() {
			t.Fatal("HandlerSettles = true for a zero Delivery")
		}
	})
}

// TestRunStopsForAHandlerThatSettledItsDelivery is a handler that nacks its
// own delivery and then stops the run: by Halt, by a failure under
// OrderingStopOnFailure, or by a panic under it. Stopping the run settles
// nothing, so it does not matter that the handler settled first: the runner
// stops in either settlement mode and leaves the settlement alone. It read
// the result only for a delivery the handler had not settled, so under
// SettlementAuto, and under SettlementManual where the handler is expected to
// settle, the handler was given the same message again for as long as the
// broker redelivered it.
func TestRunStopsForAHandlerThatSettledItsDelivery(t *testing.T) {
	failed := errors.New("stop here")
	stopOnFailure := mq.WithOrderingByKey(mq.OrderingStopOnFailure)
	cases := []struct {
		name   string
		opts   []mq.RunOption
		result error
		panics bool
		poison bool
	}{
		{name: "Halt", result: mq.Halt(failed)},
		{name: "StopOnFailure", opts: []mq.RunOption{stopOnFailure}, result: failed, poison: true},
		{name: "PanicAfterTheNack", opts: []mq.RunOption{stopOnFailure}, panics: true, poison: true},
	}
	for _, m := range settlementModes {
		for _, tc := range cases {
			t.Run(m.name+"/"+tc.name, func(t *testing.T) {
				cl, b := openFakeWith(t, fakeConfig{lease: -1}, "orders")
				c := consume(t, cl, mq.ConsumerConfig{})
				publishN(t, cl, 1)
				h := &collector{fn: func(_ int, d *mq.Delivery) error {
					if err := d.Nack(); err != nil {
						return err
					}
					if tc.panics {
						panic("after the nack")
					}
					return tc.result
				}}
				run := startRun(t, c, h, append([]mq.RunOption{mq.WithSettlement(m.mode)}, tc.opts...)...)
				err := run.wait()
				var pe *mq.PoisonError
				var panicked *mq.PanicError
				switch {
				case tc.panics && (!errors.As(err, &pe) || !errors.As(err, &panicked)):
					t.Fatalf("Run = %v after %d handler calls, want a *PoisonError carrying the *PanicError", err, h.count())
				case !tc.panics && (!errors.Is(err, failed) || errors.As(err, &pe) != tc.poison):
					t.Fatalf("Run = %v after %d handler calls, want the handler's error", err, h.count())
				}
				if got := h.count(); got != 1 {
					t.Fatalf("the handler ran %d times, want once", got)
				}
				if counts := b.counts("orders", "billing"); counts.ready != 1 || counts.acked != 0 || !counts.conserved() {
					t.Fatalf("counts = %+v, want the message back where the handler's nack put it", counts)
				}
			})
		}
	}
}

// TestRunManualSettlementLeavesAPanickedHandlersDeliveryAlone is a handler
// under SettlementManual that hands its delivery to a goroutine to settle and
// then panics. The runner takes the delivery to the failure policy from its
// own slot and writes nothing into the copy the goroutine still holds. It put
// the received message back into that copy, under the goroutine reading it,
// which -race reports.
func TestRunManualSettlementLeavesAPanickedHandlersDeliveryAlone(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{lease: -1}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	read := make(chan string, 1)
	acked := make(chan error, 1)
	h := &collector{fn: func(n int, d *mq.Delivery) error {
		if n > 1 {
			return nil
		}
		go func() {
			read <- d.ID
			acked <- d.Ack()
		}()
		panic("after handing the delivery off")
	}}
	run := startRun(t, c, h, mq.WithSettlement(mq.SettlementManual), mq.WithRetryBackoff(mq.ConstantBackoff(0)))
	if id := <-read; id != "0" {
		t.Errorf("the goroutine read message %q, want \"0\"", id)
	}
	// The goroutine's Ack and the runner's requeue race for the delivery,
	// and either may win.
	if err := <-acked; err != nil && !errors.Is(err, mq.ErrAlreadySettled) && !errors.Is(err, mq.ErrSettlementInProgress) {
		t.Errorf("the goroutine's Ack = %v, want it to win or to lose to the runner's requeue", err)
	}
	waitFor(t, "the message to be settled once, by the goroutine or by the runner", func() bool {
		counts := b.counts("orders", "billing")
		return counts.acked+counts.requeued == 1
	})
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if counts := b.counts("orders", "billing"); !counts.conserved() {
		t.Fatalf("counts = %+v, want every message accounted for", counts)
	}
}

// TestRunManualSettlementTakesAPanicToTheFailurePolicy is a handler that
// panics under SettlementManual before it settles its delivery. The handler
// that owned the settlement is gone, so the delivery takes the failure policy
// as a recovered panic does under SettlementAuto: here its one attempt is
// spent and the runner halts with the panic. The runner used to drop the
// *PanicError, and the delivery stayed in flight until its lease ran out, or
// for ever on a driver with no lease.
func TestRunManualSettlementTakesAPanicToTheFailurePolicy(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{lease: -1}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 1)
	h := &collector{fn: func(int, *mq.Delivery) error { panic("boom") }}
	run := startRun(t, c, h, mq.WithSettlement(mq.SettlementManual), mq.WithMaxAttempts(1))
	err := run.wait()
	var pe *mq.PoisonError
	var panicked *mq.PanicError
	if !errors.As(err, &pe) || !errors.As(err, &panicked) {
		t.Fatalf("Run = %v, want a *PoisonError carrying the *PanicError", err)
	}
	if counts := b.counts("orders", "billing"); counts.ready != 1 || counts.inflight != 0 {
		t.Fatalf("counts = %+v, want the message given back", counts)
	}
}

// refusingAll is a middleware that fails every delivery with err before the
// handler runs, as a decoding middleware fails a body it cannot open.
func refusingAll(err error) mq.Middleware {
	return func(mq.Handler) mq.Handler {
		return mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return err })
	}
}

// TestRunManualSettlementTakesAMiddlewareRefusalToTheFailurePolicy is a
// middleware that fails a delivery before the handler runs, under
// SettlementManual: a body it cannot decrypt, decompress or check out. The
// handler was never given the delivery, so nobody else will settle it, and
// it takes the failure policy as it does under SettlementAuto. The runner
// used to read only a postponement and a panic, and the delivery stayed in
// flight until its lease ran out, came back, failed the middleware again,
// and so on: WithMaxAttempts never bounded it, the dead-letter topic never
// received it and the run never halted.
func TestRunManualSettlementTakesAMiddlewareRefusalToTheFailurePolicy(t *testing.T) {
	undecodable := errors.New("undecodable")

	t.Run("Halts", func(t *testing.T) {
		cl, b := openFakeWith(t, fakeConfig{lease: -1}, "orders")
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		h := &collector{}
		run := startRun(t, c, h, mq.WithSettlement(mq.SettlementManual),
			mq.WithMiddleware(refusingAll(undecodable)), mq.WithMaxAttempts(1))
		err := run.wait()
		var pe *mq.PoisonError
		if !errors.As(err, &pe) || !errors.Is(err, undecodable) {
			t.Fatalf("Run = %v, want a *PoisonError carrying the middleware's failure", err)
		}
		if counts := b.counts("orders", "billing"); counts.ready != 1 || counts.inflight != 0 {
			t.Fatalf("counts = %+v, want the message given back", counts)
		}
		if h.count() != 0 {
			t.Fatalf("the handler ran %d times, want 0", h.count())
		}
	})

	t.Run("DeadLettered", func(t *testing.T) {
		cl, b := openFakeWith(t, fakeConfig{lease: -1}, "orders", "orders.dlq")
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		run := startRun(t, c, &collector{}, mq.WithSettlement(mq.SettlementManual),
			mq.WithMiddleware(refusingAll(mq.DeadLetter(undecodable))), mq.WithDeadLetter("orders.dlq"))
		waitFor(t, "the message to be dead-lettered", func() bool { return c.Stats().DeadLetterPublished == 1 })
		if err := run.stop(); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		if counts := b.counts("orders", "billing"); counts.acked != 1 || counts.inflight != 0 {
			t.Fatalf("counts = %+v, want the original acked once it was dead-lettered", counts)
		}
	})

	t.Run("RetriedByTheBackoff", func(t *testing.T) {
		cl, b := openFakeWith(t, fakeConfig{lease: -1}, "orders")
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		var failed atomic.Int64
		once := func(next mq.Handler) mq.Handler {
			return mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
				if failed.Add(1) == 1 {
					return undecodable
				}
				return next.Handle(ctx, d)
			})
		}
		h := &collector{fn: func(_ int, d *mq.Delivery) error { return d.Ack() }}
		run := startRun(t, c, h, mq.WithSettlement(mq.SettlementManual),
			mq.WithMiddleware(once), mq.WithRetryBackoff(mq.ConstantBackoff(time.Millisecond)))
		waitFor(t, "the handler to be given the message again", func() bool { return h.count() == 1 })
		if err := run.stop(); !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
		if counts := b.counts("orders", "billing"); counts.requeued != 1 || counts.acked != 1 {
			t.Fatalf("counts = %+v, want the failed attempt given back and the handler's own ack", counts)
		}
	})
}

// TestRunManualSettlementLeavesAHandlersFailureToIt is the boundary of the
// test above: a failure the handler returned under SettlementManual, through
// a middleware, is still the handler's, directive or not. The handler may
// have kept its delivery to settle later, so the runner settles nothing.
func TestRunManualSettlementLeavesAHandlersFailureToIt(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{lease: -1}, "orders", "orders.dlq")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 2)
	wrapping := func(next mq.Handler) mq.Handler {
		return mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error { return next.Handle(ctx, d) })
	}
	h := &collector{fn: func(int, *mq.Delivery) error { return mq.DeadLetter(errors.New("kept to settle later")) }}
	run := startRun(t, c, h, mq.WithSettlement(mq.SettlementManual), mq.WithMiddleware(wrapping),
		mq.WithMaxAttempts(1), mq.WithDeadLetter("orders.dlq"))
	// One worker: the second handling begins once the runner is done with
	// the first.
	waitFor(t, "both deliveries", func() bool { return h.count() == 2 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if counts := b.counts("orders", "billing"); counts.inflight != 2 || c.Stats().DeadLetterPublished != 0 {
		t.Fatalf("counts = %+v, DeadLetterPublished = %d, want both left in flight to the handler",
			counts, c.Stats().DeadLetterPublished)
	}
}

// TestRunManualSettlementLetsAMiddlewareHandTheDeliveryOn is a middleware
// under SettlementManual that passes the rest of the chain to a goroutine of
// its own and returns nil, as an asynchronous pool does: the handler owns the
// delivery and settles it there. The runner read the mark the chain leaves on
// a delivery the handler was given on every return, nil included, while that
// goroutine wrote it, which -race reports. It reads the mark for a failure
// only.
func TestRunManualSettlementLetsAMiddlewareHandTheDeliveryOn(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{lease: -1}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	const n = 50
	publishN(t, cl, n)
	var wg sync.WaitGroup
	async := func(next mq.Handler) mq.Handler {
		return mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
			wg.Go(func() { _ = next.Handle(context.WithoutCancel(ctx), d) })
			return nil
		})
	}
	h := &collector{fn: func(_ int, d *mq.Delivery) error { return d.Ack() }}
	run := startRun(t, c, h, mq.WithSettlement(mq.SettlementManual), mq.WithMiddleware(async), mq.WithConcurrency(4))
	waitFor(t, "every delivery to be acked", func() bool { return b.counts("orders", "billing").acked == n })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	wg.Wait()
}

// TestRunHonoursMaxInFlight pins the admission bound. The runner takes a slot
// before it fetches and returns it when the delivery is SETTLED, so the number
// of deliveries it is holding unsettled is exactly the bound — not "about" it.
//
// The measure is ConsumerStats.InFlight and not the number of handlers
// running, and the difference is the whole test: with one worker, at most one
// handler runs whatever the bound is, so a test that counted handlers would
// pass for a runner with no admission at all. What a broken bound shows up as
// is deliveries fetched and queued on the lanes with nothing settling them.
func TestRunHonoursMaxInFlight(t *testing.T) {
	const bound = 3
	cl, _ := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{Prefetch: 64})
	publishN(t, cl, 64)
	release := make(chan struct{})
	entered := make(chan struct{}, 1)
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return nil
	}),
		mq.WithConcurrency(1),
		mq.WithMaxInFlight(bound),
	)
	<-entered
	// Give the fetch loop every chance to overshoot: it is blocked only by
	// the slots, and there are 64 messages waiting for it.
	peak := int64(0)
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if n := c.Stats().InFlight; n > peak {
			peak = n
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if peak > bound {
		t.Fatalf("peak unsettled deliveries = %d, want at most WithMaxInFlight(%d)", peak, bound)
	}
	if peak == 0 {
		t.Fatal("nothing was ever in flight, so the bound was not exercised")
	}
}

// TestRunDrainsInFlightWorkBeforeItReturns pins the second lane rule and the drain: Run does not return while a handler is still running, and a
// delivery a lane accepted is always settled.
func TestRunDrainsInFlightWorkBeforeItReturns(t *testing.T) {
	cl, b := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 8)
	var running atomic.Int64
	var finished atomic.Int64
	started := make(chan struct{}, 8)
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
		running.Add(1)
		select {
		case started <- struct{}{}:
		default:
		}
		time.Sleep(20 * time.Millisecond)
		finished.Add(1)
		return nil
	}), mq.WithConcurrency(4))
	<-started
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if r, f := running.Load(), finished.Load(); r != f {
		t.Fatalf("Run returned with %d handlers started and %d finished: it abandoned in-flight work", r, f)
	}
	counts := b.counts("orders", "billing")
	if counts.inflight != 0 {
		t.Fatalf("counts = %+v, want nothing left unsettled after the drain", counts)
	}
	if !counts.conserved() {
		t.Fatalf("The specification conservation broken: %+v", counts)
	}
}

// --- middleware and configuration ----------------------------------------

// TestRunComposesTheMiddlewareChainOnce pins rule 6: the chain is built
// when Run starts, not per message.
func TestRunComposesTheMiddlewareChainOnce(t *testing.T) {
	cl, _ := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	publishN(t, cl, 4)
	var composed atomic.Int64
	var calls atomic.Int64
	h := &collector{}
	run := startRun(t, c, h, mq.WithMiddleware(func(next mq.Handler) mq.Handler {
		composed.Add(1)
		return mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
			calls.Add(1)
			return next.Handle(ctx, d)
		})
	}))
	waitFor(t, "four deliveries", func() bool { return h.count() == 4 })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if got := composed.Load(); got != 1 {
		t.Fatalf("the middleware was composed %d times, want once", got)
	}
	if got := calls.Load(); got != 4 {
		t.Fatalf("the middleware ran %d times, want 4", got)
	}
}

// TestRunRejectsUnusableConfigurations pins the validation. Each row is a
// configuration that cannot do what it says, and each must be refused before
// a single message is fetched.
func TestRunRejectsUnusableConfigurations(t *testing.T) {
	cl, _ := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	cases := []struct {
		name string
		opts []mq.RunOption
		code mq.ErrorCode
	}{
		{"zero option", []mq.RunOption{{}}, mq.CodeInvalidConfig},
		{"no concurrency", []mq.RunOption{mq.WithConcurrency(0)}, mq.CodeInvalidConfig},
		{"too much concurrency", []mq.RunOption{mq.WithConcurrency(mq.MaxConcurrency + 1)}, mq.CodeInvalidConfig},
		{"no attempts", []mq.RunOption{mq.WithMaxAttempts(0)}, mq.CodeInvalidConfig},
		{"no in flight", []mq.RunOption{mq.WithMaxInFlight(-1)}, mq.CodeInvalidConfig},
		{"nil backoff", []mq.RunOption{mq.WithRetryBackoff(nil)}, mq.CodeInvalidConfig},
		{"unknown policy", []mq.RunOption{mq.WithFailurePolicy(mq.FailurePolicy(200))}, mq.CodeInvalidConfig},
		{"unknown settlement", []mq.RunOption{mq.WithSettlement(mq.SettlementMode(200))}, mq.CodeInvalidConfig},
		{"dead-letter policy without a topic", []mq.RunOption{mq.WithFailurePolicy(mq.FailureDeadLetter)}, mq.CodeInvalidConfig},
		{"dead-letter option naming no topic", []mq.RunOption{mq.WithDeadLetter("")}, mq.CodeInvalidConfig},
		{"invalid dead-letter topic", []mq.RunOption{mq.WithDeadLetter("orders dlq!")}, mq.CodeInvalidArgument},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			err := c.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return nil }), tc.opts...)
			if err == nil {
				t.Fatal("the configuration was accepted")
			}
			if got := mq.CodeOf(err); got != tc.code {
				t.Fatalf("CodeOf = %v, want %v: %v", got, tc.code, err)
			}
		})
	}
	if err := c.Run(context.Background(), nil); mq.CodeOf(err) != mq.CodeInvalidConfig {
		t.Fatalf("Run with a nil handler = %v, want CodeInvalidConfig", err)
	}
}

// TestRunRefusesANilHandlerFunc is the nil handler that is not a nil
// interface. A nil HandlerFunc converted to Handler, or a nil
// BatchHandlerFunc converted to BatchHandler, passed the h == nil check, so
// every delivery panicked inside the runner: the first message was retried
// to exhaustion and Run halted with a *PoisonError for a message nothing was
// wrong with. Both are refused as a nil Handler is, before anything is
// fetched.
func TestRunRefusesANilHandlerFunc(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newFakeBroker(fakeConfig{lease: -1}, "orders")
		cl := mq.NewClient(b)
		defer func() { _ = cl.Close() }()
		c := consume(t, cl, mq.ConsumerConfig{})
		publishN(t, cl, 1)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := c.Run(ctx, mq.HandlerFunc(nil), mq.WithMaxAttempts(1)); mq.CodeOf(err) != mq.CodeInvalidConfig {
			t.Errorf("Run(HandlerFunc(nil)) = %v (code %v), want the CodeInvalidConfig refusal a nil Handler gets", err, mq.CodeOf(err))
		}
		if err := c.RunBatch(ctx, mq.BatchHandlerFunc(nil), mq.WithMaxAttempts(1)); mq.CodeOf(err) != mq.CodeInvalidConfig {
			t.Errorf("RunBatch(BatchHandlerFunc(nil)) = %v (code %v), want CodeInvalidConfig", err, mq.CodeOf(err))
		}
		if got := c.Stats().Received; got != 0 {
			t.Errorf("the consumer received %d deliveries before the nil handler was refused, want 0", got)
		}
	})
}

// TestRunFailsWhenTheDeadLetterTopicDoesNotExist pins where the failure is
// discovered: when Run starts, not while it is holding a poison message.
func TestRunFailsWhenTheDeadLetterTopicDoesNotExist(t *testing.T) {
	cl, _ := openFakeWith(t, fakeConfig{}, "orders")
	c := consume(t, cl, mq.ConsumerConfig{})
	// Bounded, so that a runner which opened the publisher lazily — or not
	// at all — fails this test rather than parking in the fetch for ever.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := c.Run(ctx,
		mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return nil }),
		mq.WithDeadLetter("orders.dlq"))
	if !errors.Is(err, mq.ErrTopicNotFound) {
		t.Fatalf("Run = %v, want ErrTopicNotFound from opening the dead-letter publisher", err)
	}
}

// consumeOn opens a consumer on a named topic and subscription.
func consumeOn(tb testing.TB, cl *mq.Client, topic, sub string) *mq.ConsumerHandle {
	tb.Helper()
	c, err := cl.Consumer(context.Background(), mq.ConsumerConfig{Topic: topic, Subscription: sub})
	if err != nil {
		tb.Fatalf("opening the consumer on %s/%s: %v", topic, sub, err)
	}
	return c
}

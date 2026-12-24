package iqmq_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/memory"
)

// This file is the lease of everything an ordered run holds on its lanes. A
// lane is held for as long as its retries, its postponements and its handlers
// take, and the deliveries queued behind wait with it while the broker counts
// their leases down.

// heldLease is the lease of these tests, in a synctest bubble's time.
const heldLease = 10 * time.Second

// leaseBroker is the memory broker as a driver that cannot extend a lease, or
// that refuses some extensions, and with a note of what it was given back. Its
// leases are the memory engine's own: it takes back a delivery whose lease has
// run out and hands it to whichever consumer asks next.
type leaseBroker struct {
	*memory.Broker
	// extends is asked before each extension, with the message's body, and
	// refuses the ones it fails. With none the broker cannot extend a lease
	// at all, as RabbitMQ cannot.
	extends func(body string) error
	// late, when set, is the body of a message still on its way to the
	// consumer when the first message goes back: the broker had sent it, and
	// it arrives after that. gone is closed as the first message goes back.
	late string
	gone chan struct{}

	mu sync.Mutex
	// back is the body of every message given back, in the order they were.
	back []string
}

// Capabilities is the memory broker's, less what this one cannot do.
func (b *leaseBroker) Capabilities() mq.Capabilities {
	caps := b.Broker.Capabilities()
	if b.extends != nil {
		return caps
	}
	var less mq.Capabilities
	for f := mq.Feature(0); f.Valid(); f++ {
		if f == mq.FeatureExtendLease {
			continue
		}
		if err := less.Set(f, caps.Support(f)); err != nil {
			panic(err)
		}
	}
	less.SetLimits(caps.Limits())
	return less
}

// OpenSource implements mq.Backend.
func (b *leaseBroker) OpenSource(ctx context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	src, err := b.Broker.OpenSource(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &leaseSource{src, b}, nil
}

func (b *leaseBroker) givenBack() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.back)
}

type leaseSource struct {
	mq.Source
	b *leaseBroker
}

// Fetch implements mq.Source.
func (s *leaseSource) Fetch(ctx context.Context, dst []mq.DriverDelivery) (int, error) {
	n, err := s.Source.Fetch(ctx, dst)
	if n == 1 && s.b.late != "" && string(dst[0].Message.Body) == s.b.late {
		s.b.late = ""
		select {
		case <-s.b.gone:
		case <-ctx.Done():
		}
		dst[0].Info.ReceivedAt = time.Now()
	}
	return n, err
}

// Settler implements mq.Source.
func (s *leaseSource) Settler() mq.Settler {
	st := &leaseSettler{s.Source.Settler(), s.b}
	if s.b.extends == nil {
		return st
	}
	return &extendingLeaseSettler{st}
}

type leaseSettler struct {
	mq.Settler
	b *leaseBroker
}

// Nack implements mq.Settler.
func (s *leaseSettler) Nack(ctx context.Context, d *mq.DriverDelivery, o mq.NackOptions) error {
	s.b.mu.Lock()
	s.b.back = append(s.b.back, string(d.Message.Body))
	if len(s.b.back) == 1 {
		close(s.b.gone)
	}
	s.b.mu.Unlock()
	return s.Settler.Nack(ctx, d, o)
}

type extendingLeaseSettler struct{ *leaseSettler }

// Extend implements mq.DeadlineExtender.
func (s *extendingLeaseSettler) Extend(ctx context.Context, d *mq.DriverDelivery, by time.Duration) error {
	if err := s.b.extends(string(d.Message.Body)); err != nil {
		return err
	}
	return s.Settler.(mq.DeadlineExtender).Extend(ctx, d, by)
}

// extendsAll is a broker that extends every lease it is asked to.
func extendsAll(string) error { return nil }

// leaseRig is one subscription and the consumers of it, in a bubble. Its
// broker is b, or a queueBroker (newQueueRig).
type leaseRig struct {
	t     *testing.T
	b     *leaseBroker
	cl    *mq.Client
	start time.Time
	// noIDs has publish leave the messages without IDs, as many a publisher
	// that is not this library's does.
	noIDs bool

	mu  sync.Mutex
	log []string
	// handled is "<consumer> <body>" for every handler call that succeeded,
	// in the order they returned.
	handled []string
}

// newLeaseRig opens a client over a memory broker with the lease and ordering
// these tests are about. The test closes it before its bubble ends.
func newLeaseRig(t *testing.T, ordering memory.OrderingMode, extends func(string) error) *leaseRig {
	t.Helper()
	mem, err := memory.NewBroker(memory.Config{
		AutoCreate:      true,
		DefaultTopology: memory.TopologyConfig{Ordering: ordering, AckDeadline: heldLease},
	})
	if err != nil {
		t.Fatal(err)
	}
	b := &leaseBroker{Broker: mem, extends: extends, gone: make(chan struct{})}
	return &leaseRig{t: t, b: b, cl: mq.NewClient(b), start: time.Now()}
}

func (r *leaseRig) close() {
	if err := r.cl.Close(); err != nil {
		r.t.Errorf("closing the client: %v", err)
	}
}

func (r *leaseRig) note(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log = append(r.log, fmt.Sprintf("%7v ", time.Since(r.start))+fmt.Sprintf(format, args...))
}

// leaseRun is one consumer's run in a rig.
type leaseRun struct {
	r    *leaseRig
	name string
	c    *mq.ConsumerHandle
	stop context.CancelFunc
	done chan error
}

// consumer opens a consumer that takes up to prefetch deliveries.
func (r *leaseRig) consumer(name string, prefetch int) *leaseRun {
	r.t.Helper()
	c, err := r.cl.Consumer(context.Background(), mq.ConsumerConfig{
		Topic: "orders", Subscription: "billing", Prefetch: prefetch,
	})
	if err != nil {
		r.t.Fatal(err)
	}
	return &leaseRun{r: r, name: name, c: c}
}

// run starts a run whose handler is h, noting every call and its outcome.
func (l *leaseRun) run(h mq.HandlerFunc, opts ...mq.RunOption) {
	ctx, cancel := context.WithCancel(context.Background())
	l.stop, l.done = cancel, make(chan error, 1)
	noting := mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
		body := string(d.Body)
		l.r.note("%s is given %s (attempt %d)", l.name, body, d.Attempt)
		err := h(ctx, d)
		l.r.note("%s returns %v for %s", l.name, err, body)
		if err == nil {
			l.r.mu.Lock()
			l.r.handled = append(l.r.handled, l.name+" "+body)
			l.r.mu.Unlock()
		}
		return err
	})
	go func() { l.done <- l.c.Run(ctx, noting, opts...) }()
}

// end stops the run and waits for it.
func (l *leaseRun) end() {
	l.stop()
	if err := <-l.done; !errors.Is(err, context.Canceled) {
		l.r.t.Errorf("%s's Run = %v, want context.Canceled", l.name, err)
	}
}

// publish publishes one message per "key/body", whose body is its ID as well.
func (r *leaseRig) publish(messages ...string) {
	r.t.Helper()
	for _, m := range messages {
		key, body, _ := strings.Cut(m, "/")
		msg := &mq.Message{ID: body, Key: []byte(key), Body: []byte(body)}
		if r.noIDs {
			msg.ID = ""
		}
		if err := r.cl.Publish(context.Background(), "orders", msg); err != nil {
			r.t.Fatal(err)
		}
	}
}

// count is how many handler calls have succeeded so far.
func (r *leaseRig) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.handled)
}

// wantHandled checks the successful handler calls against want, and shows the
// log when they differ.
func (r *leaseRig) wantHandled(want ...string) {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Equal(r.handled, want) {
		r.t.Errorf("handled %q, want %q\n%s", r.handled, want, strings.Join(r.log, "\n"))
	}
}

// failsFirst is a handler that fails its first n calls for body.
func failsFirst(n int, body string) mq.HandlerFunc {
	return func(_ context.Context, d *mq.Delivery) error {
		if string(d.Body) == body && n > 0 {
			n--
			return errors.New("not yet")
		}
		return nil
	}
}

// takes is a handler that takes d over each delivery.
func takes(d time.Duration) mq.HandlerFunc {
	return func(context.Context, *mq.Delivery) error { time.Sleep(d); return nil }
}

// atOnce is a handler that succeeds at once.
func atOnce(context.Context, *mq.Delivery) error { return nil }

// TestAnOrderedRunKeepsTheLeasesOfWhatItsLanesHold: an ordered run waits out
// a strict retry and an ordered postponement on the lane, and the waits and
// handler calls of one lane never read the leases of the deliveries on it. A
// handler that failed a few times with a backoff well inside the lease, a few
// slow handlers in a row, or one long cooldown of a circuit breaker outlasted
// them. The broker handed the deliveries to another consumer, which handled a
// later message first, and this run handled them all again and could settle
// none. WithLeaseExtension kept only the lease of the delivery in the handler.
//
// The runner extends the lease of everything it has admitted now, where the
// driver can extend one, so each message is handled once and in order.
func TestAnOrderedRunKeepsTheLeasesOfWhatItsLanesHold(t *testing.T) {
	type holder struct {
		name  string
		modes []mq.OrderingMode
		h     func() mq.HandlerFunc
		mw    func() []mq.RunOption
	}
	both := []mq.OrderingMode{mq.OrderingStrict, mq.OrderingStopOnFailure}
	holders := []holder{
		{"retries", both[:1], func() mq.HandlerFunc { return failsFirst(4, "m1") }, nil},
		{"slow handlers", both, func() mq.HandlerFunc { return takes(heldLease * 6 / 10) }, nil},
		{"a postponement", both, func() mq.HandlerFunc { return atOnce }, func() []mq.RunOption {
			mw, _ := refusing(1, heldLease*3/2)
			return []mq.RunOption{mq.WithMiddleware(mw)}
		}},
	}
	options := []struct {
		name string
		opts []mq.RunOption
	}{
		{"default options", nil},
		{"WithLeaseExtension", []mq.RunOption{mq.WithLeaseExtension(heldLease / 2)}},
		{"WithLeaseDeadline", []mq.RunOption{mq.WithLeaseDeadline()}},
		{"SettlementManual", []mq.RunOption{mq.WithSettlement(mq.SettlementManual)}},
	}
	for _, ordering := range []memory.OrderingMode{memory.OrderingStrict, memory.OrderingRelaxed} {
		for _, hold := range holders {
			for _, mode := range hold.modes {
				for _, o := range options {
					if o.name == "SettlementManual" && hold.name == "retries" {
						continue // the handler's failure is the handler's to settle
					}
					t.Run(fmt.Sprintf("%v broker/%v/%s/%s", ordering, mode, hold.name, o.name), func(t *testing.T) {
						synctest.Test(t, func(t *testing.T) {
							r := newLeaseRig(t, ordering, extendsAll)
							defer r.close()
							a := r.consumer("A", 8)
							r.publish("k/m1", "k/m2", "k/m3")
							opts := append([]mq.RunOption{
								mq.WithOrderingByKey(mode),
								mq.WithMaxAttempts(6),
								mq.WithRetryBackoff(mq.ConstantBackoff(heldLease * 4 / 10)),
							}, o.opts...)
							if hold.mw != nil {
								opts = append(opts, hold.mw()...)
							}
							h := hold.h()
							a.run(func(ctx context.Context, d *mq.Delivery) error {
								err := h(ctx, d)
								if d.HandlerSettles() && err == nil {
									return d.Ack()
								}
								return err
							}, opts...)
							synctest.Wait()
							b := r.consumer("B", 8)
							b.run(atOnce, mq.WithOrderingByKey(mode))
							time.Sleep(5 * heldLease)
							a.end()
							b.end()
							r.wantHandled("A m1", "A m2", "A m3")
							if n := a.c.Stats().SettleFailures; n != 0 {
								t.Errorf("SettleFailures = %d, want 0: every delivery settled inside its lease", n)
							}
						})
					})
				}
			}
		}
	}
}

// TestAnOrderedRunKeepsTheLeasesItCannotPlaceYet: the deliveries of one fetch
// that find their lane full wait in the fetch loop's hands, and their leases
// run down there as they do on the lane.
func TestAnOrderedRunKeepsTheLeasesItCannotPlaceYet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newLeaseRig(t, memory.OrderingRelaxed, extendsAll)
		defer r.close()
		a := r.consumer("A", mq.MaxPrefetch)
		messages, want := make([]string, mq.MaxPrefetch), make([]string, mq.MaxPrefetch)
		for i := range messages {
			messages[i] = fmt.Sprintf("k/m%04d", i)
			want[i] = fmt.Sprintf("A m%04d", i)
		}
		r.publish(messages...)
		// A lane holds all that a run has, but not in a run of this many
		// workers and messages. Half of the fetch waits for the one lane its
		// key has.
		a.run(failsFirst(4, "m0000"),
			mq.WithConcurrency(mq.MaxConcurrency), mq.WithOrderingByKey(),
			mq.WithMaxAttempts(6), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease*4/10)))
		synctest.Wait()
		b := r.consumer("B", mq.MaxPrefetch)
		b.run(atOnce)
		time.Sleep(5 * heldLease)
		a.end()
		b.end()
		r.mu.Lock()
		defer r.mu.Unlock()
		if !slices.Equal(r.handled, want) {
			t.Errorf("%d messages were handled, in order: %v; want each of the %d once, by A and in order",
				len(r.handled), slices.IsSorted(r.handled), len(want))
		}
	})
}

// TestAnOrderedRunGivesItsLaneBackBeforeALeaseRunsOut: where nothing extends
// a lease, because the driver cannot or because it refused, an ordered run
// holds the lane for half of what is left of the earliest such lease on it and
// then gives the lane back, the message it holds first and the later ones of
// its key behind it. None is held past its lease, so every settlement lands. A
// broker that keeps an order hands them out again in the one they came back
// in, and no message is handled before an earlier one of its key.
func TestAnOrderedRunGivesItsLaneBackBeforeALeaseRunsOut(t *testing.T) {
	// The refusal may pass. A run that is only ever refused for good holds its
	// lanes past the lease (TestAnOrderedRunThatMayNotExtendWaitsOutARetry).
	refuses := func(body string) func(string) error {
		return func(b string) error {
			if b == body {
				return &mq.OpError{Code: mq.CodeUnavailable, Retryable: true}
			}
			return nil
		}
	}
	for _, tc := range []struct {
		name     string
		ordering memory.OrderingMode
		extends  func(string) error
		second   bool
	}{
		{"the driver cannot extend", memory.OrderingStrict, nil, true},
		{"the driver cannot extend, relaxed broker", memory.OrderingRelaxed, nil, false},
		{"the held delivery's extension is refused", memory.OrderingStrict, refuses("m1"), true},
		{"a queued delivery's extension is refused", memory.OrderingStrict, refuses("m3"), true},
	} {
		for _, hold := range []string{"retries", "a postponement"} {
			t.Run(tc.name+"/"+hold, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					r := newLeaseRig(t, tc.ordering, tc.extends)
					defer r.close()
					// What m1 needs is down for a while, for every consumer.
					down := r.start.Add(heldLease * 11 / 4)
					h := func(_ context.Context, d *mq.Delivery) error {
						if string(d.Body) != "m1" || !time.Now().Before(down) {
							return nil
						}
						if hold == "retries" {
							return errors.New("not yet")
						}
						return mq.Postpone(errors.New("not yet"), time.Until(down))
					}
					opts := []mq.RunOption{
						mq.WithOrderingByKey(), mq.WithMaxAttempts(20),
						mq.WithRetryBackoff(mq.ConstantBackoff(heldLease * 4 / 10)),
					}
					a := r.consumer("A", 8)
					r.publish("k/m1", "k/m2", "k/m3")
					a.run(h, opts...)
					synctest.Wait()
					runs := []*leaseRun{a}
					if tc.second {
						b := r.consumer("B", 8)
						b.run(h, opts...)
						runs = append(runs, b)
					}
					time.Sleep(6 * heldLease)
					for _, run := range runs {
						run.end()
						if n := run.c.Stats().SettleFailures; n != 0 {
							t.Errorf("%s: SettleFailures = %d, want 0: nothing was held past its lease", run.name, n)
						}
					}
					if back := r.b.givenBack(); len(back) < 3 || !slices.Equal(back[:3], []string{"m1", "m2", "m3"}) {
						t.Errorf("given back %q, want the lane's messages first, in their order", back)
					}
					r.mu.Lock()
					defer r.mu.Unlock()
					var got []string
					for _, s := range r.handled {
						_, body, _ := strings.Cut(s, " ")
						got = append(got, body)
					}
					if tc.ordering == memory.OrderingRelaxed {
						slices.Sort(got) // the broker hands them out in any order
					}
					if !slices.Equal(got, []string{"m1", "m2", "m3"}) {
						t.Errorf("handled %q, want m1, m2 and m3 once each, in order\n%s", r.handled, strings.Join(r.log, "\n"))
					}
				})
			})
		}
	}
}

// TestALaneGivenBackKeepsTheMessagesOfOtherKeys: a message given back costs
// one of the broker's attempts, so only what the order needs goes back. A
// message of another key that waited on the same lane is not ordered against
// the one that held it, and still has half its lease, so it is handled where
// it is.
func TestALaneGivenBackKeepsTheMessagesOfOtherKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newLeaseRig(t, memory.OrderingStrict, nil)
		defer r.close()
		a := r.consumer("A", 8)
		r.publish("k/m1", "other/x1", "k/m2", "/keyless")
		a.run(failsFirst(3, "m1"),
			mq.WithOrderingByKey(), mq.WithMaxAttempts(6),
			mq.WithRetryBackoff(mq.ConstantBackoff(heldLease*4/10)))
		time.Sleep(4 * heldLease)
		a.end()
		if back := r.b.givenBack(); !slices.Equal(back, []string{"m1", "m2"}) {
			t.Errorf("given back %q, want m1 and then m2, the later message of its key", back)
		}
		r.wantHandled("A x1", "A keyless", "A m1", "A m2")
	})
}

// TestALaneGivenBackTakesLaterArrivalsWithIt: a message that reaches the run
// while the lane is held, or that the broker had sent before it knew that the
// lane's messages were back, was received with the lane still ahead of it. It
// goes back behind them, rather than being handled first. So it does when it
// looks like one of those that went back, in its ID or in its body.
func TestALaneGivenBackTakesLaterArrivalsWithIt(t *testing.T) {
	for _, tc := range []struct {
		name string
		// last is the body of the third message, m3 by its ID.
		last        string
		late, noIDs bool
	}{
		{name: "received while the lane was held", last: "m3"},
		{name: "on its way as the lane went back", last: "m3", late: true},
		{name: "on its way as the lane went back, the messages have no IDs", last: "m3", late: true, noIDs: true},
		{name: "on its way as the lane went back, with the body of the first", last: "m1", late: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newLeaseRig(t, memory.OrderingStrict, nil)
				defer r.close()
				last := &mq.Message{ID: "m3", Key: []byte("k"), Body: []byte(tc.last)}
				if r.noIDs = tc.noIDs; r.noIDs {
					last.ID = ""
				}
				if tc.late {
					r.b.late = tc.last
				}
				a := r.consumer("A", 8)
				r.publish("k/m1", "k/m2")
				a.run(failsFirst(3, "m1"),
					mq.WithOrderingByKey(), mq.WithMaxAttempts(6),
					mq.WithRetryBackoff(mq.ConstantBackoff(heldLease*4/10)))
				time.Sleep(heldLease / 4)
				if err := r.cl.Publish(context.Background(), "orders", last); err != nil {
					t.Fatal(err)
				}
				time.Sleep(4 * heldLease)
				a.end()
				if back := r.b.givenBack(); !slices.Equal(back, []string{"m1", "m2", tc.last}) {
					t.Errorf("given back %q, want the lane's two messages and then the third", back)
				}
				r.wantHandled("A m1", "A m2", "A "+tc.last)
			})
		})
	}
}

// TestAnOrderedRunHandlesNothingWhoseLeaseHasRunOut: a handler that outlasts
// the lease on a driver that cannot extend one leaves the deliveries behind it
// with leases that ran out on the lane. The broker has handed those messages
// on by then, so the run handles none of them: it gives them back, and learns
// that they are gone.
func TestAnOrderedRunHandlesNothingWhoseLeaseHasRunOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newLeaseRig(t, memory.OrderingStrict, nil)
		defer r.close()
		// A has room for these three and no more, so it is B that the broker
		// hands them to again.
		a := r.consumer("A", 3)
		r.publish("k/m1", "k/m2", "k/m3")
		a.run(takes(heldLease*3/2), mq.WithOrderingByKey())
		synctest.Wait()
		b := r.consumer("B", 8)
		b.run(atOnce, mq.WithOrderingByKey())
		time.Sleep(5 * heldLease)
		a.end()
		b.end()
		r.wantHandled("B m1", "B m2", "B m3", "A m1")
	})
}

// TestAnOrderedRunStoppedInAWaitGivesItsLaneBack: a run stopped while a lane
// waits out a retry gives the held message back. The later messages of its key
// were still handled as the run drained, ahead of it. They go back behind it.
func TestAnOrderedRunStoppedInAWaitGivesItsLaneBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newLeaseRig(t, memory.OrderingStrict, extendsAll)
		defer r.close()
		a := r.consumer("A", 8)
		r.publish("k/m1", "other/x1", "k/m2", "k/m3")
		a.run(failsFirst(1, "m1"), mq.WithOrderingByKey(), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease)))
		synctest.Wait()
		a.end()
		if back := r.b.givenBack(); !slices.Equal(back, []string{"m1", "m2", "m3"}) {
			t.Errorf("given back %q, want m1 and the later messages of its key", back)
		}
		r.wantHandled("A x1")
	})
}

// TestAnOrderedRunHandlesDeliveriesStampedOnAnotherClock: a lease that is over
// as the delivery arrives was stamped on a clock that is not the client's. A
// run that went by it would give back every delivery it was handed, for ever.
func TestAnOrderedRunHandlesDeliveriesStampedOnAnotherClock(t *testing.T) {
	for _, extend := range []bool{false, true} {
		t.Run(fmt.Sprintf("the driver extends a lease: %v", extend), func(t *testing.T) {
			clk := newFixedClock()
			clk.advance(time.Since(clk.Now()) + 24*time.Hour) // a day ahead of the broker's
			cl, b := openFakeClocked(t, fakeConfig{lease: time.Minute, extend: extend}, clk, "orders")
			c := consume(t, cl, mq.ConsumerConfig{})
			publishKeyed(t, cl, "acct", 5)
			h := &collector{}
			run := startRun(t, c, h, mq.WithOrderingByKey())
			waitFor(t, "every message to be acked", func() bool { return b.counts("orders", "billing").acked == 5 })
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Errorf("Run = %v, want context.Canceled", err)
			}
			if n := b.counts("orders", "billing").requeued; n != 0 || h.count() != 5 {
				t.Errorf("%d handler calls and %d deliveries given back, want five and none", h.count(), n)
			}
		})
	}
}

// TestAnOrderedRunSettlesDeliveriesWhoseLeasesComeDueAsItDoes: the lease
// scheduler looks through the run's slots while the workers give them up and
// the fetch loop fills them again. With leases this short it does so all the
// time, and each message is still handled once and every settlement made,
// whether the look, the worker or, under SettlementManual, a handler that kept
// the delivery comes first.
//
// The run holds few of them at a time, because one whose lease runs out on its
// lane goes back unhandled, and most of a full fetch would.
func TestAnOrderedRunSettlesDeliveriesWhoseLeasesComeDueAsItDoes(t *testing.T) {
	const messages, lease = 2000, 100 * time.Microsecond
	for _, manual := range []bool{false, true} {
		t.Run(fmt.Sprintf("SettlementManual: %v", manual), func(t *testing.T) {
			cl, b := openFakeWith(t, fakeConfig{lease: lease, extend: true}, "orders")
			c := consume(t, cl, mq.ConsumerConfig{BufferReuse: !manual})
			publishDistinctKeys(t, cl, messages)
			opts := []mq.RunOption{mq.WithOrderingByKey(), mq.WithConcurrency(4), mq.WithMaxInFlight(16)}
			if manual {
				opts = append(opts, mq.WithSettlement(mq.SettlementManual))
			}
			var calls atomic.Int64
			var kept sync.WaitGroup
			run := startRun(t, c, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
				if calls.Add(1)%8 == 0 {
					time.Sleep(2 * lease)
				}
				if manual {
					kept.Go(func() {
						if err := d.Ack(); err != nil {
							t.Errorf("Ack = %v", err)
						}
					})
				}
				return nil
			}), opts...)
			waitFor(t, "every message to be acked", func() bool { return b.counts("orders", "billing").acked == messages })
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Errorf("Run = %v, want context.Canceled", err)
			}
			kept.Wait()
			if n := calls.Load(); n != messages {
				t.Errorf("%d handler calls over %d messages, want one each", n, messages)
			}
			if st := c.Stats(); st.InFlight != 0 || st.SettleFailures != 0 || st.LeaseExtensions == 0 {
				t.Errorf("Stats = %+v, want nothing in flight, every settlement made, and some leases extended", st)
			}
		})
	}
}

// TestAnOrderedRunArmsNoTimerAndAllocatesNothingPerDelivery: only a delivery
// still held when most of its lease has gone needs anything done about it. The
// rest go through the runner as they did, with no timer and no allocation each.
func TestAnOrderedRunArmsNoTimerAndAllocatesNothingPerDelivery(t *testing.T) {
	const messages = 50_000
	src := newBenchSource(true)
	src.extends = true
	src.left.Store(messages)
	clk := &countingClock{}
	cl := mq.NewClient(&benchBackend{src: src}, mq.WithClock(clk))
	c, err := cl.Consumer(context.Background(), mq.ConsumerConfig{
		Topic: "orders", Subscription: "billing", Prefetch: 128, BufferReuse: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var seen atomic.Int64
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
		seen.Add(1)
		return nil
	}), mq.WithOrderingByKey(), mq.WithConcurrency(4))
	waitFor(t, "every message to be handled", func() bool { return seen.Load() == messages })
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled", err)
	}
	runtime.ReadMemStats(&after)
	if err := cl.Close(); err != nil {
		t.Error(err)
	}
	// The scheduler's timer and the drain's.
	if n := clk.created.Load(); n > 2 {
		t.Errorf("the run armed %d timers over %d deliveries, want at most two", n, messages)
	}
	if n := after.Mallocs - before.Mallocs; n > messages/20 {
		t.Errorf("the run allocated %d times over %d deliveries, want none per delivery", n, messages)
	}
}

// TestAnOrderedRunGivesEachCallALiveLeaseDeadline: under WithLeaseDeadline
// the handler's context ended with the lease the driver granted at delivery,
// for every call a strict retry made. A call made after that lease was over
// was given a context that had ended already. The context ends with the lease
// as the runner has extended it.
func TestAnOrderedRunGivesEachCallALiveLeaseDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newLeaseRig(t, memory.OrderingRelaxed, extendsAll)
		defer r.close()
		a := r.consumer("A", 1)
		r.publish("k/m1")
		calls := 0
		a.run(func(ctx context.Context, _ *mq.Delivery) error {
			calls++
			end, ok := ctx.Deadline()
			if left := time.Until(end); !ok || left < heldLease/4 || left > heldLease {
				t.Errorf("call %d, %v after the delivery: %v of the lease left (deadline %v), want between a quarter and all of %v",
					calls, time.Since(r.start), left, ok, heldLease)
			}
			if calls < 6 {
				return errors.New("not yet")
			}
			return nil
		}, mq.WithOrderingByKey(), mq.WithLeaseDeadline(), mq.WithMaxAttempts(10),
			mq.WithRetryBackoff(mq.ConstantBackoff(heldLease*4/10)))
		time.Sleep(5 * heldLease)
		a.end()
		if calls != 6 {
			t.Errorf("the handler was called %d times, want 6", calls)
		}
		r.wantHandled("A m1")
	})
}

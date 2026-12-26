package iqmq

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqmq/internal/clock"
	"github.com/iqhive/iqmq/internal/leasectx"
	"github.com/iqhive/iqmq/internal/timer"
)

// DefaultLeaseExtension is how far a lease is pushed out when the runner
// cannot work the interval out from the delivery itself: the driver reported
// no lease duration and ConsumerConfig.AckDeadline is zero.
//
// It is deliberately longer than the default 30 s backoff cap, so that a
// strictly ordered runner holding a delivery through one backoff interval
// does not race its own extension.
const DefaultLeaseExtension = time.Minute

// leaseScheduler is the shared lease-extension scheduler: ONE goroutine
// and ONE timer for a whole runner, extending the leases that the runner's
// lane guard asks it to (laneGuard).
//
// The goroutine is started by the first ticket added, so a run whose driver
// reports no lease never starts one.
//
// The specification forbids a timer per delivery and rule 3 forbids a goroutine per
// message, so the deliveries are held in an internal/timer scheduler ordered
// by the moment each one next needs extending, and the run goroutine arms a
// single timer for the earliest of them. A hundred and twenty-eight in-flight
// deliveries cost one timer, exactly as one does. It is the same shape
// internal/leasectx's Clock kind uses for handler deadlines, for the same
// reason and with the same measured answer.
//
// The leases one wake finds due are extended side by side, on up to
// maxExtenders goroutines that the run goroutine starts for that wake and
// waits for (extendAll). They used to be extended one at a time, each a
// broker round trip, so with a fetch's worth due together the last was asked
// for that many round trips after it was due, and leases ran out under
// handlers still holding them.
//
// Nothing here allocates per delivery: the scheduler entry lives in the
// runner's admission slot, which is allocated once per Run and recycled for
// ever.
//
// The scheduler's times are distances from origin (at), measured on the
// monotonic clock, which is the one the timer runs on. They used to be wall
// readings (UnixNano), and a step of the host's wall clock moved every due
// time against the timer: one back delayed every extension by the step, so
// the broker took back deliveries the handlers still held, and one forward
// extended every lease due within the step at once. A lease stamped with no
// monotonic reading, as the SQS and Pub/Sub drivers stamp theirs
// (time.Unix), is measured on the wall clock from a reading taken as the
// fetch that brought it returned (laneGuard.admit), so a step before then
// does not move it either.
type leaseScheduler struct {
	clock  clock.Clock
	origin time.Time
	// lead is how far before a lease expires the extension is asked for. Zero
	// is a run's that WithLeaseExtension gave none: a quarter of the lease
	// (nextIn).
	lead time.Duration
	// fallback is the interval used when the delivery names no lease length.
	fallback time.Duration
	// ctx is what the extensions run under, until cancel ends those in flight
	// (halt), and calls ends each at a deadline of its own (extend). calls is
	// nil in a run that extends no lease.
	ctx    context.Context
	cancel context.CancelFunc
	calls  leasectx.Source
	// granted reports that the driver has extended a lease of the run. denied
	// is until when at the least it is taken to refuse to extend any, and zero
	// while it is not, and refused is until when one more error that may be
	// about one delivery says so (refusedWith).
	granted         atomic.Bool
	denied, refused atomic.Int64

	mu      sync.Mutex
	sched   timer.Scheduler[*leaseTicket]
	armedAt int64 // the deadline the timer is set for, MaxInt64 when idle
	tmr     clock.Timer
	running bool // run has been started
	closed  bool

	wake chan struct{}
	stop chan struct{}
	wg   sync.WaitGroup
}

// leaseTicket is one delivery whose lease the scheduler extends. It is
// embedded in the runner's admission slot, so extending one allocates nothing.
//
// The mutex and asking are the whole concurrency contract: asking is set while
// the driver is asked for an extension, and release waits until it is not, so
// a settlement that gives the slot back cannot overlap an extension of the
// delivery that slot held. Without that, the scheduler would be reading a
// Delivery the worker goroutine was zeroing.
type leaseTicket struct {
	entry timer.Entry[*leaseTicket]

	// state is what becomes of the lease: leaseNone, leaseKept, leaseRefused,
	// leaseEnds or leaseLost.
	state atomic.Int32
	// until is when the lease runs out as the scheduler knows it, on its own
	// clock: the end the last extension moved it to, or the moment the driver
	// said it was over. It is zero until then.
	until atomic.Int64
	// look, when set, is what the ticket is due for in place of an extension:
	// the lane guard's look through the slots.
	look func()

	mu sync.Mutex
	// h is the delivery's settlement handle, nil once the ticket is
	// released. It is a copy of the handle and not a pointer to the
	// delivery, because the delivery's storage is the recycled slot's and
	// the handle is not.
	h   settlementHandle
	gen uint32
	by  time.Duration
	// asking reports that an extension of the delivery is with the driver,
	// and answered is signalled once it is not.
	asking   bool
	answered sync.Cond
	// refusal is signalled when an extension of the delivery fails, after
	// which the scheduler no longer extends it (extend). It wakes a worker
	// holding a postponement on the strength of that lease (runner.postpone).
	// It is made by the slot's first postponement and kept for the run, and
	// emptied by release, so it allocates once per slot and never per
	// delivery.
	refusal chan struct{}
	// wake, when set, is signalled on a refusal as well: the park's wake,
	// set while the park holds the delivery (runner.park). It is cleared by
	// release.
	wake chan<- struct{}
}

// newLeaseScheduler builds a scheduler whose extensions run under ctx, or, when
// extends is false, one that only ever looks (leaseTicket.look). The caller
// must close it.
func newLeaseScheduler(ctx context.Context, clk clock.Clock, extends bool, lead, fallback time.Duration) (*leaseScheduler, error) {
	sched, err := timer.New[*leaseTicket](timer.Auto, 0)
	if err != nil {
		return nil, fmt.Errorf("iqmq: lease scheduler: %w", err)
	}
	s := &leaseScheduler{
		clock:    clk,
		origin:   clk.Now(),
		lead:     lead,
		fallback: fallback,
		sched:    sched,
		armedAt:  math.MaxInt64,
		wake:     make(chan struct{}, 1),
		stop:     make(chan struct{}),
	}
	if extends {
		if s.calls, err = leasectx.New(leasectx.Auto, leasectx.Config{Clock: clk}); err != nil {
			return nil, fmt.Errorf("iqmq: lease extension deadlines: %w", err)
		}
	}
	s.ctx, s.cancel = context.WithCancel(ctx)
	return s, nil
}

// fill puts the delivery of generation gen into t, whose lease was granted for
// by and runs out at until, or later when an extension of it from t has moved
// it since. The caller holds t's mutex.
func (t *leaseTicket) fill(h settlementHandle, gen uint32, by time.Duration, until int64) {
	t.h, t.gen, t.by = h, gen, by
	if t.until.Load() == 0 {
		t.until.Store(until)
	}
	t.state.Store(leaseKept)
}

// refusals is t's refusal, made now if the slot never needed it before.
func (t *leaseTicket) refusals() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.refusal == nil {
		t.refusal = make(chan struct{}, 1)
	}
	return t.refusal
}

// wakeOnRefusal makes a refusal of an extension of t's delivery signal wake
// as well as t's own refusal (runner.park).
func (t *leaseTicket) wakeOnRefusal(wake chan<- struct{}) {
	t.mu.Lock()
	t.wake = wake
	t.mu.Unlock()
}

// keeps reports whether the scheduler is extending the lease of the delivery
// t names: the lane guard has taken its turn at it, and no extension of it has
// failed since. The copies of the delivery ask its record instead
// (Delivery.LeaseKept).
func (t *leaseTicket) keeps() bool { return t.state.Load() == leaseKept }

// nextIn is how long after a granted extension the next one is due, given the
// amount by which the lease was just moved.
//
// The lead is honoured whenever it can be: an extension of by is asked for a
// lead before it expires, so the interval is by-lead. What it cannot be is at
// or below zero, which is what a lead at or above the lease produced — the
// next moment landed at or before now, the run goroutine fired the same
// ticket immediately, and a 200 ms lead over a 50 ms lease asked the driver
// for 828,959 extensions in 300 ms.
//
// So the interval has a floor of half the amount granted. Half is not a
// tuning constant, it is the largest floor that keeps the invariant the
// scheduler exists for: an extension at T moves the deadline to at least
// T+by, the next lands at T+by/2, and the deadline is therefore never less
// than by/2 away. A lead longer than that cannot be honoured at all, because
// honouring it would mean asking for more time than the broker's lease —
// which the three drivers with a visibility ceiling REFUSE (drivers/sqs's
// twelve hours, drivers/gcppubsub's MaxExtension budget, drivers/nsq's
// max-msg-timeout), so raising the amount asked for would turn a lease this
// scheduler was keeping alive into one it could not extend at all. The
// delivery surviving on a shorter notice than the caller asked for is the
// better failure: what a lead too long for its lease loses is the round-trip
// slack, and the settlement still reports a lease genuinely lost.
//
// A run with no lead of its own takes a quarter of the lease: notice enough
// for the round trips, and for an ordered run to give a lane back when the
// driver refuses or does not answer. A longer one would only ask more often.
func (s *leaseScheduler) nextIn(by time.Duration) time.Duration {
	lead := s.lead
	if lead <= 0 {
		lead = by / 4
	}
	if in := by - lead; in > by/2 {
		return in
	}
	if half := by / 2; half > 0 {
		return half
	}
	// A one-nanosecond lease halves to nothing, and an interval of zero is
	// the spin this function exists to prevent — arrived at by rounding
	// rather than by subtraction, which is why the floor needs its own floor.
	// A driver reporting a lease this short is broken, but the scheduler's
	// answer to a broken driver must not be to saturate a core: one
	// nanosecond still parks the run goroutine, and the extension it asks
	// for will fail and stop the ticket for good.
	return 1
}

// notice is how long before a lease granted for by runs out an extension of it
// is due: the lead, as far as the lease allows it (nextIn).
func (s *leaseScheduler) notice(by time.Duration) time.Duration { return by - s.nextIn(by) }

// patience is how long the driver has to answer an extension of t's delivery
// that is asked for at now: half of what is left of the lease. The other half
// is for an ordered run to give its lane back in (laneGuard.spare). A lease
// that is over by this clock was stamped on another, or its extension comes
// late, and then nothing says what is left of it: the call has half of a new
// one.
func (s *leaseScheduler) patience(t *leaseTicket, now time.Time) time.Duration {
	until := t.until.Load()
	if until == 0 {
		_, expires := t.h.lease()
		until = s.sinceNow(now, expires)
	}
	if left := time.Duration(until - s.at(now)); left > 0 {
		return left / 2
	}
	return t.by / 2
}

// at is t as the scheduler holds it: how far it is from origin. Sub measures
// on the monotonic clock when both times carry a reading of it, as the real
// clock's do, and saturates rather than wrapping.
func (s *leaseScheduler) at(t time.Time) int64 { return int64(t.Sub(s.origin)) }

// sinceNow is at for a time the scheduler did not read from its clock, such
// as a driver's LeaseExpires, given now, a reading it did. t is carried into
// now's frame first, now.Add(t.Sub(now)): a t with a monotonic reading keeps
// its distance from now on that clock, and one without, such as the time.Unix
// stamps of the SQS and Pub/Sub drivers, is measured on the wall clock from
// now. Measured from origin instead, it took in every wall step since the Run
// began, and a step forward delayed every later lease's first extension by
// the step. Time.Add drops the monotonic reading on overflow, so the result
// still saturates.
func (s *leaseScheduler) sinceNow(now, t time.Time) int64 { return s.at(now.Add(t.Sub(now))) }

// add puts a ticket in the scheduler for the given moment and re-arms the one
// timer when it is now the earliest.
func (s *leaseScheduler) add(t *leaseTicket, due int64) {
	s.mu.Lock()
	rearm := s.addLocked(t, due)
	s.mu.Unlock()
	if rearm {
		s.signal()
	}
}

// addLocked is add for a caller that holds mu, and signals once it has let mu
// go if addLocked reports that the timer is to be re-armed.
func (s *leaseScheduler) addLocked(t *leaseTicket, due int64) (rearm bool) {
	if s.closed {
		return false
	}
	if !s.running {
		s.running = true
		s.wg.Go(s.run)
	}
	// Written under the lock the run goroutine fires entries under, so
	// that the read of it there is ordered after this write.
	t.entry.Value = t
	s.sched.Add(&t.entry, due)
	// Only a moment earlier than the one the timer is already set for makes
	// the run goroutine re-arm, which is why a steady stream of deliveries
	// with equal leases arms no timers at all.
	return due < s.armedAt
}

// release stops extending the delivery the ticket names and waits for an
// extension already in flight to finish. It reports what has become of the
// lease: when it runs out, zero when no extension was ever asked for, and the
// ticket's state.
//
// The wait is what makes the runner's slot safe to recycle: once release
// returns, no goroutine holds the delivery this ticket named and nothing is
// left in the scheduler. It is on a condition and not on the mutex, which an
// extension used to hold for the whole of the driver's call: inside a
// testing/synctest bubble a goroutine that waits for a mutex keeps the bubble's
// clock from moving, and the answer it waited for never came.
//
// The ORDER of the two locks is the whole correctness of it, and getting it
// wrong is what FuzzDispatcher found: the handle is dropped first, under the
// ticket's own mutex, so that an extension already in flight either finishes
// its re-scheduling before this call proceeds or sees a released ticket and
// schedules nothing. Cancelling first and dropping the handle afterwards
// leaves the window in which the extension re-schedules an entry nobody will
// take out again -- and the next delivery to reuse that slot panics the
// scheduler with "entry already scheduled".
//
// A refusal signalled for this delivery is emptied out last: no extension can
// signal one once the handle is dropped, and the slot's next delivery must
// not wake on it.
//
// The record is told the lease is no longer kept before the handle is
// dropped. A handler under SettlementManual may keep its delivery past this
// point, and nothing extends that lease any more, so the kept delivery must
// stop saying it does (Delivery.LeaseKept). It went on saying so for as long
// as the handler held it.
func (s *leaseScheduler) release(t *leaseTicket) (until int64, state int32) {
	t.mu.Lock()
	if t.h != nil {
		t.h.unkeep(t.gen)
	}
	t.h = nil
	t.wake = nil
	for t.asking {
		t.answered.Wait()
	}
	until, state = t.until.Load(), t.state.Swap(leaseNone)
	t.until.Store(0)
	t.mu.Unlock()
	s.mu.Lock()
	s.sched.Cancel(&t.entry)
	s.mu.Unlock()
	select {
	case <-t.refusal:
	default:
	}
	return until, state
}

// signal nudges the run goroutine.
func (s *leaseScheduler) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// run is the single goroutine: extend what is due, arm one timer for the
// next one, sleep.
func (s *leaseScheduler) run() {
	var fired []*timer.Entry[*leaseTicket]
	var due []*leaseTicket
	for {
		now := s.at(s.clock.Now())
		s.mu.Lock()
		fired = s.sched.Fire(now, fired[:0])
		// The tickets are read here, under the lock add writes an entry's
		// Value under, and not by the goroutines that extend them: a slot
		// released and tracked again while its fired entry waits for an
		// extender has that field written meanwhile, and an extender that
		// read it unlocked raced the write.
		due = due[:0]
		for _, e := range fired {
			due = append(due, e.Value)
		}
		next, ok := s.sched.Next()
		if ok {
			s.armedAt = next
		} else {
			s.armedAt = math.MaxInt64
		}
		s.mu.Unlock()
		s.extendAll(due)
		if len(due) > 0 {
			continue
		}
		var ch <-chan time.Time
		if ok {
			ch = s.arm(time.Duration(next - now))
		}
		select {
		case <-ch:
		case <-s.wake:
		case <-s.stop:
			return
		}
	}
}

// maxExtenders bounds the goroutines one wake extends its due leases on, the
// run goroutine included, and so the extension calls in flight to the broker
// at once.
const maxExtenders = 16

// sideBySide calls do with every number below n, on up to maxExtenders
// goroutines, the caller's included, and returns once every call has. do
// reports false to have its goroutine make no more of them.
func sideBySide(n int, do func(i int) bool) {
	var next atomic.Int64
	work := func() {
		for i := next.Add(1) - 1; i < int64(n) && do(int(i)); i = next.Add(1) - 1 {
		}
	}
	var wg sync.WaitGroup
	for range min(n, maxExtenders) - 1 {
		wg.Go(work)
	}
	work()
	wg.Wait()
}

// extendAll extends every lease in due and returns once each has been asked
// for. One due lease is extended on the run goroutine, as all of them were
// before, so a wake with one or none due starts and allocates nothing. More
// are shared out among up to maxExtenders goroutines (sideBySide), each taking
// the next lease not yet taken: with n due together the last is asked for about
// n/maxExtenders round trips after it was due, rather than n.
//
// An extension the broker is slow to answer holds up only its own goroutine
// within the wake, but the wake ends, and the next one begins, only when it
// returns: it delays every lease that comes due after its wake began, by no
// more than the time its call has (patience). It used to have as long as it
// liked, and one that hung kept every later lease from being extended.
//
// The goroutines are per wake and never per delivery (rule 3), and no
// extension outlives the wake that began it, so close, which waits for the
// run goroutine, waits for every extension in flight. Once the scheduler has
// been halted, the leases of the wake not yet taken are left. Extensions of
// different tickets may run side by side: each holds its own ticket's mutex,
// and the scheduler's lock only to reschedule.
func (s *leaseScheduler) extendAll(due []*leaseTicket) {
	switch len(due) {
	case 0:
		return
	case 1:
		s.fire(due[0])
		return
	}
	sideBySide(len(due), func(i int) bool {
		if s.stopping() {
			return false
		}
		s.fire(due[i])
		return true
	})
}

// fire does what t is due for: an extension of its delivery's lease, or the
// lane guard's look when the ticket is the guard's own.
func (s *leaseScheduler) fire(t *leaseTicket) {
	if t.look != nil {
		t.look()
		return
	}
	_, _ = s.extend(t, true)
}

// stopping reports whether the scheduler has been halted.
func (s *leaseScheduler) stopping() bool {
	select {
	case <-s.stop:
		return true
	default:
		return false
	}
}

// extend asks the driver to move the lease of t's delivery and, with again,
// schedules the next extension. It reports whether it asked, which it does not
// for a ticket that has been released, and what the driver answered.
//
// The call has half of what is left of the lease (patience). A driver that
// heeds its context gives up then, and that is a refusal like any other. An
// answer used to be awaited for however long it took, and the run went on
// meanwhile as if the lease held: the broker had handed the message on by the
// time it came.
//
// Every outcome is counted where the extension happens, which is the same
// settlement record Delivery.Extend goes through, so the specification's
// iqmq_lease_extensions_total{outcome} has one writer.
//
// A failed extension is NOT retried here: the lease is either gone —
// in which case the broker has the message and the settlement that follows
// will say so — or the driver refused, and asking again at the same interval
// would turn one broken delivery into a busy loop against the broker. Where the
// caller has the lease extended each time (again is false), it may ask once more
// after a refusal that was not about this delivery (leaseRefused). The
// refusal is recorded on the delivery's record, so that the delivery stops
// saying its lease is kept (Delivery.LeaseKept) and the runner stops counting
// on it (keeps), and signalled to a worker or the park holding a postponement
// on its strength (refusal, wake). A lane of an ordered run is not told: it goes
// by when the leases on it were last moved (laneGuard.spare).
func (s *leaseScheduler) extend(t *leaseTicket, again bool) (asked bool, err error) {
	t.mu.Lock()
	h, gen, by := t.h, t.gen, t.by
	if h == nil {
		// Released between the fire and here: the delivery is settled and
		// there is nothing to extend or to count.
		t.mu.Unlock()
		return false, nil
	}
	now := s.clock.Now()
	when, limit := s.at(now), now.Add(s.patience(t, now))
	t.answered.L = &t.mu
	t.asking = true
	t.mu.Unlock()
	ctx, done := s.calls.Derive(s.ctx, limit)
	err = h.keep(ctx, gen, by)
	inTime := ctx.Err() == nil
	done()
	// The outcome is noted and the next extension scheduled under the mutex
	// that asking is cleared under, so that a release cannot land between the
	// two and leave an entry in the scheduler for a slot the runner has
	// recycled. The lock order is the ticket's mutex and then the scheduler's,
	// everywhere.
	t.mu.Lock()
	defer t.mu.Unlock()
	t.asking = false
	t.answered.Broadcast()
	if err != nil {
		h.unkeep(gen)
		becomes := leaseEnds
		switch {
		case errors.Is(err, ErrLeaseLost):
			// It is over already, whatever end the driver gave it, and may have been
			// for long.
			becomes = leaseLost
			known := t.until.Load()
			if known == 0 {
				_, expires := h.lease()
				known = s.sinceNow(now, expires)
			}
			t.until.Store(max(min(when, known), 1))
			s.foundLost(when)
		case inTime:
			s.refusedWith(err, when, by)
		}
		if !again && s.refusesAll(err) {
			becomes = leaseRefused
		}
		// Before the signals: whoever wakes on one reads it (keeps).
		t.state.Store(becomes)
		select {
		case t.refusal <- struct{}{}:
		default:
		}
		if t.wake != nil {
			select {
			case t.wake <- struct{}{}:
			default:
			}
		}
		return true, err
	}
	s.granted.Store(true)
	s.denied.Store(0)
	t.until.Store(later(when, by))
	if again && t.h != nil {
		// The driver moved the lease to at least by from when it was asked, so
		// the next extension is due a lead before that, or sooner when the lead
		// is too long for the lease to allow it.
		s.add(t, later(when, s.nextIn(by)))
	}
	return true, nil
}

// refusesAll reports whether err, which an extension failed with, is about more
// than the one delivery: the consumer lacks a permission, say, or the broker
// does not answer. A lease that is gone is not, nor one that the driver cannot
// extend any further, because the others may be far from that ceiling. A driver
// that has never granted an extension refuses them all, though. That of Pub/Sub
// is one, whose client library extends what it holds itself.
func (s *leaseScheduler) refusesAll(err error) bool {
	switch CodeOf(err) {
	case CodeLeaseLost:
		return false
	case CodeInvalidArgument, CodeUnsupported:
		return !s.granted.Load()
	default:
		return true
	}
}

// refusalCounts is for how many leases a refusal counts at the least
// (mayNotExtend). After them it counts until an extension comes too late for its
// lease (foundLost).
//
// Without an end, a refusal that was over after a moment could keep a run that
// had fallen behind from ever extending a lease: it handles what it cannot
// settle any more, and all that it takes in after that has lost its lease on the
// way. And time alone does not say that a refusal is over. While what the
// handlers need is down, every lane stands still and no extension is asked for.
// A run that may not extend its leases would give back all it holds every few
// leases, until the broker dropped messages that no handler had seen.
const refusalCounts = 4

// refusedWith notes that the driver has answered an extension by by, asked for
// at asked, with err, in case that is what it would answer any other
// (mayNotExtend). A missing permission is, also in a run that had it before. An
// error that may pass is not, nor one about where the delivery or the consumer
// has got to. Any other is once a second delivery has met with one while the
// first still counted. In a run whose driver has extended a lease it is not: it
// is taken to be about that one delivery then.
//
// An extension the driver does not support is not either: that says nothing
// about what the consumer may do, and it can give its messages back as one can
// whose driver extends no lease (laneGuard.spare).
func (s *leaseScheduler) refusedWith(err error, asked int64, by time.Duration) {
	until := later(asked, refusalCounts*by)
	switch CodeOf(err) {
	case CodeForbidden, CodeUnauthorized:
		s.denied.Store(until)
	case CodeUnsupported, CodeAlreadySettled, CodeSettlementInProgress, CodeClosed:
	default:
		if !IsRetryable(err) && !IsAmbiguous(err) && s.refused.Swap(until) > asked && !s.granted.Load() {
			s.denied.Store(until)
		}
	}
}

// foundLost notes that an extension asked for at asked came too late for its
// lease. The last refusal ends with that once it has counted for long enough
// (refusalCounts).
func (s *leaseScheduler) foundLost(asked int64) {
	if until := s.denied.Load(); until <= asked {
		s.denied.CompareAndSwap(until, 0)
	}
}

// mayNotExtend reports that the driver refuses to extend any lease of the run
// (refusedWith). It has extended none since it said so.
func (s *leaseScheduler) mayNotExtend() bool { return s.denied.Load() != 0 }

// arm sets the one timer the scheduler owns and returns its channel.
func (s *leaseScheduler) arm(d time.Duration) <-chan time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tmr == nil {
		s.tmr = s.clock.NewTimer(d)
	} else {
		s.tmr.Reset(d)
	}
	return s.tmr.C()
}

// halt has the scheduler ask for no more extensions, and ends the calls in
// flight without waiting for them. It is idempotent. The leases it was
// extending run out from then on, and nothing tells their tickets.
func (s *leaseScheduler) halt() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	if s.tmr != nil {
		s.tmr.Stop()
	}
	close(s.stop)
	s.cancel()
}

// close stops the scheduler, and returns once no extension is in flight. It is
// idempotent, and it does not touch the tickets: a runner closes its scheduler
// after its lanes have drained, so every delivery it was extending has been
// settled and released already.
func (s *leaseScheduler) close() {
	s.halt()
	s.wg.Wait()
	if s.calls != nil {
		_ = s.calls.Close()
	}
}

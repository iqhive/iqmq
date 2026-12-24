// Package lifecycle implements the shutdown state machine that
// the message contract prescribes for every iqmq handle, and that the
// in-memory engine's Close and Shutdown are built on.
//
// # Phases
//
// The specification fixes the order a handle shuts down in: stop accepting publications,
// stop fetching, flush the asynchronous publications already admitted, wait
// for the in-flight handlers within DrainTimeout, settle or requeue what is
// left, commit the safe boundaries, and only then close the native clients.
// Each step is a Phase, phases only ever move forward, and a Lifecycle runs
// them once however many goroutines call Close.
//
// # The admission gates
//
// A phase does not merely record that a step has happened: it closes the door
// on the operations the step invalidates. Every operation that puts a record
// somewhere the handle will hold it — a lane, a store, a retained log, a
// dead-letter queue — brackets that placement between Enter and Leave, and a
// phase transition bars the matching gate and then waits for every admitted
// operation to leave before the step that drains runs.
//
// That ordering is the whole point. Checking a closed flag and then placing
// is not enough: the flag can be set, the drain can run, and the placement
// can land afterwards, leaving a record nothing will ever release. Barring
// the gate first and waiting for it to empty makes such a placement
// impossible rather than unlikely — a record is either placed before the
// drain, or refused.
//
// The specification's "never waits indefinitely" applies to the phases and not only to
// the steps between them, and the two are reconciled by separating the run
// from the caller: a barrier never abandons a placement, because a placement
// that lands behind the drain is the fault this package exists to prevent,
// but a graceful Shutdown whose context or drain deadline expires while a
// barrier is still waiting returns to its caller and reports that bound. The
// run goes on, waits out the placement and drains it. A prompt Close waits
// for the run, which is prompt because a placement is bounded work: no
// callback of the caller's runs between Enter and Leave. A handle whose
// placement is a broker round trip is bounded only by the native client, and
// the Interrupt step is how a barrier waiting for one releases it. A step
// that has to wait for something the native client holds waits through Await,
// which reports the bound as a barrier does. The native client's own close is
// one more wait nothing here can end: it takes no context, and a client
// library may wait half a minute in it. A graceful caller gives it a moment
// past its bound (CloseGrace) and then returns too, told that the close has
// not finished (UnfinishedError).
//
// # Dead-letter ordering
//
// A record that has used up its attempts is dead-letter-pending in the sense
// it may not reach a terminal state until its dead-letter
// publication is committed. BeginDeadLetter opens such a publication and
// Pending.SettleAllowed reports whether the original may be settled yet; the
// Settling phase waits for every open publication, so a shutdown never
// acknowledges a record whose dead-letter publication it abandoned.
package lifecycle

import (
	"cmp"
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqmq/internal/clock"
	"github.com/iqhive/iqmq/internal/errcode"
)

// DefaultDrainTimeout is the default for the graceful wait on in-flight
// handlers.
const DefaultDrainTimeout = 30 * time.Second

// ErrDrainTimeout reports that the drain deadline passed with work still
// outstanding. Shutdown returns it and stops waiting; the run itself carries
// on through every remaining phase, so the handle still closes and still
// drains what it holds — Done is what says it has.
var ErrDrainTimeout = errcode.New(errcode.DeadlineExceeded, "iqmq/lifecycle: drain deadline exceeded")

// CloseGrace is how long a graceful caller waits past its bound for the
// CloseNative step, counted from when the step began if that was later. The
// step is what Shutdown is for, and it takes a few milliseconds as a rule: a
// drain that used up the bound leaves it none, and a Shutdown that returned at
// once would report every such close as unfinished.
const CloseGrace = time.Second

// UnfinishedError is what Shutdown returns to a caller whose bound ended its
// wait before the run had finished. The run goes on, and a later Close, or a
// Shutdown with the time for it, waits for the end and returns the outcome.
type UnfinishedError struct {
	// Bound is the bound that ended the wait: ErrDrainTimeout, or the
	// caller's context's error.
	Bound error
	// Closing reports that only the CloseNative step was left, which is
	// never cut short. Before then holds what the earlier steps came to, as
	// the outcome will: nil, unless one failed or a bound cut one short.
	Closing bool
	Before  error
}

// Error says that the close has not finished, why the wait for it ended and,
// when only the native close is left, what failed before it.
func (e *UnfinishedError) Error() string {
	return "iqmq: the close has not finished: " + e.Unwrap().Error()
}

// Unwrap returns the bound, joined with Before unless Before names it.
func (e *UnfinishedError) Unwrap() error {
	switch {
	case e.Before == nil:
		return e.Bound
	case errors.Is(e.Before, e.Bound):
		return e.Before
	default:
		return errors.Join(e.Bound, e.Before)
	}
}

// Phase is a step of the shutdown order. Phases are totally ordered and
// a Lifecycle only ever moves forward through them.
type Phase uint8

// The phases, in the order the specification fixes.
const (
	// Running admits everything: the handle is open.
	Running Phase = iota
	// StopAccept has stopped admitting publications and attachments.
	StopAccept
	// StopFetch has stopped claiming deliveries.
	StopFetch
	// Flushing is completing the asynchronous publications already admitted.
	Flushing
	// Draining is waiting for the in-flight handlers, bounded by the drain
	// deadline.
	Draining
	// Settling is settling, requeueing or expiring what the handle still
	// holds, per policy.
	Settling
	// Committing is committing the safe boundaries.
	Committing
	// Closed has released the native resources. It is terminal.
	Closed

	phaseCount
)

var phaseSlugs = [phaseCount]string{
	"running", "stopaccept", "stopfetch", "flushing", "draining", "settling", "committing", "closed",
}

var phaseIdents = [phaseCount]string{
	"Running", "StopAccept", "StopFetch", "Flushing", "Draining", "Settling", "Committing", "Closed",
}

// String returns the phase's slug, as used in traces and model states.
func (p Phase) String() string {
	if p < phaseCount {
		return phaseSlugs[p]
	}
	return "phase(" + itoa(int(p)) + ")"
}

// Ident returns the phase's Go identifier.
func (p Phase) Ident() string {
	if p < phaseCount {
		return phaseIdents[p]
	}
	return ""
}

// Valid reports whether p names a phase.
func (p Phase) Valid() bool { return p < phaseCount }

// Phases lists every phase in order.
func Phases() []Phase {
	out := make([]Phase, 0, phaseCount)
	for p := Running; p < phaseCount; p++ {
		out = append(out, p)
	}
	return out
}

// Op is a class of operation the phases gate.
type Op uint8

// The gated operation classes. Each is barred when the phase named in
// Barrier is entered, so an operation admitted while the gate was open has
// completed before the step that phase performs.
const (
	// OpPublish covers every route that admits a new record: a publication,
	// an attachment, a retained-log append. Barred at StopAccept.
	OpPublish Op = iota
	// OpFetch covers claiming a delivery, and the redelivery routes that
	// only exist to feed one: promotion, lease expiry, replay. Barred at
	// StopFetch.
	OpFetch
	// OpSettle covers the dead-letter publication a settlement makes.
	// Barred at Committing, so a handler still running during Draining can
	// still open one.
	//
	// In the memory engine it does not cover an acknowledgement or a
	// requeue: the engine's settlement cell already admits exactly one
	// outcome per delivery, and the record a requeue puts back is one the
	// settling drain walks. Widening this class
	// to them there would be a ticket per settlement on the fetch path, for
	// a race the cell already decides.
	//
	// A consumer handle of the root package does bracket every
	// acknowledgement, nack and lease extension it sends a driver with it.
	// Each is a round trip the source's close must not overtake, so the
	// Committing barrier is what waits for them: a graceful Shutdown lets
	// them finish within its bound, and the handle's Interrupt step cancels
	// the ones it will not wait for.
	OpSettle

	opCount
)

var opSlugs = [opCount]string{"publish", "fetch", "settle"}

var opIdents = [opCount]string{"OpPublish", "OpFetch", "OpSettle"}

// String returns the op's slug.
func (o Op) String() string {
	if o < opCount {
		return opSlugs[o]
	}
	return "op(" + itoa(int(o)) + ")"
}

// Ident returns the op's Go identifier.
func (o Op) Ident() string {
	if o < opCount {
		return opIdents[o]
	}
	return ""
}

// Ops lists every gated operation class.
func Ops() []Op {
	out := make([]Op, 0, opCount)
	for o := OpPublish; o < opCount; o++ {
		out = append(out, o)
	}
	return out
}

// Barrier returns the phase at which o stops being admitted. An operation is
// admitted while Phase() < o.Barrier().
func (o Op) Barrier() Phase {
	switch o {
	case OpPublish:
		return StopAccept
	case OpFetch:
		return StopFetch
	case OpSettle:
		return Committing
	default:
		return Running
	}
}

// Steps are the handle's own shutdown actions, one per phase. A nil step is
// a phase the handle has nothing to do in; the phase is still entered, and
// its gate still barred and drained, so the ordering holds either way.
//
// A step runs after the phase has been entered and after every operation
// admitted under the previous phase has left its gate.
//
// A step must not call Close or Shutdown, and must not wait for a goroutine
// that may: both wait for the run the step is part of, which cannot finish
// until the step returns. That includes code a step runs on someone else's
// behalf. A publisher's CloseNative delivers the callbacks of the publications
// it abandons, and a callback may close its own publisher, inline on the
// goroutine running the step or from a deferred completion goroutine the step
// waits for, or close the client the publisher belongs to. The publisher and
// the client recognise a close called from inside a callback and call
// StartClose or StartShutdown instead, which begin the run and do not wait
// for it.
type Steps struct {
	// StopAccept runs once no further publication can be admitted.
	StopAccept func()
	// StopFetch runs once no further delivery can be claimed.
	StopFetch func()
	// Flush completes the asynchronous publications already admitted. It is
	// bounded by the drain deadline and may return early on ctx.
	Flush func(ctx context.Context) error
	// Drain waits for the in-flight handlers. It is bounded by the drain
	// deadline and must return promptly when ctx is done. Close (deadline
	// zero) does not call it at all.
	Drain func(ctx context.Context) error
	// Settle settles, requeues or expires whatever the handle still holds.
	// It runs with every publication, fetch and in-flight placement
	// already excluded, which is what makes it safe to drain the lanes.
	Settle func()
	// Commit commits the safe boundaries.
	Commit func() error
	// CloseNative releases the native resources. It runs last and always
	// runs, whatever the earlier steps returned. Nothing cuts it short, so a
	// graceful Shutdown may return before it has (Lifecycle.Shutdown).
	CloseNative func() error
	// Interrupt releases the admitted operations parked in the native
	// resources, for a handle whose placement is a round trip a broker may
	// never answer: a barrier waiting for such an operation would otherwise
	// wait for ever, ahead of the CloseNative that could end it. A prompt
	// Close calls it when a barrier finds an admitted operation still
	// inside; a graceful Shutdown when one is still inside once its bound
	// has expired. It runs at most once, concurrently with the operations it
	// releases, and must not wait for them.
	//
	// Under Shutdown it runs after the report that releases Shutdown's
	// caller and closes Stuck, so Shutdown may return before it has run. A
	// step that blocks all the same, as a driver's close can behind the
	// write it interrupts, holds neither Shutdown nor Stuck past the bound.
	Interrupt func()
}

// Config configures a Lifecycle.
type Config struct {
	// Clock is the time source the drain deadline is measured on. Nil means
	// clock.Real, which follows the bubble clock under testing/synctest.
	Clock clock.Clock
	// DrainTimeout bounds Shutdown's Flush, Drain and Settling waits.
	// Zero means DefaultDrainTimeout; a negative value means no bound.
	DrainTimeout time.Duration
	// DrainTimeoutOf, when set, is asked for the bound each time a graceful
	// Shutdown begins, and its answer is used in place of DrainTimeout and
	// read the same way. It is for a handle whose bound is chosen after New:
	// a consumer's is the drain timeout of the run it is serving, which
	// does not exist until Run is called.
	DrainTimeoutOf func() time.Duration
	// Steps are the handle's own actions.
	Steps Steps
	// Shards is the number of gate counter cells. Zero means GOMAXPROCS
	// rounded up to a power of two, capped at 64.
	Shards int
}

// Lifecycle runs the shutdown order once, whatever number of goroutines
// ask it to, and gates the operations each phase invalidates. The zero value
// is not usable: call New.
type Lifecycle struct {
	clock   clock.Clock
	drain   time.Duration
	drainOf func() time.Duration
	steps   Steps

	// phase is the current Phase. It is written only upwards — by the run as
	// it enters each phase, and by begin, which moves it off Running and
	// nowhere else — and read without a lock on every gated operation.
	phase atomic.Uint32

	gates [opCount]gate

	// dlq counts the dead-letter publications that have neither committed
	// nor aborted. Settling waits for it to reach zero.
	dlq     atomic.Int64
	dlqWake chan struct{}

	// stuck is closed when a phase barrier, or a step's Await, is still
	// waiting after the bound the *run* was given has expired. The wait goes
	// on (abandoning a barrier would let the placement land behind the
	// drain), but a graceful caller stops waiting for the run once its own
	// bound has passed as well. It is closed at most once, and it says
	// nothing about the bound of a caller that arrived after it closed,
	// which is why Lifecycle.run waits for that caller's own (Shutdown).
	stuck     chan struct{}
	stuckOnce sync.Once

	// overdue is closed when the graceful callers whose bound has passed
	// along with the run's may stop waiting for the run: with stuck, when the
	// CloseNative step has outlived that bound by CloseGrace, or when a step
	// says so (AwaitClose). It is closed at most once.
	overdue     chan struct{}
	overdueOnce sync.Once

	// interruptOnce runs Steps.Interrupt at most once.
	interruptOnce sync.Once

	// The bound of a graceful run, recorded by start as the run begins, so
	// that a graceful caller that joined the run can tell whether that bound
	// has passed along with its own (runBoundPassed): the done channel of the
	// beginning caller's context, and the drain deadline, which runDrain
	// below zero says there is none of. Written inside once, before the
	// run's goroutine exists, and only read after it.
	runGraceful bool
	runDone     <-chan struct{}
	runDrain    time.Duration
	runDeadline time.Time

	// awaitBound and awaitCut are the bound the run's waits report against
	// and what reports it, for Await. Only the run's goroutine touches them:
	// phases sets them before the first step, and a step reads them there.
	awaitBound <-chan struct{}
	awaitCut   func()

	once sync.Once
	done chan struct{}
	// out is the run's outcome, written before done is closed. before is
	// what the run had come to when only CloseNative was left, written before
	// the phase becomes Closed.
	out, before outcome
	// closeErr is what CloseNative returned, written before done is closed.
	closeErr error
}

// outcome is what a run came to.
type outcome struct {
	// err is every step's error joined with the bound that cut a barrier
	// short (phases). joined is the same without the errors the beginning
	// caller's context caused, a step that stopped because that context ended
	// or a barrier it cut, and byBeginner says whether there were any: a
	// caller that joined the run is told joined and its own context's error
	// in their place (told).
	err        error
	joined     error
	byBeginner bool
}

// New builds a Lifecycle in the Running phase.
func New(cfg Config) *Lifecycle {
	if cfg.Clock == nil {
		cfg.Clock = clock.Real{}
	}
	if cfg.DrainTimeout == 0 {
		cfg.DrainTimeout = DefaultDrainTimeout
	}
	shards := cfg.Shards
	if shards <= 0 {
		shards = runtime.GOMAXPROCS(0)
	}
	if shards > maxShards {
		shards = maxShards
	}
	l := &Lifecycle{
		clock:   cfg.Clock,
		drain:   cfg.DrainTimeout,
		drainOf: cfg.DrainTimeoutOf,
		steps:   cfg.Steps,
		done:    make(chan struct{}),
		stuck:   make(chan struct{}),
		overdue: make(chan struct{}),
		dlqWake: make(chan struct{}, 1),
	}
	for i := range l.gates {
		l.gates[i].init(shards)
	}
	return l
}

// Phase returns the current phase.
func (l *Lifecycle) Phase() Phase { return Phase(l.phase.Load()) }

// Closing reports whether Close or Shutdown has been called, which is what a
// handle's Closed() answers: an operation refused in any phase but Running is
// refused because the handle is closing.
func (l *Lifecycle) Closing() bool { return l.phase.Load() != uint32(Running) }

// Done returns a channel closed once the last phase has run. It is closed
// exactly once, by the goroutine that ran the phases.
func (l *Lifecycle) Done() <-chan struct{} { return l.done }

// Allow reports whether op would be admitted now. It is a hint: only Enter
// admits, and only Enter keeps the phase from moving past the placement.
func (l *Lifecycle) Allow(op Op) bool { return Phase(l.phase.Load()) < op.Barrier() }

// Ticket is what Enter returns and Leave gives back. Its zero value is not a
// ticket; do not copy one after Enter.
type Ticket struct {
	op   Op
	cell uint32
	ok   bool
}

// OK reports whether the ticket admits its operation.
func (t Ticket) OK() bool { return t.ok }

// Enter admits one operation of class op and returns a ticket that must be
// given back with Leave. It reports false — a ticket that Leave ignores —
// once the phase has passed op's barrier.
//
// The section between Enter and Leave must not block: a phase transition
// waits for every admitted operation to leave before it drains, so an
// operation that parks inside the gate parks the shutdown with it. Park
// outside the gate and take a ticket for the placement itself.
func (l *Lifecycle) Enter(op Op) Ticket {
	if op >= opCount {
		return Ticket{}
	}
	g := &l.gates[op]
	cell := g.acquire()
	if g.barred.Load() {
		// The phase moved between the acquire and this load, so this
		// operation is on the far side of the barrier: give the count back
		// before the waiting phase can see it and refuse.
		g.release(cell)
		return Ticket{op: op}
	}
	return Ticket{op: op, cell: cell, ok: true}
}

// Leave returns a ticket. Leaving a ticket Enter refused is a no-op, so a
// caller may defer Leave unconditionally.
func (l *Lifecycle) Leave(t Ticket) {
	if !t.ok {
		return
	}
	l.gates[t.op].release(t.cell)
}

// Close shuts the handle down promptly: it runs every phase without waiting
// for in-flight handlers (the Drain step is skipped) and unblocks whatever is
// parked. It is idempotent and safe for concurrent use; every caller returns
// the same error.
func (l *Lifecycle) Close() error { return l.run(context.Background(), false) }

// Shutdown shuts the handle down gracefully: the Flush, Drain and Settling
// waits are bounded by the drain deadline and by ctx, whichever comes first,
// and so is Shutdown's own wait for the run. It is the same run as Close —
// the first of the two to arrive performs it, and the other waits for it and
// returns its error.
//
// A caller whose bound expires while a phase barrier is still waiting for an
// admitted operation, or a step is still in Await, returns an UnfinishedError
// around ErrDrainTimeout, or around ctx's error when ctx is what ended the
// wait, rather than the run's outcome; the run itself continues and still
// drains everything it holds. So does one whose bound has passed while the
// CloseNative step runs on, once the step has had CloseGrace past the bound,
// or since it began when that was later: a native client's close takes no
// context, and one that waited half a minute held Shutdown for it. Nothing cut
// that step short, so the run's outcome names no bound for it.
//
// The run's outcome reports the bound that cut a wait short as well, named
// as the wait was cut, so a caller told the outcome instead, because the run
// finished as the bound passed, hears the same answer, and a context its
// caller cancels afterwards changes nothing. A Shutdown that joined a run
// another caller began is not told that caller's context's error: it hears
// its own context's in its place, or nothing while that is live. The drain
// deadline is every caller's, and is reported to all of them.
//
// A Shutdown that joined a run is bounded by its own ctx and drain deadline,
// measured from its own arrival, and not by the run's: when its bound passes
// first it returns that bound's error in an UnfinishedError, and the run goes
// on. So does one that joined a prompt Close. When the run's bound has passed
// with its own, the run's waits are ending as well, and it waits for the rest
// of the run as the caller that began it does.
func (l *Lifecycle) Shutdown(ctx context.Context) error { return l.run(ctx, true) }

// StartClose begins the prompt run Close performs, unless a run has already
// begun, and returns without waiting for it. It is for a caller that the run
// may be waiting for: a handle's callback that closes its own handle runs on
// a goroutine one of the steps waits for, or on the run's own goroutine, and
// a Close from there would wait for itself.
//
// It stops accepting publications before it returns, which is the part of
// Close such a caller can still be promised: an operation of a class barred
// at StopAccept is refused once StartClose has returned, exactly as it is
// once Close has. Everything else — the phases, the steps, the close of the
// natives — happens on the run's goroutine, after the caller has returned
// and stopped holding up whatever the run waits for.
//
// It returns the run's error when the run has already finished, which is
// what a later Close would return, and nil while it is still going: the
// outcome does not exist yet, and every caller that can wait for it — Close,
// Shutdown, Done — still gets it.
func (l *Lifecycle) StartClose() error { return l.begin(context.Background(), false, nil) }

// StartShutdown is StartClose for the graceful run Shutdown performs. The run
// is bounded by ctx and by the drain deadline exactly as Shutdown's is, and
// goes on being bounded by ctx after StartShutdown has returned, so a context
// the caller cancels as it returns cuts the graceful waits short.
func (l *Lifecycle) StartShutdown(ctx context.Context) error { return l.begin(ctx, true, nil) }

// BeginShutdown is StartShutdown for a caller that has to know whether it
// began the run or joined one already under way. began is called only when
// this call begins it, inside the once that starts the run and before the
// run's goroutine exists, so every Close, Shutdown or Start that returns
// after it sees what began did. A flag set afterwards, by a caller that only
// guessed it had begun the run, could be read too late or by mistake.
func (l *Lifecycle) BeginShutdown(ctx context.Context, began func()) error {
	return l.begin(ctx, true, began)
}

// begin is StartClose and StartShutdown.
//
// The publication barrier is raised here, on the caller's goroutine, and not
// only by the run's first phase: the run's goroutine may not have been
// scheduled yet when begin returns, and a caller that went on to publish would
// otherwise be admitted after it was told the handle is closing. The phase is
// moved only off Running, so a run that is already further along is never
// moved back; the barrier's wait, which may be for the caller itself, is left
// to the run.
func (l *Lifecycle) begin(ctx context.Context, graceful bool, began func()) error {
	l.start(ctx, graceful, began)
	l.phase.CompareAndSwap(uint32(Running), uint32(StopAccept))
	for op := OpPublish; op < opCount; op++ {
		if op.Barrier() == StopAccept {
			l.gates[op].bar()
		}
	}
	select {
	case <-l.done:
		return l.out.err
	default:
		return nil
	}
}

// start performs the phases once, on a goroutine of their own, and reports
// whether this call is the one that began them. began, when it is and began
// is not nil, is called first (BeginShutdown).
//
// A graceful run's bound is fixed here, before the run's goroutine exists, so
// that a caller joining the run can measure it (runBoundPassed): the drain
// deadline is read once, and the run is bounded by that same reading.
func (l *Lifecycle) start(ctx context.Context, graceful bool, began func()) bool {
	first := false
	l.once.Do(func() {
		first = true
		if began != nil {
			began()
		}
		drain := time.Duration(-1)
		if graceful {
			drain = l.drainTimeout()
			l.runGraceful, l.runDone, l.runDrain = true, ctx.Done(), drain
			if drain >= 0 {
				l.runDeadline = l.clock.Now().Add(drain)
			}
		}
		go func() {
			l.out = l.phases(ctx, graceful, drain)
			close(l.done)
		}()
	})
	return first
}

// run performs the phases once. Concurrent and later callers block on done
// and return the same error, which is what makes Close idempotent in the
// sense the specification asks for: a second Close observes the first one's outcome
// rather than a half-closed handle. A graceful caller also stops waiting at
// its own bound, when that passes first (Shutdown).
func (l *Lifecycle) run(ctx context.Context, graceful bool) error {
	began := l.start(ctx, graceful, nil)
	if !graceful {
		// A prompt Close waits for the run. Every wait a barrier makes is for
		// a placement, and a placement is bounded work — no callback of the
		// caller's runs between Enter and Leave — so the specification's "Close never
		// waits indefinitely" is a property of the sections, not of a
		// deadline laid over them. The steps are the handle's own, and the
		// run waits for them too: see Steps for the one call they must not
		// make, and StartClose for the caller that cannot wait.
		<-l.done
		return l.out.err
	}
	// A caller has a bound of its own, its context cut short by the drain
	// deadline measured from its own arrival, and that one ends its wait. It
	// is the run's bound for the caller that started the run, and it is not
	// for any later one: overdue is closed once for the life of the handle,
	// so a second Shutdown that went by it alone, carrying a context of its
	// own and no deadline, was told the drain deadline had been exceeded
	// without having waited at all.
	bctx, release := l.bounded(ctx, l.drainTimeout())
	defer release()
	select {
	case <-l.done:
		return l.out.told(ctx, began)
	case <-bctx.Done():
	}
	// The run's bound has passed with this caller's, unless it joined a run
	// with a longer one, which it leaves here. The run's waits are ending
	// then, and what follows them, the settling, the commits and the close of
	// the natives, is what Shutdown has done by the time it returns, unless
	// the run says that one of them is taking too long.
	if began || l.runBoundPassed() {
		select {
		case <-l.done:
		case <-l.overdue:
		}
	}
	// The run may have finished as the bound passed. There is nothing left
	// for this caller to wait for then, so it is told the outcome rather than
	// a deadline that no longer bounds anything.
	select {
	case <-l.done:
		return l.out.told(ctx, began)
	default:
	}
	// The run goes on: it still waits for the operation or the close that
	// outlived the bound, and still drains what the operation places, so
	// nothing is lost. The caller is told which of its own bounds ended its
	// wait, exactly as a drain that timed out is.
	return l.unfinished(ctx, began)
}

// unfinished is what a graceful caller is told when its bound has passed
// before the run finished.
func (l *Lifecycle) unfinished(ctx context.Context, began bool) error {
	e := &UnfinishedError{Bound: ctx.Err()}
	if e.Bound == nil {
		e.Bound = ErrDrainTimeout
	}
	select {
	case <-l.stuck:
		// Something was cut short, and may still be parked behind the phase
		// the run has come to.
	default:
		if l.Phase() == Closed {
			e.Closing, e.Before = true, l.before.told(ctx, began)
		}
	}
	return e
}

// runBoundPassed reports whether the bound of the graceful run under way has
// passed: its beginning caller's context has ended, or its drain deadline is
// behind the clock. The deadline is compared and not waited for, so that a
// joiner whose own deadline falls at the same instant, as a client's does when
// it begins a consumer's shutdown and then waits for it, never takes the
// run's timer for one yet to fire. A prompt run has no bound to wait out.
func (l *Lifecycle) runBoundPassed() bool {
	if !l.runGraceful {
		return false
	}
	select {
	case <-l.runDone:
		return true
	default:
	}
	return l.runDrain >= 0 && !l.clock.Now().Before(l.runDeadline)
}

// Await waits for done to be closed, on behalf of the step that calls it, as
// a phase barrier waits for an admitted operation. It never stops waiting,
// and when the bound the run's waits report against has passed with done
// still open, it reports that: a graceful Shutdown's caller returns at its
// bound, as it does past a barrier still waiting, while the run goes on and
// ends once done is closed. The Interrupt step runs then, as it does past a
// barrier, and a prompt Close runs it at once and waits.
//
// It is for a step that cannot abandon something the native client holds and
// that may outlive the bound: a send parked in a connection that only the
// connection's close ends. A step that waited for one without it held
// Shutdown, and everything waiting for that Shutdown, for as long as the
// broker held the send.
//
// enough, when it is closed, ends the wait as done does: it says that what
// the step waits for can no longer finish without the step going on. A
// client's close waits for a handle still closing until the handle finishes
// or reports itself stuck (Stuck), because an operation the handle is stuck
// on may end only once the client closes the backend. A nil enough never
// ends the wait.
//
// It spins first, because what a step waits for has most often just been
// told to stop and ends within a few yields. It must be called only from a
// step, on the run's goroutine.
func (l *Lifecycle) Await(done, enough <-chan struct{}) { l.await(done, enough, nil, l.awaitCut) }

// AwaitClose is Await for a close that nothing cuts short, such as the one a
// client's child handle still has going when the client comes to its own. A
// graceful Shutdown's caller returns at its bound as it does under Await, but
// the run does not report itself stuck, the Interrupt step does not run, and
// the outcome names no bound. The caller is not kept for CloseGrace more: it is
// for a close that has been given that, by the child's own Shutdown
// (AwaitQuietly).
func (l *Lifecycle) AwaitClose(done, enough <-chan struct{}) {
	l.await(done, enough, nil, l.reportOverdue)
}

// AwaitQuietly is AwaitClose for a close that nobody has given its CloseGrace
// yet. It reports nothing, so the caller stays until the CloseNative step it is
// called from has outlived the bound by that much.
func (l *Lifecycle) AwaitQuietly(done, enough <-chan struct{}) { l.await(done, enough, nil, nil) }

// Cut reports that a bound cut short an operation the calling step will wait
// for no longer, as Await reports one it goes on waiting for. A client's close
// calls it for a handle that was only closing when its Shutdown returned and
// has since reported itself stuck. The outcome names the run's bound, the
// caller's context's error or ErrDrainTimeout. While that has not passed, the
// bound was the handle's own, and the outcome names ErrDrainTimeout. It must be
// called only from a step, on the run's goroutine.
func (l *Lifecycle) Cut() { l.awaitCut() }

// AwaitWithin is Await with a limit of its own and no enough: it also stops
// waiting once limit delivers, and reports whether done was closed by then.
// It is for a step that has already done everything that could end what it
// waits for, and only gives that a moment to finish.
func (l *Lifecycle) AwaitWithin(done <-chan struct{}, limit <-chan time.Time) bool {
	l.await(done, nil, limit, l.awaitCut)
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// await is Await, AwaitClose and AwaitWithin. A nil enough or limit never ends
// the wait, and cut is called once if the bound passes first.
func (l *Lifecycle) await(done, enough <-chan struct{}, limit <-chan time.Time, cut func()) {
	for range spinRounds {
		select {
		case <-done:
			return
		case <-enough:
			return
		case <-limit:
			return
		default:
		}
		runtime.Gosched()
	}
	if cut != nil {
		select {
		case <-done:
			return
		case <-enough:
			return
		case <-limit:
			return
		case <-l.awaitBound:
			// Both can be ready at once, and a wait that ended as the bound
			// passed has nothing to report.
			select {
			case <-done:
				return
			case <-enough:
				return
			default:
			}
			cut()
		}
	}
	select {
	case <-done:
	case <-enough:
	case <-limit:
	}
}

// Stuck is closed once a barrier or an Await of the run has outlived the
// run's own bound, with an operation the run cannot abandon still under way.
// It stays open for a run that is only waiting within its bound, such as a
// drain under a long bound another caller gave it.
func (l *Lifecycle) Stuck() <-chan struct{} { return l.stuck }

// Overdue is closed once a caller of Shutdown that began the run would have
// returned without waiting for the end of it: when the run is stuck (Stuck),
// or when its CloseNative step has outlived the bound by CloseGrace. It is for
// a client that waits for a child without a Shutdown of its own. Only Stuck
// says that the backend may be closed under the handle.
func (l *Lifecycle) Overdue() <-chan struct{} { return l.overdue }

// CloseErr returns what the CloseNative step returned, for a client that has
// already counted what the steps before it came to (UnfinishedError.Before).
// It must be called only once Done is closed.
func (l *Lifecycle) CloseErr() error { return l.closeErr }

// told is the outcome as a graceful caller is told it, once the run has
// finished. The caller that began the run is told the run's own. One that
// joined it is told the drain deadline that cut the run short, which bounds
// every caller alike, and every step error, but not the cancellation of the
// beginner's context: in its place it hears its own context's error, or
// nothing while that is live. It used to hear the other caller's
// cancellation, which it never made. That holds for a step that stopped
// because the beginner's context ended, such as a drain whose handlers were
// still running, as well as for a barrier that context cut short: only the
// barrier's cut used to be kept from a joiner, and the drain is the usual way
// a beginner's context ends a graceful run.
func (o outcome) told(ctx context.Context, began bool) error {
	if began || !o.byBeginner {
		return o.err
	}
	return errors.Join(o.joined, ctx.Err())
}

// phases walks the order. Every step runs, whatever the previous one
// returned: a handle that failed to flush must still close its natives. It
// returns the run's outcome.
func (l *Lifecycle) phases(ctx context.Context, graceful bool, drain time.Duration) outcome {
	var errs [4]error
	// kept is each waiting step's error without the branches that are ctx's
	// own, ctx being the beginning caller's context, and dropped says
	// whether there were any (withoutContext). They are read as the step
	// returns, so a context that ends later is not blamed for it.
	var kept [3]error
	var dropped [3]bool
	bctx, release := l.bounded(ctx, drain)
	defer release()

	// The barriers are told the bound the graceful waits are under, so that
	// one still waiting when it expires reports itself. It matters because
	// enter(StopAccept) runs before any step does: a barrier that said
	// nothing would make ctx and DrainTimeout govern nothing at all until
	// the first step ran. The barrier still waits — see gate.wait — and it
	// is Shutdown's caller, not the run, that stops waiting.
	//
	// A prompt Close has no deadline to report against, and its barriers
	// do not wait for an admitted operation before interrupting it: a bound
	// that has already passed is what makes the first wait that finds one
	// call Interrupt. Without an Interrupt step it passes nil.
	//
	// A graceful barrier that reports itself also names the bound that cut
	// the run short, there and then, so that the run's own result names it
	// (see below). Named later, it was whatever ctx said by then: a caller
	// that cancelled its context once Shutdown had returned ErrDrainTimeout,
	// as a deferred cancel does, turned the outcome into a cancellation
	// nobody had made while the run waited. The barriers run on this
	// goroutine, so cutErr needs no lock.
	var bound <-chan struct{}
	var cutErr error
	cut := l.interrupt
	switch {
	case graceful:
		bound = bctx.Done()
		// The report comes before the Interrupt step, which may block
		// behind the operation it interrupts (Steps.Interrupt).
		cut = func() {
			if cutErr == nil {
				// The bound is still ahead only for a step's own Cut.
				cutErr = l.timeout(ctx, bctx, cmp.Or[error](bctx.Err(), ErrDrainTimeout))
			}
			l.reportStuck()
			l.interrupt()
		}
	case l.steps.Interrupt != nil:
		bound = passed
	}
	// A step's Await reports against the same bound, through the same cut.
	l.awaitBound, l.awaitCut = bound, cut

	l.enter(StopAccept, bound, cut)
	if l.steps.StopAccept != nil {
		l.steps.StopAccept()
	}

	l.enter(StopFetch, bound, cut)
	if l.steps.StopFetch != nil {
		l.steps.StopFetch()
	}

	// A prompt Close skips the two waiting steps outright rather than
	// calling them with a deadline that has already passed: Close is
	// the one that does not wait, and Shutdown is the one that does. A step
	// that is skipped still has its phase entered, so an observer sees the
	// same sequence either way.
	l.enter(Flushing, bound, cut)
	if graceful && l.steps.Flush != nil {
		errs[0] = l.timeout(ctx, bctx, l.steps.Flush(bctx))
		dropped[0], kept[0] = withoutContext(ctx.Err(), errs[0])
	}

	l.enter(Draining, bound, cut)
	if graceful && l.steps.Drain != nil {
		errs[1] = l.timeout(ctx, bctx, l.steps.Drain(bctx))
		dropped[1], kept[1] = withoutContext(ctx.Err(), errs[1])
	}

	l.enter(Settling, bound, cut)
	// A dead-letter publication in flight holds a record that is neither
	// settled nor back in its lane; waiting for it here is what keeps
	// "accepted before acknowledged" true through a graceful shutdown.
	if graceful {
		errs[2] = l.timeout(ctx, bctx, l.waitDeadLetters(bctx))
		dropped[2], kept[2] = withoutContext(ctx.Err(), errs[2])
	}
	if l.steps.Settle != nil {
		l.steps.Settle()
	}

	l.enter(Committing, bound, cut)
	if l.steps.Commit != nil {
		errs[3] = l.steps.Commit()
	}

	// come is what the run has come to, with closeErr from the CloseNative
	// step.
	come := func(closeErr error) outcome {
		errs, cutErr := errs, cutErr
		// A barrier the bound cut short interrupted an operation the shutdown
		// had admitted, so the shutdown did not finish within its bound
		// however soon the interrupted operation then left. The run says so.
		// It used to say nothing, and a Shutdown that stopped waiting at its
		// bound and a run that finished at the same moment raced to answer:
		// its caller was told nil or the bound at random, and a later Close
		// nil.
		if cutErr != nil && reported(errs[:], cutErr) {
			cutErr = nil
		}
		err := errors.Join(errs[0], errs[1], errs[2], errs[3], closeErr, cutErr)
		byBeginner := false
		// A cut that is not the drain deadline is the beginning caller's
		// context, which bounds no other caller.
		if cutErr != nil && !errors.Is(cutErr, ErrDrainTimeout) {
			byBeginner, cutErr = true, nil
		}
		for i := range kept {
			if dropped[i] {
				byBeginner, errs[i] = true, kept[i]
			}
		}
		if !byBeginner {
			return outcome{err: err, joined: err}
		}
		return outcome{
			err: err, joined: errors.Join(errs[0], errs[1], errs[2], errs[3], closeErr, cutErr), byBeginner: true,
		}
	}
	l.before = come(nil)
	l.enter(Closed, bound, cut)
	if l.steps.CloseNative != nil {
		l.closeErr = l.closeNative(graceful, bound)
	}
	return come(l.closeErr)
}

// closeNative runs the CloseNative step, and beside a graceful run's watches
// for one still going CloseGrace after the bound, or after it began when that
// was later, which no graceful caller waits for any longer (overdue).
func (l *Lifecycle) closeNative(graceful bool, bound <-chan struct{}) error {
	if !graceful || bound == nil {
		return l.steps.CloseNative()
	}
	closed, watched := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(watched)
		select {
		case <-closed:
			return
		case <-bound:
		}
		t := l.clock.NewTimer(CloseGrace)
		defer t.Stop()
		select {
		case <-closed:
		case <-t.C():
			l.reportOverdue()
		}
	}()
	err := l.steps.CloseNative()
	close(closed)
	<-watched
	return err
}

// withoutContext returns a waiting step's error, as timeout named it, without
// the branches that are cerr, the beginning caller's context's error: the
// step, or the part of it a child handle reported, stopped because that
// context ended. dropped reports whether it removed any. A multi-error is
// read branch by branch, because a client's step reports a child's whole
// outcome, which joins that cancellation with whatever else the child had to
// say. A branch is dropped when it is cerr or wraps that very value (wraps),
// which is what a step, or the driver it called, returns when it stops on its
// context. The leaf alone used to be compared, so a driver's *mq.OpError
// around the cancellation reached the joiner again.
func withoutContext(cerr, err error) (dropped bool, kept error) {
	if err == nil || cerr == nil {
		return false, err
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		var rest []error
		for _, one := range multi.Unwrap() {
			d, k := withoutContext(cerr, one)
			dropped = dropped || d
			if k != nil {
				rest = append(rest, k)
			}
		}
		if !dropped {
			return false, err
		}
		return true, errors.Join(rest...)
	}
	if wraps(err, cerr) {
		return true, nil
	}
	return false, err
}

// wraps reports whether err is cerr, or wraps it, comparing by identity at
// every step of its unwrap chain. A driver hands a cancellation back wrapped,
// an *mq.OpError with CodeCanceled around the context's error, and that is
// still the beginner's cancellation. A multi-error met along the chain wraps
// cerr only when every one of its branches does, since a wrapper cannot be
// kept in part. Identity and not errors.Is, which matches iqmq errors by code
// and so would take a driver's own timeout, one that wraps no context error,
// for a context that ended at its deadline.
func wraps(err, cerr error) bool {
	for err != nil {
		if err == cerr { //nolint:errorlint // identity: only the context's own error value is the beginner's
			return true
		}
		switch u := err.(type) { //nolint:errorlint // this is the unwrap step itself
		case interface{ Unwrap() error }:
			err = u.Unwrap()
		case interface{ Unwrap() []error }:
			branches := u.Unwrap()
			for _, one := range branches {
				if !wraps(one, cerr) {
					return false
				}
			}
			return len(branches) > 0
		default:
			return false
		}
	}
	return false
}

// reported reports whether one of errs already names err, so that a bound a
// step reported is not reported twice.
func reported(errs []error, err error) bool {
	for _, e := range errs {
		if e != nil && errors.Is(e, err) {
			return true
		}
	}
	return false
}

// enter advances to p, bars the gates whose barrier is p and waits for every
// operation admitted through them to leave. bound is the graceful shutdown's
// deadline: a barrier still waiting when it expires calls cut — it does not
// stop waiting.
//
// The wait is what makes the phase mean something: once enter returns, no
// operation of a barred class is running and none can start, so the step that
// follows may drain what the handle holds without racing a placement.
func (l *Lifecycle) enter(p Phase, bound <-chan struct{}, cut func()) {
	l.phase.Store(uint32(p))
	for op := OpPublish; op < opCount; op++ {
		if op.Barrier() != p {
			continue
		}
		g := &l.gates[op]
		g.bar()
		g.wait(bound, cut)
	}
}

// reportStuck releases whoever is waiting on a graceful Shutdown when a
// barrier is still waiting past that shutdown's bound. Stuck closes first, so
// that a caller released by overdue can tell the two apart (unfinished).
func (l *Lifecycle) reportStuck() {
	l.stuckOnce.Do(func() { close(l.stuck) })
	l.reportOverdue()
}

// reportOverdue releases the graceful callers whose bound has passed along
// with the run's.
func (l *Lifecycle) reportOverdue() { l.overdueOnce.Do(func() { close(l.overdue) }) }

// interrupt runs the Interrupt step, once.
func (l *Lifecycle) interrupt() {
	if l.steps.Interrupt != nil {
		l.interruptOnce.Do(l.steps.Interrupt)
	}
}

// passed is a bound that has already expired.
var passed = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// bounded derives the context the waiting steps run under: the caller's, cut
// short by the drain deadline d from now, or not at all when d is below zero.
// It is built from the injected clock rather than context.WithTimeout so that
// a shutdown inside a testing/synctest bubble is driven by the bubble clock
// like everything else.
func (l *Lifecycle) bounded(ctx context.Context, d time.Duration) (context.Context, func()) {
	if d < 0 {
		return ctx, func() {}
	}
	bctx, cancel := context.WithCancel(ctx)
	timer := l.clock.NewTimer(d)
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-timer.C():
			cancel()
		case <-bctx.Done():
			timer.Stop()
		}
	}()
	return bctx, func() { cancel(); <-done }
}

// drainTimeout is the drain deadline of a graceful shutdown beginning now.
// It is read as each one begins, and not once in New, so that a handle whose
// bound follows something chosen later is bounded by what was chosen.
func (l *Lifecycle) drainTimeout() time.Duration {
	if l.drainOf == nil {
		return l.drain
	}
	if d := l.drainOf(); d != 0 {
		return d
	}
	return DefaultDrainTimeout
}

// timeout names the deadline that actually ended a step. A step that stopped
// because the drain deadline passed reports ErrDrainTimeout; one that stopped
// because the caller's own context ended reports that context's error, which
// is what a caller who cancelled needs to see.
func (l *Lifecycle) timeout(ctx, bctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() == nil && bctx.Err() != nil {
		return ErrDrainTimeout
	}
	return err
}

// waitDeadLetters blocks until every open dead-letter publication has
// committed or aborted, or until the drain deadline or the caller's context
// ends the wait. A prompt Close does not wait at all: the publications it
// leaves open are still counted by DeadLettersPending, and their records are
// the ones the settling drain returns to no lane — unsettled, which is the
// conservative half of the ordering rule.
func (l *Lifecycle) waitDeadLetters(ctx context.Context) error {
	for l.dlq.Load() > 0 {
		select {
		case <-l.dlqWake:
		case <-ctx.Done():
			if ctx.Err() != nil && l.dlq.Load() > 0 {
				// The caller's own cancellation and the drain deadline are
				// told apart by Lifecycle.timeout, which is why this names
				// the context's error rather than the deadline's: the
				// deadline may not have passed at all.
				return ctx.Err()
			}
			return nil
		}
	}
	return nil
}

// DeadLettersPending returns the number of dead-letter publications that have
// neither committed nor aborted.
func (l *Lifecycle) DeadLettersPending() int { return int(l.dlq.Load()) }

// Pending is one dead-letter publication in flight. The record it belongs to
// is dead-letter-pending in the sense of the memory engine: it is out of its
// lane, out of the in-flight list, and may not reach a terminal state until
// SettleAllowed reports true.
type Pending struct {
	l     *Lifecycle
	state atomic.Uint32
}

// The states of a Pending.
const (
	pendingOpen uint32 = iota
	pendingCommitted
	pendingAborted
)

// BeginDeadLetter opens a dead-letter publication. It returns nil once the
// phase has passed OpSettle's barrier, which is the point after which no
// record may leave a lane at all.
func (l *Lifecycle) BeginDeadLetter() *Pending {
	tk := l.Enter(OpSettle)
	if !tk.OK() {
		return nil
	}
	defer l.Leave(tk)
	l.dlq.Add(1)
	return &Pending{l: l}
}

// Commit records that the dead-letter publication was accepted. Only then may
// the original record be settled.
func (p *Pending) Commit() { p.resolve(pendingCommitted) }

// Abort records that the dead-letter publication failed or was ambiguous. The
// original record must go back to its lane: the failure policy states that rule twice.
func (p *Pending) Abort() { p.resolve(pendingAborted) }

// SettleAllowed reports whether the record this publication belongs to may
// reach a terminal state — that is, whether the dead-letter publication has
// committed. It is the ordering hook itself: a settlement that consults it
// cannot overtake the publication.
func (p *Pending) SettleAllowed() bool { return p.state.Load() == pendingCommitted }

// Resolved reports whether the publication has committed or aborted.
func (p *Pending) Resolved() bool { return p.state.Load() != pendingOpen }

// resolve moves the publication out of the open state exactly once and wakes
// a Settling phase waiting for it.
func (p *Pending) resolve(to uint32) {
	if !p.state.CompareAndSwap(pendingOpen, to) {
		return
	}
	if p.l.dlq.Add(-1) == 0 {
		select {
		case p.l.dlqWake <- struct{}{}:
		default:
		}
	}
}

// itoa renders a small non-negative int without importing strconv, which the
// hot-path packages that embed a phase in a message would otherwise pull in.
func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

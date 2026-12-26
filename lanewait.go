package iqmq

import (
	"math"
	"sync/atomic"
	"time"
)

// This file is the lane guard of a run that keeps only the leases of what
// waits for a worker, which is every run whose driver can extend a lease and
// that is neither ordered nor under WithLeaseExtension.
//
// The guard looks through the slots eight times a lease for as long as
// something waits (tend), and extends what has less than three eighths of its
// lease left. A run that gets through what it holds sooner sends the broker
// nothing. A worker that starts on a delivery ends the guard's part in it
// (fresh, begin).
//
// A delivery is kept for one lease longer than the others had to wait lately,
// and no more. What is stuck behind a handler that hangs then goes to the other
// consumers, whether the rest of the run moves on or not.

// lookEvery is how often the guard looks through the slots while something
// waits, for leases granted for by. The floor is for a driver that reports a
// lease too short for anyone to keep.
func lookEvery(by time.Duration) time.Duration { return max(by/8, time.Millisecond) }

// recent is the longest of the times noted lately: in this lease or in the one
// before.
type recent struct {
	since       int64
	span        time.Duration
	now, before time.Duration
}

// note notes d at the time at, in a run whose leases are granted for span.
func (r *recent) note(at int64, d, span time.Duration) {
	r.span = span
	r.move(at)
	r.now = max(r.now, d)
}

// longest is the longest time noted lately, and zero when none was.
func (r *recent) longest(at int64) time.Duration {
	r.move(at)
	return max(r.now, r.before)
}

// move forgets what was noted more than two leases before at.
func (r *recent) move(at int64) {
	switch past := time.Duration(at - r.since); {
	case past < r.span:
	case past-r.span < r.span:
		r.since += int64(r.span)
		r.now, r.before = 0, r.now
	default:
		r.since = at
		r.now, r.before = 0, 0
	}
}

// held is how long the run has had the delivery by now, which is how long that has
// waited for a worker.
//
// What it waited in the driver does not count. Deliveries that came with one fetch
// may have reached the driver most of a lease apart, or have had their leases
// extended there at different times. Counted from then on, some of them had waited
// for so much longer than the others that a handler which took two thirds of a lease
// passed for one that hangs.
func (w *laneWatch) held(now int64) time.Duration { return time.Duration(now - w.fetched) }

// moved is how far a lease that ends at until, on the run's clock, has moved from
// where the driver stamped its end. One that was over as the run fetched the delivery
// was stamped on another clock and began then, or it is over, and has not moved.
func (w *laneWatch) moved(until int64) time.Duration {
	if stamped := later(w.received, w.by); stamped > w.fetched {
		return time.Duration(until - stamped)
	}
	return time.Duration(max(until-later(w.fetched, w.by), 0))
}

// tend is the guard's look in a run that keeps only what waits. It extends the
// leases that are due, and has the scheduler look again in an eighth of a lease
// when something waits still.
func (g *laneGuard) tend() {
	g.mu.Lock()
	now := g.now()
	g.stale.Store(now)
	r := round{now: now, waited: g.waited.longest(now), refused: g.refused != 0, from: g.from}
	due, next := 0, int64(math.MaxInt64)
	g.free.mu.Lock()
	for _, it := range g.slots {
		if !g.waits(it, now, r.waited) {
			continue
		}
		next = min(next, later(now, lookEvery(it.watch.by)))
		if g.due(it, now) {
			due++
		}
	}
	g.free.mu.Unlock()
	g.lookAt = math.MaxInt64
	if next < g.lookAt {
		g.arm(next)
	}
	g.mu.Unlock()
	if due > 0 {
		g.extendWaiting(r)
	}
}

// round is one look as the guard found things when it began: when that was, how
// long a delivery had to wait for a worker lately, whether the driver refused to
// extend any lease (laneGuard.refused), and which slot to try first in that case.
type round struct {
	now     int64
	waited  time.Duration
	refused bool
	from    int
}

// waits reports whether the delivery in slot it waits for a worker and is to be
// kept for it: not once the driver extends it no further, nor once it has waited
// for a lease longer than the others had to lately (waited). The caller holds mu
// and the free list's.
//
// An extension may fail because the broker is busy for a moment. So the looks ask for
// that delivery again, an eighth of its lease later (due), and one that begins after
// the lease is over does not.
func (g *laneGuard) waits(it *runItem, now int64, waited time.Duration) bool {
	w := &it.watch
	if w.h == nil || w.turn.Load() != turnOpen || w.held(now)-w.by > waited {
		return false
	}
	switch it.lease.state.Load() {
	case leaseEnds, leaseLost:
		return false
	case leaseRefused:
		return g.until(it) > now && w.h.active(w.gen)
	default:
		return w.h.active(w.gen)
	}
}

// due reports whether the lease of a waiting delivery is to be extended now. The
// guard looks at it again only after lookEvery, so it is due that much before
// its turn. One that was refused is due again after as long. Looks may come more
// often, for the sake of a shorter lease or as the run fetches.
func (g *laneGuard) due(it *runItem, now int64) bool {
	w := &it.watch
	if it.lease.state.Load() == leaseRefused && now < w.again {
		return false
	}
	return g.turn(w.by, g.until(it)) <= later(now, lookEvery(w.by))
}

// takeDue takes the guard's turn at the delivery in slot it if that waits and
// is due. While the driver refuses extensions (probe), one whose lease is over
// is not due, also when it was so by the driver's own stamp as the run fetched
// it: the driver knows that without asking the broker, and its answer says
// nothing about the others.
func (g *laneGuard) takeDue(it *runItem, r round, probe bool) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.free.mu.Lock()
	defer g.free.mu.Unlock()
	if !g.waits(it, r.now, r.waited) || !g.due(it, r.now) {
		return false
	}
	if probe && max(later(it.watch.received, it.watch.by), it.lease.until.Load()) <= r.now {
		return false
	}
	it.watch.again = later(r.now, lookEvery(it.watch.by))
	return g.takeTurn(it)
}

// extendWaiting has the driver extend the leases that are due, side by side.
//
// It takes the turn of each just before it asks for it, so that a worker that
// comes to a delivery waits for the one call that is about that delivery and
// not for the rest of the round.
//
// Once the driver has refused one for a reason that goes for the others as well
// (leaseScheduler.refusesAll), the round ends, unless another one was extended in
// it. The next look then asks for one, and goes on with the rest when that is
// granted: a run that may not extend anything asks once a look. It takes the one
// after that which was refused, in case the reason was about that one alone.
func (g *laneGuard) extendWaiting(r round) {
	var moved atomic.Bool
	var denied atomic.Int64 // 1 more than the slot of one that was refused
	ask := func(i int, probe bool) bool {
		if g.leases.stopping() || denied.Load() != 0 && !moved.Load() {
			return false
		}
		it := g.slots[i]
		if !g.takeDue(it, r, probe) {
			return true
		}
		asked, err := g.leases.extend(&it.lease, false)
		it.watch.turn.CompareAndSwap(turnTaken, turnOpen)
		switch {
		case !asked:
		case err == nil:
			moved.Store(true)
		case g.leases.refusesAll(err):
			denied.Store(int64(i) + 1)
		}
		return true
	}
	if r.refused {
		for n := 0; n < len(g.slots) && !moved.Load() && ask((r.from+n)%len(g.slots), true); n++ {
		}
	}
	if !r.refused || moved.Load() {
		sideBySide(len(g.slots), func(i int) bool { return ask(i, false) })
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	switch at := denied.Load(); {
	case moved.Load():
		g.refused = 0
	case at != 0:
		g.refused, g.from = r.now, int(at)
	}
}

// fresh ends the wait of the delivery in slot it, which a worker is about to
// hand to its handler, if it has waited for less than lookEvery since the driver
// received it. It has seven eighths of its lease then, and there is nothing to
// ask or to work out. It reports false, and does nothing, for any other, which
// is begin's.
//
// Every delivery of a run with quick handlers takes this path, so it reads no
// clock and takes no lock. In a run that keeps its leases until it is done with
// them, every delivery does whose lease is not gone.
func (g *laneGuard) fresh(it *runItem) bool {
	w := &it.watch
	switch {
	case w.h == nil:
		return true
	case g.whole:
		return it.lease.state.Load() != leaseLost
	case w.received < g.stale.Load():
		return false
	}
	w.began = w.received
	return w.turn.CompareAndSwap(turnOpen, turnOver)
}

// begin ends the wait of a delivery that is not fresh, and reports false when it
// is to go back unhandled.
//
// From now on nothing extends the lease, so it is extended once more if a
// handler may need more than is left (needs). The delivery says from then on
// how long it has (DeliveryInfo.LeaseExpires).
//
// One whose lease is gone goes back. The broker has handed the message on, and
// would refuse the settlement. So does one that has less left than it needs and
// that the driver extends no further, NSQ's after a quarter of an hour say. It
// would lose its lease under its handler, and so would each one behind it: the
// next to be handled is always the one whose lease ends next.
//
// A run that the driver refuses every extension hands its deliveries to the
// handler as they are, whatever the driver says of the lease: it did so before
// there was a guard. Given back, a message would use up its attempts without
// ever being handled. It asks for one here again if no look has for a while
// (lookEvery): with a worker free for every delivery nothing waits, and the looks
// find none to ask for.
func (g *laneGuard) begin(it *runItem) bool {
	if g.whole {
		return false
	}
	w := &it.watch
	w.turn.Store(turnOver)
	until, state := g.leases.release(&it.lease)
	if until == 0 {
		until = w.until
	}
	g.mu.Lock()
	now := g.now()
	if state == leaseRefused && until <= now {
		state = leaseEnds // too late to ask again
	}
	if held := w.held(now); held-w.by > g.waited.longest(now) && now < g.lookAt {
		// The guard had given this one up as stuck, and the others with it. They are
		// not, if this one could wait as long. Their leases may end before the next
		// look, and there is none once a look has found all of them stuck.
		g.arm(now)
	}
	g.waited.note(now, w.held(now), w.by)
	need, refused := g.needs(now, w.by), g.refused != 0
	short := func() bool { return time.Duration(until-now) < need }
	ask := state < leaseEnds && short() && (!refused || now > later(g.refused, lookEvery(w.by)))
	if ask && refused {
		g.refused = now // no other worker asks meanwhile
	}
	g.mu.Unlock()
	w.began = now
	if ask && !g.leases.stopping() {
		until, state, refused = g.extendNow(it, until)
	}
	if !refused && (state == leaseLost || state == leaseEnds && short()) {
		return false
	}
	if until != w.until {
		w.h.relet(w.moved(until))
	}
	return true
}

// needs is how much of its lease, granted for by, a delivery has to have left
// as its handler starts: as much as a worker was busy for with one lately and a
// quarter of the lease more, or the whole lease.
//
// Some drivers settle nothing any more shortly before a lease ends. JetStream's
// does not in the last fifth of a short one, nor NSQ's in the last two seconds.
func (g *laneGuard) needs(now int64, by time.Duration) time.Duration {
	return min(g.took.longest(now)+by/4, by)
}

// extendNow has the driver extend the lease of the delivery in slot it, which
// runs out at until, for the worker that is about to start on it. It reports
// when the lease runs out then, what has become of it (leaseTicket.state), and
// whether the driver refuses every extension.
//
// It asks with a ticket of its own. A look that took its turn at the delivery
// just before the worker came may not have asked yet (extendWaiting), and has to
// find the slot's ticket released: with the delivery in there again it asked as
// well, and its call went on under the handler.
func (g *laneGuard) extendNow(it *runItem, until int64) (_ int64, state int32, refused bool) {
	t, w := new(leaseTicket), &it.watch
	t.mu.Lock()
	t.fill(w.h, w.gen, w.by, until)
	t.mu.Unlock()
	_, err := g.leases.extend(t, false)
	until, state = g.leases.release(t)
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case err == nil:
		g.refused = 0
	case g.leases.refusesAll(err):
		g.refused = max(g.now(), 1)
	}
	return until, state, g.refused != 0
}

// finished notes how long the worker was busy with the delivery in slot it,
// which it is done with, when the guard has looked since it started. Anything
// shorter than lookEvery makes no difference to what the next one needs.
func (g *laneGuard) finished(it *runItem) {
	w := &it.watch
	if w.h == nil || g.whole || g.stale.Load() <= w.began {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	g.took.note(now, time.Duration(now-w.began), w.by)
}

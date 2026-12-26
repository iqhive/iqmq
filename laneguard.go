package iqmq

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqmq/internal/dispatch"
)

// laneGuard keeps the leases of the deliveries a run holds for as long as the
// run needs them.
//
// A run fetches ahead of its workers, up to its in-flight bound. What it has
// fetched waits on its lanes, each delivery behind the ones before it, as the
// broker counts their leases down, and nothing read those leases. Once the
// deliveries held times what their handlers took came to more than a lease,
// every delivery a worker came to had lost its own: the handler was called, the
// broker refused the settlement and handed the message out again behind the
// others, and the run did not get any further.
//
// Where the driver can extend a lease, the lease scheduler extends those of the
// deliveries the run has admitted: the ones queued on a lane and the ones the
// fetch loop holds until a full lane has room. By default it does so until a
// worker starts on the delivery (tend, begin). From then on the handler has what
// is left of the lease, so a message whose handler hangs goes to another
// consumer after one lease, as it always did. A run under WithLeaseExtension,
// and an ordered one, keep the lease until they are done with the delivery
// (look).
//
// An ordered run has a lane to keep in order as well. It is held while a strict
// retry or a postponement waits on it, and the deliveries queued behind wait
// with it. A few backoffs well inside the lease, a few slow handlers in a row or
// one long cooldown together outlasted their leases, and the broker handed the
// deliveries to another consumer, which handled a later message of a key before
// an earlier one, while this run went on to handle them all again. Where the
// driver cannot extend a lease, or refuses, the lane is held for part of what is
// left of the earliest such lease on it (spare). The message it was held for
// then goes back to the broker, and with it, at once and in their order, the
// later ones of its key that the run has (runner.holdLane, runner.sendBack).
// The lane remembers them, because the broker may have sent more of that key by
// then (overtakes).
//
// A run whose consumer may not extend its leases, though the driver can, gives
// nothing back for a lease that is over or would be. It handles what it holds,
// late, and an ordered one out of its order. Going back costs a message one of
// the attempts its broker counts, with no handler called, and in such a run that
// would happen to whatever waits for longer than a lease. A broker that allows a
// few attempts would drop messages that no handler has seen
// (leaseScheduler.refusesAll, leaseScheduler.mayNotExtend). For the same reason
// its lanes take fewer messages to wait there (takeRoom).
//
// Nearly every delivery is settled long before its lease needs anything. Of
// such a one the guard only makes a note in its slot (admit), under one lock
// for the whole fetch, and the note goes as the slot does (runFree.put): no
// timer, no allocation and no lock of its own. The lease scheduler's one
// goroutine, on its one timer, looks through the slots when that is due, and
// only a delivery still in its slot by then costs more.
//
// A run whose deliveries have no lease is never held up by any of this: its
// slots carry no note, and the scheduler never looks. A lane of an ordered one
// goes back only as the run stops (runner.turnedAway).
type laneGuard struct {
	guardMode
	leases *leaseScheduler
	lanes  *lanes
	free   *runFree
	// slots is every admission slot of the run. takeOff exchanges some of
	// them, under mu and the free list's.
	slots []*runItem
	// held is the lanes' own state, by lane, and back how many messages
	// their lists of what they gave back hold between them.
	held []guardedLane
	back atomic.Int64
	// trust is how many more times a delivery whose count is no higher than the
	// one its like went back with is taken for another message (find). One that
	// goes back itself is asked about twice. It is zero until the broker has
	// shown that it counts (early).
	trust atomic.Int64

	// looker is the scheduler's ticket for the next look.
	looker leaseTicket
	// stale is a time that whatever the driver received before it may have
	// waited for longer than lookEvery since. It is for a run that keeps only
	// what waits (fresh, tend).
	stale atomic.Int64

	// mu guards lookAt, which is when that look is due and math.MaxInt64
	// while none is, admitted, which counts the deliveries noted, the notes
	// (laneWatch), and what follows.
	mu       sync.Mutex
	lookAt   int64
	admitted uint64
	// The rest is for a run that keeps only what waits. waited is how long its
	// deliveries had to wait for a worker lately, and took how long a worker was
	// busy with one. refused is when the driver was last asked for an extension
	// while it grants none (leaseScheduler.refusesAll), and zero while it does,
	// and from is the slot after that of the delivery it was asked about.
	waited, took recent
	refused      int64
	from         int
	// The rest is for RunBatch (batchEnded). most is how many messages it puts in a
	// batch at the most, and zero while that is as many as a fetch brings. largest is
	// how many one fetch has brought at the most so far, and no batch gets more. each is
	// how long the handler took for each message of a full batch lately. fit is how many
	// messages such a batch had that was in time, and late when one with more than that
	// last took too long.
	most, largest atomic.Int64
	each          recent
	fit           int
	late          int64
}

// guardMode is what a lane guard is to do for its run.
type guardMode struct {
	// ordered reports that the run keeps an order on its lanes
	// (OrderingStrict, OrderingStopOnFailure).
	ordered bool
	// whole reports that the run keeps a lease until it is done with the
	// delivery, and not only until a worker starts on it: an ordered run does,
	// and one under WithLeaseExtension.
	whole bool
	// extends reports that the driver can extend a lease. Where it cannot, only
	// an ordered run has a guard.
	extends bool
	// manual reports that a handler may keep its delivery once the run has
	// let it go (SettlementManual).
	manual bool
	// dropsAt is after how many deliveries the broker drops a message, and zero
	// when it does not (settlement.Dropper).
	dropsAt int
}

// guardedLane is what the guard keeps for one lane. put is for the fetch loop
// alone, and back, gave and place are for the worker of an ordered run's lane.
type guardedLane struct {
	// put is how many deliveries the fetch loop has brought to the lane, a batch
	// counting as one, and came how many of them the lane's worker has come to.
	// waits says that the fetch loop waits for the lane to have fewer, and room
	// wakes it (takeRoom).
	put   uint64
	came  atomic.Uint64
	waits atomic.Bool
	room  chan struct{}
	// has is how many messages RunBatch has on the lane, from when it puts them there
	// until their slots go back. inHand is those that the lane's worker has come to but
	// not put in a batch, because the next ones may go with them, and free the slots of
	// the batch before, when they are to go back with those of the next one
	// (handleInHand).
	has          atomic.Int64
	inHand, free []*runItem
	// back is the messages the lane gave back while later ones of their keys
	// may still come down it ahead of them, those of one key in the order of
	// that key, and gave counts what it ever gave back. place is where in back
	// the message that the worker came to last belongs, should it go back.
	back  []sentBack
	gave  uint64
	place int
}

// sentBack is a message its lane gave back, or one that the broker will send again
// although its handler is through with it (laneGuard.keepPlace).
type sentBack struct {
	// order is the key or partition the message is ordered by, as the hash the
	// lane is chosen by, and msg tells it from the others of that key
	// (laneGuard.identify).
	order, msg uint64
	// try is which delivery of the message went back, as the broker counts
	// them, and zero when it does not count.
	try uint32
	// handled reports that the message has been handled. It is here for its place
	// in the order alone, and no later one waits for it.
	handled bool
	// nth is which one it was of all the lane gave back, and at when it was
	// with the broker again. over is when its lease was over, which is earlier
	// where the broker had handed the message on before the lane gave it back.
	nth      uint64
	at, over int64
	// last is when the lane last heard of the message: when it went back, or a
	// later one of its key behind it. The lane forgets it a lease after that. A
	// FIFO queue sends none of a group before it has all of them again, and the
	// last may take a lease longer than the first. By then the lane had forgotten
	// the first and remembered the last, so it turned the first away as if it were
	// behind that one, and handled the last ahead of it.
	//
	// passed reports that the broker has sent a later message of the key when it
	// had this one back, which is then with another consumer, or gone. That is the
	// last the lane heard of it, whatever goes back after that. So the list stays
	// short where another consumer takes all that goes back.
	last   int64
	passed bool
}

// laneWatch is what the guard notes in the slot of a delivery with a lease
// before the delivery is offered to its lane. h is nil in a slot with no such
// delivery.
//
// Only whoever has the slot writes it, the fetch loop and then the lane's
// worker, and reads it without a lock. The writes are made under the guard's
// mutex (admit, drop) or the free list's (runFree.put), and whoever goes
// through all the slots reads the notes under both, all but lane, which is for
// those two alone. The look writes turn as well, and the lane's worker where,
// also of a delivery the fetch loop has not offered to the lane yet (takeOff).
//
// h and gen are copies of the delivery's own: a handler or a middleware may
// write to the delivery it is given, and the look reads these meanwhile.
//
// What a run without an order needs of every delivery comes first and fits into
// 64 bytes. The note starts a cache line (runItem.watch), so the fetch loop and
// the worker hand each other that one and no second.
type laneWatch struct {
	h   settlementHandle
	gen uint32
	// turn says whose the lease is: turnOpen, turnTaken or turnOver.
	turn atomic.Uint32
	// received is when the driver received the delivery, on the scheduler's
	// clock, and began when a worker started on it, in a run that keeps only
	// what waits. began is that worker's alone.
	received int64
	began    int64
	// lane is the lane the delivery counts for, or the batch that it leads,
	// until the lane's worker comes to it (takeRoom, cameTo).
	lane *guardedLane
	// where is where the delivery is: onLane, inPark or wentBack.
	where uint8
	// lost reports that the delivery is to go back while the rest of its batch
	// is handled (runner.beginBatch).
	lost bool
	// last reports that the broker drops the message after this delivery. Nobody
	// else gets it then, so the run keeps it for its handler.
	last bool
	// ordered reports that the delivery is ordered against the others whose
	// route has the same key: it has a key of its own, or a partition under
	// OrderingByPartition. It, route and seq are an ordered run's.
	ordered bool
	// route leads to the delivery's lane, and seq is its place in the order
	// the run admitted its deliveries in.
	route dispatch.Route
	seq   uint64
	// by is the length of the lease the driver granted, and until when that
	// lease runs out, on the scheduler's clock. again is when a look may ask for
	// it once more if the driver refused to extend it the last time (due).
	by           time.Duration
	until, again int64
	// fetched is when the run fetched it, on the scheduler's clock (held).
	fetched int64
}

// The states of a noted delivery's lease (laneWatch.turn).
const (
	// turnOpen is a lease whose extension is not due yet.
	turnOpen uint32 = iota
	// turnTaken is one the guard has taken its turn at, so that the slot's
	// ticket says what has become of it (takeTurn).
	turnTaken
	// turnOver is one whose delivery a worker has started on, in a run that
	// keeps only what waits. Nothing extends it any more.
	turnOver
)

// The places of a noted delivery (laneWatch.where).
const (
	// onLane is a delivery on its lane, or on its way there.
	onLane uint8 = iota
	// inPark is one that has left its lane for the park (leaveLane).
	inPark
	// wentBack is one the lane's worker has given back to the broker, or is
	// about to (takeOff). Whoever comes to it afterwards leaves it alone.
	wentBack
)

// The states of a leaseTicket.
const (
	// leaseNone is a ticket that is not in use.
	leaseNone int32 = iota
	// leaseKept is a lease the scheduler extends.
	leaseKept
	// leaseRefused is a lease of a run that keeps only what waits, whose last
	// extension failed for a reason that goes for the others as well
	// (leaseScheduler.refusesAll). It is asked for again while the lease runs
	// (laneGuard.waits, laneGuard.due).
	leaseRefused
	// leaseEnds is a lease nothing extends any more, or ever did.
	leaseEnds
	// leaseLost is a lease the driver said was over when it was asked to
	// extend it.
	leaseLost
)

// onItsWay is how long after a message went back to the broker another of its
// key may still arrive that the broker had sent before it knew.
const onItsWay = time.Second

// newLaneGuard builds the guard of a run over its lanes and its slots, all of
// which are on the free list still.
func newLaneGuard(leases *leaseScheduler, l *lanes, free *runFree, mode guardMode) *laneGuard {
	l.nameLanes()
	g := &laneGuard{
		guardMode: mode,
		leases:    leases,
		lanes:     l,
		free:      free,
		slots:     slices.Clone(free.ring),
		held:      make([]guardedLane, len(l.inTurn)),
		lookAt:    math.MaxInt64,
	}
	for i := range g.held {
		g.held[i].room = make(chan struct{}, 1)
	}
	g.looker.look = g.look
	if !g.whole {
		g.looker.look = g.tend
	}
	return g
}

// admit notes the leases of one fetch's deliveries in their slots. It takes the
// whole fetch before the first of them is offered to its lane, because the loop
// may wait there for room on a full lane, with the rest of the fetch still in
// its hands. They have been moved into their slots by then, because a worker may
// read one that is still there (takeOff).
//
// The clock is read once per fetch, and only for one that has a lease. A
// driver's stamps are read against that reading, for the reason
// leaseScheduler.sinceNow gives. A lease that is over by then was stamped on
// another clock or waited too long in the driver, and a run that went by the
// stamp would give back every delivery it was ever handed. One the driver can
// extend has its turn at once when that is due, and until the driver has
// answered it is taken to have as much left as any other whose turn has come.
// One it cannot extend is taken to begin now.
func (g *laneGuard) admit(slots []*runItem) {
	for i, it := range slots {
		if _, expires := it.d.handle.lease(); !expires.IsZero() {
			g.note(slots[i:])
			return
		}
	}
}

// note is admit for the deliveries of a fetch from the first with a lease on.
// Those that came together mostly have the same stamps, which are worked out
// once for all of them.
func (g *laneGuard) note(slots []*runItem) {
	s := g.leases
	fetched := s.clock.Now()
	now := s.at(fetched)
	earliest := int64(math.MaxInt64)
	var stamped, expired time.Time
	var by time.Duration
	var received, until int64
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, it := range slots {
		d := &it.d
		since, expires := d.handle.lease()
		if expires.IsZero() {
			continue
		}
		if since != stamped || expires != expired {
			stamped, expired = since, expires
			if since.IsZero() {
				since = fetched
			}
			if by = expires.Sub(since); by <= 0 {
				by = s.fallback
			}
			received = now + min(int64(since.Sub(fetched)), 0)
			until = later(received, by)
			switch {
			case g.extends:
				until = max(until, later(now, s.notice(by)))
			case until <= now:
				until = later(now, by)
			}
			earliest = min(earliest, g.turn(by, until))
			if !g.whole {
				earliest = min(earliest, later(now, lookEvery(by)))
				if now-received > int64(lookEvery(by)) {
					// It waited in the driver.
					g.stale.Store(now)
				}
			}
		}
		w := &it.watch
		w.h, w.gen, w.where, w.lost = d.handle, d.gen, onLane, false
		w.by, w.received, w.until, w.fetched = by, received, until, now
		w.last = g.drops(d)
		if g.ordered {
			g.admitted++
			w.seq = g.admitted
			w.route, w.ordered = g.lanes.place(d)
		}
		// Every copy of the delivery says so, until an extension is refused
		// or the run lets the delivery go (Delivery.LeaseKept).
		d.leaseKept = g.extends && g.whole
		if w.turn.Load() != turnOpen {
			w.turn.Store(turnOpen)
		}
	}
	if earliest < g.lookAt {
		g.arm(earliest)
	}
}

// drops reports whether the broker drops the message of d, which no handler has been
// given yet, unless it is settled (guardMode.dropsAt).
func (g *laneGuard) drops(d *Delivery) bool { return g.dropsAt > 0 && d.Attempt >= g.dropsAt }

// takeRoom has the fetch loop wait, in a run that may not extend its leases,
// until the lane that route leads to has room for the delivery in slot it, or for
// the batch that one leads, or until ctx is done. It returns the route to submit
// it with, which names the lane where route does not.
//
// Nothing keeps the leases of what waits on a lane of such a run, and each
// message that waits there for longer than its own costs an attempt. A lane that
// takes all the run can hold has that many of them wait behind one that failed or
// takes long. So this one takes no more than a lane of a run that keeps no leases
// (laneCapacity), and the rest stays with the broker. What was on the lane before
// the run found out counts as well. There can be more of that, and then the lane
// takes nothing until it has come down.
//
// The lane's worker makes room as it comes to a message (cameTo), or to where
// one was that has gone back since (gone). It comes to all that was put on the
// lane, so the loop does not wait for ever.
//
// A message with no lease needs no room. Every batch takes some, for its worker to
// know the lane (handleGroup).
func (g *laneGuard) takeRoom(ctx context.Context, it *runItem, route dispatch.Route) (dispatch.Route, error) {
	w := &it.watch
	if w.h == nil && it.group == nil {
		return route, nil
	}
	if !route.Keyed {
		route = g.lanes.next()
	}
	lane := &g.held[g.lanes.pool.Route(route)]
	w.lane = lane
	lane.put++
	if !g.leases.mayNotExtend() {
		return route, nil
	}
	most := uint64(laneCapacity(len(g.held), len(g.slots), 0))
	lane.waits.Store(true)
	defer lane.waits.Store(false)
	for lane.put-lane.came.Load() > most {
		select {
		case <-lane.room:
		case <-ctx.Done():
			return route, ctx.Err()
		}
	}
	return route, nil
}

// cameTo has the lane's worker count the delivery in slot it, or the batch that
// one leads, as one the lane holds no more, and wake the fetch loop if that waits
// for it (takeRoom). It returns the lane, or nil for a message with no lease.
func (g *laneGuard) cameTo(it *runItem) *guardedLane {
	lane := it.watch.lane
	if lane == nil {
		return nil
	}
	it.watch.lane = nil
	lane.came.Add(1)
	if lane.waits.Load() {
		select {
		case lane.room <- struct{}{}:
		default:
		}
	}
	return lane
}

// turn is when the guard's turn at a delivery comes: a lead before its lease,
// granted for by, runs out at until, when an extension of it is due.
func (g *laneGuard) turn(by time.Duration, until int64) int64 {
	return until - int64(g.leases.notice(by))
}

// later is d after t, or the last moment there is when that is past it. d is
// not negative.
func later(t int64, d time.Duration) int64 {
	if sum := t + int64(d); sum >= t {
		return sum
	}
	return math.MaxInt64
}

// arm has the scheduler look through the slots at turn. The caller holds mu.
func (g *laneGuard) arm(turn int64) {
	g.lookAt = turn
	s := g.leases
	s.mu.Lock()
	s.sched.Cancel(&g.looker.entry)
	rearm := s.addLocked(&g.looker, turn)
	s.mu.Unlock()
	if rearm {
		s.signal()
	}
}

// look takes the turn of every delivery whose turn has come or comes within an
// eighth of its lease, and has the scheduler look again when the next one's
// does. That eighth is what keeps a run that received its deliveries one after
// another from going through all of its slots once for each of them. It runs on
// one of the scheduler's goroutines, and one look at a time. A run that keeps
// only what waits has a look of its own (tend).
//
// It holds the free list's lock, so no slot is given up during the pass. A
// delivery that is settled, or being settled, needs no extension: the driver
// would refuse one, and every handler that acknowledges early and works on
// would count a failed extension. A settlement that fails leaves the delivery
// with the run, so the look comes back to one that has not succeeded.
func (g *laneGuard) look() {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	next := int64(math.MaxInt64)
	g.free.mu.Lock()
	for _, it := range g.slots {
		w := &it.watch
		if w.h == nil || w.turn.Load() != turnOpen || w.where == wentBack {
			continue
		}
		soon := now + int64(w.by/8)
		switch turn := g.turn(w.by, w.until); {
		case turn > soon:
			next = min(next, turn)
		case w.h.active(w.gen):
			g.takeTurn(it)
		case !w.h.settled(w.gen):
			next = min(next, soon)
		}
	}
	g.free.mu.Unlock()
	g.lookAt = math.MaxInt64
	if next < g.lookAt {
		g.arm(next)
	}
}

// takeTurn hands the lease of the delivery in slot it to the scheduler, to
// extend from its turn on, or, where the driver extends none, marks it as one
// that runs out. In a run that keeps only what waits it is for the caller to
// have the lease extended. It reports false, and does nothing, when the turn is
// not open. The caller holds mu, and has the slot or keeps it from being given
// up (look).
//
// The turn is taken under the ticket's mutex, so that whoever finds it taken and
// then releases the ticket finds the delivery in it (leaseScheduler.release).
func (g *laneGuard) takeTurn(it *runItem) bool {
	t, w := &it.lease, &it.watch
	t.mu.Lock()
	defer t.mu.Unlock()
	if !w.turn.CompareAndSwap(turnOpen, turnTaken) {
		return false
	}
	if !g.extends {
		t.state.Store(leaseEnds)
		return true
	}
	t.fill(w.h, w.gen, w.by, w.until)
	if g.whole {
		g.leases.add(t, g.turn(w.by, w.until))
	}
	return true
}

// drop ends the guard's part in the delivery in slot it before the delivery
// goes back to the broker: once it returns, no extension of the lease is in
// flight and none will be asked for. It may be called more than once. It
// reports false, and does nothing, for a delivery its lane's worker is giving
// back (takeOff): the slot is that worker's.
func (g *laneGuard) drop(it *runItem) bool {
	h := it.watch.h
	if h == nil {
		return true
	}
	g.mu.Lock()
	if it.watch.where == wentBack {
		g.mu.Unlock()
		return false
	}
	it.watch.h = nil
	g.mu.Unlock()
	g.letGo(it, h)
	return true
}

// letGo stops extending the lease of the delivery in slot it, whose handle is
// h, or nil when it has no lease. It is all there is to do for a delivery its
// worker is done with, on the path every delivery takes: a look may still take
// the turn of one that nobody settled, and the free list then refuses the slot
// (runFree.put). In a run that keeps only what waits there is nothing left to do
// by then (begin).
//
// A delivery its handler kept under SettlementManual stops saying that its
// lease is kept (Delivery.LeaseKept).
func (g *laneGuard) letGo(it *runItem, h settlementHandle) {
	w := &it.watch
	switch turn := w.turn.Load(); {
	case h == nil || turn == turnOver:
	case !g.whole:
		w.turn.Store(turnOver)
		g.leases.release(&it.lease)
	case turn == turnTaken:
		g.leases.release(&it.lease)
		w.turn.Store(turnOpen)
	case g.extends && g.manual:
		h.unkeep(w.gen)
	}
}

// leaveLane takes the delivery in slot it off its lane, for the park to hold.
// Its turn is taken now if it has not come, so that a refused extension can
// wake the park (leaseTicket.wakeOnRefusal). In a run that keeps only what waits
// there is none to come.
func (g *laneGuard) leaveLane(it *runItem) {
	if it.watch.h == nil || !g.whole {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.takeTurn(it)
	it.watch.where = inPark
}

// holdOn has the scheduler extend the lease of the delivery in slot it from now
// on, whose worker is to hold it for longer, and returns the channel a refusal
// is signalled on. The channel is nil when the run does not keep that lease.
func (g *laneGuard) holdOn(it *runItem) <-chan struct{} {
	if it.watch.h == nil || !g.whole {
		return nil
	}
	refused := it.lease.refusals()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.takeTurn(it)
	return refused
}

// spare is how much longer the lane may be held whose worker has the delivery
// in slot it, as far as the guard knows now, and math.MaxInt64 when no lease
// limits it. None does in a run that may not extend its leases, nor for a message
// that the broker drops if it goes back (laneWatch.last).
//
// Where the driver extends no lease, that is half of what is left of the held
// delivery's own, and the handlers that run afterwards have the other half.
// Such a driver grants every delivery the same length, and a lane takes them
// in the order they were received, so none on it ends sooner.
//
// Where it does, the lane may be held until half a notice before the earliest
// end of a lease on it (leaseScheduler.notice). An extension is asked for a
// whole notice before the end and its call has half of that
// (leaseScheduler.patience), so a lease that has not been moved by then is one
// the driver refused to extend, or gave no answer for in time. The worker asks
// again at that moment, and most often finds that it has been moved. A lease
// that ran out behind the held delivery does not count: that message is with
// the broker, and giving the lane back would not bring it back.
func (g *laneGuard) spare(it *runItem) time.Duration {
	if it.watch.h == nil || it.watch.last || g.leases.mayNotExtend() {
		return math.MaxInt64
	}
	now := g.now()
	if !g.extends {
		return time.Duration(it.watch.until-now) / 2
	}
	lane := g.lanes.pool.Route(it.watch.route)
	spare := time.Duration(math.MaxInt64)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.free.mu.Lock()
	defer g.free.mu.Unlock()
	for _, o := range g.slots {
		w := &o.watch
		if w.h == nil || w.last || w.where != onLane || g.lanes.pool.Route(w.route) != lane {
			continue
		}
		if until := g.until(o); until > now || o == it {
			spare = min(spare, time.Duration(until-now)-g.leases.notice(w.by)/2)
		}
	}
	return spare
}

// takenOff is a delivery taken off its lane: the slot it is in, and the one
// that takes the place of that slot in the run.
type takenOff struct{ it, instead *runItem }

// takeOff takes the delivery in slot it, which its lane's worker has come to,
// off the lane, for the worker to give back. With later, it takes the later
// ones of its key that the run has as well, on the lane or in the fetch loop's
// hands still, but for those the broker would drop (laneWatch.last). It returns
// them in the order the run admitted them.
//
// From then on nobody else handles those deliveries or gives them back. Their
// leases are kept, where the driver can, until the worker has come to each
// (letGo), because giving back one of them may take a while.
//
// The slot of a later one is still queued on the lane, or about to be, and
// cannot be filled again until the worker has come to it there, maybe after
// another long wait. A new one is put in its place, with an allocation for each
// message given back like this. Without it the run had fewer slots than the
// broker had credit for, and what the driver received meanwhile lost its lease
// where the guard could not see it.
func (g *laneGuard) takeOff(it *runItem, later bool) []takenOff {
	w := &it.watch
	off := []takenOff{{it: it}}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.free.mu.Lock()
	defer g.free.mu.Unlock()
	w.where = wentBack
	if !later || !w.ordered {
		return off
	}
	for i, o := range g.slots {
		ow := &o.watch
		if ow.h == nil || ow.last || ow.where != onLane || !ow.ordered || ow.route.Key != w.route.Key {
			continue
		}
		ow.where = wentBack
		if g.extends {
			g.takeTurn(o)
		}
		g.slots[i] = &runItem{}
		off = append(off, takenOff{it: o, instead: g.slots[i]})
	}
	slices.SortFunc(off[1:], func(a, b takenOff) int { return cmp.Compare(a.it.watch.seq, b.it.watch.seq) })
	return off
}

// adopt makes the note of a delivery that has no lease, which admit leaves out,
// for the lane's worker once the run is stopping. Whatever a lane still holds
// by then was received before any of it went back, so none of it is a message
// that went back and came again (early). The note is the worker's alone: nobody
// else reads one with no handle.
func (g *laneGuard) adopt(it *runItem) {
	w := &it.watch
	w.route = g.lanes.route(&it.d)
	w.ordered = w.route.Keyed
	w.last = g.drops(&it.d)
	w.by, w.received, w.until = 0, math.MinInt64, 0
	if w.ordered {
		g.held[g.lanes.pool.Route(w.route)].place = 0
	}
}

// gone reports that the delivery in slot it has been given back already, by the
// worker that comes to it now, and that the slot is out of use (takeOff).
func (g *laneGuard) gone(it *runItem) bool {
	return it.watch.h != nil && it.watch.where == wentBack
}

// identify tells the message in slot it from the others of its key, by its ID
// and its body: not every publisher gives a message an ID, or one of its own.
// Two that are alike in both are told apart by the count of their deliveries
// (find), and where the broker does not count, only an ID would do that
// (PublisherConfig.AutoID). It has to be asked before the message goes back,
// because under ConsumerConfig.BufferReuse the driver may use its storage again
// after that.
func (g *laneGuard) identify(it *runItem) uint64 {
	m := &it.received
	return g.lanes.hashKey(g.lanes.hashKey(laneSeed, []byte(m.ID)), m.Body)
}

// remember notes that the message in slot it went back as went says. One that is
// first, which is one the lane had come to and could have handled, goes before all
// the others of its key, but for those that have been handled and may come again
// before it: the lane has forgotten what it knew of it (overtakes). One the lane
// gave back before keeps its place in the order of the key, and any other goes
// behind them all.
func (g *laneGuard) remember(it *runItem, went sentBack, first bool) {
	w := &it.watch
	if !w.ordered {
		return
	}
	l := &g.held[g.lanes.pool.Route(w.route)]
	l.gave++
	went.order, went.nth, went.last = w.route.Key, l.gave, went.at
	at := -1
	if !first {
		at, _ = g.find(l, w, went.msg, went.try)
	}
	if at >= 0 {
		went.handled = l.back[at].handled
		l.back[at] = went
	} else {
		if at = len(l.back); first {
			at = min(at, l.place)
		}
		l.back = slices.Insert(l.back, at, went)
		g.back.Add(1)
	}
	for i := range l.back[:at] {
		if b := &l.back[i]; w.follows(*b) && !b.passed {
			b.last = max(b.last, went.at)
		}
	}
}

// keepPlace notes the message in slot it, which its handler is through with, if
// nobody could settle it: its lease was over, say, or the broker did not answer
// the acknowledgement. It comes again then, once its lease is over at the latest.
//
// The lane used to know nothing of it. When the later ones of its key had gone
// back meanwhile, because their leases were over as well, it came as one that the
// lane did not know, and was turned away as if it were behind them. The lane had
// their order wrong from then on. Now it has the place of the message, and turns
// nobody away for it: later ones whose leases still run are handled meanwhile, as
// this one has been.
//
// The delivery is not settled, so its message is still the run's to read.
func (g *laneGuard) keepPlace(it *runItem) {
	w := &it.watch
	if w.h == nil || w.where == wentBack || w.h.settled(w.gen) || w.h.active(w.gen) {
		return
	}
	at := g.until(it)
	if w.h.lost(w.gen) {
		at = min(at, g.now())
	}
	g.remember(it, sentBack{msg: g.identify(it), try: it.d.Info().Attempt, handled: true, at: at, over: at}, true)
}

// find is where in the back of l the message msg is whose try-th delivery w
// notes, and -1 when it is not there. It reports, too, whether that delivery has
// come with a higher count than the one that went back, and since then.
//
// Messages of one key may be alike in all that identify looks at, and then the
// broker's count tells them apart. One that went back comes again with a higher
// count, and a delivery whose count is no higher is of another message.
//
// Not every broker counts. For some that do not, the driver says 1 every time,
// or what a message was sent with. To take each of those for another message
// would have the messages of a key turn one another away without end. So until
// one has come again with a higher count, one whose count is no higher is taken
// for the one that went back if it was received once the lease of that was over,
// and for another only if it was received before. The same holds again once more
// of them have come than can have been on their way when their like went back, in
// a row since the last one with a higher count (trust, which early gives) or
// with none of them handled (alike).
func (g *laneGuard) find(l *guardedLane, w *laneWatch, msg uint64, try uint32) (at int, counts bool) {
	onTheirWay := 2 * len(g.slots)
	came, alike := -1, 0
	for i, b := range l.back {
		switch {
		case b.order != w.route.Key || b.msg != msg:
			continue
		case try == 0:
			return i, false
		case b.try < try:
			return i, b.try > 0 && w.received >= b.at
		case came < 0 && w.received >= b.over:
			came = i
		}
		alike++
	}
	if came >= 0 && g.trust.Load() > 0 && alike < onTheirWay {
		g.trust.Add(-1)
		return -1, false
	}
	return came, false
}

// asks reports whether there is anything to decide about the delivery a lane's
// worker has come to: whether its lease has run out on the lane (overdue), and
// whether it would overtake one that went back (early). A worker asks this of
// every delivery, so the common answer costs it two loads.
func (g *laneGuard) asks(it *runItem) bool {
	return it.watch.turn.Load() == turnTaken || g.back.Load() != 0
}

// overdue reports whether the delivery in slot it is to go back because its
// lease has run out as far as the run knows. The broker has handed the message
// on by then. A run that may not extend its leases handles it all the same, and
// so does any run if the broker has dropped the message instead.
func (g *laneGuard) overdue(it *runItem) bool {
	return it.watch.turn.Load() == turnTaken && g.until(it) <= g.now() && !it.watch.last && !g.leases.mayNotExtend()
}

// early reports whether the delivery in slot it is to go back unhandled because
// one that its lane gave back may still come and is ahead of it in the order of
// its key (overtakes).
//
// One that is not, and has come again with a higher count, shows that the broker
// counts (find). One that goes back shows nothing: where the counts of messages
// that are alike never change and differ, they would have the lane turn one
// another away for as long as each of them seemed to.
func (g *laneGuard) early(it *runItem) bool {
	w := &it.watch
	l := &g.held[g.lanes.pool.Route(w.route)]
	n := len(l.back)
	if n == 0 {
		return false
	}
	own, counts := -1, false
	if w.h != nil && slices.ContainsFunc(l.back, w.follows) {
		own, counts = g.find(l, w, g.identify(it), it.d.Info().Attempt)
	}
	early := l.overtakes(w, own)
	if counts && !early {
		g.trust.Store(int64(2 * len(g.slots)))
	}
	g.back.Add(int64(len(l.back) - n))
	return early
}

// overtakes reports whether handling the delivery that w notes, whose message
// is at own in back (find), would put it ahead of a message of its key that the
// lane gave back and that may still come. The last delivery of a message is handled
// all the same, because the broker would drop one that went back.
//
// Of those that went back only the ones ahead of it in the order of its key
// matter, which is all of them for a message that has not gone back itself. None
// that has been handled does (keepPlace). One of them may still come if the broker
// sent this delivery without knowing that it had that one back. It did know when
// this message went back after that one and has come again since. A broker that
// keeps an order sends the earlier one first, so that one has gone to another
// consumer, or was dropped, and the lane goes on without it. The broker is taken to
// have known, too, when that one went back more than onItsWay before this delivery
// was received.
//
// One gap is left. When the lease of this message ran out at the broker before
// it went back, its next delivery may have been on its way by then. Received
// after that all the same, it is taken for one the broker sent knowing of both,
// and handled ahead of one that is still to come. It takes a lease nobody
// extended and a return within one network delay of its end.
//
// A message is therefore turned away at most once for each time that one ahead
// of it goes back, however long the lane would have to wait for that one. Each
// time uses up one of the attempts a broker counts, and some brokers drop a
// message after a number of them.
//
// Once a delivery is to be handled, the lane forgets its message, and the
// others of its key as well if the broker had back all those behind it: the
// ones that still come are sent in the broker's order. Otherwise it goes on
// remembering them, because a message it does not know counts as behind all
// that it does. That goes for those ahead of this delivery too. The lane has
// them in the order it received them, and after a lost connection the broker
// sends the earlier ones again, behind later ones that the run still has.
//
// It forgets in any case what it has not heard of for a lease (sentBack.last):
// nothing that was received before then can still be on the lane.
func (l *guardedLane) overtakes(w *laneWatch, own int) bool {
	known := uint64(0)
	if own < 0 {
		own = len(l.back)
	} else if b := l.back[own]; w.received >= b.at {
		known = b.nth
	}
	old := func(b sentBack) bool { return w.received > later(b.last, max(w.by, onItsWay)) }
	ahead := false  // whether one that is ahead of it may still come
	behind := false // whether the broker may not have had back one that is behind it
	for i := range l.back {
		b := &l.back[i]
		switch {
		case i == own || !w.follows(*b) || old(*b):
		case i > own:
			behind = behind || b.nth > known
		case b.nth > known && w.received <= later(b.at, onItsWay):
			ahead = ahead || !b.handled
		case !b.passed:
			b.passed, b.last = true, max(b.last, w.received)
		}
	}
	left := l.back[:0]
	l.place = 0
	for i, b := range l.back {
		forget := old(b)
		if w.follows(b) && !ahead {
			forget = forget || i == own || !behind && (i > own || b.passed)
		}
		if forget {
			continue
		}
		left = append(left, b)
		if w.follows(b) && i < own && !b.passed {
			l.place = len(left)
		}
	}
	l.back = left
	return ahead && !w.last
}

// follows reports whether the delivery is ordered by the same key as b.
func (w *laneWatch) follows(b sentBack) bool { return w.ordered && w.route.Key == b.order }

// until is when the lease of the delivery in slot it runs out as far as the
// run knows: the end the driver gave it, until an extension moved it or was
// told that it was over (leaseTicket.until).
func (g *laneGuard) until(it *runItem) int64 {
	if until := it.lease.until.Load(); until != 0 {
		return until
	}
	return it.watch.until
}

// leaseEnd is until as a time, for a delivery whose driver said its lease ends
// at granted.
func (g *laneGuard) leaseEnd(it *runItem, granted time.Time) time.Time {
	if it.watch.h == nil {
		return granted
	}
	return g.leases.origin.Add(time.Duration(g.until(it)))
}

// now is the scheduler's clock.
func (g *laneGuard) now() int64 { return g.leases.at(g.leases.clock.Now()) }

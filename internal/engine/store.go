package engine

import (
	"cmp"
	"slices"
	"sync/atomic"

	"github.com/iqhive/iqmq/internal/timer"
)

// partitionStore is where the records of one subscription-partition wait
// between admission and delivery: the ready set a consumer claims from and
// the delayed set that is still holding records back until their due time
// (the specification A).
//
// What the Arch family varies is only this. The in-flight list, the
// settlement cells, the capacity accounting, the statistics and the wait
// strategy live in the lane and are the same for every architecture, so a new
// architecture is one file and cannot change the meaning of an
// acknowledgement.
//
// # Locking
//
// A store guards its own structures. The lane mutex may be held across a call
// into the store — the expiry and close paths do exactly that — so a store
// must never call back into its lane while holding a lock of its own.
type partitionStore[P any] interface {
	// Publish admits rec: ready when at is not after now, delayed until at
	// otherwise. Capacity is already reserved.
	Publish(rec *record[P], at, now int64)
	// Claim removes up to len(dst) records that are due at now, writes an
	// envelope for each into dst and returns how many it wrote. The
	// envelopes are not leased: the lane does that.
	Claim(now int64, dst []*Envelope[P]) int
	// Requeue returns a claimed envelope to the store, ready when at is not
	// after now and delayed until at otherwise.
	Requeue(e *Envelope[P], at, now int64)
	// Settle releases what the store holds for an envelope that has reached
	// a terminal state, which for a shared architecture is the reference
	// that keeps the record's slot alive. It is called once per envelope
	// that leaves through Claim.
	Settle(e *Envelope[P])
	// Depth reports the records the store holds, split into the ones a
	// consumer could claim now and the ones waiting for their due time. It
	// is exact while the lane is quiescent, which is the condition every
	// invariant check runs under.
	Depth(now int64) (ready, delayed int)
	// DropOldest removes the oldest record the store holds — ready before
	// delayed — and returns its envelope for the lane to drop. It reports
	// false when the store holds nothing, which is what makes the DropSlow
	// policy fail for a subscription whose records are all in flight.
	DropOldest() (*Envelope[P], bool)
	// Drain removes every record the store holds and appends an envelope for
	// each to dst.
	Drain(dst []*Envelope[P]) []*Envelope[P]
	// Promote moves every record whose due time has arrived into the ready
	// set and returns how many came due since the last Promote. The
	// scheduler calls it when a lane's time comes, and wakes the consumers
	// when it reports any. A claim and Depth promote on their own, and the
	// records they move are counted here too, except by a claim that took
	// every one of them: nobody else announces them, and a fetch parked
	// beside one stayed parked.
	Promote(now int64) int
	// Next returns the earliest time at which the store would release a
	// record it cannot release now, or 0 when it holds nothing delayed. While
	// a record a claim or Depth promoted is waiting for Promote to report
	// it, Next is now. The engine scheduler wakes on it.
	Next() int64
	// ExpireTTL removes every record the store holds whose time to live has
	// run out at now, appends an envelope for each to dst and returns the
	// earliest expiry still to come, or 0. The lane calls it only when it
	// knows an expiry is due.
	ExpireTTL(now int64, dst []*Envelope[P]) ([]*Envelope[P], int64)
}

// sortFired orders a promoted batch by due time and, for the records that
// came due together, by publication sequence.
//
// A scheduler kind promises no order within one firing — a wheel fires a
// whole bucket — so without this the order a lane serves its delayed records
// in, and the record a full lane displaces under OverflowDropOldest, would
// depend on the kind rather than on the topology. The cost is
// paid only by the lanes that hold delayed records, and only on the batch
// that came due.
//
// It is called after every Fire whose result order a caller can observe --
// the promotion, the drain a close takes, and the records a time-to-live
// sweep puts back -- which is what makes KindSet.QueueOrdered
// independent and the message contract's strict ordering
// available under every scheduler kind.
func sortFired[P any](fired []*timer.Entry[*Envelope[P]]) {
	if len(fired) < 2 {
		return
	}
	slices.SortFunc(fired, func(a, b *timer.Entry[*Envelope[P]]) int {
		if c := cmp.Compare(a.Value.deadline, b.Value.deadline); c != 0 {
			return c
		}
		return cmp.Compare(a.Value.seq, b.Value.seq)
	})
}

// oldestDelayed empties sched and returns the envelope with the earliest due
// time, together with a scheduler holding the rest, rebuilt at now.
//
// A scheduler kind cannot name an entry without firing it, and firing moves a
// wheel's own clock forward — Scheduler.Fire says now must not decrease — so
// a record armed after a drop that fired at a future time would be due at
// once. The structure is therefore emptied and rebuilt at now from the
// survivors, each at the time its envelope carries, which is exactly where it
// was.
func oldestDelayed[P any](sched timer.Scheduler[*Envelope[P]], now int64,
	scratch []*timer.Entry[*Envelope[P]],
) (timer.Scheduler[*Envelope[P]], []*timer.Entry[*Envelope[P]], *Envelope[P], bool) {
	scratch = sched.Fire(neverExpires, scratch[:0])
	if len(scratch) == 0 {
		return sched, scratch, nil, false
	}
	// The earliest due time, and the earliest publication among the records
	// that share it: a tie broken by the scheduler's own order would make
	// which record a full lane displaces depend on the kind.
	oldest := scratch[0]
	for _, ent := range scratch[1:] {
		switch {
		case ent.Value.deadline < oldest.Value.deadline:
			oldest = ent
		case ent.Value.deadline == oldest.Value.deadline && ent.Value.seq < oldest.Value.seq:
			oldest = ent
		}
	}
	next := sched.Fresh(now)
	for _, ent := range scratch {
		if ent != oldest {
			next.Add(ent, ent.Value.deadline)
		}
	}
	return next, scratch, oldest.Value, true
}

// expireDelayed empties sched, appends the records in it whose time to live
// has run out at now to dst, and returns a structure holding the rest,
// rebuilt at now as oldestDelayed rebuilds one, with how many it holds and the
// earliest expiry among them.
func expireDelayed[P any](sched timer.Scheduler[*Envelope[P]], now int64,
	scratch []*timer.Entry[*Envelope[P]], dst []*Envelope[P],
) (timer.Scheduler[*Envelope[P]], []*timer.Entry[*Envelope[P]], []*Envelope[P], int, int64) {
	scratch = sched.Fire(neverExpires, scratch[:0])
	if len(scratch) == 0 {
		return sched, scratch, dst, 0, 0
	}
	sortFired(scratch)
	rest := sched.Fresh(now)
	kept, next := 0, int64(0)
	for _, ent := range scratch {
		e := ent.Value
		if expired(e, now) {
			dst = append(dst, e)
			continue
		}
		if at := e.rec.expireAt; at > 0 && (next == 0 || at < next) {
			next = at
		}
		rest.Add(ent, e.deadline)
		kept++
	}
	clear(scratch)
	return rest, scratch[:0], dst, kept, next
}

// sweptReady is the head of a lane's ready set: the ready records the last
// time-to-live sweep kept, oldest first, served before the store's own ready
// structure.
//
// The sweep has to take every ready record out of that structure to find the
// expired ones, and it cannot put the others back where they were: a
// publication takes no lock the sweep holds, so one made meanwhile lands in
// the structure first, and survivors put back behind it were delivered after
// a record published after them. Kept here, they stay ahead of it. A claim
// holds the store mutex for as long as the sweep does (persubStore.Claim), so
// it never meets the records out of both.
//
// It is guarded by the store mutex, and n mirrors its length for Depth, which
// looks without it.
type sweptReady[P any] struct {
	n    atomic.Int32
	q    []*Envelope[P]
	head int
}

// take moves up to len(dst) records into dst, oldest first, and returns how
// many. The caller holds the store mutex.
func (f *sweptReady[P]) take(dst []*Envelope[P]) int {
	n := copy(dst, f.q[f.head:])
	if n == 0 {
		return 0
	}
	clear(f.q[f.head : f.head+n])
	f.head += n
	if f.head == len(f.q) {
		f.q, f.head = f.q[:0], 0
	}
	f.n.Store(int32(len(f.q) - f.head))
	return n
}

// drain appends every record to dst, oldest first. The caller holds the store
// mutex.
func (f *sweptReady[P]) drain(dst []*Envelope[P]) []*Envelope[P] {
	dst = append(dst, f.q[f.head:]...)
	clear(f.q)
	f.q, f.head = f.q[:0], 0
	f.n.Store(0)
	return dst
}

// expire appends the records whose time to live has run out at now to dst,
// keeps the rest in their order, and returns the earliest expiry among them.
// The caller holds the store mutex.
func (f *sweptReady[P]) expire(now int64, dst []*Envelope[P]) ([]*Envelope[P], int64) {
	next := int64(0)
	kept := f.q[:0]
	for _, e := range f.q[f.head:] {
		if expired(e, now) {
			dst = append(dst, e)
			continue
		}
		if at := e.rec.expireAt; at > 0 && (next == 0 || at < next) {
			next = at
		}
		kept = append(kept, e)
	}
	clear(f.q[len(kept):])
	f.q, f.head = kept, 0
	f.n.Store(int32(len(f.q)))
	return dst, next
}

// newStore builds the store of one lane: the architecture's own structure,
// wrapped in one ring per priority level when the topic asks for priorities.
func newStore[P any](ln *lane[P], now int64) (partitionStore[P], error) {
	if ln.sub.topic.cfg.Priority {
		return newPriorityStore(ln, now)
	}
	return newBaseStore(ln, now)
}

// newBaseStore builds the store of one lane for the engine's architecture.
func newBaseStore[P any](ln *lane[P], now int64) (partitionStore[P], error) {
	switch ln.sub.eng.kinds.Arch {
	case ChanFanout:
		return newChanStore(ln)
	case LogCursor:
		return newLogStore(ln)
	default:
		// PerSubEnvelopes and FullCopy share the storage: they differ in
		// what a publication puts in it, one shared record or one copy per
		// subscription, which Topic.commit decides.
		return newPersubStore(ln, now)
	}
}

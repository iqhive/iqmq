package engine

import (
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqmq/internal/queue"
	"github.com/iqhive/iqmq/internal/timer"
)

// persubStore is the reference architecture (PerSubEnvelopes, and the storage FullCopy also uses): the ready set is a kind of the queue family
// (the specification) holding one pooled envelope per record, and the delayed set is a kind
// of the scheduler family. Nothing is shared with another subscription,
// so a subscription that stops consuming fills its own lane and no one
// else's.
type persubStore[P any] struct {
	ln    *lane[P]
	ready readyQueue[*Envelope[P]]

	// ndelay mirrors the length of the delayed structure so that Depth,
	// Promote and Next can skip the store mutex when nothing is waiting for
	// its due time.
	ndelay atomic.Int32
	// early counts the records a depth read, or a claim that may have left
	// some behind, promoted on its own, which the scheduler's tick did not
	// see move. Promote reports them, so the tick wakes the consumers for
	// them too (lane.tick).
	early atomic.Int32

	mu      sync.Mutex
	delayed timer.Scheduler[*Envelope[P]]
	fired   []*timer.Entry[*Envelope[P]]
	// swept is the head of the ready set: the ready records the last
	// time-to-live sweep kept, served before the ready queue.
	swept sweptReady[P]
}

func newPersubStore[P any](ln *lane[P], now int64) (*persubStore[P], error) {
	ks := ln.sub.eng.kinds
	qk, qcap := ks.Queue, ln.sub.capMessages
	if qcap <= 0 {
		// Only an explicitly negative CapacityMessages reaches this branch:
		// TopologyConfig.normalise reads a zero capacity as "unset" and
		// gives it DefaultCapacityMessages, so that the engine's zero value
		// is the bounded 65,536-record lane the memory defaults ask for.
		// A lane the caller asked to be unbounded takes the unbounded kind
		// whatever kind was selected, since no other kind can
		// grow past its capacity.
		qk, qcap = queue.Chunked, 1
	}
	ready, err := newReadyQueue[*Envelope[P]](qk, qcap)
	if err != nil {
		return nil, err
	}
	delayed, err := timer.New[*Envelope[P]](ks.Timer, now)
	if err != nil {
		return nil, err
	}
	return &persubStore[P]{
		ln:      ln,
		ready:   ready,
		delayed: delayed,
	}, nil
}

// Publish admits a freshly published record.
func (s *persubStore[P]) Publish(rec *record[P], at, now int64) {
	s.place(s.ln.newEnvelope(rec), at, now)
}

// Requeue returns a claimed envelope.
func (s *persubStore[P]) Requeue(e *Envelope[P], at, now int64) { s.place(e, at, now) }

// Settle releases nothing: a per-subscription envelope owns no shared slot.
func (s *persubStore[P]) Settle(*Envelope[P]) {}

// place puts e in the ready queue or the delayed structure.
func (s *persubStore[P]) place(e *Envelope[P], at, now int64) {
	if at > now {
		s.arm(e, at)
		return
	}
	e.deadline = 0
	if !s.ready.TryPush(e) {
		// The ready queue is bounded by the lane capacity, which is reserved
		// before a record is admitted, so this is unreachable; parking the
		// record on the scheduler at the current instant loses nothing and
		// keeps the record accounted for.
		s.arm(e, now)
	}
}

// arm parks e in the delayed structure until at.
func (s *persubStore[P]) arm(e *Envelope[P], at int64) {
	e.deadline = at
	s.mu.Lock()
	s.delayed.Add(&e.tnode, at)
	s.ndelay.Add(1)
	s.mu.Unlock()
}

// Claim promotes every record that has come due and takes up to len(dst) of
// the ready ones, the ones a sweep kept first. It holds the store mutex
// throughout, as the sweep does (ExpireTTL): a claim that ran while the
// sweep had the ready records out took one with the ones ahead of it out,
// and they were delivered after it.
func (s *persubStore[P]) Claim(now int64, dst []*Envelope[P]) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	moved := s.pump(now)
	announce := 0
	n := s.swept.take(dst)
	for n < len(dst) {
		e, ok := s.ready.TryPop()
		if !ok {
			break
		}
		dst[n] = e
		n++
	}
	if n == len(dst) || s.ready.Len() > 0 {
		// Records may be left behind for others; a claim that emptied the
		// store took every one it promoted, and has nothing to announce.
		// The lock-free kinds (SeqMPMC, Disruptor, ShardedMPMC) answer a
		// pop with nothing while a publisher has reserved the next slot and
		// not written it yet, with the records behind it, promoted ones
		// among them, still queued; their Len counts the reserved slot.
		announce = moved
	}
	s.promoted(moved, announce)
	return n
}

// pump moves every delayed envelope that is due at now into the ready queue
// and returns the number promoted. The caller holds the store mutex, and takes
// the promoted records out of ndelay itself once early counts the ones that
// have to be announced (promoted).
func (s *persubStore[P]) pump(now int64) int {
	if s.ndelay.Load() == 0 {
		return 0
	}
	s.fired = s.delayed.Fire(now, s.fired[:0])
	sortFired(s.fired)
	n := 0
	for _, ent := range s.fired {
		e := ent.Value
		if s.ready.TryPush(e) {
			n++
			continue
		}
		// Unreachable for the same reason as in place; keeping the record
		// delayed loses nothing.
		s.delayed.Add(&e.tnode, now)
	}
	clear(s.fired)
	s.fired = s.fired[:0]
	return n
}

// promoted takes the n records pump moved out of the delayed count, after
// adding the ones the scheduler has yet to announce to early. The caller holds
// the store mutex.
//
// The order is what Next and Promote rely on when they look without the
// mutex: whoever finds nothing delayed finds the announcement already there.
// Lowered first, the count said there was nothing delayed and early said there
// was nothing to announce, so a lane re-armed at that moment asked for no tick
// and a fetch parked beside the record stayed parked.
func (s *persubStore[P]) promoted(n, announce int) {
	if n == 0 {
		return
	}
	s.early.Add(int32(announce))
	s.ndelay.Add(int32(-n))
}

// Depth reports the ready and delayed counts. Records that are due but not
// yet promoted count as ready, so that the gauge does not depend on whether
// a consumer has looked at the lane since the clock moved.
func (s *persubStore[P]) Depth(now int64) (int, int) {
	ready := int(s.swept.n.Load()) + s.ready.Len()
	if s.ndelay.Load() == 0 {
		return ready, 0
	}
	s.mu.Lock()
	n := s.pump(now)
	s.promoted(n, n)
	delayed := int(s.ndelay.Load())
	s.mu.Unlock()
	return ready + n, delayed
}

// DropOldest takes the oldest record the store holds: what a consumer would
// have taken next, then what is waiting for a due time.
func (s *persubStore[P]) DropOldest() (*Envelope[P], bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var one [1]*Envelope[P]
	if s.swept.take(one[:]) == 1 {
		return one[0], true
	}
	if e, ok := s.ready.TryPop(); ok {
		return e, true
	}
	if s.ndelay.Load() == 0 {
		return nil, false
	}
	var (
		e  *Envelope[P]
		ok bool
	)
	s.delayed, s.fired, e, ok = oldestDelayed(s.delayed, s.ln.sub.eng.now(), s.fired)
	clear(s.fired)
	s.fired = s.fired[:0]
	if !ok {
		return nil, false
	}
	s.ndelay.Add(-1)
	return e, true
}

// Drain removes everything the store holds.
func (s *persubStore[P]) Drain(dst []*Envelope[P]) []*Envelope[P] {
	s.mu.Lock()
	s.fired = s.delayed.Fire(neverExpires, s.fired[:0])
	sortFired(s.fired)
	for _, ent := range s.fired {
		dst = append(dst, ent.Value)
	}
	// Firing at the end of time leaves a wheel kind's own clock there, where
	// every record armed afterwards would be due at once; a seek that admits
	// records again needs the structure as it was.
	s.delayed = s.delayed.Fresh(s.ln.sub.eng.now())
	s.ndelay.Store(0)
	clear(s.fired)
	s.fired = s.fired[:0]
	dst = s.swept.drain(dst)
	s.mu.Unlock()
	for {
		e, ok := s.ready.TryPop()
		if !ok {
			return dst
		}
		dst = append(dst, e)
	}
}

// Next returns the earliest due time of a delayed record, or now while a
// record a claim or a depth read promoted waits for the tick that announces
// it. It looks for such a record after it has found nothing delayed, or with
// the mutex held, because the record leaves the delayed ones in between
// (promoted).
func (s *persubStore[P]) Next() int64 {
	if s.ndelay.Load() == 0 {
		if s.early.Load() > 0 {
			return s.ln.sub.eng.now()
		}
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.early.Load() > 0 {
		return s.ln.sub.eng.now()
	}
	at, ok := s.delayed.Next()
	if !ok {
		return 0
	}
	return at
}

// ExpireTTL takes every ready record out of the ready queue into the swept
// head, behind the ones a sweep kept before, and drops from there and from
// the delayed structure what has expired (sweptReady).
//
// The records that have come due are promoted first, behind the ready ones,
// which is where a claim would have put them.
func (s *persubStore[P]) ExpireTTL(now int64, dst []*Envelope[P]) ([]*Envelope[P], int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pump(now)
	for {
		e, ok := s.ready.TryPop()
		if !ok {
			break
		}
		s.swept.q = append(s.swept.q, e)
	}
	dst, next := s.swept.expire(now, dst)
	var (
		kept  int
		dnext int64
	)
	s.delayed, s.fired, dst, kept, dnext = expireDelayed(s.delayed, now, s.fired, dst)
	s.ndelay.Store(int32(kept))
	if dnext > 0 && (next == 0 || dnext < next) {
		next = dnext
	}
	return dst, next
}

// Promote moves the records that have come due into the ready set, and
// reports them together with the ones a claim or a depth read moved since the
// last Promote.
func (s *persubStore[P]) Promote(now int64) int {
	if s.ndelay.Load() == 0 {
		return int(s.early.Swap(0))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.pump(now)
	s.promoted(n, 0)
	return n + int(s.early.Swap(0))
}

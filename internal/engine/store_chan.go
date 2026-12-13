package engine

import (
	"sync"
	"sync/atomic"

	"github.com/iqhive/iqmq/internal/timer"
)

// maxChanCap bounds the buffer a channel-backed lane allocates up front. A
// lane may be configured with a far larger capacity — or with none at all —
// and a Go channel has to reserve its whole buffer when it is made, so beyond
// this size the store keeps the surplus in an overflow slice and refills the
// channel from it. That is exactly the awkwardness the baseline exists to
// expose.
const maxChanCap = 4096

// chanStore is the channel baseline (ChanFanout): the ready set of a lane
// is a buffered Go channel instead of a kind of the queue family, which is
// what an engine written the obvious way would use. Everything else — the
// delayed structure, the envelopes, the accounting — is the same as the
// reference architecture, so the benchmark difference is the queue and
// nothing else.
type chanStore[P any] struct {
	ln *lane[P]
	ch chan *Envelope[P]

	// overN mirrors len(over) so that the common push skips the mutex
	// entirely, and Depth reads it without the mutex.
	overN  atomic.Int32
	ndelay atomic.Int32
	// early counts the records a claim or a depth read promoted on its own,
	// for Promote to report (persubStore.early).
	early atomic.Int32

	mu      sync.Mutex
	over    []*Envelope[P]
	delayed timer.Scheduler[*Envelope[P]]
	fired   []*timer.Entry[*Envelope[P]]
	// swept is the head of the ready set, served before the channel
	// (persubStore.swept).
	swept sweptReady[P]
}

func newChanStore[P any](ln *lane[P]) (*chanStore[P], error) {
	n := ln.sub.capMessages
	if n <= 0 || n > maxChanCap {
		n = maxChanCap
	}
	delayed, err := timer.New[*Envelope[P]](ln.sub.eng.kinds.Timer, ln.sub.eng.now())
	if err != nil {
		return nil, err
	}
	return &chanStore[P]{
		ln:      ln,
		ch:      make(chan *Envelope[P], n),
		delayed: delayed,
	}, nil
}

// Publish admits a freshly published record.
func (s *chanStore[P]) Publish(rec *record[P], at, now int64) {
	s.place(s.ln.newEnvelope(rec), at, now)
}

// Requeue returns a claimed envelope.
func (s *chanStore[P]) Requeue(e *Envelope[P], at, now int64) { s.place(e, at, now) }

// Settle releases nothing: a channel lane owns no shared slot.
func (s *chanStore[P]) Settle(*Envelope[P]) {}

func (s *chanStore[P]) place(e *Envelope[P], at, now int64) {
	if at > now {
		s.arm(e, at)
		return
	}
	e.deadline = 0
	s.push(e)
}

func (s *chanStore[P]) arm(e *Envelope[P], at int64) {
	e.deadline = at
	s.mu.Lock()
	s.delayed.Add(&e.tnode, at)
	s.ndelay.Add(1)
	s.mu.Unlock()
}

// push appends e to the ready set, in the channel when it fits and in the
// overflow behind whatever is already waiting there otherwise.
func (s *chanStore[P]) push(e *Envelope[P]) {
	if s.overN.Load() == 0 {
		select {
		case s.ch <- e:
			return
		default:
		}
	}
	s.mu.Lock()
	s.over = append(s.over, e)
	s.overN.Store(int32(len(s.over)))
	s.mu.Unlock()
}

// refill moves as much of the overflow into the channel as fits, oldest
// first. The caller holds the mutex.
func (s *chanStore[P]) refill() {
	moved := 0
loop:
	for moved < len(s.over) {
		select {
		case s.ch <- s.over[moved]:
			moved++
		default:
			break loop
		}
	}
	if moved > 0 {
		s.over = append(s.over[:0], s.over[moved:]...)
		s.overN.Store(int32(len(s.over)))
	}
}

// pop takes the oldest ready envelope of the channel and the overflow. The
// caller holds the mutex, so the channel's free slot a receive leaves is
// refilled before a promotion can see it (pump).
func (s *chanStore[P]) pop() (*Envelope[P], bool) {
	select {
	case e := <-s.ch:
		s.refill()
		return e, true
	default:
	}
	if len(s.over) == 0 {
		return nil, false
	}
	s.refill()
	select {
	case e := <-s.ch:
		return e, true
	default:
		return nil, false
	}
}

// Claim promotes what has come due and takes up to len(dst) ready records,
// the ones a sweep kept first. It holds the mutex throughout, for the reason
// persubStore.Claim gives.
func (s *chanStore[P]) Claim(now int64, dst []*Envelope[P]) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	moved := s.pump(now)
	announce := 0
	n := s.swept.take(dst)
	for n < len(dst) {
		e, ok := s.pop()
		if !ok {
			break
		}
		dst[n] = e
		n++
	}
	if n == len(dst) {
		// As persubStore.Claim: only a claim that may have left promoted
		// records behind has any to announce.
		announce = moved
	}
	s.promoted(moved, announce)
	return n
}

// pump moves the due delayed envelopes into the ready set, behind the ready
// records already there. The caller holds the store mutex, which push never
// takes for the channel path, so pump appends to the overflow itself, and the
// caller takes the promoted records out of ndelay (promoted).
//
// A promoted record goes into the channel only while the overflow is empty,
// as a pushed one does. The channel had a free slot beside a waiting
// overflow between a pop's receive and its refill, when a pop did not hold
// the mutex, and a promotion that took that slot went ahead of every ready
// record in the overflow.
func (s *chanStore[P]) pump(now int64) int {
	if s.ndelay.Load() == 0 {
		return 0
	}
	s.fired = s.delayed.Fire(now, s.fired[:0])
	sortFired(s.fired)
	n := 0
	for _, ent := range s.fired {
		e := ent.Value
		n++
		if len(s.over) == 0 {
			select {
			case s.ch <- e:
				continue
			default:
			}
		}
		s.over = append(s.over, e)
		s.overN.Store(int32(len(s.over)))
	}
	clear(s.fired)
	s.fired = s.fired[:0]
	return n
}

// promoted takes the n records pump moved out of the delayed count, after
// adding the ones the scheduler has yet to announce to early. The caller holds
// the store mutex, and the order matters (persubStore.promoted).
func (s *chanStore[P]) promoted(n, announce int) {
	if n == 0 {
		return
	}
	s.early.Add(int32(announce))
	s.ndelay.Add(int32(-n))
}

// Depth reports the ready and delayed counts.
func (s *chanStore[P]) Depth(now int64) (int, int) {
	ready := int(s.swept.n.Load()) + len(s.ch) + int(s.overN.Load())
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

// DropOldest takes the oldest record the store holds.
func (s *chanStore[P]) DropOldest() (*Envelope[P], bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var one [1]*Envelope[P]
	if s.swept.take(one[:]) == 1 {
		return one[0], true
	}
	if e, ok := s.pop(); ok {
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

// Drain removes everything the store holds, ready records first and in their
// order: the ones a sweep kept, then the channel and then the overflow.
func (s *chanStore[P]) Drain(dst []*Envelope[P]) []*Envelope[P] {
	s.mu.Lock()
	dst = s.swept.drain(dst)
	dst = s.drainReady(dst)
	s.fired = s.delayed.Fire(neverExpires, s.fired[:0])
	sortFired(s.fired)
	for _, ent := range s.fired {
		dst = append(dst, ent.Value)
	}
	// See persubStore.Drain: a fired-out wheel would make every record
	// armed afterwards due at once.
	s.delayed = s.delayed.Fresh(s.ln.sub.eng.now())
	s.ndelay.Store(0)
	clear(s.fired)
	s.fired = s.fired[:0]
	s.mu.Unlock()
	return dst
}

// Next returns the earliest due time of a delayed record, or now while an
// early promotion waits for its tick (persubStore.Next).
func (s *chanStore[P]) Next() int64 {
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

// drainReady appends the channel's records and then the overflow's to dst,
// in their queue order. The caller holds the mutex across both halves, so
// that a concurrent refill cannot move a record from the overflow into the
// channel in between: taken in another order, a lane deep enough to have used
// the overflow was permuted.
func (s *chanStore[P]) drainReady(dst []*Envelope[P]) []*Envelope[P] {
	for done := false; !done; {
		select {
		case e := <-s.ch:
			dst = append(dst, e)
		default:
			done = true
		}
	}
	dst = append(dst, s.over...)
	clear(s.over)
	s.over = s.over[:0]
	s.overN.Store(0)
	return dst
}

// ExpireTTL takes every ready record out of the channel and the overflow into
// the swept head, behind the ones a sweep kept before, and drops from there
// and from the delayed structure what has expired (persubStore.ExpireTTL).
func (s *chanStore[P]) ExpireTTL(now int64, dst []*Envelope[P]) ([]*Envelope[P], int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pump(now)
	s.swept.q = s.drainReady(s.swept.q)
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
// reports them with the ones moved early since the last Promote.
func (s *chanStore[P]) Promote(now int64) int {
	if s.ndelay.Load() == 0 {
		return int(s.early.Swap(0))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.pump(now)
	s.promoted(n, 0)
	return n + int(s.early.Swap(0))
}

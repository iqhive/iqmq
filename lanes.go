package iqmq

import (
	"fmt"

	"github.com/iqhive/iqmq/internal/dispatch"
	"github.com/iqhive/iqmq/internal/hash"
)

// The lane bounds ("lanes bounded and fair").
const (
	// MaxConcurrency bounds WithConcurrency. A lane is a goroutine and a
	// bounded queue, so the lane count is a resource like any other buffer
	// and is refused rather than rounded down.
	MaxConcurrency = 1024
	// laneSeed is the hash seed every runner routes with. It is a constant
	// so that one key always reaches one lane: a per-runner random seed
	// would make the lane a key lands on differ between two runs of the same
	// program, which is invisible until a test asks whether two keys shared
	// a lane.
	laneSeed uint64 = 0
	// minLaneCapacity is the smallest per-lane queue the runner builds. A
	// lane of one item still works — the runner's own in-flight bound is
	// what admits — but it serialises the fetch loop against the handler,
	// so the floor keeps a small MaxInFlight from costing a round trip per
	// message.
	minLaneCapacity = 2
	// wideLaneItems bounds the queues of a run's lanes together where each lane
	// has room for everything the run holds (laneCapacity): 16 MiB of pointers.
	// A run reaches it only past 256 workers, with an in-flight bound of
	// MaxPrefetch.
	wideLaneItems = 2 << 20
)

// lanes is the concurrency: N handler goroutines over one consumer, with
// the deliveries of one key routed to one of them.
//
// It is a thin binding of internal/dispatch, which owns
// the lane queues, the worker pool, the wake protocol and the drain. Two
// things are this file's:
//
//   - the ROUTE, which turns a Delivery into the lane decision the pool takes:
//     a keyed delivery goes to the hash of its key, so every delivery of one
//     key is handled by one worker and in arrival order, and a keyless one is
//     spread over the lanes in turn (the specification's "partition | hash(key) % lanes |
//     round-robin for keyless").
//   - the DRAIN contract, which is what Close means here: a Close stops
//     accepting and then waits for every item already accepted to be handled,
//     because an abandoned item is an unsettled delivery the caller was told
//     nothing about.
//
// A panic in a handler does not reach the pool: the runner recovers inside the
// item it hands over (run.go's invoke), so a lane that panics settles its own
// delivery by the failure policy and its siblings never see it. That is the
// half a pool cannot provide — dispatch's worker has no recover of its own,
// and a panic through it would take the worker goroutine and, with it, every
// lane the worker owns.
type lanes struct {
	pool dispatch.Pool[*runItem]
	// hashKey is the Auto hash, bound once at construction so that routing a
	// delivery calls it directly rather than dispatching on the kind.
	hashKey func(seed uint64, b []byte) uint64
	// byPartition reports that the pool's kind routes by source partition
	// rather than by key hash, read once at construction (rule 4) so
	// that no delivery pays for the question.
	byPartition bool
	// keyless and partitioned are WithOrdering, compiled into booleans at
	// construction (rule 4): a delivery never asks what the ordering
	// is, it takes the branch the construction already decided.
	keyless     bool
	partitioned bool

	// inTurn is a route to every lane, by lane, and turn the lane whose turn it
	// is (next). They are those of a run with a lane guard, and only its fetch
	// loop touches turn.
	inTurn []dispatch.Route
	turn   int
}

// newLanes starts the pool. h runs one item on a worker goroutine.
//
// workers is the concurrency and capacity how many items each lane holds
// (laneCapacity).
func newLanes(workers, capacity int, ordering Ordering, h func(*runItem)) (*lanes, error) {
	k := dispatch.Auto.Resolve()
	cfg := dispatch.Config{
		Workers:  workers,
		Capacity: capacity,
	}
	keyHash, err := hash.New(hash.Auto)
	if err != nil {
		return nil, fmt.Errorf("iqmq: lane hash: %w", err)
	}
	pool, err := dispatch.New[*runItem](k, cfg, h)
	if err != nil {
		return nil, fmt.Errorf("iqmq: lanes: %w", err)
	}
	return &lanes{
		pool:        pool,
		hashKey:     keyHash.Bytes,
		byPartition: k.RoutesByPartition(),
		keyless:     ordering == OrderingUnordered,
		partitioned: ordering == OrderingByPartition,
	}, nil
}

// laneCapacity is how many items one lane holds, from the concurrency, the
// runner's in-flight bound and room, which is how much of what the run holds
// each lane is to have room for at least.
//
// The lanes together hold about what the runner admits, which is what keeps a
// full lane blocking the fetch loop rather than the fetch loop starving the
// lanes. That is all of it where room is zero, in a run that has nothing to do
// while its deliveries wait.
//
// A run that looks after the leases of what waits (laneGuard) has room for all
// of it on each lane. Where most messages had a few of the keys, or one worker
// was slow, the fetch loop waited for the one full lane, and the deliveries the
// driver had received meanwhile lost their leases where the run could not see
// them. An ordered run has room for as much again, of what a lane has given back
// but its worker not come to yet (laneGuard.takeOff). It keeps a lane waiting
// for a message that failed or was postponed as well, and one key with trouble
// held up every other. Only a run without an order whose source takes messages
// back with a requeue has no more room than one with nothing to look after
// (newRunner).
//
// The queues cost a pointer for each worker and message, or two, which
// wideLaneItems bounds. A run past that has narrower lanes, and there the loop
// may wait still. In a run that may not extend its leases it waits as it used to
// (laneGuard.takeRoom).
//
// The worker floor is not decoration: resolveRun refuses a concurrency below
// 1, and a division that trusted it turned a dropped validation check into a
// divide-by-zero panic inside the pool's constructor rather than the
// CodeInvalidConfig the caller asked for.
func laneCapacity(workers, inFlight, room int) int {
	workers = max(workers, 1)
	return max(inFlight/workers, minLaneCapacity, min(room, wideLaneItems/workers))
}

// route is the lane decision for one delivery.
//
// A delivery with a key is routed by the hash of that key, which is what makes
// the per-key order a property of the runner rather than of the driver: one
// key, one lane, one worker at a time. A delivery without one may be handled
// anywhere, and the pool spreads the keyless items over the lanes in turn.
//
// The ordering the runner was configured with decides which of the three
// answers this is (the specification's "partition | hash(key) % lanes | round-robin for
// keyless"): OrderingUnordered spreads everything, OrderingByPartition routes
// by the partition the driver reported, and OrderingByKey — the default —
// routes by the key.
//
// Info() is read for a partition-ordered runner, which asked for the
// partition, and otherwise only for a pool that routes by partition, because
// it is an indirect call and every other kind ignores the answer.
func (l *lanes) route(d *Delivery) dispatch.Route {
	if l.keyless {
		// Nothing is ordered against anything: every delivery is spread over
		// the lanes in turn, whatever key it carries.
		return dispatch.Keyless()
	}
	if l.partitioned {
		info := d.Info()
		if !info.HasPartition {
			// A driver that reports no partition gives this delivery nothing
			// to be ordered by, and inventing one — the key's hash, lane
			// zero — would order it against messages it has no relation to.
			return dispatch.Keyless()
		}
		// Keyed by the partition so that one partition is one lane under
		// EVERY pool kind, and InPartition as well so that a pool which
		// routes by partition natively uses the number rather than its hash.
		return dispatch.Keyed(partitionKey(info.Partition)).InPartition(info.Partition)
	}
	var r dispatch.Route
	if len(d.Key) > 0 {
		r = dispatch.Keyed(l.hashKey(laneSeed, d.Key))
	} else {
		r = dispatch.Keyless()
	}
	if l.byPartition {
		if info := d.Info(); info.HasPartition {
			r = r.InPartition(info.Partition)
		}
	}
	return r
}

// partitionKey turns a partition number into a lane key.
//
// It is a multiply-and-fold and not a hash of the four bytes, because the
// input is a small integer: the lane a partition lands on comes from the
// pool's own reduction of this word, and consecutive partitions have to reach
// different lanes rather than the same one.
func partitionKey(p int32) uint64 {
	h := uint64(uint32(p)) * 0x9E3779B97F4A7C15
	return h ^ (h >> 29)
}

// nameLanes finds a route to every lane (inTurn). The pool says which lane a
// route leads to and not the reverse, so it asks about one key after another
// until every lane has turned up.
func (l *lanes) nameLanes() {
	l.inTurn = make([]dispatch.Route, l.pool.Lanes())
	for key, left := uint64(0), len(l.inTurn); left > 0; key++ {
		r := dispatch.Keyed(key)
		if lane := &l.inTurn[l.pool.Route(r)]; !lane.Keyed {
			*lane = r
			left--
		}
	}
}

// place is route for an ordered run, which has to be able to tell the lane of
// every delivery on it (laneGuard): the route it returns always leads to the
// same one. It reports whether the delivery is ordered against others, those
// whose route has the same key.
//
// One that is not may go anywhere (next).
func (l *lanes) place(d *Delivery) (r dispatch.Route, ordered bool) {
	if r = l.route(d); r.Keyed {
		return r, true
	}
	return l.next(), false
}

// next is a route to the lane whose turn it is, for a delivery that may go to
// any. The pool spreads such items over the lanes in turn without saying where
// each went, so this does the same by naming the lane itself.
func (l *lanes) next() dispatch.Route {
	if l.turn++; l.turn == len(l.inTurn) {
		l.turn = 0
	}
	return l.inTurn[l.turn]
}

// close stops accepting items and waits for every item already accepted to be
// handled, then joins the workers. It is idempotent.
//
// Draining rather than abandoning is the whole contract: an item still in a
// lane names a delivery nothing has settled, and dropping it would leave the
// message to a lease expiry that the caller was never told about. The pool's
// own Close is what waits; this method exists to say so where the runner
// reads it.
func (l *lanes) close() error { return l.pool.Close() }

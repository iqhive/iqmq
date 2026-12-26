package iqmq

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/iqhive/iqmq/internal/clock"
	"github.com/iqhive/iqmq/internal/dispatch"
)

// guardOver is the guard of an ordered run with one lane and that many slots,
// over a driver that can extend a lease. It is closed as the test ends.
func guardOver(t *testing.T, slots int, manual bool) *laneGuard {
	t.Helper()
	return guardFor(t, 1, slots, guardMode{ordered: true, whole: true, extends: true, manual: manual})
}

// guardFor is guardOver for a run of any kind, with a lane for each worker.
func guardFor(t *testing.T, workers, slots int, mode guardMode) *laneGuard {
	t.Helper()
	s, err := newLeaseScheduler(t.Context(), clock.Real{}, true, 0, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	l, err := newLanes(workers, slots, OrderingByKey, func(*runItem) {})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.close() })
	return newLaneGuard(s, l, newRunFree(slots), mode)
}

// TestALookTakesTheTurnsThatComeSoon: the guard goes through every slot of the
// run in one look, so it does not look once for each delivery of a run that
// received them one after another. It extends every lease in time all the same.
func TestALookTakesTheTurnsThatComeSoon(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const slots, lease = 512, time.Minute
		g := guardOver(t, slots, false)
		looks := 0
		g.looker.look = func() {
			looks++
			g.look()
		}
		held := make([]*extensionLog, slots)
		for i := range held {
			held[i] = newExtensionLog(lease)
			g.slots[i].d = Delivery{handle: held[i], gen: 1}
			g.admit(g.slots[i : i+1])
			time.Sleep(lease / slots)
		}
		time.Sleep(lease)
		for i, h := range held {
			if at, ok := h.first(); !ok || !at.Before(h.inf.LeaseExpires) {
				t.Fatalf("delivery %d was first extended at %v (%v), want it before its lease ran out at %v", i, at, ok, h.inf.LeaseExpires)
			}
		}
		if looks > 10 {
			t.Errorf("%d looks through %d slots in two leases, want one for each eighth of a lease the deliveries came in, about", looks, slots)
		}
	})
}

// TestALookComesBackToADeliveryBeingSettled: a delivery that is being settled
// as its turn comes needs no extension, unless the settlement fails and leaves
// it with the run. The guard looks at it again in time for that.
func TestALookComesBackToADeliveryBeingSettled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lease = time.Minute
		g := guardOver(t, 1, false)
		h := newExtensionLog(lease)
		g.slots[0].d = Delivery{handle: h, gen: 1}
		g.admit(g.slots)
		h.settling.Store(true)
		time.Sleep(lease*3/4 + time.Second)
		h.settling.Store(false)
		time.Sleep(lease)
		if at, ok := h.first(); !ok || !at.Before(h.inf.LeaseExpires) {
			t.Errorf("first extended at %v (%v), want it before the lease ran out at %v", at, ok, h.inf.LeaseExpires)
		}
	})
}

// TestALookLeavesADeliveryThatIsGoingBack: the turn of a delivery may come
// while its lane's worker gives it back. The guard does not take it then. The
// free list refuses a slot whose turn is taken, and only the worker could end
// that turn, which has done so already.
func TestALookLeavesADeliveryThatIsGoingBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lease = time.Minute
		g := guardOver(t, 1, false)
		slot := slices.Clone(g.slots)
		if g.free.tryTake(slot) != 1 {
			t.Fatal("the slot is not free")
		}
		it, h := slot[0], newExtensionLog(lease)
		it.d = Delivery{handle: h, gen: 1}
		g.admit(slot)
		for _, off := range g.takeOff(it, true) {
			g.letGo(off.it, off.it.watch.h)
		}
		time.Sleep(lease)
		if at, ok := h.first(); ok {
			t.Errorf("extended at %v, on its way back to the broker", at)
		}
		if !g.free.put(it) {
			t.Error("the free list refuses the slot")
		}
	})
}

// TestASlotGoesBackWithoutItsOldLease: a handler that keeps its delivery leaves
// it unsettled when its worker is done with it, and the guard's look may take
// its turn at one of those before the slot is free. The free list refuses the
// slot until the scheduler has let that lease go. With the lease still in it,
// the next delivery in the slot was never extended.
func TestASlotGoesBackWithoutItsOldLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lease = time.Minute
		g := guardOver(t, 1, true)
		r := &runner{guard: g, free: g.free}
		for range 2 {
			slot := slices.Clone(g.slots)
			if g.free.tryTake(slot) != 1 {
				t.Fatal("the slot is not free")
			}
			it, h := slot[0], newExtensionLog(lease)
			it.d = Delivery{handle: h, gen: 1}
			g.admit(slot)
			g.letGo(it, it.watch.h)
			time.Sleep(lease * 4 / 5)
			if at, ok := h.first(); !ok || !at.Before(h.inf.LeaseExpires) {
				t.Errorf("first extended at %v (%v), want it before the lease ran out at %v", at, ok, h.inf.LeaseExpires)
			}
			r.recycle(it)
			if it.lease.keeps() {
				t.Error("the slot is free, and the lease of its last delivery is still extended")
			}
		}
	})
}

// TestALaneRemembersWhatItGaveBack: once a lane has given messages back, a
// later one of their key goes back behind them for as long as the broker may
// have sent it before it had them again. The lane goes on with the key at a
// message that the broker sent when it knew of every one ahead of it, whether
// those come to this run or go to another consumer. A lease after the last of them
// went back it remembers none.
func TestALaneRemembersWhatItGaveBack(t *testing.T) {
	const (
		key    = uint64(7)
		lease  = int64(time.Minute)
		at     = int64(time.Hour)
		second = int64(time.Second)
	)
	m := func(msg, nth uint64, at int64) sentBack { return sentBack{order: key, msg: msg, nth: nth, at: at} }
	// The lane held m1, m2 and m3, and gave them back one after another.
	three := []sentBack{m(1, 1, at), m(2, 2, at+1), m(3, 3, at+2)}
	handled := func(b sentBack) sentBack { b.handled = true; return b }
	for _, tc := range []struct {
		name string
		back []sentBack
		// The delivery the lane comes to next.
		msg      uint64
		received int64
		key      uint64
		keyless  bool

		overtakes bool
		left      []uint64
	}{
		{name: "the first of them", back: three, msg: 1, received: at + 3, left: []uint64{2, 3}},
		{name: "the first of them, received as it went back", back: three, msg: 1, received: at, left: []uint64{2, 3}},
		{name: "the first of them, received before that", back: three, msg: 1, received: at - 1, left: []uint64{2, 3}},
		{name: "a later one the broker had sent already", back: three, msg: 4, received: at - 1, overtakes: true},
		{name: "a later one it sent before it knew", back: three, msg: 4, received: at + second, overtakes: true},
		{name: "a later one it sent long after", back: three, msg: 4, received: at + 2 + second + 1},
		{
			// Both m1 and m2 are with another consumer, or were dropped.
			name: "the last of them", back: three, msg: 3, received: at + 3, left: []uint64{},
		},
		{
			name: "the last of them, received before it went back", back: three, msg: 3, received: at, overtakes: true,
		},
		{
			// m1 came again, and went back again behind the others.
			name: "one that went back before the first did again",
			back: []sentBack{m(1, 4, at+10), m(2, 2, at+1), m(3, 3, at+2)}, msg: 2, received: at + 5, overtakes: true,
		},
		{
			// The broker had m1 again when it sent m2, and sent m2 all the same.
			name: "one that went back after the first did again",
			back: []sentBack{m(1, 4, at+10), m(2, 5, at+11), m(3, 3, at+2)}, msg: 2, received: at + 12, left: []uint64{},
		},
		{
			// m1 is with another consumer, or it was behind m2 all along. The
			// broker may not have known of m3, which goes back if it is first.
			name: "one that went back after the one ahead of it", back: three, msg: 2, received: at + 1, left: []uint64{1, 3},
		},
		{
			name: "one that went back after the one ahead of it, a lease later",
			back: three, msg: 2, received: at + 2 + lease + 1, left: []uint64{},
		},
		{
			// The lane got m2 again behind m3, and gave them back like that.
			name: "one that went back after the one behind it",
			back: []sentBack{m(2, 2, at+1), m(3, 1, at), m(4, 3, at+2)}, msg: 2, received: at + 1, left: []uint64{3, 4},
		},
		{name: "one of another key", back: three, msg: 9, key: key + 1, received: at - 1, left: []uint64{1, 2, 3}},
		{name: "one of another key within a lease", back: three, msg: 9, key: key + 1, received: at + lease, left: []uint64{1, 2, 3}},
		{name: "one of another key a lease after the first of them", back: three, msg: 9, key: key + 1, received: at + lease + 1, left: []uint64{1, 2, 3}},
		{name: "one of another key a lease after the last of them", back: three, msg: 9, key: key + 1, received: at + lease + 3, left: []uint64{}},
		{
			// m1 has been handled and could not be acknowledged.
			name: "one behind another that has been handled",
			back: []sentBack{handled(m(1, 1, at)), m(3, 2, at+1)}, msg: 3, received: at, left: []uint64{1},
		},
		{
			name: "one behind another that was handled long ago",
			back: []sentBack{handled(m(1, 1, at)), m(3, 2, at+1)}, msg: 3, received: at + second + 1, left: []uint64{},
		},
		{
			name: "one behind two others of which one has been handled",
			back: []sentBack{handled(m(1, 1, at)), m(2, 2, at+1), m(3, 3, at+2)}, msg: 3, received: at, overtakes: true,
		},
		{
			// Its route is a lane's name and says nothing of its order.
			name: "one with no key", back: three, msg: 1, keyless: true, received: at - 1, left: []uint64{1, 2, 3},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.key == 0 {
				tc.key = key
			}
			w := &laneWatch{route: dispatch.Keyed(tc.key), ordered: !tc.keyless, by: time.Duration(lease), received: tc.received}
			l := guardedLane{back: slices.Clone(tc.back)}
			for i := range l.back {
				// As remember has it.
				for _, b := range l.back[i:] {
					l.back[i].last = max(l.back[i].last, b.at)
				}
			}
			if got := l.overtakes(w, slices.IndexFunc(l.back, func(b sentBack) bool { return b.msg == tc.msg })); got != tc.overtakes {
				t.Errorf("overtakes = %v, want %v", got, tc.overtakes)
			}
			if tc.overtakes {
				tc.left = []uint64{1, 2, 3}
			}
			left := []uint64{}
			for _, b := range l.back {
				left = append(left, b.msg)
			}
			if !slices.Equal(left, tc.left) {
				t.Errorf("the lane still remembers %v, want %v", left, tc.left)
			}
		})
	}
}

// TestALaneTellsMessagesThatAreAlikeApart: two messages of a key may have the
// same ID and body. A lane that gave them back goes by the broker's count of
// their deliveries, once it has seen that the broker keeps one, and by when it
// received them.
func TestALaneTellsMessagesThatAreAlikeApart(t *testing.T) {
	const (
		alike = uint64(1)
		slots = 4
		at    = int64(time.Hour)
	)
	for _, tc := range []struct {
		name string
		// back is the counts of the messages that are alike, which the lane
		// gave back one after another from at on.
		back []uint32
		// over is how long before that their leases were over.
		over int64
		// counts reports that the lane has seen the broker count.
		counts bool
		// The delivery the lane comes to next, and which of those it is.
		try      uint32
		received int64
		want     int
		// learns reports that it has seen it by then, or does if it lets this
		// delivery through.
		learns bool
	}{
		{name: "the first has come again", back: []uint32{1, 1}, try: 2, received: at + 9, want: 0, learns: true},
		{name: "the second has come again", back: []uint32{2, 1}, try: 2, received: at + 9, want: 1, learns: true},
		{name: "one the lane had meanwhile", back: []uint32{1}, try: 1, received: at - 1, want: -1},
		{name: "one the lane had meanwhile, with a lower count", back: []uint32{2}, try: 1, received: at - 1, want: -1},
		{
			// The lease of the first ran out on the lane, and the broker had
			// sent the message again. It says nothing of a new count.
			name: "one the lane had meanwhile, with a higher count", back: []uint32{1}, try: 2, received: at - 1, want: 0,
		},
		{name: "one with the same count, received since", back: []uint32{1}, try: 1, received: at, want: 0},
		{name: "one with the same count, received since the lease was over", back: []uint32{1}, over: 5, try: 1, received: at - 5, want: 0},
		{name: "one with a lower count, received since", back: []uint32{3}, try: 1, received: at, want: 0},
		{name: "one with the same count, from a broker that counts", back: []uint32{1}, counts: true, try: 1, received: at, want: -1, learns: true},
		{name: "one with a lower count, from a broker that counts", back: []uint32{3}, counts: true, try: 1, received: at, want: -1, learns: true},
		{name: "one the broker does not count", back: []uint32{0, 0}, try: 0, received: at - 1, want: 0},
		{name: "one that brings a count to a broker that has none", back: []uint32{0}, try: 3, received: at + 9, want: 0},
		{
			// No more than the run has slots, twice, can have been on their way.
			name: "one more than can be another", back: slices.Repeat([]uint32{1}, 2*slots), counts: true, try: 1, received: at + 9, want: 0, learns: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := guardOver(t, slots, false)
			if tc.counts {
				g.trust.Store(2 * slots)
			}
			var l guardedLane
			for i, try := range tc.back {
				l.back = append(l.back, sentBack{order: 7, msg: alike, try: try, nth: uint64(i + 1), at: at + int64(i), over: at + int64(i) - tc.over})
			}
			// One of another key and another message of this one come first.
			l.back = slices.Insert(l.back, 0, sentBack{order: 8, msg: alike, at: at}, sentBack{order: 7, msg: alike + 1, at: at})
			want := tc.want
			if want >= 0 {
				want += 2
			}
			w := &laneWatch{route: dispatch.Keyed(7), ordered: true, received: tc.received}
			got, learned := g.find(&l, w, alike, tc.try)
			if got != want {
				t.Errorf("find = %d, want %d", got, want)
			}
			if learned = learned || g.trust.Load() > 0; learned != tc.learns {
				t.Errorf("the broker is taken to count: %v, want %v", learned, tc.learns)
			}
		})
	}
	t.Run("a count that only seemed to be the broker's", func(t *testing.T) {
		g := guardOver(t, slots, false)
		l := guardedLane{back: []sentBack{{order: 7, msg: alike, try: 1, nth: 1, at: at, over: at}}}
		w := &laneWatch{route: dispatch.Keyed(7), ordered: true, received: at + 1}
		g.trust.Store(2 * slots)
		others := 0
		for ; others < 100; others++ {
			if i, _ := g.find(&l, w, alike, 1); i >= 0 {
				break
			}
		}
		if others != 2*slots {
			t.Errorf("%d deliveries with the same count were taken for other messages, want %d", others, 2*slots)
		}
	})
}

// TestALaneLearnsNothingFromADeliveryItTurnsAway: a delivery with a higher count
// than an earlier one that is alike shows that the broker counts, but not while
// it goes back itself. Counts that never change and differ showed that again and
// again, and messages that were alike went round for as long as it took to have
// twice the run's slots of them wait.
func TestALaneLearnsNothingFromADeliveryItTurnsAway(t *testing.T) {
	const at = int64(time.Hour)
	g := guardOver(t, 4, false)
	h := newExtensionLog(time.Minute)
	h.inf.Attempt = 3
	it := &runItem{d: Delivery{handle: h, gen: 1}, received: Message{Body: []byte("on")}}
	it.watch = laneWatch{h: h, gen: 1, route: dispatch.Keyed(7), ordered: true, by: time.Minute, received: at + 1}
	l := &g.held[0]
	l.back = []sentBack{
		{order: 7, msg: g.identify(it) + 1, try: 1, nth: 2, at: at, over: at, last: at},
		{order: 7, msg: g.identify(it), try: 2, nth: 1, at: at, over: at, last: at},
	}
	if !g.early(it) {
		t.Error("the delivery is let through ahead of a message that went back after it")
	}
	if n := g.trust.Load(); n != 0 {
		t.Errorf("the lane trusts the count of %d more deliveries by one it turned away, want none", n)
	}
	it.watch.received = at + int64(onItsWay) + 1
	if g.early(it) {
		t.Error("the delivery is turned away for a message that does not come")
	}
	if n := g.trust.Load(); n != 8 {
		t.Errorf("the lane trusts the count of %d more deliveries by one it let through, want twice its 4 slots", n)
	}
}

// TestAHandledMessageHoldsNobodyUpAfterItWentBackAgain: a message that was handled
// and could not be settled comes again, and goes back because an earlier one of its
// key may still come. Once that one is there, the later ones have nobody to wait
// for: the handled one keeps its place, and no more than that.
func TestAHandledMessageHoldsNobodyUpAfterItWentBackAgain(t *testing.T) {
	const at = int64(time.Hour)
	g := guardOver(t, 4, false)
	sent := func(body string, received int64) *runItem {
		h := newExtensionLog(time.Minute)
		it := &runItem{d: Delivery{handle: h, gen: 1}, received: Message{Body: []byte(body)}}
		it.watch = laneWatch{h: h, gen: 1, route: dispatch.Keyed(7), ordered: true, by: time.Minute, received: received}
		return it
	}
	first, handled, later := sent("first", at+3), sent("handled", at+1), sent("later", at+4)
	went := func(it *runItem, at int64) sentBack { return sentBack{msg: g.identify(it), at: at, over: at} }
	kept := went(handled, at)
	kept.handled = true
	g.remember(handled, kept, true)
	g.remember(first, went(first, at), true)
	if !g.early(handled) {
		t.Fatal("the handled message is let through ahead of the first, which may still come")
	}
	g.remember(handled, went(handled, at+2), false)
	if g.early(first) {
		t.Error("the first message is turned away, want nothing ahead of it")
	}
	if g.early(later) {
		t.Error("a later message is turned away for one that has been handled")
	}
}

// TestDeliveriesWithoutAKeyTakeTheLanesInTurn: a guarded run names the lane of a
// delivery that may go to any, and does it as the pool would: each lane once
// before any of them again.
func TestDeliveriesWithoutAKeyTakeTheLanesInTurn(t *testing.T) {
	l, err := newLanes(5, 10, OrderingByKey, func(*runItem) {})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.close() }()
	l.nameLanes()
	for round := range 3 {
		var took [5]int
		for range took {
			took[l.pool.Route(l.next())]++
		}
		if want := [5]int{1, 1, 1, 1, 1}; took != want {
			t.Errorf("round %d gives the lanes %v deliveries, want one each", round, took)
		}
	}
}

// TestALaneCountsWhatItTookBeforeTheRunFoundOut: a lane takes all that its run
// can hold until the run finds out that it may not extend its leases, and only
// its share of that from then on. What it has taken by then counts. It did not,
// and the fetch loop went on behind lanes that had their share twice over. Each
// time the driver's buffer had lost its leases meanwhile, at an attempt a message,
// until the broker dropped them.
func TestALaneCountsWhatItTookBeforeTheRunFoundOut(t *testing.T) {
	const workers, slots, before = 4, 64, 40
	const share = slots / workers
	for _, tc := range []struct {
		name  string
		route dispatch.Route
	}{
		{"with a key", dispatch.Keyed(1)},
		{"without one", dispatch.Keyless()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := guardFor(t, workers, slots, guardMode{extends: true})
				// bring has the fetch loop bring messages until one more is on the
				// lane that got the first. The workers of the other lanes come to
				// theirs at once.
				var lane *guardedLane
				bring := func() *runItem {
					for range 1000 {
						it := &runItem{d: Delivery{handle: newExtensionLog(time.Minute), gen: 1}}
						g.admit([]*runItem{it})
						route, err := g.takeRoom(t.Context(), it, tc.route)
						if err != nil {
							return nil // the test has ended
						}
						if lane == nil {
							lane = it.watch.lane
						}
						if !route.Keyed || it.watch.lane != &g.held[g.lanes.pool.Route(route)] {
							t.Error("the message goes to another lane than it counts for")
						}
						if it.watch.lane == lane {
							return it
						}
						g.cameTo(it)
					}
					panic("none of 1,000 messages came to the lane that got the first")
				}
				on := make([]*runItem, before)
				for i := range on {
					on[i] = bring()
				}
				g.leases.refusedWith(&OpError{Code: CodeForbidden}, 0, time.Hour)
				took := make(chan struct{})
				go func() {
					defer close(took)
					bring()
				}()
				for left := before; left >= 0; left-- {
					synctest.Wait()
					select {
					case <-took:
						if left != share-1 {
							t.Errorf("the lane took one more with %d on it, want that with %d", left, share-1)
						}
						return
					default:
					}
					if left > 0 {
						g.cameTo(on[before-left])
					}
				}
				t.Error("the lane has nothing on it and takes nothing")
			})
		})
	}
}

// TestALaneOfAGuardedRunHoldsAllOfIt: any lane of a run that looks after the
// leases of what waits has room for everything the run may have in flight, and
// in an ordered run for twice that, so that one lane that waits never stops the
// fetch loop. The queues of all the lanes together stay inside wideLaneItems,
// and those of any other run are what they were.
func TestALaneOfAGuardedRunHoldsAllOfIt(t *testing.T) {
	for _, tc := range []struct{ workers, inFlight, room, want int }{
		{1, 1, 0, 2},
		{1, 128, 0, 128},
		{8, 128, 0, 16},
		{MaxConcurrency, 128, 0, 2},
		{MaxConcurrency, MaxPrefetch, 0, 4},
		{1, 1, 2, 2},
		{1, 128, 256, 256},
		{8, 128, 128, 128},
		{MaxConcurrency, 128, 256, 256},
		{256, MaxPrefetch, 2 * MaxPrefetch, 2 * MaxPrefetch},
		{512, MaxPrefetch, 2 * MaxPrefetch, MaxPrefetch},
		{MaxConcurrency, MaxPrefetch, 2 * MaxPrefetch, MaxPrefetch / 2},
		{MaxConcurrency, MaxPrefetch, MaxPrefetch, MaxPrefetch / 2},
	} {
		if got := laneCapacity(tc.workers, tc.inFlight, tc.room); got != tc.want {
			t.Errorf("a lane of a run with %d workers and %d in flight, which is to have room for %d, holds %d, want %d",
				tc.workers, tc.inFlight, tc.room, got, tc.want)
		}
	}
	for workers := 1; workers <= MaxConcurrency; workers++ {
		for inFlight := 1; inFlight <= MaxPrefetch; inFlight *= 2 {
			narrow, wide := laneCapacity(workers, inFlight, 0), laneCapacity(workers, inFlight, 2*inFlight)
			if wide < narrow || wide*workers > wideLaneItems {
				t.Fatalf("a wide lane of a run with %d workers and %d in flight holds %d, want at least a narrow one's %d, and %d in all of them at most",
					workers, inFlight, wide, narrow, wideLaneItems)
			}
		}
	}
}

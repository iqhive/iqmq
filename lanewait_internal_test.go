package iqmq

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

// TestRecentIsTheLongestTimeOfThisLeaseAndTheOneBefore: the guard keeps a
// waiting delivery for a lease longer than the others had to wait lately, and
// what was noted two leases ago is not lately.
func TestRecentIsTheLongestTimeOfThisLeaseAndTheOneBefore(t *testing.T) {
	const lease = 10 * time.Second
	var r recent
	for _, step := range []struct{ at, noted, want time.Duration }{
		{at: 1 * time.Second, want: 0},
		{at: 2 * time.Second, noted: 4 * time.Second, want: 4 * time.Second},
		{at: 5 * time.Second, noted: 1 * time.Second, want: 4 * time.Second},
		{at: 11 * time.Second, noted: 2 * time.Second, want: 4 * time.Second},
		{at: 20 * time.Second, want: 4 * time.Second},
		{at: 21 * time.Second, want: 2 * time.Second},
		{at: 31 * time.Second, want: 0},
		{at: 32 * time.Second, noted: 3 * time.Second, want: 3 * time.Second},
		{at: 90 * time.Second, want: 0},
	} {
		if step.noted > 0 {
			r.note(int64(step.at), step.noted, lease)
		}
		if got := r.longest(int64(step.at)); got != step.want {
			t.Errorf("after %v the longest time is %v, want %v", step.at, got, step.want)
		}
	}
}

// TestALeaseMovesFromWhereTheDriverStampedIt: what a run adds to a lease goes on top of
// the driver's own stamp, which may be from another clock. A lease that ran out in the
// driver, and that the driver does not extend, stays where it is.
func TestALeaseMovesFromWhereTheDriverStampedIt(t *testing.T) {
	const lease = 80 * time.Second
	for _, tc := range []struct {
		name string
		// received is the driver's stamp, and until when the lease ends, both by the
		// run's clock from when it fetched the delivery.
		received, until, want time.Duration
	}{
		{"extended", -10 * time.Second, lease, 10 * time.Second},
		{"found lost", -10 * time.Second, 20 * time.Second, -50 * time.Second},
		{"stamped on another clock and extended", -24 * time.Hour, lease + 5*time.Second, 5 * time.Second},
		{"over in the driver and lost", -90 * time.Second, 2 * time.Second, 0},
	} {
		w := laneWatch{by: lease, received: int64(tc.received)}
		if got := w.moved(int64(tc.until)); got != tc.want {
			t.Errorf("%s: the lease moved by %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestALookExtendsWhatWaitsAndIsDue: the guard of a run that keeps only what
// waits looks at it eight times a lease. It extends a lease at the look that
// finds three eighths of it left, because the next one would leave the driver
// too little time to answer. It does not ask for a delivery that has been
// settled or taken back meanwhile, which the driver would refuse.
func TestALookExtendsWhatWaitsAndIsDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lease = 80 * time.Second
		g := guardFor(t, 1, 2, guardMode{extends: true})
		waits, gone := newExtensionLog(lease), newExtensionLog(lease)
		gone.settling.Store(true)
		g.slots[0].d = Delivery{handle: waits, gen: 1}
		g.slots[1].d = Delivery{handle: gone, gen: 1}
		g.admit(g.slots)
		time.Sleep(lease)
		at, extended := waits.first()
		if left := waits.inf.LeaseExpires.Sub(at); !extended || left <= lease/4 || left > lease*3/8 {
			t.Errorf("extended %v with %v of the lease left, want it with more than %v and no more than %v",
				extended, left, lease/4, lease*3/8)
		}
		if n := gone.extensions(); n != 0 {
			t.Errorf("%d extensions of the delivery that is gone, want none", n)
		}
	})
}

// TestALookKeepsWhatHadWaitedInTheDriver: a look keeps what waits until that has been
// with the run for a lease longer than the others had to be lately. One of the two
// deliveries here had waited in the driver for five eighths of a lease before. Counted
// from when the driver received it, it was let go in the middle of the first handler's
// lease, and the messages of a run that did not hang went back to the broker.
func TestALookKeepsWhatHadWaitedInTheDriver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lease = 80 * time.Second
		g := guardFor(t, 1, 2, guardMode{extends: true})
		start := time.Now()
		fresh, waited := newExtensionLog(lease), newExtensionLog(lease)
		waited.inf.ReceivedAt = start.Add(-lease * 5 / 8)
		waited.inf.LeaseExpires = waited.inf.ReceivedAt.Add(lease)
		g.slots[0].d = Delivery{handle: fresh, gen: 1}
		g.slots[1].d = Delivery{handle: waited, gen: 1}
		g.admit(g.slots)
		time.Sleep(3 * lease)
		for _, tc := range []struct {
			name string
			h    *extensionLog
			want []time.Duration
		}{
			{"the one received just before", fresh, []time.Duration{5}},
			{"the one that had waited in the driver", waited, []time.Duration{1, 6}},
		} {
			if asked := tc.h.eighths(start, lease); !slices.Equal(asked, tc.want) {
				t.Errorf("%s was extended after %d eighths of a lease, want %d", tc.name, asked, tc.want)
			}
		}
	})
}

// refusedExtensionLog is an extensionLog whose first extensions fail with
// refusal, as many as refused says.
type refusedExtensionLog struct {
	*extensionLog
	refusal error
	refused int
}

func (h *refusedExtensionLog) keep(ctx context.Context, gen uint32, by time.Duration) error {
	if err := h.extensionLog.keep(ctx, gen, by); err != nil || h.extensions() > h.refused {
		return err
	}
	return h.refusal
}

// TestALookAsksAgainForWhatWasRefused: one extension that fails because the broker
// is busy does not give a waiting delivery up. The looks ask for it again, an eighth
// of its lease later each time, until that is over. The delivery beside it is
// extended in time, although the looks find the refused one first.
func TestALookAsksAgainForWhatWasRefused(t *testing.T) {
	const lease = 80 * time.Second
	for _, tc := range []struct {
		name    string
		refusal error
		refused int
		// beside is the lease of the one beside it. The guard looks eight times in the
		// shorter of the two.
		beside time.Duration
		// want is when the guard asks in the first two leases, in eighths of one.
		want []time.Duration
	}{
		{name: "once", refusal: errors.New("busy"), refused: 1, beside: lease, want: []time.Duration{5, 6, 11}},
		{name: "every time", refusal: errors.New("busy"), refused: 100, beside: lease, want: []time.Duration{5, 6, 7}},
		{name: "every time, at more looks", refusal: errors.New("busy"), refused: 100, beside: lease / 8, want: []time.Duration{5, 6, 7}},
		{name: "as gone", refusal: ErrLeaseLost, refused: 100, beside: lease, want: []time.Duration{5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := guardFor(t, 1, 2, guardMode{extends: true})
				start := time.Now()
				refused := &refusedExtensionLog{newExtensionLog(lease), tc.refusal, tc.refused}
				beside := newExtensionLog(tc.beside)
				g.slots[0].d = Delivery{handle: refused, gen: 1}
				g.slots[1].d = Delivery{handle: beside, gen: 1}
				// Others had to wait for as long, so the guard keeps these two. It
				// has seen the driver refuse, so it tries one of them first.
				g.waited.note(g.now(), 2*lease, lease)
				g.refused = max(g.now(), 1)
				g.admit(g.slots)
				time.Sleep(2*lease - time.Second)
				if asked := refused.eighths(start, lease); !slices.Equal(asked, tc.want) {
					t.Errorf("the refused delivery was asked for after %d eighths of a lease, want %d", asked, tc.want)
				}
				if at, ok := beside.first(); !ok || !at.Before(beside.inf.LeaseExpires) {
					t.Errorf("the one beside it was first extended at %v (%v), want it before its lease ran out at %v", at, ok, beside.inf.LeaseExpires)
				}
			})
		})
	}
}

// TestAWorkerAsksForARefusedLeaseWhileItRuns: the worker that comes to a delivery
// whose extension has failed asks once more, as for any other with too little of its
// lease left. It does not when that lease is over. The delivery goes back then,
// unless the driver refuses every extension.
func TestAWorkerAsksForARefusedLeaseWhileItRuns(t *testing.T) {
	const lease = 80 * time.Second
	for _, tc := range []struct {
		name   string
		beside bool // another delivery waits, and the driver extends its shorter lease
		starts time.Duration
		asks   int // the looks' three and the worker's
		want   bool
	}{
		{name: "while it runs", beside: true, starts: lease * 19 / 20, asks: 4, want: true},
		{name: "once it is over", beside: true, starts: lease * 21 / 20, asks: 3, want: false},
		{name: "once it is over, and the driver refuses them all", starts: lease * 21 / 20, asks: 3, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := guardFor(t, 1, 2, guardMode{extends: true})
				h := &refusedExtensionLog{newExtensionLog(lease), errors.New("busy"), 100}
				g.slots[0].d = Delivery{handle: h, gen: 1}
				waiting := g.slots[:1]
				if tc.beside {
					g.slots[1].d = Delivery{handle: newExtensionLog(lease / 8), gen: 1}
					waiting = g.slots
				}
				g.waited.note(g.now(), 2*lease, lease)
				g.admit(waiting)
				time.Sleep(tc.starts)
				if got := g.begin(g.slots[0]); got != tc.want {
					t.Errorf("begin = %v, want %v", got, tc.want)
				}
				if n := h.extensions(); n != tc.asks {
					t.Errorf("the driver was asked %d times, want %d", n, tc.asks)
				}
			})
		})
	}
}

// TestALookThatComesLateDoesNotAskAsWell: a look takes its turn at a delivery and
// asks the driver a moment later. When a worker has started on the delivery in
// between and asks for it, the look does not: its call would go on under the
// handler, and the answer would be taken for one about the next delivery in the
// slot.
func TestALookThatComesLateDoesNotAskAsWell(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lease = 80 * time.Second
		g := guardFor(t, 1, 1, guardMode{extends: true})
		g.looker.look = func() {} // the test looks by hand
		it := g.slots[0]
		h := &slowExtensionLog{extensionLog: newExtensionLog(lease), rtt: time.Second}
		it.d = Delivery{handle: h, gen: 1}
		g.admit(g.slots)
		time.Sleep(lease * 15 / 16)
		if !g.takeDue(it, round{now: g.now()}, false) {
			t.Fatal("the delivery is not due with a sixteenth of its lease left")
		}
		started := make(chan bool, 1)
		go func() { started <- g.begin(it) }()
		synctest.Wait()
		if asked, _ := g.leases.extend(&it.lease, false); asked {
			t.Error("the look asked for a delivery that a worker had started on")
		}
		if !<-started {
			t.Error("the worker gave the delivery back, want it handled")
		}
		if n := h.extensions(); n != 1 {
			t.Errorf("%d extensions, want the worker's alone", n)
		}
	})
}

// settledLog is an extensionLog that has been settled, and lostLog one whose
// settlement came too late.
type (
	settledLog struct{ *extensionLog }
	lostLog    struct{ *extensionLog }
)

func (settledLog) settled(uint32) bool { return true }
func (lostLog) lost(uint32) bool       { return true }

// TestTheSlotsOfABatchGoBackTogether: the fetch loop finds them free all at once,
// except for one that the guard has its turn at. That one is still known when the
// loop has filled the slice again that they were in.
func TestTheSlotsOfABatchGoBackTogether(t *testing.T) {
	f := newRunFree(4)
	batch, free := make([]*runItem, 4), make([]*runItem, 4)
	if n, err := f.take(t.Context(), batch); n != 4 || err != nil {
		t.Fatalf("take = %d, %v, want the four slots of the list", n, err)
	}
	kept := batch[1]
	kept.watch.h = newExtensionLog(time.Minute)
	kept.watch.turn.Store(turnTaken)
	refused := f.putAll(batch)
	if n, err := f.take(t.Context(), free); n != 3 || err != nil {
		t.Fatalf("take = %d, %v, want three slots at once", n, err)
	}
	clear(batch)
	if len(refused) != 1 || refused[0] != kept {
		t.Errorf("putAll gave back %v, want the slot that the guard has its turn at", refused)
	}
}

// TestTheSlotsOfABatchGoBackEmpty: they hold on to nothing of the messages that they had,
// as in Run (recycle). A look has taken its turn at one of them just before, in a run
// that keeps the leases of all, and that one goes back as well.
func TestTheSlotsOfABatchGoBackEmpty(t *testing.T) {
	const slots = 3
	g := guardFor(t, 1, slots, guardMode{extends: true, whole: true})
	r := &runner{c: &ConsumerHandle{reuse: true}, cfg: runConfig{concurrency: 1}, guard: g, free: g.free, leases: g.leases}
	items := make([]*runItem, slots)
	if n, err := g.free.take(t.Context(), items); n != slots || err != nil {
		t.Fatalf("take = %d, %v, want all %d slots", n, err, slots)
	}
	var pins int
	for _, it := range items {
		it.d = Delivery{handle: pinnedLog{newExtensionLog(time.Minute), &pins}, gen: 1}
		it.received = Message{Body: []byte("body")}
		it.attempts = 1
		r.hold(&it.d)
	}
	g.admit(items)
	lane := &g.held[0]
	lane.has.Store(slots)
	free := r.leaveBatch(items, lane)
	if pins != 0 {
		t.Errorf("%d records are held still, want none", pins)
	}
	g.mu.Lock()
	taken := g.takeTurn(free[1])
	g.mu.Unlock()
	if !taken {
		t.Fatal("the look took no turn at a slot that is on its way back")
	}
	r.putBack(free, lane)
	again := make([]*runItem, slots)
	if n, err := g.free.take(t.Context(), again); n != slots || err != nil {
		t.Fatalf("take = %d, %v, want all %d slots again", n, err, slots)
	}
	for i, it := range again {
		if it.d.handle != nil || it.received.Body != nil || it.attempts != 0 {
			t.Errorf("slot %d holds a message still", i)
		}
	}
}

// pinnedLog counts the records that a run holds on to.
type pinnedLog struct {
	*extensionLog
	pins *int
}

func (h pinnedLog) pin()   { *h.pins++ }
func (h pinnedLog) unpin() { *h.pins-- }

// TestAFetchGoesWhereTheFewestMessagesAre: while batches are small a fetch goes to the
// lane that has the fewest messages, and to the one whose turn it is of several. It gets as
// many as are missing from its even part, and no more than a batch of them when there is no
// more than the fetch has brought. Otherwise the whole fetch goes to the lane whose turn
// it is.
func TestAFetchGoesWhereTheFewestMessagesAre(t *testing.T) {
	g := guardFor(t, 3, 11, guardMode{extends: true})
	for _, tc := range []struct {
		most int64
		has  [3]int64
		n    int
		all  bool
		// lanes and shares are what the next three groups get.
		lanes, shares [3]int
	}{
		{most: 0, n: 11, lanes: [3]int{1, 2, 0}, shares: [3]int{11, 11, 11}},
		{most: 0, has: [3]int64{0, 5, 5}, n: 2, lanes: [3]int{1, 2, 0}, shares: [3]int{2, 2, 2}},
		{most: 2, n: 11, lanes: [3]int{1, 2, 0}, shares: [3]int{4, 4, 4}},
		{most: 2, n: 3, lanes: [3]int{1, 2, 0}, shares: [3]int{3, 3, 3}},
		{most: 2, has: [3]int64{4, 4, 1}, n: 3, lanes: [3]int{2, 2, 2}, shares: [3]int{3, 3, 3}},
		{most: 2, has: [3]int64{4, 0, 1}, n: 7, lanes: [3]int{1, 1, 1}, shares: [3]int{4, 4, 4}},
		{most: 2, has: [3]int64{5, 5, 6}, n: 2, lanes: [3]int{1, 0, 0}, shares: [3]int{1, 1, 1}},
		{most: 2, n: 1, all: true, lanes: [3]int{1, 2, 0}, shares: [3]int{1, 1, 1}},
		{most: 2, has: [3]int64{0, 1, 1}, n: 7, all: true, lanes: [3]int{0, 0, 0}, shares: [3]int{2, 2, 2}},
		{most: 8, has: [3]int64{3, 1, 1}, n: 9, all: true, lanes: [3]int{1, 2, 1}, shares: [3]int{3, 3, 3}},
	} {
		g.lanes.turn = 0
		g.most.Store(tc.most)
		for i, has := range tc.has {
			g.held[i].has.Store(has)
		}
		var lanes, shares [3]int
		for i := range lanes {
			to, n := g.share(tc.n, tc.all)
			lanes[i], shares[i] = g.lanes.pool.Route(to), n
		}
		if lanes != tc.lanes || shares != tc.shares {
			t.Errorf("%d messages, all %t, batches of %d, lanes with %v: %v go to the lanes %v, want %v to %v",
				tc.n, tc.all, tc.most, tc.has, shares, lanes, tc.shares, tc.lanes)
		}
	}
}

// TestAGroupThatIsRefusedIsNotCounted: the run ends as the fetch loop brings a group to a
// lane. Its worker would wait for that one with what it has in hand, and nobody would
// settle those messages.
func TestAGroupThatIsRefusedIsNotCounted(t *testing.T) {
	g := guardFor(t, 1, 4, guardMode{extends: true})
	if err := g.lanes.close(); err != nil {
		t.Fatal(err)
	}
	r := &runner{guard: g, lanes: g.lanes, free: g.free, fetchCtx: t.Context()}
	lead := g.slots[0]
	lead.group = g.slots[:2]
	if err := r.submitGroup(lead, g.lanes.inTurn[0]); err == nil {
		t.Fatal("a closed pool took a group")
	}
	if n := g.held[0].queued(); n != 0 {
		t.Errorf("%d messages are queued, want none", n)
	}
}

// TestABatchFitsIntoAFetch: the next batch gets no more messages than one fetch has
// brought so far, also when more of them are in the worker's hand. One that is not full
// waits for those of the next fetch.
func TestABatchFitsIntoAFetch(t *testing.T) {
	for _, tc := range []struct {
		workers, n int
		most       int64
		want       int
		full       bool
	}{
		{workers: 1, n: 4, want: 4},
		{workers: 1, n: 10, want: 10, full: true},
		{workers: 1, n: 14, want: 10, full: true},
		{workers: 1, n: 4, most: 5, want: 4},
		{workers: 1, n: 14, most: 5, want: 5, full: true},
		{workers: 2, n: 4, want: 4, full: true},
		{workers: 2, n: 14, want: 10, full: true},
		{workers: 2, n: 4, most: 5, want: 4},
		{workers: 2, n: 14, most: 5, want: 5, full: true},
	} {
		g := guardFor(t, tc.workers, 100, guardMode{extends: true})
		g.largest.Store(10)
		g.most.Store(tc.most)
		if n, full := g.fits(tc.n); n != tc.want || full != tc.full {
			t.Errorf("%d workers, %d messages in hand, at most %d: a batch of %d, full %t, want %d, %t",
				tc.workers, tc.n, tc.most, n, full, tc.want, tc.full)
		}
	}
}

// TestTheSlotsOfTwoBatchesGoBackTogether: when what is left on a lane is no more than the
// batch that has ended had, and less than the next one may have. That is the largest fetch
// for one worker, and what comes together for several, as long as no batch has taken too
// long.
func TestTheSlotsOfTwoBatchesGoBackTogether(t *testing.T) {
	for _, tc := range []struct {
		workers, n, inHand, queued int
		most                       int64
		want                       bool
	}{
		{workers: 1, n: 50, inHand: 50, most: 60, want: true},
		{workers: 1, n: 50, inHand: 20, queued: 30, most: 60, want: true},
		{workers: 1, n: 50, most: 60},
		{workers: 1, n: 40, inHand: 20, queued: 30, most: 60},
		{workers: 1, n: 50, inHand: 50, most: 50},
		{workers: 1, n: 50, inHand: 50, most: 0, want: true},
		{workers: 2, n: 50, inHand: 50, most: 60, want: true},
		{workers: 2, n: 50, inHand: 50, most: 0},
	} {
		g := guardFor(t, tc.workers, 100, guardMode{extends: true})
		g.largest.Store(100)
		lane := &g.held[0]
		lane.inHand, lane.free = g.slots[:tc.inHand], g.slots[tc.inHand:][:tc.n]
		lane.has.Store(int64(tc.inHand + tc.queued + tc.n))
		g.most.Store(tc.most)
		if got := g.fewLeft(lane, tc.n); got != tc.want {
			t.Errorf("%d workers, after a batch of %d with %d in hand and %d queued, at most %d: %t, want %t",
				tc.workers, tc.n, tc.inHand, tc.queued, tc.most, got, tc.want)
		}
		if got := lane.queued(); got != tc.queued {
			t.Errorf("%d are queued, want %d", got, tc.queued)
		}
	}
}

// TestABatchGetsWhatItsHandlerGetsThrough: once a batch has taken longer than its
// leases and lost its messages, the next ones get as many as its handler would have
// got through in three quarters of one. They get more again as full ones take less, up to
// what the largest fetch has brought, and at once any number when the driver has settled
// one that took longer than its leases.
func TestABatchGetsWhatItsHandlerGetsThrough(t *testing.T) {
	const lease = 80 * time.Second
	type step struct {
		messages int
		// after is how long the run has no batch before this one, and waits how long
		// this one waits for its worker then. The looks extend its leases once three
		// eighths of them are left.
		after, waits, takes time.Duration
		// what is what became of the last message of the batch. The others were
		// settled.
		what string
		cut  bool
		most int64 // what the next batch gets at the most, and zero for any number
	}
	for _, tc := range []struct {
		name   string
		manual bool
		steps  []step
	}{
		{name: "in any mode", steps: []step{
			{messages: 128, takes: lease * 9 / 10, what: "settled", most: 0},
			{messages: 128, takes: lease * 9 / 10, what: "lost", most: 106},
			{messages: 128, takes: lease * 7 / 10, what: "settled", most: 128},
			{messages: 128, takes: lease * 2, what: "settled", most: 0},
			{messages: 128, takes: lease * 2, what: "lost", most: 48},
			{messages: 40, takes: lease / 8, what: "settled", most: 48},
			{messages: 48, takes: lease * 3 / 2, what: "lost", most: 24},
			// Another worker had begun it before that.
			{messages: 48, takes: lease * 9 / 10, what: "settled", most: 48},
			{messages: 5, takes: lease * 2, what: "lost", most: 1},
			{messages: 1, takes: lease * 3, what: "lost", most: 1},
			{messages: 1, takes: lease * 2, what: "settled", most: 0},
		}},
		// They get no more than twice as many, and go by the slowest of late.
		{name: "one that was held up", steps: []step{
			{messages: 128, takes: lease * 4, what: "lost", most: 24},
			{messages: 24, takes: lease / 8, what: "settled", most: 25},
			{messages: 25, after: lease * 2, takes: lease / 8, what: "settled", most: 50},
			{messages: 50, takes: lease / 8, what: "settled", most: 100},
			{messages: 100, takes: lease / 8, what: "settled", most: 128},
			{messages: 100, takes: lease / 8, what: "settled", most: 128},
			{messages: 128, takes: lease / 8, what: "settled", most: 128},
		}},
		// One more fits. A quarter more does not for long, so that is tried once no batch
		// has taken too long for thirty-two leases.
		{name: "one that takes as long for each message", steps: []step{
			{messages: 128, takes: lease * 2, what: "lost", most: 48},
			{messages: 48, takes: lease * 48 / 64, what: "settled", most: 49},
			{messages: 49, takes: lease * 49 / 64, what: "settled", most: 49},
			{messages: 49, after: lease * 29, takes: lease * 49 / 64, what: "settled", most: 49},
			{messages: 49, takes: lease * 49 / 64, what: "settled", most: 61},
			{messages: 61, takes: lease * 61 / 64, what: "settled", most: 76},
			{messages: 76, takes: lease * 76 / 64, what: "lost", most: 48},
			{messages: 48, takes: lease * 48 / 64, what: "settled", most: 49},
			{messages: 49, takes: lease * 49 / 64, what: "settled", most: 49},
		}},
		{name: "one that takes as long for any number", steps: []step{
			{messages: 128, takes: lease * 40, what: "lost", most: 2},
			{messages: 2, takes: lease * 4 / 5, what: "settled", most: 2},
			{messages: 2, after: lease * 32, takes: lease * 4 / 5, what: "settled", most: 3},
			{messages: 3, takes: lease * 4 / 5, what: "settled", most: 4},
			{messages: 4, takes: lease * 4 / 5, what: "settled", most: 5},
			{messages: 9, takes: lease * 4 / 5, what: "settled", most: 11},
			{messages: 40, takes: lease * 4 / 5, what: "settled", most: 50},
		}},
		// One that has as many messages as another that was in time puts off no try of
		// a larger one.
		{name: "one that is held up now and then", steps: []step{
			{messages: 2, takes: lease * 3, what: "lost", most: 1},
			{messages: 1, takes: lease / 2, what: "settled", most: 1},
			{messages: 1, takes: lease * 3, what: "lost", most: 1},
			{messages: 1, after: lease * 111 / 4, takes: lease / 2, what: "settled", most: 1},
			{messages: 1, takes: lease / 2, what: "settled", most: 2},
			{messages: 2, takes: lease * 4 / 5, what: "settled", most: 3},
			{messages: 2, takes: lease * 3, what: "lost", most: 1},
			{messages: 1, takes: lease / 2, what: "settled", most: 2},
			{messages: 2, takes: lease * 3, what: "lost", most: 1},
			{messages: 1, takes: lease / 2, what: "settled", most: 1},
		}},
		// It waits for its next attempt, or nobody knows what became of it.
		{name: "one that is not settled", steps: []step{
			{messages: 100, takes: lease * 9 / 10, what: "open", most: 0},
			{messages: 100, waits: lease * 3 / 4, takes: lease * 4 / 5, what: "open", most: 0},
			{messages: 100, takes: lease * 3 / 2, what: "open", most: 50},
			{messages: 50, takes: lease * 9 / 10, what: "open", most: 50},
			{messages: 50, after: lease * 2, takes: lease / 5, what: "open", most: 100},
		}},
		{name: "one that was cut", steps: []step{
			{messages: 100, takes: lease, what: "open", cut: true, most: 37},
			{messages: 37, takes: lease, what: "lost", cut: true, most: 13},
			{messages: 13, takes: lease, what: "settled", cut: true, most: 4},
			{messages: 4, takes: lease / 5, what: "settled", cut: true, most: 4},
			{messages: 2, takes: lease * 3 / 2, what: "open", cut: true, most: 1},
		}},
		// It may be the handler's still, and extended.
		{name: "one that is not settled, under SettlementManual", manual: true, steps: []step{
			{messages: 100, takes: lease * 3 / 2, what: "open", most: 0},
			{messages: 100, takes: lease * 3 / 2, what: "lost", most: 50},
			{messages: 50, after: lease * 32, takes: lease * 3 / 2, what: "open", most: 50},
			{messages: 50, takes: lease * 3 / 2, what: "settled", most: 0},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := guardFor(t, 1, 128, guardMode{extends: true, manual: tc.manual})
				g.largest.Store(128)
				for i, step := range tc.steps {
					items := g.slots[:step.messages]
					for _, it := range items {
						it.d = Delivery{handle: settledLog{newExtensionLog(lease)}, gen: 1}
					}
					switch last := items[len(items)-1]; step.what {
					case "lost":
						last.d.handle = lostLog{newExtensionLog(lease)}
					case "open":
						last.d.handle = newExtensionLog(lease)
					}
					time.Sleep(step.after)
					g.admit(items)
					time.Sleep(step.waits)
					synctest.Wait()
					for _, it := range items {
						if !g.fresh(it) && !g.begin(it) {
							t.Fatalf("batch %d is not to be handled, want it to be", i)
						}
					}
					time.Sleep(step.takes)
					g.batchEnded(items, step.cut)
					if most := g.most.Load(); most != step.most {
						t.Errorf("batch %d: the next gets %d messages at the most, want %d", i, most, step.most)
					}
					for _, it := range items {
						g.finished(it)
						g.drop(it)
					}
				}
			})
		})
	}
}

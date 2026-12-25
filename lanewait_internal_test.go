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

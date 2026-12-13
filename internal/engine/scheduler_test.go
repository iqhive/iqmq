package engine

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"github.com/iqhive/iqmq/internal/clock"
	"github.com/iqhive/iqmq/internal/errcode"
	"github.com/iqhive/iqmq/internal/queue"
	"github.com/iqhive/iqmq/internal/timer"
)

// TestAWallClockStepMovesNoEngineTime pins the engine's time as a distance on
// the monotonic clock. It was the wall reading (UnixNano), so a step of the
// host's clock moved every delay, lease and time to live the engine held: a
// step back held a delayed record and an expired lease for as long as the
// step, and a step forward made a record due early.
func TestAWallClockStepMovesNoEngineTime(t *testing.T) {
	if _, ok := wallStepped(time.Now(), time.Second); !ok {
		t.Skip("time.Time is not laid out the way wallStepped relies on")
	}
	build := func(t *testing.T, clk *steppedClock, deadline time.Duration) (*Topic[int64], *Subscription[int64], *Consumer[int64]) {
		t.Helper()
		e, err := New(Config[int64]{
			Clock: clk,
			Clone: func(v int64) int64 { return v },
			DefaultTopology: TopologyConfig{
				Partitions: 1, AckDeadline: deadline, Overflow: OverflowReject,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = e.Close() })
		return queueSub(t, e)
	}
	t.Run("a step back holds no delayed record", func(t *testing.T) {
		clk := &steppedClock{}
		top, _, c := build(t, clk, -1)
		if err := top.Publish(t.Context(), Publish[int64]{Payload: 1, Size: 1, Delay: 200 * time.Millisecond}); err != nil {
			t.Fatal(err)
		}
		clk.off.Store(-int64(5 * time.Second))
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if n, err := c.Fetch(ctx, make([]Claim[int64], 1)); n != 1 {
			t.Fatalf("a record delayed by 200ms was not delivered within 2s of a five-second step back: %v", err)
		}
	})
	t.Run("a step back holds no expired lease", func(t *testing.T) {
		clk := &steppedClock{}
		top, sub, c := build(t, clk, 200*time.Millisecond)
		if err := top.Publish(t.Context(), Publish[int64]{Payload: 1, Size: 1}); err != nil {
			t.Fatal(err)
		}
		if n, _ := c.Fetch(t.Context(), make([]Claim[int64], 1)); n != 1 {
			t.Fatal("nothing to lease")
		}
		clk.off.Store(-int64(5 * time.Second))
		time.Sleep(2 * time.Second)
		if snap := sub.Inspect(); snap.Expired != 1 {
			t.Fatalf("a 200ms lease had not expired 2s after a five-second step back: %+v", snap)
		}
	})
	t.Run("a step forward makes nothing due early", func(t *testing.T) {
		clk := &steppedClock{}
		top, _, c := build(t, clk, -1)
		if err := top.Publish(t.Context(), Publish[int64]{Payload: 1, Size: 1, Delay: 30 * time.Second}); err != nil {
			t.Fatal(err)
		}
		clk.off.Store(int64(time.Minute))
		if n, _ := c.Fetch(poll(t), make([]Claim[int64], 1)); n != 0 {
			t.Fatal("a record delayed by 30s was delivered at once after a one-minute step forward")
		}
	})
}

// wallStepped returns t with its wall-clock reading moved by d and its
// monotonic reading kept, which is what time.Now returns once the host's
// clock has been stepped: a step moves the wall reading only. The time
// package builds no such value, so it puts t's monotonic reading into
// t.Add(d), whose wall reading is the stepped one. ok is false when t has no
// monotonic reading or time.Time is not laid out the way this relies on.
func wallStepped(t time.Time, d time.Duration) (stepped time.Time, ok bool) {
	type layout struct {
		wall uint64
		ext  int64
		loc  *time.Location
	}
	if unsafe.Sizeof(t) != unsafe.Sizeof(layout{}) {
		return t, false
	}
	u := t.Add(d)
	(*layout)(unsafe.Pointer(&u)).ext = (*layout)(unsafe.Pointer(&t)).ext
	return u, u.Sub(t) == 0 && u.Round(0).Sub(t.Round(0)) == d
}

// steppedClock is the real clock of a host whose wall clock has been stepped
// by off. Now's wall reading moves; its monotonic reading and the timers,
// which the runtime runs on the monotonic clock, do not.
type steppedClock struct{ off atomic.Int64 }

func (c *steppedClock) Now() time.Time {
	t, _ := wallStepped(time.Now(), time.Duration(c.off.Load()))
	return t
}

func (c *steppedClock) NewTimer(d time.Duration) clock.Timer { return clock.Real{}.NewTimer(d) }

// TestSchedulerNeverEarly: a delayed record is not delivered one instant
// before its due time, and is delivered as soon as it comes due — without
// anybody asking. The engine scheduler is what moves it, so the test never
// fetches until after the record must already be ready.
func TestSchedulerNeverEarly(t *testing.T) {
	for _, a := range Arches() {
		t.Run(a.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newTestEngine(t, KindSet{Arch: a}, TopologyConfig{Partitions: 1})
				top, sub, c := queueSub(t, e)
				const delay = 50 * time.Millisecond
				if err := top.Publish(context.Background(), Publish[int64]{
					Payload: 1, Size: 1, Delay: delay,
				}); err != nil {
					t.Fatal(err)
				}
				dst := make([]Claim[int64], 1)
				elapsed := time.Duration(0)
				for _, at := range []time.Duration{0, delay / 2, delay - time.Millisecond} {
					time.Sleep(at - elapsed)
					elapsed = at
					synctest.Wait()
					if n, _ := c.Fetch(poll(t), dst); n != 0 {
						t.Fatalf("delivered %v before the due time", at)
					}
					if s := sub.Inspect(); s.Delayed != 1 || s.Ready != 0 {
						t.Fatalf("at %v: %+v", at, s)
					}
				}
				// One tick past the due time the scheduler has moved it into
				// the ready set on its own.
				time.Sleep(2 * time.Millisecond)
				synctest.Wait()
				if s := sub.Inspect(); s.Ready != 1 || s.Delayed != 0 {
					t.Fatalf("the scheduler did not promote the record: %+v", s)
				}
				if n, _ := c.Fetch(poll(t), dst); n != 1 || dst[0].Payload != 1 {
					t.Fatalf("fetch after the due time: n=%d", n)
				}
			})
		})
	}
}

// TestSchedulerWakesParkedConsumer: a consumer parked on an empty
// subscription is woken by the scheduler when a delayed record comes due,
// with no fetch in between. Under synctest a wake-up that never comes is a
// bubble deadlock, so this also proves the notification is not lost.
func TestSchedulerWakesParkedConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newTestEngine(t, KindSet{}, TopologyConfig{Partitions: 1})
		top, _, c := queueSub(t, e)
		if err := top.Publish(context.Background(), Publish[int64]{
			Payload: 7, Size: 1, Delay: 250 * time.Millisecond,
		}); err != nil {
			t.Fatal(err)
		}
		done := make(chan int64, 1)
		go func() {
			dst := make([]Claim[int64], 1)
			n, err := c.Fetch(context.Background(), dst)
			if err != nil || n != 1 {
				done <- -1
				return
			}
			done <- dst[0].Payload
		}()
		synctest.Wait()
		select {
		case v := <-done:
			t.Fatalf("the fetch returned %d before the record was due", v)
		default:
		}
		time.Sleep(300 * time.Millisecond)
		if v := <-done; v != 7 {
			t.Fatalf("the parked consumer received %d", v)
		}
	})
}

// manualClock is a clock whose time moves only when the test sets it and
// whose timers fire only when the test fires them, so the order between the
// engine's scheduler and a caller is the test's to choose. clock.Fake fires a
// timer as its time reaches it, which is the one thing these tests must keep
// apart.
type manualClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*manualTimer
}

type manualTimer struct {
	c     *manualClock
	ch    chan time.Time
	at    time.Time
	armed bool
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) NewTimer(d time.Duration) clock.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &manualTimer{c: c, ch: make(chan time.Time, 1), at: c.now.Add(d), armed: true}
	c.timers = append(c.timers, t)
	return t
}

func (t *manualTimer) C() <-chan time.Time { return t.ch }

func (t *manualTimer) Stop() bool {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	was := t.armed
	t.armed = false
	return was
}

func (t *manualTimer) Reset(d time.Duration) bool {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	was := t.armed
	t.at, t.armed = t.c.now.Add(d), true
	return was
}

// set moves the time by d without firing anything.
func (c *manualClock) set(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// fire fires every armed timer whose time has come.
func (c *manualClock) fire() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, t := range c.timers {
		if t.armed && !t.at.After(c.now) {
			t.armed = false
			select {
			case t.ch <- c.now:
			default:
			}
		}
	}
}

// waitArmed waits until a timer is armed for d from now: the scheduler asleep
// until a delayed record's due time.
func (c *manualClock) waitArmed(t *testing.T, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		c.mu.Lock()
		at := c.now.Add(d)
		armed := false
		for _, tm := range c.timers {
			armed = armed || tm.armed && tm.at.Equal(at)
		}
		c.mu.Unlock()
		if armed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the scheduler never went to sleep until %v from now", d)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestADelayedRecordPromotedOutsideTheTickWakesAParkedFetch: a delayed record
// that came due was moved into the ready set by whoever looked at the store
// first, and only the scheduler's tick woke the consumers, for the records
// its own promotion had moved. A Subscription.Inspect (the memory broker's
// Stats and Inspect, and WaitIdle), or a claim that took fewer records than
// came due, ran between the due time and the tick, so the tick promoted
// nothing and woke nobody: a fetch parked on the subscription stayed parked
// beside a ready record until something else woke it. The tick now wakes the
// consumers for every record that came due since the last one, whoever moved
// it.
func TestADelayedRecordPromotedOutsideTheTickWakesAParkedFetch(t *testing.T) {
	for _, a := range Arches() {
		for _, by := range []string{"inspect", "claim"} {
			t.Run(a.String()+"/"+by, func(t *testing.T) {
				clk := &manualClock{now: time.Unix(1_700_000_000, 0)}
				e, err := New(Config[int64]{
					Kinds: KindSet{Arch: a}, Clock: clk, Clone: func(v int64) int64 { return v },
					DefaultTopology: TopologyConfig{Partitions: 1, AckDeadline: -1},
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = e.Close() })
				top, sub, idle := queueSub(t, e)
				busy, err := sub.Attach(ConsumerConfig{})
				if err != nil {
					t.Fatal(err)
				}
				const delay = 10 * time.Millisecond
				for i := range 2 {
					if err := top.Publish(context.Background(), Publish[int64]{
						Payload: int64(i), Size: 1, Delay: delay,
					}); err != nil {
						t.Fatal(err)
					}
				}
				clk.waitArmed(t, delay)
				fctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				got := make(chan int, 1)
				go func() {
					dst := make([]Claim[int64], 1)
					n, _ := idle.Fetch(fctx, dst)
					got <- n
				}()
				for !sub.HasWaiters() {
					time.Sleep(time.Millisecond)
				}
				// The fetch has registered; give it the moment it takes to
				// look at the lane again and park.
				time.Sleep(50 * time.Millisecond)
				clk.set(delay) // due, and the scheduler has not ticked
				switch by {
				case "inspect":
					if s := sub.Inspect(); s.Ready != 2 {
						t.Fatalf("Inspect before the tick: %+v", s)
					}
				case "claim":
					// A fetch of one takes one of the two records that came due.
					if n, _ := busy.Fetch(poll(t), make([]Claim[int64], 1)); n != 1 {
						t.Fatalf("the busy consumer's fetch took %d records, want 1", n)
					}
				}
				clk.fire() // the scheduler ticks the lane
				select {
				case n := <-got:
					if n != 1 {
						t.Fatalf("the parked fetch returned %d records, want 1", n)
					}
				case <-time.After(2 * time.Second):
					t.Fatalf("the fetch is still parked 2s after the scheduler ticked, beside %+v", sub.Inspect())
				}
			})
		}
	}
}

// TestAnEarlyPromotionKeepsTheLaneArmed is the store's half of
// TestADelayedRecordPromotedOutsideTheTickWakesAParkedFetch, for the tick that
// has already run when the record is moved: one the scheduler made for an
// earlier event, whose re-arm then asks the store for its next time. A store
// that a depth read had emptied of delayed records answered none, so no tick
// came to announce the record. Until Promote has reported it, the store names
// a time that has passed, which the lane turns into a tick a moment later.
func TestAnEarlyPromotionKeepsTheLaneArmed(t *testing.T) {
	for _, a := range Arches() {
		t.Run(a.String(), func(t *testing.T) {
			clk := &manualClock{now: time.Unix(1_700_000_000, 0)}
			e, err := New(Config[int64]{
				Kinds: KindSet{Arch: a}, Clock: clk, Clone: func(v int64) int64 { return v },
				DefaultTopology: TopologyConfig{Partitions: 1, AckDeadline: -1},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = e.Close() })
			top, sub, c := queueSub(t, e)
			const delay = 10 * time.Millisecond
			if err := top.Publish(context.Background(), Publish[int64]{Payload: 1, Size: 1, Delay: delay}); err != nil {
				t.Fatal(err)
			}
			// The scheduler goes to sleep until the due time first: one that
			// handled the publication's wake after the clock moved would tick
			// the lane itself, between the test's calls.
			clk.waitArmed(t, delay)
			// A consumer looks before the record is due, as one woken by
			// the publication does, which takes a shared log's slot into
			// the subscription's own delayed structure.
			if n, _ := c.Fetch(poll(t), make([]Claim[int64], 1)); n != 0 {
				t.Fatalf("fetched %d records before the due time", n)
			}
			clk.set(delay)
			if s := sub.Inspect(); s.Ready != 1 {
				t.Fatalf("Inspect: %+v", s)
			}
			st := sub.lanes[0].store
			if at, now := st.Next(), e.now(); at == 0 || at > now {
				t.Fatalf("after a depth read promoted the record, Next = %d at %d, want a time that has passed", at, now)
			}
			if n := st.Promote(e.now()); n != 1 {
				t.Fatalf("Promote reported %d records, want the 1 the depth read moved", n)
			}
			if at := st.Next(); at != 0 {
				t.Fatalf("once Promote reported the record, Next = %d, want 0", at)
			}
			// A claim that takes every record it promotes leaves none to
			// announce, and so asks for no tick that would wake every waiter
			// for nothing. The scheduler stays asleep: its timer for the
			// first record was never fired, and the second is later.
			if err := top.Publish(context.Background(), Publish[int64]{Payload: 2, Size: 1, Delay: delay}); err != nil {
				t.Fatal(err)
			}
			clk.set(delay)
			if n, _ := c.Fetch(poll(t), make([]Claim[int64], 4)); n != 2 {
				t.Fatalf("the fetch took %d records, want both", n)
			}
			if at := st.Next(); at != 0 {
				t.Fatalf("after a claim took everything it promoted, Next = %d, want 0", at)
			}
			if n := st.Promote(e.now()); n != 0 {
				t.Fatalf("after a claim took everything it promoted, Promote reported %d, want 0", n)
			}
		})
	}
}

// firingScheduler is a store's delayed structure that calls during once from
// inside its next Fire, with the records fired out and the store mutex still
// held by the promotion that fired them.
type firingScheduler struct {
	timer.Scheduler[*Envelope[int64]]
	during func()
}

func (s *firingScheduler) Fire(now int64, dst []*timer.Entry[*Envelope[int64]]) []*timer.Entry[*Envelope[int64]] {
	dst = s.Scheduler.Fire(now, dst)
	if during := s.during; during != nil {
		s.during = nil
		during()
	}
	return dst
}

// duringPromotion has st call during from inside its next promotion.
func duringPromotion(t *testing.T, st partitionStore[int64], during func()) {
	t.Helper()
	switch st := st.(type) {
	case *persubStore[int64]:
		st.delayed = &firingScheduler{Scheduler: st.delayed, during: during}
	case *chanStore[int64]:
		st.delayed = &firingScheduler{Scheduler: st.delayed, during: during}
	case *logStore[int64]:
		st.delayed = &firingScheduler{Scheduler: st.delayed, during: during}
	case *priorityStore[int64]:
		duringPromotion(t, st.rings[0], during)
	default:
		t.Fatalf("no delayed structure known for %T", st)
	}
}

// TestALaneLookedAtDuringAnEarlyPromotionStillAnnouncesIt: the scheduler
// re-arms a lane, or ticks it, while a Subscription.Inspect is promoting a
// record that has just come due. The store looked for an announcement first
// and only then waited for the mutex the promotion held, so it found neither
// the record delayed nor, any more, a reason to look again: the re-arm asked
// for no tick, which left a fetch parked beside the record with nothing to
// wake it, and the tick reported nothing. The store now looks for the
// announcement once the promotion is over.
func TestALaneLookedAtDuringAnEarlyPromotionStillAnnouncesIt(t *testing.T) {
	const delay = 10 * time.Millisecond
	looks := []struct {
		name, fn string
		look     func(ln *lane[int64], now int64) bool
	}{
		{"re-arm", "Store[...]).Next(", func(ln *lane[int64], _ int64) bool {
			ln.armed.Store(0) // as scheduler.fire leaves it before the re-arm
			ln.rearm()
			return ln.armed.Load() != 0
		}},
		{"tick", "Store[...]).Promote(", func(ln *lane[int64], now int64) bool {
			return ln.store.Promote(now) == 1
		}},
	}
	for _, a := range Arches() {
		for _, priority := range []bool{false, true} {
			if priority && a == LogCursor {
				continue // a shared log has no priority levels
			}
			for _, l := range looks {
				name := a.String() + "/" + l.name
				if priority {
					name = a.String() + "/priority/" + l.name
				}
				t.Run(name, func(t *testing.T) {
					clk := &manualClock{now: time.Unix(1_700_000_000, 0)}
					e, err := New(Config[int64]{
						Kinds: KindSet{Arch: a}, Clock: clk, Clone: func(v int64) int64 { return v },
						DefaultTopology: TopologyConfig{Partitions: 1, AckDeadline: -1, Priority: priority},
					})
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = e.Close() })
					top, sub, c := queueSub(t, e)
					ln := sub.lanes[0]
					if _, ok := ln.store.(*priorityStore[int64]); ok != priority {
						t.Fatalf("the lane's store is a %T", ln.store)
					}
					if err := top.Publish(context.Background(), Publish[int64]{Payload: 1, Size: 1, Delay: delay}); err != nil {
						t.Fatal(err)
					}
					clk.waitArmed(t, delay)
					// A look before the due time takes a shared log's slot
					// into the subscription's own delayed structure.
					if n, _ := c.Fetch(poll(t), make([]Claim[int64], 1)); n != 0 {
						t.Fatalf("fetched %d records before the due time", n)
					}
					clk.set(delay)
					announced := make(chan bool, 1)
					duringPromotion(t, ln.store, func() {
						go func() { announced <- l.look(ln, e.now()) }()
						waitBlockedOnMutexIn(t, l.fn)
					})
					if s := sub.Inspect(); s.Ready != 1 {
						t.Fatalf("Inspect: %+v", s)
					}
					if !<-announced {
						t.Fatal("nothing announces the record the Inspect promoted")
					}
				})
			}
		}
	}
}

// TestAPromotionIsAnnouncedBeforeItLeavesTheDelayedCount: Next and Promote
// look at a store with nothing delayed without its mutex, so whoever sees the
// last delayed record leave the count has to find its announcement there
// already. Counted the other way round, a look between the two saw neither.
func TestAPromotionIsAnnouncedBeforeItLeavesTheDelayedCount(t *testing.T) {
	var (
		persub  persubStore[int64]
		channel chanStore[int64]
		log     logStore[int64]
	)
	for _, st := range []struct {
		name          string
		ndelay, early *atomic.Int32
		promoted      func(n, announce int)
	}{
		{"persub", &persub.ndelay, &persub.early, persub.promoted},
		{"chan", &channel.ndelay, &channel.early, channel.promoted},
		{"log", &log.ndelay, &log.early, log.promoted},
	} {
		t.Run(st.name, func(t *testing.T) {
			const rounds = 20000
			// until spins, because the gap it looks for is one instruction
			// wide, and yields now and then for a test run on one CPU.
			until := func(ok func() bool) {
				for spins := 1; !ok(); spins++ {
					if spins%1000 == 0 {
						runtime.Gosched()
					}
				}
			}
			var round, looking, looked atomic.Int32
			missed := 0
			done := make(chan struct{})
			go func() {
				defer close(done)
				for r := int32(1); r <= rounds; r++ {
					until(func() bool { return round.Load() == r })
					looking.Store(r)
					until(func() bool { return st.ndelay.Load() == 0 })
					if st.early.Load() == 0 {
						missed++
					}
					looked.Store(r)
				}
			}()
			for r := int32(1); r <= rounds; r++ {
				st.early.Store(0)
				st.ndelay.Store(1)
				round.Store(r)
				until(func() bool { return looking.Load() == r })
				st.promoted(1, 1)
				until(func() bool { return looked.Load() == r })
			}
			<-done
			if missed > 0 {
				t.Fatalf("%d of %d looks found nothing delayed and nothing announced", missed, rounds)
			}
		})
	}
}

// reservedQueue is a lane's ready queue with a publisher's reservation at its
// head, as the lock-free kinds (SeqMPMC, Disruptor, ShardedMPMC) have one
// between a publisher's reserving the next slot and its writing it: a pop
// answers nothing, though the records behind the slot are queued, and Len
// counts the slot.
type reservedQueue[T any] struct {
	queue.Queue[T]
}

func (q reservedQueue[T]) TryPop() (T, bool) {
	var zero T
	return zero, false
}

func (q reservedQueue[T]) PopBatch([]T) int { return 0 }

func (q reservedQueue[T]) Len() int { return q.Queue.Len() + 1 }

// TestAClaimStoppedByAReservedSlotAnnouncesWhatItPromoted: a claim that took
// fewer records than it asked for announced none of the ones it promoted, on
// the reading that it had emptied the store. With a lock-free queue kind it
// may have stopped at a publisher's reserved slot instead, the records it
// promoted still queued behind it, and a fetch parked beside them was told
// nothing. The claim announces them while the queue still counts anything.
func TestAClaimStoppedByAReservedSlotAnnouncesWhatItPromoted(t *testing.T) {
	clk := &manualClock{now: time.Unix(1_700_000_000, 0)}
	e, err := New(Config[int64]{
		Kinds: KindSet{Arch: PerSubEnvelopes, Queue: queue.MutexRing}, Clock: clk,
		Clone:           func(v int64) int64 { return v },
		DefaultTopology: TopologyConfig{Partitions: 1, AckDeadline: -1},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	top, sub, c := queueSub(t, e)
	const delay = 10 * time.Millisecond
	if err := top.Publish(context.Background(), Publish[int64]{Payload: 1, Size: 1, Delay: delay}); err != nil {
		t.Fatal(err)
	}
	clk.waitArmed(t, delay)
	st := sub.lanes[0].store.(*persubStore[int64])
	held := st.ready
	st.ready = readyQueue[*Envelope[int64]]{q: reservedQueue[*Envelope[int64]]{Queue: held.q}}
	clk.set(delay)
	if n, _ := c.Fetch(poll(t), make([]Claim[int64], 4)); n != 0 {
		t.Fatalf("the fetch took %d records past the reserved slot", n)
	}
	if at, now := st.Next(), e.now(); at == 0 || at > now {
		t.Fatalf("after a claim stopped at a reserved slot with the record it promoted behind it, Next = %d at %d, "+
			"want a time that has passed", at, now)
	}
	if n := st.Promote(e.now()); n != 1 {
		t.Fatalf("Promote reported %d records, want the 1 the claim promoted and left", n)
	}
	st.ready = held // the publisher writes its slot
	if n, _ := c.Fetch(poll(t), make([]Claim[int64], 4)); n != 1 {
		t.Fatalf("once the slot was written the fetch took %d records, want the promoted one", n)
	}
}

// TestSchedulerExpiresLease: the lease deadline of a delivery is reclaimed by
// the scheduler at the deadline, without a fault call, and the record is
// redelivered with its attempt count raised.
func TestSchedulerExpiresLease(t *testing.T) {
	for _, a := range Arches() {
		t.Run(a.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newTestEngine(t, KindSet{Arch: a}, TopologyConfig{
					Partitions: 1, AckDeadline: 40 * time.Millisecond,
				})
				top, sub, c := queueSub(t, e)
				if err := top.Publish(context.Background(), Publish[int64]{Payload: 1, Size: 1}); err != nil {
					t.Fatal(err)
				}
				dst := make([]Claim[int64], 1)
				if n, _ := c.Fetch(poll(t), dst); n != 1 {
					t.Fatal("nothing fetched")
				}
				time.Sleep(20 * time.Millisecond)
				synctest.Wait()
				if s := sub.Inspect(); s.InFlight != 1 || s.Expired != 0 {
					t.Fatalf("a live lease was reclaimed: %+v", s)
				}
				time.Sleep(30 * time.Millisecond)
				synctest.Wait()
				s := sub.Inspect()
				if s.InFlight != 0 || s.Ready != 1 || s.Expired != 1 || s.Requeued != 1 {
					t.Fatalf("the deadline did not reclaim the lease: %+v", s)
				}
				if err := c.Ack(dst[0].Env, dst[0].Gen); !errors.Is(err, errcode.ErrLeaseLost) {
					t.Fatalf("ack after expiry: %v", err)
				}
				if n, _ := c.Fetch(poll(t), dst); n != 1 || dst[0].Info.Attempts != 2 {
					t.Fatalf("redelivery: n=%d attempts=%d", n, dst[0].Info.Attempts)
				}
			})
		})
	}
}

// TestSchedulerExtendMovesTheDeadline: an extension moves the lane's
// scheduler entry with it, so the lease survives the deadline it had and
// expires at the one it was given.
func TestSchedulerExtendMovesTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newTestEngine(t, KindSet{}, TopologyConfig{
			Partitions: 1, AckDeadline: 30 * time.Millisecond,
		})
		top, sub, c := queueSub(t, e)
		if err := top.Publish(context.Background(), Publish[int64]{Payload: 1, Size: 1}); err != nil {
			t.Fatal(err)
		}
		dst := make([]Claim[int64], 1)
		if n, _ := c.Fetch(poll(t), dst); n != 1 {
			t.Fatal("nothing fetched")
		}
		if err := c.Extend(dst[0].Env, dst[0].Gen, 100*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		// Past the original deadline, still in flight.
		time.Sleep(60 * time.Millisecond)
		synctest.Wait()
		if s := sub.Inspect(); s.InFlight != 1 || s.Expired != 0 {
			t.Fatalf("the extended lease expired at its old deadline: %+v", s)
		}
		// Past the extended one, reclaimed.
		time.Sleep(50 * time.Millisecond)
		synctest.Wait()
		if s := sub.Inspect(); s.InFlight != 0 || s.Expired != 1 {
			t.Fatalf("the extended deadline did not reclaim the lease: %+v", s)
		}
		// An extension shorter than what the lease has left leaves the
		// deadline where it was.
		if n, _ := c.Fetch(poll(t), dst); n != 1 {
			t.Fatal("nothing redelivered")
		}
		if err := c.Extend(dst[0].Env, dst[0].Gen, 5*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		if s := sub.Inspect(); s.InFlight != 1 || s.Expired != 1 {
			t.Fatalf("a short extension brought the deadline forward: %+v", s)
		}
		time.Sleep(25 * time.Millisecond)
		synctest.Wait()
		if s := sub.Inspect(); s.InFlight != 0 || s.Expired != 2 {
			t.Fatalf("the lease outlived the deadline it was granted: %+v", s)
		}
	})
}

// TestAnExtensionNeverShortensALease: Extend moves a deadline to at least d
// from now. A lease granted under AckDeadline -1 never expires, and extending
// it by a second used to give it a deadline a second away, so the lease the
// handler asked to keep was reclaimed and its settlement lost. A finite lease
// with longer left than the extension keeps the deadline it has.
func TestAnExtensionNeverShortensALease(t *testing.T) {
	t.Run("never", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e := newTestEngine(t, KindSet{}, TopologyConfig{Partitions: 1, AckDeadline: -1})
			top, sub, c := queueSub(t, e)
			if err := top.Publish(context.Background(), Publish[int64]{Payload: 1, Size: 1}); err != nil {
				t.Fatal(err)
			}
			dst := make([]Claim[int64], 1)
			if n, _ := c.Fetch(poll(t), dst); n != 1 {
				t.Fatal("nothing fetched")
			}
			if err := c.Extend(dst[0].Env, dst[0].Gen, time.Second); err != nil {
				t.Fatal(err)
			}
			time.Sleep(2 * time.Second)
			synctest.Wait()
			if s := sub.Inspect(); s.InFlight != 1 || s.Expired != 0 {
				t.Fatalf("a lease that never expires expired after an extension: %+v", s)
			}
			if err := c.Ack(dst[0].Env, dst[0].Gen); err != nil {
				t.Fatalf("ack after the extension: %v", err)
			}
		})
	})
	t.Run("finite", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			e := newTestEngine(t, KindSet{}, TopologyConfig{Partitions: 1, AckDeadline: time.Minute})
			top, sub, c := queueSub(t, e)
			if err := top.Publish(context.Background(), Publish[int64]{Payload: 1, Size: 1}); err != nil {
				t.Fatal(err)
			}
			dst := make([]Claim[int64], 1)
			if n, _ := c.Fetch(poll(t), dst); n != 1 {
				t.Fatal("nothing fetched")
			}
			if err := c.Extend(dst[0].Env, dst[0].Gen, time.Second); err != nil {
				t.Fatal(err)
			}
			time.Sleep(2 * time.Second)
			synctest.Wait()
			if s := sub.Inspect(); s.InFlight != 1 || s.Expired != 0 {
				t.Fatalf("an extension of 1s cut a lease with a minute left: %+v", s)
			}
			if err := c.Ack(dst[0].Env, dst[0].Gen); err != nil {
				t.Fatalf("ack after the extension: %v", err)
			}
		})
	})
}

// TestSchedulerBubbleExit: the scheduler goroutine is durably blocked while
// it has nothing to do and exits when the engine closes, so a bubble that
// built an engine can end. A goroutine that ticked, spun or outlived Close
// would deadlock the bubble instead of failing here.
func TestSchedulerBubbleExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, err := New(Config[int64]{
			Clone:           func(v int64) int64 { return v },
			DefaultTopology: TopologyConfig{Partitions: 2, AckDeadline: time.Second},
		})
		if err != nil {
			t.Fatal(err)
		}
		top, err := e.CreateTopic("t", TopologyConfig{})
		if err != nil {
			t.Fatal(err)
		}
		sub, err := top.Subscribe("s", SubscriptionConfig{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sub.Attach(ConsumerConfig{}); err != nil {
			t.Fatal(err)
		}
		for i := range 8 {
			if err := top.Publish(context.Background(), Publish[int64]{
				Payload: int64(i), Size: 1, Partition: i % 2,
				Delay: time.Duration(i+1) * time.Second,
			}); err != nil {
				t.Fatal(err)
			}
		}
		// An idle engine parks: the bubble reaches a durably blocked state
		// with records still scheduled.
		synctest.Wait()
		if s := sub.Inspect(); s.Delayed != 8 {
			t.Fatalf("%+v", s)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		// Close joins the goroutine, so nothing of the engine is left in the
		// bubble; a second Close is a no-op.
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestWaitIdleIsSchedulerDriven: WaitIdle returns as soon as the last record
// leaves, and the delayed mode waits for the scheduler to release the ones
// that are still holding their due time.
func TestWaitIdleIsSchedulerDriven(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newTestEngine(t, KindSet{}, TopologyConfig{Partitions: 1})
		top, _, c := queueSub(t, e)
		if err := top.Publish(context.Background(), Publish[int64]{
			Payload: 1, Size: 1, Delay: 100 * time.Millisecond,
		}); err != nil {
			t.Fatal(err)
		}
		// Nothing is deliverable, so the delivered mode is already idle.
		if err := e.WaitIdle(context.Background(), IdleDelivered); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- e.WaitIdle(context.Background(), IdleIncludingDelayed) }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("WaitIdle returned %v while a record was still delayed", err)
		default:
		}
		// Let the record come due, then take it and settle it: the last
		// record to leave wakes the waiter.
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()
		dst := make([]Claim[int64], 1)
		if n, _ := c.Fetch(poll(t), dst); n != 1 {
			t.Fatal("the delayed record never came due")
		}
		if err := c.Ack(dst[0].Env, dst[0].Gen); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatalf("WaitIdle: %v", err)
		}
	})
}

// TestRecordTimeToLive: a record that outlives its time to live is dropped by
// the scheduler and never delivered, whatever the architecture holding it.
func TestRecordTimeToLive(t *testing.T) {
	for _, a := range Arches() {
		t.Run(a.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newTestEngine(t, KindSet{Arch: a}, TopologyConfig{Partitions: 1})
				top, sub, c := queueSub(t, e)
				// One record that expires, one that does not.
				if err := top.Publish(context.Background(), Publish[int64]{
					Payload: 1, Size: 1, TTL: 40 * time.Millisecond,
				}); err != nil {
					t.Fatal(err)
				}
				if err := top.Publish(context.Background(), Publish[int64]{Payload: 2, Size: 1}); err != nil {
					t.Fatal(err)
				}
				time.Sleep(20 * time.Millisecond)
				synctest.Wait()
				if s := sub.Inspect(); s.Ready != 2 || s.Dropped != 0 {
					t.Fatalf("a live record was discarded: %+v", s)
				}
				time.Sleep(30 * time.Millisecond)
				synctest.Wait()
				s := sub.Inspect()
				if s.Ready != 1 || s.Dropped != 1 || !s.Conserved() {
					t.Fatalf("the time to live was not enforced: %+v", s)
				}
				dst := make([]Claim[int64], 2)
				n, _ := c.Fetch(poll(t), dst)
				if n != 1 || dst[0].Payload != 2 {
					t.Fatalf("an expired record was delivered: n=%d payload=%d", n, dst[0].Payload)
				}
			})
		})
	}
}

// TestTimeToLiveOnDelayedRecord: the time to live of a delayed publication
// runs from its delivery time, so a record with a delay longer than its time
// to live is still delivered, and one that is not taken in time is dropped
// where it waits.
func TestTimeToLiveOnDelayedRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newTestEngine(t, KindSet{}, TopologyConfig{Partitions: 1})
		top, sub, c := queueSub(t, e)
		if err := top.Publish(context.Background(), Publish[int64]{
			Payload: 1, Size: 1, Delay: 100 * time.Millisecond, TTL: 20 * time.Millisecond,
		}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(105 * time.Millisecond)
		synctest.Wait()
		dst := make([]Claim[int64], 1)
		if n, _ := c.Fetch(poll(t), dst); n != 1 {
			t.Fatal("the delayed record was discarded before it was due")
		}
		if err := c.Ack(dst[0].Env, dst[0].Gen); err != nil {
			t.Fatal(err)
		}
		// A second one nobody takes is dropped once its time to live passes.
		if err := top.Publish(context.Background(), Publish[int64]{
			Payload: 2, Size: 1, Delay: 10 * time.Millisecond, TTL: 20 * time.Millisecond,
		}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(40 * time.Millisecond)
		synctest.Wait()
		if s := sub.Inspect(); s.Ready != 0 || s.Dropped != 1 {
			t.Fatalf("%+v", s)
		}
		if n := e.Faults().ExpireRecords(); n != 0 {
			t.Fatalf("the scheduler left %d expired records behind", n)
		}
	})
}

// TestTimeToLiveOnRequeue: a record whose time to live ran out while it was
// in flight is released rather than redelivered.
func TestTimeToLiveOnRequeue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newTestEngine(t, KindSet{}, TopologyConfig{Partitions: 1, AckDeadline: -1})
		top, sub, c := queueSub(t, e)
		if err := top.Publish(context.Background(), Publish[int64]{
			Payload: 1, Size: 1, TTL: 20 * time.Millisecond,
		}); err != nil {
			t.Fatal(err)
		}
		dst := make([]Claim[int64], 1)
		if n, _ := c.Fetch(poll(t), dst); n != 1 {
			t.Fatal("nothing fetched")
		}
		time.Sleep(40 * time.Millisecond)
		synctest.Wait()
		// In flight, the lease governs the record: it is still there.
		if s := sub.Inspect(); s.InFlight != 1 {
			t.Fatalf("an in-flight record was discarded: %+v", s)
		}
		if err := c.Nack(dst[0].Env, dst[0].Gen, 0); err != nil {
			t.Fatal(err)
		}
		s := sub.Inspect()
		if s.Ready != 0 || s.Dropped != 1 || !s.Conserved() {
			t.Fatalf("an expired record was requeued: %+v", s)
		}
	})
}

// TestNoteTimeToLiveDuringSweep: an expiry the lane holds covers every later
// one, including once it has passed. A value that has passed is one the sweep
// has not taken yet, and lane.expireTTL takes the value it acts on before it
// scans the store, while a publication notes its expiry only once its record
// is in the store (lane.admit). So the sweep that takes the passed value scans
// after the record arrived and finds it, and a sweep that took the value
// earlier has left the lane with nothing for the publication to read as
// covering it.
//
// A passed value used to be replaced by the later expiry instead. The
// scheduler then woke for the passed one, found the lane's expiry ahead and
// swept nothing, and under steady publishing the next publication did the
// same to the new value: the sweep never ran
// (TestTimeToLiveSweepRunsUnderSteadyPublishing).
func TestNoteTimeToLiveDuringSweep(t *testing.T) {
	e := newTestEngine(t, KindSet{}, TopologyConfig{Partitions: 1})
	_, sub, _ := queueSub(t, e)
	ln := sub.lanes[0]
	now := e.now()
	mine := now + int64(time.Minute)

	ln.ttlAt.Store(now - 1) // the value a sweep is due to act on
	ln.noteTTL(mine)
	if got := ln.ttlAt.Load(); got != now-1 {
		t.Fatalf("a later expiry (%d) replaced the one the sweep is due for (%d): the lane's expiry is now %d",
			mine, now-1, got)
	}
	// A sweep that finds nothing leaves the lane with nothing to wake for.
	if n := ln.expireTTL(now); n != 0 {
		t.Fatalf("the sweep dropped %d records from an empty lane", n)
	}
	if got := ln.ttlAt.Load(); got != 0 {
		t.Fatalf("the lane is still armed for %d after an empty sweep", got)
	}
	ln.noteTTL(mine)
	if got := ln.ttlAt.Load(); got != mine {
		t.Fatalf("a lane with no expiry noted %d, want %d", got, mine)
	}
	// A live expiry that is already earlier covers a later one, which is what
	// keeps the publish path off the atomic in the common case.
	ln.noteTTL(now + int64(2*time.Minute))
	if got := ln.ttlAt.Load(); got != mine {
		t.Fatalf("the lane moved its expiry later, to %d", got)
	}
	// An earlier one takes its place.
	sooner := now + int64(time.Second)
	ln.noteTTL(sooner)
	if got := ln.ttlAt.Load(); got != sooner {
		t.Fatalf("the lane kept %d over the earlier %d", got, sooner)
	}
	// A record with no time to live notes nothing.
	before := ln.ttlAt.Load()
	ln.noteTTL(0)
	if got := ln.ttlAt.Load(); got != before {
		t.Fatalf("a record without a time to live changed the lane expiry to %d", got)
	}
}

// TestTimeToLiveSweepRunsUnderSteadyPublishing pins the sweep a steady
// publisher used to put off for ever.
//
// A publication that arrived after the lane's noted expiry had passed, but
// before the scheduler had swept for it, replaced the note with its own later
// expiry. The scheduler then woke for the old one, found the lane's expiry
// still ahead and swept nothing, and the next publication did the same to the
// new note. The expired records stayed counted in the lane until it was full
// and refused every publication with ErrQueueFull (or, under OverflowBlock,
// parked the publisher).
//
// The window is the time between an expiry and the sweep for it. A wheel
// timer kind, the default among them, rounds a due time up to its 1ms tick,
// so a publication every millisecond, 0.8ms into the tick, lands in that
// window every time: a record published at k+0.8ms expires at k+2.3ms, is
// swept at k+3ms, and the publication at k+2.8ms falls between the two.
func TestTimeToLiveSweepRunsUnderSteadyPublishing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			ttl       = 1500 * time.Microsecond
			capacity  = 4
			publishes = 20
		)
		e := newTestEngine(t, KindSet{Timer: timer.HashedWheel},
			TopologyConfig{Partitions: 1, CapacityMessages: capacity})
		top, sub, _ := queueSub(t, e)
		time.Sleep(800 * time.Microsecond)
		for i := range publishes {
			err := top.Publish(context.Background(), Publish[int64]{Payload: int64(i), Size: 1, TTL: ttl})
			if err != nil {
				t.Fatalf("publication %d: %v (%+v)\n"+
					"    every record expires %v after it is published and nothing holds more than %d at once: "+
					"the lane is full of records the sweep never collected", i, err, sub.Inspect(), ttl, capacity-1)
			}
			time.Sleep(time.Millisecond)
		}
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()
		if s := sub.Inspect(); s.Ready != 0 || s.Dropped != publishes || !s.Conserved() {
			t.Fatalf("after every record expired: %+v, want all %d dropped", s, publishes)
		}
	})
}

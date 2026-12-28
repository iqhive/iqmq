package jetstream

import (
	"context"
	"errors"
	"net"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats-server/v2/server/ats"
	natsgo "github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// TestABacklogDrainsAfterTheLibraryPulledAgain holds a consumer to a queue it
// can keep up with, on a durable whose MaxAckPending is above its prefetch.
//
// nats.go asks for a whole prefetch again at every reconnection and at every
// missed heartbeat, and goes on asking for it for as long as its consume loop
// runs. So after four of either, five prefetches waited in the client library
// ahead of each new message, behind the two the ring and the core hold. At the
// default settings and 50ms a message that is longer than the lease: the
// handler ran again and again on messages whose ack was refused, and a backlog
// of 3,000 stood still at a fifth of the way.
//
// It drains now. The messages the server sends at once when the backlog comes
// are what the consume loop holds when it is replaced, and the end of them can
// be late. So a message in those can be handled twice, and no other.
func TestABacklogDrainsAfterTheLibraryPulledAgain(t *testing.T) {
	const (
		backlog  = 3000
		handling = 50 * time.Millisecond
		events   = 4
	)
	for _, tc := range []struct {
		name  string
		event func(t *testing.T, w *bubble)
	}{
		{"reconnections", func(t *testing.T, w *bubble) { w.reconnect(t) }},
		{"missed heartbeats", func(t *testing.T, w *bubble) { w.missHeartbeat(t) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				cfg := mq.ConsumerConfig{Topic: "t", Subscription: "w"}
				w.durable(t, cfg, 1000)
				cons, err := w.client.Consumer(t.Context(), cfg)
				if err != nil {
					t.Fatalf("Consumer: %v", err)
				}
				for range events {
					tc.event(t, w)
				}
				w.publish(t, backlog)
				handled, stop := handle(t, cons, handling)
				const twice = (events + 1) * mq.DefaultPrefetch
				time.Sleep((backlog+twice)*handling + 10*time.Second)
				stop()
				st := cons.Stats()
				if st.Acked != backlog || handled.Load() > backlog+twice {
					t.Errorf("after %d %s and %v of handling, %d of %d messages are acknowledged, the handler ran %d times and %d acks were refused; want every message acknowledged and no more than %d handled twice",
						events, tc.name, (backlog+twice)*handling, st.Acked, backlog, handled.Load(), st.SettleFailures, twice)
				}
				if err := cons.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
		})
	}
}

// TestABacklogDrainsWhileTheConnectionComesAndGoes is
// [TestABacklogDrainsAfterTheLibraryPulledAgain] with the reconnections made
// while the backlog drains, when the consume loop is never quiet. What a
// reconnection cuts off on its way to the client comes back a lease later, so
// a message can be handled twice, but the backlog keeps moving.
func TestABacklogDrainsWhileTheConnectionComesAndGoes(t *testing.T) {
	const (
		backlog  = 3000
		handling = 50 * time.Millisecond
		events   = 8
	)
	inBubble(t, func(t *testing.T, w *bubble) {
		cfg := mq.ConsumerConfig{Topic: "t", Subscription: "w"}
		w.durable(t, cfg, 1000)
		cons, err := w.client.Consumer(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Consumer: %v", err)
		}
		w.publish(t, backlog)
		handled, stop := handle(t, cons, handling)
		for range events {
			w.reconnect(t)
			time.Sleep(5 * time.Second)
		}
		time.Sleep(backlog*handling - events*10*time.Second + 45*time.Second)
		stop()
		if st := cons.Stats(); st.Acked != backlog {
			t.Errorf("45s after the handlers' time, with %d reconnections in it, %d of %d messages are acknowledged; the handler ran %d times and %d acks were refused",
				events, st.Acked, backlog, handled.Load(), st.SettleFailures)
		}
		if err := cons.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
}

// handle runs a handler that takes d on a consumer until the caller stops it,
// and counts its runs.
func handle(t *testing.T, cons *mq.ConsumerHandle, d time.Duration, opts ...mq.RunOption) (runs *atomic.Int64, stop func()) {
	t.Helper()
	runs = &atomic.Int64{}
	ctx, cancel := context.WithCancel(t.Context())
	ran := make(chan error, 1)
	go func() {
		ran <- cons.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			runs.Add(1)
			time.Sleep(d)
			return nil
		}), opts...)
	}()
	return runs, func() {
		cancel()
		if err := <-ran; !errors.Is(err, context.Canceled) {
			t.Errorf("Run: %v", err)
		}
	}
}

// needsLeasesOfWhatWaits skips a test whose messages wait for a worker for most of
// their lease, in a build with a root module whose runs let those leases end.
func needsLeasesOfWhatWaits(t *testing.T) {
	t.Helper()
	if v, old := RootModuleBeforeForTest(t, "v1.2.0"); old {
		t.Skipf("built with root module %s: a run keeps the leases of what waits from v1.2.0", v)
	}
}

// loopOf is the consume loop a source pulls with.
func loopOf(src *source) js.ConsumeContext {
	src.loopMu.Lock()
	defer src.loopMu.Unlock()
	return src.consume
}

// TestReconnectionsCostABusyConsumerNothing has the connection come back ten
// times while a backlog drains, on a durable whose MaxAckPending is above the
// prefetch. With a MaxDeliver of 1, a message whose lease ends before the
// handler has it can no longer be acknowledged, and one sent to a loop that has
// gone is lost. So the acknowledgements are counted, and not the handler's runs.
func TestReconnectionsCostABusyConsumerNothing(t *testing.T) {
	const (
		backlog  = 3000
		handling = 45 * time.Millisecond
		events   = 10
	)
	inBubble(t, func(t *testing.T, w *bubble) {
		cfg := mq.ConsumerConfig{Topic: "t", Subscription: "w"}
		w.durable(t, cfg, 1000)
		w.update(t, func(c *js.ConsumerConfig) { c.MaxDeliver = 1 })
		cons, err := w.client.Consumer(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Consumer: %v", err)
		}
		w.publish(t, backlog)
		handled, stop := handle(t, cons, handling)
		for range events {
			time.Sleep(2 * time.Second)
			w.reconnect(t)
		}
		time.Sleep(backlog*handling + 45*time.Second)
		stop()
		if n := cons.Stats().Acked; n != backlog {
			t.Errorf("with %d reconnections while they were handled, %d of %d messages are acknowledged, and %d reached the handler",
				events, n, backlog, handled.Load())
		}
		if err := cons.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
}

// TestABacklogIsInTimeAfterHeartbeatsMissedInAnOutage has the client library
// report ten missed heartbeats, as it does while JetStream is down, and then a
// backlog come. The library holds no more than it always does, but the driver
// cannot tell, and counts on ten prefetches in front of a message. So the loop
// has to go while the driver can still believe that what it holds is in time.
// With a MaxDeliver of 1, a message the driver takes to be late can no longer be
// acknowledged.
func TestABacklogIsInTimeAfterHeartbeatsMissedInAnOutage(t *testing.T) {
	needsLeasesOfWhatWaits(t)
	const (
		backlog  = 1500
		handling = 50 * time.Millisecond
		missed   = 10
	)
	inBubble(t, func(t *testing.T, w *bubble) {
		cfg := mq.ConsumerConfig{Topic: "t", Subscription: "w"}
		w.durable(t, cfg, 1000)
		w.update(t, func(c *js.ConsumerConfig) { c.MaxDeliver = 1 })
		cons, err := w.client.Consumer(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Consumer: %v", err)
		}
		report := w.backend.consumeErrHandler(w.only(t))
		for range missed {
			report(nil, js.ErrNoHeartbeat)
		}
		w.publish(t, backlog)
		handled, stop := handle(t, cons, handling)
		time.Sleep(backlog*handling + 45*time.Second)
		stop()
		if n := cons.Stats().Acked; n != backlog {
			t.Errorf("after %d missed heartbeats, %d of %d messages are acknowledged, and %d reached the handler",
				missed, n, backlog, handled.Load())
		}
		if err := cons.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
}

// TestALoopIsReplacedOnlyWhenItsMessagesWaitTooLong holds the driver to leaving
// a consume loop alone unless the client library has asked for more than its
// count, the durable lets what it asked for queue there, and a message waits
// for half a lease, or after a single event until its lease ends in the ring. A
// new loop leaves one pull request at the server.
func TestALoopIsReplacedOnlyWhenItsMessagesWaitTooLong(t *testing.T) {
	const prefetch = 4
	for _, tc := range []struct {
		name       string
		maxPending int
		events     int
		waits      time.Duration
		replaced   bool
	}{
		{name: "the driver's own durable", maxPending: prefetch, events: 1, waits: 25 * time.Second},
		{name: "nothing asked for past the count", maxPending: 1000, waits: 25 * time.Second},
		{name: "in time through the library and the ring", maxPending: 1000, events: 1, waits: 18 * time.Second},
		{name: "late at the end of the ring", maxPending: 1000, events: 1, waits: 20 * time.Second, replaced: true},
		{name: "the same on a durable with no MaxAckPending", maxPending: -1, events: 1, waits: 20 * time.Second, replaced: true},
		{name: "half a lease after two events", maxPending: 1000, events: 2, waits: 16 * time.Second, replaced: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				durable := w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: prefetch}, tc.maxPending)
				src := w.source(t, prefetch)
				first := loopOf(src)
				for range tc.events {
					w.reconnect(t)
				}
				// The messages come as a callback that took so long returns, and
				// fill the ring.
				countCallback(&src.arrivals, src.pulledAgain(), time.Now().Add(-tc.waits), time.Now())
				w.publish(t, prefetch)
				synctest.Wait()
				for range prefetch {
					d := fetchScripted(t, src)
					if err := src.set.Ack(t.Context(), &d); err != nil {
						t.Fatalf("Ack: %v", err)
					}
				}
				time.Sleep(time.Minute)
				if replaced := loopOf(src) != first; replaced != tc.replaced {
					t.Errorf("replaced is %v, want %v", replaced, tc.replaced)
				}
				if waiting := w.info(t, durable).NumWaiting; tc.replaced && waiting != 1 {
					t.Errorf("%d pull requests wait at the server a minute later, want 1", waiting)
				}
			})
		})
	}
}

// TestTheLimitsOnALoopsWait holds the limits to their exact place: half a lease
// in the library, or after a single event a message that will spend its lease
// there and in the ring, and a quarter of a lease while the server is certain to
// have answered every request. The loop asks for four messages, and for four
// more at each event.
func TestTheLimitsOnALoopsWait(t *testing.T) {
	const batch = 4
	type loop struct {
		events, waiting    uint64
		waits              time.Duration
		ring, held, inARow int
		allowed            int
		withoutMetadata    bool
	}
	for _, tc := range []struct {
		name string
		loop loop
		late bool
	}{
		{"the guard of its lease begins in the ring", loop{events: 1, waits: 19 * time.Second, ring: 4, allowed: 1000}, true},
		{"in time through a full ring", loop{events: 1, waits: 18 * time.Second, ring: 4, allowed: 1000}, false},
		{"in time, because the ring is empty", loop{events: 1, waits: 29 * time.Second, allowed: 1000}, false},
		{"more than half a lease after two events", loop{events: 2, waits: 16 * time.Second, allowed: 1000}, true},
		{"half a lease after two events", loop{events: 2, waits: 15 * time.Second, ring: 4, allowed: 1000}, false},
		{"a quarter of a lease, every request answered", loop{events: 1, waits: 8 * time.Second, waiting: 8, inARow: 8, held: 8, allowed: 16}, true},
		{"less than a quarter of a lease", loop{events: 1, waits: 7 * time.Second, waiting: 8, inARow: 8, held: 8, allowed: 16}, false},
		{"fewer waiting than it asked for", loop{events: 1, waits: 8 * time.Second, waiting: 7, inARow: 8, held: 8, allowed: 16}, false},
		{"another consumer had one of the last eight", loop{events: 1, waits: 8 * time.Second, waiting: 8, inARow: 7, held: 8, allowed: 16}, false},
		{"no room for all it asked for", loop{events: 1, waits: 8 * time.Second, waiting: 8, inARow: 8, held: 9, allowed: 16}, false},
		{"it asked for more at a second event", loop{events: 2, waits: 8 * time.Second, waiting: 11, inARow: 11, held: 4, allowed: 16}, false},
		{"a message without metadata", loop{events: 1, waits: 8 * time.Second, inARow: 8, held: 8, allowed: 16, withoutMetadata: true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := newScriptedSource(t, 2*batch+tokenHeadroom)
			src.batch, src.ackWait = batch, 30*time.Second
			src.allowed, src.inARow = tc.loop.allowed, tc.loop.inARow
			src.arrivals = arrivals{sum: tc.loop.waits, size: batch*(1+int(tc.loop.events)) - 1}
			for range tc.loop.ring {
				if ok, err := src.push.TryPush(mq.DriverDelivery{}); !ok || err != nil {
					t.Fatalf("TryPush reported %v (%v)", ok, err)
				}
			}
			for range tc.loop.held {
				if _, ok := src.table.Claim(nil); !ok {
					t.Fatal("the token table is full")
				}
			}
			m := &backlogMsg{waiting: tc.loop.waiting}
			if tc.loop.withoutMetadata {
				m.err = js.ErrMsgNoReply
			}
			if late := src.late(m, tc.loop.events); late != tc.late {
				t.Errorf("late is %v, want %v", late, tc.late)
			}
		})
	}
}

// backlogMsg had so many messages waiting behind it when the server sent it.
type backlogMsg struct {
	scriptedMsg
	waiting uint64
	err     error
}

func (m *backlogMsg) Metadata() (*js.MsgMetadata, error) {
	if m.err != nil {
		return nil, m.err
	}
	return &js.MsgMetadata{NumDelivered: 1, NumPending: m.waiting}, nil
}

// TestALateLoopTakesWhatItAskedForLast has a consume loop found late by the
// callback after which the client library asks for half a prefetch more. The
// server gives a message that finds the loop gone a second attempt, and with a
// MaxDeliver of 1 none.
func TestALateLoopTakesWhatItAskedForLast(t *testing.T) {
	const prefetch, backlog, asks = 1000, 5000, 501
	inBubble(t, func(t *testing.T, w *bubble) {
		durable := w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: prefetch}, 10*prefetch)
		src := w.source(t, prefetch)
		first := loopOf(src)
		w.reconnect(t)
		w.publish(t, backlog)
		synctest.Wait()
		// The ring is full after 1,000 callbacks. The library asks for more
		// after every 501, so next as the second message that waits goes in.
		taken := make([]mq.DriverDelivery, 2)
		taken[0] = fetchScripted(t, src)
		synctest.Wait()
		before := w.info(t, durable).Delivered.Consumer
		countCallback(&src.arrivals, src.pulledAgain(), time.Now().Add(-21*time.Second), time.Now())
		taken[1] = fetchScripted(t, src)
		synctest.Wait()
		if sent := w.info(t, durable).Delivered.Consumer - before; sent != asks {
			t.Errorf("the server has sent %d of the %d messages the client library asked for as the loop was found late", sent, asks)
		}
		time.Sleep(time.Second)
		again := 0
		for left := backlog; ; {
			for i := range taken {
				if taken[i].Info.Attempt > 1 {
					again++
				}
				if err := src.set.Ack(t.Context(), &taken[i]); err != nil {
					t.Fatalf("Ack: %v", err)
				}
			}
			if left -= len(taken); left == 0 {
				break
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			taken = make([]mq.DriverDelivery, prefetch)
			n, err := src.Fetch(ctx, taken)
			cancel()
			if err != nil {
				t.Fatalf("Fetch with %d messages left: %v", left, err)
			}
			taken = taken[:n]
		}
		if again > 0 {
			t.Errorf("%d of %d messages came at a second attempt", again, backlog)
		}
		if loopOf(src) == first {
			t.Error("the consume loop has not been replaced, so this test shows nothing")
		}
	})
}

// TestAReconnectionLosesNothingToAListenerOnEveryInbox has messages come after
// the client library has asked again, while somebody subscribes to everything.
//
// A server answers a pull request for as long as anybody listens to its inbox.
// So what it sends to a consume loop that has gone is lost with a MaxDeliver of
// 1. None of these loops has to go, because their messages are in time, though
// some of them wait for longer than half a lease or have requests the server
// has not answered: its MaxAckPending was reached first, by this consumer or by
// others.
func TestAReconnectionLosesNothingToAListenerOnEveryInbox(t *testing.T) {
	reconnects := func(t *testing.T, w *bubble) { w.reconnect(t) }
	for _, tc := range []struct {
		name          string
		event         func(t *testing.T, w *bubble)
		maxPending    int
		consumers     int
		handling      time.Duration
		atOnce, after int
		// slow says that the messages are in time only because the run keeps the
		// leases of what waits.
		slow bool
	}{
		{"a reconnection", reconnects, mq.DefaultPrefetch, 1, 50 * time.Millisecond, 400, 1200, false},
		{"a missed heartbeat", func(t *testing.T, w *bubble) { w.missHeartbeat(t) }, mq.DefaultPrefetch, 1, 50 * time.Millisecond, 400, 1200, false},
		{"a MaxAckPending above the prefetch", reconnects, 1000, 1, 50 * time.Millisecond, 400, 1200, false},
		{"handlers that need most of the lease", reconnects, 1000, 1, 65 * time.Millisecond, 400, 600, true},
		{"a MaxAckPending of three prefetches", reconnects, 3 * mq.DefaultPrefetch, 1, 40 * time.Millisecond, 900, 0, false},
		{"three consumers that share the durable", reconnects, 1000, 3, 45 * time.Millisecond, 3000, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.slow {
				needsLeasesOfWhatWaits(t)
			}
			inBubble(t, func(t *testing.T, w *bubble) {
				cfg := mq.ConsumerConfig{Topic: "t", Subscription: "w"}
				w.durable(t, cfg, tc.maxPending)
				w.update(t, func(c *js.ConsumerConfig) { c.MaxDeliver = 1 })
				w.listen(t)
				var consumers []*mq.ConsumerHandle
				for range tc.consumers {
					cons, err := w.client.Consumer(t.Context(), cfg)
					if err != nil {
						t.Fatalf("Consumer: %v", err)
					}
					consumers = append(consumers, cons)
				}
				tc.event(t, w)
				stops := make([]func(), 0, len(consumers))
				for _, cons := range consumers {
					_, stop := handle(t, cons, tc.handling)
					stops = append(stops, stop)
				}
				// More than the handlers can take at once, and then fewer.
				w.publish(t, tc.atOnce)
				for range tc.after {
					time.Sleep(tc.handling * 3 / 2)
					w.publish(t, 1)
				}
				time.Sleep(time.Duration(tc.atOnce)*tc.handling + time.Minute)
				acked := int64(0)
				for i, stop := range stops {
					stop()
					acked += consumers[i].Stats().Acked
				}
				if sent := int64(tc.atOnce + tc.after); acked != sent {
					t.Errorf("%d of %d messages are acknowledged", acked, sent)
				}
				for _, cons := range consumers {
					if err := cons.Close(); err != nil {
						t.Errorf("Close: %v", err)
					}
				}
			})
		})
	}
}

// TestALastDeliveryReachesItsHandlerHoweverLongItWaited has messages wait in the
// client library and the ring until the lease of their last delivery is over: behind
// a handler that is slow for the durable's MaxAckPending, and behind what the library
// asked for after reconnections. The server sends such a message to nobody again. So
// the handler gets it late, and its ack is refused, but no message goes unseen.
//
// A new consume loop can cost a message all the same, because what the server sends as
// the old one ends reaches nobody ([source.replaceLoop]). So the scenes with
// reconnections have a few to spare.
func TestALastDeliveryReachesItsHandlerHoweverLongItWaited(t *testing.T) {
	for _, tc := range []struct {
		name       string
		maxDeliver int
		maxPending int
		reconnects int
		backlog    int
		handling   time.Duration
		spare      int
	}{
		{"a slow handler", 5, 1000, 0, 600, time.Second, 0},
		{"reconnections", 1, 1000, 8, 3000, 50 * time.Millisecond, 5},
		{"reconnections with no MaxAckPending", 1, -1, 20, 3000, 50 * time.Millisecond, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.handling == time.Second {
				needsLeasesOfWhatWaits(t)
			}
			inBubble(t, func(t *testing.T, w *bubble) {
				cfg := mq.ConsumerConfig{Topic: "t", Subscription: "w"}
				w.durable(t, cfg, tc.maxPending)
				w.update(t, func(c *js.ConsumerConfig) { c.MaxDeliver = tc.maxDeliver })
				cons, err := w.client.Consumer(t.Context(), cfg)
				if err != nil {
					t.Fatalf("Consumer: %v", err)
				}
				for range tc.reconnects {
					w.reconnect(t)
				}
				w.publish(t, tc.backlog)
				seen := map[string]bool{}
				ctx, cancel := context.WithTimeout(t.Context(), time.Duration(tc.backlog)*tc.handling+time.Minute)
				defer cancel()
				if err := cons.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
					seen[string(d.Body)] = true
					time.Sleep(tc.handling)
					return nil
				})); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Run: %v", err)
				}
				acked := cons.Stats().Acked
				if len(seen) < tc.backlog-tc.spare {
					t.Errorf("%d of %d messages reached the handler, and %d are acknowledged", len(seen), tc.backlog, acked)
				}
				// After reconnections they can all be in time, if the loop goes early.
				if tc.reconnects == 0 && acked == int64(tc.backlog) {
					t.Error("every message came in time, so this test shows nothing")
				}
				if err := cons.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
		})
	}
}

// TestALoopIsNotReplacedUntilTheServerAnswers holds the driver to hearing from
// the server before it takes a consume loop down. What the server sent while
// its link was stalled arrives when the stall ends, and a message that finds
// its loop gone waits out its lease.
func TestALoopIsNotReplacedUntilTheServerAnswers(t *testing.T) {
	inBubble(t, func(t *testing.T, w *bubble) {
		src := w.source(t, 4)
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			// nats.go gives a subscription it drains ten seconds of its own.
			w.link.stall(20 * time.Second)
		}()
		synctest.Wait()
		src.renew(0)
		w.publish(t, 1)
		<-ended
		start := time.Now()
		fetchScripted(t, src)
		if waited := time.Since(start); waited > time.Second {
			t.Errorf("a message sent during a stall came %v after the end of it", waited)
		}
	})
}

// TestALoopTheLibraryEndedIsNotReplaced deletes a durable just before its
// consume loop would be replaced. The client library ends the loop for good
// then, and another one would ask a durable that is gone.
func TestALoopTheLibraryEndedIsNotReplaced(t *testing.T) {
	inBubble(t, func(t *testing.T, w *bubble) {
		src := w.source(t, 4)
		first := loopOf(src)
		// A server that deletes a consumer tells the loop whose request it
		// has, and drops one that is on its way.
		synctest.Wait()
		if err := w.js.DeleteConsumer(t.Context(), "S", src.Durable()); err != nil {
			t.Fatalf("DeleteConsumer: %v", err)
		}
		synctest.Wait()
		src.renew(0)
		time.Sleep(time.Minute)
		if loopOf(src) != first {
			t.Error("another consume loop started on a durable that is gone")
		}
	})
}

// TestCloseDuringARenewalGivesEverythingBack holds Close to its promise while
// the consume loop is being replaced: it does not wait for the renewal, and
// what either loop held is deliverable again at once rather than after a
// lease.
func TestCloseDuringARenewalGivesEverythingBack(t *testing.T) {
	const messages = 6
	inBubble(t, func(t *testing.T, w *bubble) {
		w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 2}, 1000)
		w.publish(t, messages)
		// The renewal starts the next loop within a few polls of a tenth of
		// a second.
		for after := time.Duration(0); after < 500*time.Millisecond; after += 20 * time.Millisecond {
			src := w.source(t, 2)
			held := make([]mq.DriverDelivery, 0, 3)
			held = append(held, fetchScripted(t, src), fetchScripted(t, src))
			src.renew(0)
			time.Sleep(after / 2)
			held = append(held, fetchScripted(t, src))
			time.Sleep(after - after/2)
			start := time.Now()
			if err := src.Close(); err != nil {
				t.Fatalf("Close %v into a renewal: %v", after, err)
			}
			if took := time.Since(start); took > time.Second {
				t.Errorf("Close %v into a renewal took %v", after, took)
			}
			for i := range held {
				if err := src.set.Ack(t.Context(), &held[i]); err == nil {
					t.Fatalf("an ack after Close succeeded")
				}
			}
			next := w.source(t, messages)
			for i := range messages {
				start := time.Now()
				d := fetchScripted(t, next)
				if waited := time.Since(start); waited > time.Second {
					t.Fatalf("message %d came %v after a Close %v into a renewal", i+1, waited, after)
				}
				if err := next.set.Nack(t.Context(), &d, mq.NackOptions{}); err != nil {
					t.Fatalf("Nack: %v", err)
				}
			}
			if err := next.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}
	})
}

// slowConsume is a consumer whose Consume returns once open is closed. The loop
// it has started runs meanwhile, and the source does not know of it.
type slowConsume struct {
	js.Consumer
	started chan struct{}
	open    chan struct{}
}

func (c *slowConsume) Consume(handler js.MessageHandler, opts ...js.PullConsumeOpt) (js.ConsumeContext, error) {
	loop, err := c.Consumer.Consume(handler, opts...)
	c.started <- struct{}{}
	<-c.open
	return loop, err
}

// TestCloseTakesALoopThatIsStartingDown has Close begin while the source is
// starting its next consume loop. Close waits for that loop and takes it down
// with the rest, so nothing goes on asking the server for messages, and what
// the loop was sent is deliverable again at once.
func TestCloseTakesALoopThatIsStartingDown(t *testing.T) {
	const messages = 3
	inBubble(t, func(t *testing.T, w *bubble) {
		durable := w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 4}, 16)
		src := w.source(t, 4)
		slow := &slowConsume{Consumer: src.consumer, started: make(chan struct{}, 1), open: make(chan struct{})}
		src.consumer = slow
		src.renew(0)
		<-slow.started
		w.publish(t, messages)
		// The loop has them before Close begins. One that comes later is naked,
		// and the server sends it straight back for as long as the loop runs.
		synctest.Wait()
		closed := make(chan struct{})
		start := time.Now()
		go func() {
			defer close(closed)
			_ = src.Close()
		}()
		time.Sleep(100 * time.Millisecond)
		select {
		case <-closed:
			t.Error("Close returned while a loop was starting")
		default:
		}
		close(slow.open)
		<-closed
		if took := time.Since(start); took > time.Second {
			t.Errorf("Close took %v", took)
		}
		if waiting := w.info(t, durable).NumWaiting; waiting != 0 {
			t.Errorf("%d pull requests wait at the server after Close, want none", waiting)
		}
		next := w.source(t, messages)
		start = time.Now()
		for range messages {
			fetchScripted(t, next)
		}
		if took := time.Since(start); took > time.Second {
			t.Errorf("what the loop was sent came back after %v, want at once", took)
		}
	})
}

// TestALoopHandsOverWhatItHoldsBeforeTheNext holds the replacement of a busy
// loop to what the client library already has. Those messages reach the
// handler in their first delivery. Dropped with the loop, they waited out
// their lease and came back as a second attempt.
func TestALoopHandsOverWhatItHoldsBeforeTheNext(t *testing.T) {
	const messages = 400
	inBubble(t, func(t *testing.T, w *bubble) {
		cfg := mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 32}
		w.durable(t, cfg, 1000)
		cons, err := w.client.Consumer(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Consumer: %v", err)
		}
		src := w.only(t)
		first := loopOf(src)
		w.publish(t, messages)
		var owner sync.WaitGroup
		defer owner.Wait()
		owner.Go(func() {
			for range 3 {
				time.Sleep(time.Second)
				if err := w.backend.Conn().ForceReconnect(); err != nil {
					t.Errorf("ForceReconnect: %v", err)
				}
			}
		})
		handled, again := map[string]bool{}, 0
		dst := make([]mq.Delivery, 1)
		for len(handled) < messages {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			n, err := cons.Receive(ctx, dst)
			cancel()
			if n == 0 {
				t.Fatalf("after %d messages Receive returned %v", len(handled), err)
			}
			time.Sleep(130 * time.Millisecond)
			if dst[0].Attempt > 1 {
				again++
			}
			handled[string(dst[0].Body)] = true
			_ = dst[0].Ack()
		}
		if again > 0 {
			t.Errorf("%d of %d messages reached their handler at a second attempt", again, messages)
		}
		if loopOf(src) == first {
			t.Error("the consume loop has not been replaced, so this test shows nothing")
		}
		if err := cons.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
}

// bubble is an embedded server with JetStream and a client of it, inside a
// synctest bubble, where minutes of leases, heartbeats and handlers pass in no
// time.
type bubble struct {
	link    *stallingLink
	client  *mq.Client
	backend *Backend
	// js is an operator's, over a connection of its own.
	js js.JetStream
}

// inBubble runs f with a [bubble], whose server has the options change makes of
// the usual ones. The test that calls it must not be parallel:
// nats.go keeps its timers in a pool that is the whole process's, a bubble's
// timer that anything outside the bubble takes from it ends the process, and
// one from outside runs on another clock.
func inBubble(t *testing.T, f func(t *testing.T, w *bubble), change ...func(*server.Options)) {
	t.Helper()
	// Two collections empty a sync.Pool.
	emptyPools := func() { runtime.GC(); runtime.GC() }
	emptyPools()
	defer emptyPools()
	dir := t.TempDir()
	// The server keeps the time of access on one goroutine for the process,
	// which waits on a channel made when the process started. A bubble's time
	// stands still for a goroutine that waits on one, so it starts out here.
	ats.Register()
	defer ats.Unregister()
	synctest.Test(t, func(t *testing.T) {
		// nats.go looks every 100 milliseconds whether a subscription that
		// drains is done or its connection closed, and a bubble's time stands
		// still once this function has returned.
		defer time.Sleep(100 * time.Millisecond)
		opts := &server.Options{
			DontListen: true, NoLog: true, NoSigs: true,
			JetStream: true, StoreDir: dir,
			// A stalled link is not a slow consumer.
			WriteDeadline: time.Hour,
		}
		for _, f := range change {
			f(opts)
		}
		srv, err := server.NewServer(opts)
		if err != nil {
			t.Fatalf("server: %v", err)
		}
		go srv.Start()
		defer func() { srv.Shutdown(); srv.WaitForShutdown() }()
		if !srv.ReadyForConnections(20 * time.Second) {
			t.Fatal("the server did not become ready")
		}
		w := &bubble{link: &stallingLink{srv: srv}}
		operator, err := natsgo.Connect("", natsgo.InProcessServer(srv))
		if err != nil {
			t.Fatalf("connect the operator: %v", err)
		}
		defer operator.Close()
		if w.js, err = js.New(operator); err != nil {
			t.Fatalf("jetstream: %v", err)
		}
		if _, err := w.js.CreateStream(t.Context(), js.StreamConfig{Name: "S", Subjects: []string{"s.>"}, Storage: js.MemoryStorage}); err != nil {
			t.Fatalf("CreateStream: %v", err)
		}
		nc, err := natsgo.Connect("", natsgo.InProcessServer(w.link), natsgo.ReconnectWait(10*time.Millisecond), natsgo.MaxReconnects(-1))
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		if w.backend, err = BackendWithClient(t.Context(), nc, driverkit.ClientOwned, Config{Stream: "S", SubjectPrefix: "s"}); err != nil {
			t.Fatalf("BackendWithClient: %v", err)
		}
		w.client = mq.NewClient(w.backend)
		defer func() { _ = w.client.Close() }()
		f(t, w)
	})
}

// durable makes a subscription's durable as the driver does, sets its
// MaxAckPending as an operator would, and returns its name.
func (w *bubble) durable(t *testing.T, cfg mq.ConsumerConfig, maxPending int) string {
	t.Helper()
	cons, err := w.client.Consumer(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	if err := cons.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	stream, err := w.js.Stream(t.Context(), "S")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	var name string
	for info := range stream.ListConsumers(t.Context()).Info() {
		name = info.Name
		info.Config.MaxAckPending = maxPending
		if _, err := stream.UpdateConsumer(t.Context(), info.Config); err != nil {
			t.Fatalf("UpdateConsumer: %v", err)
		}
	}
	return name
}

// info is the server's view of a durable.
func (w *bubble) info(t *testing.T, durable string) *js.ConsumerInfo {
	t.Helper()
	c, err := w.js.Consumer(t.Context(), "S", durable)
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	return c.CachedInfo()
}

// source opens a source on the topic "t" and the subscription "w".
func (w *bubble) source(t *testing.T, prefetch int) *source {
	t.Helper()
	src, err := w.backend.OpenSource(t.Context(), mq.SourceConfig{Topic: "t", Subscription: "w", Prefetch: prefetch})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	return src.(*source)
}

// only is the one source the client has open.
func (w *bubble) only(t *testing.T) *source {
	t.Helper()
	w.backend.mu.Lock()
	defer w.backend.mu.Unlock()
	for src := range w.backend.srcs {
		return src
	}
	t.Fatal("the client has no source open")
	return nil
}

// listen has somebody subscribe to everything, as `nats sub ">"` does.
func (w *bubble) listen(t *testing.T) {
	t.Helper()
	if _, err := w.js.Conn().Subscribe(">", func(*natsgo.Msg) {}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if err := w.js.Conn().Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

// update changes the one durable on the stream as an operator would.
func (w *bubble) update(t *testing.T, change func(*js.ConsumerConfig)) {
	t.Helper()
	stream, err := w.js.Stream(t.Context(), "S")
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	for info := range stream.ListConsumers(t.Context()).Info() {
		change(&info.Config)
		if _, err := stream.UpdateConsumer(t.Context(), info.Config); err != nil {
			t.Fatalf("UpdateConsumer: %v", err)
		}
	}
}

// publish puts n messages on the topic "t".
func (w *bubble) publish(t *testing.T, n int) {
	t.Helper()
	for i := range n {
		if _, err := w.js.PublishAsync("s.t", []byte(strconv.Itoa(i))); err != nil {
			t.Fatalf("PublishAsync: %v", err)
		}
	}
	<-w.js.PublishAsyncComplete()
}

// reconnect cuts the client's connection and returns once it is back and has
// had time to settle.
func (w *bubble) reconnect(t *testing.T) {
	t.Helper()
	if err := w.backend.Conn().ForceReconnect(); err != nil {
		t.Fatalf("ForceReconnect: %v", err)
	}
	time.Sleep(5 * time.Second)
	if err := w.backend.Ping(t.Context()); err != nil {
		t.Fatalf("Ping after a reconnection: %v", err)
	}
}

// missHeartbeat stalls the client's link for longer than the library waits for
// a heartbeat, lets it go on and gives it time to settle.
func (w *bubble) missHeartbeat(t *testing.T) {
	t.Helper()
	before := w.backend.ConsumeErrors()
	w.link.stall(35 * time.Second)
	if w.backend.ConsumeErrors() == before {
		t.Fatal("the library missed no heartbeat while the link was stalled")
	}
	time.Sleep(10 * time.Second)
}

// stallingLink is a link to an embedded server that can stop delivering what
// the server sends, and refuse a connection.
type stallingLink struct {
	srv *server.Server
	// refuses is whether there is no way to the server.
	refuses atomic.Bool

	mu      sync.Mutex
	stalled chan struct{} // closed at the end of a stall, nil without one
}

// InProcessConn implements nats.InProcessConnProvider.
func (l *stallingLink) InProcessConn() (net.Conn, error) {
	if l.refuses.Load() {
		return nil, natsgo.ErrNoServers
	}
	c, err := l.srv.InProcessConn()
	if err != nil {
		return nil, err
	}
	return stallingConn{Conn: c, link: l}, nil
}

// stall holds everything the server sends for d.
func (l *stallingLink) stall(d time.Duration) {
	done := make(chan struct{})
	l.mu.Lock()
	l.stalled = done
	l.mu.Unlock()
	time.Sleep(d)
	l.mu.Lock()
	l.stalled = nil
	l.mu.Unlock()
	close(done)
}

type stallingConn struct {
	net.Conn
	link *stallingLink
}

func (c stallingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.link.mu.Lock()
	stalled := c.link.stalled
	c.link.mu.Unlock()
	if stalled != nil {
		<-stalled
	}
	return n, err
}

package sqs_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	sq "github.com/iqhive/iqmq/drivers/sqs"
	"github.com/iqhive/iqmq/drivers/sqs/internal/sqsapi"
	"github.com/iqhive/iqmq/drivers/sqs/sqsfake"
)

// One ReceiveMessage on a FIFO queue may return several messages of one
// group, in order, and the service holds the group against later receives
// while ANY of them is in flight. So when the first of them is requeued, the
// later ones the source still holds from that answer keep the group held: the
// requeued message cannot come back until they are settled, and handing them
// out first is exactly the overtaking a requeue under an ordering mode exists
// to prevent.

// publishGroup publishes bodies, in order, into one message group.
func publishGroup(h *harness, name string, bodies ...string) {
	for _, b := range bodies {
		h.publish(name, &mq.Message{Key: []byte("G"), Body: []byte(b)})
	}
}

// fifoHarness is a FIFO client whose single poller has taken the whole group
// into the ring in one receive by the time it returns.
func fifoHarness(t *testing.T) (*harness, string, *mq.ConsumerHandle) {
	t.Helper()
	h := open(t, func(c *sq.Config) {
		c.FIFO = true
		c.Pollers = 1
		c.AckDeadline = time.Hour
	})
	name := topic(t, "fifo-order")
	publishGroup(h, name, "m1", "m2", "m3")
	cons := h.consumer(name, 4)
	return h, name, cons
}

// bodiesOf is the bodies of ds, in order.
func bodiesOf(ds []mq.Delivery) []string {
	out := make([]string, len(ds))
	for i := range ds {
		out[i] = string(ds[i].Body)
	}
	return out
}

// TestAMessageHeldTooLongComesBackAheadOfItsGroup: the consumer had m1 of a group
// until its window had closed. The driver holds m2 to m4 from the same answer and
// keeps their windows open, and it handed out m2 next, with m1 not settled: the
// service sends m1 again only once the others have been. They go back to the
// service now, unseen, and all of the group comes again in its order, at once. A
// message of another group is handed out as it was.
//
// When the service does not take them back, or does not answer, that costs time
// and nothing else: they come again after m1 once their windows have closed, and a
// Receive that meets with it ends with its own context.
func TestAMessageHeldTooLongComesBackAheadOfItsGroup(t *testing.T) {
	const window = sq.DefaultAckDeadline
	for _, tc := range []struct {
		name     string
		releases func(context.Context) error
		// most is how long the group may take to come again.
		most time.Duration
	}{
		{"the service takes them back", nil, 0},
		{"the service refuses", func(context.Context) error { return errors.New("not now") }, window},
		{"the service does not answer", func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, window},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := newSlowQueue(t, true, false)
				q.api.releases = tc.releases
				publishGroup(q.harness, q.name, "m1", "m2", "m3")
				q.publish(q.name, &mq.Message{Key: []byte("other"), Body: []byte("o1")})
				publishGroup(q.harness, q.name, "m4")
				c := q.consumer(q.name, 5)
				m1 := q.receiveOne(c, time.Second)
				time.Sleep(window + time.Second)
				if err := m1.Ack(); !errors.Is(err, mq.ErrLeaseLost) {
					t.Fatalf("Ack of %s after %v = %v, want ErrLeaseLost", m1.Body, window+time.Second, err)
				}
				const patience = time.Second
				var got []string
				start := time.Now()
				for len(got) < 5 && time.Since(start) < 3*window {
					ctx, cancel := context.WithCancel(t.Context())
					time.AfterFunc(patience, cancel)
					one, asked := make([]mq.Delivery, 1), time.Now()
					_, err := c.Receive(ctx, one)
					cancel()
					if took := time.Since(asked); took > patience {
						t.Errorf("Receive came back after %v, want it to end with its context after %v", took, patience)
					}
					if errors.Is(err, context.Canceled) {
						continue
					}
					if err != nil {
						t.Fatalf("Receive = %v", err)
					}
					got = append(got, fmt.Sprintf("%s at receive %d", one[0].Body, one[0].Info().Attempt))
					if err := one[0].Ack(); err != nil {
						t.Errorf("Ack of %s = %v", one[0].Body, err)
					}
				}
				if took := time.Since(start); took > tc.most {
					t.Errorf("the group had come again after %v, want %v at the most", took, tc.most)
				}
				if want := []string{"o1 at receive 1", "m1 at receive 2", "m2 at receive 2", "m3 at receive 2", "m4 at receive 2"}; !slices.Equal(got, want) {
					t.Errorf("after m1 came %q, want %q", got, want)
				}
			})
		})
	}
}

// lateConsumer has a consumer take the first messages of a queue and hold them until
// their windows have closed a fifth of a window ago. The driver has the others from the
// same answer, and their windows are open for more than a third of a window still. The
// group of a message is its first letter.
func lateConsumer(t *testing.T, api sqsapi.API, server *sqsfake.Server, window time.Duration, takes, others []string) *mq.ConsumerHandle {
	t.Helper()
	h := openOver(t, api, server, func(c *sq.Config) { c.FIFO, c.AckDeadline, c.Clock = true, window, bubbleClock{} })
	keepTime(t, server)
	name := topic(t, "late")
	for _, body := range slices.Concat(takes, others) {
		h.publish(name, &mq.Message{Key: []byte(body[:1]), Body: []byte(body)})
	}
	c := h.consumer(name, len(takes)+len(others))
	h.receive(c, len(takes), time.Second)
	time.Sleep(window * 6 / 5)
	return c
}

// neverReleases is the service, which does not answer a request to make messages visible.
func neverReleases(server *sqsfake.Server) *watchedAPI {
	return &watchedAPI{API: server, received: map[string]int{}, releases: func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}}
}

// TestNobodyWaitsForWhatTheDriverGivesBack: the consumer was late with a1 and b1. A
// Receive comes to a2, whose group has to come again from a1, so the driver gives a2
// back. The next one comes to b2 in the same way. The service does not answer. Both go on
// to a message of another group at once, and the driver goes on extending the windows of
// the messages that wait.
func TestNobodyWaitsForWhatTheDriverGivesBack(t *testing.T) {
	for _, window := range []time.Duration{30 * time.Second, 10 * time.Minute} {
		t.Run(window.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				c := lateConsumer(t, neverReleases(server), server, window, []string{"a1", "b1"}, []string{"a2", "c1", "b2", "d1"})
				for _, want := range []string{"c1", "d1"} {
					start, one := time.Now(), make([]mq.Delivery, 1)
					if _, err := c.Receive(t.Context(), one); err != nil {
						t.Fatalf("Receive = %v", err)
					}
					if took := time.Since(start); string(one[0].Body) != want || took > 0 {
						t.Errorf("Receive brought %s after %v, want %s at once", one[0].Body, took, want)
					}
					if left := time.Until(one[0].Info().LeaseExpires); left < window*3/8 {
						t.Errorf("%s has %v left of its window, want three eighths of %v at least", want, left, window)
					}
					time.Sleep(window / 5)
				}
			})
		})
	}
}

// TestWhatIsDroppedDuringARequestGoesBackWithTheNext: a Receive comes to a2, and the
// request to give it back takes a second to reach the service. Another Receive comes to b2
// meanwhile. That one goes back as well once the request has ended, whether the consumer is
// closed by then or nobody asks for a message again.
func TestWhatIsDroppedDuringARequestGoesBackWithTheNext(t *testing.T) {
	const window, there = 30 * time.Second, time.Second
	for _, closes := range []bool{false, true} {
		// The driver has two reasons to go on once the source closes, and takes either.
		for range 8 {
			synctest.Test(t, func(t *testing.T) {
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				api := newDistantService(server, 0, 0)
				c := lateConsumer(t, api, server, window, []string{"a1", "b1"}, []string{"a2", "c1", "b2", "d1"})
				api.mu.Lock()
				held := map[string]string{"a2": api.last["a2"], "b2": api.last["b2"]}
				api.mu.Unlock()
				api.slowDown(there, 0)
				for _, want := range []string{"c1", "d1"} {
					one := make([]mq.Delivery, 1)
					if _, err := c.Receive(t.Context(), one); err != nil || string(one[0].Body) != want {
						t.Fatalf("Receive brought %q, %v, want %s", one[0].Body, err, want)
					}
					synctest.Wait()
				}
				if closes {
					if err := c.Close(); err != nil {
						t.Errorf("Close = %v", err)
					}
				} else {
					time.Sleep(2*there + time.Millisecond)
				}
				api.mu.Lock()
				defer api.mu.Unlock()
				for body, handle := range held {
					if n := api.released[handle]; n != 1 {
						t.Errorf("consumer closed %v: %d requests came to give back %s, want one", closes, n, body)
					}
				}
			})
		}
	}
}

// TestAReceiveEndsWithCloseWhileTheDriverGivesBack: a Receive has come to a2, which the
// driver gives back, and waits for another message with a context that never ends. The
// service does not answer. The Receive ends as the consumer is closed. Close gives the
// service a quarter of a window, or Config.APITimeout if that is shorter.
func TestAReceiveEndsWithCloseWhileTheDriverGivesBack(t *testing.T) {
	for _, window := range []time.Duration{30 * time.Second, 10 * time.Minute} {
		t.Run(window.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				c := lateConsumer(t, neverReleases(server), server, window, []string{"a1"}, []string{"a2"})
				ended := make(chan time.Time, 1)
				go func() {
					if n, err := c.Receive(context.Background(), make([]mq.Delivery, 1)); !errors.Is(err, mq.ErrClosed) {
						t.Errorf("Receive = %d, %v, want ErrClosed", n, err)
					}
					ended <- time.Now()
				}()
				synctest.Wait()
				start := time.Now()
				if err := c.Close(); err != nil {
					t.Errorf("Close = %v", err)
				}
				if took, most := time.Since(start), min(window/4, sq.DefaultAPITimeout); took > most {
					t.Errorf("Close took %v, want %v at the most", took, most)
				}
				if took := (<-ended).Sub(start); took > 0 {
					t.Errorf("the Receive ended %v after Close was called, want it to end at once", took)
				}
			})
		})
	}
}

// TestAMessageIsGivenBackOnlyWhileItsWindowIsOpen: from the moment that a Receive comes to
// a2 and a3, a request takes some seconds to reach the service. None comes there for a
// window that has closed by then: the message may be another consumer's, and the old
// receipt can make that one's copy visible. The group comes again as soon as both
// requests have got there, or as the windows close.
func TestAMessageIsGivenBackOnlyWhileItsWindowIsOpen(t *testing.T) {
	const window = 30 * time.Second
	for there := time.Second; there <= 6*time.Second; there += time.Second {
		for later := time.Duration(0); later < window*5/12; later += window / 60 {
			synctest.Test(t, func(t *testing.T) {
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				api := newDistantService(server, 0, 0)
				c := lateConsumer(t, api, server, window, []string{"a1"}, []string{"a2", "a3"})
				time.Sleep(later)
				api.slowDown(there, 0)
				start, closes := time.Now(), api.closes("a2")
				var got []string
				for len(got) < 3 {
					ctx, cancel := context.WithTimeout(t.Context(), 2*window)
					one := make([]mq.Delivery, 1)
					_, err := c.Receive(ctx, one)
					cancel()
					if err != nil {
						t.Fatalf("Receive = %v", err)
					}
					got = append(got, fmt.Sprintf("%s at receive %d", one[0].Body, one[0].Info().Attempt))
					if err := one[0].Ack(); err != nil {
						t.Errorf("Ack of %s = %v", one[0].Body, err)
					}
				}
				if want := []string{"a1 at receive 2", "a2 at receive 2", "a3 at receive 2"}; !slices.Equal(got, want) {
					t.Errorf("there came %q, want %q", got, want)
				}
				// The service's clock goes in steps of a tenth of a second.
				if took, most := time.Since(start), min(2*there, closes.Sub(start)+100*time.Millisecond); took > most {
					t.Errorf("a request takes %v and the windows close after %v: the group had come again after %v, want %v at the most",
						there, closes.Sub(start), took, most)
				}
				time.Sleep(window / 4) // for a request that is on its way still
				if n := api.late(); n > 0 {
					t.Errorf("a request takes %v and the windows close after %v: one came for %d that had closed, want none", there, closes.Sub(start), n)
				}
			})
		}
	}
}

// TestAMessageHeldTooLongDoesNotWaitForItsGroupInTheDriver: the consumer never settles
// m1 of a group. The driver has m2 from the same answer behind eight messages of other
// groups, and the consumer takes one of those every ten seconds. So the driver keeps
// their windows open, but not that of m2 once m1's has closed: the service sends m1
// again only when m2's has closed too. Another consumer gets m1 within two windows, and
// does not have to wait until the first one comes to m2.
func TestAMessageHeldTooLongDoesNotWaitForItsGroupInTheDriver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const window, others, every = sq.DefaultAckDeadline, 8, 10 * time.Second
		q := newSlowQueue(t, true, false)
		publishGroup(q.harness, q.name, "m1")
		for i := range others {
			q.publish(q.name, &mq.Message{Key: fmt.Appendf(nil, "g%d", i), Body: fmt.Appendf(nil, "o%d", i)})
		}
		publishGroup(q.harness, q.name, "m2")
		first := q.consumer(q.name, others+2)
		if m1 := q.receiveOne(first, time.Second); string(m1.Body) != "m1" {
			t.Fatalf("the first message is %s, want m1", m1.Body)
		}
		second, start := q.consumer(q.name, 1), time.Now()
		took := make(chan struct{})
		go func() {
			defer close(took)
			for range others {
				time.Sleep(every)
				if err := q.receiveOne(first, time.Second).Ack(); err != nil {
					t.Errorf("Ack = %v", err)
				}
			}
		}()
		again := q.receiveOne(second, 10*window)
		if waited := time.Since(start); string(again.Body) != "m1" || waited > 2*window {
			t.Errorf("the other consumer got %s after %v, want m1 after %v at the most", again.Body, waited, 2*window)
		}
		<-took
	})
}

// TestAMessageTheServiceTookBackComesAheadOfItsGroup: the service refuses the Ack of m1,
// because it has made the message visible again. By the driver's account the window was
// open still, and so are those of m2 and m3. It does not hand them out ahead of m1.
func TestAMessageTheServiceTookBackComesAheadOfItsGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newSlowQueue(t, true, false)
		publishGroup(q.harness, q.name, "m1", "m2", "m3")
		c := q.consumer(q.name, 3)
		m1 := q.receiveOne(c, time.Second)
		q.server.Advance(sq.DefaultAckDeadline)
		q.server.Fault(sqsfake.Fault{Op: "DeleteMessageBatch", Bodies: map[string]string{"m1": "ReceiptHandleIsInvalid"}, Count: 1})
		if err := m1.Ack(); !errors.Is(err, mq.ErrLeaseLost) {
			t.Fatalf("Ack = %v, want ErrLeaseLost", err)
		}
		if next := q.receiveOne(c, time.Second); string(next.Body) != "m1" {
			t.Errorf("%s came next, at receive %d, want m1 again", next.Body, next.Info().Attempt)
		}
	})
}

// TestARequeuedFIFOMessageComesBackBeforeTheRestOfItsGroup: the consumer took
// m1 of a group whose m2 and m3 came in the same answer, and requeued it. The
// source handed out m2 and m3 next, from its ring, and m1 came back only once
// they were settled. A requeue now gives the later messages of the group back
// to the service as well, without handing them out, so the group comes back
// in its own order. A delayed requeue holds them back for the delay too.
func TestARequeuedFIFOMessageComesBackBeforeTheRestOfItsGroup(t *testing.T) {
	t.Run("at once", func(t *testing.T) {
		h, _, cons := fifoHarness(t)
		first := h.receiveOne(cons, 5*time.Second)
		if string(first.Body) != "m1" {
			t.Fatalf("the first delivery is %q, want m1", first.Body)
		}
		if err := first.Nack(); err != nil {
			t.Fatalf("Nack: %v", err)
		}
		next := h.receive(cons, 3, 5*time.Second)
		if got := bodiesOf(next); got[0] != "m1" || got[1] != "m2" || got[2] != "m3" {
			t.Fatalf("after m1 was requeued the consumer was handed %v, want [m1 m2 m3]: the rest of its group "+
				"overtook it", got)
		}
		ackBodies(t, next, "m1", "m2", "m3")
	})

	t.Run("after a delay", func(t *testing.T) {
		h, _, cons := fifoHarness(t)
		first := h.receiveOne(cons, 5*time.Second)
		if err := first.Nack(mq.NackDelay(30 * time.Second)); err != nil {
			t.Fatalf("Nack: %v", err)
		}
		h.expectNothing(cons, 300*time.Millisecond, "later message of the group of a message whose requeue was delayed")
		h.server.Advance(31 * time.Second)
		next := h.receive(cons, 3, 5*time.Second)
		if got := bodiesOf(next); got[0] != "m1" || got[1] != "m2" || got[2] != "m3" {
			t.Fatalf("after m1's delay the consumer was handed %v, want [m1 m2 m3]", got)
		}
		ackBodies(t, next, "m1", "m2", "m3")
	})

	t.Run("another group is not held", func(t *testing.T) {
		h, name, cons := fifoHarness(t)
		h.publish(name, &mq.Message{Key: []byte("H"), Body: []byte("x1")})
		first := h.receiveOne(cons, 5*time.Second)
		if err := first.Nack(mq.NackDelay(30 * time.Second)); err != nil {
			t.Fatalf("Nack: %v", err)
		}
		if got := bodiesOf(h.receive(cons, 1, 5*time.Second)); got[0] != "x1" {
			t.Fatalf("the consumer was handed %v, want [x1]: only m1's own group waits for it", got)
		}
	})
}

// TestAMessageLeftOnTheQueueHoldsBackTheRestOfItsGroup: the source leaves a
// received message on the queue when its digest is wrong (or when it cannot
// decode it and has no dead-letter queue), and the later messages of its
// group from the same answer were handed out ahead of it. They are left on
// the queue with it, and the group comes back in order when the window
// passes.
func TestAMessageLeftOnTheQueueHoldsBackTheRestOfItsGroup(t *testing.T) {
	api := &skewedDigests{Server: sqsfake.New(sqsfake.Options{StaleHandleDeletes: true}), received: map[string]bool{"m1": true}}
	h := openOver(t, api, api.Server, func(c *sq.Config) {
		c.FIFO = true
		c.Pollers = 1
		c.AckDeadline = 30 * time.Second
	})
	name := topic(t, "fifo-left")
	publishGroup(h, name, "m1", "m2", "m3")
	h.publish(name, &mq.Message{Key: []byte("H"), Body: []byte("x1")})
	cons := h.consumer(name, 4)
	ackBodies(t, h.receive(cons, 1, 5*time.Second), "x1")
	h.expectNothing(cons, 300*time.Millisecond, "later message of the group of a message left on the queue")

	api.mended.Store(true)
	api.Advance(31 * time.Second)
	next := h.receive(cons, 3, 5*time.Second)
	if got := bodiesOf(next); got[0] != "m1" || got[1] != "m2" || got[2] != "m3" {
		t.Fatalf("once the window passed the consumer was handed %v, want [m1 m2 m3]", got)
	}
	ackBodies(t, next, "m1", "m2", "m3")
}

// TestTheDriverSaysWhetherARequeueWithdraws: a run without an order asks its
// source whether a requeue takes others back, and leaves less in one that says so.
// Only a FIFO queue does that.
func TestTheDriverSaysWhetherARequeueWithdraws(t *testing.T) {
	for _, fifo := range []bool{false, true} {
		t.Run(fmt.Sprintf("FIFO %v", fifo), func(t *testing.T) {
			h := open(t, func(c *sq.Config) { c.FIFO = fifo })
			src, err := h.back.OpenSource(t.Context(), mq.SourceConfig{Topic: topic(t, "says"), Subscription: "s", Prefetch: 1})
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			defer func() { _ = src.Close() }()
			// The root module names this method from v1.1.7.
			says, ok := src.(interface{ RequeueWithdraws() bool })
			if !ok {
				t.Fatalf("the source (%T) does not say whether a requeue withdraws others", src)
			}
			if got := says.RequeueWithdraws(); got != fifo {
				t.Errorf("RequeueWithdraws = %v, want %v", got, fifo)
			}
		})
	}
}

// TestStopOnFailureOnAFIFOQueueLetsNothingOvertakeTheFailedMessage is the
// reviewer's reproduction, which ElasticMQ confirmed: under
// OrderingStopOnFailure with one message in flight, m1 fails, Run requeues it
// and stops, and a second Run on the same consumer handled m2 and m3 before
// m1 came back (m1 m2 m3 m1). The mode promises that nothing overtakes the
// failed message.
func TestStopOnFailureOnAFIFOQueueLetsNothingOvertakeTheFailedMessage(t *testing.T) {
	_, _, cons := fifoHarness(t)
	var mu sync.Mutex
	var order []string
	handler := mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, string(d.Body))
		if string(d.Body) == "m1" && len(order) == 1 {
			return errors.New("m1 fails once")
		}
		return nil
	})
	opts := []mq.RunOption{mq.WithOrderingByKey(mq.OrderingStopOnFailure), mq.WithMaxInFlight(1)}
	if err := cons.Run(t.Context(), handler, opts...); err == nil {
		t.Fatal("the first Run returned nil, want the failure that stopped it")
	}
	runCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- cons.Run(runCtx, handler, opts...) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(order)
		mu.Unlock()
		if n >= 4 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled once stopped", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 4 || order[1] != "m1" || order[2] != "m2" || order[3] != "m3" {
		t.Fatalf("the handler saw %v, want [m1 m1 m2 m3]: a later message of the group overtook the failed one", order)
	}
}

// TestAStrictRunsGiveBackOnAFIFOQueueKeepsTheGroupInOrder is OrderingStrict's
// give-back, the same requeue: m1 fails and the runner holds it through a
// backoff on its worker, the run stops during the backoff and gives m1 back,
// and the next Run must see m1 before m2 and m3, which came in the same
// answer.
func TestAStrictRunsGiveBackOnAFIFOQueueKeepsTheGroupInOrder(t *testing.T) {
	_, _, cons := fifoHarness(t)
	var mu sync.Mutex
	var order []string
	failed := make(chan struct{})
	handler := mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, string(d.Body))
		if len(order) == 1 {
			close(failed)
			return errors.New("m1 fails once")
		}
		return nil
	})
	opts := []mq.RunOption{
		mq.WithOrderingByKey(mq.OrderingStrict), mq.WithMaxInFlight(1),
		mq.WithRetryBackoff(mq.ConstantBackoff(time.Hour)),
	}
	runCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- cons.Run(runCtx, handler, opts...) }()
	<-failed
	stop()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled once stopped", err)
	}

	runCtx, stop = context.WithCancel(t.Context())
	defer stop()
	done = make(chan error, 1)
	go func() { done <- cons.Run(runCtx, handler, opts...) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(order)
		mu.Unlock()
		if n >= 4 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled once stopped", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 4 || order[1] != "m1" || order[2] != "m2" || order[3] != "m3" {
		t.Fatalf("the handler saw %v, want [m1 m1 m2 m3]: a later message of the group overtook the one the "+
			"strict run gave back", order)
	}
}

// TestAFailingFIFOMessageIsDeadLetteredAlone is a group whose first message
// fails every time, on a queue that dead-letters a message after three
// receives, consumed one message at a time. Every receive asked for ten
// messages whatever the consumer's Prefetch, and each requeue of the first gave
// the other nine back, which costs a receive each: after three rounds the
// service moved all ten to the dead-letter queue, nine of them seen by no
// handler. The receive asks for no more than the Prefetch now, so the nine stay
// on the queue until the first has gone.
//
// It runs on the in-process server, and on the endpoint IQMQ_SQS_ADDR names
// when there is one: ElasticMQ dead-lettered all ten too.
func TestAFailingFIFOMessageIsDeadLetteredAlone(t *testing.T) {
	const dead = "dead"
	configure := func(c *sq.Config) {
		c.FIFO = true
		c.AckDeadline = time.Hour
		c.DeadLetterQueue = dead + ".fifo"
		c.MaxReceiveCount = 3
	}
	t.Run("in process", func(t *testing.T) {
		h := open(t, configure)
		failTheFirstOfTen(t, h.client, topic(t, "poison"), dead)
	})
	t.Run("endpoint", func(t *testing.T) {
		addr := os.Getenv("IQMQ_SQS_ADDR")
		if addr == "" {
			t.Skip("IQMQ_SQS_ADDR is not set")
		}
		cfg := endpointConfig(addr)
		configure(&cfg)
		// The endpoint keeps its queues between runs.
		cfg.QueuePrefix = "poison" + strconv.FormatInt(time.Now().UnixNano(), 36) + "-"
		cfg.DeadLetterQueue = cfg.QueuePrefix + cfg.DeadLetterQueue
		// The SDK's own HTTP client cannot be asked to close its idle
		// connections, which goleak would find after the last test.
		client, err := sq.OpenWithClient(t.Context(), awssqs.New(awssqs.Options{
			Region:       cfg.Region,
			BaseEndpoint: aws.String(cfg.Endpoint),
			Credentials:  credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey.Reveal(), ""),
			HTTPClient:   &http.Client{Transport: &http.Transport{}},
		}), driverkit.ClientOwned, cfg)
		if err != nil {
			t.Fatalf("OpenWithClient: %v", err)
		}
		defer func() { _ = client.Close() }()
		failTheFirstOfTen(t, client, "work", dead)
	})
}

// failTheFirstOfTen publishes ten messages of one group to name, runs a
// consumer with a Prefetch of one whose handler fails the first of them every
// time, and checks that the other nine were handled, once each and in order,
// and that the first alone is on the topic dead's queue.
func failTheFirstOfTen(t *testing.T, client *mq.Client, name, dead string) {
	t.Helper()
	want := []string{"m1", "m1", "m1"}
	for i := range 10 {
		body := "m" + strconv.Itoa(i+1)
		if i > 0 {
			want = append(want, body)
		}
		if err := client.Publish(t.Context(), name, &mq.Message{Key: []byte("G"), Body: []byte(body)}); err != nil {
			t.Fatalf("Publish(%s): %v", body, err)
		}
	}
	cons, err := client.Consumer(t.Context(), mq.ConsumerConfig{Topic: name, Subscription: "s", Prefetch: 1})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	defer func() { _ = cons.Close() }()

	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	var handled []string
	attempts := map[string]int{}
	err = cons.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		body := string(d.Body)
		handled = append(handled, body)
		attempts[body] = max(attempts[body], int(d.Info().Attempt))
		if body == "m1" {
			return errors.New("m1 always fails")
		}
		if body == "m10" {
			// The acknowledgement follows the handler, and Run finishes it
			// before it returns.
			stop()
		}
		return nil
	}), mq.WithMaxInFlight(1), mq.WithRetryBackoff(mq.ConstantBackoff(0)))
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled once the last message was handled", err)
	}
	if !slices.Equal(handled, want) {
		t.Errorf("the handler saw %v, want %v", handled, want)
	}
	for body, n := range attempts {
		if body != "m1" && n != 1 {
			t.Errorf("%s, which never failed, arrived at attempt %d", body, n)
		}
	}

	failed, err := client.Consumer(t.Context(), mq.ConsumerConfig{Topic: dead, Subscription: "s"})
	if err != nil {
		t.Fatalf("opening the dead-letter queue: %v", err)
	}
	defer func() { _ = failed.Close() }()
	var onDead []string
	dst := make([]mq.Delivery, 10)
	for {
		rctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		n, _ := failed.Receive(rctx, dst)
		cancel()
		if n == 0 {
			break
		}
		for i := range n {
			onDead = append(onDead, string(dst[i].Body))
			if err := dst[i].Ack(); err != nil {
				t.Fatalf("Ack(%s): %v", dst[i].Body, err)
			}
		}
	}
	if !slices.Equal(onDead, []string{"m1"}) {
		t.Errorf("the dead-letter queue holds %v, want m1 alone", onDead)
	}
}

// TestAFIFOReceiveAsksForNoMoreThanThePrefetch pins the size of a receive. A
// FIFO queue is asked for the consumer's Prefetch where that is less than
// Config.MaxMessages, and the default Prefetch is not: it still gets ten
// messages a request. A standard queue has no group to give back, so its
// receives are the size they were.
func TestAFIFOReceiveAsksForNoMoreThanThePrefetch(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		fifo                  bool
		prefetch, maxMessages int
		want                  int32
	}{
		{"one at a time", true, 1, 0, 1},
		{"three at a time", true, 3, 0, 3},
		{"the default Prefetch", true, 0, 0, sq.MaxBatchEntries},
		{"MaxMessages below the Prefetch", true, 5, 2, 2},
		{"a standard queue", false, 1, 0, sq.MaxBatchEntries},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &receiveSizes{Server: sqsfake.New(sqsfake.Options{StaleHandleDeletes: true})}
			h := openOver(t, api, api.Server, func(c *sq.Config) {
				c.FIFO = tc.fifo
				c.MaxMessages = tc.maxMessages
			})
			name := topic(t, "receive-size")
			h.publish(name, &mq.Message{Key: []byte("G"), Body: []byte("m1")})
			ackBodies(t, h.receive(h.consumer(name, tc.prefetch), 1, 5*time.Second), "m1")
			if got := api.asked.Load(); got != tc.want {
				t.Errorf("a receive asked for %d messages, want %d", got, tc.want)
			}
		})
	}
}

// receiveSizes is the fake, noting how many messages the last ReceiveMessage
// asked for.
type receiveSizes struct {
	*sqsfake.Server
	asked atomic.Int32
}

// ReceiveMessage notes the size and passes the call on.
func (r *receiveSizes) ReceiveMessage(ctx context.Context, in *awssqs.ReceiveMessageInput, opts ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error) {
	r.asked.Store(in.MaxNumberOfMessages)
	return r.Server.ReceiveMessage(ctx, in, opts...)
}

package iqmq_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	mq "github.com/iqhive/iqmq"
)

// This file is the last delivery of a message at a broker that drops it afterwards, as
// JetStream does at a consumer's MaxDeliver. Nobody else gets that message, so the run
// that has the delivery is the only one that can hand it to a handler.

// lastOf is a broker that delivers a message limit times at the most, and whose
// driver says so.
func lastOf(limit uint32) *queueBroker {
	return &queueBroker{lease: heldLease, extend: extendsEvery, limit: limit, tells: true}
}

// runners is the ways to run a handler that a last delivery reaches in the same way.
var runners = []runnerCase{
	{"Run", (*leaseRun).run},
	{"RunBatch", (*leaseRun).runEach},
	{"SettlementManual", func(a *leaseRun, h mq.HandlerFunc, opts ...mq.RunOption) {
		a.run(func(ctx context.Context, d *mq.Delivery) error {
			if err := h(ctx, d); err != nil {
				return err
			}
			_ = d.Ack() // refused once the lease is over
			return nil
		}, append(opts, mq.WithSettlement(mq.SettlementManual))...)
	}},
}

type runnerCase struct {
	name string
	run  func(*leaseRun, mq.HandlerFunc, ...mq.RunOption)
}

// with is a runner of the name whose runs have the options.
func with(name string, opts ...mq.RunOption) runnerCase {
	return runnerCase{name, func(a *leaseRun, h mq.HandlerFunc, more ...mq.RunOption) { a.run(h, append(more, opts...)...) }}
}

// TestNoMessageIsDroppedThatNoHandlerHasSeen: handlers that take two leases cost the
// run the lease of whatever waits behind them. It lets go of such a message, so that
// another consumer gets it, and after the last delivery nobody does. Of a burst of five
// with a limit of one the broker dropped four, and the handler was never called for them.
func TestNoMessageIsDroppedThatNoHandlerHasSeen(t *testing.T) {
	for _, tc := range []struct {
		limit              uint32
		messages, prefetch int
	}{
		{limit: 1, messages: 5},
		// The broker sends the rest one by one as leases run out under the handler.
		{limit: 1, messages: 40, prefetch: 8},
		{limit: 5, messages: 40},
	} {
		for _, how := range runners {
			t.Run(fmt.Sprintf("%s/%d messages, a limit of %d", how.name, tc.messages, tc.limit), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := lastOf(tc.limit)
					r := newQueueRig(t, b)
					defer r.close()
					r.publish(inRows(tc.messages, 1)...)
					a := r.consumer("A", tc.prefetch)
					calls := map[string]int{}
					how.run(a, func(_ context.Context, d *mq.Delivery) error {
						calls[string(d.Body)]++
						time.Sleep(2 * heldLease)
						return nil
					})
					time.Sleep(time.Duration(2*tc.messages*int(tc.limit)+1) * heldLease)
					a.end()
					if len(calls) != tc.messages {
						t.Errorf("a handler has seen %d of the %d messages, want all of them", len(calls), tc.messages)
					}
					for body, n := range calls {
						if n > int(tc.limit) {
							t.Errorf("%s was handled %d times, want %d at the most", body, n, tc.limit)
						}
					}
				})
			})
		}
	}
}

// TestALastDeliveryStaysBehindAHandlerThatHangs: what waits behind a handler that hangs
// goes to the other consumers soon. A message at its last delivery has none to go to, so
// it stays for the handler. Its lease ends with the others' all the same. The broker lends
// all consumers together only so many messages, and the others would get nothing new for
// as long as the handler hangs.
func TestALastDeliveryStaysBehindAHandlerThatHangs(t *testing.T) {
	for _, how := range runners {
		t.Run(how.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := lastOf(2)
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k1/hangs", "k2/last", "k3/first", "k4/m4", "k5/m5")
				b.queue[1].attempts = 1
				hang := make(chan struct{})
				a := r.consumer("A", 3)
				how.run(a, func(_ context.Context, d *mq.Delivery) error {
					if string(d.Body) == "hangs" {
						<-hang
					}
					return nil
				})
				synctest.Wait()
				other := r.consumer("B", 3)
				how.run(other, takes(0))
				time.Sleep(3 * heldLease)
				if got := b.ranOut(); !slices.Contains(got, "last") {
					t.Errorf("only the leases of %q ran out behind a handler that hangs, want that of the last delivery as well", got)
				}
				r.wantHandled("B hangs", "B m4", "B m5", "B first")
				close(hang)
				synctest.Wait()
				a.end()
				other.end()
				r.wantHandled("B hangs", "B m4", "B m5", "B first", "A hangs", "A last")
			})
		})
	}
}

// TestWhatWaitsBehindLastDeliveriesIsKept: what waits is kept for a lease longer than
// the others had to wait lately, and last deliveries are among those others. Where
// theirs did not count, handlers that took a little longer than the lease sent all that
// waited behind a row of them back, again and again.
func TestWhatWaitsBehindLastDeliveriesIsKept(t *testing.T) {
	const last, first, takes = 10, 5, heldLease * 31 / 30
	for _, how := range runners {
		t.Run(how.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := lastOf(5)
				r := newQueueRig(t, b)
				defer r.close()
				r.publish(inRows(last+first, 1)...)
				for _, m := range b.queue[:last] {
					m.attempts = b.limit - 1
				}
				a := r.consumer("A", 0)
				var attempts []uint32
				how.run(a, func(_ context.Context, d *mq.Delivery) error {
					attempts = append(attempts, uint32(d.Attempt))
					time.Sleep(takes)
					return nil
				})
				time.Sleep((last + first) * takes)
				a.end()
				want := append(slices.Repeat([]uint32{b.limit}, last), slices.Repeat([]uint32{1}, first)...)
				if got := attempts[:min(len(attempts), len(want))]; !slices.Equal(got, want) {
					t.Errorf("the handler got the messages at the deliveries %d, want %d", got, want)
				}
			})
		})
	}
}

// TestALastDeliveryIsHandledThoughItsLeaseIsGone: the lease of a message is gone while
// it waits, after an outage say. One that the broker sends again goes back, and one that
// it does not goes to the handler, late, in the place it has. An ordered run neither
// gives it back nor the later ones of its key for it.
func TestALastDeliveryIsHandledThoughItsLeaseIsGone(t *testing.T) {
	for _, how := range append([]runnerCase{
		with("WithLeaseExtension", mq.WithLeaseExtension(heldLease/4)),
		with("OrderingStrict", mq.WithOrderingByKey()),
		with("OrderingStopOnFailure", mq.WithOrderingByKey(mq.OrderingStopOnFailure)),
	}, runners...) {
		t.Run(how.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := lastOf(1)
				b.extend = func(_ context.Context, body string) error {
					if slices.Contains([]string{"m030", "m044", "m045"}, body) {
						return mq.ErrLeaseLost
					}
					return nil
				}
				r := newQueueRig(t, b)
				defer r.close()
				sent := inRows(100, 10)
				r.publish(sent...)
				a := r.consumer("A", 0)
				how.run(a, takes(heldLease/20))
				time.Sleep(8 * heldLease)
				a.end()
				if len(r.handled) != len(sent) || !slices.IsSorted(r.handled) {
					t.Errorf("handled %d of the %d messages: %q, want each once and in order", len(r.handled), len(sent), r.handled)
				}
			})
		})
	}
}

// TestALaneWaitsForTheRetryOfALastDelivery: an ordered run gives its lane back when a
// lease on it is about to end, and the message it holds the lane for with it. The broker
// dropped one at its last delivery then, before the retries it was to have. So the lane
// waits for the retry of such a message, and the lease of another at its last delivery
// does not end the wait either.
func TestALaneWaitsForTheRetryOfALastDelivery(t *testing.T) {
	for _, tc := range []struct {
		name   string
		extend func(ctx context.Context, body string) error
		// limit is how many deliveries a message has, and m2 is at its second.
		limit uint32
	}{
		{"the driver extends no lease", nil, 1},
		{"it fails to", func(context.Context, string) error { return mq.ErrLeaseLost }, 1},
		{"it fails to for the one behind", func(_ context.Context, body string) error {
			if body == "m2" {
				return &mq.OpError{Code: mq.CodeUnavailable}
			}
			return nil
		}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := lastOf(tc.limit)
				b.extend = tc.extend
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k/m1", "k/m2", "j/m3")
				b.queue[1].attempts = tc.limit - 1
				a := r.consumer("A", 0)
				a.run(failsFirst(2, "m1"), mq.WithOrderingByKey(), mq.WithMaxAttempts(5), mq.WithRetryBackoff(mq.ConstantBackoff(2*heldLease)))
				time.Sleep(5 * heldLease)
				a.end()
				if back := b.gaveBack(); len(back) > 0 {
					t.Errorf("given back %q, want nothing", back)
				}
				r.wantHandled("A m1", "A m2", "A m3")
			})
		})
	}
}

// TestALastDeliveryIsNotTurnedAwayForAnEarlierMessage: the first message of a key went
// back because its lease was gone, and the second one, at its last delivery, is next. To
// give that back as well would keep the order and lose the message.
func TestALastDeliveryIsNotTurnedAwayForAnEarlierMessage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := lastOf(5)
		b.extend = func(context.Context, string) error { return mq.ErrLeaseLost }
		r := newQueueRig(t, b)
		defer r.close()
		r.publish("j/slow", "k/m1", "k/m2")
		b.queue[2].attempts = 4
		a := r.consumer("A", 0)
		slow := false
		a.run(func(_ context.Context, d *mq.Delivery) error {
			if string(d.Body) == "slow" && !slow {
				slow = true
				time.Sleep(heldLease * 3 / 2)
			}
			return nil
		}, mq.WithOrderingByKey())
		time.Sleep(5 * heldLease)
		a.end()
		r.wantHandled("A slow", "A m2", "A slow", "A m1")
	})
}

// TestAStoppedRunHandlesTheLastDeliveriesBehindARetry: an ordered run that is stopped
// gives back the message whose retry it waits for, and the later ones of its key behind
// it. Those at their last delivery are handled as the lane drains, as they always were:
// the broker would drop them, and no handler has seen them.
func TestAStoppedRunHandlesTheLastDeliveriesBehindARetry(t *testing.T) {
	for _, tc := range []struct {
		limit uint32
		lease time.Duration // zero for a broker that grants none
		want  []string
	}{
		{limit: 1, lease: heldLease, want: []string{"A m2", "A m3"}},
		{limit: 1, want: []string{"A m2", "A m3"}},
		{limit: 2, lease: heldLease},
		{limit: 2},
	} {
		t.Run(fmt.Sprintf("a limit of %d and a lease of %v", tc.limit, tc.lease), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := lastOf(tc.limit)
				b.lease = tc.lease
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k/m1", "k/m2", "k/m3")
				a := r.consumer("A", 0)
				a.run(failsFirst(1, "m1"), mq.WithOrderingByKey(), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease)))
				time.Sleep(heldLease / 2)
				a.end()
				r.wantHandled(tc.want...)
			})
		})
	}
}

// TestARunThatHasCutItsHandlersStillHandlesLastDeliveries: once the drain timeout has
// passed, what waits goes back to the broker (TestARunThatHasCutItsHandlersGivesBackWhatWaits).
// A last delivery goes to the handler as it always did, with a context that has ended.
func TestARunThatHasCutItsHandlersStillHandlesLastDeliveries(t *testing.T) {
	strict := with("OrderingStrict", mq.WithOrderingByKey())
	noLease := runnerCase{"OrderingStrict, no lease", strict.run}
	for _, how := range append([]runnerCase{strict, noLease}, runners...) {
		t.Run(how.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := lastOf(2)
				if how.name == noLease.name {
					b.lease = 0
				}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k1/m1", "k2/first", "k3/last")
				b.queue[2].attempts = 1
				a := r.consumer("A", 0)
				var late []string
				how.run(a, func(ctx context.Context, d *mq.Delivery) error {
					if ctx.Err() != nil {
						late = append(late, string(d.Body))
					}
					time.Sleep(heldLease * 3 / 4)
					return nil
				}, mq.WithDrainTimeout(heldLease/2))
				time.Sleep(heldLease / 10)
				a.end()
				if back := b.gaveBack(); !slices.Equal(late, []string{"last"}) || !slices.Equal(back, []string{"first"}) {
					t.Errorf("handled %q with a context that had ended and gave back %q, want last and first", late, back)
				}
				r.wantHandled("A m1", "A last")
			})
		})
	}
}

// TestWhereALastDeliveryStillGoesBack: a run that stops at a failure calls no handler any
// more and gives back all that it holds. A message that a middleware has postponed goes
// back when the wait is too long for its lease, and when the run is told to stop. The
// broker drops what was at its last delivery then, and no handler has seen it. The pages
// on ordering, on stopping and on poison messages say so.
func TestWhereALastDeliveryStillGoesBack(t *testing.T) {
	const messages = 5
	fails := func(with error) mq.HandlerFunc {
		return func(_ context.Context, d *mq.Delivery) error {
			if string(d.Body) == "m000" {
				return with
			}
			return nil
		}
	}
	postpones := func(d time.Duration) mq.RunOption {
		return mq.WithMiddleware(func(next mq.Handler) mq.Handler {
			return mq.HandlerFunc(func(ctx context.Context, dl *mq.Delivery) error {
				if string(dl.Body) == "m000" {
					return mq.Postpone(errors.New("the circuit is open"), d)
				}
				return next.Handle(ctx, dl)
			})
		})
	}
	failed := errors.New("no")
	first, behind := []string{"m000"}, []string{"m001", "m002", "m003", "m004"}
	for _, tc := range []struct {
		name string
		h    mq.HandlerFunc
		opts []mq.RunOption
		// ends is when the test stops the run, and zero for a run that stops itself.
		ends time.Duration
		// unseen is what the broker drops before a handler has seen it.
		unseen []string
	}{
		{name: "OrderingStopOnFailure", h: fails(failed), opts: []mq.RunOption{mq.WithOrderingByKey(mq.OrderingStopOnFailure)}, unseen: behind},
		{name: "Halt", h: fails(mq.Halt(failed)), unseen: behind},
		{name: "out of attempts", h: fails(failed), opts: []mq.RunOption{mq.WithMaxAttempts(1)}, unseen: behind},
		{name: "postponed for longer than its lease allows", h: atOnce, opts: []mq.RunOption{postpones(heldLease)}, ends: 2 * heldLease, unseen: first},
		{name: "stopped while it is postponed", h: atOnce, opts: []mq.RunOption{postpones(heldLease / 4)}, ends: heldLease / 8, unseen: first},
		{name: "stopped while it is postponed, OrderingStrict", h: atOnce, opts: []mq.RunOption{postpones(heldLease / 4), mq.WithOrderingByKey()}, ends: heldLease / 8, unseen: first},
	} {
		for _, limit := range []uint32{1, 3} {
			t.Run(fmt.Sprintf("%s/a limit of %d", tc.name, limit), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := lastOf(limit)
					r := newQueueRig(t, b)
					defer r.close()
					r.publish(inRows(messages, 1)...)
					seen := map[string]bool{}
					a := r.consumer("A", 0)
					// The consumer is started again after each stop.
					for range limit {
						a.run(func(ctx context.Context, d *mq.Delivery) error {
							seen[string(d.Body)] = true
							return tc.h(ctx, d)
						}, tc.opts...)
						if tc.ends > 0 {
							time.Sleep(tc.ends)
							a.stop()
						}
						if err := <-a.done; err == nil {
							t.Error("Run = nil, want why it stopped")
						}
					}
					time.Sleep(heldLease)
					var unseen []string
					for _, body := range bodies(b.dropped) {
						if !seen[body] {
							unseen = append(unseen, body)
						}
					}
					if slices.Sort(unseen); !slices.Equal(unseen, tc.unseen) {
						t.Errorf("the broker dropped %q before a handler had seen them, want %q", unseen, tc.unseen)
					}
				})
			})
		}
	}
}

// TestABatchWithALastDeliveryIsHandledWhole: a run whose drain timeout has passed gives
// back what waits, but not a batch that has a last delivery in it.
func TestABatchWithALastDeliveryIsHandledWhole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := lastOf(2)
		r := newQueueRig(t, b)
		defer r.close()
		r.publish("k1/m1", "k2/other", "k3/first", "k3/last")
		b.queue[3].attempts = 1
		a := r.consumer("A", 0)
		a.runBatch(func(context.Context, []*mq.Delivery) error { time.Sleep(heldLease * 3 / 4); return nil }, mq.WithDrainTimeout(heldLease/2))
		time.Sleep(heldLease / 10)
		a.end()
		if back := b.gaveBack(); !slices.Equal(back, []string{"other"}) {
			t.Errorf("gave back %q, want what has no last delivery in its batch", back)
		}
		r.wantHandled("A m1", "A first", "A last")
	})
}

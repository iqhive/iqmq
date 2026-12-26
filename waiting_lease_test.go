package iqmq_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/memory"
)

// This file is the lease of the messages a run holds that no worker has come to
// yet. A run holds up to its prefetch of them, each waits for the ones ahead of
// it, and the broker counts its lease down meanwhile.

// keyless is n messages without a key, for leaseRig.publish: m000, m001 and so
// on. The run spreads them over its workers.
func keyless(n int) []string {
	messages := make([]string, n)
	for i := range messages {
		messages[i] = fmt.Sprintf("/m%03d", i)
	}
	return messages
}

// inRows is n messages of which each row of that many has a key of its own, for
// leaseRig.publish. RunBatch hands a row to its handler as one batch, unless it
// lies across two fetches.
func inRows(n, row int) []string {
	messages := make([]string, n)
	for i := range messages {
		messages[i] = fmt.Sprintf("k%03d/m%03d", i/row, i)
	}
	return messages
}

// runBatch is run for a batch handler. A batch that h handles counts as handled
// message by message.
func (l *leaseRun) runBatch(h mq.BatchHandlerFunc, opts ...mq.RunOption) {
	ctx, cancel := context.WithCancel(context.Background())
	l.stop, l.done = cancel, make(chan error, 1)
	noting := mq.BatchHandlerFunc(func(ctx context.Context, ds []*mq.Delivery) error {
		batch := make([]string, len(ds))
		for i, d := range ds {
			batch[i] = string(d.Body)
		}
		l.r.note("%s is given %q", l.name, batch)
		err := h(ctx, ds)
		l.r.note("%s returns %v for %q", l.name, err, batch)
		if err == nil {
			l.r.mu.Lock()
			for _, body := range batch {
				l.r.handled = append(l.r.handled, l.name+" "+body)
			}
			l.r.mu.Unlock()
		}
		return err
	})
	go func() { l.done <- l.c.RunBatch(ctx, noting, opts...) }()
}

// wantEachOnce checks that each of the messages was handled once, whatever the
// order.
func (r *leaseRig) wantEachOnce(messages []string) {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	times := map[string]int{}
	for _, h := range r.handled {
		_, body, _ := strings.Cut(h, " ")
		times[body]++
	}
	var never, again []string
	for _, m := range messages {
		_, body, _ := strings.Cut(m, "/")
		switch n := times[body]; {
		case n == 0:
			never = append(never, body)
		case n > 1:
			again = append(again, body)
		}
	}
	if len(never) > 0 || len(again) > 0 {
		r.t.Errorf("%d messages were handled again and %d never, want each once: %.60q and %.60q",
			len(again), len(never), fmt.Sprint(again), fmt.Sprint(never))
	}
}

// wantCalm checks that every settlement of the run was made, and that it holds
// nothing any more.
func (l *leaseRun) wantCalm() {
	l.r.t.Helper()
	if st := l.c.Stats(); st.SettleFailures != 0 || st.InFlight != 0 {
		l.r.t.Errorf("%d settlements refused and %d messages in flight, want none", st.SettleFailures, st.InFlight)
	}
}

// TestASlowRunHandlesEachMessageOnce: once the messages a run held times what
// its handlers took came to more than the lease, their leases ran out before a
// worker reached them. The handler was called all the same, the broker refused
// the settlement and handed the message out again, behind the others, and soon
// every message a worker reached was one like that. The run did not get any
// further from then on, however long it ran.
//
// It keeps the leases of what waits now, so it gets through as fast as its
// workers can.
func TestASlowRunHandlesEachMessageOnce(t *testing.T) {
	const messages = 500
	for _, tc := range []struct {
		name    string
		workers int
		takes   time.Duration
		// fails is how many handler calls there are to each one that fails.
		// None fails twice for the same message.
		fails int
		opts  []mq.RunOption
	}{
		{name: "one worker", workers: 1, takes: heldLease / 20},
		{name: "eight workers", workers: 8, takes: heldLease / 4},
		{name: "handlers that need most of the lease", workers: 1, takes: heldLease * 8 / 10},
		{name: "handlers that need nearly all of it", workers: 1, takes: heldLease * 19 / 20},
		{name: "one message in twenty fails once", workers: 1, takes: heldLease / 20, fails: 20},
		{name: "SettlementManual", workers: 1, takes: heldLease / 20, opts: []mq.RunOption{mq.WithSettlement(mq.SettlementManual)}},
		{name: "WithLeaseDeadline", workers: 1, takes: heldLease * 3 / 10, opts: []mq.RunOption{mq.WithLeaseDeadline()}},
		{
			name: "WithLeaseExtension and handlers of three leases", workers: 1, takes: 3 * heldLease,
			opts: []mq.RunOption{mq.WithLeaseExtension(heldLease / 4)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newLeaseRig(t, memory.OrderingRelaxed, extendsAll)
				defer r.close()
				a := r.consumer("A", 0)
				sent := keyless(messages)
				r.publish(sent...)
				failed := map[string]bool{}
				calls, late := 0, 0
				a.run(func(ctx context.Context, d *mq.Delivery) error {
					r.mu.Lock()
					calls++
					body := string(d.Body)
					fails := tc.fails > 0 && calls%tc.fails == 0 && !failed[body]
					if fails {
						failed[body] = true
					}
					r.mu.Unlock()
					select {
					case <-time.After(tc.takes):
					case <-ctx.Done():
						return ctx.Err()
					}
					// JetStream's driver settles nothing in the last fifth of a short lease.
					if left := time.Until(d.Info().LeaseExpires); !d.LeaseKept() && left < min(heldLease/5, heldLease-tc.takes) {
						r.mu.Lock()
						late++
						r.mu.Unlock()
					}
					switch {
					case fails:
						return errors.New("not yet")
					case d.HandlerSettles():
						return d.Ack()
					default:
						return nil
					}
				}, append(tc.opts, mq.WithConcurrency(tc.workers))...)
				ideal := messages * tc.takes / time.Duration(tc.workers)
				if tc.fails > 0 {
					ideal = ideal * time.Duration(tc.fails) / time.Duration(tc.fails-1)
				}
				time.Sleep(ideal + ideal/50)
				if n := r.count(); n != messages {
					t.Errorf("%d messages handled after %v, want all %d", n, time.Since(r.start), messages)
				}
				a.end()
				r.wantEachOnce(sent)
				if want := messages + len(failed); calls != want {
					t.Errorf("%d handler calls, want %d", calls, want)
				}
				if late > 0 {
					t.Errorf("%d handler calls ended with too little of the lease left to settle, want none", late)
				}
				a.wantCalm()
			})
		})
	}
}

// TestASlowBatchRunHandlesEachMessageOnce is the same for RunBatch. The batches
// of one fetch wait for each other as the messages of a Run do. A batch that
// takes longer than the lease needs WithLeaseExtension, which used to look after
// it only from its handler's start.
func TestASlowBatchRunHandlesEachMessageOnce(t *testing.T) {
	const messages, row = 500, 10
	for _, tc := range []struct {
		name string
		// takes is what a batch takes, and each what it takes for each of its
		// messages on top.
		takes, each time.Duration
		opts        []mq.RunOption
	}{
		{name: "in a fifth of a lease", takes: heldLease / 5},
		{name: "in most of a lease", takes: heldLease * 8 / 10},
		{name: "WithLeaseDeadline", takes: heldLease * 3 / 10, opts: []mq.RunOption{mq.WithLeaseDeadline()}},
		{
			name: "WithLeaseExtension and a tenth of a lease for each message", each: heldLease / 10,
			opts: []mq.RunOption{mq.WithLeaseExtension(heldLease / 4)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newLeaseRig(t, memory.OrderingRelaxed, extendsAll)
				defer r.close()
				a := r.consumer("A", 0)
				sent := inRows(messages, row)
				r.publish(sent...)
				var busy, over time.Duration
				a.runBatch(func(ctx context.Context, ds []*mq.Delivery) error {
					took := tc.takes + time.Duration(len(ds))*tc.each
					select {
					case <-time.After(took):
						busy += took
						over = time.Since(r.start)
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}, tc.opts...)
				// A batch for each message, if it comes to that.
				time.Sleep(messages * (tc.takes + tc.each))
				a.end()
				r.wantEachOnce(sent)
				a.wantCalm()
				if over > busy+busy/50 {
					t.Errorf("the last batch was done after %v, want it done in the %v that the handler took", over, busy)
				}
			})
		})
	}
}

// TestABatchLongerThanTheLeaseCostsNoOtherItsOwn: a batch that takes longer than
// the lease loses it, without WithLeaseExtension, and its messages come again.
// The batches after it start with enough of theirs left all the same, so each of
// them is handled once.
func TestABatchLongerThanTheLeaseCostsNoOtherItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages, row, takes = 500, 10, heldLease / 2
		r := newLeaseRig(t, memory.OrderingRelaxed, extendsAll)
		defer r.close()
		a := r.consumer("A", 0)
		r.publish(inRows(messages, row)...)
		// Every tenth batch takes too long, unless one of its messages was in one
		// that did.
		calls, times, late := 0, map[string]int{}, map[string]bool{}
		wasLate := func(d *mq.Delivery) bool { return late[string(d.Body)] }
		a.runBatch(func(_ context.Context, ds []*mq.Delivery) error {
			calls++
			long := calls%10 == 0 && !slices.ContainsFunc(ds, wasLate)
			if long {
				time.Sleep(heldLease)
			}
			time.Sleep(takes)
			for _, d := range ds {
				times[string(d.Body)]++
				late[string(d.Body)] = late[string(d.Body)] || long
			}
			return nil
		})
		// A batch for each message, if it comes to that.
		for range 4 * messages {
			time.Sleep(takes)
			if a.c.Stats().Acked == messages {
				break
			}
		}
		a.end()
		for body, n := range times {
			want := 1
			if late[body] {
				want = 2
			}
			if n != want {
				t.Errorf("%s was handled %d times, want %d (its batch took longer than the lease: %v)", body, n, want, late[body])
			}
		}
		if st := a.c.Stats(); st.Acked != messages || st.InFlight != 0 {
			t.Errorf("%d messages acknowledged and %d in flight, want all %d", st.Acked, st.InFlight, messages)
		}
	})
}

// TestACallLongerThanTheLeaseCostsNoOtherItsOwn: what waits behind a call of one and a
// half leases counts as stuck for the last part of it, and the guard extends none of
// those leases then. It has to begin again as the call returns. It did so only once the
// run fetched something, or an eighth of a lease later, and by then the leases of all that
// waited had run out, up to a whole prefetch.
func TestACallLongerThanTheLeaseCostsNoOtherItsOwn(t *testing.T) {
	const messages, calls = 100, 10
	for _, how := range []struct {
		name string
		run  func(*leaseRun, mq.HandlerFunc, ...mq.RunOption)
	}{{"Run", (*leaseRun).run}, {"RunBatch", (*leaseRun).runEach}} {
		for _, tc := range []struct {
			name string
			// limit is the broker's, which the driver does not tell. With 1 the
			// message of a long call does not come again.
			limit uint32
			// long is how many of the calls take that long.
			long int
		}{
			{name: "the first call, and its message comes again", long: 1},
			{name: "the first call, and it does not", limit: 1, long: 1},
			{name: "every call, and their messages come again", long: calls},
			{name: "every call, and they do not", limit: 1, long: calls},
		} {
			t.Run(how.name+"/"+tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := &queueBroker{lease: heldLease, extend: extendsEvery, limit: tc.limit}
					r := newQueueRig(t, b)
					defer r.close()
					r.publish(inRows(messages, 1)...)
					a := r.consumer("A", 0)
					var long []string
					how.run(a, func(_ context.Context, d *mq.Delivery) error {
						if len(long) < tc.long {
							long = append(long, string(d.Body))
							time.Sleep(heldLease * 3 / 2)
						} else {
							time.Sleep(heldLease / 20)
						}
						return nil
					})
					time.Sleep(calls * heldLease * 3 / 2)
					got := b.ranOut()
					a.end()
					if !slices.Equal(got, long) {
						t.Errorf("the leases of %d messages ran out, %.60q, want those of the %d under a long call alone", len(got), fmt.Sprint(got), len(long))
					}
				})
			})
		}
	}
}

// TestABatchExtendsItsLeasesSideBySide: a batch that has waited has the lease of
// each of its messages extended before its handler starts. One after another,
// that would take longer than there is left of them.
func TestABatchExtendsItsLeasesSideBySide(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const batch = 64
		b := &queueBroker{lease: heldLease, extend: func(context.Context, string) error { time.Sleep(heldLease / 40); return nil }}
		r := newQueueRig(t, b)
		defer r.close()
		sent := inRows(2*batch, batch)
		r.publish(sent...)
		a := r.consumer("A", 0)
		a.runBatch(func(context.Context, []*mq.Delivery) error { time.Sleep(heldLease / 2); return nil })
		// The extensions of the second batch are four times sixteen calls.
		time.Sleep(2*heldLease/2 + 4*heldLease/40 + heldLease/100)
		if n := r.count(); n != len(sent) {
			t.Errorf("%d messages handled after %v, want all %d", n, time.Since(r.start), len(sent))
		}
		a.end()
		r.wantEachOnce(sent)
		a.wantCalm()
		if st := a.c.Stats(); st.LeaseExtensions < batch {
			t.Errorf("%d extensions, want one at least for each message of the second batch", st.LeaseExtensions)
		}
	})
}

// TestASlowRunKeepsWhatTheDriverHasReceived: a driver receives ahead of its run
// as well. The messages here have two keys, so two of the eight workers have
// them all. Once the lanes of those two were full the fetch loop waited for
// room, and what the driver had received meanwhile waited where the run could
// not see it, until its lease had run out.
func TestASlowRunKeepsWhatTheDriverHasReceived(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{lease: heldLease, extend: extendsEvery}
		r := newQueueRig(t, b)
		defer r.close()
		const messages = 400
		sent := interleaved(2, messages)
		r.publish(sent...)
		a := r.consumer("A", 0)
		a.run(takes(heldLease/20), mq.WithConcurrency(8))
		time.Sleep(messages/2*heldLease/20 + heldLease)
		a.end()
		r.wantEachOnce(sent)
		if ran, back := b.ranOut(), b.gaveBack(); len(ran) > 0 || len(back) > 0 {
			t.Errorf("%d leases ran out and %d messages went back, want none", len(ran), len(back))
		}
		b.check(t)
	})
}

// TestAWaitInTheDriverCounts: each message reaches the driver a little after the
// run has started on the one before it, and a worker as soon as it is fetched. It
// has not waited in the run then, and yet has less of its lease left than its
// handler takes.
func TestAWaitInTheDriverCounts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages, each, after = 10, heldLease * 6 / 10, heldLease * 15 / 100
		b := &queueBroker{lease: heldLease, ahead: true, extend: extendsEvery}
		r := newQueueRig(t, b)
		defer r.close()
		a := r.consumer("A", 1)
		a.run(takes(each))
		sent := keyless(messages)
		r.publish(sent[0])
		time.Sleep(after)
		for _, m := range sent[1:] {
			r.publish(m)
			time.Sleep(each)
		}
		time.Sleep(each)
		a.end()
		r.wantEachOnce(sent)
		a.wantCalm()
	})
}

// TestAHungHandlerKeepsNothingFromTheOthersForLong: a handler that hangs loses
// its message after one lease, as it always did, and the messages that wait
// behind it are kept no longer than a lease more than the others have to wait,
// which is two leases here. A healthy consumer beside that run gets them all, of
// a stream that does not stop meanwhile. One that goes to the run that hangs
// once more, and behind that handler again, takes as long again.
func TestAHungHandlerKeepsNothingFromTheOthersForLong(t *testing.T) {
	for _, workers := range []int{1, 8} {
		t.Run(fmt.Sprintf("one of %d workers", workers), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newLeaseRig(t, memory.OrderingRelaxed, extendsAll)
				defer r.close()
				const hung = "m000"
				hang := make(chan struct{})
				sent := map[string]time.Time{}
				publish := func(m string) {
					r.mu.Lock()
					sent[m[1:]] = time.Now()
					r.mu.Unlock()
					r.publish(m)
				}
				const takes = heldLease / 100
				handles := func(d *mq.Delivery) {
					body := string(d.Body)
					r.mu.Lock()
					took := time.Since(sent[body])
					r.mu.Unlock()
					// What waits for a worker that does not hang waits for a few
					// others at the most.
					limit := 2*heldLease*time.Duration(d.Attempt-1) + 20*takes
					if body == hung {
						limit -= heldLease
						if took < heldLease {
							t.Errorf("the message that hangs came back after %v, want a lease (%v)", took, heldLease)
						}
					}
					if took > limit {
						t.Errorf("%s was handled at attempt %d after %v, want it within %v", body, d.Attempt, took, limit)
					}
					time.Sleep(takes)
				}
				messages := keyless(600)
				a := r.consumer("A", 0)
				a.run(func(_ context.Context, d *mq.Delivery) error {
					if string(d.Body) == hung {
						<-hang
						return nil
					}
					handles(d)
					return nil
				}, mq.WithConcurrency(workers))
				publish(messages[0])
				synctest.Wait()
				b := r.consumer("B", 0)
				b.run(func(_ context.Context, d *mq.Delivery) error { handles(d); return nil }, mq.WithConcurrency(workers))
				for _, m := range messages[1:] {
					publish(m)
					time.Sleep(heldLease / 40)
				}
				for range 20 {
					if r.count() == len(messages) {
						break
					}
					time.Sleep(heldLease)
				}
				r.wantEachOnce(messages)
				close(hang)
				a.end()
				b.end()
			})
		})
	}
}

// TestAQuickRunExtendsNothing: a run that gets through what it holds in half a
// lease asks the broker for nothing, however long it goes on.
func TestAQuickRunExtendsNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(*leaseRun, time.Duration)
	}{
		{"Run", func(a *leaseRun, d time.Duration) { a.run(takes(d)) }},
		{"RunBatch", func(a *leaseRun, d time.Duration) {
			a.runBatch(func(_ context.Context, ds []*mq.Delivery) error {
				time.Sleep(time.Duration(len(ds)) * d)
				return nil
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, extend: extendsEvery}
				r := newQueueRig(t, b)
				defer r.close()
				sent := inRows(1000, 10)
				r.publish(sent...)
				a := r.consumer("A", 0)
				tc.run(a, heldLease/2/128)
				time.Sleep(1010 * heldLease / 2 / 128)
				a.end()
				r.wantEachOnce(sent)
				if st := a.c.Stats(); st.LeaseExtensions != 0 || st.LeaseExtensionFailures != 0 {
					t.Errorf("%d extensions and %d that failed, want none", st.LeaseExtensions, st.LeaseExtensionFailures)
				}
				b.check(t)
			})
		})
	}
}

// leaseOf is when the message body went to the consumer that has it, and when its
// lease runs out.
func (b *queueBroker) leaseOf(body string) (since, ends time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, m := range b.queue {
		if m.body == body && m.tag != 0 {
			return m.since, m.ends
		}
	}
	return time.Time{}, time.Time{}
}

// TestAHandlerIsToldTheLeaseItHas: a delivery that has waited for its worker
// says when its lease ends as the run has had it extended, and there is enough
// of it left for a handler like the ones before. Under WithLeaseDeadline the
// handler's context ends with that lease, and that of a batch with the first
// lease of the batch to run out.
func TestAHandlerIsToldTheLeaseItHas(t *testing.T) {
	const takes = heldLease / 2
	handle := func(ctx context.Context, t *testing.T, b *queueBroker, ds ...*mq.Delivery) {
		t.Helper()
		var first time.Time
		for _, d := range ds {
			told := d.Info().LeaseExpires
			_, ends := b.leaseOf(string(d.Body))
			// The run counts from when it asked, and the broker from when it
			// was asked.
			if late := ends.Sub(told); late < 0 || late > 10*time.Millisecond {
				t.Errorf("%s says that its lease runs out in %v, and it does in %v", d.Body, time.Until(told), time.Until(ends))
			}
			if left := time.Until(told); left < takes {
				t.Errorf("%s has %v of its lease left as its handler starts, want %v", d.Body, left, takes)
			}
			if d.LeaseKept() {
				t.Errorf("%s says that its lease is kept, and nothing extends it under its handler", d.Body)
			}
			if first.IsZero() || told.Before(first) {
				first = told
			}
		}
		if end, ok := ctx.Deadline(); !ok || !end.Equal(first) {
			t.Errorf("the handler's context ends in %v (%v), want it to end with the lease in %v", time.Until(end), ok, time.Until(first))
		}
		time.Sleep(takes)
	}
	for _, tc := range []struct {
		name string
		run  func(*testing.T, *queueBroker, *leaseRun)
	}{
		{"Run", func(t *testing.T, b *queueBroker, a *leaseRun) {
			a.run(func(ctx context.Context, d *mq.Delivery) error {
				handle(ctx, t, b, d)
				return nil
			}, mq.WithLeaseDeadline())
		}},
		{"RunBatch", func(t *testing.T, b *queueBroker, a *leaseRun) {
			a.runBatch(func(ctx context.Context, ds []*mq.Delivery) error {
				handle(ctx, t, b, ds...)
				return nil
			}, mq.WithLeaseDeadline())
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// Each extension takes a time of its own, so that the leases of
				// a batch do not end together.
				var asked atomic.Int64
				b := &queueBroker{lease: heldLease, extend: func(context.Context, string) error {
					time.Sleep(time.Duration(asked.Add(1)%10) * time.Millisecond)
					return nil
				}}
				r := newQueueRig(t, b)
				defer r.close()
				sent := inRows(90, 3)
				r.publish(sent...)
				a := r.consumer("A", 0)
				tc.run(t, b, a)
				time.Sleep(50 * heldLease)
				a.end()
				r.wantEachOnce(sent)
				b.check(t)
			})
		})
	}
}

// TestABatchHasUntilTheFirstOfItsLeasesRunsOut: the messages of a batch may have
// been received one after the other, and the run extends each when its turn comes.
// The first one of this batch has a new lease by the time the handler starts, and
// the second has the shorter one that it came with. The context of the handler
// goes by that.
func TestABatchHasUntilTheFirstOfItsLeasesRunsOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{lease: heldLease, extend: extendsEvery}
		r := newQueueRig(t, b)
		defer r.close()
		a := r.consumer("A", 0)
		// The driver receives these at once, and the run fetches them all together
		// as it starts.
		sent := []string{"a/m0", "b/m1", "c/m2", "d/m3", "e/m4", "pair/m5", "pair/m6"}
		r.publish(sent[:6]...)
		time.Sleep(heldLease * 3 / 20)
		r.publish(sent[6:]...)
		pairs := 0
		a.runBatch(func(ctx context.Context, ds []*mq.Delivery) error {
			if len(ds) == 2 {
				pairs++
				first, second := ds[0].Info().LeaseExpires, ds[1].Info().LeaseExpires
				if !second.Before(first) {
					t.Errorf("the leases of the pair end in %v and %v, want the second one to end first", time.Until(first), time.Until(second))
				}
				if end, ok := ctx.Deadline(); !ok || !end.Equal(second) {
					t.Errorf("the handler's context ends in %v (%v), want it to end with the second lease in %v", time.Until(end), ok, time.Until(second))
				}
			}
			time.Sleep(heldLease * 11 / 100)
			return nil
		}, mq.WithLeaseDeadline())
		time.Sleep(2 * heldLease)
		a.end()
		if pairs != 1 {
			t.Errorf("%d batches of two messages, want one", pairs)
		}
		r.wantEachOnce(sent)
	})
}

// TestARunThatMayNotExtendGoesOnAsItWas: a consumer may lack the permission to
// extend a lease, sqs:ChangeMessageVisibility say, and the Pub/Sub driver extends
// none by another whole lease, because its client library does that. Such a run
// hands every message to a handler, however late, as it did before it looked at
// leases, and hardly asks again. Giving the messages back instead would use up
// their attempts without their ever being handled.
func TestARunThatMayNotExtendGoesOnAsItWas(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal error
		leases  int
		run     func(*leaseRun)
	}{
		{"Run, not permitted", errors.New("not permitted"), 20, func(a *leaseRun) { a.run(takes(heldLease / 20)) }},
		{"Run, not supported", mq.ErrUnsupported, 20, func(a *leaseRun) { a.run(takes(heldLease / 20)) }},
		{"RunBatch, not permitted", errors.New("not permitted"), 20, func(a *leaseRun) {
			a.runBatch(func(context.Context, []*mq.Delivery) error { time.Sleep(heldLease / 5); return nil })
		}},
		// Only the guard's looks find out here, because no worker comes to a
		// message meanwhile.
		{"Run, with one handler all the time", errors.New("not permitted"), 3, func(a *leaseRun) { a.run(takes(3 * heldLease)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, extend: func(context.Context, string) error { return tc.refusal }}
				r := newQueueRig(t, b)
				defer r.close()
				a := r.consumer("A", 0)
				r.publish(inRows(500, 10)...)
				tc.run(a)
				// The run is in the middle of a handler then.
				time.Sleep(time.Duration(tc.leases)*heldLease + heldLease/40)
				st := a.c.Stats()
				if handled := int64(r.count()); handled != st.Acked+st.SettleFailures {
					t.Errorf("%d messages handled, and %d settled or refused, want none given back unhandled", handled, st.Acked+st.SettleFailures)
				}
				// Eight times a lease, and once for each goroutine of the round
				// that found out.
				if n, limit := st.LeaseExtensionFailures, int64(8*tc.leases+16); n > limit {
					t.Errorf("%d extensions asked for in %d leases, want no more than %d", n, tc.leases, limit)
				}
				a.end()
			})
		})
	}
}

// TestARunThatMayNotExtendGivesNothingBackAsAHandlerStarts: no message of this
// run waits for as long as its lease, so it has never needed the permission. A
// handler that may need more than is left makes the run ask for the first time,
// and the refusal is no reason to give the message back.
func TestARunThatMayNotExtendGivesNothingBackAsAHandlerStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages, each = 40, heldLease * 9 / 20
		b := &queueBroker{lease: heldLease, extend: func(context.Context, string) error { return errors.New("not permitted") }}
		r := newQueueRig(t, b)
		defer r.close()
		a := r.consumer("A", 2)
		sent := keyless(messages)
		r.publish(sent...)
		a.run(takes(each))
		time.Sleep((messages + 1) * each)
		a.end()
		r.wantEachOnce(sent)
		a.wantCalm()
		if back := b.gaveBack(); len(back) > 0 {
			t.Errorf("%d messages were given back unhandled, want none: %v", len(back), back)
		}
		if st := a.c.Stats(); st.LeaseExtensionFailures == 0 {
			t.Error("no extension was asked for, so this shows nothing")
		}
	})
}

// runEach is run with batches, each message of which h is given in turn.
func (l *leaseRun) runEach(h mq.HandlerFunc, opts ...mq.RunOption) {
	l.runBatch(func(ctx context.Context, ds []*mq.Delivery) error {
		for _, d := range ds {
			if err := h(ctx, d); err != nil {
				return err
			}
		}
		return nil
	}, opts...)
}

// TestARunThatMayNotExtendFetchesNoMoreThanItUsedTo is
// TestAnOrderedRunThatMayNotExtendFetchesNoMoreThanItUsedTo for the other runs,
// behind a message whose handler takes longer than the lease.
func TestARunThatMayNotExtendFetchesNoMoreThanItUsedTo(t *testing.T) {
	const messages = 400
	for _, tc := range []struct {
		name     string
		messages []string
		start    func(*leaseRun, mq.HandlerFunc, ...mq.RunOption)
	}{
		{"Run, by key", interleaved(16, messages), (*leaseRun).run},
		{"Run, without keys", keyless(messages), (*leaseRun).run},
		{"RunBatch, by key", interleaved(16, messages), (*leaseRun).runEach},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{}
				var long atomic.Bool
				r, a := b.mayNotExtend(t, func(context.Context, *mq.Delivery) error {
					if long.CompareAndSwap(false, true) {
						time.Sleep(heldLease * 3 / 2)
					}
					return nil
				}, tc.start)
				defer r.close()
				before := b.sent()
				r.publish(tc.messages...)
				time.Sleep(4 * heldLease)
				a.end()
				// As in the ordered run. A lane that takes all the run can hold
				// comes to 472.
				most := messages + 1 + narrowRun/narrowWorkers + 2*narrowFetch
				if got := b.sent() - before; got > most {
					t.Errorf("the broker sent the %d messages %d times, want at most %d", messages, got, most)
				}
				if left := len(b.queue); left > 0 {
					t.Errorf("%d messages are left in the queue, want none", left)
				}
			})
		})
	}
}

// TestARunWaitsForAFullLaneWhereARequeueWithdraws: a run goes on past a busy
// worker whose lane is long, because its guard keeps the leases of what waits. It
// fetches one message for each that is done then, and the others stay in the
// source. On a FIFO queue of SQS a requeue takes those back, and each has used up
// an attempt without a handler having seen it. So the run waits for a full lane
// there, as it did before it looked at leases, and holds most of the others when a
// message fails. An ordered run gives them back itself, for the order's sake.
func TestARunWaitsForAFullLaneWhereARequeueWithdraws(t *testing.T) {
	const messages, keys = 240, 8
	// The worker of k0 is busy with its first message. All the others go past it,
	// or those ahead of k0's tenth: a lane has room for eight, and the fetch loop
	// has the next in its hands.
	const past, upTo = messages - messages/keys, 9*keys - 9
	for _, tc := range []struct {
		name      string
		withdraws bool
		run       func(*leaseRun, mq.HandlerFunc, ...mq.RunOption)
		opts      []mq.RunOption
		want      int
	}{
		{"Run, and a requeue takes back one message", false, (*leaseRun).run, nil, past},
		{"Run", true, (*leaseRun).run, nil, upTo},
		{"Run under WithLeaseExtension", true, (*leaseRun).run, []mq.RunOption{mq.WithLeaseExtension(heldLease / 4)}, upTo},
		{"RunBatch", true, (*leaseRun).runEach, nil, upTo},
		{"Run, ordered", true, (*leaseRun).ordered, nil, past},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, extend: extendsEvery, withdraws: tc.withdraws}
				r := newQueueRig(t, b)
				defer r.close()
				sent := interleaved(keys, messages)
				r.publish(sent...)
				a := r.consumer("A", 0)
				tc.run(a, func(_ context.Context, d *mq.Delivery) error {
					if string(d.Body) == "k0-00" {
						time.Sleep(heldLease / 2)
					}
					return nil
				}, append(tc.opts, mq.WithConcurrency(16))...)
				time.Sleep(heldLease / 4)
				if got := r.count(); got != tc.want {
					t.Errorf("%d messages handled beside the busy worker, want %d", got, tc.want)
				}
				time.Sleep(heldLease / 2)
				a.end()
				r.wantEachOnceInOrder(sent)
			})
		})
	}
}

// TestARunGetsThroughWhereALeaseHasACeiling: nsqd keeps a message in flight for
// a quarter of an hour, however often it is touched, and other brokers have such
// a ceiling as well. What has to wait for longer goes back, and in time. Handled
// with what was left of its lease, each would have lost it under its handler, and
// so would the ones behind it.
func TestARunGetsThroughWhereALeaseHasACeiling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages, inALease, ceiling = 500, 10, 4 * heldLease
		b := &queueBroker{lease: heldLease}
		b.extend = func(_ context.Context, body string) error {
			if since, _ := b.leaseOf(body); time.Since(since) > ceiling-heldLease {
				return &mq.OpError{Code: mq.CodeInvalidArgument, Err: errors.New("in flight for too long")}
			}
			return nil
		}
		r := newQueueRig(t, b)
		defer r.close()
		sent := keyless(messages)
		r.publish(sent...)
		a := r.consumer("A", 0)
		a.run(takes(heldLease / inALease))
		time.Sleep((messages + 2) * heldLease / inALease)
		a.end()
		r.wantEachOnce(sent)
		if st := a.c.Stats(); st.Acked != messages || st.InFlight != 0 {
			t.Errorf("%d messages acknowledged and %d in flight, want all %d", st.Acked, st.InFlight, messages)
		}
	})
}

// TestARunExtendsAgainOnceItMay: a broker that has refused extensions for a
// while, or not answered, is asked again, and the run then gets through what is
// left as fast as its workers can.
func TestARunExtendsAgainOnceItMay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages, takesEach = 500, heldLease / 20
		start := time.Now()
		r := newLeaseRig(t, memory.OrderingRelaxed, func(string) error {
			if time.Since(start) < 3*heldLease {
				return errors.New("not permitted")
			}
			return nil
		})
		defer r.close()
		a := r.consumer("A", 0)
		r.publish(keyless(messages)...)
		a.run(takes(takesEach))
		time.Sleep(3*heldLease + messages*takesEach + heldLease)
		if st := a.c.Stats(); st.Acked != messages || st.InFlight != 0 {
			t.Errorf("%d messages acknowledged and %d in flight, want all %d", st.Acked, st.InFlight, messages)
		}
		a.end()
	})
}

// TestAnExtensionThatFailsOnceCostsNoMessageItsLease: a busy broker answers some
// extensions with an error. A message whose extension failed once was given up: its
// lease ran out, or it went back as the worker came to it, and either cost it an
// attempt. The extension is asked for again while the lease runs.
func TestAnExtensionThatFailsOnceCostsNoMessageItsLease(t *testing.T) {
	const messages, takesEach = 300, heldLease / 20
	for _, tc := range []struct {
		name string
		run  func(*leaseRun)
	}{
		{"Run", func(a *leaseRun) { a.run(takes(takesEach)) }},
		{"RunBatch", func(a *leaseRun) { a.runEach(takes(takesEach)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sent := inRows(messages, 5)
				var mu sync.Mutex
				failed := map[string]bool{}
				asked, failures := 0, 0
				b := &queueBroker{lease: heldLease, extend: func(_ context.Context, body string) error {
					mu.Lock()
					asked++
					// Every fourth fails, but no two of one message in a row.
					fails := asked%4 == 0 && !failed[body]
					failed[body] = fails
					if fails {
						failures++
					}
					mu.Unlock()
					if !fails {
						return nil
					}
					// Later than the ones that it grants at the same time. A look that
					// is refused before anything is granted leaves the rest for the
					// next one.
					time.Sleep(time.Millisecond)
					return errors.New("busy")
				}}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish(sent...)
				a := r.consumer("A", 0)
				tc.run(a)
				time.Sleep(messages*takesEach + heldLease)
				a.end()
				r.wantEachOnce(sent)
				a.wantCalm()
				if failures < messages/5 {
					t.Errorf("%d extensions failed, want one at the least for each message in five", failures)
				}
				if ran, back := b.ranOut(), b.gaveBack(); len(ran) != 0 || len(back) != 0 {
					t.Errorf("the leases of %d messages ran out and %d went back, want none: %q, %q", len(ran), len(back), ran, back)
				}
			})
		})
	}
}

// TestARunWithNothingWaitingExtendsAgainOnceItMay: a run with a worker for every
// message it holds has none that wait, so its looks find nothing to ask for. What
// waited in the driver still needs its lease extended as the handler starts. The
// run asks there again, for one message at a time, and one extension that failed
// is not the last.
func TestARunWithNothingWaitingExtendsAgainOnceItMay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages, workers, takesEach = 40, 2, heldLease * 3 / 5
		start := time.Now()
		b := &queueBroker{lease: heldLease, ahead: true, extend: func(context.Context, string) error {
			if time.Since(start) < 2*heldLease {
				return &mq.OpError{Code: mq.CodeUnavailable, Retryable: true}
			}
			return nil
		}}
		r := newQueueRig(t, b)
		defer r.close()
		r.publish(keyless(messages)...)
		a := r.consumer("A", workers)
		a.run(takes(takesEach), mq.WithConcurrency(workers))
		time.Sleep(2*heldLease + 3*messages/workers*takesEach)
		a.end()
		if left := len(b.queue); left > 0 {
			t.Errorf("%d of the %d messages are left in the queue after %d handler calls, want none", left, messages, r.count())
		}
	})
}

// TestAWaitingMessageWhoseLeaseIsGoneIsNotHandled: when the driver says that the
// lease of a waiting message is gone, the broker hands the message out again.
// The run gives it back and does not call the handler for it, which would do its
// work twice. The rest of its batch is handled.
func TestAWaitingMessageWhoseLeaseIsGoneIsNotHandled(t *testing.T) {
	lost := []string{"m030", "m044", "m045"}
	for _, tc := range []struct {
		name string
		run  func(*leaseRun, mq.HandlerFunc)
	}{
		{"Run", func(a *leaseRun, h mq.HandlerFunc) { a.run(h) }},
		{"under WithLeaseExtension", func(a *leaseRun, h mq.HandlerFunc) { a.run(h, mq.WithLeaseExtension(heldLease/4)) }},
		// m030 leads its batch of ten, and the others are in the middle of
		// theirs.
		{"RunBatch", func(a *leaseRun, h mq.HandlerFunc) {
			a.runBatch(func(ctx context.Context, ds []*mq.Delivery) error {
				for _, d := range ds {
					if err := h(ctx, d); err != nil {
						return err
					}
				}
				return nil
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				gone := map[string]bool{}
				b := &queueBroker{lease: heldLease, extend: func(_ context.Context, body string) error {
					mu.Lock()
					defer mu.Unlock()
					if slices.Contains(lost, body) && !gone[body] {
						gone[body] = true
						return mq.ErrLeaseLost
					}
					return nil
				}}
				r := newQueueRig(t, b)
				defer r.close()
				sent := inRows(100, 10)
				r.publish(sent...)
				attempts := map[string][]int{}
				a := r.consumer("A", 0)
				tc.run(a, func(_ context.Context, d *mq.Delivery) error {
					attempts[string(d.Body)] = append(attempts[string(d.Body)], d.Attempt)
					time.Sleep(heldLease / 20)
					return nil
				})
				time.Sleep(8 * heldLease)
				a.end()
				for _, body := range lost {
					if got := attempts[body]; !slices.Equal(got, []int{2}) {
						t.Errorf("%s was handled at the attempts %v, want only at the second", body, got)
					}
				}
				r.wantEachOnce(sent)
				if st := a.c.Stats(); st.InFlight != 0 {
					t.Errorf("%d messages in flight, want none", st.InFlight)
				}
			})
		})
	}
}

// TestAStoppedRunDoesNotWaitForExtensions: a broker that has stopped answering
// has the extensions of what waits on their way as the run is stopped. They end
// with the drain timeout, as the handlers do.
func TestAStoppedRunDoesNotWaitForExtensions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var asked atomic.Int64
		b := &queueBroker{lease: heldLease, extend: func(ctx context.Context, _ string) error {
			if asked.Add(1) <= 20 {
				return nil
			}
			<-ctx.Done()
			return ctx.Err()
		}}
		r := newQueueRig(t, b)
		defer r.close()
		r.publish(keyless(100)...)
		a := r.consumer("A", 0)
		const drain = heldLease / 100
		a.run(func(ctx context.Context, _ *mq.Delivery) error {
			select {
			case <-time.After(heldLease / 4):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}, mq.WithDrainTimeout(drain))
		// Extensions are asked for at five eighths of a lease.
		time.Sleep(heldLease*5/8 + time.Millisecond)
		stopped := time.Now()
		a.end()
		if took := time.Since(stopped); took > drain {
			t.Errorf("Run returned %v after it was stopped, want it back with the drain timeout of %v", took, drain)
		}
		// Sixteen are asked for at a time.
		if n := a.c.Stats().LeaseExtensionFailures; n > 16 {
			t.Errorf("%d extensions were asked for, want none but those that were on their way", n)
		}
	})
}

// TestARunThatHasCutItsHandlersGivesBackWhatWaits: each lane has room for all
// that waits. Once the drain timeout has passed, what is left there goes back to
// the broker. A handler that does not look at its context would be given one
// after another with a context that has ended, and Run would return after the
// last of them. So it is where the lanes are shorter, because a requeue
// withdraws.
func TestARunThatHasCutItsHandlersGivesBackWhatWaits(t *testing.T) {
	const takes = heldLease * 12 / 10
	run := func(l *leaseRun, opts ...mq.RunOption) {
		l.run(func(context.Context, *mq.Delivery) error { time.Sleep(takes); return nil }, opts...)
	}
	runBatch := func(l *leaseRun, opts ...mq.RunOption) {
		l.runBatch(func(context.Context, []*mq.Delivery) error { time.Sleep(takes); return nil }, opts...)
	}
	for _, tc := range []struct {
		name      string
		withdraws bool
		run       func(*leaseRun, ...mq.RunOption)
	}{
		{"Run", false, run},
		{"RunBatch", false, runBatch},
		{"Run, where a requeue withdraws", true, run},
		{"RunBatch, where a requeue withdraws", true, runBatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, extend: extendsEvery, withdraws: tc.withdraws}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k1/m1", "k2/m2", "k3/m3", "k4/m4")
				a := r.consumer("A", 8)
				tc.run(a, mq.WithDrainTimeout(heldLease))
				time.Sleep(heldLease / 10)
				stopped := time.Now()
				a.end()
				if took := time.Since(stopped); took > takes {
					t.Errorf("Run returned %v after it was stopped, want it back with its first handler", took)
				}
				if back := b.gaveBack(); !slices.Equal(back, []string{"m2", "m3", "m4"}) {
					t.Errorf("given back %q, want what waited behind the handler", back)
				}
				r.wantHandled("A m1")
			})
		})
	}
}

// TestAnExtendedLeaseStaysOnTheDriversClock: a delivery whose lease was extended while
// it waited says when that lease ends on the clock which stamped the rest of it. Read
// against the run's clock it is over, or runs for days, as it was before.
func TestAnExtendedLeaseStaysOnTheDriversClock(t *testing.T) {
	for _, ahead := range []time.Duration{0, 24 * time.Hour, -24 * time.Hour} {
		t.Run(ahead.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, extend: extendsEvery, clock: ahead}
				r := newQueueRig(t, b)
				defer r.close()
				sent := inRows(6, 6)
				r.publish(sent...)
				a := r.consumer("A", 0)
				var moved atomic.Int64
				a.run(func(_ context.Context, d *mq.Delivery) error {
					info := d.Info()
					_, ends := b.leaseOf(string(d.Body))
					if off := ends.Add(ahead).Sub(info.LeaseExpires); off < 0 || off > 10*time.Millisecond {
						t.Errorf("%s says that its lease ends %v after it was received, %v before it does", d.Body, info.LeaseExpires.Sub(info.ReceivedAt), off)
					}
					if info.LeaseExpires.Sub(info.ReceivedAt) > heldLease {
						moved.Add(1)
					}
					time.Sleep(heldLease / 2)
					return nil
				})
				time.Sleep(4 * heldLease)
				a.end()
				r.wantEachOnce(sent)
				if n := moved.Load(); n < 4 {
					t.Errorf("%d of %d said that their lease was extended, want 4 at least", n, len(sent))
				}
			})
		})
	}
}

// TestARunHandlesDeliveriesStampedOnAnotherClock: a driver may have a clock of
// its own, as in many a test. Its leases read as over when they arrive, or as
// running for days, and the run handles every message all the same.
func TestARunHandlesDeliveriesStampedOnAnotherClock(t *testing.T) {
	for _, ahead := range []time.Duration{24 * time.Hour, -24 * time.Hour} {
		t.Run(ahead.String(), func(t *testing.T) {
			clk := newFixedClock()
			clk.advance(time.Since(clk.Now()) + ahead)
			cl, b := openFakeClocked(t, fakeConfig{lease: time.Minute, extend: true}, clk, "orders")
			c := consume(t, cl, mq.ConsumerConfig{})
			publishKeyed(t, cl, "acct", 50)
			h := &collector{}
			run := startRun(t, c, h)
			waitFor(t, "every message to be acked", func() bool { return b.counts("orders", "billing").acked == 50 })
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Errorf("Run = %v, want context.Canceled", err)
			}
			if n := b.counts("orders", "billing").requeued; n != 0 || h.count() != 50 {
				t.Errorf("%d handler calls and %d deliveries given back, want fifty and none", h.count(), n)
			}
		})
	}
}

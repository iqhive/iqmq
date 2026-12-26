package middleware_test

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/middleware"
)

// TestDedupForgetsAKeyWhoseHandlerNackedItsOwnDelivery is the reported
// defect: a handler that nacked its delivery and returned nil left its key
// recorded, so the redelivery it asked for read as a duplicate and was acked
// without reaching it. The work was lost. The handler that acks its own
// delivery is TestDedupSettlesTheDuplicateItSuppresses, and still keeps its
// key.
func TestDedupForgetsAKeyWhoseHandlerNackedItsOwnDelivery(t *testing.T) {
	h := newHarness(t)
	var calls, duplicates atomic.Int64
	chain := middleware.Dedup(middleware.DedupConfig{
		Store: mustNewLRUStore(t, 64),
		OnDuplicate: func(context.Context, *mq.Delivery, string) {
			duplicates.Add(1)
		},
	})
	handler := mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		if calls.Add(1) == 1 {
			if err := d.Nack(); err != nil {
				t.Errorf("Nack: %v", err)
			}
		}
		return nil
	})
	r := h.run(chain(handler))
	h.publish(1, func(int) string { return "id-0" })
	waitFor(t, "the redelivery to reach the handler", func() bool { return calls.Load() == 2 })
	_ = r.stop()
	if n := duplicates.Load(); n != 0 {
		t.Fatalf("Dedup acked %d redelivery(ies) of a nacked delivery as a duplicate", n)
	}
}

// contextStore is an IdempotencyStore that, like any network-backed one,
// does nothing for a call whose context has ended. Forget has no error to
// report, so such a call fails silently. It records whether the Forget it
// carried out had a deadline.
type contextStore struct {
	*middleware.LRUStore
	bounded atomic.Bool
}

func (s *contextStore) Seen(ctx context.Context, key string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return s.LRUStore.Seen(ctx, key)
}

func (s *contextStore) Forget(ctx context.Context, key string) {
	if ctx.Err() != nil {
		return
	}
	_, ok := ctx.Deadline()
	s.bounded.Store(ok)
	s.LRUStore.Forget(ctx, key)
}

// TestDedupForgetsAKeyAfterTheDeliverysContextEnded: a handler that fails
// because its context ended (the lease under mq.WithLeaseDeadline, a Timeout
// outside Dedup, a runner shutting down) has failed, and Forget is what lets
// the redelivery be processed. Dedup called Forget with that same ended
// context, so a store that honours its context kept the key, and the
// redelivery was acked as a duplicate without reaching the handler: the
// message was lost. Forget now runs on the delivery's values without its
// cancellation, under a deadline of its own.
func TestDedupForgetsAKeyAfterTheDeliverysContextEnded(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail func(ctx context.Context) error
	}{
		{name: "a failure", fail: func(ctx context.Context) error { return ctx.Err() }},
		{name: "a postponement", fail: func(ctx context.Context) error { return mq.Postpone(ctx.Err(), 0) }},
		{name: "a panic", fail: func(context.Context) error { panic("in the handler") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &contextStore{LRUStore: mustNewLRUStore(t, 64)}
			var calls, duplicates atomic.Int64
			var cancel context.CancelFunc
			h := middleware.Dedup(middleware.DedupConfig{
				Store: store,
				OnDuplicate: func(context.Context, *mq.Delivery, string) {
					duplicates.Add(1)
				},
			})(mq.HandlerFunc(func(ctx context.Context, _ *mq.Delivery) error {
				if calls.Add(1) == 1 {
					cancel() // the first attempt outlives its context
					return tc.fail(ctx)
				}
				return nil
			}))
			first, c := context.WithCancel(context.Background())
			cancel = c
			func() {
				// The runner recovers a panic above Dedup.
				defer func() { _ = recover() }()
				_ = h.Handle(first, delivery2("order", "id-1"))
			}()
			// The broker redelivers the failed message.
			_ = h.Handle(context.Background(), delivery2("order", "id-1"))
			if calls.Load() != 2 || duplicates.Load() != 0 {
				t.Fatalf("the redelivery of a message whose handler failed on its context reached the handler %d time(s) "+
					"and was acked as a duplicate %d time(s): Forget ran on the ended context and the key stayed",
					calls.Load()-1, duplicates.Load())
			}
			if !store.bounded.Load() {
				t.Fatal("Forget ran on a context with no deadline: a store that hangs would hold the delivery for ever")
			}
		})
	}
}

// TestDedupForgetsAKeyWhoseKeptDeliveryIsNackedLater is the same failure one
// step later. Under mq.SettlementManual a handler may keep its delivery and
// settle it after it returns. One that hands it to a worker and returns nil,
// the worker then nacking it for redelivery, has failed it as surely as a
// handler that nacked before returning. Dedup decides as the handler returns,
// saw an unsettled delivery and a nil error, and kept the key, so the
// redelivery the Nack asked for was acked as a duplicate without reaching the
// handler. It now reads mq.Delivery.HandlerSettles and forgets the key of a
// delivery the handler kept.
func TestDedupForgetsAKeyWhoseKeptDeliveryIsNackedLater(t *testing.T) {
	h := newHarness(t)
	var calls, duplicates atomic.Int64
	chain := middleware.Dedup(middleware.DedupConfig{
		Store: mustNewLRUStore(t, 64),
		OnDuplicate: func(context.Context, *mq.Delivery, string) {
			duplicates.Add(1)
		},
	})
	kept := make(chan *mq.Delivery, 2)
	handler := mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		calls.Add(1)
		kept <- d // handed to a worker, which settles it later
		return nil
	})
	r := h.run(chain(handler), mq.WithSettlement(mq.SettlementManual))
	h.publish(1, func(int) string { return "id-0" })
	if err := (<-kept).Nack(); err != nil {
		t.Fatalf("Nack: %v", err)
	}
	waitFor(t, "the redelivery to be handled or acked as a duplicate", func() bool {
		return calls.Load()+duplicates.Load() == 2
	})
	_ = r.stop()
	if n := duplicates.Load(); n != 0 {
		t.Fatalf("Dedup acked %d redelivery(ies) of a kept delivery nacked after its handler returned as a duplicate", n)
	}
}

// TestDedupForgetsAKeyNackedWhileItDecides: the same failure, with the Nack
// landing as Dedup decides. It asked first whether the delivery was settled
// without an Ack and then whether it was kept unsettled. A Nack between the two
// made both answers no, the key stayed, and the redelivery was acked as a
// duplicate without a handler having done the work. The handler's wait is swept
// over the time a Nack takes, so that some of the Nacks land there.
func TestDedupForgetsAKeyNackedWhileItDecides(t *testing.T) {
	const messages = 10_000
	h := newHarness(t)
	var calls, duplicates atomic.Int64
	var kept atomic.Pointer[mq.Delivery]
	chain := middleware.Dedup(middleware.DedupConfig{
		Store: mustNewLRUStore(t, 2*messages),
		OnDuplicate: func(context.Context, *mq.Delivery, string) {
			duplicates.Add(1)
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	handler := mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		n := calls.Add(1)
		if d.Info().Attempt > 1 {
			return d.Ack()
		}
		for !kept.CompareAndSwap(nil, d) { // to a worker, which nacks it at once
			if ctx.Err() != nil {
				return nil // the test has ended, and the worker with it
			}
			runtime.Gosched()
		}
		wait := time.Duration(n%1000) * time.Nanosecond
		if n%2 == 0 {
			wait *= 32 // a Nack takes 10 to 20 times as long under the race detector
		}
		for start := time.Now(); time.Since(start) < wait; {
		}
		return nil
	})
	var worker sync.WaitGroup
	worker.Go(func() {
		for ctx.Err() == nil {
			if d := kept.Swap(nil); d != nil {
				_ = d.Nack()
			}
			runtime.Gosched()
		}
	})
	t.Cleanup(func() {
		cancel()
		worker.Wait()
	})
	r := h.run(chain(handler), mq.WithSettlement(mq.SettlementManual))
	h.publish(messages, strconv.Itoa)
	waitFor(t, "every redelivery to be handled or acked as a duplicate", func() bool {
		return calls.Load()+duplicates.Load() == 2*messages
	})
	_ = r.stop()
	if n := duplicates.Load(); n != 0 {
		t.Fatalf("Dedup acked %d of %d redeliveries of a nacked message as duplicates", n, messages)
	}
}

// TestTheLRUStoreIsBoundedInBytes (hunt 11 cx11-2): Dedup's default key is the
// message ID, which on the consume side is whatever the producer wrote, and
// the default LRUStore is bounded in keys and kept each key whole. A producer
// that set 1 MiB IDs made the store retain 1 MiB per message after the message
// was gone: 16 GiB at the default capacity. A long key is kept as its digest,
// and is still seen and forgotten as itself.
func TestTheLRUStoreIsBoundedInBytes(t *testing.T) {
	const (
		n      = 32
		idSize = 1 << 20
	)
	ctx := context.Background()
	store := mustNewLRUStore(t, middleware.DefaultDedupCapacity)
	var calls atomic.Int64
	h := middleware.Dedup(middleware.DedupConfig{Store: store})(mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
		calls.Add(1)
		return nil
	}))
	id := func(i int) string { return strings.Repeat("x", idSize-8) + fmt.Sprintf("%08d", i) }
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := range n {
		if err := h.Handle(ctx, delivery2("body", id(i))); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if retained := int64(after.HeapAlloc) - int64(before.HeapAlloc); retained > 4<<20 {
		t.Errorf("after %d deliveries with %d-byte IDs (each handled and gone), the Dedup store retains %.1f MiB: at DefaultDedupCapacity (%d keys) that is %.1f GiB",
			n, idSize, float64(retained)/(1<<20), middleware.DefaultDedupCapacity,
			float64(retained)/n*middleware.DefaultDedupCapacity/(1<<30))
	}
	// IDs that differ only past the first 64 bytes are distinct.
	for i := range n {
		if seen, err := store.Seen(ctx, id(i)); err != nil || !seen {
			t.Fatalf("Seen(id %d) = %v, %v; want seen", i, seen, err)
		}
	}
	if seen, _ := store.Seen(ctx, id(n)); seen {
		t.Fatal("Seen of a new long ID = true")
	}
	store.Forget(ctx, id(n))
	if seen, _ := store.Seen(ctx, id(n)); seen {
		t.Fatal("a forgotten long ID is still seen")
	}
	if calls.Load() != n || store.Len() != n+1 {
		t.Fatalf("handler calls %d, Len %d; want %d, %d", calls.Load(), store.Len(), n, n+1)
	}
}

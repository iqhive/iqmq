package idempotency_test

import (
	"context"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/memory"
	"github.com/iqhive/iqmq/x/idempotency"
)

// TestADuplicateIsSettledUnderManualSettlement is the reported defect: the
// duplicate path returned nil and settled nothing, which under
// mq.SettlementManual -- where the runner settles nothing either -- left the
// duplicate in flight, to be redelivered and skipped again every time its
// lease ran out, for ever.
func TestADuplicateIsSettledUnderManualSettlement(t *testing.T) {
	cl, b := memory.NewForTest(t, memory.TestTopics("orders"))
	c, err := cl.Consumer(context.Background(), mq.ConsumerConfig{Topic: "orders", Subscription: "billing"})
	if err != nil {
		t.Fatalf("opening the consumer: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	store, err := idempotency.NewMemoryStore(idempotency.MemoryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ic, err := idempotency.New(idempotency.Config{Store: store, Key: idempotency.KeyFromID(), Window: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	// Under manual settlement the handler owns the deliveries it is given,
	// so it acks the one that reaches it; the duplicate never does.
	handler := mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		calls.Add(1)
		return d.Ack()
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = c.Run(ctx, ic.Middleware()(handler), mq.WithSettlement(mq.SettlementManual))
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	for range 2 {
		if err := cl.Publish(context.Background(), "orders", &mq.Message{ID: "order-1", Body: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, "both deliveries to be settled", func() bool {
		s, err := b.Inspect("orders", "billing")
		return err == nil && s.Acked == 2 && s.InFlight == 0
	})
	if n := calls.Load(); n != 1 {
		t.Fatalf("the handler ran %d times, want 1", n)
	}
	if c := ic.Counts(); c.Skipped != 1 {
		t.Fatalf("Counts = %+v, want Skipped 1", c)
	}
}

// TestAKeptDeliveryNackedLaterIsNotCommitted: under mq.SettlementManual a
// handler may keep its delivery and settle it after it returns. One that
// hands it to a worker and returns nil, the worker then nacking it for
// redelivery, has failed it as surely as a handler that nacked before
// returning, whose claim is aborted. The middleware decides as the handler
// returns, saw an unsettled delivery and a nil error, and committed the
// claim, so the redelivery the Nack asked for was skipped as a duplicate. It
// now reads mq.Delivery.HandlerSettles and aborts the claim of a delivery the
// handler kept.
func TestAKeptDeliveryNackedLaterIsNotCommitted(t *testing.T) {
	cl, _ := memory.NewForTest(t, memory.TestTopics("orders"))
	c, err := cl.Consumer(context.Background(), mq.ConsumerConfig{Topic: "orders", Subscription: "billing"})
	if err != nil {
		t.Fatalf("opening the consumer: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	store, err := idempotency.NewMemoryStore(idempotency.MemoryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ic, err := idempotency.New(idempotency.Config{Store: store, Key: idempotency.KeyFromID(), Window: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	kept := make(chan *mq.Delivery, 2)
	handler := mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		calls.Add(1)
		kept <- d // handed to a worker, which settles it later
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = c.Run(ctx, ic.Middleware()(handler), mq.WithSettlement(mq.SettlementManual))
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	if err := cl.Publish(context.Background(), "orders", &mq.Message{ID: "order-1", Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if err := (<-kept).Nack(); err != nil {
		t.Fatalf("Nack: %v", err)
	}
	waitUntil(t, "the redelivery to be handled or skipped", func() bool {
		return calls.Load()+ic.Counts().Skipped == 2
	})
	if c := ic.Counts(); c.Skipped != 0 {
		t.Fatalf("Counts = %+v: the redelivery of a kept delivery nacked after its handler returned was skipped as a duplicate", c)
	}
}

// TestANackWhileTheMiddlewareDecidesIsNotCommitted: the same failure, with the
// Nack landing as the middleware decides. It asked first whether the delivery
// was settled without an Ack and then whether it was kept unsettled. A Nack
// between the two made both answers no, the claim was committed, and the
// redelivery was skipped as a duplicate without a handler having done the
// work. The handler's wait is swept over the time a Nack takes, so that some of
// the Nacks land there.
func TestANackWhileTheMiddlewareDecidesIsNotCommitted(t *testing.T) {
	const messages = 10_000
	cl, _ := memory.NewForTest(t, memory.TestTopics("orders"))
	c, err := cl.Consumer(context.Background(), mq.ConsumerConfig{Topic: "orders", Subscription: "billing"})
	if err != nil {
		t.Fatalf("opening the consumer: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	store, err := idempotency.NewMemoryStore(idempotency.MemoryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ic, err := idempotency.New(idempotency.Config{Store: store, Key: idempotency.KeyFromID(), Window: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	var kept atomic.Pointer[mq.Delivery]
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
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = c.Run(ctx, ic.Middleware()(handler), mq.WithSettlement(mq.SettlementManual))
	})
	wg.Go(func() {
		for ctx.Err() == nil {
			if d := kept.Swap(nil); d != nil {
				_ = d.Nack()
			}
			runtime.Gosched()
		}
	})
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	for i := range messages {
		if err := cl.Publish(context.Background(), "orders", &mq.Message{ID: strconv.Itoa(i), Body: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, "every redelivery to be handled or skipped", func() bool {
		return calls.Load()+ic.Counts().Skipped == 2*messages
	})
	if n := ic.Counts().Skipped; n != 0 {
		t.Fatalf("%d of %d redeliveries of a nacked message were skipped as duplicates", n, messages)
	}
}

// unsettledBroker is a memory broker whose sources have NATS Core's
// settlement: none, so every Ack, Nack and Reject answers mq.ErrNotSettleable.
type unsettledBroker struct{ *memory.Broker }

// OpenSource opens the broker's source without its settler.
func (b unsettledBroker) OpenSource(ctx context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	src, err := b.Broker.OpenSource(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return noSettler{src}, nil
}

// noSettler is a source with no settler, the AckNone model.
type noSettler struct{ mq.Source }

// Settler reports the AckNone model.
func (noSettler) Settler() mq.Settler { return nil }

// TestADuplicateIsSkippedUnderManualSettlementOnASourceWithNoSettlement is
// the reported defect. Under mq.SettlementManual every delivery was marked as
// the handler's to settle (HandlerSettles), and on a source with no
// settlement (NATS Core) the handler can never settle one, so the interceptor
// took every delivery for one kept to be settled later and aborted its claim:
// a duplicate, a publisher's retry after an ambiguous publish, was processed
// again. Under SettlementAuto it was skipped. One worker handles the messages
// in order, so the handling of "other" shows both of "same" are done with.
func TestADuplicateIsSkippedUnderManualSettlementOnASourceWithNoSettlement(t *testing.T) {
	b, err := memory.NewBroker(memory.Config{AutoCreate: true})
	if err != nil {
		t.Fatal(err)
	}
	cl := mq.NewClient(unsettledBroker{b})
	t.Cleanup(func() { _ = cl.Close() })
	c, err := cl.Consumer(context.Background(), mq.ConsumerConfig{Topic: "orders", Subscription: "billing"})
	if err != nil {
		t.Fatalf("opening the consumer: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	store, err := idempotency.NewMemoryStore(idempotency.MemoryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ic, err := idempotency.New(idempotency.Config{Store: store, Key: idempotency.KeyFromID(), Window: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var ids []string
	handler := mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		mu.Lock()
		ids = append(ids, d.ID)
		mu.Unlock()
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = c.Run(ctx, ic.Middleware()(handler), mq.WithSettlement(mq.SettlementManual))
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	for _, id := range []string{"same", "same", "other"} {
		if err := cl.Publish(context.Background(), "orders", &mq.Message{ID: id, Body: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, "the handler to be given other", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return slices.Contains(ids, "other")
	})
	mu.Lock()
	got := append([]string(nil), ids...)
	mu.Unlock()
	if len(got) != 2 || got[0] != "same" || got[1] != "other" {
		t.Fatalf("the handler was given %v, want [same other]: the duplicate was processed again (counts %+v)", got, ic.Counts())
	}
	if n := ic.Counts().Skipped; n != 1 {
		t.Fatalf("Counts().Skipped = %d, want 1", n)
	}
}

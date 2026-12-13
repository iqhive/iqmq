package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	kq "github.com/iqhive/iqmq/drivers/kafka"
)

// TestOneCallersCancellationFailsNoOtherPublication: franz-go fails a
// partition's whole buffer when the first record of its head batch has a
// context that is done (its gapless ordering), and with
// AllowIdempotentProduceCancellation one record's context is also the
// context of the produce request carrying it. The driver produced a
// synchronous publication under its caller's context, ended by its
// publisher's Close as well, so publication A, whose caller gave up, whose
// deadline passed or whose publisher closed, failed publication B, whose
// caller did nothing, with a cancellation B's caller never made; an admitted
// ConfirmNone or asynchronous B was failed after its call had returned.
//
// A and B wait on one partition: behind a produce the broker holds, or in one
// batch that lingers. Config.UnboundedDelivery, which turns the option off,
// does not help with the second.
func TestOneCallersCancellationFailsNoOtherPublication(t *testing.T) {
	// Serial: franz-go counts A as buffered before it places it, and beside other
	// tests A's call could end in between. Its deadline cases also give A 50ms.
	type setup struct {
		name      string
		linger    bool
		unbounded bool
	}
	type how struct {
		name     string
		deadline bool // A's per-call deadline passes rather than its caller cancelling
		closeA   bool // A's publisher closes rather than its caller cancelling
		confirmB mq.ConfirmationMode
		asyncB   bool
	}
	for _, st := range []setup{
		{name: "behind a held produce"},
		{name: "in a lingering batch", linger: true},
		{name: "in a lingering batch, UnboundedDelivery", linger: true, unbounded: true},
	} {
		for _, hw := range []how{
			{name: "A cancelled"},
			{name: "A's deadline passes", deadline: true},
			{name: "A's publisher closes", closeA: true},
			{name: "A cancelled, B ConfirmNone", confirmB: mq.ConfirmNone},
			{name: "A cancelled, B asynchronous", asyncB: true},
		} {
			t.Run(st.name+"/"+hw.name, func(t *testing.T) {
				topic := newTopic("isolation")
				cl := cluster(t, 1, []string{topic})
				c, b := openPair(t, cl, func(cfg *kq.Config) {
					cfg.UnboundedDelivery = st.unbounded
					if st.linger {
						cfg.Linger = 500 * time.Millisecond
					}
				})
				pf, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
				if err != nil {
					t.Fatalf("Publisher: %v", err)
				}
				pa, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
				if err != nil {
					t.Fatalf("Publisher A: %v", err)
				}
				pb, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Confirmation: hw.confirmB})
				if err != nil {
					t.Fatalf("Publisher B: %v", err)
				}
				publish(t, c, topic, &mq.Message{Body: []byte("warm")})
				want := int64(3) // warm, A and B
				buffered := int64(0)
				release := func() {}
				filler := make(chan error, 1)
				if !st.linger {
					var held <-chan struct{}
					held, release = holdFirstProduce(t, cl)
					go func() { filler <- pf.Publish(context.Background(), &mq.Message{Body: []byte("filler")}) }()
					<-held
					want, buffered = 4, 1
				}
				actx, cancelA := context.WithCancel(context.Background())
				if hw.deadline {
					actx, cancelA = context.WithTimeout(context.Background(), 50*time.Millisecond)
				}
				defer cancelA()
				aerr := make(chan error, 1)
				go func() { aerr <- pa.Publish(actx, &mq.Message{Body: []byte("A")}) }()
				waitFor(t, 5*time.Second, "A buffered", func() bool { return b.Client().BufferedProduceRecords() >= buffered+1 })
				berr := make(chan error, 1)
				switch {
				case hw.asyncB:
					if err := pb.PublishAsync(context.Background(), &mq.Message{Body: []byte("B")}, func(r mq.PublishResult) { berr <- r.Err }); err != nil {
						t.Fatalf("PublishAsync B: %v", err)
					}
				default:
					go func() { berr <- pb.Publish(context.Background(), &mq.Message{Body: []byte("B")}) }()
				}
				waitFor(t, 5*time.Second, "B buffered", func() bool { return b.Client().BufferedProduceRecords() >= buffered+2 })
				if hw.confirmB == mq.ConfirmNone {
					if err := <-berr; err != nil {
						t.Fatalf("B's ConfirmNone Publish = %v, want nil", err)
					}
				}
				amb := b.AmbiguousPublications()
				switch {
				case hw.closeA:
					if err := pa.Close(); err != nil {
						t.Fatalf("closing publisher A: %v", err)
					}
				case hw.deadline:
					<-actx.Done()
				default:
					cancelA()
				}
				ea := <-aerr
				if ea == nil || !mq.IsAmbiguous(ea) {
					t.Errorf("A, whose wait ended, = %v, want an unknown outcome", ea)
				}
				time.Sleep(100 * time.Millisecond)
				release()
				if !st.linger {
					if err := <-filler; err != nil {
						t.Fatalf("filler: %v", err)
					}
				}
				var eb error
				if hw.confirmB != mq.ConfirmNone {
					eb = <-berr
				}
				if eb != nil {
					t.Errorf("B, whose caller did nothing, = %v (code %v): another publication's cancellation failed it", eb, mq.CodeOf(eb))
				}
				if err := pb.Flush(t.Context()); err != nil {
					t.Errorf("B's Flush: %v", err)
				}
				waitFor(t, 5*time.Second, "A and B in the log", func() bool { return cl.PartitionInfo(topic, 0).HighWatermark >= want })
				// A's own unknown outcome is the one ambiguous answer.
				if n := b.AmbiguousPublications() - amb; n != 1 {
					t.Errorf("%d ambiguous publications counted, want 1 (A's): B was failed after its call returned", n)
				}
			})
		}
	}
}

// TestAPublishEndedInsideProduceStopsWaiting: a synchronous Publish whose
// context ended, or whose publisher closed, after franz-go took its record's
// room in the buffer and before Produce returned, ended the record's context
// and then waited for its promise alone, on the word that franz-go fails such
// a record soon. franz-go fails a batch for a context only through its first
// record, so a record that joined a batch another call began waited for the
// broker's answer: Config.DeliveryTimeout, or for ever on a cluster that does
// not answer under UnboundedDelivery or on a client without a delivery
// timeout. The driver's partitioner now settles the race: a record it places
// first is out of reach of the call's end, which then stops the wait with an
// unknown outcome, and one whose call ended first it refuses, so franz-go
// fails it before it is placed, at once and definitely.
//
// B begins a batch that lingers and that the broker then holds, and A's
// record would join it. A's end comes as the partitioner reads A's context,
// before it places the record, or once franz-go has placed it in the batch.
func TestAPublishEndedInsideProduceStopsWaiting(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		placed bool // A's call ends after franz-go placed its record
		close  bool // A's publisher closes rather than its caller cancelling
	}{
		{name: "cancelled before it was placed"},
		{name: "closed before it was placed", close: true},
		{name: "cancelled once it was placed", placed: true},
		{name: "closed once it was placed", placed: true, close: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topic := newTopic("inside-produce")
			cl := cluster(t, 1, []string{topic})
			var endA atomic.Pointer[func()]
			var recA atomic.Pointer[kgo.Record]
			fire := func() {
				if f := endA.Swap(nil); f != nil {
					(*f)()
					endReached(tc.placed, recA.Load())
				}
			}
			raw, err := kgo.NewClient(
				kgo.SeedBrokers(cl.ListenAddrs()...),
				kgo.RecordPartitioner(kq.Partitioner()),
				kgo.ProducerLinger(200*time.Millisecond),
				kgo.WithHooks(partitionedHook(func(r *kgo.Record) {
					if tc.placed && string(r.Value) == "A" {
						fire()
					}
				}), bufferedHook(func(r *kgo.Record) {
					if string(r.Value) == "A" {
						recA.Store(r)
					}
				})),
			)
			if err != nil {
				t.Fatalf("kgo.NewClient: %v", err)
			}
			b, err := kq.BackendWithClient(t.Context(), raw, driverkit.ClientBorrowed, config(cl))
			if err != nil {
				raw.Close()
				t.Fatalf("BackendWithClient: %v", err)
			}
			t.Cleanup(func() {
				_ = b.Close()
				raw.Close()
			})
			sa, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic})
			if err != nil {
				t.Fatalf("OpenSink A: %v", err)
			}
			sb, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic})
			if err != nil {
				t.Fatalf("OpenSink B: %v", err)
			}
			// The topic's partitions are known after this, so Produce
			// partitions the next records on its caller's goroutine.
			if err := sa.Publish(t.Context(), &mq.Message{Body: []byte("warm")}, nil); err != nil {
				t.Fatalf("warm: %v", err)
			}
			_, release := holdFirstProduce(t, cl)
			berr := make(chan error, 1)
			if err := sb.(mq.AsyncSink).PublishAsync(context.Background(), &mq.Message{Body: []byte("B")}, nil, func(err error) { berr <- err }); err != nil {
				t.Fatalf("PublishAsync B: %v", err)
			}
			waitFor(t, 5*time.Second, "B buffered", func() bool { return raw.BufferedProduceRecords() >= 1 })

			base, cancelA := context.WithCancel(context.Background())
			defer cancelA()
			end := func() {
				if tc.close {
					_ = sa.Close()
					return
				}
				cancelA()
			}
			endA.Store(&end)
			var fired atomic.Bool
			actx := base
			if !tc.placed {
				actx = &partitionReadCtx{Context: base, read: func() { fired.Store(true); fire() }}
			}
			aerr := make(chan error, 1)
			go func() { aerr <- sa.Publish(actx, &mq.Message{Body: []byte("A")}, nil) }()

			var ea error
			select {
			case ea = <-aerr:
			case <-time.After(3 * time.Second):
				release()
				ea = <-aerr
				t.Fatalf("A's Publish had not returned 3s after its call ended; it returned %v once the broker answered", ea)
			}
			if endA.Load() != nil || !tc.placed && !fired.Load() {
				t.Fatal("A's call was never ended inside Produce, so the test proves nothing")
			}
			if tc.placed {
				if !mq.IsAmbiguous(ea) || !errors.Is(ea, mq.ErrSettlementUnknown) {
					t.Errorf("A, ended after its record joined a batch = %v (code %v), want an unknown outcome", ea, mq.CodeOf(ea))
				}
			} else {
				if ea == nil || mq.IsAmbiguous(ea) || !errors.Is(ea, context.Canceled) {
					t.Errorf("A, ended before its record was placed = %v (code %v), want a definite failure carrying the cancellation: the record was never sent", ea, mq.CodeOf(ea))
				}
			}
			release()
			if err := <-berr; err != nil {
				t.Errorf("B, whose call did nothing, = %v", err)
			}
			want := int64(2) // warm and B
			if tc.placed {
				want = 3
			}
			waitFor(t, 5*time.Second, "the log", func() bool { return cl.PartitionInfo(topic, 0).HighWatermark >= want })
			time.Sleep(200 * time.Millisecond)
			if got := cl.PartitionInfo(topic, 0).HighWatermark; got != want {
				t.Errorf("the log holds %d records, want %d", got, want)
			}
		})
	}
}

// TestAnUnconfirmedPublishEndedInsideProduceFailsNoOtherPublication is
// [TestAPublishEndedInsideProduceStopsWaiting] for the calls that do not wait
// for their record's promise: a ConfirmNone Publish, a PublishAsync and a
// PublishOwned. Their call's end cancelled the record's context until Produce
// had returned, so a call that ended after franz-go had placed the record left
// it at the head of its batch under an ended context, and franz-go failed
// every publication batched behind it with it: B, a synchronous Publish whose
// caller did nothing, was answered with A's cancellation and never sent. The
// driver's partitioner settles the race for these calls too: a record it
// places first is out of reach of the call's end, and one whose call ended
// first it refuses, so franz-go fails it before it is placed, and the call's
// answer is definite.
//
// A's record begins a batch that lingers, and B's joins it. A's call ends as
// the partitioner reads A's context, before it places the record, or once
// franz-go has placed it.
func TestAnUnconfirmedPublishEndedInsideProduceFailsNoOtherPublication(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"ConfirmNone Publish", "PublishAsync", "PublishOwned"} {
		for _, placed := range []bool{false, true} {
			name := kind + "/cancelled before it was placed"
			if placed {
				name = kind + "/cancelled once it was placed"
			}
			t.Run(name, func(t *testing.T) {
				topic := newTopic("inside-produce-unconfirmed")
				cl := cluster(t, 1, []string{topic})
				var endA atomic.Pointer[func()]
				var recA atomic.Pointer[kgo.Record]
				fire := func() {
					if f := endA.Swap(nil); f != nil {
						(*f)()
						endReached(placed, recA.Load())
					}
				}
				raw, err := kgo.NewClient(
					kgo.SeedBrokers(cl.ListenAddrs()...),
					kgo.RecordPartitioner(kq.Partitioner()),
					kgo.ProducerLinger(300*time.Millisecond),
					kgo.WithHooks(partitionedHook(func(r *kgo.Record) {
						if placed && string(r.Value) == "A" {
							fire()
						}
					}), bufferedHook(func(r *kgo.Record) {
						if string(r.Value) == "A" {
							recA.Store(r)
						}
					})),
				)
				if err != nil {
					t.Fatalf("kgo.NewClient: %v", err)
				}
				b, err := kq.BackendWithClient(t.Context(), raw, driverkit.ClientBorrowed, config(cl))
				if err != nil {
					raw.Close()
					t.Fatalf("BackendWithClient: %v", err)
				}
				t.Cleanup(func() {
					_ = b.Close()
					raw.Close()
				})
				acfg := mq.SinkConfig{Topic: topic}
				if kind == "ConfirmNone Publish" {
					acfg.Confirmation = mq.ConfirmNone
				}
				sa, err := b.OpenSink(t.Context(), acfg)
				if err != nil {
					t.Fatalf("OpenSink A: %v", err)
				}
				sb, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic})
				if err != nil {
					t.Fatalf("OpenSink B: %v", err)
				}
				// The topic's partitions are known after this, so Produce
				// partitions the next records on its caller's goroutine.
				if err := sb.Publish(t.Context(), &mq.Message{Body: []byte("warm")}, nil); err != nil {
					t.Fatalf("warm: %v", err)
				}

				base, cancelA := context.WithCancel(context.Background())
				defer cancelA()
				end := func() { cancelA() }
				endA.Store(&end)
				var fired atomic.Bool
				actx := base
				if !placed {
					actx = &partitionReadCtx{Context: base, read: func() { fired.Store(true); fire() }}
				}
				amb := b.AmbiguousPublications()
				var released atomic.Int32
				async := make(chan error, 1)
				ma := &mq.Message{Body: []byte("A")}
				var ea error
				switch kind {
				case "PublishAsync":
					ea = sa.(mq.AsyncSink).PublishAsync(actx, ma, nil, func(err error) { async <- err })
				case "PublishOwned":
					ea = sa.(mq.OwnedSink).PublishOwned(actx, mq.OwnedMessage{Message: ma, Release: func(*mq.Message) { released.Add(1) }}, nil)
				default:
					ea = sa.Publish(actx, ma, nil)
				}
				if endA.Load() != nil || !placed && !fired.Load() {
					t.Fatal("A's call was never ended inside Produce, so the test proves nothing")
				}

				// B joins A's lingering batch, under a context nobody ends.
				if eb := sb.Publish(context.Background(), &mq.Message{Body: []byte("B")}, nil); eb != nil {
					t.Errorf("B, a synchronous Publish whose caller did nothing, = %v (code %v, ambiguous %v): A's end failed it", eb, mq.CodeOf(eb), mq.IsAmbiguous(eb))
				}
				if kind == "PublishAsync" {
					if ea != nil {
						t.Fatalf("PublishAsync A = %v, want nil and the outcome in its callback", ea)
					}
					select {
					case ea = <-async:
					case <-time.After(5 * time.Second):
						t.Fatal("A's callback had not run 5s after its call")
					}
				}
				if placed {
					if ea != nil {
						t.Errorf("A, whose call ended after franz-go placed its record, = %v (code %v), want nil: the record is the producer's", ea, mq.CodeOf(ea))
					}
				} else {
					if ea == nil || mq.IsAmbiguous(ea) || !errors.Is(ea, context.Canceled) {
						t.Errorf("A, whose call ended before its record was placed, = %v (code %v), want a definite failure carrying the cancellation: the record was never sent", ea, mq.CodeOf(ea))
					}
				}
				want := int64(2) // warm and B
				if placed {
					want = 3
				}
				waitFor(t, 5*time.Second, "the log", func() bool { return cl.PartitionInfo(topic, 0).HighWatermark >= want })
				time.Sleep(200 * time.Millisecond)
				if got := cl.PartitionInfo(topic, 0).HighWatermark; got != want {
					t.Errorf("the log holds %d records, want %d", got, want)
				}
				if n := b.AmbiguousPublications() - amb; n != 0 {
					t.Errorf("%d ambiguous publications counted, want 0: every outcome here is known", n)
				}
				if kind == "PublishOwned" {
					waitFor(t, 5*time.Second, "the owned message to be released", func() bool { return released.Load() > 0 })
					time.Sleep(50 * time.Millisecond)
					if n := released.Load(); n != 1 {
						t.Errorf("the owned message was released %d times, want once", n)
					}
				}
			})
		}
	}
}

// TestANackMoveEndedInsideProduceStopsWaiting is
// [TestAPublishEndedInsideProduceStopsWaiting] for a nack's move to a
// dead-letter topic, whose wait is bounded by Config.RequestTimeout and was
// held for all of it.
func TestANackMoveEndedInsideProduceStopsWaiting(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		placed bool
	}{
		{name: "cancelled before it was placed"},
		{name: "cancelled once it was placed", placed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topic, dlq := newTopic("inside-produce-move"), newTopic("inside-produce-move-dead")
			cl := cluster(t, 1, []string{topic, dlq})
			var endMove atomic.Pointer[func()]
			var recMove atomic.Pointer[kgo.Record]
			fire := func() {
				if f := endMove.Swap(nil); f != nil {
					(*f)()
					endReached(tc.placed, recMove.Load())
				}
			}
			raw, err := kgo.NewClient(
				kgo.SeedBrokers(cl.ListenAddrs()...),
				kgo.RecordPartitioner(kq.Partitioner()),
				kgo.ProducerLinger(200*time.Millisecond),
				kgo.WithHooks(partitionedHook(func(r *kgo.Record) {
					if tc.placed && r.Topic == dlq && string(r.Value) == "poison" {
						fire()
					}
				}), bufferedHook(func(r *kgo.Record) {
					if r.Topic == dlq && string(r.Value) == "poison" {
						recMove.Store(r)
					}
				})),
			)
			if err != nil {
				t.Fatalf("kgo.NewClient: %v", err)
			}
			b, err := kq.BackendWithClient(t.Context(), raw, driverkit.ClientBorrowed, config(cl, func(cfg *kq.Config) {
				cfg.NackConfig.DeadLetterTopic = dlq
			}))
			if err != nil {
				raw.Close()
				t.Fatalf("BackendWithClient: %v", err)
			}
			t.Cleanup(func() {
				_ = b.Close()
				raw.Close()
			})
			s, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic})
			if err != nil {
				t.Fatalf("OpenSink: %v", err)
			}
			sd, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: dlq})
			if err != nil {
				t.Fatalf("OpenSink on the dead-letter topic: %v", err)
			}
			if err := s.Publish(t.Context(), &mq.Message{Body: []byte("poison")}, nil); err != nil {
				t.Fatalf("publishing the poison: %v", err)
			}
			if err := sd.Publish(t.Context(), &mq.Message{Body: []byte("warm")}, nil); err != nil {
				t.Fatalf("warm: %v", err)
			}
			src, err := b.OpenSource(t.Context(), mq.SourceConfig{
				Topic: topic, Subscription: "g-inside-produce-move", Prefetch: 16, Start: mq.StartEarliest(),
			})
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			t.Cleanup(func() { _ = src.Close() })
			d := fetchN(t, t.Context(), src, 1)[0]

			_, release := holdFirstProduce(t, cl)
			berr := make(chan error, 1)
			if err := sd.(mq.AsyncSink).PublishAsync(context.Background(), &mq.Message{Body: []byte("B")}, nil, func(err error) { berr <- err }); err != nil {
				t.Fatalf("PublishAsync B: %v", err)
			}
			waitFor(t, 5*time.Second, "B buffered", func() bool { return raw.BufferedProduceRecords() >= 1 })

			base, cancel := context.WithCancel(context.Background())
			defer cancel()
			end := func() { cancel() }
			endMove.Store(&end)
			var fired atomic.Bool
			nctx := base
			if !tc.placed {
				nctx = &partitionReadCtx{Context: base, read: func() { fired.Store(true); fire() }}
			}
			nerr := make(chan error, 1)
			go func() { nerr <- src.Settler().Nack(nctx, &d, mq.NackOptions{Action: mq.NackActionDeadLetter}) }()

			var err2 error
			select {
			case err2 = <-nerr:
			case <-time.After(3 * time.Second):
				release()
				err2 = <-nerr
				t.Fatalf("the nack had not returned 3s after its context ended; it returned %v once the broker answered", err2)
			}
			if endMove.Load() != nil || !tc.placed && !fired.Load() {
				t.Fatal("the nack's context never ended inside Produce, so the test proves nothing")
			}
			if tc.placed {
				if !mq.IsAmbiguous(err2) {
					t.Errorf("a nack ended after its copy joined a batch = %v (code %v), want an unknown outcome", err2, mq.CodeOf(err2))
				}
			} else {
				if err2 == nil || mq.IsAmbiguous(err2) || !errors.Is(err2, context.Canceled) {
					t.Errorf("a nack ended before its copy was placed = %v (code %v), want a definite failure carrying the cancellation: the copy was never sent", err2, mq.CodeOf(err2))
				}
			}
			release()
			if err := <-berr; err != nil {
				t.Errorf("B, whose call did nothing, = %v", err)
			}
			want := int64(2) // warm and B
			if tc.placed {
				want = 3
			}
			waitFor(t, 5*time.Second, "the dead-letter log", func() bool { return cl.PartitionInfo(dlq, 0).HighWatermark >= want })
			time.Sleep(200 * time.Millisecond)
			if got := cl.PartitionInfo(dlq, 0).HighWatermark; got != want {
				t.Errorf("the dead-letter log holds %d records, want %d", got, want)
			}
		})
	}
}

// partitionedHook is a franz-go hook that runs fn for each record franz-go
// places in a batch, inside Produce for a topic whose partitions it knows.
type partitionedHook func(*kgo.Record)

func (h partitionedHook) OnProduceRecordPartitioned(r *kgo.Record, _ int32) { h(r) }

// bufferedHook is a franz-go hook that runs fn for each record at the top of
// Produce, before franz-go waits for room or places it.
type bufferedHook func(*kgo.Record)

func (h bufferedHook) OnProduceRecordBuffered(r *kgo.Record) { h(r) }

// endReached holds Produce, where a test has just ended rec's call, until the
// end has reached the record. The call's end reaches it on another goroutine
// (context.AfterFunc). Before franz-go places the record, rec's context, the
// record's placement, ends only once the cut has won over the partitioner's
// take, so the wait is for that. Once franz-go has placed it nothing the end
// does can reach the record, so there is nothing to wait for, and the short
// sleep only gives a driver that still let the end reach a placed record the
// moment to show it.
func endReached(placed bool, rec *kgo.Record) {
	if placed {
		time.Sleep(50 * time.Millisecond)
		return
	}
	select {
	case <-rec.Context.Done():
	case <-time.After(10 * time.Second):
	}
}

// partitionReadCtx runs read the first time a record's partition request
// ([kq.RouteToPartition]) is looked up in it. franz-go's partitioning does
// that after the record has taken its room in the buffer and before the
// driver's partitioner places it.
type partitionReadCtx struct {
	context.Context
	once sync.Once
	read func()
}

func (c *partitionReadCtx) Value(key any) any {
	if fmt.Sprintf("%T", key) == "kafka.partitionKey" {
		c.once.Do(c.read)
	}
	return c.Context.Value(key)
}

// TestABatchCancelledWhileWaitingForRoomFailsNoOtherPublication: a batch's
// records are handed to the producer one after the other, and the last ones
// can wait for room in a full buffer. A batch that let its caller's context
// reach its records until the whole loop had run left the records already
// buffered under that context, so a caller who gave up while a later record
// waited for room failed every publication queued on the partition, as a
// single Publish once did. Each record is admitted on its own: the ones
// buffered are out of the caller's reach, and only the one still waiting is
// refused, which is definite because it was never placed.
func TestABatchCancelledWhileWaitingForRoomFailsNoOtherPublication(t *testing.T) {
	topic := newTopic("isolation-batch")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.MaxBufferedRecords = 4 })
	pf, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	pa, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
	if err != nil {
		t.Fatalf("Publisher A: %v", err)
	}
	pb, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
	if err != nil {
		t.Fatalf("Publisher B: %v", err)
	}
	publish(t, c, topic, &mq.Message{Body: []byte("warm")})
	held, release := holdFirstProduce(t, cl)
	filler := make(chan error, 1)
	go func() { filler <- pf.Publish(context.Background(), &mq.Message{Body: []byte("filler")}) }()
	<-held
	berr := make(chan error, 1)
	go func() { berr <- pb.Publish(context.Background(), &mq.Message{Body: []byte("B")}) }()
	waitFor(t, 5*time.Second, "B buffered", func() bool { return b.Client().BufferedProduceRecords() >= 2 })

	// A0 and A1 fill the buffer, A2 waits for room, and A3 is not handed
	// over yet.
	actx, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	aerr := make(chan error, 1)
	go func() {
		aerr <- pa.PublishBatch(actx, []*mq.Message{{Body: []byte("A0")}, {Body: []byte("A1")}, {Body: []byte("A2")}, {Body: []byte("A3")}})
	}()
	waitFor(t, 5*time.Second, "A2 waiting for room", func() bool { return b.Client().BufferedProduceRecords() >= 5 })
	amb := b.AmbiguousPublications()
	cancelA()
	var ea error
	select {
	case ea = <-aerr:
	case <-time.After(5 * time.Second):
		t.Errorf("A's batch had not returned 5s after its context ended: a record after the cancellation was handed over")
		release()
		ea = <-aerr
	}
	var be *mq.BatchError
	if !errors.As(ea, &be) || len(be.Errs) != 4 {
		t.Fatalf("A's batch = %v, want a *BatchError of 4", ea)
	}
	for i, e := range be.Errs[:2] {
		if !mq.IsAmbiguous(e) {
			t.Errorf("A%d, buffered when its wait ended, = %v, want an unknown outcome", i, e)
		}
	}
	if e := be.Errs[2]; e == nil || mq.IsAmbiguous(e) || !errors.Is(e, context.Canceled) {
		t.Errorf("A2, refused while it waited for room, = %v, want a definite cancellation", e)
	}
	if e := be.Errs[3]; e == nil || mq.IsAmbiguous(e) || !errors.Is(e, context.Canceled) {
		t.Errorf("A3, not handed over when the context ended, = %v, want a definite cancellation", e)
	}
	time.Sleep(100 * time.Millisecond)
	release()
	if err := <-filler; err != nil {
		t.Errorf("filler, whose caller did nothing, = %v (code %v): A's cancellation failed it", err, mq.CodeOf(err))
	}
	if err := <-berr; err != nil {
		t.Errorf("B, whose caller did nothing, = %v (code %v): A's cancellation failed it", err, mq.CodeOf(err))
	}
	// warm, filler, B, A0 and A1.
	waitFor(t, 5*time.Second, "filler, B, A0 and A1 in the log", func() bool { return cl.PartitionInfo(topic, 0).HighWatermark >= 5 })
	if n := b.AmbiguousPublications() - amb; n != 2 {
		t.Errorf("%d ambiguous publications counted, want 2 (A0's and A1's)", n)
	}
}

// TestClosingAPublisherEndsAPublishWaitingForRoom: the core ends a
// publication it is waiting for by closing the sink, and a synchronous
// publication whose record waits for room in a full buffer, under a context
// that never ends, was produced under a context only that caller could end.
// The publisher's Close then waited until the buffer had room: up to
// Config.DeliveryTimeout, or for ever under UnboundedDelivery. Close ends the
// wait for room, the record is refused, never placed, so the answer is
// definite, and a batch's records not handed over yet are refused too.
func TestClosingAPublisherEndsAPublishWaitingForRoom(t *testing.T) {
	for _, unbounded := range []bool{false, true} {
		for _, batch := range []bool{false, true} {
			t.Run("unbounded="+strconv.FormatBool(unbounded)+"/batch="+strconv.FormatBool(batch), func(t *testing.T) {
				topic := newTopic("isolation-close")
				cl := cluster(t, 1, []string{topic})
				c, b := openPair(t, cl, func(cfg *kq.Config) {
					cfg.MaxBufferedRecords = 1
					cfg.UnboundedDelivery = unbounded
					cfg.DeliveryTimeout = 60 * time.Second
				})
				pf, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
				if err != nil {
					t.Fatalf("Publisher: %v", err)
				}
				pa, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
				if err != nil {
					t.Fatalf("Publisher A: %v", err)
				}
				publish(t, c, topic, &mq.Message{Body: []byte("warm")})
				held, release := holdFirstProduce(t, cl)
				filler := make(chan error, 1)
				go func() { filler <- pf.Publish(context.Background(), &mq.Message{Body: []byte("filler")}) }()
				<-held
				aerr := make(chan error, 1)
				go func() {
					if batch {
						aerr <- pa.PublishBatch(context.Background(), []*mq.Message{{Body: []byte("A0")}, {Body: []byte("A1")}})
						return
					}
					aerr <- pa.Publish(context.Background(), &mq.Message{Body: []byte("A")})
				}()
				waitFor(t, 5*time.Second, "A waiting for room", func() bool { return b.Client().BufferedProduceRecords() >= 2 })
				amb := b.AmbiguousPublications()
				closed := make(chan error, 1)
				go func() { closed <- pa.Close() }()
				select {
				case err := <-closed:
					if err != nil {
						t.Errorf("closing publisher A: %v", err)
					}
				case <-time.After(3 * time.Second):
					t.Errorf("publisher A's Close had not returned after 3s while A waited for buffer room")
				}
				var ea error
				select {
				case ea = <-aerr:
				case <-time.After(time.Second):
					t.Errorf("A's publication had not returned 1s after its publisher's Close")
					release()
					ea = <-aerr
				}
				errs := []error{ea}
				var be *mq.BatchError
				if errors.As(ea, &be) {
					errs = be.Errs
				}
				for i, e := range errs {
					if e == nil || mq.IsAmbiguous(e) {
						t.Errorf("A's record %d, refused when its publisher closed, = %v, want a definite refusal", i, e)
					}
				}
				release()
				if err := <-filler; err != nil {
					t.Errorf("filler: %v", err)
				}
				if hw := cl.PartitionInfo(topic, 0).HighWatermark; hw != 2 {
					t.Errorf("the log holds %d records, want warm and filler alone", hw)
				}
				if n := b.AmbiguousPublications() - amb; n != 0 {
					t.Errorf("%d ambiguous publications counted for records never placed", n)
				}
			})
		}
	}
}

// TestClosingAPublisherEndsAnUnconfirmedPublishWaitingForRoom is the test
// above for the calls that do not wait for their record's promise: a
// ConfirmNone Publish, a PublishAsync and a PublishOwned. Their record waited
// for room in a full buffer under a context only their caller could end, so
// the publisher's Close waited until the buffer had room, as it did on every
// release before. Close ends the wait. The record was never placed, so the
// ConfirmNone Publish and the PublishOwned answer a definite cancellation:
// they answered ErrSettlementUnknown, because they cannot wait for franz-go's
// refusal, until the driver's partitioner decided which came first.
// PublishAsync returns nil, and its callback gets the cancellation, or the
// core's own unknown outcome for a callback its Close found outstanding.
func TestClosingAPublisherEndsAnUnconfirmedPublishWaitingForRoom(t *testing.T) {
	for _, unbounded := range []bool{false, true} {
		for _, path := range []string{"ConfirmNone", "PublishAsync", "PublishOwned"} {
			t.Run("unbounded="+strconv.FormatBool(unbounded)+"/"+path, func(t *testing.T) {
				topic := newTopic("isolation-close-unconfirmed")
				cl := cluster(t, 1, []string{topic})
				c, b := openPair(t, cl, func(cfg *kq.Config) {
					cfg.MaxBufferedRecords = 1
					cfg.UnboundedDelivery = unbounded
					cfg.DeliveryTimeout = 60 * time.Second
				})
				pf, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
				if err != nil {
					t.Fatalf("Publisher: %v", err)
				}
				pcfg := mq.PublisherConfig{Topic: topic}
				if path == "ConfirmNone" {
					pcfg.Confirmation = mq.ConfirmNone
				}
				pa, err := c.Publisher(t.Context(), pcfg)
				if err != nil {
					t.Fatalf("Publisher A: %v", err)
				}
				publish(t, c, topic, &mq.Message{Body: []byte("warm")})
				held, release := holdFirstProduce(t, cl)
				filler := make(chan error, 1)
				go func() { filler <- pf.Publish(context.Background(), &mq.Message{Body: []byte("filler")}) }()
				<-held
				var released atomic.Int32
				aerr, async := make(chan error, 1), make(chan error, 1)
				go func() {
					switch path {
					case "PublishAsync":
						aerr <- pa.PublishAsync(context.Background(), &mq.Message{Body: []byte("A")}, func(r mq.PublishResult) { async <- r.Err })
					case "PublishOwned":
						aerr <- pa.PublishOwned(context.Background(), mq.OwnedMessage{
							Message: &mq.Message{Body: []byte("A")},
							Release: func(*mq.Message) { released.Add(1) },
						})
					default:
						aerr <- pa.Publish(context.Background(), &mq.Message{Body: []byte("A")})
					}
				}()
				waitFor(t, 5*time.Second, "A waiting for room", func() bool { return b.Client().BufferedProduceRecords() >= 2 })
				closed := make(chan error, 1)
				go func() { closed <- pa.Close() }()
				select {
				case err := <-closed:
					if err != nil {
						t.Errorf("closing publisher A: %v", err)
					}
				case <-time.After(3 * time.Second):
					t.Errorf("publisher A's Close had not returned after 3s while A waited for buffer room")
				}
				var ea error
				select {
				case ea = <-aerr:
				case <-time.After(time.Second):
					t.Errorf("A's call had not returned 1s after its publisher's Close")
					release()
					ea = <-aerr
				}
				switch path {
				case "PublishAsync":
					if ea != nil {
						t.Errorf("PublishAsync = %v, want nil and the outcome in its callback", ea)
					}
					// The core's Close answers a callback still outstanding
					// with its own unknown outcome, and that can come before
					// franz-go's refusal.
					select {
					case ea = <-async:
					case <-time.After(5 * time.Second):
						t.Fatal("A's callback had not run 5s after its publisher's Close")
					}
					if ea == nil {
						t.Error("A's callback = nil for a record its publisher's Close refused")
					}
				default:
					if ea == nil || mq.IsAmbiguous(ea) || !errors.Is(ea, context.Canceled) {
						t.Errorf("A = %v (code %v), want a definite cancellation: the record was never placed", ea, mq.CodeOf(ea))
					}
				}
				if mq.IsAmbiguous(ea) != errors.Is(ea, mq.ErrSettlementUnknown) {
					t.Errorf("A = %v (code %v) is ambiguous %v and does not match ErrSettlementUnknown alike", ea, mq.CodeOf(ea), mq.IsAmbiguous(ea))
				}
				release()
				if err := <-filler; err != nil {
					t.Errorf("filler: %v", err)
				}
				if path == "PublishOwned" {
					waitFor(t, 5*time.Second, "the owned message to be released", func() bool { return released.Load() > 0 })
					if n := released.Load(); n != 1 {
						t.Errorf("the owned message was released %d times, want once", n)
					}
				}
				if hw := cl.PartitionInfo(topic, 0).HighWatermark; hw != 2 {
					t.Errorf("the log holds %d records, want warm and filler alone", hw)
				}
			})
		}
	}
}

// TestOneMovesCancellationFailsNoOtherPublication: a nack's move to a
// dead-letter topic is a produce as well, and its copy was produced under the
// nack's context, bounded by Config.RequestTimeout. A nack whose context
// ended, or whose bound ran out, failed every publication queued on the
// dead-letter partition with it. The move's wait ends instead, and the copy
// stays with franz-go.
func TestOneMovesCancellationFailsNoOtherPublication(t *testing.T) {
	topic, dlq := newTopic("isolation-move"), newTopic("isolation-move-dead")
	cl := cluster(t, 1, []string{topic, dlq})
	c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.NackConfig.DeadLetterTopic = dlq })
	publish(t, c, topic, &mq.Message{Body: []byte("poison")})
	publish(t, c, dlq, &mq.Message{Body: []byte("warm")})
	src, err := b.OpenSource(t.Context(), mq.SourceConfig{
		Topic: topic, Subscription: "g-isolation-move", Prefetch: 16, Start: mq.StartEarliest(),
	})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })
	d := fetchN(t, t.Context(), src, 1)[0]

	held, release := holdFirstProduce(t, cl)
	filler := make(chan error, 1)
	go func() { filler <- c.Publish(context.Background(), dlq, &mq.Message{Body: []byte("filler")}) }()
	<-held
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	nerr := make(chan error, 1)
	go func() { nerr <- src.Settler().Nack(ctx, &d, mq.NackOptions{Action: mq.NackActionDeadLetter}) }()
	waitFor(t, 5*time.Second, "the move's copy buffered", func() bool { return b.Client().BufferedProduceRecords() >= 2 })
	berr := make(chan error, 1)
	go func() { berr <- c.Publish(context.Background(), dlq, &mq.Message{Body: []byte("B")}) }()
	waitFor(t, 5*time.Second, "B buffered", func() bool { return b.Client().BufferedProduceRecords() >= 3 })
	amb := b.AmbiguousPublications()
	cancel()
	if err := <-nerr; err == nil || !mq.IsAmbiguous(err) {
		t.Errorf("the nack whose wait ended = %v, want an unknown outcome", err)
	}
	time.Sleep(100 * time.Millisecond)
	release()
	if err := <-filler; err != nil {
		t.Errorf("filler, whose caller did nothing, = %v (code %v): the move's cancellation failed it", err, mq.CodeOf(err))
	}
	if err := <-berr; err != nil {
		t.Errorf("B, whose caller did nothing, = %v (code %v): the move's cancellation failed it", err, mq.CodeOf(err))
	}
	// warm, filler, the copy and B.
	waitFor(t, 5*time.Second, "filler, the copy and B in the log", func() bool { return cl.PartitionInfo(dlq, 0).HighWatermark >= 4 })
	if n := b.AmbiguousPublications() - amb; n != 1 {
		t.Errorf("%d ambiguous publications counted, want 1 (the move's)", n)
	}
}

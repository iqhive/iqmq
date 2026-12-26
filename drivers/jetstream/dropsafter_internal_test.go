package jetstream

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	js "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/testkit"
)

// newLimitedSource is newRingSource for a durable with that MaxDeliver.
func newLimitedSource(tb testing.TB, ring, maxDeliver int) (*source, *testkit.Clock) {
	tb.Helper()
	src, clk := newRingSource(tb, ring)
	src.dropsAt = maxDeliver
	return src, clk
}

// block hands the callback the records 1, 2 and so on, each at the delivery given for
// it, of which the ring has room for all but the last. The callback waits for room with
// that one, in a goroutine that closes the channel.
func block(tb testing.TB, src *source, delivered ...uint64) ([]*recordMsg, <-chan struct{}) {
	tb.Helper()
	msgs := make([]*recordMsg, len(delivered))
	for i, n := range delivered {
		msgs[i] = &recordMsg{seq: uint64(i) + 1, delivered: n}
	}
	last := len(msgs) - 1
	for _, m := range msgs[:last] {
		src.onMessage(m)
	}
	blocked := make(chan struct{})
	go func() {
		defer close(blocked)
		src.onMessage(msgs[last])
	}()
	eventually(tb, "the callback blocks on the full ring", func() bool { return src.push.Blocked() == 1 })
	// A missed heartbeat, whose re-pull lets the library queue more behind the block.
	src.b.consumeErrHandler(src)(nil, js.ErrNoHeartbeat)
	return msgs, blocked
}

// fetchAll is what a source hands out until its ring is empty.
func fetchAll(tb testing.TB, src *source) []mq.DriverDelivery {
	tb.Helper()
	var got []mq.DriverDelivery
	for src.push.Len() > 0 {
		dst := make([]mq.DriverDelivery, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		n, err := src.Fetch(ctx, dst)
		cancel()
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			tb.Fatalf("Fetch: %v", err)
		}
		got = append(got, dst[:n]...)
	}
	return got
}

// records is which records the deliveries are of.
func records(ds []mq.DriverDelivery) []uint64 {
	seqs := make([]uint64, len(ds))
	for i := range ds {
		seqs[i] = ds[i].Info.Sequence
	}
	return seqs
}

// TestALastDeliveryIsHandedOutThoughItsLeaseIsOver: a delivery whose lease ran out in the
// ring or in the client library is dropped, because the server sends the record again. It
// sends nothing after the last delivery, and no handler ever saw that message. So that one
// is handed out late, and its settlement is refused.
func TestALastDeliveryIsHandedOutThoughItsLeaseIsOver(t *testing.T) {
	src, clk := newLimitedSource(t, 3, 2)
	msgs, blocked := block(t, src, 2, 1, 2, 2)
	clk.Advance(src.ackWait)
	first := fetchScripted(t, src)
	<-blocked
	// Both queued behind the block. Somebody has raised MaxDeliver since the source read it,
	// so the second one's delivery is past the limit.
	for _, m := range []*recordMsg{{seq: 5, delivered: 1}, {seq: 6, delivered: 3}} {
		msgs = append(msgs, m)
		src.onMessage(m)
	}
	got := append([]mq.DriverDelivery{first}, fetchAll(t, src)...)

	if want := []uint64{1, 3, 4, 6}; !slices.Equal(records(got), want) {
		t.Fatalf("handed out the records %d, want %d, which are at their last delivery", records(got), want)
	}
	if n := src.b.SupersededDeliveries(); n != 2 {
		t.Errorf("SupersededDeliveries = %d, want 2 for the records that come again", n)
	}
	for i := range got {
		if got[i].Info.LeaseExpires.After(clk.Now()) {
			t.Errorf("record %d reports a lease to %v, and it is %v now", got[i].Info.Sequence, got[i].Info.LeaseExpires, clk.Now())
		}
		if err := src.set.Ack(context.Background(), &got[i]); !errors.Is(err, mq.ErrLeaseLost) {
			t.Errorf("Ack of record %d = %v, want ErrLeaseLost", got[i].Info.Sequence, err)
		}
	}
	wantSettlements(t, msgs, 0)
}

// wantSettlements checks that each of the messages was naked that often, and settled in no
// other way.
func wantSettlements(tb testing.TB, msgs []*recordMsg, naks int) {
	tb.Helper()
	for _, m := range msgs {
		if m.naks != naks || m.acks+m.terms != 0 {
			tb.Errorf("record %d was naked %d times, acked %d times and terminated %d times, want %d naks", m.seq, m.naks, m.acks, m.terms, naks)
		}
	}
}

// TestARecordThatComesAgainReplacesItsLateDelivery: somebody raised MaxDeliver, so a record
// comes again whose last delivery waits in the ring with its lease over. The newer delivery
// counts, as for any other record.
func TestARecordThatComesAgainReplacesItsLateDelivery(t *testing.T) {
	src, clk := newLimitedSource(t, 1, 1)
	src.onMessage(&recordMsg{seq: 1, delivered: 1})
	clk.Advance(src.ackWait)
	newer := &recordMsg{seq: 1, delivered: 2}
	if !callbackReturns(t, src, newer) {
		t.Fatal("the newer delivery blocked behind the one it replaces")
	}
	d := fetchScripted(t, src)
	if d.Info.Attempt != 2 || src.push.Len() != 0 {
		t.Fatalf("handed out attempt %d with %d more in the ring, want the newer delivery alone", d.Info.Attempt, src.push.Len())
	}
	if err := src.set.Ack(context.Background(), &d); err != nil || newer.acks != 1 {
		t.Errorf("Ack = %v with %d acks written, want one", err, newer.acks)
	}
}

// TestAnUndecodableLastDeliveryThatRanOutIsCopied: no handler can be given a message that
// this source cannot decode, and nobody gets it again after its last delivery. So it goes to
// the dead-letter subject once, however late it is. It is neither naked nor terminated,
// because the server has dropped it. Without a dead-letter subject it is counted once.
func TestAnUndecodableLastDeliveryThatRanOutIsCopied(t *testing.T) {
	for _, tc := range []struct {
		deadLetter    string
		backoff       []time.Duration
		copied, stale int
	}{{"", nil, 0, 1}, {"scripted.dlq", nil, 1, 0}, {"scripted.dlq", []time.Duration{0}, 1, 0}} {
		t.Run(fmt.Sprintf("DeadLetterTopic %s BackOff %v", tc.deadLetter, tc.backoff), func(t *testing.T) {
			src, clk := newLimitedSource(t, 1, 1)
			src.meta, src.b.env = metaAdaptive, scriptedEnvelope(t)
			copies := copyTo(src, clk, 0)
			src.b.facts.deadLetter = tc.deadLetter
			_, blocked := block(t, src, 1, 1)
			clk.Advance(src.ackWait)
			fetchScripted(t, src)
			<-blocked
			late := undecodableMsg(3)
			src.backoff = tc.backoff
			src.onMessage(late)
			wantSettlements(t, []*recordMsg{late}, 0)
			if copies.published != tc.copied || src.b.DeadLettered() != uint64(tc.copied) {
				t.Errorf("copied %d times to the dead-letter subject and counted %d, want %d", copies.published, src.b.DeadLettered(), tc.copied)
			}
			if n := src.b.StaleSettlements(); n != uint64(tc.stale) {
				t.Errorf("StaleSettlements = %d, want %d", n, tc.stale)
			}
			if got := records(fetchAll(t, src)); !slices.Equal(got, []uint64{2}) {
				t.Errorf("handed out the records %d, want 2 alone", got)
			}
		})
	}
}

// copyTo gives src a dead-letter subject whose stream takes each copy after that long.
func copyTo(src *source, clk *testkit.Clock, by time.Duration) *slowPublisher {
	src.b.facts.deadLetter = "scripted.dlq"
	src.b.deadLetters.Store(&deadLetterStream{name: "scripted"})
	copies := &slowPublisher{clk: clk, by: by}
	src.b.js = copies
	return copies
}

// TestACopyOutlivesTheLastLease: the lease of a message's last delivery ends while its copy
// is on the way to the dead-letter subject. The original does not come back, so there is
// nothing to terminate, and the copy counts.
func TestACopyOutlivesTheLastLease(t *testing.T) {
	for _, tc := range []struct {
		name string
		msg  *recordMsg
		sent func(t *testing.T, src *source)
	}{
		{"rejected", &recordMsg{seq: 1, delivered: 1}, func(t *testing.T, src *source) {
			d := fetchScripted(t, src)
			if err := src.set.Nack(t.Context(), &d, mq.NackOptions{Action: mq.NackActionDeadLetter}); err != nil {
				t.Errorf("Reject = %v", err)
			}
		}},
		{"undecodable", undecodableMsg(1), func(*testing.T, *source) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, clk := newLimitedSource(t, 1, 1)
			src.meta, src.b.env = metaAdaptive, scriptedEnvelope(t)
			copies := copyTo(src, clk, src.ackWait)
			src.onMessage(tc.msg)
			tc.sent(t, src)
			wantSettlements(t, []*recordMsg{tc.msg}, 0)
			if copies.published != 1 || src.b.DeadLettered() != 1 || src.b.StaleSettlements() != 0 {
				t.Errorf("%d copies, DeadLettered = %d and StaleSettlements = %d, want 1, 1 and 0",
					copies.published, src.b.DeadLettered(), src.b.StaleSettlements())
			}
		})
	}
}

// TestALateRejectIsCopiedWithoutASlot: a delivery whose lease is over has no slot any more
// once a message at its last delivery has waited for one. A Reject still copies it to the
// dead-letter subject if it was the last of its own message. The others come again.
func TestALateRejectIsCopiedWithoutASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := newLastBubble(t)
		copies := copyTo(src, testkit.NewClock(time.Now()), 0)
		late := make([]mq.DriverDelivery, 0, 1+tokenHeadroom)
		for seq := range uint64(1 + tokenHeadroom) {
			// Those with an odd number are at their last delivery.
			src.onMessage(&recordMsg{seq: seq, delivered: 1 + seq%2})
			late = append(late, fetchScripted(t, src))
		}
		done := handOver(src, &recordMsg{seq: uint64(len(late)), delivered: 2})
		time.Sleep(src.ackWait + leaseGuard(src.ackWait))
		if !returned(done) {
			t.Fatal("the callback still waits for a slot")
		}
		if err := src.set.Ack(t.Context(), &late[1]); !errors.Is(err, mq.ErrLeaseLost) {
			t.Errorf("Ack = %v, want ErrLeaseLost", err)
		}
		if err := src.set.Nack(t.Context(), &late[2], mq.NackOptions{Action: mq.NackActionDeadLetter}); !errors.Is(err, mq.ErrLeaseLost) || copies.published != 0 {
			t.Errorf("Reject of a message that comes again = %v with %d copies, want ErrLeaseLost and none", err, copies.published)
		}
		if err := src.set.Nack(t.Context(), &late[3], mq.NackOptions{Action: mq.NackActionDeadLetter}); err != nil || copies.published != 1 {
			t.Errorf("Reject = %v with %d copies, want one", err, copies.published)
		}
		for i := range late {
			wantSettlements(t, []*recordMsg{late[i].Ref.(*held).msg.(*recordMsg)}, 0)
		}
	})
}

// TestALateRejectOfADeliveryThatComesAgainIsRefused: the server sends the record again, so
// a late Reject makes no copy, though the delivery still has its slot. Whoever gets the next
// delivery decides.
func TestALateRejectOfADeliveryThatComesAgainIsRefused(t *testing.T) {
	src, clk := newLimitedSource(t, 1, 2)
	copies := copyTo(src, clk, 0)
	msg := &recordMsg{seq: 1, delivered: 1}
	src.onMessage(msg)
	d := fetchScripted(t, src)
	clk.Advance(src.ackWait)
	err := src.set.Nack(t.Context(), &d, mq.NackOptions{Action: mq.NackActionDeadLetter})
	if !errors.Is(err, mq.ErrLeaseLost) || copies.published != 0 {
		t.Errorf("Reject = %v with %d copies, want ErrLeaseLost and none", err, copies.published)
	}
	wantSettlements(t, []*recordMsg{msg}, 0)
}

// TestCloseGivesBackNoLastDeliveryThatRanOut: the server has dropped a message once the
// lease of its last delivery is over. If somebody has raised MaxDeliver meanwhile, another
// consumer may have it, and a nak would have it sent again under that one's handler. And a
// source that has closed hands out nothing more.
func TestCloseGivesBackNoLastDeliveryThatRanOut(t *testing.T) {
	t.Run("in the ring, blocked on it and drained", func(t *testing.T) {
		src, clk := newLimitedSource(t, 2, 1)
		msgs, blocked := block(t, src, 1, 1, 1)
		clk.Advance(src.ackWait)
		if err := src.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		<-blocked
		drained := &recordMsg{seq: 4, delivered: 1}
		src.onMessage(drained)
		wantSettlements(t, append(msgs, drained), 0)
		if n, err := src.Fetch(context.Background(), make([]mq.DriverDelivery, 2)); n != 0 || !errors.Is(err, mq.ErrClosed) {
			t.Errorf("Fetch after Close = %d, %v, want ErrClosed", n, err)
		}
	})
	t.Run("waiting for a slot", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			src, held, waiting, done := parkLast(t)
			keep(t, src, held, 3)
			if returned(done) {
				t.Fatal("the callback returned with every slot taken")
			}
			src.stop()
			if !returned(done) {
				t.Fatal("the callback still waits for a slot after Close began")
			}
			wantSettlements(t, []*recordMsg{waiting}, 0)
		})
	})
	t.Run("as the callback makes room", func(t *testing.T) {
		src, clk := newLimitedSource(t, 2, 1)
		late, live := &recordMsg{seq: 1, delivered: 1}, &recordMsg{seq: 2, delivered: 1}
		src.onMessage(late)
		clk.Advance(src.ackWait)
		src.onMessage(live)
		_ = src.push.Close()
		src.evict()
		wantSettlements(t, []*recordMsg{late}, 0)
		wantSettlements(t, []*recordMsg{live}, 1)
	})
}

// newLastBubble is newBubbleRingSource with a ring of one and a MaxDeliver of two. The
// callback stops waiting as the test ends.
func newLastBubble(t *testing.T) *source {
	t.Helper()
	src := newBubbleRingSource(t, 1)
	src.dropsAt = 2
	t.Cleanup(src.stop)
	return src
}

// parkLast fills the token table of a source in a bubble with deliveries that its caller
// holds, and has the callback wait for a slot with another record at its last delivery.
func parkLast(t *testing.T) (src *source, held []mq.DriverDelivery, waiting *recordMsg, done <-chan struct{}) {
	t.Helper()
	src = newLastBubble(t)
	held = fillTokenTable(t, src, 1+tokenHeadroom)
	waiting = &recordMsg{seq: uint64(len(held)) + 1, delivered: 2}
	return src, held, waiting, handOver(src, waiting)
}

// handOver hands m to the callback in a goroutine that closes the channel.
func handOver(src *source, m js.Msg) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		src.onMessage(m)
	}()
	return done
}

// keep extends the leases of held for so many leases.
func keep(t *testing.T, src *source, held []mq.DriverDelivery, leases int) {
	t.Helper()
	for range 2 * leases {
		time.Sleep(src.ackWait / 2)
		for i := range held {
			if err := src.set.Extend(t.Context(), &held[i], src.ackWait); err != nil {
				t.Fatalf("Extend: %v", err)
			}
		}
	}
}

// readLimit is a clock that calls over when it is read for the most-th time.
type readLimit struct {
	mq.Clock
	most, reads int
	over        func()
}

func (c *readLimit) Now() time.Time {
	if c.reads++; c.reads == c.most {
		c.over()
	}
	return time.Now()
}

// TestALastDeliveryWaitsForASlotBeyondItsLease: a message whose lease ends while the
// callback waits for a token slot is dropped, and at its last delivery that loses it. So
// that one waits on. What queues behind it includes the redeliveries that free the slots of
// deliveries that nobody settled, so it takes such a slot itself.
func TestALastDeliveryWaitsForASlotBeyondItsLease(t *testing.T) {
	t.Run("until a delivery is settled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			src, held, waiting, done := parkLast(t)
			keep(t, src, held, 3)
			if returned(done) {
				t.Fatal("the callback returned with every slot taken")
			}
			for i := range held {
				if err := src.set.Ack(t.Context(), &held[i]); err != nil {
					t.Errorf("Ack of record %d = %v, want its slot left alone", held[i].Info.Sequence, err)
				}
			}
			<-done
			if d := fetchScripted(t, src); d.Info.Sequence != waiting.seq {
				t.Errorf("handed out record %d, want %d", d.Info.Sequence, waiting.seq)
			}
		})
	})
	t.Run("until the lease of one that was handed out is over", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			src, _, waiting, done := parkLast(t)
			time.Sleep(src.ackWait + leaseGuard(src.ackWait))
			if !returned(done) {
				t.Fatal("the callback still waits for a slot, and nobody can settle any of the deliveries that have one")
			}
			if d := fetchScripted(t, src); d.Info.Sequence != waiting.seq {
				t.Errorf("handed out record %d, want %d", d.Info.Sequence, waiting.seq)
			}
			// Those at their last delivery never come again, so the index would grow for good.
			if slots := src.table.Live(); len(src.seqs) != slots {
				t.Errorf("the index has %d records, and %d have a slot", len(src.seqs), slots)
			}
			// The others come again behind it. All of their slots are free, so none waits
			// until there are more messages than slots again.
			for seq := uint64(1); seq <= 1+tokenHeadroom; seq++ {
				done := handOver(src, &recordMsg{seq: seq, delivered: 2})
				if seq > tokenHeadroom {
					time.Sleep(src.ackWait + leaseGuard(src.ackWait))
				}
				if !returned(done) {
					t.Fatalf("the callback waits with record %d, which comes again", seq)
				}
				if d := fetchScripted(t, src); d.Info.Sequence != seq {
					t.Errorf("handed out record %d, want %d", d.Info.Sequence, seq)
				}
			}
		})
	})
	t.Run("and looks for one twice a second, also with a BackOff step of zero", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			src := newLastBubble(t)
			fillTokenTable(t, src, 1+tokenHeadroom)
			src.backoff = []time.Duration{src.ackWait, 0}
			// The time of a bubble stands still for a callback that never rests.
			src.b.clock = &readLimit{most: 1000, over: src.stop}
			done := handOver(src, &recordMsg{seq: 6, delivered: 2})
			if time.Sleep(src.ackWait / 2); returned(done) {
				t.Fatal("the callback read the clock 1,000 times in 15 seconds")
			}
		})
	})
	t.Run("but takes none in the ring", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			src := newLastBubble(t)
			held := fillTokenTable(t, src, tokenHeadroom)
			src.onMessage(&recordMsg{seq: 5, delivered: 2})
			done := handOver(src, &recordMsg{seq: 6, delivered: 2})
			keep(t, src, held, 3)
			if returned(done) {
				t.Fatal("the callback returned with every slot taken")
			}
			for seq := uint64(5); seq <= 6; seq++ {
				if d := fetchScripted(t, src); d.Info.Sequence != seq {
					t.Errorf("handed out record %d, want %d", d.Info.Sequence, seq)
				}
			}
			<-done
		})
	})
}

// TestAHandlerThatHangsBoundsWhatTheSourceTakes: the lease of a message that waits behind
// a handler that hangs ends, and after its last delivery the server no longer counts it
// against the MaxAckPending. So the server goes on sending for as long as it is asked, on
// the driver's own durable too. With no MaxDeliver it sends the same messages again and
// again. nats.go asks for a prefetch at every reconnection, and every 30 seconds once the
// connection has come back while the callback waits. In ten hours that was 1,200
// prefetches, all of them in the client library, up to its limit of 500,000 messages or
// 64 MiB.
//
// The source takes five prefetches at most: one each in the run and in the ring, and three
// in the library until the consume loop goes, with the answers to the first request that
// found the callback waiting. It goes on once the handler has returned, and no message is
// lost.
func TestAHandlerThatHangsBoundsWhatTheSourceTakes(t *testing.T) {
	const prefetch, messages, hangs = 8, 2000, 10 * time.Hour
	ownHandler := func(w *bubble, _ *testing.T) { w.backend.Conn().SetReconnectHandler(nil) }
	allowsMore := func(w *bubble, t *testing.T) {
		w.update(t, func(c *js.ConsumerConfig) { c.MaxAckPending = 10 * prefetch })
	}
	shortRequests := func(w *bubble, t *testing.T) {
		w.update(t, func(c *js.ConsumerConfig) { c.MaxAckPending, c.MaxRequestExpires = 10*prefetch, 2*time.Second })
	}
	listener := func(w *bubble, t *testing.T) {
		// The requests of the consumer that made the durable end first.
		time.Sleep(js.DefaultExpires + time.Second)
		w.listen(t)
	}
	for _, tc := range []struct {
		name                 string
		limit, reconnections int
		arrange              func(w *bubble, t *testing.T)
	}{
		{"one reconnection", 1, 1, nil},
		{"one reconnection and a MaxDeliver of 3", 3, 1, nil},
		{"60 reconnections", 1, 60, nil},
		{"60 reconnections and a MaxDeliver of 3", 3, 60, nil},
		{"a connection with a reconnect handler of the caller's", 1, 1, ownHandler},
		{"somebody listens to every inbox", 1, 1, listener},
		{"no MaxDeliver, and a MaxAckPending of ten prefetches", -1, 1, allowsMore},
		{"a MaxRequestExpires of two seconds, and a MaxAckPending of ten prefetches", 1, 1, shortRequests},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				cfg := mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: prefetch}
				durable := w.durable(t, cfg, prefetch)
				if tc.arrange != nil {
					tc.arrange(w, t)
				}
				w.update(t, func(c *js.ConsumerConfig) { c.MaxDeliver = tc.limit })
				cons, err := w.client.Consumer(t.Context(), cfg)
				if err != nil {
					t.Fatalf("Consumer: %v", err)
				}
				var seen [messages]atomic.Int32
				hang := time.Now().Add(hangs)
				ctx, cancel := context.WithCancel(t.Context())
				ran := make(chan error, 1)
				go func() {
					ran <- cons.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
						time.Sleep(time.Until(hang))
						n, _ := strconv.Atoi(string(d.Body))
						seen[n].Add(1)
						return nil
					}))
				}()
				w.publish(t, messages)
				src := w.only(t)
				// The run, the ring and the library are full. With a MaxDeliver, each message
				// in them is at its last delivery. The leases of those in the library run, so
				// the server answers the request that a reconnection brings only as they end.
				time.Sleep(time.Duration(4*max(tc.limit, 1))*src.ackWait - 25*time.Second)
				if src.push.Blocked() != 1 {
					t.Fatal("the callback does not wait for room")
				}
				for range tc.reconnections {
					w.reconnect(t)
					time.Sleep(10 * time.Second)
				}
				time.Sleep(time.Until(hang) - time.Minute)
				// The callback has not had these from the library yet.
				if waits := w.info(t, durable).Delivered.Consumer - (src.callbacks.Load()+1)/2; waits > 3*prefetch {
					t.Errorf("%d messages waited in the library while the handler hung, want three prefetches of %d at most", waits, prefetch)
				}
				time.Sleep(10 * time.Minute)
				cancel()
				if err := <-ran; !errors.Is(err, context.Canceled) {
					t.Errorf("Run = %v, want context.Canceled", err)
				}
				lost := 0
				for i := range seen {
					if seen[i].Load() == 0 {
						lost++
					}
				}
				if lost > 0 {
					t.Errorf("a handler never saw %d of the %d messages", lost, messages)
				}
			})
		})
	}
}

// TestALoopGoesOnlyWhenTheCallbackHangs: a reconnection makes nats.go ask for a prefetch
// again. The consume loop of the driver's own durable goes only when the durable has a
// MaxDeliver and the callback still waits with the same message as that request ends.
func TestALoopGoesOnlyWhenTheCallbackHangs(t *testing.T) {
	const prefetch = 4
	for _, tc := range []struct {
		name          string
		backlog       int
		before, later func(t *testing.T, src *source)
		goes          bool
	}{
		{name: "it waits with one message", backlog: 20, goes: true},
		{name: "it gets on with another", backlog: 20, later: func(t *testing.T, src *source) { fetchScripted(t, src) }},
		{name: "it has no message", backlog: prefetch},
		{name: "the durable has no MaxDeliver", backlog: 20, before: func(_ *testing.T, src *source) { src.dropsAt = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: prefetch}, prefetch)
				w.update(t, func(c *js.ConsumerConfig) { c.MaxDeliver = 1 })
				src := w.source(t, prefetch)
				first := loopOf(src)
				w.publish(t, tc.backlog)
				// The leases of those in the ring are over, and others have come.
				time.Sleep(src.ackWait + 5*time.Second)
				synctest.Wait()
				if waits := src.push.Blocked() == 1; waits != (tc.backlog > prefetch) {
					t.Fatalf("the callback waits for room: %v", waits)
				}
				if tc.before != nil {
					tc.before(t, src)
				}
				w.reconnect(t)
				time.Sleep(15 * time.Second)
				if tc.later != nil {
					tc.later(t, src)
				}
				time.Sleep(20 * time.Second)
				src.loopMu.Lock()
				defer src.loopMu.Unlock()
				if goes := src.renewing != nil || src.consume != first; goes != tc.goes {
					t.Errorf("the loop goes: %v, want %v", goes, tc.goes)
				}
			})
		})
	}
}

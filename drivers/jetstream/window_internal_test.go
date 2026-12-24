package jetstream

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// TestAWindowOfUndecodableMessagesEndsFetch fills a durable's window with
// messages the source cannot decode, and leaves a good one behind them.
//
// The server keeps a naked message pending, so each one holds a slot, and once
// they hold them all it sends nothing else. Fetch waited for ever, whatever
// the prefetch was. It answers now, when the last of them has come for the third
// time, a second over a lease apart, and the first one again after a round in
// which the source asked for nothing. The error names the remedies, and health
// carries the same one. Nothing is dropped, and the source goes on by itself
// once an operator has deleted one of them: while a handler holds the good
// message, and after it, a slot is not held by a message nobody can decode, so
// Fetch waits again and health says no more than that some messages cannot be
// decoded.
func TestAWindowOfUndecodableMessagesEndsFetch(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		prefetch, maxPending int
		// apart is how long after one of the messages the next is published,
		// so that the good one comes while the others are still away.
		apart time.Duration
	}{
		{"a prefetch of one", 1, 1, 0},
		{"a larger prefetch", 8, 8, 2 * time.Second},
		{"a durable that allows more than the prefetch", 2, 8, 2 * time.Second},
		// The first message has been away for most of its time when the second
		// one fails for the third time, and the round comes on top of it.
		{"messages almost a lease apart", 2, 2, 26 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				durable := w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: tc.prefetch}, tc.maxPending)
				src := envelopes(t, w.backend, "t", tc.prefetch)
				for i := range tc.maxPending {
					if i > 0 {
						time.Sleep(tc.apart)
					}
					w.publish(t, 1)
				}
				w.publishGood(t, "s.t")

				start := time.Now()
				wantStuck(t, fetchFor(t, src, 10*time.Minute), "DeadLetterTopic")
				if took := time.Since(start); took < tellsAfter || took > tellsAfter+time.Second {
					t.Errorf("Fetch answered after %v, want %v", took, tellsAfter)
				}
				again := time.Now()
				wantStuck(t, fetchFor(t, src, 10*time.Minute), "DeadLetterTopic")
				if took := time.Since(again); took != 0 {
					t.Errorf("the next Fetch answered after %v, want at once", took)
				}
				h := w.backend.Health()
				if h.State != mq.HealthDegraded {
					t.Errorf("health is %v, want Degraded", h.State)
				}
				wantStuck(t, h.Err, "DeadLetterTopic")
				if got, n := w.backend.ConsumeErrors(), uint64(tc.maxPending); got <= 3*n || got > 5*n {
					t.Errorf("ConsumeErrors is %d after %d messages came three times, some of them again before the requests had run out, and one or more after the round, want %d to %d", got, n, 3*n+1, 5*n)
				}
				stream, err := w.js.Stream(t.Context(), "S")
				if err != nil {
					t.Fatalf("Stream: %v", err)
				}
				if stored := stream.CachedInfo().State.Msgs; stored != uint64(tc.maxPending)+1 {
					t.Errorf("the stream holds %d messages, want all %d", stored, tc.maxPending+1)
				}
				if pending := w.info(t, durable).NumAckPending; pending != tc.maxPending {
					t.Errorf("%d messages are pending, want %d", pending, tc.maxPending)
				}

				if err := stream.DeleteMsg(t.Context(), 1); err != nil {
					t.Fatalf("DeleteMsg: %v", err)
				}
				d := awaitGood(t, src, 2*(src.ackWait+time.Second))
				if h := w.backend.Health(); mq.CodeOf(h.Err) == mq.CodeResourceExhausted {
					t.Errorf("a message came through and health still reports %v", h.Err)
				}
				for range 4 {
					wantWait(t, src, 20*time.Second)
					if err := src.set.Extend(t.Context(), &d, src.ackWait); err != nil {
						t.Fatalf("Extend: %v", err)
					}
				}
				if err := src.set.Ack(t.Context(), &d); err != nil {
					t.Fatalf("Ack: %v", err)
				}
				wantWait(t, src, 5*src.ackWait)
			})
		})
	}
}

// TestAWindowThatCanFreeItselfDoesNotEndFetch is every case that looks like a
// held window from the messages alone, and is not one. Each has four messages
// the source cannot decode or fewer, and a good one behind them.
func TestAWindowThatCanFreeItselfDoesNotEndFetch(t *testing.T) {
	maxDeliver := func(c *js.ConsumerConfig) { c.MaxDeliver = 3 }
	for _, tc := range []struct {
		name          string
		poison        int
		before, after func(*js.ConsumerConfig)
	}{
		{name: "a slot is left", poison: 3},
		{name: "the durable has a MaxDeliver", poison: 4, before: maxDeliver},
		{name: "the durable is given a MaxDeliver", poison: 4, after: maxDeliver},
		{name: "the durable's MaxAckPending is raised", poison: 4, after: func(c *js.ConsumerConfig) { c.MaxAckPending = 8 }},
		{name: "the durable has no MaxAckPending", poison: 4, before: func(c *js.ConsumerConfig) { c.MaxAckPending = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 4}, 4)
				if tc.before != nil {
					w.update(t, tc.before)
				}
				src := envelopes(t, w.backend, "t", 4)
				if tc.after != nil {
					w.update(t, tc.after)
				}
				w.publish(t, tc.poison)
				w.publishGood(t, "s.t")
				dst := make([]mq.DriverDelivery, 1)
				ctx, cancel := context.WithTimeout(t.Context(), 5*src.ackWait)
				defer cancel()
				if n, err := src.Fetch(ctx, dst); n != 1 {
					t.Fatalf("Fetch returned %d deliveries (%v), want the good message", n, err)
				}
				if err := src.set.Ack(t.Context(), &dst[0]); err != nil {
					t.Fatalf("Ack: %v", err)
				}
				wantWait(t, src, 5*src.ackWait)
			})
		})
	}
}

// TestAConsumerBesideOneThatCanDecodeDoesNotEnd has two consumers of one
// durable, only one of which can decode what is published, as in the middle of
// a deployment that changes the metadata mode. The server hands each message
// round until that one gets it, so the window is not held for good, and the
// Fetch of the other one waits.
//
// The one that can decode has a single request at the server that outlasts
// everything here, and the server takes the requests in turn. So the other
// never gets the whole window three times over without a delivery that went
// elsewhere, however long a message takes to handle.
func TestAConsumerBesideOneThatCanDecodeDoesNotEnd(t *testing.T) {
	for _, window := range []int{1, 2, 4} {
		for _, handling := range []time.Duration{10 * time.Millisecond, 10 * time.Second} {
			t.Run(fmt.Sprintf("a window of %d, %v a message", window, handling), func(t *testing.T) {
				inBubble(t, func(t *testing.T, w *bubble) {
					durable := w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: window}, window)
					src := envelopes(t, w.backend, "t", window)
					other, err := w.js.Consumer(t.Context(), "S", durable)
					if err != nil {
						t.Fatalf("Consumer: %v", err)
					}
					// Its requests last as long as this.
					ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
					var owner sync.WaitGroup
					defer owner.Wait()
					defer cancel()
					var handled atomic.Int64
					owner.Go(func() {
						for ctx.Err() == nil {
							m, err := other.Next(js.FetchContext(ctx))
							if err != nil {
								return
							}
							time.Sleep(handling)
							_ = m.Ack()
							handled.Add(1)
						}
					})
					w.publish(t, 600)
					wantWait(t, src, 10*time.Minute)
					if handled.Load() < 10 {
						t.Errorf("the consumer that can decode the messages got %d in ten minutes", handled.Load())
					}
				})
			})
		}
	}
}

// TestAMessageGivenBackGoesToAConsumerThatWaits has two consumers of one
// durable with a window of one, and only the other one can decode what is
// published. It asks for a message while the first one's is away.
//
// The first one has a prefetch of one, so it asks again as soon as it has given
// the message back, and its request is renewed every 30 seconds. The message
// used to come back after exactly a lease. In each case here that request was
// older than the other consumer's by then, so the first one got the message
// again, and nothing let the other one in.
func TestAMessageGivenBackGoesToAConsumerThatWaits(t *testing.T) {
	for _, tc := range []struct {
		lease time.Duration
		// asks is how long the message has been away when the other one asks,
		// and back is when it comes back.
		asks, back time.Duration
	}{
		{lease: 28 * time.Second, asks: 10 * time.Second, back: 31 * time.Second},
		{lease: 29500 * time.Millisecond, asks: 10 * time.Second, back: 30500 * time.Millisecond},
		{lease: 59 * time.Second, asks: 40 * time.Second, back: 61 * time.Second},
		{lease: time.Minute, asks: 40 * time.Second, back: 61 * time.Second},
	} {
		t.Run(fmt.Sprintf("a lease of %v", tc.lease), func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				durable := w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 1}, 1)
				w.update(t, func(c *js.ConsumerConfig) { c.AckWait = tc.lease })
				envelopes(t, w.backend, "t", 1)
				other, err := w.js.Consumer(t.Context(), "S", durable)
				if err != nil {
					t.Fatalf("Consumer: %v", err)
				}
				w.publish(t, 1)
				start := time.Now()
				time.Sleep(tc.asks)
				if failed := w.backend.ConsumeErrors(); failed != 1 {
					t.Fatalf("the message has failed %d times when the other consumer asks, want once", failed)
				}
				m, err := other.Next(js.FetchMaxWait(40 * time.Second))
				if err != nil {
					t.Fatalf("the consumer that waited got no message (%v), and the other one failed %d times", err, w.backend.ConsumeErrors())
				}
				if away := time.Since(start); away < tc.back || away > tc.back+100*time.Millisecond {
					t.Errorf("the message came back after %v, want %v", away, tc.back)
				}
				if err := m.DoubleAck(t.Context()); err != nil {
					t.Fatalf("DoubleAck: %v", err)
				}
			})
		})
	}
}

// TestAHeldWindowIsReportedWhateverTheLease has a window of two messages the
// source cannot decode on durables whose messages stay away for much longer
// than their lease, or for a step of a BackOff. The account of them, the round
// the source stands aside for and their health go by how long they stay away:
// none forgets a message that comes back, and health lets go of messages that
// have gone.
func TestAHeldWindowIsReportedWhateverTheLease(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*js.ConsumerConfig)
		// tells is when both messages have come three times and one of them
		// again after the round, and gone is how long after the last one has
		// come health gives them up.
		tells, gone time.Duration
	}{
		{
			name:   "a lease as short as the margin",
			change: func(c *js.ConsumerConfig) { c.AckWait = time.Second },
			tells:  39 * time.Second,
			gone:   4 * time.Second,
		},
		{
			name: "a BackOff",
			change: func(c *js.ConsumerConfig) {
				c.BackOff = []time.Duration{time.Second, 10 * time.Second, 30 * time.Second}
			},
			tells: 77 * time.Second,
			gone:  62 * time.Second,
		},
		{
			name: "a pull of one second",
			change: func(c *js.ConsumerConfig) {
				c.AckWait, c.MaxRequestExpires = 5*time.Second, time.Second
			},
			tells: 20500 * time.Millisecond,
			gone:  11 * time.Second,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 2}, 2)
				w.update(t, tc.change)
				src := envelopes(t, w.backend, "t", 2)
				w.publish(t, 2)
				start := time.Now()
				time.Sleep(time.Millisecond)
				w.wantHealth(t, mq.HealthDegraded, tc.tells-time.Second)
				wantStuck(t, fetchFor(t, src, time.Minute), "DeadLetterTopic")
				if took := time.Since(start); took < tc.tells || took > tc.tells+100*time.Millisecond {
					t.Errorf("Fetch answered after %v, want %v", took, tc.tells)
				}
				stream, err := w.js.Stream(t.Context(), "S")
				if err != nil {
					t.Fatalf("Stream: %v", err)
				}
				if err := stream.Purge(t.Context()); err != nil {
					t.Fatalf("Purge: %v", err)
				}
				w.wantHealth(t, mq.HealthDegraded, tc.gone-time.Second)
				time.Sleep(2 * time.Second)
				w.wantHealth(t, mq.HealthReady, time.Minute)
			})
		})
	}
}

// TestAWindowIsHeldNoLongerOnceAnotherConsumerTakesAMessage has a consumer that
// found its window held, and then another consumer of the durable that takes a
// message, as when a deployment is slow to start the ones that can decode them.
// The first one sees that a delivery went elsewhere, so its Fetch waits again
// and its health stops saying that nothing more will come. When the other one
// asks no more, it takes three more failures and another round to say so again.
func TestAWindowIsHeldNoLongerOnceAnotherConsumerTakesAMessage(t *testing.T) {
	inBubble(t, func(t *testing.T, w *bubble) {
		durable := w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 2}, 2)
		src := envelopes(t, w.backend, "t", 2)
		w.publish(t, 3)
		wantStuck(t, fetchFor(t, src, 10*time.Minute), "DeadLetterTopic")

		other, err := w.js.Consumer(t.Context(), "S", durable)
		if err != nil {
			t.Fatalf("Consumer: %v", err)
		}
		m, err := other.Next(js.FetchMaxWait(5 * src.ackWait))
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if err := m.DoubleAck(t.Context()); err != nil {
			t.Fatalf("DoubleAck: %v", err)
		}
		// The third message takes the slot and comes to the source.
		start := time.Now()
		time.Sleep(time.Second)
		if h := w.backend.Health(); mq.CodeOf(h.Err) == mq.CodeResourceExhausted {
			t.Errorf("another consumer took a message and health still reports %v", h.Err)
		}
		wantStuck(t, fetchFor(t, src, 10*time.Minute), "DeadLetterTopic")
		if took := time.Since(start); took < tellsAfter {
			t.Errorf("Fetch answered again %v after the other consumer's message, want %v or more", took, tellsAfter)
		}
	})
}

// TestADeliveryThatWentElsewhereEndsTheReport has a source that says that its
// window is held, and then a delivery that does not follow its last one. The
// source stops saying so at once, also when what came is a message whose lease
// has run out, which counts for nothing by itself.
func TestADeliveryThatWentElsewhereEndsTheReport(t *testing.T) {
	src, clk := newClockedSource(t, 1)
	src.b.env, src.meta = scriptedEnvelope(t), metaEnvelope
	src.b.facts.deadLetter = "scripted.dlq"
	src.undecoded = undecoded{window: 1, keep: time.Minute, seen: map[uint64]failure{}, next: 7}
	src.stuck.Store(&sourceFailure{err: errWindowUndecodable})
	if err := src.stuckErr(t.Context()); err == nil {
		t.Fatal("the source does not say that its window is held")
	}
	// It is the durable's first delivery, and not its seventh.
	src.handle(&scriptedMsg{}, clk.Now().Add(-src.ackWait))
	if late := src.b.StaleSettlements(); late != 1 {
		t.Fatalf("%d messages were too late for their copy, want the one that came", late)
	}
	if err := src.stuckErr(t.Context()); err != nil {
		t.Errorf("another consumer had a delivery and Fetch still answers %v", err)
	}
}

// TestAMessageThatCanBeUsedOutdatesTheServersAnswer has a source that was told a
// moment ago that its window is full, and then a message it can use. That took a
// slot, so the source does not go by the answer any more. Nor does it ask again
// for a lease, because the answer would count that message.
func TestAMessageThatCanBeUsedOutdatesTheServersAnswer(t *testing.T) {
	src, clk := newClockedSource(t, 1)
	src.arrivals.longest = src.ackWait
	src.undecoded = undecoded{window: 1, asked: clk.Now(), full: true}
	if !src.windowFull(clk.Now()) {
		t.Fatal("the source asked again within a lease")
	}
	src.unstick()
	if src.windowFull(clk.Now()) {
		t.Error("the window is still called full")
	}
}

// TestDeadLetterCopiesThatGoNowhereHoldTheWindowToo has a dead-letter topic no
// stream stores, so every copy is refused and every message stays. Fetch says
// so with the refusal, and the source goes on by itself once a stream takes
// the copies.
//
// nats.go tries a refused publication again for half a second, so the copies
// of the default window took longer than a lease, and the messages whose lease
// had run out before their copy were counted as settled.
func TestDeadLetterCopiesThatGoNowhereHoldTheWindowToo(t *testing.T) {
	for _, poison := range []int{4, mq.DefaultPrefetch} {
		t.Run(strconv.Itoa(poison), func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				b := w.open(t, Config{Stream: "S", DeadLetterTopic: "dead"})
				defer func() { _ = b.Close() }()
				src := envelopes(t, b, "s.t", poison)
				w.publish(t, poison)
				w.publishGood(t, "s.t")
				start := time.Now()
				wantStuck(t, fetchFor(t, src, 10*time.Minute), "no response from stream")
				if took := time.Since(start); took > tellsAfter+time.Second {
					t.Errorf("Fetch answered after %v, want %v", took, tellsAfter)
				}

				if _, err := w.js.CreateStream(t.Context(), js.StreamConfig{Name: "DEAD", Subjects: []string{"dead"}, Storage: js.MemoryStorage}); err != nil {
					t.Fatalf("CreateStream: %v", err)
				}
				d := awaitGood(t, src, 2*(src.ackWait+time.Second))
				if err := src.set.Ack(t.Context(), &d); err != nil {
					t.Fatalf("Ack: %v", err)
				}
				wantWait(t, src, 3*src.ackWait)
				if got := b.DeadLettered(); got != uint64(poison) {
					t.Errorf("DeadLettered is %d, want %d", got, poison)
				}
				if h := b.Health(); h.State != mq.HealthReady {
					t.Errorf("health is %v (%v) after every message left, want Ready", h.State, h.Err)
				}
			})
		})
	}
}

// TestMessagesTooLateForTheirCopyHoldTheWindowToo has a dead-letter topic
// whose stream takes a second to refuse each copy, so a pass over the window
// takes longer than the lease. A message whose lease runs out while it waits
// behind the refused copies holds its slot as theirs do, and so does the one
// whose copy is under way at that moment.
func TestMessagesTooLateForTheirCopyHoldTheWindowToo(t *testing.T) {
	const poison = 64
	inBubble(t, func(t *testing.T, w *bubble) {
		refusals, err := w.js.Conn().Subscribe("dead", func(m *natsgo.Msg) {
			time.Sleep(time.Second)
			_ = m.Respond([]byte(`{"error":{"code":400,"err_code":10049,"description":"not here"}}`))
		})
		if err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		defer func() {
			_ = refusals.Unsubscribe()
			// The refusal under way ends inside the bubble.
			time.Sleep(2 * time.Second)
		}()
		b := w.open(t, Config{Stream: "S", DeadLetterTopic: "dead"})
		defer func() { _ = b.Close() }()
		src := envelopes(t, b, "s.t", poison)
		w.publish(t, poison)
		w.publishGood(t, "s.t")
		wantStuck(t, fetchFor(t, src, 10*time.Minute), "not here")
		if b.StaleSettlements() == 0 {
			t.Error("no message was too late for its copy")
		}
	})
}

// TestDeadLetterCopiesThatFailInPassingDoNotEndFetch has copies whose PubAck
// does not come for a while, as while the dead-letter stream elects a leader.
// Each is tried again when its message comes back, so the window is not held
// for good and Fetch waits, also when the copies of one pass take longer than
// a lease and most messages are too late for theirs, and when no stream took
// the copies before that.
func TestDeadLetterCopiesThatFailInPassingDoNotEndFetch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		poison  int
		timeout time.Duration
		// refused is for how long no stream takes the copies first.
		refused time.Duration
	}{
		{name: "a pass shorter than the lease", poison: 4, timeout: time.Second},
		{name: "a pass longer than the lease", poison: 16, timeout: 5 * time.Second},
		{name: "a PubAck awaited for longer than the lease", poison: 4, timeout: time.Minute},
		{name: "the same after two refusals", poison: 4, timeout: time.Minute, refused: 45 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				b := w.open(t, Config{Stream: "S", DeadLetterTopic: "dead", PublishTimeout: tc.timeout})
				defer func() { _ = b.Close() }()
				src := envelopes(t, b, "s.t", tc.poison)
				var silent *natsgo.Subscription
				if tc.refused == 0 {
					silent = w.swallow(t, "dead")
				}
				w.publish(t, tc.poison)
				w.publishGood(t, "s.t")
				if tc.refused > 0 {
					wantWait(t, src, tc.refused)
					silent = w.swallow(t, "dead")
				}
				wantWait(t, src, 20*src.ackWait)
				if h := b.Health(); mq.CodeOf(h.Err) != mq.CodeDeadlineExceeded {
					t.Errorf("health reports %v, want the copy's missing PubAck", h.Err)
				}

				if err := silent.Unsubscribe(); err != nil {
					t.Fatalf("Unsubscribe: %v", err)
				}
				if _, err := w.js.CreateStream(t.Context(), js.StreamConfig{Name: "DEAD", Subjects: []string{"dead"}, Storage: js.MemoryStorage}); err != nil {
					t.Fatalf("CreateStream: %v", err)
				}
				awaitGood(t, src, 4*src.ackWait)
			})
		})
	}
}

// TestACopyThatFailsInPassingStartsTheCountAgain has two messages whose copies
// no stream takes, but for one that got no PubAck. That one shows that something
// may take the copies after all, so the window counts as held only once both have
// failed three times after it. When another gets no PubAck then, the window does
// not count as held any longer.
func TestACopyThatFailsInPassingStartsTheCountAgain(t *testing.T) {
	inBubble(t, func(t *testing.T, w *bubble) {
		b := w.open(t, Config{Stream: "S", DeadLetterTopic: "dead", PublishTimeout: time.Second})
		defer func() { _ = b.Close() }()
		src := envelopes(t, b, "s.t", 2)
		// The first message fails at 0, 31 and 62 seconds, and the second at
		// 35 and 66.
		w.publish(t, 1)
		wantWait(t, src, 35*time.Second)
		w.publish(t, 1)
		wantWait(t, src, 40*time.Second)
		// At 93 seconds the first one's copy gets no answer, and at 97 the
		// second one's is refused for the third time.
		silent := w.swallow(t, "dead")
		wantWait(t, src, 20*time.Second)
		if err := silent.Unsubscribe(); err != nil {
			t.Fatalf("Unsubscribe: %v", err)
		}
		start := time.Now()
		wantStuck(t, fetchFor(t, src, 10*time.Minute), "no response from stream")
		if took := time.Since(start); took < 2*src.ackWait {
			t.Errorf("Fetch answered %v after the copy that got no PubAck, want two leases of %v or more", took, src.ackWait)
		}

		w.swallow(t, "dead")
		// The first of them comes back within 31 seconds.
		time.Sleep(33 * time.Second)
		wantWait(t, src, 10*time.Second)
	})
}

// TestTheAccountOfUndecodableMessages holds [undecoded] to counting a message
// from its third failure, forgetting one that stays away and starting again
// when a delivery has gone elsewhere, and to a size that does not grow with the
// messages that went elsewhere.
func TestTheAccountOfUndecodableMessages(t *testing.T) {
	t.Parallel()
	const keep = time.Minute
	epoch := time.Unix(0, 0)
	type step struct {
		seq uint64
		at  time.Duration
		// until is when the window stops being held if nothing more comes,
		// and zero when it is not held.
		until time.Duration
	}
	for _, tc := range []struct {
		name  string
		steps []step
	}{
		{"both come back", []step{
			{1, 0, 0},
			{2, 1 * time.Second, 0},
			{1, 30 * time.Second, 0},
			{2, 31 * time.Second, 0},
			{1, 60 * time.Second, 0},
			{2, 61 * time.Second, 120 * time.Second},
			{1, 90 * time.Second, 121 * time.Second},
			{2, 91 * time.Second, 150 * time.Second},
		}},
		{"one stays away", []step{
			{1, 0, 0},
			{2, 1 * time.Second, 0},
			{1, 30 * time.Second, 0},
			{2, 31 * time.Second, 0},
			{1, 60 * time.Second, 0},
			{1, 90 * time.Second, 0},
			// Message 2 has been away for a whole keep, so this is its
			// first failure again.
			{2, 91 * time.Second, 0},
			{1, 120 * time.Second, 0},
			{2, 121 * time.Second, 0},
			{2, 151 * time.Second, 180 * time.Second},
		}},
		{"one is replaced by another", []step{
			{1, 0, 0},
			{2, 0, 0},
			{1, 30 * time.Second, 0},
			{2, 30 * time.Second, 0},
			{1, 60 * time.Second, 0},
			{2, 60 * time.Second, 120 * time.Second},
			{3, 61 * time.Second, 120 * time.Second},
			{1, 90 * time.Second, 120 * time.Second},
			{3, 91 * time.Second, 120 * time.Second},
			// Message 2 is forgotten, and 1 and 3 hold the window.
			{3, 121 * time.Second, 150 * time.Second},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			u := undecoded{window: 2, keep: keep, seen: make(map[uint64]failure)}
			for i, s := range tc.steps {
				want := time.Time{}
				if s.until > 0 {
					want = epoch.Add(s.until)
				}
				if got := u.add(s.seq, epoch.Add(s.at)); !got.Equal(want) {
					t.Fatalf("step %d, message %d at %v: held until %v, want %v", i+1, s.seq, s.at, got, want)
				}
			}
		})
	}
	t.Run("it does not grow", func(t *testing.T) {
		t.Parallel()
		u := undecoded{window: 2, keep: keep, seen: make(map[uint64]failure)}
		for i := range 10_000 {
			u.add(uint64(i), epoch.Add(time.Duration(i)*time.Second))
		}
		if most := int(keep / time.Second); len(u.seen) > most || len(u.order) > most {
			t.Errorf("it holds %d messages and %d failures, want no more than the %d of one keep", len(u.seen), len(u.order), most)
		}
	})
	t.Run("a settled message is not counted", func(t *testing.T) {
		t.Parallel()
		u := undecoded{window: 1, keep: keep, seen: make(map[uint64]failure)}
		if held := failThrice(&u, 1, epoch); held.IsZero() {
			t.Fatal("a window of one is not held by a message that failed three times")
		}
		u.remove(1)
		if held := u.add(2, epoch.Add(61*time.Second)); !held.IsZero() {
			t.Error("the window is held by a message that has been settled")
		}
	})
	t.Run("a delivery that went elsewhere", func(t *testing.T) {
		t.Parallel()
		u := undecoded{window: 1, keep: keep, seen: make(map[uint64]failure)}
		for _, seq := range []uint64{7, 8, 9} {
			if u.follow(seq) {
				t.Fatalf("delivery %d does not follow the one before it", seq)
			}
		}
		if held := failThrice(&u, 1, epoch); held.IsZero() {
			t.Fatal("a window of one is not held by a message that failed three times")
		}
		if !u.follow(11) {
			t.Fatal("delivery 11 follows delivery 9")
		}
		if held := u.add(1, epoch.Add(90*time.Second)); !held.IsZero() {
			t.Error("the window is held by a message that failed once since another consumer had one")
		}
		if u.follow(12) {
			t.Error("delivery 12 does not follow delivery 11")
		}
	})
}

// failThrice adds three failures of a message, 30 seconds apart.
func failThrice(u *undecoded, seq uint64, from time.Time) (held time.Time) {
	for i := range 3 {
		held = u.add(seq, from.Add(time.Duration(i)*30*time.Second))
	}
	return held
}

// tellsAfter is how long after a message has come for the first time a source
// alone on its durable says that it holds the window, at the default lease: two
// more failures 31 seconds apart, the 30 seconds that a request lasts, and a
// round of 34 seconds.
const tellsAfter = 126 * time.Second

// envelopes opens a source that decodes portable envelopes alone, which every
// message [bubble.publish] writes is not.
func envelopes(t *testing.T, b *Backend, topic string, prefetch int) *source {
	t.Helper()
	src, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: topic, Subscription: "w", Prefetch: prefetch, Metadata: mq.MetadataPortableEnvelope})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	return src.(*source)
}

// fetchFor is the error of a Fetch that may wait for d and must not return a
// delivery.
func fetchFor(t *testing.T, src *source, d time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	dst := make([]mq.DriverDelivery, 1)
	n, err := src.Fetch(ctx, dst)
	if n != 0 {
		t.Fatalf("Fetch returned the message %q", dst[0].Message.Body)
	}
	return err
}

// wantWait fails unless a Fetch waits for the whole of d.
func wantWait(t *testing.T, src *source, d time.Duration) {
	t.Helper()
	if err := fetchFor(t, src, d); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Fetch returned %v, want it to wait for %v", err, d)
	}
}

// wantStuck fails unless err is what a source says when messages it can
// neither decode nor settle hold its window, and mentions detail.
func wantStuck(t *testing.T, err error, detail string) {
	t.Helper()
	if mq.CodeOf(err) != mq.CodeResourceExhausted || mq.IsRetryable(err) || !strings.Contains(err.Error(), detail) {
		t.Fatalf("got %v (code %v, retryable %v), want a ResourceExhausted that is not retryable and mentions %q", err, mq.CodeOf(err), mq.IsRetryable(err), detail)
	}
}

// awaitGood fetches until the good message comes, for at most d.
func awaitGood(t *testing.T, src *source, d time.Duration) mq.DriverDelivery {
	t.Helper()
	dst := make([]mq.DriverDelivery, 1)
	for deadline := time.Now().Add(d); time.Now().Before(deadline); time.Sleep(time.Second) {
		ctx, cancel := context.WithDeadline(t.Context(), deadline)
		n, _ := src.Fetch(ctx, dst)
		cancel()
		if n == 1 {
			return dst[0]
		}
	}
	t.Fatalf("the good message did not come within %v", d)
	return mq.DriverDelivery{}
}

// open opens another backend on the bubble's server.
func (w *bubble) open(t *testing.T, cfg Config) *Backend {
	t.Helper()
	nc, err := natsgo.Connect("", natsgo.InProcessServer(w.link))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	b, err := BackendWithClient(t.Context(), nc, driverkit.ClientOwned, cfg)
	if err != nil {
		t.Fatalf("BackendWithClient: %v", err)
	}
	return b
}

// swallow takes what is published on a subject and answers nothing, so a
// publication there waits out its PubAck.
func (w *bubble) swallow(t *testing.T, subject string) *natsgo.Subscription {
	t.Helper()
	sub, err := w.js.Conn().Subscribe(subject, func(*natsgo.Msg) {})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	return sub
}

// publishGood puts one portable envelope on a subject.
func (w *bubble) publishGood(t *testing.T, subject string) {
	t.Helper()
	b := w.open(t, Config{Stream: "S"})
	c := mq.NewClient(b)
	defer func() { _ = c.Close() }()
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: subject, Metadata: mq.MetadataPortableEnvelope})
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	if err := p.Publish(t.Context(), &mq.Message{Body: []byte("good")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

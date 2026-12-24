package jetstream

import (
	"context"
	"fmt"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
)

// TestAHeldWindowIsOfferedToAnotherConsumerFirst has two consumers of one
// durable at their defaults, and a MaxAckPending of one. The first cannot
// decode what is published, and the second can.
//
// The server gives a message to the oldest request, and both consumers renew
// theirs every 30 seconds. So the message went to the first one each time it
// came back, and at its third failure that consumer ended, beside one that had
// been waiting for the message all along.
func TestAHeldWindowIsOfferedToAnotherConsumerFirst(t *testing.T) {
	const messages = 3
	inBubble(t, func(t *testing.T, w *bubble) {
		w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w"}, 1)
		open := func(c *mq.Client, metadata mq.MetadataMode) *mq.ConsumerHandle {
			t.Helper()
			cons, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "t", Subscription: "w", Metadata: metadata})
			if err != nil {
				t.Fatalf("Consumer: %v", err)
			}
			return cons
		}
		cannot := open(w.client, mq.MetadataPortableEnvelope)
		time.Sleep(5 * time.Second)
		second := mq.NewClient(w.open(t, Config{Stream: "S", SubjectPrefix: "s"}))
		defer func() { _ = second.Close() }()
		can := open(second, mq.MetadataAdaptive)
		time.Sleep(5 * time.Second)
		// Each stop fails the test when its Run has ended with an error.
		_, stopFirst := handle(t, cannot, 0)
		handled, stopSecond := handle(t, can, 10*time.Millisecond)
		w.publish(t, messages)
		time.Sleep(10 * time.Minute)
		stopFirst()
		stopSecond()
		if n := handled.Load(); n != messages {
			t.Errorf("the consumer that can decode the messages handled %d in ten minutes, want %d", n, messages)
		}
	})
}

// TestAConsumerAloneStandsAsideForOneRound has a consumer alone on a durable
// whose one slot is held by a message it cannot decode, and something that
// happens while it stands aside. It asks for nothing for one round and no more:
// the message comes back to it, and ends Fetch. Health gives the decode error
// all along, and the event's own failure where that came later.
//
// Only a delivery that somebody else had puts the end off, or one that reached
// nobody, which looks the same. The count starts again then, and the next round
// ends it.
func TestAConsumerAloneStandsAsideForOneRound(t *testing.T) {
	reconnect := func(t *testing.T, w *bubble, _ *source) {
		if err := w.backend.Conn().ForceReconnect(); err != nil {
			t.Errorf("ForceReconnect: %v", err)
		}
	}
	stall := func(d time.Duration) func(*testing.T, *bubble, *source) {
		return func(_ *testing.T, w *bubble, _ *source) { w.link.stall(d) }
	}
	missed := func(_ *testing.T, w *bubble, src *source) {
		w.backend.consumeErrHandler(src)(nil, js.ErrNoHeartbeat)
	}
	for _, tc := range []struct {
		name string
		// The message comes at 0, 31 and 62 seconds, the loop drains at 92,
		// and the next one starts at 126. event begins at at.
		at    time.Duration
		event func(t *testing.T, w *bubble, src *source)
		ends  time.Duration
		// fails is whether the event is a failure, which health can give as
		// its reason for a time.
		fails bool
		// atLatest is a later end that is right too, for an event at the very
		// moment something else happens, which can come before that or after
		// it. The server is asked again three seconds later whether it
		// answers, or the message is lost with the connection and the count
		// starts again a lease later.
		atLatest time.Duration
	}{
		{"nothing", 0, func(*testing.T, *bubble, *source) {}, 126 * time.Second, false, 0},
		{"a loop that is being replaced already", 61 * time.Second, func(_ *testing.T, _ *bubble, src *source) {
			src.renew(3 * time.Second)
		}, 98 * time.Second, false, 0},
		{"a loop that is being replaced and a link that stalls", 61 * time.Second, func(_ *testing.T, w *bubble, src *source) {
			src.renew(3 * time.Second)
			time.Sleep(2 * time.Second)
			w.link.stall(85 * time.Second)
		}, 182 * time.Second, false, 0},
		{"a reconnection before the loop drains", 63 * time.Second, reconnect, 126 * time.Second, true, 0},
		{"a reconnection just before it drains", 91999 * time.Millisecond, reconnect, 126 * time.Second, true, 0},
		{"a reconnection as it drains", 92 * time.Second, reconnect, 126 * time.Second, true, 129 * time.Second},
		{"a reconnection in the round", 110 * time.Second, reconnect, 126 * time.Second, true, 0},
		{"a reconnection just before the next loop starts", 125999 * time.Millisecond, reconnect, 126 * time.Second, true, 0},
		{"a reconnection as the next loop starts", 126 * time.Second, reconnect, 126 * time.Second, true, 282 * time.Second},
		{"a reconnection every ten seconds", 3 * time.Second, func(t *testing.T, w *bubble, src *source) {
			for range 12 {
				reconnect(t, w, src)
				time.Sleep(10 * time.Second)
			}
		}, 126 * time.Second, true, 0},
		{"a link that stalls before the loop drains", 63 * time.Second, stall(85 * time.Second), 182 * time.Second, false, 0},
		{"a link that stalls in the round", 110 * time.Second, stall(10 * time.Second), 126 * time.Second, false, 0},
		{"a link that stalls over the end of the round", 120 * time.Second, stall(time.Minute), 180 * time.Second, true, 0},
		{"no link at the end of the round", 120 * time.Second, func(t *testing.T, w *bubble, src *source) {
			w.link.refuses.Store(true)
			reconnect(t, w, src)
			time.Sleep(30 * time.Second)
			w.link.refuses.Store(false)
		}, 150 * time.Second, true, 0},
		{"a missed heartbeat as the next loop starts", 126 * time.Second, missed, 126 * time.Second, true, 0},
		{"a delivery that nobody settles", 122 * time.Second, func(t *testing.T, w *bubble, src *source) {
			c, err := w.js.Consumer(t.Context(), "S", src.Durable())
			if err != nil {
				t.Errorf("Consumer: %v", err)
				return
			}
			if _, err := c.Next(js.FetchMaxWait(time.Second)); err != nil {
				t.Errorf("Next: %v", err)
			}
		}, 278 * time.Second, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 1}, 1)
				src := envelopes(t, w.backend, "t", 1)
				var beside sync.WaitGroup
				defer beside.Wait()
				w.publish(t, 1)
				start := time.Now()
				beside.Go(func() {
					time.Sleep(tc.at)
					tc.event(t, w, src)
				})
				ended := make(chan struct{})
				beside.Go(func() {
					for {
						select {
						case <-ended:
							return
						case <-time.After(time.Second):
						}
						h := w.backend.Health()
						code := mq.CodeOf(h.Err)
						if h.State != mq.HealthDegraded || code != mq.CodeCorruptMessage && (code != mq.CodeUnavailable || !tc.fails) {
							t.Errorf("%v after the message came health is %v (%v), want Degraded with the decode error", time.Since(start), h.State, h.Err)
							return
						}
					}
				})
				err := fetchFor(t, src, 20*time.Minute)
				took := time.Since(start)
				close(ended)
				wantStuck(t, err, "DeadLetterTopic")
				if took < tc.ends || took > max(tc.ends, tc.atLatest)+time.Second {
					t.Errorf("Fetch ended after %v, want %v, or %v at the latest", took, tc.ends, max(tc.ends, tc.atLatest))
				}
			})
		})
	}
}

// TestAHeldWindowIsReportedWhileSomebodyListensToEveryInbox has a window held
// for good in an account where somebody subscribes to everything. The server
// answers a request for as long as it lasts there, whoever made it. So a loop
// that is drained before its requests have run out loses the messages that come
// back to them, and the count starts again in every round. A reconnection in
// that time makes the client library ask once more, which puts the report off
// for one count.
func TestAHeldWindowIsReportedWhileSomebodyListensToEveryInbox(t *testing.T) {
	const window = 8
	for _, tc := range []struct {
		name string
		// The messages come two seconds apart, the last one for the third
		// time after 62 seconds, and the loop drains at 92. Both times are
		// from when the last message first came.
		reconnects, ends time.Duration
	}{
		{"nothing else happens", 0, tellsAfter},
		{"a reconnection as the requests run out", 75 * time.Second, 252 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: window}, window)
				// The request of the source that made the durable runs out.
				time.Sleep(time.Minute)
				w.listen(t)
				src := envelopes(t, w.backend, "t", window)
				for i := range window {
					if i > 0 {
						time.Sleep(2 * time.Second)
					}
					w.publish(t, 1)
				}
				start := time.Now()
				if tc.reconnects > 0 {
					wantWait(t, src, tc.reconnects)
					w.reconnect(t)
				}
				wantStuck(t, fetchFor(t, src, 20*time.Minute), "DeadLetterTopic")
				if took := time.Since(start); took < tc.ends || took > tc.ends+time.Second {
					t.Errorf("Fetch ended %v after the last message came, want %v", took, tc.ends)
				}
			})
		})
	}
}

// TestAStalledLinkDoesNotStartTheCountAgain has two messages that hold the
// window, and a link that stalls as the second one fails for the third time. The
// loop cannot drain for 72 seconds, longer than a failure counts, and the first
// message waits in the link for as long. The account's time stands still
// meanwhile, so the round follows, and the end.
func TestAStalledLinkDoesNotStartTheCountAgain(t *testing.T) {
	inBubble(t, func(t *testing.T, w *bubble) {
		w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 8}, 2)
		src := envelopes(t, w.backend, "t", 8)
		start := time.Now()
		time.Sleep(5 * time.Second)
		w.publish(t, 1)
		time.Sleep(26 * time.Second)
		w.publish(t, 1)
		// The first message has come at 5, 36 and 67 seconds and is sent
		// again at 98. The second has come at 31, 62 and 93.
		wantWait(t, src, 63*time.Second)
		w.link.stall(71 * time.Second)
		wantStuck(t, fetchFor(t, src, 10*time.Minute), "DeadLetterTopic")
		if took, want := time.Since(start), 199*time.Second; took < want || took > want+time.Second {
			t.Errorf("Fetch ended after %v, want %v, one round after the link went on", took, want)
		}
	})
}

// TestAShortLeaseDoesNotKeepAConsumerFromItsRound has a consumer alone on a
// durable whose lease is shorter than the two seconds for which a server with
// leafnodes answers a request nobody listens for any more. The message comes
// back more often than that. Had the loop gone on asking until it drained, each
// drain would have cost a delivery, and the count would have started again each
// time.
func TestAShortLeaseDoesNotKeepAConsumerFromItsRound(t *testing.T) {
	for _, prefetch := range []int{1, mq.DefaultPrefetch} {
		for _, lease := range []time.Duration{200 * time.Millisecond, 500 * time.Millisecond, time.Second} {
			t.Run(fmt.Sprintf("a prefetch of %d, a lease of %v", prefetch, lease), func(t *testing.T) {
				inBubble(t, func(t *testing.T, w *bubble) {
					w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: prefetch}, 1)
					w.update(t, func(c *js.ConsumerConfig) { c.AckWait = lease })
					src := envelopes(t, w.backend, "t", prefetch)
					// The source that made the durable has gone, and by then
					// the server no longer answers its request.
					time.Sleep(3 * time.Second)
					w.publish(t, 1)
					start := time.Now()
					time.Sleep(lease)
					w.wantHealth(t, mq.HealthDegraded, 30*time.Second)
					wantStuck(t, fetchFor(t, src, 20*time.Minute), "DeadLetterTopic")
					// Two more failures, the 30 seconds a request lasts and
					// a round.
					away := src.awayFor(lease)
					if took, want := time.Since(start), 2*away+30*time.Second+away+quiet; took < want || took > want+time.Second {
						t.Errorf("Fetch ended after %v, want %v", took, want)
					}
				}, func(o *server.Options) {
					// Nothing listens there, and the server goes on trying.
					o.LeafNode.Remotes = []*server.RemoteLeafOpts{{URLs: []*url.URL{{Scheme: "nats-leaf", Host: "127.0.0.1:1"}}}}
				})
			})
		}
	}
}

// TestHealthOutlastsAShortLeaseInARound has a lease so short that a message
// counts in health for less than a round, and a link that stalls as the loop
// waits to drain. So the round begins some time after the loop last looked, and
// the message has to go on counting until it comes back.
func TestHealthOutlastsAShortLeaseInARound(t *testing.T) {
	inBubble(t, func(t *testing.T, w *bubble) {
		w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 1}, 1)
		w.update(t, func(c *js.ConsumerConfig) { c.AckWait = 200 * time.Millisecond })
		src := envelopes(t, w.backend, "t", 1)
		w.publish(t, 1)
		start := time.Now()
		// The message fails for the third time at 2.4 seconds, and the
		// request runs out at 32.4. The loop drains once the link is back,
		// and the round lasts 4.2 seconds.
		time.Sleep(time.Second)
		w.wantHealth(t, mq.HealthDegraded, 31*time.Second)
		w.link.stall(5300 * time.Millisecond)
		w.wantHealth(t, mq.HealthDegraded, 5*time.Second)
		wantStuck(t, fetchFor(t, src, time.Minute), "DeadLetterTopic")
		if took := time.Since(start); took < 42*time.Second || took > 43*time.Second {
			t.Errorf("Fetch ended after %v, want one round after the link was back", took)
		}
	})
}

// TestNothingWaitsForASourceThatStandsAside ends a consumer at each stage of a
// round, in each way a caller can. It takes no longer than for a consumer that
// waits for a message, and nothing of the source is left running.
func TestNothingWaitsForASourceThatStandsAside(t *testing.T) {
	// nats.go looks every 100 milliseconds whether a loop that drains has
	// handed over what it held, a callback that is about to return included.
	const look = 100 * time.Millisecond
	for _, end := range []struct {
		name string
		by   func(t *testing.T, w *bubble, cons *mq.ConsumerHandle) error
	}{
		{"Close", func(_ *testing.T, _ *bubble, cons *mq.ConsumerHandle) error { return cons.Close() }},
		{"Shutdown", func(t *testing.T, w *bubble, _ *mq.ConsumerHandle) error { return w.client.Shutdown(t.Context()) }},
		{"the client's Close", func(_ *testing.T, w *bubble, _ *mq.ConsumerHandle) error { return w.client.Close() }},
		{"a closed connection", func(_ *testing.T, w *bubble, _ *mq.ConsumerHandle) error {
			w.backend.Conn().Close()
			return nil
		}},
	} {
		for _, at := range []struct {
			name  string
			after time.Duration
		}{
			{"before the window is held", 50 * time.Second},
			{"before the loop drains", 75 * time.Second},
			{"as it drains", 92 * time.Second},
			{"just after", 92050 * time.Millisecond},
			{"in the round", 110 * time.Second},
			{"as the next loop starts", 126 * time.Second},
			{"just after that", 126050 * time.Millisecond},
		} {
			t.Run(end.name+" "+at.name, func(t *testing.T) {
				inBubble(t, func(t *testing.T, w *bubble) {
					cfg := mq.ConsumerConfig{Topic: "t", Subscription: "w", Metadata: mq.MetadataPortableEnvelope}
					w.durable(t, cfg, 1)
					cons, err := w.client.Consumer(t.Context(), cfg)
					if err != nil {
						t.Fatalf("Consumer: %v", err)
					}
					var running sync.WaitGroup
					running.Go(func() {
						_ = cons.Run(t.Context(), mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return nil }))
					})
					w.publish(t, 1)
					time.Sleep(at.after)
					start := time.Now()
					if err := end.by(t, w, cons); err != nil {
						t.Errorf("%s: %v", end.name, err)
					}
					synctest.Wait()
					if left := goroutinesIn("jetstream.(*source).replaceLoop", "jetstream.(*source).standAside"); left != 0 {
						t.Errorf("%d goroutines still stand aside", left)
					}
					_ = cons.Close()
					running.Wait()
					if took := time.Since(start); took > look {
						t.Errorf("the consumer and its Run took %v to end, want %v at most", took, look)
					}
					synctest.Wait()
					if left := goroutinesIn("jetstream.(*source)."); left != 0 {
						t.Errorf("%d goroutines are left after Close", left)
					}
				})
			})
		}
	}
}

// TestWhatComesBeforeTheLoopDrainsIsHandled has an operator raise the held
// window of a consumer while it waits for its loop to drain, with good messages
// behind it. The loop hands them over before it ends. So the consumer does not
// stand aside, and what is published next comes at once. The first ones may have
// waited for a lease, for all the consumer knows, so it goes by their next
// delivery. Run goes on extending the leases of what its handlers hold, so each
// message is handled and acknowledged once, although its handler takes longer
// than a lease.
func TestWhatComesBeforeTheLoopDrainsIsHandled(t *testing.T) {
	const (
		good     = 4
		handling = 40 * time.Second
	)
	inBubble(t, func(t *testing.T, w *bubble) {
		cfg := mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 8, Metadata: mq.MetadataPortableEnvelope}
		durable := w.durable(t, cfg, 2)
		cons, err := w.client.Consumer(t.Context(), cfg)
		if err != nil {
			t.Fatalf("Consumer: %v", err)
		}
		handled, stop := handle(t, cons, handling, mq.WithConcurrency(good+1), mq.WithLeaseExtension(10*time.Second))
		w.publish(t, 2)
		// Both messages have come for the third time at 62 seconds.
		time.Sleep(85 * time.Second)
		w.update(t, func(c *js.ConsumerConfig) { c.MaxAckPending = 100 })
		for range good {
			w.publishGood(t, "s.t")
		}
		// The loop has drained at 92 seconds, and the next one asks.
		time.Sleep(8 * time.Second)
		w.publishGood(t, "s.t")
		time.Sleep(time.Second)
		if waits := w.info(t, durable).NumPending; waits != 0 {
			t.Errorf("%d messages wait at the server two seconds after the loop drained, want none", waits)
		}
		time.Sleep(2 * handling)
		stop()
		if st := cons.Stats(); st.Acked != good+1 || handled.Load() != good+1 || st.SettleFailures != 0 {
			t.Errorf("%d of %d messages are acknowledged, the handler ran %d times and %d acks were refused; want every message handled and acknowledged once",
				st.Acked, good+1, handled.Load(), st.SettleFailures)
		}
	})
}

// TestASlotSomebodyElseFreesIsNotCounted has two messages that hold the window,
// and somebody else who settles one of them: before the source would stand
// aside, while its requests run out and in the middle of its round. The source
// still counts both for two leases, and the server knows better. Fetch waits,
// and a good message that takes the slot comes through. A handler has that for
// longer than a lease, which takes the slot no less, and the next good one comes
// at once.
func TestASlotSomebodyElseFreesIsNotCounted(t *testing.T) {
	for _, tc := range []struct {
		name string
		// The first message comes for the third time at 62 seconds and the
		// second at 67, when the source finds both. The loop drains at 97.
		at time.Duration
		// comes is when the good message does.
		comes time.Duration
	}{
		{"before the last failure", 65 * time.Second, 65 * time.Second},
		// The good message waits for the loop to drain. That may have been
		// for a lease, for all the source knows, so it goes by the next
		// delivery.
		{"as the requests run out", 90 * time.Second, 120 * time.Second},
		{"in the round", 115 * time.Second, 131 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				durable := w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 4}, 2)
				acks := make(chan string, 32)
				if _, err := w.js.Conn().Subscribe("$JS.ACK.S."+durable+".>", func(m *natsgo.Msg) { acks <- m.Subject }); err != nil {
					t.Fatalf("Subscribe: %v", err)
				}
				src := envelopes(t, w.backend, "t", 4)
				start := time.Now()
				w.publish(t, 1)
				time.Sleep(5 * time.Second)
				w.publish(t, 1)
				w.publishGood(t, "s.t")
				wantWait(t, src, tc.at-time.Since(start))
				if err := w.js.Conn().Publish(<-acks, []byte("+TERM")); err != nil {
					t.Fatalf("Publish: %v", err)
				}
				d := awaitGood(t, src, time.Minute)
				if took := time.Since(start); took < tc.comes || took > tc.comes+time.Second {
					t.Errorf("the good message came after %v, want %v", took, tc.comes)
				}
				for range 2 {
					wantWait(t, src, 20*time.Second)
					if err := src.set.Extend(t.Context(), &d, src.ackWait); err != nil {
						t.Fatalf("Extend: %v", err)
					}
				}
				if err := src.set.Ack(t.Context(), &d); err != nil {
					t.Fatalf("Ack: %v", err)
				}
				w.publishGood(t, "s.t")
				d = awaitGood(t, src, time.Second)
				if err := src.set.Ack(t.Context(), &d); err != nil {
					t.Fatalf("Ack: %v", err)
				}
				wantWait(t, src, 5*src.ackWait)
			})
		})
	}
}

// TestAWindowThatOpenedCallsForAnotherRound has messages that hold the window, an
// operator who settles one of them, and later another that takes its slot. The
// source stands aside once more before it says that the window is held: the round
// before says nothing about who asks for the later message.
func TestAWindowThatOpenedCallsForAnotherRound(t *testing.T) {
	settle := func(t *testing.T, w *bubble, durable string) (one func()) {
		t.Helper()
		acks := make(chan string, 32)
		if _, err := w.js.Conn().Subscribe("$JS.ACK.S."+durable+".>", func(m *natsgo.Msg) { acks <- m.Subject }); err != nil {
			t.Fatalf("Subscribe: %v", err)
		}
		return func() {
			t.Helper()
			if err := w.js.Conn().Publish(<-acks, []byte("+TERM")); err != nil {
				t.Fatalf("Publish: %v", err)
			}
		}
	}
	t.Run("the server says so", func(t *testing.T) {
		inBubble(t, func(t *testing.T, w *bubble) {
			one := settle(t, w, w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 4}, 2))
			src := envelopes(t, w.backend, "t", 4)
			start := time.Now()
			w.publish(t, 2)
			wantWait(t, src, 110*time.Second)
			one()
			// The other message comes back at 126 seconds.
			wantWait(t, src, 20*time.Second)
			w.publish(t, 1)
			wantStuck(t, fetchFor(t, src, 10*time.Minute), "DeadLetterTopic")
			// It comes again at 157. Both slots are taken then, the loop
			// drains at 187, and the round ends at 221.
			if took, want := time.Since(start), 221*time.Second; took < want || took > want+time.Second {
				t.Errorf("Fetch ended after %v, want %v", took, want)
			}
		})
	})
	t.Run("the message has not come back", func(t *testing.T) {
		inBubble(t, func(t *testing.T, w *bubble) {
			one := settle(t, w, w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 4}, 1))
			src := envelopes(t, w.backend, "t", 4)
			w.publish(t, 1)
			wantStuck(t, fetchFor(t, src, 10*time.Minute), "DeadLetterTopic")
			one()
			time.Sleep(2 * time.Minute)
			w.publish(t, 1)
			start := time.Now()
			wantStuck(t, fetchFor(t, src, 10*time.Minute), "DeadLetterTopic")
			if took := time.Since(start); took < tellsAfter || took > tellsAfter+time.Second {
				t.Errorf("Fetch ended after %v, want %v", took, tellsAfter)
			}
		})
	})
}

// TestAMessageInAFreedSlotHasFailedOnceOnly has an operator delete the messages
// that hold the window while the source stands aside, and new ones come that it
// cannot decode either. They have the slots by the time it asks the server, and
// have failed once. The source took them for the ones before and ended there and
// then, beside a consumer that could decode them and had been asking since. Now
// they count like any others: the other consumer gets them, and a source alone
// ends after three failures and a round of their own.
func TestAMessageInAFreedSlotHasFailedOnceOnly(t *testing.T) {
	remove := func(t *testing.T, w *bubble, messages int) {
		t.Helper()
		stream, err := w.js.Stream(t.Context(), "S")
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		for seq := range messages {
			if err := stream.DeleteMsg(t.Context(), uint64(seq)+1); err != nil {
				t.Fatalf("DeleteMsg: %v", err)
			}
		}
	}
	t.Run("another consumer asks", func(t *testing.T) {
		inBubble(t, func(t *testing.T, w *bubble) {
			w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w"}, 1)
			src := envelopes(t, w.backend, "t", mq.DefaultPrefetch)
			w.publish(t, 1)
			wantWait(t, src, 110*time.Second)
			remove(t, w, 1)
			other := mq.NewClient(w.open(t, Config{Stream: "S", SubjectPrefix: "s"}))
			defer func() { _ = other.Close() }()
			can, err := other.Consumer(t.Context(), mq.ConsumerConfig{Topic: "t", Subscription: "w", Metadata: mq.MetadataAdaptive})
			if err != nil {
				t.Fatalf("Consumer: %v", err)
			}
			handled, stop := handle(t, can, 0)
			// The source asks again at 126 seconds and the other consumer at
			// 140, so the next message comes to the source first.
			wantWait(t, src, 35*time.Second)
			w.publish(t, 1)
			wantWait(t, src, 10*time.Minute)
			stop()
			if n := handled.Load(); n != 1 {
				t.Errorf("the consumer that can decode the message handled %d in ten minutes, want 1", n)
			}
		})
	})
	for _, window := range []int{1, 8} {
		t.Run(fmt.Sprintf("alone with a window of %d", window), func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: window}, window)
				src := envelopes(t, w.backend, "t", window)
				w.publish(t, window)
				start := time.Now()
				wantWait(t, src, 110*time.Second)
				remove(t, w, window)
				w.publish(t, window)
				wantStuck(t, fetchFor(t, src, 10*time.Minute), "DeadLetterTopic")
				// The new ones fail at 126, 157 and 221 seconds, with a round
				// before the last.
				if took, want := time.Since(start), 221*time.Second; took < want || took > want+time.Second {
					t.Errorf("Fetch ended after %v, want %v", took, want)
				}
			})
		})
	}
}

// TestASourceDoesNotStandAsideWhereItsDurableWouldGo holds a source to going on
// with its requests on a durable whose InactiveThreshold could run out in a
// round. nats-server 2.10 would delete the durable then, and the subscription's
// position with it. Fetch waits there, and health says that the messages cannot
// be decoded.
func TestASourceDoesNotStandAsideWhereItsDurableWouldGo(t *testing.T) {
	for _, tc := range []struct {
		threshold time.Duration
		aside     bool
	}{
		{97 * time.Second, false},
		{98 * time.Second, true},
	} {
		t.Run(tc.threshold.String(), func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: 1}, 1)
				w.update(t, func(c *js.ConsumerConfig) { c.InactiveThreshold = tc.threshold })
				src := envelopes(t, w.backend, "t", 1)
				w.publish(t, 1)
				if tc.aside {
					wantStuck(t, fetchFor(t, src, 10*time.Minute), "DeadLetterTopic")
					return
				}
				src.loopMu.Lock()
				first := src.consume
				src.loopMu.Unlock()
				wantWait(t, src, 10*time.Minute)
				src.loopMu.Lock()
				defer src.loopMu.Unlock()
				if src.consume != first {
					t.Error("the consume loop has been replaced")
				}
				if h := w.backend.Health(); h.State != mq.HealthDegraded || mq.CodeOf(h.Err) != mq.CodeCorruptMessage {
					t.Errorf("health is %v (%v), want Degraded with the decode error", h.State, h.Err)
				}
			})
		})
	}
}

// TestALookUpThatFailsInPassingDoesNotEndFetch has a cluster that cannot say
// where a dead-letter copy would land, for five minutes, while messages that
// cannot be decoded hold the whole window. The driver asks again each time one
// comes back, so Fetch waits, and the messages leave once the cluster answers.
func TestALookUpThatFailsInPassingDoesNotEndFetch(t *testing.T) {
	const (
		noLeader = `{"error":{"code":503,"err_code":10008,"description":"JetStream system temporarily unavailable"}}`
		offline  = `{"error":{"code":500,"err_code":10118,"description":"stream is offline"}}`
	)
	for _, tc := range []struct{ name, request, answer string }{
		{"no leader for STREAM.NAMES", "STREAM.NAMES", noLeader},
		{"no leader for STREAM.INFO", "STREAM.INFO.DEAD", noLeader},
		{"no leader for CONSUMER.LIST", "CONSUMER.LIST.DEAD", noLeader},
		{"an offline stream", "STREAM.INFO.DEAD", offline},
		{"no answer", "STREAM.NAMES", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				var over atomic.Bool
				operator := w.js.Conn()
				if _, err := operator.Subscribe("relay.api.>", func(m *natsgo.Msg) {
					request := strings.TrimPrefix(m.Subject, "relay.api.")
					switch {
					case over.Load() || request != tc.request:
						_ = operator.PublishRequest("$JS.API."+request, m.Reply, m.Data)
					case tc.answer != "":
						_ = m.Respond([]byte(tc.answer))
					}
				}); err != nil {
					t.Fatalf("Subscribe: %v", err)
				}
				dead := js.StreamConfig{Name: "DEAD", Subjects: []string{"dead"}, Retention: js.InterestPolicy, Storage: js.MemoryStorage}
				if _, err := w.js.CreateStream(t.Context(), dead); err != nil {
					t.Fatalf("CreateStream: %v", err)
				}
				if _, err := w.js.CreateConsumer(t.Context(), "DEAD", js.ConsumerConfig{Durable: "audit", AckPolicy: js.AckExplicitPolicy}); err != nil {
					t.Fatalf("CreateConsumer: %v", err)
				}
				b := w.open(t, Config{Stream: "S", DeadLetterTopic: "dead", APIPrefix: "relay.api"})
				defer func() { _ = b.Close() }()
				src := envelopes(t, b, "s.t", 4)
				w.publish(t, 4)
				w.publishGood(t, "s.t")
				wantWait(t, src, 5*time.Minute)
				if h := b.Health(); h.State != mq.HealthDegraded {
					t.Errorf("health is %v while no copy can go, want Degraded", h.State)
				}
				over.Store(true)
				awaitGood(t, src, 2*src.ackWait)
				if moved := b.DeadLettered(); moved == 0 {
					t.Error("no message has been dead-lettered")
				}
			})
		})
	}
}

// goroutinesIn is how many of a bubble's goroutines are inside one of the
// functions.
func goroutinesIn(functions ...string) int {
	buf := make([]byte, 4<<20)
	n := 0
	for g := range strings.SplitSeq(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if !strings.Contains(g, "synctest bubble") {
			continue
		}
		for _, f := range functions {
			if strings.Contains(g, f) {
				n++
				break
			}
		}
	}
	return n
}

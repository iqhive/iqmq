package jetstream

import (
	"errors"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
)

// TestAFailureAConsumerGotOverLeavesHealth holds health to what is failing
// now. A missed heartbeat and a change of the consumer's leader used to leave
// it Degraded until the next reconnection, however long the consumer had been
// receiving again. It stays Degraded for a minute, which is as long as a
// consumer that hears nothing can take to say so twice.
func TestAFailureAConsumerGotOverLeavesHealth(t *testing.T) {
	for _, failure := range []error{js.ErrNoHeartbeat, js.ErrConsumerLeadershipChanged} {
		t.Run(failure.Error(), func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				src := w.source(t, 4)
				w.wantHealth(t, mq.HealthReady, time.Minute)
				w.backend.consumeErrHandler(src)(nil, failure)
				if h := w.backend.Health(); !errors.Is(h.Err, failure) {
					t.Errorf("health gives %v as the reason, want %v", h.Err, failure)
				}
				w.wantHealth(t, mq.HealthDegraded, time.Minute)
				time.Sleep(10 * time.Second)
				w.wantHealth(t, mq.HealthReady, 10*time.Minute)
			})
		})
	}
}

// TestHealthStaysDegradedWhileAConsumerHearsNothing holds health to the other
// side of that: it does not report Ready between two missed heartbeats of a
// consumer that hears nothing from the server. The client library reports one
// every 30 seconds.
func TestHealthStaysDegradedWhileAConsumerHearsNothing(t *testing.T) {
	t.Run("the link is stalled", func(t *testing.T) {
		inBubble(t, func(t *testing.T, w *bubble) {
			w.source(t, 4)
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				w.link.stall(5 * time.Minute)
			}()
			time.Sleep(31 * time.Second)
			w.wantHealth(t, mq.HealthDegraded, 4*time.Minute)
			<-ended
			time.Sleep(90 * time.Second)
			w.wantHealth(t, mq.HealthReady, 5*time.Minute)
		})
	})
	t.Run("nothing answers its pulls", func(t *testing.T) {
		inBubble(t, func(t *testing.T, w *bubble) {
			w.source(t, 4)
			if err := w.link.srv.DisableJetStream(); err != nil {
				t.Fatalf("DisableJetStream: %v", err)
			}
			time.Sleep(time.Minute)
			w.wantHealth(t, mq.HealthDegraded, 10*time.Minute)
		})
	})
}

// TestOneConsumerDoesNotSpeakForAnother holds health to one account for each
// consumer: one that gets over its failure, or closes, does not hide that
// another is still failing.
func TestOneConsumerDoesNotSpeakForAnother(t *testing.T) {
	inBubble(t, func(t *testing.T, w *bubble) {
		open := func(subscription string) *source {
			src, err := w.backend.OpenSource(t.Context(), mq.SourceConfig{Topic: "t", Subscription: subscription, Prefetch: 4})
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			return src.(*source)
		}
		wantReason := func(subscription string) {
			t.Helper()
			var e *mq.OpError
			if h := w.backend.Health(); !errors.As(h.Err, &e) || e.Subscription != subscription {
				t.Errorf("health is %v (%v), want a failure of the subscription %q", h.State, h.Err, subscription)
			}
		}
		deleted, passing := open("deleted"), open("passing")
		// A server that deletes a consumer tells the loop whose request it
		// has, and drops one that is on its way.
		time.Sleep(time.Second)
		if err := w.js.DeleteConsumer(t.Context(), "S", deleted.Durable()); err != nil {
			t.Fatalf("DeleteConsumer: %v", err)
		}
		time.Sleep(time.Second)
		wantReason("deleted")

		w.backend.consumeErrHandler(passing)(nil, js.ErrNoHeartbeat)
		wantReason("passing")
		// A nak that fails after the consumer has gone is over in a minute,
		// and the consumer is still gone.
		w.backend.onConsumeError(deleted, natsgo.ErrConnectionReconnecting)
		time.Sleep(2 * time.Minute)
		wantReason("deleted")

		// The client library has ended the loop of a deleted consumer, and a
		// reconnection does not start it again.
		w.reconnect(t)
		w.wantHealth(t, mq.HealthDegraded, 10*time.Minute)
		wantReason("deleted")
		w.backend.consumeErrHandler(passing)(nil, js.ErrNoHeartbeat)
		if err := passing.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		wantReason("deleted")
		if err := deleted.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		w.wantHealth(t, mq.HealthReady, time.Minute)
	})
}

// TestHealthGivesTheLatestFailureThatStands holds the reason health gives to
// the latest failure, the connection's and the consumers' alike, and to one
// that is not over.
func TestHealthGivesTheLatestFailureThatStands(t *testing.T) {
	inBubble(t, func(t *testing.T, w *bubble) {
		src := w.source(t, 4)
		wantReason := func(want error) {
			t.Helper()
			if h := w.backend.Health(); h.State != mq.HealthDegraded || !errors.Is(h.Err, want) {
				t.Errorf("health is %v (%v), want Degraded with %v", h.State, h.Err, want)
			}
		}
		ofTheConnection := errors.New("something is wrong with the connection")
		w.backend.consumeErrHandler(src)(nil, js.ErrNoHeartbeat)
		w.backend.onAsyncError(nil, nil, ofTheConnection)
		wantReason(ofTheConnection)
		w.backend.consumeErrHandler(src)(nil, js.ErrConsumerLeadershipChanged)
		wantReason(js.ErrConsumerLeadershipChanged)
		time.Sleep(2 * time.Minute)
		wantReason(ofTheConnection)
		w.backend.consumeErrHandler(src)(nil, js.ErrNoHeartbeat)
		w.reconnect(t)
		w.wantHealth(t, mq.HealthReady, time.Minute)

		// The two kinds of failure of one consumer.
		undecodable := errors.New("a message that cannot be decoded")
		w.backend.onUndecodable(src, undecodable)
		w.backend.consumeErrHandler(src)(nil, js.ErrConsumerDeleted)
		wantReason(js.ErrConsumerDeleted)
		w.backend.onUndecodable(src, undecodable)
		wantReason(undecodable)
		// The message has not come back for two leases, and the durable is
		// still gone.
		time.Sleep(64 * time.Second)
		wantReason(js.ErrConsumerDeleted)
	})
}

// TestAFailureThatEndedTheLoopStaysInHealth holds health to a failure for which
// the client library ends the consume loop: the durable is gone, or the server
// calls the pull invalid. The consumer receives nothing after that, so the
// failure stands until it closes, whatever comes later.
func TestAFailureThatEndedTheLoopStaysInHealth(t *testing.T) {
	for _, failure := range []error{js.ErrConsumerDeleted, js.ErrBadRequest} {
		t.Run(failure.Error(), func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				src := w.source(t, 4)
				w.backend.consumeErrHandler(src)(nil, failure)
				w.backend.consumeErrHandler(src)(nil, js.ErrNoHeartbeat)
				w.reconnect(t)
				w.wantHealth(t, mq.HealthDegraded, 10*time.Minute)
				if h := w.backend.Health(); !errors.Is(h.Err, failure) {
					t.Errorf("health gives %v as the reason, want %v", h.Err, failure)
				}
				if err := src.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				w.wantHealth(t, mq.HealthReady, time.Minute)
			})
		})
	}
}

// TestHealthAfterUndecodableMessagesHaveGone holds health to the messages that
// are still there. It used to report that they held the window ten minutes
// after an operator had deleted every one of them.
func TestHealthAfterUndecodableMessagesHaveGone(t *testing.T) {
	const window = 4
	for _, tc := range []struct {
		name   string
		poison int
		want   mq.ErrorCode
	}{
		{"some of the window", window - 1, mq.CodeCorruptMessage},
		{"the whole window", window, mq.CodeResourceExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, w *bubble) {
				w.durable(t, mq.ConsumerConfig{Topic: "t", Subscription: "w", Prefetch: window}, window)
				src := envelopes(t, w.backend, "t", window)
				w.publish(t, tc.poison)
				time.Sleep(tellsAfter + time.Second)
				w.wantHealth(t, mq.HealthDegraded, 10*time.Minute)
				if h := w.backend.Health(); mq.CodeOf(h.Err) != tc.want {
					t.Errorf("health gives %v (code %v) as the reason, want code %v", h.Err, mq.CodeOf(h.Err), tc.want)
				}
				stream, err := w.js.Stream(t.Context(), "S")
				if err != nil {
					t.Fatalf("Stream: %v", err)
				}
				if err := stream.Purge(t.Context()); err != nil {
					t.Fatalf("Purge: %v", err)
				}
				time.Sleep(2*(src.ackWait+time.Second) + time.Second)
				w.wantHealth(t, mq.HealthReady, 10*time.Minute)
			})
		})
	}
}

// wantHealth fails unless health is state for the whole of d, read every
// second.
func (w *bubble) wantHealth(t *testing.T, state mq.HealthState, d time.Duration) {
	t.Helper()
	start := time.Now()
	for time.Since(start) < d {
		if h := w.backend.Health(); h.State != state {
			t.Fatalf("after %v health is %v (%v), want %v for %v", time.Since(start), h.State, h.Err, state, d)
		}
		time.Sleep(time.Second)
	}
}

package rabbitmq

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
	"github.com/iqhive/iqmq/internal/rabbit/confirm"
	"github.com/iqhive/iqmq/internal/rabbit/delay"
)

// TestAConfirmReadWhileClosingSettlesItsPublication: Close wakes the publisher's
// loop and then resolves what is unconfirmed as ambiguous. The loop dropped the
// confirms it read in between, so messages the broker had confirmed were reported
// ambiguous, and a caller that publishes those again duplicated them.
//
// The test holds the sink's lock, which keeps Close at that point, while the
// confirms of every publication arrive. The loop may have taken one it has not
// applied when Close gets the lock, so one may still be ambiguous.
func TestAConfirmReadWhileClosingSettlesItsPublication(t *testing.T) {
	const n = 64
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	b, err := newBackend(Config{
		Addrs: []string{"localhost:5672"}, Declare: true, ConfirmKind: confirm.Windowed, ConfirmWindow: n,
	})
	if err != nil {
		t.Fatal(err)
	}
	b.dial = broker.Dialer()
	if err := b.start(t.Context(), driverkit.ClientOwned); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	opened, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	s, ok := opened.(*sink)
	if !ok {
		t.Fatalf("OpenSink returned %T", opened)
	}
	channels := broker.Channels()
	ch := channels[len(channels)-1]
	ch.SetConfirmScript(rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual})
	var stored, ambiguous atomic.Int64
	for range n {
		if err := s.PublishAsync(t.Context(), &mq.Message{Body: []byte("order")}, nil, func(err error) {
			if err == nil {
				stored.Add(1)
				return
			}
			ambiguous.Add(1)
		}); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(ch.PendingConfirms()); got != n {
		t.Fatalf("%d publications wait for their confirm, want %d", got, n)
	}

	s.mu.Lock()
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	<-s.closed
	ch.AckPublicationsThrough(n)
	ch.Sync()
	// Long enough for a loop that drops them to have read them all.
	time.Sleep(50 * time.Millisecond)
	s.mu.Unlock()
	if err := <-closed; err != nil {
		t.Errorf("Close: %v", err)
	}
	if got, lost := stored.Load(), ambiguous.Load(); lost > 1 || got+lost != n {
		t.Errorf("%d of %d confirmed publications were reported stored and %d ambiguous, want at most 1 ambiguous", got, n, lost)
	}
}

// TestAReturnedParkWhoseConsumerHasGoneHoldsNobodyUp closes a consumer whose
// delayed nack has written a copy the broker has not read, for the alarm, to a
// delay queue an operator has deleted since. The broker reads the copy once
// the alarm clears, returns it, and then reads the channel's close.
//
// The consumer's pump ended with the consumer, and nobody read the return. The
// client library waits five seconds for somebody to take one, and reads nothing
// else on the connection meanwhile.
func TestAReturnedParkWhoseConsumerHasGoneHoldsNobodyUp(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ownership driverkit.Ownership
		cancelled bool
	}{
		// The driver hears no alarm on a lent connection, so there the close
		// waits for its answer in place.
		{"closed on a lent connection", driverkit.ClientBorrowed, false},
		{"closed during the alarm", driverkit.ClientOwned, false},
		{"cancelled by the broker and closed during the alarm", driverkit.ClientOwned, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Longer than the client's other consumer is given below.
			broker := rabbitfake.New(rabbitfake.Config{NotifyTimeout: 8 * time.Second})
			t.Cleanup(func() { _ = broker.Close() })
			cfg := Config{Addrs: []string{"localhost:5672"}, Declare: true, DelayKind: delay.TTLDLX}
			b, err := newBackend(cfg)
			if err != nil {
				t.Fatal(err)
			}
			b.dial = broker.Dialer()
			if err := b.start(t.Context(), tc.ownership); err != nil {
				t.Fatal(err)
			}
			cl, err := clientFor(b, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cl.Close() })
			conn := broker.LastConnection()

			await := func(what string, cond func() bool) {
				t.Helper()
				for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("after 5 s, not yet: %s", what)
					}
				}
			}
			consumer := func(topic string) *mq.ConsumerHandle {
				t.Helper()
				cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: topic, Subscription: "workers"})
				if err != nil {
					t.Fatal(err)
				}
				return cons
			}
			receive := func(cons *mq.ConsumerHandle) mq.Delivery {
				t.Helper()
				if _, err := broker.Publish("", cons.Topic()+".workers", amqp.Publishing{Body: []byte("b")}); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				dst := make([]mq.Delivery, 1)
				if n, err := cons.Receive(ctx, dst); n != 1 {
					t.Fatalf("receiving from %s: %v", cons.Topic(), err)
				}
				return dst[0]
			}

			cons, other := consumer("orders"), consumer("other")
			before := receive(other)
			if err := before.Ack(); err != nil {
				t.Fatal(err)
			}
			// The first delayed nack declares the delay queue, and the ledger
			// goes on trusting it to be there.
			first := receive(cons)
			if err := first.Nack(mq.NackDelay(100 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			operator, err := broker.Dialer().Dial(t.Context(), []string{"amqp://fake/"}, client.DialConfig{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = operator.Close() }()
			opch, err := operator.Channel()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := opch.QueueDelete("orders.workers.delay.100", false, false, false); err != nil {
				t.Fatal(err)
			}

			d := receive(cons)
			var ch *rabbitfake.ChannelHandle
			for _, c := range conn.Channels() {
				if states := c.ConsumerStates(); len(states) == 1 && states[0].Queue == "orders.workers" {
					ch = c
				}
			}
			var src *source
			_, srcs := b.children()
			for _, s := range srcs {
				if s.names.Queue == "orders.workers" {
					src = s
				}
			}
			if ch == nil || src == nil {
				t.Fatal("the consumer has no channel, so this test proves nothing")
			}
			written := ch.Published()
			conn.Alarm("low on memory")
			go func() { _ = d.Nack(mq.NackDelay(100 * time.Millisecond)) }()
			await("the copy is written", func() bool { return ch.Published() > written })
			if tc.ownership == driverkit.ClientOwned {
				await("the driver has heard the alarm", b.Blocked)
			}
			if tc.cancelled {
				if !ch.CancelConsumer(src.tag) {
					t.Fatal("there was no consumer to cancel")
				}
				await("the consumer has heard the cancel", func() bool { c, _ := src.current(); return c == nil })
			}

			closed := make(chan error, 1)
			go func() { closed <- cons.Close() }()
			<-src.closed
			src.wg.Wait()
			cleared := make(chan struct{})
			go func() {
				defer close(cleared)
				conn.ClearAlarm()
			}()
			await("the broker has read the channel's close, and the copy before it", ch.IsClosed)
			after := receive(other)
			if err := after.Ack(); err != nil {
				t.Error(err)
			}
			if err := <-closed; err != nil {
				t.Errorf("Close: %v", err)
			}
			<-cleared
		})
	}
}

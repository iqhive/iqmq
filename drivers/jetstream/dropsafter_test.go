package jetstream_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	sjs "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
	nq "github.com/iqhive/iqmq/drivers/jetstream"
)

// TestTheDriverSaysWhenTheServerDropsAMessage: a run keeps the last delivery of a
// message for its handler, so it asks the source after how many the server drops one.
// That is the durable's MaxDeliver, and not this client's, if somebody else made it.
func TestTheDriverSaysWhenTheServerDropsAMessage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// made is the MaxDeliver of a durable that is there already, if it is not
		// zero, and configured the one this client asks for.
		made, configured, want int
	}{
		{name: "no limit"},
		{name: "the driver's own durable", configured: 5, want: 5},
		{name: "a durable made with another limit", made: 2, configured: 5, want: 2},
		{name: "a durable made without one", made: -1, configured: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, bcfg := openBackendCfg(t, func(c *nq.Config) { c.MaxDeliver = tc.configured })
			topic, sub := newTopic("drops"), "workers"
			if tc.made != 0 {
				filter, durable := durableOf(t, bcfg, sub, topic)
				if _, err := b.JetStream().CreateConsumer(t.Context(), bcfg.Stream, sjs.ConsumerConfig{
					Durable: durable, FilterSubjects: []string{filter}, AckPolicy: sjs.AckExplicitPolicy,
					DeliverPolicy: sjs.DeliverAllPolicy, MaxDeliver: tc.made,
				}); err != nil {
					t.Fatalf("creating the durable: %v", err)
				}
			}
			src, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: topic, Subscription: sub, Prefetch: 1, Start: mq.StartEarliest()})
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			defer func() { _ = src.Close() }()
			says, ok := src.(interface{ DropsAfter() int })
			if !ok {
				t.Fatal("the source has no DropsAfter")
			}
			if got := says.DropsAfter(); got != tc.want {
				t.Errorf("DropsAfter = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestNoMessageIsDroppedThatNoHandlerHasSeen: a burst of five, a MaxDeliver of 1 or 2
// and a handler that takes longer than the lease. The run let go of the four that waited
// for it, for another consumer to get them. After the last delivery the server sends a
// message to nobody, so no handler saw them.
func TestNoMessageIsDroppedThatNoHandlerHasSeen(t *testing.T) {
	const messages, ackWait, takes = 5, time.Second, 1500 * time.Millisecond
	for _, limit := range []int{1, 2} {
		t.Run(fmt.Sprintf("MaxDeliver %d", limit), func(t *testing.T) {
			t.Parallel()
			cl := openClient(t, func(c *nq.Config) { c.AckWait, c.MaxDeliver = ackWait, limit })
			topic := newTopic("burst")
			c := consumerWith(t, cl, mq.ConsumerConfig{Topic: topic, Subscription: "s", Start: mq.StartEarliest()})
			for i := range messages {
				publish(t, cl, topic, &mq.Message{Body: []byte{byte(i)}})
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Duration(2*messages*limit)*takes)
			defer cancel()
			seen := map[string]bool{}
			err := c.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
				time.Sleep(takes)
				if seen[string(d.Body)] = true; len(seen) == messages {
					cancel()
				}
				return nil
			}))
			if len(seen) != messages {
				t.Errorf("Run = %v, and a handler has seen %d of the %d messages, want all of them", err, len(seen), messages)
			} else if !errors.Is(err, context.Canceled) {
				t.Errorf("Run = %v, want context.Canceled", err)
			}
		})
	}
}

// TestReceiveGetsALastDeliveryLate: a caller that takes longer than the lease for each
// message got only the first of five with a MaxDeliver of 1. The others ran out in the
// driver, which dropped them, and so did the server. It gets each of them now, with a lease
// that is over.
func TestReceiveGetsALastDeliveryLate(t *testing.T) {
	t.Parallel()
	const messages, ackWait = 5, time.Second
	b, bcfg := openBackendCfg(t, func(c *nq.Config) { c.AckWait, c.MaxDeliver = ackWait, 1 })
	cl := mq.NewClient(b)
	topic := newTopic("late")
	c := consumerWith(t, cl, mq.ConsumerConfig{Topic: topic, Subscription: "s", Prefetch: messages, Start: mq.StartEarliest()})
	for i := range messages {
		publish(t, cl, topic, &mq.Message{Body: []byte{byte(i)}})
	}
	first := receiveOne(t, c, 5*time.Second)
	if err := first.Ack(); err != nil {
		t.Errorf("Ack within the lease = %v", err)
	}
	if !within(func() bool {
		info := consumerInfo(t, b, bcfg, "s", topic)
		return info.Delivered.Stream >= messages && info.NumAckPending == 0
	}) {
		t.Fatal("the server still waits for messages whose last lease is over")
	}
	// The driver counts a lease from when it has the message, a moment after the server.
	time.Sleep(ackWait / 2)
	for i := range messages - 1 {
		d, ok := tryReceive(t, c, 5*time.Second)
		if !ok {
			t.Fatalf("received %d of the %d messages, want all of them", i+1, messages)
		}
		if expires := d.Info().LeaseExpires; expires.After(time.Now()) {
			t.Errorf("message %d reports a lease to %v, want one that is over", d.Body[0], expires)
		}
		if err := d.Ack(); !errors.Is(err, mq.ErrLeaseLost) {
			t.Errorf("Ack of message %d = %v, want ErrLeaseLost", d.Body[0], err)
		}
	}
}

// TestLastDeliveriesBehindAHandlerThatHangsLeaveRoomForOthers: all consumers of a durable
// share its MaxAckPending. A run that kept the leases of what waits behind a handler that
// hangs would hold all of it, and nobody else would get anything. So the leases end, and
// the handler still gets each message once the other call has returned.
func TestLastDeliveriesBehindAHandlerThatHangsLeaveRoomForOthers(t *testing.T) {
	t.Parallel()
	const messages, prefetch = 40, 4
	cl := openClient(t, func(c *nq.Config) { c.AckWait, c.MaxDeliver = time.Second/2, 1 })
	topic := newTopic("hangs")
	cfg := mq.ConsumerConfig{Topic: topic, Subscription: "s", Prefetch: prefetch, Start: mq.StartEarliest()}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	var seen [messages]atomic.Int32
	run := func(each func()) (handled *atomic.Int32, done <-chan error) {
		c, n, ended := consumerWith(t, cl, cfg), new(atomic.Int32), make(chan error, 1)
		go func() {
			ended <- c.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
				seen[d.Body[0]].Add(1)
				n.Add(1)
				each()
				return nil
			}))
		}()
		return n, ended
	}
	hang := make(chan struct{})
	inA, doneA := run(func() { <-hang })
	for i := range messages {
		publish(t, cl, topic, &mq.Message{Body: []byte{byte(i)}})
	}
	if !within(func() bool { return inA.Load() == 1 }) {
		t.Fatal("the first consumer got nothing")
	}
	inB, doneB := run(func() {})
	if !within(func() bool { return inB.Load() > messages/2 }) {
		t.Errorf("the other consumer got %d of the %d messages while the handler hung, want more than half", inB.Load(), messages)
	}
	close(hang)
	within(func() bool { return inA.Load()+inB.Load() >= messages })
	cancel()
	for _, done := range []<-chan error{doneA, doneB} {
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v, want context.Canceled", err)
		}
	}
	for i := range seen {
		if n := seen[i].Load(); n != 1 {
			t.Errorf("message %d was handled %d times, want once", i, n)
		}
	}
}

// TestALateRejectOfALastDeliveryIsCopied: a caller that takes longer than the lease rejects
// three messages with a MaxDeliver of 1. The server sends them to nobody again, so without
// the copies they would be lost.
func TestALateRejectOfALastDeliveryIsCopied(t *testing.T) {
	t.Parallel()
	const messages, ackWait = 3, time.Second
	b, bcfg := openBackendCfg(t, func(c *nq.Config) { c.AckWait, c.MaxDeliver, c.DeadLetterTopic = ackWait, 1, "dlq.late" })
	cl := mq.NewClient(b)
	topic := newTopic("late")
	c := consumerWith(t, cl, mq.ConsumerConfig{Topic: topic, Subscription: "s", Prefetch: messages, Start: mq.StartEarliest()})
	dead := consumerWith(t, cl, mq.ConsumerConfig{Topic: "dlq.late", Subscription: "dead", Start: mq.StartEarliest()})
	for i := range messages {
		publish(t, cl, topic, &mq.Message{Body: []byte{byte(i)}})
	}
	first := receiveOne(t, c, 5*time.Second)
	if !within(func() bool {
		info := consumerInfo(t, b, bcfg, "s", topic)
		return info.Delivered.Stream >= messages && info.NumAckPending == 0
	}) {
		t.Fatal("the server still waits for messages whose last lease is over")
	}
	for i, d := range []mq.Delivery{first, receiveOne(t, c, 5*time.Second), receiveOne(t, c, 5*time.Second)} {
		if err := d.Reject(); err != nil {
			t.Errorf("Reject of message %d = %v", i, err)
		}
	}
	for i := range messages {
		d, ok := tryReceive(t, dead, 5*time.Second)
		if !ok {
			t.Fatalf("the dead-letter topic has %d of the %d messages", i, messages)
		}
		if err := d.Ack(); err != nil {
			t.Errorf("Ack of a copy = %v", err)
		}
	}
	if n := b.DeadLettered(); n != messages {
		t.Errorf("DeadLettered = %d, want %d", n, messages)
	}
}

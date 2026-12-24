package rabbitmq_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
)

// TestAHandleClosedInsideAPublishWaitsForItsFrames: the client library writes a
// publish as several frames, and its cancel and its close go between them. The
// broker answers that with a 505, which ended the connection under every
// publisher and consumer of the client. A close now waits for the write.
func TestAHandleClosedInsideAPublishWaitsForItsFrames(t *testing.T) {
	for _, tc := range []struct {
		name string
		// start has a publish begin on the handle's channel, which channel
		// finds, and returns the handle's close.
		channel func(*testing.T, *rabbitfake.Broker) *rabbitfake.ChannelHandle
		start   func(*testing.T, *rabbitfake.Broker, *mq.ConsumerHandle, *mq.PublisherHandle) func() error
	}{
		{"a consumer moving an undecodable delivery", consumerChannel, func(t *testing.T, broker *rabbitfake.Broker, cons *mq.ConsumerHandle, _ *mq.PublisherHandle) func() error {
			if _, err := broker.Publish("", "orders.workers", unmappable); err != nil {
				t.Fatal(err)
			}
			return cons.Close
		}},
		{"a consumer in a delayed nack", consumerChannel, func(t *testing.T, _ *rabbitfake.Broker, cons *mq.ConsumerHandle, pub *mq.PublisherHandle) func() error {
			publishGood(t, pub, "later")
			d := receiveOne(t, cons)
			go func() { _ = d.Nack(mq.NackDelay(time.Second)) }()
			return cons.Close
		}},
		{"a publisher", publisherChannel, func(_ *testing.T, _ *rabbitfake.Broker, _ *mq.ConsumerHandle, pub *mq.PublisherHandle) func() error {
			go func() { _ = pub.Publish(context.Background(), &mq.Message{Body: []byte("last")}) }()
			return pub.Close
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker, cl := openFake(t, declaring)
			cons, pub := startedEnvelopeConsumer(t, cl)
			reached, release := tc.channel(t, broker).SplitNextPublish()
			defer release()
			closeIt := tc.start(t, broker, cons, pub)
			select {
			case <-reached:
			case <-time.After(5 * time.Second):
				t.Fatal("no publish began")
			}
			conn := broker.LastConnection()
			closed := make(chan error, 1)
			go func() { closed <- closeIt() }()
			select {
			case err := <-closed:
				t.Errorf("the close returned %v inside the publish", err)
			case <-time.After(50 * time.Millisecond):
			}
			release()
			if err := receiveWithinBound(t, closed); err != nil {
				t.Errorf("Close: %v", err)
			}
			if conn.IsClosed() {
				t.Error("the close ended the client's connection")
			}
		})
	}
}

// TestARetiredChannelWaitsForTheNackInIt is the close the driver makes itself: the
// broker cancels a consumer whose delivery outlived the consumer timeout, and
// the source closes that channel while the handler's delayed nack is being
// written on it. A consumer's own Close waits for its settlements and never
// meets one.
func TestARetiredChannelWaitsForTheNackInIt(t *testing.T) {
	broker, cl := openFake(t, declaring)
	cons, pub := startedEnvelopeConsumer(t, cl)
	publishGood(t, pub, "later")
	d := receiveOne(t, cons)
	ch := consumerChannel(t, broker)
	reached, release := ch.SplitNextPublish()
	defer release()
	nacked := make(chan error, 1)
	go func() { nacked <- d.Nack(mq.NackDelay(time.Second)) }()
	<-reached
	conn := broker.LastConnection()
	if !ch.CancelConsumer(ch.Consumers()[0]) {
		t.Fatal("there was no consumer to cancel")
	}
	// The source has given the channel up, and its close is next.
	time.Sleep(50 * time.Millisecond)
	if conn.IsClosed() {
		t.Error("the close of the cancelled consumer's channel ended the client's connection")
	}
	release()
	_ = receiveWithinBound(t, nacked)
	waitFor(t, 5*time.Second, ch.IsClosed)
	if conn.IsClosed() {
		t.Error("the client's connection ended")
	}
}

// receiveWithinBound is what c answers within five seconds.
func receiveWithinBound(t *testing.T, c <-chan error) error {
	t.Helper()
	select {
	case err := <-c:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("the close did not return within 5 s")
		return nil
	}
}

// TestAPublisherClosedWithConfirmsToComeReadsThem: the library hands each confirm
// over from the connection's reader, and waits for somebody to take it. A
// publisher's loop stopped reading as its close began, so confirms arriving
// before the channel had closed held the reader, and every channel of the client
// and the close itself waited five seconds for each one past the buffer.
func TestAPublisherClosedWithConfirmsToComeReadsThem(t *testing.T) {
	// The library gives a notification nobody takes up after 5 s.
	broker, cl := openFakeWith(t, rabbitfake.Config{NotifyTimeout: time.Second}, declaring)
	_, pub := startedEnvelopeConsumer(t, cl)
	ch := publisherChannel(t, broker)
	before := ch.Published()
	ch.SetConfirmScript(rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual})
	const n = 16
	for range n {
		go func() { _ = pub.Publish(context.Background(), &mq.Message{Body: []byte("unconfirmed")}) }()
	}
	waitFor(t, 5*time.Second, func() bool { return len(ch.PendingConfirms()) == n })
	// One more publish, stopped between its frames, keeps the close from
	// closing the channel until the confirms are on their way.
	reached, release := ch.SplitNextPublish()
	defer release()
	go func() { _ = pub.Publish(context.Background(), &mq.Message{Body: []byte("last")}) }()
	<-reached
	closed := make(chan error, 1)
	go func() { closed <- pub.Close() }()
	waitFor(t, 5*time.Second, func() bool { return rq.ClosingSinksForTest(backendOf(t, cl)) == 1 })
	acked := make(chan struct{})
	go func() {
		defer close(acked)
		ch.AckPublicationsThrough(before + n)
	}()
	// The reader is at the confirms, or through them.
	select {
	case <-acked:
	case <-time.After(100 * time.Millisecond):
	}
	release()
	if err := receiveWithinBound(t, closed); err != nil {
		t.Errorf("Close: %v", err)
	}
	<-acked
}

// TestClosingAHandleUnderWritesKeepsTheConnectionOnABroker closes consumers and
// publishers while other goroutines write on their channels: moves of
// undecodable deliveries, delayed nacks, acknowledgements and publications. The
// client library writes a publish as several frames, and a cancel or a close
// between them, or a frame after the close, is a connection exception, 505 or
// 504, that took every publisher and consumer of the client down. On RabbitMQ
// 4.3.5 about four in five closes did so under moves on a classic queue.
func TestClosingAHandleUnderWritesKeepsTheConnectionOnABroker(t *testing.T) {
	const rounds, prefetch = 25, 64
	var round atomic.Int64
	good := func(n int) func(*testing.T, *mq.PublisherHandle, *amqp.Channel, string) {
		return func(t *testing.T, pub *mq.PublisherHandle, _ *amqp.Channel, _ string) {
			for range n {
				publishGood(t, pub, "good")
			}
		}
	}
	// received takes every delivery and hands it to settle on a goroutine of
	// its own, then closes the consumer under them.
	received := func(settle func(d *mq.Delivery)) func(*testing.T, *mq.Client) {
		return func(t *testing.T, cl *mq.Client) {
			cons := consumeOnWith(t, cl, "orders", "workers", func(c *mq.ConsumerConfig) {
				c.Metadata, c.Prefetch = mq.MetadataPortableEnvelope, prefetch
			})
			var wg sync.WaitGroup
			for n := 0; n < prefetch; {
				ctx, cancel := contextWithTimeout(t, 5*time.Second)
				ds := make([]mq.Delivery, prefetch)
				got, err := cons.Receive(ctx, ds)
				cancel()
				if err != nil {
					t.Fatal(err)
				}
				n += got
				for i := range got {
					wg.Go(func() { settle(&ds[i]) })
				}
			}
			// Into the writes, at another point of them each time.
			time.Sleep(time.Duration(round.Add(1)%20) * 200 * time.Microsecond)
			_ = cons.Close()
			wg.Wait()
		}
	}
	for _, tc := range []struct {
		name  string
		fill  func(*testing.T, *mq.PublisherHandle, *amqp.Channel, string)
		close func(*testing.T, *mq.Client)
	}{
		{"moves", func(t *testing.T, _ *mq.PublisherHandle, raw *amqp.Channel, queue string) {
			// More than the consumer has moved by its close: only the first
			// move of a message goes out as soon as the message is there.
			for range 32 * prefetch {
				if err := raw.PublishWithContext(t.Context(), "", queue, false, false, unmappable); err != nil {
					t.Fatal(err)
				}
			}
		}, func(t *testing.T, cl *mq.Client) {
			cons := consumeOnWith(t, cl, "orders", "workers", func(c *mq.ConsumerConfig) {
				c.Metadata, c.Prefetch = mq.MetadataPortableEnvelope, prefetch
			})
			ctx, cancel := contextWithTimeout(t, 50*time.Millisecond)
			_, _ = cons.Receive(ctx, make([]mq.Delivery, 1))
			cancel()
			_ = cons.Close()
		}},
		{"delayed nacks", good(prefetch), received(func(d *mq.Delivery) { _ = d.Nack(mq.NackDelay(time.Second)) })},
		{"acknowledgements", good(prefetch), received(func(d *mq.Delivery) { _ = d.Ack() })},
		{"publications", good(0), func(t *testing.T, cl *mq.Client) {
			pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: mq.MetadataPortableEnvelope})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			var wg sync.WaitGroup
			for range 16 {
				wg.Go(func() {
					for ctx.Err() == nil && pub.Publish(ctx, &mq.Message{Body: []byte("good")}) == nil {
					}
				})
			}
			time.Sleep(10 * time.Millisecond)
			_ = pub.Close()
			cancel()
			wg.Wait()
		}},
	} {
		for _, kind := range []rq.QueueType{rq.QueueClassic, rq.QueueQuorum} {
			t.Run(tc.name+"/"+kind.String(), func(t *testing.T) {
				cfg := brokerConfig(t)
				cfg.QueueType = kind
				cl, b := openSubscription(t, cfg, true)
				names, err := b.Names("orders", "workers")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { dropSubscription(t, cfg, names) })
				if err := consumeOn(t, cl, "orders", "workers").Close(); err != nil {
					t.Fatal(err)
				}
				pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: mq.MetadataPortableEnvelope})
				if err != nil {
					t.Fatal(err)
				}
				raw := rawChannel(t, cfg)
				lost := 0
				for range rounds {
					if _, err := raw.QueuePurge(names.Queue, false); err != nil {
						t.Fatal(err)
					}
					tc.fill(t, pub, raw, names.Queue)
					// A client of its own, which this round's close may end.
					ccl, cb := openSubscription(t, cfg, true)
					conn := cb.Conn()
					tc.close(t, ccl)
					// The broker's answer to a stray frame follows the close.
					if err := cb.Ping(t.Context()); err != nil || conn.IsClosed() || cb.Conn() != conn {
						lost++
					}
					_ = ccl.Close()
				}
				if lost != 0 {
					t.Errorf("%d of %d closes ended the client's connection", lost, rounds)
				}
			})
		}
	}
}

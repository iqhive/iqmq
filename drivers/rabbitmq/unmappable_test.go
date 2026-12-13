package rabbitmq_test

import (
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
	"github.com/iqhive/iqmq/dsn"
)

// TestUnmappableDeliveriesDoNotStopTheConsumer is the consumer that stopped
// for good.
//
// With no dead-letter route a delivery the consumer cannot map used to be left
// unsettled, and each one holds a `basic.qos` slot, so `prefetch` of them
// stopped the consumer: the message behind them never arrived. They are now
// parked at the tail of the queue, which frees the slot, and none of them is
// destroyed on the way.
func TestUnmappableDeliveriesDoNotStopTheConsumer(t *testing.T) {
	broker, client := openFake(t, func(c *rq.Config) { c.Declare = true })
	const prefetch = 2
	// An enveloping consumer, so that a plain body is a delivery it cannot
	// map; and an enveloping publisher, so that it has something it can.
	cons := consumeOnWith(t, client, "orders", "workers", func(c *mq.ConsumerConfig) {
		c.Metadata = mq.MetadataPortableEnvelope
		c.Prefetch = prefetch
	})
	pub, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: mq.MetadataPortableEnvelope})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pub.Close() })
	// The consumer is attached by its first receive, so one mappable message
	// goes first to get the queue declared and consumed from.
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("first")}); err != nil {
		t.Fatal(err)
	}
	if d := receiveOne(t, cons); d.Ack() != nil {
		t.Fatal("acknowledging the first delivery failed")
	}
	for range prefetch + 1 {
		if _, err := broker.Publish("", "orders.workers", amqp.Publishing{Body: []byte("not an envelope")}); err != nil {
			t.Fatal(err)
		}
	}
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("after")}); err != nil {
		t.Fatal(err)
	}
	d := receiveOne(t, cons)
	if string(d.Body) != "after" {
		t.Fatalf("the delivery behind the unmappable ones is %q, want %q", d.Body, "after")
	}
	if err := d.Ack(); err != nil {
		t.Fatal(err)
	}
	if got := broker.Dropped(); len(got) != 0 {
		t.Fatalf("the broker dropped %d message(s): an unmappable delivery with no dead-letter route must not be destroyed", len(got))
	}
	if got := broker.DeadLettered(); len(got) != 0 {
		t.Fatalf("the broker dead-lettered %d message(s) with no dead-letter route configured", len(got))
	}
}

// unmappable is a delivery an enveloping consumer cannot map.
var unmappable = amqp.Publishing{Body: []byte("not an envelope")}

// startedEnvelopeConsumer is an enveloping consumer of orders.workers with a
// prefetch of one that has received and settled a first message, so that its
// queue is declared and consumed from, and a publisher for its topic.
func startedEnvelopeConsumer(t *testing.T, cl *mq.Client) (*mq.ConsumerHandle, *mq.PublisherHandle) {
	t.Helper()
	cons := consumeOnWith(t, cl, "orders", "workers", func(c *mq.ConsumerConfig) {
		c.Metadata = mq.MetadataPortableEnvelope
		c.Prefetch = 1
	})
	pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: mq.MetadataPortableEnvelope})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pub.Close() })
	publishGood(t, pub, "first")
	receiveGood(t, cons, "first")
	return cons, pub
}

func publishGood(t *testing.T, pub *mq.PublisherHandle, body string) {
	t.Helper()
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte(body)}); err != nil {
		t.Fatal(err)
	}
}

// receiveGood receives one message, which is body, and acknowledges it.
func receiveGood(t *testing.T, cons *mq.ConsumerHandle, body string) {
	t.Helper()
	d := receiveOne(t, cons)
	if string(d.Body) != body {
		t.Fatalf("received %q, want %q", d.Body, body)
	}
	if err := d.Ack(); err != nil {
		t.Fatal(err)
	}
}

// TestAMoveTheBrokerRefusesDoesNotStopTheConsumer: an unmappable delivery is
// moved to the tail of its queue, and a move that failed left it unsettled in
// the consumer's only prefetch slot, so the message behind it never arrived. A
// queue at its length nacks the copy, and the move is tried 20 times before the
// delivery is rejected and counted.
func TestAMoveTheBrokerRefusesDoesNotStopTheConsumer(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refused int
		dropped int
	}{
		{"until the queue has room", 19, 0},
		{"for good", 20, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker, cl := openFake(t, declaring)
			cons, pub := startedEnvelopeConsumer(t, cl)
			consumerChannel(t, broker).NackNextPublishes(tc.refused)
			if _, err := broker.Publish("", "orders.workers", unmappable); err != nil {
				t.Fatal(err)
			}
			publishGood(t, pub, "after")
			receiveGood(t, cons, "after")
			if got := backendOf(t, cl).MovesAbandoned(); got != uint64(tc.dropped) {
				t.Errorf("%d move(s) abandoned, want %d", got, tc.dropped)
			}
			rejected := 0
			for _, d := range broker.Dropped() {
				if d.Reason == rabbitfake.DropRejected {
					rejected++
				}
			}
			if rejected != tc.dropped {
				t.Errorf("the broker dropped %d rejected message(s), want %d: %v", rejected, tc.dropped, broker.Dropped())
			}
		})
	}
}

// accessRefused is RabbitMQ's answer to a user with no write permission on the
// default exchange, and tooLarge its answer to a message over max_message_size.
var (
	accessRefused = &amqp.Error{
		Code:   amqp.AccessRefused,
		Reason: "ACCESS_REFUSED - access to exchange 'amq.default' in vhost '/' refused for user 'reader'",
	}
	tooLarge = &amqp.Error{
		Code:   amqp.PreconditionFailed,
		Reason: "PRECONDITION_FAILED - message size 20 is larger than configured max size 10",
	}
)

// rejections is the bodies of the messages the broker dropped because the
// client rejected them.
func rejections(broker *rabbitfake.Broker) []string {
	var out []string
	dropped := broker.Dropped()
	for i := range dropped {
		if dropped[i].Reason == rabbitfake.DropRejected {
			out = append(out, string(dropped[i].Message.Body))
		}
	}
	return out
}

// TestAMoveThatClosesTheChannelDoesNotStopTheConsumer: a user that may not
// publish to the default exchange has the channel closed over the move, and the
// original came back on the next channel to be moved again, for ever. Each
// delivery now costs the consumer its channel once at most, and once the broker
// has refused the user, not at all.
func TestAMoveThatClosesTheChannelDoesNotStopTheConsumer(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal *amqp.Error
		repairs uint64
	}{
		{"a user that may not publish", accessRefused, 1},
		{"another exception", tooLarge, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker, cl := openFake(t, declaring)
			cons, pub := startedEnvelopeConsumer(t, cl)
			b := backendOf(t, cl)
			broker.RefusePublications(func(amqp.Publishing) *amqp.Error { return tc.refusal })
			for range 2 {
				if _, err := broker.Publish("", "orders.workers", unmappable); err != nil {
					t.Fatal(err)
				}
			}
			publishGood(t, pub, "after")
			receiveGood(t, cons, "after")
			if got := b.MovesAbandoned(); got != 2 {
				t.Errorf("%d move(s) abandoned, want both unmappable deliveries", got)
			}
			if got := rq.ChannelRepairsForTest(b); got != tc.repairs {
				t.Errorf("the consumer lost its channel %d times, want %d", got, tc.repairs)
			}
		})
	}
}

// TestARefusalThatPassesDropsNothing: a 403 can be an external auth backend that
// failed for a moment. One shorter than the 20 tries drops nothing, and after
// one that was longer the first move that succeeds ends the caution.
func TestARefusalThatPassesDropsNothing(t *testing.T) {
	broker, cl := openFake(t, declaring)
	cons, pub := startedEnvelopeConsumer(t, cl)
	b := backendOf(t, cl)
	var asked atomic.Int64
	refuse := func(n int64) {
		asked.Store(0)
		broker.RefusePublications(func(amqp.Publishing) *amqp.Error {
			if asked.Add(1) > n {
				return nil
			}
			return accessRefused
		})
	}
	// One on the consume channel and 19 alone.
	refuse(20)
	if _, err := broker.Publish("", "orders.workers", unmappable); err != nil {
		t.Fatal(err)
	}
	publishGood(t, pub, "after")
	receiveGood(t, cons, "after")
	if got := b.MovesAbandoned(); got != 0 {
		t.Fatalf("%d move(s) abandoned after 19 refusals of the delivery on its own, want none", got)
	}
	// Long enough to give the delivery up, and no longer.
	refuse(21)
	waitFor(t, 10*time.Second, func() bool { return b.MovesAbandoned() == 1 })
	repairs := rq.ChannelRepairsForTest(b)
	for i := range 3 {
		if _, err := broker.Publish("", "orders.workers", unmappable); err != nil {
			t.Fatal(err)
		}
		body := "again " + strconv.Itoa(i)
		publishGood(t, pub, body)
		receiveGood(t, cons, body)
	}
	if got, again := b.MovesAbandoned(), rq.ChannelRepairsForTest(b); got != 1 || again != repairs {
		t.Errorf("%d move(s) abandoned and %d more channel(s) lost once the user could publish again, want 1 and none",
			got, again-repairs)
	}
}

// TestAForeignChannelExceptionDropsNoMove: 64 moves in flight, and the broker
// closes the consume channel for an acknowledgement timeout. That refuses none
// of them, and all 64 messages are kept.
func TestAForeignChannelExceptionDropsNoMove(t *testing.T) {
	broker, cl := openFake(t, declaring)
	cons, pub := wideEnvelopeConsumer(t, cl)
	const n = 64
	for range 3 {
		ch := consumerChannel(t, broker)
		ch.SetConfirmScript(rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual})
		for i := range n {
			if _, err := broker.Publish("", "orders.workers", amqp.Publishing{Body: []byte("poison " + strconv.Itoa(i))}); err != nil {
				t.Fatal(err)
			}
		}
		waitFor(t, 5*time.Second, func() bool { return len(ch.PendingConfirms()) >= n/2 })
		ch.CloseWith(&amqp.Error{
			Code:   amqp.PreconditionFailed,
			Reason: "PRECONDITION_FAILED - delivery acknowledgement on channel 1 timed out",
		})
		waitFor(t, 5*time.Second, func() bool { return ch.IsClosed() && consumerTags(broker) == 1 })
	}
	publishGood(t, pub, "after")
	receiveGood(t, cons, "after")
	_ = cl.Close()
	if got := rejections(broker); len(got) != 0 {
		t.Errorf("rejected %q for an exception no move caused", got)
	}
	if got := len(distinctReady(broker)); got != n {
		t.Errorf("%d of %d messages left", got, n)
	}
}

// wideEnvelopeConsumer is [startedEnvelopeConsumer] with a prefetch of 64, so
// that many moves are in flight at once.
func wideEnvelopeConsumer(t *testing.T, cl *mq.Client) (*mq.ConsumerHandle, *mq.PublisherHandle) {
	t.Helper()
	cons := consumeOnWith(t, cl, "orders", "workers", func(c *mq.ConsumerConfig) {
		c.Metadata = mq.MetadataPortableEnvelope
		c.Prefetch = 64
	})
	pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: mq.MetadataPortableEnvelope})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pub.Close() })
	publishGood(t, pub, "first")
	receiveGood(t, cons, "first")
	return cons, pub
}

// distinctReady is the bodies waiting in orders.workers. A move cut short can
// leave a message there twice.
func distinctReady(broker *rabbitfake.Broker) map[string]bool {
	out := map[string]bool{}
	ready := broker.Ready("orders.workers")
	for i := range ready {
		out[string(ready[i].Body)] = true
	}
	return out
}

// TestOnlyTheRefusedMessageIsRejected: one message whose copy the broker refuses,
// among 60 other unmappable ones whose moves are in flight with it and go round
// after it. The refusal closes the channel they share, and names none of them.
// The refused one is rejected, and no other.
func TestOnlyTheRefusedMessageIsRejected(t *testing.T) {
	for _, at := range []int{0, 1, 40} {
		t.Run("behind "+strconv.Itoa(at), func(t *testing.T) {
			broker, cl := openFake(t, declaring)
			cons, pub := wideEnvelopeConsumer(t, cl)
			broker.RefusePublications(func(m amqp.Publishing) *amqp.Error {
				if string(m.Body) == "refused" {
					return tooLarge
				}
				return nil
			})
			const others = 60
			for i := range others {
				if i == at {
					if _, err := broker.Publish("", "orders.workers", amqp.Publishing{Body: []byte("refused")}); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := broker.Publish("", "orders.workers", amqp.Publishing{Body: []byte("other " + strconv.Itoa(i))}); err != nil {
					t.Fatal(err)
				}
			}
			b := backendOf(t, cl)
			waitFor(t, 20*time.Second, func() bool { return b.MovesAbandoned() > 0 })
			publishGood(t, pub, "after")
			receiveGood(t, cons, "after")
			if got := rq.ChannelRepairsForTest(b); got > 1 {
				t.Errorf("the consumer lost its channel %d times to one message, want once", got)
			}
			_ = cl.Close()
			if got := rejections(broker); len(got) != 1 || got[0] != "refused" {
				t.Errorf("rejected %q, want the refused message alone", got)
			}
			if got := distinctReady(broker); len(got) != others || got["refused"] {
				t.Errorf("%d of the %d other messages left", len(got), others)
			}
		})
	}
}

// TestACloseDuringTheLastTryRejectsNothing: the consumer closes while the
// broker's answer to the 20th copy is awaited. The copy may be stored, or not,
// so the original goes back to the queue.
func TestACloseDuringTheLastTryRejectsNothing(t *testing.T) {
	broker, cl := openFake(t, declaring)
	cons, _ := startedEnvelopeConsumer(t, cl)
	ch := consumerChannel(t, broker)
	ch.SetConfirmScript(rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual})
	if _, err := broker.Publish("", "orders.workers", unmappable); err != nil {
		t.Fatal(err)
	}
	for try := range 20 {
		waitFor(t, 5*time.Second, func() bool { return len(ch.PendingConfirms()) == 1 })
		if try < 19 {
			ch.NackPublication(ch.PendingConfirms()[0])
		}
	}
	if err := cons.Close(); err != nil {
		t.Fatal(err)
	}
	if got, n := rejections(broker), backendOf(t, cl).MovesAbandoned(); len(got) != 0 || n != 0 {
		t.Errorf("the close rejected %q and counted %d, want the original back in its queue", got, n)
	}
	if !distinctReady(broker)[string(unmappable.Body)] {
		t.Error("the message is not in its queue")
	}
}

// TestARefusedMoveDoesNotStopTheConsumerOnABroker is both refusals on RabbitMQ,
// with three good messages behind the unmappable one and a prefetch of one: a
// queue over its length, and a user with read permission alone. The full queue
// stopped the consumer with Health reporting Ready, and the reader's consumer
// reopened its channel about 600 times a second on a classic queue.
//
// IQMQ_RABBITMQ_ADDR is the broker and IQMQ_RABBITMQ_CONTAINER its container.
func TestARefusedMoveDoesNotStopTheConsumerOnABroker(t *testing.T) {
	container := os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if container == "" {
		t.Skip("set IQMQ_RABBITMQ_ADDR and IQMQ_RABBITMQ_CONTAINER to run this against RabbitMQ")
	}
	rabbitmqctl := func(args ...string) error {
		return exec.Command("docker", append([]string{"exec", container, "rabbitmqctl"}, args...)...).Run()
	}
	const reader = "iqmq-move-reader"
	_ = rabbitmqctl("add_user", reader, reader)
	t.Cleanup(func() { _ = rabbitmqctl("delete_user", reader) })
	if err := rabbitmqctl("set_permissions", "-p", "/", reader, "", "", ".*"); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []rq.QueueType{rq.QueueQuorum, rq.QueueClassic} {
		for _, tc := range []string{"a full queue", "a user that may only read"} {
			t.Run(kind.String()+"/"+tc, func(t *testing.T) {
				cfg := brokerConfig(t)
				cfg.QueueType = kind
				cl, b := openSubscription(t, cfg, true)
				names, err := b.Names("orders", "workers")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					_ = rabbitmqctl("clear_policy", names.Queue)
					dropSubscription(t, cfg, names)
				})
				// The consumer declares the subscription's queue.
				if err := consumeOn(t, cl, "orders", "workers").Close(); err != nil {
					t.Fatal(err)
				}
				raw := rawChannel(t, cfg)
				if err := raw.PublishWithContext(t.Context(), "", names.Queue, false, false, unmappable); err != nil {
					t.Fatal(err)
				}
				depth := func(want int) {
					t.Helper()
					waitFor(t, 10*time.Second, func() bool {
						q, err := raw.QueueDeclarePassive(names.Queue, true, false, false, false, nil)
						return err == nil && q.Messages == want
					})
				}
				depth(1)
				pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: mq.MetadataPortableEnvelope})
				if err != nil {
					t.Fatal(err)
				}
				for range 3 {
					publishGood(t, pub, "good")
				}
				depth(4)
				if tc == "a full queue" {
					// The overflow rule goes on before the length does: a
					// policy that brings both can drop the head first.
					for _, n := range []string{"100", "2"} {
						if err := rabbitmqctl("set_policy", names.Queue, "^"+strings.ReplaceAll(names.Queue, ".", "\\.")+"$",
							`{"max-length":`+n+`,"overflow":"reject-publish"}`, "--apply-to", "queues"); err != nil {
							t.Fatal(err)
						}
						time.Sleep(500 * time.Millisecond)
					}
					depth(4)
				} else {
					cfg.Username, cfg.Password, cfg.Declare = reader, dsn.Secret(reader), false
				}
				cb, err := rq.OpenBackend(t.Context(), cfg)
				if err != nil {
					t.Fatal(err)
				}
				ccl := mq.NewClient(cb)
				t.Cleanup(func() { _ = ccl.Close() })
				cons := consumeOnWith(t, ccl, "orders", "workers", func(c *mq.ConsumerConfig) {
					c.Metadata = mq.MetadataPortableEnvelope
					c.Prefetch = 1
				})
				for range 3 {
					receiveGood(t, cons, "good")
				}
				if got, repairs := cb.MovesAbandoned(), rq.ChannelRepairsForTest(cb); got != 1 || repairs > 1 {
					t.Errorf("%d move(s) abandoned over %d channel repair(s), want 1 over at most 1", got, repairs)
				}
			})
		}
	}
}

// TestOnlyTheRefusedMessageIsRejectedOnABroker is
// [TestOnlyTheRefusedMessageIsRejected] on RabbitMQ, with a message over a
// max_message_size lowered since it was published, which RabbitMQ answers with a
// 406. The limit is the node's, and the test puts it back.
func TestOnlyTheRefusedMessageIsRejectedOnABroker(t *testing.T) {
	container := os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if container == "" {
		t.Skip("set IQMQ_RABBITMQ_ADDR and IQMQ_RABBITMQ_CONTAINER to run this against RabbitMQ")
	}
	eval := func(expr string) {
		t.Helper()
		if out, err := exec.Command("docker", "exec", container, "rabbitmqctl", "eval", expr).CombinedOutput(); err != nil {
			t.Fatalf("rabbitmqctl eval %s: %v\n%s", expr, err, out)
		}
	}
	const standard = "persistent_term:put(max_message_size, 16777216)."
	for _, kind := range []rq.QueueType{rq.QueueQuorum, rq.QueueClassic} {
		for _, at := range []int{0, 1, 40} {
			t.Run(kind.String()+"/behind "+strconv.Itoa(at), func(t *testing.T) {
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
				raw := rawChannel(t, cfg)
				put := func(body []byte) {
					t.Helper()
					if err := raw.PublishWithContext(t.Context(), "", names.Queue, false, false, amqp.Publishing{Body: body}); err != nil {
						t.Fatal(err)
					}
				}
				const others = 60
				for i := range others {
					if i == at {
						put(make([]byte, 1<<20+1))
					}
					put([]byte("other " + strconv.Itoa(i)))
				}
				waitFor(t, 10*time.Second, func() bool {
					q, err := raw.QueueDeclarePassive(names.Queue, true, false, false, false, nil)
					return err == nil && q.Messages == others+1
				})
				eval("persistent_term:put(max_message_size, 1048576).")
				defer eval(standard)
				cb, err := rq.OpenBackend(t.Context(), cfg)
				if err != nil {
					t.Fatal(err)
				}
				ccl := mq.NewClient(cb)
				t.Cleanup(func() { _ = ccl.Close() })
				cons := consumeOnWith(t, ccl, "orders", "workers", func(c *mq.ConsumerConfig) {
					c.Metadata = mq.MetadataPortableEnvelope
					c.Prefetch = 64
				})
				ctx, cancel := contextWithTimeout(t, 30*time.Second)
				defer cancel()
				go func() {
					_, _ = cons.Receive(ctx, make([]mq.Delivery, 1))
				}()
				waitFor(t, 25*time.Second, func() bool { return cb.MovesAbandoned() > 0 })
				if got := rq.ChannelRepairsForTest(cb); got > 1 {
					t.Errorf("the consumer lost its channel %d times to one message, want once", got)
				}
				// The others go on round, and none of them is given up.
				time.Sleep(200 * time.Millisecond)
				// Its error is not this test's: closing a consumer while its
				// moves go round can end the connection with a 504 or a 505.
				_ = ccl.Close()
				if got := cb.MovesAbandoned(); got != 1 {
					t.Errorf("%d move(s) abandoned, want the refused one alone", got)
				}
				left := map[string]bool{}
				waitFor(t, 10*time.Second, func() bool {
					m, ok, err := raw.Get(names.Queue, true)
					if err != nil {
						t.Fatal(err)
					}
					if ok {
						left[string(m.Body[:min(len(m.Body), 16)])] = true
					}
					return len(left) == others && !ok
				})
			})
		}
	}
}

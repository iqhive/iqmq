package rabbitmq_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
)

// alwaysFailing runs cons with a handler that fails every delivery and no wait
// between attempts, and returns the Attempt of each. It stops the run itself
// after so many deliveries that MaxAttempts is plainly not bounding them.
func alwaysFailing(t *testing.T, cons *mq.ConsumerHandle, maxAttempts int) []int {
	t.Helper()
	const unbounded = 40
	ctx, cancel := contextWithTimeout(t, 30*time.Second)
	defer cancel()
	var attempts []int
	err := cons.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		if attempts = append(attempts, d.Attempt); len(attempts) == unbounded {
			cancel()
		}
		return errors.New("the handler fails every time")
	}), mq.WithMaxAttempts(maxAttempts), mq.WithRetryBackoff(mq.ConstantBackoff(0)))
	if poison := (*mq.PoisonError)(nil); !errors.As(err, &poison) && len(attempts) < unbounded {
		t.Fatalf("Run returned %v after attempts %v, want the message given up as poison", err, attempts)
	}
	return attempts
}

// TestAForeignCountHeaderDoesNotSetTheAttempt runs a handler that always fails
// over a message that arrives with both of the broker's count headers set, as
// a native producer or a shovel leaves them, on a broker of each rule.
//
// The attempt was one more than the larger of the two headers, on every
// delivery. So Run gave a message published with 99 up after one failure, and
// one published with 4294967295 never: its Attempt wrapped to 0, which says
// that the broker does not count.
func TestAForeignCountHeaderDoesNotSetTheAttempt(t *testing.T) {
	for _, version := range []string{"3.13.7", "4.2.9", "4.3.5"} {
		for name, foreign := range map[string]any{
			"99": int64(99), "4294967295": int64(math.MaxUint32), "a decimal string": "7",
		} {
			t.Run(version+"/"+name, func(t *testing.T) {
				broker, client := openFakeWith(t, rabbitfake.Config{Version: version}, declaring)
				cons := consumeOn(t, client, "orders", "workers")
				names, err := backendOf(t, client).Names("orders", "workers")
				if err != nil {
					t.Fatalf("naming the subscription: %v", err)
				}
				if _, err := broker.Publish("", names.Queue, amqp.Publishing{
					Headers: amqp.Table{rq.DeliveryCountHeader: foreign, rq.AcquiredCountHeader: foreign},
					Body:    []byte("moved here by a shovel"),
				}); err != nil {
					t.Fatalf("publishing as the shovel: %v", err)
				}
				if got, want := alwaysFailing(t, cons, 3), []int{1, 2, 3}; !slices.Equal(got, want) {
					t.Fatalf("a message published with both count headers at %v was attempted as %v, want %v", foreign, got, want)
				}
			})
		}
	}
}

// TestAConsumersCloseIsNoFailedDelivery closes a consumer that a queue has sent
// more than it has received, with one message still held by its caller. From 4.3
// RabbitMQ counts what the channel's own close returns as failed deliveries, and
// drops a message with more than 20 of them.
func TestAConsumersCloseIsNoFailedDelivery(t *testing.T) {
	const messages = 8
	broker, client := openFakeWith(t, rabbitfake.Config{Version: "4.3.5"}, declaring)
	holding := func(c *mq.ConsumerConfig) { c.Prefetch = messages }
	cons := consumeOnWith(t, client, "orders", "workers", holding)
	pub := publishOn(t, client, "orders")
	for range messages {
		publishGood(t, pub, "b")
	}
	receiveOne(t, cons)
	waitFor(t, 5*time.Second, func() bool { return len(broker.InFlight()) == messages })
	if err := cons.Close(); err != nil {
		t.Fatal(err)
	}
	next := consumeOnWith(t, client, "orders", "workers", holding)
	for range messages {
		if failed, held := countedByTheBroker(t, receiveOne(t, next)); failed != nil || held != int64(1) {
			t.Errorf("a message the close returned has failed %v time(s) and been held %v, want never and once", failed, held)
		}
	}
}

// countedByTheBroker is how often RabbitMQ 4.3 says that d has failed and how
// often it has been held, nil for a header it did not send.
func countedByTheBroker(t *testing.T, d mq.Delivery) (failed, held any) {
	t.Helper()
	native, ok := d.Native().(*amqp.Delivery)
	if !ok {
		t.Fatalf("Native is a %T", d.Native())
	}
	return native.Headers[rq.DeliveryCountHeader], native.Headers[rq.AcquiredCountHeader]
}

// TestADeadLetterStartsAtTheFirstAttempt reads a dead letter from
// [rq.Config.DeadLetterTopic] whose deliveries in the first queue were counted:
// by the broker, as its consumers closed or the channel closed under it, and by
// the driver, as its consumer asked for it again later.
//
// RabbitMQ 4.0 and later mark such a letter redelivered and give its failed
// deliveries in the last queue as its count, and the driver's own count stays
// on the message. Its consumer therefore began at the attempt the last one gave
// up at, and gave it up after one failure.
func TestADeadLetterStartsAtTheFirstAttempt(t *testing.T) {
	closed := func(t *testing.T, _ *rabbitfake.Broker, client *mq.Client, cons *mq.ConsumerHandle, _ mq.Delivery) *mq.ConsumerHandle {
		if err := cons.Close(); err != nil {
			t.Fatalf("closing the consumer with its delivery unsettled: %v", err)
		}
		return consumeOn(t, client, "orders", "workers")
	}
	lost := func(_ *testing.T, broker *rabbitfake.Broker, _ *mq.Client, cons *mq.ConsumerHandle, _ mq.Delivery) *mq.ConsumerHandle {
		for _, ch := range broker.Channels() {
			if ch.Unacked() > 0 {
				ch.CloseWith(&amqp.Error{Code: amqp.PreconditionFailed, Reason: "PRECONDITION_FAILED - delivery acknowledgement on channel 1 timed out", Server: true})
			}
		}
		return cons
	}
	delayed := func(t *testing.T, broker *rabbitfake.Broker, _ *mq.Client, cons *mq.ConsumerHandle, d mq.Delivery) *mq.ConsumerHandle {
		if err := d.Nack(mq.NackDelay(100 * time.Millisecond)); err != nil {
			t.Fatalf("a delayed nack: %v", err)
		}
		broker.Sync()
		broker.Advance(time.Second)
		broker.Sync()
		return cons
	}
	for _, tc := range []struct {
		name string
		// retry returns the message to the first queue, so many times, and then
		// its consumer gives it up.
		times int
		retry func(*testing.T, *rabbitfake.Broker, *mq.Client, *mq.ConsumerHandle, mq.Delivery) *mq.ConsumerHandle
		want  map[string][]int
	}{
		{name: "given up at once", want: map[string][]int{
			"3.13.7": {1, 2, 3},
			// The one header these versions have says 1 on the first delivery
			// and on the second.
			"4.2.9": {1, 1, 3},
			"4.3.5": {1, 2, 3},
		}},
		{name: "after delayed nacks", times: 3, retry: delayed, want: map[string][]int{
			"3.13.7": {1, 2, 3}, "4.2.9": {1, 1, 3}, "4.3.5": {1, 2, 3},
		}},
		{name: "after consumers closed holding it", times: 3, retry: closed, want: map[string][]int{
			"3.13.7": {1, 2, 3}, "4.2.9": {1, 1, 3}, "4.3.5": {1, 2, 3},
		}},
		{name: "after more closes than the delivery limit", times: 21, retry: closed, want: map[string][]int{
			"3.13.7": {1, 2, 3}, "4.2.9": {1, 1, 3}, "4.3.5": {1, 2, 3},
		}},
		{name: "after its channel closed under it", times: 3, retry: lost, want: map[string][]int{
			"3.13.7": {1, 2, 3},
			// The three losses and the give-up, which nothing tells from four
			// returns to this queue.
			"4.2.9": {5},
			"4.3.5": {1, 2, 3},
		}},
		{name: "after more losses than the delivery limit", times: 21, retry: lost, want: map[string][]int{
			"3.13.7": {1, 2, 3},
			"4.2.9":  {1, 1, 3},
			// Its next return would destroy it, so it is given up while it is
			// there.
			"4.3.5": {22},
		}},
	} {
		for version, want := range tc.want {
			t.Run(tc.name+"/"+version, func(t *testing.T) {
				broker, client := openFakeWith(t, rabbitfake.Config{Version: version}, func(c *rq.Config) {
					c.Declare, c.DeadLetter, c.DeadLetterTopic = true, true, "dead"
				})
				dead := consumeOn(t, client, "dead", "reader")
				cons := consumeOn(t, client, "orders", "workers")
				if err := publishOn(t, client, "orders").Publish(t.Context(), &mq.Message{Body: []byte("b")}); err != nil {
					t.Fatalf("publishing: %v", err)
				}
				var d mq.Delivery
				for n := range tc.times + 1 {
					if d = receiveOne(t, cons); d.Attempt != n+1 {
						t.Fatalf("the first queue's delivery %d says Attempt %d", n+1, d.Attempt)
					}
					if n < tc.times {
						cons = tc.retry(t, broker, client, cons, d)
					}
				}
				if err := d.Nack(mq.NackDeadLetter()); err != nil {
					t.Fatalf("dead-lettering: %v", err)
				}
				if got := alwaysFailing(t, dead, 3); !slices.Equal(got, want) {
					t.Fatalf("the dead letter was attempted as %v, want %v", got, want)
				}
			})
		}
	}
}

// TestADelayedNackOfADeadLetterIsCounted is the count a dead letter keeps on
// every version: the one the driver carries across a delayed nack, which is
// how Run retries by default.
func TestADelayedNackOfADeadLetterIsCounted(t *testing.T) {
	for _, plugin := range []bool{false, true} {
		for _, version := range []string{"3.13.7", "4.2.9", "4.3.5"} {
			name := version + "/a delay queue"
			if plugin {
				name = version + "/the delayed-message plugin"
			}
			t.Run(name, func(t *testing.T) {
				broker, client := openFakeWith(t, rabbitfake.Config{Version: version, DelayedMessagePlugin: plugin}, func(c *rq.Config) {
					c.Declare, c.DeadLetter, c.DeadLetterTopic = true, true, "dead"
				})
				dead := consumeOn(t, client, "dead", "reader")
				cons := consumeOn(t, client, "orders", "workers")
				if err := publishOn(t, client, "orders").Publish(t.Context(), &mq.Message{Body: []byte("b")}); err != nil {
					t.Fatalf("publishing: %v", err)
				}
				d := receiveOne(t, cons)
				if err := d.Nack(mq.NackDeadLetter()); err != nil {
					t.Fatalf("dead-lettering: %v", err)
				}
				for want := range 4 {
					if d = receiveOne(t, dead); d.Attempt != want+1 {
						t.Fatalf("delivery %d of the dead letter says Attempt %d", want+1, d.Attempt)
					}
					if err := d.Nack(mq.NackDelay(100 * time.Millisecond)); err != nil {
						t.Fatalf("a delayed nack: %v", err)
					}
					broker.Sync()
					broker.Advance(time.Second)
					broker.Sync()
				}
			})
		}
	}
}

// TestTheCountIsReadAsTheConnectedNodeWritesIt upgrades the broker under a
// consumer, as a rolling upgrade of a cluster does when the client reconnects
// to a node that is on the new version. The node writes the counts, so the rule
// is the connection's: read by the version the client opened on, the nacks that
// 4.3 counts in the other header were not counted at all.
func TestTheCountIsReadAsTheConnectedNodeWritesIt(t *testing.T) {
	broker, client := openFakeWith(t, rabbitfake.Config{Version: "4.2.9"}, declaring)
	cons := consumeOn(t, client, "orders", "workers")
	if err := publishOn(t, client, "orders").Publish(t.Context(), &mq.Message{Body: []byte("b")}); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	d := receiveOne(t, cons)
	if err := d.Nack(mq.NackRequeue()); err != nil {
		t.Fatalf("nack: %v", err)
	}
	if d = receiveOne(t, cons); d.Attempt != 2 {
		t.Fatalf("on 4.2 the second delivery says Attempt %d, want 2", d.Attempt)
	}

	broker.SetServerVersion("RabbitMQ", "4.3.5")
	broker.Connection(0).CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "the node is being upgraded", Server: true, Recover: true})
	// The connection's close hands the message back, which is its second
	// return.
	for want := 3; want <= 6; want++ {
		if d = receiveOne(t, cons); d.Attempt != want {
			t.Fatalf("on 4.3 the delivery says Attempt %d, want %d", d.Attempt, want)
		}
		if err := d.Nack(mq.NackRequeue()); err != nil {
			t.Fatalf("nack: %v", err)
		}
	}
}

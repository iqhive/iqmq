package rabbitmq_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
	"github.com/iqhive/iqmq/internal/rabbit/delay"
)

// The Admin surface, driven against the fake broker.
//
// Every one of these ran against a container before it ran here, and none of
// them ran in `make ci` at all: the whole of admin.go was uncovered by the
// unit suite, so a refactor of it broke nothing that a pull request could see.
// The fake speaks the same channel operations the real broker does --
// ExchangeDeclare, QueueDeclarePassive, QueuePurge, QueueDelete -- so the
// topology calls are testable here and only the wire framing is not.

// adminOf is the admin surface of a client over a fresh fake broker.
func adminOf(t *testing.T, shape func(*rq.Config)) (*rabbitfake.Broker, *mq.Client, mq.Admin) {
	t.Helper()
	broker, client := openFake(t, shape)
	admin, err := client.Admin()
	if err != nil {
		t.Fatalf("Admin(): %v", err)
	}
	return broker, client, admin
}

// TestAdminIsRefusedEveryCreationWhenDeclareIsOff is the split, from the
// admin side: a deployment that turned declaration off did so for a reason,
// and the two CREATING calls are the ones that have to honour it.
//
// The inspecting and destroying calls are in the same test because the split
// is the claim: a driver that refused all seven would honour the setting
// nowhere useful, and one that refused none of them would ignore it.
func TestAdminIsRefusedEveryCreationWhenDeclareIsOff(t *testing.T) {
	t.Parallel()
	_, _, admin := adminOf(t, nil) // Declare defaults to off.
	ctx := t.Context()

	if err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: "orders"}); mq.CodeOf(err) != mq.CodeUnsupported {
		t.Errorf("EnsureTopic with Declare off is %v (code %v), want CodeUnsupported", err, mq.CodeOf(err))
	}
	spec := mq.SubscriptionSpec{Topic: "orders", Name: "workers"}
	if err := admin.EnsureSubscription(ctx, spec); mq.CodeOf(err) != mq.CodeUnsupported {
		t.Errorf("EnsureSubscription with Declare off is %v (code %v), want CodeUnsupported", err, mq.CodeOf(err))
	}

	// The destroying and inspecting calls are still allowed: they are not
	// what the setting is about. They may fail because nothing was declared,
	// but they may not fail with Unsupported.
	if err := admin.DeleteTopic(ctx, "orders"); mq.CodeOf(err) == mq.CodeUnsupported {
		t.Errorf("DeleteTopic with Declare off answered Unsupported (%v); the setting governs creation only", err)
	}
	if err := admin.DeleteSubscription(ctx, "orders", "workers"); mq.CodeOf(err) == mq.CodeUnsupported {
		t.Errorf("DeleteSubscription with Declare off answered Unsupported (%v); the setting governs creation only", err)
	}
}

// TestAdminCreatesTheTopologyItIsAskedFor is the positive half: with Declare
// on, the two Ensure calls put an exchange and a queue on the broker.
//
// It asserts on the BROKER's state rather than on a nil error, because an
// EnsureTopic that returns nil and declares nothing is the failure this test
// exists to catch.
func TestAdminCreatesTheTopologyItIsAskedFor(t *testing.T) {
	t.Parallel()
	broker, _, admin := adminOf(t, declaring)
	ctx := t.Context()

	if err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: "orders"}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	if got := len(broker.Exchanges()); got == 0 {
		t.Fatal("EnsureTopic returned nil and the broker has no exchange; the call declared nothing")
	}

	if err := admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "orders", Name: "workers"}); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	if len(broker.Queues()) == 0 {
		t.Fatalf("EnsureSubscription returned nil and the broker has no queue; declared: %v", queueNames(broker))
	}

	// Both are idempotent: the conformance kit calls them on every run and a
	// second call against existing topology is not a conflict.
	if err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: "orders"}); err != nil {
		t.Errorf("EnsureTopic a second time: %v; the call is not idempotent", err)
	}
	if err := admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "orders", Name: "workers"}); err != nil {
		t.Errorf("EnsureSubscription a second time: %v; the call is not idempotent", err)
	}
}

// TestEveryAdminCallRefusesAWildcard is the refusal behind
// FeatureWildcardSubscribe being unsupported.
//
// A topic maps to its own exchange here, so a pattern over topic names would
// have to span exchanges. Every call that takes a name is in the table
// because the refusal lives in `names` and a call that forgot to route
// through it would accept a pattern and then create a queue literally named
// `orders.*`.
func TestEveryAdminCallRefusesAWildcard(t *testing.T) {
	t.Parallel()
	_, _, admin := adminOf(t, declaring)
	ctx := t.Context()

	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"EnsureTopic", func() error { return admin.EnsureTopic(ctx, mq.TopicSpec{Name: "orders.*"}) }},
		{"EnsureSubscription", func() error {
			return admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "orders.#", Name: "workers"})
		}},
		{"DeleteTopic", func() error { return admin.DeleteTopic(ctx, "orders.*") }},
		{"DeleteSubscription", func() error { return admin.DeleteSubscription(ctx, "orders.*", "workers") }},
		{"Purge", func() error { return admin.Purge(ctx, "orders.#", "workers") }},
		{"Stats", func() error { _, err := admin.Stats(ctx, "orders.*", "workers"); return err }},
	} {
		if got := mq.CodeOf(tc.call()); got != mq.CodeUnsupported {
			t.Errorf("%s with a wildcard topic answered code %v, want CodeUnsupported", tc.name, got)
		}
	}
}

// TestPurgeDiscardsWhatNobodyConsumed is Purge, measured through
// Stats rather than through the return: a purge that reports success and
// leaves the queue full is the failure worth catching.
func TestPurgeDiscardsWhatNobodyConsumed(t *testing.T) {
	t.Parallel()
	_, client, admin := adminOf(t, declaring)
	ctx := t.Context()

	// The consumer is opened and closed first so the queue exists and is
	// bound, and so nothing holds a lease while the depth is read.
	cons := consumeOn(t, client, "orders", "workers")
	if err := cons.Close(); err != nil {
		t.Fatalf("closing the consumer: %v", err)
	}
	pub := publishOn(t, client, "orders")
	for range 3 {
		if err := pub.Publish(ctx, &mq.Message{Body: []byte("x")}); err != nil {
			t.Fatalf("publishing: %v", err)
		}
	}

	before, err := admin.Stats(ctx, "orders", "workers")
	if err != nil {
		t.Fatalf("Stats before the purge: %v", err)
	}
	if !before.Depth.Known || before.Depth.Value != 3 {
		t.Fatalf("the queue holds %d messages (known=%t) before the purge, want 3",
			before.Depth.Value, before.Depth.Known)
	}

	if err := admin.Purge(ctx, "orders", "workers"); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	after, err := admin.Stats(ctx, "orders", "workers")
	if err != nil {
		t.Fatalf("Stats after the purge: %v", err)
	}
	if after.Depth.Value != 0 {
		t.Errorf("the queue still holds %d messages after Purge, want 0", after.Depth.Value)
	}
}

// TestStatsReportsWhatItKnowsAndSaysSoAboutLag is the rule that an unknown
// is never an overloaded zero.
//
// Depth and InFlight are measurable here and Lag is not: RabbitMQ has no
// cursor to be behind, so the driver has to answer Known=false rather than 0.
// A driver that reported `Lag: 0` would be claiming a subscription is caught
// up when nothing measured it.
func TestStatsReportsWhatItKnowsAndSaysSoAboutLag(t *testing.T) {
	t.Parallel()
	_, client, admin := adminOf(t, declaring)
	ctx := t.Context()

	cons := consumeOn(t, client, "orders", "workers")
	pub := publishOn(t, client, "orders")
	if err := pub.Publish(ctx, &mq.Message{Body: []byte("x")}); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	// Held, not settled: this is what InFlight has to count.
	d := receiveOne(t, cons)

	stats, err := admin.Stats(ctx, "orders", "workers")
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if !stats.Depth.Known {
		t.Error("Stats reports Depth as unknown; a passive declare returns the count")
	}
	if !stats.InFlight.Known {
		t.Error("Stats reports InFlight as unknown; the driver counts its own live leases")
	}
	if stats.InFlight.Value != 1 {
		t.Errorf("Stats reports %d in flight while one delivery is held unsettled, want 1", stats.InFlight.Value)
	}
	if stats.Lag.Known {
		t.Errorf("Stats claims to know the lag (%d); RabbitMQ has no cursor, so the specification requires Known=false "+
			"rather than an overloaded zero", stats.Lag.Value)
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("acking: %v", err)
	}
}

// TestListTopicsReportsEachTopicOnceAndStopsWhenTheCallerDoes pins both
// halves of the iterator: the dedup, and that a caller's `break` ends it.
//
// What it lists is this CLIENT's own declarations and not the broker's
// inventory -- the driver has no management plugin to ask -- which is the
// part this driver satisfies narrowly and the reason the test names
// the topics it declared itself.
func TestListTopicsReportsEachTopicOnceAndStopsWhenTheCallerDoes(t *testing.T) {
	t.Parallel()
	_, client, admin := adminOf(t, declaring)
	ctx := t.Context()

	// Two subscriptions on one topic: the queue declarations are two and the
	// topic must still be listed once.
	for _, sub := range []string{"workers", "audit"} {
		if err := admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "orders", Name: sub}); err != nil {
			t.Fatalf("EnsureSubscription %s: %v", sub, err)
		}
	}
	if err := admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "payments", Name: "workers"}); err != nil {
		t.Fatalf("EnsureSubscription payments: %v", err)
	}

	var got []string
	for topic, err := range admin.ListTopics(ctx) {
		if err != nil {
			t.Fatalf("ListTopics yielded an error: %v", err)
		}
		got = append(got, topic)
	}
	sortStrings(got)
	if len(got) != 2 || got[0] != "orders" || got[1] != "payments" {
		t.Errorf("ListTopics yielded %v, want [orders payments]: two subscriptions on one topic list it once", got)
	}

	// A caller that stops early stops the iteration. Without the `return` on
	// a false yield, this loop would run to completion and the count would be
	// two -- the bug an iterator written as a slice append never has and one
	// written by hand always can.
	n := 0
	for _, err := range admin.ListTopics(ctx) {
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		n++
		break
	}
	if n != 1 {
		t.Errorf("a caller that broke out of ListTopics saw %d topics, want 1", n)
	}
	_ = client
}

// TestListTopicsListsWhatDeleteTopicRemoves holds ListTopics and DeleteTopic
// to one meaning of a topic, its exchange, which is what the driver page says
// a topic is.
//
// ListTopics listed the topics of the subscription queues this client had
// declared, and DeleteTopic deletes the exchange and leaves the queues, which
// are the subscriptions': a deleted topic stayed listed for as long as one of
// its subscriptions did, and a topic made with EnsureTopic and no subscription
// was not listed at all. The exchanges the driver derives for a topic, its
// dead-letter exchange, its delayed-message exchange and the plugin probe's,
// are not topics.
func TestListTopicsListsWhatDeleteTopicRemoves(t *testing.T) {
	t.Parallel()
	_, client := openFakeWith(t, rabbitfake.Config{DelayedMessagePlugin: true}, func(c *rq.Config) {
		c.Declare, c.DeadLetter, c.DetectDelayPlugin = true, true, true
	})
	admin, err := client.Admin()
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: "orders"}); err != nil {
		t.Fatal(err)
	}
	if err := admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "orders", Name: "workers"}); err != nil {
		t.Fatal(err)
	}
	if err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: "payments"}); err != nil {
		t.Fatal(err)
	}
	list := func() string {
		var got []string
		for topic, err := range admin.ListTopics(ctx) {
			if err != nil {
				t.Fatalf("ListTopics: %v", err)
			}
			got = append(got, topic)
		}
		sortStrings(got)
		return fmt.Sprint(got)
	}
	if got := list(); got != "[orders payments]" {
		t.Errorf("ListTopics yielded %s after two EnsureTopic calls, want [orders payments]", got)
	}
	if err := admin.DeleteTopic(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	if got := list(); got != "[payments]" {
		t.Errorf("ListTopics yielded %s after DeleteTopic(orders), want [payments]: the deleted topic is still "+
			"listed", got)
	}
}

// TestListTopicsListsTopicsNamedLikeTheDriversDerivedNames is a topic whose
// name ends in ".dlq" or ".dlx", which is an ordinary topic name: the topic's
// exchange is a topic's like any other, and ListTopics lists it.
//
// ListTopics told a topic's exchange from the exchanges the driver derives by
// the rule that tells a subscription's queue from its dead-letter queue, a
// rule about QUEUE names, so a subscribed topic "orders.dlq", a topic
// "events.dlx" made with EnsureTopic, and a Config.DeadLetterTopic of
// "orders.dlq" all went unlisted. Which declarations are a topic's exchange is
// recorded in the ledger now.
func TestListTopicsListsTopicsNamedLikeTheDriversDerivedNames(t *testing.T) {
	t.Parallel()
	list := func(t *testing.T, admin mq.Admin) string {
		var got []string
		for topic, err := range admin.ListTopics(t.Context()) {
			if err != nil {
				t.Fatalf("ListTopics: %v", err)
			}
			got = append(got, topic)
		}
		sortStrings(got)
		return fmt.Sprint(got)
	}
	for _, tc := range []struct {
		name   string
		shape  func(*rq.Config)
		topics []string
		subs   [][2]string
		want   string
	}{
		{
			name: "a subscribed topic named orders.dlq", shape: declaring, topics: []string{"orders.dlq"},
			subs: [][2]string{{"orders.dlq", "triage"}}, want: "[orders.dlq]",
		},
		{
			name: "EnsureTopic alone, names ending .dlq and .dlx", shape: declaring,
			topics: []string{"audit.dlq", "events.dlx", "plain"}, want: "[audit.dlq events.dlx plain]",
		},
		{
			name: "Config.DeadLetterTopic orders.dlq", shape: deadLetteringTo("orders.dlq"),
			topics: []string{"orders.dlq"}, subs: [][2]string{{"orders", "workers"}}, want: "[orders orders.dlq]",
		},
		{
			name: "a dead-letter topic only the subscription declares", shape: deadLetteringTo("orders.dlq"),
			subs: [][2]string{{"orders", "workers"}}, want: "[orders orders.dlq]",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, client := openFakeWith(t, rabbitfake.Config{}, tc.shape)
			admin, err := client.Admin()
			if err != nil {
				t.Fatal(err)
			}
			for _, topic := range tc.topics {
				if err := admin.EnsureTopic(t.Context(), mq.TopicSpec{Name: topic}); err != nil {
					t.Fatal(err)
				}
			}
			for _, s := range tc.subs {
				if err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: s[0], Name: s[1]}); err != nil {
					t.Fatal(err)
				}
			}
			if got := list(t, admin); got != tc.want {
				t.Errorf("ListTopics = %s, want %s", got, tc.want)
			}
		})
	}
}

// deadLetteringTo is a declaring configuration that dead-letters to topic.
func deadLetteringTo(topic string) func(*rq.Config) {
	return func(c *rq.Config) { c.Declare, c.DeadLetter, c.DeadLetterTopic = true, true, topic }
}

// TestAdminOnAClosedClientFailsEveryCall is the CheckOpen guard.
//
// A closed client's admin has no connection to use, and the failure has to be
// the error rather than a panic or a nil-deref inside the channel call.
func TestAdminOnAClosedClientFailsEveryCall(t *testing.T) {
	t.Parallel()
	_, client, admin := adminOf(t, declaring)
	ctx := t.Context()
	if err := client.Close(); err != nil {
		t.Fatalf("closing the client: %v", err)
	}

	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"EnsureTopic", func() error { return admin.EnsureTopic(ctx, mq.TopicSpec{Name: "orders"}) }},
		{"EnsureSubscription", func() error {
			return admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "orders", Name: "workers"})
		}},
		{"DeleteTopic", func() error { return admin.DeleteTopic(ctx, "orders") }},
		{"DeleteSubscription", func() error { return admin.DeleteSubscription(ctx, "orders", "workers") }},
		{"Purge", func() error { return admin.Purge(ctx, "orders", "workers") }},
		{"Stats", func() error { _, err := admin.Stats(ctx, "orders", "workers"); return err }},
	} {
		if err := tc.call(); err == nil {
			t.Errorf("%s on a closed client returned nil; there is no connection to have done it on", tc.name)
		}
	}

	// The iterator reports the same failure through its error slot rather
	// than yielding nothing, which would read as "this broker has no topics".
	var yielded, failed int
	for _, err := range admin.ListTopics(ctx) {
		yielded++
		if err != nil {
			failed++
		}
	}
	if failed == 0 {
		t.Errorf("ListTopics on a closed client yielded %d topics and no error; an empty iteration reads as "+
			"\"this broker has no topics\"", yielded)
	}
}

// TestAdminCallsRespectACancelledContext is the context check every call
// makes before it takes a channel.
func TestAdminCallsRespectACancelledContext(t *testing.T) {
	t.Parallel()
	_, _, admin := adminOf(t, declaring)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: "orders"})
	if err == nil {
		t.Fatal("EnsureTopic with a cancelled context returned nil")
	}
	if !errors.Is(err, context.Canceled) && mq.CodeOf(err) != mq.CodeCanceled {
		t.Errorf("EnsureTopic with a cancelled context failed with %v (code %v), want a cancellation",
			err, mq.CodeOf(err))
	}
}

// TestDeleteRemovesWhatEnsureCreated closes the loop: the destroying calls
// have to actually destroy, or a conformance run leaves its topology behind
// and the next run inherits it.
func TestDeleteRemovesWhatEnsureCreated(t *testing.T) {
	t.Parallel()
	broker, _, admin := adminOf(t, declaring)
	ctx := t.Context()

	if err := admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "orders", Name: "workers"}); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	queuesBefore := len(broker.Queues())
	if queuesBefore == 0 {
		t.Fatal("EnsureSubscription declared no queue")
	}

	if err := admin.DeleteSubscription(ctx, "orders", "workers"); err != nil {
		t.Fatalf("DeleteSubscription: %v", err)
	}
	if got := len(broker.Queues()); got >= queuesBefore {
		t.Errorf("the broker still holds %d queues after DeleteSubscription (was %d): %v",
			got, queuesBefore, queueNames(broker))
	}

	if err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: "orders"}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	exchangesBefore := len(broker.Exchanges())
	if err := admin.DeleteTopic(ctx, "orders"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}
	if got := len(broker.Exchanges()); got >= exchangesBefore {
		t.Errorf("the broker still holds %d exchanges after DeleteTopic (was %d)", got, exchangesBefore)
	}
}

// TestDeleteSubscriptionDeletesItsDeadLetters is DeleteSubscription with
// Config.DeadLetter on.
//
// It deleted the subscription's queue alone. `<queue>.dlq` and `<queue>.dlx`
// stayed at the broker, and in the ledger, so every reconnection declared them
// again for a subscription that no longer existed, even after an operator had
// removed them; every `iqmq tail` with dead letters on left a pair. The
// dead-letter queue and exchange are the subscription's own and go with it.
// Under Config.DeadLetterTopic the dead letters go to another topic, whose
// exchange is that topic's and stays.
func TestDeleteSubscriptionDeletesItsDeadLetters(t *testing.T) {
	t.Parallel()
	t.Run("derived", func(t *testing.T) {
		t.Parallel()
		broker, cl, admin := adminOf(t, func(c *rq.Config) { c.Declare, c.DeadLetter = true, true })
		ctx := t.Context()
		b := backendOf(t, cl)
		if err := admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "orders", Name: "workers"}); err != nil {
			t.Fatalf("EnsureSubscription: %v", err)
		}
		if _, ok := broker.Queue("orders.workers.dlq"); !ok {
			t.Fatalf("EnsureSubscription declared no dead-letter queue: %v", queueNames(broker))
		}
		if err := admin.DeleteSubscription(ctx, "orders", "workers"); err != nil {
			t.Fatalf("DeleteSubscription: %v", err)
		}
		broker.Sync()
		_, dlq := broker.Queue("orders.workers.dlq")
		_, dlx := broker.Exchange("orders.workers.dlx")
		if dlq || dlx {
			t.Errorf("after DeleteSubscription the broker still has the dead-letter queue (%v) and exchange (%v)", dlq, dlx)
		}
		for _, id := range rq.TopologyForTest(b) {
			if contains(id, "orders.workers") {
				t.Errorf("the ledger still holds %q after DeleteSubscription, so a reconnection declares it again", id)
			}
		}

		restores := rq.RestoresForTest(b)
		broker.Connection(0).CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "CONNECTION_FORCED - test", Server: true})
		waitFor(t, 5*time.Second, func() bool { return rq.RestoresForTest(b) > restores })
		broker.Sync()
		_, dlq = broker.Queue("orders.workers.dlq")
		_, dlx = broker.Exchange("orders.workers.dlx")
		if dlq || dlx {
			t.Errorf("a reconnection after DeleteSubscription declared the dead-letter queue (%v) and exchange (%v) "+
				"again, for a subscription that no longer exists", dlq, dlx)
		}
		if _, ok := broker.Exchange("orders"); !ok {
			t.Error("the topic's exchange is gone: DeleteSubscription deletes the subscription, not its topic")
		}
	})
	t.Run("parts already gone", func(t *testing.T) {
		// RabbitMQ answers the delete of a queue or an exchange that is not
		// there with delete-ok (measured on 3.13.7, 4.2.9 and 4.3.5), so a
		// subscription whose dead-letter queue an operator already removed is
		// deleted all the same, and so is one never made.
		broker, cl, admin := adminOf(t, func(c *rq.Config) { c.Declare, c.DeadLetter = true, true })
		ctx := t.Context()
		if err := admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "orders", Name: "workers"}); err != nil {
			t.Fatalf("EnsureSubscription: %v", err)
		}
		deleteQueue(t, broker, "orders.workers.dlq")
		if err := admin.DeleteSubscription(ctx, "orders", "workers"); err != nil {
			t.Fatalf("DeleteSubscription with its dead-letter queue already gone: %v", err)
		}
		broker.Sync()
		_, q := broker.Queue("orders.workers")
		_, dlx := broker.Exchange("orders.workers.dlx")
		if q || dlx {
			t.Errorf("after DeleteSubscription the broker still has the queue (%v) and the dead-letter exchange (%v)", q, dlx)
		}
		for _, id := range rq.TopologyForTest(backendOf(t, cl)) {
			if contains(id, "orders.workers") {
				t.Errorf("the ledger still holds %q after DeleteSubscription", id)
			}
		}
		if err := admin.DeleteSubscription(ctx, "orders", "never"); err != nil {
			t.Errorf("DeleteSubscription of a subscription never made: %v, want nil", err)
		}
	})
	t.Run("another topic", func(t *testing.T) {
		t.Parallel()
		broker, cl, admin := adminOf(t, deadLetteringTo("failures"))
		ctx := t.Context()
		if err := admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "orders", Name: "workers"}); err != nil {
			t.Fatalf("EnsureSubscription: %v", err)
		}
		if err := admin.DeleteSubscription(ctx, "orders", "workers"); err != nil {
			t.Fatalf("DeleteSubscription: %v", err)
		}
		broker.Sync()
		if _, ok := broker.Exchange("failures"); !ok {
			t.Fatal("DeleteSubscription deleted the exchange of the topic its dead letters go to, which is that topic's")
		}
		found := false
		for _, id := range rq.TopologyForTest(backendOf(t, cl)) {
			found = found || id == "x:failures"
		}
		if !found {
			t.Error("DeleteSubscription dropped the dead-letter topic's exchange from the ledger")
		}
	})
}

// TestDeleteSubscriptionDeletesItsDelayQueues is DeleteSubscription on the
// ttldlx arm, whose delayed nacks park in the subscription's own delay queues,
// `<queue>.delay.<bucket>`, one per bucket of the ladder used.
//
// They stayed at the broker, for good under the default DelayQueueTTL of zero,
// and in the ledger, so every reconnection of the client declared them again
// for a subscription that no longer existed: what ra9-2 fixed for the
// dead-letter pair. A client that never made a delayed nack, an `iqmq` CLI
// or a process restarted since, holds none of them in its ledger, so every
// bucket of the ladder is deleted, and the subscription's queue goes first.
func TestDeleteSubscriptionDeletesItsDelayQueues(t *testing.T) {
	t.Parallel()
	ttlArm := func(c *rq.Config) { c.Declare, c.DelayKind = true, delay.TTLDLX }
	park := parkInADelayQueue
	t.Run("this client's", func(t *testing.T) {
		t.Parallel()
		broker, client, admin := adminOf(t, ttlArm)
		b := backendOf(t, client)
		delayQ := park(t, broker, client)
		if err := admin.DeleteSubscription(t.Context(), "orders", "workers"); err != nil {
			t.Fatalf("DeleteSubscription: %v", err)
		}
		broker.Sync()
		if _, ok := broker.Queue(delayQ); ok {
			t.Errorf("after DeleteSubscription the broker still has the subscription's delay queue %q", delayQ)
		}
		for _, id := range rq.TopologyForTest(b) {
			if contains(id, "orders.workers") {
				t.Errorf("the ledger still holds %q after DeleteSubscription, so a reconnection declares it again", id)
			}
		}
		restores := rq.RestoresForTest(b)
		broker.Connection(0).CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "CONNECTION_FORCED - test", Server: true})
		waitFor(t, 5*time.Second, func() bool { return rq.RestoresForTest(b) > restores })
		broker.Sync()
		if _, ok := broker.Queue(delayQ); ok {
			t.Errorf("a reconnection after DeleteSubscription declared the delay queue %q again, for a subscription "+
				"that no longer exists", delayQ)
		}
	})
	t.Run("another client's", func(t *testing.T) {
		t.Parallel()
		broker, client := openFake(t, ttlArm)
		delayQ := park(t, broker, client)
		cli, err := rq.OpenWithDialer(t.Context(), broker.Dialer(), withCfg(ttlArm))
		if err != nil {
			t.Fatal(err)
		}
		closeBounded(t, cli)
		admin, err := cli.Admin()
		if err != nil {
			t.Fatal(err)
		}
		if err := admin.DeleteSubscription(t.Context(), "orders", "workers"); err != nil {
			t.Fatalf("DeleteSubscription from a client that made no delayed nack: %v", err)
		}
		broker.Sync()
		if _, ok := broker.Queue(delayQ); ok {
			t.Errorf("DeleteSubscription from a client that made no delayed nack left the delay queue %q, "+
				"permanent under the default DelayQueueTTL", delayQ)
		}
		if _, ok := broker.Queue("orders.workers"); ok {
			t.Error("DeleteSubscription left the subscription's queue")
		}
	})
	t.Run("an older client's subscription named like a delay queue", func(t *testing.T) {
		// The topic `orders.workers.delay` and its subscription `3200` have
		// the queue `orders.workers.delay.3200`, which is also the name of the
		// subscription orders/workers' delay queue for the 3.2 s bucket.
		t.Parallel()
		broker, client, admin := adminOf(t, ttlArm)
		// Refused since v1.1.6 (TestASubscriptionNamedLikeADelayQueueIsRefused),
		// but a broker can hold the queue from an older client.
		if err := rq.EnsureOldSubscriptionForTest(t.Context(), backendOf(t, client), "orders.workers.delay", "3200"); err != nil {
			t.Fatalf("declaring orders.workers.delay/3200 as an older client did: %v", err)
		}
		if err := publishOn(t, client, "orders.workers.delay").Publish(t.Context(), &mq.Message{Body: []byte("kept")}); err != nil {
			t.Fatal(err)
		}
		cli, err := rq.OpenWithDialer(t.Context(), broker.Dialer(), withCfg(ttlArm))
		if err != nil {
			t.Fatal(err)
		}
		closeBounded(t, cli)
		other, err := cli.Admin()
		if err != nil {
			t.Fatal(err)
		}
		for name, a := range map[string]mq.Admin{"its own client": admin, "another client": other} {
			if err := a.DeleteSubscription(t.Context(), "orders", "workers"); err != nil {
				t.Fatalf("DeleteSubscription of orders/workers from %s: %v", name, err)
			}
			broker.Sync()
			if q, ok := broker.Queue("orders.workers.delay.3200"); !ok || q.Depth != 1 {
				t.Fatalf("DeleteSubscription of orders/workers from %s deleted the subscription "+
					"orders.workers.delay/3200 (present %v, %d messages)", name, ok, q.Depth)
			}
		}
	})
	t.Run("an older client's subscription named like a delay queue whose topic was deleted", func(t *testing.T) {
		// DeleteTopic leaves a topic's subscriptions' queues, so no exchange
		// tells this queue from a delay queue. The check used to be that
		// exchange's (review 11, B1).
		t.Parallel()
		broker, client, admin := adminOf(t, ttlArm)
		// Refused since v1.1.6 (TestASubscriptionNamedLikeADelayQueueIsRefused),
		// but a broker can hold the queue from an older client.
		if err := rq.EnsureOldSubscriptionForTest(t.Context(), backendOf(t, client), "orders.workers.delay", "3200"); err != nil {
			t.Fatalf("declaring orders.workers.delay/3200 as an older client did: %v", err)
		}
		if err := publishOn(t, client, "orders.workers.delay").Publish(t.Context(), &mq.Message{Body: []byte("kept")}); err != nil {
			t.Fatal(err)
		}
		if err := admin.DeleteTopic(t.Context(), "orders.workers.delay"); err != nil {
			t.Fatalf("DeleteTopic: %v", err)
		}
		broker.Sync()
		if q, ok := broker.Queue("orders.workers.delay.3200"); !ok || q.Depth != 1 {
			t.Fatalf("setup: DeleteTopic took the subscription's queue (present %v)", ok)
		}
		if err := admin.DeleteSubscription(t.Context(), "orders", "workers"); err != nil {
			t.Fatalf("DeleteSubscription: %v", err)
		}
		broker.Sync()
		if q, ok := broker.Queue("orders.workers.delay.3200"); !ok || q.Depth != 1 {
			t.Errorf("DeleteSubscription(orders, workers) deleted the subscription orders.workers.delay/3200's "+
				"queue with its message, whose topic had been deleted (present %v)", ok)
		}
		for _, q := range queueNames(broker) {
			if strings.HasPrefix(q, "orders.workers.delay.") && q != "orders.workers.delay.3200" {
				t.Errorf("DeleteSubscription left the bucket %s it made to ask the broker", q)
			}
		}
	})
}

// TestASubscriptionNamedLikeADelayQueueIsRefused: the subscription "3200" of
// the topic "orders.workers.delay" has the queue "orders.workers.delay.3200",
// which is also orders/workers' delay queue for the 3.2 s bucket. RabbitMQ
// refuses a queue declared again with other arguments, so the two could not
// both work: whichever came first broke the 3.2 s delayed nacks of
// orders/workers or the other subscription. EnsureSubscription and a
// consumer's open refuse the pair with CodeInvalidArgument before any I/O, on
// either delay arm, because clients on other arms share the names.
func TestASubscriptionNamedLikeADelayQueueIsRefused(t *testing.T) {
	t.Parallel()
	if v, old := rootModuleBefore(t, "v1.1.6"); old {
		t.Skipf("the root module this build links is %s; the refusal is in internal/rabbit from v1.1.6", v)
	}
	for name, kind := range map[string]delay.Kind{"ttldlx": delay.TTLDLX, "plugin": delay.Plugin} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			broker, client, admin := adminOf(t, func(c *rq.Config) { c.Declare, c.DelayKind = true, kind })
			broker.SetDelayedMessagePlugin(kind == delay.Plugin)
			err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: "orders.workers.delay", Name: "3200"})
			if mq.CodeOf(err) != mq.CodeInvalidArgument {
				t.Errorf("EnsureSubscription(orders.workers.delay, 3200) = %v, want CodeInvalidArgument", err)
			}
			cons, err := client.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders.workers.delay", Subscription: "3200"})
			if err == nil {
				_ = cons.Close()
			}
			if mq.CodeOf(err) != mq.CodeInvalidArgument {
				t.Errorf("Consumer(orders.workers.delay, 3200) = %v, want CodeInvalidArgument", err)
			}
			broker.Sync()
			if _, ok := broker.Queue("orders.workers.delay.3200"); ok {
				t.Error("the refused subscription's queue was declared")
			}
			// The subscription "3200" of another topic is a subscription
			// like any other.
			if err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: "orders", Name: "3200"}); err != nil {
				t.Errorf("EnsureSubscription(orders, 3200) = %v, want nil", err)
			}
		})
	}
}

// parkInADelayQueue makes one delayed nack of 3 s on orders/workers, on the
// ttldlx arm, and returns the delay queue it declared.
func parkInADelayQueue(t *testing.T, broker *rabbitfake.Broker, client *mq.Client) string {
	t.Helper()
	cons := consumeOn(t, client, "orders", "workers")
	if err := publishOn(t, client, "orders").Publish(t.Context(), &mq.Message{Body: []byte("m")}); err != nil {
		t.Fatal(err)
	}
	d := receiveOne(t, cons)
	if err := d.Nack(mq.NackDelay(3 * time.Second)); err != nil {
		t.Fatalf("delayed nack: %v", err)
	}
	if err := cons.Close(); err != nil {
		t.Fatalf("consumer Close: %v", err)
	}
	broker.Sync()
	for _, q := range queueNames(broker) {
		if strings.HasPrefix(q, "orders.workers.delay.") {
			return q
		}
	}
	t.Fatalf("the delayed nack declared no delay queue: %v", queueNames(broker))
	return ""
}

// TestDeleteSubscriptionLeavesWhatItCannotCheck is the delay-queue sweep of
// DeleteSubscription meeting a declaration the broker refuses for a reason
// other than other arguments, and with Config.Declare off.
//
// The declaration needs read on the name and write on the default exchange
// beside the configure a delete needs, and a user without them was refused
// with 403 ACCESS_REFUSED after the subscription's queue had gone, on every
// retry (review 11, R2-B1). A 403 now ends the sweep and the call succeeds,
// leaving the buckets it had not reached. A 404, a durable queue whose node is
// down, and a 405, another connection's exclusive queue, leave that name and
// the sweep goes on. With Declare off nothing is declared: a delay queue the
// client did not record stays. The fault is the broker's answer to the
// sweep's first declaration, on the second channel the call opens; the first
// deletes the subscription's queue.
func TestDeleteSubscriptionLeavesWhatItCannotCheck(t *testing.T) {
	t.Parallel()
	ttlArm := func(c *rq.Config) { c.Declare, c.DelayKind = true, delay.TTLDLX }
	faulting := func(t *testing.T, e *amqp.Error) (*rabbitfake.Broker, *mq.Client, func()) {
		t.Helper()
		var countdown atomic.Int32
		broker, client := openFakeWith(t, rabbitfake.Config{OnChannel: func(h *rabbitfake.ChannelHandle) {
			if countdown.Add(-1) == 0 {
				h.FailNextDeclare(e)
			}
		}}, ttlArm)
		return broker, client, func() { countdown.Store(2) }
	}
	for _, tc := range []struct {
		code   int
		reason string
		// swept is whether the sweep goes on past the refused name and
		// deletes the parked bucket.
		swept bool
	}{
		{amqp.AccessRefused, "ACCESS_REFUSED - write access to exchange 'amq.default' in vhost '/' refused for user 'scoped'", false},
		{amqp.NotFound, "NOT_FOUND - home node 'rabbit@b' of durable queue 'orders.workers.delay.100' in vhost '/' is down or inaccessible", true},
		{amqp.ResourceLocked, "RESOURCE_LOCKED - cannot obtain exclusive access to locked queue 'orders.workers.delay.100' in vhost '/'", true},
	} {
		t.Run(strconv.Itoa(tc.code), func(t *testing.T) {
			t.Parallel()
			broker, client, arm := faulting(t, &amqp.Error{Code: tc.code, Reason: tc.reason, Server: true})
			delayQ := parkInADelayQueue(t, broker, client)
			admin, err := client.Admin()
			if err != nil {
				t.Fatal(err)
			}
			arm()
			if err := admin.DeleteSubscription(t.Context(), "orders", "workers"); err != nil {
				t.Fatalf("DeleteSubscription with the sweep's first declaration refused %d: %v, want nil", tc.code, err)
			}
			broker.Sync()
			if _, ok := broker.Queue("orders.workers"); ok {
				t.Fatal("DeleteSubscription left the subscription's queue")
			}
			if _, ok := broker.Queue(delayQ); ok == tc.swept {
				t.Errorf("after a %d the delay queue %s is present %v, want %v", tc.code, delayQ, ok, !tc.swept)
			}
		})
	}
	t.Run("Declare off", func(t *testing.T) {
		t.Parallel()
		// A sweep would declare on the second channel and meet this.
		broker, client, arm := faulting(t, &amqp.Error{Code: amqp.InternalError, Reason: "INTERNAL_ERROR - test", Server: true})
		delayQ := parkInADelayQueue(t, broker, client)
		off, err := rq.OpenWithDialer(t.Context(), broker.Dialer(), withCfg(func(c *rq.Config) { c.DelayKind = delay.TTLDLX }))
		if err != nil {
			t.Fatal(err)
		}
		closeBounded(t, off)
		admin, err := off.Admin()
		if err != nil {
			t.Fatal(err)
		}
		arm()
		if err := admin.DeleteSubscription(t.Context(), "orders", "workers"); err != nil {
			t.Fatalf("DeleteSubscription with Config.Declare off: %v, want nil and nothing declared", err)
		}
		broker.Sync()
		if _, ok := broker.Queue("orders.workers"); ok {
			t.Fatal("DeleteSubscription left the subscription's queue")
		}
		if _, ok := broker.Queue(delayQ); !ok {
			t.Errorf("DeleteSubscription with Config.Declare off deleted the delay queue %s it did not record", delayQ)
		}
	})
}

// TestDeleteTopicDeletesThePluginArmsDelayedExchange is DeleteTopic on the
// plugin arm, whose subscriptions park their delayed nacks in the topic's
// `<exchange>.delayed.direct`, bound to each of their queues. It stayed at the
// broker and in the ledger, so a reconnection declared it again for a topic
// that no longer existed. DeleteTopic deletes it once no subscription is bound
// to it. While one is, the exchange holds that subscription's parked copies,
// and deleting it would lose them, so it stays.
func TestDeleteTopicDeletesThePluginArmsDelayedExchange(t *testing.T) {
	t.Parallel()
	pluginArm := func(c *rq.Config) { c.Declare, c.DetectDelayPlugin = true, true }
	t.Run("after its subscriptions", func(t *testing.T) {
		t.Parallel()
		broker, client := openFakeWith(t, rabbitfake.Config{DelayedMessagePlugin: true}, pluginArm)
		b := backendOf(t, client)
		if err := consumeOn(t, client, "orders", "workers").Close(); err != nil {
			t.Fatal(err)
		}
		broker.Sync()
		if _, ok := broker.Exchange("orders.delayed.direct"); !ok {
			t.Fatal("the plugin arm declared no orders.delayed.direct")
		}
		admin, err := client.Admin()
		if err != nil {
			t.Fatal(err)
		}
		if err := admin.DeleteSubscription(t.Context(), "orders", "workers"); err != nil {
			t.Fatalf("DeleteSubscription: %v", err)
		}
		if _, ok := broker.Exchange("orders.delayed.direct"); !ok {
			t.Error("DeleteSubscription deleted the topic's delayed exchange, which the topic's other " +
				"subscriptions share")
		}
		if err := admin.DeleteTopic(t.Context(), "orders"); err != nil {
			t.Fatalf("DeleteTopic: %v", err)
		}
		broker.Sync()
		if _, ok := broker.Exchange("orders.delayed.direct"); ok {
			t.Errorf("after DeleteSubscription and DeleteTopic the broker still has orders.delayed.direct")
		}
		for _, id := range rq.TopologyForTest(b) {
			if contains(id, "orders") {
				t.Errorf("the ledger still holds %q after DeleteSubscription and DeleteTopic", id)
			}
		}
		restores := rq.RestoresForTest(b)
		broker.Connection(0).CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "CONNECTION_FORCED - test", Server: true})
		waitFor(t, 5*time.Second, func() bool { return rq.RestoresForTest(b) > restores })
		broker.Sync()
		if _, ok := broker.Exchange("orders.delayed.direct"); ok {
			t.Error("a reconnection after DeleteTopic declared orders.delayed.direct again")
		}
	})
	t.Run("with a subscription bound", func(t *testing.T) {
		t.Parallel()
		broker, client := openFakeWith(t, rabbitfake.Config{DelayedMessagePlugin: true}, pluginArm)
		b := backendOf(t, client)
		cons := consumeOn(t, client, "orders", "workers")
		if err := publishOn(t, client, "orders").Publish(t.Context(), &mq.Message{Body: []byte("parked")}); err != nil {
			t.Fatal(err)
		}
		d := receiveOne(t, cons)
		if err := d.Nack(mq.NackDelay(3 * time.Second)); err != nil {
			t.Fatalf("delayed nack: %v", err)
		}
		admin, err := client.Admin()
		if err != nil {
			t.Fatal(err)
		}
		if err := admin.DeleteTopic(t.Context(), "orders"); err != nil {
			t.Fatalf("DeleteTopic with a subscription still bound to its delayed exchange: %v", err)
		}
		broker.Sync()
		if _, ok := broker.Exchange("orders"); ok {
			t.Fatal("DeleteTopic left the topic's exchange")
		}
		if _, ok := broker.Exchange("orders.delayed.direct"); !ok {
			t.Fatal("DeleteTopic deleted the delayed exchange a subscription is still bound to, with its parked copy")
		}
		found := false
		for _, id := range rq.TopologyForTest(b) {
			found = found || id == "x:orders.delayed.direct"
		}
		if !found {
			t.Error("DeleteTopic dropped the delayed exchange it left at the broker from the ledger")
		}
		broker.Advance(4 * time.Second)
		if d := receiveOne(t, cons); string(d.Body) != "parked" {
			t.Errorf("the parked copy came back as %q, want \"parked\"", d.Body)
		}
	})
}

// TestEnsureAfterDeleteRecreatesTheTopology is the ledger's half of a delete.
// The client remembers what it declared so that a second Ensure costs nothing
// and a reconnection can replay it; a delete that left the entry behind made
// the next Ensure trust the ledger and declare nothing, and made the replay
// re-create what the caller had deleted.
func TestEnsureAfterDeleteRecreatesTheTopology(t *testing.T) {
	t.Parallel()
	broker, client, admin := adminOf(t, declaring)
	ctx := t.Context()
	spec := mq.SubscriptionSpec{Topic: "orders", Name: "workers"}
	bound := func() bool {
		ex, ok := broker.Exchange("orders")
		if !ok {
			return false
		}
		for _, bd := range ex.Bindings {
			if bd.Queue == "orders.workers" {
				return true
			}
		}
		return false
	}

	if err := admin.EnsureSubscription(ctx, spec); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	if err := admin.DeleteSubscription(ctx, "orders", "workers"); err != nil {
		t.Fatalf("DeleteSubscription: %v", err)
	}
	for _, id := range rq.TopologyForTest(backendOf(t, client)) {
		if contains(id, "orders.workers") {
			t.Errorf("the ledger still holds %q after DeleteSubscription, so a reconnection re-creates it", id)
		}
	}
	if err := admin.EnsureSubscription(ctx, spec); err != nil {
		t.Fatalf("EnsureSubscription after DeleteSubscription: %v", err)
	}
	broker.Sync()
	if _, ok := broker.Queue("orders.workers"); !ok {
		t.Fatal("EnsureSubscription after DeleteSubscription returned nil and declared no queue")
	}
	if !bound() {
		t.Fatal("EnsureSubscription after DeleteSubscription left the queue unbound")
	}

	if err := admin.DeleteTopic(ctx, "orders"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}
	if err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: "orders"}); err != nil {
		t.Fatalf("EnsureTopic after DeleteTopic: %v", err)
	}
	broker.Sync()
	if _, ok := broker.Exchange("orders"); !ok {
		t.Fatal("EnsureTopic after DeleteTopic returned nil and declared no exchange")
	}
	// Deleting the exchange deleted its bindings, so the subscription has to
	// be bound again rather than taken from the ledger.
	if err := admin.EnsureSubscription(ctx, spec); err != nil {
		t.Fatalf("EnsureSubscription after DeleteTopic: %v", err)
	}
	broker.Sync()
	if !bound() {
		t.Fatal("EnsureSubscription after DeleteTopic left the queue unbound from the re-created exchange")
	}
}

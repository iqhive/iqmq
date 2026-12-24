package gcppubsub_test

import (
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mq "github.com/iqhive/iqmq"
	gps "github.com/iqhive/iqmq/drivers/gcppubsub"
)

// TestABusyConsumerDoesNotHideAFailingOne is two consumers of one client, one
// of whose subscriptions is deleted under it. Its pull fails from then on, its
// Receive stays parked, and Health is the only place that says so. Health was
// one state for the whole client and any message cleared it, so with the other
// consumer receiving ten messages a second it read Ready four times in five. A
// message clears its own consumer's failure now: here the deleted
// subscription's consumer clears it once the subscription is back.
func TestABusyConsumerDoesNotHideAFailingOne(t *testing.T) {
	c, _ := scripted(t)
	gone, busy := newTopic("gone"), newTopic("busy")
	idle, cons := openProvisioned(t, c, gone), openProvisioned(t, c, busy)
	deleteSubscription(t, c, gone)
	waitForFailure(t, c, gone)
	exchange := func(topic string, cons *mq.ConsumerHandle, body string) {
		t.Helper()
		if err := c.Publish(t.Context(), topic, &mq.Message{Body: []byte(body)}); err != nil {
			t.Fatalf("Publish(%s): %v", topic, err)
		}
		d := receiveOne(t, cons, 5*time.Second)
		if err := d.Ack(); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	for i := range 20 {
		exchange(busy, cons, "m"+strconv.Itoa(i))
		if got := c.Health(); got.State != mq.HealthDegraded || failedTopic(got) != gone {
			t.Fatalf("Health is %v (%v) after %d messages on %s, want Degraded with the failure of %s, whose subscription is gone",
				got.State, got.Err, i+1, busy, gone)
		}
	}
	provision(t, c, gone, "s")
	exchange(gone, idle, "back")
	if got := c.Health(); got.State != mq.HealthReady {
		t.Errorf("Health is %v (%v) after a message on the subscription that was gone, want Ready", got.State, got.Err)
	}
}

// TestHealthNamesAConsumerThatIsStillFailing is two consumers failing at once.
// Closing one of them takes its failure away and leaves the other's, and Health
// is Ready only when neither is left, although no message has arrived since.
func TestHealthNamesAConsumerThatIsStillFailing(t *testing.T) {
	c, _ := scripted(t)
	first, second := newTopic("first"), newTopic("second")
	one, two := openProvisioned(t, c, first), openProvisioned(t, c, second)
	deleteSubscription(t, c, first)
	waitForFailure(t, c, first)
	// The second fails as soon as its subscription goes, early in the first
	// one's wait for its next pull, so the two take turns at being the latest.
	deleteSubscription(t, c, second)
	waitForFailure(t, c, second)
	if err := two.Close(); err != nil {
		t.Fatalf("closing the second consumer: %v", err)
	}
	if got := c.Health(); got.State != mq.HealthDegraded || failedTopic(got) != first {
		t.Fatalf("Health is %v (%v) with the consumer of %s still failing, want Degraded with its failure", got.State, got.Err, first)
	}
	if err := one.Close(); err != nil {
		t.Fatalf("closing the first consumer: %v", err)
	}
	if got := c.Health(); got.State != mq.HealthReady {
		t.Fatalf("Health is %v (%v) after both failing consumers closed, want Ready: nothing is pulling their subscriptions", got.State, got.Err)
	}
}

// TestAnIdleConsumerRecoversOnceItsPullHoldsUp is the consumer nobody publishes
// to. Its pull is refused while a permission is missing and accepted once it is
// granted, and no message arrives to prove it. Its failure was cleared by the
// other consumers' messages, and without any it stayed for good. It ends now
// when nothing has renewed it for a minute.
func TestAnIdleConsumerRecoversOnceItsPullHoldsUp(t *testing.T) {
	var clk testClock
	clk.set(time.Now())
	c, srv := scripted(t, func(cfg *gps.Config) { cfg.Clock = &clk })
	var granted atomic.Bool
	var accepted atomic.Int32
	srv.ReceiveErr = func(string) error {
		if !granted.Load() {
			return status.Error(codes.PermissionDenied, "injected: the credential may not read the subscription")
		}
		accepted.Add(1)
		return nil
	}
	topic := newTopic("idle")
	openProvisioned(t, c, topic)
	waitForFailure(t, c, topic)
	granted.Store(true)
	if !waitUntil(5*time.Second, func() bool { return accepted.Load() > 0 }) {
		t.Fatal("the pull was not started again")
	}
	clk.advance(50 * time.Second)
	if got := c.Health(); got.State != mq.HealthDegraded {
		t.Errorf("Health is %v 50 seconds after the last refused pull, want Degraded: the pull has not held up for long", got.State)
	}
	clk.advance(11 * time.Second)
	if got := c.Health(); got.State != mq.HealthReady {
		t.Errorf("Health is %v (%v) 61 seconds after the last refused pull, want Ready: the pull has run since", got.State, got.Err)
	}
}

// TestAnUndecodableMessageDegradesHealthWhileItComesBack is one message the
// consumer cannot decode on a subscription that receives nothing else. Its
// failure outlasts the deadline after which such a message comes back, so
// Health does not read Ready between two deliveries of it, and it ends once the
// dead-letter policy has taken the message away.
func TestAnUndecodableMessageDegradesHealthWhileItComesBack(t *testing.T) {
	const attempts = 5
	var clk testClock
	clk.set(time.Now())
	dlq := newTopic("undecodable-dlq")
	c, srv := scripted(t, func(cfg *gps.Config) {
		cfg.Clock = &clk
		cfg.DeadLetterTopic = dlq
		cfg.MaxDeliveryAttempts = attempts
	})
	var nacks atomic.Int64
	srv.NackErr = func(string) error {
		if nacks.Add(1) >= attempts {
			return errors.New("injected: the dead-letter policy has moved the message")
		}
		return nil
	}
	topic := newTopic("undecodable")
	provision(t, c, topic, "s")
	publishUndecodable(t, srv, topic)
	cons, err := c.Consumer(t.Context(), mq.ConsumerConfig{
		Topic: topic, Subscription: "s", Metadata: mq.MetadataPortableEnvelope, AckDeadline: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	defer func() { _ = cons.Close() }()
	waitNacks(t, &nacks, attempts, 5*time.Second)
	clk.advance(80 * time.Second)
	if got := c.Health(); got.State != mq.HealthDegraded {
		t.Errorf("Health is %v 80 seconds after an undecodable message with a deadline of 30, want Degraded: "+
			"without a dead-letter policy it would be back by now, and have been reported once", got.State)
	}
	clk.advance(11 * time.Second)
	if got := c.Health(); got.State != mq.HealthReady {
		t.Errorf("Health is %v (%v) 91 seconds after the last delivery of the undecodable message, want Ready", got.State, got.Err)
	}
}

// openProvisioned creates a topic and its subscription "s" and opens a consumer
// on it, closed by the test's cleanup.
func openProvisioned(t *testing.T, c *mq.Client, topic string) *mq.ConsumerHandle {
	t.Helper()
	provision(t, c, topic, "s")
	cons, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: topic, Subscription: "s"})
	if err != nil {
		t.Fatalf("Consumer(%s): %v", topic, err)
	}
	t.Cleanup(func() { _ = cons.Close() })
	return cons
}

// deleteSubscription deletes a topic's subscription "s".
func deleteSubscription(t *testing.T, c *mq.Client, topic string) {
	t.Helper()
	admin, err := c.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	if err := admin.DeleteSubscription(t.Context(), topic, "s"); err != nil {
		t.Fatalf("DeleteSubscription(%s): %v", topic, err)
	}
}

// waitForFailure waits until Health is Degraded with a failed pull of topic.
func waitForFailure(t *testing.T, c *mq.Client, topic string) {
	t.Helper()
	if !waitUntil(10*time.Second, func() bool {
		got := c.Health()
		return got.State == mq.HealthDegraded && failedTopic(got) == topic
	}) {
		got := c.Health()
		t.Fatalf("Health is %v (%v), want Degraded with the failed pulls of %s", got.State, got.Err, topic)
	}
}

// failedTopic is the topic the failure in a health snapshot names.
func failedTopic(s mq.HealthSnapshot) string {
	oe, ok := errors.AsType[*mq.OpError](s.Err)
	if !ok {
		return ""
	}
	return oe.Topic
}

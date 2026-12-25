package kafka_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	kq "github.com/iqhive/iqmq/drivers/kafka"
)

// openLooking opens a client whose consumers look for a missing topic ten times
// a second, and for new partitions every second. franz-go does so every five
// seconds and every five minutes by default.
func openLooking(t *testing.T, cl *kfake.Cluster) *mq.Client {
	t.Helper()
	kcl, err := kgo.NewClient(kgo.SeedBrokers(cl.ListenAddrs()...),
		kgo.MetadataMinAge(100*time.Millisecond), kgo.MetadataMaxAge(time.Second))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	c, err := kq.OpenWithClient(t.Context(), kcl, driverkit.ClientOwned, config(cl))
	if err != nil {
		kcl.Close()
		t.Fatalf("OpenWithClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// makeTopic creates topic beside every client under test, as another process
// does.
func makeTopic(t *testing.T, cl *kfake.Cluster, topic string, partitions int32) {
	t.Helper()
	if err := cl.CreateTopic(topic, partitions, nil); err != nil {
		t.Fatalf("creating %s: %v", topic, err)
	}
}

// receiveBodies receives and acknowledges n records, or as many as arrive
// within ten seconds, and is their bodies, sorted.
func receiveBodies(t *testing.T, cons *mq.ConsumerHandle, n int) []string {
	t.Helper()
	var got []string
	receiveN(t, cons, n, 10*time.Second, func(d *mq.Delivery) error {
		got = append(got, string(d.Body))
		return d.Ack()
	})
	slices.Sort(got)
	return got
}

// saysMissing reports whether h is Degraded because a topic is missing.
func saysMissing(h mq.HealthSnapshot) bool {
	return h.State == mq.HealthDegraded && mq.IsTopicNotFound(h.Err)
}

// TestAConsumerOpenedBeforeItsTopicExistsReceivesAllOfIt: a consumer opened
// before its topic existed resolved its start position when the group assigned
// it the partitions, some seconds after the topic was made, so it skipped what
// was published in between: with the default start everything, and with a start
// by time or by sequence some of it. The health said that the topic was missing
// for one commit interval. The topic holds nothing older than the open, so the
// consumer starts at its beginning whatever the start position, and the health
// is Degraded until the topic is there.
func TestAConsumerOpenedBeforeItsTopicExistsReceivesAllOfIt(t *testing.T) {
	t.Parallel()
	const sub = "g-early"
	for _, start := range []struct {
		name string
		at   mq.StartPosition
	}{
		{"the default", mq.StartPosition{}},
		{"latest", mq.StartLatest()},
		{"earliest", mq.StartEarliest()},
		{"a sequence", mq.StartAtSequence(2)},
		{"a time", mq.StartAt(time.Now().Add(time.Hour))},
	} {
		t.Run(start.name, func(t *testing.T) {
			t.Parallel()
			topic := newTopic("early")
			cl := cluster(t, 1, nil)
			c := openLooking(t, cl)
			cons := consumerFrom(t, c, topic, sub, start.at)
			// Several commit rounds, and several looks for the topic.
			time.Sleep(500 * time.Millisecond)
			if h := c.Health(); !saysMissing(h) {
				t.Errorf("Health while the topic is missing = %v (%v), want Degraded, naming the topic", h.State, h.Err)
			}

			// What is published before the group assigns the topic is owed too.
			release := holdAssignment(t, cl)
			makeTopic(t, cl, topic, 2)
			publisher := openOn(t, cl)
			want := []string{"r0", "r1", "r2", "r3", "r4", "r5"}
			for i, body := range want {
				publishTo(t, publisher, topic, i%2, body)
			}
			release()
			if got := receiveBodies(t, cons, len(want)); !slices.Equal(got, want) {
				t.Fatalf("received %q of the topic made after the open, want %q", got, want)
			}
			waitFor(t, 5*time.Second, "Ready once the topic is consumed", func() bool { return c.Health().State == mq.HealthReady })
		})
	}
}

// TestAPartitionAddedAfterTheOpenIsReadFromItsBeginning is the test above for a
// partition: the start position the consumer opened with says nothing of one
// the topic did not have.
func TestAPartitionAddedAfterTheOpenIsReadFromItsBeginning(t *testing.T) {
	t.Parallel()
	const sub = "g-grown"
	for _, start := range []struct {
		name string
		at   mq.StartPosition
	}{
		{"latest", mq.StartLatest()},
		{"a sequence", mq.StartAtSequence(2)},
		{"a time", mq.StartAt(time.Now().Add(time.Hour))},
	} {
		t.Run(start.name, func(t *testing.T) {
			t.Parallel()
			topic := newTopic("grown")
			cl := cluster(t, 1, []string{topic})
			c := openLooking(t, cl)
			cons := consumerFrom(t, c, topic, sub, start.at)
			publishTo(t, openOn(t, cl), topic, 0, "before")
			if got := receiveBodies(t, cons, 1); !slices.Equal(got, []string{"before"}) {
				t.Fatalf("received %q, want the record of the partition there was", got)
			}

			release := holdAssignment(t, cl)
			growTo(t, cl, topic, 2) // which publishes "p0" and "p1", one to each partition
			release()
			if got, want := receiveBodies(t, cons, 2), []string{"p0", "p1"}; !slices.Equal(got, want) {
				t.Errorf("received %q once the topic had grown, want %q", got, want)
			}
		})
	}
}

// TestAMissingTopicStopsNobodyElseInItsGroup: a group spans topics, and a
// consumer whose topic is missing must cost the others of its name nothing. The
// topic starts at its beginning when it appears, although the group is live by
// then and takes no position from outside it.
func TestAMissingTopicStopsNobodyElseInItsGroup(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	orders, payments := newTopic("orders"), newTopic("payments")
	cl := cluster(t, 1, []string{orders})
	c, publisher := openLooking(t, cl), openOn(t, cl)
	missing := consumerOn(t, c, payments, sub)
	existing := consumerOn(t, c, orders, sub)

	publish(t, publisher, orders, &mq.Message{Body: []byte("order")})
	if got := receiveBodies(t, existing, 1); !slices.Equal(got, []string{"order"}) {
		t.Fatalf("the consumer of the topic that exists received %q while the other's is missing, want its record", got)
	}
	if h := c.Health(); !saysMissing(h) {
		t.Errorf("Health while one consumer's topic is missing = %v (%v), want Degraded, naming the topic", h.State, h.Err)
	}

	release := holdAssignment(t, cl)
	makeTopic(t, cl, payments, 1)
	publish(t, publisher, payments, &mq.Message{Body: []byte("payment")})
	release()
	if got := receiveBodies(t, missing, 1); !slices.Equal(got, []string{"payment"}) {
		t.Errorf("the consumer of the topic that appeared received %q, want its record", got)
	}
	publish(t, publisher, orders, &mq.Message{Body: []byte("order-2")})
	if got := receiveBodies(t, existing, 1); !slices.Equal(got, []string{"order-2"}) {
		t.Errorf("the other consumer received %q once the topic had appeared, want its record", got)
	}
	waitFor(t, 5*time.Second, "Ready once both topics are consumed", func() bool { return c.Health().State == mq.HealthReady })
}

// TestATopicDeletedUnderAnOpenConsumerIsReported: a consumer keeps the
// partitions it was assigned when its topic is deleted, and its fetches fail.
// franz-go retries those failures and kept them to itself, so the health was
// Ready while there was nothing left to read.
func TestATopicDeletedUnderAnOpenConsumerIsReported(t *testing.T) {
	t.Parallel()
	const sub = "g-deleted"
	topic := newTopic("deleted")
	cl := cluster(t, 1, []string{topic})
	c := openOn(t, cl)
	cons := liveOn(t, c, topic, sub)
	waitFor(t, 5*time.Second, "the consumer's commit", func() bool { return positionOf(cl, sub, topic, 0) == 1 })
	if err := cl.DeleteTopic(topic); err != nil {
		t.Fatalf("deleting %s: %v", topic, err)
	}
	waitFor(t, 10*time.Second, "the health to say that the topic is missing", func() bool {
		_, _ = tryReceiveOne(t, cons, 50*time.Millisecond)
		return saysMissing(c.Health())
	})
	if err := cons.Close(); err != nil {
		t.Errorf("Close = %v", err)
	}
	if h := c.Health(); h.State != mq.HealthReady {
		t.Errorf("Health once the consumer of the deleted topic has closed = %v (%v), want Ready", h.State, h.Err)
	}
}

// TestATopicDeletedUnderASharedGroupIsReported: a group's leader that consumes
// another topic, and counts the group's topics after one was deleted, leaves
// the deleted one's consumer with no partition. None of its fetches fails then,
// and the health was Ready while it received nothing.
func TestATopicDeletedUnderASharedGroupIsReported(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	orders, payments := newTopic("orders"), newTopic("payments")
	cl := cluster(t, 1, []string{orders, payments})
	leader := liveOn(t, openLooking(t, cl), orders, sub)
	c := openLooking(t, cl)
	cons := liveOn(t, c, payments, sub)
	waitFor(t, 5*time.Second, "the consumer's commit", func() bool { return positionOf(cl, sub, payments, 0) == 1 })

	if err := cl.DeleteTopic(payments); err != nil {
		t.Fatalf("deleting %s: %v", payments, err)
	}
	// The leader joins again because its own topic has grown. It counts the
	// other topics again, as a new leader does, because that join fails.
	f := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.JoinGroup}, Group: sub, Err: kerr.UnknownServerError})
	defer f.Remove()
	growTo(t, cl, orders, 2)
	if got, want := receiveBodies(t, leader, 2), []string{"p0", "p1"}; !slices.Equal(got, want) {
		t.Fatalf("the consumer of the other topic received %q once it had grown, want %q", got, want)
	}

	// Nothing receives from the consumer here, so no fetch of it can say so.
	waitFor(t, 10*time.Second, "the health to say that the topic is missing", func() bool { return saysMissing(c.Health()) })
	if d, err := tryReceiveOne(t, cons, 500*time.Millisecond); err == nil {
		t.Fatalf("received %q of a topic that was deleted", d.Body)
	}
	if h := c.Health(); !saysMissing(h) {
		t.Errorf("Health after the consumer went on receiving = %v (%v), want Degraded, naming the topic", h.State, h.Err)
	}
}

// TestAConsumerWithoutAPartitionHoldsNobodyUp: a consumer that its group has
// left without a partition asks whether the topic is still there. It asked in
// the assignment's callback, which the group waits for, so while no broker
// answered, a partition whose consumer had closed was assigned to nobody until
// the RequestTimeout had run out.
func TestAConsumerWithoutAPartitionHoldsNobodyUp(t *testing.T) {
	t.Parallel()
	const sub = "g-waiting"
	topic := newTopic("waiting")
	cl := cluster(t, 1, []string{topic})
	c := openOn(t, cl)
	owner := liveOn(t, c, topic, sub)

	release := holdAssignment(t, cl)
	next := consumerOn(t, openOn(t, cl, func(cfg *kq.Config) { cfg.RequestTimeout = 30 * time.Second }), topic, sub)
	waitFor(t, 5*time.Second, "both consumers in the group", func() bool { return len(cl.GroupInfo(sub).Members) == 2 })
	holdRequests(t, cl, kmsg.Metadata)
	release()
	members(t, cl, sub, 2)
	if err := owner.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	publish(t, c, topic, &mq.Message{Body: []byte("after-open")})
	receiveAfterOpen(t, next)
}

// TestClosingAConsumerWhoseTopicIsMissing: what the health says of a missing
// topic ends with the consumer that wanted it.
func TestClosingAConsumerWhoseTopicIsMissing(t *testing.T) {
	t.Parallel()
	c := openLooking(t, cluster(t, 1, nil))
	cons := consumerOn(t, c, newTopic("early-close"), "g-early-close")
	if h := c.Health(); h.State != mq.HealthDegraded {
		t.Errorf("Health while the topic is missing = %v (%v), want Degraded", h.State, h.Err)
	}
	if err := cons.Close(); err != nil {
		t.Errorf("Close = %v", err)
	}
	if h := c.Health(); h.State != mq.HealthReady {
		t.Errorf("Health once the consumer of the missing topic has closed = %v (%v), want Ready", h.State, h.Err)
	}
}

// TestATopicOneBrokerDoesNotReportIsNotTakenForNew: a broker can answer that a
// topic does not exist when it has not learned of it yet, while the others
// report it. Taken for a new topic, one with a history would be delivered from
// its beginning to a consumer that asked for what is published from now on.
func TestATopicOneBrokerDoesNotReportIsNotTakenForNew(t *testing.T) {
	t.Parallel()
	topic := newTopic("lagging")
	cl := cluster(t, 1, []string{topic})
	c := openOn(t, cl)
	publishBodies(t, c, topic, "old-0", "old-1", "old-2")

	reader := openOn(t, cl)
	f := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Metadata}, Topic: topic, Err: kerr.UnknownTopicOrPartition, Count: 2})
	defer f.Remove()
	release := holdAssignment(t, cl)
	cons := consumerOn(t, reader, topic, "g-lagging")
	if n := f.Hits(); n != 2 {
		t.Fatalf("the open met %d answers that the topic does not exist, want 2", n)
	}
	if h := reader.Health(); h.State != mq.HealthReady {
		t.Errorf("Health once a broker has reported the topic = %v (%v), want Ready", h.State, h.Err)
	}
	publish(t, c, topic, &mq.Message{Body: []byte("after-open")})
	release()
	receiveAfterOpen(t, cons)
}

// TestATopicMadeAgainIsReadOnceItsConsumerIsReopened: franz-go does not take a
// topic deleted and made again under an open consumer for the one it consumes,
// so the consumer receives nothing of it. The health says so, and a consumer
// opened afterwards starts by its own start position, because Kafka drops a
// group's positions on a topic it deletes.
func TestATopicMadeAgainIsReadOnceItsConsumerIsReopened(t *testing.T) {
	t.Parallel()
	const sub = "g-again"
	topic := newTopic("again")
	cl := cluster(t, 1, []string{topic})
	c := openLooking(t, cl)
	cons := liveOn(t, c, topic, sub)
	// A position still to be committed when the topic goes is one that Close
	// has to report.
	waitFor(t, 5*time.Second, "the consumer's commit", func() bool { return positionOf(cl, sub, topic, 0) == 1 })

	recreate(t, cl, topic)
	want := []string{"new-0", "new-1", "new-2"}
	publishBodies(t, openOn(t, cl), topic, want...)
	var got *mq.Delivery
	waitFor(t, 20*time.Second, "the health to report the topic", func() bool {
		if d, err := tryReceiveOne(t, cons, 100*time.Millisecond); err == nil {
			got = d
		}
		return got != nil || c.Health().State == mq.HealthDegraded
	})
	if got != nil {
		t.Fatalf("the open consumer received %q of the topic made again", got.Body)
	}
	if err := c.Health().Err; !errors.Is(err, kerr.UnknownTopicID) {
		t.Errorf("Health of the consumer of a topic made again = %v, want UNKNOWN_TOPIC_ID", err)
	}
	if err := cons.Close(); err != nil {
		t.Errorf("Close = %v", err)
	}
	if got := receiveBodies(t, consumerFrom(t, c, topic, sub, mq.StartEarliest()), len(want)); !slices.Equal(got, want) {
		t.Errorf("the reopened consumer received %q, want %q", got, want)
	}
}

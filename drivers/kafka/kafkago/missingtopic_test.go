package kafkago_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	segkafka "github.com/segmentio/kafka-go"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	kq "github.com/iqhive/iqmq/drivers/kafka/kafkago"
)

// quickLooks makes the group's leader look at the client's metadata ten times
// a second. The tests that use it count rebalances, so a member the machine
// held up for a moment must not lose its session.
func quickLooks(cfg *kq.Config) {
	cfg.MetadataTTL = 100 * time.Millisecond
	cfg.PartitionWatchInterval = 100 * time.Millisecond
	cfg.SessionTimeout = 10 * time.Second
}

// watching is quickLooks with Config.WatchPartitionChanges.
func watching(cfg *kq.Config) {
	quickLooks(cfg)
	cfg.WatchPartitionChanges = true
}

// generation waits for the group to be stable with members, and is the number
// of its generation.
func generation(t *testing.T, cl *kfake.Cluster, group string, members int) int32 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	info, err := cl.WaitGroupStable(ctx, group, members)
	if err != nil {
		t.Fatalf("waiting for %s to be stable with %d members: %v", group, members, err)
	}
	return info.Epoch
}

// makeTopic creates topic beside every client under test, as another process
// does, and returns once c's metadata holds it.
func makeTopic(t *testing.T, cl *kfake.Cluster, c *mq.Client, topic string, partitions int32) {
	t.Helper()
	if err := cl.CreateTopic(topic, partitions, nil); err != nil {
		t.Fatalf("creating %s: %v", topic, err)
	}
	awaitListed(t, adminFor(t, c), topic)
}

// adminFor is c's administrative surface.
func adminFor(t *testing.T, c *mq.Client) mq.Admin {
	t.Helper()
	adm, err := c.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	return adm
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

// TestAConsumerOpenedBeforeItsTopicExistsStartsOnItsOwn: a group assigns the
// partitions its leader can see, so a consumer that opened before its topic
// existed was assigned nothing, and nothing had the group assign again: it
// received nothing for as long as the group was stable, with its health Ready.
// With Config.WatchPartitionChanges the group rebalanced without a pause
// instead. The consumer now starts once the topic is there, at the topic's
// beginning whatever its start position, because the topic holds nothing older
// than the open, and the health says that the topic is missing until then.
func TestAConsumerOpenedBeforeItsTopicExistsStartsOnItsOwn(t *testing.T) {
	t.Parallel()
	const sub = "g-early"
	for _, start := range []struct {
		name string
		at   mq.StartPosition
	}{
		{"latest", mq.StartLatest()},
		{"earliest", mq.StartEarliest()},
		{"a sequence", mq.StartAtSequence(2)},
		{"a time", mq.StartAt(time.Now().Add(time.Hour))},
	} {
		for _, watch := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, watching %v", start.name, watch), func(t *testing.T) {
				t.Parallel()
				topic := newTopic("early")
				cl := cluster(t, 1, nil)
				c, b := openPair(t, cl, quickLooks, func(cfg *kq.Config) { cfg.WatchPartitionChanges = watch })
				cons := consumerFrom(t, c, topic, sub, start.at)
				formed := generation(t, cl, sub, 1)
				// Several commit rounds and several looks for the topic.
				time.Sleep(500 * time.Millisecond)
				if h := b.Health(); h.State != mq.HealthDegraded || !mq.IsTopicNotFound(h.Err) {
					t.Errorf("Health while the topic is missing = %v (%v), want Degraded, naming the topic", h.State, h.Err)
				}
				if g := cl.GroupInfo(sub).Epoch; g != formed {
					t.Errorf("the group went from generation %d to %d while the topic was missing, want no rebalance", formed, g)
				}

				// What is published before the group assigns the topic is
				// owed too.
				release := holdAssignment(t, cl)
				publisher := openOn(t, cl)
				makeTopic(t, cl, publisher, topic, 2)
				want := []string{"r0", "r1", "r2", "r3", "r4", "r5"}
				for i, body := range want {
					publishTo(t, publisher, topic, i%2, body)
				}
				release()
				if got := receiveBodies(t, cons, len(want)); !slices.Equal(got, want) {
					t.Fatalf("received %q of the topic made after the open, want %q", got, want)
				}
				waitFor(t, 5*time.Second, "Ready once the topic is consumed", func() bool { return b.Health().State == mq.HealthReady })
				if n := b.Reconnects(); n != 1 {
					t.Errorf("the consumer rejoined its group %d times, want once, for the topic", n)
				}
			})
		}
	}
}

// TestEveryMemberIsAssignedATopicThatAppears is the test above for a service
// of three replicas: only the group's leader can have the group assign again,
// and it does so for all of them.
func TestEveryMemberIsAssignedATopicThatAppears(t *testing.T) {
	t.Parallel()
	const sub = "g-early-fleet"
	topic := newTopic("early-fleet")
	cl := cluster(t, 1, nil)
	members := make([]*mq.ConsumerHandle, 3)
	for i := range members {
		members[i] = consumerOn(t, openOn(t, cl, quickLooks), topic, sub)
	}
	generation(t, cl, sub, len(members))

	publisher := openOn(t, cl)
	makeTopic(t, cl, publisher, topic, int32(len(members)))
	want := make([]string, len(members))
	for p := range want {
		want[p] = "p" + strconv.Itoa(p)
		publishTo(t, publisher, topic, p, want[p])
	}
	got := make([]string, len(members))
	for i, m := range members {
		d, err := tryReceiveOne(t, m, 10*time.Second)
		if err != nil {
			t.Fatalf("member %d received nothing of the topic (%v)", i, err)
		}
		got[i] = string(d.Body)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("the members received %q, want one partition each: %q", got, want)
	}
}

// TestASpareMemberThatSeesATopicLastIsReady: the leader can see a topic before
// another member does, and have it assigned while that member's metadata still
// lacks it. If the member is assigned none of the topic's partitions, nothing
// the group does afterwards tells it that the topic is there, and its health
// must not call the topic missing for as long as the group is stable.
func TestASpareMemberThatSeesATopicLastIsReady(t *testing.T) {
	t.Parallel()
	const sub = "g-early-spare"
	topic := newTopic("early-spare")
	cl := cluster(t, 1, nil)
	backends := make([]*kq.Backend, 3)
	leader, b := openPair(t, cl, quickLooks)
	consumerOn(t, leader, topic, sub)
	generation(t, cl, sub, 1)
	backends[0] = b
	// One partition for three members leaves one of these two without at least.
	for i := 1; i < len(backends); i++ {
		c, b := openPair(t, cl, quickLooks, func(cfg *kq.Config) { cfg.MetadataTTL = 2 * time.Second })
		consumerOn(t, c, topic, sub)
		backends[i] = b
	}
	generation(t, cl, sub, len(backends))

	makeTopic(t, cl, leader, topic, 1)
	for i, b := range backends {
		waitFor(t, 10*time.Second, fmt.Sprintf("member %d to be Ready once the topic is there", i), func() bool { return b.Health().State == mq.HealthReady })
	}
}

// TestAMissingTopicStopsNobodyElseInItsGroup: a group spans topics, and one
// missing topic failed the leader's read of all of them, so a consumer that
// opened on a topic that did not exist took the partitions of every other
// consumer of the same name, for good. Which of the two leads the group must
// make no difference, to the topic that is there or to the one that appears.
func TestAMissingTopicStopsNobodyElseInItsGroup(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	for _, early := range []bool{false, true} {
		name := "the consumer of the existing topic leads"
		if early {
			name = "the consumer of the missing topic leads"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			orders, payments := newTopic("orders"), newTopic("payments")
			cl := cluster(t, 1, []string{orders})
			c, b := openPair(t, cl, quickLooks)
			var existing, missing *mq.ConsumerHandle
			if early {
				missing = consumerOn(t, c, payments, sub)
				generation(t, cl, sub, 1)
				existing = consumerOn(t, c, orders, sub)
			} else {
				existing = liveOn(t, c, orders, sub)
				missing = consumerOn(t, c, payments, sub)
			}
			generation(t, cl, sub, 2)

			publish(t, c, orders, &mq.Message{Body: []byte("order")})
			if got := receiveBodies(t, existing, 1); !slices.Equal(got, []string{"order"}) {
				t.Fatalf("the consumer of the topic that exists received %q while the other's is missing, want its record", got)
			}
			if h := b.Health(); h.State != mq.HealthDegraded || !mq.IsTopicNotFound(h.Err) {
				t.Errorf("Health while one consumer's topic is missing = %v (%v), want Degraded, naming the topic", h.State, h.Err)
			}

			makeTopic(t, cl, c, payments, 1)
			publish(t, c, payments, &mq.Message{Body: []byte("payment")})
			if got := receiveBodies(t, missing, 1); !slices.Equal(got, []string{"payment"}) {
				t.Errorf("the consumer of the topic that appeared received %q, want its record", got)
			}
			publish(t, c, orders, &mq.Message{Body: []byte("order-2")})
			if got := receiveBodies(t, existing, 1); !slices.Equal(got, []string{"order-2"}) {
				t.Errorf("the other consumer received %q once the topic had appeared, want its record", got)
			}
			waitFor(t, 5*time.Second, "Ready once both topics are consumed", func() bool { return b.Health().State == mq.HealthReady })
		})
	}
}

// TestAStandbyMemberIsReadyAndCausesNoRebalance: a member beyond the topic's
// partitions is assigned nothing while the topic exists, which is no failure
// and nothing another assignment would change.
func TestAStandbyMemberIsReadyAndCausesNoRebalance(t *testing.T) {
	t.Parallel()
	for name, looks := range map[string]func(*kq.Config){"by default": quickLooks, "watching": watching} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const sub = "g-standby"
			topic := newTopic("standby")
			cl := cluster(t, 1, []string{topic})
			first, a := openPair(t, cl, looks)
			second, b := openPair(t, cl, looks)
			consumerOn(t, first, topic, sub)
			generation(t, cl, sub, 1)
			consumerOn(t, second, topic, sub)
			formed := generation(t, cl, sub, 2)
			// Several looks at the metadata.
			time.Sleep(500 * time.Millisecond)
			if g := cl.GroupInfo(sub).Epoch; g != formed {
				t.Errorf("the group went from generation %d to %d with nothing changed", formed, g)
			}
			if ha, hb := a.Health(), b.Health(); ha.State != mq.HealthReady || hb.State != mq.HealthReady {
				t.Errorf("Health of the two members = %v (%v) and %v (%v), want both Ready", ha.State, ha.Err, hb.State, hb.Err)
			}
		})
	}
}

// TestClosingAConsumerWhoseTopicIsMissing: the wait for the topic ends with
// the consumer, and so does what the health said of it.
func TestClosingAConsumerWhoseTopicIsMissing(t *testing.T) {
	t.Parallel()
	const sub = "g-early-close"
	topic := newTopic("early-close")
	cl := cluster(t, 1, nil)
	c, b := openPair(t, cl, quickLooks)
	cons := consumerOn(t, c, topic, sub)
	generation(t, cl, sub, 1)
	closed := make(chan error, 1)
	go func() { closed <- cons.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Errorf("Close = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close has not returned after 5s while the topic is missing")
	}
	if h := b.Health(); h.State != mq.HealthReady {
		t.Errorf("Health once the consumer of the missing topic has closed = %v (%v), want Ready", h.State, h.Err)
	}
	// It left no position either, having been assigned no partition.
	makeTopic(t, cl, c, topic, 1)
	if at := positionOf(cl, sub, topic, 0); at != -1 {
		t.Errorf("the group's position on a topic it never consumed = %d, want none", at)
	}
}

// TestANewPartitionIsAssignedWhicheverMemberLeads: Config.WatchPartitionChanges
// has the group take up the partitions a topic gains. Each member watched its
// own topic, and the coordinator answers a member that is not the leader with
// the assignment it had, so in a group that spans topics a grown one was taken
// up only when the leader consumed it. The new partition is newer than the
// open, so what it held before it was assigned is delivered as well.
func TestANewPartitionIsAssignedWhicheverMemberLeads(t *testing.T) {
	t.Parallel()
	for _, shared := range []bool{false, true} {
		name := "the consumer of the topic that grew leads"
		if shared {
			name = "a consumer of another topic leads"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const sub = "billing"
			orders, payments := newTopic("orders"), newTopic("payments")
			cl := cluster(t, 1, []string{orders, payments})
			c := openOn(t, cl, watching)
			if shared {
				liveOn(t, c, orders, sub)
			}
			cons := liveOn(t, c, payments, sub)

			release := holdAssignment(t, cl)
			growTo(t, cl, payments, 2) // which publishes "p0" and "p1", one to each partition
			release()
			if got, want := receiveBodies(t, cons, 2), []string{"p0", "p1"}; !slices.Equal(got, want) {
				t.Errorf("received %q of the topic that grew, want %q", got, want)
			}
		})
	}
}

// TestATopicThatGrowsCausesNoRebalanceByDefault: the leader looks for a topic
// that is missing whatever the configuration, and acts on one that has grown
// only with Config.WatchPartitionChanges. Without it, a new partition waits for
// the group's next rebalance.
func TestATopicThatGrowsCausesNoRebalanceByDefault(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	payments := newTopic("payments")
	cl := cluster(t, 1, []string{payments})
	consumerOn(t, openOn(t, cl, quickLooks), payments, sub)
	formed := generation(t, cl, sub, 1)
	growTo(t, cl, payments, 2)
	time.Sleep(time.Second) // for ten looks
	if g := cl.GroupInfo(sub).Epoch; g != formed {
		t.Errorf("the group went from generation %d to %d after its topic grew, want no rebalance", formed, g)
	}
}

// TestATopicMadeAgainStartsAtItsBeginning: a topic deleted while its consumer
// is open is a new one when it is back, and the start the open read from the
// old log says nothing of the new. Kafka drops the group's positions on a topic
// it deletes, so that start is what the consumer went back to.
func TestATopicMadeAgainStartsAtItsBeginning(t *testing.T) {
	t.Parallel()
	const sub = "g-again"
	topic := newTopic("again")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl, quickLooks)
	for i := range 3 {
		publish(t, c, topic, &mq.Message{Body: []byte("old-" + strconv.Itoa(i))})
	}
	cons := consumerOn(t, c, topic, sub)
	generation(t, cl, sub, 1)
	if err := cl.DeleteTopic(topic); err != nil {
		t.Fatalf("deleting %s: %v", topic, err)
	}
	adm := adminFor(t, c)
	waitFor(t, 5*time.Second, "the client's metadata to drop the topic", func() bool { return !listed(t, adm, topic) })
	// Another member that comes and goes has the group assign without it.
	other := consumerOn(t, c, topic, sub)
	generation(t, cl, sub, 2)
	if err := other.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	generation(t, cl, sub, 1)
	waitFor(t, 5*time.Second, "the missing topic in health", func() bool { return mq.IsTopicNotFound(b.Health().Err) })

	release := holdAssignment(t, cl)
	publisher := openOn(t, cl)
	makeTopic(t, cl, publisher, topic, 1)
	want := []string{"new-0", "new-1", "new-2", "new-3", "new-4"}
	for _, body := range want {
		publishTo(t, publisher, topic, 0, body)
	}
	release()
	if got := receiveBodies(t, cons, len(want)); !slices.Equal(got, want) {
		t.Errorf("received %q of the topic made again, want %q", got, want)
	}
}

// TestATopicTheClientMayNotDescribeIsNotTakenForNew: the client's metadata is a
// broker's list of the topics the client may describe, so one it may not is
// missing from it as a topic that does not exist is. Taken for that, it was
// read from its beginning once access was granted: a service deployed before
// its ACLs was handed everything the topic had ever held.
func TestATopicTheClientMayNotDescribeIsNotTakenForNew(t *testing.T) {
	t.Parallel()
	const sub = "g-denied"
	topic := newTopic("denied")
	cl := cluster(t, 1, []string{topic})
	publisher := openOn(t, cl)
	for i := range 3 {
		publish(t, publisher, topic, &mq.Message{Body: []byte("old-" + strconv.Itoa(i))})
	}
	denied := cl.Fault(kfake.Fault{Topic: topic, Err: kerr.TopicAuthorizationFailed, Count: -1})
	defer denied.Remove()
	c, b := openPair(t, cl, quickLooks)
	cons := consumerOn(t, c, topic, sub)
	if h := b.Health(); h.State != mq.HealthDegraded || mq.CodeOf(h.Err) != mq.CodeForbidden {
		t.Errorf("Health while the client may not describe the topic = %v (%v), want Degraded with CodeForbidden", h.State, h.Err)
	}

	denied.Remove()
	var start int64
	waitFor(t, 10*time.Second, "the consumer to commit its start", func() bool {
		start = positionOf(cl, sub, topic, 0)
		return start >= 0
	})
	if start != 3 {
		t.Errorf("a consumer that asked for what is published from now on started at offset %d of a topic with 3 records, want its end", start)
	}
	awaitListed(t, adminFor(t, publisher), topic)
	publish(t, publisher, topic, &mq.Message{Body: []byte("new")})
	if got := string(receiveOne(t, cons, 10*time.Second).Body); got != "new" {
		t.Errorf("first delivery = %q, want %q", got, "new")
	}
}

// TestATopicTheMetadataDoesNotHoldYetIsNotTakenForNew: the client's metadata is
// also up to a Config.MetadataTTL old, and only as good as the broker it came
// from. A topic it does not hold for either reason can hold records from before
// the open, and a consumer that asked for what is published from then on was
// handed them. The open now waits for the metadata to hold a topic that any of
// the brokers it asks has.
func TestATopicTheMetadataDoesNotHoldYetIsNotTakenForNew(t *testing.T) {
	t.Parallel()
	for _, lagging := range []bool{false, true} {
		name := "created since the metadata was read"
		if lagging {
			name = "not known to the broker it came from"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			topic := newTopic("behind")
			cl := cluster(t, 1, nil, kfake.NumBrokers(3))
			first, others := cl.ListenAddrs()[:1], cl.ListenAddrs()[1:]
			c := openOn(t, cl, func(cfg *kq.Config) { cfg.Brokers, cfg.MetadataTTL = first, 2*time.Second })
			reported := func() bool { return true }
			if lagging {
				reported, _ = notReportedFor(t, cl, topic, time.Second, 0)
			}
			if err := cl.CreateTopic(topic, 1, nil); err != nil {
				t.Fatalf("creating %s: %v", topic, err)
			}
			publisher := openOn(t, cl, func(cfg *kq.Config) { cfg.Brokers = others })
			publish(t, publisher, topic, &mq.Message{Body: []byte("before")})

			cons := consumerOn(t, c, topic, "g-behind")
			if !reported() {
				t.Error("the open returned while the client's metadata did not hold a topic that exists")
			}
			publish(t, publisher, topic, &mq.Message{Body: []byte("after-open")})
			receiveAfterOpen(t, cons)
		})
	}
}

// TestAMissingTopicBesideABorrowedWriter: a borrowed writer's transport is its
// caller's, so the brokers are asked for a missing topic without the links the
// driver's own transport dials through.
func TestAMissingTopicBesideABorrowedWriter(t *testing.T) {
	t.Parallel()
	topic := newTopic("borrowed-missing")
	cl := cluster(t, 1, nil)
	tr := &segkafka.Transport{MetadataTTL: 100 * time.Millisecond}
	t.Cleanup(tr.CloseIdleConnections)
	w := borrowedWriter(t, cl, func(w *segkafka.Writer) { w.Transport = tr })
	c, err := kq.OpenWithWriter(t.Context(), w, driverkit.ClientOwned, config(cl, quickLooks))
	if err != nil {
		t.Fatalf("OpenWithWriter: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	cons := consumerOn(t, c, topic, "g-borrowed-missing")
	if h := c.Health(); h.State != mq.HealthDegraded || !mq.IsTopicNotFound(h.Err) {
		t.Errorf("Health while the topic is missing = %v (%v), want Degraded, naming the topic", h.State, h.Err)
	}
	makeTopic(t, cl, c, topic, 1)
	publish(t, c, topic, &mq.Message{Body: []byte("after-open")})
	receiveAfterOpen(t, cons)
}

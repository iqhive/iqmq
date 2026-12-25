package kafka_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	kq "github.com/iqhive/iqmq/drivers/kafka"
)

// noTopicIDs is a cluster that speaks Kafka 2.7's protocol, which has no
// topic IDs. franz-go refuses a recreated topic outright when the broker has
// them, and on a broker without them a recreated topic is a log that lost
// records under the consumer: the fetch is out of range, franz-go resets the
// partition and reports ErrDataLoss.
func noTopicIDs() kfake.Opt { return kfake.MaxVersions(kversion.V2_7_0()) }

// recreate deletes topic and creates it again with one partition, which is
// the plainest way to put a live consumer's position past the end of its log.
func recreate(tb testing.TB, c *kfake.Cluster, topic string) {
	tb.Helper()
	if err := c.DeleteTopic(topic); err != nil {
		tb.Fatalf("deleting %s: %v", topic, err)
	}
	if err := c.CreateTopic(topic, 1, nil); err != nil {
		tb.Fatalf("recreating %s: %v", topic, err)
	}
}

// publishBodies publishes one message per body, in order.
func publishBodies(tb testing.TB, cl *mq.Client, topic string, bodies ...string) {
	tb.Helper()
	for _, body := range bodies {
		publish(tb, cl, topic, &mq.Message{Body: []byte(body)})
	}
}

// receiveEach receives n deliveries, or as many as arrive within budget, each
// into a slot of its own. receiveN reuses its buffer from one Receive to the
// next, so a delivery a test holds there is overwritten by a later one.
func receiveEach(tb testing.TB, c *mq.ConsumerHandle, n int, budget time.Duration) []mq.Delivery {
	tb.Helper()
	ctx, cancel := context.WithTimeout(tb.Context(), budget)
	defer cancel()
	dst := make([]mq.Delivery, n)
	got := 0
	for got < n {
		m, err := c.Receive(ctx, dst[got:])
		got += m
		if err != nil {
			break
		}
	}
	return dst[:got]
}

// numbered is n bodies named prefix0, prefix1 and so on.
func numbered(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = prefix + strconv.Itoa(i)
	}
	return out
}

// deleteRecordsBefore moves the log start of partition 0 of topic to off, as
// a retention sweep does.
func deleteRecordsBefore(t *testing.T, c *kfake.Cluster, topic string, off int64) {
	t.Helper()
	adm, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	req := kmsg.NewPtrDeleteRecordsRequest()
	rt := kmsg.NewDeleteRecordsRequestTopic()
	rt.Topic = topic
	rp := kmsg.NewDeleteRecordsRequestTopicPartition()
	rp.Partition, rp.Offset = 0, off
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	req.TimeoutMillis = 5000
	resp, err := req.RequestWith(t.Context(), adm)
	if err != nil {
		t.Fatalf("DeleteRecords: %v", err)
	}
	for _, rt := range resp.Topics {
		for _, rp := range rt.Partitions {
			if rp.ErrorCode != 0 || rp.LowWatermark != off {
				t.Fatalf("DeleteRecords answered code %d and log start %d, want log start %d", rp.ErrorCode, rp.LowWatermark, off)
			}
		}
	}
}

// TestAPositionRetentionPassedResumesAtTheEarliestRecordLeft is kf8-2. A
// group commits offset 3 of a ten-record partition and closes, and retention
// then deletes offsets 0 to 5, so the group's position is below the log start
// while records 6 to 9, none of them delivered, are still there. A consumer
// that reopens the subscription fetches at 3 and the broker answers
// OFFSET_OUT_OF_RANGE. franz-go resumes such a position at its
// ConsumeResetOffset, which the driver set to the start position, so with the
// default start or StartLatest the partition jumped to the end of the log and
// the four records left were never delivered, without an error; a time start
// after them did the same, and a sequence start inside the log skipped the
// records before it. The position now resumes at the log's earliest offset,
// as on the kafka-go driver, whatever the start position.
func TestAPositionRetentionPassedResumesAtTheEarliestRecordLeft(t *testing.T) {
	for _, tc := range []struct {
		name    string
		deleted int64
		start   mq.StartPosition
		want    string
	}{
		{"nothing deleted", 0, mq.StartPosition{}, "r3"},
		{"the default start", 6, mq.StartPosition{}, "r6"},
		{"StartLatest", 6, mq.StartLatest(), "r6"},
		{"StartEarliest", 6, mq.StartEarliest(), "r6"},
		{"StartAt a time after every record", 6, mq.StartAt(time.Now().Add(time.Hour)), "r6"},
		{"StartAtSequence inside the log", 6, mq.StartAtSequence(8), "r6"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const sub = "g-retention"
			topic := newTopic("retention")
			c := cluster(t, 1, []string{topic})
			cl := openOn(t, c)
			publishBodies(t, cl, topic, numbered("r", 10)...)
			first := consumerFrom(t, cl, topic, sub, mq.StartEarliest())
			if got := receiveN(t, first, 3, 10*time.Second, func(d *mq.Delivery) error { return d.Ack() }); got != 3 {
				t.Fatalf("received %d of the first 3 records", got)
			}
			if err := first.Close(); err != nil { // commits offset 3
				t.Fatalf("Close: %v", err)
			}
			if tc.deleted > 0 {
				deleteRecordsBefore(t, c, topic, tc.deleted)
			}
			again := consumerFrom(t, cl, topic, sub, tc.start)
			d, err := tryReceiveOne(t, again, 10*time.Second)
			if err != nil {
				t.Fatalf("the group's position (3) is below the log start (%d), and the reopened consumer delivered none of the records still in the log (%v): it resumed at the end", tc.deleted, err)
			}
			if string(d.Body) != tc.want {
				t.Errorf("first delivery = %q, want %q, the earliest record not yet delivered", d.Body, tc.want)
			}
		})
	}
}

// After franz-go resets a partition that lost records, the records from
// where it reset to must be delivered even though their offsets are below
// ones the consumer has already consumed. The partition's tracker, still
// based where the old log ended, refused every one of them below that as out
// of order.
//
// The new log is shorter than the old one, so the position is past its end
// however the fetches and the publications interleave.
func TestDataLossRewindDeliversTheNewLog(t *testing.T) {
	topic := newTopic("loss")
	c := cluster(t, 1, []string{topic}, noTopicIDs())
	cl, b := openPair(t, c)
	cons := consumerFrom(t, cl, topic, "loss", mq.StartEarliest())
	publishBodies(t, cl, topic, numbered("a", 5)...)
	if got := receiveN(t, cons, 5, 10*time.Second, func(d *mq.Delivery) error { return d.Ack() }); got != 5 {
		t.Fatalf("received %d of the old log's 5 records", got)
	}
	if at := committedAt(t, c, b, "loss", topic, 0); at != 5 {
		t.Fatalf("the group's position on the old log = %d, want 5", at)
	}

	recreate(t, c, topic)
	want := numbered("b", 3)
	publishBodies(t, cl, topic, want...)
	var got []string
	receiveN(t, cons, len(want), 15*time.Second, func(d *mq.Delivery) error {
		got = append(got, string(d.Body))
		return d.Ack()
	})
	if len(got) != len(want) {
		t.Fatalf("received %q from the recreated topic, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("received %q from the recreated topic, want %q", got, want)
		}
	}
	if at := committedAt(t, c, b, "loss", topic, 0); at != 3 {
		t.Errorf("the group's position with the new log's 3 records settled = %d, want 3", at)
	}
}

// A delivery handed out before the loss must not be settleable once the
// partition has been reset. Its offset now names a record of the new log,
// and completing it would complete a record nobody has processed, which the
// commit would then skip.
//
// a1, a3 and a4 are held across the reset, so the old log's commit is 1, and
// b3 and b4 are held after it, at a3's and a4's offsets. The old deliveries
// must report ErrLeaseLost, and the commit must stop at b3.
func TestDataLossRewindRefusesTheOldLogsDeliveries(t *testing.T) {
	topic := newTopic("loss")
	c := cluster(t, 1, []string{topic}, noTopicIDs())
	cl, b := openPair(t, c)
	cons := consumerFrom(t, cl, topic, "loss-held", mq.StartEarliest())
	publishBodies(t, cl, topic, numbered("a", 7)...)
	old := receiveEach(t, cons, 7, 10*time.Second)
	if len(old) != 7 {
		t.Fatalf("received %d of the old log's 7 records", len(old))
	}
	var held []*mq.Delivery
	for i := range old {
		switch d := &old[i]; d.Info().Offset {
		case 1, 3, 4:
			held = append(held, d)
		default:
			if err := d.Ack(); err != nil {
				t.Fatalf("acknowledging %s: %v", d.Body, err)
			}
		}
	}

	recreate(t, c, topic)
	publishBodies(t, cl, topic, numbered("b", 5)...)
	fresh := receiveEach(t, cons, 5, 15*time.Second)
	if len(fresh) != 5 {
		t.Fatalf("received %d of the recreated topic's 5 records", len(fresh))
	}
	for i := range fresh {
		if d := &fresh[i]; d.Info().Offset < 3 {
			if err := d.Ack(); err != nil {
				t.Fatalf("acknowledging %s: %v", d.Body, err)
			}
		}
	}

	for _, d := range held {
		if err := d.Ack(); !errors.Is(err, mq.ErrLeaseLost) {
			t.Errorf("acknowledging %s from the old log = %v, want ErrLeaseLost", d.Body, err)
		}
	}
	if err := b.Commit(t.Context()); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	commit, ok := c.GroupInfo("loss-held").Commits[topic][0]
	if !ok || commit.Offset != 3 {
		t.Fatalf("the group's committed offset is %+v (present %v), want 3: b3 and b4 are unsettled", commit, ok)
	}
}

// members waits for the group to be stable with n members.
func members(t *testing.T, c *kfake.Cluster, group string, n int) {
	t.Helper()
	waitFor(t, 15*time.Second, "the group to settle", func() bool {
		g := c.GroupInfo(group)
		return g != nil && g.State == "Stable" && len(g.Members) == n
	})
}

// TestDataLossRewindSurvivesARebalance: a topic that is deleted takes the
// group's position with it, and nothing gave the group one in the new log until
// a record of it was settled. A partition that changed hands before that started
// at the end of the new log, or at where its next owner's open had left it, and
// the records its first owner had not settled were never delivered again. Where
// the new log is read from is committed before the first record from there is
// handed out, also when franz-go does not report the loss, because the first owner
// had received nothing of the old log, and when franz-go goes on above the position
// that the first owner had left in the old log.
func TestDataLossRewindSurvivesARebalance(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// before is whether the next owner opens before the topic is made again,
		// and idle whether the first one has received nothing by then. shared is
		// whether a consumer of another topic is in the group when the first one
		// opens. The group refuses the position of its open then, and has none
		// until it assigns it the partition.
		before, idle, shared bool
		// elsewhere is whether another broker leads the new log than led the old
		// one. The first owner has settled 2 of the old log's 5 records then.
		// franz-go asks the new leader where the old log ended, is told where the
		// new one ends, at 3, and goes on from there. The source reads from 2, and
		// the new log's first 2 records are lost.
		elsewhere bool
	}{
		{name: "its next owner opened before the topic was made again", before: true},
		{name: "its next owner opened since"},
		{name: "its next owner opened before, and its first had received nothing", before: true, idle: true},
		{name: "its next owner opened since, and its first had received nothing", idle: true},
		{name: "its first had received nothing, and shares the group with another topic", idle: true, shared: true},
		{name: "its next owner opened since, and another broker leads the new log", elsewhere: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const sub = "loss-moves"
			// settled is the position in the old log, and start is where the new log
			// is read from.
			brokers, settled, start := 1, 5, 0
			if tc.elsewhere {
				brokers, settled, start = 2, 2, 2
			}
			topic, other := newTopic("loss"), newTopic("loss")
			c := cluster(t, 1, []string{topic, other}, noTopicIDs(), kfake.NumBrokers(brokers))
			pub := openOn(t, c)
			joined := 0
			join := func(topic string) *mq.ConsumerHandle {
				cons := consumerOn(t, openOn(t, c, func(cfg *kq.Config) { cfg.RevokeWait = 200 * time.Millisecond }), topic, sub)
				joined++
				members(t, c, sub, joined)
				return cons
			}
			if tc.idle {
				publishBodies(t, pub, topic, numbered("a", 5)...)
			}
			if tc.shared {
				join(other)
			}
			readsOn := fetchedFrom(c, 5, 0)
			owner := join(topic)
			if !tc.idle {
				publishBodies(t, pub, topic, numbered("a", 5)...)
				old := receiveEach(t, owner, 5, 10*time.Second)
				if len(old) != 5 {
					t.Fatalf("received %d of the old log's 5 records", len(old))
				}
				for i := range old[:settled] {
					if err := old[i].Ack(); err != nil {
						t.Fatalf("Ack: %v", err)
					}
				}
			}
			waitFor(t, 10*time.Second, "the first owner to read on in the old log", func() bool {
				return positionOf(c, sub, topic, 0) == int64(settled) && readsOn()
			})
			var next *mq.ConsumerHandle
			if tc.before {
				next = join(topic)
			}

			want := numbered("b", 10)
			if tc.elsewhere {
				release := holdFetch(t, c)
				for led := c.LeaderFor(topic, 0); c.LeaderFor(topic, 0) == led; {
					recreate(t, c, topic) // kfake draws a new topic's leader
				}
				// A publisher that knew the old leader would ask for the new one 5 s
				// later.
				pub = openOn(t, c)
				publishBodies(t, pub, topic, want[:3]...)
				release()
			} else {
				recreate(t, c, topic)
				publishBodies(t, pub, topic, want[:3]...)
			}
			if got := bodies(receiveEach(t, owner, 3-start, 10*time.Second)); !slices.Equal(got, want[start:3]) {
				t.Fatalf("received %q of the new log's first 3 records, want %q", got, want[start:3])
			}
			if at := positionOf(c, sub, topic, 0); at != int64(start) {
				t.Errorf("the group's position once the new log's first records are handed out = %d, want %d", at, start)
			}
			if !tc.before {
				next = join(topic)
			}
			publishBodies(t, pub, topic, want[3:]...)
			_ = owner.Close()
			if got := bodies(receiveEach(t, next, len(want)-start, 15*time.Second)); !slices.Equal(got, want[start:]) {
				t.Errorf("received %q once the partition had moved, want every record of the new log from there on, %q", got, want[start:])
			}
		})
	}
}

// TestATopicMadeAgainIsReadByAConsumerThatOpenedBefore: the consumer that has
// the partition closes before it can tell that the topic was made again, so the
// group has no position in the new log. The next one had found a position when
// it opened, and has no start of its own. It started where its start position is
// in the new log, which for StartLatest, and for a sequence the new log has yet
// to reach, is its end, and every record already there was skipped. The position
// it had found is one of the old log's, and says as little of the new one.
func TestATopicMadeAgainIsReadByAConsumerThatOpenedBefore(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		start mq.StartPosition
		// records is how many the new log holds. The position that the next
		// consumer finds when it opens is 5.
		records int
	}{
		{"StartLatest", mq.StartLatest(), 3},
		{"StartLatest, a new log that is longer already", mq.StartLatest(), 8},
		{"StartAtSequence beyond the new log", mq.StartAtSequence(4), 3},
		{"StartAtSequence inside the new log", mq.StartAtSequence(2), 8},
		{"StartEarliest", mq.StartEarliest(), 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const sub = "loss-standby"
			topic := newTopic("loss")
			c := cluster(t, 1, []string{topic}, noTopicIDs())
			pub := openOn(t, c)
			owner := consumerOn(t, openOn(t, c, func(cfg *kq.Config) { cfg.FetchMaxWait = time.Second }), topic, sub)
			members(t, c, sub, 1)
			publishBodies(t, pub, topic, numbered("a", 5)...)
			receiveN(t, owner, 5, 10*time.Second, func(d *mq.Delivery) error { return d.Ack() })
			waitFor(t, 5*time.Second, "the old log's position", func() bool { return positionOf(c, sub, topic, 0) == 5 })
			next := consumerFrom(t, openOn(t, c, func(cfg *kq.Config) { cfg.RevokeWait = 200 * time.Millisecond }), topic, sub, tc.start)
			members(t, c, sub, 2)
			// The owner's fetches, which are told by how long they may wait, go
			// unanswered from here on.
			gone := make(chan struct{})
			t.Cleanup(func() { close(gone) })
			c.ControlKey(int16(kmsg.Fetch), func(req kmsg.Request) (kmsg.Response, error, bool) {
				c.KeepControl()
				if req.(*kmsg.FetchRequest).MaxWaitMillis > 500 {
					c.SleepControl(func() { <-gone })
				}
				return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
			})

			recreate(t, c, topic)
			want := numbered("b", tc.records)
			publishBodies(t, pub, topic, want...)
			_ = owner.Close()
			if got := bodies(receiveEach(t, next, len(want), 15*time.Second)); !slices.Equal(got, want) {
				t.Errorf("received %q once the partition had moved, want every record of the new log, %q", got, want)
			}
			if at := positionOf(c, sub, topic, 0); at != 0 {
				t.Errorf("the group's position in the new log = %d with nothing of it settled, want 0", at)
			}
		})
	}
}

// TestATopicMadeAgainBeforeItIsAssignedIsReadFromItsBeginning: two consumers
// that open together both commit the start of a new subscription, and one is left
// without a partition. It kept the end of the log as of its open, and started
// there when the group gave it the partition, though the topic had been made
// again by then. The new log's records below that were skipped. The group had a
// position from the open's commit on, as when the open finds one.
func TestATopicMadeAgainBeforeItIsAssignedIsReadFromItsBeginning(t *testing.T) {
	t.Parallel()
	const sub = "loss-unassigned"
	for _, tc := range []struct {
		name  string
		start mq.StartPosition
		// ensured is whether the group has a position before the open.
		ensured bool
	}{
		{"the open found the position", mq.StartLatest(), true},
		{"the open committed the position", mq.StartLatest(), false},
		{"the open committed the position of a start by sequence", mq.StartAtSequence(3), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := newTopic("loss")
			c := cluster(t, 1, []string{topic}, noTopicIDs())
			pub := openOn(t, c)
			publishBodies(t, pub, topic, numbered("a", 5)...)
			if tc.ensured {
				if err := adminFor(t, pub).EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: topic, Name: sub}); err != nil {
					t.Fatalf("EnsureSubscription: %v", err)
				}
			}
			release := holdAssignment(t, c)
			cons := consumerFrom(t, openOn(t, c), topic, sub, tc.start)
			if at := positionOf(c, sub, topic, 0); at <= 0 {
				t.Fatalf("the group's position once the consumer has opened = %d, want one in the old log", at)
			}
			waitFor(t, 10*time.Second, "the consumer to join its group", func() bool {
				g := c.GroupInfo(sub)
				return g != nil && len(g.Members) == 1
			})

			recreate(t, c, topic)
			want := numbered("b", 8)
			publishBodies(t, pub, topic, want...)
			release()
			if got := bodies(receiveEach(t, cons, len(want), 15*time.Second)); !slices.Equal(got, want) {
				t.Errorf("received %q, want every record of the new log, %q", got, want)
			}
		})
	}
}

// TestATopicMadeAgainIsReadFromItsBeginningByTheConsumerThatHadIt: a consumer
// that has read the topic loses its session, the topic is deleted and made again
// before it is back, and its group assigns it the partition anew, without a
// position. It started where the subscription had been when it opened, and
// skipped as many records of the new log. However it learnt that the group had a
// position, that one was in the old log.
//
// On a cluster with topic IDs franz-go sends no commit for the new topic and
// fetches nothing of it.
func TestATopicMadeAgainIsReadFromItsBeginningByTheConsumerThatHadIt(t *testing.T) {
	t.Parallel()
	const sub, reader = "loss-rejoins", "reader"
	ensure := func(t *testing.T, c *kfake.Cluster, topic string) {
		t.Helper()
		if err := adminFor(t, openOn(t, c)).EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: topic, Name: sub}); err != nil {
			t.Fatalf("EnsureSubscription: %v", err)
		}
	}
	open := func(t *testing.T, c *kfake.Cluster, topic string) *mq.ConsumerHandle {
		t.Helper()
		return consumerOn(t, openOn(t, c, func(cfg *kq.Config) { cfg.ClientID = reader }), topic, sub)
	}
	for _, tc := range []struct {
		name string
		open func(t *testing.T, c *kfake.Cluster, topic, other string) *mq.ConsumerHandle
		// settles is whether it has settled records of the old log.
		settles bool
	}{
		{name: "it found the position when it opened", open: func(t *testing.T, c *kfake.Cluster, topic, _ string) *mq.ConsumerHandle {
			t.Helper()
			ensure(t, c, topic)
			return open(t, c, topic)
		}},
		{name: "it found the position when it opened, and has read on since", settles: true, open: func(t *testing.T, c *kfake.Cluster, topic, _ string) *mq.ConsumerHandle {
			t.Helper()
			ensure(t, c, topic)
			return open(t, c, topic)
		}},
		{name: "it committed the position when it opened", open: func(t *testing.T, c *kfake.Cluster, topic, _ string) *mq.ConsumerHandle {
			t.Helper()
			return open(t, c, topic)
		}},
		{name: "it was told the position when it was assigned the partition", open: func(t *testing.T, c *kfake.Cluster, topic, _ string) *mq.ConsumerHandle {
			t.Helper()
			ensure(t, c, topic)
			unread := c.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetFetch}, Err: kerr.GroupAuthorizationFailed, Count: -1})
			release := holdAssignment(t, c)
			cons := open(t, c, topic)
			unread.Remove()
			release()
			return cons
		}},
		{name: "it committed the position as a member of its group", open: func(t *testing.T, c *kfake.Cluster, topic, other string) *mq.ConsumerHandle {
			t.Helper()
			liveOn(t, openOn(t, c), other, sub)
			return open(t, c, topic)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic, other := newTopic("loss"), newTopic("other")
			c := cluster(t, 1, []string{topic, other}, noTopicIDs())
			pub := openOn(t, c)
			publishBodies(t, pub, topic, numbered("before", 5)...)
			cons := tc.open(t, c, topic, other)
			publishBodies(t, pub, topic, numbered("a", 5)...)
			// The consumer has the partition once it is handed a record of it.
			old := receiveEach(t, cons, 5, 10*time.Second)
			if len(old) != 5 {
				t.Fatalf("received %d of the old log's 5 records", len(old))
			}
			position := int64(5)
			if tc.settles {
				position = 10
				for i := range old {
					if err := old[i].Ack(); err != nil {
						t.Fatalf("Ack: %v", err)
					}
				}
			}
			waitFor(t, 5*time.Second, "the old log's position", func() bool { return positionOf(c, sub, topic, 0) == position })

			release := holdRequests(t, c, kmsg.Fetch)
			recreate(t, c, topic)
			want := numbered("b", 8)
			publishBodies(t, pub, topic, want...)
			c.Fault(kfake.Fault{
				Keys: []kmsg.Key{kmsg.Heartbeat}, Err: kerr.IllegalGeneration, Count: 1,
				When: func(req kmsg.Request) bool {
					return strings.HasPrefix(req.(*kmsg.HeartbeatRequest).MemberID, reader)
				},
			})
			waitFor(t, 15*time.Second, "a position in the new log", func() bool { return positionOf(c, sub, topic, 0) >= 0 })
			release()
			if got := bodies(receiveEach(t, cons, len(want), 15*time.Second)); !slices.Equal(got, want) {
				t.Errorf("received %q, want every record of the new log, %q", got, want)
			}
		})
	}
}

// cutLog has franz-go find that the log of each partition ends at end, as it does
// once a broker that died before its log was on disk is back: the partition has a
// new leader epoch, and the broker says that the one before it ended there. kfake
// cannot take records off the end of a log, so those from end on are still read,
// and stand for what is published after the loss. The cluster needs three brokers:
// partitions 0 and 1 that are on brokers 0 and 1 are never on one together then.
func cutLog(t *testing.T, c *kfake.Cluster, topic string, end int64, partitions ...int32) {
	t.Helper()
	var mu sync.Mutex
	asked := map[int32]bool{}
	c.ControlKey(int16(kmsg.OffsetForLeaderEpoch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := kreq.(*kmsg.OffsetForLeaderEpochRequest)
		resp := req.ResponseKind().(*kmsg.OffsetForLeaderEpochResponse)
		mu.Lock()
		defer mu.Unlock()
		for _, rt := range req.Topics {
			st := kmsg.NewOffsetForLeaderEpochResponseTopic()
			st.Topic = rt.Topic
			for _, rp := range rt.Partitions {
				sp := kmsg.NewOffsetForLeaderEpochResponseTopicPartition()
				sp.Partition, sp.LeaderEpoch, sp.EndOffset = rp.Partition, rp.LeaderEpoch, end
				st.Partitions = append(st.Partitions, sp)
				asked[rp.Partition] = true
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})
	for _, p := range partitions {
		if err := c.MoveTopicPartition(topic, p, (c.LeaderFor(topic, p)+2)%3); err != nil {
			t.Fatalf("moving %s/%d: %v", topic, p, err)
		}
	}
	waitFor(t, 15*time.Second, "franz-go to ask where the log ends", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(asked) == len(partitions)
	})
}

// holdFetch has the brokers hold the client's next fetch until release is called,
// and returns once they do, so that none is answered while a topic is deleted and
// made again. That answer would say that there is no such topic, and franz-go keeps
// it for the next poll and fetches nothing more until then.
func holdFetch(t *testing.T, c *kfake.Cluster) (release func()) {
	t.Helper()
	var held atomic.Bool
	made := make(chan struct{})
	release = sync.OnceFunc(func() { close(made) })
	t.Cleanup(release)
	c.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		held.Store(true)
		c.SleepControl(func() { <-made })
		return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
	})
	waitFor(t, 10*time.Second, "a fetch to hold", held.Load)
	return release
}

// makeAgain deletes topic and makes it again while the broker holds the client's
// next fetch ([holdFetch]). The cluster needs one broker.
func makeAgain(t *testing.T, c *kfake.Cluster, topic string, partitions int32) {
	t.Helper()
	defer holdFetch(t, c)()
	if err := c.DeleteTopic(topic); err != nil {
		t.Fatalf("deleting %s: %v", topic, err)
	}
	if err := c.CreateTopic(topic, partitions, nil); err != nil {
		t.Fatalf("making %s again: %v", topic, err)
	}
}

// fetchedFrom watches for fetches of the partitions from offset off, and says
// whether each has had one. Once franz-go sends the one from where it goes on after
// a loss, the report of the loss is waiting for the next poll.
func fetchedFrom(c *kfake.Cluster, off int64, partitions ...int32) func() bool {
	var mu sync.Mutex
	fetched := map[int32]bool{}
	c.ControlKey(int16(kmsg.Fetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		mu.Lock()
		defer mu.Unlock()
		for _, rt := range kreq.(*kmsg.FetchRequest).Topics {
			for _, rp := range rt.Partitions {
				if rp.FetchOffset == off {
					fetched[rp.Partition] = true
				}
			}
		}
		return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
	})
	return func() bool {
		mu.Lock()
		defer mu.Unlock()
		return !slices.ContainsFunc(partitions, func(p int32) bool { return !fetched[p] })
	}
}

// committedAt commits what b's sources have to, and says which position the group
// has on a partition of topic then.
func committedAt(t *testing.T, c *kfake.Cluster, b *kq.Backend, group, topic string, partition int32) int64 {
	t.Helper()
	if err := b.Commit(t.Context()); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	return positionOf(c, group, topic, partition)
}

// TestALogCutUnderItsConsumerIsReadFromItsPosition: a broker that died before its
// log was on disk comes back without the newest records, and franz-go goes on
// where the log ends now. The records that the consumer has and nobody has settled
// are below that, and still in the log. The new end was committed as the group's
// position, and without that the first record settled from there on moved it past
// them, so that no consumer was given them again.
//
// They come again whatever has become of them at the consumer: those its handlers
// have, whose settlement is refused by then, those it had yet to hand out, and one
// that a nack holds back. The position waits for the oldest.
func TestALogCutUnderItsConsumerIsReadFromItsPosition(t *testing.T) {
	t.Parallel()
	// The consumer is handed 10 records, and has settled the first 4.
	const sub, position, received, end = "loss-cut", 4, 10, 8
	for _, tc := range []struct {
		name string
		// published is how many records the log holds. With more than the consumer
		// is handed, it may hold no more than that, and has the partition paused.
		published int
		// polls is whether the consumer waits for more when the log is cut, and
		// nacks whether it has nacked the oldest record that it holds, for an
		// hour. That has the partition paused too.
		polls, nacks bool
	}{
		{name: "it waits for the next record", published: received, polls: true},
		{name: "its handlers are busy", published: received},
		{name: "it may hold no more", published: received + 1},
		{name: "a nack holds a record back", published: received, nacks: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := newTopic("loss")
			c := cluster(t, 1, []string{topic}, kfake.NumBrokers(3))
			// Nothing but its age has the client refresh its metadata while the
			// partition is paused, and only that shows it the new leader epoch.
			kcl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...),
				kgo.MetadataMinAge(50*time.Millisecond), kgo.MetadataMaxAge(200*time.Millisecond))
			if err != nil {
				t.Fatalf("kgo.NewClient: %v", err)
			}
			b, err := kq.BackendWithClient(t.Context(), kcl, driverkit.ClientOwned,
				config(c, func(cfg *kq.Config) {
					if tc.published > received {
						cfg.TrackerMaxPending = received - position
					}
				}))
			if err != nil {
				kcl.Close()
				t.Fatalf("BackendWithClient: %v", err)
			}
			cl := mq.NewClient(b)
			t.Cleanup(func() { _ = cl.Close() })
			all := numbered("r", tc.published)
			publishBodies(t, cl, topic, all...)
			cons := consumerFrom(t, cl, topic, sub, mq.StartEarliest())
			receiveN(t, cons, position, 10*time.Second, func(d *mq.Delivery) error { return d.Ack() })
			held := receiveEach(t, cons, received-position, 10*time.Second)
			if len(held) != received-position {
				t.Fatalf("received %d records past the first %d, want %d", len(held), position, received-position)
			}
			if at := committedAt(t, c, b, sub, topic, 0); at != position {
				t.Fatalf("the group's position before the loss = %d, want %d", at, position)
			}
			if tc.nacks {
				if err := held[0].Nack(mq.NackDelay(time.Hour)); err != nil {
					t.Fatalf("Nack: %v", err)
				}
				held = held[1:]
			}

			want := all[position:received]
			goesOn, afterwards := fetchedFrom(c, end, 0), make(chan []mq.Delivery, 1)
			receive := func() { afterwards <- receiveEach(t, cons, len(want), 10*time.Second) }
			if tc.polls {
				go receive()
			}
			cutLog(t, c, topic, end, 0)
			if !tc.polls {
				if tc.published == received && !tc.nacks {
					waitFor(t, 15*time.Second, "franz-go to go on from the cut", goesOn)
				}
				receive()
			}
			again := <-afterwards
			if got := bodies(again); !slices.Equal(got, want) {
				t.Errorf("received %q after the loss, want every record that nobody had settled, %q", got, want)
			}
			if at := committedAt(t, c, b, sub, topic, 0); at != position {
				t.Errorf("the group's position after the loss, with nothing more settled = %d, want %d", at, position)
			}
			for i := range held {
				if err := held[i].Ack(); !errors.Is(err, mq.ErrLeaseLost) {
					t.Errorf("acknowledging %s from before the loss = %v, want ErrLeaseLost", held[i].Body, err)
				}
			}
			if at := committedAt(t, c, b, sub, topic, 0); at != position {
				t.Errorf("the group's position after the late acknowledgements = %d, want %d", at, position)
			}
			for i := len(again) - 1; i >= 0; i-- {
				if at := committedAt(t, c, b, sub, topic, 0); at != position {
					t.Errorf("the group's position with %s not settled = %d, want %d", again[0].Body, at, position)
				}
				if err := again[i].Ack(); err != nil {
					t.Fatalf("acknowledging %s: %v", again[i].Body, err)
				}
			}
			if rest := all[received:]; len(rest) > 0 {
				receiveN(t, cons, len(rest), 10*time.Second, func(d *mq.Delivery) error { return d.Ack() })
			}
			if at := committedAt(t, c, b, sub, topic, 0); at != int64(tc.published) {
				t.Errorf("the group's position with every record settled = %d, want %d", at, tc.published)
			}
		})
	}
}

// TestALossToldAfterThePartitionHasMovedLeavesItsPosition: franz-go keeps the
// report of a loss for the next poll, and a consumer that is busy in its handlers
// can have handed the partition over by then. It committed where the client had
// gone on after the loss all the same, and moved the position of the partition's
// next owner: past records that nobody had settled, or back to the start of a log
// the next owner had read.
func TestALossToldAfterThePartitionHasMovedLeavesItsPosition(t *testing.T) {
	t.Parallel()
	const sub = "loss-moved"
	for _, tc := range []struct {
		name string
		opt  kfake.Opt
		// settles is how many of a partition's 10 records its first owner
		// settles, and nextSettles how many of those it is given its next one.
		settles, nextSettles int64
		// lose makes both partitions lose records. franz-go goes on from goesOn,
		// and published records are published to each partition after that.
		lose      func(t *testing.T, c *kfake.Cluster, topic string)
		goesOn    int64
		published int
		want      int64
	}{
		{
			name: "its log was cut", opt: kfake.NumBrokers(3), settles: 4, goesOn: 8, want: 4,
			lose: func(t *testing.T, c *kfake.Cluster, topic string) {
				t.Helper()
				cutLog(t, c, topic, 8, 0, 1)
			},
		},
		{
			name: "its topic was made again", opt: noTopicIDs(), settles: 10, nextSettles: 3, goesOn: 0, published: 5, want: 3,
			lose: func(t *testing.T, c *kfake.Cluster, topic string) {
				t.Helper()
				makeAgain(t, c, topic, 2)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := newTopic("loss")
			c := cluster(t, 2, []string{topic}, tc.opt)
			if len(c.ListenAddrs()) > 1 {
				// franz-go fetches nothing more from a broker while it holds
				// records of that broker's that nobody has polled.
				for p := range int32(2) {
					if err := c.MoveTopicPartition(topic, p, p); err != nil {
						t.Fatalf("moving %s/%d: %v", topic, p, err)
					}
				}
			}
			pub := openOn(t, c)
			fill := func(body string, n int) {
				for i := range n {
					publishTo(t, pub, topic, 0, body+strconv.Itoa(i))
					publishTo(t, pub, topic, 1, body+strconv.Itoa(i))
				}
			}
			fill("r", 10)
			cl, b := openPair(t, c, func(cfg *kq.Config) { cfg.RevokeWait = 200 * time.Millisecond })
			owner := consumerFrom(t, cl, topic, sub, mq.StartEarliest())
			first := receiveEach(t, owner, 20, 15*time.Second)
			if len(first) != 20 {
				t.Fatalf("received %d of the topic's 20 records", len(first))
			}
			for i := range first {
				if first[i].Info().Offset < tc.settles {
					if err := first[i].Ack(); err != nil {
						t.Fatalf("Ack: %v", err)
					}
				}
			}
			for p := range int32(2) {
				if at := committedAt(t, c, b, sub, topic, p); at != tc.settles {
					t.Fatalf("the group's position on partition %d before the loss = %d, want %d", p, at, tc.settles)
				}
			}

			// The owner does not poll while its partitions lose records, nor until
			// one of them has moved.
			goesOn := fetchedFrom(c, tc.goesOn, 0, 1)
			tc.lose(t, c, topic)
			waitFor(t, 15*time.Second, "franz-go to go on after the loss", goesOn)
			fill("again", tc.published)
			next := consumerFrom(t, openOn(t, c), topic, sub, mq.StartEarliest())
			theirs := receiveEach(t, next, 5, 15*time.Second)
			if len(theirs) != 5 {
				t.Fatalf("the partition's next owner received %d records, want 5", len(theirs))
			}
			moved := theirs[0].Info().Partition
			for i := range tc.nextSettles {
				if err := theirs[i].Ack(); err != nil {
					t.Fatalf("Ack: %v", err)
				}
			}
			waitFor(t, 10*time.Second, "the next owner's position", func() bool { return positionOf(c, sub, topic, moved) == tc.want })

			if d := receiveOne(t, owner, 15*time.Second); d.Info().Partition == moved {
				t.Fatalf("the first owner was handed record %d of partition %d, which has moved", d.Info().Offset, moved)
			}
			if at := committedAt(t, c, b, sub, topic, moved); at != tc.want {
				t.Errorf("the position of the partition that has moved = %d once its first owner has polled, want %d as its next owner left it", at, tc.want)
			}
		})
	}
}

// TestALossToldAfterThePartitionHasComeBackLeavesItsPosition: the report of a loss
// waits for the next poll while the consumer loses the partition with its session,
// and gets it back at the group's position. It was read as one of the partition as
// it is now, and where the client had gone on after the loss was committed though
// the records from the position on had yet to be settled.
func TestALossToldAfterThePartitionHasComeBackLeavesItsPosition(t *testing.T) {
	t.Parallel()
	const sub = "loss-back"
	topic := newTopic("loss")
	c := cluster(t, 1, []string{topic}, kfake.NumBrokers(3))
	cl, b := openPair(t, c)
	want := numbered("r", 10)
	publishBodies(t, cl, topic, want...)
	cons := consumerFrom(t, cl, topic, sub, mq.StartEarliest())
	receiveN(t, cons, 4, 10*time.Second, func(d *mq.Delivery) error { return d.Ack() })
	if held := receiveEach(t, cons, 6, 10*time.Second); len(held) != 6 {
		t.Fatalf("received %d records past the first 4, want 6", len(held))
	}
	if at := committedAt(t, c, b, sub, topic, 0); at != 4 {
		t.Fatalf("the group's position before the loss = %d, want 4", at)
	}

	goesOn := fetchedFrom(c, 8, 0)
	cutLog(t, c, topic, 8, 0)
	waitFor(t, 15*time.Second, "franz-go to go on from the cut", goesOn)
	back := fetchedFrom(c, 4, 0)
	c.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Heartbeat}, Group: sub, Err: kerr.IllegalGeneration})
	waitFor(t, 15*time.Second, "the partition to come back at the group's position", back)
	if lost := b.LostPartitions(); lost != 1 {
		t.Fatalf("the consumer has lost %d partitions, want 1", lost)
	}

	if got := bodies(receiveEach(t, cons, 6, 10*time.Second)); !slices.Equal(got, want[4:]) {
		t.Errorf("received %q once the partition was back, want %q", got, want[4:])
	}
	if at := committedAt(t, c, b, sub, topic, 0); at != 4 {
		t.Errorf("the group's position once the partition was back = %d with nothing more settled, want 4", at)
	}
}

// bodies are the deliveries' bodies.
func bodies(ds []mq.Delivery) []string {
	out := make([]string, len(ds))
	for i := range ds {
		out[i] = string(ds[i].Body)
	}
	return out
}

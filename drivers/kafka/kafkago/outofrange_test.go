package kafkago_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	franzkgo "github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	kq "github.com/iqhive/iqmq/drivers/kafka/kafkago"
)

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
	adm, err := franzkgo.NewClient(franzkgo.SeedBrokers(c.ListenAddrs()...))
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

// TestAPositionRetentionPassedResumesAtTheEarliestRecordLeft: a group
// commits offset 3 of a ten-record partition and closes, and retention then
// deletes offsets 0 to 5, so the group's position is below the log start
// while records 6 to 9, none of them delivered, are still there. A consumer
// that reopens the subscription resumes at the log's earliest offset,
// whatever its start position, because the start position is only for a
// partition the group has no position for. The franz-go driver jumped to the
// end of the log here (kf8-2); this is the same test, kept on both drivers.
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

// A consumer whose position the log no longer holds resumes at the log's
// earliest offset, and the records there must be delivered even though their
// offsets are below ones it has already consumed. A topic deleted and
// recreated under a live consumer is the plain case: the new log starts again
// at zero, and the partition's tracker, still based where the old log ended,
// refused every record of the new log below that as out of order.
//
// The new log is shorter than the old one, so the position is past its end
// however the fetches and the publications interleave.
func TestOutOfRangeRewindDeliversTheNewLog(t *testing.T) {
	topic := newTopic("oor")
	c := cluster(t, 1, []string{topic})
	cl := openOn(t, c)
	cons := consumerFrom(t, cl, topic, "oor", mq.StartEarliest())
	publishBodies(t, cl, topic, numbered("a", 5)...)
	if got := receiveN(t, cons, 5, 10*time.Second, func(d *mq.Delivery) error { return d.Ack() }); got != 5 {
		t.Fatalf("received %d of the old log's 5 records", got)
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
}

// A topic that is deleted takes the group's position with it, and nothing gave
// the group one in the new log until a record of it was settled. A rebalance
// before that started the partition where its next consumer's open had left it in
// the old log, or at the new log's end when that consumer had found a position,
// so the new log's records below that were never delivered again. The new log's
// start is committed before its first record is handed out.
func TestOutOfRangeRewindSurvivesARebalance(t *testing.T) {
	for _, tc := range []struct {
		name string
		// opens are the consumers' client IDs, in the order they open. The
		// balancer gives the one partition to the ID that sorts last.
		opens []string
	}{
		{"the consumer keeps the partition", []string{"z"}},
		{"it moves to a consumer that opened first", []string{"a", "z"}},
		{"it moves to a consumer that opened second", []string{"z", "a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const sub = "oor-rebalance"
			topic, other := newTopic("oor"), newTopic("oor-other")
			c := cluster(t, 1, []string{topic, other})
			pub := openOn(t, c)
			publishBodies(t, pub, topic, numbered("a", 5)...)
			consumers := map[string]*mq.ConsumerHandle{}
			for i, id := range tc.opens {
				consumers[id] = consumerOn(t, openOn(t, c, func(cfg *kq.Config) {
					cfg.ClientID, cfg.RevokeWait, cfg.CommitInterval = id, 200*time.Millisecond, -1
				}), topic, sub)
				generation(t, c, sub, i+1)
			}

			recreate(t, c, topic)
			want := numbered("b", 10)
			publishBodies(t, pub, topic, want[:3]...)
			if held := receiveEach(t, consumers["z"], 3, 10*time.Second); len(held) != 3 {
				t.Fatalf("received %d of the new log's first 3 records", len(held))
			}
			if at := positionOf(c, sub, topic, 0); at != 0 {
				t.Errorf("the group's position once the new log's first records are handed out is %d, want 0", at)
			}
			publishBodies(t, pub, topic, want[3:]...)
			next := consumers["a"]
			if next == nil {
				next = consumers["z"]
				consumerOn(t, pub, other, sub)
				generation(t, c, sub, 2)
			} else {
				_ = consumers["z"].Close()
				generation(t, c, sub, 1)
			}
			if got := receiveBodies(t, next, len(want)); !slices.Equal(got, want) {
				t.Errorf("received %q after the rebalance, want every record of the new log, %q", got, want)
			}
		})
	}
}

// The consumer that has the partition closes before it could tell that the topic
// had been made again, so the group has no position in the new log. The next one
// had found a position when it opened, and has no start of its own. Under
// StartLatest it started at the end of the new log, and every record already
// there was skipped. Under either start it begins with the new log's first
// record, whether that log is shorter than the position it had found or longer.
func TestATopicMadeAgainIsReadByAConsumerThatOpenedBefore(t *testing.T) {
	for _, tc := range []struct {
		name    string
		start   mq.StartPosition
		records int
	}{
		{"StartLatest", mq.StartLatest(), 3},
		{"StartLatest, and a longer log", mq.StartLatest(), 8},
		{"StartEarliest, and a longer log", mq.StartEarliest(), 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const sub = "oor-standby"
			topic := newTopic("oor")
			c := cluster(t, 1, []string{topic})
			pub := openOn(t, c)
			if err := adminFor(t, pub).EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: topic, Name: sub}); err != nil {
				t.Fatalf("EnsureSubscription: %v", err)
			}
			// The balancer gives the one partition to the ID that sorts last.
			owner := consumerOn(t, openOn(t, c, func(cfg *kq.Config) { cfg.ClientID, cfg.FetchMaxWait = "z", time.Second }), topic, sub)
			generation(t, c, sub, 1)
			publishBodies(t, pub, topic, numbered("a", 5)...)
			receiveN(t, owner, 5, 10*time.Second, func(d *mq.Delivery) error { return d.Ack() })
			waitFor(t, 5*time.Second, "the old log's position", func() bool { return positionOf(c, sub, topic, 0) == 5 })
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
			next := consumerFrom(t, openOn(t, c, func(cfg *kq.Config) { cfg.ClientID = "a" }), topic, sub, tc.start)
			generation(t, c, sub, 2)

			recreate(t, c, topic)
			want := numbered("b", tc.records)
			publishBodies(t, pub, topic, want...)
			_ = owner.Close()
			if got := receiveBodies(t, next, len(want)); !slices.Equal(got, want) {
				t.Errorf("received %q once the partition had moved, want every record of the new log, %q", got, want)
			}
		})
	}
}

// blind keeps the cluster from answering any fetch of topic, and returns once
// it holds one. The topic's one reader has then nothing under way, and does not
// learn what becomes of the topic until sight is called.
func blind(t *testing.T, c *kfake.Cluster, topic string) (sight func()) {
	t.Helper()
	held, seen := make(chan struct{}), make(chan struct{})
	first, sight := sync.OnceFunc(func() { close(held) }), sync.OnceFunc(func() { close(seen) })
	t.Cleanup(sight)
	c.ControlKey(int16(kmsg.Fetch), func(req kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if req.(*kmsg.FetchRequest).Topics[0].Topic == topic {
			first()
			c.SleepControl(func() { <-seen })
		}
		return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
	})
	select {
	case <-held:
	case <-time.After(10 * time.Second):
		t.Fatalf("nothing fetched %s in 10 s", topic)
	}
	return sight
}

// The partition's consumer is still there when its topic is made again, and the
// group rebalances before its reader could tell. The group's position has gone
// with the topic. The consumer started the partition where its open had found
// or made that position, and skipped every record of the new log below. The
// partition begins with the new log's first record, however the group had come
// by the position and whatever start the consumer was opened with.
func TestARebalanceAfterATopicIsMadeAgainSkipsNothing(t *testing.T) {
	const sub = "oor-own"
	ensure := func(t *testing.T, c *kfake.Cluster, topic string) {
		t.Helper()
		if err := adminFor(t, openOn(t, c)).EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: topic, Name: sub}); err != nil {
			t.Fatalf("EnsureSubscription: %v", err)
		}
	}
	for _, tc := range []struct {
		name string
		// before is done once the topic holds five records and before its
		// consumer opens, and what it returns once that has.
		before func(t *testing.T, c *kfake.Cluster, topic, other string) (after func())
		start  mq.StartPosition
		// left is how many of the five the consumer is given.
		left int
		// early is a topic made again before the group has assigned it.
		early bool
	}{
		{name: "the open finds the position", before: func(t *testing.T, c *kfake.Cluster, topic, _ string) func() {
			t.Helper()
			ensure(t, c, topic)
			return func() {}
		}},
		{name: "the open makes the position"},
		{name: "the open makes the position in a log that retention has shortened", start: mq.StartEarliest(), left: 2, before: func(t *testing.T, c *kfake.Cluster, topic, _ string) func() {
			t.Helper()
			deleteRecordsBefore(t, c, topic, 3)
			return func() {}
		}},
		{name: "the open cannot read the position", before: func(t *testing.T, c *kfake.Cluster, topic, _ string) func() {
			t.Helper()
			ensure(t, c, topic)
			return refusing(kmsg.OffsetFetch, kerr.GroupAuthorizationFailed)(t, c)
		}},
		{name: "a live group refuses the open's, and the consumer makes it as a member", before: func(t *testing.T, c *kfake.Cluster, _, other string) func() {
			t.Helper()
			liveOn(t, openOn(t, c), other, sub)
			return func() {}
		}},
		{name: "the open finds the position, and the topic is made again before the group assigns it", early: true, before: func(t *testing.T, c *kfake.Cluster, topic, _ string) func() {
			t.Helper()
			ensure(t, c, topic)
			return func() {}
		}},
		{name: "the open makes the position, and the topic is made again before the group assigns it", early: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic, other := newTopic("oor"), newTopic("oor-other")
			c := cluster(t, 1, []string{topic, other})
			pub := openOn(t, c)
			publishBodies(t, pub, topic, numbered("a", 5)...)
			after := func() {}
			if tc.before != nil {
				after = tc.before(t, c, topic, other)
			}
			var goOn func()
			if tc.early {
				goOn = holdAssignment(t, c)
			}
			cons := consumerFrom(t, openOn(t, c), topic, sub, tc.start)
			after()
			if tc.left > 0 {
				receiveN(t, cons, tc.left, 10*time.Second, func(d *mq.Delivery) error { return d.Ack() })
			}
			waitFor(t, 10*time.Second, "the old log's position", func() bool { return positionOf(c, sub, topic, 0) == 5 })
			if !tc.early {
				goOn = blind(t, c, topic)
			}

			recreate(t, c, topic)
			want := numbered("b", 8)
			publishBodies(t, pub, topic, want...)
			if !tc.early {
				before := len(c.GroupInfo(sub).Members)
				consumerOn(t, openOn(t, c), other, sub)
				generation(t, c, sub, before+1)
			}
			goOn()
			if got := receiveBodies(t, cons, len(want)); !slices.Equal(got, want) {
				t.Errorf("received %q after the rebalance, want every record of the new log, %q", got, want)
			}
		})
	}
}

// What the above costs. A consumer's process stands still for longer than its
// session, and its subscription is deleted meanwhile. The topic is the one it
// was, which the consumer cannot tell, so it reads the log again from the
// beginning, with what was there before it opened.
func TestAConsumerWhoseSubscriptionIsDeletedReadsItsTopicAgain(t *testing.T) {
	t.Parallel()
	const sub = "oor-deleted"
	topic := newTopic("oor")
	c := cluster(t, 1, []string{topic})
	pub := openOn(t, c)
	publishBodies(t, pub, topic, numbered("a", 3)...)
	// A heartbeat that is not answered is not given up before the session is.
	cons := consumerOn(t, openOn(t, c, func(cfg *kq.Config) { cfg.RequestTimeout = 30 * time.Second }), topic, sub)
	publishBodies(t, pub, topic, numbered("b", 2)...)
	receiveN(t, cons, 2, 10*time.Second, func(d *mq.Delivery) error { return d.Ack() })
	waitFor(t, 10*time.Second, "the group's position", func() bool { return positionOf(c, sub, topic, 0) == 5 })

	sight, wake := blind(t, c, topic), silent(kmsg.Heartbeat, 0)(t, c)
	waitFor(t, 20*time.Second, "the consumer's session to end", func() bool { return c.GroupInfo(sub).State == "Empty" })
	if err := adminFor(t, pub).DeleteSubscription(t.Context(), topic, sub); err != nil {
		t.Fatalf("DeleteSubscription: %v", err)
	}
	publishBodies(t, pub, topic, "c0")
	wake()
	generation(t, c, sub, 1)
	sight()
	want := slices.Concat(numbered("a", 3), numbered("b", 2), []string{"c0"})
	if got := receiveBodies(t, cons, len(want)); !slices.Equal(got, want) {
		t.Errorf("received %q once the consumer went on, want the whole log, %q", got, want)
	}
}

// A delivery handed out from the old log must not be settleable once the
// partition has moved to the new one. Its offset is the old log's, and the
// new log reuses it: completing it would complete a record of the new log
// that nobody has processed, and the commit would then skip that record.
//
// a1, a3 and a4 are held across the move, so the old log's commit is 1, and
// b3 and b4 are held after it, at a3's and a4's offsets. The old deliveries
// must report ErrLeaseLost, and the commit must stop at b3.
func TestOutOfRangeRewindRefusesTheOldLogsDeliveries(t *testing.T) {
	topic := newTopic("oor")
	c := cluster(t, 1, []string{topic})
	cl, b := openPair(t, c)
	cons := consumerFrom(t, cl, topic, "oor-held", mq.StartEarliest())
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
	commit, ok := c.GroupInfo("oor-held").Commits[topic][0]
	if !ok || commit.Offset != 3 {
		t.Fatalf("the group's committed offset is %+v (present %v), want 3: b3 and b4 are unsettled", commit, ok)
	}
}

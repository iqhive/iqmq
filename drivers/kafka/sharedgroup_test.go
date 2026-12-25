package kafka_test

import (
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	kq "github.com/iqhive/iqmq/drivers/kafka"
)

// TestASubscriptionNameReusedOnAnotherTopicLosesNothing is the
// conformance(kafka) failure of nightly run 35678720257, made deterministic.
//
// A Kafka consumer group spans topics and a portable subscription does not, so
// the subscription "conformance" on topic B joins the SAME group as
// "conformance" on topic A. Opening the second one resolves "latest" and tries
// to commit it for B -- and the coordinator refuses a commit from outside the
// group while the group has a live member, which A's consumer is. The refusal
// was taken to mean "the group already has a position"; it has none for B, so
// B's partition started at the end of the log as of its ASSIGNMENT, and every
// message published between Consumer returning and the rebalance completing
// was skipped. That is the nightly's four 45-second "no delivery arrived"
// failures, and its "message 10 arrived where 0 was expected".
//
// Every conformance scenario's subscription is called "conformance", so a
// member of an earlier scenario that has not yet left is all it takes. On a
// fast host none is ever left and the suite passes; one live member of
// "conformance" held open beside the suite reproduces the nightly's failures.
// The same defect, and the same test, is in drivers/kafka/kafkago.
func TestASubscriptionNameReusedOnAnotherTopicLosesNothing(t *testing.T) {
	first, second := newTopic("shared-a"), newTopic("shared-b")
	c := cluster(t, 1, []string{first, second})
	cl := openOn(t, c)

	// A live member of the group, consuming another topic.
	a := consumerOn(t, cl, first, "conformance")
	publish(t, cl, first, &mq.Message{Body: []byte("warm")})
	d := receiveOne(t, a, 10*time.Second)
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	// The same subscription NAME on a second topic, which Kafka makes the
	// same group. Everything published once Consumer has returned is owed.
	b := consumerOn(t, cl, second, "conformance")
	const n = 10
	for i := range n {
		publish(t, cl, second, &mq.Message{Body: []byte(strconv.Itoa(i))})
	}
	want := 0
	got := receiveN(t, b, n, 15*time.Second, func(d *mq.Delivery) error {
		if string(d.Body) != strconv.Itoa(want) {
			t.Errorf("message %s arrived where %d was expected", d.Body, want)
		}
		want++
		return d.Ack()
	})
	if got != n {
		t.Fatalf("%d of %d messages published after the subscription was opened arrived", got, n)
	}
}

// TestASequenceBeyondTheLogStartsWhereAnEmptyGroupWould is
// capability/SeekBySequence/works with a live group: the
// probe asks for sequence 1 of an empty topic and then publishes one record.
// An empty group has the sequence clamped into the log as it is at opening --
// offset 0 -- committed for it, so the record arrives. A
// live group refuses that commit, and the partition started wherever sequence
// 1 resolves at ASSIGNMENT: after the record, which was never delivered.
func TestASequenceBeyondTheLogStartsWhereAnEmptyGroupWould(t *testing.T) {
	first, second := newTopic("seqlog-a"), newTopic("seqlog-b")
	c := cluster(t, 1, []string{first, second})
	cl := openOn(t, c)

	a := consumerOn(t, cl, first, "conformance")
	publish(t, cl, first, &mq.Message{Body: []byte("warm")})
	if err := receiveOne(t, a, 10*time.Second).Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}

	b := consumerFrom(t, cl, second, "conformance", mq.StartAtSequence(1))
	publish(t, cl, second, &mq.Message{Body: []byte("seq")})
	if got := receiveOne(t, b, 15*time.Second); string(got.Body) != "seq" {
		t.Fatalf("delivered %q", got.Body)
	}
}

// liveOn opens a consumer of sub on topic and has it acknowledge one record,
// so that the group has a live member.
func liveOn(t *testing.T, c *mq.Client, topic, sub string) *mq.ConsumerHandle {
	t.Helper()
	cons := consumerOn(t, c, topic, sub)
	publish(t, c, topic, &mq.Message{Body: []byte("warm")})
	if err := receiveOne(t, cons, 10*time.Second).Ack(); err != nil {
		t.Fatalf("Ack on %s: %v", topic, err)
	}
	return cons
}

// positionOn leaves the group sub with a position on partition 0 of topic and
// no consumer connected: a consumer acknowledges the first n records and
// closes.
func positionOn(t *testing.T, c *mq.Client, topic, sub string, n int) {
	t.Helper()
	cons := consumerFrom(t, c, topic, sub, mq.StartEarliest())
	for range n {
		if err := receiveOne(t, cons, 10*time.Second).Ack(); err != nil {
			t.Fatalf("Ack on %s: %v", topic, err)
		}
	}
	if err := cons.Close(); err != nil {
		t.Fatalf("Close on %s: %v", topic, err)
	}
}

// positionOf is the group's committed position on one partition of topic as
// the broker holds it, or -1 when it has none.
func positionOf(cl *kfake.Cluster, group, topic string, partition int32) int64 {
	info := cl.GroupInfo(group)
	if info == nil {
		return -1
	}
	c, has := info.Commits[topic][partition]
	if !has {
		return -1
	}
	return c.Offset
}

// positionEnd is the end of one partition's log.
func positionEnd(cl *kfake.Cluster, topic string, partition int32) int64 {
	return cl.PartitionInfo(topic, partition).HighWatermark
}

// refuseMemberCommits answers every offset commit a member of a group makes
// for topic with UNKNOWN_SERVER_ERROR until the fault is removed. Commits for
// other topics, and those made from outside a group, are the cluster's own.
func refuseMemberCommits(cl *kfake.Cluster, topic string) *kfake.FaultHandle {
	return cl.Fault(kfake.Fault{
		Keys: []kmsg.Key{kmsg.OffsetCommit}, Topic: topic, Err: kerr.UnknownServerError, Count: -1,
		When: func(req kmsg.Request) bool { return req.(*kmsg.OffsetCommitRequest).Generation >= 0 },
	})
}

// TestAStartALiveGroupRefusedIsCommittedByItsMember: opening a subscription
// commits its start position from outside the group, and a live group refuses
// that commit. One consumer of the same name on another topic is enough. The
// refusal was reported to health and the start committed by nobody: until a
// first acknowledgement was, the group had no position, so a record still
// unsettled when its consumer closed, and everything published while the
// subscription had no consumer, was skipped by the next one, which resolved
// "latest" again at its own open. The consumer now commits the start as a
// member of the group once the partition is assigned to it, before it hands
// out a record, and again as it closes if that has not landed.
func TestAStartALiveGroupRefusedIsCommittedByItsMember(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	for _, tc := range []struct {
		name string
		// refused has the group refuse its member's commits until the close.
		refused bool
		// held has the first consumer receive a record and not settle it.
		held bool
	}{
		{"before a record is published", false, false},
		{"with a record unsettled", false, true},
		{"at the close, when the assignment's commit was refused", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			orders, payments := newTopic("orders"), newTopic("payments")
			cl := cluster(t, 1, []string{orders, payments})
			// No commit round, so the start is committed at the assignment
			// or at the close or not at all.
			c := openOn(t, cl, func(cfg *kq.Config) { cfg.CommitInterval = -1 })
			publish(t, c, payments, &mq.Message{Body: []byte("before the open")})
			refusal := refuseMemberCommits(cl, payments)
			if !tc.refused {
				refusal.Remove()
			}
			liveOn(t, c, orders, sub)

			first := consumerOn(t, c, payments, sub)
			var want []string
			if tc.held {
				publish(t, c, payments, &mq.Message{Body: []byte("unsettled")})
				want = append(want, "unsettled")
				receiveOne(t, first, 10*time.Second)
			}
			switch {
			case tc.refused:
				if refusal.Hits() == 0 {
					t.Error("a record was handed out before the member had tried to commit its partition's start")
				}
				refusal.Remove()
			case tc.held:
				if at := positionOf(cl, sub, payments, 0); at != 1 {
					t.Errorf("the group's position when the first record was handed out = %d, want its start, 1", at)
				}
			default:
				waitFor(t, 5*time.Second, "the member's commit of its start", func() bool { return positionOf(cl, sub, payments, 0) == 1 })
			}
			if err := first.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			publish(t, c, payments, &mq.Message{Body: []byte("while closed")})
			want = append(want, "while closed")

			next := consumerOn(t, c, payments, sub)
			var got []string
			receiveN(t, next, len(want), 5*time.Second, func(d *mq.Delivery) error {
				got = append(got, string(d.Body))
				return d.Ack()
			})
			if !slices.Equal(got, want) {
				t.Errorf("the next consumer received %q, want %q", got, want)
			}
		})
	}
}

// TestAConsumerClosedWhileItsPositionsAreFetchedLeavesItsStart: franz-go says
// which partitions it has been assigned before it asks the group for their
// positions, and a close in between cuts the question short. The consumer has
// been assigned the partition, so its start is the subscription's, and the
// close leaves it.
func TestAConsumerClosedWhileItsPositionsAreFetchedLeavesItsStart(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	for _, tc := range []struct {
		name string
		// at is the position the group has on the topic, or -1 for none.
		at, want int64
	}{
		{"a partition the group has no position on", -1, 3},
		{"a partition the group has a position on", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			orders, payments := newTopic("orders"), newTopic("payments")
			cl := cluster(t, 1, []string{orders, payments})
			c := openOn(t, cl, func(cfg *kq.Config) { cfg.CommitInterval = -1 })
			for i := range 3 {
				publish(t, c, payments, &mq.Message{Body: []byte("p" + strconv.Itoa(i))})
			}
			if tc.at >= 0 {
				positionOn(t, c, payments, sub, int(tc.at))
			}
			liveOn(t, c, orders, sub)

			// The member's read of its positions names the member, and the
			// first is answered only once the close has cut it short: the
			// broker answers a connection's requests in order, so nothing
			// else of the member's is until then.
			asked, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			answer := func() { once.Do(func() { close(release) }) }
			defer answer()
			var held atomic.Bool
			cl.ControlKey(int16(kmsg.OffsetFetch), func(req kmsg.Request) (kmsg.Response, error, bool) {
				cl.KeepControl()
				if r := req.(*kmsg.OffsetFetchRequest); len(r.Groups) == 0 || r.Groups[0].MemberID == nil || !held.CompareAndSwap(false, true) {
					return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
				}
				close(asked)
				cl.SleepControl(func() { <-release })
				return nil, nil, false //nolint:nilnil // as above
			})
			first := consumerOn(t, c, payments, sub)
			select {
			case <-asked:
			case <-time.After(10 * time.Second):
				t.Fatal("the member never asked for its positions, so the test proves nothing")
			}
			time.AfterFunc(200*time.Millisecond, answer)
			if err := first.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if at := positionOf(cl, sub, payments, 0); at != tc.want {
				t.Errorf("the group's position after the close = %d, want %d", at, tc.want)
			}
		})
	}
}

// TestAnUnsettledRecordFollowsItsPartitionInASharedGroup is the scale-up form
// of the loss above: the record is unsettled when its partition moves to a
// second consumer, whose own start is later than the record. The first
// consumer's settlement answers ErrLeaseLost, which promises a redelivery, and
// nobody was handed the record again.
func TestAnUnsettledRecordFollowsItsPartitionInASharedGroup(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	orders, payments := newTopic("orders"), newTopic("payments")
	cl := cluster(t, 2, []string{orders, payments})
	c := openOn(t, cl, func(cfg *kq.Config) { cfg.RevokeWait = 200 * time.Millisecond })
	liveOn(t, c, orders, sub)
	first := consumerOn(t, c, payments, sub)
	for p := range 2 {
		publishTo(t, c, payments, p, "held-"+strconv.Itoa(p))
	}
	held := receiveN(t, first, 2, 10*time.Second, func(*mq.Delivery) error { return nil })
	if held != 2 {
		t.Fatalf("the first consumer received %d of 2 records", held)
	}

	second := consumerOn(t, openOn(t, cl), payments, sub)
	d, err := tryReceiveOne(t, second, 10*time.Second)
	if err != nil {
		t.Fatalf("the record its partition's first consumer never settled was not handed to the second (%v)", err)
	}
	if !strings.HasPrefix(string(d.Body), "held-") {
		t.Errorf("the second consumer received %q first, want the unsettled record", d.Body)
	}
}

// TestAPositionTheGroupHasIsNotMovedByAStart: a partition the group has a
// position on starts there whatever start the consumer asks for, and opening
// the consumer on a live group moves nothing. The topic's other partition has
// none, and only its start is committed.
func TestAPositionTheGroupHasIsNotMovedByAStart(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	for _, tc := range []struct {
		name   string
		start  mq.StartPosition
		unread bool
		other  int64
	}{
		{"latest", mq.StartLatest(), false, 3},
		{"earliest", mq.StartEarliest(), false, 0},
		{"a sequence", mq.StartAtSequence(2), false, 2},
		{"earliest, and the open could not read the group's positions", mq.StartEarliest(), true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			orders, payments := newTopic("orders"), newTopic("payments")
			cl := cluster(t, 1, []string{orders, payments})
			c := openOn(t, cl)
			for i := range 3 {
				publish(t, c, payments, &mq.Message{Body: []byte("p0-" + strconv.Itoa(i))})
			}
			positionOn(t, c, payments, sub, 1)
			if at := positionOf(cl, sub, payments, 0); at != 1 {
				t.Fatalf("the group's position on partition 0 = %d, want 1", at)
			}
			growTo(t, cl, payments, 2)
			c = openOn(t, cl, func(cfg *kq.Config) { cfg.CommitInterval = -1 })
			for i := positionEnd(cl, payments, 1); i < 3; i++ {
				publishTo(t, c, payments, 1, "p1-"+strconv.FormatInt(i, 10))
			}
			liveOn(t, c, orders, sub)
			unread := &kfake.FaultHandle{}
			if tc.unread {
				unread = cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetFetch}, Group: sub, Err: kerr.UnknownServerError, Count: -1})
			}
			cons := consumerFrom(t, c, payments, sub, tc.start)
			if tc.unread {
				if unread.Hits() == 0 {
					t.Fatal("the open never met the injected error, so the test proves nothing")
				}
				unread.Remove()
			}
			waitFor(t, 5*time.Second, "the member's commit of the other partition's start", func() bool {
				return positionOf(cl, sub, payments, 1) == tc.other
			})
			if d := receiveOne(t, cons, 10*time.Second); d.Info().Partition == 0 && d.Info().Offset != 1 {
				t.Errorf("partition 0 started at offset %d, want the group's position, 1", d.Info().Offset)
			}
			if err := cons.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if at := positionOf(cl, sub, payments, 0); at != 1 {
				t.Errorf("the group's position on partition 0 after an open from %s = %d, want the 1 it had", tc.name, at)
			}
		})
	}
}

// TestAPositionEqualToTheStartSequenceIsAPosition: franz-go hands the driver
// the start offset it was configured with for a partition the group has no
// position on, and a position committed without a leader epoch, as the kafka-go
// client commits them, looked the same when it was the sequence the consumer
// asked to start at. The driver then moved it into the log. Here the
// position is beyond the end of a log that has lost its records, and such a
// position resumes at the start of what the log still holds.
func TestAPositionEqualToTheStartSequenceIsAPosition(t *testing.T) {
	t.Parallel()
	const sub, position = "g-sequence-position", 7
	topic := newTopic("sequence-position")
	cl := cluster(t, 1, []string{topic})
	raw, err := kgo.NewClient(kgo.SeedBrokers(cl.ListenAddrs()...))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	defer raw.Close()
	offsets := make(kadm.Offsets)
	offsets.Add(kadm.Offset{Topic: topic, At: position, LeaderEpoch: -1})
	if err := kadm.NewClient(raw).CommitAllOffsets(t.Context(), sub, offsets); err != nil {
		t.Fatalf("committing the position: %v", err)
	}
	c := openOn(t, cl)
	want := []string{"p0", "p1", "p2"}
	for _, body := range want {
		publish(t, c, topic, &mq.Message{Body: []byte(body)})
	}
	cons := consumerFrom(t, c, topic, sub, mq.StartAtSequence(position))
	var got []string
	receiveN(t, cons, len(want), 5*time.Second, func(d *mq.Delivery) error {
		got = append(got, string(d.Body))
		return d.Ack()
	})
	if !slices.Equal(got, want) {
		t.Errorf("received %q, want the records the log still holds, %q", got, want)
	}
}

// TestEnsureSubscriptionOnALiveGroupIsRefused: EnsureSubscription makes a
// subscription by committing its start position from outside the group, which
// a live group refuses. It returned nil having committed nothing, so a record
// published after it was never delivered. It returns the refusal now, with
// what to do about it, once per call and not on the health, and succeeds when
// no consumer of the name is connected or the subscription has its positions
// already.
func TestEnsureSubscriptionOnALiveGroupIsRefused(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	orders, payments := newTopic("orders"), newTopic("payments")
	cl := cluster(t, 1, []string{orders, payments})
	service := openOn(t, cl)
	live := liveOn(t, service, orders, sub)
	c, b := openPair(t, cl)
	admin, err := c.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	spec := mq.SubscriptionSpec{Topic: payments, Name: sub}

	err = admin.EnsureSubscription(t.Context(), spec)
	if mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) {
		t.Fatalf("EnsureSubscription while a consumer of the name is connected = %v (code %v, retryable %v), want CodeConflict, not retryable",
			err, mq.CodeOf(err), mq.IsRetryable(err))
	}
	// The first is the one that always works. The text names no Go method,
	// because `iqmq topology apply` prints it.
	after := 0
	for _, remedy := range []string{"open a consumer of this topic", "another subscription name", "while no consumer of the name is connected"} {
		at := strings.Index(err.Error(), remedy)
		if at < after {
			t.Errorf("the refusal %q does not name the remedy %q, or not in its turn", err, remedy)
		}
		after = at
	}
	if strings.Contains(err.Error(), "EnsureSubscription") {
		t.Errorf("the refusal %q names a Go method", err)
	}
	if h := b.Health(); h.State != mq.HealthReady || b.DegradedTransitions() != 0 {
		t.Errorf("Health after a refusal its caller was told of = %v (%v), %d Degraded transitions, want Ready and none", h.State, h.Err, b.DegradedTransitions())
	}
	if err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: orders, Name: sub}); err != nil {
		t.Errorf("EnsureSubscription of a live subscription that has its position = %v, want nil", err)
	}

	if err := live.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := admin.EnsureSubscription(t.Context(), spec); err != nil {
		t.Fatalf("EnsureSubscription once no consumer of the name is connected: %v", err)
	}
	publish(t, service, payments, &mq.Message{Body: []byte("after-ensure")})
	if d := receiveOne(t, consumerOn(t, service, payments, sub), 10*time.Second); string(d.Body) != "after-ensure" {
		t.Errorf("first delivery = %q, want %q", d.Body, "after-ensure")
	}
}

// TestEnsureSubscriptionBesideAnotherProcessThatOpenedFirst: processes of one
// deployment start together, and one can ensure the subscription and open its
// consumer between another's read of the group's positions and its commit.
// The group is live by then and refuses the commit, and the subscription has
// its position, so there is nothing to refuse the caller.
func TestEnsureSubscriptionBesideAnotherProcessThatOpenedFirst(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	payments := newTopic("payments")
	cl := cluster(t, 1, []string{payments})
	liveOn(t, openOn(t, cl), payments, sub)
	c, b := openPair(t, cl)
	admin, err := c.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	// The first read is answered as it was before the other process's commit.
	before := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetFetch}, Group: sub, Err: kerr.GroupIDNotFound})
	if err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: payments, Name: sub}); err != nil {
		t.Errorf("EnsureSubscription of a subscription that another process has opened = %v, want nil", err)
	}
	if before.Hits() == 0 {
		t.Fatal("the group's positions were never read, so the test proves nothing")
	}
	if h := b.Health(); h.State != mq.HealthReady {
		t.Errorf("Health = %v (%v), want Ready", h.State, h.Err)
	}
}

package kafkago_test

import (
	"cmp"
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	kq "github.com/iqhive/iqmq/drivers/kafka/kafkago"
)

// trouble has a cluster answer one kind of request badly until stop is called.
type trouble func(t *testing.T, cl *kfake.Cluster) (stop func())

// refusing answers with err, for those partitions alone when any are named.
func refusing(key kmsg.Key, err *kerr.Error, partitions ...int32) trouble {
	return func(_ *testing.T, cl *kfake.Cluster) func() {
		return cl.Fault(kfake.Fault{Keys: []kmsg.Key{key}, Partitions: partitions, Err: err, Count: -1}).Remove
	}
}

// silent leaves the requests unanswered until stop is called, once the cluster
// has answered the first few.
func silent(key kmsg.Key, answered int32) trouble {
	return func(t *testing.T, cl *kfake.Cluster) func() {
		t.Helper()
		stopped := make(chan struct{})
		stop := sync.OnceFunc(func() { close(stopped) })
		t.Cleanup(stop)
		var asked atomic.Int32
		cl.ControlKey(int16(key), func(kmsg.Request) (kmsg.Response, error, bool) {
			cl.KeepControl()
			if asked.Add(1) > answered {
				cl.SleepControl(func() { <-stopped })
			}
			return nil, nil, false // not handled, so the cluster answers
		})
		return stop
	}
}

// both is two troubles at once.
func both(one, other trouble) trouble {
	return func(t *testing.T, cl *kfake.Cluster) func() {
		t.Helper()
		stopOne, stopOther := one(t, cl), other(t, cl)
		return func() { stopOne(); stopOther() }
	}
}

// answering has answer reply to the requests, or close their connection with
// an error.
func answering(key kmsg.Key, answer func(kmsg.Request) (kmsg.Response, error)) trouble {
	return func(_ *testing.T, cl *kfake.Cluster) func() {
		var stopped atomic.Bool
		cl.ControlKey(int16(key), func(req kmsg.Request) (kmsg.Response, error, bool) {
			cl.KeepControl()
			if stopped.Load() {
				return nil, nil, false // not handled, so the cluster answers
			}
			resp, err := answer(req)
			return resp, err, true
		})
		return func() { stopped.Store(true) }
	}
}

// cut is a request whose connection drops before its answer.
func cut(kmsg.Request) (kmsg.Response, error) { return nil, errors.New("the connection dropped") }

// oneUnread fails to read the group's position on partition 0, and has none for
// any other partition.
func oneUnread(req kmsg.Request) (kmsg.Response, error) {
	return offsetUnread(req, req.(*kmsg.OffsetFetchRequest).Topics[0].Topic), nil
}

// noBounds lists partition 0 of an empty topic, and has no offset for any
// other partition and no error either.
func noBounds(req kmsg.Request) (kmsg.Response, error) {
	r := req.(*kmsg.ListOffsetsRequest)
	resp := r.ResponseKind().(*kmsg.ListOffsetsResponse)
	for _, rt := range r.Topics {
		st := kmsg.NewListOffsetsResponseTopic()
		st.Topic = rt.Topic
		for _, rp := range rt.Partitions {
			sp := kmsg.NewListOffsetsResponseTopicPartition()
			sp.Partition, sp.Timestamp, sp.Offset = rp.Partition, rp.Timestamp, -1
			if rp.Partition == 0 {
				sp.Offset = 0
			}
			st.Partitions = append(st.Partitions, sp)
		}
		resp.Topics = append(resp.Topics, st)
	}
	return resp, nil
}

// describing describes every group as one of this type in this state, whose
// members joined with this metadata.
func describing(kind, state string, metadata ...[]byte) func(kmsg.Request) (kmsg.Response, error) {
	return func(req kmsg.Request) (kmsg.Response, error) {
		r := req.(*kmsg.DescribeGroupsRequest)
		resp := r.ResponseKind().(*kmsg.DescribeGroupsResponse)
		for _, name := range r.Groups {
			g := kmsg.NewDescribeGroupsResponseGroup()
			g.Group, g.ProtocolType, g.State = name, kind, state
			for _, sent := range metadata {
				m := kmsg.NewDescribeGroupsResponseGroupMember()
				m.ProtocolMetadata = sent
				g.Members = append(g.Members, m)
			}
			resp.Groups = append(resp.Groups, g)
		}
		return resp, nil
	}
}

// consumerOf is the metadata a consumer of topic joins its group with.
func consumerOf(topic string) []byte {
	m := kmsg.NewConsumerMemberMetadata()
	m.Version, m.Topics = 3, []string{topic}
	return m.AppendTo(nil)
}

// tooManyTopics is a consumer's metadata that says 2^31-1 topics follow, and
// ends there.
const tooManyTopics = "\x00\x00\x7f\xff\xff\xff"

// joinAs has one member of any protocol type, with any metadata, join the group
// and stay in it.
func joinAs(t *testing.T, cl *kfake.Cluster, group, kind, metadata string) {
	t.Helper()
	member, err := kgo.NewClient(kgo.SeedBrokers(cl.ListenAddrs()...))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	t.Cleanup(member.Close)
	join := kmsg.NewPtrJoinGroupRequest()
	join.Group, join.ProtocolType, join.SessionTimeoutMillis, join.RebalanceTimeoutMillis = group, kind, 60_000, 60_000
	proto := kmsg.NewJoinGroupRequestProtocol()
	proto.Name, proto.Metadata = "v0", []byte(metadata)
	join.Protocols = append(join.Protocols, proto)
	joined, err := join.RequestWith(t.Context(), member)
	if err == nil && joined.ErrorCode == kerr.MemberIDRequired.Code {
		join.MemberID = joined.MemberID
		joined, err = join.RequestWith(t.Context(), member)
	}
	if err = cmp.Or(err, kerr.ErrorForCode(joined.ErrorCode)); err != nil {
		t.Fatalf("JoinGroup: %v", err)
	}
	assign := kmsg.NewPtrSyncGroupRequest()
	assign.Group, assign.MemberID, assign.Generation = group, joined.MemberID, joined.Generation
	assigned, err := assign.RequestWith(t.Context(), member)
	if err = cmp.Or(err, kerr.ErrorForCode(assigned.ErrorCode)); err != nil {
		t.Fatalf("SyncGroup: %v", err)
	}
}

// rebalancing has a consumer of another topic join the group, and holds the
// group's assignment until stop is called.
func rebalancing(group string) trouble {
	return func(t *testing.T, cl *kfake.Cluster) func() {
		t.Helper()
		other := newTopic("other")
		if err := cl.CreateTopic(other, 1, nil); err != nil {
			t.Fatalf("creating %s: %v", other, err)
		}
		release := holdAssignment(t, cl)
		consumerOn(t, openOn(t, cl), other, group)
		waitFor(t, 5*time.Second, "the group to rebalance", func() bool { return cl.GroupInfo(group).State != "Stable" })
		return release
	}
}

// positions is how many partitions of topic the group has a position on.
func positions(cl *kfake.Cluster, group, topic string, partitions int32) int {
	n := 0
	for p := range partitions {
		if positionOf(cl, group, topic, p) >= 0 {
			n++
		}
	}
	return n
}

// TestEnsureSubscriptionReturnsEveryFailureToSaveTheStart: EnsureSubscription
// answered nil when the group's positions or a partition's start could not be
// read, and when the coordinator refused the commit for any reason but a live
// group, and reported the failure to the health. The caller went on as though it
// had its subscription, and what was published until a consumer opened was
// skipped. Each is returned now, and says whether asking again can help, and
// the health is left alone. A partition that could be given its position has
// one, and a second call finishes the job once the trouble has passed.
//
// A consumer that opens in the same trouble opens all the same, with the
// failure in its health.
func TestEnsureSubscriptionReturnsEveryFailureToSaveTheStart(t *testing.T) {
	t.Parallel()
	const bound, patience = time.Second, 300 * time.Millisecond
	gives := func(ctx context.Context) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(ctx)
		time.AfterFunc(patience, cancel)
		return ctx, cancel
	}
	hurries := func(ctx context.Context) (context.Context, context.CancelFunc) {
		return context.WithTimeout(ctx, patience)
	}
	for _, tc := range []struct {
		name string
		in   trouble
		// caller is the caller's own context, when it ends before the
		// driver's bound does.
		caller    func(context.Context) (context.Context, context.CancelFunc)
		code      mq.ErrorCode
		retryable bool
		// saved is how many of the topic's two partitions have a position
		// after the call.
		saved int
	}{
		{name: "the group's positions are forbidden", in: refusing(kmsg.OffsetFetch, kerr.GroupAuthorizationFailed), code: mq.CodeForbidden},
		{name: "one partition's position is unread", in: answering(kmsg.OffsetFetch, oneUnread), code: mq.CodeUnknown, saved: 1},
		{name: "the coordinator loads throughout", in: refusing(kmsg.OffsetFetch, kerr.CoordinatorLoadInProgress), code: mq.CodeUnavailable, retryable: true},
		{name: "the coordinator loads, then does not answer", in: both(refusing(kmsg.OffsetFetch, kerr.CoordinatorLoadInProgress), silent(kmsg.OffsetFetch, 1)), code: mq.CodeUnavailable, retryable: true},
		{name: "the positions are never answered", in: silent(kmsg.OffsetFetch, 0), code: mq.CodeDeadlineExceeded, retryable: true},

		{name: "the topic may not be read", in: refusing(kmsg.ListOffsets, kerr.TopicAuthorizationFailed), code: mq.CodeForbidden},
		{name: "one partition has no leader throughout", in: refusing(kmsg.ListOffsets, kerr.LeaderNotAvailable, 1), code: mq.CodeUnavailable, retryable: true, saved: 1},
		// A read asks for each end of each partition: both partitions first, then
		// the one left.
		{name: "one partition has no leader, then no answer", in: both(refusing(kmsg.ListOffsets, kerr.LeaderNotAvailable, 1), silent(kmsg.ListOffsets, 4+2)), code: mq.CodeUnavailable, retryable: true, saved: 1},
		{name: "one leader does not know its offsets throughout", in: refusing(kmsg.ListOffsets, kerr.OffsetNotAvailable, 1), code: mq.CodeUnavailable, retryable: true, saved: 1},
		{name: "one partition has no log bounds throughout", in: answering(kmsg.ListOffsets, noBounds), code: mq.CodeUnavailable, retryable: true, saved: 1},

		{name: "the commit is forbidden on the group", in: refusing(kmsg.OffsetCommit, kerr.GroupAuthorizationFailed), code: mq.CodeForbidden},
		{name: "the commit is forbidden on the topic", in: refusing(kmsg.OffsetCommit, kerr.TopicAuthorizationFailed), code: mq.CodeForbidden},
		{name: "the commit fails for one partition", in: refusing(kmsg.OffsetCommit, kerr.UnknownServerError, 1), code: mq.CodeUnknown, saved: 1},
		{name: "the commit is too large", in: refusing(kmsg.OffsetCommit, kerr.InvalidCommitOffsetSize), code: mq.CodeInvalidArgument},
		{name: "the coordinator has yet to learn of the topic", in: refusing(kmsg.OffsetCommit, kerr.UnknownTopicOrPartition), code: mq.CodeNotFound, retryable: true},
		{name: "the name is a share group's", in: refusing(kmsg.OffsetCommit, kerr.GroupIDNotFound), code: mq.CodeConflict},
		{name: "the coordinator is elsewhere throughout", in: refusing(kmsg.OffsetCommit, kerr.NotCoordinator), code: mq.CodeUnavailable, retryable: true},
		{name: "the group rebalances throughout", in: refusing(kmsg.OffsetCommit, kerr.RebalanceInProgress), code: mq.CodeUnavailable, retryable: true},
		// The commit landed, which the caller learns by asking again.
		{name: "the commit times out at the broker", in: refusing(kmsg.OffsetCommit, kerr.RequestTimedOut), code: mq.CodeUnavailable, retryable: true, saved: 2},
		{name: "the commit's connection drops", in: answering(kmsg.OffsetCommit, cut), code: mq.CodeUnavailable, retryable: true},
		{name: "the commit is never answered", in: silent(kmsg.OffsetCommit, 0), code: mq.CodeDeadlineExceeded, retryable: true},

		// What it was waiting for says nothing of a caller that gave up.
		{name: "the caller cancels while the coordinator loads", in: refusing(kmsg.OffsetCommit, kerr.CoordinatorLoadInProgress), caller: gives, code: mq.CodeCanceled},
		{name: "the caller's deadline passes while the coordinator loads", in: refusing(kmsg.OffsetCommit, kerr.CoordinatorLoadInProgress), caller: hurries, code: mq.CodeDeadlineExceeded, retryable: true},
		{name: "the caller cancels while a partition has no leader", in: refusing(kmsg.ListOffsets, kerr.LeaderNotAvailable, 1), caller: gives, code: mq.CodeCanceled, saved: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const sub = "billing"
			topic := newTopic("payments")
			cl := cluster(t, 2, []string{topic})
			bounded := func(cfg *kq.Config) { cfg.RequestTimeout = bound }
			c, b := openPair(t, cl, bounded)
			adm := adminFor(t, c)
			spec := mq.SubscriptionSpec{Topic: topic, Name: sub}
			stop := tc.in(t, cl)
			defer stop()

			ctx, cancel := t.Context(), context.CancelFunc(func() {})
			if tc.caller != nil {
				ctx, cancel = tc.caller(ctx)
			}
			err := adm.EnsureSubscription(ctx, spec)
			cancel()
			if err == nil || mq.CodeOf(err) != tc.code || mq.IsRetryable(err) != tc.retryable || mq.IsAmbiguous(err) {
				t.Errorf("EnsureSubscription = %v (code %v, retryable %v, ambiguous %v), want code %v, retryable %v, not ambiguous",
					err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err), tc.code, tc.retryable)
			}
			if missing := tc.code == mq.CodeNotFound; mq.IsTopicNotFound(err) != missing || mq.IsSubscriptionNotFound(err) {
				t.Errorf("EnsureSubscription = %v: IsTopicNotFound %v and IsSubscriptionNotFound %v, want %v and false",
					err, mq.IsTopicNotFound(err), mq.IsSubscriptionNotFound(err), missing)
			}
			if h := b.Health(); h.State != mq.HealthReady || b.DegradedTransitions() != 0 {
				t.Errorf("Health after a failure its caller was told of = %v (%v), %d Degraded transitions, want Ready and none", h.State, h.Err, b.DegradedTransitions())
			}
			if n := positions(cl, sub, topic, 2); n != tc.saved {
				t.Errorf("%d of 2 partitions have a position after the failure, want %d", n, tc.saved)
			}

			if tc.caller == nil {
				oc, ob := openPair(t, cl, bounded)
				consumerOn(t, oc, topic, "opened")
				if h := ob.Health(); h.State != mq.HealthDegraded || h.Err == nil {
					t.Errorf("Health of a client whose consumer opened in the same trouble = %v (%v), want Degraded with the failure", h.State, h.Err)
				}
			}
			stop()
			if err := adm.EnsureSubscription(t.Context(), spec); err != nil {
				t.Errorf("EnsureSubscription once the trouble has passed = %v, want nil", err)
			}
			if n := positions(cl, sub, topic, 2); n != 2 {
				t.Errorf("%d of 2 partitions have a position after the second call, want both", n)
			}
		})
	}
}

// TestEnsureSubscriptionOfATopicDeletedMeanwhile: a coordinator says of a topic
// that is gone what it says of one it has yet to learn of, so the call that
// meets it can be made again. So can one whose topic goes from the client's
// metadata while the group is asked what it consumes, which had no partition
// left to commit and answered nil. One made once the metadata has dropped the
// topic waits for it, and tells for good that it does not exist.
func TestEnsureSubscriptionOfATopicDeletedMeanwhile(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// during is the request the topic is deleted under.
		during kmsg.Key
		// live has a consumer of another topic connected, so that the group is
		// asked.
		live bool
	}{
		{"as the start is committed", kmsg.OffsetCommit, false},
		{"as the group is asked what it consumes", kmsg.DescribeGroups, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const sub = "billing"
			orders, payments := newTopic("orders"), newTopic("payments")
			cl := cluster(t, 1, []string{orders, payments})
			if tc.live {
				consumerOn(t, openOn(t, cl), orders, sub)
				generation(t, cl, sub, 1)
			}
			adm := adminFor(t, openOn(t, cl, func(cfg *kq.Config) {
				cfg.RequestTimeout, cfg.MetadataTTL = 2*time.Second, 100*time.Millisecond
			}))
			cl.ControlKey(int16(tc.during), func(kmsg.Request) (kmsg.Response, error, bool) {
				cl.SleepControl(func() {
					_ = cl.DeleteTopic(payments)
					for tc.live && listed(t, adm, payments) {
						time.Sleep(10 * time.Millisecond)
					}
				})
				return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
			})
			ensure := func() error {
				err := adm.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: payments, Name: sub})
				if !mq.IsTopicNotFound(err) || mq.IsSubscriptionNotFound(err) {
					t.Fatalf("EnsureSubscription of a topic that is gone = %v (code %v), want the topic missing", err, mq.CodeOf(err))
				}
				return err
			}
			if err := ensure(); !mq.IsRetryable(err) {
				t.Errorf("EnsureSubscription as its topic is deleted = %v, want it retryable", err)
			}
			waitFor(t, 10*time.Second, "a refusal no retry can cure", func() bool { return !mq.IsRetryable(ensure()) })
		})
	}
}

// franzMember is a franz-go consumer of the group on topic, which joins with a
// later version of the member metadata than kafka-go reads.
func franzMember(t *testing.T, cl *kfake.Cluster, topic, group string) {
	t.Helper()
	member, err := kgo.NewClient(kgo.SeedBrokers(cl.ListenAddrs()...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	t.Cleanup(member.Close)
}

// TestEnsureSubscriptionOfATopicThatHasGrown: a topic that gains a partition
// leaves an existing subscription without a position there, and a live group
// takes none from outside. With a consumer of the topic connected there is
// nothing to refuse, because the group's consumers take the partition up at its
// next rebalance. A service that ensures its subscription before it opens its
// consumer was refused each time a new replica started. With no consumer of the
// topic connected, or nobody to say whether there is one, the refusal stands.
func TestEnsureSubscriptionOfATopicThatHasGrown(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	for _, tc := range []struct {
		name string
		// connected has the group's one member join. It is a consumer of the
		// topic unless it says otherwise.
		connected func(t *testing.T, cl *kfake.Cluster, c *mq.Client, orders, payments string)
		// then runs before the call.
		then    func(t *testing.T, cl *kfake.Cluster, payments string)
		refused bool
	}{
		{name: "a consumer of the topic is connected"},
		{name: "a franz-go consumer of the topic is connected", connected: func(t *testing.T, cl *kfake.Cluster, _ *mq.Client, _, payments string) {
			t.Helper()
			franzMember(t, cl, payments, sub)
		}},
		{name: "the group of a consumer of the topic is rebalancing", then: func(t *testing.T, cl *kfake.Cluster, _ string) {
			t.Helper()
			time.AfterFunc(500*time.Millisecond, rebalancing(sub)(t, cl))
		}},
		{name: "the group is described at the second attempt", then: func(_ *testing.T, cl *kfake.Cluster, _ string) {
			cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.DescribeGroups}, Err: kerr.UnknownServerError, Count: 1})
		}},
		{name: "a member that cannot be read is connected beside a consumer of the topic", then: func(t *testing.T, cl *kfake.Cluster, payments string) {
			t.Helper()
			answering(kmsg.DescribeGroups, describing("consumer", "Stable", []byte(tooManyTopics), consumerOf(payments)))(t, cl)
		}},
		{name: "only a consumer of another topic is connected", refused: true, connected: func(t *testing.T, _ *kfake.Cluster, c *mq.Client, orders, _ string) {
			t.Helper()
			consumerOn(t, c, orders, sub)
		}},
		{name: "the group is one of another type", refused: true, connected: func(t *testing.T, cl *kfake.Cluster, _ *mq.Client, _, payments string) {
			t.Helper()
			joinAs(t, cl, sub, "registry", string(consumerOf(payments)))
		}},
		{name: "the group may not be described", refused: true, then: func(t *testing.T, cl *kfake.Cluster, _ string) {
			t.Helper()
			refusing(kmsg.DescribeGroups, kerr.GroupAuthorizationFailed)(t, cl)
		}},
		// As one of the newer consumer protocol (KIP-848) is.
		{name: "the group is described as dead", refused: true, then: func(t *testing.T, cl *kfake.Cluster, _ string) {
			t.Helper()
			answering(kmsg.DescribeGroups, describing("", "Dead"))(t, cl)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			orders, payments := newTopic("orders"), newTopic("payments")
			cl := cluster(t, 1, []string{orders, payments})
			service := openOn(t, cl)
			adm := adminFor(t, service)
			spec := mq.SubscriptionSpec{Topic: payments, Name: sub}
			if err := adm.EnsureSubscription(t.Context(), spec); err != nil {
				t.Fatalf("EnsureSubscription of a new subscription: %v", err)
			}
			if tc.connected != nil {
				tc.connected(t, cl, service, orders, payments)
			} else {
				consumerOn(t, service, payments, sub)
			}
			generation(t, cl, sub, 1)
			growTo(t, cl, payments, 2)
			if tc.then != nil {
				tc.then(t, cl, payments)
			}

			const bound = 10 * time.Second
			replica, b := openPair(t, cl, func(cfg *kq.Config) { cfg.RequestTimeout = bound })
			asked := time.Now()
			err := adminFor(t, replica).EnsureSubscription(t.Context(), spec)
			if took := time.Since(asked); took > bound/2 {
				t.Errorf("EnsureSubscription took %v of its %v, want an answer as soon as there is one", took, bound)
			}
			switch {
			case tc.refused && (mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err)):
				t.Errorf("EnsureSubscription = %v (code %v, retryable %v), want CodeConflict, not retryable", err, mq.CodeOf(err), mq.IsRetryable(err))
			case !tc.refused && err != nil:
				t.Errorf("EnsureSubscription = %v (code %v), want nil: the subscription exists, and its consumer takes the new partition up", err, mq.CodeOf(err))
			}
			if h := b.Health(); h.State != mq.HealthReady || b.DegradedTransitions() != 0 {
				t.Errorf("Health = %v (%v), %d Degraded transitions, want Ready and none", h.State, h.Err, b.DegradedTransitions())
			}
		})
	}
}

// TestEnsureSubscriptionWhenTheGroupDoesNotSayInTime: the call's time can be up
// before the group has said whether its consumers consume the topic that has
// grown. A rebalance waits for a consumer that has died for longer than the
// call does, and a partition with no leader takes up the time as well. That was
// CodeConflict, which a deployment gives up on, though only time had to pass. It
// is CodeUnavailable, and a call made later answers. A subscription without a
// position on the topic does not exist, whatever its group says of the topic.
func TestEnsureSubscriptionWhenTheGroupDoesNotSayInTime(t *testing.T) {
	t.Parallel()
	const sub, bound = "billing", time.Second
	for _, tc := range []struct {
		name string
		in   trouble
		// absent is a subscription that has no position on the topic.
		absent bool
		// hurry is the caller's own time, when that ends before the bound does.
		hurry     time.Duration
		code      mq.ErrorCode
		retryable bool
	}{
		{name: "the group rebalances throughout", in: rebalancing(sub), code: mq.CodeUnavailable, retryable: true},
		{name: "another new partition has no leader throughout", in: refusing(kmsg.ListOffsets, kerr.LeaderNotAvailable, 2), code: mq.CodeUnavailable, retryable: true},
		{name: "the coordinator loads throughout", in: refusing(kmsg.DescribeGroups, kerr.CoordinatorLoadInProgress), code: mq.CodeUnavailable, retryable: true},
		{name: "the connection drops whenever the group is asked", in: answering(kmsg.DescribeGroups, cut), code: mq.CodeUnavailable, retryable: true},
		{name: "the group is asked and never answered for", in: silent(kmsg.DescribeGroups, 0), code: mq.CodeUnavailable, retryable: true},
		{name: "the caller's deadline passes while the group rebalances", in: rebalancing(sub), hurry: bound / 4, code: mq.CodeDeadlineExceeded, retryable: true},
		{name: "the group rebalances throughout, and the subscription does not exist", in: rebalancing(sub), absent: true, code: mq.CodeConflict},
		{name: "the group rebalances throughout, and is one of another type", in: answering(kmsg.DescribeGroups, describing("sr", "PreparingRebalance")), code: mq.CodeConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			orders, payments := newTopic("orders"), newTopic("payments")
			cl := cluster(t, 1, []string{orders, payments})
			// Neither time runs out on the member while its group is held.
			service := openOn(t, cl, func(cfg *kq.Config) { cfg.SessionTimeout, cfg.RebalanceTimeout = 30*time.Second, 30*time.Second })
			topic := payments
			if tc.absent {
				topic = orders
			}
			consumerOn(t, service, topic, sub)
			generation(t, cl, sub, 1)
			growTo(t, cl, payments, 3)
			stop := tc.in(t, cl)
			defer stop()

			c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.RequestTimeout = bound })
			adm := adminFor(t, c)
			spec := mq.SubscriptionSpec{Topic: payments, Name: sub}
			ctx, cancel := t.Context(), context.CancelFunc(func() {})
			if tc.hurry > 0 {
				ctx, cancel = context.WithTimeout(ctx, tc.hurry)
			}
			err := adm.EnsureSubscription(ctx, spec)
			cancel()
			if err == nil || mq.CodeOf(err) != tc.code || mq.IsRetryable(err) != tc.retryable || mq.IsAmbiguous(err) {
				t.Errorf("EnsureSubscription = %v (code %v, retryable %v, ambiguous %v), want code %v, retryable %v, not ambiguous",
					err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err), tc.code, tc.retryable)
			}
			if h := b.Health(); h.State != mq.HealthReady || b.DegradedTransitions() != 0 {
				t.Errorf("Health after a failure its caller was told of = %v (%v), %d Degraded transitions, want Ready and none", h.State, h.Err, b.DegradedTransitions())
			}
			if tc.absent {
				return
			}
			stop()
			waitFor(t, 10*time.Second, "the group to be stable", func() bool { return cl.GroupInfo(sub).State == "Stable" })
			if err := adm.EnsureSubscription(t.Context(), spec); err != nil {
				t.Errorf("EnsureSubscription once the group can say = %v (code %v), want nil", err, mq.CodeOf(err))
			}
		})
	}
}

// TestEnsureSubscriptionReadsNoMetadataItCannotTrust: the group that refuses
// the commit can be one of another type, whose members send metadata of their
// own, and a consumer can send what it likes. kafka-go's decoder makes room for
// as many topics as the bytes say there are: 28 GB for the JSON text here, which
// ended the process where it could not be had.
func TestEnsureSubscriptionReadsNoMetadataItCannotTrust(t *testing.T) {
	const sub = "billing"
	for _, tc := range []struct{ name, kind, metadata, says string }{
		{"a group of another type", "sr", `{"host":"registry","port":8081,"version":1}`, "not a consumer group"},
		{"a consumer that sent the same", "consumer", `{"host":"registry","port":8081,"version":1}`, "a consumer of this subscription name is connected"},
		{"a consumer of 2^31-1 topics", "consumer", tooManyTopics, "a consumer of this subscription name is connected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payments := newTopic("payments")
			cl := cluster(t, 1, []string{payments})
			joinAs(t, cl, sub, tc.kind, tc.metadata)
			adm := adminFor(t, openOn(t, cl))
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			err := adm.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: payments, Name: sub})
			runtime.ReadMemStats(&after)
			if mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || !strings.Contains(err.Error(), tc.says) {
				t.Errorf("EnsureSubscription = %v (code %v, retryable %v), want CodeConflict, not retryable, that says %q", err, mq.CodeOf(err), mq.IsRetryable(err), tc.says)
			}
			if took := after.TotalAlloc - before.TotalAlloc; took > 64<<20 {
				t.Errorf("EnsureSubscription allocated %d MiB", took>>20)
			}
		})
	}
}

// TestAConsumerTakesUpAPartitionEnsureSubscriptionLeftToIt is what the nil
// above promises: the connected consumer reads the partition its topic gained
// from the partition's beginning, once the group rebalances for whatever reason.
func TestAConsumerTakesUpAPartitionEnsureSubscriptionLeftToIt(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	orders, payments := newTopic("orders"), newTopic("payments")
	cl := cluster(t, 1, []string{orders, payments})
	service := openOn(t, cl)
	cons := consumerOn(t, service, payments, sub)
	generation(t, cl, sub, 1)
	growTo(t, cl, payments, 2) // which publishes "p0" and "p1", one to each partition
	replica := openOn(t, cl)
	if err := adminFor(t, replica).EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: payments, Name: sub}); err != nil {
		t.Fatalf("EnsureSubscription = %v, want nil: the subscription exists, and its consumer takes the new partition up", err)
	}
	consumerOn(t, replica, orders, sub) // a rebalance
	if got, want := receiveBodies(t, cons, 2), []string{"p0", "p1"}; !slices.Equal(got, want) {
		t.Errorf("received %q of the topic that grew, want %q", got, want)
	}
}

// TestEnsureSubscriptionWithoutAPositionIsRefusedBesideItsConsumer: a consumer
// of the topic is connected, and the group has no position on any of its
// partitions, because the consumer has yet to commit its start or the topic was
// deleted, which takes the positions with it, and made again. Such a
// subscription does not exist yet, and nil would say that it does.
func TestEnsureSubscriptionWithoutAPositionIsRefusedBesideItsConsumer(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	orders, payments := newTopic("orders"), newTopic("payments")
	cl := cluster(t, 1, []string{orders, payments})
	service := openOn(t, cl)
	liveOn(t, service, orders, sub)
	refuseMemberCommits(cl, payments)
	consumerOn(t, service, payments, sub)
	generation(t, cl, sub, 2)
	err := adminFor(t, openOn(t, cl)).EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: payments, Name: sub})
	if mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) {
		t.Errorf("EnsureSubscription = %v (code %v, retryable %v), want CodeConflict, not retryable: the subscription has no position", err, mq.CodeOf(err), mq.IsRetryable(err))
	}
}

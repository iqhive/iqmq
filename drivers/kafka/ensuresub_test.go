package kafka_test

import (
	"cmp"
	"context"
	"errors"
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
	kq "github.com/iqhive/iqmq/drivers/kafka"
)

// adminFor is the client's Admin, or the end of the test.
func adminFor(t *testing.T, c *mq.Client) mq.Admin {
	t.Helper()
	adm, err := c.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	return adm
}

// trouble has a cluster answer one kind of request badly until stop is called.
// topic is the one the test works on.
type trouble func(t *testing.T, cl *kfake.Cluster, topic string) (stop func())

// refusing answers with err, for those partitions alone when any are named.
func refusing(key kmsg.Key, err *kerr.Error, partitions ...int32) trouble {
	return func(_ *testing.T, cl *kfake.Cluster, _ string) func() {
		return cl.Fault(kfake.Fault{Keys: []kmsg.Key{key}, Partitions: partitions, Err: err, Count: -1}).Remove
	}
}

// silent leaves the requests unanswered until stop is called.
func silent(key kmsg.Key) trouble {
	return func(t *testing.T, cl *kfake.Cluster, _ string) func() {
		t.Helper()
		stopped := make(chan struct{})
		stop := sync.OnceFunc(func() { close(stopped) })
		t.Cleanup(stop)
		cl.ControlKey(int16(key), func(kmsg.Request) (resp kmsg.Response, err error, handled bool) {
			cl.KeepControl()
			cl.SleepControl(func() { <-stopped })
			return resp, err, false
		})
		return stop
	}
}

// answering has answer reply to the requests, or close their connection with
// an error.
func answering(key kmsg.Key, answer func(req kmsg.Request, topic *kfake.TopicInfo) (kmsg.Response, error)) trouble {
	return func(_ *testing.T, cl *kfake.Cluster, topic string) func() {
		info := cl.TopicInfo(topic)
		var stopped atomic.Bool
		cl.ControlKey(int16(key), func(req kmsg.Request) (resp kmsg.Response, err error, handled bool) {
			cl.KeepControl()
			if !stopped.Load() {
				resp, err = answer(req, info)
				handled = true
			}
			return resp, err, handled
		})
		return func() { stopped.Store(true) }
	}
}

// cut is a request whose connection drops before its answer.
func cut(kmsg.Request, *kfake.TopicInfo) (kmsg.Response, error) {
	return nil, errors.New("the connection dropped")
}

// oneUnread fails to read the group's position on partition 0, and has none for
// any other partition.
func oneUnread(req kmsg.Request, topic *kfake.TopicInfo) (kmsg.Response, error) {
	return offsetUnread(req, topic.Topic, topic.TopicID), nil
}

// oneListed lists partition 0 of an empty topic, and says nothing of any other.
func oneListed(req kmsg.Request, _ *kfake.TopicInfo) (kmsg.Response, error) {
	r := req.(*kmsg.ListOffsetsRequest)
	resp := r.ResponseKind().(*kmsg.ListOffsetsResponse)
	resp.Version = r.Version
	for _, rt := range r.Topics {
		st := kmsg.NewListOffsetsResponseTopic()
		st.Topic = rt.Topic
		for _, rp := range rt.Partitions {
			if rp.Partition != 0 {
				continue
			}
			sp := kmsg.NewListOffsetsResponseTopicPartition()
			sp.Offset = 0
			st.Partitions = append(st.Partitions, sp)
		}
		resp.Topics = append(resp.Topics, st)
	}
	return resp, nil
}

// describing answers DescribeGroups with one group and no member.
func describing(state string, code int16) func(kmsg.Request, *kfake.TopicInfo) (kmsg.Response, error) {
	return func(req kmsg.Request, _ *kfake.TopicInfo) (kmsg.Response, error) {
		r := req.(*kmsg.DescribeGroupsRequest)
		resp := r.ResponseKind().(*kmsg.DescribeGroupsResponse)
		resp.Version = r.Version
		for _, name := range r.Groups {
			g := kmsg.NewDescribeGroupsResponseGroup()
			g.Group, g.State, g.ErrorCode = name, state, code
			resp.Groups = append(resp.Groups, g)
		}
		return resp, nil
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
		// link has the connection fail, by itself or because franz-go gives up
		// on its answer, which the health tells whoever was using it.
		link bool
	}{
		{name: "the group's positions are forbidden", in: refusing(kmsg.OffsetFetch, kerr.GroupAuthorizationFailed), code: mq.CodeForbidden},
		{name: "one partition's position is unread", in: answering(kmsg.OffsetFetch, oneUnread), code: mq.CodeUnknown, saved: 1},
		{name: "the coordinator loads throughout", in: refusing(kmsg.OffsetFetch, kerr.CoordinatorLoadInProgress), code: mq.CodeUnavailable, retryable: true},
		{name: "the positions are never answered", in: silent(kmsg.OffsetFetch), code: mq.CodeDeadlineExceeded, retryable: true, link: true},

		{name: "the topic may not be read", in: refusing(kmsg.ListOffsets, kerr.TopicAuthorizationFailed), code: mq.CodeForbidden},
		{name: "one partition has no leader throughout", in: refusing(kmsg.ListOffsets, kerr.LeaderNotAvailable, 1), code: mq.CodeUnavailable, retryable: true, saved: 1},
		{name: "one partition's leader says it is not throughout", in: refusing(kmsg.ListOffsets, kerr.NotLeaderForPartition, 1), code: mq.CodeUnavailable, retryable: true, saved: 1},
		{name: "one leader does not know its offsets throughout", in: refusing(kmsg.ListOffsets, kerr.OffsetNotAvailable, 1), code: mq.CodeUnavailable, retryable: true, saved: 1},
		{name: "one partition is not listed throughout", in: answering(kmsg.ListOffsets, oneListed), code: mq.CodeUnavailable, retryable: true, saved: 1},
		{name: "the log is never listed", in: silent(kmsg.ListOffsets), code: mq.CodeDeadlineExceeded, retryable: true, link: true},

		{name: "the commit is forbidden on the group", in: refusing(kmsg.OffsetCommit, kerr.GroupAuthorizationFailed), code: mq.CodeForbidden},
		{name: "the commit is forbidden on the topic", in: refusing(kmsg.OffsetCommit, kerr.TopicAuthorizationFailed), code: mq.CodeForbidden},
		{name: "the commit fails for one partition", in: refusing(kmsg.OffsetCommit, kerr.UnknownServerError, 1), code: mq.CodeUnknown, saved: 1},
		{name: "the commit is too large", in: refusing(kmsg.OffsetCommit, kerr.InvalidCommitOffsetSize), code: mq.CodeInvalidArgument},
		{name: "the coordinator has yet to learn of the topic", in: refusing(kmsg.OffsetCommit, kerr.UnknownTopicOrPartition), code: mq.CodeNotFound, retryable: true},
		{name: "the coordinator does not know the topic's ID", in: refusing(kmsg.OffsetCommit, kerr.UnknownTopicID), code: mq.CodeNotFound, retryable: true},
		{name: "the name is a share group's", in: refusing(kmsg.OffsetCommit, kerr.GroupIDNotFound), code: mq.CodeConflict},
		{name: "the coordinator is elsewhere throughout", in: refusing(kmsg.OffsetCommit, kerr.NotCoordinator), code: mq.CodeUnavailable, retryable: true},
		{name: "the group rebalances throughout", in: refusing(kmsg.OffsetCommit, kerr.RebalanceInProgress), code: mq.CodeUnavailable, retryable: true},
		// The commit landed, which the caller learns by asking again.
		{name: "the commit times out at the broker", in: refusing(kmsg.OffsetCommit, kerr.RequestTimedOut), code: mq.CodeUnavailable, retryable: true, saved: 2},
		// franz-go dials again and asks again until the time is up.
		{name: "the commit's connection drops", in: answering(kmsg.OffsetCommit, cut), code: mq.CodeDeadlineExceeded, retryable: true, link: true},
		{name: "the commit is never answered", in: silent(kmsg.OffsetCommit), code: mq.CodeDeadlineExceeded, retryable: true, link: true},

		// What it was waiting for says nothing of a caller that gave up.
		{name: "the caller cancels while the coordinator loads", in: refusing(kmsg.OffsetCommit, kerr.CoordinatorLoadInProgress), caller: gives, code: mq.CodeCanceled},
		{name: "the caller's deadline passes while the coordinator loads", in: refusing(kmsg.OffsetCommit, kerr.CoordinatorLoadInProgress), caller: hurries, code: mq.CodeDeadlineExceeded, retryable: true},
		{name: "the caller cancels while a partition has no leader", in: refusing(kmsg.ListOffsets, kerr.LeaderNotAvailable, 1), caller: gives, code: mq.CodeCanceled},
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
			stop := tc.in(t, cl, topic)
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
			h := b.Health()
			if !tc.link && (h.State != mq.HealthReady || b.DegradedTransitions() != 0) || h.Err != nil && strings.Contains(h.Err.Error(), sub) {
				t.Errorf("Health after a failure its caller was told of = %v (%v), %d Degraded transitions, want Ready and none", h.State, h.Err, b.DegradedTransitions())
			}
			if n := positions(cl, sub, topic, 2); n != tc.saved && tc.caller == nil {
				t.Errorf("%d of 2 partitions have a position after the failure, want %d", n, tc.saved)
			}

			if tc.caller == nil {
				// Held, so that what the health tells is the open's.
				release := holdAssignment(t, cl)
				oc, ob := openPair(t, cl, bounded)
				consumerOn(t, oc, topic, "opened")
				if h := ob.Health(); h.State != mq.HealthDegraded || h.Err == nil {
					t.Errorf("Health of a client whose consumer opened in the same trouble = %v (%v), want Degraded with the failure", h.State, h.Err)
				}
				release()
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

// TestEnsureSubscriptionTellsWhatTheBrokerLastSaid: a partition has no leader,
// and the request that asks about it once more has no answer when the driver's
// bound ends. That the time was up says less than what the broker had said.
func TestEnsureSubscriptionTellsWhatTheBrokerLastSaid(t *testing.T) {
	t.Parallel()
	topic := newTopic("payments")
	cl := cluster(t, 1, []string{topic})
	leaderless := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.ListOffsets}, Err: kerr.LeaderNotAvailable, Count: -1})
	stopped := make(chan struct{})
	t.Cleanup(sync.OnceFunc(func() { close(stopped) }))
	cl.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
		cl.KeepControl()
		// The driver has asked twice by then, for the start and the end of the
		// log each time.
		if leaderless.Hits() >= 4 {
			cl.SleepControl(func() { <-stopped })
		}
		return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
	})
	adm := adminFor(t, openOn(t, cl, func(cfg *kq.Config) { cfg.RequestTimeout = time.Second }))
	err := adm.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: topic, Name: "billing"})
	if mq.CodeOf(err) != mq.CodeUnavailable || !errors.Is(err, kerr.LeaderNotAvailable) {
		t.Errorf("EnsureSubscription = %v (code %v), want CodeUnavailable with the broker's LEADER_NOT_AVAILABLE", err, mq.CodeOf(err))
	}
}

// TestEnsureSubscriptionOfATopicDeletedMeanwhile: a coordinator says of a topic
// that is gone what it says of one it has yet to learn of, so the call that
// meets it can be made again. The next one waits for the brokers to report the
// topic, and tells for good that it does not exist.
func TestEnsureSubscriptionOfATopicDeletedMeanwhile(t *testing.T) {
	t.Parallel()
	topic := newTopic("payments")
	cl := cluster(t, 1, []string{topic})
	adm := adminFor(t, openOn(t, cl, func(cfg *kq.Config) { cfg.RequestTimeout = 500 * time.Millisecond }))
	cl.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		cl.SleepControl(func() { _ = cl.DeleteTopic(topic) })
		return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
	})
	for _, retryable := range []bool{true, false} {
		err := adm.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: topic, Name: "billing"})
		if !mq.IsTopicNotFound(err) || mq.IsSubscriptionNotFound(err) || mq.IsRetryable(err) != retryable {
			t.Errorf("EnsureSubscription of a topic that is gone = %v (code %v, retryable %v), want the topic missing, retryable %v",
				err, mq.CodeOf(err), mq.IsRetryable(err), retryable)
		}
	}
}

// TestAPartitionWithoutItsLeaderCostsNoOtherItsStart: a start is read from each
// partition's leader, and one partition whose leader is gone, moves or hangs for
// as long as the driver waits used to leave no partition with a start. The
// answers for the others were dropped with the one that failed, or came when
// the time to commit them was over. A record published to a healthy partition
// before the group assigned it was then skipped.
func TestAPartitionWithoutItsLeaderCostsNoOtherItsStart(t *testing.T) {
	t.Parallel()
	lost := func(keys ...kmsg.Key) trouble {
		return func(_ *testing.T, cl *kfake.Cluster, topic string) func() {
			return cl.Fault(kfake.Fault{Keys: keys, Topic: topic, Partitions: []int32{1}, Err: kerr.LeaderNotAvailable, Count: -1}).Remove
		}
	}
	for _, tc := range []struct {
		name string
		in   trouble
		code mq.ErrorCode
	}{
		{"it has none", lost(kmsg.Metadata, kmsg.ListOffsets, kmsg.Fetch), mq.CodeUnavailable},
		{"its broker says it is not the leader", refusing(kmsg.ListOffsets, kerr.NotLeaderForPartition, 1), mq.CodeUnavailable},
		{"its broker does not answer", func(t *testing.T, cl *kfake.Cluster, topic string) func() {
			t.Helper()
			node := cl.LeaderFor(topic, 1)
			stopped := make(chan struct{})
			stop := sync.OnceFunc(func() { close(stopped) })
			t.Cleanup(stop)
			cl.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
				cl.KeepControl()
				if cl.CurrentNode() == node {
					cl.SleepControl(func() { <-stopped })
				}
				return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
			})
			return stop
		}, mq.CodeDeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			other, topic := newTopic("orders"), newTopic("payments")
			cl := cluster(t, 2, []string{other, topic}, kfake.NumBrokers(2))
			// Partition 1 is alone on its broker: partition 0 and the
			// coordinator of both names are on the other one.
			const sub = "billing"
			healthy := cl.CoordinatorFor(sub)
			spec := mq.SubscriptionSpec{Topic: topic, Name: "ensured"}
			for cl.CoordinatorFor(spec.Name) != healthy {
				spec.Name += "+"
			}
			for p, node := range []int32{healthy, 1 - healthy} {
				if err := cl.MoveTopicPartition(topic, int32(p), node); err != nil {
					t.Fatalf("moving partition %d to broker %d: %v", p, node, err)
				}
			}
			pub := openOn(t, cl)
			publishTo(t, pub, topic, 0, "before")
			service := openOn(t, cl, func(cfg *kq.Config) { cfg.RequestTimeout = 2 * time.Second })
			adm := adminFor(t, service)
			for _, name := range []string{spec.Name, sub} {
				// So that the client has no need to ask a broker of its own
				// choice, which could be the one in trouble, for the coordinator.
				if err := adm.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: other, Name: name}); err != nil {
					t.Fatalf("EnsureSubscription on another topic: %v", err)
				}
			}
			stop := tc.in(t, cl, topic)
			defer stop()

			if err := adm.EnsureSubscription(t.Context(), spec); mq.CodeOf(err) != tc.code || !mq.IsRetryable(err) {
				t.Errorf("EnsureSubscription = %v (code %v, retryable %v), want code %v, retryable", err, mq.CodeOf(err), mq.IsRetryable(err), tc.code)
			}
			release := holdAssignment(t, cl)
			cons := consumerOn(t, service, topic, sub)
			for _, name := range []string{spec.Name, sub} {
				if at := positionOf(cl, name, topic, 0); at != 1 {
					t.Errorf("the position of %q on the healthy partition = %d, want its start, 1", name, at)
				}
			}
			publishTo(t, pub, topic, 0, "after-open")
			release()
			receiveAfterOpen(t, cons)
			stop()
			if err := adm.EnsureSubscription(t.Context(), spec); err != nil || positions(cl, spec.Name, topic, 2) != 2 {
				t.Errorf("EnsureSubscription once the leader is back = %v, with a position on %d of 2 partitions, want both", err, positions(cl, spec.Name, topic, 2))
			}
		})
	}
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
	onPayments := func(t *testing.T, c *mq.Client, _, payments string) {
		t.Helper()
		consumerOn(t, c, payments, sub)
	}
	for _, tc := range []struct {
		name string
		// connected has the group's one member join.
		connected func(t *testing.T, c *mq.Client, orders, payments string)
		// then runs before the call.
		then    func(t *testing.T, cl *kfake.Cluster, c *mq.Client, orders string)
		refused bool
	}{
		{name: "a consumer of the topic is connected", connected: onPayments},
		{
			name: "the group of a consumer of the topic is rebalancing", connected: onPayments,
			then: func(t *testing.T, cl *kfake.Cluster, c *mq.Client, orders string) {
				t.Helper()
				release := holdAssignment(t, cl)
				consumerOn(t, c, orders, sub)
				waitFor(t, 10*time.Second, "the group to rebalance", func() bool { return cl.GroupInfo(sub).State != "Stable" })
				time.AfterFunc(500*time.Millisecond, release)
			},
		},
		{
			name: "the coordinator of the group is loading", connected: onPayments,
			then: func(t *testing.T, cl *kfake.Cluster, _ *mq.Client, orders string) {
				t.Helper()
				time.AfterFunc(500*time.Millisecond, answering(kmsg.DescribeGroups, describing("", kerr.CoordinatorLoadInProgress.Code))(t, cl, orders))
			},
		},
		{name: "only a consumer of another topic is connected", refused: true, connected: func(t *testing.T, c *mq.Client, orders, _ string) {
			t.Helper()
			consumerOn(t, c, orders, sub)
		}},
		{
			name: "the group may not be described", refused: true, connected: onPayments,
			then: func(t *testing.T, cl *kfake.Cluster, _ *mq.Client, orders string) {
				t.Helper()
				refusing(kmsg.DescribeGroups, kerr.GroupAuthorizationFailed)(t, cl, orders)
			},
		},
		{
			// How the older question is answered about a group of the newer
			// consumer protocol (KIP-848), before Kafka 4 and from it.
			name: "the group is described as dead", refused: true, connected: onPayments,
			then: func(t *testing.T, cl *kfake.Cluster, _ *mq.Client, orders string) {
				t.Helper()
				answering(kmsg.DescribeGroups, describing("Dead", 0))(t, cl, orders)
			},
		},
		{
			name: "the group is not described", refused: true, connected: onPayments,
			then: func(t *testing.T, cl *kfake.Cluster, _ *mq.Client, orders string) {
				t.Helper()
				answering(kmsg.DescribeGroups, describing("Dead", kerr.GroupIDNotFound.Code))(t, cl, orders)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			orders, payments := newTopic("orders"), newTopic("payments")
			cl := cluster(t, 1, []string{orders, payments})
			service := openOn(t, cl)
			spec := mq.SubscriptionSpec{Topic: payments, Name: sub}
			if err := adminFor(t, service).EnsureSubscription(t.Context(), spec); err != nil {
				t.Fatalf("EnsureSubscription of a new subscription: %v", err)
			}
			tc.connected(t, service, orders, payments)
			waitFor(t, 10*time.Second, "the group's first consumer", func() bool { return cl.GroupInfo(sub).State == "Stable" })
			growTo(t, cl, payments, 2)
			if tc.then != nil {
				tc.then(t, cl, service, orders)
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

// TestEnsureSubscriptionWhoseTimeEndsBeforeAnybodyCanSay: the coordinator does
// not say what the connected consumers consume while their group rebalances, and
// a rebalance waits for a consumer that has died until that one's session ends,
// which takes longer than the call's time by default. The call used to end in
// the refusal that is final, though it succeeds once the group has settled, so a
// deployment gave up on a subscription that exists. Without a position on the
// topic the subscription does not exist, whatever the group is about to say.
func TestEnsureSubscriptionWhoseTimeEndsBeforeAnybodyCanSay(t *testing.T) {
	t.Parallel()
	const sub = "billing"
	rebalancing := func(t *testing.T, cl *kfake.Cluster, service *mq.Client, orders, _ string) func() {
		t.Helper()
		release := holdAssignment(t, cl)
		consumerOn(t, service, orders, sub)
		waitFor(t, 10*time.Second, "the group to rebalance", func() bool { return cl.GroupInfo(sub).State != "Stable" })
		return release
	}
	for _, tc := range []struct {
		name string
		// in has the call's time run out, until stop is called.
		in func(t *testing.T, cl *kfake.Cluster, service *mq.Client, orders, payments string) (stop func())
		// absent is whether the group's consumer is one of another topic.
		absent bool
	}{
		{name: "the group is rebalancing", in: rebalancing},
		{name: "a new partition has no leader", in: func(_ *testing.T, cl *kfake.Cluster, _ *mq.Client, _, payments string) func() {
			return cl.Fault(kfake.Fault{
				Keys: []kmsg.Key{kmsg.Metadata, kmsg.ListOffsets}, Topic: payments, Partitions: []int32{2}, Err: kerr.LeaderNotAvailable, Count: -1,
			}).Remove
		}},
		{name: "a new partition's broker has yet to learn of it", in: func(_ *testing.T, cl *kfake.Cluster, _ *mq.Client, _, payments string) func() {
			return cl.Fault(kfake.Fault{
				Keys: []kmsg.Key{kmsg.ListOffsets}, Topic: payments, Partitions: []int32{2}, Err: kerr.UnknownTopicOrPartition, Count: -1,
			}).Remove
		}},
		{name: "the group is rebalancing, and has no position on the topic", in: rebalancing, absent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			orders, payments := newTopic("orders"), newTopic("payments")
			cl := cluster(t, 1, []string{orders, payments})
			service := openOn(t, cl)
			on := payments
			if tc.absent {
				on = orders
			}
			consumerOn(t, service, on, sub)
			waitFor(t, 10*time.Second, "the group's first consumer", func() bool { return cl.GroupInfo(sub).State == "Stable" && positionOf(cl, sub, on, 0) == 0 })
			growTo(t, cl, payments, 3)
			stop := tc.in(t, cl, service, orders, payments)

			adm := adminFor(t, openOn(t, cl, func(cfg *kq.Config) { cfg.RequestTimeout = time.Second }))
			spec := mq.SubscriptionSpec{Topic: payments, Name: sub}
			err := adm.EnsureSubscription(t.Context(), spec)
			if tc.absent {
				if mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) {
					t.Errorf("EnsureSubscription = %v (code %v, retryable %v), want CodeConflict, not retryable", err, mq.CodeOf(err), mq.IsRetryable(err))
				}
				return
			}
			if mq.CodeOf(err) != mq.CodeUnavailable || !mq.IsRetryable(err) || !strings.Contains(err.Error(), "; ask again") {
				t.Errorf("EnsureSubscription = %v (code %v, retryable %v), want CodeUnavailable, retryable, that says to ask again: only time has to pass", err, mq.CodeOf(err), mq.IsRetryable(err))
			}
			stop()
			waitFor(t, 10*time.Second, "the group to settle", func() bool { return cl.GroupInfo(sub).State == "Stable" })
			if err := adm.EnsureSubscription(t.Context(), spec); err != nil {
				t.Errorf("EnsureSubscription made again = %v, want nil: the subscription exists, and its consumer takes the new partitions up", err)
			}
		})
	}
}

// TestEnsureSubscriptionOfAGroupOfAnotherType: Kafka Connect's workers, for one,
// join a group with a protocol of their own, and such a group refuses the commit
// as a live consumer group does. No consumer can join it, so the remedy is
// another name and not a consumer of the topic. The coordinator tells a group's
// type whatever its state, so the call does not wait for a rebalance of such a
// group to end. A consumer that sends metadata nobody can read consumes nothing
// that can be told.
func TestEnsureSubscriptionOfAGroupOfAnotherType(t *testing.T) {
	t.Parallel()
	const sub, metadata = "billing", `{"host":"registry","port":8081,"version":1}`
	for _, tc := range []struct {
		name, kind, says string
		// rebalancing is whether the group still waits for its leader's
		// assignment.
		rebalancing bool
	}{
		{name: "a group of another type", kind: "sr", says: "not a consumer group"},
		{name: "a group of another type that is rebalancing", kind: "connect", says: "not a consumer group", rebalancing: true},
		{name: "a consumer whose metadata is not a consumer's", kind: "consumer", says: "a consumer of this subscription name is connected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			payments := newTopic("payments")
			cl := cluster(t, 1, []string{payments})
			settle := joinAs(t, cl, sub, tc.kind, metadata)
			if !tc.rebalancing {
				settle()
			}
			err := adminFor(t, openOn(t, cl)).EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: payments, Name: sub})
			if mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || !strings.Contains(err.Error(), tc.says) {
				t.Errorf("EnsureSubscription = %v (code %v, retryable %v), want CodeConflict, not retryable, that says %q", err, mq.CodeOf(err), mq.IsRetryable(err), tc.says)
			}
		})
	}
}

// joinAs has one member of any protocol type, with any metadata, join the group
// and stay in it. The group rebalances until settle is called.
func joinAs(t *testing.T, cl *kfake.Cluster, group, kind, metadata string) (settle func()) {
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
	return func() {
		t.Helper()
		assign := kmsg.NewPtrSyncGroupRequest()
		assign.Group, assign.MemberID, assign.Generation = group, joined.MemberID, joined.Generation
		assigned, err := assign.RequestWith(t.Context(), member)
		if err = cmp.Or(err, kerr.ErrorForCode(assigned.ErrorCode)); err != nil {
			t.Fatalf("SyncGroup: %v", err)
		}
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
	waitFor(t, 10*time.Second, "the consumer to commit its start", func() bool { return positionOf(cl, sub, payments, 0) == 0 })
	growTo(t, cl, payments, 2) // which publishes "p0" and "p1", one to each partition
	replica := openOn(t, cl)
	if err := adminFor(t, replica).EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: payments, Name: sub}); err != nil {
		t.Fatalf("EnsureSubscription = %v, want nil: the subscription exists, and its consumer takes the new partition up", err)
	}
	consumerOn(t, replica, orders, sub) // a rebalance
	var got []string
	receiveN(t, cons, 2, 15*time.Second, func(d *mq.Delivery) error {
		got = append(got, string(d.Body))
		return d.Ack()
	})
	if slices.Sort(got); !slices.Equal(got, []string{"p0", "p1"}) {
		t.Errorf("received %q of the topic that grew, want its first partition's record and the new one's, p0 and p1", got)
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
	refusal := refuseMemberCommits(cl, payments)
	consumerOn(t, service, payments, sub)
	waitFor(t, 10*time.Second, "the consumer's refused commit of its start", func() bool { return refusal.Hits() > 0 && cl.GroupInfo(sub).State == "Stable" })
	err := adminFor(t, openOn(t, cl)).EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: payments, Name: sub})
	if mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) {
		t.Errorf("EnsureSubscription = %v (code %v, retryable %v), want CodeConflict, not retryable: the subscription has no position", err, mq.CodeOf(err), mq.IsRetryable(err))
	}
}

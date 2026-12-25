package kafkago_test

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	segkafka "github.com/segmentio/kafka-go"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	kq "github.com/iqhive/iqmq/drivers/kafka/kafkago"
)

// TestClosingAConsumerLeavesTheClientReady is kf-17.
//
// A consumer the application closes ends its consumer group generation, and
// the end of a generation reported the whole client Degraded ("the client is
// rejoining") whenever the backend itself was open. Nothing rejoins after a
// close, and only another consumer's next generation set the state back, so a
// client whose consumer was closed on purpose read Degraded for the rest of
// its life.
func TestClosingAConsumerLeavesTheClientReady(t *testing.T) {
	topic := newTopic("health-close")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl)
	cons := consumerOn(t, c, topic, "health-close-g")
	publish(t, c, topic, &mq.Message{Body: []byte("x")})
	if err := receiveOne(t, cons, 10*time.Second).Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if h := c.Health(); h.State != mq.HealthReady {
		t.Fatalf("Health with the consumer running = %v (%v), want Ready", h.State, h.Err)
	}
	degraded := b.DegradedTransitions()
	if err := cons.Close(); err != nil {
		t.Fatalf("consumer Close: %v", err)
	}
	publish(t, c, topic, &mq.Message{Body: []byte("y")})
	if h := c.Health(); h.State != mq.HealthReady {
		t.Errorf("closing a consumer left the open client %v (%v): nothing is rejoining", h.State, h.Err)
	}
	if n := b.DegradedTransitions() - degraded; n != 0 {
		t.Errorf("closing a consumer counted %d Degraded transitions", n)
	}
}

// refuseNextProduce answers the next Produce request that carries topic with
// INVALID_RECORD on every partition of topic, which franz-go does not retry.
// Requests for other topics are the cluster's own. A request names its topic,
// or from Produce v13 its topic id.
func refuseNextProduce(cl *kfake.Cluster, topic string) {
	id := cl.TopicInfo(topic).TopicID
	cl.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		r := req.(*kmsg.ProduceRequest)
		if len(r.Topics) != 1 || r.Topics[0].Topic != topic && r.Topics[0].TopicID != id {
			return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false)
		}
		resp := r.ResponseKind().(*kmsg.ProduceResponse)
		resp.Version = r.Version
		rt := r.Topics[0]
		st := kmsg.NewProduceResponseTopic()
		st.Topic, st.TopicID = rt.Topic, rt.TopicID
		for _, rp := range rt.Partitions {
			sp := kmsg.NewProduceResponseTopicPartition()
			sp.Partition = rp.Partition
			sp.ErrorCode = kerr.InvalidRecord.Code
			st.Partitions = append(st.Partitions, sp)
		}
		resp.Topics = append(resp.Topics, st)
		return resp, nil, true
	})
}

// refusedInHealth publishes one ConfirmNone record on p that the broker
// refuses, and waits for the refusal to reach the health, which is the only
// place it can.
func refusedInHealth(t *testing.T, cl *kfake.Cluster, b *kq.Backend, p *mq.PublisherHandle, topic string) {
	t.Helper()
	refuseNextProduce(cl, topic)
	if err := p.Publish(t.Context(), &mq.Message{Body: []byte("refused")}); err != nil {
		t.Fatalf("ConfirmNone Publish: %v", err)
	}
	waitFor(t, 10*time.Second, "the refusal in health", func() bool { return b.Health().State == mq.HealthDegraded })
}

// TestHealthIsReadyAgainAfterABackgroundFailure: a background failure, one
// a call cannot return, sets Health Degraded, and only a consumer group
// generation set it Ready again. A client with no consumer never has one, so
// one refused ConfirmNone record left it Degraded for the rest of its life
// while every later publication succeeded, and a readiness probe keyed on
// Health failed for good; a client with a consumer stayed Degraded until its
// next rebalance. The path that failed working again sets it Ready, with no
// reconnection counted.
func TestHealthIsReadyAgainAfterABackgroundFailure(t *testing.T) {
	t.Run("a refused ConfirmNone record", func(t *testing.T) {
		topic := newTopic("health-none")
		cl := cluster(t, 1, []string{topic})
		c, b := openPair(t, cl)
		pn, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Confirmation: mq.ConfirmNone})
		if err != nil {
			t.Fatalf("Publisher: %v", err)
		}
		publish(t, c, topic, &mq.Message{Body: []byte("warm")})
		reconnects := b.Reconnects()
		refusedInHealth(t, cl, b, pn, topic)
		if err := pn.Publish(t.Context(), &mq.Message{Body: []byte("ok")}); err != nil {
			t.Fatalf("ConfirmNone Publish: %v", err)
		}
		if err := pn.Flush(t.Context()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		waitFor(t, 5*time.Second, "Ready after the publisher's next publication succeeded", func() bool { return b.Health().State == mq.HealthReady })
		if n := b.Reconnects() - reconnects; n != 0 {
			t.Errorf("the recovery counted %d reconnections, want 0", n)
		}
	})
	t.Run("a failed commit", func(t *testing.T) {
		topic := newTopic("health-commit")
		cl := cluster(t, 1, []string{topic})
		c, b := openPair(t, cl)
		cons := consumerFrom(t, c, topic, "g-health-commit", mq.StartEarliest())
		publish(t, c, topic, &mq.Message{Body: []byte("one")})
		commits := b.Commits()
		var refused atomic.Bool
		cl.ControlKey(int16(kmsg.OffsetCommit), func(req kmsg.Request) (kmsg.Response, error, bool) {
			r := req.(*kmsg.OffsetCommitRequest)
			resp := r.ResponseKind().(*kmsg.OffsetCommitResponse)
			resp.Version = r.Version
			for _, rt := range r.Topics {
				st := kmsg.NewOffsetCommitResponseTopic()
				st.Topic = rt.Topic
				for _, rp := range rt.Partitions {
					sp := kmsg.NewOffsetCommitResponseTopicPartition()
					sp.Partition = rp.Partition
					sp.ErrorCode = kerr.UnknownServerError.Code
					st.Partitions = append(st.Partitions, sp)
				}
				resp.Topics = append(resp.Topics, st)
			}
			refused.Store(true)
			return resp, nil, true
		})
		d := receiveOne(t, cons, 10*time.Second)
		if err := d.Ack(); err != nil {
			t.Fatalf("Ack: %v", err)
		}
		waitFor(t, 5*time.Second, "the refused commit in health", func() bool { return refused.Load() && b.Health().State == mq.HealthDegraded })
		waitFor(t, 5*time.Second, "Ready after the next commit", func() bool { return b.Health().State == mq.HealthReady })
		if b.Commits() == commits {
			t.Error("no commit succeeded, so the test proves nothing")
		}
	})
}

// TestHealthStaysDegradedWhileTheFailingPathHasNotWorked: a success clears
// only its own path's failure. One publisher's refused record is not cleared
// by another publisher's publications, which would hide a publisher whose
// every record is refused behind one whose records are not; it is cleared by
// its own publisher's next success.
func TestHealthStaysDegradedWhileTheFailingPathHasNotWorked(t *testing.T) {
	bad, good := newTopic("health-bad"), newTopic("health-good")
	cl := cluster(t, 1, []string{bad, good})
	c, b := openPair(t, cl)
	pn, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: bad, Confirmation: mq.ConfirmNone})
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	publish(t, c, bad, &mq.Message{Body: []byte("warm")})
	refusedInHealth(t, cl, b, pn, bad)
	for range 5 {
		publish(t, c, good, &mq.Message{Body: []byte("ok")})
	}
	if s := b.Health(); s.State != mq.HealthDegraded {
		t.Fatalf("Health after another publisher's publications = %v, want Degraded: the refused publisher has not published since", s.State)
	}
	if err := pn.Publish(t.Context(), &mq.Message{Body: []byte("ok")}); err != nil {
		t.Fatalf("ConfirmNone Publish: %v", err)
	}
	waitFor(t, 5*time.Second, "Ready after the refused publisher's own success", func() bool { return b.Health().State == mq.HealthReady })
}

// TestHealthStaysDegradedAfterTheFailingPublishersRefusedPublication: a
// ConfirmNone Publish or a PublishOwned that the asynchronous writer refuses
// before it takes the record returns the refusal to its caller. The
// publication's report then ran as a success would and cleared the
// publisher's failure, so Health read Ready although nothing the publisher
// sent had worked since its record was refused. kafka-go refuses a record
// larger than its batch bound (Config.BatchMaxBytes) that way.
func TestHealthStaysDegradedAfterTheFailingPublishersRefusedPublication(t *testing.T) {
	for _, owned := range []bool{false, true} {
		name := "ConfirmNone Publish"
		if owned {
			name = "PublishOwned"
		}
		t.Run(name, func(t *testing.T) {
			topic := newTopic("health-refused")
			cl := cluster(t, 1, []string{topic})
			c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.BatchMaxBytes = 1024 })
			pn, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Confirmation: mq.ConfirmNone})
			if err != nil {
				t.Fatalf("Publisher: %v", err)
			}
			publish(t, c, topic, &mq.Message{Body: []byte("warm")})
			refusedInHealth(t, cl, b, pn, topic)

			big := &mq.Message{Body: bytes.Repeat([]byte("x"), 4096)}
			var released atomic.Int32
			if owned {
				err = pn.PublishOwned(t.Context(), mq.OwnedMessage{Message: big, Release: func(*mq.Message) { released.Add(1) }})
			} else {
				err = pn.Publish(t.Context(), big)
			}
			if err == nil || mq.IsAmbiguous(err) {
				t.Fatalf("the publication larger than the batch bound = %v, want a definite refusal, so the test proves nothing", err)
			}
			time.Sleep(200 * time.Millisecond)
			if s := b.Health(); s.State != mq.HealthDegraded {
				t.Errorf("Health after the failing publisher's next publication was refused = %v (%v), want Degraded: nothing it sent has worked since", s.State, s.Err)
			}
			if owned {
				if n := released.Load(); n != 1 {
					t.Errorf("the refused owned message was released %d times, want once", n)
				}
			}
			if err := pn.Publish(t.Context(), &mq.Message{Body: []byte("ok")}); err != nil {
				t.Fatalf("ConfirmNone Publish: %v", err)
			}
			waitFor(t, 5*time.Second, "Ready after the refused publisher's own success", func() bool { return b.Health().State == mq.HealthReady })
		})
	}
}

// TestHealthIsReadyOnceTheFailingPublisherCloses: a closed publisher does not
// publish again, so its failure must not keep the client Degraded.
func TestHealthIsReadyOnceTheFailingPublisherCloses(t *testing.T) {
	topic := newTopic("health-close")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl)
	pn, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Confirmation: mq.ConfirmNone})
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	publish(t, c, topic, &mq.Message{Body: []byte("warm")})
	refusedInHealth(t, cl, b, pn, topic)
	if err := pn.Close(); err != nil {
		t.Fatalf("closing the publisher: %v", err)
	}
	waitFor(t, 5*time.Second, "Ready once the refused publisher closed", func() bool { return b.Health().State == mq.HealthReady })
}

// TestHealthStaysDegradedWhileAPathKeepsFailing: the health named the last
// path that failed, so a consumer whose every commit was refused read Ready
// whenever a publisher on the same backend had one record refused and the
// next accepted: the publisher's failure took the slot, and its recovery
// cleared it, with the consumer still failing. A readiness probe read a
// third of its samples Ready. Every failing path is kept until it recovers.
func TestHealthStaysDegradedWhileAPathKeepsFailing(t *testing.T) {
	t.Parallel()
	topic, other := newTopic("health-mask"), newTopic("health-mask-pub")
	cl := cluster(t, 1, []string{topic, other})
	c, b := openPair(t, cl)
	cons := consumerFrom(t, c, topic, "g-health-mask", mq.StartEarliest())
	publish(t, c, topic, &mq.Message{Body: []byte("one")})
	var refusedCommits atomic.Int64
	cl.ControlKey(int16(kmsg.OffsetCommit), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cl.KeepControl()
		r := req.(*kmsg.OffsetCommitRequest)
		resp := r.ResponseKind().(*kmsg.OffsetCommitResponse)
		resp.Version = r.Version
		for _, rt := range r.Topics {
			st := kmsg.NewOffsetCommitResponseTopic()
			st.Topic = rt.Topic
			for _, rp := range rt.Partitions {
				sp := kmsg.NewOffsetCommitResponseTopicPartition()
				sp.Partition = rp.Partition
				sp.ErrorCode = kerr.UnknownServerError.Code
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		refusedCommits.Add(1)
		return resp, nil, true
	})
	d := receiveOne(t, cons, 10*time.Second)
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	waitFor(t, 5*time.Second, "the refused commit in health", func() bool {
		return refusedCommits.Load() > 0 && b.Health().State == mq.HealthDegraded
	})
	pn, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: other, Confirmation: mq.ConfirmNone})
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	publish(t, c, other, &mq.Message{Body: []byte("warm")})

	var samples, ready int
	commitsBefore := refusedCommits.Load()
	for stop := time.Now().Add(3 * time.Second); time.Now().Before(stop); {
		refuseNextProduce(cl, other)
		for _, body := range []string{"refused", "ok"} {
			if err := pn.Publish(t.Context(), &mq.Message{Body: []byte(body)}); err != nil {
				t.Fatalf("ConfirmNone Publish: %v", err)
			}
			if err := pn.Flush(t.Context()); err != nil {
				t.Fatalf("Flush: %v", err)
			}
		}
		for range 10 {
			samples++
			if b.Health().State == mq.HealthReady {
				ready++
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if refusedCommits.Load() == commitsBefore {
		t.Fatal("no commit was refused while the publisher ran, so the test proves nothing")
	}
	if ready > 0 {
		t.Errorf("Health read Ready in %d of %d samples while every commit of the consumer was refused: the publisher's recovery cleared the consumer's failure", ready, samples)
	}
}

// TestHealthIsReadyAgainAfterAPublishersBatchSucceeds: a refused ConfirmNone
// record is Degraded until its publisher's next successful publication, and a
// PublishBatch that succeeds is one. On the kafka-go driver it cleared nothing.
func TestHealthIsReadyAgainAfterAPublishersBatchSucceeds(t *testing.T) {
	topic := newTopic("health-batch")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl)
	pn, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Confirmation: mq.ConfirmNone})
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	publish(t, c, topic, &mq.Message{Body: []byte("warm")})
	refusedInHealth(t, cl, b, pn, topic)
	if err := pn.PublishBatch(t.Context(), []*mq.Message{{Body: []byte("a")}, {Body: []byte("b")}}); err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	waitFor(t, 5*time.Second, "Ready after the refused publisher's batch succeeded", func() bool { return b.Health().State == mq.HealthReady })
}

// TestHealthIsReadyThroughAFailedEnsureSubscription: an EnsureSubscription
// whose start-position commit was refused returned nil and reported the refusal
// to health, which read Degraded until a consumer of the subscription had
// committed. A deployment that calls it once never learnt that the subscription
// had no position. The refusal is returned now, and the health hears nothing of
// it, before the subscription's consumer works or after.
func TestHealthIsReadyThroughAFailedEnsureSubscription(t *testing.T) {
	const sub = "g-health-ensure"
	topic := newTopic("health-ensure")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl)
	publish(t, c, topic, &mq.Message{Body: []byte("one")})
	refusal := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetCommit}, Topic: topic, Err: kerr.UnknownServerError})
	err := adminFor(t, c).EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: topic, Name: sub})
	if refusal.Hits() == 0 {
		t.Fatal("the start position was never committed, so the test proves nothing")
	}
	if err == nil || mq.CodeOf(err) != mq.CodeUnknown || mq.IsRetryable(err) {
		t.Errorf("EnsureSubscription with its commit refused = %v (code %v, retryable %v), want the refusal, CodeUnknown and not retryable", err, mq.CodeOf(err), mq.IsRetryable(err))
	}
	if h := b.Health(); h.State != mq.HealthReady || b.DegradedTransitions() != 0 {
		t.Errorf("Health after a refusal its caller was told of = %v (%v), %d Degraded transitions, want Ready and none", h.State, h.Err, b.DegradedTransitions())
	}
	cons := consumerFrom(t, c, topic, sub, mq.StartEarliest())
	if err := receiveOne(t, cons, 10*time.Second).Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	waitFor(t, 5*time.Second, "the consumer's commit", func() bool { return positionOf(cl, sub, topic, 0) == 1 })
	if h := b.Health(); h.State != mq.HealthReady {
		t.Errorf("Health once the subscription's consumer has worked = %v (%v), want Ready", h.State, h.Err)
	}
}

// TestHealthStaysDegradedWhileAStartALiveGroupRefusedIsNotCommitted: a
// consumer that joins a live group commits its own start, and until that lands
// the subscription has no position. The first commit round with nothing to
// send cleared the failure, so the health read Ready while everything the
// subscription was owed after its consumer closed was still to lose. A commit
// the same name makes on another topic says nothing of this one.
func TestHealthStaysDegradedWhileAStartALiveGroupRefusedIsNotCommitted(t *testing.T) {
	t.Parallel()
	const sub = "g-health-start"
	orders, payments := newTopic("orders"), newTopic("payments")
	cl := cluster(t, 1, []string{orders, payments})
	c, b := openPair(t, cl)
	refusal := refuseMemberCommits(cl, payments)
	other := liveOn(t, c, orders, sub)
	consumerOn(t, c, payments, sub)
	waitFor(t, 5*time.Second, "the member's commits of its start", func() bool { return refusal.Hits() >= 2 })

	publish(t, c, orders, &mq.Message{Body: []byte("two")})
	if err := receiveOne(t, other, 10*time.Second).Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	waitFor(t, 5*time.Second, "the other topic's commit", func() bool { return positionOf(cl, sub, orders, 0) == 2 })
	tried := refusal.Hits()
	waitFor(t, 5*time.Second, "another refused commit of the start", func() bool { return refusal.Hits() > tried+1 })
	if h := b.Health(); h.State != mq.HealthDegraded {
		t.Errorf("Health while the subscription's start is not committed = %v (%v), want Degraded", h.State, h.Err)
	}

	refusal.Remove()
	waitFor(t, 5*time.Second, "Ready once the start is committed", func() bool { return b.Health().State == mq.HealthReady })
	if at := positionOf(cl, sub, payments, 0); at != 0 {
		t.Errorf("the group's position once the health is Ready = %d, want its start, 0", at)
	}
}

// TestHealthIsReadyOnceAStartItCouldNotSaveIsAnotherMembers: a start whose
// commit is refused stays in the health of the member that owes it, and its
// partition can move to another member, which then owes the start itself. With
// no commit round to clear it, the failure stayed in the first member's health
// for as long as that member had nothing to commit.
func TestHealthIsReadyOnceAStartItCouldNotSaveIsAnotherMembers(t *testing.T) {
	t.Parallel()
	const sub = "g-health-moved"
	orders, payments := newTopic("orders"), newTopic("payments")
	cl := cluster(t, 1, []string{orders, payments})
	liveOn(t, openOn(t, cl), orders, sub)
	refusal := refuseMemberCommits(cl, payments)
	// The balancer gives the one partition to the member that sorts last.
	named := func(id string) func(*kq.Config) {
		return func(cfg *kq.Config) { cfg.ClientID, cfg.CommitInterval = id, -1 }
	}
	c, b := openPair(t, cl, named("a"))
	consumerOn(t, c, payments, sub)
	waitFor(t, 5*time.Second, "the refused commit of the start in health", func() bool {
		return refusal.Hits() > 0 && b.Health().State == mq.HealthDegraded
	})
	consumerOn(t, openOn(t, cl, named("z")), payments, sub)
	generation(t, cl, sub, 3)
	for _, m := range cl.GroupInfo(sub).Members {
		if m.ClientID == "a" && len(m.Assignment[payments]) > 0 {
			t.Fatal("the partition stayed with its first member, so the test proves nothing")
		}
	}
	waitFor(t, 5*time.Second, "Ready in the member that no longer owes the start", func() bool { return b.Health().State == mq.HealthReady })
}

// TestAnotherTopicsCommitDoesNotMakeUpForAFailedEnsureSubscription: a consumer
// group spans topics and a subscription does not, so a commit the same name
// makes on another topic is no sign that this subscription has a position. It
// cleared the failure an EnsureSubscription used to leave in the health, which
// then read Ready while the subscription's records were still being skipped.
// The failure is the caller's now, and so is the next one, for as long as the
// subscription has no position.
func TestAnotherTopicsCommitDoesNotMakeUpForAFailedEnsureSubscription(t *testing.T) {
	t.Parallel()
	const sub = "g-health-ensure-shared"
	orders, payments := newTopic("orders"), newTopic("payments")
	cl := cluster(t, 1, []string{orders, payments})
	c, b := openPair(t, cl)
	adm, spec := adminFor(t, c), mq.SubscriptionSpec{Topic: payments, Name: sub}
	refusal := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetCommit}, Topic: payments, Err: kerr.UnknownServerError})
	if err := adm.EnsureSubscription(t.Context(), spec); err == nil || mq.CodeOf(err) != mq.CodeUnknown || refusal.Hits() == 0 {
		t.Fatalf("EnsureSubscription = %v (code %v, %d commits refused), want the refusal of its commit", err, mq.CodeOf(err), refusal.Hits())
	}
	liveOn(t, c, orders, sub)
	waitFor(t, 5*time.Second, "the other topic's commit", func() bool { return positionOf(cl, sub, orders, 0) == 1 })
	if err := adm.EnsureSubscription(t.Context(), spec); mq.CodeOf(err) != mq.CodeConflict {
		t.Errorf("EnsureSubscription after the same name committed on another topic = %v (code %v), want CodeConflict: the subscription still has no position", err, mq.CodeOf(err))
	}
	if h := b.Health(); h.State != mq.HealthReady || b.DegradedTransitions() != 0 {
		t.Errorf("Health after two failures their caller was told of = %v (%v), %d Degraded transitions, want Ready and none", h.State, h.Err, b.DegradedTransitions())
	}

	consumerOn(t, c, payments, sub)
	waitFor(t, 5*time.Second, "the subscription's own consumer to commit its start", func() bool { return positionOf(cl, sub, payments, 0) == 0 })
	if err := adm.EnsureSubscription(t.Context(), spec); err != nil {
		t.Errorf("EnsureSubscription of a subscription that has its position = %v, want nil", err)
	}
	waitFor(t, 5*time.Second, "Ready once the start is committed", func() bool { return b.Health().State == mq.HealthReady })
}

// TestHealthIsReadyAfterAClosedPublishersLateRefusal: Close does not flush,
// so a ConfirmNone record buffered before its publisher closed can be
// refused after, once Close has cleared the publisher's path. The refusal set
// the path failing again, and a closed publisher never publishes to clear it.
func TestHealthIsReadyAfterAClosedPublishersLateRefusal(t *testing.T) {
	topic, other := newTopic("health-closed"), newTopic("health-closed-other")
	cl := cluster(t, 1, []string{topic, other})
	_, b := openPair(t, cl, func(cfg *kq.Config) { cfg.BatchTimeout = 300 * time.Millisecond })
	snk, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic, Confirmation: mq.ConfirmNone})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	var degraded atomic.Bool
	refuseNextProduce(cl, topic)
	if err := snk.Publish(t.Context(), &mq.Message{Body: []byte("refused after close")}, nil); err != nil {
		t.Fatalf("ConfirmNone Publish: %v", err)
	}
	if err := snk.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	transitions := b.DegradedTransitions()
	waitFor(t, 5*time.Second, "the late refusal to reach the health", func() bool {
		if b.Health().State == mq.HealthDegraded {
			degraded.Store(true)
		}
		return degraded.Load() || b.DegradedTransitions() > transitions
	})
	s2, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: other})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	if err := s2.Publish(t.Context(), &mq.Message{Body: []byte("ok")}, nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	waitFor(t, 5*time.Second, "Ready after the closed publisher's late refusal", func() bool { return b.Health().State == mq.HealthReady })
}

// TestHealthIsReadyOnceAFailedSubscriptionIsDeleted: a start position
// EnsureSubscription could not commit stayed in the health until the
// subscription worked, and a deleted subscription never does, so the health read
// Degraded for good while everything else worked. The failure is returned now,
// and neither it nor the deletion leaves anything in the health.
func TestHealthIsReadyOnceAFailedSubscriptionIsDeleted(t *testing.T) {
	topic, other := newTopic("health-delsub"), newTopic("health-delsub-other")
	cl := cluster(t, 1, []string{topic, other})
	c, b := openPair(t, cl)
	publish(t, c, topic, &mq.Message{Body: []byte("one")})
	adm := adminFor(t, c)
	refusal := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetCommit}, Topic: topic, Err: kerr.UnknownServerError})
	err := adm.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: topic, Name: "g-health-delsub"})
	if err == nil || mq.CodeOf(err) != mq.CodeUnknown || refusal.Hits() == 0 {
		t.Fatalf("EnsureSubscription = %v (code %v, %d commits refused), want the refusal of its commit", err, mq.CodeOf(err), refusal.Hits())
	}
	if err := adm.DeleteSubscription(t.Context(), topic, "g-health-delsub"); err != nil {
		t.Fatalf("DeleteSubscription: %v", err)
	}
	cons := consumerFrom(t, c, other, "g-health-delsub-other", mq.StartEarliest())
	publish(t, c, other, &mq.Message{Body: []byte("two")})
	if err := receiveOne(t, cons, 10*time.Second).Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if h := b.Health(); h.State != mq.HealthReady || b.DegradedTransitions() != 0 {
		t.Errorf("Health once the failed subscription was deleted = %v (%v), %d Degraded transitions, want Ready and none", h.State, h.Err, b.DegradedTransitions())
	}
}

// TestHealthStaysDegradedWhileEveryRecordIsUndecodable: a consumer whose
// every record carries the envelope marker and does not decode keeps failing,
// so the health reads Degraded throughout. A fetch round cleared the failure
// before the records it had fetched were delivered, so the health read Ready
// for a moment between a round and the next undecodable delivery.
//
// The promise is for a stream: a fetch wait with no record in it is a quiet
// topic, which clears the failure as documented. So the records come every
// 50ms and the fetch wait is a second. With the package's 50ms fetch wait, a
// record that came late on a loaded host left a round empty, and the
// legitimate clear failed the test (Ready in 1 of 1850 samples).
func TestHealthStaysDegradedWhileEveryRecordIsUndecodable(t *testing.T) {
	t.Parallel()
	topic := newTopic("health-undecodable")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.FetchMaxWait = time.Second })
	cons, err := c.Consumer(t.Context(), mq.ConsumerConfig{
		Topic: topic, Subscription: "g-health-undecodable", Metadata: mq.MetadataAdaptive, Start: mq.StartEarliest(),
	})
	if err != nil {
		t.Fatalf("opening a consumer: %v", err)
	}
	defer func() { _ = cons.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	prodDone := make(chan struct{})
	go func() {
		defer close(prodDone)
		for ctx.Err() == nil {
			_ = produceUndecodable(ctx, b, topic)
			time.Sleep(50 * time.Millisecond)
		}
	}()
	var samples, ready atomic.Int64
	stop, sampled := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(sampled)
		for b.Health().State != mq.HealthDegraded {
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
		for {
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
			samples.Add(1)
			if b.Health().State == mq.HealthReady {
				ready.Add(1)
			}
		}
	}()
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); {
		if d, err := tryReceiveOne(t, cons, 100*time.Millisecond); err == nil && d != nil {
			_ = d.Ack()
		}
	}
	close(stop)
	<-sampled
	cancel()
	<-prodDone
	if samples.Load() == 0 {
		t.Fatal("the undecodable records never reached the health, so the test proves nothing")
	}
	if n := ready.Load(); n > 0 {
		t.Errorf("Health read Ready in %d of %d samples while every record the consumer received was undecodable", n, samples.Load())
	}
}

// TestHealthIsReadyAfterAnUndecodableRecordOnAQuietTopic: the last record of
// a topic does not decode and nothing follows it. The failure clears on the
// consumer's next error-free fetch round once nothing fetched is waiting to
// be delivered; it waited for a decodable record that never came.
func TestHealthIsReadyAfterAnUndecodableRecordOnAQuietTopic(t *testing.T) {
	t.Parallel()
	topic := newTopic("health-quietdecode")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl)
	cons, err := c.Consumer(t.Context(), mq.ConsumerConfig{
		Topic: topic, Subscription: "g-health-quietdecode", Metadata: mq.MetadataAdaptive, Start: mq.StartEarliest(),
	})
	if err != nil {
		t.Fatalf("opening a consumer: %v", err)
	}
	defer func() { _ = cons.Close() }()
	if err := produceUndecodable(t.Context(), b, topic); err != nil {
		t.Fatalf("producing: %v", err)
	}
	transitions := b.DegradedTransitions()
	d := receiveOne(t, cons, 10*time.Second)
	_ = d.Ack()
	if b.DegradedTransitions() == transitions {
		t.Fatal("the undecodable record never reached the health, so the test proves nothing")
	}
	for range 5 {
		_, _ = tryReceiveOne(t, cons, time.Second)
		if b.Health().State == mq.HealthReady {
			return
		}
	}
	t.Errorf("Health after the quiet topic's last, undecodable record and five empty one-second receives = %v (%v), want Ready", b.Health().State, b.Health().Err)
}

// produceUndecodable publishes a record that carries the envelope marker and
// is not an envelope.
func produceUndecodable(ctx context.Context, b *kq.Backend, topic string) error {
	return b.Writer().WriteMessages(ctx, segkafka.Message{
		Topic: topic, Value: []byte("not an envelope"),
		Headers: []segkafka.Header{{Key: kq.HeaderEnvelope, Value: []byte(kq.EnvelopeMarkerValue)}},
	})
}

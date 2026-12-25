package kafka_test

import (
	"context"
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

// TestClosingAConsumerLeavesTheClientReady: every source's group client
// carries the backend's hooks, and closing it disconnects each of its
// connections while the backend stays open. The hook read every disconnect as
// a lost link and set the backend Degraded ("a broker connection was lost; the
// client is reconnecting"), and only a new connection set it back, so closing
// a consumer, an ordinary operation, left a healthy client reporting Degraded.
func TestClosingAConsumerLeavesTheClientReady(t *testing.T) {
	topic := newTopic("close-health")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl)
	h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: topic, Subscription: "g-close-health"})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	publish(t, c, topic, &mq.Message{Body: []byte("one")})
	d := receiveOne(t, h, 10*time.Second)
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if s := b.Health(); s.State != mq.HealthReady {
		t.Fatalf("Health before the close = %v (%v), want Ready", s.State, s.Err)
	}
	degraded, reconnects := b.DegradedTransitions(), b.Reconnects()
	if err := h.Close(); err != nil {
		t.Fatalf("closing the consumer: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	publish(t, c, topic, &mq.Message{Body: []byte("two")})
	if s := b.Health(); s.State != mq.HealthReady {
		t.Errorf("Health after a consumer's Close = %v (%v), and the producer publishes: the group client's own disconnects were read as a lost link", s.State, s.Err)
	}
	if n := b.DegradedTransitions() - degraded; n != 0 {
		t.Errorf("a consumer's Close counted %d degraded transitions, want 0", n)
	}
	if n := b.Reconnects() - reconnects; n != 0 {
		t.Errorf("a consumer's Close counted %d reconnections, want 0", n)
	}
}

// TestClosingAConsumerWhileItConnectsLeavesTheClientReady is the test above
// for a consumer closed while its group client is still making its first
// connection. franz-go reports that connection's initialisation, which the
// client's Close cuts short, as a failed connection attempt, and the hook read
// every failed attempt as a lost link. The backend's own connections were up
// and every publication succeeded, but nothing dialled, so the health stayed
// Degraded ("client closed") until the backend next dialled, minutes later on
// a busy client.
func TestClosingAConsumerWhileItConnectsLeavesTheClientReady(t *testing.T) {
	t.Parallel()
	topic := newTopic("close-connecting")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl)
	publish(t, c, topic, &mq.Message{Body: []byte("warm")})
	if s := b.Health(); s.State != mq.HealthReady {
		t.Fatalf("Health before = %v (%v), want Ready", s.State, s.Err)
	}

	// The next connection's ApiVersions, the consumer's group client's
	// first, is held until the consumer has closed.
	held, released := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	t.Cleanup(release)
	var once bool
	cl.ControlKey(int16(kmsg.ApiVersions), func(kmsg.Request) (kmsg.Response, error, bool) {
		if once {
			return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false)
		}
		once = true
		close(held)
		cl.KeepControl()
		cl.SleepControl(func() { <-released })
		return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false)
	})
	degraded := b.DegradedTransitions()
	cons, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: topic, Subscription: "g-close-connecting"})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the consumer's client never began a connection, so the test proves nothing")
	}
	if err := cons.Close(); err != nil {
		t.Fatalf("closing the consumer: %v", err)
	}
	release()

	// The backend's own connections are up and every publication succeeds.
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		publish(t, c, topic, &mq.Message{Body: []byte("x")})
		time.Sleep(100 * time.Millisecond)
	}
	if s := b.Health(); s.State != mq.HealthReady {
		t.Errorf("Health 2s after a consumer was closed while it connected, every publication since succeeding, = %v (%v), want Ready", s.State, s.Err)
	}
	if n := b.DegradedTransitions() - degraded; n != 0 {
		t.Errorf("a consumer's Close counted %d degraded transitions, want 0", n)
	}
}

// refuseNextProduce answers the next Produce request that carries topic with
// INVALID_RECORD on every partition of topic, which franz-go does not retry.
// Requests for other topics are the cluster's own. A request names its topic,
// or from Produce v13 its topic id.
//
// The answer waits until the caller says that its Publish has returned. A
// ConfirmNone Publish whose record is refused before that returns the refusal
// itself, and the health never sees it.
func refuseNextProduce(cl *kfake.Cluster, topic string) (returned func()) {
	back := make(chan struct{})
	id := cl.TopicInfo(topic).TopicID
	cl.ControlKey(int16(kmsg.Produce), func(req kmsg.Request) (kmsg.Response, error, bool) {
		r := req.(*kmsg.ProduceRequest)
		if len(r.Topics) != 1 || r.Topics[0].Topic != topic && r.Topics[0].TopicID != id {
			return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false)
		}
		cl.SleepControl(func() { <-back })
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
	return sync.OnceFunc(func() { close(back) })
}

// refusedInHealth publishes one ConfirmNone record on p that the broker
// refuses, and waits for the refusal to reach the health, which is the only
// place it can.
func refusedInHealth(t *testing.T, cl *kfake.Cluster, b *kq.Backend, p *mq.PublisherHandle, topic string) {
	t.Helper()
	returned := refuseNextProduce(cl, topic)
	defer returned()
	if err := p.Publish(t.Context(), &mq.Message{Body: []byte("refused")}); err != nil {
		t.Fatalf("ConfirmNone Publish: %v", err)
	}
	returned()
	waitFor(t, 5*time.Second, "the refusal in health", func() bool { return b.Health().State == mq.HealthDegraded })
}

// TestHealthIsReadyAgainAfterABackgroundFailure: a background failure, one
// a call cannot return, sets Health Degraded, and only a new broker connection
// set it Ready again. A client whose connections stayed up never dialled
// again, so one refused ConfirmNone record left it Degraded while every later
// publication succeeded, and a readiness probe keyed on Health failed for
// good. The path that failed working again sets it Ready, with no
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
		returned := refuseNextProduce(cl, other)
		for _, body := range []string{"refused", "ok"} {
			err := pn.Publish(t.Context(), &mq.Message{Body: []byte(body)})
			returned()
			if err != nil {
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

// TestHealthStaysDegradedUntilTheRefusedStartIsAssigned: the group refuses the
// start of a subscription whose name another consumer is connected under, and
// the open says so on the health. The first commit round, a moment later,
// found nothing to commit and cleared it, though the consumer had not been
// assigned the partition whose start it was.
func TestHealthStaysDegradedUntilTheRefusedStartIsAssigned(t *testing.T) {
	t.Parallel()
	const sub = "g-health-join"
	orders, payments := newTopic("orders"), newTopic("payments")
	cl := cluster(t, 1, []string{orders, payments})
	liveOn(t, openOn(t, cl), orders, sub)
	c, b := openPair(t, cl)
	release := holdAssignment(t, cl)
	consumerOn(t, c, payments, sub)
	if h := b.Health(); h.State != mq.HealthDegraded {
		t.Fatalf("Health after an open whose start a live group refused = %v (%v), want Degraded", h.State, h.Err)
	}
	// Several commit rounds.
	for end := time.Now().Add(500 * time.Millisecond); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if h := b.Health(); h.State != mq.HealthDegraded {
			t.Fatalf("Health before the group has assigned the partition = %v, want Degraded: nobody has committed its start", h.State)
		}
	}
	release()
	waitFor(t, 5*time.Second, "Ready once the start is committed", func() bool { return b.Health().State == mq.HealthReady })
	if at := positionOf(cl, sub, payments, 0); at != 0 {
		t.Errorf("the group's position once the health is Ready = %d, want its start, 0", at)
	}
}

// TestHealthIsReadyForAConsumerThatIsAssignedNothing: a consumer beyond the
// topic's partitions owes no start. The members that have the partitions do,
// so what its own open could not commit is no failure of its.
func TestHealthIsReadyForAConsumerThatIsAssignedNothing(t *testing.T) {
	t.Parallel()
	const sub = "g-health-standby"
	orders, payments := newTopic("orders"), newTopic("payments")
	cl := cluster(t, 1, []string{orders, payments})
	service := openOn(t, cl)
	liveOn(t, service, orders, sub)
	refusal := refuseMemberCommits(cl, payments)
	defer refusal.Remove()
	consumerOn(t, service, payments, sub)
	waitFor(t, 5*time.Second, "the first consumer's commit of the start", func() bool { return refusal.Hits() > 0 })

	c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.CommitInterval = -1 })
	transitions := b.DegradedTransitions()
	consumerOn(t, c, payments, sub)
	if b.DegradedTransitions() == transitions {
		t.Fatal("the standby's open met no refusal, so the test proves nothing")
	}
	waitFor(t, 10*time.Second, "Ready once the standby has been assigned nothing", func() bool { return b.Health().State == mq.HealthReady })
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
	_, b := openPair(t, cl, func(cfg *kq.Config) { cfg.Linger = 300 * time.Millisecond })
	snk, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic, Confirmation: mq.ConfirmNone})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	var degraded atomic.Bool
	returned := refuseNextProduce(cl, topic)
	err = snk.Publish(t.Context(), &mq.Message{Body: []byte("refused after close")}, nil)
	returned()
	if err != nil {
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

// TestHealthIsReadyAfterAFetchFailureOnAQuietTopic: a fetch failure was
// cleared only by a poll that brought records, so a consumer of a topic that
// went quiet stayed Degraded for as long as nothing was published, hours on a
// quiet topic. An error-free fetch round clears it, an empty one included.
//
// Empty polls count together: an empty poll counted only when it had waited a
// whole Config.FetchMaxWait (500ms by default) by itself, and the core polls
// under the caller's Receive context, so an application that received with a
// shorter deadline, as a polling loop with a 200ms timeout does, never
// cleared it.
func TestHealthIsReadyAfterAFetchFailureOnAQuietTopic(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		maxWait  time.Duration // Config.FetchMaxWait; zero is the default, 500ms
		receive  time.Duration
		receives int
	}{
		{name: "one-second receives", maxWait: 50 * time.Millisecond, receive: time.Second, receives: 5},
		{name: "receives shorter than FetchMaxWait", receive: 200 * time.Millisecond, receives: 25},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topic := newTopic("health-quiet")
			cl := cluster(t, 1, []string{topic})
			c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.FetchMaxWait = tc.maxWait })
			failed := failNextFetch(cl, topic)
			transitions := b.DegradedTransitions()
			cons := consumerFrom(t, c, topic, "g-health-quiet", mq.StartEarliest())
			degraded := false
			deadline := time.Now().Add(10 * time.Second)
			for time.Now().Before(deadline) && !degraded {
				_, _ = tryReceiveOne(t, cons, 200*time.Millisecond)
				degraded = failed.Load() && b.DegradedTransitions() > transitions
			}
			if !degraded {
				t.Fatalf("the injected fetch failure never reached the health (injected %v, health %v)", failed.Load(), b.Health().State)
			}
			// Nothing is published from here on.
			for range tc.receives {
				_, _ = tryReceiveOne(t, cons, tc.receive)
				if b.Health().State == mq.HealthReady {
					return
				}
			}
			t.Errorf("Health after a fetch failure and %d empty %v receives on a quiet topic = %v (%v), want Ready", tc.receives, tc.receive, b.Health().State, b.Health().Err)
		})
	}
}

// failNextFetch answers the first Fetch request that carries topic with
// UNKNOWN_SERVER_ERROR on each of its partitions, and reports whether it has.
func failNextFetch(cl *kfake.Cluster, topic string) *atomic.Bool {
	id := cl.TopicInfo(topic).TopicID
	failed := &atomic.Bool{}
	cl.ControlKey(int16(kmsg.Fetch), func(req kmsg.Request) (kmsg.Response, error, bool) {
		r := req.(*kmsg.FetchRequest)
		var fails []kmsg.FetchRequestTopic
		for _, rt := range r.Topics {
			if rt.Topic == topic || rt.TopicID == id {
				fails = append(fails, rt)
			}
		}
		if len(fails) == 0 || failed.Load() {
			cl.KeepControl()
			return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false)
		}
		failed.Store(true)
		resp := r.ResponseKind().(*kmsg.FetchResponse)
		resp.Version = r.Version
		resp.SessionID = r.SessionID
		for _, rt := range fails {
			st := kmsg.NewFetchResponseTopic()
			st.Topic, st.TopicID = rt.Topic, rt.TopicID
			for _, rp := range rt.Partitions {
				sp := kmsg.NewFetchResponseTopicPartition()
				sp.Partition = rp.Partition
				sp.ErrorCode = kerr.UnknownServerError.Code
				sp.HighWatermark, sp.LastStableOffset, sp.LogStartOffset = -1, -1, -1
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})
	return failed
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
// A fetch wait with no record in it is a quiet topic, which clears the failure
// as documented. So the records come every 50ms and the fetch wait is a
// second, as in the kafkago test of this name: with the package's 50ms, a
// record that came late on a loaded host failed the test.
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
	sampled := sampleOnceDegraded(b)
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); {
		if d, err := tryReceiveOne(t, cons, 100*time.Millisecond); err == nil && d != nil {
			_ = d.Ack()
		}
	}
	ready, samples := sampled()
	cancel()
	<-prodDone
	if samples == 0 {
		t.Fatal("the undecodable records never reached the health, so the test proves nothing")
	}
	if ready > 0 {
		t.Errorf("Health read Ready in %d of %d samples while every record the consumer received was undecodable", ready, samples)
	}
}

// sampleOnceDegraded reads b's health every two milliseconds from the first
// time it is Degraded. The function it returns ends that, and says how many
// samples there were and how many of them read Ready.
func sampleOnceDegraded(b *kq.Backend) (end func() (ready, samples int)) {
	stop, done := make(chan struct{}), make(chan struct{})
	var ready, samples int
	go func() {
		defer close(done)
		degraded := false
		for {
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
			state := b.Health().State
			if degraded = degraded || state == mq.HealthDegraded; !degraded {
				continue
			}
			samples++
			if state == mq.HealthReady {
				ready++
			}
		}
	}()
	return func() (int, int) {
		close(stop)
		<-done
		return ready, samples
	}
}

// TestHealthStaysDegradedWhileAFetchKeepsFailing: a partition the broker
// refuses to serve or no longer has, or a group the consumer may not join,
// keeps the health Degraded for as long as it lasts. franz-go waits before it
// tries again, up to five seconds after a row of failures, and says nothing
// meanwhile. That quiet, and the records of the topic's other partition, were
// read as the fetches working again, so the health was Ready for most of the
// time that the consumer could not read its partition.
//
// The answers of a broker that does not have the topic are ones that franz-go
// retries, and it kept them to itself: all of them for a topic that was
// deleted, and the first five for one that was made again.
//
// Four seconds take in franz-go's first four waits, of about a quarter, a half,
// one and two seconds.
func TestHealthStaysDegradedWhileAFetchKeepsFailing(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// fault is what keeps failing, and busy is whether the topic's
		// second partition goes on delivering. missing is whether the
		// failure is that the topic is not there.
		fault         kfake.Fault
		busy, missing bool
	}{
		{name: "the topic's only partition", fault: kfake.Fault{Keys: []kmsg.Key{kmsg.Fetch}, Err: kerr.TopicAuthorizationFailed}},
		{name: "one partition while another delivers", fault: kfake.Fault{Keys: []kmsg.Key{kmsg.Fetch}, Partitions: []int32{0}, Err: kerr.TopicAuthorizationFailed}, busy: true},
		{name: "a group the consumer may not join", fault: kfake.Fault{Keys: []kmsg.Key{kmsg.JoinGroup}, Err: kerr.GroupAuthorizationFailed}},
		{name: "a group whose join the broker does not finish in time", fault: kfake.Fault{Keys: []kmsg.Key{kmsg.JoinGroup}, Err: kerr.RequestTimedOut}},
		{name: "a topic that was deleted", fault: kfake.Fault{Keys: []kmsg.Key{kmsg.Fetch}, Err: kerr.UnknownTopicOrPartition}, missing: true},
		{name: "a topic that was made again", fault: kfake.Fault{Keys: []kmsg.Key{kmsg.Fetch}, Err: kerr.UnknownTopicID}, missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const sub = "g-health-failing"
			topic := newTopic("health-failing")
			partitions := int32(1)
			if tc.busy {
				partitions = 2
			}
			cl := cluster(t, partitions, []string{topic})
			c, b := openPair(t, cl)
			f := tc.fault
			f.Count = -1
			if f.Keys[0] == kmsg.JoinGroup {
				f.Group = sub
			} else {
				f.Topic = topic
			}
			fault := cl.Fault(f)
			cons := consumerFrom(t, c, topic, sub, mq.StartEarliest())

			sampled := sampleOnceDegraded(b)
			received := 0
			for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); {
				if tc.busy {
					publishTo(t, c, topic, 1, "busy")
				}
				if d, err := tryReceiveOne(t, cons, 50*time.Millisecond); err == nil {
					received++
					_ = d.Ack()
				}
			}
			ready, samples := sampled()
			if samples == 0 {
				t.Fatalf("the failure never reached the health (injected %d times), so the test proves nothing", fault.Hits())
			}
			if tc.busy && received == 0 {
				t.Fatal("the other partition delivered nothing, so the test proves nothing")
			}
			if ready > 0 {
				t.Errorf("Health read Ready in %d of %d samples while the failure lasted (injected %d times)", ready, samples, fault.Hits())
			}
			if err := b.Health().Err; mq.IsTopicNotFound(err) != tc.missing {
				t.Errorf("Health while the failure lasts = %v; that it is a missing topic = %v, want %v", err, !tc.missing, tc.missing)
			}

			// Once it is over, the partition's next record clears it.
			fault.Remove()
			publishTo(t, c, topic, 0, "after")
			for body := ""; body != "after"; {
				d := receiveOne(t, cons, 15*time.Second)
				body = string(d.Body)
				_ = d.Ack()
			}
			waitFor(t, 15*time.Second, "Ready once the partition delivers", func() bool {
				_, _ = tryReceiveOne(t, cons, 50*time.Millisecond)
				return b.Health().State == mq.HealthReady
			})
		})
	}
}

// TestHealthStaysDegradedWhileAPartitionHasNoPosition: franz-go says once that
// the group would not give it a partition's committed position, and fetches none
// of the partition until the group assigns it again. The health was Ready about
// two seconds later, with the partition still not consumed.
func TestHealthStaysDegradedWhileAPartitionHasNoPosition(t *testing.T) {
	t.Parallel()
	const sub = "g-health-unread"
	for _, answer := range []*kerr.Error{kerr.TopicAuthorizationFailed, kerr.UnknownTopicOrPartition} {
		t.Run(answer.Message, func(t *testing.T) {
			t.Parallel()
			topic := newTopic("health-unread")
			cl := cluster(t, 1, []string{topic})
			c, b := openPair(t, cl)
			// The open reads the group's positions too, so the group client's
			// read is the first one after it.
			release := holdAssignment(t, cl)
			cons := consumerOn(t, c, topic, sub)
			fault := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetFetch}, Group: sub, Topic: topic, Err: answer, Count: 1})
			defer fault.Remove()
			release()
			publish(t, c, topic, &mq.Message{Body: []byte("m")})

			sampled := sampleOnceDegraded(b)
			for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
				if d, err := tryReceiveOne(t, cons, 50*time.Millisecond); err == nil {
					t.Fatalf("received %q of a partition whose position nobody read", d.Body)
				}
			}
			ready, samples := sampled()
			if samples == 0 {
				t.Fatalf("the answer never reached the health (given %d times)", fault.Hits())
			}
			if ready > 0 {
				t.Errorf("Health read Ready in %d of %d samples while the partition was not consumed", ready, samples)
			}
			if err := cons.Close(); err != nil {
				t.Errorf("Close = %v", err)
			}
			if h := b.Health(); h.State != mq.HealthReady {
				t.Errorf("Health once the consumer has closed = %v (%v), want Ready", h.State, h.Err)
			}
			if d := receiveOne(t, consumerOn(t, c, topic, sub), 15*time.Second); string(d.Body) != "m" {
				t.Errorf("the consumer opened again received %q, want %q", d.Body, "m")
			}
		})
	}
}

// TestHealthStaysReadyWhileAFetchFailurePasses: a leader that moves, and a
// broker that has not learned yet of a topic made a moment ago, fail a fetch or
// two that franz-go retries, and the consumer loses nothing by it.
func TestHealthStaysReadyWhileAFetchFailurePasses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		err   *kerr.Error
		times int
	}{
		{"a leader that moved", kerr.NotLeaderForPartition, 3},
		{"a partition its broker does not know yet", kerr.UnknownTopicOrPartition, 2},
		{"a topic its broker does not know yet", kerr.UnknownTopicID, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := newTopic("health-passing")
			cl := cluster(t, 1, []string{topic})
			c, b := openPair(t, cl)
			fault := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Fetch}, Topic: topic, Err: tc.err, Count: tc.times})
			defer fault.Remove()
			publish(t, c, topic, &mq.Message{Body: []byte("m")})
			sampled := sampleOnceDegraded(b)
			d := receiveOne(t, consumerFrom(t, c, topic, "g-health-passing", mq.StartEarliest()), 15*time.Second)
			if _, samples := sampled(); samples > 0 {
				t.Errorf("Health was Degraded after %d answers of %v that passed, want Ready throughout", tc.times, tc.err.Message)
			}
			if n := fault.Hits(); string(d.Body) != "m" || n != tc.times {
				t.Errorf("received %q after %d failed fetches, want %q after %d", d.Body, n, "m", tc.times)
			}
		})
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
	return b.Client().ProduceSync(ctx, &kgo.Record{
		Topic: topic, Value: []byte("not an envelope"),
		Headers: []kgo.RecordHeader{{Key: kq.HeaderEnvelope, Value: []byte(kq.EnvelopeMarkerValue)}},
	}).FirstErr()
}

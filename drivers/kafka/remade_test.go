package kafka_test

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
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	kq "github.com/iqhive/iqmq/drivers/kafka"
)

// publication is one way to publish a message. Its send returns how the
// publication ended, from wherever the caller is told: the call, its callback,
// or for one that nobody is told of, the health.
type publication struct {
	name    string
	confirm mq.ConfirmationMode
	send    func(ctx context.Context, b *kq.Backend, p *mq.PublisherHandle, m *mq.Message) error
	// health is whether the health is what tells.
	health bool
}

func publications() []publication {
	inHealth := func(ctx context.Context, b *kq.Backend, p *mq.PublisherHandle, err error) error {
		if err != nil {
			return err
		}
		if err := p.Flush(ctx); err != nil {
			return err
		}
		return b.Health().Err
	}
	return []publication{
		{name: "Publish", confirm: mq.ConfirmDurable, send: publishSync},
		{name: "PublishBatch", confirm: mq.ConfirmDurable, send: func(ctx context.Context, _ *kq.Backend, p *mq.PublisherHandle, m *mq.Message) error {
			return p.PublishBatch(ctx, []*mq.Message{m})
		}},
		{name: "PublishAsync", confirm: mq.ConfirmDurable, send: publishAsync},
		{name: "ConfirmNone Publish", confirm: mq.ConfirmNone, health: true, send: func(ctx context.Context, b *kq.Backend, p *mq.PublisherHandle, m *mq.Message) error {
			return inHealth(ctx, b, p, p.Publish(ctx, m))
		}},
		{name: "PublishOwned", confirm: mq.ConfirmDurable, health: true, send: func(ctx context.Context, b *kq.Backend, p *mq.PublisherHandle, m *mq.Message) error {
			return inHealth(ctx, b, p, p.PublishOwned(ctx, mq.OwnedMessage{Message: m}))
		}},
	}
}

func publishSync(ctx context.Context, _ *kq.Backend, p *mq.PublisherHandle, m *mq.Message) error {
	return p.Publish(ctx, m)
}

func publishAsync(ctx context.Context, _ *kq.Backend, p *mq.PublisherHandle, m *mq.Message) error {
	done := make(chan error, 1)
	if err := p.PublishAsync(ctx, m, func(res mq.PublishResult) { done <- res.Err }); err != nil {
		return err
	}
	return <-done
}

// publisherOn opens a publisher that is closed with the test.
func publisherOn(t *testing.T, c *mq.Client, topic string, confirm mq.ConfirmationMode) *mq.PublisherHandle {
	t.Helper()
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Confirmation: confirm})
	if err != nil {
		t.Fatalf("opening a publisher of %s: %v", topic, err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// spare names two topics for [learn], to be made with the cluster.
func spare() []string { return []string{newTopic("spare"), newTopic("spare")} }

// learn has the client see the metadata of every topic it publishes to, by
// publishing to two topics that it has not used. franz-go asks for all of them
// at once, and has read the first answer whole before it asks again.
func learn(t *testing.T, c *mq.Client, spares []string) {
	t.Helper()
	for _, s := range spares {
		publish(t, c, s, &mq.Message{Body: []byte("spare")})
	}
}

// definite checks that err is the refusal of a record that was certainly not
// stored, which its caller can publish again.
func definite(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("a record for a topic that was made again was acknowledged before the client had taken the new one up")
	}
	if mq.IsAmbiguous(err) || !mq.IsRetryable(err) || mq.CodeOf(err) != mq.CodeNotFound || !errors.Is(err, kerr.UnknownTopicID) {
		t.Fatalf("the refusal is %v (code %v, retryable %v, ambiguous %v), want a definite and retryable NotFound", err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
	}
}

// untilStored publishes with send until a record is acknowledged, and checks
// that every one before that was refused for certain.
func untilStored(t *testing.T, send func(body string) error, body string) {
	t.Helper()
	start := time.Now()
	for n := 0; ; n++ {
		err := send(body)
		if err == nil {
			t.Logf("%q was stored %v after the first refusal, after %d more", body, time.Since(start), n)
			return
		}
		definite(t, err)
		if time.Since(start) > 10*time.Second {
			t.Fatalf("no publication has worked for 10s since the topic was made again: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
}

// inLog checks that the topic's one partition holds the bodies and no others.
func inLog(t *testing.T, cl *kfake.Cluster, topic string, bodies ...string) {
	t.Helper()
	if n := cl.PartitionInfo(topic, 0).HighWatermark; n != int64(len(bodies)) {
		t.Fatalf("the topic holds %d records, want the %d that were acknowledged", n, len(bodies))
	}
	got := rawRecords(t, cl.ListenAddrs(), topic, len(bodies))
	for _, body := range bodies {
		if got[body] == nil {
			t.Fatalf("the acknowledged %q is not in the topic", body)
		}
	}
}

// TestAPublisherGoesOnAfterItsTopicIsMadeAgain: franz-go knows a topic by its ID.
// Once it has seen another one it refuses every record for the topic, until the
// topic is purged from the client. The driver never purged it, so a publisher
// whose topic was deleted and made again failed every publication for as long as
// its client was open, and the health said Ready.
func TestAPublisherGoesOnAfterItsTopicIsMadeAgain(t *testing.T) {
	for _, way := range publications() {
		for _, asked := range []bool{false, true} {
			name := way.name + ", learnt while idle"
			if asked {
				name = way.name + ", learnt from a refusal of the broker's"
			}
			t.Run(name, func(t *testing.T) {
				topic, first, second := newTopic("remade"), spare(), spare()
				cl := cluster(t, 1, slices.Concat([]string{topic}, first, second))
				c, b := openPair(t, cl)
				p := publisherOn(t, c, topic, way.confirm)
				send := func(body string) error {
					return way.send(t.Context(), b, p, &mq.Message{Body: []byte(body)})
				}
				if err := send("old"); err != nil {
					t.Fatalf("publishing before the topic is made again: %v", err)
				}
				for _, spares := range [][]string{first, second} {
					recreate(t, cl, topic)
					if asked {
						// The broker refuses the record, and franz-go asks why. It
						// waits up to 5s with that unless it is told to.
						seen := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Observe: true, Count: -1})
						sent := make(chan error, 1)
						go func() { sent <- send("lost") }()
						waitFor(t, 5*time.Second, "the broker to be sent the record", func() bool { return seen.Hits() > 0 })
						b.Client().ForceMetadataRefresh()
						err := <-sent
						seen.Remove()
						if err == nil {
							t.Fatal("a record sent to the old topic was acknowledged")
						}
						if !way.health {
							assertUnknown(t, err)
						}
					} else {
						learn(t, c, spares)
						definite(t, send("refused"))
					}
					waitFor(t, 5*time.Second, "the health to say so", func() bool { return b.Health().State == mq.HealthDegraded })
					if err := b.Health().Err; mq.CodeOf(err) != mq.CodeNotFound && !mq.IsAmbiguous(err) {
						t.Errorf("the health says %v, want why no publication works", err)
					}
					untilStored(t, send, "new")
					if s := b.Health(); s.State != mq.HealthReady {
						t.Errorf("the health is %v (%v) once a publication has worked, want Ready", s.State, s.Err)
					}
					if err := send("newer"); err != nil {
						t.Errorf("the publication after that: %v", err)
					}
					inLog(t, cl, topic, "new", "newer")
				}
			})
		}
	}
}

// TestAnyClientTakesUpATopicMadeAgain is the same for the other clients a backend
// publishes through. On a caller's own the driver cannot tell a record franz-go
// refused from one it sent, and neither can it for a PublishAsync whose context
// cannot end. Those have an unknown outcome until the driver has made certain that
// the topic was made again.
func TestAnyClientTakesUpATopicMadeAgain(t *testing.T) {
	endless := func(_ context.Context, b *kq.Backend, p *mq.PublisherHandle, m *mq.Message) error {
		return publishAsync(context.Background(), b, p, m)
	}
	for _, tc := range []struct {
		name string
		// raw are the options of a caller's client, and nil for the driver's.
		raw    []kgo.Opt
		config func(*kq.Config)
		send   func(context.Context, *kq.Backend, *mq.PublisherHandle, *mq.Message) error
		// unknown is whether the first record has an unknown outcome.
		unknown bool
		// unnumbered is whether the client numbers no records, so that the driver
		// asks for no end that this test could hold back.
		unnumbered bool
	}{
		{name: "a context that cannot end", send: endless, unknown: true},
		{name: "no idempotence", config: func(cfg *kq.Config) { cfg.DisableIdempotency = true }, unnumbered: true},
		{name: "a caller's client", raw: []kgo.Opt{}, unknown: true},
		{name: "a caller's client without idempotence", raw: []kgo.Opt{kgo.DisableIdempotentWrite()}, unknown: true, unnumbered: true},
		{name: "a caller's client with a partitioner of its own", raw: []kgo.Opt{kgo.RecordPartitioner(kgo.ManualPartitioner())}, unknown: true},
		{name: "a caller's client whose buffer holds one batch", raw: []kgo.Opt{kgo.MaxBufferedBytes(1 << 16), kgo.ProducerBatchMaxBytes(1 << 16)}, unknown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topic, spares := newTopic("remade"), spare()
			cl := cluster(t, 1, append(spares, topic))
			if tc.config == nil {
				tc.config = func(*kq.Config) {}
			}
			if tc.send == nil {
				tc.send = publishSync
			}
			var b *kq.Backend
			if tc.raw == nil {
				b = backendOn(t, cl, tc.config)
			} else {
				raw, err := kgo.NewClient(append(tc.raw, kgo.SeedBrokers(cl.ListenAddrs()...))...)
				if err != nil {
					t.Fatalf("kgo.NewClient: %v", err)
				}
				t.Cleanup(raw.Close)
				if b, err = kq.BackendWithClient(t.Context(), raw, driverkit.ClientBorrowed, config(cl, tc.config)); err != nil {
					t.Fatalf("BackendWithClient: %v", err)
				}
				t.Cleanup(func() { _ = b.Close() })
			}
			c := mq.NewClient(b)
			p := publisherOn(t, c, topic, mq.ConfirmDurable)
			send := func(body string) error {
				return tc.send(t.Context(), b, p, &mq.Message{Body: []byte(body)})
			}
			if err := send("old"); err != nil {
				t.Fatalf("publishing before the topic is made again: %v", err)
			}
			recreate(t, cl, topic)
			learn(t, c, spares)
			release := func() {}
			if !tc.unnumbered {
				release = holdRequests(t, cl, kmsg.ListOffsets)
			}
			if err := send("refused"); tc.unknown {
				assertUnknown(t, err)
			} else {
				definite(t, err)
			}
			waitFor(t, 5*time.Second, "the health to say so", func() bool { return b.Health().State == mq.HealthDegraded })
			if !tc.unnumbered {
				definite(t, send("refused"))
			}
			release()
			untilStored(t, send, "new")
			if s := b.Health(); s.State != mq.HealthReady {
				t.Errorf("the health is %v (%v) once a publication has worked, want Ready", s.State, s.Err)
			}
			inLog(t, cl, topic, "new")
		})
	}
}

// TestATopicMadeAgainCostsTheOtherPublishersNothing: a purge fails every record
// the client holds for the topic, and the client is every publisher's.
func TestATopicMadeAgainCostsTheOtherPublishersNothing(t *testing.T) {
	topic, other, spares := newTopic("remade"), newTopic("other"), spare()
	cl := cluster(t, 1, append(spares, topic, other))
	// The other topic's records stay with the client for as long as they are held.
	c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.DeliveryTimeout = 30 * time.Second })
	mine, second, others := publisherOn(t, c, topic, mq.ConfirmDurable), publisherOn(t, c, topic, mq.ConfirmDurable), publisherOn(t, c, other, mq.ConfirmDurable)
	for _, p := range []*mq.PublisherHandle{mine, second, others} {
		if err := p.Publish(t.Context(), &mq.Message{Body: []byte("old " + p.Topic())}); err != nil {
			t.Fatalf("publishing before the topic is made again: %v", err)
		}
	}
	recreate(t, cl, topic)
	learn(t, c, spares)

	const n = 5
	held, release := holdFirstProduce(t, cl)
	answers := make(chan error, n)
	for i := range n {
		if err := others.PublishAsync(t.Context(), &mq.Message{Body: []byte(strconv.Itoa(i))}, func(res mq.PublishResult) { answers <- res.Err }); err != nil {
			t.Fatalf("PublishAsync to the other topic: %v", err)
		}
	}
	<-held

	// One that is not refused is with the client, which has taken the new topic
	// up, and whose requests the broker answers in order.
	taken := make(chan error, 1)
	for deadline, refused := time.Now().Add(10*time.Second), true; refused; time.Sleep(time.Millisecond) {
		go func() { taken <- mine.Publish(t.Context(), &mq.Message{Body: []byte("new")}) }()
		select {
		case err := <-taken:
			definite(t, err)
		case <-time.After(time.Second):
			refused = false
		}
		if time.Now().After(deadline) {
			t.Fatal("no publication has worked for 10s since the topic was made again")
		}
	}
	select {
	case err := <-answers:
		t.Fatalf("a record of the other topic was answered while the broker held it: %v", err)
	default:
	}
	release()
	for range n {
		if err := <-answers; err != nil {
			t.Errorf("a record of the other topic: %v", err)
		}
	}
	if err := <-taken; err != nil {
		t.Errorf("the record the client had taken for the new topic: %v", err)
	}
	if err := second.Publish(t.Context(), &mq.Message{Body: []byte("second")}); err != nil {
		t.Errorf("the topic's other publisher, whose first publication this is since: %v", err)
	}
	if n := cl.PartitionInfo(other, 0).HighWatermark; n != 6 {
		t.Errorf("the other topic holds %d records, want 6", n)
	}
	inLog(t, cl, topic, "new", "second")
	if s := b.Health(); s.State != mq.HealthReady {
		t.Errorf("the health is %v (%v) with every publisher working, want Ready", s.State, s.Err)
	}
}

// TestATopicOnlyABrokerDoesNotKnowIsNotPurged: a broker answers UNKNOWN_TOPIC_ID
// for a topic it has yet to learn of as well. A purge numbers the topic's records
// from zero again, and the broker takes them for the ones it has: it acknowledged
// as many as those, and stored none.
func TestATopicOnlyABrokerDoesNotKnowIsNotPurged(t *testing.T) {
	topic := newTopic("same")
	cl := cluster(t, 1, []string{topic})
	raw, err := kgo.NewClient(kgo.SeedBrokers(cl.ListenAddrs()...), kgo.RecordPartitioner(kq.Partitioner()),
		kgo.UnknownTopicRetries(1), kgo.MetadataMinAge(10*time.Millisecond))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	c, err := kq.OpenWithClient(t.Context(), raw, driverkit.ClientOwned, config(cl))
	if err != nil {
		t.Fatalf("OpenWithClient: %v", err)
	}
	defer func() { _ = c.Close() }()
	p := publisherOn(t, c, topic, mq.ConfirmDurable)
	want := numbered("before-", 3)
	for _, body := range want {
		if err := p.Publish(t.Context(), &mq.Message{Body: []byte(body)}); err != nil {
			t.Fatalf("publishing %s: %v", body, err)
		}
	}
	fault := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: topic, Err: kerr.UnknownTopicID, Count: -1})
	err = p.Publish(t.Context(), &mq.Message{Body: []byte("refused")})
	fault.Remove()
	if !errors.Is(err, kerr.UnknownTopicID) {
		t.Fatalf("the publication the broker refused ended as %v, want its UNKNOWN_TOPIC_ID", err)
	}
	assertUnknown(t, err)
	for _, body := range numbered("after-", 5) {
		if err := p.Publish(t.Context(), &mq.Message{Body: []byte(body)}); err != nil {
			t.Fatalf("publishing %s: %v", body, err)
		}
		want = append(want, body)
		time.Sleep(5 * time.Millisecond) // for a purge to land between two of them
	}
	inLog(t, cl, topic, want...)
}

// TestARecordTakenForAnOlderOneIsNotAcknowledged: a broker before Kafka 4.1
// takes records by the name of their topic, so it stores some in the new topic
// before franz-go learns of it. The purge numbers records from zero again, and
// the broker answered as many as it had stored with success and the offsets of
// those, and stored none.
//
// A partition without a leader cannot say where it ends at the purge. Every
// success there is one that the broker may not have stored, until the leader is
// back and has said it.
func TestARecordTakenForAnOlderOneIsNotAcknowledged(t *testing.T) {
	for _, tc := range []struct {
		name string
		// before is how many records the broker stores in the new topic before
		// franz-go learns of it.
		before int
		// leaderless is whether the partition has no leader at the purge.
		leaderless bool
	}{
		{name: "one stored before", before: 1},
		{name: "three stored before", before: 3},
		{name: "three stored before, and no leader at the purge", before: 3, leaderless: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, topic, spares := tc.before, newTopic("by-name"), spare()
			cl := cluster(t, 2, append(spares, topic), kfake.MaxVersions(kversion.V4_0_0()))
			c := openOn(t, cl)
			p := publisherOn(t, c, topic, mq.ConfirmDurable)
			put := func(partition int, body string) error {
				return p.Publish(t.Context(), &mq.Message{Body: []byte(body)}, mq.Partition(partition))
			}
			if err := put(0, "old"); err != nil {
				t.Fatalf("publishing before the topic is made again: %v", err)
			}
			if err := cl.DeleteTopic(topic); err != nil {
				t.Fatalf("DeleteTopic: %v", err)
			}
			if err := cl.CreateTopic(topic, 2, nil); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}
			stored := numbered("by-name-", before)
			for _, body := range stored {
				if err := put(1, body); err != nil {
					t.Fatalf("the broker did not take %s for the new topic by its name: %v", body, err)
				}
			}
			learn(t, c, spares)
			leaderBack := func() {}
			if tc.leaderless {
				leaderBack = cl.Fault(kfake.Fault{
					Keys: []kmsg.Key{kmsg.ListOffsets}, Topic: topic, Partitions: []int32{1}, Err: kerr.LeaderNotAvailable, Count: -1,
				}).Remove
			}
			definite(t, put(1, "refused"))
			var unknown []string
			for n := 0; len(stored) < before+5; n++ {
				body := "after-" + strconv.Itoa(n)
				switch err := put(1, body); {
				case err == nil:
					stored = append(stored, body)
				case mq.IsAmbiguous(err):
					assertUnknown(t, err)
					if unknown = append(unknown, body); len(unknown) == before {
						leaderBack()
					}
				default:
					definite(t, err)
					time.Sleep(time.Millisecond)
				}
				if n > 5000 {
					t.Fatalf("%d of 5 records were acknowledged since the topic was made again", len(stored)-before)
				}
			}
			leaderBack()
			t.Logf("%d records had an unknown outcome", len(unknown))
			if len(unknown) == 0 {
				t.Error("the broker took no record for an older one, so this shows nothing")
			}
			held := cl.PartitionInfo(topic, 1).HighWatermark
			got := rawRecords(t, cl.ListenAddrs(), topic, int(held))
			if tc.leaderless {
				// The broker stores what follows the records it takes for older
				// ones, and the driver cannot tell before the leader is back.
				for _, body := range unknown {
					if got[body] != nil {
						held--
					}
				}
			}
			if held != int64(len(stored)) {
				t.Errorf("the partition holds %d records, want the %d that were acknowledged", held, len(stored))
			}
			for _, body := range stored {
				if got[body] == nil {
					t.Errorf("the acknowledged %q is not in the topic", body)
				}
			}
		})
	}
}

// TestATopicDeletedAgainIsTakenUpOnceItIsBack: the driver looks at the new topic
// before it purges the old one from the client. While it cannot, publications
// are refused for certain, and each has it look again.
func TestATopicDeletedAgainIsTakenUpOnceItIsBack(t *testing.T) {
	topic, spares := newTopic("remade"), spare()
	cl := cluster(t, 1, append(spares, topic))
	c, b := openPair(t, cl)
	p := publisherOn(t, c, topic, mq.ConfirmDurable)
	send := func(body string) error { return p.Publish(t.Context(), &mq.Message{Body: []byte(body)}) }
	if err := send("old"); err != nil {
		t.Fatalf("publishing before the topic is made again: %v", err)
	}
	recreate(t, cl, topic)
	learn(t, c, spares)
	if err := cl.DeleteTopic(topic); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}
	for range 50 {
		definite(t, send("refused"))
		time.Sleep(time.Millisecond)
	}
	if s := b.Health(); s.State != mq.HealthDegraded {
		t.Errorf("the health is %v while no publication works, want Degraded", s.State)
	}
	if err := cl.CreateTopic(topic, 1, nil); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	untilStored(t, send, "new")
	inLog(t, cl, topic, "new")
}

// TestATopicTakenUpMeanwhileIsNotPurged: the caller can purge the topic from the
// client too, while the driver looks where the new one ends. The client may hold
// records for it by then, and a purge would fail them.
func TestATopicTakenUpMeanwhileIsNotPurged(t *testing.T) {
	topic, spares := newTopic("remade"), spare()
	cl := cluster(t, 1, append(spares, topic))
	c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.DeliveryTimeout, cfg.RequestTimeout = 30*time.Second, time.Minute })
	p, later := publisherOn(t, c, topic, mq.ConfirmDurable), publisherOn(t, c, topic, mq.ConfirmNone)
	if err := p.Publish(t.Context(), &mq.Message{Body: []byte("old")}); err != nil {
		t.Fatalf("publishing before the topic is made again: %v", err)
	}
	recreate(t, cl, topic)
	learn(t, c, spares)
	// The driver asks again for as long as the partition has no leader. A held
	// answer would hold up the metadata the caller's record needs as well.
	leaderless := cl.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.ListOffsets}, Topic: topic, Err: kerr.LeaderNotAvailable, Count: -1})
	definite(t, p.Publish(t.Context(), &mq.Message{Body: []byte("refused")}))
	asked, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := leaderless.Wait(asked, 1); err != nil {
		t.Fatalf("the driver has not asked where the new topic ends: %v", err)
	}

	held, release := holdFirstProduce(t, cl)
	b.Client().PurgeTopicsFromProducing(topic)
	theirs := make(chan error, 1)
	b.Client().Produce(t.Context(), &kgo.Record{Topic: topic, Value: []byte("theirs")}, func(_ *kgo.Record, err error) { theirs <- err })
	<-held
	leaderless.Remove()
	// The driver is done with the topic once it takes a record for it, and that
	// one waits behind the caller's.
	untilStored(t, func(body string) error { return later.Publish(t.Context(), &mq.Message{Body: []byte(body)}) }, "ours")
	release()
	if err := <-theirs; err != nil {
		t.Errorf("the record the caller had published while the driver looked: %v", err)
	}
	if err := later.Flush(t.Context()); err != nil {
		t.Errorf("Flush: %v", err)
	}
	inLog(t, cl, topic, "theirs", "ours")
}

// TestARecordThatAPurgeFailedHasAnUnknownOutcome: the caller can purge a topic from
// the client while a record of the driver's is on its way. franz-go fails the
// record at once, and the broker stores it all the same.
func TestARecordThatAPurgeFailedHasAnUnknownOutcome(t *testing.T) {
	topic := newTopic("purged")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.DeliveryTimeout = 30 * time.Second })
	p := publisherOn(t, c, topic, mq.ConfirmDurable)
	held, release := holdFirstProduce(t, cl)
	sent := make(chan error, 1)
	go func() { sent <- p.Publish(t.Context(), &mq.Message{Body: []byte("sent")}) }()
	<-held
	b.Client().PurgeTopicsFromProducing(topic)
	assertUnknown(t, <-sent)
	release()
	waitFor(t, 5*time.Second, "the broker to store the record", func() bool { return cl.PartitionInfo(topic, 0).HighWatermark == 1 })
}

// TestClosingEndsWhatATopicMadeAgainLeft: a publisher that closes has no
// publication left to clear its failure with, and a backend that closes waits for
// no broker that does not say where the new topic ends. Closing the driver's own
// client ends that question by itself. A caller's stays open.
func TestClosingEndsWhatATopicMadeAgainLeft(t *testing.T) {
	for _, own := range []driverkit.Ownership{driverkit.ClientOwned, driverkit.ClientBorrowed} {
		name := "the driver's client"
		if own == driverkit.ClientBorrowed {
			name = "a caller's client"
		}
		t.Run(name, func(t *testing.T) {
			topic, spares := newTopic("remade"), spare()
			cl := cluster(t, 1, append(spares, topic))
			raw, err := kgo.NewClient(kgo.SeedBrokers(cl.ListenAddrs()...), kgo.RecordPartitioner(kq.Partitioner()))
			if err != nil {
				t.Fatalf("kgo.NewClient: %v", err)
			}
			defer raw.Close()
			b, err := kq.BackendWithClient(t.Context(), raw, own, config(cl, func(cfg *kq.Config) { cfg.RequestTimeout = time.Minute }))
			if err != nil {
				t.Fatalf("BackendWithClient: %v", err)
			}
			c := mq.NewClient(b)
			p := publisherOn(t, c, topic, mq.ConfirmDurable)
			if err := p.Publish(t.Context(), &mq.Message{Body: []byte("old")}); err != nil {
				t.Fatalf("publishing before the topic is made again: %v", err)
			}
			recreate(t, cl, topic)
			learn(t, c, spares)
			asked, ended := make(chan struct{}), make(chan struct{})
			first := sync.OnceFunc(func() { close(asked) })
			t.Cleanup(func() { close(ended) })
			cl.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
				cl.KeepControl()
				first()
				cl.SleepControl(func() { <-ended })
				return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
			})
			if err := p.Publish(t.Context(), &mq.Message{Body: []byte("refused")}); err == nil {
				t.Fatal("a record for a topic that was made again was acknowledged before the client had taken the new one up")
			}
			select {
			case <-asked:
			case <-time.After(5 * time.Second):
				t.Fatal("the driver has not asked where the new topic ends after 5s")
			}
			definite(t, p.Publish(t.Context(), &mq.Message{Body: []byte("refused")}))
			if s := b.Health(); s.State != mq.HealthDegraded {
				t.Errorf("the health is %v while no publication works, want Degraded", s.State)
			}
			if err := p.Close(); err != nil {
				t.Errorf("closing the publisher: %v", err)
			}
			if s := b.Health(); s.State != mq.HealthReady {
				t.Errorf("the health is %v (%v) once the only publisher it concerns has closed, want Ready", s.State, s.Err)
			}
			start := time.Now()
			if err := c.Close(); err != nil {
				t.Errorf("closing the client: %v", err)
			}
			if d := time.Since(start); d > 5*time.Second {
				t.Errorf("Close took %v", d)
			}
		})
	}
}

// TestANacksMoveGoesOnAfterItsTopicIsMadeAgain: a nack's copy goes through a
// producer too, a transactional backend's through one of its own. No delivery
// could be moved to a dead-letter topic that was made again.
func TestANacksMoveGoesOnAfterItsTopicIsMadeAgain(t *testing.T) {
	for _, transactional := range []bool{false, true} {
		name := "the publishers' client"
		if transactional {
			name = "the client beside a transactional one"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			topic, dlq := newTopic("orders"), newTopic("remade-dead")
			cl := cluster(t, 1, []string{topic, dlq})
			c := openOn(t, cl, func(cfg *kq.Config) {
				cfg.NackConfig.DeadLetterTopic = dlq
				if transactional {
					cfg.TransactionalID = "tx-" + topic
				}
			})
			cons := consumerFrom(t, c, topic, "g-remade-dead", mq.StartEarliest())
			publishBodies(t, openOn(t, cl), topic, numbered("m", 6)...)
			ds := receiveEach(t, cons, 6, 15*time.Second)
			if len(ds) != 6 {
				t.Fatalf("received %d messages, want 6", len(ds))
			}
			if err := ds[0].Reject(); err != nil {
				t.Fatalf("Reject before the topic is made again: %v", err)
			}
			recreate(t, cl, dlq)
			// The broker refuses the copies from here on, and franz-go learns why
			// at its next look at the metadata, up to 5s after the last. A nack
			// waits 3s here, so two copies at most are taken before that. Their
			// outcome is unknown, which is the end of a delivery. One that was
			// refused for certain can be nacked again.
			start := time.Now()
			var moved []string
			for _, d := range ds[1:] {
				err := d.Reject()
				for err != nil && !mq.IsAmbiguous(err) && time.Since(start) < 20*time.Second {
					definite(t, err)
					time.Sleep(time.Millisecond)
					err = d.Reject()
				}
				switch {
				case err == nil:
					moved = append(moved, string(d.Body))
				case len(moved) > 0:
					t.Errorf("a move after one that worked: %v", err)
				default:
					t.Logf("%s after %v: %v", d.Body, time.Since(start), err)
				}
			}
			if len(moved) < 3 {
				t.Fatalf("%d of 5 deliveries were moved to the topic that was made again, want all but the first two", len(moved))
			}
			inLog(t, cl, dlq, moved...)
		})
	}
}

// TestATransactionalPublisherSaysThatItsTopicWasMadeAgain: a purge would take the
// topic from under an open transaction, so a transactional client never goes on.
// It says so, and that it takes a new client.
func TestATransactionalPublisherSaysThatItsTopicWasMadeAgain(t *testing.T) {
	topic, spares := newTopic("remade"), spare()
	cl := cluster(t, 1, append(spares, topic))
	c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.TransactionalID = "tx-" + topic })
	p := publisherOn(t, c, topic, mq.ConfirmDurable)
	inTx := func(work func(), end kgo.TransactionEndTry) {
		t.Helper()
		if err := b.Client().BeginTransaction(); err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		work()
		if err := b.Client().EndTransaction(t.Context(), end); err != nil {
			t.Fatalf("EndTransaction: %v", err)
		}
	}
	inTx(func() {
		if err := p.Publish(t.Context(), &mq.Message{Body: []byte("old")}); err != nil {
			t.Fatalf("publishing before the topic is made again: %v", err)
		}
	}, kgo.TryCommit)
	recreate(t, cl, topic)
	inTx(func() { learn(t, c, spares) }, kgo.TryCommit)
	for range 2 {
		inTx(func() {
			// A purge takes a few milliseconds, so one would have worked by the
			// last of these.
			for range 10 {
				err := p.Publish(t.Context(), &mq.Message{Body: []byte("refused")})
				if mq.IsAmbiguous(err) || mq.IsRetryable(err) || mq.CodeOf(err) != mq.CodeNotFound || !errors.Is(err, kerr.UnknownTopicID) {
					t.Errorf("the refusal is %v (code %v, retryable %v, ambiguous %v), want a definite NotFound that no retry cures", err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
				}
				if s := b.Health(); s.State != mq.HealthDegraded || mq.IsRetryable(s.Err) {
					t.Errorf("the health is %v (%v), want Degraded, and that no retry cures it", s.State, s.Err)
				}
				time.Sleep(10 * time.Millisecond)
			}
		}, kgo.TryAbort)
	}
	if err := p.Close(); err != nil {
		t.Errorf("closing the publisher: %v", err)
	}
	if s := b.Health(); s.State != mq.HealthReady {
		t.Errorf("the health is %v (%v) once the publisher has closed, want Ready", s.State, s.Err)
	}
}

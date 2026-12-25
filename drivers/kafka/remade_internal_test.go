package kafka

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// remadeFixture is a backend on a cluster with the topics, over a client of the
// options.
func remadeFixture(t *testing.T, topics []string, opts ...kgo.Opt) (*Backend, *kfake.Cluster) {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topics...))
	if err != nil {
		t.Fatalf("kfake: %v", err)
	}
	t.Cleanup(c.Close)
	cl, err := kgo.NewClient(append(opts, kgo.SeedBrokers(c.ListenAddrs()...))...)
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	b, err := BackendWithClient(t.Context(), cl, driverkit.ClientOwned, Config{Brokers: c.ListenAddrs()})
	if err != nil {
		cl.Close()
		t.Fatalf("BackendWithClient: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b, c
}

// put produces a record to topic on the backend's client, and not through the
// driver.
func put(t *testing.T, b *Backend, topic string) *kgo.Record {
	t.Helper()
	rec := &kgo.Record{Topic: topic, Key: []byte("k"), Value: []byte("v"), Headers: []kgo.RecordHeader{{Key: "h", Value: []byte("w")}}}
	if err := b.cl.ProduceSync(t.Context(), rec).FirstErr(); err != nil {
		t.Fatalf("producing to %s: %v", topic, err)
	}
	return rec
}

// TestFranzGoIsAskedWhetherItHasGivenATopicUp pins what [producer.hasGivenUp]
// takes from franz-go. It answers a record that fits in no batch with
// UNKNOWN_TOPIC_ID for a topic it has given up and with something else for any
// other, and never sends it.
func TestFranzGoIsAskedWhetherItHasGivenATopicUp(t *testing.T) {
	const topic = "asked"
	for _, tc := range []struct {
		name string
		opts []kgo.Opt
		// remade is whether the topic is made again, and the client knows.
		remade bool
		// unused is whether the client has published nothing to the topic.
		unused bool
	}{
		{name: "a topic it publishes to"},
		{name: "a topic it has not used", unused: true},
		{name: "a topic made again", remade: true},
		{name: "a topic made again, on a client whose buffer holds one batch", remade: true, opts: []kgo.Opt{kgo.MaxBufferedBytes(1 << 16), kgo.ProducerBatchMaxBytes(1 << 16)}},
		{name: "a topic made again, on a client without idempotence", remade: true, opts: []kgo.Opt{kgo.DisableIdempotentWrite()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, c := remadeFixture(t, []string{topic, "spare-1", "spare-2"}, tc.opts...)
			like := &kgo.Record{Topic: topic, Context: t.Context()}
			var stored int64
			if !tc.unused {
				like, stored = put(t, b, topic), 1
			}
			if tc.remade {
				if err := errors.Join(c.DeleteTopic(topic), c.CreateTopic(topic, 1, nil)); err != nil {
					t.Fatalf("making the topic again: %v", err)
				}
				put(t, b, "spare-1")
				put(t, b, "spare-2")
				stored = 0
			}
			produced := c.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Observe: true, Count: -1})
			if got := b.prod.hasGivenUp(t.Context(), likeOf(like)); got != tc.remade {
				t.Errorf("hasGivenUp = %v, want %v", got, tc.remade)
			}
			// franz-go counts a record until its promise has returned.
			for start := time.Now(); b.cl.BufferedProduceRecords() != 0; time.Sleep(time.Millisecond) {
				if time.Since(start) > 5*time.Second {
					t.Fatalf("the client still holds %d records 5s after the question, want none", b.cl.BufferedProduceRecords())
				}
			}
			if n := produced.Hits(); n != 0 {
				t.Errorf("the question sent %d produce requests, want none", n)
			}
			if n := c.PartitionInfo(topic, 0).HighWatermark; n != stored {
				t.Errorf("the topic holds %d records after the question, want %d", n, stored)
			}
			if tc.remade {
				return
			}
			if rec := put(t, b, topic); rec.Offset != stored {
				t.Errorf("the next record has offset %d, want %d", rec.Offset, stored)
			}
		})
	}

	t.Run("a topic nobody answers for", func(t *testing.T) {
		b, c := remadeFixture(t, []string{topic})
		release := make(chan struct{})
		defer close(release)
		c.ControlKey(int16(kmsg.Metadata), func(kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			c.SleepControl(func() { <-release })
			return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false)
		})
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if b.prod.hasGivenUp(ctx, &kgo.Record{Topic: topic, Context: t.Context()}) {
			t.Error("hasGivenUp = true for a topic that nobody has said anything about")
		}
	})
}

// TestALogThatEndsBelowWhereItWasLookedAt: a record stored below where the
// partition ended before the purge is not acknowledged ([producer.stored]). The
// topic can have been made again once more by then, or the driver could not read
// where it ended, so the driver looks again, and only the one record has an
// unknown outcome. Once a record is stored nothing is left to know of the topic.
func TestALogThatEndsBelowWhereItWasLookedAt(t *testing.T) {
	const topic = "shorter"
	for _, end := range []int64{5, math.MaxInt64} {
		b, c := remadeFixture(t, []string{topic})
		p := b.prod
		p.mu.Lock()
		p.remade[topic] = &remadeTopic{like: &kgo.Record{Topic: topic, Context: t.Context()}, ends: map[int32]int64{0: end}}
		p.any.Store(true)
		p.mu.Unlock()
		s, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic, Confirmation: mq.ConfirmDurable})
		if err != nil {
			t.Fatalf("OpenSink: %v", err)
		}
		err = s.Publish(t.Context(), &mq.Message{Body: []byte("first")}, nil)
		if !errors.Is(err, errOlderOffset) || !mq.IsAmbiguous(err) || errors.Is(err, kerr.UnknownTopicID) {
			t.Fatalf("the record below %d ended as %v, want an unknown outcome", end, err)
		}
		p.renewals.Wait()
		if err := s.Publish(t.Context(), &mq.Message{Body: []byte("second")}, nil); err != nil {
			t.Errorf("the record after the driver has looked again: %v", err)
		}
		if n := c.PartitionInfo(topic, 0).HighWatermark; n != 2 {
			t.Errorf("the topic holds %d records, want 2: it was purged from the client", n)
		}
		p.mu.Lock()
		if len(p.remade) != 0 || p.any.Load() {
			t.Errorf("%d topics are watched after a record was stored, want none", len(p.remade))
		}
		p.mu.Unlock()
	}
}

// TestARefusedPublicationHasTheDriverLookAgain: the driver takes a topic up once it
// has seen where the new one ends. It cannot do that while the topic is gone once
// more, and nothing but the next publication has it look again.
func TestARefusedPublicationHasTheDriverLookAgain(t *testing.T) {
	const topic, age = "gone", 10 * time.Millisecond
	b, c := remadeFixture(t, []string{topic, "spare-1", "spare-2"}, kgo.MetadataMinAge(age))
	s, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic, Confirmation: mq.ConfirmDurable})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	publish := func() error { return s.Publish(t.Context(), &mq.Message{Body: []byte("v")}, nil) }
	if err := publish(); err != nil {
		t.Fatalf("publishing before the topic is made again: %v", err)
	}
	if err := errors.Join(c.DeleteTopic(topic), c.CreateTopic(topic, 1, nil)); err != nil {
		t.Fatalf("making the topic again: %v", err)
	}
	put(t, b, "spare-1")
	put(t, b, "spare-2")
	if err := c.DeleteTopic(topic); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}
	// The driver takes an answer of the brokers' that is younger than this for
	// what they say now.
	time.Sleep(2 * age)
	if err := publish(); err == nil {
		t.Fatal("a record for a topic that is gone was acknowledged")
	}
	b.prod.renewals.Wait()
	b.prod.mu.Lock()
	refused := b.prod.remade[topic] != nil && b.prod.remade[topic].givenUp
	b.prod.mu.Unlock()
	if !refused {
		t.Fatal("the driver has taken up a topic that is gone")
	}
	if err := c.CreateTopic(topic, 1, nil); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	for start := time.Now(); ; {
		err := publish()
		if err == nil {
			break
		}
		if mq.CodeOf(err) != mq.CodeNotFound || !mq.IsRetryable(err) || time.Since(start) > 5*time.Second {
			t.Fatalf("%v after the topic was back, a publication ends as %v, want it stored, or refused for certain until then", time.Since(start), err)
		}
		b.prod.renewals.Wait()
	}
}

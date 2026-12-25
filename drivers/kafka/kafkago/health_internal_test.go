package kafkago

import (
	"errors"
	"strconv"
	"testing"
	"time"

	kgo "github.com/segmentio/kafka-go"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// TestABackgroundSuccessClearsOnlyItsOwnPath: a background failure is
// cleared by the next success of the path it happened on, and by nothing else:
// not by another path's success, which would hide a path that keeps failing,
// whichever of the two failed first, and not by a new generation, which clears
// its own subscription's generation failure only. The health names the latest
// failure of a path still failing.
func TestABackgroundSuccessClearsOnlyItsOwnPath(t *testing.T) {
	b := &Backend{errs: newErrorMapper()}
	b.health = driverkit.NewHealth(b.onHealth)
	b.opened()
	errA, errB := errors.New("refused A"), errors.New("refused B")
	var sinkA, sinkB, gen healthPath
	state := func(want mq.HealthState, wantErr error, after string) {
		t.Helper()
		s := b.health.Snapshot()
		if s.State != want || !errors.Is(s.Err, wantErr) {
			t.Fatalf("Health after %s = %v (%v), want %v (%v)", after, s.State, s.Err, want, wantErr)
		}
	}
	b.failed(&sinkA, errA)
	b.recovered(&sinkB)
	state(mq.HealthDegraded, errA, "another path's success")
	b.recovered(&sinkA)
	state(mq.HealthReady, nil, "the failing path's success")

	b.failed(&sinkA, errA)
	b.failed(&sinkB, errB)
	b.recovered(&sinkA)
	state(mq.HealthDegraded, errB, "the earlier failing path's success while the later one still fails")
	b.recovered(&sinkB)
	state(mq.HealthReady, nil, "both paths' successes")

	b.failed(&sinkA, errA)
	b.failed(&sinkB, errB)
	b.recovered(&sinkB)
	state(mq.HealthDegraded, errA, "the later failing path's success while the earlier one still fails")
	b.recovered(&sinkA)
	state(mq.HealthReady, nil, "both paths' successes")

	b.failed(&sinkA, errA)
	b.generationDown(&gen)
	b.recovered(&sinkA)
	state(mq.HealthDegraded, errDisconnected, "a background success while a generation is down")
	b.generationUp(t.Context(), &gen, false)
	state(mq.HealthReady, nil, "a new generation")

	b.failed(&sinkA, errA)
	b.generationDown(&gen)
	b.generationUp(t.Context(), &gen, false)
	state(mq.HealthDegraded, errA, "a new generation while another path still fails")
	b.recovered(&sinkA)
	state(mq.HealthReady, nil, "the failing path's success")
}

// TestAQuietRoundClearsNoDecodeFailureThatLandedDuringIt: a reader's empty
// fetch round clears an undecodable record's failure when no record failed to
// decode while it waited and none is left to deliver. It read the failure
// count before it looked at the queue, so a record still queued when it read
// the count could be taken, fail to decode and be settled before it looked,
// and the round cleared that fresh failure at once. A record of another
// partition that failed after the round had looked, and before it cleared the
// path, was cleared the same way.
func TestAQuietRoundClearsNoDecodeFailureThatLandedDuringIt(t *testing.T) {
	errUndecodable := errors.New("CorruptMessage: the envelope will not decode")
	setup := func() (*Backend, *source) {
		b := &Backend{errs: newErrorMapper()}
		b.health = driverkit.NewHealth(b.onHealth)
		b.opened()
		return b, &source{b: b, parts: map[int]*partState{}, recs: newRecQueue(4)}
	}

	t.Run("while the round looked at the queue", func(t *testing.T) {
		b, s := setup()
		if !s.recs.tryPush(fetched{msg: &kgo.Message{Partition: 0, Offset: 7}}, false) {
			t.Fatal("push")
		}
		failures := s.decodeFailures.Load() // the reader's round begins
		// The queue's mutex is held, so the round waits for the queue,
		// and the consumer takes the record, which fails to decode, and
		// settles it in the meantime.
		s.recs.mu.Lock()
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.quietRound(failures)
		}()
		time.Sleep(100 * time.Millisecond)
		s.recs.ring[s.recs.head] = fetched{}
		s.recs.head = (s.recs.head + 1) % len(s.recs.ring)
		s.recs.count--
		s.decodeFailures.Add(1)
		b.failed(&s.decodePath, errUndecodable)
		s.recs.mu.Unlock()
		<-done
		if h := b.health.Snapshot(); h.State != mq.HealthDegraded {
			t.Errorf("Health after a record failed to decode while the quiet round looked at the queue = %v (%v), want Degraded", h.State, h.Err)
		}
	})

	t.Run("after the round looked at the queue", func(t *testing.T) {
		b, s := setup()
		s.decodeFailures.Add(1)
		b.failed(&s.decodePath, errors.New("an earlier undecodable record"))
		failures := s.decodeFailures.Load() // the reader's round begins
		// The health's mutex is held, so the round has looked at the
		// queue and the backlogs and waits to clear the path; another
		// partition's record fails to decode in the meantime.
		b.healthMu.Lock()
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.quietRound(failures)
		}()
		time.Sleep(100 * time.Millisecond)
		s.decodeFailures.Add(1)
		b.healthMu.Unlock()
		b.failed(&s.decodePath, errUndecodable)
		<-done
		if h := b.health.Snapshot(); h.State != mq.HealthDegraded || !errors.Is(h.Err, errUndecodable) {
			t.Errorf("Health after a record failed to decode while the quiet round cleared the path = %v (%v), want Degraded (%v)", h.State, h.Err, errUndecodable)
		}
	})
}

// TestEnsureSubscriptionKeepsNoHealthPath: EnsureSubscription made a health
// path for every subscription name it ensured, and only DeleteSubscription
// forgot one, so a long-lived backend that ensures generated names grew the map
// for its whole life. Its failures are returned and not reported, so the health
// has nothing of it to keep, whether it succeeds or fails.
func TestEnsureSubscriptionKeepsNoHealthPath(t *testing.T) {
	t.Parallel()
	const topic = "subpaths"
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	b, err := OpenBackend(t.Context(), Config{Brokers: c.ListenAddrs(), RequestTimeout: 3 * time.Second, WriteTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	adm, err := b.Admin()
	if err != nil {
		t.Fatal(err)
	}
	clean := func(after string) {
		t.Helper()
		b.healthMu.Lock()
		kept, failures := len(b.failingPaths), b.failures
		b.healthMu.Unlock()
		if h := b.Health(); h.State != mq.HealthReady || kept != 0 || failures != 0 {
			t.Errorf("after %s: Health = %v (%v), %d failing paths kept, %d failures reported, want Ready, none and none", after, h.State, h.Err, kept, failures)
		}
	}
	const n = 200
	for i := range n {
		if err := adm.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: topic, Name: "tenant-" + strconv.Itoa(i)}); err != nil {
			t.Fatalf("EnsureSubscription %d: %v", i, err)
		}
	}
	clean(strconv.Itoa(n) + " subscriptions ensured")
	if err := adm.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: "no-such-topic", Name: "tenant-missing"}); !errors.Is(err, mq.ErrTopicNotFound) {
		t.Fatalf("EnsureSubscription on a topic that does not exist = %v, want ErrTopicNotFound", err)
	}
	clean("one on a topic that does not exist")

	refusal := c.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.OffsetCommit}, Topic: topic, Err: kerr.UnknownServerError})
	spec := mq.SubscriptionSpec{Topic: topic, Name: "tenant-refused"}
	if err := adm.EnsureSubscription(t.Context(), spec); err == nil || mq.CodeOf(err) != mq.CodeUnknown || refusal.Hits() == 0 {
		t.Fatalf("EnsureSubscription = %v (code %v, %d commits refused), want the refusal of its commit", err, mq.CodeOf(err), refusal.Hits())
	}
	clean("one whose commit was refused")
	if err := adm.EnsureSubscription(t.Context(), spec); err != nil {
		t.Fatalf("EnsureSubscription again: %v", err)
	}
	clean("its next run")
}

// TestAQuietCommitRoundLeavesAnUnsavedStartInHealth: a commit round with
// nothing to send clears a failure, because the source's commits work, unless a
// start is still to be saved. A start its reader has yet to resolve is nothing
// to send either, and before the first generation the failure is the open's.
func TestAQuietCommitRoundLeavesAnUnsavedStartInHealth(t *testing.T) {
	for _, tc := range []struct {
		name string
		gens uint64
		owed map[int]int64
		want mq.HealthState
	}{
		{"before the first generation", 0, nil, mq.HealthDegraded},
		{"with a start its reader has yet to resolve", 1, map[int]int64{0: kgo.LastOffset}, mq.HealthDegraded},
		{"with every start saved", 1, nil, mq.HealthReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &Backend{errs: newErrorMapper()}
			b.health = driverkit.NewHealth(b.onHealth)
			b.opened()
			s := &source{b: b, topic: "t", gens: tc.gens, owed: tc.owed, cur: &kgo.Generation{}}
			b.failed(&s.commitPath, errors.New("the start was refused"))
			if err := s.commitNow(t.Context()); err != nil {
				t.Fatalf("a commit round with nothing to send = %v, want nil", err)
			}
			if h := b.health.Snapshot(); h.State != tc.want {
				t.Errorf("Health after the round = %v (%v), want %v", h.State, h.Err, tc.want)
			}
		})
	}
}

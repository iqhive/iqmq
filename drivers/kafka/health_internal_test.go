package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// hooked is a backend with nothing but its health reporter, Ready, and the
// client hooks that drive it.
func hooked() (*Backend, *clientHooks) {
	b := &Backend{errs: newErrorMapper()}
	b.health = driverkit.NewHealth(b.onHealth)
	b.health.Ready()
	return b, &clientHooks{b: b}
}

// disconnect runs h as franz-go does when it closes a connection: every hook
// that takes OnBrokerDisconnect is given it.
func disconnect(h kgo.Hook, meta kgo.BrokerMetadata) {
	if d, ok := h.(kgo.HookBrokerDisconnect); ok {
		d.OnBrokerDisconnect(meta, nil)
	}
}

// TestAnIdleConnectionsReapIsNotALostLink: franz-go closes a connection that
// has been idle for its ConnIdleTimeout, thirty seconds by default, and runs
// OnBrokerDisconnect for it, as it does for every connection it closes. The
// hook read every disconnect as a lost link, and only a new connection set
// Ready back. The seed connection Open's Ping used goes idle once the client
// has learned the brokers, so a client that published successfully the whole
// time reported Degraded from its first reap on, and the next connection it
// dialled counted a reconnection that never happened.
func TestAnIdleConnectionsReapIsNotALostLink(t *testing.T) {
	b, h := hooked()
	seed := kgo.BrokerMetadata{NodeID: -1}
	broker := kgo.BrokerMetadata{NodeID: 0}
	h.OnBrokerConnect(seed, time.Millisecond, nil, nil)
	h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
	disconnect(h, seed)
	if s := b.health.Snapshot(); s.State != mq.HealthReady {
		t.Errorf("Health after an idle connection's reap = %v (%v), want Ready", s.State, s.Err)
	}
	h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
	if n := b.Reconnects(); n != 0 {
		t.Errorf("a connection dialled after a reap counted %d reconnections, want 0", n)
	}
	if n := b.DegradedTransitions(); n != 0 {
		t.Errorf("a reap counted %d degraded transitions, want 0", n)
	}
}

// TestAnOutageOfFailedDialsIsAReconnection: a client whose connections
// franz-go has reaped has nothing in flight when the broker goes away, so
// the outage reaches it only as dials that fail. The dial that succeeds after
// them is a reconnection, Ready and counted, with OnReconnect fired. A dial
// that fails before the client has ever connected, such as Open's first
// attempt, is not a lost link, and the dial after it is the first connection.
func TestAnOutageOfFailedDialsIsAReconnection(t *testing.T) {
	broker := kgo.BrokerMetadata{NodeID: 0}
	refused := syscall.ECONNREFUSED
	b, h := hooked()
	var fired []mq.ReconnectEvent
	b.cfg.Hooks.OnReconnect = func(_ context.Context, e mq.ReconnectEvent) { fired = append(fired, e) }
	h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
	h.OnBrokerConnect(broker, time.Millisecond, nil, refused)
	if s := b.health.Snapshot(); s.State != mq.HealthDegraded {
		t.Errorf("Health after a dial that failed = %v, want Degraded", s.State)
	}
	h.OnBrokerConnect(broker, time.Millisecond, nil, refused)
	h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
	if s := b.health.Snapshot(); s.State != mq.HealthReady {
		t.Errorf("Health after the broker came back = %v (%v), want Ready", s.State, s.Err)
	}
	if n := b.Reconnects(); n != 1 || len(fired) != 1 {
		t.Errorf("an outage of failed dials counted %d reconnections and fired OnReconnect %d times, want 1 and 1", n, len(fired))
	}

	b, h = hooked()
	h.OnBrokerConnect(broker, time.Millisecond, nil, refused)
	h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
	if n := b.Reconnects(); n != 0 {
		t.Errorf("the first connection after a first dial that failed counted %d reconnections, want 0", n)
	}
}

// TestAConnectionItsOwnClientCutShortIsNotALostLink: franz-go runs
// OnBrokerConnect for a connection's initialisation as well as its dial, and
// a client that closes while one of its connections is being made, a
// consumer's group client among them, fails that attempt with
// kgo.ErrClientClosed; a request cancelled while it dials fails it with the
// cancellation. The hook read every failed attempt as a lost link, so closing
// a consumer while its client connected left the backend Degraded until some
// later dial, and the next dial counted a reconnection. A dial that runs out
// of time is still a lost link: it is how an unreachable broker shows.
func TestAConnectionItsOwnClientCutShortIsNotALostLink(t *testing.T) {
	broker := kgo.BrokerMetadata{NodeID: 0}
	for _, err := range []error{
		kgo.ErrClientClosed,
		fmt.Errorf("unable to dial: %w", &net.OpError{Op: "dial", Net: "tcp", Err: context.Canceled}),
	} {
		b, h := hooked()
		h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
		h.OnBrokerConnect(broker, time.Millisecond, nil, err)
		if s := b.health.Snapshot(); s.State != mq.HealthReady {
			t.Errorf("Health after a connection attempt that failed with %v = %v (%v), want Ready", err, s.State, s.Err)
		}
		h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
		if n := b.Reconnects(); n != 0 {
			t.Errorf("the dial after an attempt that failed with %v counted %d reconnections, want 0", err, n)
		}
		if n := b.DegradedTransitions(); n != 0 {
			t.Errorf("an attempt that failed with %v counted %d degraded transitions, want 0", err, n)
		}
	}
	b, h := hooked()
	h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
	h.OnBrokerConnect(broker, time.Millisecond, nil, fmt.Errorf("unable to dial: %w", &net.OpError{Op: "dial", Net: "tcp", Err: context.DeadlineExceeded}))
	if s := b.health.Snapshot(); s.State != mq.HealthDegraded {
		t.Errorf("Health after a dial that ran out of time = %v, want Degraded", s.State)
	}
}

// TestABackgroundSuccessClearsOnlyItsOwnPath: a background failure is
// cleared by the next success of the path it happened on, and by nothing else:
// not by another path's success, which would hide a path that keeps failing,
// whichever of the two failed first, and not by a new connection, which clears
// a lost link only. The health names the latest failure of a path still
// failing.
func TestABackgroundSuccessClearsOnlyItsOwnPath(t *testing.T) {
	broker := kgo.BrokerMetadata{NodeID: 0}
	errA, errB := errors.New("refused A"), errors.New("refused B")
	b, h := hooked()
	h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
	var sinkA, sinkB healthPath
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
	h.OnBrokerE2E(broker, int16(kmsg.Produce), kgo.BrokerE2E{ReadErr: io.EOF})
	b.recovered(&sinkA)
	state(mq.HealthDegraded, errDisconnected, "a background success while a link is lost")
	h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
	state(mq.HealthReady, nil, "a new connection")
	if n := b.Reconnects(); n != 1 {
		t.Errorf("%d reconnections counted, want 1: a background success is not one", n)
	}

	b.failed(&sinkA, errA)
	h.OnBrokerE2E(broker, int16(kmsg.Produce), kgo.BrokerE2E{ReadErr: io.EOF})
	h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
	state(mq.HealthDegraded, errA, "a new connection while another path still fails")
	b.recovered(&sinkA)
	state(mq.HealthReady, nil, "the failing path's success")
}

// TestAFailedRequestIsALostLink is the other half: a request whose write or
// read fails is the link failing, so it is Degraded, and the next connection
// is Ready and a reconnection. A request that ends because its own context
// did, or because its client is closing, is neither.
func TestAFailedRequestIsALostLink(t *testing.T) {
	broker := kgo.BrokerMetadata{NodeID: 0}
	for _, err := range []error{context.Canceled, context.DeadlineExceeded, kgo.ErrClientClosed} {
		b, h := hooked()
		h.OnBrokerE2E(broker, int16(kmsg.Produce), kgo.BrokerE2E{ReadErr: err})
		if s := b.health.Snapshot(); s.State != mq.HealthReady {
			t.Errorf("Health after a request that ended with %v = %v (%v), want Ready", err, s.State, s.Err)
		}
	}
	for _, e2e := range []kgo.BrokerE2E{{ReadErr: io.EOF}, {WriteErr: syscall.ECONNRESET}, {ReadErr: os.ErrDeadlineExceeded}} {
		b, h := hooked()
		h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
		h.OnBrokerE2E(broker, int16(kmsg.Fetch), e2e)
		if s := b.health.Snapshot(); s.State != mq.HealthDegraded {
			t.Errorf("Health after a request that failed with %v = %v, want Degraded", e2e.Err(), s.State)
		}
		h.OnBrokerConnect(broker, time.Millisecond, nil, nil)
		if s := b.health.Snapshot(); s.State != mq.HealthReady {
			t.Errorf("Health after the connection was dialled again = %v (%v), want Ready", s.State, s.Err)
		}
		if n := b.Reconnects(); n != 1 {
			t.Errorf("the dial after a request that failed with %v counted %d reconnections, want 1", e2e.Err(), n)
		}
	}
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
	b, err := OpenBackend(t.Context(), Config{Brokers: c.ListenAddrs(), RequestTimeout: 3 * time.Second, Linger: -1})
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

// TestASequenceClampThatCannotReadTheLogIsReported: the clamp the assignment
// makes for a sequence start the open could not read reads the log once, and
// its failure was dropped without a word. The partition keeps the sequence
// itself, and the failure is reported on the source's commit path, as the
// open's own failed read is. A read the end of the group session cut short is
// not reported, and is an error to franz-go, which then asks again in the next
// session.
func TestASequenceClampThatCannotReadTheLogIsReported(t *testing.T) {
	const topic, group = "seqclamp", "g-seqclamp"
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	b, err := OpenBackend(t.Context(), Config{Brokers: c.ListenAddrs(), RequestTimeout: 3 * time.Second, Linger: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Close() }()
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	start := mq.StartAtSequence(1 << 40)
	clamp := func(ctx context.Context) (kgo.Offset, error) {
		s := &source{
			b: b, cl: cl, topic: topic, group: group, cfg: mq.SourceConfig{Start: start}, held: 1,
			startAt: map[int32]kgo.EpochOffset{}, owed: map[int32]kgo.EpochOffset{}, began: map[int32]int64{},
		}
		offsets, err := s.adjustStart(ctx, map[string]map[int32]kgo.Offset{topic: {0: noPosition}})
		return offsets[topic][0], err
	}

	if got, err := clamp(t.Context()); err != nil || got != kgo.NewOffset().At(0) {
		t.Fatalf("a sequence beyond the end of an empty log clamped to %v (%v), want At(0)", got, err)
	}
	if h := b.Health(); h.State != mq.HealthReady {
		t.Fatalf("Health after a clean clamp = %v (%v), want Ready", h.State, h.Err)
	}

	f := c.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.ListOffsets}, Topic: topic, Err: kerr.LeaderNotAvailable, Count: -1})
	defer f.Remove()
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := clamp(cancelled); !errors.Is(err, context.Canceled) {
		t.Errorf("a clamp whose session had ended = %v, %v, want the session's error", got, err)
	}
	if h := b.Health(); h.State != mq.HealthReady {
		t.Errorf("Health after a clamp the end of the session cut short = %v (%v), want Ready", h.State, h.Err)
	}
	if got, err := clamp(t.Context()); err != nil || got != startOffset(start) {
		t.Errorf("a clamp that could not read the log moved the start to %v (%v)", got, err)
	}
	if f.Hits() == 0 {
		t.Fatal("the clamp never met the refused listing, so the test proves nothing")
	}
	if h := b.Health(); h.State != mq.HealthDegraded || h.Err == nil {
		t.Errorf("Health after a clamp that could not read the log = %v (%v), want Degraded with the reason", h.State, h.Err)
	}
}

// TestAPartitionThatGoesOnFailingIsReported: franz-go counts a partition's
// failed fetches and waits longer after each. It drops one that no poll has
// taken when its fetch session ends, as it does at an assignment and when a
// topic was made again, so the polls may have brought fewer. The driver
// reckoned the wait from the failures it had seen. That was over before the
// next fetch went out, so the next failure counted as the first again, and a
// topic that was made again could stay unreported for good.
func TestAPartitionThatGoesOnFailingIsReported(t *testing.T) {
	const topic, every = "t", 100 * time.Millisecond
	for _, tc := range []struct {
		name string
		// unseen is how many failures came before the first that a poll
		// brings, and unasked is set when franz-go waits without asking the
		// driver how long, as it does before it reads its metadata again.
		unseen  int
		unasked bool
	}{
		{name: "every failure reaches a poll"},
		{name: "the first nine reached none", unseen: 9},
		{name: "a wait the driver is not asked about", unasked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cl, err := kgo.NewClient(kgo.DisableClientMetrics())
				if err != nil {
					t.Fatalf("kgo.NewClient: %v", err)
				}
				defer cl.Close()
				b, _ := hooked()
				b.cfg.FetchMaxWait = 500 * time.Millisecond
				b.backoff, _ = cl.OptValue(kgo.RetryBackoffFn).(func(int) time.Duration)
				s := &source{b: b, cl: cl, topic: topic, group: "g"}
				backoff := s.backoff
				if tc.unasked {
					backoff = b.backoff
				}

				// franz-go's side: whether the partition failed again since
				// the last poll, and when it is fetched next.
				failures, next := tc.unseen, time.Now()
				var failed bool
				pollOnce := func(missing bool) mq.HealthSnapshot {
					t.Helper()
					time.Sleep(every)
					p := &poll{waited: every}
					if failed {
						p.fetches = kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{{Err: kerr.UnknownTopicID}}}}}}
					}
					if _, err := s.absorbPoll(p, nil); err != nil {
						t.Fatalf("absorbing a poll: %v", err)
					}
					if failed = missing && !time.Now().Before(next); failed {
						failures++
						next = time.Now().Add(backoff(failures))
					}
					return b.health.Snapshot()
				}

				reported := false
				for began := time.Now(); time.Since(began) < time.Minute; {
					h := pollOnce(true)
					if reported && h.State != mq.HealthDegraded {
						t.Fatalf("Health read %v %v into the failures, once they were reported", h.State, time.Since(began))
					}
					reported = h.State == mq.HealthDegraded
				}
				if err := b.health.Snapshot().Err; !mq.IsTopicNotFound(err) {
					t.Fatalf("Health after a minute of failures = %v, want that the topic is not there", err)
				}
				// The partition is fetched again, and has nothing to read.
				for began := time.Now(); pollOnce(false).State != mq.HealthReady; {
					if time.Since(began) > 10*time.Second {
						t.Fatalf("Health %v after the last failure = %v, want Ready", time.Since(began), b.health.Snapshot().Err)
					}
				}
			})
		})
	}
}

// TestFranzGoAsksTheSourceHowLongToWait: the test above calls the source's
// backoff itself. franz-go has to, or no failure that no poll has brought is
// counted.
func TestFranzGoAsksTheSourceHowLongToWait(t *testing.T) {
	const topic = "t"
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatalf("kfake: %v", err)
	}
	defer c.Close()
	b, err := OpenBackend(t.Context(), Config{Brokers: c.ListenAddrs()})
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	defer func() { _ = b.Close() }()
	opened, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: topic, Subscription: "g", Prefetch: 1, Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	s := opened.(*source)
	backoff, ok := s.cl.OptValue(kgo.RetryBackoffFn).(func(int) time.Duration)
	if !ok {
		t.Fatal("the group's client has no backoff")
	}
	began := time.Now()
	wait := backoff(4)
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	if s.retryAt.Before(began.Add(wait)) {
		t.Errorf("franz-go waits %v, and the source reckons with a try %v from now", wait, s.retryAt.Sub(began))
	}
}

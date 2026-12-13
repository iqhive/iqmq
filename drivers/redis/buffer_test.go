package redis_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/rueidis"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	rd "github.com/iqhive/iqmq/drivers/redis"
	"github.com/iqhive/iqmq/internal/streams"
	"github.com/iqhive/iqmq/internal/streams/fakestreams"
	"github.com/iqhive/iqmq/internal/streams/respsrv"
)

// skipBeforeAtMostSweeps skips a test of the sweep's bound against a root
// module whose streams consumer has no SweepAtMost: built against v1.1.1, the
// source claims as it used to.
func skipBeforeAtMostSweeps(t *testing.T) {
	t.Helper()
	if v, old := rd.RootModuleBeforeForTest(t, "v1.1.2"); old {
		t.Skipf("this build uses root module %s, whose streams consumer cannot bound a sweep's claim, "+
			"so the source claims whatever the round finds", v)
	}
}

// ownersOf counts the pending entries of the test topic's shard 0 by the
// consumer that holds them.
func ownersOf(r *rig) map[string]int {
	keys, _ := streams.NewKeys(testTopic, 1)
	out := map[string]int{}
	for _, p := range r.srv.Pending(keys.Stream(0), testSub) {
		out[p.Consumer]++
	}
	return out
}

// crashWithAll publishes n messages and has a source fetch them all and die
// holding them, as a crashed consumer does. It returns that source, still
// open.
func crashWithAll(t *testing.T, r *rig, n int) mq.Source {
	t.Helper()
	sink, crashed := r.openPair(t)
	for i := range n {
		if err := sink.Publish(r.ctx, &mq.Message{Topic: testTopic, Body: []byte(strconv.Itoa(i))}, nil); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	dst := make([]mq.DriverDelivery, n)
	ctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
	defer cancel()
	if got, err := crashed.Fetch(ctx, dst); got != n {
		t.Fatalf("the consumer that crashes fetched %d of %d: %v", got, n, err)
	}
	return crashed
}

// openPrefetch opens a second source on the test subscription with the given
// Prefetch.
func openPrefetch(t *testing.T, r *rig, prefetch int) mq.Source {
	t.Helper()
	src, err := r.b.OpenSource(r.ctx, mq.SourceConfig{
		Topic: testTopic, Subscription: testSub, Prefetch: prefetch, AckDeadline: testLease, Start: mq.StartEarliest(),
	})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })
	return src
}

// fetchNothing runs a Fetch that finds nothing, which is what a caller that
// is between messages does.
func fetchNothing(t *testing.T, r *rig, src mq.Source) {
	t.Helper()
	ctx, cancel := context.WithTimeout(r.ctx, 50*time.Millisecond)
	defer cancel()
	if n, err := src.Fetch(ctx, make([]mq.DriverDelivery, 1)); n != 0 {
		t.Fatalf("Fetch on an idle subscription = %d, %v", n, err)
	}
}

// TestASourceNobodyFetchesFromClaimsNothing is a source whose caller is not
// fetching, as a runner's is while every MaxInFlight slot is busy. Its sweep
// used to claim another consumer's expired entries into a buffer nothing
// drained, up to ClaimCount per shard whatever Prefetch said, and to claim
// them again each deadline they waited there, each claim an attempt: a
// fetching source never got them, and the busy one handed them out, once it
// had room, already past MaxAttempts.
func TestASourceNobodyFetchesFromClaimsNothing(t *testing.T) {
	skipBeforeAtMostSweeps(t)
	r := newRig(t)
	crashWithAll(t, r, 16)
	busy := openPrefetch(t, r, 1)
	r.srv.Advance(testLease + time.Second)
	buffered, live, err := rd.LoopSweepForTest(busy)
	if err != nil {
		t.Fatalf("LoopSweepForTest: %v", err)
	}
	if buffered != 0 || live != 0 {
		t.Errorf("a source whose caller has never fetched claimed %d entries and holds %d (owners now %v): "+
			"they are kept from the sources that are fetching", buffered, live, ownersOf(r))
	}
	if owners := ownersOf(r); len(owners) != 1 {
		t.Errorf("the expired entries changed hands with nobody fetching: %v", owners)
	}
}

// TestTheSweepLoopClaimsOnlyWhileItsCallerFetches is the same through the
// loop itself: rounds every 20ms claim nothing for a caller that is busy, and
// the first Fetch gets a redelivery within a round or two.
func TestTheSweepLoopClaimsOnlyWhileItsCallerFetches(t *testing.T) {
	skipBeforeAtMostSweeps(t)
	r := newRig(t, func(c *rd.Config) { c.ClaimInterval = 20 * time.Millisecond })
	crashed := crashWithAll(t, r, 16)
	if err := crashed.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	busy := openPrefetch(t, r, 1)
	r.srv.Advance(testLease + time.Second)
	time.Sleep(200 * time.Millisecond) // about ten rounds
	if owners := ownersOf(r); len(owners) != 1 {
		t.Fatalf("the expired entries changed hands while nobody was fetching: %v", owners)
	}
	ctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
	defer cancel()
	dst := make([]mq.DriverDelivery, 1)
	if n, err := busy.Fetch(ctx, dst); n != 1 {
		t.Fatalf("Fetch = %d, %v; want a redelivery once the caller fetches", n, err)
	}
	if dst[0].Info.Attempt != 2 {
		t.Errorf("the redelivery reports attempt %d, want 2", dst[0].Info.Attempt)
	}
	if err := busy.Settler().Ack(r.ctx, &dst[0]); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

// TestASweepClaimsNoMoreThanPrefetch is the sweep's claim for a caller that is
// fetching: at most Prefetch less what the source already holds, as the
// specification's SourceConfig.Prefetch says ("how many messages the source
// may hold unclaimed"). It used to be ClaimCount per shard, 128 by default.
func TestASweepClaimsNoMoreThanPrefetch(t *testing.T) {
	skipBeforeAtMostSweeps(t)
	r := newRig(t)
	crashWithAll(t, r, 16)
	src := openPrefetch(t, r, 1)
	fetchNothing(t, r, src)
	r.srv.Advance(testLease + time.Second)
	buffered, live, err := rd.LoopSweepForTest(src)
	if err != nil {
		t.Fatalf("LoopSweepForTest: %v", err)
	}
	if buffered != 1 || live != 1 {
		t.Fatalf("a Prefetch-1 source's sweep claimed %d entries and holds %d, want 1 (owners now %v)",
			buffered, live, ownersOf(r))
	}
	d := fetchOne(t, r.ctx, src)
	if d.Info.Attempt != 2 || !d.Info.Redelivered {
		t.Errorf("the redelivery reports attempt %d (redelivered %v), want 2", d.Info.Attempt, d.Info.Redelivered)
	}
	if err := src.Settler().Ack(r.ctx, &d); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	// Room again, and a caller that fetched since the previous round.
	if buffered, _, err := rd.LoopSweepForTest(src); err != nil || buffered != 1 {
		t.Fatalf("the next round claimed %d, %v, want 1 now that the source has room", buffered, err)
	}
}

// TestARoundWithAFullBufferStillAsksTheServer is a round for a caller that is
// fetching while the source's buffer is full: it holds Prefetch for every
// shard, which a read of a partitioned topic (its COUNT is per shard) and a
// round's claim can leave behind. The round has no room to claim, and it sent
// no command whose failure it reported, so with the server failing every
// command it reported a good round, and a degraded Health went back to Ready
// for that round.
func TestARoundWithAFullBufferStillAsksTheServer(t *testing.T) {
	const shards, prefetch = 2, 2
	r := newRig(t, func(c *rd.Config) { c.Partitions = shards })
	sink, err := r.b.OpenSink(r.ctx, mq.SinkConfig{Topic: testTopic})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	src := openPrefetch(t, r, prefetch)
	for i := range 16 {
		msg := &mq.Message{Topic: testTopic, Key: []byte(strconv.Itoa(i)), Body: []byte(strconv.Itoa(i))}
		if err := sink.Publish(r.ctx, msg, nil); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	// The read takes two from each shard and hands out one, whose handler
	// then dies; a round brings it back into the buffer.
	_ = fetchOne(t, r.ctx, src)
	keys, _ := streams.NewKeys(testTopic, shards)
	pending := func() int {
		return len(r.srv.Pending(keys.Stream(0), testSub)) + len(r.srv.Pending(keys.Stream(1), testSub))
	}
	if n := pending(); n != shards*prefetch {
		t.Fatalf("the read brought %d entries, want %d", n, shards*prefetch)
	}
	r.srv.Advance(testLease + time.Second)
	if claimed, live, err := rd.SweepForTest(r.b, src); err != nil || claimed != 1 || live != shards*prefetch {
		t.Fatalf("SweepForTest = %d claimed, %d held, %v; want the delivery whose handler died back, and the "+
			"buffer full", claimed, live, err)
	}
	loading := errors.New("LOADING Redis is loading the dataset in memory")
	for _, verb := range []string{"XAUTOCLAIM", "XPENDING", "EVALSHA", "XCLAIM"} {
		r.srv.Fail(verb, loading)
	}
	if buffered, _, err := rd.LoopSweepForTest(src); err == nil {
		t.Errorf("a round for a fetching caller holding %d deliveries (Prefetch %d, %d shards) claimed %d and "+
			"reported success while the server refused every command", pending(), prefetch, shards, buffered)
	}
}

// skipBeforeWideSweeps skips a test of how far a round looks for expired
// entries against a root module whose streams consumer looks no further than
// its XAUTOCLAIM: built against v1.1.2, a round with room for few entries
// looks at ten pending rows for each.
func skipBeforeWideSweeps(t *testing.T) {
	t.Helper()
	if v, old := rd.RootModuleBeforeForTest(t, "v1.1.3"); old {
		t.Skipf("this build uses root module %s, whose sweep looks at ten pending rows for each entry it has "+
			"room for", v)
	}
}

// TestARoundFindsAnExpiredEntryBehindManyFreshOnes is a consumer that died
// holding an entry behind 400 that a live consumer keeps fresh, as a runner
// extending the leases of slow handlers does, and a Prefetch-1 source that is
// fetching. Its round claims at most the one entry it has room for, and the
// round's XAUTOCLAIM, whose COUNT that is, looks at ten pending rows: the
// entry came back after 40 rounds (27.8 s against a real server with a 2 s
// deadline), where the documented worst case is AckDeadline and one interval.
func TestARoundFindsAnExpiredEntryBehindManyFreshOnes(t *testing.T) {
	skipBeforeWideSweeps(t)
	const fresh = 400
	r := newRig(t)
	sink, err := r.b.OpenSink(r.ctx, mq.SinkConfig{Topic: testTopic})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	for i := range fresh {
		if err := sink.Publish(r.ctx, &mq.Message{Topic: testTopic, Body: []byte(strconv.Itoa(i))}, nil); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	live := openPrefetch(t, r, fresh)
	held := make([]mq.DriverDelivery, fresh)
	for got := 0; got < fresh; {
		ctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
		n, err := live.Fetch(ctx, held[got:])
		cancel()
		if n == 0 {
			t.Fatalf("the live consumer's Fetch after %d: %v", got, err)
		}
		got += n
	}
	publishBodies(t, r, sink, "lost")
	crashed := openPrefetch(t, r, 1)
	if d := fetchOne(t, r.ctx, crashed); string(d.Message.Body) != "lost" {
		t.Fatalf("the consumer that dies fetched %q", d.Message.Body)
	}
	if err := crashed.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	worker := openPrefetch(t, r, 1)
	fetchNothing(t, r, worker)
	r.srv.Advance(testLease + time.Second)
	extender := live.Settler().(mq.DeadlineExtender)
	for i := range held {
		if err := extender.Extend(r.ctx, &held[i], testLease); err != nil {
			t.Fatalf("Extend: %v", err)
		}
	}
	buffered, _, err := rd.LoopSweepForTest(worker)
	if err != nil {
		t.Fatalf("LoopSweepForTest: %v", err)
	}
	if buffered != 1 {
		t.Fatalf("a Prefetch-1 source's round claimed %d entries, want the one whose consumer died, behind %d "+
			"fresh rows: its XAUTOCLAIM looks at ten", buffered, fresh)
	}
	d := fetchOne(t, r.ctx, worker)
	if string(d.Message.Body) != "lost" || d.Info.Attempt != 2 {
		t.Errorf("the redelivery is %q as attempt %d, want \"lost\" as attempt 2", d.Message.Body, d.Info.Attempt)
	}
	if err := worker.Settler().Ack(r.ctx, &d); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

// TestARoundOnAPartitionedTopicClaimsUnderABacklog is a nacked message on a
// partitioned topic with a backlog behind it. A read takes up to Prefetch
// from each shard, so under a backlog the buffer holds more than Prefetch
// until the fetch before the next read, and a round's room was Prefetch less
// everything buffered: it claimed only in the moment between that fetch and
// the read, about one round in as many as there are shards, and the nacked
// message came back after several sweep intervals (4.3 s to 27.3 s against a
// real server with 16 shards and a 2 s deadline, where 2.4 s is the norm).
func TestARoundOnAPartitionedTopicClaimsUnderABacklog(t *testing.T) {
	const shards, prefetch = 4, 2
	r := newRig(t, func(c *rd.Config) { c.Partitions = shards })
	sink, err := r.b.OpenSink(r.ctx, mq.SinkConfig{Topic: testTopic})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	src := openPrefetch(t, r, prefetch)
	publish := func(key, body string) {
		t.Helper()
		if err := sink.Publish(r.ctx, &mq.Message{Topic: testTopic, Key: []byte(key), Body: []byte(body)}, nil); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	publish("victim", "victim")
	victim := fetchOne(t, r.ctx, src)
	if err := src.Settler().Nack(r.ctx, &victim, mq.NackOptions{}); err != nil {
		t.Fatalf("Nack: %v", err)
	}
	for i := range 16 * shards {
		publish(strconv.Itoa(i), "backlog")
	}
	dst := make([]mq.DriverDelivery, prefetch)
	ctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
	n, err := src.Fetch(ctx, dst)
	cancel()
	if n != prefetch {
		t.Fatalf("Fetch = %d, %v", n, err)
	}
	for i := range n {
		if err := src.Settler().Ack(r.ctx, &dst[i]); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	keys, _ := streams.NewKeys(testTopic, shards)
	buffered := -1 // the nacked message is pending too
	for i := range shards {
		buffered += len(r.srv.Pending(keys.Stream(i), testSub))
	}
	if buffered <= prefetch {
		t.Fatalf("the read left %d in the buffer, no more than Prefetch %d, so the test proves nothing", buffered, prefetch)
	}
	r.srv.Advance(testLease + time.Second)
	claimed, _, err := rd.LoopSweepForTest(src)
	if err != nil {
		t.Fatalf("LoopSweepForTest: %v", err)
	}
	if claimed != 1 {
		t.Fatalf("a round for a caller that is fetching, its buffer holding %d from a read of %d shards "+
			"(Prefetch %d), claimed %d entries, want the nacked one", buffered, shards, prefetch, claimed)
	}
	all := make([]mq.DriverDelivery, 2*shards*prefetch)
	ctx, cancel = context.WithTimeout(r.ctx, 2*time.Second)
	n, err = src.Fetch(ctx, all)
	cancel()
	for _, d := range all[:n] {
		if string(d.Message.Body) == "victim" {
			if d.Info.Attempt != 2 {
				t.Errorf("the nacked message came back as attempt %d, want 2", d.Info.Attempt)
			}
			return
		}
	}
	t.Errorf("the buffer handed out %d deliveries (%v) and not the nacked message", n, err)
}

// TestAFetchNearItsDeadlineDoesNotReadAgainForEachSettlement is an idle
// Fetch in the last 150ms of its deadline while its caller settles the
// previous batch. Such a Fetch reads once and then waits for the sweep, its
// context or Close, but every Ack, Nack and Extend woke it as if a Stop hold
// might have lifted, and it read again: 41 reads for 40 settlements.
func TestAFetchNearItsDeadlineDoesNotReadAgainForEachSettlement(t *testing.T) {
	srv := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
	log := &readLog{Server: srv}
	r := newRecordingRig(t, log, srv)
	src := openPrefetch(t, r, 64)
	sink, err := r.b.OpenSink(r.ctx, mq.SinkConfig{Topic: testTopic})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	const n = 40
	for i := range n {
		if err := sink.Publish(r.ctx, &mq.Message{Topic: testTopic, Body: []byte(strconv.Itoa(i))}, nil); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	held := make([]mq.DriverDelivery, n)
	ctx, cancel := context.WithTimeout(r.ctx, time.Second)
	got, err := src.Fetch(ctx, held)
	cancel()
	if got != n {
		t.Fatalf("Fetch = %d, %v", got, err)
	}
	// The caller settles that batch, one every 3ms, while its next Fetch,
	// with 140ms of deadline, finds nothing.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range held {
			_ = src.Settler().Ack(r.ctx, &held[i])
			time.Sleep(3 * time.Millisecond)
		}
	}()
	before := len(log.logged())
	ctx, cancel = context.WithTimeout(r.ctx, 140*time.Millisecond)
	defer cancel()
	k, _ := src.Fetch(ctx, make([]mq.DriverDelivery, 1))
	reads := len(log.logged()) - before
	<-done
	if k != 0 {
		t.Fatalf("an idle Fetch returned %d", k)
	}
	// One read, and one more for a sweep round that may have nudged it.
	if reads > 2 {
		t.Errorf("a Fetch with a 140ms deadline sent %d reads while %d settlements were made: each woke it",
			reads, n)
	}
}

// TestAWaitingRedeliveryIsNotClaimedAgain is a redelivery that waits in the
// buffer while its caller fetches something else, then while it is busy. A
// sweep round used to claim it again each deadline it waited, so it reached
// its handler counted as several attempts no handler made.
func TestAWaitingRedeliveryIsNotClaimedAgain(t *testing.T) {
	skipBeforeAtMostSweeps(t)
	r := newRig(t)
	sink, src := r.openPair(t)
	publishBodies(t, r, sink, "a", "b")
	dst := make([]mq.DriverDelivery, 2)
	ctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
	n, err := src.Fetch(ctx, dst)
	cancel()
	if n != 2 {
		t.Fatalf("Fetch = %d, %v", n, err)
	}
	// Both handlers die, and the sweep brings both back into the buffer.
	r.srv.Advance(testLease + time.Second)
	if buffered, _, err := rd.SweepForTest(r.b, src); err != nil || buffered != 2 {
		t.Fatalf("SweepForTest = %d, %v; want both redeliveries", buffered, err)
	}
	// The caller takes one and is then busy for three deadlines; a round runs
	// in each, the first of them right after the caller fetched.
	first := fetchOne(t, r.ctx, src)
	if err := src.Settler().Ack(r.ctx, &first); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	for range 3 {
		r.srv.Advance(testLease + time.Second)
		if _, _, err := rd.LoopSweepForTest(src); err != nil {
			t.Fatalf("LoopSweepForTest: %v", err)
		}
	}
	second := fetchOne(t, r.ctx, src)
	if second.Info.Attempt != 2 {
		t.Errorf("a message delivered once, to a handler that died, reached its second handler as attempt %d, "+
			"want 2: the sweep claimed it again while it waited in the buffer", second.Info.Attempt)
	}
	if left := second.Info.LeaseExpires.Sub(r.srv.Now()); left < testLease-time.Second {
		t.Errorf("the delivery that waited reached its handler with %v of its lease left, want about %v", left, testLease)
	}
	if err := src.Settler().Ack(r.ctx, &second); err != nil {
		t.Fatalf("Ack of the delivery that waited: %v", err)
	}
}

// TestAWaitingDeliveryAnotherConsumerTookIsNotHandedOut is a source whose
// caller stopped fetching with a redelivery still in its buffer, which
// another source's sweep then claims and delivers. The first source used to
// hand out its copy when its caller came back, so a second handler ran the
// message under a lease that had run out, and its settlement was refused.
func TestAWaitingDeliveryAnotherConsumerTookIsNotHandedOut(t *testing.T) {
	r := newRig(t)
	sink, slow := r.openPair(t)
	publishBodies(t, r, sink, "a", "b")
	dst := make([]mq.DriverDelivery, 2)
	ctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
	n, err := slow.Fetch(ctx, dst)
	cancel()
	if n != 2 {
		t.Fatalf("Fetch = %d, %v", n, err)
	}
	r.srv.Advance(testLease + time.Second)
	if buffered, _, err := rd.SweepForTest(r.b, slow); err != nil || buffered != 2 {
		t.Fatalf("SweepForTest = %d, %v; want both redeliveries", buffered, err)
	}
	first := fetchOne(t, r.ctx, slow)
	if err := slow.Settler().Ack(r.ctx, &first); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	// The slow source's caller is busy now. Another source is fetching, and
	// its sweep takes what the slow one holds once it has waited a deadline.
	other := openPrefetch(t, r, 16)
	r.srv.Advance(testLease + time.Second)
	fetchNothing(t, r, other)
	if buffered, _, err := rd.SweepForTest(r.b, other); err != nil || buffered != 1 {
		t.Fatalf("the fetching source's sweep claimed %d, %v; want the delivery the busy source holds", buffered, err)
	}
	taken := fetchOne(t, r.ctx, other)
	ctx, cancel = context.WithTimeout(r.ctx, 200*time.Millisecond)
	defer cancel()
	got := make([]mq.DriverDelivery, 1)
	if n, _ := slow.Fetch(ctx, got); n != 0 {
		err := slow.Settler().Ack(r.ctx, &got[0])
		t.Errorf("the busy source handed out %q, which the other source had claimed and delivered as attempt %d; "+
			"its settlement: %v", got[0].Message.Body, taken.Info.Attempt, err)
	}
	if err := other.Settler().Ack(r.ctx, &taken); err != nil {
		t.Fatalf("Ack on the source that took it: %v", err)
	}
}

// TestARedeliveryDoesNotWaitOutAParkedRead is a redelivery the sweep makes
// while the source's Fetch is parked in XREADGROUP. It waits in the buffer
// until the read returns, and the read used to block for the whole
// Config.Block: 5 s by default, longer than the sweep interval whenever the
// deadline is under 15 s, and with a deadline shorter than the block the
// sweep claimed the waiting entry again, counting an attempt each time.
func TestARedeliveryDoesNotWaitOutAParkedRead(t *testing.T) {
	const block = 3 * time.Second
	r := newRig(t, func(c *rd.Config) {
		c.Block = block
		c.ClaimInterval = 50 * time.Millisecond
	})
	sink, src := r.openPair(t)
	publishBodies(t, r, sink, "m")
	_ = fetchOne(t, r.ctx, src) // its handler dies
	r.srv.Advance(testLease + time.Second)
	start := time.Now()
	ctx, cancel := context.WithTimeout(r.ctx, 2*block)
	defer cancel()
	dst := make([]mq.DriverDelivery, 1)
	n, err := src.Fetch(ctx, dst)
	took := time.Since(start)
	if n != 1 {
		t.Fatalf("Fetch = %d, %v", n, err)
	}
	if took >= block/2 {
		t.Errorf("the redelivery took %v to reach the caller, with a sweep every 50ms: it waited for the "+
			"read parked in XREADGROUP BLOCK %v", took.Round(time.Millisecond), block)
	}
	if dst[0].Info.Attempt != 2 {
		t.Errorf("the redelivery reports attempt %d, want 2", dst[0].Info.Attempt)
	}
}

// readLog is a commander over the fake that keeps every XREADGROUP it was
// handed, with how much of its context was left when it was and what the
// server answered.
type readLog struct {
	*fakestreams.Server

	mu    sync.Mutex
	reads []loggedRead
}

type loggedRead struct {
	cmd  streams.Cmd
	left time.Duration
	err  error
}

func (l *readLog) Do(ctx context.Context, c streams.Cmd) (streams.Value, error) {
	if c.Name() != "XREADGROUP" {
		return l.Server.Do(ctx, c)
	}
	var left time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		left = time.Until(deadline)
	}
	v, err := l.Server.Do(ctx, c)
	l.mu.Lock()
	l.reads = append(l.reads, loggedRead{cmd: c, left: left, err: err})
	l.mu.Unlock()
	return v, err
}

func (l *readLog) logged() []loggedRead {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]loggedRead(nil), l.reads...)
}

// blockOf is a read's BLOCK argument, or "" when it polls.
func blockOf(c streams.Cmd) string {
	for i, tok := range c.Tokens {
		if tok == "BLOCK" && i+1 < len(c.Tokens) {
			return c.Tokens[i+1]
		}
	}
	return ""
}

// TestAFetchDeadlineInsideTheBlockEndsTheReadFirst is a Fetch whose context
// ends before Config.Block would. Its read used to block for the whole
// Config.Block, so the client gave up on a read the server still held: both
// clients close the connection such a read waited on, so every short pull
// cost a dial, and whatever the server handed the read in its last moment
// was pending to this consumer and never delivered until the sweep claimed it
// a deadline later, as attempt 2. The read now asks the server to give up
// first, and the server's empty answer is what ends it.
func TestAFetchDeadlineInsideTheBlockEndsTheReadFirst(t *testing.T) {
	// Serial: the Fetch may end at most 100ms late.
	if v, old := rd.RootModuleBeforeForTest(t, "v1.1.2"); old {
		t.Skipf("this build uses root module %s, whose streams consumer reads with the whole block", v)
	}
	srv := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
	log := &readLog{Server: srv}
	r := newRecordingRig(t, log, srv)
	src := openPrefetch(t, r, 4)
	const wait = time.Second
	ctx, cancel := context.WithTimeout(r.ctx, wait)
	defer cancel()
	start := time.Now()
	n, err := src.Fetch(ctx, make([]mq.DriverDelivery, 4))
	took := time.Since(start)
	if n != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Fetch on an idle subscription = %d, %v; want its deadline", n, err)
	}
	if took > wait+100*time.Millisecond {
		t.Errorf("Fetch returned %v after a deadline of %v", took.Round(time.Millisecond), wait)
	}
	reads := log.logged()
	if len(reads) == 0 {
		t.Fatal("Fetch sent no XREADGROUP")
	}
	if reads[0].err != nil {
		t.Errorf("the read under a %v deadline (BLOCK %q, Config.Block %v) ended with %v: the client gave up on "+
			"it while the server held it", wait, blockOf(reads[0].cmd), rd.DefaultBlock, reads[0].err)
	}
	for i, read := range reads {
		ms, _ := strconv.Atoi(blockOf(read.cmd))
		if block := time.Duration(ms) * time.Millisecond; block >= read.left {
			t.Errorf("read %d of %d sent BLOCK %v with %v of its context left", i+1, len(reads), block, read.left)
		}
	}
	// A read ends 150ms before the deadline, so a Fetch that read again until
	// its deadline would poll the server in a loop for those 150ms. It waits
	// them out instead.
	if len(reads) > 4 {
		t.Errorf("a Fetch under a %v deadline sent %d reads, want a few: it polled the server until its deadline",
			wait, len(reads))
	}
}

// TestShortFetchesKeepTheirConnection is what a Fetch whose deadline ended
// inside the block cost on the wire. rueidis closes the connection of a
// blocking command its context ended rather than reuse it with the server's
// answer still to come, so every idle pull with a deadline shorter than
// Config.Block dialled again, and over TLS shook hands again.
func TestShortFetchesKeepTheirConnection(t *testing.T) {
	// Serial: each read has to end just inside a 200ms deadline.
	if v, old := rd.RootModuleBeforeForTest(t, "v1.1.2"); old {
		t.Skipf("this build uses root module %s, whose streams consumer reads with the whole block", v)
	}
	fake := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
	srv, err := respsrv.Serve(fake, respsrv.Options{Version: "7.4.2"})
	if err != nil {
		t.Fatalf("respsrv.Serve: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	var dials atomic.Int32
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress:  []string{srv.Addr()},
		DisableCache: true,
		DialCtxFn: func(ctx context.Context, addr string, d *net.Dialer, _ *tls.Config) (net.Conn, error) {
			dials.Add(1)
			return d.DialContext(ctx, "tcp", addr)
		},
	})
	if err != nil {
		t.Fatalf("rueidis.NewClient: %v", err)
	}
	cmder, err := rd.NewCommander(client)
	if err != nil {
		client.Close()
		t.Fatalf("NewCommander: %v", err)
	}
	b, err := rd.BackendWithCommander(context.Background(), cmder, driverkit.ClientOwned, rd.Config{AutoCreate: true})
	if err != nil {
		_ = cmder.Close()
		t.Fatalf("BackendWithCommander: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	src, err := b.OpenSource(context.Background(), mq.SourceConfig{
		Topic: testTopic, Subscription: testSub, Prefetch: 4, Start: mq.StartEarliest(),
	})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })
	fetch := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		if n, err := src.Fetch(ctx, make([]mq.DriverDelivery, 4)); n != 0 || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("an idle Fetch = %d, %v; want its deadline", n, err)
		}
	}
	fetch() // the first takes a connection for blocking reads
	before := dials.Load()
	const fetches = 10
	for range fetches {
		fetch()
	}
	if n := dials.Load() - before; n >= fetches/2 {
		t.Errorf("%d idle Fetches with a 200ms deadline (Config.Block %v) dialled %d new connections", fetches, rd.DefaultBlock, n)
	}
}

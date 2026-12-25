package kafkago

import (
	"maps"
	"sync"
	"testing"
	"time"

	kgo "github.com/segmentio/kafka-go"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit/offset"
)

// A record the reader queued from the old log before it rewound must not
// reach the re-based tracker. Absorbed after the re-base, its offset, which is
// the old log's, moved the tracker past the new log's first records, and
// those were then refused as out of order and dropped.
func TestRewindDiscardsTheOldLogsQueuedRecords(t *testing.T) {
	tr, err := offset.New(offset.MapScan, offset.Config{Window: 64})
	if err != nil {
		t.Fatal(err)
	}
	for off := range int64(5) {
		if err := tr.Track(tr.Gen(), off); err != nil {
			t.Fatal(err)
		}
		tr.Complete(tr.Gen(), off)
	}
	p := &partState{partition: 0, tr: tr, committed: 5, firstAt: map[int64]time.Time{}}
	s := &source{b: &Backend{}, topic: "t", parts: map[int]*partState{0: p}, order: []*partState{p}, gens: 1, startAt: map[int]int64{}, owed: map[int]int64{}}
	s.cond = sync.NewCond(&s.mu)

	rewinds := s.rewind(0, 0)
	dst := make([]mq.DriverDelivery, 2)
	n, err := s.absorb(fetched{msg: &kgo.Message{Partition: 0, Offset: 5}, gen: 1}, dst, 0)
	if err != nil || n != 0 {
		t.Fatalf("absorb of a record queued from the old log = (%d, %v), want (0, nil)", n, err)
	}
	n, err = s.absorb(fetched{msg: &kgo.Message{Partition: 0, Offset: 0}, gen: 1, rewinds: rewinds}, dst, n)
	if err != nil || n != 1 {
		t.Fatalf("absorb of the new log's first record = (%d, %v), want (1, nil)", n, err)
	}
	if got := dst[0].Info.Offset; got != 0 {
		t.Fatalf("the delivery is offset %d, want 0", got)
	}
}

// A commit whose boundary was read before the reader rewound the partition
// must not be sent after it. The commit loop reads the boundary and then
// sends it, and a rewind in between left it sending an offset of the old
// log: the group's position then sat past the new log's first records, and
// a member that took the partition skipped every one of them it had not
// settled.
func TestABoundaryReadBeforeARewindIsNotCommitted(t *testing.T) {
	tr, err := offset.New(offset.MapScan, offset.Config{Window: 64})
	if err != nil {
		t.Fatal(err)
	}
	for off := range int64(5) {
		if err := tr.Track(tr.Gen(), off); err != nil {
			t.Fatal(err)
		}
		tr.Complete(tr.Gen(), off)
	}
	p := &partState{partition: 0, tr: tr, committed: 0, dirty: true, firstAt: map[int64]time.Time{}}
	s := &source{b: &Backend{}, topic: "t", parts: map[int]*partState{0: p}, order: []*partState{p}, gens: 1, startAt: map[int]int64{}, owed: map[int]int64{}}
	s.cond = sync.NewCond(&s.mu)

	// The commit loop's first half: the boundary is 5, and not yet sent.
	offsets := s.pendingCommits(nil)
	if got := offsets["t"][0]; got != 5 {
		t.Fatalf("the boundary read is %d, want 5", got)
	}
	s.rewind(0, 0)
	// The second half. The generation is a zero value, so a boundary that
	// reached it would fail the call: nothing may be sent at all.
	sent := func() (sent bool) {
		defer func() {
			if recover() != nil {
				sent = true
			}
		}()
		_ = s.commit(&kgo.Generation{}, offsets)
		return false
	}()
	if sent {
		t.Fatal("the old log's boundary was sent after the rewind")
	}
}

// TestARewindOwesTheNewLogsStart: the start a source keeps for a partition, and
// the position the group has for it, are offsets of a log that a rewind leaves.
// The new log's start replaces them and is owed to the group, whether or not
// the old one had been committed: the group has lost its position with the old
// topic, or has one that means nothing in the new.
func TestARewindOwesTheNewLogsStart(t *testing.T) {
	s := &source{
		b: &Backend{}, topic: "t", gens: 1, parts: map[int]*partState{},
		startAt: map[int]int64{0: 50, 1: 70}, owed: map[int]int64{0: 50},
	}
	s.cond = sync.NewCond(&s.mu)
	s.rewind(0, 0)
	s.rewind(1, 3)
	want := map[int]int64{0: 0, 1: 3}
	if !maps.Equal(s.startAt, want) {
		t.Errorf("the starts after the rewinds are %v, want the new log's, %v", s.startAt, want)
	}
	if got := s.pendingCommits(nil)["t"]; !maps.Equal(got, want) {
		t.Errorf("the starts still to commit are %v, want %v", got, want)
	}
}

// TestACommitAnsweredAfterARewindIsOfTheOldLog: the reader can leave the log a
// commit is of while the commit is on its way. Its answer says nothing of the
// new log, whose start is still owed. Taken for it, the group's position stayed
// at the old log's offset, and the partition's next owner skipped the new log's
// records below it.
func TestACommitAnsweredAfterARewindIsOfTheOldLog(t *testing.T) {
	t.Parallel()
	const topic = "in-flight"
	cl, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	group, err := kgo.NewConsumerGroup(kgo.ConsumerGroupConfig{ID: "g", Brokers: cl.ListenAddrs(), Topics: []string{topic}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = group.Close() }()
	gen, err := group.Next(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	tr, err := offset.New(offset.MapScan, offset.Config{Base: 5, Window: 64})
	if err != nil {
		t.Fatal(err)
	}
	p := &partState{partition: 0, tr: tr, firstAt: map[int64]time.Time{}}
	s := &source{
		b: &Backend{errs: newErrorMapper()}, topic: topic, groupID: "g", gens: 1,
		parts: map[int]*partState{0: p}, order: []*partState{p},
		startAt: map[int]int64{0: 5}, owed: map[int]int64{0: 5},
	}
	s.cond = sync.NewCond(&s.mu)
	cl.ControlKey(int16(kmsg.OffsetCommit), func(kmsg.Request) (kmsg.Response, error, bool) {
		s.rewind(0, 0)
		return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
	})
	if err := s.commit(gen, s.pendingCommits(nil)); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if at := cl.GroupInfo("g").Commits[topic][0].Offset; at != 5 {
		t.Fatalf("the commit left the group at offset %d, want the old log's, 5, so the test proves nothing", at)
	}
	if got, want := s.pendingCommits(nil)[topic], map[int]int64{0: 0}; !maps.Equal(got, want) {
		t.Errorf("left to commit after the answer: %v, want the new log's start, %v", got, want)
	}
}

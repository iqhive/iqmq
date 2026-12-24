package kafkago

import (
	"context"
	"errors"
	"time"

	kgo "github.com/segmentio/kafka-go"

	mq "github.com/iqhive/iqmq"
)

// A consumer group's partitions are assigned by one of its members, the
// leader, out of what a broker tells the leader of every topic the group
// consumes. A topic that does not exist yet is assigned to nobody, and nothing
// assigns again before the group's next rebalance, which a stable group never
// has. So the leader looks for the topic, and has the group assign again once
// it is there ([source.holdGeneration]).
//
// kafka-go's own watcher ([kgo.ConsumerGroupConfig].WatchPartitionChanges) is
// not used, for that or for a topic that grows. It ends the generation at once
// when its topic is missing, so the group rebalanced over and over, more than
// 100 times a second on Kafka 4.3.1, and once it takes its first count after the
// topic has appeared it sees no change to act on. It also watches in every
// member, for that member's topic, and the coordinator answers a member other
// than the leader that rejoins unchanged with the assignment it had.

// assignor is the balancer a source offers its group, and what it assigns with
// when the group makes it the leader.
type assignor struct {
	kgo.GroupBalancer
	s *source
}

// AssignGroups assigns the partitions kafka-go read, and those the client's own
// metadata holds beside them. One missing topic fails kafka-go's read of every
// topic, so the consumers of the group's other topics were assigned nothing
// either, for as long as the group was stable.
//
// How many partitions each topic was assigned from is kept for the generation
// ([source.holdGeneration]). That is never fewer than the client's metadata
// holds, so a partition the leader finds there later is news to the group.
func (a assignor) AssignGroups(members []kgo.GroupMember, partitions []kgo.Partition) kgo.GroupMemberAssignments {
	ctx, cancel := a.s.b.bound(a.s.ctx)
	defer cancel()
	from := map[string]int{}
	for _, m := range members {
		for _, topic := range m.Topics {
			from[topic] = 0
		}
	}
	for i := range partitions {
		from[partitions[i].Topic]++
	}
	for topic, n := range from {
		// A topic that cannot be read is left as kafka-go read it. Kafka
		// numbers a topic's partitions from zero.
		held, _ := a.s.b.partitionsOf(ctx, topic)
		for id := n; id < len(held); id++ {
			partitions = append(partitions, kgo.Partition{Topic: topic, ID: id})
		}
		from[topic] = max(n, len(held))
	}
	a.s.mu.Lock()
	a.s.assignedFrom = from
	a.s.mu.Unlock()
	return a.GroupBalancer.AssignGroups(members, partitions)
}

// holdGeneration waits for a generation to end. In the group's leader it also
// returns once a topic holds more partitions than it was assigned from: one
// that did not exist then, or, with [Config.WatchPartitionChanges], one that
// has grown. That ends the generation, and the coordinator has the whole group
// assign again when its leader rejoins, for whichever member consumes the
// topic.
//
// Any member returns once its own topic, missing when the generation began, is
// there. It has no partition to give up. A member other than the leader joins
// the same generation again, which is how its health learns of the topic
// ([source.lookForTopic]): a leader that saw the topic first may have assigned
// this member none of it.
func (s *source) holdGeneration(ctx context.Context) {
	from := map[string]int{}
	s.mu.Lock()
	for topic, n := range s.assignedFrom {
		if n == 0 || s.b.cfg.WatchPartitionChanges {
			from[topic] = n
		}
	}
	s.assignedFrom = nil
	s.mu.Unlock()
	if s.topicPath.failing.Load() {
		from[s.topic] = 0
	}
	if len(from) == 0 {
		<-ctx.Done()
		return
	}
	look := time.NewTicker(s.b.cfg.lookEvery(from))
	defer look.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-look.C:
			if s.b.outgrown(ctx, from) {
				return
			}
		}
	}
}

// lookEvery is how often the leader looks at the client's metadata. For a
// missing topic it is as often as the transport reads the metadata again,
// within bounds, and a look is answered from the transport's cache.
func (c Config) lookEvery(from map[string]int) time.Duration {
	for _, n := range from {
		if n == 0 {
			return min(max(c.MetadataTTL, 100*time.Millisecond), 5*time.Second)
		}
	}
	return c.PartitionWatchInterval
}

// outgrown reports whether a topic holds more partitions than from has for it.
// One that cannot be read is looked at again.
func (b *Backend) outgrown(ctx context.Context, from map[string]int) bool {
	for topic, n := range from {
		if held, _ := b.partitionsOf(ctx, topic); len(held) > n {
			return true
		}
	}
	return false
}

// lookForTopic says through health whether the source's topic is missing, when
// a generation assigned the source none of it. One that is there has its
// partitions with other members of the group.
//
// The failure stands until a later generation finds the topic there, not until
// the topic appears: this one was assigned without it.
func (s *source) lookForTopic(ctx context.Context) {
	held, err := s.b.partitionsOf(ctx, s.topic)
	if len(held) > 0 {
		s.b.recovered(&s.topicPath)
		return
	}
	if err != nil || s.topicPath.failing.Load() {
		return // Nothing new is known of the topic, so what was said of it stands.
	}
	actx, cancel := s.b.bound(ctx)
	defer cancel()
	if errors.Is(s.b.askForTopic(actx, s.topic), kgo.UnknownTopicOrPartition) {
		s.topicMissing()
	}
}

// topicMissing reports that the source's topic does not exist, naming the topic
// and not the subscription, which is not what is missing
// ([github.com/iqhive/iqmq.IsTopicNotFound]). Whatever the topic holds once it
// appears is newer, so every start read from the log it had before, if it had
// one, is dropped ([source.startLocked]).
func (s *source) topicMissing() {
	s.mu.Lock()
	s.held, s.startAt = 0, map[int]int64{}
	s.mu.Unlock()
	s.b.failed(&s.topicPath, s.b.errs.Map(mq.OpOpen, TopicOf(s.prefix, s.topic), "", kgo.UnknownTopicOrPartition))
}

package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	mq "github.com/iqhive/iqmq"
)

// The rebalance callbacks are the hardest thing this driver does, and the
// order of operations in [source.onRevoked] is the whole for Kafka.
//
// A rebalance can take a partition away while a handler still holds a delivery
// from it. From that moment two processes believe they own the same record, and
// exactly one of them may acknowledge it. The sequence that keeps that true:
//
//  1. STOP DISPATCH for the revoked partitions, so nothing more of them is
//     handed out and nothing held is redelivered.
//  2. WAIT, BOUNDED, for their in-flight deliveries to settle. Bounded
//     because the coordinator is waiting: a callback that overruns the group's
//     rebalance timeout takes the member out of the group, which turns a
//     rebalance into an outage.
//  3. COMMIT the safe boundary SYNCHRONOUSLY. The safe boundary is the
//     tracker's watermark and not the highest offset seen: every offset below
//     the watermark has completed, and committing anything higher would tell
//     the member that takes the partition to skip records this one never
//     finished.
//  4. INVALIDATE the generation. Every delivery handed out before now is
//     stale, so a settlement that arrives afterwards reports ErrLeaseLost
//     rather than acknowledging a record the new owner is processing.
//
// Step 4 is what the tracker's generation is for, and it is why a partition's
// state is kept for the life of the source rather than deleted on revoke: a
// generation that restarted at one would make an old handle match a new
// assignment.
//
// [source.onLost] is the same sequence without step 3. A lost partition is one
// the coordinator has already taken away — the session expired, the member was
// fenced — and a commit for it either fails or overwrites the position of the
// member that now owns it. So the boundary is NOT committed, which means the
// records completed since the last commit are redelivered: that is the
// at-least-once window opening, it is reported through
// [Backend.LostPartitions], and it is the honest outcome rather than a
// dangerous commit.

// onAssigned records a new assignment.
//
// It creates no tracker: a partition's tracking window is based at the offset
// of its first record, which is the only number that is certainly the offset
// the broker is delivering from. Nor does it know which of the partitions this
// source owes the group a start for ([source.owed]): franz-go reads their
// committed positions next, and hands them to [source.adjustStart].
//
// A consumer left with no partition owes no start, and what its open could not
// read or commit is no failure of its: the members that have the partitions owe
// theirs. Whether the topic has any is asked ([source.checkTopic]).
func (s *source) onAssigned(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
	<-s.ready
	s.mu.Lock()
	first := s.holds == nil
	if first {
		s.holds = map[int32]bool{}
	}
	for topic, parts := range assigned {
		for _, partition := range parts {
			s.holds[partition], s.unplaced[partition] = true, true
			if p := s.parts[tp{topic, partition}]; p != nil {
				// The partition is back. Its state is kept so that its
				// generation keeps rising, and the re-base happens when
				// the first record arrives and says where the broker is
				// delivering from.
				p.stale = true
			}
		}
	}
	idle := len(s.holds) == 0
	if s.looking != nil {
		s.looking()
		s.looking = nil
	}
	if idle && !s.closed {
		s.lookLocked() //nolint:contextcheck // the look outlives the callback, and Close ends it
	}
	s.mu.Unlock()
	if !idle {
		s.b.recovered(&s.topicPath)
		return
	}
	if first {
		s.b.recovered(&s.commitPath)
	}
}

// lookLocked starts [source.checkTopic] for the assignment that has left the
// source with no partition.
func (s *source) lookLocked() {
	ctx, cancel := s.b.bound(s.ctx)
	s.looking = cancel
	s.wg.Go(func() {
		defer cancel()
		s.checkTopic(ctx)
	})
}

// checkTopic says through health whether the source's topic is missing, when
// the group has left the source with none of it. A topic that is there has its
// partitions with other members of the group. One that was deleted has none for
// the leader to assign, and no fetch of this source's fails for it.
//
// The failure stands until the group assigns again with the topic there, and
// not until the topic is back, because nobody is assigned it before. Whatever
// it holds by then is newer than any start read from the log it had.
//
// It runs beside the assignment's callback and not in it, because the group
// waits for the callback: a broker that took its time over the question held
// every partition up for as long. ctx ends when the group assigns again, or the
// source closes, and an answer that comes later is of no use.
func (s *source) checkTopic(ctx context.Context) {
	err := s.b.lookForTopic(ctx, s.topic)
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case ctx.Err() != nil:
	case err == nil:
		s.b.recovered(&s.topicPath)
	case errors.Is(err, kerr.UnknownTopicOrPartition):
		s.held, s.startAt = 0, map[int32]kgo.EpochOffset{}
		s.b.failed(&s.topicPath, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, s.topic), "", err))
	}
}

// onRevoked is the sequence: stop, wait, commit, invalidate.
func (s *source) onRevoked(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
	s.handleRevocation(ctx, revoked, true)
}

// onLost is the same sequence without the commit.
func (s *source) onLost(ctx context.Context, _ *kgo.Client, lost map[string][]int32) {
	n := 0
	for _, parts := range lost {
		n += len(parts)
	}
	s.b.lost.Add(uint64(n))
	s.handleRevocation(ctx, lost, false)
}

// handleRevocation performs the sequence for one set of partitions.
func (s *source) handleRevocation(ctx context.Context, set map[string][]int32, mayCommit bool) {
	only := make(map[tp]bool, len(set))
	for topic, parts := range set {
		for _, partition := range parts {
			only[tp{topic, partition}] = true
		}
	}
	if len(only) == 0 {
		return
	}
	s.b.rebalances.Add(uint64(len(only)))

	// (1) Stop dispatch. Nothing more of these partitions is handed out,
	// and the redeliveries they were holding are dropped: the records
	// belong to whoever takes the partition next, and holding them here
	// would be this process redelivering a record another member owns.
	s.mu.Lock()
	held := 0
	for key := range only {
		delete(s.holds, key.partition)
		// Whether it can be fetched is its next owner's to report.
		delete(s.unfetched, key)
		p := s.parts[key]
		if p == nil {
			continue
		}
		// A revoked partition's deliveries are still settled during the
		// wait; a lost one's are not, because it is already somebody
		// else's and there is no commit for a settlement to reach.
		p.stale, p.draining = true, mayCommit
		held += len(p.held)
		p.held, p.backlog = nil, nil
	}
	if !mayCommit {
		s.dropStartsLocked(only)
	}
	s.mu.Unlock()

	// (2) Wait, bounded, for the in-flight deliveries to settle. On a
	// revoke they are still settled while it waits: refusing them would
	// leave nothing to wait for, and would leave the commit without records
	// that finished. A lost partition's ARE refused, so nothing would ever
	// end its wait but RevokeWait, and there is nothing for it to wait for.
	settled := true
	if mayCommit {
		settled = s.waitInflight(ctx, only)
	}

	// (3) Commit the safe boundary, synchronously, with every start still
	// owed. It is the handover's own commit, which [source.stillAheadLocked]
	// still sends for the partitions lastBoundary has just disowned.
	if mayCommit {
		cctx, cancel := s.revokeCtx(ctx)
		s.oweUnplaced(cctx, only)
		if offsets := s.lastBoundary(only); len(offsets) > 0 {
			if err := s.commit(cctx, offsets, true); err != nil {
				// The commit is the last chance to narrow the
				// at-least-once window for these partitions, so a
				// failure is worth reporting even though there is
				// nothing to do about it: the records are redelivered.
				s.b.failed(&s.commitPath, err)
			}
		}
		cancel()
	}

	// (4) Invalidate. Every handle from before this moment is stale, and a
	// start still owed is the next owner's to resolve.
	s.mu.Lock()
	s.dropStartsLocked(only)
	for key := range only {
		p := s.parts[key]
		if p == nil {
			continue
		}
		p.tr.Reset(p.tr.Watermark())
		p.draining = false
		p.inflight = 0
		p.dirty = false
		clear(p.firstAt)
		if p.paused {
			// The pause is the client's own state and franz-go keeps it
			// per topic partition, so a partition paused when it was
			// revoked would come back paused and never be fetched
			// again.
			p.paused = false
			s.toFlush = append(s.toFlush, p.tp)
		}
	}
	s.signalReleased()
	s.mu.Unlock()
	s.flushPauses()
	if !settled {
		s.b.failed(&s.commitPath, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, s.topic), s.group, errRevokeTimeout))
	}
	_ = held
}

// oweUnplaced settles, for the partitions in only that are handed back before
// franz-go had their committed positions, which of them the group has no
// position on, so that the revocation's commit carries their starts. A
// consumer that closes the moment it is assigned a partition is the one that
// gets here. It would otherwise leave no position on it, with nothing to say
// so.
func (s *source) oweUnplaced(ctx context.Context, only map[tp]bool) {
	var ask []int32
	s.mu.Lock()
	for key := range only {
		if _, known := s.startLocked(key.partition); known && s.unplaced[key.partition] {
			ask = append(ask, key.partition)
		}
	}
	s.mu.Unlock()
	if len(ask) == 0 {
		return
	}
	positions, err := s.b.retryCoordinator(ctx, func() (kadm.OffsetResponses, error) {
		return s.b.adm.FetchOffsets(ctx, s.group)
	})
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		s.b.failed(&s.commitPath, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, s.topic), s.group, err))
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range ask {
		if at, has := positions.Lookup(s.topic, p); !has || (at.Err == nil && at.At < 0) {
			s.owed[p], _ = s.startLocked(p)
		}
	}
}

// dropStartsLocked forgets what this source owed for partitions it no longer
// has, and where they were to go on from.
func (s *source) dropStartsLocked(only map[tp]bool) {
	for key := range only {
		delete(s.owed, key.partition)
		delete(s.began, key.partition)
		delete(s.unplaced, key.partition)
	}
}

// lastBoundary reads the boundary a revocation commits and ends the wait's
// acceptance of settlements, in one locked section.
//
// The wait ends at RevokeWait with deliveries possibly still out, and a
// settlement of one used to be accepted until the generation was invalidated
// after the commit: it completed an offset the commit already read did not
// carry, the handler was told its record was done, and the record went to the
// partition's next owner as well. From here such a settlement reports
// ErrLeaseLost, which is what it is. [source.complete] asks again under the
// lock it completes under, because a settlement resolved before this ran may
// complete after it.
func (s *source) lastBoundary(only map[tp]bool) map[string]map[int32]kgo.EpochOffset {
	s.mu.Lock()
	defer s.mu.Unlock()
	offsets := s.pendingCommitsLocked(only)
	for key := range only {
		if p := s.parts[key]; p != nil {
			p.draining = false
		}
	}
	return offsets
}

// waitInflight waits, bounded, for the in-flight deliveries of these
// partitions to settle, and reports whether they all did.
//
// The bound is [Config.RevokeWait] and it is not optional. The coordinator is
// waiting for this callback: a member that waits longer than the group's
// rebalance timeout is removed from the group, and the partitions it was
// trying to hand over cleanly are taken from it instead — which is the
// OnPartitionsLost path, where the boundary cannot be committed at all. So
// overrunning the wait makes the outcome strictly worse than giving up on it.
//
// The bound runs on the driver's clock, as the deadline is read from it: a
// wall-clock timer under a configured [Config.Clock] never ended a wait that
// clock had passed. It is one timer per revocation, not one per delivery,
// which is the rule.
func (s *source) waitInflight(ctx context.Context, only map[tp]bool) bool {
	deadline := s.b.now().Add(s.b.cfg.RevokeWait)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	expired, stop := s.b.timer(deadline.Sub(s.b.now()))
	defer stop()
	for {
		s.mu.Lock()
		n, closed := s.inflightLocked(only), s.closed
		s.mu.Unlock()
		if n == 0 || closed {
			return n == 0
		}
		select {
		case <-s.released:
		case <-expired:
			s.mu.Lock()
			n = s.inflightLocked(only)
			s.mu.Unlock()
			return n == 0
		}
	}
}

// inflightLocked is how many deliveries of these partitions are outstanding.
func (s *source) inflightLocked(only map[tp]bool) int {
	n := 0
	for key := range only {
		if p := s.parts[key]; p != nil {
			n += p.inflight
		}
	}
	return n
}

// revokeCtx bounds the commit a revocation makes.
//
// franz-go hands the callback a context that is cancelled when the client
// closes, and a commit that inherited no deadline from it would wait for the
// rebalance timeout. The bound is the request timeout, which is well inside
// it.
func (s *source) revokeCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok || s.b.cfg.RequestTimeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, s.b.cfg.RequestTimeout)
}

// resolve turns a settlement's token and generation back into the partition it
// names, and refuses one whose generation a rebalance has superseded.
//
// This is the driver's own half. The core already refuses a second
// settlement of one delivery; what it cannot know is that the partition has
// changed hands, and this is where that is caught.
func (s *source) resolve(d *mq.DriverDelivery) (*partState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, mq.ErrClosed
	}
	// The token is compared and used as the uint64 it is: as an int it
	// wrapped on a 32-bit platform, and a token past the table named another
	// partition's slot.
	if d.Token >= uint64(len(s.order)) {
		return nil, errNotSettleable
	}
	p := s.order[d.Token]
	if p.leaseEndedLocked(d) {
		return nil, errLeaseLost
	}
	return p, nil
}

// leaseEndedLocked reports whether the partition d came from has changed
// hands since d was handed out: its assignment has ended, or the tracker d's
// generation names has been re-based.
func (p *partState) leaseEndedLocked(d *mq.DriverDelivery) bool {
	return (p.stale && !p.draining) || d.Gen != p.tr.Gen()
}

// kerrForCode is kerr.ErrorForCode with a nil for success, so a response's
// per-partition error code reads as an error or as nothing.
func kerrForCode(code int16) error {
	if code == 0 {
		return nil
	}
	return kerr.ErrorForCode(code)
}

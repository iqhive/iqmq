package kafkago

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	kgo "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
	fetchapi "github.com/segmentio/kafka-go/protocol/fetch"

	mq "github.com/iqhive/iqmq"
)

// The generation loop is the hardest thing this driver does, and the order of
// operations in [source.endGeneration] is the whole for kafka-go.
//
// A rebalance can take a partition away while a handler still holds a delivery
// from it. From that moment two processes believe they own the same record, and
// exactly one of them may acknowledge it. The sequence that keeps that true:
//
//  1. STOP DISPATCH, so nothing more is handed out and nothing held is
//     redelivered.
//  2. STOP THE READERS and discard what they had already read but not handed
//     out. Those records belong to whoever takes the partition next.
//  3. WAIT, BOUNDED, for the in-flight deliveries to settle. Bounded because
//     the coordinator is waiting: kafka-go will not rejoin the group until
//     every function this generation started has returned, so a wait that
//     overruns the group's rebalance timeout takes the member out of the
//     group — which turns a rebalance into an outage.
//  4. COMMIT the safe boundary SYNCHRONOUSLY. The safe boundary is each
//     tracker's watermark and not the highest offset seen: every offset below
//     the watermark has completed, and committing anything higher would tell
//     the member that takes the partition to skip records this one never
//     finished. The boundary is read in the step that stops accepting the
//     wait's settlements, so one that arrives after the wait reports
//     ErrLeaseLost rather than completing an offset the commit does not
//     carry.
//  5. INVALIDATE the generations. Every delivery handed out before now is
//     stale, so a settlement that arrives afterwards reports ErrLeaseLost
//     rather than acknowledging a record the new owner is processing.
//
// Step 5 is what the tracker's generation is for, and it is why a partition's
// state is kept for the life of the source rather than deleted when a
// generation ends: a generation that restarted at one would make an old handle
// match a new assignment.
//
// THREE THINGS ARE DIFFERENT FROM THE FRANZ-GO DRIVER, and all three come from
// the client rather than from a choice made here.
//
// First, the sequence runs for the WHOLE ASSIGNMENT and not for the partitions
// that moved. kafka-go has no cooperative assignor — range and round-robin are
// both eager — so every generation revokes everything and hands it back. A
// member that gains one partition therefore reports ErrLeaseLost for every
// delivery it was holding, where the franz-go driver keeps the ones whose
// partitions did not move. That is a real cost of the
// client, it is what TestCriticalRebalanceWithDeliveriesInFlight asserts, and
// it is on the driver page.
//
// Second, there is NO REVOKED-VERSUS-LOST DISTINCTION to be had. franz-go
// calls OnPartitionsRevoked when the handover is cooperative and
// OnPartitionsLost when the coordinator has already taken the partitions away,
// and commits only in the first case. kafka-go ends a generation the same way
// whichever it was — its heartbeat loop exits and the generation's context is
// cancelled — and does not report why. So this driver ALWAYS attempts the
// safe-boundary commit and reads the answer: a commit the coordinator refuses
// IS the lost case, and [Backend.LostPartitions] counts it.
// Attempting it is safe because a refused commit changes nothing; not
// attempting it would turn every cooperative handover into redelivery.
//
// Third, the commit is made through the ENDING generation, inside the function
// kafka-go is waiting for. `Generation.CommitOffsets` carries the generation
// and member id, and kafka-go closes the coordinator connection only after
// every started function has returned — so this is the last moment at which
// the boundary can be committed at all, and a driver that deferred the commit
// to the next generation would commit nothing.

// run is the generation loop: join, read, hand over, repeat.
func (s *source) run() {
	defer s.wg.Done()
	for {
		gen, err := s.group.Next(s.ctx)
		if err != nil {
			if errors.Is(err, kgo.ErrGroupClosed) || s.ctx.Err() != nil {
				return
			}
			// A join or sync failure. kafka-go's own loop backs off by
			// JoinGroupBackoff before it offers the next one, so this cannot
			// spin; what the driver owes the caller is that the failure is
			// visible.
			s.b.failed(&s.genPath, s.b.errs.Map(mq.OpOpen, TopicOf(s.prefix, s.topic), s.groupID, err))
			continue
		}
		// One started function for the whole generation, not one per
		// partition. kafka-go ends a generation as soon as ANY started
		// function returns, and waits for all of them before it rejoins — so
		// a driver that started one per partition could not run the
		// sequence after the last reader stopped and before the next
		// generation began. With one, the sequence is simply what this
		// function does before it returns.
		gen.Start(func(ctx context.Context) { s.runGeneration(ctx, gen) })
	}
}

// runGeneration owns one consumer group generation from end to end.
func (s *source) runGeneration(ctx context.Context, gen *kgo.Generation) {
	assigned := s.beginGeneration(ctx, gen)
	s.commitStarts(ctx)
	rctx, stop := context.WithCancel(ctx)
	defer stop()
	var wg sync.WaitGroup
	for _, a := range gen.Assignments[s.topic] {
		wg.Add(1)
		go func(a kgo.PartitionAssignment) {
			defer wg.Done()
			s.readPartition(rctx, a)
		}(a)
	}
	s.holdGeneration(ctx)
	stop()
	s.endGeneration(gen, assigned, &wg)
}

// beginGeneration records a new assignment and returns the partitions it
// covers.
//
// It creates no tracker: a partition's tracking window is based at the offset
// of its first record, which is the only number that is certainly the offset
// the broker is delivering from.
//
// A partition assigned with no committed position is one whose start this
// source owes the group ([source.owed]). kafka-go read the position after the
// group assigned the partition, and from then on only its owner can commit it,
// so a position that is there is never moved. What an earlier generation
// owed is dropped: the partition is another member's now, or is here again. With
// nothing owed any more, a failure to save a start is not this source's either.
func (s *source) beginGeneration(ctx context.Context, gen *kgo.Generation) map[int]bool {
	assigned := make(map[int]bool, len(gen.Assignments[s.topic]))
	s.mu.Lock()
	s.cur = gen
	s.gens++
	s.ending = false
	first := s.gens == 1
	unsaved := first || len(s.owed) > 0
	s.owed = map[int]int64{}
	for i, a := range gen.Assignments[s.topic] {
		assigned[a.ID] = true
		if a.Offset < 0 {
			// The partition's reader goes by the assignment: it begins once
			// this start has been committed, and startAt is FirstOffset then.
			start := s.startLocked(a)
			gen.Assignments[s.topic][i].Offset, s.owed[a.ID] = start, start
		} else {
			s.startAt[a.ID] = kgo.FirstOffset
		}
		if p := s.parts[a.ID]; p != nil {
			// The partition is back. Its state is kept so that its generation
			// keeps rising, and the re-base happens when the first record
			// arrives and says where the broker is delivering from.
			p.stale = true
		}
	}
	owing := len(s.owed) > 0
	s.mu.Unlock()
	if unsaved && !owing {
		// What the open, or the last generation, could not read or commit, the
		// group has by now, or another member owes it.
		s.b.recovered(&s.commitPath)
	}
	if len(assigned) > 0 {
		s.b.recovered(&s.topicPath)
	} else {
		s.lookForTopic(ctx)
	}
	s.b.generationUp(ctx, &s.genPath, first)
	return assigned
}

// startLocked is where a partition the group has no position on starts, with
// s.mu held: where the open, or an earlier reader of the partition, resolved
// it, or the beginning of its log once the group has had a position on it
// ([source.startAt]), or the group's own start offset. The partition's reader
// resolves the last two.
//
// The open's comes first because the commit that normally makes it the group's
// is refused by a live group (the same subscription name on another topic is
// enough), and LastOffset resolved at the assignment skips whatever the caller
// published since Consumer returned.
//
// A partition the topic did not have at the open starts at its beginning
// whatever the start position: it held nothing then, and everything in it was
// published since. Such a start used to be resolved at the assignment, which
// skipped what was published before that, and a start by time or by sequence
// was lost.
func (s *source) startLocked(a kgo.PartitionAssignment) int64 {
	if at, has := s.startAt[a.ID]; has {
		return at
	}
	if s.held >= 0 && a.ID >= s.held {
		return 0
	}
	return a.Offset
}

// endGeneration is the sequence: stop, drain, wait, commit, invalidate.
func (s *source) endGeneration(gen *kgo.Generation, assigned map[int]bool, readers *sync.WaitGroup) {
	// (1) Stop dispatch.
	s.stopDispatch()

	// (2) Stop the readers and discard what they had already read. The
	// generation tag on every queued record makes the discard sufficient even
	// for a Fetch running concurrently with this, and
	// draining here is what keeps the channel from handing the next
	// generation a record of this one.
	readers.Wait()
	s.drainRecs()

	// (3) Wait, bounded, for the in-flight deliveries to settle. They are
	// still settled while it waits: refusing them would leave nothing to
	// wait for, and would leave the commit without records that finished.
	settled := s.waitInflight(assigned)

	// (4) Commit the safe boundary, synchronously and through the ENDING
	// generation, with every start still owed. A refusal here is the lost
	// case: the coordinator has already given the partitions away, so the
	// records completed since the last commit are redelivered. The boundary is
	// read in the same locked section that ends the wait's acceptance of
	// settlements ([source.lastBoundary]).
	offsets := s.lastBoundary(assigned)
	if len(offsets) > 0 {
		if err := s.commit(gen, offsets); err != nil {
			s.b.lost.Add(uint64(len(offsets[s.topic])))
			s.b.failed(&s.commitPath, err)
		}
	}

	// (5) Invalidate. Every handle from before this moment is stale.
	s.mu.Lock()
	s.cur = nil
	n := 0
	for _, p := range s.order {
		if !assigned[p.partition] {
			continue
		}
		n++
		p.tr.Reset(p.tr.Watermark())
		p.inflight = 0
		p.dirty = false
		clear(p.firstAt)
	}
	s.cond.Broadcast()
	s.signalReleased()
	closing := s.closed
	s.mu.Unlock()
	s.b.rebalances.Add(uint64(n))
	if !settled {
		s.b.failed(&s.commitPath, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, s.topic), s.groupID, errRevokeTimeout))
	}
	// A generation that ends because its source is closing is the close:
	// nothing rejoins, and a Degraded "the client is rejoining" stayed until
	// another source's next generation, which a client with no other consumer
	// never has.
	if !closing {
		s.b.generationDown(&s.genPath)
	}
}

// lastBoundary reads the boundary the end of a generation commits and ends the
// wait's acceptance of settlements, in one locked section.
//
// The wait ends at RevokeWait with deliveries possibly still out, and a
// settlement of one used to be accepted until step (5), after the commit: it
// completed an offset the boundary already read did not carry, the handler
// was told its record was done, and the record went to the partition's next
// owner as well. From here such a settlement reports ErrLeaseLost, which is
// what it is. [source.complete] asks again under the lock it completes under,
// because a settlement resolved before this ran may complete after it.
func (s *source) lastBoundary(assigned map[int]bool) map[string]map[int]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	offsets := s.pendingCommitsLocked(assigned)
	for _, p := range s.order {
		p.draining = false
	}
	return offsets
}

// stopDispatch is step (1) of the sequence. Nothing more is handed out, and
// the redeliveries the partitions were holding are dropped: the records belong
// to whoever takes the partition next, and holding them here would be this
// process redelivering a record another member owns.
//
// The generation is marked as ending as well as its partitions as stale,
// because a stale partition is what tells a NEW generation's first record to
// re-base the tracker: a record of this generation absorbed now would re-base
// it past the offsets still in flight, and the commit in step (4) would then
// skip them.
func (s *source) stopDispatch() {
	s.mu.Lock()
	s.ending = true
	for _, p := range s.order {
		p.stale, p.draining = true, true
		p.held, p.backlog = nil, nil
	}
	s.cond.Broadcast()
	s.signalReleased()
	s.mu.Unlock()
}

// drainRecs discards every record the readers had queued and nobody took.
func (s *source) drainRecs() {
	for {
		if _, ok := s.recs.tryPop(false); !ok {
			return
		}
		s.recs.settled()
	}
}

// readPartition reads one assigned partition for the life of the generation.
//
// It fetches with the fetch request [kgo.Client.Fetch] sends
// ([source.fetchPartition]) and NOT with [kgo.Reader], and that is a
// correctness requirement rather than a preference. A Kafka record value is a
// nullable byte string and the specification makes the difference between a nil body and
// an empty one observable; `kgo.Reader` reads a record through kafka-go's
// legacy `Conn`/`Batch` path, whose `readNewBytes` returns nil for any length
// at or below zero, so it collapses a zero-length value and a null one into
// the same nil `Body`. The modern protocol path keeps them apart —
// `readFromVersion2` sets the value's page reference whenever the length is at
// or above zero, and `protocol.ReadAll` answers nil only for a nil reader — so
// the driver that wants to hand a caller back what it published has to fetch
// this way. It cost the `publish/roundtrip-bodies` scenario, which this
// driver failed until the read path moved.
//
// Fetching directly also puts the consume path on the same [kgo.Transport] as
// the producer and the administrative client, so the connection pool, the
// metadata cache ([Config.MetadataTTL]) and the TLS and SASL configuration are
// one thing rather than two. What the Reader provided and this loop provides
// for itself is a bounded read-ahead (the source's own record channel), a
// backoff on a failing partition (one fetch wait) and an explicit answer to
// OFFSET_OUT_OF_RANGE.
//
// A goroutine per partition is not a goroutine per message: one fetch returns
// a batch.
func (s *source) readPartition(ctx context.Context, a kgo.PartitionAssignment) {
	// The reader's fetch path, which ends with it: the next generation's
	// reader of the partition has one of its own ([paths]).
	path := &healthPath{}
	defer s.b.recovered(path)
	// The assignment's offset is a committed position, or the start of a
	// partition the group has none on ([source.startLocked]), which can be
	// kafka-go's FirstOffset/LastOffset sentinel. The sentinel is resolved
	// ONCE, here: `Fetch` would resolve it on every call, and a LastOffset
	// re-resolved on each fetch tracks the moving end of the log and skips
	// everything published in between.
	s.mu.Lock()
	gen, rewinds := s.gens, s.rewinds[a.ID]
	s.mu.Unlock()
	off, ok := s.resolveOffset(ctx, path, a.ID, a.Offset)
	if !ok {
		return
	}
	if a.Offset < 0 {
		s.startResolved(a.ID, off)
		s.commitStarts(ctx)
	}
	for ctx.Err() == nil {
		if !s.waitBacklogRoom(ctx, a.ID) {
			return
		}
		failures := s.decodeFailures.Load()
		resp, aborted, err := s.fetchPartition(ctx, a.ID, off)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			s.b.failed(path, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, s.topic), s.groupID, err))
			if !s.backoff(ctx) {
				return
			}
			continue
		}
		if resp.Error == nil {
			// Before the records are read, which may report one that
			// cannot be.
			s.b.recovered(path)
		}
		next, fatal, unreadable := s.absorbFetch(ctx, resp, aborted, a.ID, off, gen, rewinds)
		closeRecords(resp)
		if unreadable != nil {
			s.b.failed(path, unreadable)
		}
		if resp.Error == nil && unreadable == nil && next == off {
			s.quietRound(failures)
		}
		if fatal {
			return
		}
		if resp.Error != nil {
			if errors.Is(resp.Error, kgo.OffsetOutOfRange) {
				// The position is outside the log: compaction, a retention
				// sweep, or a topic deleted and recreated under the group.
				// the answer for an out-of-range position is the log's own
				// range, and the earliest offset is the one that loses
				// nothing that is still there.
				at := off
				if off, ok = s.resolveOffset(ctx, path, a.ID, kgo.FirstOffset); !ok {
					return
				}
				// An earliest offset below the position means the log now
				// ends before it: the topic was recreated or the log
				// truncated, and the records from off on reuse offsets the
				// partition's tracker has already passed.
				if off < at {
					rewinds = s.rewind(a.ID, off)
					s.commitStarts(ctx)
				}
				continue
			}
			s.b.failed(path, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, s.topic), s.groupID, resp.Error))
			if !s.backoff(ctx) {
				return
			}
			continue
		}
		off = next
	}
}

// quietRound is an error-free fetch round that brought nothing; failures is
// the source's count of undecodable records when the round began. When no
// record failed to decode while the round waited, and nothing fetched before
// it is still waiting to be delivered for the first time (a record a nack
// holds was decoded once already), the consumer has no record left that
// could fail, so the round clears a record it could not decode, as the next
// decodable record does: on a quiet topic that is within two fetch waits. A
// round that brought records clears nothing, and neither does one during
// which a record failed: the reader fetches ahead of delivery, and a stream of
// records that all fail to decode read Ready between a round and the next
// delivery.
//
// The count is read last, as the path is cleared: a record still queued when
// the count was read first could be taken, fail to decode and be settled
// before the queue was looked at, and the round cleared that fresh failure at
// once. A record is counted as failed before it is settled, so a queue found
// empty has its records' failures counted, and the count is read under the
// health's mutex, which a failure takes to report itself, so a record of
// another partition that fails after it is read reports its failure after the
// path is cleared.
func (s *source) quietRound(failures uint64) {
	if !s.recs.empty() {
		return
	}
	s.mu.Lock()
	for _, p := range s.order {
		if len(p.backlog) > 0 {
			s.mu.Unlock()
			return
		}
	}
	s.mu.Unlock()
	s.b.recoveredUnless(&s.decodePath, func() bool { return s.decodeFailures.Load() != failures })
}

// rewind re-bases a partition whose reader has moved back to off, the start
// of a log that no longer holds the position it was reading, and returns the
// count the reader tags its records with from now on.
//
// Left as it was, the tracker refused every record of the new log below its
// newest offset as out of order, and the record was dropped unseen. The
// re-base is a fresh assignment's, and it is made here rather than at the
// next record, where a new generation makes it, because the reset is also
// what bumps the tracker's generation: a delivery handed out from the old log
// carries the old log's offset, and completing it could move the watermark,
// and the commit, past a record of the new log that nobody has processed.
// After the reset it reports ErrLeaseLost instead. The records the reader had
// queued, the ones the source kept back and the redeliveries a nack held are
// the old log's too, and are discarded.
func (s *source) rewind(partition int, off int64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rewinds == nil {
		s.rewinds = map[int]uint64{}
	}
	s.rewinds[partition]++
	// The start was an offset of the old log, and so is any position the group
	// still has: a topic takes the group's positions with it when it is deleted,
	// and a commit that was on its way may have put one back. The new log's start
	// is owed to the group whether or not the old one's was. Without it the next
	// generation started the partition at a position of the old log, or at the
	// end of the new one, and skipped the records below that nobody had settled.
	s.startAt[partition], s.owed[partition] = off, off
	if p := s.parts[partition]; p != nil {
		p.tr.Reset(off)
		p.backlog, p.held = nil, nil
		p.inflight = 0
		p.committed, p.dirty = off, false
		clear(p.firstAt)
	}
	return s.rewinds[partition]
}

// absorbFetch hands one fetch response's records to the source, and returns
// the offset to fetch from next, whether the generation is over, and the
// latest failure to read a record out of the response, which the reader
// reports to health.
//
// A record at or below `from` is DISCARDED rather than handed out: kafka-go
// documents that "kafka may return record batches that start at an offset
// before the one that was requested", and the offset tracker requires
// strictly increasing offsets — so handing one out would be a duplicate the
// tracker then refuses.
//
// A record of an aborted transaction is discarded as well, and still moves
// the offset on: aborted is the response's list of aborted transactions, and
// it is only ever non-empty on a read_committed fetch.
func (s *source) absorbFetch(ctx context.Context, resp *kgo.FetchResponse, aborted []fetchapi.ResponseTransaction, partition int, from int64, gen, rewinds uint64) (next int64, fatal bool, unreadable error) {
	next = from
	skip := newAbortFilter(aborted)
	for _, batch := range batchesOf(resp.Records) {
		if cb, ok := batch.(*protocol.ControlBatch); ok {
			// A transaction marker takes an offset like any record, and a
			// response that holds nothing else would otherwise leave next
			// at from: the reader would fetch the same marker back for as
			// long as nothing is published after it.
			if end := skip.ended(cb); end > next {
				next = end
			}
			continue
		}
		drop := skip.drops(batch)
		read := false
		for {
			rec, rerr := batch.ReadRecord()
			if rec != nil {
				read = true
				if rec.Offset >= next {
					next = rec.Offset + 1
				}
				if rec.Offset >= from && !drop {
					msg, cerr := MessageFrom(s.topic, partition, resp.HighWatermark, rec)
					if cerr != nil {
						// A record whose key or value could not be read out of
						// the response is a corrupt fetch, not a settlement: the specification
						// makes it a background failure and the offset moves on,
						// because stopping here would stall the partition for
						// ever.
						unreadable = s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, s.topic), s.groupID, cerr)
					}
					if cerr == nil && !s.recs.push(ctx, fetched{msg: msg, gen: gen, rewinds: rewinds}) {
						return next, true, unreadable
					}
				}
			}
			if rerr == nil {
				continue
			}
			if !errors.Is(rerr, io.EOF) {
				return next, false, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, s.topic), s.groupID, rerr)
			}
			break
		}
		// An empty batch takes offsets like a marker does, and a response
		// that holds nothing else would leave next at from in the same way.
		if end := emptyBatchEnd(batch, from); !read && end > next {
			next = end
		}
	}
	return next, false, unreadable
}

// emptyBatchEnd is the offset a fetch from `from` may move on to past a data
// batch that holds no records, or -1 for any other batch.
//
// Compaction keeps a batch whose records it has removed when the batch is its
// producer's last, so that the producer's state survives it. kafka-go drops
// the batch's last offset delta when it decodes it, so where the batch ends
// is not known here, and only the first offset it certainly covers can be
// stepped past: the fetch offset when the batch holds it, or the batch's base
// when the batch starts later, because the broker answers a fetch with the
// first batch that ends at or after the fetch offset. Every offset up to that
// one is without a record. A batch that spans more offsets is stepped through
// one fetch at a time, which ends; refetching the same offset did not.
func emptyBatchEnd(batch kgo.RecordReader, from int64) int64 {
	rb, ok := batch.(*protocol.RecordBatch)
	if !ok {
		return -1
	}
	return max(from, rb.BaseOffset) + 1
}

// closeRecords releases the page buffers a fetch response's records point at.
//
// [kgo.RecordReader] does not declare Close — the interface is one method —
// but kafka-go's own documentation says "the program is expected to call the
// RecordSet's Close method when it finished reading the records", and the
// concrete reader implements [io.Closer]. Not closing it holds the response's
// pages until the garbage collector reaches them, which on a busy partition is
// the whole fetch size per fetch.
func closeRecords(resp *kgo.FetchResponse) {
	if resp == nil || resp.Records == nil {
		return
	}
	if c, ok := resp.Records.(io.Closer); ok {
		_ = c.Close()
	}
}

// resolveOffset turns an assignment's offset into a concrete one, resolving
// kafka-go's FirstOffset and LastOffset sentinels against the log's own range,
// and reports false only once the generation is over.
//
// A failed lookup is retried, one fetch wait apart, for as long as the
// generation lasts. Giving up would end the partition's reader, and nothing
// starts another one until the next rebalance: the partition would stay
// assigned to this member and unread, which on a stable group is for ever.
func (s *source) resolveOffset(ctx context.Context, path *healthPath, partition int, want int64) (int64, bool) {
	if want >= 0 {
		return want, true
	}
	for {
		off, err := s.boundOf(ctx, partition, want)
		if err == nil {
			return off, true
		}
		if ctx.Err() != nil {
			return 0, false
		}
		s.b.failed(path, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, s.topic), s.groupID, err))
		if !s.backoff(ctx) {
			return 0, false
		}
	}
}

// boundOf is one lookup of the offset a FirstOffset or LastOffset sentinel
// names on one partition.
func (s *source) boundOf(ctx context.Context, partition int, want int64) (int64, error) {
	bounds, err := s.b.logBounds(ctx, s.topic, []int{partition})
	if err != nil {
		return 0, err
	}
	lb, ok := bounds[partition]
	if !ok || lb.first < 0 || lb.last < 0 {
		return 0, errNoLogBounds
	}
	if want == kgo.FirstOffset {
		return lb.first, nil
	}
	return lb.last, nil
}

// backoff waits one fetch wait before a failing partition is fetched again,
// and reports whether the generation is still live.
//
// The unit is [Config.FetchMaxWait] because that is what a healthy fetch of an
// empty partition already costs: a partition that is answering errors then
// costs no more requests than one that is answering nothing, and there is no
// new knob for it.
func (s *source) backoff(ctx context.Context) bool {
	t := time.NewTimer(s.b.cfg.FetchMaxWait)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// isolation is the read isolation one partition reader uses.
func isolation(cfg Config) kgo.IsolationLevel {
	if cfg.ReadCommitted {
		return kgo.ReadCommitted
	}
	return kgo.ReadUncommitted
}

// waitInflight waits, bounded, for the in-flight deliveries of these
// partitions to settle, and reports whether they all did.
//
// The bound is [Config.RevokeWait] and it is not optional. kafka-go will not
// rejoin the group until this function returns, and a member that takes longer
// than the group's rebalance timeout is removed from the group — so
// overrunning the wait makes the outcome strictly worse than giving up on it:
// a removed member cannot commit its boundary at all.
//
// The bound runs on the driver's clock: a wall-clock timer under a configured
// [Config.Clock] never ended a wait that clock had passed. It is one timer per
// generation, not one per delivery, which is the rule.
func (s *source) waitInflight(assigned map[int]bool) bool {
	expired, stop := s.b.timer(s.b.cfg.RevokeWait)
	defer stop()
	for {
		s.mu.Lock()
		n, closed := s.inflightLocked(assigned), s.closed
		s.mu.Unlock()
		if n == 0 || closed {
			return n == 0
		}
		select {
		case <-s.released:
		case <-expired:
			s.mu.Lock()
			n = s.inflightLocked(assigned)
			s.mu.Unlock()
			return n == 0
		}
	}
}

// inflightLocked is how many deliveries of these partitions are outstanding.
func (s *source) inflightLocked(assigned map[int]bool) int {
	n := 0
	for id := range assigned {
		if p := s.parts[id]; p != nil {
			n += p.inflight
		}
	}
	return n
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
// hands since d was handed out: its generation has ended, or the tracker d's
// generation names has been re-based.
func (p *partState) leaseEndedLocked(d *mq.DriverDelivery) bool {
	return (p.stale && !p.draining) || d.Gen != p.tr.Gen()
}

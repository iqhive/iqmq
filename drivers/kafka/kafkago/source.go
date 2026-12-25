package kafkago

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	kgo "github.com/segmentio/kafka-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit/nack"
	"github.com/iqhive/iqmq/driverkit/offset"
)

// The source implements the mandatory consumption surface, and its settler
// implements the batched one.
var _ mq.Source = (*source)(nil)

// partState is everything this source knows about one assigned partition.
//
// One partition is owned by one reader goroutine, and every field here is read
// and written under the source's own mutex, which is what lets the tracker be
// a non-concurrent type.
type partState struct {
	partition int
	// tr is the partition's offset tracker. Its
	// generation is the delivery generation the specification makes stale settlements
	// detectable with: the end of a consumer group generation calls Reset,
	// which bumps it.
	tr offset.Tracker
	// slot is this partition's index in the source's stable slice, and is the
	// DriverDelivery.Token every delivery of this partition carries.
	slot int
	// inflight is how many deliveries of this partition have been handed out
	// and not settled. It is what the end of a generation waits on.
	inflight int
	// held are the records a block-partition nack put back, each with the
	// time it becomes deliverable again, in offset order
	// ([partState.nextHeldLocked]).
	held []heldRecord
	// backlog are records this source polled and could not track, because the
	// partition's window was full. They are handed out on a later fetch
	// rather than re-read, which is what keeps the tracker from ever seeing
	// an offset twice.
	backlog []*kgo.Message
	// stale reports that this partition's assignment has ended or has just
	// begun again, so nothing of it is dispatched or settled until its next
	// record says where the broker is delivering from. It is what stops a
	// delivery from the previous generation being settled against this one
	stale bool
	// draining reports that the end of a generation has stopped dispatch for
	// this partition and is waiting for its in-flight deliveries. They are
	// still settled — the wait is for exactly that — until the generation's
	// end reads the boundary it commits ([source.lastBoundary]).
	draining bool
	// dirty reports that the watermark has advanced since the last commit.
	dirty bool
	// committed is the watermark the last successful commit carried.
	committed int64
	// firstAt is when each in-flight record was first delivered, which the
	// iqmq-first-delivered-at header reports. It holds a record only when
	// this source handed it out as its first attempt.
	firstAt map[int64]time.Time
}

// heldRecord is a record a block-partition nack put back into the partition.
type heldRecord struct {
	msg     *kgo.Message
	due     time.Time
	attempt uint32
	// pause is the plan's Pause: nothing later of the partition is handed out
	// until this record has been handed out again.
	pause bool
}

// fetched is one record a partition reader has handed to the source, tagged
// with the generation it was read under.
//
// The tag is not decoration. A record can sit in the channel while its
// generation ends, and a Fetch that absorbed it afterwards would hand the
// NEXT generation's tracker an offset from the previous assignment — which
// re-bases the tracker at the wrong place and invalidates handles that are
// still live. So a record whose generation is not the current one is dropped:
// it belongs to whoever takes the partition next.
type fetched struct {
	msg *kgo.Message
	gen uint64
	// rewinds is how many times the partition's reader had moved it back to
	// the start of its log when it read the record, which tells a record of
	// the log the reader left from a record of the log it moved to.
	rewinds uint64
}

// source is one open subscription: its own consumer group, one reader per
// assigned partition, one tracker per assigned partition, and the commit loop.
type source struct {
	b        *Backend
	group    *kgo.ConsumerGroup
	topic    string // the Kafka topic, with the configured prefix
	groupID  string
	prefix   string
	meta     metadataMode
	strategy nack.Strategy
	cfg      mq.SourceConfig
	trcfg    offset.Config
	// genPath, commitPath, decodePath and topicPath are the health paths of
	// the source's generations, its commits, the records it decodes and a
	// topic that does not exist ([source.topicMissing]); each partition
	// reader numbers its own fetch path ([paths]).
	genPath, commitPath, decodePath, topicPath healthPath
	// decodeFailures counts the records this source could not decode, so
	// that a reader's quiet round can tell whether one failed while it
	// waited ([source.quietRound]).
	decodeFailures atomic.Uint64

	// ctx is cancelled by Close, which is how the specification's "Close unblocks blocked
	// operations" reaches a parked Fetch.
	ctx    context.Context
	cancel context.CancelFunc

	// recs carries records from the per-partition fetch loops to Fetch. It is
	// bounded at the larger of the caller's prefetch and
	// [Config.QueueCapacity], which is the specification's "all queues bounded" and is
	// also how a partition is paused: a fetch loop whose records nobody is
	// consuming blocks on the push, and kafka-go has no pause to call.
	recs *recQueue
	// wake is signalled by a settlement that frees work the source is
	// already holding: a backlog the tracker has room for again, or a
	// record a nack held. poll waits on it alongside recs.ready, because a
	// partition with a full backlog has its fetch loop parked in
	// waitBacklogRoom, and then nothing else ends the wait.
	wake chan struct{}

	mu   sync.Mutex
	cond *sync.Cond
	// released wakes a generation waiting for its partitions to drain
	// ([source.waitInflight]): a delivery was settled, a generation ended,
	// or the source closed. The wait is its only reader, so one buffered
	// signal is enough and a sender never blocks ([source.signalReleased]).
	// It is a channel, not cond, so the wait can also select on a timer of
	// the driver's clock.
	released chan struct{}
	parts    map[int]*partState
	order    []*partState
	// cur is the live consumer group generation, and nil between generations.
	// It is what a commit needs: kafka-go's OffsetCommit carries the
	// generation and member id, so an offset simply cannot be committed while
	// this is nil — the coordinator would refuse it.
	cur *kgo.Generation
	// gens counts the generations this source has been through, so that the
	// first is told apart from a rejoin. It is also the tag every record
	// carries, which is what lets a record left over from an ending
	// generation be told from a record of the new one.
	gens uint64
	// ending reports that the generation gens names has begun to end. Its
	// records are still tagged with gens until the next generation begins,
	// and absorbing one now would re-base a partition's tracker underneath
	// the deliveries the end of the generation is waiting for and committing.
	ending bool
	// rewinds counts, per partition, the times its reader has moved it back to
	// the start of a log that no longer holds the position it was reading
	// ([source.rewind]). It is kept for the life of the source, like the
	// partition's state, so that a reader of a later generation tags its
	// records with the count the source already holds.
	rewinds map[int]uint64
	// stopped is the reason Fetch refuses, set by a stop-the-consumer nack.
	stopped error
	// startAt is where this source starts each partition the group has no
	// position on: what the open resolved, or, for a partition the open could
	// not read, what its first reader did ([source.startResolved]).
	//
	// That is for a partition the group has yet to have a position on. Once it
	// has had one, the start is [kgo.FirstOffset], the beginning of the log,
	// which the partition's reader resolves. A group with a member on the topic
	// loses a position only with the topic, so a partition assigned without the
	// position it had is in a topic made again, and nobody has had its records.
	// The position, and the start before it, are offsets of the old log, and a
	// reader that went by them skipped every record of the new one below. A
	// group whose positions go while its topic stays, which takes a moment with
	// no member on it, pays for this: it reads the whole log again.
	startAt map[int]int64
	// held is how many partitions the topic had at the open: none when it did
	// not exist, and -1 when nobody could say whether it did. The partitions
	// from there on are newer than the open ([source.startLocked]).
	held int
	// assignedFrom is how many partitions of each of the group's topics this
	// source, as the group's leader, assigned the coming generation from
	// ([assignor.AssignGroups]).
	assignedFrom map[string]int
	// owed are the starts this source has yet to commit: one for every
	// partition assigned to it that the group has no position on, or whose log
	// has been made again under its reader ([source.rewind]), until a
	// commit of the partition lands. A start its reader has still to resolve
	// is negative.
	//
	// The open commits the start of a subscription no consumer is connected
	// to. A live group refuses that, and the start stays owed: this source
	// commits it as a member of the group, before a record of the partition is
	// handed out, and again with every later commit, the last one of the
	// generation among them. Owed by nobody, a record still unsettled when its
	// partition moved, and everything published while the subscription had no
	// consumer, was skipped by the next one, which resolved its own start.
	owed map[int]int64

	// commitMu serialises the commits, which the ticker, a caller's
	// Backend.Commit and the end of a generation all make.
	commitMu sync.Mutex

	closeOnce sync.Once
	closed    bool
	wg        sync.WaitGroup
}

// newSource builds the consumer group and starts the generation loop.
func (b *Backend) newSource(ctx context.Context, cfg mq.SourceConfig, topic string, meta metadataMode) (*source, error) {
	strategy, err := nack.New(b.cfg.Nack, b.cfg.NackConfig)
	if err != nil {
		return nil, err
	}
	s := &source{
		b: b, topic: topic, groupID: cfg.Subscription, prefix: b.cfg.TopicPrefix,
		meta: meta, strategy: strategy, cfg: cfg,
		trcfg: b.trackerFor(cfg.Prefetch),
		parts: map[int]*partState{},
		recs:  newRecQueue(max(cfg.Prefetch, b.cfg.QueueCapacity)),
		wake:  make(chan struct{}, 1),
	}
	s.cond = sync.NewCond(&s.mu)
	s.released = make(chan struct{}, 1)
	s.ctx, s.cancel = context.WithCancel(context.Background())
	// A Kafka group has a durable position, and this is what makes it exist
	// before the first record is consumed: the resolved start position is
	// committed for every partition that has none, so a subscription that was
	// opened and closed without consuming anything still remembers where it
	// was. A live group refuses that commit, and the source then makes it
	// itself as a member ([source.owed]). The resolved position is also the
	// ONLY way a start by time or by sequence can be honoured at all on this
	// client, because kafka-go's group start offset is FirstOffset or
	// LastOffset and nothing else.
	//
	// It is bounded as an Admin call is: its waits for the client's metadata
	// to hold a topic that exists and for a coordinator that is not ready yet,
	// and its reads of a start position the broker cannot list yet, run until
	// their context ends, so under the caller's own context with no deadline
	// they could hold the open for ever.
	rctx, release := b.bound(ctx)
	start, err := b.ensureGroupPosition(rctx, topic, cfg.Subscription, cfg.Start.Resolve())
	release()
	if err != nil {
		s.cancel()
		return nil, b.startFailed(mq.OpOpen, cfg.Topic, cfg.Subscription, err)
	}
	s.held, s.startAt = start.held, make(map[int]int64, len(start.offsets)+len(start.positions))
	for _, c := range start.offsets {
		s.startAt[c.Partition] = c.Offset
	}
	for _, c := range start.positions {
		s.startAt[c.Partition] = kgo.FirstOffset
	}
	if start.held == 0 {
		s.topicMissing()
	}
	if err := start.failure(); err != nil {
		b.failed(&s.commitPath, b.startFailed(mq.OpOpen, cfg.Topic, cfg.Subscription, err))
	}
	gcfg := kgo.ConsumerGroupConfig{
		ID:                cfg.Subscription,
		Brokers:           b.cfg.Brokers,
		Dialer:            b.dialer,
		Topics:            []string{topic},
		GroupBalancers:    []kgo.GroupBalancer{assignor{groupBalancer(b.cfg), s}},
		HeartbeatInterval: b.cfg.HeartbeatInterval,
		SessionTimeout:    b.cfg.SessionTimeout,
		RebalanceTimeout:  b.cfg.RebalanceTimeout,
		JoinGroupBackoff:  b.cfg.JoinBackoff,
		StartOffset:       startOffset(cfg.Start.Resolve()),
		Timeout:           b.cfg.RequestTimeout,
		// WatchPartitionChanges is left off whatever the caller's setting,
		// which the driver sees to itself ([source.holdGeneration]).
		//
		// RetentionTime is left zero, which kafka-go resolves to its own -1ms
		// sentinel meaning "the broker's offsets.retention.minutes". Writing
		// -1 here would be minus one NANOSECOND, which kafka-go's own
		// Validate refuses with "RetentionTime out of bounds" — and refuses
		// it when the consumer group is built, which is the first thing a
		// caller's Consumer call does.
	}
	group, err := kgo.NewConsumerGroup(gcfg)
	if err != nil {
		s.cancel()
		// What was reported above was this source's, and no Close will
		// clear it.
		b.recovered(&s.commitPath)
		b.recovered(&s.topicPath)
		return nil, b.errs.Map(mq.OpOpen, cfg.Topic, cfg.Subscription, err)
	}
	s.group = group
	s.wg.Add(1)
	// The loop's context is the SOURCE's, not the caller's: it outlives the
	// call that opened the source and is cancelled by Close, which is what
	// makes Close able to stop it. Passing the opening context would tie a
	// background loop to a construction call's deadline.
	go s.run()
	if b.cfg.CommitInterval > 0 {
		s.wg.Add(1)
		go s.commitLoop()
	}
	return s, nil
}

// trackerFor is the tracking window one partition gets.
//
// The pause thresholds default to twice the prefetch rather than to the
// window, which is the difference between a pause that protects the driver and
// one that never fires: the window's own default is 65,536 offsets, and a
// partition with 65,536 uncompleted deliveries has already cost more memory
// than any prefetch asked for. Twice the prefetch is what a caller who took a
// batch and has not settled it yet is holding.
func (b *Backend) trackerFor(prefetch int) offset.Config {
	cfg := b.cfg.trackerConfig(0)
	if cfg.MaxPending == 0 {
		cfg.MaxPending = 2 * prefetch
	}
	if cfg.Window == 0 {
		cfg.Window = offset.DefaultWindow
	}
	if cfg.MaxPending > cfg.Window {
		cfg.MaxPending = cfg.Window
	}
	return cfg
}

// Fetch blocks until at least one delivery is available, ctx is done or the
// source is closed, and fills dst(n].
//
// The order it looks in is the order that keeps a partition's records in
// order: the records a nack is holding for redelivery first, then the records
// a full tracking window made it keep back, then the readers. A fetch that
// went to the readers first would hand out a later offset before the earlier
// one it is already holding.
func (s *source) Fetch(ctx context.Context, dst []mq.DriverDelivery) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	for {
		if err := s.state(ctx); err != nil {
			return 0, err
		}
		if n := s.takeLocal(dst); n > 0 {
			return n, nil
		}
		m, err := s.poll(ctx, dst)
		if err != nil {
			return 0, err
		}
		if m > 0 {
			return m, nil
		}
		// Nothing came back: either the context is done, the source is
		// closing, a held record became due while the poll waited, or a
		// settlement freed records the source was already holding. The loop
		// re-checks all four.
	}
}

// poll takes one record from the readers and then drains whatever else is
// already queued, which is the specification's "one blocking wait then a non-blocking drain".
//
// The drain is what makes a batch a batch. kafka-go's Reader serves ONE record
// per FetchMessage — there is no "give me everything you have buffered" call at
// all — so a driver that returned after the first record would fill one slot
// of a caller's batch and look as though it could not batch, which is what the BatchReceive scenario catches. The per-partition readers do the
// buffering instead, into a queue this drains without blocking.
func (s *source) poll(ctx context.Context, dst []mq.DriverDelivery) (int, error) {
	var wake <-chan time.Time
	if due, ok := s.nextDue(); ok {
		// A held record is waiting: the wait must not outlast it, or a
		// partition whose only work is a redelivery would wait for a record
		// that never comes instead of for the delay the nack asked for. The
		// due time is on the driver's clock, and so is the timer.
		var stop func() bool
		wake, stop = s.b.timer(due.Sub(s.b.now()))
		defer stop()
	}
	first, ok := s.recs.tryPop(false)
	for !ok {
		select {
		case <-s.recs.ready:
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-s.ctx.Done():
			return 0, mq.ErrClosed
		case <-wake:
			return 0, nil
		case <-s.wake:
			return 0, nil
		}
		first, ok = s.recs.tryPop(true)
	}
	n, err := s.absorb(first, dst, 0)
	s.recs.settled()
	for err == nil && n < len(dst) {
		f, ok := s.recs.tryPop(false)
		if !ok {
			return n, nil
		}
		n, err = s.absorb(f, dst, n)
		s.recs.settled()
	}
	return n, err
}

// absorb turns one polled record into a delivery, or into the partition's
// backlog, tracking its offset as it goes.
//
// The tracker is what decides which: a partition whose window is full keeps
// its remaining records in the source's own backlog, so that the tracker never
// sees an offset twice. Re-reading them instead would mean rewinding the
// partition, which would mean resetting the tracker, which would invalidate
// the generation of every delivery of that partition that is still in flight —
// a rebalance's worth of ErrLeaseLost for a full window.
func (s *source) absorb(f fetched, dst []mq.DriverDelivery, n int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f.gen != s.gens || s.ending {
		// A record from a generation that has ended, or is ending. It is not
		// this member's to hand out any more.
		return n, nil
	}
	if s.stopped != nil {
		// A stop-the-consumer nack landed while the poll waited. The record
		// is after the refused one and is not tracked, so a reopened
		// subscription reads it again.
		return n, nil
	}
	if f.rewinds != s.rewinds[f.msg.Partition] {
		// A record of the log its reader has since left. Its offset is
		// the old log's, and tracking it would refuse the new log's
		// records below it as out of order.
		return n, nil
	}
	p, err := s.ensurePartLocked(f.msg)
	if err != nil {
		return n, err
	}
	if p == nil {
		return n, nil
	}
	if n >= len(dst) || p.tr.Paused() || len(p.backlog) > 0 || p.blockedLocked() {
		// Behind a backlog the record must queue rather than overtake: the
		// tracker requires strictly increasing offsets, so handing this one
		// out would make the backlog untrackable for ever. Behind a record a
		// nack is holding it queues too, because it comes after that record
		// and takeLocal hands the backlog out only once the held record has
		// gone out again.
		p.backlog = append(p.backlog, f.msg)
		return n, nil
	}
	switch s.trackLocked(p, f.msg) {
	case tracked:
		dst[n] = s.deliveryLocked(p, f.msg, 1)
		return n + 1, nil
	case dropped:
		// An offset this tracker has already resolved: the broker is
		// redelivering after an uncommitted rebalance and the record is not
		// news.
		return n, nil
	case deferred:
		p.backlog = append(p.backlog, f.msg)
		return n, nil
	default:
		return n, nil
	}
}

// waitBacklogRoom holds a partition's fetch loop while that partition's backlog
// is full, and reports false when ctx ends or the source closes first.
//
// It is the pause kafka-go does not have. Every partition's loop feeds the one
// bounded queue, and poll drains that queue into the backlog of a partition
// whose window is full, so the queue's bound alone never stopped a paused
// partition: its loop kept fetching and its backlog grew by the whole rest of
// the partition. Holding the loop bounds the backlog at the queue's capacity
// plus one fetch response. [source.takeLocal] wakes it.
func (s *source) waitBacklogRoom(ctx context.Context, partition int) bool {
	s.mu.Lock()
	full := s.backlogFullLocked(partition)
	s.mu.Unlock()
	if !full {
		return true
	}
	// sync.Cond has no context, so the context's end becomes a broadcast.
	stop := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		s.cond.Broadcast()
		s.mu.Unlock()
	})
	defer stop()
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.backlogFullLocked(partition) {
		if ctx.Err() != nil || s.closed {
			return false
		}
		s.cond.Wait()
	}
	return ctx.Err() == nil
}

// backlogFullLocked reports whether a partition holds as many backlogged
// records as the source's queue does.
func (s *source) backlogFullLocked(partition int) bool {
	p := s.parts[partition]
	return p != nil && len(p.backlog) >= s.recs.capacity()
}

// blockedLocked reports whether a nack is holding one of the partition's
// records under a plan that pauses the partition: block-partition's, or a
// custom plan that asked for the pause.
func (p *partState) blockedLocked() bool {
	for _, h := range p.held {
		if h.pause {
			return true
		}
	}
	return false
}

// holdLocked puts a nacked record in held, in offset order.
func (p *partState) holdLocked(h heldRecord) {
	at := len(p.held)
	for at > 0 && h.msg.Offset < p.held[at-1].msg.Offset {
		at--
	}
	p.held = slices.Insert(p.held, at, h)
}

// nextHeldLocked is the index in held of the record to hand out next, or -1
// when none is held: the one due first, the earlier offset when two are due
// together, of the records that no earlier one blocks. A record held under a
// plan that pauses the partition blocks every later one, whatever their
// delays, because a later record is not handed out until it has been
// ([heldRecord]'s pause). A record behind it never counts as next, so a wait
// for the next due time neither ends for a record it may not hand out nor
// outlasts one it may.
func (p *partState) nextHeldLocked() int {
	next := -1
	for i, h := range p.held {
		if next < 0 || h.due.Before(p.held[next].due) {
			next = i
		}
		if h.pause {
			break
		}
	}
	return next
}

// takeLocal hands out what the source is already holding: the redeliveries a
// nack is holding whose delay has passed, and then the backlog.
//
// A blocked partition hands out no backlog, and absorb puts everything the
// readers bring for it into that backlog, so this one gate is what stops a
// partition's later records overtaking the record its nack is holding: a
// record already queued used to be handed out microseconds after the nack.
// The block ends when the held record is handed out again, which is what
// [nack.Plan]'s Pause asks for, and not when it is acknowledged. What it keeps
// is therefore the order records are handed out in: the redelivery goes out
// ahead of every later record of its partition that had not been handed out
// when it was nacked, and those may follow it in the same Fetch. Nothing
// handed out is called back: a record that was out before the nack, such as
// the rest of the same batch, can be handled before the redelivery, and one
// that went out with the redelivery can be handled before the next attempt if
// the redelivery fails again.
func (s *source) takeLocal(dst []mq.DriverDelivery) int {
	now := s.b.now()
	n := 0
	s.mu.Lock()
	defer s.mu.Unlock()
	drained := false
	defer func() {
		if drained {
			// A fetch loop may be waiting for this partition's backlog to
			// have room.
			s.cond.Broadcast()
		}
	}()
	if s.stopped != nil {
		// Fetch looked at the stop before it called this, and a nack may
		// have stopped the source since.
		return 0
	}
	for _, p := range s.order {
		if p.stale {
			continue
		}
		for n < len(dst) {
			next := p.nextHeldLocked()
			if next < 0 || p.held[next].due.After(now) {
				break
			}
			h := p.held[next]
			p.held = slices.Delete(p.held, next, next+1)
			// The offset is already in the tracker: a redelivery of a record
			// whose offset never completed must NOT be tracked again, because
			// Track requires strictly increasing offsets and would refuse it
			// as out of order.
			dst[n] = s.deliveryLocked(p, h.msg, h.attempt)
			n++
		}
		for len(p.backlog) > 0 && n < len(dst) && !p.tr.Paused() && !p.blockedLocked() {
			msg := p.backlog[0]
			out := s.trackLocked(p, msg)
			if out == deferred {
				break
			}
			p.backlog = p.backlog[1:]
			drained = true
			if out == dropped {
				continue
			}
			dst[n] = s.deliveryLocked(p, msg, 1)
			n++
		}
	}
	return n
}

// nextDue is when the next held redelivery becomes deliverable
// ([partState.nextHeldLocked]).
func (s *source) nextDue() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var due time.Time
	for _, p := range s.order {
		next := p.nextHeldLocked()
		if p.stale || next < 0 {
			continue
		}
		if at := p.held[next].due; due.IsZero() || at.Before(due) {
			due = at
		}
	}
	return due, !due.IsZero()
}

// ensurePartLocked returns the state of a partition, creating or re-basing it
// when the generation is new.
//
// The re-base is the half that matters. A partition this source has owned
// before keeps its state — and therefore its monotonically increasing tracker
// generation — so that a delivery handed out under a previous generation can
// never be mistaken for one handed out under this generation, whatever the
// offsets happen to be.
func (s *source) ensurePartLocked(msg *kgo.Message) (*partState, error) {
	p := s.parts[msg.Partition]
	first := msg.Offset
	if p == nil {
		tr, err := offset.New(s.b.cfg.Tracker, s.trackerBase(first))
		if err != nil {
			return nil, fmt.Errorf("kafkago: offset tracker for partition %d: %w", msg.Partition, err)
		}
		p = &partState{
			partition: msg.Partition,
			tr:        tr,
			slot:      len(s.order),
			firstAt:   map[int64]time.Time{},
			committed: first,
		}
		s.parts[msg.Partition] = p
		s.order = append(s.order, p)
		return p, nil
	}
	if p.stale {
		// The partition has come back. Re-basing at the offset the broker is
		// delivering from bumps the tracker's generation, so every handle from
		// the previous generation is stale for good — which is why this state
		// is kept for the life of the source rather than deleted when a
		// generation ends: a generation that restarted at one would make an
		// old handle match a new assignment.
		p.tr.Reset(first)
		p.stale = false
		p.backlog, p.held = nil, nil
		p.committed, p.dirty = first, false
		clear(p.firstAt)
	}
	return p, nil
}

// trackerBase is the tracking window based at off.
func (s *source) trackerBase(off int64) offset.Config {
	cfg := s.trcfg
	cfg.Base = off
	if cfg.Base < 0 {
		cfg.Base = 0
	}
	return cfg
}

// trackOutcome is what happened to one record the tracker was offered.
type trackOutcome uint8

const (
	// tracked: the offset is in flight and the record may be handed out.
	tracked trackOutcome = iota
	// dropped: the offset is one this tracker has already resolved, so the
	// record is a redelivery of something finished and is not news.
	dropped
	// deferred: the tracking window has no room, so the record is kept for a
	// later fetch.
	deferred
)

// trackLocked records one delivered offset and says what happened to it.
//
// The three answers are genuinely different and conflating any two of them is
// a defect: dropping a deferred record loses it, deferring a dropped one
// stalls the partition on a record that will never be trackable, and handing
// out either is a duplicate.
func (s *source) trackLocked(p *partState, msg *kgo.Message) trackOutcome {
	err := p.tr.Track(p.tr.Gen(), msg.Offset)
	switch {
	case err == nil:
		return tracked
	case errors.Is(err, offset.ErrOutOfOrder):
		return dropped
	case errors.Is(err, offset.ErrWindowFull):
		return deferred
	default:
		// A stale generation here would mean the tracker was reset between
		// the read and this call, which is possible on this client — the
		// readers run on the generation's goroutines and a record may be in
		// the channel when the generation ends. Dropping it is right: the
		// record belongs to whoever takes the partition next.
		return dropped
	}
}

// deliveryLocked builds the DriverDelivery for one record.
//
// Token is the partition's slot and Gen is the tracker's generation, which
// together are what a settlement is resolved through: a token names the
// partition for as long as the source lives, and a generation names the
// assignment. Native is the record itself, which is what a retry-topic
// republication needs and what the escape hatch surfaces.
func (s *source) deliveryLocked(p *partState, msg *kgo.Message, attempt uint32) mq.DriverDelivery {
	m := &mq.Message{}
	undecodable := false
	switch s.meta {
	case metaEnvelope, metaAdaptive:
		// The two modes differ in ONE place: adaptive asks whether this
		// record is an envelope and portable already knows that it is. What
		// they must not differ in is what happens to a record that IS one,
		// so the decode and its failure are shared.
		var raw mq.Message
		Decode(&raw, msg, s.prefix)
		// The marker and never the body: a native value that happens to be
		// a valid envelope is a payload, and decoding it as metadata would
		// hand the application bytes nobody published.
		if s.meta == metaAdaptive && !Enveloped(msg) {
			*m = raw
			break
		}
		if err := s.b.env.Unwrap(m, &raw); err != nil {
			// The record says it is an envelope and it will not decode, so
			// it is corrupt or written under wider limits than this
			// consumer accepts. There is no settlement that can express
			// "undecodable", so the specification makes it a background failure and the
			// record is surfaced as it arrived — which is the honest answer
			// only because it is REPORTED: a marked record delivered as its
			// own bytes with nothing counting it is the mis-decode this
			// marker exists to prevent, wearing the other hat.
			s.decodeFailures.Add(1)
			s.b.failed(&s.decodePath, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, msg.Topic), s.groupID, err))
			undecodable = true
			*m = raw
		} else {
			m.Topic = raw.Topic
			carryProvenance(m, &raw)
		}
	case metaStrict, metaDrop:
		Decode(m, msg, s.prefix)
	}
	if !undecodable {
		s.b.recovered(&s.decodePath)
	}
	if a := Attempt(msg); a > attempt {
		attempt = a
	}
	now := s.b.now()
	// Only a first delivery's time is the message's first delivery time: a
	// record a retry topic holds is a later attempt of it.
	if _, ok := p.firstAt[msg.Offset]; !ok && attempt <= 1 {
		p.firstAt[msg.Offset] = now
	}
	p.inflight++
	return mq.DriverDelivery{
		Message: m,
		Info: mq.DeliveryInfo{
			Topic:        m.Topic,
			Source:       msg.Topic,
			Subscription: s.groupID,
			ReceivedAt:   now,
			Attempt:      attempt,
			Redelivered:  attempt > 1,
			Partition:    int32(msg.Partition),
			HasPartition: true,
			Offset:       msg.Offset,
			HasOffset:    true,
			// LeaseExpires is the zero time and Sequence is unset: the specification makes
			// both "the broker does not say", which is the truth here. Kafka
			// grants no per-record lease and its sequence IS the offset.
		},
		Token:  uint64(p.slot),
		Native: msg,
		Gen:    p.tr.Gen(),
	}
}

// state reports whether this source may hand out anything at all.
func (s *source) state(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return mq.ErrClosed
	case s.stopped != nil:
		return s.stopped
	default:
		return nil
	}
}

// Settler settles this source's deliveries.
func (s *source) Settler() mq.Settler { return &settler{s: s} }

// Close stops the consumer, commits what is safe, wakes a parked Fetch and
// abandons everything it still held. It is idempotent.
//
// The order is the one that gets the last commit made. Closing the consumer
// group makes kafka-go end the live generation and WAIT for the functions that
// generation started — which is where this driver's own sequence runs, so
// the final commit happens inside group.Close() while the coordinator
// connection is still open. Cancelling the source's context first would kill
// the generation loop before that, and everything completed since the last
// tick would be redelivered.
func (s *source) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.cond.Broadcast()
		s.signalReleased()
		s.mu.Unlock()
		if s.group != nil {
			err = s.group.Close()
		}
		s.cancel()
		s.wg.Wait()
		s.b.forget(s, nil)
		// A closed source neither rejoins, commits nor decodes again, so a
		// failure of any of them is no longer the backend's. Its partition
		// readers cleared their own as they ended.
		s.b.recovered(&s.genPath)
		s.b.recovered(&s.commitPath)
		s.b.recovered(&s.decodePath)
		s.b.recovered(&s.topicPath)
	})
	return err
}

// commitLoop commits the watermark every CommitInterval.
//
// It is what makes the at-least-once window a bounded, configurable thing
// rather than "until the process ends". A commit per completion would cost a
// round trip per record; a commit only at Close would redeliver a whole
// process's worth of work.
func (s *source) commitLoop() {
	defer s.wg.Done()
	t := time.NewTicker(s.b.cfg.CommitInterval)
	defer t.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-t.C:
			if err := s.commitNow(s.ctx); err != nil && !errors.Is(err, mq.ErrClosed) {
				s.b.failed(&s.commitPath, err)
			}
		}
	}
}

// commitNow commits every partition whose watermark has advanced and every
// start this source owes, and waits for the answer.
//
// A source with no live generation commits nothing, and that is not a
// shortcoming to work around: kafka-go's OffsetCommit carries the generation
// and the member id, so an offset committed between generations would be
// refused by the coordinator — or, worse, accepted for a generation this
// member no longer holds.
//
// With nothing to commit the source's commits are working, unless a start is
// still owed or no generation has begun: a failure on the path is then the
// open's, and it stands until a member of the group has the partitions.
func (s *source) commitNow(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	gen := s.cur
	offsets := s.pendingCommitsLocked(nil)
	settled := s.gens > 0 && len(s.owed) == 0
	s.mu.Unlock()
	if gen == nil || len(offsets) == 0 {
		if settled {
			s.b.recovered(&s.commitPath)
		}
		return nil
	}
	return s.commit(gen, offsets)
}

// commitStarts commits the starts this source owes, before a record of their
// partitions is handed out. A commit that fails is reported, and the starts
// stay owed.
func (s *source) commitStarts(ctx context.Context) {
	s.mu.Lock()
	owing := len(s.owed) > 0
	s.mu.Unlock()
	if !owing {
		return
	}
	if err := s.commitNow(ctx); err != nil && ctx.Err() == nil {
		s.b.failed(&s.commitPath, err)
	}
}

// startResolved keeps the start a partition's reader has resolved, so that it
// is committed, and so that a later generation starts the partition there
// again if no commit of it has landed.
func (s *source) startResolved(partition int, off int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startAt[partition] = off
	s.owed[partition] = off
}

// pendingCommits collects the offsets a commit would carry. With only non-nil
// it collects just those partitions, which is what the end of a generation
// needs.
func (s *source) pendingCommits(only map[int]bool) map[string]map[int]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingCommitsLocked(only)
}

// pendingCommitsLocked is pendingCommits with s.mu held. A partition's
// watermark stands in for the start it owes once it has passed it.
func (s *source) pendingCommitsLocked(only map[int]bool) map[string]map[int]int64 {
	pending := map[int]int64{}
	for p, at := range s.owed {
		if at >= 0 && (only == nil || only[p]) {
			pending[p] = at
		}
	}
	for _, p := range s.order {
		if !p.dirty || (only != nil && !only[p.partition]) {
			continue
		}
		if wm := p.tr.Watermark(); wm > p.committed {
			pending[p.partition] = wm
		}
	}
	if len(pending) == 0 {
		return nil
	}
	return map[string]map[int]int64{s.topic: pending}
}

// commit performs one synchronous offset commit and records what it carried.
//
// [kgo.Generation.CommitOffsets] takes no context: the round trip is bounded by
// the coordinator connection's own timeout, which is
// [Config.RequestTimeout]. So a caller's deadline does not shorten a commit
// here, which is recorded in the maintenance notes.
func (s *source) commit(gen *kgo.Generation, offsets map[string]map[int]int64) error {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	s.mu.Lock()
	s.keepAheadLocked(offsets[s.topic])
	rewinds := maps.Clone(s.rewinds)
	s.mu.Unlock()
	if len(offsets[s.topic]) == 0 {
		return nil
	}
	err := gen.CommitOffsets(offsets)
	if err != nil {
		if errors.Is(err, kgo.ErrGroupClosed) {
			return mq.ErrClosed
		}
		return s.b.errs.Map(mq.OpAck, TopicOf(s.prefix, s.topic), s.groupID, err)
	}
	s.b.commits.Add(1)
	s.mu.Lock()
	for id, o := range offsets[s.topic] {
		if s.rewinds[id] != rewinds[id] {
			// The reader left the log this offset is of while the commit was
			// on its way ([source.rewind]), so the partition still has the
			// new log's to commit.
			continue
		}
		delete(s.owed, id)
		s.startAt[id] = kgo.FirstOffset
		if p := s.parts[id]; p != nil && o > p.committed {
			p.committed = o
			p.dirty = p.tr.Watermark() > o
		}
	}
	owing := len(s.owed) > 0
	s.mu.Unlock()
	if !owing {
		s.b.recovered(&s.commitPath)
	}
	return nil
}

// keepAheadLocked leaves in a commit only the partitions whose boundary, read
// before the commit was sent, would still move the group forward, and the
// starts still owed. It runs with commitMu held as well as s.mu, so that no
// other commit lands between the check and the send.
//
// The boundary is read and then sent, and the commit loop, Backend.Commit and
// the end of a generation each do both. A boundary at or below the one last
// committed is an older commit that another one overtook, and sending it
// would take the group's position back. A boundary above the tracker's
// watermark was read before the reader re-based the tracker below it, at the
// start of a log that no longer held its position ([source.rewind]): it is an
// offset of the old log, and committed it would have the next reader skip the
// new log's records below it. A start is held to the same rule by being owed:
// a commit that landed since has taken it, and a rewind has replaced it.
func (s *source) keepAheadLocked(pending map[int]int64) {
	maps.DeleteFunc(pending, func(id int, o int64) bool {
		if at, has := s.owed[id]; has && at == o {
			return false
		}
		p := s.parts[id]
		return p == nil || o <= p.committed || o > p.tr.Watermark()
	})
}

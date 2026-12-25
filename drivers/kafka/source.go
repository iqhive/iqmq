package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit/nack"
	"github.com/iqhive/iqmq/driverkit/offset"
)

// The source implements the mandatory consumption surface, and its settler
// implements the batched one.
var _ mq.Source = (*source)(nil)

// tp names one topic partition.
type tp struct {
	topic     string
	partition int32
}

// partState is everything this source knows about one assigned partition.
//
// One partition is owned by one fetch loop, which is what lets the tracker be
// a non-concurrent type: every field here is read and written under the
// source's own mutex.
type partState struct {
	tp tp
	// tr is the partition's offset tracker. Its
	// generation is the delivery generation the specification makes stale settlements
	// detectable with: a revoke or a loss calls Reset, which bumps it.
	tr offset.Tracker
	// slot is this partition's index in the source's stable slice, and is
	// the DriverDelivery.Token every delivery of this partition carries.
	slot int
	// inflight is how many deliveries of this partition have been handed
	// out and not settled. It is what OnPartitionsRevoked waits on.
	inflight int
	// held are the records a block-partition nack put back, each with the
	// time it becomes deliverable again, in offset order
	// ([partState.nextHeldLocked]).
	held []heldRecord
	// backlog are records this source polled and could not track, because
	// the partition's window was full. They are handed out on a later
	// fetch rather than re-fetched, which is what keeps the tracker from
	// ever seeing an offset twice.
	backlog []*kgo.Record
	// paused reports whether the partition is paused at the client.
	paused bool
	// stale reports that this partition's assignment has ended or has just
	// begun again, so nothing of it is dispatched or settled until its
	// next record says where the broker is delivering from. It is what
	// stops a delivery from the previous assignment being settled against
	// this one.
	stale bool
	// draining reports that a revocation has stopped dispatch for this
	// partition and is waiting for its in-flight deliveries. They are still
	// settled — the wait is for exactly that — until the revocation reads
	// the boundary it commits ([source.lastBoundary]).
	draining bool
	// dirty reports that the watermark has advanced since the last commit.
	dirty bool
	// committed is the watermark the last successful commit carried.
	committed int64
	// epoch is the leader epoch of the newest record seen, which a commit
	// carries so that the broker can detect a truncation.
	epoch int32
	// firstAt is when each in-flight record was first delivered, which
	// the iqmq-first-delivered-at header reports. It holds a record only
	// when this source handed it out as its first attempt.
	firstAt map[int64]time.Time
}

// heldRecord is a record a block-partition nack put back into the partition.
type heldRecord struct {
	rec     *kgo.Record
	due     time.Time
	attempt uint32
	// pause is the plan's Pause: nothing later of the partition is handed
	// out until this record has been handed out again.
	pause bool
}

// source is one open subscription: its own group client, one tracker per
// assigned partition, and the commit loop.
type source struct {
	b        *Backend
	cl       *kgo.Client
	topic    string // the Kafka topic, with the configured prefix
	group    string
	prefix   string
	meta     metadataMode
	strategy nack.Strategy
	cfg      mq.SourceConfig
	trcfg    offset.Config
	// fetchPath, commitPath and topicPath are the health paths of the source's
	// fetches, with the records they carry, of its commits, and of a topic that
	// does not exist ([paths]).
	fetchPath, commitPath, topicPath healthPath
	// recordFailures counts the records this source could not track or
	// decode, under mu, so that a poll can tell whether a record has failed
	// since the fetch path's latest failure ([source.absorb]).
	recordFailures uint64
	// quiet is how long the polls since the fetch path's latest failure have
	// waited, under mu, and quietFrom is recordFailures when they began
	// ([source.absorb]).
	quiet     time.Duration
	quietFrom uint64
	// unfetched are the partitions whose fetches fail, as far as the polls
	// have shown, under mu ([fetchFailure]). While there is one, the fetch
	// path stays failing.
	unfetched map[tp]*fetchFailure
	// retryAt is when franz-go will have tried again whatever has failed so far,
	// under retryMu ([source.backoff]).
	retryMu sync.Mutex
	retryAt time.Time

	// ctx is cancelled by Close, which is how the specification's "Close unblocks
	// blocked operations" reaches a parked poll.
	ctx    context.Context
	cancel context.CancelFunc

	mu sync.Mutex
	// released wakes a revocation waiting for its partitions to drain
	// ([source.waitInflight]): a delivery was settled, a revocation ended,
	// or the source closed. The wait is its only reader, so one buffered
	// signal is enough and a sender never blocks ([source.signalReleased]).
	released chan struct{}
	parts    map[tp]*partState
	order    []*partState
	// toFlush are the partitions whose client-side pause a locked section
	// changed. flushPauses applies each one's paused flag as it stands when
	// the flush runs, with the mutex NOT held: a franz-go call made under
	// s.mu could deadlock against a rebalance callback that is waiting for
	// it.
	toFlush []tp
	// flushMu orders the flushes. A flush reads the decisions under s.mu
	// and applies them after it, so two flushes left unordered could apply
	// an older decision last and leave the client paused for good.
	flushMu sync.Mutex
	// commitMu orders the commits the same way, for the same reason: see
	// [source.stillAheadLocked].
	commitMu sync.Mutex
	// stopped is the reason Fetch refuses, set by a stop-the-consumer nack.
	stopped error
	// wakePoll cancels the poll that is waiting in PollFetches, and is nil
	// when none is. A settlement that frees local work calls it: the waiting
	// poll is the only thing that would hand that work out, and a partition
	// with a backlog stays paused, so the broker never ends the wait itself.
	wakePoll context.CancelFunc
	// woken records a wake-up that came while no poll was waiting, so the
	// next poll returns at once instead of waiting past it. takeLocal clears
	// it: it sees everything a settlement before it freed.
	woken bool

	// startAt is where this source starts each partition the group has no
	// position on, under mu: what the open resolved, or, for a partition the
	// open could not read, what was read when the group assigned it, or, for one
	// whose log lost records, where it goes on ([source.oweLocked]). Once the group
	// has a position on a partition it is the beginning of the log ([logStart]).
	startAt map[int32]kgo.EpochOffset
	// held is how many partitions the topic had at the open: none when it did
	// not exist, and -1 when the broker did not say. The partitions from there
	// on are newer than the open ([source.startLocked]).
	held int32
	// owed are the starts this source has yet to commit, under mu: one for
	// every partition assigned to it that the group has no position on, or whose
	// log lost records ([source.oweLocked]), until a commit of the partition lands.
	// A start nobody could read is negative until the partition's first record
	// shows it.
	//
	// The open commits the start of a subscription no consumer is connected
	// to. A live group refuses that, and the start stays owed: this source
	// commits it as a member of the group, before franz-go fetches a record of
	// the partition, and again with every later commit, a revocation's among
	// them. Owed by nobody, a record still unsettled when its partition moved,
	// and everything published while the subscription had no consumer, was
	// skipped by the next one, which resolved its own start.
	owed map[int32]kgo.EpochOffset
	// began is where each partition this source has is to go on from, under mu,
	// until a record of it comes: the group's position on it, the start this
	// source owes, or where a loss of records left it ([source.rewind]).
	//
	// A record from below that says that the log has lost records meanwhile
	// ([source.ensurePartLocked]). franz-go goes on from the beginning of a log
	// that ends below the offset, and reports nothing when it had consumed none of
	// the partition's records.
	began map[int32]int64
	// holds are the partitions the group has assigned this source, nil until it
	// has assigned it some or none, and unplaced those of them whose committed
	// positions franz-go has not handed it yet, both under mu. What this source
	// owes is not known until both say so.
	holds, unplaced map[int32]bool
	// looking ends the look for the topic that the last assignment started, under
	// mu, and is nil when it started none ([source.checkTopic]).
	looking context.CancelFunc
	// shown is set when a poll has shown where a partition starts, because
	// nobody could read its start before or because its log lost records
	// ([source.oweLocked]), until that start is committed.
	shown atomic.Bool
	// rewinds counts the starts that [source.oweLocked] has put in place of a
	// position or of another start, under mu, so that a commit can tell whether
	// one was replaced while it was on its way.
	rewinds uint64
	// ready is closed once cl is set. The group can assign partitions before
	// newSource has the client in hand, and their starts are committed
	// through it.
	ready chan struct{}

	// polling is the poll under way, and nil when none is: see [poll].
	polling *poll

	closeOnce sync.Once
	closed    bool
	wg        sync.WaitGroup
}

// newSource builds the group client and starts the commit loop.
func (b *Backend) newSource(ctx context.Context, cfg mq.SourceConfig, topic string, meta metadataMode) (*source, error) {
	strategy, err := nack.New(b.cfg.Nack, b.cfg.NackConfig)
	if err != nil {
		return nil, err
	}
	s := &source{
		b: b, topic: topic, group: cfg.Subscription, prefix: b.cfg.TopicPrefix,
		meta: meta, strategy: strategy, cfg: cfg,
		trcfg:   b.trackerFor(cfg.Prefetch),
		parts:   map[tp]*partState{},
		startAt: map[int32]kgo.EpochOffset{}, owed: map[int32]kgo.EpochOffset{},
		began: map[int32]int64{}, unplaced: map[int32]bool{},
	}
	s.released, s.ready = make(chan struct{}, 1), make(chan struct{})
	s.ctx, s.cancel = context.WithCancel(context.Background())
	// A Kafka group has a durable position, and this is what makes it exist
	// before the first record is consumed: the resolved start position is
	// committed for every partition that has none, so a subscription that
	// was opened and closed without consuming anything still remembers
	// where it was. A live group refuses that commit, and the source then
	// makes it itself as a member ([source.owed]).
	//
	// It is bounded as an Admin call is: the commit is soft about failure,
	// and its wait for a coordinator that is not ready yet, like its reads of
	// a start position the broker cannot list yet, runs until its context
	// ends, so under the caller's own context with no deadline a coordinator
	// that never finished loading held the open for ever.
	rctx, release := b.bound(ctx)
	// The listing below answers with what this finds. It has half the time, so
	// that one broker that does not answer leaves some for the start position.
	lctx, looked := halfOf(rctx)
	_ = b.lookForTopic(lctx, topic)
	looked()
	start, err := b.ensureGroupPosition(rctx, topic, cfg.Subscription, cfg.Start.Resolve())
	release()
	if err != nil {
		err = b.startFailed(mq.OpOpen, cfg.Topic, cfg.Subscription, err)
		if !unknownTopic(err) {
			s.cancel()
			return nil, err
		}
		// The topic does not exist yet, and holds nothing until it does.
		b.failed(&s.topicPath, err)
	}
	// Kept for every start kind, so that a live group starts exactly where
	// an empty one would have had committed for it: "latest" as of now
	// rather than as of an assignment that may land after the caller has
	// published, and a sequence clamped into the log as it was when the
	// subscription was opened.
	for _, o := range start.offsets {
		s.startAt[o.Partition] = kgo.EpochOffset{Epoch: o.LeaderEpoch, Offset: o.At}
	}
	for _, p := range start.positions {
		s.startAt[p] = logStart
	}
	s.held = start.held
	if err := start.failure(); err != nil {
		b.failed(&s.commitPath, b.startFailed(mq.OpOpen, cfg.Topic, cfg.Subscription, err))
	}
	cl, err := kgo.NewClient(b.groupOptions(s, cfg, topic)...)
	if err != nil {
		s.cancel()
		// A start position whose commit failed above was this source's,
		// and no Close will clear it.
		b.recovered(&s.commitPath)
		b.recovered(&s.topicPath)
		return nil, b.errs.Map(mq.OpOpen, cfg.Topic, cfg.Subscription, err)
	}
	s.cl = cl
	close(s.ready)
	if b.cfg.CommitInterval > 0 {
		s.wg.Add(1)
		// The loop's context is the SOURCE's, not the caller's: it
		// outlives the call that opened the source and is cancelled by
		// Close, which is what makes Close able to stop it. Passing the
		// opening context would tie a background loop to a construction
		// call's deadline.
		go s.commitLoop() //nolint:contextcheck // the loop's lifetime is the source's, not the opening call's
	}
	return s, nil
}

// trackerFor is the tracking window one partition gets.
//
// The pause thresholds default to twice the prefetch rather than to the
// window, which is the difference between a pause that protects the driver
// and one that never fires: the window's own default is 65,536 offsets, and a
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

// groupOptions turns the configuration into the group client's options,
// after the backend's reach: the client reaches the cluster as the producer
// does, the caller's client's own way when the caller built the producer.
//
// Two of them are the row's own requirements and neither is franz-go's
// default: cooperative-sticky, so that a rebalance does not stop the world for
// partitions nobody is taking away, and auto-commit OFF, because the commit
// is the acknowledgement and a client that committed on a timer would
// acknowledge records the application has not finished.
//
// BlockRebalanceOnPoll is the third, and it is what makes the rest of this
// file safe: the rebalance callbacks run only while this source is NOT inside
// a poll, so they can take the source's mutex without racing the fetch that
// is filling it.
//
// The start position and the reset are two offsets, as franz-go keeps them.
// The start offset is where a partition the group has no position for
// starts. The reset offset is where a position the log no longer holds
// resumes, and it is the log's earliest offset, as on the kafka-go driver:
// a position that retention passed while the group was down or lagging is
// one whose every record left is undelivered, and a log that lost records
// under the consumer starts again from what it holds. The start position used
// to be both, and since ConsumeResetOffset alone sets franz-go's start offset
// too, a position below the log start resumed at the start position: under
// "latest", the end of the log, skipping every record still there.
//
// franz-go keeps the broker answers it retries to itself unless it is told not
// to. That a topic was deleted is one of them, and without it the health was
// Ready for as long as a consumer had nothing left to read
// ([source.fetchErr]).
func (b *Backend) groupOptions(s *source, cfg mq.SourceConfig, topic string) []kgo.Opt {
	opts := append(slices.Clip(b.reach),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(cfg.Subscription),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(s.onAssigned),
		kgo.OnPartitionsRevoked(s.onRevoked),
		kgo.OnPartitionsLost(s.onLost),
		kgo.ConsumeStartOffset(noPosition),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AdjustFetchOffsetsFn(s.adjustStart),
		kgo.KeepRetryableFetchErrors(),
		kgo.RetryBackoffFn(s.backoff),
		kgo.FetchMaxWait(b.cfg.FetchMaxWait),
		kgo.SessionTimeout(b.cfg.SessionTimeout),
		kgo.RebalanceTimeout(b.cfg.RebalanceTimeout),
		kgo.HeartbeatInterval(b.cfg.HeartbeatInterval),
		kgo.WithHooks(&clientHooks{b: b}),
	)
	if b.cfg.FetchMaxBytes > 0 {
		opts = append(opts, kgo.FetchMaxBytes(b.cfg.FetchMaxBytes))
	}
	if b.cfg.InstanceID != "" {
		opts = append(opts, kgo.InstanceID(b.cfg.InstanceID))
	}
	if b.cfg.ReadCommitted {
		opts = append(opts, kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	}
	if b.cfg.RequestTimeout > 0 {
		opts = append(opts, kgo.RequestTimeoutOverhead(b.cfg.RequestTimeout))
	}
	return opts
}

// noPosition is the start offset franz-go is given, which it hands to
// [source.adjustStart] for a partition the group has no position on. It only
// stands for that: adjustStart puts each such partition where it starts. No
// committed position equals the end of the log, while a position committed
// without a leader epoch could equal a start by sequence, and one that did was
// taken for no position and moved.
var noPosition = kgo.NewOffset().AtEnd()

// logStart is the beginning of a partition's log, where a source starts a
// partition that is newer than its open. franz-go goes on from the earliest
// record left when retention has taken the first.
//
// A partition the group had a position on, and has none on now, counts as newer
// too. A group keeps its positions on a topic for as long as it consumes it, and
// loses them with the topic, so the topic was deleted and made again. What the
// open resolved or found is an offset of the old log, and a start there skipped
// as many records of the new one. A subscription that was deleted while its
// consumer was cut off from the group looks the same, and that consumer reads
// its topic from the beginning again.
var logStart = kgo.EpochOffset{Epoch: -1}

// adjustStart puts each newly assigned partition that the group has no position
// on where this source starts it, and commits those starts ([source.owed])
// before franz-go fetches a record of them. A partition that has a position
// starts there and is left alone, whatever the consumer's start position is.
//
// A partition starts where the start position was when the subscription was
// OPENED, and not where it is at the assignment. For "latest" those are
// different records. Assignment follows a rebalance, and a caller that opened a
// consumer and then published is owed what it published; resolving the end of
// the log afterwards skips it. The commit [Backend.ensureGroupPosition] makes
// normally hides the difference, and a live group refuses that commit: a Kafka
// group spans topics, so reusing a subscription name on a second topic is
// enough. Every conformance scenario's subscription is called "conformance", and
// nightly run 35678720257 lost a scenario's only message, or the start of a
// burst, whenever an earlier scenario's member was still in the group. For a
// sequence it is the clamp: an empty group commits the sequence clamped into
// the log as it was at opening, and a live group starts there too.
//
// A partition the topic did not have then starts at its beginning
// ([source.startLocked]), and so does one whose position the group has lost
// since ([logStart]).
//
// A start the open could not read is read here, once, so that one partition
// that cannot be read holds up the others for no longer than that. If it still
// cannot be, the failure is reported on the source's commit path, as the open's
// is, and franz-go starts the partition itself ([startOffset]).
//
// franz-go cancels ctx when the group session ends, and fetches the positions
// again in the next one if this returns an error. Without one it would assign
// the partitions as they were left.
func (s *source) adjustStart(ctx context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	parts := offsets[s.topic]
	start := s.cfg.Start.Resolve()
	read, err := s.readStarts(ctx, parts, start)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		s.b.failed(&s.commitPath, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, s.topic), s.group, err))
	}
	s.mu.Lock()
	for p, o := range parts {
		delete(s.unplaced, p)
		if o != noPosition {
			s.startAt[p] = logStart
			s.began[p] = o.EpochOffset().Offset
			continue
		}
		if at, ok := read.Lookup(s.topic, p); ok {
			s.startAt[p] = kgo.EpochOffset{Epoch: at.LeaderEpoch, Offset: at.At}
		}
		at, known := s.startLocked(p)
		if !known {
			parts[p] = startOffset(start)
			s.owed[p] = kgo.EpochOffset{Epoch: -1, Offset: -1}
			continue
		}
		parts[p] = kgo.NewOffset().At(at.Offset)
		s.owed[p] = at
		s.began[p] = at.Offset
	}
	s.mu.Unlock()
	s.commitStarts(ctx)
	return offsets, nil
}

// commitStarts commits the starts this source owes, before a record of their
// partitions is handed out, and is bounded as an Admin call is. A commit that
// fails is reported, and the starts stay owed.
func (s *source) commitStarts(ctx context.Context) {
	cctx, release := s.b.bound(ctx)
	defer release()
	if err := s.commitNow(cctx); err != nil && ctx.Err() == nil && !errors.Is(err, mq.ErrClosed) {
		s.b.failed(&s.commitPath, err)
	}
}

// startLocked is where this source starts a partition the group has no position
// on, with s.mu held, and false while nobody has been able to read it.
//
// A partition the topic did not have at the open starts at its beginning
// whatever the start position: it held nothing then, and everything in it was
// published since. Such a start used to be read at the assignment, which comes
// seconds after a new topic appears and up to franz-go's MetadataMaxAge (5
// minutes by default) after a new partition does, and skipped what was
// published before that.
func (s *source) startLocked(partition int32) (kgo.EpochOffset, bool) {
	if at, known := s.startAt[partition]; known {
		return at, true
	}
	return logStart, s.held >= 0 && partition >= s.held
}

// readStarts reads the start position, as it is now, of the partitions in
// parts that the group has no position on and the open could not read. It asks
// once and is bounded as an Admin call is.
func (s *source) readStarts(ctx context.Context, parts map[int32]kgo.Offset, start mq.StartPosition) (kadm.Offsets, error) {
	var unread []int32
	s.mu.Lock()
	for p, o := range parts {
		if _, known := s.startLocked(p); o == noPosition && !known {
			unread = append(unread, p)
		}
	}
	s.mu.Unlock()
	read := make(kadm.Offsets)
	if len(unread) == 0 {
		return read, nil
	}
	rctx, release := s.b.bound(ctx)
	defer release()
	_, err := s.b.readStartOffsets(rctx, s.topic, unread, start, read)
	return read, err
}

// startOffset maps the start position onto the offset franz-go is to start a
// partition at when neither the open nor its assignment could read where that
// is ([source.adjustStart]), which health reports.
//
// franz-go asks for a relative offset until the broker answers, so for
// "latest" it is the end of the log once the broker can say, and a record
// published after the open and before that is not delivered. A sequence is
// fetched from as it is: one below the log start then starts at the log start,
// and one beyond the end of the log at the log's earliest offset too, where
// franz-go resumes a position outside the log, so the whole log is delivered. A
// sequence beyond the range of a Kafka offset is the end of the log.
func startOffset(start mq.StartPosition) kgo.Offset {
	o := kgo.NewOffset()
	switch start.Kind() {
	case mq.StartKindEarliest:
		return o.AtStart()
	case mq.StartKindTime:
		return o.AfterMilli(start.Time().UnixMilli())
	case mq.StartKindSequence:
		if start.Sequence() > math.MaxInt64 {
			return o.AtEnd()
		}
		return o.At(int64(start.Sequence()))
	case mq.StartKindLatest, mq.StartKindUnset:
		return o.AtEnd()
	default:
		return o.AtEnd()
	}
}

// Fetch blocks until at least one delivery is available, ctx is done or the
// source is closed, and fills dst(n].
//
// The order it looks in is the order that keeps a partition's records in
// order: the records a nack is holding for redelivery first, then the records
// a full tracking window made it keep back, then the broker. A fetch that went
// to the broker first would hand out a later offset before the earlier one it
// is already holding.
func (s *source) Fetch(ctx context.Context, dst []mq.DriverDelivery) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	for {
		if err := s.state(ctx); err != nil {
			return 0, err
		}
		n := s.takeLocal(dst)
		s.flushPauses()
		if n == 0 {
			var err error
			n, err = s.poll(ctx, dst)
			s.flushPauses()
			if err != nil {
				return 0, err
			}
		}
		if n > 0 {
			if s.shown.Swap(false) {
				s.commitStarts(ctx)
			}
			return n, nil
		}
		// Nothing came back: either the context is done, the source is
		// closing, a held record became due while the poll waited, or a
		// settlement freed records the source was already holding. The
		// loop re-checks all four.
	}
}

// poll is one PollFetches call, which runs on a goroutine of its own so that a
// Fetch can stop waiting for it.
//
// franz-go starts and ends a poll only between rebalance callbacks, and its
// wait for one to finish does not watch the poll's context. A revocation's
// callback waits up to [Config.RevokeWait] for deliveries to settle, so a
// Fetch that made the call itself outlived its context by as much, and a
// caller that settles on the goroutine it receives on could not settle the
// deliveries the callback was waiting for.
//
// A source has one poll at a time. A Fetch that stops waiting abandons the
// poll it waited for, and the next Fetch waits for that one before it starts
// another, so however many Fetches end during a revocation, one goroutine is
// left. The source owns it: Close ends the poll and waits for it.
//
// What a poll returns is absorbed while franz-go still holds rebalances back
// for it, by the Fetch that waited or, for an abandoned poll, by the poll's
// own goroutine, which puts the records in the source's backlog for the next
// Fetch. So no revocation comes between the records and the state it has to
// clear, and no record an abandoned poll brought is lost.
type poll struct {
	// done is closed once the poll has returned and, when it was abandoned,
	// once its records are absorbed.
	done    chan struct{}
	fetches kgo.Fetches
	waited  time.Duration
	// returned and abandoned are under the source's mu. Whichever is set
	// first decides who absorbs the poll.
	returned, abandoned bool
	// err is what absorbing an abandoned poll answered, read after done.
	err error
}

// startPoll starts a poll under pctx, or returns the abandoned one that is
// still under way or whose answer no Fetch has taken yet.
func (s *source) startPoll(pctx context.Context) (*poll, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, mq.ErrClosed
	}
	if s.polling != nil {
		return s.polling, nil
	}
	p := &poll{done: make(chan struct{})}
	s.polling = p
	s.wg.Add(1)
	go s.runPoll(pctx, p)
	return p, nil
}

// runPoll is a poll's goroutine.
func (s *source) runPoll(pctx context.Context, p *poll) {
	defer s.wg.Done()
	defer close(p.done)
	started := time.Now()
	fetches := s.cl.PollFetches(pctx)
	waited := time.Since(started)
	s.mu.Lock()
	p.fetches, p.waited, p.returned = fetches, waited, true
	abandoned := p.abandoned
	s.mu.Unlock()
	if abandoned {
		_, p.err = s.absorbPoll(p, nil)
		s.flushPauses()
	}
}

// endPoll is what a Fetch does with the poll it waited for, whether the poll
// ended or the Fetch's own wait did: it takes the records, or abandons the
// poll, or leaves one an earlier Fetch abandoned as it is.
func (s *source) endPoll(p *poll, dst []mq.DriverDelivery) (int, error) {
	s.mu.Lock()
	if p.abandoned {
		defer s.mu.Unlock()
		select {
		case <-p.done:
			s.polling = nil
			return 0, p.err
		default:
			return 0, nil
		}
	}
	if !p.returned {
		p.abandoned = true
		s.mu.Unlock()
		return 0, nil
	}
	s.polling = nil
	s.mu.Unlock()
	return s.absorbPoll(p, dst)
}

// absorbPoll hands a poll's records to dst, and to the backlog what does not
// fit, and lets the group rebalance again.
//
// AllowRebalance is the obligation BlockRebalanceOnPoll creates, and it is
// deferred rather than called at the end of the happy path: a member that
// forgot it under an error would hold the group's rebalance until the
// coordinator's rebalance timeout and then be kicked out of the group, which
// looks to the application like its consumer stopped for no reason.
func (s *source) absorbPoll(p *poll, dst []mq.DriverDelivery) (int, error) {
	defer s.cl.AllowRebalance()
	s.fetched(p.fetches, p.waited)
	failed, err := s.fetchErr(p.fetches)
	if err != nil {
		return 0, err
	}
	if failed {
		s.logsLost(p.fetches)
	}
	return s.absorb(p.fetches, dst, failed, p.waited)
}

// fetchFailure is a partition whose fetches fail, as far as the polls have
// shown: they have brought its failure, and nothing since that says it was
// fetched. A failure that franz-go puts on no partition, such as a group the
// consumer may not join, is kept under the topic and the number it comes with.
//
// franz-go does not tell a poll about a fetch that brought nothing, so an idle
// partition is only seen to work again by its failure not coming back. And
// franz-go waits before it fetches a partition that failed again, longer after
// each failure in a row and up to five seconds, while it goes on fetching the
// others. Until that fetch can have been answered, a poll without the failure
// says nothing about the partition, whatever records it brings. Reading it as
// a recovery left the health Ready for most of the time that a partition could
// not be read.
type fetchFailure struct {
	// failures is how many polls in a row have brought the failure.
	failures int
	// until is when a poll without the failure first says something.
	until time.Time
	// drained is set once a poll has ended after until. franz-go holds a
	// broker's next fetch back until a poll has taken the last one, so that
	// poll may only have let the partition's fetch go out.
	drained bool
}

// missingAfter is how many fetches of a partition in a row have to be answered
// that the broker does not have it before the health says so. A broker answers
// so for a moment too when it has not learned yet of a new topic, or of a
// partition that moved to it. franz-go fetches again after about a quarter of
// a second and then half a second, so a third such answer comes within about a
// second of the first.
const missingAfter = 3

// backoff is how long franz-go waits before it tries again after so many
// failures in a row. It notes when that will be, with a quarter of the wait
// allowed for the answer.
//
// The polls cannot tell how often a partition has failed. franz-go counts every
// fetch, and drops a failed one that no poll has taken when its fetch session
// ends, as it does at an assignment and when a topic was made again. Reckoned
// from the failures the polls had brought, the wait was over before the next
// fetch went out, and each failure counted as the first.
func (s *source) backoff(failures int) time.Duration {
	wait := s.b.backoff(failures)
	again := time.Now().Add(wait + wait/4)
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	if again.After(s.retryAt) {
		s.retryAt = again
	}
	return wait
}

// fetched drops from unfetched the partitions a poll shows to work: one it
// brought records of, and one whose failure would have come back by now.
func (s *source) fetched(fetches kgo.Fetches, waited time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.unfetched) == 0 {
		return
	}
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) > 0 {
			delete(s.unfetched, tp{p.Topic, p.Partition})
		}
	})
	s.retryMu.Lock()
	again := s.retryAt.Add(s.b.cfg.FetchMaxWait)
	s.retryMu.Unlock()
	now := time.Now()
	if now.Before(again) {
		return
	}
	for key, f := range s.unfetched {
		switch {
		case now.Before(f.until):
		case key.topic != "" && s.unplaced[key.partition]:
			// The group did not say where the partition starts. franz-go
			// says that once, and fetches none of the partition until the
			// group assigns it again.
		case f.drained || waited >= s.b.cfg.FetchMaxWait:
			delete(s.unfetched, key)
		default:
			f.drained, f.until = true, now.Add(s.b.cfg.FetchMaxWait)
		}
	}
}

// fetchFailed records a failure a poll brought for key, and returns whether it
// is one for the health to report.
//
// An error on no topic is the group's, or that of franz-go's metadata, and says
// that it cannot go on. Of the answers on a partition that franz-go retries,
// only that the broker does not have the partition is reported, and then the
// [missingAfter]th in a row: the others are a leader that moved and the like,
// and franz-go deals with them. The same answer from the group, asked for the
// partition's committed position, comes once and is not retried.
//
// The partition's next fetch goes out after franz-go's backoff for this many
// failures, which is jittered, so the wait allowed for is the one after another
// failure. The fetch before it, of the broker's other partitions, may take a
// whole Config.FetchMaxWait to end first. This is for the waits franz-go does
// not ask [source.backoff] about, those between two reads of its metadata among
// them.
func (s *source) fetchFailed(key tp, err error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.unfetched[key]
	if f == nil {
		if s.unfetched == nil {
			s.unfetched = map[tp]*fetchFailure{}
		}
		f = &fetchFailure{}
		s.unfetched[key] = f
	}
	f.failures++
	f.drained, f.until = false, time.Now().Add(s.b.backoff(f.failures+1)+s.b.cfg.FetchMaxWait)
	if key.topic == "" || !kerr.IsRetriable(err) {
		return true
	}
	return unknownTopic(err) && (f.failures >= missingAfter || s.unplaced[key.partition])
}

// poll asks the broker once and absorbs what it returns, or returns nothing
// as soon as ctx ends, the source closes, a held record is due or a settlement
// frees local work, whatever franz-go is doing ([poll]).
func (s *source) poll(ctx context.Context, dst []mq.DriverDelivery) (int, error) {
	pctx, cancel := context.WithCancel(ctx)
	// Go has no way to derive a context from two parents, and the specification
	// requires Close to unblock a parked Fetch as well as the caller's own
	// cancellation. AfterFunc on the source's context is the merge, and it
	// costs no goroutine.
	stop := context.AfterFunc(s.ctx, cancel) //nolint:contextcheck // the merge of the caller's cancellation and Close's
	defer func() { stop(); cancel() }()
	// Armed before nextDue is read, so that a redelivery held after this
	// point either wakes the poll or is in the deadline below.
	if !s.armWake(cancel) {
		return 0, nil
	}
	defer s.disarmWake()
	// A held record is waiting: the poll must not outlast it, or a partition
	// whose only work is a redelivery would wait for the fetch timeout
	// instead of for the delay the nack asked for.
	due, held := s.nextDue()
	if held && s.b.clock == nil {
		var dcancel context.CancelFunc
		pctx, dcancel = context.WithDeadline(pctx, due)
		defer dcancel()
	}
	if held && s.b.clock != nil {
		defer s.cancelAtDue(pctx, cancel, due)()
	}
	// PollFetches rather than PollRecords, and the difference is the whole
	// of the specification's "one blocking wait then a non-blocking drain".
	//
	// franz-go buffers each fetch RESPONSE separately, and PollRecords
	// serves one response at a time: a Kafka fetch returns as soon as one
	// byte is available, so the first response of a burst routinely holds
	// a single record and the second holds the rest. A driver built on
	// PollRecords therefore fills one slot of a caller's batch and looks
	// as though it cannot batch at all — which is what the
	// BatchReceive scenario caught. PollFetches takes everything buffered,
	// and what will not fit in the caller's slice goes into the
	// per-partition backlog the tracking window already needed.
	p, err := s.startPoll(pctx)
	if err != nil {
		return 0, err
	}
	select {
	case <-p.done:
	case <-pctx.Done():
	}
	return s.endPoll(p, dst)
}

// cancelAtDue ends a poll with cancel when the driver's clock reaches due,
// and returns the function that stops the wait, which poll defers.
//
// A context's deadline is a wall-clock time, and due is on Config.Clock: a
// clock ahead of the wall clock held a redelivery the clock had made due until
// a record arrived or the Fetch's context ended, and one behind it made the
// poll return at once, again and again, until the clock caught up. Only
// Config.Clock's timer knows when it fires, and franz-go waits on a context,
// so a goroutine joins the two for the poll's length. Without Config.Clock the
// deadline is the wall clock's and poll needs none.
func (s *source) cancelAtDue(pctx context.Context, cancel context.CancelFunc, due time.Time) func() {
	expired, stopTimer := s.b.timer(due.Sub(s.b.now()))
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-expired:
			cancel()
		case <-pctx.Done():
		}
	}()
	return func() {
		stopTimer()
		cancel()
		<-done
	}
}

// fetchErr decides what a fetch's errors mean.
//
// A closed client is the only one that ends the fetch: everything else is
// either a condition franz-go is already recovering from (a rebalance, a
// coordinator move, a leader election) or one partition's problem, and both
// belong in health rather than in the caller's Receive — the rule that a
// background failure surfaces through hooks and health and not only in logs.
//
// failed reports that the poll brought a fetch failure, which it has reported
// on the fetch path ([paths]); [source.absorb] decides when the path works
// again.
func (s *source) fetchErr(fetches kgo.Fetches) (failed bool, err error) {
	if errors.Is(fetches.Err0(), kgo.ErrClientClosed) {
		return false, mq.ErrClosed
	}
	for _, fe := range fetches.Errors() {
		if errors.Is(fe.Err, context.Canceled) || errors.Is(fe.Err, context.DeadlineExceeded) {
			continue
		}
		if errors.Is(fe.Err, kgo.ErrClientClosed) {
			return false, mq.ErrClosed
		}
		if fe.Partition < 0 && unknownTopic(fe.Err) {
			continue // from reading the topic's metadata: see [source.checkTopic]
		}
		if !s.fetchFailed(tp{fe.Topic, fe.Partition}, fe.Err) {
			continue
		}
		sub := s.group
		if unknownTopic(fe.Err) {
			sub = "" // it is the topic that is not there
		}
		s.b.failed(&s.fetchPath, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, fe.Topic), sub, fe.Err))
		failed = true
	}
	return failed, nil
}

// logsLost begins again each partition whose log a poll reports to have lost
// records under this source ([source.rewind]).
//
// It runs before absorb sees any record of the poll: franz-go reports the loss
// before it fetches from where it went back to, but a poll can carry that fetch
// and the report together, the report last. It can carry two reports of one
// partition as well, and the client is where the last one says.
//
// Where the partition is to go on from below that, the client is sent back, and
// the poll's records of the partition are dropped, because they come again behind
// the ones between. franz-go asks for SetOffsets to be called between a poll and
// its AllowRebalance, while no partition can be revoked. It takes the consumer's
// own locks, so s.mu must not be held ([source.flushPauses]).
func (s *source) logsLost(fetches kgo.Fetches) {
	again := map[int32]kgo.EpochOffset{}
	for _, fe := range fetches.Errors() {
		lost, ok := errors.AsType[*kgo.ErrDataLoss](fe.Err)
		if !ok || lost.ResetTo >= lost.ConsumedTo {
			continue
		}
		to := kgo.EpochOffset{Epoch: lost.ResetToEpoch, Offset: lost.ResetTo}
		delete(again, fe.Partition)
		if from := s.rewind(tp{fe.Topic, fe.Partition}, to); from != to {
			again[fe.Partition] = from
		}
	}
	if len(again) == 0 {
		return
	}
	for i := range fetches {
		for _, t := range fetches[i].Topics {
			for j := range t.Partitions {
				if _, dropped := again[t.Partitions[j].Partition]; dropped {
					t.Partitions[j].Records = nil
				}
			}
		}
	}
	s.cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{s.topic: again})
}

// rewind re-bases a partition that the client has moved back to the offset to,
// below the one it had consumed to, because the log lost records under it: the
// topic was made again without topic IDs to tell, or the log was cut. It returns
// where the partition goes on from.
//
// Left as it was, the tracker refused every record from there up to its newest
// offset as out of order, and the record was dropped unseen. The reset also
// bumps the tracker's generation: a delivery handed out before the loss
// carries an offset the log may since have given to another record, and
// completing it could move the watermark, and the commit, past a record
// nobody has processed. After the reset it reports ErrLeaseLost instead. The
// records the source kept back and the redeliveries a nack held are from
// before the loss too, and are discarded. The leader epoch the next commit
// carries is the one the client reset to, because a recreated log numbers its
// epochs again from the start.
//
// At or below the watermark, that offset is owed to the group as a start is
// ([source.oweLocked]). A deleted topic takes the group's positions with it, and a
// position left over from the log as it was says nothing of this one. The group
// had no position until something from there on was settled, so a rebalance before
// that skipped the records nobody had settled: the partition's next owner started
// it at the end of the log.
//
// Above the watermark, the log holds records between the two, and nobody has
// settled the first of them. The partition goes on from the watermark then, and
// that is owed in the same way: a topic made again under another leader comes here
// like a log that was cut, and has taken the group's position with it. Going on
// from above skipped the records between: at once when that offset was committed,
// and otherwise when the first record from there was settled.
//
// franz-go keeps a report for the next poll. By then the partition may have gone
// to another consumer, or have come back from one, and a report from before that
// says nothing of it as it is now: a commit for it moved the position that the
// partition's owner had left. This source has had no record of such a partition
// since, and its first one says where it goes on ([source.ensurePartLocked]).
func (s *source) rewind(key tp, to kgo.EpochOffset) kgo.EpochOffset {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.parts[key]
	if p == nil || p.stale {
		return to
	}
	from := kgo.EpochOffset{Epoch: to.Epoch, Offset: min(to.Offset, p.tr.Watermark())}
	s.oweLocked(key.partition, from)
	p.committed, p.dirty = from.Offset, false
	s.began[key.partition] = from.Offset
	p.tr.Reset(from.Offset)
	p.backlog, p.held = nil, nil
	p.inflight = 0
	p.epoch = to.Epoch
	clear(p.firstAt)
	// A partition paused for a full window is fetched by nothing until it is
	// resumed, and the window it was paused for is gone.
	s.maybeResumeLocked(p)
	return from
}

// oweLocked owes the group at as the position of a partition whose log begins
// there for this source, in place of any start owed before, with s.mu held. It is
// committed before a record from there is handed out.
func (s *source) oweLocked(partition int32, at kgo.EpochOffset) {
	s.rewinds++
	s.startAt[partition], s.owed[partition] = at, at
	s.shown.Store(true)
}

// absorb turns polled records into deliveries, tracking each offset as it
// goes.
//
// The tracker is what decides how many: a partition whose window is full is
// paused and its remaining records are kept in the source's own backlog, so
// that the tracker never sees an offset twice. Re-fetching them instead would
// mean rewinding the partition, which would mean resetting the tracker, which
// would invalidate the generation of every delivery of that partition that is
// still in flight — a rebalance's worth of ErrLeaseLost for a full window.
//
// It is also where the fetch path is found working again ([paths]): failed
// says the poll brought a fetch failure ([source.fetchErr]), and waited is
// how long it waited. An error-free fetch round clears the path once its
// records are delivered, if no partition's fetches are still failing
// ([fetchFailure]), no record has failed since the path's latest failure and
// none fetched before is still waiting to be delivered: clearing it before, as
// fetchErr did, read Ready for a moment between the round and the delivery of
// a record that failed again. A round is a poll that brought records, or polls
// that brought nothing and together have waited a whole Config.FetchMaxWait,
// the broker's own wait for an empty fetch, with no failure in between: one
// short poll that saw nothing says little. Counted alone, though, a poll had
// to wait FetchMaxWait by itself, and one under a caller's Receive deadline
// shorter than that never did, so a quiet topic never cleared a fetch failure
// for an application that polls with a short timeout.
func (s *source) absorb(fetches kgo.Fetches, dst []mq.DriverDelivery, failed bool, waited time.Duration) (int, error) {
	n := 0
	var err error
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped != nil {
		// A stop-the-consumer nack landed while the poll waited. What the
		// poll brought is after the refused record, and none of it is
		// tracked, so a reopened subscription fetches it again.
		return 0, nil
	}
	defer func() {
		if failed || err != nil || s.recordFailures != s.quietFrom {
			s.quiet, s.quietFrom = 0, s.recordFailures
			return
		}
		s.quiet += waited
		if (fetches.NumRecords() > 0 || s.quiet >= s.b.cfg.FetchMaxWait) && len(s.unfetched) == 0 && !s.undeliveredLocked() {
			s.b.recovered(&s.fetchPath)
		}
	}()
	fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
		if err != nil {
			return
		}
		p, perr := s.ensurePartLocked(tp{ftp.Topic, ftp.Partition}, ftp.Records)
		if perr != nil {
			err = perr
			return
		}
		if p == nil {
			return
		}
		for i, rec := range ftp.Records {
			// A partition a nack is blocking takes what the poll brought
			// back into its backlog too: those records come after the
			// held one, and takeLocal hands the backlog out only once
			// the held record has gone out again.
			if n >= len(dst) || n >= s.cfg.Prefetch || p.tr.Paused() || p.blockedLocked() {
				p.backlog = append(p.backlog, ftp.Records[i:]...)
				s.pauseLocked(p)
				return
			}
			switch s.trackLocked(p, rec) {
			case tracked:
				dst[n] = s.deliveryLocked(p, rec, 1)
				n++
			case dropped:
				// An offset this tracker has already resolved: the
				// broker is redelivering after an uncommitted
				// rebalance and the record is not news.
				continue
			case deferred:
				p.backlog = append(p.backlog, ftp.Records[i:]...)
				s.pauseLocked(p)
				return
			}
		}
	})
	return n, err
}

// undeliveredLocked reports whether a record this source fetched is still
// waiting in a backlog to be delivered for the first time. A record a nack
// holds for a redelivery is not counted: it was decoded once already, and a
// long nack delay would hold a fetch failure in the health for as long.
func (s *source) undeliveredLocked() bool {
	for _, p := range s.order {
		if len(p.backlog) > 0 {
			return true
		}
	}
	return false
}

// armWake lets a settlement end the coming poll, and reports false, arming
// nothing, when a settlement has freed local work since takeLocal looked.
//
// The check and the arming are one locked section, and that is what loses no
// wake-up: a settlement either lands before it and has left woken set, or
// finds the poll armed and cancels it.
func (s *source) armWake(cancel context.CancelFunc) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.woken {
		s.woken = false
		return false
	}
	s.wakePoll = cancel
	return true
}

// disarmWake forgets the poll that has ended.
func (s *source) disarmWake() {
	s.mu.Lock()
	s.wakePoll = nil
	s.mu.Unlock()
}

// wakeLocked ends the waiting poll, or makes the next one not wait, so that
// Fetch goes back to takeLocal.
func (s *source) wakeLocked() {
	if s.wakePoll == nil {
		s.woken = true
		return
	}
	s.wakePoll()
	s.wakePoll = nil
}

// backlogReadyLocked reports whether takeLocal could hand out a partition's
// backlog now.
func backlogReadyLocked(p *partState) bool {
	return !p.stale && len(p.backlog) > 0 && !p.tr.Paused() && !p.blockedLocked()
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
	for at > 0 && h.rec.Offset < p.held[at-1].rec.Offset {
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
// A blocked partition hands out no backlog, and absorb puts everything a poll
// brings back for it into that backlog, so this one gate is what stops a
// partition's later records overtaking the record its nack is holding: when
// the backlog waited only for the tracker's pause, a record the source already
// held was handed out microseconds after the nack. The block ends when the
// held record is handed out again, which is what [nack.Plan]'s Pause asks for,
// and not when it is acknowledged. What it keeps is therefore the order
// records are handed out in: the redelivery goes out ahead of every later
// record of its partition that had not been handed out when it was nacked, and
// those may follow it in the same Fetch. Nothing handed out is called back: a
// record that was out before the nack, such as the rest of the same batch, can
// be handled before the redelivery, and one that went out with the redelivery
// can be handled before the next attempt if the redelivery fails again.
func (s *source) takeLocal(dst []mq.DriverDelivery) int {
	now := s.b.now()
	n := 0
	s.mu.Lock()
	defer s.mu.Unlock()
	s.woken = false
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
			// The offset is already in the tracker: a redelivery of a
			// record whose offset never completed must NOT be tracked
			// again, because Track requires strictly increasing offsets
			// and would refuse it as out of order.
			dst[n] = s.deliveryLocked(p, h.rec, h.attempt)
			n++
		}
		for len(p.backlog) > 0 && n < len(dst) && !p.tr.Paused() && !p.blockedLocked() {
			rec := p.backlog[0]
			out := s.trackLocked(p, rec)
			if out == deferred {
				break
			}
			p.backlog = p.backlog[1:]
			if out == dropped {
				continue
			}
			dst[n] = s.deliveryLocked(p, rec, 1)
			n++
		}
		s.maybeResumeLocked(p)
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
// when the assignment is new.
//
// The re-base is the half that matters. A partition this source has owned
// before keeps its state — and therefore its monotonically increasing tracker
// generation — so that a delivery handed out under the previous assignment can
// never be mistaken for one handed out under this assignment, whatever the
// offsets happen to be.
func (s *source) ensurePartLocked(key tp, recs []*kgo.Record) (*partState, error) {
	p := s.parts[key]
	if len(recs) == 0 {
		return p, nil
	}
	first := recs[0].Offset
	at, owing := s.owed[key.partition]
	began, unread := s.began[key.partition]
	lost := unread && first < began
	delete(s.began, key.partition)
	if lost || (owing && at.Offset < 0) {
		// Nobody could read where the partition starts, or its log ended below
		// that, and franz-go has started it here.
		s.oweLocked(key.partition, kgo.EpochOffset{Epoch: recs[0].LeaderEpoch, Offset: first})
	}
	if p == nil {
		tr, err := offset.New(s.b.cfg.Tracker, s.trackerBase(first))
		if err != nil {
			return nil, fmt.Errorf("kafka: offset tracker for %s/%d: %w", key.topic, key.partition, err)
		}
		p = &partState{
			tp:      key,
			tr:      tr,
			slot:    len(s.order),
			firstAt: map[int64]time.Time{},
		}
		p.committed = first
		s.parts[key] = p
		s.order = append(s.order, p)
		return p, nil
	}
	if p.stale || lost {
		// The partition has come back, or its log has lost records twice with
		// nothing received in between. Re-basing at the offset the broker
		// is delivering from bumps the tracker's generation, so every
		// handle from the previous assignment is stale for good — which
		// is why this state is kept for the life of the source rather
		// than deleted on revoke: a generation that restarted at one
		// would make an old handle match a new assignment.
		p.tr.Reset(first)
		p.stale = false
		p.backlog, p.held = nil, nil
		p.committed, p.dirty = first, false
		clear(p.firstAt)
	}
	// A record at or below the newest offset this tracker has seen is a
	// redelivery of something already resolved, which happens after an
	// uncommitted rebalance. trackLocked drops it rather than re-basing:
	// re-basing would invalidate the generation of every delivery of this
	// partition that is still in flight.
	return p, nil
}

// trackerBase is the tracking window based at off.
func (s *source) trackerBase(off int64) offset.Config {
	cfg := s.trcfg
	cfg.Base = off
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
	// deferred: the tracking window has no room, so the record and
	// everything after it in this batch is kept for a later fetch.
	deferred
)

// trackLocked records one delivered offset and says what happened to it.
//
// The three answers are genuinely different and conflating any two of them is
// a defect: dropping a deferred record loses it, deferring a dropped one
// stalls the partition on a record that will never be trackable, and handing
// out either is a duplicate.
func (s *source) trackLocked(p *partState, rec *kgo.Record) trackOutcome {
	err := p.tr.Track(p.tr.Gen(), rec.Offset)
	switch {
	case err == nil:
		if rec.LeaderEpoch > p.epoch {
			p.epoch = rec.LeaderEpoch
		}
		return tracked
	case errors.Is(err, offset.ErrOutOfOrder):
		return dropped
	case errors.Is(err, offset.ErrWindowFull):
		return deferred
	default:
		// A stale generation here would mean the tracker was reset
		// between the fetch and this call, which BlockRebalanceOnPoll
		// makes impossible; reporting it is how that assumption gets
		// checked in production rather than assumed.
		s.recordFailures++
		s.b.failed(&s.fetchPath, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, rec.Topic), s.group, err))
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
func (s *source) deliveryLocked(p *partState, rec *kgo.Record, attempt uint32) mq.DriverDelivery {
	m := &mq.Message{}
	switch s.meta {
	case metaEnvelope, metaAdaptive:
		// The two modes differ in ONE place: adaptive asks whether this
		// record is an envelope and portable already knows that it is. What
		// they must not differ in is what happens to a record that IS one,
		// so the decode and its failure are shared.
		var raw mq.Message
		Decode(&raw, rec, s.prefix)
		// The marker and never the body: a native value that happens to be
		// a valid envelope is a payload, and decoding it as metadata would
		// hand the application bytes nobody published.
		if s.meta == metaAdaptive && !Enveloped(rec) {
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
			s.recordFailures++
			s.b.failed(&s.fetchPath, s.b.errs.Map(mq.OpFetch, TopicOf(s.prefix, rec.Topic), s.group, err))
			*m = raw
		} else {
			m.Topic = raw.Topic
			carryMoved(m, rec)
		}
	case metaStrict, metaDrop:
		Decode(m, rec, s.prefix)
	}
	if a := Attempt(rec); a > attempt {
		attempt = a
	}
	now := s.b.now()
	// Only a first delivery's time is the message's first delivery time: a
	// record a retry topic holds is a later attempt of it.
	if _, ok := p.firstAt[rec.Offset]; !ok && attempt <= 1 {
		p.firstAt[rec.Offset] = now
	}
	p.inflight++
	return mq.DriverDelivery{
		Message: m,
		Info: mq.DeliveryInfo{
			Topic:        m.Topic,
			Source:       rec.Topic,
			Subscription: s.group,
			ReceivedAt:   now,
			Attempt:      attempt,
			Redelivered:  attempt > 1,
			Partition:    rec.Partition,
			HasPartition: true,
			Offset:       rec.Offset,
			HasOffset:    true,
			// LeaseExpires is the zero time and Sequence is unset:
			// The specification makes both "the broker does not say", which is the
			// truth here. Kafka grants no per-record lease and its
			// sequence IS the offset.
		},
		Token:  uint64(p.slot),
		Native: rec,
		Gen:    p.tr.Gen(),
	}
}

// pauseLocked marks a partition for pausing, which is what stops the broker
// handing this source more of a partition it cannot track. The client call
// itself is flushPauses's, outside the mutex.
func (s *source) pauseLocked(p *partState) {
	if p.paused {
		return
	}
	p.paused = true
	s.toFlush = append(s.toFlush, p.tp)
}

// maybeResumeLocked marks a partition for resuming once its window has room
// and its redeliveries have all been handed back out.
func (s *source) maybeResumeLocked(p *partState) {
	if !p.paused || p.tr.Paused() || len(p.held) > 0 || len(p.backlog) > 0 {
		return
	}
	p.paused = false
	s.toFlush = append(s.toFlush, p.tp)
}

// flushPauses performs the pauses and resumes the locked sections decided on.
//
// It must run with s.mu NOT held. franz-go's PauseFetchPartitions takes the
// consumer's own locks, and a rebalance callback takes s.mu, so a client call
// made while holding s.mu is a lock cycle: the settlement path holds s.mu and
// waits for franz-go, and franz-go's callback waits for s.mu.
//
// It applies each partition's paused flag as it stands now rather than the
// changes queued since the last flush. Queued changes were applied every
// pause before every resume, and by whichever flush reached the client last,
// so a resume decided before a pause, or a pause flushed after a resume that
// came later, left the client paused while the source believed the partition
// was fetching. Nothing would resume it again.
func (s *source) flushPauses() {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	s.mu.Lock()
	var pause, resume []tp
	for _, key := range s.toFlush {
		p := s.parts[key]
		switch {
		case p == nil:
		case p.paused:
			pause = append(pause, key)
		default:
			resume = append(resume, key)
		}
	}
	s.toFlush = nil
	s.mu.Unlock()
	if len(pause) > 0 {
		s.cl.PauseFetchPartitions(byTopic(pause))
	}
	if len(resume) > 0 {
		s.cl.ResumeFetchPartitions(byTopic(resume))
	}
}

// byTopic groups topic partitions the way franz-go's pause and resume take
// them.
func byTopic(tps []tp) map[string][]int32 {
	out := make(map[string][]int32, 1)
	for _, t := range tps {
		out[t.topic] = append(out[t.topic], t.partition)
	}
	return out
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
func (s *source) Close() error {
	var err error
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.signalReleased()
		s.mu.Unlock()
		// The commit comes first and it is synchronous: a Close that
		// closed the client before committing would redeliver everything
		// the application completed since the last tick, which is the
		// at-least-once window opening as wide as CommitInterval for no
		// reason.
		//
		// It is belt and braces rather than the only path. Closing the
		// group client makes franz-go leave the group, which fires
		// OnPartitionsRevoked and commits the same boundary — so a
		// mutation that removes this line is not observable through the
		// portable API. What it covers is the case where no revoke
		// fires: a source that was never assigned a partition, and a
		// close whose leave-group does not complete.
		cctx, cancel := context.WithTimeout(context.Background(), s.b.cfg.RequestTimeout)
		err = s.commitNow(cctx)
		cancel()
		s.cancel()
		if s.cl != nil {
			s.cl.Close()
		}
		s.wg.Wait()
		s.b.forget(s, nil)
		// A closed source neither fetches nor commits again, so a failure
		// of either is no longer the backend's.
		s.b.recovered(&s.fetchPath)
		s.b.recovered(&s.commitPath)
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
			cctx, cancel := context.WithTimeout(s.ctx, s.b.cfg.RequestTimeout)
			if err := s.commitNow(cctx); err != nil && !errors.Is(err, mq.ErrClosed) {
				s.b.failed(&s.commitPath, err)
			}
			cancel()
		}
	}
}

// commitNow commits every partition whose watermark has advanced and every
// start this source owes, and waits for the answer.
//
// A round that commits, or finds nothing to commit, clears the commit path
// ([paths]), once the group has a position on every partition this source has
// been assigned: until then a failure on the path is that of a start, which
// is still to be committed.
func (s *source) commitNow(ctx context.Context) error {
	if offsets := s.pendingCommits(nil); len(offsets) > 0 {
		return s.commit(ctx, offsets, false)
	}
	if s.placed() {
		s.b.recovered(&s.commitPath)
	}
	return nil
}

// placed reports that this source owes no start: the group has assigned it
// partitions, or none, and has a position on all of them.
func (s *source) placed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.holds != nil && len(s.unplaced) == 0 && len(s.owed) == 0
}

// pendingCommits collects the offsets a commit would carry. With only non-nil
// it collects just those partitions, which is what a revoke needs.
func (s *source) pendingCommits(only map[tp]bool) map[string]map[int32]kgo.EpochOffset {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingCommitsLocked(only)
}

// pendingCommitsLocked is pendingCommits with s.mu held. A partition's
// watermark stands in for the start it owes once it has passed it.
func (s *source) pendingCommitsLocked(only map[tp]bool) map[string]map[int32]kgo.EpochOffset {
	var pending map[int32]kgo.EpochOffset
	add := func(partition int32, at kgo.EpochOffset) {
		if pending == nil {
			pending = map[int32]kgo.EpochOffset{}
		}
		pending[partition] = at
	}
	for partition, at := range s.owed {
		if at.Offset >= 0 && (only == nil || only[tp{s.topic, partition}]) {
			add(partition, at)
		}
	}
	for _, p := range s.order {
		if !p.dirty || (only != nil && !only[p.tp]) || p.disownedLocked() {
			continue
		}
		if wm := p.tr.Watermark(); wm > p.committed {
			add(p.tp.partition, kgo.EpochOffset{Epoch: p.epoch, Offset: wm})
		}
	}
	if pending == nil {
		return nil
	}
	return map[string]map[int32]kgo.EpochOffset{s.topic: pending}
}

// disownedLocked reports that the partition's position is no longer this
// member's to commit: a stale partition that no revocation is draining was
// lost, or has been handed over, and a commit for it would overwrite the
// position of the member that owns it now. A revocation's own commit is sent
// while its partitions are disowned, and [source.stillAheadLocked] says why.
func (p *partState) disownedLocked() bool { return p.stale && !p.draining }

// commit performs one synchronous offset commit and records what it carried.
//
// handover is set only by a revocation committing the boundary
// [source.lastBoundary] read for it, which is the one commit a disowned
// partition still makes: see [source.stillAheadLocked].
func (s *source) commit(ctx context.Context, offsets map[string]map[int32]kgo.EpochOffset, handover bool) error {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	pending := offsets[s.topic]
	s.mu.Lock()
	s.stillAheadLocked(pending, handover)
	rewinds := s.rewinds
	s.mu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	var cerr error
	s.cl.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			cerr = err
			return
		}
		cerr = commitResponseErr(resp)
	})
	if cerr != nil {
		if errors.Is(cerr, kgo.ErrClientClosed) {
			return mq.ErrClosed
		}
		return s.b.errs.Map(mq.OpAck, TopicOf(s.prefix, s.topic), s.group, cerr)
	}
	s.b.commits.Add(1)
	s.mu.Lock()
	// A partition re-based while the commit was on its way has an offset of the
	// log as it was before committed for it. Nothing is recorded then, and the
	// next round commits what every partition still has to.
	if s.rewinds == rewinds {
		for partition, at := range pending {
			delete(s.owed, partition)
			s.startAt[partition] = logStart
			if p := s.parts[tp{s.topic, partition}]; p != nil && at.Offset > p.committed {
				p.committed = at.Offset
				p.dirty = p.tr.Watermark() > at.Offset
			}
		}
	}
	s.mu.Unlock()
	if s.placed() {
		s.b.recovered(&s.commitPath)
	}
	return nil
}

// stillAheadLocked leaves in a commit only the partitions whose boundary, read
// before the commit was sent, would still move the group forward, and the
// starts still owed. It runs with commitMu held as well as s.mu, so that no
// other commit lands between the check and the send.
//
// The boundary is read and then sent, and the commit loop, Backend.Commit and
// a revocation each do both. A revocation that read a later boundary and sent
// it while the loop was between the two halves had its commit overwritten by
// the loop's older one, and the member that took the partition redelivered
// the records between them. A boundary at or below the one last committed is
// that older commit. A boundary above the tracker's watermark was read before
// the tracker was re-based below it, at a log that lost records, and it names
// an offset of the log as it was before.
//
// A partition lost or handed over since its boundary was read is no longer
// this member's to commit ([partState.disownedLocked]), which the read alone
// checked. franz-go stamps a commit with the membership it holds when the
// commit is sent, so a commit that waited out the loss and the rejoin went out
// under the new generation, the coordinator took it, and the position of the
// member that owns the partition now went back to where this one had been. The
// revocation's own commit is the exception, and handover says it is that one:
// reading its boundary ended the wait's acceptance of settlements, which is
// what disowns the partitions, and they are still this member's until the
// revocation returns.
//
// A start is held to the same rules by being owed: a commit that landed since
// has taken it, a rewind has replaced it, and a loss or a revocation has
// dropped it.
func (s *source) stillAheadLocked(pending map[int32]kgo.EpochOffset, handover bool) {
	maps.DeleteFunc(pending, func(partition int32, at kgo.EpochOffset) bool {
		if start, owing := s.owed[partition]; owing && start == at {
			return false
		}
		p := s.parts[tp{s.topic, partition}]
		return p == nil || (p.disownedLocked() && !handover) || at.Offset <= p.committed || at.Offset > p.tr.Watermark()
	})
}

// commitResponseErr is the first per-partition error an offset commit
// reported. A commit whose response carried an error code committed nothing
// for that partition, and treating the round trip as a success would make the
// driver believe an offset is durable when it is not.
func commitResponseErr(resp *kmsg.OffsetCommitResponse) error {
	if resp == nil {
		return nil
	}
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if err := kerrForCode(p.ErrorCode); err != nil {
				return err
			}
		}
	}
	return nil
}

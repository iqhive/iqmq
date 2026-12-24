package driverkit

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/internal/errcode"
	"github.com/iqhive/iqmq/internal/settlement"
)

// SettleBatching is how a [BatchSettler] decides when to send.
type SettleBatching uint8

// The batching strategies. All four ship: which one wins is a bake-off, and a
// driver whose broker charges per round trip picks a different one from a driver
// whose broker does not.
const (
	// SettleImmediate sends every settlement on its own. It is the zero
	// value because it is the only strategy that adds no latency and holds
	// no settlement the caller believes has happened.
	//
	// Nothing is queued under it. Ack and Nack call the driver's own Ack or
	// Nack from the caller's goroutine, under the caller's context, so each
	// settlement is one round trip, none waits for another's, and the
	// driver sees the caller's deadline, cancellation and values. Ten
	// concurrent acknowledgements are ten round trips: a caller that wants
	// fewer settles a batch through the native batch surface, or picks
	// another strategy. Close refuses a settlement that arrives after it and
	// waits, within the drain timeout, for the ones already in the driver.
	//
	// A caller whose context ends gets the driver's answer to the cancelled
	// round trip, which is how a driver that honours cancellation lets its
	// caller give up.
	SettleImmediate SettleBatching = iota
	// SettleCount sends once MaxItems settlements have accumulated.
	SettleCount
	// SettleTime sends every Interval.
	//
	// An Ack under it waits for the next tick, which comes one Interval after
	// the previous tick's round trips have finished, then for the batches the
	// tick sends ahead of its own, and returns once the round trip carrying it
	// has come back. So the wait before a settlement is sent can be longer
	// than the Interval by those round trips, and the latency adds its own.
	SettleTime
	// SettleHybrid sends at whichever of the two comes first. A partial
	// batch waits for the tick as under SettleTime, and a full one is sent at
	// once; either way the Ack returns with the batch's round trip.
	SettleHybrid

	settleBatchingCount
)

var settleBatchingNames = [settleBatchingCount]string{"immediate", "count", "time", "hybrid"}

// String returns the strategy's lower-case name.
func (s SettleBatching) String() string {
	if s < settleBatchingCount {
		return settleBatchingNames[s]
	}
	return "SettleBatching(?)"
}

// Valid reports whether s names a strategy.
func (s SettleBatching) Valid() bool { return s < settleBatchingCount }

// BatchConfig configures a [BatchSettler].
type BatchConfig struct {
	// Batching is when to send. The zero value is SettleImmediate.
	Batching SettleBatching
	// MaxItems is the batch size SettleCount and SettleHybrid send at, and
	// the ceiling every strategy splits a larger batch on. Zero means
	// DefaultSettleBatch.
	MaxItems int
	// Interval is how often SettleTime and SettleHybrid send. Zero means
	// DefaultSettleInterval.
	Interval time.Duration
	// Clock is the time source the ticker reads. Nil means the wall clock.
	Clock mq.Clock
	// OnResult observes each settlement's outcome as the batch resolves,
	// which is the per-item result callback a partial response needs. It is
	// called outside the settler's lock and must not block. It may be called
	// from several goroutines at once (concurrent callers under
	// SettleImmediate, flushes running side by side, native batches), so
	// whatever it touches needs its own synchronisation.
	//
	// It is called once for every settlement the driver answers: the ones
	// this settler coalesces or sends on their own, and each delivery of a
	// batch that arrives already assembled and goes straight to the driver's
	// AckBatch or NackBatch (see [BatchSettler.Settler]). A delivery of such a
	// batch is given the entry of the *BatchError at its index, or the
	// batch's own error when the driver gave no per-delivery answer, before
	// AckBatch or NackBatch returns. A settlement that never reaches the
	// driver, refused after Close or withdrawn by a caller who gave up while
	// it was queued, is not reported.
	OnResult func(d *mq.DriverDelivery, err error)
}

// The batching defaults.
const (
	// DefaultSettleBatch is the batch size a driver gets by not saying. Ten
	// is SQS's DeleteMessageBatch limit, which is the smallest of the
	// brokers that batch settlement at all.
	DefaultSettleBatch = 10
	// DefaultSettleInterval is how often a time-based settler sends.
	DefaultSettleInterval = 50 * time.Millisecond
)

// BatchSettler coalesces settlements into the batched round trip a broker
// charges per call for.
//
// It wraps a driver's own [github.com/iqhive/iqmq.Settler]. When that settler is
// also a [github.com/iqhive/iqmq.BatchSettler] the coalesced batch goes through
// AckBatch and NackBatch, whose per-item results are index-aligned with the
// batch; when it is not, the settler loops, which costs the round trips the
// broker was going to charge anyway.
//
// Ack and Nack return at the configured boundary: a caller's Ack does not
// return until the batch it joined has been sent and its own item resolved.
// That is what keeps true through the coalescing — a settlement that has
// returned nil has happened at the broker — and it is why the immediate
// strategy is the default: the others trade that latency for round trips
// deliberately.
type BatchSettler struct {
	inner   mq.Settler
	batch   mq.BatchSettler
	cfg     BatchConfig
	clock   mq.Clock
	maxItem int
	every   time.Duration

	// life is what every flush's round trip descends from. A flush settles
	// every caller queued, so it must not run under the context of whichever
	// caller happened to trigger it: that caller's cancellation would fail the
	// settlements of callers whose contexts are live. It ends when Close has
	// sent the last of them. Each such round trip is also cut short once every
	// caller waiting for it has stopped waiting (callContext). A send admit
	// lets through (a native batch, or a settlement under SettleImmediate)
	// runs under its caller's context instead, with life as a second cancel.
	life context.Context
	end  context.CancelFunc

	mu      sync.Mutex
	pending []settleItem
	closed  bool
	// sending counts the flushes that have taken items from the queue and
	// not yet resolved them, and idle is closed when it falls to zero after
	// Close has asked. Close ends life only then: the items a flush holds are
	// no longer in pending, so a Close that ended life on an empty queue
	// cancelled settlements that were already on their way to the broker.
	sending int
	idle    chan struct{}

	// flushes counts the flushes a submit started on their own goroutine, and
	// the send of what Close took from the queue.
	flushes sync.WaitGroup

	wg   sync.WaitGroup
	stop chan struct{}
	// closeDone is closed once the first Close has returned, which is what a
	// later Close waits for.
	closeDone chan struct{}
}

// settleItem is one settlement waiting for its batch.
type settleItem struct {
	// ctx is the context of the caller waiting for the settlement, which
	// decides whether anyone still waits for the round trip that carries it.
	ctx  context.Context
	d    *mq.DriverDelivery
	opts mq.NackOptions
	done chan error
	nack bool
}

// NewBatchSettler wraps a driver's settler in a coalescing one.
func NewBatchSettler(inner mq.Settler, cfg BatchConfig) (*BatchSettler, error) {
	if inner == nil {
		return nil, errNilSettler
	}
	if !cfg.Batching.Valid() {
		return nil, errBatching
	}
	if cfg.MaxItems < 0 || cfg.Interval < 0 {
		return nil, errBatchBounds
	}
	b := &BatchSettler{
		inner:   inner,
		cfg:     cfg,
		clock:   cfg.Clock,
		maxItem: cfg.MaxItems,
		every:   cfg.Interval,
		stop:    make(chan struct{}),
	}
	b.life, b.end = context.WithCancel(context.Background())
	if bs, ok := inner.(mq.BatchSettler); ok {
		b.batch = bs
	}
	if b.maxItem == 0 {
		b.maxItem = DefaultSettleBatch
	}
	if b.every == 0 {
		b.every = DefaultSettleInterval
	}
	if b.clock == nil {
		b.clock = wallClock{}
	}
	if cfg.Batching == SettleTime || cfg.Batching == SettleHybrid {
		b.wg.Add(1)
		go b.tick()
	}
	return b, nil
}

// Settler returns the value a driver's Source.Settler should hand the core:
// this settler, carrying every optional settlement surface the driver's own
// settler has.
//
// A batch that arrives here already batched goes straight to the driver's
// native AckBatch or NackBatch rather than back through the coalescing queue:
// coalescing exists to CREATE a batch out of single settlements, and
// re-splitting one the caller has already assembled would cost the round trips
// the surface exists to save.
//
// The native batch is held to Close as the single settlements are: one that
// arrives after Close is refused with ErrClosed, and Close waits for one already
// on its way as it waits for a flush. It used to go straight to the driver,
// after Close as well.
func (b *BatchSettler) Settler() mq.Settler {
	ex, _ := b.inner.(mq.DeadlineExtender)
	if b.batch == nil {
		return facade(b, ex, nil)
	}
	return facade(b, ex, gatedBatch{b: b})
}

// Ack settles a delivery positively, at the configured boundary.
func (b *BatchSettler) Ack(ctx context.Context, d *mq.DriverDelivery) error {
	return b.submit(ctx, settleItem{d: d})
}

// Nack settles a delivery negatively, at the configured boundary.
func (b *BatchSettler) Nack(ctx context.Context, d *mq.DriverDelivery, o mq.NackOptions) error {
	return b.submit(ctx, settleItem{d: d, opts: o, nack: true})
}

// submit queues one settlement and waits for its outcome, or under
// SettleImmediate sends it.
func (b *BatchSettler) submit(ctx context.Context, item settleItem) error {
	if b.cfg.Batching == SettleImmediate {
		return b.settleNow(ctx, item)
	}
	item.ctx = ctx
	item.done = make(chan error, 1)
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return mq.ErrClosed
	}
	b.pending = append(b.pending, item)
	send := (b.cfg.Batching == SettleCount || b.cfg.Batching == SettleHybrid) && len(b.pending) >= b.maxItem
	if send {
		// Counted under the lock Close takes, so Close cannot miss it.
		b.flushes.Add(1)
	}
	b.mu.Unlock()
	if send {
		// The flush runs on a goroutine of its own, so this caller waits for
		// its settlement exactly as every other caller does. Run here, it
		// held this caller inside a round trip that other callers' live
		// settlements keep going, after this caller's context had ended.
		go func() { //nolint:contextcheck // a flush settles every queued caller, so it runs under the settler's context, cut short only once every caller has gone: see callContext
			defer b.flushes.Done()
			b.flush()
		}()
	}
	select {
	case err := <-item.done:
		return err
	case <-ctx.Done():
		return b.abandon(item, ctx.Err())
	}
}

// abandon is a caller whose context ended before its settlement resolved.
//
// A settlement still in the queue has not been sent, so it is taken out and
// the caller's own error is the definite answer: leaving it queued would send
// it later for a caller already told it failed. One a flush has taken may be
// at the broker, so its outcome is unknown, unless it resolved while the
// caller was being woken.
func (b *BatchSettler) abandon(item settleItem, cause error) error {
	b.mu.Lock()
	for i := range b.pending {
		if b.pending[i].done == item.done {
			b.pending = slices.Delete(b.pending, i, i+1)
			b.mu.Unlock()
			return cause
		}
	}
	b.mu.Unlock()
	select {
	case err := <-item.done:
		return err
	default:
	}
	op := mq.OpAck
	if item.nack {
		op = mq.OpNack
	}
	return &mq.OpError{Operation: op, Code: mq.CodeSettlementUnknown, Ambiguous: true, Err: cause}
}

// settleNow sends one settlement under SettleImmediate, from the caller and
// under the caller's context.
//
// Nothing else travels in its round trip, so nobody else waits for it, and the
// caller's context can decide it alone: there is no queue to join and no
// goroutine to hand it to. It goes through admit as a native batch does, so
// Close refuses it once closed and waits for it while it is in the driver and
// while OnResult runs, as it waits for a flush. The send ends by defer, so a
// driver that panics does not leave Close waiting out the drain timeout.
//
// Every settlement under this strategy used to be queued, and each started a
// goroutine to send it under the settler's own context. That was a goroutine
// per settlement on the drivers that settle this way by default, and the
// driver saw none of the caller's deadline or values.
func (b *BatchSettler) settleNow(ctx context.Context, item settleItem) error {
	ctx, done, err := b.admit(ctx)
	if err != nil {
		return err
	}
	defer done()
	switch {
	case item.nack:
		err = b.inner.Nack(ctx, item.d, item.opts)
	default:
		err = b.inner.Ack(ctx, item.d)
	}
	if b.cfg.OnResult != nil {
		b.cfg.OnResult(item.d, err)
	}
	return err
}

// Flush sends what is still queued and waits for it, which is what a caller
// does when it wants its settlements at the broker now rather than at the next
// tick or the next full batch.
//
// It does not wait for the settlements a tick, a submit's own flush or a native
// batch took before it was called: those are already on their way, and their
// callers wait for them. A source that is about to close its client calls
// Close instead, which waits for those as well, within the drain timeout.
//
// ctx is one more caller waiting for the flush, beside the callers of the
// settlements it sends: a round trip is cancelled once ctx has ended and so
// have the contexts of every settlement it carries. One caller cannot fail
// settlements that others still wait for, so a Flush whose ctx ends waits on
// with them, and returns as soon as the driver gives up a round trip nobody
// waits for any more.
func (b *BatchSettler) Flush(ctx context.Context) error {
	b.flush(ctx) //nolint:contextcheck // the round trip descends from the settler's context and ends once ctx and every settlement's caller have: see callContext
	return ctx.Err()
}

// Close flushes and stops the ticker. It is idempotent, and a settlement
// afterwards reports ErrClosed.
//
// The closed flag and the queue are taken under one lock, so a settlement that
// arrives while Close is draining either lands before the drain and is sent, or
// is refused: there is no window in which one is queued behind a drain that has
// already run. That is the engine's recurring defect class applied here.
//
// Every send Close waits for, the ticker's and its own among them, is held to
// one bounded wait (see awaitSends). Close used to wait for the ticker to stop
// before that wait began, and send what it held in line, so a round trip that
// ignored its cancellation held Close for as long as the driver took.
func (b *BatchSettler) Close() error {
	b.mu.Lock()
	if b.closed {
		done := b.closeDone
		b.mu.Unlock()
		<-done
		return nil
	}
	b.closed = true
	b.closeDone = make(chan struct{})
	defer close(b.closeDone)
	held := b.pending
	b.pending = nil
	if len(held) > 0 {
		// Counted as a flush counts what it takes, so the wait below covers
		// it.
		b.sending++
		b.flushes.Add(1)
	}
	var idle chan struct{}
	if b.sending > 0 {
		b.idle = make(chan struct{})
		idle = b.idle
	}
	b.mu.Unlock()
	close(b.stop)
	if len(held) > 0 {
		go func() {
			defer b.flushes.Done()
			defer b.sent()
			b.sendAll(held, nil)
		}()
	}
	drained := b.awaitSends(idle)
	b.end()
	if drained {
		// Every send has resolved what it took, so the goroutines left are
		// returning. Past the drain timeout one may be inside a driver that
		// ignores its cancellation, and Close does not wait for that one,
		// nor for a ticker inside it.
		b.wg.Wait()
		b.flushes.Wait()
	}
	return nil
}

// awaitSends waits for the flushes and native batches Close found in
// progress, and the send of what Close took from the queue, and reports
// whether they all resolved.
//
// The wait is bounded by the core's drain timeout because a driver round trip
// that never returns must not hold Close for ever. Past it, ending life
// cancels what is left, which those callers see as an unknown outcome.
func (b *BatchSettler) awaitSends(idle <-chan struct{}) bool {
	if idle == nil {
		return true
	}
	timer := b.clock.NewTimer(mq.DefaultDrainTimeout)
	defer timer.Stop()
	select {
	case <-idle:
		return true
	case <-timer.C():
		return false
	}
}

// sent records that a flush has resolved everything it took.
func (b *BatchSettler) sent() {
	b.mu.Lock()
	b.sending--
	if b.sending == 0 && b.idle != nil {
		close(b.idle)
		b.idle = nil
	}
	b.mu.Unlock()
}

// tick is the shared ticker of the time-based strategies. There is one per
// settler and never one timer per delivery.
func (b *BatchSettler) tick() {
	defer b.wg.Done()
	timer := b.clock.NewTimer(b.every)
	defer timer.Stop()
	for {
		select {
		case <-timer.C():
			b.flush()
			timer.Reset(b.every)
		case <-b.stop:
			return
		}
	}
}

// flush takes everything queued and sends it in batches of at most MaxItems.
// also holds the context of a caller waiting for the whole flush besides the
// settlements' own, which is Flush's, and is empty for every other flush.
func (b *BatchSettler) flush(also ...context.Context) {
	b.mu.Lock()
	held := b.pending
	b.pending = nil
	if len(held) == 0 {
		b.mu.Unlock()
		return
	}
	b.sending++
	b.mu.Unlock()
	defer b.sent()
	b.sendAll(held, also)
}

// together reports whether two settlements can share one round trip: both
// acks, or nacks that ask for the same thing.
func together(a, b settleItem) bool {
	return a.nack == b.nack && a.opts == b.opts
}

// sendAll sends held in batches of at most MaxItems, the ceiling every path
// that sends holds to: Close used to send what it held as one batch, and a
// broker with a hard batch limit refused all of it.
func (b *BatchSettler) sendAll(held []settleItem, also []context.Context) {
	for len(held) > 0 {
		n := min(len(held), b.maxItem)
		b.send(held[:n], also)
		held = held[n:]
	}
}

// send settles one batch, grouping consecutive items that can travel together: a
// run of acks, or a run of nacks that ask for the same thing. A nack carries its
// own action and delay, and NackOptions is per batch, so two nacks that
// disagree are two batches.
func (b *BatchSettler) send(items []settleItem, also []context.Context) {
	for len(items) > 0 {
		n := 1
		for n < len(items) && together(items[0], items[n]) {
			n++
		}
		b.sendRun(items[:n], also)
		items = items[n:]
	}
}

// sendRun settles one homogeneous run.
func (b *BatchSettler) sendRun(items []settleItem, also []context.Context) {
	if b.batch == nil || len(items) == 1 {
		for i := range items {
			ctx, done := b.callContext(items[i:i+1], also)
			var err error
			if items[i].nack {
				err = b.inner.Nack(ctx, items[i].d, items[i].opts)
			} else {
				err = b.inner.Ack(ctx, items[i].d)
			}
			done()
			b.resolve(&items[i], err)
		}
		return
	}
	ds := make([]*mq.DriverDelivery, len(items))
	for i := range items {
		ds[i] = items[i].d
	}
	ctx, done := b.callContext(items, also)
	var err error
	if items[0].nack {
		err = b.batch.NackBatch(ctx, ds, items[0].opts)
	} else {
		err = b.batch.AckBatch(ctx, ds)
	}
	done()
	b.distribute(items, err)
}

// callContext is the context one round trip to the driver is sent under: the
// settler's own, cut short once the caller of every settlement the round trip
// carries, and every caller in also, has stopped waiting for it.
//
// The settler's own context alone kept one caller's cancellation from failing
// the others, and it also kept every cancellation from reaching the driver.
// The core cancels its settlement context as a consumer shuts down, which is
// what releases a settlement parked in a driver, and then waits in Committing
// for every settlement to leave; the settler's context ends only in Close,
// which the core reaches after Committing, so a round trip the broker never
// answered held the shutdown until the native client gave up, if it ever did.
// Watching every caller keeps the first property and restores the second: a
// round trip somebody still waits for runs on, and one nobody waits for is
// cancelled.
//
// The returned function releases the watches and the context, and is called
// once the driver has answered.
func (b *BatchSettler) callContext(items []settleItem, also []context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(b.life)
	// One count per waiter and one held across the setup, so that a waiter
	// already gone cannot cancel the round trip before the rest are counted.
	var left atomic.Int64
	left.Store(int64(len(items) + len(also) + 1))
	gone := func() {
		if left.Add(-1) == 0 {
			cancel()
		}
	}
	stops := make([]func() bool, 0, len(items)+len(also))
	for i := range items {
		stops = append(stops, context.AfterFunc(items[i].ctx, gone))
	}
	for _, c := range also {
		stops = append(stops, context.AfterFunc(c, gone))
	}
	gone()
	return ctx, func() {
		for _, stop := range stops {
			stop()
		}
		cancel()
	}
}

// distribute hands each item its own outcome, which for a partial batch is the
// entry of the *BatchError at its index.
//
// Index alignment is the whole contract. A result aligned with anything but the
// batch reports one delivery's outcome for another, which is how a batch
// settlement acknowledges a message nobody processed.
func (b *BatchSettler) distribute(items []settleItem, err error) {
	var be *mq.BatchError
	if asBatchError(err, &be) && len(be.Errs) == len(items) {
		for i := range items {
			b.resolve(&items[i], be.Errs[i])
		}
		return
	}
	for i := range items {
		b.resolve(&items[i], err)
	}
}

// resolve completes one item.
func (b *BatchSettler) resolve(item *settleItem, err error) {
	if b.cfg.OnResult != nil {
		b.cfg.OnResult(item.d, err)
	}
	item.done <- err
}

// asBatchError is errors.As for a *BatchError without the reflection.
func asBatchError(err error, dst **mq.BatchError) bool {
	for err != nil {
		if be, ok := err.(*mq.BatchError); ok { //nolint:errorlint // the walk below is the unwrap
			*dst = be
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

// WrapSettler returns wrapper carrying every optional settlement surface the specification
// defines that wrapper or inner has: the mandatory Ack and Nack are wrapper's,
// and [github.com/iqhive/iqmq.DeadlineExtender] and
// [github.com/iqhive/iqmq.BatchSettler] are preserved from whichever of the two
// implements them, wrapper first.
//
// The surfaces are preserved and never invented. A driver with no lease to
// extend still presents a settler that is not a DeadlineExtender, and one with
// no native batch still presents one that is not a BatchSettler, so the core
// answers ErrUnsupported at open and offers the broker nothing it has not got.
//
// A Keep method, which the core's lease scheduler calls in place of Extend,
// comes from the one the DeadlineExtender is taken from. A wrapper with an
// Extend of its own and no Keep has every extension go through that Extend, the
// scheduler's as well.
//
// The result presents the SPI's surfaces and nothing else, whatever else
// wrapper happens to have: a [BatchSettler]'s own Flush(ctx) error would
// otherwise satisfy [github.com/iqhive/iqmq.FlushSink] by accident, and a
// settler telling the core it buffers publications is the same kind of
// dishonest surface in the other direction. A driver that wants the kit's
// Flush holds the [BatchSettler] itself.
func WrapSettler(wrapper, inner mq.Settler) mq.Settler {
	if wrapper == nil {
		return nil
	}
	ex, _ := wrapper.(mq.DeadlineExtender)
	if ex == nil {
		ex, _ = inner.(mq.DeadlineExtender)
	}
	bs, _ := wrapper.(mq.BatchSettler)
	if bs == nil {
		bs, _ = inner.(mq.BatchSettler)
	}
	return facade(wrapper, ex, bs)
}

// facade presents wrapper with exactly the optional surfaces it is given; ex
// and bs are nil for a surface the settler does not have. ex may have a Keep as
// well.
func facade(wrapper mq.Settler, ex mq.DeadlineExtender, bs mq.BatchSettler) mq.Settler {
	base := settlerFacade{Settler: wrapper}
	keeper, _ := ex.(settlement.Keeper[mq.DriverDelivery])
	switch {
	case ex == nil && bs == nil:
		return base
	case ex == nil:
		return batchingSettler{settlerFacade: base, batch: bs}
	case bs == nil:
		extending := extendingSettler{settlerFacade: base, extender: ex}
		if keeper == nil {
			return extending
		}
		return keepingSettler{extendingSettler: extending, Keeper: keeper}
	default:
		extending := extendingBatchingSettler{
			batchingSettler: batchingSettler{settlerFacade: base, batch: bs},
			extender:        ex,
		}
		if keeper == nil {
			return extending
		}
		return keepingBatchingSettler{extendingBatchingSettler: extending, Keeper: keeper}
	}
}

// settlerFacade presents exactly [github.com/iqhive/iqmq.Settler] over the
// settler it wraps. The types below add one optional surface each on top of
// it, which is how the method set says what the driver underneath can do:
// Go decides an interface assertion from the dynamic type, so the surfaces have
// to be spelled as types rather than chosen at run time.
type settlerFacade struct {
	mq.Settler
}

// Unwrap returns the settler the facade was built over, so a driver can reach
// past the adapter.
func (s settlerFacade) Unwrap() mq.Settler { return s.Settler }

// extendingSettler is a settler wrapper that delegates Extend.
type extendingSettler struct {
	settlerFacade
	extender mq.DeadlineExtender
}

// Extend delegates to the extender the wrapper was built with.
func (e extendingSettler) Extend(ctx context.Context, d *mq.DriverDelivery, by time.Duration) error {
	return e.extender.Extend(ctx, d, by)
}

// keepingSettler is an extendingSettler that delegates Keep as well.
type keepingSettler struct {
	extendingSettler
	settlement.Keeper[mq.DriverDelivery]
}

// batchingSettler is a settler wrapper that delegates the batched surface.
type batchingSettler struct {
	settlerFacade
	batch mq.BatchSettler
}

// AckBatch delegates to the driver's own batch, whose per-delivery results are
// index-aligned with ds.
func (b batchingSettler) AckBatch(ctx context.Context, ds []*mq.DriverDelivery) error {
	return b.batch.AckBatch(ctx, ds)
}

// NackBatch delegates to the driver's own batch.
func (b batchingSettler) NackBatch(ctx context.Context, ds []*mq.DriverDelivery, o mq.NackOptions) error {
	return b.batch.NackBatch(ctx, ds, o)
}

// gatedBatch is a [BatchSettler]'s view of the driver's native batch: refused
// after Close, waited for by it, and reported to OnResult.
type gatedBatch struct {
	b *BatchSettler
}

// AckBatch sends ds to the driver's AckBatch unless the settler has closed.
func (g gatedBatch) AckBatch(ctx context.Context, ds []*mq.DriverDelivery) error {
	ctx, done, err := g.b.admit(ctx)
	if err != nil {
		return err
	}
	defer done()
	err = g.b.batch.AckBatch(ctx, ds)
	g.b.report(ds, err)
	return err
}

// NackBatch sends ds to the driver's NackBatch unless the settler has closed.
func (g gatedBatch) NackBatch(ctx context.Context, ds []*mq.DriverDelivery, o mq.NackOptions) error {
	ctx, done, err := g.b.admit(ctx)
	if err != nil {
		return err
	}
	defer done()
	err = g.b.batch.NackBatch(ctx, ds, o)
	g.b.report(ds, err)
	return err
}

// report hands OnResult the outcome of each delivery of a native batch the
// settler forwarded, read as distribute reads a coalesced batch's: the entry
// of a *BatchError at the delivery's index, or the batch's own error. It runs
// before the send ends, so Close waits for it as it waits for settleNow's.
// The forwarded batch used to reach the driver without it, so OnResult never
// heard a settlement the core made through AckBatch or NackBatch.
func (b *BatchSettler) report(ds []*mq.DriverDelivery, err error) {
	if b.cfg.OnResult == nil {
		return
	}
	var be *mq.BatchError
	aligned := asBatchError(err, &be) && len(be.Errs) == len(ds)
	for i, d := range ds {
		if aligned {
			b.cfg.OnResult(d, be.Errs[i])
			continue
		}
		b.cfg.OnResult(d, err)
	}
}

// admit lets a native batch, or a settlement under SettleImmediate, through to
// the driver, or refuses it once Close has run.
//
// The closed flag is read under the lock Close sets it under, and an admitted
// send counts as a send in progress, so a send either starts before Close and
// Close waits for it, or is refused. Its context also ends with the settler's,
// which is how Close cancels one still running past the drain timeout, as it
// does a flush. The returned function ends the send.
func (b *BatchSettler) admit(ctx context.Context) (context.Context, func(), error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, nil, mq.ErrClosed
	}
	b.sending++
	b.mu.Unlock()
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(b.life, cancel)
	return ctx, func() {
		stop()
		cancel()
		b.sent()
	}, nil
}

// extendingBatchingSettler is the settler of a broker that has both: a
// visibility timeout and a batched settlement call. SQS and Redis are both.
type extendingBatchingSettler struct {
	batchingSettler
	extender mq.DeadlineExtender
}

// Extend delegates to the extender the wrapper was built with.
func (e extendingBatchingSettler) Extend(ctx context.Context, d *mq.DriverDelivery, by time.Duration) error {
	return e.extender.Extend(ctx, d, by)
}

// keepingBatchingSettler is an extendingBatchingSettler that delegates Keep as
// well. SQS's is one.
type keepingBatchingSettler struct {
	extendingBatchingSettler
	settlement.Keeper[mq.DriverDelivery]
}

// wallClock is the default time source: package time, which follows the bubble
// clock inside testing/synctest.
type wallClock struct{}

// Now returns the current time.
func (wallClock) Now() time.Time { return timeNow() }

// NewTimer returns a timer that fires once after d.
func (wallClock) NewTimer(d time.Duration) mq.Timer { return &wallTimer{t: time.NewTimer(d)} }

// wallTimer adapts *time.Timer to mq.Timer.
type wallTimer struct{ t *time.Timer }

func (w *wallTimer) C() <-chan time.Time        { return w.t.C }
func (w *wallTimer) Stop() bool                 { return w.t.Stop() }
func (w *wallTimer) Reset(d time.Duration) bool { return w.t.Reset(d) }

// The batch settler's failures.
var (
	errNilSettler  = errcode.New(errcode.InvalidArgument, "iqmq/driverkit: NewBatchSettler was given no settler")
	errBatching    = errcode.New(errcode.InvalidConfig, "iqmq/driverkit: the batching strategy is not one of immediate, count, time or hybrid")
	errBatchBounds = errcode.New(errcode.InvalidConfig, "iqmq/driverkit: a BatchSettler's MaxItems and Interval cannot be negative")
)

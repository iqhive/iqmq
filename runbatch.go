package iqmq

import (
	"context"
	"errors"
	"time"

	"github.com/iqhive/iqmq/internal/dispatch"
	"github.com/iqhive/iqmq/internal/errcode"
)

// RunBatch consumes deliveries and dispatches them to h in batches until ctx
// is done, the consumer closes, or the runner halts.
//
// It is Run's loop with one difference: what a worker is given is the GROUP of
// deliveries one fetch produced for one lane, rather than one delivery. The
// admission slots, the lane routing, the failure policy, the dead-letter route
// and the shutdown are Run's, unchanged — a batch is a handler shape, not a
// second runner.
//
// A batch never crosses a lane. The deliveries of one fetch are split into
// maximal runs that route the same way, and each run is handed to its lane as
// one batch, so the ordering survives batching: under the default
// OrderingByKey a batch holds the deliveries of one key hash, and under
// OrderingUnordered a whole fetch is one batch. A batch is therefore as large
// as the fetch and the routing allow, and a runner whose every message has a
// distinct key hands over batches of one. With one worker, on a driver that can
// extend a lease, what several fetches bring while h is busy makes one batch too, as
// long as it routes the same way, but none larger than the largest fetch so far.
//
// The run settles the messages of a batch together at its end, so their leases
// have to last for the whole of it. Without WithLeaseExtension, on a driver that can
// extend a lease, a batch that takes longer than that and loses messages makes the
// next ones smaller. They hold as many as h gets through in three quarters of a
// lease, and of messages without a key each of several workers gets no more than an
// even part of what the run may hold. They hold more again as they take less. About one
// full batch in forty is larger in any case, to see whether h takes any longer for that,
// and comes again if it takes too long. WithLeaseExtension keeps the leases instead.
//
// The result decides the batch:
//
//   - nil acks every delivery in it;
//   - a *BatchError settles each delivery by its own entry, which is why the
//     entries are index-aligned with the slice the handler was given: a nil
//     entry acks, and a non-nil one takes the failure path exactly as a
//     Handler's returned error does, including the control errors, and a
//     directive wrapping the whole *BatchError (Halt, DeadLetter,
//     RetryAfter or Discard of it) applies to every failed delivery whose
//     own entry names none;
//   - any other error takes that path for every delivery in the batch.
//
// A handler that settled a delivery itself is not overruled, as in Run.
//
// Two options are refused rather than quietly meaning something else:
// WithMiddleware, because Middleware wraps a Handler and there is no
// Handler here to wrap, and OrderingStrict, because its retry holds one
// delivery and calls the handler again — which for a batch would mean calling
// HandleBatch a second time with a subset of the batch it was given, a shape
// the specification does not describe.
//
// Exactly one runner may be active on a consumer, and Run and RunBatch share
// that exclusion.
func (c *ConsumerHandle) RunBatch(ctx context.Context, h BatchHandler, opts ...RunOption) error {
	if noBatchHandler(h) {
		return errRunNoBatchHandler
	}
	cfg, err := resolveRun(c.cfg, opts)
	if err != nil {
		return err
	}
	switch {
	case len(cfg.mw) > 0:
		return errRunBatchMiddleware
	case cfg.orderMode == OrderingStrict:
		return errRunBatchStrictOrdering
	}
	if !c.running.CompareAndSwap(false, true) {
		return errRunAlreadyRunning
	}
	defer c.running.Store(false)
	if c.closed() {
		return ErrClosed
	}
	r, err := newRunner(ctx, c, nil, h, cfg)
	if err != nil {
		return err
	}
	c.run.Store(r)
	defer c.run.Store(nil)
	return r.run(ctx)
}

// noBatchHandler is noHandler for RunBatch: h is nil or a nil
// BatchHandlerFunc, which is a non-nil BatchHandler that panics on every
// batch.
func noBatchHandler(h BatchHandler) bool {
	f, isFunc := h.(BatchHandlerFunc)
	return h == nil || isFunc && f == nil
}

// dispatchGroups submits the first got deliveries to their lanes in groups:
// maximal runs of deliveries that route the same way. all reports that the fetch had
// room for more.
//
// The group's LEADER is its first item and is what the lane pool carries; the
// rest hang off it. A group the submission could not place goes back to the
// broker with every delivery fetched after it, for the reason dispatch gives.
//
// While batches are kept small, a run of messages that any worker may have can be more
// than one group (laneGuard.share).
func (r *runner) dispatchGroups(got int, all bool) error {
	if r.guard != nil && int64(got) > r.guard.largest.Load() {
		r.guard.largest.Store(int64(got))
	}
	for i := 0; i < got; {
		lead := r.held[i]
		route := r.lanes.route(&lead.d)
		to, end := route, got
		if r.guard != nil && !route.Keyed {
			to, end = r.guard.share(got-i, all)
			end += i
		}
		lead.group = lead.group[:0]
		j := i
		for ; j < end; j++ {
			if j > i && r.lanes.route(&r.held[j].d) != route {
				break
			}
			lead.group = append(lead.group, r.take(j))
		}
		if err := r.submitGroup(lead, to); err != nil {
			for _, it := range lead.group {
				r.giveBack(it)
			}
			for k := j; k < got; k++ {
				r.giveBack(r.take(k))
			}
			return err
		}
		i = j
	}
	return nil
}

// submitGroup is submit for the group that lead leads. It counts the group's messages
// once they are on their lane (guardedLane.has).
func (r *runner) submitGroup(lead *runItem, route dispatch.Route) error {
	n := len(lead.group)
	if err := r.submit(lead, route); err != nil || r.guard == nil {
		return err
	}
	r.guard.held[r.lanes.pool.Route(route)].has.Add(int64(n))
	return nil
}

// handleGroup runs one group on a worker goroutine. It is one batch, or while the run
// keeps those small as many as it takes. What does not fill the last of them goes with
// the next group, if that is on the lane by then and routed the same way.
func (r *runner) handleGroup(lead *runItem) {
	// The slice is the worker's from here on. The leader's slot may be back before the
	// rest of the group is handled, and lead another one.
	items := lead.group
	lead.group = nil
	if r.guard == nil {
		r.putBack(r.handleBatch(items, nil), nil)
		return
	}
	lane := r.guard.cameTo(lead)
	if len(lane.inHand) > 0 && r.lanes.route(&lane.inHand[0].d) != r.lanes.route(&lead.d) {
		r.handleInHand(lane, false)
	}
	if len(lane.inHand) == 0 {
		lane.inHand = items
	} else {
		lane.inHand = append(lane.inHand, items...)
		lead.group = items[:0]
	}
	r.handleInHand(lane, true)
}

// handleInHand makes batches of what the worker of lane has in hand. With wait, it
// leaves what does not fill one for the next group on the lane.
//
// How many messages a batch gets is decided as the worker comes to it, by how long the
// ones before it took (laneGuard.fits).
func (r *runner) handleInHand(lane *guardedLane, wait bool) {
	for len(lane.inHand) > 0 {
		items := lane.inHand
		n, full := r.guard.fits(len(items))
		if !full && wait && lane.queued() > 0 {
			return
		}
		lane.inHand = items[n:]
		free := r.handleBatch(items[:n:n], lane)
		lane.free = append(lane.free, free...)
		if r.guard.fewLeft(lane, n) {
			r.guard.forget(free)
			continue
		}
		r.putBack(lane.free, lane)
		lane.free = lane.free[:0]
	}
}

// leaveBatch is leave for every slot of a batch. It returns those that are to go back
// in one step (putBack).
//
// One by one, the next fetch finds only the first few of them free, and so batches come
// apart. That suits several workers, because one batch with all of the slots leaves the
// others nothing to do. It does not suit one worker, or several whose batches are kept
// small.
//
// The slice goes with the slot that is given back last, or with the first of those that
// go together. The fetch loop may fill that one at once, and have it lead a group.
func (r *runner) leaveBatch(items []*runItem, lane *guardedLane) (free []*runItem) {
	if r.cfg.concurrency > 1 && (r.guard == nil || r.guard.most.Load() == 0) {
		lane.leaves(len(items))
		for _, it := range items[1:] {
			r.leave(it)
		}
		items[0].group = items[:0]
		r.leave(items[0])
		return nil
	}
	free = items[:0]
	for _, it := range items {
		if it.parkFor > 0 {
			lane.leaves(1)
			r.leave(it)
			continue
		}
		if r.guard != nil {
			r.guard.finished(it)
			r.guard.letGo(it, it.watch.h)
		}
		r.unhold(&it.d)
		it.clear()
		free = append(free, it)
	}
	if len(free) > 0 {
		free[0].group = free[:0]
	}
	return free
}

// putBack is recycle for slots of a lane that are clear already, in one step.
func (r *runner) putBack(its []*runItem, lane *guardedLane) {
	if len(its) == 0 {
		return
	}
	lane.leaves(len(its))
	for _, it := range r.free.putAll(its) {
		r.endLease(it)
		r.recycle(it)
	}
}

// handleBatch runs one batch on a worker goroutine: the handler, then the
// settlement its result asks for, then the slots back, or those that it returns to its
// caller for that (leaveBatch). lane is nil in a run with no guard.
func (r *runner) handleBatch(items []*runItem, lane *guardedLane) (free []*runItem) {
	if r.stopped(items...) {
		// Every delivery of the batch goes back to the broker, in every
		// settlement mode.
		for _, it := range items {
			if !it.d.Settled() {
				r.endLease(it)
				r.requeue(&it.d)
			}
			it.clear()
		}
		return items
	}
	if r.guard != nil {
		if items = r.beginBatch(items, lane); len(items) == 0 {
			return nil
		}
	}
	for _, it := range items {
		r.hold(&it.d)
	}
	// Each slot goes back, or to the park with its delivery, once the batch
	// is settled, its lease ticket released before the slot is recycled: a
	// released ticket is the promise that nothing is still extending the
	// delivery a slot held, and recycling the slot before that promise is
	// the race FuzzDispatcher found (release).
	defer func() { free = r.leaveBatch(items, lane) }()
	ds := r.batchOf(items)
	// A handler that is given a batch is given one context for it, which ends
	// with the first lease of the batch to run out. They were granted together
	// mostly, and may have been extended one by one since.
	ctx, release := r.handlerCtx(items...)
	err := r.invokeBatch(ctx, ds)
	cut := err != nil && ctx.Err() != nil
	release()
	r.settleGroup(items, err)
	if r.guard != nil {
		r.guard.batchEnded(items, cut)
	}
	return nil // leaveBatch says which
}

// beginBatch ends the wait of a batch's deliveries for their worker, and gives
// back those whose leases are gone (laneGuard.begin). It returns the others.
//
// The extensions a batch needs before it starts are asked for side by side.
func (r *runner) beginBatch(items []*runItem, lane *guardedLane) []*runItem {
	g := r.guard
	var late []*runItem
	for _, it := range items {
		if !g.fresh(it) {
			late = append(late, it)
		}
	}
	if len(late) == 0 {
		return items
	}
	sideBySide(len(late), func(i int) bool {
		late[i].watch.lost = !g.begin(late[i])
		return true
	})
	lost := late[:0]
	for _, it := range late {
		if it.watch.lost {
			lost = append(lost, it)
		}
	}
	if len(lost) == 0 {
		return items
	}
	kept := items[:0]
	for _, it := range items {
		if !it.watch.lost {
			kept = append(kept, it)
		}
	}
	for _, it := range lost {
		r.endLease(it)
		r.requeue(&it.d)
		it.clear()
	}
	r.putBack(lost, lane)
	return kept
}

// batchOf is the slice a batch handler is given: that of the batch's first slot,
// which it reuses for every batch it is the first of, holding the deliveries where
// they lie in their slots, or under SettlementManual a batch the handler owns
// (ownedBatch).
func (r *runner) batchOf(items []*runItem) []*Delivery {
	if r.cfg.settlement == SettlementManual {
		return ownedBatch(items, r.c.settler != nil)
	}
	first := items[0]
	ds := first.ds[:0]
	for _, it := range items {
		ds = append(ds, &it.d)
	}
	first.ds = ds
	return ds
}

// ownedBatch is owned for a batch: copies of the deliveries in a slice of
// their own, so that a handler under SettlementManual that keeps the slice, or
// a delivery from it, to settle later still has its own batch once the slots
// and the leader's slice have been reused for the next one. It costs two
// allocations per batch. Each copy is marked as the handler's to settle
// (HandlerSettles) when the source can settle it, as owned marks one.
func ownedBatch(items []*runItem, settleable bool) []*Delivery {
	copies := make([]Delivery, len(items))
	ds := make([]*Delivery, len(items))
	for i, it := range items {
		copies[i] = it.d
		copies[i].handlerSettles = settleable
		ds[i] = &copies[i]
	}
	return ds
}

// invokeBatch calls the batch handler, turning a panic into a *PanicError when
// recovery is on.
//
// The recovery is per BATCH and not per delivery, because the handler is: a
// panic halfway through a batch says nothing about which deliveries were
// processed, so every delivery of the batch takes the failure — which is
// exactly what the specification says a non-*BatchError result means.
func (r *runner) invokeBatch(ctx context.Context, ds []*Delivery) (err error) {
	if r.cfg.recover {
		defer func() {
			if v := recover(); v != nil {
				err = &PanicError{Value: v, Stack: stack()}
			}
		}()
	}
	return r.bh.HandleBatch(ctx, ds)
}

// settleGroup applies the batch result to every delivery in the batch.
//
// A *BatchError whose entries are not index-aligned with the batch would
// report one delivery's outcome for another, which is how a batch loses a
// message in silence. The alignment is the handler's contract and is
// checked here rather than trusted: a shorter list settles the deliveries it
// covers by their own entries and the rest by the *BatchError itself, and a
// longer one's surplus entries name no delivery and are ignored. An entry's
// directive speaks for its own delivery only. A directive wrapping the whole
// *BatchError speaks for every failed delivery the entries leave without
// one — the covered failures as much as the uncovered rest — so
// Halt(&BatchError{...}) halts however well the entries line up; without
// one, those deliveries fail under the ordinary policy.
//
// Under SettlementManual the handler owns every delivery it was given, and
// each is read as runner.settleManual reads one: a postponed delivery goes
// back to the broker as under SettlementAuto, an unsettled one whose batch
// panicked takes the failure policy, and Halt and OrderingStopOnFailure stop
// the run. In either mode those two stop it whether or not the handler
// settled the delivery (runner.stopOn).
func (r *runner) settleGroup(items []*runItem, err error) {
	manual := r.cfg.settlement == SettlementManual
	if err == nil {
		if manual {
			return
		}
		for _, it := range items {
			if !it.d.Settled() {
				r.ack(&it.d)
			}
		}
		return
	}
	above, aboveDelay := DirectiveNone, time.Duration(0)
	be := asBatchError(err)
	if be != nil {
		above, aboveDelay = directiveAbove(err, be)
	}
	for i, it := range items {
		d := &it.d
		directive, delay, cause := batchOutcome(i, err, be, above, aboveDelay)
		switch {
		case manual:
			// The strict hold is refused for a batch runner, so neither this
			// nor failAs below ever asks for another attempt here. RunBatch
			// takes no middleware, so the handler was given every delivery.
			_ = r.settleManualAs(it, cause, directive, delay, true)
		case d.Settled():
			r.stopOn(it, cause, directive)
		case cause == nil:
			r.ack(d)
		default:
			_ = r.failAs(it, d, cause, directive, delay)
		}
	}
}

// batchOutcome is what delivery i of a failed batch settles by: the directive
// it fails under, with its delay, and the error it fails with, which is nil
// when its own entry acks it. be is the *BatchError in err, or nil, and above
// is the directive wrapped around it (see settleGroup).
func batchOutcome(i int, err error, be *BatchError, above Directive, aboveDelay time.Duration) (Directive, time.Duration, error) {
	if be == nil {
		directive, delay := DirectiveOf(err)
		return directive, delay, err
	}
	if i >= len(be.Errs) {
		return above, aboveDelay, err
	}
	cause := be.Errs[i]
	if cause == nil {
		return DirectiveNone, 0, nil
	}
	directive, delay := DirectiveOf(cause)
	if directive == DirectiveNone && above != DirectiveNone {
		// The batch-wide directive is reported with the error that carried
		// it, as for the deliveries the entries do not cover.
		return above, aboveDelay, err
	}
	return directive, delay, cause
}

// directiveAbove reports the directive err carries above be in its chain: one
// wrapped around the whole *BatchError, never one of be's own entries.
func directiveAbove(err error, be *BatchError) (Directive, time.Duration) {
	for err != nil && err != error(be) { //nolint:errorlint // the chain is walked by hand to stop at be
		if e, ok := err.(*ControlError); ok { //nolint:errorlint // as DirectiveOf
			return e.Directive, e.Delay
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			break
		}
		err = u.Unwrap()
	}
	return DirectiveNone, 0
}

// asBatchError reports the *BatchError in err, if there is one.
func asBatchError(err error) *BatchError {
	var be *BatchError
	if errors.As(err, &be) {
		return be
	}
	return nil
}

// The batch runner's configuration failures.
var (
	errRunNoBatchHandler      = errcode.New(errcode.InvalidConfig, "iqmq: RunBatch needs a handler")
	errRunBatchMiddleware     = errcode.New(errcode.InvalidConfig, "iqmq: WithMiddleware wraps a Handler and RunBatch has none")
	errRunBatchStrictOrdering = errcode.New(errcode.InvalidConfig, "iqmq: RunBatch cannot hold a batch for a strictly ordered retry")
)

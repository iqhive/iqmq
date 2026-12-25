package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kgo"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/driverkit/nack"
)

// The settler implements the mandatory settlement surface and the optional
// batched one.
//
// It does NOT implement [github.com/iqhive/iqmq.DeadlineExtender], and that is
// a decision rather than an omission: Kafka grants no per-record lease. What a
// Kafka consumer has is the group's own poll interval, which belongs to the
// member and not to a delivery, so there is nothing an Extend could move and a
// settler that pretended otherwise would let a handler believe it had bought
// time it did not have.
var (
	_ mq.Settler      = (*settler)(nil)
	_ mq.BatchSettler = (*settler)(nil)
)

// settler settles one source's deliveries (one per source).
type settler struct{ s *source }

// Ack settles a delivery positively.
//
// Positively means "this offset has completed", not "this offset is
// committed": the tracker records the completion and the watermark moves to
// the offset after the highest record whose completion can no longer lose
// work. A failed or unresolved offset below it blocks the commit, which is
// what makes the commit safe rather than merely recent.
//
// The commit itself is the commit loop's, [Backend.Commit]'s or a
// revocation's. Acknowledging is therefore cheap — no round trip — and the
// price is the at-least-once window, which is [Config.CommitInterval] wide and
// is documented on the driver page.
// It does NOT consult ctx, and that is deliberate. Acknowledging is a LOCAL
// operation on this driver — the offset completes in a tracker and the
// watermark moves; the commit is the ticker's, a revocation's or
// [Backend.Commit]'s — so there is no round trip for a context to bound, and
// refusing a completion because a context is cancelled would lose it and
// cause a redelivery for no reason.
//
// It also produced a wrong answer. `Delivery.Ack` takes no context, so the one
// the core supplies is cancelled when the CONSUMER closes — and a settler that
// checked it reported CodeCanceled, which a caller who cancelled nothing
// cannot explain, for what is in fact a closed consumer. The answer for
// that is ErrClosed, and [source.resolve] is what gives it.
// TestCloseRacesSettlement found it: 1,207 of 2,000 settlements crossing a
// Close came back as "context canceled".
func (st *settler) Ack(_ context.Context, d *mq.DriverDelivery) error {
	p, err := st.s.resolve(d)
	if err != nil {
		return err
	}
	return st.s.complete(p, d)
}

// AckBatch settles every delivery in ds positively.
//
// It is not an optimisation of a loop: a cumulative acknowledgement means the
// watermark after a batch is computed once and committed once, so a batch of a
// thousand costs the same commit as a batch of one. The per-item results are
// index-aligned with ds, which is the contract a partial response needs.
//
// The answer comes from [driverkit.CollapseBatch], which is the settlement
// rule as well as the publication one: it returns the single error only
// when EVERY delivery failed with the same outcome. This
// used to return the first failure whenever every delivery failed, and
// driverkit's batching settler gives a single error to every delivery of the
// batch — so a delivery whose settlement outcome was unknown would have been
// told it was definitely refused, which the state machine separates from
// settlement-unknown and which "ambiguous settlement stays explicitly
// unknown" forbids. Every error this loop can produce today is a definite
// one ([source.resolve] answers ErrClosed, not-settleable or lease-lost, and
// [source.complete] lease-lost), so the collapse is sound here by accident
// rather than by construction; the rule is applied anyway, because the next
// error added to either should not have to remember it. NackBatch's mixture
// is reachable now.
func (st *settler) AckBatch(ctx context.Context, ds []*mq.DriverDelivery) error {
	if len(ds) == 0 {
		return nil
	}
	errs := make([]error, len(ds))
	for i, d := range ds {
		p, err := st.s.resolve(d)
		if err != nil {
			errs[i] = err
			continue
		}
		errs[i] = st.s.complete(p, d)
	}
	return driverkit.CollapseBatch(errs)
}

// Nack settles a delivery negatively under o.
//
// Kafka has no per-record negative acknowledgement, so what this does is the
// strategy ([github.com/iqhive/iqmq/driverkit/nack]). The plan
// it returns is followed literally, and the ORDER within a republishing plan
// is the specification: the record is published to its destination and confirmed FIRST,
// and only then is the original offset completed. A driver that completed the
// offset first would lose the record whenever the publication failed, which is
// the defect the specification calls out by name ("a failed or ambiguous DLQ publish never
// acks the original").
// Like Ack it does not consult ctx for its own sake — see Ack for why — but
// it does pass it on: a plan that republishes performs a produce, and that
// round trip is bounded by the context and by [Config.RequestTimeout].
func (st *settler) Nack(ctx context.Context, d *mq.DriverDelivery, o mq.NackOptions) error {
	s := st.s
	p, err := s.resolve(d)
	if err != nil {
		return err
	}
	// The plan is made from the unprefixed name: Info.Source is the Kafka
	// name, prefix included, and [source.republish] prefixes whatever
	// destination it is handed, so planning from Info.Source sent every
	// move to a topic with the prefix on it twice.
	plan, err := s.strategy.Plan(nack.Delivery{
		Topic:     TopicOf(s.prefix, d.Info.Source),
		Partition: d.Info.Partition,
		Offset:    d.Info.Offset,
		Attempt:   d.Info.Attempt,
	}, o)
	if err != nil {
		if errors.Is(err, mq.ErrUnsupported) && o.Action == mq.NackActionDeadLetter {
			return errNoDeadLetter
		}
		return err
	}
	return s.apply(ctx, p, d, plan)
}

// NackBatch settles every delivery in ds negatively under o.
//
// The answer comes from [driverkit.CollapseBatch], and here the mixture is
// reachable: a nack under a republishing strategy performs a produce, and a
// produce that runs out of [Config.RequestTimeout] is AMBIGUOUS while a
// delivery whose generation a rebalance superseded is definitely lease-lost.
// This returned the first failure whenever every delivery failed, and
// driverkit's batching settler gives one error to every delivery of the
// batch: the delivery whose dead-letter copy may already be in the log was
// told "lease lost", which the specification's "ambiguous settlement stays explicitly
// unknown" forbids and which loses the record's only trace.
func (st *settler) NackBatch(ctx context.Context, ds []*mq.DriverDelivery, o mq.NackOptions) error {
	if len(ds) == 0 {
		return nil
	}
	errs := make([]error, len(ds))
	for i, d := range ds {
		errs[i] = st.Nack(ctx, d, o)
	}
	return driverkit.CollapseBatch(errs)
}

// apply performs one nack plan.
func (s *source) apply(ctx context.Context, p *partState, d *mq.DriverDelivery, plan nack.Plan) error {
	switch plan.Op {
	case nack.OpRetryInPlace:
		rec, ok := d.Native.(*kgo.Record)
		if !ok {
			return errNotSettleable
		}
		s.mu.Lock()
		// The lease is checked again under the lock the record is held
		// under, for the reason [source.complete] checks it again. A
		// revocation that finished after resolve has resumed the partition
		// and handed it over, and holding the record now paused it at the
		// client, which franz-go keeps into the partition's next
		// assignment: it came back paused and was never fetched again.
		if p.leaseEndedLocked(d) {
			s.mu.Unlock()
			return errLeaseLost
		}
		p.holdLocked(heldRecord{
			rec: rec, attempt: plan.Attempt,
			due:   s.b.now().Add(plan.Delay),
			pause: plan.Pause,
		})
		if plan.Pause {
			s.pauseLocked(p)
		}
		s.releaseLocked(p)
		// The waiting poll's deadline was taken before this record was
		// held, and a paused partition may never end the poll at all.
		s.wakeLocked()
		s.mu.Unlock()
		s.flushPauses()
		return nil
	case nack.OpRepublish, nack.OpDeadLetter:
		// The publication first, the completion second, and nothing at
		// all if the publication fails: the ordering, and the reason
		// TestCriticalRetryTopicPublicationFails exists.
		if err := s.republish(ctx, p, d, plan); err != nil {
			return err
		}
		return s.complete(p, d)
	case nack.OpDrop:
		return s.complete(p, d)
	case nack.OpStop:
		s.mu.Lock()
		if p.leaseEndedLocked(d) {
			// As above: the record is the next owner's, and the in-flight
			// count this would release is no longer this delivery's. The
			// revocation cleared it, and a later assignment counts its
			// own deliveries in it.
			s.mu.Unlock()
			return errLeaseLost
		}
		if s.stopped == nil {
			s.stopped = errStopped
		}
		s.releaseLocked(p)
		// A Fetch waiting on the broker would otherwise wait for the next
		// record, and Run with it.
		s.wakeLocked()
		s.mu.Unlock()
		// The offset is deliberately NOT completed: the record is
		// unacknowledged, so whoever reopens this subscription gets it
		// again. Fetch reports errStopped from now on, and hands nothing
		// more out ([source.absorb], [source.takeLocal]), which is how the
		// halt reaches the application.
		return nil
	default:
		return errNotSettleable
	}
}

// complete records that an offset has finished, advances the watermark and
// lets the partition resume, or reports ErrLeaseLost when the delivery's
// partition has changed hands since [source.resolve] answered for it.
//
// The second look is made under the lock the completion is made under.
// resolve lets go of its lock before this takes it, and a revocation reads the
// boundary it commits in between ([source.lastBoundary]): a completion made
// after that read is carried by no commit, and the settlement that made it was
// answered nil while the record went to the partition's next owner. A nack
// that republishes holds that gap open for a whole produce.
func (s *source) complete(p *partState, d *mq.DriverDelivery) error {
	s.mu.Lock()
	if p.leaseEndedLocked(d) {
		s.mu.Unlock()
		return errLeaseLost
	}
	_, advanced := p.tr.Complete(d.Gen, d.Info.Offset)
	if advanced {
		p.dirty = true
	}
	delete(p.firstAt, d.Info.Offset)
	dropped := p.dropHeldLocked(d.Info.Offset)
	s.releaseLocked(p)
	s.maybeResumeLocked(p)
	if dropped || backlogReadyLocked(p) {
		// The partition stays paused until its backlog is handed out,
		// and only Fetch hands it out: a Fetch already waiting on the
		// broker would otherwise wait for its whole deadline. A held
		// record dropped here may have been what kept a later one back.
		s.wakeLocked()
	}
	s.mu.Unlock()
	s.flushPauses()
	return nil
}

// releaseLocked accounts one settled delivery and wakes a revocation that is
// waiting for the partition to drain.
func (s *source) releaseLocked(p *partState) {
	if p.inflight > 0 {
		p.inflight--
	}
	if p.inflight == 0 {
		s.signalReleased()
	}
}

// signalReleased wakes the revocation waiting on [source.released], if one
// is, without blocking: a signal already pending wakes it just as well.
func (s *source) signalReleased() {
	select {
	case s.released <- struct{}{}:
	default:
	}
}

// dropHeldLocked removes a redelivery this offset was waiting for, which is
// what a completion after a nack means: the caller nacked the delivery, then
// something completed the offset, and the held record must not be handed out
// for an offset the tracker has resolved. It reports whether there was one.
func (p *partState) dropHeldLocked(off int64) bool {
	out := p.held[:0]
	for _, h := range p.held {
		if h.rec.Offset != off {
			out = append(out, h)
		}
	}
	dropped := len(out) < len(p.held)
	p.held = out
	return dropped
}

// republish publishes the record to the plan's destination and waits for the
// confirmation.
//
// It goes through the backend's mover, with acks=all, so a record moved
// to a retry topic or a dead-letter topic is as durable as one a caller
// published. The provenance headers are stamped on a COPY of the
// record's headers: the fetched record is still the delivery's Native and
// other goroutines may be reading it.
func (s *source) republish(ctx context.Context, p *partState, d *mq.DriverDelivery, plan nack.Plan) error {
	rec, ok := d.Native.(*kgo.Record)
	if !ok {
		return errNotSettleable
	}
	dest, err := Topic(s.b.cfg.TopicPrefix, plan.Topic)
	if err != nil {
		return err
	}
	buf := s.b.getRecbuf()
	owned := true
	defer func() {
		if owned {
			s.b.putRecbuf(buf)
		}
	}()
	buf.rec.Topic = dest
	buf.rec.Key = rec.Key
	buf.rec.Value = rec.Value
	buf.rec.Headers = append(buf.rec.Headers[:0], rec.Headers...)
	// The copy's timestamp is left for franz-go, which stamps the produce
	// time: the move's own. It took the original's, from which the
	// destination's time-based retention counts, and from which franz-go
	// counted the delivery timeout before v1.22.5: the move of a record
	// older than that failed before anything was sent, as an unknown
	// outcome. A creation time the original's timestamp carried is kept in
	// the marker ([keepCreated]).
	keepCreated(&buf.rec, rec.Timestamp)
	s.mu.Lock()
	firstAt := p.firstAt[d.Info.Offset]
	s.mu.Unlock()
	stampProvenance(&buf.rec, &d.Info, plan.Attempt, plan.Reason, firstAt)
	mover, err := s.b.mover()
	if err != nil {
		return s.b.errs.Map(mq.OpNack, TopicOf(s.b.cfg.TopicPrefix, dest), s.group, err)
	}
	// franz-go places a copy produced on a client that is already closed
	// before it fails it, so the failure would read as one that may have
	// been sent ([closedHolding]). Nothing was, as [sink.check] says for a
	// publication, and nothing is to a topic franz-go has given up.
	refused := mover.refuse(nil, dest)
	if mover.cl.Context().Err() != nil {
		refused = kgo.ErrClientClosed
	}
	if refused != nil {
		return s.b.errs.Map(mq.OpNack, TopicOf(s.b.cfg.TopicPrefix, dest), s.group, refused)
	}
	// The mark tells a copy franz-go never sent from one it may have, as it
	// does for a publication ([sink.build]). The mover is the producer, or a
	// client this driver built with its own partitioner, so a producer that
	// takes the mark has a mover that takes it too.
	if s.b.marks {
		buf.rec.Partition = unplaced
	}

	// The wait is bounded. franz-go retries a retryable produce error until
	// the delivery timeout, which is two minutes by default, and a
	// settlement that blocked a handler for two minutes would take the
	// consumer out of its group long before it returned. The bound is the
	// request timeout, and the outcome of a move that runs out of it is
	// ambiguous rather than failed.
	//
	// It bounds the WAIT and not the copy, which is produced under a
	// context the bound cannot end once franz-go has placed it, as a
	// publication is ([sink.produceWaited], [placement]): a move whose
	// context ended failed every other move and publication queued on its
	// partition. The copy stays with franz-go and the promise frees it.
	pctx, cancel := s.b.bound(ctx)
	defer cancel()
	place := newPlacement(context.WithoutCancel(pctx), mover.hooked)
	stopCut := context.AfterFunc(pctx, place.cut)
	mover.cl.Produce(place, &buf.rec, func(rec *kgo.Record, err error) { //nolint:contextcheck // place is pctx without its cancellation, which pctx cuts until franz-go places the copy
		switch buf.finish(mover.answer(nil, rec, err)) {
		case handoffRan:
			buf.ran <- struct{}{}
		default:
			s.b.putRecbuf(buf)
		}
	})
	stopCut()
	// A copy cut before franz-go placed it is refused at once, and never
	// sent: its answer is the cut, as a publication's is ([sink.await]).
	detached := place.take()
	stop := pctx.Done()
	if !detached {
		stop = nil
	}
	select {
	case <-buf.ran:
	case <-stop:
		if buf.leave(true) {
			owned = false
			return s.moveFailed(dest, nil, pctx.Err())
		}
		<-buf.ran
	}
	perr := buf.err
	if perr != nil && !detached && !s.b.maySend(&buf.rec) {
		perr = context.Canceled
	}
	return s.moveFailed(dest, &buf.rec, perr)
}

// moveFailed maps a move's failure: nil for a copy the broker accepted, and
// for a copy whose answer the call did not wait for (rec nil), an unknown
// outcome.
func (s *source) moveFailed(dest string, rec *kgo.Record, perr error) error {
	if perr == nil {
		return nil
	}
	// The publication failed or its outcome is unknown. Either way the
	// original offset stays uncommitted and the delivery stays settleable,
	// so the caller may nack again: the specification forbids acknowledging the original
	// on a failed or ambiguous move. A copy franz-go never placed was never
	// sent, so its failure is definite, as a publication's is
	// ([sink.produceFailed]): a nack whose ctx ended while the copy waited for
	// buffer room reported an unknown outcome. A copy franz-go may have sent
	// and then failed with an unknown topic was retried into that answer, and
	// its outcome is unknown ([unknownAfterRetries]); so is that of one the
	// client's Close failed while franz-go held it ([closedHolding]), and of
	// one franz-go failed with the error of a request that could not reach a
	// broker ([connectFailed]).
	sent := s.b.maySend(rec)
	mapped := s.b.errs.MapNet(mq.OpNack, TopicOf(s.b.cfg.TopicPrefix, dest), s.group, perr, sent)
	var oe *mq.OpError
	if !errors.As(mapped, &oe) {
		return mapped
	}
	if sent && (unknownAfterRetries(perr) || closedHolding(perr) || connectFailed(perr)) {
		oe.Code, oe.Ambiguous = mq.CodeSettlementUnknown, true
	}
	if !oe.Ambiguous {
		return mapped
	}
	if !sent {
		return neverSent(oe)
	}
	s.b.ambiguous.Add(1)
	return mapped
}

package kafkago

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	kgo "github.com/segmentio/kafka-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// The sink implements the mandatory publication surface and all four optional
// ones.
//
// All four are real here, and each of them costs something particular on this
// client, which is why each is worth a line:
//
//   - [github.com/iqhive/iqmq.BatchSink] because a Kafka produce request
//     carries many records and kafka-go's writer batches per partition, so a
//     batch of a hundred is one round trip per partition rather than a hundred
//     — but only when [Config.BatchMaxRecords] is raised, because the writer's
//     batch size is what decides how many records one request carries and the
//     default is one;
//   - [github.com/iqhive/iqmq.AsyncSink] because kafka-go's writer will
//     produce without waiting when Async is set, so the asynchronous surface
//     costs no goroutine per message, which the specification forbids — at the price of a
//     SECOND writer, since Async is a field of the writer ;
//   - [github.com/iqhive/iqmq.OwnedSink] because the message's storage is
//     released the moment the completion runs, which is earlier than a
//     synchronous Publish can release it;
//   - [github.com/iqhive/iqmq.FlushSink] because a publication under
//     ConfirmNone is in a batch, and a caller has to be able to wait for it.
//     kafka-go has no Flush — Close is its only flush, and Close is terminal —
//     so the driver counts what it has admitted.
var (
	_ mq.Sink      = (*sink)(nil)
	_ mq.BatchSink = (*sink)(nil)
	_ mq.AsyncSink = (*sink)(nil)
	_ mq.OwnedSink = (*sink)(nil)
	_ mq.FlushSink = (*sink)(nil)
)

// sink is one open publisher, bound to one topic for its lifetime.
type sink struct {
	b        *Backend
	topic    string // the portable topic
	name     string // the Kafka topic, with the configured prefix
	meta     metadataMode
	confirm  mq.ConfirmationMode
	receipts bool
	// path is the health path of the publications nobody waits for, a
	// ConfirmNone Publish's and a PublishOwned's: a failure of one is
	// reported to health, and the sink's next success clears it ([paths]).
	path healthPath

	once   sync.Once
	closed chan struct{}
	// answering is held while a PublishAsync's report writes into the
	// caller's receipt, and while Close closes closed ([sink.fillOpen]).
	answering sync.Mutex
	// life ends when Close runs, and a synchronous publication waits under it
	// as well as under its caller's context ([sink.bound]).
	life context.Context
	end  context.CancelFunc

	// pending counts the publications this sink admitted to the asynchronous
	// writer and that are not yet completed, which is what Flush waits for:
	// kafka-go's Writer has no Flush of its own, only Close, which is
	// terminal, so the driver counts.
	pending pending
}

// completion is the writer-level callback both producers share, and it is the
// only route from a produce response back to the caller: kafka-go's
// WriteMessages returns an error and nothing else, so a partition, an offset
// and an asynchronous outcome can only arrive here.
//
// The messages it is handed are the writer's own copies of the values the
// driver submitted, with Topic, Partition, Offset and Time filled in from the
// produce response — and with WriterData intact, which is what makes them
// attributable. All of them belong to one partition and one produce, so err is
// the whole batch's.
//
// It runs on a writer goroutine, and on the synchronous path it runs BEFORE
// WriteMessages returns (kafka-go calls Completion and then closes the batch's
// done channel), which is what makes the answer recorded here visible to a
// Publish that WriteMessages returned nil to.
//
// It never writes the caller's receipt. A synchronous WriteMessages whose ctx
// ended returns at once and the batch carries on, so this can run after the
// caller was told the publication failed and has reused its receipt for
// another one. The answer goes into the route, the driver's own storage, and
// [route.fill] copies it out for the publication that succeeded.
func (b *Backend) completion(msgs []kgo.Message, err error) {
	// err is the batch's last attempt's answer; see afterAttempts.
	err = afterAttempts(err, b.cfg.MaxAttempts)
	for i := range msgs {
		r, ok := msgs[i].WriterData.(*route)
		if !ok {
			continue
		}
		if err == nil {
			r.answer(&msgs[i])
		}
		// The order matters: settle may hand the buffer's contents to a
		// caller's callback, and release may put the buffer back in the pool
		// for another publication to overwrite.
		buf := r.buf
		_ = r.settle(err)
		if buf != nil {
			buf.release()
		}
	}
}

// Publish admits one message.
//
// The order is fixed and it is the specification: the per-call controls Kafka cannot
// honour are refused before anything is written, then the size limit is
// checked, then the metadata is mapped, and only then does the message go to
// the writer.
//
// Under ConfirmAccepted and ConfirmDurable — the same boundary here — the call
// waits for the produce response, which arrives when every in-sync replica has
// the record in its log. Under ConfirmNone it returns as soon as the record is
// in the writer's batch.
//
// Every mode copies the message's key, body and headers first. The caller may
// reuse them the instant Publish returns, and kafka-go can still be holding
// the record then: under ConfirmNone, on a borrowed writer whose Async is true,
// and whenever the caller's context or the publisher's Close ends the wait. The
// buffers are pooled, so the steady state allocates nothing.
func (s *sink) Publish(ctx context.Context, m *mq.Message, o *mq.PublishOptions) error {
	if err := s.check(ctx, m, o); err != nil {
		return err
	}
	if s.confirm == mq.ConfirmNone {
		return s.publishBuffered(ctx, m, o)
	}
	pctx, release := s.bound(ctx)
	defer release()
	if err := s.barrier(pctx); err != nil {
		return err
	}
	buf := s.b.getMsgbuf()
	if err := s.build(buf, m, o, true); err != nil {
		buf.discard()
		return err
	}
	buf.route.msg, buf.route.confirm = s.receiptTarget(m), s.confirm
	// The buffer is REFERENCE-COUNTED from here, and this goroutine drops
	// only its own reference. A synchronous WriteMessages that returns the
	// caller's ctx.Err() has NOT cancelled the produce — kafka-go's own
	// documentation says the messages "might also still be written after this
	// method has already returned" — so the writer may still be reading this
	// record when Publish returns. Returning the buffer to the pool here, as
	// the first draft's `defer putMsgbuf` did, hands a live record's storage
	// to the next publication.
	defer buf.release()
	if err := s.write(pctx, s.b.w, &buf.msg); err != nil {
		return err
	}
	s.b.recovered(&s.path)
	buf.route.fill()
	return nil
}

// barrier waits, under ctx, for the asynchronous publications this sink
// admitted before it began, so that a synchronous publication does not
// overtake them.
//
// The two writers each keep their own batches in order and nothing orders one
// writer's against the other's, so a key published with PublishAsync,
// PublishOwned or a ConfirmNone Publish and then with Publish or PublishBatch
// landed the other way round when the first record's batch was retried. The
// wait is Flush's: it counts this sink's admissions only, and none made after
// it began. Nothing has been sent when it ends, so its error is definite.
//
// It waits for the records queued behind a callback's own on its partition as
// well, and the writer sends those only once the callback returns: a
// synchronous publication made from a CallbackInline callback or a
// PublishOwned release, while this sink has other asynchronous records
// unanswered, waits until its context ends. A borrowed writer whose Async is
// true serves both paths and keeps its own order, so there is nothing to wait
// for.
func (s *sink) barrier(ctx context.Context) error {
	if s.b.w == s.b.wa {
		return nil
	}
	err := s.pending.wait(ctx)
	switch {
	case err == nil:
		return nil
	case s.isClosed():
		return mq.ErrClosed
	default:
		return s.unsent(err)
	}
}

// bound is the context a synchronous publication waits for its produce under:
// ctx, ended early by the sink's Close.
//
// The core's Close releases a publication it is waiting for by closing the
// sink, and kafka-go's writer retries a failed batch up to MaxAttempts times
// behind backoff sleeps, so a sink whose Close did not reach the wait held the
// publisher's Close, and the client's, for every attempt. Ending the wait is
// all a sink can do: the writer is the backend's and holds other sinks'
// records, and the batch goes on, from the driver's copy of the message, until
// the backend's Close cuts it ([Backend.closeClients]). The outcome is
// ambiguous, as for a caller's own cancellation.
func (s *sink) bound(ctx context.Context) (context.Context, func()) {
	pctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.life, cancel)
	return pctx, func() {
		stop()
		cancel()
	}
}

// publishBuffered is the ConfirmNone path: the record goes to the ASYNCHRONOUS
// writer, and the call returns without waiting for the broker. It waits only
// for room in that writer ([sink.room]), as PublishAsync and PublishOwned do.
//
// A receipt cannot be filled: nothing is known about the record yet. The specification
// makes Receipts a publisher configuration, and a publisher configured with
// both Receipts and ConfirmNone is asking for two things that cannot both be
// true; the receipt slot is left as the core zeroed it.
func (s *sink) publishBuffered(ctx context.Context, m *mq.Message, o *mq.PublishOptions) error {
	buf := s.b.getMsgbuf()
	if err := s.build(buf, m, o, true); err != nil {
		buf.discard()
		return err
	}
	if err := s.room(ctx); err != nil {
		buf.discard()
		return err
	}
	defer buf.release()
	epoch := s.pending.add()
	buf.route.report = func(err error) {
		s.b.buffered.give()
		switch {
		case returned(err):
		case err != nil:
			// Nobody is waiting, so the specification makes this a background failure: it
			// goes to health, which is the only place a caller can see it.
			s.b.failed(&s.path, s.produceFailed(err))
			s.closedSinkFailed()
		default:
			s.b.recovered(&s.path)
		}
		s.pending.done(epoch)
	}
	if err := s.b.wa.WriteMessages(ctx, buf.msg); err != nil {
		return s.refused(&buf.route, err)
	}
	return nil
}

// room waits for room in the asynchronous writer for one record
// ([Config.MaxBufferedRecords]). A wait that ends has handed the writer
// nothing, so its error is definite: the context's, or ErrClosed when the
// publisher closed.
func (s *sink) room(ctx context.Context) error {
	err := s.b.buffered.take(ctx, s.life)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, mq.ErrClosed):
		return err
	default:
		return s.unsent(err)
	}
}

// refused ends a publication the asynchronous writer answered with an error,
// which is the caller's to hear.
//
// The error is mapped once, here, and the report is told the refusal was
// returned ([returned]), so that it does the accounting alone: it used to be
// given the error itself, so one publication was counted twice as ambiguous
// and was also reported to health while it was returned, and then nil, which
// is a success, so a refusal cleared the sink's background failure as if a
// publication had worked. The asynchronous writer answers with an error only
// before it has taken the record, so the completion will not run, and
// `settle` keeps the accounting to one run whichever of the two got there.
func (s *sink) refused(r *route, err error) error {
	_ = r.settle(unsentError{err})
	return s.unsent(err)
}

// unsentError is a refusal the asynchronous writer made before it took the
// record, as the submitting goroutine hands it to a report ([sink.failed]).
type unsentError struct{ err error }

func (e unsentError) Error() string { return e.err.Error() }

func (e unsentError) Unwrap() error { return e.err }

// returned reports whether err is a refusal the submitting goroutine has
// returned to the caller ([sink.refused]), which a ConfirmNone or owned
// publication's report neither fails nor clears the sink's path for: the
// caller has the error, and nothing the sink sent has worked.
func returned(err error) bool {
	_, ok := errors.AsType[unsentError](err)
	return ok
}

// failed maps the failure a report is given: a refusal the submitting
// goroutine marked unsent, or the writer's answer for a record it took.
func (s *sink) failed(err error) error {
	var u unsentError
	if errors.As(err, &u) {
		return s.unsent(u.err)
	}
	return s.produceFailed(err)
}

// unsent maps a refusal the asynchronous writer made before it took the
// record, which is definite: no produce request carried it.
//
// Every writer the asynchronous paths use has Async set (the driver's own, the
// one it builds beside a borrowed synchronous writer, or a borrowed writer that
// is asynchronous), and kafka-go's WriteMessages on such a writer returns an
// error only before it batches the record: a record larger than a batch, no
// topic, the topic's partitions not found or the lookup's ctx ending, or a
// closed writer. It used to be mapped as sent, so a caller whose deadline
// ended during the metadata lookup was told the record may be in the log.
// A protocol code here is the metadata lookup's answer, which the rule table
// maps as it maps a produce's; the ambiguous rows are produce answers a
// lookup does not give.
func (s *sink) unsent(err error) error {
	var pe kgo.Error
	if errors.As(err, &pe) {
		return s.b.errs.Map(mq.OpPublish, s.topic, "", err)
	}
	return s.b.errs.MapNet(mq.OpPublish, s.topic, "", err, false)
}

// PublishBatch admits a batch.
//
// Every message is handed to the writer in one call, so kafka-go groups them
// per partition and produces one request per partition per batch-size worth of
// records. The result is index-aligned with ms, which is the whole contract: a
// result aligned with anything else reports one message's outcome for another,
// and that is how a batch publish loses a message silently.
//
// kafka-go's own [kgo.WriteErrors] is already index-aligned with the slice it
// was given — every message of a failed batch carries that batch's error — so
// the alignment is the client's here rather than the driver's. What the driver
// must not do is collapse it: FuzzKafkaGoBatchOutcome scrambles the per-message
// outcomes and checks that [BatchOutcome] and [BatchSummary] keep them where
// they belong.
//
// Every message is copied first, for the reason [sink.Publish] copies one.
func (s *sink) PublishBatch(ctx context.Context, ms []*mq.Message, o *mq.PublishOptions) error {
	if len(ms) == 0 {
		return nil
	}
	for _, m := range ms {
		if err := s.check(ctx, m, o); err != nil {
			return err
		}
	}
	pctx, release := s.bound(ctx)
	defer release()
	if err := s.barrier(pctx); err != nil {
		return err
	}
	bufs := make([]*msgbuf, 0, len(ms))
	defer func() {
		for _, b := range bufs {
			b.release()
		}
	}()
	errs := make([]error, len(ms))
	msgs := make([]kgo.Message, 0, len(ms))
	// A message the driver itself refuses is reported at its own index and
	// left out of the write, and the mapping back is what `at` records: the
	// writer's own errors are aligned with what it was GIVEN, not with what
	// the caller passed.
	at := make([]int, 0, len(ms))
	for i, m := range ms {
		buf := s.b.getMsgbuf()
		bufs = append(bufs, buf)
		if err := s.build(buf, m, o, true); err != nil {
			errs[i] = err
			continue
		}
		buf.route.msg, buf.route.confirm = s.receiptTarget(m), s.confirm
		msgs = append(msgs, buf.msg)
		at = append(at, i)
	}
	if len(msgs) > 0 {
		err := s.b.w.WriteMessages(pctx, msgs...)
		// kafka-go refuses the whole call, before it writes anything, when
		// one message is larger than a batch may be (Config.BatchMaxBytes),
		// and names that message. Only that message is refused, at its own
		// index, and the call is made again without it, which is the
		// recovery kafka-go documents. The refusal used to go to every
		// index, and a caller told that each message was too large dropped
		// the good ones with it.
		for len(msgs) > 0 {
			j, tooLarge, ok := oversized(err, msgs)
			if !ok {
				break
			}
			errs[at[j]] = s.produceFailed(tooLarge)
			msgs, at = slices.Delete(msgs, j, j+1), slices.Delete(at, j, j+1)
			err = nil
			if len(msgs) > 0 {
				err = s.b.w.WriteMessages(pctx, msgs...)
			}
		}
		if err != nil {
			var werr kgo.WriteErrors
			if errors.As(err, &werr) && len(werr) == len(msgs) {
				for j, e := range werr {
					if e != nil {
						errs[at[j]] = s.produceFailed(afterAttempts(e, s.b.cfg.MaxAttempts))
					}
				}
			} else {
				// Not a per-message answer: the whole call failed, and every
				// message it carried shares the outcome.
				mapped := s.produceFailed(err)
				for _, i := range at {
					errs[i] = mapped
				}
			}
		}
		// A message with no error here was in a batch the broker accepted
		// before WriteMessages returned. A borrowed writer whose Async is
		// true returns on admission instead, and fill leaves a receipt
		// whose answer is not in yet alone. One accepted is the sink's
		// publications working again ([paths]).
		accepted := false
		for _, i := range at {
			if errs[i] == nil {
				bufs[i].route.fill()
				accepted = true
			}
		}
		if accepted {
			s.b.recovered(&s.path)
		}
	}
	return BatchSummary(errs)
}

// oversized reports which of msgs kafka-go refused a whole WriteMessages for
// because it is larger than a batch may be, and the refusal to report for it
// alone.
//
// kafka-go names the message by value, so it is found by its route, which
// [sink.build] makes unique to each message. The refusal keeps the message
// and drops kafka-go's Remaining: those are the messages written without it,
// and their storage goes back to the pool once they are.
func oversized(err error, msgs []kgo.Message) (int, kgo.MessageTooLargeError, bool) {
	var e kgo.MessageTooLargeError
	if !errors.As(err, &e) {
		return 0, e, false
	}
	r, ok := e.Message.WriterData.(*route)
	if !ok {
		return 0, e, false
	}
	for j := range msgs {
		if w, _ := msgs[j].WriterData.(*route); w == r {
			return j, kgo.MessageTooLargeError{Message: e.Message}, true
		}
	}
	return 0, e, false
}

// BatchOutcome turns a produce call's per-message answers into the
// index-aligned error slice the specification requires, mapping each one through.
//
// It is exported and pure because it is the one piece of batch arithmetic that
// is easy to get wrong in a way no ordinary test notices. kafka-go hands back
// a [kgo.WriteErrors] whose entries line up with the slice it was given, and
// the temptation is to collapse it to "the batch failed": a caller reading an
// index-aligned result would then retry every message and duplicate the ones
// that succeeded — and on THIS client a duplicate is not de-duplicated by the
// broker, because there is no producer id.
//
// A nil entry in native is a record the broker accepted.
func BatchOutcome(native []error) []error {
	if len(native) == 0 {
		return nil
	}
	m := newErrorMapper()
	out := make([]error, len(native))
	for i, err := range native {
		if err == nil {
			continue
		}
		out[i] = mapSent(m, mq.OpPublish, "", "", err)
	}
	return out
}

// BatchSummary is the single value the specification asks a batch publication to return: nil
// when every message was accepted, the one error when none were and every
// message has the same outcome, and a *BatchError carrying the
// index-aligned outcomes otherwise -- when some were accepted, or when none
// were but some were refused and some may be in the log.
//
// It is driverkit.CollapseBatch, which is where the rule lives. It returned
// the first message's error whenever every message failed, so a batch one
// partition refused and another timed out on read as a definite refusal, and
// a caller who republished it duplicated the records that may have been
// appended.
func BatchSummary(errs []error) error {
	return driverkit.CollapseBatch(errs)
}

// PublishAsync admits one message and reports its outcome to done.
//
// It starts no goroutine: the completion IS the callback. The rules hold as
// written — a non-nil immediate error means done will not run, a nil return
// means done runs exactly once.
//
// m is copied first, for the reason [sink.Publish] copies one. It is borrowed
// until its callback has run, and that can be before kafka-go is done with the
// record: closing a publisher runs the callback of every publication still
// unanswered and gives the messages back, while the writer, which is the
// backend's, goes on sending the records. The record used to point at the
// caller's buffers, so a caller that reused them after such a callback had the
// new bytes stored in place of the ones it had published.
func (s *sink) PublishAsync(ctx context.Context, m *mq.Message, o *mq.PublishOptions, done func(error)) error {
	if done == nil {
		return errNilCallback
	}
	if err := s.check(ctx, m, o); err != nil {
		return err
	}
	buf := s.b.getMsgbuf()
	if err := s.build(buf, m, o, true); err != nil {
		buf.discard()
		return err
	}
	buf.route.msg, buf.route.confirm = s.receiptTarget(m), s.confirm
	if err := s.room(ctx); err != nil {
		buf.discard()
		return err
	}
	epoch := s.pending.add()
	r := &buf.route
	r.report = func(err error) {
		s.b.buffered.give()
		switch {
		case err != nil:
			err = s.failed(err)
		default:
			s.b.recovered(&s.path)
			// Only the completion reports a success, and it recorded the
			// answer first.
			s.fillOpen(r)
		}
		s.pending.done(epoch)
		done(err)
	}
	defer buf.release()
	if err := s.b.wa.WriteMessages(ctx, buf.msg); err != nil {
		// The asynchronous writer refused the record before it took it, so
		// the completion will not run and this goroutine reports the
		// refusal, as a definite one, to the callback. The specification then
		// requires a nil return, because a non-nil one means the callback
		// will not run. `settle` keeps the report to one run all the same.
		_ = r.settle(unsentError{err})
		return nil
	}
	return nil
}

// fillOpen copies the broker's answer into the receipt of a PublishAsync's
// message, unless the sink has closed.
//
// Closing a publisher closes the sink first and then gives back every message
// still unanswered, whose record the writer goes on sending. The answer to such
// a record used to be written into a receipt the caller had taken for its next
// publication. An answer that comes once the sink has closed is still reported,
// and leaves the receipt as it is: nothing here can tell whether the message has
// gone back yet.
func (s *sink) fillOpen(r *route) {
	if r.msg == nil {
		return
	}
	s.answering.Lock()
	defer s.answering.Unlock()
	if !s.isClosed() {
		r.fill()
	}
}

// PublishOwned takes ownership of om's message at invocation and releases it
// exactly once.
//
// The release happens in the completion, which is the earliest moment it can:
// the record points at the message's own key, body and header storage, so
// nothing is copied and the storage goes back to whoever owned it as soon as
// kafka-go has written it. Every path releases — a refusal before the write, a
// refusal by the broker, a closed sink — and none of them releases while
// holding a lock.
//
// The completion can run while kafka-go's connection is still encoding the
// record: the attempt's time ran out during the encode. Nothing read from the
// storage after the release is sent even so, because kafka-go encodes a request
// whole before it writes any of it, and the connection's write deadline is the
// attempt's own.
func (s *sink) PublishOwned(ctx context.Context, om mq.OwnedMessage, o *mq.PublishOptions) error {
	release := func() {
		if om.Release != nil {
			om.Release(om.Message)
		}
	}
	if err := s.check(ctx, om.Message, o); err != nil {
		release()
		return err
	}
	buf := s.b.getMsgbuf()
	if err := s.build(buf, om.Message, o, false); err != nil {
		buf.discard()
		release()
		return err
	}
	buf.route.msg, buf.route.confirm = s.receiptTarget(om.Message), s.confirm
	if err := s.room(ctx); err != nil {
		buf.discard()
		release()
		return err
	}
	epoch := s.pending.add()
	r := &buf.route
	r.report = func(err error) {
		s.b.buffered.give()
		switch {
		case returned(err):
		case err != nil:
			s.b.failed(&s.path, s.produceFailed(err))
			s.closedSinkFailed()
		default:
			s.b.recovered(&s.path)
		}
		// The receipt is filled before the message goes back. A publication
		// the broker did not accept has no answer to fill it with.
		r.fill()
		s.pending.done(epoch)
		release()
	}
	defer buf.release()
	if err := s.b.wa.WriteMessages(ctx, buf.msg); err != nil {
		// settle releases the message exactly once, whichever of the two
		// goroutines reaches it first.
		return s.refused(r, err)
	}
	return nil
}

// Flush completes the publications this sink had already admitted, bounded by
// ctx.
//
// It waits on the sink's own count of admitted-but-uncompleted records rather
// than on the client, because [kgo.Writer] has no Flush: its only flush is
// Close, which is terminal, and a Flush that closed the writer would end every
// other sink on the backend. The count is exact (the writer's completion
// decrements it), so this returns when the last record it waits for has its
// reply and not on a timer. It waits for nothing another sink admitted and
// nothing admitted after it began: the count was the backend's and was waited
// down to zero, so a Flush waited for every other publisher's records and did
// not return on a publisher that kept publishing.
func (s *sink) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.isClosed() {
		return mq.ErrClosed
	}
	if err := s.pending.wait(ctx); err != nil {
		return err
	}
	return nil
}

// Close releases the sink. It is idempotent, and a Publish afterwards reports
// ErrClosed.
//
// It does not flush: the specification gives Close no context, and a flush is a round trip
// a caller who wants it asks for with Shutdown. What it does not do is touch
// the writers — many sinks share them. It does end the waits of the
// synchronous publications still waiting on this sink ([sink.bound]).
//
// It waits for a receipt a completion is writing, and none is written once it
// has begun, because the messages are the callers' again when it returns
// ([sink.fillOpen]).
func (s *sink) Close() error {
	s.once.Do(func() {
		s.answering.Lock()
		close(s.closed)
		s.answering.Unlock()
		s.end()
		s.b.forget(nil, s)
		// A failure of a publication nobody waited for is the sink's, and
		// a closed sink will not publish again to clear it.
		s.b.recovered(&s.path)
	})
	return nil
}

// closedSinkFailed clears the failure a publication nobody waited for has
// just reported when the sink has closed since. Close does not flush, so such
// a record can fail after Close cleared the sink's path, and the sink will
// not publish again to clear it. The failure still reached the health, for
// the moment. Close marks the sink closed before it clears the path, so one
// of the two always runs after the failure.
func (s *sink) closedSinkFailed() {
	if s.isClosed() {
		s.b.recovered(&s.path)
	}
}

// isClosed reports whether Close has run.
func (s *sink) isClosed() bool {
	select {
	case <-s.closed:
		return true
	default:
		return false
	}
}

// receiptTarget is the message whose receipt slot [route.fill] fills, or nil
// when this publisher was not configured for receipts.
func (s *sink) receiptTarget(m *mq.Message) *mq.Message {
	if !s.receipts || m == nil || m.Receipt == nil {
		return nil
	}
	return m
}

// check is "enforced before I/O": the controls Kafka has no way to
// honour are refused here, with ErrUnsupported, before a byte is written.
//
// A driver that ignored them instead would publish a message the caller asked
// to be delayed, to expire, or to be de-duplicated, and the caller would have
// no way to find out. The four refusals stand in every metadata mode, because
// none of them is metadata: a delay is behaviour the broker does not have, and
// an envelope cannot add it.
func (s *sink) check(ctx context.Context, m *mq.Message, o *mq.PublishOptions) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.isClosed() {
		return mq.ErrClosed
	}
	if m == nil {
		return errNilMessage
	}
	if o != nil {
		switch {
		case o.Delay > 0 || !o.DeliverAt.IsZero():
			return errNoSchedule
		case o.TTL > 0:
			return errNoTTL
		case o.PrioritySet:
			return errNoPriority
		case o.DedupKey != "":
			return errNoDedup
		}
	}
	if lim := s.b.caps.Limit(mq.LimitMaxMessageBytes); lim.Known && int64(len(m.Body)) > lim.Value {
		return mq.ErrMessageTooLarge
	}
	if s.meta == metaStrict {
		return Representable(m)
	}
	return nil
}

// build fills buf's message with what this sink publishes, enveloping the
// message when the metadata mode says to, and copying its storage when own says
// that the caller can have the message back before the record is written.
func (s *sink) build(buf *msgbuf, m *mq.Message, o *mq.PublishOptions, own bool) error {
	wrapped := m
	if s.meta == metaEnvelope {
		var err error
		if wrapped, err = s.b.env.Wrap(m); err != nil {
			return err
		}
	}
	buf.scratch = Encode(&buf.msg, wrapped, s.name, buf.scratch)
	if wrapped != m {
		// The record's value is the envelope, and the marker is where that
		// is recorded: a consumer must never have to read the value to find
		// out.
		MarkEnveloped(&buf.msg)
		// The record key is the message key even so. The balancer and the
		// broker partition, order and compact by it without reading the
		// value, and the message Wrap returns has no key of its own, so a
		// record built from it alone went out keyless. The consumer reads
		// the key back from the envelope.
		buf.msg.Key = m.Key
		if own {
			// The envelope is freshly allocated storage nobody else holds,
			// so only the key, which is still the caller's, needs a copy.
			buf.msg.Key, buf.key = copyInto(buf.key, m.Key)
			own = false
		}
	}
	// The route is both halves of the per-message channel: the balancer reads
	// the partition out of it on the way out, and the writer's completion
	// reads the receipt slot and drops its reference to the buffer out of it
	// on the way in. Both are set HERE, in the one function every publication
	// path calls, and not at each call site — the first draft set the buffer
	// reference at four of the five sites and left `Publish`, which does not
	// corrupt anything (the missing reference means the buffer is collected
	// rather than pooled) and quietly costs an allocation per synchronous
	// publication.
	buf.msg.WriterData = &buf.route
	buf.route.buf = buf
	if o != nil && o.PartitionSet {
		Route(&buf.msg, o.Partition)
	}
	if own {
		buf.retain()
	}
	return nil
}

// write hands one message to a writer and reports the outcome.
//
// This is where the ambiguity lives. Kafka-go's WriteMessages returns
// ctx.Err() as soon as the caller's context is done and lets the produce
// carry on — its own documentation says "there are no guarantees made on
// whether messages were written to kafka, they might also still be written
// after this method has already returned" — so every failure this reaches is
// classified as post-send.
func (s *sink) write(ctx context.Context, w *kgo.Writer, msg *kgo.Message) error {
	if err := w.WriteMessages(ctx, *msg); err != nil {
		var werr kgo.WriteErrors
		if errors.As(err, &werr) && len(werr) == 1 && werr[0] != nil {
			err = afterAttempts(werr[0], s.b.cfg.MaxAttempts)
		}
		return s.produceFailed(err)
	}
	return nil
}

// produceFailed maps a produce failure onto the model, and is the one
// place this driver decides that an outcome is unknown rather than bad.
//
// Every failure this reaches is a POST-SUBMISSION one, which is why there is
// no flag to pass: once the writer has accepted the message it may write it,
// and a context cancellation or a deadline after that point is not a failed
// publication — it is a publication whose outcome nobody knows. A failure
// BEFORE the writer never gets here, because `check` and `build` refuse those
// and return their own error.
//
// The code is rewritten to CodeSettlementUnknown for every ambiguous outcome,
// so that `errors.Is(err, mq.ErrSettlementUnknown)` answers yes as well as
// [github.com/iqhive/iqmq.IsAmbiguous]. The specification names the sentinel for exactly
// this condition, and a caller that has to call IsAmbiguous to find out is a
// caller who will not (the franz-go driver's). The native
// error is preserved underneath, so `errors.Is(err, context.Canceled)` still
// answers yes too.
func (s *sink) produceFailed(err error) error {
	mapped := mapSent(s.b.errs, mq.OpPublish, s.topic, "", err)
	var oe *mq.OpError
	if !errors.As(mapped, &oe) || !oe.Ambiguous {
		return mapped
	}
	s.b.ambiguous.Add(1)
	// An ambiguous produce on this client may ALSO have been duplicated by
	// the writer's own retries, because there is no producer id to
	// de-duplicate them. The counter is what a deployment
	// reads to know that.
	s.b.duplicable.Add(1)
	if oe.Code == mq.CodeSettlementUnknown {
		return mapped
	}
	return &mq.OpError{
		Driver:    oe.Driver,
		Operation: oe.Operation,
		Topic:     oe.Topic,
		Code:      mq.CodeSettlementUnknown,
		Retryable: oe.Retryable,
		Ambiguous: true,
		Err:       err,
	}
}

// firstNonNil is gone. It existed only to answer a wholly failed batch with
// its first error, which is the rule driverkit.CollapseBatch replaced on the
// publish side and on the settlement side. Its absence is deliberate: a call site that reverted to the old
// rule would no longer compile.

// msgbuf is a pooled message, its route and the storage a publication copies
// into.
//
// A publication's caller can have its message back before the record has been
// written, so every record but a PublishOwned's has to own its bytes, and a
// driver that allocated them per message would allocate three times per
// publication. The buffers are reused, so the steady state allocates nothing.
type msgbuf struct {
	// refs is how many goroutines still need the buffer's storage: the one
	// that submitted the publication and the writer's completion. The buffer
	// goes back to the pool when the LAST of them drops its reference, which
	// is the only rule that is safe on this client — an error from
	// WriteMessages does not say whether the record was submitted, so neither
	// goroutine can know whether the other will run.
	refs atomic.Int32
	// pool is the owning backend's pool, which the last holder hands the
	// buffer back to.
	pool  *sync.Pool
	msg   kgo.Message
	route route
	// scratch holds the reserved header values Encode writes, so that the
	// identifier and the typed properties cost no conversion per field.
	scratch []byte
	key     []byte
	val     []byte
	hbuf    []byte
}

// emptyBytes is the non-nil empty slice, which is what keeps the specification's
// distinction between a nil body and an empty one through a copy.
var emptyBytes = []byte{}

// retain copies everything the message points at into the buffer's own
// storage, so the record may outlive the call that built it.
func (b *msgbuf) retain() {
	b.msg.Key, b.key = copyInto(b.key, b.msg.Key)
	b.msg.Value, b.val = copyInto(b.val, b.msg.Value)
	b.hbuf = b.hbuf[:0]
	for i := range b.msg.Headers {
		v := b.msg.Headers[i].Value
		if v == nil {
			continue
		}
		start := len(b.hbuf)
		b.hbuf = append(b.hbuf, v...)
		b.msg.Headers[i].Value = b.hbuf[start:len(b.hbuf):len(b.hbuf)]
	}
}

// copyInto copies src into buf's storage, preserving the difference between a
// nil slice and an empty one. It returns the copy and buf, which the copy may
// have grown.
func copyInto(buf, src []byte) (dup, grown []byte) {
	switch {
	case src == nil:
		return nil, buf
	case len(src) == 0:
		return emptyBytes, buf
	default:
		buf = append(buf[:0], src...)
		return buf, buf
	}
}

// getMsgbuf takes a buffer with TWO references: the submitting goroutine's and
// the writer completion's.
func (b *Backend) getMsgbuf() *msgbuf {
	buf, _ := b.msgbufs.Get().(*msgbuf)
	if buf == nil {
		buf = &msgbuf{pool: &b.msgbufs}
	}
	buf.refs.Store(2)
	return buf
}

// release drops one reference and pools the buffer when the last one goes.
//
// A buffer whose completion never runs — a publication the writer refused
// before it took the record — keeps one reference for ever and is collected
// rather than pooled. That is a missed reuse on an error path and never a
// reuse of live storage, which is the way round this has to fail.
func (b *msgbuf) release() {
	if b == nil || b.refs.Add(-1) != 0 {
		return
	}
	b.reset()
	b.pool.Put(b)
}

// discard pools a buffer the writer has NOT been given, which is every
// refusal `check` or `build` makes: nothing else can hold it, so both
// references go at once.
func (b *msgbuf) discard() {
	if b == nil {
		return
	}
	b.refs.Store(0)
	b.reset()
	b.pool.Put(b)
}

// reset clears everything of one publication, keeping only the grown storage.
func (b *msgbuf) reset() {
	headers := b.msg.Headers[:0]
	b.msg = kgo.Message{Headers: headers}
	b.route.reset()
}

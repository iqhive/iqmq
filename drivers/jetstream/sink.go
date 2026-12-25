package jetstream

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	natsgo "github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// The sink implements the mandatory publication surface, the optional native
// batch, the optional asynchronous surface and the optional flush.
//
// It does NOT implement [github.com/iqhive/iqmq.OwnedSink], and that is a
// decision rather than an omission. Every asynchronous path on this broker hands
// the message to the client library, which holds it — payload included — until
// its PubAck arrives, so there is nothing to release earlier than the PubAck
// itself; a sink that released at invocation would hand the caller's buffer back
// while the library was still writing it.
var (
	_ mq.Sink      = (*sink)(nil)
	_ mq.BatchSink = (*sink)(nil)
	_ mq.AsyncSink = (*sink)(nil)
	_ mq.FlushSink = (*sink)(nil)
)

// sink is one open publisher, bound to one subject for its lifetime.
type sink struct {
	b       *Backend
	topic   string
	subject string
	meta    metadataMode
	confirm mq.ConfirmationMode
	receipt bool

	once   sync.Once
	closed chan struct{}
}

// Publish admits one message.
//
// The order is fixed and it is the specification: the per-call controls this stream cannot
// honour are refused before anything is written, then the metadata is mapped,
// then the message goes out — and under every confirmation but ConfirmNone the
// call waits for the stream's PubAck, which is the durable boundary.
//
// Nothing of m is retained. The mapping copies every header key and value into
// the nats.Header as a string; the payload is aliased for the synchronous path,
// which is finished with it before it returns, and COPIED for every asynchronous
// path, because the client library holds the message until its PubAck.
func (s *sink) Publish(ctx context.Context, m *mq.Message, o *mq.PublishOptions) error {
	if err := s.check(ctx, m, o); err != nil {
		return err
	}
	var msg natsgo.Msg
	if err := s.build(m, &msg, o); err != nil {
		return err
	}
	if s.confirm == mq.ConfirmNone {
		// Fire and forget, with core NATS: the subject is bound to the
		// stream, so the server stores the message, and asking for no reply
		// is what makes the publication cost no round trip. Nothing is
		// retained — PublishMsg serialises into the write buffer — and
		// nothing is reported, which is what ConfirmNone means.
		if err := s.b.nc.PublishMsg(&msg); err != nil {
			return s.fail(err, false)
		}
		return nil
	}
	pctx, cancel := s.b.bound(ctx)
	defer cancel()
	// Close and a refusal of the subject end the wait ([Backend.waits]).
	wctx, stop := context.WithCancelCause(pctx)
	defer stop(nil)
	if !s.b.track(&stop, msg.Subject) {
		return mq.ErrClosed
	}
	defer s.b.untrack(&stop)
	// nats.go refuses a request on a connection that has already closed
	// before it writes anything, so that refusal stays definite.
	closedBefore := s.b.nc.IsClosed()
	before := s.b.nc.LastError()
	ack, err := s.b.js.PublishMsg(wctx, &msg)
	if err != nil && closedBefore {
		return s.fail(err, false)
	}
	if err != nil {
		if ended := s.endedEarly(ctx, wctx, before, msg.Subject); ended != nil {
			return ended
		}
		// The request had left the socket, so the stream may hold the
		// message: the specification makes the outcome ambiguous and a retry may
		// duplicate — which is what DedupKey exists for.
		return s.failRequested(err)
	}
	s.fillReceipt(m, ack, scheduled(o))
	return nil
}

// endedEarly is the answer for a publication whose PubAck wait ended without
// a PubAck because the server refused its subject or the backend closed, and
// nil when neither ended it.
//
// The server discards a publication it refuses for permissions and sends no
// PubAck, so a refusal is a definite CodeForbidden, with the limits
// [Backend.refusal] sets out; it used to wait out PublishTimeout and be
// reported as one the stream may hold. Only a refusal that names subject,
// the one this publication went to, answers it: a wait a refusal of any
// other subject ended falls through to the ambiguous answers, because the
// stream may hold the message. A publication Close ended may be in the
// stream, so it is SettlementUnknown, as an asynchronous one outstanding at
// Close is.
func (s *sink) endedEarly(ctx, wctx context.Context, before error, subject string) error {
	switch ended := s.b.endedBy(ctx, wctx, before, subject); {
	case ended == nil:
		return nil
	case errors.Is(ended, natsgo.ErrPermissionViolation):
		return s.fail(ended, false)
	default:
		return errPublishUnknownAtClose
	}
}

// PublishAsync admits one message and reports its outcome to done.
//
// It costs no goroutine per message, which the specification forbids outright: the JetStream
// client reports every asynchronous publication through two connection-wide
// callbacks that carry the *nats.Msg the publication was made with, so the
// backend keeps a map from that pointer to the publication and resolves each one
// from the client's own reply goroutine. A publication a disconnection dropped
// is resolved at the drop, as CodeSettlementUnknown.
//
// The bound is [Config.PublishAsyncMaxPending]: once that many publications are
// outstanding the client stalls and then refuses with CodeBackpressure, which is the answer and not a buffer that grows.
func (s *sink) PublishAsync(ctx context.Context, m *mq.Message, o *mq.PublishOptions, done func(error)) error {
	if done == nil {
		return errNilCallback
	}
	if err := s.check(ctx, m, o); err != nil {
		return err
	}
	msg := &natsgo.Msg{}
	if err := s.build(m, msg, o); err != nil {
		return err
	}
	// The client library holds this message until its PubAck, so the payload
	// cannot stay the caller's. It is msg's that is copied and not m's: build
	// may have put the envelope there.
	msg.Data = s.copyBody(msg.Data)
	pub := &asyncPub{sink: s, msg: m, done: done, subject: msg.Subject, schedule: scheduled(o)}
	s.b.trackAsync(msg, pub)
	if _, err := s.b.js.PublishMsgAsync(msg); err != nil {
		if !s.b.untrackAsync(msg) {
			// done has the outcome already, so the call reports nothing.
			return nil
		}
		// A non-nil immediate error means done does not run.
		return s.fail(err, false)
	}
	return nil
}

// PublishBatch admits a batch.
//
// The saving is real: every message is published asynchronously, so the batch
// costs one round trip's latency rather than one per message, and every PubAck is
// awaited, so each message is as durable as a single publication. It is NOT
// atomic — JetStream's atomic batch is a stream flag this driver does not set —
// which is what the capability note says and why the claim is an emulation.
//
// The result is index-aligned with ms, which is the whole contract: a result
// aligned with anything else reports one message's outcome for another.
func (s *sink) PublishBatch(ctx context.Context, ms []*mq.Message, o *mq.PublishOptions) error {
	if len(ms) == 0 {
		return nil
	}
	for _, m := range ms {
		if err := s.check(ctx, m, o); err != nil {
			return err
		}
	}
	pctx, cancel := s.b.bound(ctx)
	defer cancel()
	// Close and a refusal of the subject end the wait ([Backend.waits]). A
	// scheduled batch goes to schedule subjects of its own, so a refusal of
	// the sink's subject is none of its messages' and must not end it: it
	// used to, and messages the stream held were reported refused.
	waitOn := s.subject
	if scheduled(o) {
		waitOn = ""
	}
	wctx, stop := context.WithCancelCause(pctx)
	defer stop(nil)
	if !s.b.track(&stop, waitOn) {
		return mq.ErrClosed
	}
	defer s.b.untrack(&stop)
	before := s.b.nc.LastError()
	errs := make([]error, len(ms))
	futures := make([]js.PubAckFuture, len(ms))
	failed := 0
	for i, m := range ms {
		msg := &natsgo.Msg{}
		if err := s.build(m, msg, o); err != nil {
			errs[i], failed = err, failed+1
			continue
		}
		msg.Data = s.copyBody(msg.Data) // msg's: see PublishAsync
		fut, err := s.b.js.PublishMsgAsync(msg)
		if err != nil {
			errs[i], failed = s.fail(err, false), failed+1
			continue
		}
		futures[i] = fut
	}
	for i, fut := range futures {
		if fut == nil {
			continue
		}
		ack, err := awaitAck(wctx, fut)
		if err != nil {
			errs[i], failed = s.failBatched(ctx, wctx, before, fut, err), failed+1
			continue
		}
		s.fillReceipt(ms[i], ack, scheduled(o))
	}
	if failed == 0 {
		return nil
	}
	return collapse(errs)
}

// failBatched maps the failure of one message of a batch whose PubAck was
// awaited: [sink.endedEarly] when a refusal of its subject or Close ended the
// wait, and [sink.failAwaited] otherwise. A scheduled message goes to a
// subject of its own, so no refusal ends its wait, and when the wait times
// out the connection's last error says whether it was refused.
func (s *sink) failBatched(ctx, wctx context.Context, before error, fut js.PubAckFuture, err error) error {
	if ended := s.endedEarly(ctx, wctx, before, fut.Msg().Subject); ended != nil {
		return ended
	}
	return s.failAwaited(err)
}

// scheduled reports whether o asks for a scheduled publication, which goes to
// a schedule subject of its own and not to the sink's.
func scheduled(o *mq.PublishOptions) bool {
	return o != nil && (o.Delay > 0 || !o.DeliverAt.IsZero())
}

// collapse is the batch answer: the single error only when every message
// failed with the same outcome, and the index-aligned *BatchError
// otherwise. It is driverkit.CollapseBatch; the first error used to stand for
// a batch every message of which failed, so a definite refusal next to an
// ambiguous failure read as a refusal.
func collapse(errs []error) error { return driverkit.CollapseBatch(errs) }

// awaitAck waits for one asynchronous publication's outcome.
//
// A context that is done while the publication is outstanding is NOT a failed
// publication: the message had already left, so the outcome is unknown and the
// caller is told so rather than being told the publication failed. A PubAck
// that is there when the context is done still answers: select picks at random
// among ready cases, so a stored message could be read as one a refusal or a
// Close ended.
func awaitAck(ctx context.Context, fut js.PubAckFuture) (*js.PubAck, error) {
	select {
	case ack := <-fut.Ok():
		return ack, nil
	case err := <-fut.Err():
		return nil, err
	case <-ctx.Done():
		select {
		case ack := <-fut.Ok():
			return ack, nil
		default:
			return nil, ctx.Err()
		}
	}
}

// Flush completes the publications already admitted, bounded by ctx.
//
// It waits for every outstanding asynchronous PubAck of the whole client, which
// is the only boundary the client library offers: the pending window is per
// JetStream context and not per sink. [Backend.Close] ends the wait with
// SettlementUnknown, as it resolves those publications. Closing an owned
// connection did not wake it and closing a borrowed one's publisher made it
// return nil, for publications whose outcome nobody knew.
func (s *sink) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.isClosed() {
		return mq.ErrClosed
	}
	fctx, cancel := s.b.bound(ctx)
	defer cancel()
	wctx, stop := context.WithCancelCause(fctx)
	defer stop(nil)
	if !s.b.track(&stop, "") {
		return errPublishUnknownAtClose
	}
	defer s.b.untrack(&stop)
	var err error
	select {
	case <-s.b.js.PublishAsyncComplete():
	case <-wctx.Done():
		err = fctx.Err()
	}
	if closedMidWait(ctx, wctx) {
		return errPublishUnknownAtClose
	}
	return err
}

// Close releases the sink. It is idempotent, and a Publish afterwards reports
// ErrClosed.
//
// It resolves every asynchronous publication this sink still has outstanding
// with CodeSettlementUnknown, because that is the truth: the message had left
// and its PubAck had not arrived, so nobody knows whether the stream holds it.
// The specification requires the callback to run exactly once, close included, and a sink
// that simply dropped them would leave a caller's pooled message unreleased for
// ever.
func (s *sink) Close() error {
	s.once.Do(func() {
		close(s.closed)
		s.b.resolveSinkAsync(s)
		s.b.forget(nil, s)
	})
	return nil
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

// check is "enforced before I/O": the controls this stream has no way to
// honour are refused here, with ErrUnsupported, before a byte is written.
//
// The two version-gated controls are the point. A per-message TTL needs a stream
// created with AllowMsgTTL and a schedule needs one created with
// AllowMsgSchedules, and this driver knows which the bound stream has because it
// read the stream back at Open. A driver that ignored them instead would publish
// a message the caller asked to expire, and the caller would have no way to find
// out.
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
		scheduled := o.Delay > 0 || !o.DeliverAt.IsZero()
		switch {
		case o.Delay > 0 && !o.DeliverAt.IsZero():
			return errNoDelayAndDeliverAt
		case scheduled && !s.b.facts.schedulesUsable():
			return s.b.facts.noSchedule()
		case o.TTL > 0 && !s.b.facts.ttlUsable():
			return errNoTTL
		case o.TTL > 0 && o.TTL < time.Second:
			// The server keeps a message for whole seconds and refuses
			// a shorter TTL: a ConfirmNone publication sent with one
			// was never stored, and nothing said so.
			return errTTLTooShort
		case o.PrioritySet:
			return errNoPriority
		case o.PartitionSet:
			return errNoPartition
		}
		if scheduled {
			at, err := s.scheduleAt(o)
			if err != nil {
				return err
			}
			if d := s.b.facts.maxDelay(); d > 0 && at.Sub(s.b.now()) > d {
				return errScheduleTooFar
			}
		}
	}
	if lim := s.b.caps.Limit(mq.LimitMaxMessageBytes); lim.Known && int64(len(m.Body)) > lim.Value {
		return mq.ErrMessageTooLarge
	}
	if s.meta == metaStrict {
		return s.representable(m)
	}
	return nil
}

// representable is [Representable] with the reply-to mapped the way
// [sink.replyTo] writes it, under the backend's SubjectPrefix.
func (s *sink) representable(m *mq.Message) error {
	if err := Representable(m); err != nil {
		return err
	}
	if m.Properties.ReplyTo == "" {
		return nil
	}
	if _, err := s.replySubject(m.Properties.ReplyTo); err != nil {
		return errReplyTo
	}
	return nil
}

// replySubject is the subject the reply-to header carries for topic: the
// topic under the prefix, except a topic in the inbox namespace ("_INBOX.",
// or the connection's own inbox prefix), which a requester made up and
// listens on bare. The Core driver writes a reply subject the same way, so
// the header and that driver agree.
func (s *sink) replySubject(topic string) (string, error) {
	custom := s.b.nc.Opts.InboxPrefix
	if strings.HasPrefix(topic, natsgo.InboxPrefix) || (custom != "" && strings.HasPrefix(topic, custom+".")) {
		return Subject("", topic)
	}
	return Subject(s.b.cfg.SubjectPrefix, topic)
}

// replyTo writes m's reply-to header as the subject a publication to that
// topic goes to, which is what [Decode] strips the prefix from.
//
// [Encode] has no prefix and writes the bare topic. A reply topic whose first
// token was the prefix, "app/replies" under "app", went out as "app.replies"
// and came back as "replies", so the answer was stored where the requester
// was not consuming.
func (s *sink) replyTo(msg *natsgo.Msg, m *mq.Message, drop func(string)) {
	if m.Properties.ReplyTo == "" || msg.Header.Get(HeaderReplyTo) == "" {
		// Encode wrote no reply-to, and counted the drop if it left one out.
		return
	}
	sub, err := s.replySubject(m.Properties.ReplyTo)
	if err == nil {
		msg.Header.Set(HeaderReplyTo, sub)
		return
	}
	msg.Header.Del(HeaderReplyTo)
	if len(msg.Header) == 0 {
		msg.Header = nil
	}
	if drop != nil {
		drop("reply-to")
	}
}

// scheduleAt is the absolute time a scheduled publication fires.
//
// Delay and DeliverAt are the two spellings of one control, and this is where
// they become one value. A time already past is refused rather than fired
// immediately: a caller that asked for a delay and got none has been told
// something untrue about when its message becomes visible.
func (s *sink) scheduleAt(o *mq.PublishOptions) (time.Time, error) {
	at := o.DeliverAt
	if o.Delay > 0 {
		at = s.b.now().Add(o.Delay)
	}
	if !at.After(s.b.now()) {
		return time.Time{}, errScheduleInPast
	}
	return at, nil
}

// build fills msg with what this sink publishes: the mapped message, the
// per-call controls that travel as JetStream headers, and — for a scheduled
// publication — the schedule subject and target.
//
// msg is the caller storage on the synchronous path, so a publication allocates
// nothing but the header map, and only when the message has metadata to put in
// one.
func (s *sink) build(m *mq.Message, msg *natsgo.Msg, o *mq.PublishOptions) error {
	wrapped := m
	if s.meta == metaEnvelope || (s.meta == metaAdaptive && s.representable(m) != nil) {
		var err error
		if wrapped, err = s.b.env.Wrap(m); err != nil {
			return err
		}
	}
	msg.Subject = s.subject
	var drop func(string)
	if s.meta == metaDrop {
		// The specification lenient mode: what cannot be carried is left out. The hook
		// and the metric it asks for are the caller's, and only the metric
		// exists — the SPI gives a sink no hooks (see the maintenance notes).
		drop = s.b.dropped
	}
	Encode(msg, wrapped, drop)
	s.replyTo(msg, wrapped, drop)
	if wrapped != m {
		// The payload is the envelope, and the marker is where that is
		// recorded: a consumer must never have to read the payload to find
		// out.
		MarkEnveloped(msg)
	}
	return s.controls(msg, o)
}

// controls writes the per-call publication controls as the JetStream headers the
// server reads them from.
//
// They are written here rather than through the client library's PublishOpt
// functions so that all three publication paths carry them identically: a
// ConfirmNone publication is a core publish and never sees a PublishOpt, and a
// caller who asked for de-duplication has no way to tell which path its message
// took.
func (s *sink) controls(msg *natsgo.Msg, o *mq.PublishOptions) error {
	if o == nil {
		return nil
	}
	if o.DedupKey == "" && o.TTL <= 0 && o.Delay <= 0 && o.DeliverAt.IsZero() {
		return nil
	}
	if msg.Header == nil {
		msg.Header = make(natsgo.Header, 4)
	}
	if o.DedupKey != "" {
		if !HeaderValueOK([]byte(o.DedupKey)) {
			return errDedupKey
		}
		msg.Header.Set(js.MsgIDHeader, o.DedupKey)
	}
	if o.TTL > 0 && !scheduled(o) {
		msg.Header.Set(js.MsgTTLHeader, ttlHeader(o.TTL))
	}
	if scheduled(o) {
		at, err := s.scheduleAt(o)
		if err != nil {
			return err
		}
		// A schedule is a CONTROL message on a subject of its own, and the
		// message the application published is what the server generates on
		// the target subject when the schedule fires. Writing it to the
		// topic's own subject would deliver it immediately and store a
		// schedule nobody asked for.
		msg.Subject = ScheduleSubject(s.b.schedRoot, s.b.schedSeq.Add(1))
		// The fraction of a second is written, which RFC 3339 allows and
		// the server parses: whole seconds truncated the time, so the
		// message fired up to a second early and a sub-second Delay could
		// name a time already past.
		msg.Header.Set(js.ScheduleHeader, "@at "+at.UTC().Format(time.RFC3339Nano))
		msg.Header.Set(js.ScheduleTargetHeader, s.subject)
		if s.b.facts.ttlUsable() {
			// The control message is a stored message, and the stream's
			// MaxAge removed it like any other, so a schedule further away
			// than MaxAge was acknowledged and never fired. MaxAge passes
			// over a message whose Nats-TTL is "never", and the server
			// takes the control message's Nats-TTL off the message it
			// fires. It is written whether or not the stream had a MaxAge
			// at Open, because an operator can add one later. A stream with
			// no TTL refuses such a schedule instead ([streamFacts.maxDelay]).
			msg.Header.Set(js.MsgTTLHeader, "never")
		}
		if o.TTL > 0 {
			// The TTL is the generated message's, counted from when it
			// becomes visible. A Nats-TTL here is the control message's
			// own: one shorter than the delay expired the schedule
			// before it fired, and the delivered message had no TTL.
			msg.Header.Set(js.ScheduleTTLHeader, ttlHeader(o.TTL))
		}
	}
	return nil
}

// ttlHeader is d as a Nats-TTL or Nats-Schedule-TTL value, in whole seconds
// rounded up, so that the message stays deliverable for at least d: the
// server reads the value in whole seconds and truncates a fraction, so 1.5s
// kept a message for one second. A d within a second of the largest Duration
// is not rounded past it.
func ttlHeader(d time.Duration) string {
	whole := d.Truncate(time.Second)
	if whole < d && whole <= math.MaxInt64-time.Second {
		whole += time.Second
	}
	return whole.String()
}

// fillReceipt records what the broker said about an accepted publication.
//
// The storage is the caller's and the core has already zeroed it, so filling it
// in place is what keeps "no result struct allocation on success" true. The
// confirmation is reported as ConfirmDurable whatever the publisher asked for,
// because that is what a PubAck IS on this broker: a driver that echoed
// ConfirmAccepted back would be under-reporting its own guarantee.
//
// A scheduled publication's receipt has no Sequence and no MessageID. Its
// PubAck is the schedule's, which the server removes when the schedule fires,
// storing the message it delivers under a sequence of its own, so the receipt
// named a message no consumer is ever handed.
func (s *sink) fillReceipt(m *mq.Message, ack *js.PubAck, schedule bool) {
	if !s.receipt || m == nil || m.Receipt == nil || ack == nil {
		return
	}
	m.Receipt.Confirmation = mq.ConfirmDurable
	m.Receipt.ConfirmedAt = s.b.now()
	if schedule {
		return
	}
	m.Receipt.Sequence = ack.Sequence
	m.Receipt.MessageID = ack.Stream + ":" + strconv.FormatUint(ack.Sequence, 10)
}

// fail maps a native failure onto the model, with sentAlready deciding
// whether the outcome is ambiguous.
func (s *sink) fail(err error, sentAlready bool) error {
	return s.b.errs.MapNet(mq.OpPublish, s.topic, "", err, sentAlready)
}

// failAwaited maps the failure of a publication whose PubAck was being
// awaited, the way [Backend.onAsyncErr] does for one whose callback was.
//
// A disconnection fails every outstanding future with ErrDisconnected, the
// error the client library's synchronous calls return before anything was
// sent, and the error map reads it that way: a definite, retryable failure. By
// the time a future is awaited the message had left, so the stream may hold
// it and only its PubAck was lost, which is SettlementUnknown. A caller told
// otherwise retries a message the stream already has.
func (s *sink) failAwaited(err error) error {
	if errors.Is(err, natsgo.ErrDisconnected) {
		return errPublishUnknownAtReconnect
	}
	return s.fail(err, true)
}

// failRequested maps the failure of a synchronous publication, which is a
// request waiting for its PubAck.
//
// nats.go fails every request still waiting for its reply when it is told to
// reconnect and when the connection closes (ForceReconnect, close), with
// ErrDisconnected while the connection is only reconnecting and with
// ErrConnectionClosed once it has closed. The error map reads those as a
// definite, retryable Unavailable and a definite Closed, which is right for a
// write refused before anything left and wrong here: the request had gone, so
// the stream may hold the message. The first is the drop [sink.failAwaited]
// already answers SettlementUnknown. The second stays Closed, because the
// connection is not coming back, and is ambiguous.
func (s *sink) failRequested(err error) error {
	mapped := s.failAwaited(err)
	var oe *mq.OpError
	if errors.Is(err, natsgo.ErrConnectionClosed) && errors.As(mapped, &oe) {
		oe.Ambiguous = true
	}
	return mapped
}

// copyBody copies a payload the client library will hold past the call.
//
// It is the obligation of every asynchronous path, and the reason is
// narrower than "the library buffers": nats.go's PublishMsg appends the payload
// to its own write buffer inside the call, so the first attempt never aliases —
// but the JetStream client RETAINS the *nats.Msg it was given and republishes it
// when the server answers "no responders", and again after a reconnection. A
// retry that read the caller's slice would put whatever the caller wrote next on
// the wire, which is a corrupted message rather than a failed one.
//
// It preserves nil, because the specification makes a nil body and an empty one different
// things and this driver carries the distinction in a header.
func (s *sink) copyBody(b []byte) []byte {
	s.b.bodyCopies.Add(1)
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

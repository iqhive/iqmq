package iqmq

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iqhive/iqmq/internal/clock"
	"github.com/iqhive/iqmq/internal/completion"
	"github.com/iqhive/iqmq/internal/errcode"
	"github.com/iqhive/iqmq/internal/lifecycle"
)

// PublisherConfig is what a publisher is opened with.
//
// Like ConsumerConfig it is a struct, which is the winner.
// Topic is required: the recommended publisher is bound to its
// destination, which is the winner, so a publisher
// resolves its destination once instead of per call.
type PublisherConfig struct {
	// Topic is the destination every publication through this handle goes
	// to. Message.Topic is ignored: a bound publisher does not re-read its
	// destination per message (rule 4).
	Topic string
	// Confirmation is how strong an acknowledgement a publication waits
	// for. The zero value is ConfirmDefault, which resolves to
	// ConfirmAccepted.
	Confirmation ConfirmationMode
	// Metadata is the metadata mode. The zero value is
	// MetadataNativeStrict.
	Metadata MetadataMode
	// Backpressure is what the publisher does when its own bounded buffer
	// is full. The zero value is BackpressureBlock.
	Backpressure BackpressureMode
	// MaxPendingMessages bounds how many publications the publisher's own
	// buffer holds: the asynchronous publications outstanding at the driver
	// and the messages waiting in the batching buffer. Zero selects
	// DefaultMaxPendingMessages — the specification requires the buffer to be bounded by
	// default, so zero cannot mean unbounded.
	MaxPendingMessages int
	// MaxPendingBytes bounds the same buffer by accumulated body size. Zero
	// means the size does not bound it.
	MaxPendingBytes int64
	// Batching is the publisher's own batching of asynchronous publications
	// The zero value disables it.
	Batching BatchingConfig
	// Callbacks is where an asynchronous publication's callback runs.
	// The zero value is CallbackInline.
	Callbacks CallbackMode
	// Timeout bounds the waits the core itself performs for one
	// publication: the wait for room in a full buffer under
	// BackpressureBlock. It is measured on the client's clock and never
	// wraps the caller's context, because a context per message is what
	// the specification forbids; a bound on the broker round trip is the caller's
	// context's job. Zero means the core's waits are bounded only by the
	// caller's context.
	Timeout time.Duration
	// AutoID stamps an identifier on every message that carries none
	// Nil means the publisher generates none, which is the default:
	// the specification's "Publish never generates IDs or timestamps on the hot path
	// unless configured". It writes into the caller's message.
	AutoID IDGenerator
	// Timestamp fills Properties.CreatedAt on every message whose CreatedAt
	// is the zero time, from the client's clock. Like AutoID it writes into
	// the caller's message, and like AutoID it is the only thing that makes
	// the publish path read the clock (rule 4).
	Timestamp bool
	// Receipts asks the driver to report what the broker said about each
	// accepted publication, in place, into the PublishReceipt the message
	// points at. It needs FeatureReceipts and fails at construction
	// with ErrUnsupported without it. Nothing is allocated per publication
	// for it: the receipt's storage is the caller's.
	Receipts bool
	// Requirements are the capabilities the publisher needs, checked before
	// the sink is opened.
	Requirements []Requirement
	// Defaults are the publication controls every publish through this
	// handle starts from; a per-call option overrides one of them.
	Defaults PublishOptions
}

// resolve validates the configuration and fills in every default.
func (cfg PublisherConfig) resolve() (PublisherConfig, error) {
	switch {
	case cfg.Topic == "":
		return cfg, errPublisherNoTopic
	case !cfg.Confirmation.Valid():
		return cfg, errPublisherConfirmation
	case !cfg.Metadata.Valid():
		return cfg, errPublisherMetadata
	case !cfg.Backpressure.Valid():
		return cfg, errPublisherBackpressure
	case !cfg.Callbacks.Valid():
		return cfg, errPublisherCallbacks
	case cfg.MaxPendingMessages < 0 || cfg.MaxPendingBytes < 0:
		return cfg, errPublisherPending
	case cfg.Batching.MaxMessages < 0 || cfg.Batching.MaxBytes < 0 || cfg.Batching.Linger < 0:
		return cfg, errPublisherBatching
	case cfg.Timeout < 0:
		return cfg, errPublisherTimeout
	}
	if err := ValidateTopic(cfg.Topic); err != nil {
		return cfg, err
	}
	cfg.Confirmation = cfg.Confirmation.Resolve()
	return cfg, nil
}

// Publisher is the narrow publication interface, for library authors
// who take a publisher rather than a client. *PublisherHandle implements it.
type Publisher interface {
	// Publish admits one message.
	Publish(ctx context.Context, m *Message, opts ...PublishOption) error
	// PublishBatch admits a batch.
	PublishBatch(ctx context.Context, ms []*Message, opts ...PublishOption) error
	// Flush completes the publications already admitted.
	Flush(ctx context.Context) error
	// Close closes the publisher promptly.
	Close() error
}

var _ Publisher = (*PublisherHandle)(nil)

// PublisherHandle is one open publisher, bound to one destination.
//
// Every method is safe for concurrent use. Close and Shutdown are idempotent.
type PublisherHandle struct {
	client *Client
	cfg    PublisherConfig
	// pubSeq numbers publications for the hooks, so a start event and a
	// done event of the same publication can be paired. It is read only
	// when a hook is set.
	pubSeq atomic.Uint64
	sink   Sink
	// batch is the driver's native batch method, or nil when it has none.
	// The assertion happens once, at open — which is what the specification's
	// "type-asserted once at open" means, and why no message's path pays
	// for it.
	batch BatchSink
	// flush is the driver's flush method, or nil when it buffers nothing.
	flush FlushSink
	// async is the driver's native asynchronous publication method, or nil
	// when it has none, in which case PublishAsync is adapted over the
	// mandatory sink. Asserted once, at open.
	async AsyncSink
	// owned is the driver's native ownership-transfer method, or nil when it
	// has none, in which case PublishOwned publishes through the mandatory
	// sink and releases when it returns.
	owned OwnedSink
	// maxBatch is the largest batch the broker accepts, or 0 when it
	// advertises no limit. A larger batch is split and the pieces' results
	// re-aligned with the caller's messages.
	maxBatch int
	// keyOrder is whether the client may keep order per key
	// (FeatureOrderedByKey), in which case a split batch holds back a key
	// once one of its messages has failed (sendHeld).
	keyOrder bool
	// maxBytes and maxHeaders are the limits the specification requires to be enforced
	// before any I/O, compiled into fields at construction. Zero means the
	// backend advertised none.
	maxBytes   int64
	maxHeaders int
	// sup is which per-message controls the backend supports, compiled into
	// booleans at construction (rule 4).
	sup optionSupport

	// receipts is PublisherConfig.Receipts, checked against FeatureReceipts
	// at open so that no publication performs a capability lookup.
	receipts bool
	// maxPending is the resolved MaxPendingMessages, which is both the
	// buffer's bound and the completion table's capacity.
	maxPending int
	// bound is the publisher's bounded buffer.
	bound *pendingBound
	// abandoned is the outcome of a publication still outstanding when the
	// publisher closed: accepted or not, and iqmq cannot tell. It is
	// preallocated per handle, which is the rule for a hot-path
	// *OpError, and it is what makes both IsAmbiguous and
	// CodeOf(...) == CodeSettlementUnknown true of an abandoned publication.
	abandoned *OpError
	// flusher is the batching goroutine, or nil when the publisher does not
	// batch.
	flusher *publishFlusher
	// comp is the completion table of the asynchronous publications, built
	// on the first one. compMu serialises the building and nothing else.
	comp   atomic.Pointer[asyncCompleter]
	compMu sync.Mutex

	// gen is the flush generation a new asynchronous publication joins, and
	// genPending counts, per generation parity, the publications whose
	// callbacks have not yet run. A Flush moves gen on and waits for the
	// generations before the move (flushAdmitted), so it waits for what was
	// admitted before it and not for what other goroutines go on admitting.
	gen        atomic.Uint64
	genPending [2]atomic.Int64
	// genAdmitted counts every publication ever counted in genPending, which a
	// client's Shutdown reads to learn that no callback publishes any more
	// (Client.flushTogether).
	genAdmitted atomic.Uint64
	// genWake is closed to wake the Flush waiting for parity genWaitOn to
	// drain; genWaiting says one is registered. genMu guards the two.
	genMu      sync.Mutex
	genWake    chan struct{}
	genWaitOn  uint64
	genWaiting atomic.Bool
	// closing is closed as closeStep begins: the publisher has stopped
	// accepting, and what it had accepted has been flushed, or cut.
	closing chan struct{}
	// flushTurn lets one Flush at a time move gen, and is a channel so that
	// the wait for it honours the caller's context.
	flushTurn chan struct{}
	// flushTurns numbers the turns Flush calls have taken. flushedTurn is the
	// number of the latest turn that finished without error, and flushDone is
	// closed, and replaced, each time a turn finishes. A Flush waiting for its
	// turn reads the two to learn whether one has covered it
	// (flushAdmitted). genMu guards flushedTurn and flushDone.
	flushTurns  atomic.Uint64
	flushedTurn uint64
	flushDone   chan struct{}

	// sinkOnce closes the sink once, from whichever of the interrupt and
	// the close step gets there first; sinkErr is that close's outcome.
	sinkOnce sync.Once
	sinkErr  error

	life     *lifecycle.Lifecycle
	clock    clock.Clock
	hooks    Hooks
	counters publisherCounters

	// optsPool holds the resolved option sets of publications that named an
	// option. The driver is handed a *PublishOptions, so a resolved set
	// escapes into the interface call and cannot live on the stack; pooling
	// it keeps a call that carries options free of per-message allocation.
	// A publication that names none hands the driver the publisher's own
	// defaults and never comes here.
	optsPool sync.Pool
	// asyncPool holds the per-publication states of PublishAsync, with their
	// closures already bound.
	asyncPool sync.Pool
}

// optionSupport is the capability answer for each per-message control, read
// once so that the specification's "fail before any I/O" costs a branch and not a
// capability lookup.
type optionSupport struct {
	delay    bool
	ttl      bool
	priority bool
	dedup    bool
	maxDelay Limit[int64]
}

// getOptions takes a resolved option set out of the publisher's pool, or
// builds one when the pool is empty. The pool has no New so that a handle
// built without the constructor still works.
func (p *PublisherHandle) getOptions() *PublishOptions {
	o, _ := p.optsPool.Get().(*PublishOptions)
	if o == nil {
		return new(PublishOptions)
	}
	return o
}

// Publish admits one message to the publisher's destination.
//
// The caller keeps ownership: Publish does not retain m, its Key, its Body or
// its header storage after it returns, so all of them may be reused
// immediately. A driver that needs to keep the message copies it.
//
// A control the backend cannot honour — a delay, a TTL, a priority or a dedup
// key it has no native support for — fails with ErrUnsupported before any
// I/O, and a message past an advertised limit fails with ErrMessageTooLarge,
// also before any I/O.
func (p *PublisherHandle) Publish(ctx context.Context, m *Message, opts ...PublishOption) error {
	if m == nil {
		return errNilMessage
	}
	p.resetReceipt(m)
	o := &p.cfg.Defaults
	var pooled *PublishOptions
	if len(opts) > 0 {
		pooled = p.getOptions()
		*pooled = p.cfg.Defaults
		if err := pooled.Apply(opts...); err != nil {
			p.optsPool.Put(pooled)
			return err
		}
		o = pooled
	}
	err := p.publishOne(ctx, m, o)
	if pooled != nil {
		p.optsPool.Put(pooled)
	}
	return err
}

// publishOne is Publish with its options already resolved.
func (p *PublisherHandle) publishOne(ctx context.Context, m *Message, o *PublishOptions) error {
	// The gate comes before the validation so that the specification's "after close all
	// ops return ErrClosed" holds without exception: a closed publisher
	// answers for being closed and not for an option it will never send.
	// The validation is still before any I/O, which is what the specification asks —
	// taking a ticket is not I/O. Publish has already emptied the receipt slot.
	t := p.life.Enter(lifecycle.OpPublish)
	if !t.OK() {
		return ErrClosed
	}
	defer p.life.Leave(t)
	p.stamp(m)
	if err := p.check(m, o); err != nil {
		return err
	}
	bytes := int64(len(m.Body))
	start, seq := p.begin(ctx, 1, bytes)
	err := p.sink.Publish(ctx, m, o)
	if err != nil {
		p.counters.failed.Add(1)
	} else {
		p.counters.published.Add(1)
	}
	p.finish(ctx, start, seq, 1, bytes, err)
	return err
}

// PublishBatch admits a batch of messages.
//
// It returns nil when every message was accepted, a *BatchError whose Errs
// are index-aligned with ms when some were — so errors.Is(err, ErrPartial) is
// true and the caller can see which — and a single error when none were and
// every message has the same outcome: all ambiguous, all definitely refused
// with one code and one retryability, or all stopped at the first message by
// a closed publisher or an ended context. A batch none of which was accepted
// but whose messages' outcomes differ, some refused and some that may already
// be in the broker or refusals with different codes or retryability, is a
// *BatchError too, because no one error can report both: Errs says which
// message is which, and IsAmbiguous is true of it when any entry is. So a
// *BatchError, and ErrPartial, does not by itself mean that anything was
// accepted, and a caller retries the entries whose own error IsRetryable.
// middleware.Retry's default predicate does not count CodePartial as
// transient, so it does not repeat a handler that returns one. Nothing is
// published at all when a message or an option fails validation: the
// specification puts that check before any I/O.
//
// A driver with native batching gets the whole batch, split into
// broker-sized pieces and the pieces' results re-aligned with ms; a driver
// without it gets one call per message. Both report the same thing, which is
// what FuzzBatchResults checks.
//
// On a client that keeps order per key (FeatureOrderedByKey), a key with a
// message that failed has nothing more sent in the later pieces, or in the
// later calls for a driver without native batching, and every keyless message
// counts as one key. Each message held back gets a definite, retryable error
// that says it was never attempted, so retrying the failures in order keeps
// every key in order, as one native call to a broker that stops a group at its
// first failure would. What happens to a key inside one native call is the
// broker's to decide.
func (p *PublisherHandle) PublishBatch(ctx context.Context, ms []*Message, opts ...PublishOption) error {
	if len(ms) == 0 {
		return nil
	}
	if p.receipts {
		for _, m := range ms {
			p.resetReceipt(m)
		}
	}
	o := &p.cfg.Defaults
	var pooled *PublishOptions
	if len(opts) > 0 {
		pooled = p.getOptions()
		*pooled = p.cfg.Defaults
		if err := pooled.Apply(opts...); err != nil {
			p.optsPool.Put(pooled)
			return err
		}
		o = pooled
	}
	err := p.publishBatch(ctx, ms, o)
	if pooled != nil {
		p.optsPool.Put(pooled)
	}
	return err
}

// publishBatch is PublishBatch with its options already resolved and its
// receipt slots already emptied.
func (p *PublisherHandle) publishBatch(ctx context.Context, ms []*Message, o *PublishOptions) error {
	t := p.life.Enter(lifecycle.OpPublish)
	if !t.OK() {
		return ErrClosed
	}
	defer p.life.Leave(t)
	// Nothing is published at all when any message fails validation: the specification
	// puts the check before any I/O, and a batch that was half refused
	// before it started would have no index alignment to report.
	var bytes int64
	for _, m := range ms {
		if m == nil {
			return errNilMessage
		}
		p.stamp(m)
		if err := p.check(m, o); err != nil {
			return err
		}
		bytes += int64(len(m.Body))
	}
	start, seq := p.begin(ctx, len(ms), bytes)
	var err error
	if p.batch != nil {
		err = p.nativeBatch(ctx, ms, o)
	} else {
		err = p.loopBatch(ctx, ms, o)
	}
	p.finish(ctx, start, seq, len(ms), bytes, err)
	return err
}

// nativeBatch publishes through the driver's own batch method, splitting the
// batch into broker-sized pieces.
//
// The split is where a batch loses a message: a piece's results are the
// piece's, and they have to be written back at the piece's offset in the
// caller's batch. FuzzBatchResults publishes batches larger than the
// broker's maximum for exactly this reason.
func (p *PublisherHandle) nativeBatch(ctx context.Context, ms []*Message, o *PublishOptions) error {
	errs, first := p.splitBatch(ctx, ms, o, nil)
	return p.batchOutcome(ms, errs, first)
}

// splitBatch publishes ms through the driver's batch method in pieces of at
// most the broker's maximum and writes each message's outcome into errs at
// its index. A nil errs is allocated at the first failure, so a batch that
// succeeds allocates nothing. It returns errs and the driver's first error.
//
// It is the split nativeBatch and sendAligned share, so PublishBatch,
// PublishItems and the batching flusher hold a key back the same way.
func (p *PublisherHandle) splitBatch(ctx context.Context, ms []*Message, o *PublishOptions, errs []error) ([]error, error) {
	limit := p.maxBatch
	if limit <= 0 || limit > len(ms) {
		limit = len(ms)
	}
	var first error
	for lo := 0; lo < len(ms); lo += limit {
		hi := min(lo+limit, len(ms))
		err := p.batch.PublishBatch(ctx, ms[lo:hi], o)
		if err == nil {
			continue
		}
		if first == nil {
			first = err
		}
		if errs == nil {
			errs = make([]error, len(ms))
		}
		p.alignPiece(ms[lo:hi], err, errs[lo:hi])
		if fatal := firstFatal(errs[lo:hi]); fatal != nil {
			// The sink cannot continue. Everything the batch did not reach
			// is refused, so the results stay aligned with the messages:
			// leaving them nil would report success for a message nothing
			// was ever told about.
			fillNotAttempted(errs[hi:], p.notAttempted(fatal))
			break
		}
		if p.keyOrder && hi < len(ms) {
			p.sendHeld(ctx, ms, o, errs, hi, limit)
			break
		}
	}
	return errs, first
}

// sendHeld publishes ms[lo:] in pieces of at most limit once an earlier piece
// has had a failure, on a client that may keep order per key. errs holds
// every outcome before lo.
//
// A key with a failed message has nothing more sent: each later message of
// it is refused as never attempted, so a caller who retries the failures in
// order puts the key back in order. Sent in a later piece, such a message
// reached the broker ahead of the retry. One native call would not have let
// it through on a broker that stops a group at its first failure, which the
// SQS driver does on a FIFO queue, and splitting the batch must not undo
// that. A keyless message counts as the empty key, because an SQS FIFO queue
// puts every keyless message in one group. A broker that does not order
// keyless messages loses nothing to the hold: each one held back is retried.
//
// Only a batch with a failure gets here, so what it allocates for its pieces
// and the held keys costs a batch that succeeds nothing.
func (p *PublisherHandle) sendHeld(ctx context.Context, ms []*Message, o *PublishOptions, errs []error, lo, limit int) {
	held := make(map[string]error)
	hold := func(m *Message, err error) {
		if err == nil {
			return
		}
		if _, ok := held[string(m.Key)]; !ok {
			held[string(m.Key)] = p.notAttempted(err)
		}
	}
	for i := range lo {
		hold(ms[i], errs[i])
	}
	piece := make([]*Message, 0, limit)
	at := make([]int, 0, limit)
	got := make([]error, limit)
	for lo < len(ms) {
		piece, at = piece[:0], at[:0]
		for ; lo < len(ms) && len(piece) < limit; lo++ {
			if na, ok := held[string(ms[lo].Key)]; ok {
				errs[lo] = na
				continue
			}
			piece = append(piece, ms[lo])
			at = append(at, lo)
		}
		if len(piece) == 0 {
			return
		}
		err := p.batch.PublishBatch(ctx, piece, o)
		if err == nil {
			continue
		}
		dst := got[:len(piece)]
		clear(dst)
		p.alignPiece(piece, err, dst)
		for j, i := range at {
			errs[i] = dst[j]
			hold(ms[i], dst[j])
		}
		if fatal := firstFatal(dst); fatal != nil {
			fillNotAttempted(errs[lo:], p.notAttempted(fatal))
			return
		}
	}
}

// alignPiece writes the driver's answer for ms, one native piece, into dst,
// the piece's slice of the batch's results.
//
// A *BatchError aligned with the piece that blames at least one of its
// messages is the driver's per-item answer and is copied entry by entry. If an
// error around it says the outcome is unknown -- an ambiguous *OpError the
// driver wrapped it in -- an entry that reads "accepted" is not accepted: it
// is ambiguous, and so is what the core writes there (the driver's definite
// refusals stay as they are). Any other answer is a whole-piece one and every
// message gets it, with two exceptions. A *BatchError the core cannot use per
// item -- one that blames no message, or is not aligned with the piece, or is
// reachable only through another error -- is never handed on. A caller that
// read it per item would be told that messages were accepted that nobody
// knows were, so every message of the piece gets the core's own AMBIGUOUS
// answer instead. And a definite stop, a closed sink or an ended context, is
// the first message's answer only: the messages behind it were never
// attempted (stoppedAtFirst).
//
// A message that gets the core's ambiguous answer loses its receipt with it.
// The driver filled one for each message it took, and only a success has one.
func (p *PublisherHandle) alignPiece(ms []*Message, err error, dst []error) {
	be, aroundAmbiguous := batchErrorIn(err)
	if be != nil && len(be.Errs) == len(dst) && be.Failed() > 0 {
		copy(dst, be.Errs)
		if aroundAmbiguous {
			var unknown error
			for i := range dst {
				if dst[i] == nil {
					if unknown == nil {
						unknown = p.unattributed(err)
					}
					dst[i] = unknown
					p.resetReceipt(ms[i])
				}
			}
		}
		return
	}
	fill := err
	var any *BatchError
	if errors.As(err, &any) {
		fill = p.unattributed(err)
		for _, m := range ms {
			p.resetReceipt(m)
		}
	}
	if stoppedAtFirst(fill) {
		dst[0] = fill
		fillNotAttempted(dst[1:], p.notAttempted(fill))
		return
	}
	for i := range dst {
		dst[i] = fill
	}
}

// stoppedAtFirst reports whether a native piece's one error is a definite
// stop, a closed sink or an ended context that nobody can mistake for an
// unknown outcome. Such an answer for the whole piece means the driver sent
// nothing after its first message, which is the shape
// driverkit.CollapseBatch lets a driver collapse [stop, not attempted...]
// into. alignPiece gives the messages behind the first the not-attempted
// answer, definite and retryable, as loopBatch and the flusher's loop do.
// They used to be handed the stop itself, which is not retryable, so a caller
// retrying the retryable entries dropped a message that never left the
// process and republished the ones behind it ahead of it.
func stoppedAtFirst(err error) bool {
	return isFatalBatch(err) && !IsAmbiguous(err)
}

// batchErrorIn finds a *BatchError along err's unwrap chain -- through
// single-error wrappers only -- and reports whether an error around it says
// the outcome is unknown: the outermost *OpError decides, as it does for
// IsAmbiguous, and a code-carrying error with one of the two ambiguous codes
// counts when no *OpError has decided.
func batchErrorIn(err error) (be *BatchError, aroundAmbiguous bool) {
	decided := false
	for err != nil {
		switch e := err.(type) { //nolint:errorlint // the chain is walked by hand: the wrappers above the batch are the question
		case *BatchError:
			return e, aroundAmbiguous
		case *OpError:
			if !decided {
				decided = true
				aroundAmbiguous = e.Ambiguous || ambiguousCode(e.Code)
			}
		case errcode.Coder:
			if !decided && ambiguousCode(ErrorCode(e.Code())) {
				aroundAmbiguous = true
			}
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return nil, false
		}
		err = u.Unwrap()
	}
	return nil, false
}

// unattributed is the core's answer for the messages of a piece whose driver
// answer cannot be attributed to them: a CodeAmbiguous *OpError whose cause
// renders the driver's error but does not unwrap to it, so that errors.As
// cannot reach a *BatchError that would misreport them.
func (p *PublisherHandle) unattributed(err error) error {
	return &OpError{
		Driver: p.abandoned.Driver, Operation: OpPublish, Topic: p.abandoned.Topic,
		Code: CodeAmbiguous, Ambiguous: true, Err: unattributedCause{err},
	}
}

// unattributedCause renders a driver error it deliberately does not unwrap
// to. See unattributed.
type unattributedCause struct{ cause error }

func (u unattributedCause) Error() string {
	return "iqmq: the driver's answer for this batch cannot be attributed to its messages, so which it took is unknown: " +
		u.cause.Error()
}

// Is keeps what the driver's error carries discoverable through errors.Is --
// the context.Canceled and context.DeadlineExceeded above all -- without an
// Unwrap errors.As could follow to the unusable *BatchError. It answers no to
// ErrPartial: the answer is not a per-item one, and a caller told "partial"
// would look for a *BatchError that is not there.
func (u unattributedCause) Is(target error) bool {
	if CodeOf(target) == CodePartial {
		return false
	}
	return errors.Is(u.cause, target)
}

// notAttempted is the answer for the messages a fatal error kept from the
// driver: DEFINITE, because they never left the process, and RETRYABLE, because
// a message that never left is safe to send again. Its code is the one
// errcode.NotAttempted chooses -- the fatal error's own, so errors.Is against
// ErrClosed, context.Canceled or context.DeadlineExceeded still holds, and
// never one whose meaning is an unknown outcome. They used to get the fatal
// error itself, and a post-send deadline is ambiguous, so a message that was
// never sent read "may be in the broker" and a caller that republishes only
// the definite refusals never published it.
// drivers/activemq/stomp's stopped loop answers through the same rule.
func (p *PublisherHandle) notAttempted(err error) error {
	return &OpError{
		Driver: p.abandoned.Driver, Operation: OpPublish, Topic: p.abandoned.Topic,
		Code:      ErrorCode(errcode.NotAttempted(errcode.Code(CodeOf(err)))),
		Retryable: true,
		Err:       errcode.ErrNotAttempted,
	}
}

// fillNotAttempted gives every entry of dst the not-attempted answer.
func fillNotAttempted(dst []error, na error) {
	for i := range dst {
		dst[i] = na
	}
}

// loopBatch is the adapter the specification promises a driver that cannot batch: one native
// call per message, reporting exactly what a native batch would have.
func (p *PublisherHandle) loopBatch(ctx context.Context, ms []*Message, o *PublishOptions) error {
	errs, first := p.sendEach(ctx, ms, o, nil)
	return p.batchOutcome(ms, errs, first)
}

// sendEach publishes ms one native call at a time and writes each message's
// outcome into errs at its index. It is splitBatch for a sink without a batch
// method, with the same results: a nil errs is allocated at the first failure,
// and it returns errs and the driver's first error.
//
// On a client that may keep order per key it holds a key back as sendHeld
// does, every message being a piece of its own. The loop went on to the next
// message of a refused key, which reached the broker ahead of the caller's
// retry of the refused one. held is nil until a message fails, so a batch that
// succeeds looks nothing up and allocates nothing.
func (p *PublisherHandle) sendEach(ctx context.Context, ms []*Message, o *PublishOptions, errs []error) ([]error, error) {
	var first error
	var held map[string]error
	for i, m := range ms {
		if held != nil {
			if na, ok := held[string(m.Key)]; ok {
				errs[i] = na
				continue
			}
		}
		err := p.sink.Publish(ctx, m, o)
		if err == nil {
			continue
		}
		if first == nil {
			first = err
		}
		if errs == nil {
			errs = make([]error, len(ms))
		}
		errs[i] = err
		if isFatalBatch(err) {
			fillNotAttempted(errs[i+1:], p.notAttempted(err))
			break
		}
		if p.keyOrder && i+1 < len(ms) {
			// The key is not held yet: a held key's messages are not sent.
			if held == nil {
				held = make(map[string]error)
			}
			held[string(m.Key)] = p.notAttempted(err)
		}
	}
	return errs, first
}

// batchOutcome turns the per-message results into the batch's one error and
// counts the outcome.
//
// The three answers are the whole contract: nil means every message was
// accepted, a *BatchError means some were -- or none were and their outcomes
// differ -- and names which, and a single error means none were and that one
// error is every message's outcome (noneAccepted). The specification forbids
// constructing a BatchError on the success path, which is why errs stays nil
// until something fails.
func (p *PublisherHandle) batchOutcome(ms []*Message, errs []error, first error) error {
	if errs == nil {
		p.counters.published.Add(int64(len(ms)))
		return nil
	}
	failed := 0
	for _, err := range errs {
		if err != nil {
			failed++
		}
	}
	switch {
	case failed == 0:
		// The driver reported a failure and blamed no message. alignPiece
		// keeps both paths from reaching here -- it gives every message of
		// such a piece an answer -- and the arm stays so that the answer
		// would still be right: never success, and never a *BatchError whose
		// entries read "accepted".
		p.counters.failed.Add(int64(len(ms)))
		return p.unattributed(first)
	case failed == len(ms):
		p.counters.failed.Add(int64(failed))
		return noneAccepted(errs)
	default:
		p.counters.published.Add(int64(len(ms) - failed))
		p.counters.failed.Add(int64(failed))
		return &BatchError{Errs: errs}
	}
}

// noneAccepted is the result of a batch none of whose messages was accepted.
// errs is index-aligned with the batch and has no nil entry.
//
// "A single error when none were accepted" is only honest when that one error
// is every message's outcome, and the specification gives a message one of three:
// accepted, definitely rejected, ambiguous. When every message is ambiguous,
// or every message was refused with one code and one retryability, the first
// error says so for all of them and is returned unwrapped, so a caller whose
// whole call was refused keeps the handling it has for a single publication.
// When some were refused and some may already be in the broker, no one error
// can say both: the first used to be returned regardless, so a batch whose
// first message was refused and whose last was ambiguous reported
// IsAmbiguous = false, and a caller who republished it published the last
// message twice (the specification names that a disqualifying defect). The
// same holds for refusals whose codes or retryability differ: a caller
// retries a retryable refusal and drops the rest, so [refused, throttled]
// answered with the refusal dropped the message it should have retried, and
// a split batch reported the messages it held back, which were never sent
// and are safe to retry, as the first piece's refusal. The answer is then the
// index-aligned *BatchError, whose Errs say which is which.
//
// An ambiguous message's outcome is unknown whatever its code, and
// IsRetryable is false for every one, so a batch of ambiguous messages
// collapses whatever their codes say.
//
// A batch stopped at its first message by a closed sink or an ended context
// is that one error too. The messages behind it are answered as never
// attempted, with its code, and are retryable because they never left the
// process, which the stopping error is not; counting that as a second outcome
// made such a batch a *BatchError, a partial success with nothing accepted.
//
// driverkit.CollapseBatch is the same rule for a driver, which cannot import
// this one.
func noneAccepted(errs []error) error {
	first := errs[0]
	ambiguous := IsAmbiguous(first)
	for _, err := range errs[1:] {
		if IsAmbiguous(err) != ambiguous {
			return &BatchError{Errs: errs}
		}
		if ambiguous || CodeOf(err) == CodeOf(first) && IsRetryable(err) == IsRetryable(first) {
			continue
		}
		if CodeOf(err) == CodeOf(first) && isFatalBatch(first) && errors.Is(err, errcode.ErrNotAttempted) {
			continue
		}
		return &BatchError{Errs: errs}
	}
	return first
}

// firstFatal is the first answer of a native piece that means the sink cannot
// continue, or nil. It reads the piece's per-item answers rather than the
// driver's one error: a piece whose messages failed with mixed outcomes comes
// back as a *BatchError, CodePartial, which isFatalBatch cannot see into, so a
// close or a deadline INSIDE it did not stop the batch and the next piece was
// offered to a sink that could not take it.
func firstFatal(piece []error) error {
	for _, err := range piece {
		if err != nil && isFatalBatch(err) {
			return err
		}
	}
	return nil
}

// isFatalBatch reports whether an error means the sink cannot continue with
// the rest of a batch: a closed sink or a finished context stops it, while a
// refused message is one message's outcome.
func isFatalBatch(err error) bool {
	switch CodeOf(err) {
	case CodeClosed, CodeCanceled, CodeDeadlineExceeded:
		return true
	default:
		return false
	}
}

// check enforces the and the specification's "before any I/O": a control the backend
// cannot honour, and a message past an advertised limit, fail without the
// broker being told anything.
//
// Every answer it needs was compiled into a field at construction, so it
// performs no capability lookup and no allocation.
func (p *PublisherHandle) check(m *Message, o *PublishOptions) error {
	if err := p.checkMessage(m); err != nil {
		return err
	}
	return p.checkOptions(o)
}

// checkMessage is check's half that depends on the message: the advertised
// limits, enforced before any I/O.
func (p *PublisherHandle) checkMessage(m *Message) error {
	if p.maxBytes > 0 && int64(len(m.Body)) > p.maxBytes {
		return ErrMessageTooLarge
	}
	if p.maxHeaders > 0 && m.Headers.Len() > p.maxHeaders {
		return ErrMessageTooLarge
	}
	return nil
}

// checkOptions is check's half that depends only on the option set, which is
// what CompileOptions performs once for a whole loop.
func (p *PublisherHandle) checkOptions(o *PublishOptions) error {
	if o.Delay != 0 || !o.DeliverAt.IsZero() {
		if !p.sup.delay {
			return ErrUnsupported
		}
		if p.sup.maxDelay.Known && p.pastMaxDelay(o) {
			return ErrUnsupported
		}
	}
	if o.TTL != 0 && !p.sup.ttl {
		return ErrUnsupported
	}
	if o.PrioritySet && !p.sup.priority {
		return ErrUnsupported
	}
	if o.DedupKey != "" && !p.sup.dedup {
		return ErrUnsupported
	}
	return nil
}

// pastMaxDelay reports whether o holds a publication back further than the
// backend's advertised ceiling. A DeliverAt is the same hold stated as an
// instant, so it is measured from the client's clock; the clock is read only
// for an option set that has one.
func (p *PublisherHandle) pastMaxDelay(o *PublishOptions) bool {
	if int64(o.Delay) > p.sup.maxDelay.Value {
		return true
	}
	if o.DeliverAt.IsZero() {
		return false
	}
	return int64(o.DeliverAt.Sub(p.clock.Now())) > p.sup.maxDelay.Value
}

// resetReceipt empties the receipt slot a message points at, so that a
// publication cannot read the previous one's answer and a failed publication
// leaves no receipt at all. It costs one branch for a publisher that was not
// configured with Receipts, and one more for a message that carries no slot.
//
// Every publishing path calls it before anything can refuse the publication.
// A closed publisher, a failed check or a full buffer is a failed publication
// too, and the slot used to be emptied only once the checks had passed, so a
// refused publication kept the previous one's message ID and offset. A batch
// empties every message's slot first, so a batch refused at one message
// leaves no stale receipt on the messages either side of it. A nil message is
// skipped: the path that meets it refuses it.
//
// The core calls it once more where it reports an unknown outcome in the
// driver's place, for a publication a close abandons (deliverResult) and for a
// batch whose answer it cannot attribute (alignPiece): the driver may have
// filled the receipt by then.
func (p *PublisherHandle) resetReceipt(m *Message) {
	if p.receipts && m != nil && m.Receipt != nil {
		m.Receipt.reset()
	}
}

// begin counts a publication as pending and reports it to the start hook. It
// returns the time the publication started, which is the zero time when no
// hook is watching: rule 4 both forbid reading the clock for
// an observer that is not there.
func (p *PublisherHandle) begin(ctx context.Context, messages int, bytes int64) (time.Time, uint64) {
	p.counters.pending.Add(int64(messages))
	watched := p.hooks.OnPublishStart != nil || p.hooks.OnPublishDone != nil
	var seq uint64
	if watched {
		// Numbered only for an observer that is there: the counter is one
		// atomic add, and the disabled path pays neither it nor the
		// clock below.
		seq = p.pubSeq.Add(1)
	}
	if p.hooks.OnPublishStart != nil {
		p.hooks.OnPublishStart(ctx, PublishStartEvent{
			Seq:      seq,
			Topic:    p.cfg.Topic,
			Messages: messages,
			Bytes:    bytes,
		})
	}
	if p.hooks.OnPublishDone == nil {
		return time.Time{}, seq
	}
	return p.clock.Now(), seq
}

// finish is begin's other half: it takes the publication out of the pending
// count and reports the outcome. The count is added in one place and taken
// away in one place, so a publication cannot leave it standing.
func (p *PublisherHandle) finish(ctx context.Context, start time.Time, seq uint64, messages int, bytes int64, err error) {
	p.counters.pending.Add(-int64(messages))
	if p.hooks.OnPublishDone == nil {
		return
	}
	p.hooks.OnPublishDone(ctx, PublishDoneEvent{
		Seq:      seq,
		Topic:    p.cfg.Topic,
		Messages: messages,
		Bytes:    bytes,
		Duration: p.clock.Now().Sub(start),
		Err:      err,
	})
}

// Flush completes the publications this publisher has already admitted
// the batching buffer goes out, the driver's own buffer is flushed,
// and the asynchronous publications outstanding at the driver are waited for.
// A publisher that batches nothing over a driver that buffers nothing has
// nothing to do and reports nil.
//
// What it waits for is what was admitted before it was called. A publication
// another goroutine admits while it waits is not waited for, so Flush returns
// on a publisher that never stops publishing, and does not wait for a
// publication that went into a partial batch after the batch it sent. It used
// to wait until nothing was outstanding at all, which under Batching with no
// Linger could be for ever.
//
// Flush calls made at once share the work. One sends and waits at a time,
// and one waiting its turn returns nil as soon as a Flush that began after it
// was called has finished without error, because that one sent and waited
// for everything it would have. A Flush that failed answers for nobody else:
// the others go on to send and wait themselves, and each reports its own
// outcome.
//
// It waits, so ctx is how a caller bounds it. Under Batching that includes
// the wait for a batch already on its way to the driver, which Flush lets
// finish before it flushes the driver's buffer. ctx bounds the wait and not
// the send: a Flush that returns ctx's error leaves the batch to go on, and
// each publication's callback still reports its outcome. A Flush whose ctx
// has already ended still sends, when no other Flush is under way, and
// reports ctx's error only for what it then has to wait for. With nothing to
// send it returns nil, unless the publisher batches, whose flusher it then
// waits for, or the driver's own flush reports that error, as several
// drivers' do at once for an ended ctx.
//
// Called from inside a PublishAsync callback, of this publisher or another, it
// hands what the batching buffer holds to the driver and returns nil without
// waiting for anything else. When the flusher is already sending an older
// batch it leaves the buffer to the flusher instead, which sends it straight
// after that batch, so the buffer never reaches the broker ahead of what was
// published before it; and a Close waits for a hand-over still under way
// rather than reporting its publications' outcome as unknown. Every wait it
// would make there can be a wait for
// the callback it is called from: the completion table's includes that
// callback's own publication, which is not finished until the callback
// returns; under CallbackDeferred the outcomes queued behind it are delivered
// on the goroutine it is running on; and a driver's own flush can wait for
// confirmations that it delivers, under CallbackInline, on that same
// goroutine. It is the same reason the specification asks that a callback
// not block.
func (p *PublisherHandle) Flush(ctx context.Context) error {
	if p.life.Closing() {
		return ErrClosed
	}
	if insideDone() {
		if p.flusher != nil {
			p.flusher.handOver()
		}
		return nil
	}
	return p.flushAdmitted(ctx)
}

// flushAdmitted completes everything the publisher has admitted, in the only
// order that can work: the batching buffer goes out first, and so does a
// batch the flusher has already taken, because a message in either has not
// reached the driver yet; then the driver's own buffer is flushed; and only
// then are the asynchronous completions waited for, because a driver that
// buffers does not complete a publication until its buffer has gone out.
//
// It is Flush's body and the Flushing phase's step, so a graceful shutdown
// and an explicit Flush do the same thing.
//
// The completions it waits for are those of the publications admitted
// before it: it moves the flush generation on (gen), so that a publication
// admitted from here joins the next one, and waits for the generations
// before the move to drain. It used to wait for the completion table to be
// empty, which included every publication admitted while it waited: under
// Batching with no Linger such a publication sits in a partial batch that
// nothing sends, and the Flush waited for its context, or for ever, and under
// constant publishing it chased the new arrivals. One Flush moves gen at a
// time (flushTurn), because a second move while the first waits would send
// new arrivals into the generation the first is waiting for. Generations an
// earlier Flush stopped waiting for, on its context, are waited for first.
//
// Flush calls made at once share the work instead of queueing for it: a
// Flush waiting for its turn returns nil as soon as a Flush that took its
// turn after this one was called has finished without error (coveredBy).
// Such a Flush covers it. Every publication this one is to wait for had been
// admitted and counted in its generation before this one was called, so
// before that Flush read gen; that Flush then looked at the earlier
// generation, moved gen, sent everything, and waited for every generation up
// to the one it read, which is at least the one this one would have read. A
// Flush that failed covers nobody, because a waiter told nil would report
// success for publications whose outcome it never saw: the waiter takes its
// own turn instead and reports its own outcome. A Flush that took its turn
// before this one was called does not cover it either: it may have looked at
// the earlier generation before this one's last publication was counted. The
// turns are numbered (flushTurns) to tell the two apart.
func (p *PublisherHandle) flushAdmitted(ctx context.Context) error {
	called := p.flushTurns.Load()
	for {
		covered, done := p.coveredBy(called)
		if covered {
			return nil
		}
		select {
		case p.flushTurn <- struct{}{}:
			return p.flushOnTurn(ctx, called)
		case <-done:
		case <-ctx.Done():
			// A free turn and an ended ctx can be ready at once, and select
			// picks at random. The turn wins: ctx bounds the wait for
			// another Flush, not the send, and a Flush that takes its turn
			// still reports ctx's error for anything it then waits for. Idle,
			// it waits for nothing and has nothing to report. Picked at
			// random, a Flush with an ended ctx and nothing to flush, and
			// with it a Shutdown and the Close after it, answered nil or
			// the deadline by chance.
			select {
			case p.flushTurn <- struct{}{}:
				return p.flushOnTurn(ctx, called)
			default:
				return ctx.Err()
			}
		}
	}
}

// coveredBy reports whether a Flush whose turn was numbered after called has
// finished without error, and returns the channel the next Flush to finish
// closes.
func (p *PublisherHandle) coveredBy(called uint64) (bool, <-chan struct{}) {
	p.genMu.Lock()
	defer p.genMu.Unlock()
	return p.flushedTurn > called, p.flushDone
}

// flushOnTurn is flushAdmitted for the Flush whose turn it is: unless a Flush
// that finished while it waited for the turn covers it, it numbers its turn,
// sends and waits, records its outcome for the Flush calls waiting behind
// it, and gives the turn up.
func (p *PublisherHandle) flushOnTurn(ctx context.Context, called uint64) error {
	defer func() { <-p.flushTurn }()
	if covered, _ := p.coveredBy(called); covered {
		return nil
	}
	turn := p.flushTurns.Add(1)
	err := p.flushGenerations(ctx, p.gen.Load())
	p.genMu.Lock()
	if err == nil && turn > p.flushedTurn {
		p.flushedTurn = turn
	}
	close(p.flushDone)
	p.flushDone = make(chan struct{})
	p.genMu.Unlock()
	return err
}

// flushGenerations is one Flush's work once it holds the turn and has read
// cur: the generations an earlier Flush stopped waiting for, then a move to
// cur+1, the send, and the wait for generation cur.
func (p *PublisherHandle) flushGenerations(ctx context.Context, cur uint64) error {
	var err error
	if earlier := (cur + 1) & 1; p.genPending[earlier].Load() != 0 {
		ferr, derr := p.sendAdmitted(ctx)
		if ferr != nil {
			return ferr
		}
		err = derr
		if werr := p.waitGeneration(ctx, earlier); werr != nil {
			if err != nil {
				return err
			}
			return werr
		}
	}
	p.gen.Store(cur + 1)
	ferr, derr := p.sendAdmitted(ctx)
	if ferr != nil {
		return ferr
	}
	if err == nil {
		err = derr
	}
	if werr := p.waitGeneration(ctx, cur&1); werr != nil && err == nil {
		err = werr
	}
	return err
}

// sendAdmitted hands the batching buffer, and a batch the flusher has already
// taken, to the driver, and then flushes the driver's own buffer. It returns
// the flusher's error, after which a Flush does nothing more, and the driver
// flush's, after which it still waits for the completions.
func (p *PublisherHandle) sendAdmitted(ctx context.Context) (flusherErr, driverErr error) {
	if p.flusher != nil {
		if err := p.flusher.flush(ctx); err != nil {
			return err, nil
		}
	}
	if p.flush != nil {
		return nil, p.flush.Flush(ctx)
	}
	return nil, nil
}

// waitGeneration waits until no publication of generation parity q is still
// waiting for its callback, or until ctx is done.
func (p *PublisherHandle) waitGeneration(ctx context.Context, q uint64) error {
	for p.genPending[q].Load() != 0 {
		wake := make(chan struct{})
		p.genMu.Lock()
		p.genWake, p.genWaitOn = wake, q
		p.genWaiting.Store(true)
		p.genMu.Unlock()
		// Registered before this second look, so a completion that drains
		// the generation either sees the registration or is seen here.
		if p.genPending[q].Load() == 0 {
			p.stopWaiting(wake)
			return nil
		}
		select {
		case <-wake:
		case <-ctx.Done():
			p.stopWaiting(wake)
			return ctx.Err()
		}
	}
	return nil
}

// stopWaiting withdraws wake, unless a completion has already closed it.
func (p *PublisherHandle) stopWaiting(wake chan struct{}) {
	p.genMu.Lock()
	if p.genWake == wake {
		p.genWake = nil
		p.genWaiting.Store(false)
	}
	p.genMu.Unlock()
}

// generationDone counts one publication of generation g as completed, once
// its callback has run, and wakes the Flush waiting for that generation when
// it was the last. It costs one atomic add and one atomic load unless it
// drained a generation a Flush is waiting for.
func (p *PublisherHandle) generationDone(g uint64) {
	q := g & 1
	if p.genPending[q].Add(-1) != 0 || !p.genWaiting.Load() {
		return
	}
	p.genMu.Lock()
	if p.genWake != nil && p.genWaitOn == q && p.genPending[q].Load() == 0 {
		close(p.genWake)
		p.genWake = nil
		p.genWaiting.Store(false)
	}
	p.genMu.Unlock()
}

// Stats returns what this publisher has counted.
func (p *PublisherHandle) Stats() PublisherStats { return p.counters.snapshot() }

// Topic is the destination this publisher is bound to.
func (p *PublisherHandle) Topic() string { return p.cfg.Topic }

// Shutdown closes the publisher gracefully, bounded by ctx:
// it stops accepting publications, flushes what it has admitted, and then
// closes the sink. It is idempotent.
//
// A Publish or a batching flusher's send that the driver holds past the
// bound, one parked in a connection the broker has stopped reading say, does
// not hold Shutdown with it: Shutdown returns at the bound and reports it, and
// the close finishes behind it once the send has returned. Nor does a driver
// that is slow to close the sink: it is given up to a second past the bound,
// or from when the close began if that is later, and then Shutdown returns an
// error that says the close has not finished. A Close, or a Shutdown with the
// time for it, waits for the driver and reports what its close came to. A
// second call, or
// a concurrent one, waits for the first within its own bound and returns that
// bound's error when it passes first. Either way the client's Close and
// Shutdown still wait for the close before they close the backend, unless a
// Publish or a send the driver holds has outlived the shutdown's own bound,
// which only the backend's close may end: they close the backend under it.
//
// Called from inside a PublishAsync callback, of this publisher or another, it
// does not wait: see Close. The shutdown it begins is still bounded by ctx,
// and goes on being bounded by it after Shutdown has returned, so a ctx the
// callback cancels as it returns cuts the graceful waits short.
func (p *PublisherHandle) Shutdown(ctx context.Context) error {
	if insideDone() {
		// The client forgets the publisher at the end of the run and not
		// here: see closeStep.
		return p.life.StartShutdown(ctx)
	}
	err := p.life.Shutdown(ctx)
	p.client.forgetIfFinished(p)
	return err
}

// finished is closed once the publisher's close has run to its end.
func (p *PublisherHandle) finished() <-chan struct{} { return p.life.Done() }

// stuck is closed once the publisher's shutdown has outlived its bound with
// an operation still parked.
func (p *PublisherHandle) stuck() <-chan struct{} { return p.life.Stuck() }

// overdue is closed once a Shutdown at the publisher's own bound would have
// returned with the close still going.
func (p *PublisherHandle) overdue() <-chan struct{} { return p.life.Overdue() }

// closeErr is what closing the sink came to, once finished is closed.
func (p *PublisherHandle) closeErr() error { return p.life.CloseErr() }

// Close closes the publisher promptly: it stops accepting
// publications and closes the sink without flushing. It is idempotent and
// safe for concurrent use.
//
// It runs the callbacks of the publications still outstanding before it
// returns, and waits for a callback a driver's goroutine is already running,
// under CallbackInline as under CallbackDeferred, so no callback is still
// running once it has returned. That wait has no bound: a callback that never
// returns holds Close, including one that waits for another goroutine while
// that goroutine is calling this Close. So it cannot wait when it is called from
// inside a PublishAsync callback: the close runs those callbacks on its own
// goroutine, and under
// CallbackDeferred, under Batching and for a driver without an AsyncSink it
// waits for the goroutine the calling callback is running on. There it stops
// accepting publications, begins the close and returns nil, or the close's
// error when one has already finished. The close goes on once the callback
// returns, every callback still runs exactly once, and a Close or Shutdown
// from anywhere else waits for all of it and reports the outcome. That holds
// for a callback of any publisher, because two publishers on one connection
// can have their callbacks delivered on the same goroutine.
func (p *PublisherHandle) Close() error {
	if insideDone() {
		// The client forgets the publisher at the end of the run and not
		// here: see closeStep.
		return p.life.StartClose()
	}
	err := p.life.Close()
	p.client.forget(p)
	return err
}

// beginClose begins the prompt close Close performs, unless a close is
// already under way, and returns without waiting.
func (p *PublisherHandle) beginClose() { _ = p.life.StartClose() }

// startShutdown begins the graceful shutdown Shutdown performs, unless a
// close is already under way, and returns without waiting for it, so that a
// client can shut its publishers down side by side under one bound. It
// reports whether it began it: a close already under way is another caller's.
func (p *PublisherHandle) startShutdown(ctx context.Context) bool {
	began := false
	_ = p.life.BeginShutdown(ctx, func() { began = true })
	return began
}

// closed reports whether the handle is closing or closed.
func (p *PublisherHandle) closed() bool { return p.life.Closing() }

// flushStep is the Flushing phase's step: it completes what the publisher
// admitted before the gate was barred.
//
// The gate is what makes it sound. Flushing phase runs after
// OpPublish's barrier has been drained, so no publication can be admitted
// into the batching buffer while this is emptying it — which is the defect
// class that shipped three times in the engine: a record placed into a
// buffer that a drain has already walked is never released and never
// reported.
func (p *PublisherHandle) flushStep(ctx context.Context) error {
	return p.flushAdmitted(ctx)
}

// closeStep is the Closed phase's step: it stops the flusher, closes the sink
// and settles everything the publisher still holds.
//
// The order is the one the promises need. The flusher is told to stop first,
// so that it starts no further send. The sink closes next, before anything
// waits for the flusher: a send already under way may be one that only the
// sink's close can end, and a close that waited for the flusher first waited
// for ever. The sink closes before the completion table for two more
// reasons. A driver may complete a publication from inside its own Close, and
// the definite answer it gives there is worth more than the unknown outcome
// the table would post. And the driver borrows a message until its done runs,
// so a callback the table ran first gave the caller back a message the driver
// could still be writing out. The flusher is waited for third and settles
// whatever never left the batching buffer with ErrClosed, which is the truth
// for a message the driver was never told about, and a Flush a callback began
// is waited for with it, so its publications get the driver's answer and not
// the table's unknown outcome. The completion table closes
// last and completes every publication still outstanding at the driver, so
// the specification's "the callback runs exactly once" survives a close.
//
// Every callback has therefore run by the time this returns, and Close waits
// for the phase run, so no callback can arrive after Close returns. The one
// Close that does not wait is a Close called from inside a callback, which may
// be running on this very goroutine: it begins the run and returns, and the
// callbacks this step delivers run after it has.
//
// That Close is also why the client forgets the publisher here, once
// everything above is done, rather than when the Close returns. The client's
// own close waits only for the children it still lists, so a publisher
// forgotten when a callback's Close returned was a close nobody waited for:
// Client.Close found nothing to wait for, closed the backend under the
// publisher's open sink and returned before the callbacks this step had yet
// to deliver. Forgotten here, it is listed for as long as its close has
// anything left to do. Close from outside still forgets it as it returns,
// after a finished run, when there is nothing left to drop. A Shutdown that
// returns on its own bound before the run has finished leaves it listed
// (forgetIfFinished); it used to drop it there, and a Client.Close after it
// closed the backend under the open sink in the same way.
func (p *PublisherHandle) closeStep() error {
	close(p.closing)
	if p.flusher != nil {
		p.flusher.halt()
	}
	err := p.closeSink()
	if p.flusher != nil {
		// A send the sink's close does not end, one parked in a connection
		// that only the connection's close ends, holds this wait past the
		// shutdown's bound. Await reports the bound as a barrier does, so a
		// graceful Shutdown returns at it while this step waits on, and the
		// client's Shutdown then tells a ClosingBackend, which ends the send.
		// The flusher sends outside any admission ticket, so no barrier
		// waited for it, and a wait with no bound here held Shutdown for as
		// long as the broker held the send: Client.Shutdown never reached
		// BeginClose. Begun after the bound, the wait reports it within a
		// few yields, often while the send this step has just ended is
		// still on its way back from the driver: the client's close waits
		// for this close once the backend has closed (Client.awaitBehind).
		p.life.Await(p.flusher.done, nil)
		p.flusher.stop()
	}
	if t := p.comp.Load(); t != nil {
		_ = t.c.Close()
		// The table's Close completes what is still outstanding, and under
		// CallbackDeferred it waits for every callback, but under
		// CallbackInline a callback a driver's goroutine began before the
		// close is still running on that goroutine when Close returns, and
		// this Close used to return beside it. Drain waits for it. It cannot
		// wait for the goroutine running this step: no callback runs here
		// once the table's Close has returned, and a callback elsewhere that
		// closes a publisher or a client begins the close without waiting.
		//
		// The wait has no bound, because Close takes no context and a
		// callback is user code that only returning can end; the table's own
		// Close already waits the same way under CallbackDeferred. A callback
		// that never returns therefore holds Close (see Close).
		_ = t.c.Drain(context.Background())
	}
	p.client.forget(p)
	return err
}

// closeSink closes the sink, once.
//
// It is also the lifecycle's Interrupt step: a publication holds its
// admission ticket across the driver's round trip, so a broker that never
// answers would hold the StopAccept barrier, and the close step behind it,
// for ever. Closing the sink is what the specification's "Close unblocks
// blocked operations" asks of a driver, and it is what ends that round trip.
func (p *PublisherHandle) closeSink() error {
	p.sinkOnce.Do(func() { p.sinkErr = p.sink.Close() })
	return p.sinkErr
}

// newPublisher opens a publisher over the backend's sink. It is
// Client.Publisher's body.
func newPublisher(ctx context.Context, cl *Client, cfg PublisherConfig) (*PublisherHandle, error) {
	resolved, err := cfg.resolve()
	if err != nil {
		return nil, err
	}
	if err := cl.caps.Require(resolved.Requirements...); err != nil {
		return nil, err
	}
	caps := cl.caps
	if resolved.Receipts && !caps.Has(FeatureReceipts) {
		// the rule, checked once and before anything is opened: a
		// publisher asking for receipts from a driver that reports none
		// would publish happily and fill nothing in.
		return nil, ErrUnsupported
	}
	counters, err := newPublisherCounters()
	if err != nil {
		return nil, err
	}
	sink, err := cl.backend.OpenSink(ctx, SinkConfig{
		Topic:        resolved.Topic,
		Confirmation: resolved.Confirmation,
		Metadata:     resolved.Metadata,
		Receipts:     resolved.Receipts,
		Batching:     resolved.Batching.enabled(),
	})
	if err != nil {
		return nil, err
	}
	if sink == nil {
		return nil, errDriverNilSink
	}
	limits := caps.Limits()
	p := &PublisherHandle{
		client: cl,
		cfg:    resolved,
		sink:   sink,
		sup: optionSupport{
			delay:    caps.Has(FeatureScheduledPublish),
			ttl:      caps.Has(FeatureMessageTTL),
			priority: caps.Has(FeaturePriority),
			dedup:    caps.Has(FeatureDeduplication),
			maxDelay: Limit[int64]{Value: int64(limits.MaxDelay.Value), Known: limits.MaxDelay.Known},
		},
		clock:     cl.clock,
		hooks:     cl.hooks,
		counters:  counters,
		flushTurn: make(chan struct{}, 1),
		flushDone: make(chan struct{}),
		closing:   make(chan struct{}),
	}
	if limits.MaxMessageBytes.Known {
		p.maxBytes = limits.MaxMessageBytes.Value
	}
	if limits.MaxHeaderCount.Known {
		p.maxHeaders = limits.MaxHeaderCount.Value
	}
	if limits.MaxBatchMessages.Known {
		p.maxBatch = limits.MaxBatchMessages.Value
	}
	p.keyOrder = caps.Has(FeatureOrderedByKey)
	// The optional interfaces, asserted once — here — and remembered
	// as fields, so that no message's path performs a type assertion.
	if bs, ok := sink.(BatchSink); ok {
		p.batch = bs
	}
	if fs, ok := sink.(FlushSink); ok {
		p.flush = fs
	}
	if as, ok := sink.(AsyncSink); ok {
		p.async = as
	}
	if os, ok := sink.(OwnedSink); ok {
		p.owned = os
	}
	p.receipts = resolved.Receipts
	p.abandoned = &OpError{
		Driver:    cl.info.Name,
		Operation: OpPublish,
		Topic:     resolved.Topic,
		Code:      CodeSettlementUnknown,
		Ambiguous: true,
		Err:       completion.ErrAbandoned,
	}
	p.bound = newPendingBound(resolved, cl.clock)
	p.maxPending = p.bound.maxMsgs
	if resolved.Batching.enabled() {
		if p.flusher, err = newPublishFlusher(p, resolved.Batching, cl.clock); err != nil {
			return nil, errors.Join(err, sink.Close())
		}
		p.bound.stall = p.flusher.drain
	}
	p.life = lifecycle.New(lifecycle.Config{
		Clock:        cl.clock,
		DrainTimeout: lifecycle.DefaultDrainTimeout,
		Steps: lifecycle.Steps{
			StopAccept:  p.bound.close,
			Flush:       p.flushStep,
			CloseNative: p.closeStep,
			Interrupt:   func() { _ = p.closeSink() },
		},
	})
	return p, nil
}

// The publisher's construction failures. The specification names no sentinel for an
// invalid configuration; a caller compares CodeOf(err) against
// CodeInvalidConfig.
var (
	errPublisherNoTopic      = errcode.New(errcode.InvalidConfig, "iqmq: PublisherConfig.Topic is required")
	errPublisherConfirmation = errcode.New(errcode.InvalidConfig, "iqmq: PublisherConfig.Confirmation is not a confirmation mode")
	errPublisherMetadata     = errcode.New(errcode.InvalidConfig, "iqmq: PublisherConfig.Metadata is not a metadata mode")
	errNilMessage            = errcode.New(errcode.InvalidArgument, "iqmq: message is nil")
	errPublisherBackpressure = errcode.New(errcode.InvalidConfig, "iqmq: PublisherConfig.Backpressure is not a backpressure mode")
	errPublisherCallbacks    = errcode.New(errcode.InvalidConfig, "iqmq: PublisherConfig.Callbacks is not a callback mode")
	errPublisherPending      = errcode.New(errcode.InvalidConfig, "iqmq: PublisherConfig.MaxPendingMessages and MaxPendingBytes must not be negative")
	errPublisherBatching     = errcode.New(errcode.InvalidConfig, "iqmq: PublisherConfig.Batching fields must not be negative")
	errPublisherTimeout      = errcode.New(errcode.InvalidConfig, "iqmq: PublisherConfig.Timeout must not be negative")
)

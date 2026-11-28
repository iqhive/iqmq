package nats

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	natsgo "github.com/nats-io/nats.go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// The compile-time proof of what this backend is. Asserting it here is what
// makes a change to any of these a build failure rather than a surface that
// quietly stops being offered.
//
// Two absences are as deliberate as the presences. There is no
// [github.com/iqhive/iqmq.AdminBackend]: NATS Core has no topology and no
// administrative API, so Client.Admin answers ErrUnsupported, which is the specification's
// answer for a backend that cannot provide one. And no source here returns a
// [github.com/iqhive/iqmq.Settler]: see source.go.
var (
	_ mq.Backend        = (*Backend)(nil)
	_ mq.HealthReporter = (*Backend)(nil)
)

// Backend is the NATS Core [github.com/iqhive/iqmq.Backend].
//
// It owns the connection, the capability table, the error mapping and the
// health state machine, and it hands out sinks and sources over one *nats.Conn:
// NATS multiplexes everything on a single TCP connection, so a client that
// dialled per publisher would be spending file descriptors to no purpose.
type Backend struct {
	*driverkit.BaseBackend
	cfg   Config
	errs  *driverkit.ErrorMapper
	nc    *natsgo.Conn
	own   driverkit.Ownership
	caps  mq.Capabilities
	env   *driverkit.Envelope
	clock mq.Clock
	counters

	// chain is the driver's handlers on a handed-over connection, which
	// this backend is behind ([Backend.chainHandlers]); nil on a dialled one.
	chain *chain
	// calls follows nats.go's callback goroutine through the driver's
	// handlers on the connection, the chain's on a handed-over one.
	calls *callbacks
	// betweenReads runs between a confirmation's two snapshot reads; nil
	// outside the tests that widen that window.
	betweenReads func()

	// health is the reporter, held separately from BaseBackend's copy so
	// that the asynchronous handlers can drive it before the base exists:
	// a dial that fails has to report Degraded and there is no base yet.
	health *driverkit.Health
	// seeded is the reason a backend handed a connection that was not
	// connected started Degraded ([Backend.Health]); nil otherwise.
	seeded error

	// mu guards the open children. A backend closes what it opened, which is the obligation and the reason a parked Fetch is woken rather than
	// left holding a goroutine after Close.
	mu     sync.Mutex
	srcs   map[*source]struct{}
	sinks  map[*sink]struct{}
	closed bool
	// waits are the round trips waiting for the server, a Request for its
	// reply and, on a borrowed connection, a flush for its PONG, each by its
	// cancel function, with the subject a Request went to and an empty one
	// for a flush. Closing a borrowed connection is the caller's business, so
	// cancelling them is the only way Close can wake them, and a refusal of a
	// Request's subject ends it too ([Backend.refuseWaits]).
	waits map[*context.CancelCauseFunc]string
}

// init finishes construction once a connection exists.
func (b *Backend) init(nc *natsgo.Conn, own driverkit.Ownership) error {
	caps, err := capabilities(nc.MaxPayload())
	if err != nil {
		return err
	}
	env, err := driverkit.NewEnvelope(driverkit.EnvelopeConfig{
		Mode:         mq.MetadataPortableEnvelope,
		Capabilities: caps,
	})
	if err != nil {
		return err
	}
	b.nc, b.caps, b.env, b.own = nc, caps, env, own
	b.clock = b.cfg.Clock
	// Under the lock: on a handed-over connection the chain's handlers are
	// already in place and read srcs ([Backend.othersSlowConsumer]) and
	// waits ([Backend.refuseWaits]) on nats.go's callback goroutine.
	b.mu.Lock()
	b.srcs, b.sinks = map[*source]struct{}{}, map[*sink]struct{}{}
	b.waits = map[*context.CancelCauseFunc]string{}
	b.mu.Unlock()
	base, err := driverkit.NewBase(driverkit.BaseConfig{
		Info:         b.info(nc),
		Capabilities: caps,
		Native:       nc,
		Ownership:    own,
		CloseNative:  func() error { nc.Close(); return nil },
		Health:       b.health,
	}, b.teardown)
	if err != nil {
		return err
	}
	b.BaseBackend = base
	b.seedHealth(nc)
	return nil
}

// info describes the driver and the library behind it. Every field the
// driver does not know is empty, which the specification makes "the driver did not say"
// rather than a claim.
func (b *Backend) info(nc *natsgo.Conn) mq.DriverInfo {
	return mq.DriverInfo{
		Name:          DriverName,
		Profile:       "core",
		DriverVersion: Version,
		ClientName:    clientModule,
		ClientVersion: natsgo.Version,
		BrokerVersion: nc.ConnectedServerVersion(),
	}
}

// Ping is the liveness check a PING/PONG round trip, which consumes no
// message and creates no topology.
func (b *Backend) Ping(ctx context.Context) error {
	if err := b.CheckOpen(ctx); err != nil {
		return err
	}
	if err := b.flush(ctx); err != nil {
		return b.errs.MapNet(mq.OpOpen, "", "", err, false)
	}
	return nil
}

// flush is [Backend.pingPong] that [Backend.Close] ends.
//
// Closing an owned connection fails every flush still waiting, and nothing
// did on a borrowed one: a publication waiting for its PONG from a server
// that had stopped answering outlived Close by up to [Config.FlushTimeout].
// A flush Close ends returns errClosedMidWait wrapping the context's error.
// On an owned connection the close does it, and a flush costs no more.
func (b *Backend) flush(ctx context.Context) error {
	if b.own.Owned() {
		return b.pingPong(ctx)
	}
	fctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if !b.track(&cancel, "") {
		// The backend closed after the write this flush confirms, which
		// is a flush Close ended.
		return fmt.Errorf("%w: %w", errClosedMidWait, context.Canceled)
	}
	defer b.untrack(&cancel)
	err := b.pingPong(fctx)
	if err != nil && ctx.Err() == nil && errors.Is(context.Cause(fctx), errClosedMidWait) {
		return fmt.Errorf("%w: %w", errClosedMidWait, err)
	}
	return err
}

// pingPong is the PING/PONG round trip every confirmation and every liveness
// check goes through.
//
// nats.go REQUIRES the context to carry a deadline — FlushWithContext refuses
// one that does not, with ErrNoDeadlineContext — so the driver supplies
// [Config.FlushTimeout] when the caller did not. That is a driver-level bound
// on a driver-level round trip, never a second deadline on a caller who has
// one, and it is not optional: without it every Publish under the default
// confirmation would fail on a background context.
func (b *Backend) pingPong(ctx context.Context) error {
	if _, ok := ctx.Deadline(); ok || b.cfg.FlushTimeout <= 0 {
		return b.nc.FlushWithContext(ctx)
	}
	fctx, cancel := context.WithTimeout(ctx, b.cfg.FlushTimeout)
	defer cancel()
	return b.nc.FlushWithContext(fctx)
}

// OpenSink opens a publication channel to one subject.
//
// ConfirmDurable is refused here and not later, which is the rule: this
// profile has no durable boundary to define, and a publisher that discovered
// that at its first message would already have told the application it was
// safe to forget the data.
func (b *Backend) OpenSink(ctx context.Context, cfg mq.SinkConfig) (mq.Sink, error) {
	if err := b.CheckOpen(ctx); err != nil {
		return nil, err
	}
	if cfg.Confirmation.Resolve() == mq.ConfirmDurable {
		return nil, errNoDurableConfirm
	}
	if cfg.Receipts {
		// FeatureReceipts is not advertised, so the core should never ask;
		// refusing rather than ignoring is what keeps a future core change
		// from silently handing callers an unfilled receipt.
		return nil, mq.ErrUnsupported
	}
	meta, err := metaOf(cfg.Metadata)
	if err != nil {
		return nil, err
	}
	subject, err := b.publishSubject(cfg.Topic)
	if err != nil {
		return nil, err
	}
	s := &sink{
		b:       b,
		topic:   cfg.Topic,
		subject: subject,
		meta:    meta,
		confirm: cfg.Confirmation.Resolve(),
		closed:  make(chan struct{}),
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, mq.ErrClosed
	}
	b.sinks[s] = struct{}{}
	return s, nil
}

// OpenSource opens a subscription.
//
// The subscription name becomes the NATS queue group, which is what makes two
// consumers of one subscription compete and two consumers of different
// subscriptions each receive everything. The topic may be a pattern.
func (b *Backend) OpenSource(ctx context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	if err := b.CheckOpen(ctx); err != nil {
		return nil, err
	}
	if cfg.Prefetch <= 0 {
		return nil, errUnresolvedPrefetch
	}
	meta, err := metaOf(cfg.Metadata)
	if err != nil {
		return nil, err
	}
	if cfg.Start.Resolve().Kind() != mq.StartKindLatest {
		// NATS Core retains nothing, so every subscription starts at the
		// moment it is created and no other start position exists. Saying
		// so is FeatureReplay, FeatureSeekByTime and FeatureSeekBySequence
		// being unsupported; refusing here is what makes the claim true
		// rather than a silent Latest.
		return nil, mq.ErrUnsupported
	}
	subject, err := b.subscribeSubject(cfg.Topic)
	if err != nil {
		return nil, err
	}
	if err := CheckQueue(cfg.Subscription); err != nil {
		return nil, err
	}
	// The counts first, then the last error. A refusal heard between the two
	// reads then shows in both or in the last error alone, never in the
	// counts alone: read the other way round, such a refusal was in the
	// snapshot while the last error still looked new, so the confirmation
	// owed a count already heard, and the debt hid the next refusal, whose
	// consumer opened with a nil error.
	mark := b.mark()
	if b.betweenReads != nil {
		b.betweenReads()
	}
	before := b.nc.LastError()
	src, err := b.newSource(cfg, subject, meta)
	if err != nil {
		return nil, err
	}
	// The source is the backend's before the confirmation's round trip, so
	// a slow consumer on it in the meantime is counted as its own.
	if !b.adopt(src) {
		_ = src.Close()
		return nil, mq.ErrClosed
	}
	if err := b.confirmSubscription(ctx, before, mark, cfg.Topic, subject, cfg.Subscription); err != nil {
		_ = src.Close()
		return nil, err
	}
	if !b.adopt(src) {
		// Close ran during the confirmation, and closes the source.
		_ = src.Close()
		return nil, mq.ErrClosed
	}
	return src, nil
}

// adopt records src as one of the backend's sources, and reports false once
// the backend is closing.
func (b *Backend) adopt(src *source) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false
	}
	b.srcs[src] = struct{}{}
	return true
}

// confirmSubscription waits for the server to read a new subscription, and
// refuses the source with a definite CodeForbidden when the server refused
// the subscription for permissions, with a definite CodeInvalidArgument when
// it refused it because the subject has more tokens than its max_sub_tokens
// allows, and with a retryable CodeResourceExhausted when it refused it
// because the connection holds as many subscriptions as it allows. before is
// the connection's last error, and mark the backend's counts of the last
// kind of refusal, from before the subscription was made.
//
// The refusal for tokens names the subject and no queue, so one of another
// consumer of the same subject made at the same moment is read as this one's,
// which the limit refuses as well.
//
// The server refuses a subscription with an asynchronous -ERR, which nats.go
// keeps only as the connection's last error and on the subscription, where
// nothing reaches it, so a source used to open on a refused subscription and
// receive nothing while every publication to its topic went elsewhere. The
// -ERR comes before the PONG of the flush that follows the subscription, as
// it does for a publication ([Backend.refusal]). It costs a round trip while
// the connection is up and none while it is not: a subscription made then is
// sent when the connection comes back, and a refusal of it reaches health
// alone. A flush that fails leaves the subscription as it was, which nats.go
// sends again on every reconnection.
func (b *Backend) confirmSubscription(ctx context.Context, before error, mark limitMark, topic, subject, queue string) error {
	if !b.nc.IsConnected() || b.flush(ctx) != nil {
		return nil
	}
	now := b.nc.LastError()
	refused, err := b.refusedOverLimit(ctx, now, before, mark)
	if err != nil {
		return b.errs.Map(mq.OpOpen, topic, queue, err)
	}
	if refused {
		return b.errs.MapNet(mq.OpOpen, topic, queue, now, false)
	}
	if !errors.Is(now, natsgo.ErrPermissionViolation) || now == before { //nolint:errorlint // identity is what says the refusal is new
		return nil
	}
	msg := now.Error()
	if !strings.HasSuffix(msg, "Subscription to "+strconv.Quote(subject)+" using queue "+strconv.Quote(queue)) &&
		!strings.HasSuffix(msg, "Subscription to "+strconv.Quote(subject)+refusedSubjectDepth) {
		return nil
	}
	return b.errs.MapNet(mq.OpOpen, topic, queue, now, false)
}

// refusedOverLimit reports whether the server refused a subscription because
// the connection held as many as it allows, after before and mark were
// read ([Backend.confirmSubscription]); now is the connection's last error
// once the flush after the subscription has returned. The error is the
// caller's when it cancelled ctx while the answer was awaited.
//
// nats.go handles the refusal on its reader goroutine before the PONG that
// ends the flush, and what it does there is all a confirmation can see: it
// sets the last error to the sentinel ErrMaxSubscriptionsExceeded and queues
// a call of the error handler. Nothing else moves: no status, no statistic,
// nothing on the subscription, and no API resets the last error, shows the
// queue or adds to it. So a last error that is new says the refusal is this
// one's, at once; the handler's count is still owed and is put down to it
// when it comes ([Backend.owe]), so the next confirmation does not take it
// for its own. From the second refusal on the sentinel is the same pointer
// as before, and only the count the handler keeps can say
// ([Backend.countHeard]). A refusal of another subscription made at the same
// time is read as this one's, and on a borrowed connection whose error
// handler the caller has replaced, only a last error that is new says
// anything.
func (b *Backend) refusedOverLimit(ctx context.Context, now, before error, mark limitMark) (bool, error) {
	if !errors.Is(now, natsgo.ErrMaxSubscriptionsExceeded) {
		return false, nil
	}
	if now != before { //nolint:errorlint // identity is what says the refusal is new
		b.owe(mark)
		return true, nil
	}
	return b.countHeard(ctx, mark.unanswered)
}

// owe records that a confirmation answered a refusal before the error
// handler counted it, so the count is put down to that refusal when it comes
// ([Backend.countRefusal]). A count heard since mark owes nothing, paid
// against a debt or not, and the debt is never more than one: two consumers
// opened at once can both see the last error turn new for one refusal, and a
// second debt for it swallowed the count of a later refusal, whose consumer
// then opened with a nil error. A count left spare can at worst refuse a
// later open once, retryably.
func (b *Backend) owe(mark limitMark) {
	b.limitMu.Lock()
	defer b.limitMu.Unlock()
	if b.heard == mark.heard {
		b.owed = 1
	}
}

// limitMark is the counts of subscription limit refusals a confirmation
// starts from: those heard, and those of them no confirmation answered first.
type limitMark struct {
	heard, unanswered uint64
}

// mark reads the two counts together.
func (b *Backend) mark() limitMark {
	b.limitMu.Lock()
	defer b.limitMu.Unlock()
	return limitMark{heard: b.heard, unanswered: b.overLimit.Load()}
}

// countRefusal counts a subscription limit refusal the error handler heard,
// unless a confirmation has answered it already ([Backend.owe]).
func (b *Backend) countRefusal() {
	b.limitMu.Lock()
	defer b.limitMu.Unlock()
	b.heard++
	if b.owed > 0 {
		b.owed--
		return
	}
	b.overLimit.Add(1)
}

// refusalGrace is how long a confirmation waits for the error handler's
// count once nats.go's callback goroutine is out of the driver's handlers and
// the round trip after it has returned. The call is queued by then if the
// server refused; the goroutine needs only a CPU to make it, and one round
// trip was too short a wait on a loaded machine.
const refusalGrace = 50 * time.Millisecond

// countHeard reports whether the driver's error handler has counted a
// subscription limit refusal past overLimit, or may yet when the wait ends.
// The error is the caller's when it cancelled ctx.
//
// nats.go queues the handler's call before it reads the PONG of the flush
// after the subscription, but runs its callbacks one at a time on a goroutine
// of its own, so the call can wait behind a slow one (the connection's own
// error handler on a borrowed connection, nats.go's default writing each
// error to stderr, or Hooks.OnReconnect) or for a CPU. While the goroutine is
// in one of the driver's handlers, which those run inside, the wait goes on.
// Once it is out, a round trip and [refusalGrace] give it time to make the
// call it may have queued, and a count that has still not moved is no. That
// part is timing, not proof: a goroutine kept from running for longer still
// misses the refusal, and every open in this state costs a healthy consumer
// the grace. The wait ends at ctx's deadline, or after FlushTimeout without
// one, and a goroutine still in the driver's handlers then is taken as a
// refusal, which a retry gets past; its count is owed nothing, so it can
// refuse the next open once. A callback the driver does not run (a
// ConnectedCB, or the other NATS driver's handlers on a connection both use)
// holds the goroutine unseen, and a consumer opened from inside a handler or
// hook waits out the bound and is refused.
func (b *Backend) countHeard(ctx context.Context, overLimit uint64) (bool, error) {
	if _, ok := ctx.Deadline(); !ok && b.cfg.FlushTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, b.cfg.FlushTimeout)
		defer cancel()
	}
	wctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if !b.track(&cancel, "") {
		return b.overLimit.Load() != overLimit, nil
	}
	defer b.untrack(&cancel)
	var grace *time.Timer
	defer func() {
		if grace != nil {
			grace.Stop()
		}
	}()
	flushed := false
	for {
		busy, changed := b.calls.watch()
		if b.overLimit.Load() != overLimit {
			return true, nil
		}
		var expired <-chan time.Time
		switch {
		case busy:
			flushed = false
			if grace != nil {
				grace.Stop()
				grace = nil
			}
		case !flushed:
			if err := b.flush(wctx); err != nil {
				return b.overLimit.Load() != overLimit, cancelled(ctx)
			}
			flushed = true
			continue
		default:
			if grace == nil {
				grace = time.NewTimer(refusalGrace)
			}
			expired = grace.C
		}
		// A count that came as the grace or the deadline ran out is read
		// again on the way out: select picks among ready cases at random.
		select {
		case <-changed:
		case <-expired:
			return b.overLimit.Load() != overLimit, nil
		case <-wctx.Done():
			if err := cancelled(ctx); err != nil {
				return false, err
			}
			if errors.Is(context.Cause(wctx), errClosedMidWait) {
				return false, nil
			}
			// Still behind a slow call, so the answer cannot be known.
			// A consumer opened on a refused subscription receives
			// nothing and says nothing, so it is refused, which a retry
			// gets past.
			return busy || b.overLimit.Load() != overLimit, nil
		}
	}
}

// cancelled is ctx's error when the caller cancelled it, and nil when it is
// live or its deadline passed.
func cancelled(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return ctx.Err()
	}
	return nil
}

// Conn returns the underlying connection, which is this driver's escape hatch
// under a name a caller can find: client.Native().(*nats.Conn) is the SPI's
// route and this is the typed one.
func (b *Backend) Conn() *natsgo.Conn { return b.nc }

// forget drops a closed child.
func (b *Backend) forget(src *source, s *sink) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if src != nil {
		delete(b.srcs, src)
	}
	if s != nil {
		delete(b.sinks, s)
	}
}

// teardown closes everything this backend opened, before the connection goes.
//
// It is what wakes a Fetch that is parked in a source nobody closed: the specification's
// "Close unblocks blocked operations" has to reach a caller who closed the
// client rather than the consumer.
func (b *Backend) teardown() error {
	b.unlink()
	b.mu.Lock()
	b.closed = true
	srcs := make([]*source, 0, len(b.srcs))
	for s := range b.srcs {
		srcs = append(srcs, s)
	}
	sinks := make([]*sink, 0, len(b.sinks))
	for s := range b.sinks {
		sinks = append(sinks, s)
	}
	for cancel := range b.waits {
		(*cancel)(errClosedMidWait)
	}
	b.mu.Unlock()
	var first error
	for _, s := range srcs {
		if err := s.Close(); err != nil && first == nil {
			first = err
		}
	}
	for _, s := range sinks {
		if err := s.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// metadataMode is what this driver does with a message's metadata.
type metadataMode uint8

const (
	// metaStrict maps every field to a native NATS field or a reserved
	// header and refuses anything that would not come back byte for byte.
	metaStrict metadataMode = iota
	// metaDrop leaves out what it cannot carry.
	metaDrop
	// metaEnvelope puts the whole message in the portable binary envelope.
	metaEnvelope
	// metaAdaptive uses the native mapping where it suffices and the
	// envelope where it does not.
	metaAdaptive
)

// metaOf maps the four modes onto this driver's.
//
// All four are distinct here, which is not true of every driver: NATS headers
// are text lines, so there really is metadata this broker cannot represent, and
// strict, lenient, adaptive and always-envelope all behave differently on it.
func metaOf(m mq.MetadataMode) (metadataMode, error) {
	switch m {
	case mq.MetadataNativeStrict:
		return metaStrict, nil
	case mq.MetadataLenientDrop:
		return metaDrop, nil
	case mq.MetadataPortableEnvelope:
		return metaEnvelope, nil
	case mq.MetadataAdaptive:
		return metaAdaptive, nil
	default:
		return metaStrict, errMetadataMode
	}
}

package pulsar

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/pulsar/internal/pulsarapi"
	"github.com/iqhive/iqmq/internal/errcode"
	"github.com/iqhive/iqmq/wire"
)

// The compile-time proof of what this backend is. Asserting it here is what
// makes a change to any of these a build failure rather than a surface that
// quietly stops being offered.
var (
	_ mq.Backend        = (*Backend)(nil)
	_ mq.HealthReporter = (*Backend)(nil)
	_ mq.AdminBackend   = (*Backend)(nil)
)

// Backend is the Pulsar backend.
type Backend struct {
	*driverkit.BaseBackend
	cfg    Config
	cl     pulsarapi.Client
	life   *lifetime
	errs   *driverkit.ErrorMapper
	caps   mq.Capabilities
	limit  *wire.Limits
	http   *http.Client
	health *driverkit.Health
	// borrowed says that the caller made the client and closes it.
	borrowed bool
	// pendings holds the publications' scratch messages; see [pending].
	pendings sync.Pool
	counters

	// mu guards the producer cache and the open children. A backend closes
	// what it opened, which is the obligation and the reason a parked
	// Fetch is woken rather than left holding a goroutine after Close.
	mu        sync.Mutex
	producers map[string]*producerEntry
	srcs      map[*source]struct{}
	sinks     map[*sink]struct{}
	pingTopic string
	closed    bool
	// renewals counts the producer replacements under way ([Backend.replace]).
	// One is added under mu while the backend is open ([Backend.current]), so
	// none is added once teardown has set closed, and teardown waits for them.
	renewals sync.WaitGroup
	// creating counts the calls under way that take no context and run on a
	// goroutine of the backend's ([Backend.create]): the first creations of a
	// producer or a consumer, and Ping's lookup. One is added under mu while
	// the backend is open, as renewals are, and teardown waits for them too,
	// but not for ever ([Backend.awaitCreations]). created, when it is
	// waiting, is closed as the last one returns.
	creating map[creation]int
	created  chan struct{}
	// closing is closed as teardown starts, which ends the opens that wait
	// for one of those calls.
	closing chan struct{}
	// retiring is the producers a replacement has taken out of use and is
	// waiting to close ([liveProducer.retire]), each with the entry it was
	// taken from, until that close has finished. Teardown closes them with
	// the cached ones, and the last sink's Close closes its entry's with its
	// own ([Backend.releaseProducer]), which fails the sends still in flight
	// on them and so ends the wait. A sink's Flush waits for what they still
	// hold of its topic ([sink.Flush]).
	retiring map[*liveProducer]*producerEntry
	// releasing is the producers the last sink's Close on a topic has taken
	// out of the cache and is flushing and closing ([Backend.releaseProducer]).
	// Teardown flushes and closes them with the cached ones, and so waits for
	// that close: the client must not be closed under a producer whose close,
	// or whose flush before it, is still on its way in.
	releasing map[*liveProducer]struct{}

	// broker is what the administrative API said about the broker at open,
	// which is the only place this driver can learn any of it.
	broker brokerFacts
}

// creation is what a call counted in [Backend] creating opens. Ping's lookup
// opens nothing, and its creation is empty.
type creation struct{ topic, sub string }

// producerEntry is one cached producer and how many sinks are using it.
//
// The specification asks for "producer per topic cached", and the reason is Pulsar's own
// cost model: creating a producer is a lookup plus a connect plus a broker-side
// registration, and two publishers on one topic have no reason to pay for it
// twice. The refcount is what lets the LAST sink on a topic close the producer
// and an earlier one not close it underneath its sibling.
//
// The entry outlives the producer in it. pulsar-client-go reconnects a
// producer on its own, except when the broker refuses the reconnection with
// TopicNotFound, TopicTerminated or ProducerFenced: then it closes the
// producer for good and every later Send fails with ProducerClosed. The entry
// used to keep that producer, so every sink on the topic, and every sink opened
// on it while one stayed open, failed every publication. Now a publication
// that sees the close marks the producer gone, and the next one replaces it
// for every sink at once (see [Backend.current]).
type producerEntry struct {
	// cur is the producer the sinks publish through. It is read on every
	// publication without the backend's mutex and replaced under it.
	cur atomic.Pointer[liveProducer]
	// name is the topic's full name, which a replacement is created for.
	name string
	// local is the topic's name as the caller gave it, for the errors.
	local string

	// The rest is guarded by Backend.mu.
	refs int
	// renewing is closed when the replacement under way ends, and nil when
	// there is none, so the publications waiting for one share it.
	renewing chan struct{}
	// refused is why the last replacement failed, and nil after one that
	// succeeded.
	refused error
}

// liveProducer is one producer and whether the client has closed it for good.
type liveProducer struct {
	prod pulsarapi.Producer
	gone atomic.Bool
	// room is the places in prod's queue under Config.BlockIfQueueFull, and
	// nil without it ([room]).
	room *room
	// shut is closed once prod is closed, and ended once the close has also
	// answered what it dropped ([liveProducer.close]).
	shut  chan struct{}
	ended chan struct{}

	// mu guards retired and sending, the sends admitted on prod and not yet
	// finished, so that no send is admitted once a replacement has retired
	// prod; quiet is closed when sending drops to nothing while retire waits
	// for it. A count and a channel rather than a WaitGroup, because retire's
	// wait has a bound. mu guards closing, halts, unanswered, settled and
	// dropped too, and calls for the reason sink.mu gives: an Add must not
	// race its Wait.
	mu      sync.Mutex
	retired bool
	sending int
	quiet   chan struct{}

	// calls counts the calls inside prod that return only with an answer,
	// a synchronous Send and a Flush, and halts holds the cancel of each
	// one's context, by the number callSeq gave it. The close must not
	// overtake such a call: one still on its way into the producer's queue
	// reaches a closed producer, which pulsar-client-go v0.21 answers with a
	// panic (a send on its closed queue) or a request nothing reads again,
	// whose caller then waits for its own context alone. Nor can the close
	// wait for one, since only the close ends one the broker never answers.
	// So the close sets closing, after which no call is admitted, ends each
	// call through its context and waits for it, and only then closes.
	closing bool
	calls   sync.WaitGroup
	halts   map[uint64]context.CancelFunc
	callSeq uint64

	// handing counts the asynchronous publications inside prod's SendAsync,
	// on their way into its queue, admitted under mu until closing
	// ([liveProducer.hand]). The close waits for them before it closes prod,
	// for the reason calls gives. The client never makes one wait there for
	// room, since the driver waits for room itself before the hand-off
	// ([room]). A sink's own count ([sink.handing]) does the same for the
	// sink's close and teardown; this one is the producer's, so it also holds
	// a replacement's close of the producer it retired, which no sink waits for.
	handing sync.WaitGroup

	// unanswered is each asynchronous publication handed to prod whose
	// callback has not run, with what answers it ([liveProducer.track]).
	// v0.21's Close drops a message still batched or still queued with its
	// callback, and the flush before it cannot always prevent that: a
	// partitioned producer's flush stops at the first partition that fails,
	// and a partition the client closed for good fails at once. So the close
	// answers whatever is left here itself, and the callback that may still
	// come afterwards finds it answered; dropped records that there was
	// something to answer. settled is closed when unanswered empties while a
	// flush waits for it ([liveProducer.settle]).
	unanswered map[*pending]func(id pulsar.MessageID, err error, byProducer bool)
	settled    chan struct{}
	dropped    bool
}

// newLiveProducer is prod, ready to publish through, with a room of places
// for each of its partitions, or no room at all when places is zero ([room]).
func newLiveProducer(prod pulsarapi.Producer, places int) *liveProducer {
	h := &liveProducer{prod: prod, shut: make(chan struct{}), ended: make(chan struct{})}
	h.room = newRoom(places, prod, h.closedByClient, h.gone.Load)
	return h
}

// closedByClient asks the client whether it has closed prod for good, with m
// and without sending it, and marks prod gone when it has ([liveProducer.lost]).
// It hands m to prod under a context that has already ended, which
// pulsar-client-go v0.21 answers inside SendAsync before it reserves room,
// runs an interceptor or queues anything (internalSendAsync): with
// ProducerClosed once it has closed the producer, and with the context's error
// otherwise.
//
// On a partitioned topic m is routed as a send is. A keyed message goes to the
// partition its publication would, so a partition the client has closed is
// found by a publication that would have gone to it. A keyless one goes where
// v0.21's default router's cursor is, and moves the router on as a send does
// (default_router.go): it counts toward the batch thresholds that send the
// cursor to the next partition, or with batching off takes a turn of the
// round robin. Another waiter's question reaches a closed partition in turn.
// That does not matter: a keyless publication has no partition of its own to
// keep, and the question is asked only while the room has no place free, when
// nothing new is being handed to the producer.
//
// The hand-off is the producer's like any other ([liveProducer.hand]), so
// nothing is asked once this driver's own close of prod has begun.
func (h *liveProducer) closedByClient(m *pulsar.ProducerMessage) bool {
	if !h.hand() {
		return false
	}
	answer := make(chan error, 1)
	h.prod.SendAsync(endedContext, m, func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) {
		select {
		case answer <- err:
		default:
		}
	})
	h.handed()
	select {
	case err := <-answer:
		h.lost(err)
		return closedForGood(err)
	default:
		// v0.21 answers a send on an ended context inside SendAsync; a
		// client that did not has said nothing.
		return false
	}
}

// endedContext is a context that has already ended ([liveProducer.closedByClient]).
var endedContext = func() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}()

// call admits one call into prod that returns only with an answer, a
// synchronous Send or a Flush, and returns the context it is to run under,
// which the producer's close cancels, and the function that ends it. It
// refuses once the close has begun. See [liveProducer.calls].
func (h *liveProducer) call(ctx context.Context) (context.Context, func(), bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closing {
		return nil, nil, false
	}
	ctx, cancel := context.WithCancel(ctx)
	if h.halts == nil {
		h.halts = map[uint64]context.CancelFunc{}
	}
	h.callSeq++
	id := h.callSeq
	h.halts[id] = cancel
	h.calls.Add(1)
	return ctx, func() {
		h.mu.Lock()
		delete(h.halts, id)
		h.mu.Unlock()
		cancel()
		h.calls.Done()
	}, true
}

// halted reports whether a call made under callCtx gave up because the
// producer's close cancelled it, rather than because its caller's ctx ended or
// the broker answered. It is read before the call's end, which cancels
// callCtx too.
func halted(ctx, callCtx context.Context, err error) bool {
	gaveUp := errors.Is(err, context.Canceled) || errors.Is(err, pulsar.ErrContextExpired)
	return gaveUp && ctx.Err() == nil && callCtx.Err() != nil
}

// hand admits one asynchronous publication into prod's SendAsync, refusing
// once the close has begun, and [liveProducer.handed] ends it once SendAsync
// has returned. See [liveProducer.handing].
func (h *liveProducer) hand() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closing {
		return false
	}
	h.handing.Add(1)
	return true
}

// handed ends a hand-off [liveProducer.hand] admitted.
func (h *liveProducer) handed() { h.handing.Done() }

// track records p as handed to prod and not yet answered, with finish, and
// returns the callback to give SendAsync for it. That callback gives p's place
// in h's room back and runs finish with the producer's answer, unless the
// close has answered p already. See [liveProducer.unanswered].
//
// Under BlockIfQueueFull a refusal for want of room ([refusalOf]) that comes
// while p is still being handed over is not p's answer: the callback records
// it in p and leaves the rest to the hand-off ([sink.send]). v0.21 gives that
// refusal inside SendAsync, before it returns.
func (h *liveProducer) track(p *pending, finish func(pulsar.MessageID, error, bool)) func(pulsar.MessageID, *pulsar.ProducerMessage, error) {
	h.mu.Lock()
	if h.unanswered == nil {
		h.unanswered = map[*pending]func(pulsar.MessageID, error, bool){}
	}
	h.unanswered[p] = finish
	h.mu.Unlock()
	return func(id pulsar.MessageID, _ *pulsar.ProducerMessage, err error) {
		if h.room != nil && err != nil && p.handing() {
			if refusal := refusalOf(err); refusal != notRefused {
				p.refusal.Store(refusal)
				return
			}
		}
		if finish := h.answer(p); finish != nil {
			h.room.give()
			finish(id, err, true)
		}
	}
}

// answer takes p out of unanswered, returning what answers it, or nil when the
// close has answered it already.
func (h *liveProducer) answer(p *pending) func(pulsar.MessageID, error, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	finish := h.unanswered[p]
	delete(h.unanswered, p)
	if len(h.unanswered) == 0 && h.settled != nil {
		close(h.settled)
		h.settled = nil
	}
	return finish
}

// settle waits until every publication handed to prod has been answered, or
// until ctx ends.
func (h *liveProducer) settle(ctx context.Context) {
	h.mu.Lock()
	if len(h.unanswered) == 0 {
		h.mu.Unlock()
		return
	}
	if h.settled == nil {
		h.settled = make(chan struct{})
	}
	settled := h.settled
	h.mu.Unlock()
	select {
	case <-settled:
	case <-ctx.Done():
	}
}

// close closes prod once no call and no asynchronous publication is on its
// way into it, and then answers each publication the close left unanswered
// with ProducerClosed, which is ambiguous: a message the close dropped was
// never written, but one whose receipt raced the close was, and the two
// cannot be told apart. See [liveProducer.calls], [liveProducer.handing] and
// [liveProducer.unanswered].
//
// The first close does it all, and a later one waits until prod is closed. A
// later one used to return at once, so the backend's Close, finding the
// producer the last sink's Close was closing, could return while that close
// was still on its way, and the client was closed under the producer. It does
// not wait for the answers as well: those run callbacks, and one of them can
// be what made the later close, by closing a sink.
func (h *liveProducer) close() {
	h.mu.Lock()
	if h.closing {
		h.mu.Unlock()
		<-h.shut
		return
	}
	h.closing = true
	halts := h.halts
	h.halts = nil
	h.mu.Unlock()
	for _, halt := range halts {
		halt()
	}
	h.calls.Wait()
	h.handing.Wait()
	h.prod.Close()
	close(h.shut)
	// A flush settling on another goroutine is woken: nothing is left for
	// it to wait for.
	h.mu.Lock()
	left := h.unanswered
	h.unanswered = nil
	h.dropped = len(left) > 0
	if h.settled != nil {
		close(h.settled)
		h.settled = nil
	}
	h.mu.Unlock()
	for _, finish := range left {
		h.room.give()
		finish(nil, pulsar.ErrProducerClosed, false)
	}
	close(h.ended)
}

// outcome is what a flush that waited for h's publications ([liveProducer.settle])
// can say about them: whether some are still unanswered, and whether h's close
// answered some it dropped, after which it waits for the close to have run
// their callbacks, until ctx ends.
func (h *liveProducer) outcome(ctx context.Context) (unanswered, dropped bool) {
	h.mu.Lock()
	unanswered, dropped = len(h.unanswered) > 0, h.dropped
	h.mu.Unlock()
	if dropped {
		select {
		case <-h.ended:
		case <-ctx.Done():
		}
	}
	return unanswered, dropped
}

// use admits one send on h, which its caller ends with [liveProducer.done]
// once the send has finished. It refuses once a replacement has retired h.
func (h *liveProducer) use() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.retired {
		return false
	}
	h.sending++
	return true
}

// done ends a send [liveProducer.use] admitted.
func (h *liveProducer) done() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sending--
	if h.sending == 0 && h.quiet != nil {
		close(h.quiet)
		h.quiet = nil
	}
}

// retire refuses every later send on h and waits for the ones it admitted,
// for at most bound, so that the producer it replaces is closed only once
// nothing is sending on it, or once the wait is up.
//
// A producer the client closed for good on one partition of a partitioned
// topic still has its other partition producers, and other sinks can have
// sends in flight on them. Closing it fails every message it still holds
// (pulsar-client-go v0.21, doClose), so a sink whose partition was healthy
// had its publication fail ambiguously, and a caller that retried it
// published it twice. The wait ends with each send's receipt, its
// SendTimeout, or a close of h: the backend's Close, or the last sink's on
// the topic ([Backend.releaseProducer]).
//
// It needs a bound of its own because v0.21 also drops what the producer was
// still batching, with its callbacks, when it closes the producer for good,
// and only the close of h answers those ([liveProducer.close]): no receipt or
// SendTimeout ever ends them. A wait for them without a bound kept the
// replacement, the last sink's Close and mq.Client.Close waiting for ever.
func (h *liveProducer) retire(bound time.Duration) {
	h.mu.Lock()
	h.retired = true
	if h.sending == 0 {
		h.mu.Unlock()
		return
	}
	if h.quiet == nil {
		h.quiet = make(chan struct{})
	}
	quiet := h.quiet
	h.mu.Unlock()
	t := time.NewTimer(bound)
	defer t.Stop()
	select {
	case <-quiet:
	case <-t.C:
	}
}

// lost marks the producer gone when err is one of the answers pulsar-client-go
// v0.21 gives only once it has closed the producer for good: the reason it
// closed (reconnectToBroker, doClose), which the message waiting for its
// receipt carries, and ProducerClosed, which every publication after it gets.
//
// The backend's own Close of a producer gives ProducerClosed too, but only to
// a publication racing the last sink's Close or the backend's, and both have
// taken the entry out of use by then. A nil err, a publication that succeeded,
// changes nothing.
func (h *liveProducer) lost(err error) {
	if closedForGood(err) {
		h.gone.Store(true)
	}
}

// closedForGood matches the answers [liveProducer.lost] reads as the client
// having closed a producer for good.
var closedForGood = matchResult(pulsar.ProducerClosed, pulsar.TopicNotFound, pulsar.TopicTerminated, pulsar.ProducerFenced)

// newBackend builds the backend around an already-constructed client.
func newBackend(ctx context.Context, cfg Config, cl pulsarapi.Client, own driverkit.Ownership, native any, life *lifetime) (_ *Backend, err error) {
	r := cfg.resolve()
	b := &Backend{
		cfg:       r,
		cl:        cl,
		errs:      newErrorMapper(),
		http:      newAdminClient(r.OperationTimeout),
		producers: map[string]*producerEntry{},
		srcs:      map[*source]struct{}{},
		sinks:     map[*sink]struct{}{},
		retiring:  map[*liveProducer]*producerEntry{},
		releasing: map[*liveProducer]struct{}{},
		creating:  map[creation]int{},
		closing:   make(chan struct{}),
		life:      life,
		borrowed:  own == driverkit.ClientBorrowed,
	}
	// An Open refused below has already asked the broker for its facts, and
	// the connection that answered is pooled in a transport no caller can
	// reach: teardown only runs for a backend that was returned. Every
	// refused Open would leave one for the idle timeout.
	defer func() {
		if err != nil {
			b.http.CloseIdleConnections()
		}
	}()
	b.health = driverkit.NewHealth(nil)
	// What the broker itself says, when there is an administrative endpoint
	// to ask. It is a real lookup rather than a set of constants, because
	// the limits are claims and a claim nobody read from the broker is a
	// number this driver made up.
	facts, ok := b.lookupBrokerFacts(ctx)
	if ok {
		b.broker = facts
		if facts.maxMessageSize > 0 {
			b.cfg.MaxMessageBytes = facts.maxMessageSize
		}
	}
	if b.cfg.EnableBatchIndexAck && !b.broker.batchIndexAck {
		// Refusing at open rather than at every settlement, because the
		// failure this prevents is silent: a broker that ignores an
		// acknowledgement set settles the whole batched entry and tells
		// nobody.
		return nil, errBrokerRefusesBatchIndexAck
	}
	caps, err := capabilities(b.cfg)
	if err != nil {
		return nil, err
	}
	b.caps = caps
	b.limit = envelopeLimits(b.cfg)
	if native == nil {
		native = cl
	}
	base, err := driverkit.NewBase(driverkit.BaseConfig{
		Info:         b.info(),
		Capabilities: caps,
		Native:       native,
		Ownership:    own,
		CloseNative: func() error {
			life.end()
			cl.Close()
			return nil
		},
		Health: b.health,
	}, b.teardown)
	if err != nil {
		return nil, err
	}
	b.BaseBackend = base
	b.health.Ready()
	return b, nil
}

// envelopeLimits is the limit set handed to BOTH halves of the envelope.
//
// It is the decoder's own default set, narrowed only by what Pulsar will carry:
// a body larger than the broker's maxMessageSize cannot be published at all, so
// an envelope larger than it is a record that could never exist. Handing the
// same value to the encoder's check and the decoder is what keeps a publication
// this driver accepts decodable by the consumer that reads it — the defect
// class the maintenance notes records three drivers falling into, each through a
// second set of numbers that had drifted.
func envelopeLimits(r Config) *wire.Limits {
	lim := wire.DefaultLimits()
	if r.MaxMessageBytes > 0 && r.MaxMessageBytes < int64(lim.MaxBody) {
		lim.MaxBody = int(r.MaxMessageBytes)
	}
	return &lim
}

// metadataMode resolves a handle mode against [Config.Metadata].
//
// A handle at the zero value takes the configuration's; anything else keeps
// what it asked for, so an explicit MetadataPortableEnvelope is never
// downgraded and an explicit MetadataLenientDrop is never upgraded. The zero
// value is the one mode the override can replace, and Config.Metadata's own
// documentation says what that costs.
func (b *Backend) metadataMode(m mq.MetadataMode) mq.MetadataMode {
	if m == mq.MetadataNativeStrict && b.cfg.Metadata != mq.MetadataNativeStrict {
		return b.cfg.Metadata
	}
	return m
}

// info describes the driver and the client library behind it.
func (b *Backend) info() mq.DriverInfo {
	return mq.DriverInfo{
		Name:          DriverName,
		Profile:       b.cfg.SubscriptionType.String(),
		DriverVersion: Version,
		ClientName:    ClientModule,
		ClientVersion: ClientVersion,
		// BrokerVersion is left empty rather than guessed.
		// pulsar-client-go learns the broker's version in the connection
		// handshake and surfaces it nowhere, and the specification makes an empty
		// string "the driver did not say" — which is the truth until the
		// administrative API is asked, at /admin/v2/brokers/version.
		BrokerVersion: b.brokerVersion(),
	}
}

// Capabilities is the table, constant for the life of the backend.
func (b *Backend) Capabilities() mq.Capabilities { return b.caps }

// now reads the injected clock, or the wall clock when there is none.
func (b *Backend) now() time.Time {
	if b.cfg.Clock != nil {
		return b.cfg.Clock.Now()
	}
	return time.Now()
}

// newTimer is a timer on the injected clock, or on the wall clock when there is
// none.
func (b *Backend) newTimer(d time.Duration) mq.Timer {
	if b.cfg.Clock != nil {
		return b.cfg.Clock.NewTimer(d)
	}
	return wallTimer{t: time.NewTimer(d)}
}

// wallTimer adapts a *time.Timer to mq.Timer, which is what a backend with no
// injected clock uses.
type wallTimer struct{ t *time.Timer }

// C is the timer's channel.
func (w wallTimer) C() <-chan time.Time { return w.t.C }

// Stop stops the timer.
func (w wallTimer) Stop() bool { return w.t.Stop() }

// Reset restarts the timer.
func (w wallTimer) Reset(d time.Duration) bool { return w.t.Reset(d) }

// Ping is the cheap liveness check. It never consumes a message and never
// creates topology.
//
// Which probe it uses depends on what the configuration gave it, and the order
// is about topology rather than cost:
//
//   - with an administrative endpoint, the broker's own health endpoint, which
//     touches no topic at all.
//   - without one, a partitioned-topic METADATA lookup for a topic this backend
//     already has a handle on — so the topic certainly exists and the lookup
//     creates nothing. [Config.PingTopic] names one for a backend that has
//     opened no handle yet. The lookup takes no context, so it is waited for
//     no longer than ctx ([Backend.probe]).
//
// A backend with neither reports ErrUnsupported rather than looking up a topic
// nobody created: on a namespace with automatic creation enabled, a metadata
// lookup for a topic that does not exist is exactly the hidden topology
// creation the specification forbids. That answer, and a probe its caller
// cancelled, leave health as it was.
func (b *Backend) Ping(ctx context.Context) error {
	if err := b.CheckOpen(ctx); err != nil {
		return err
	}
	err := b.probe(ctx)
	if err != nil {
		if !beforeTheBroker(err) {
			b.lost.Store(true)
			b.degrade(err)
		}
		return err
	}
	if b.lost.Swap(false) {
		// A successful probe after the broker or the link to it failed is
		// the only reconnection this driver can observe: pulsar-client-go
		// reconnects inside its own connection pool and offers no callback
		// for it, so the specification's OnReconnect has no other source
		// here. A probe that succeeds after some other degradation, such
		// as an undecodable delivery, restores health and is no
		// reconnection.
		b.recovered(ctx)
		return nil
	}
	b.health.Ready()
	return nil
}

// beforeTheBroker reports whether a Ping failed for a reason that says nothing
// about the broker: there was nothing to probe (ErrUnsupported, which is also
// a web service without the health endpoint), or the caller gave up on the
// probe. Such a failure is a fact about the configuration or the caller, and
// moving health for it made the next successful Ping read as a reconnection
// that never happened.
func beforeTheBroker(err error) bool {
	return errors.Is(err, mq.ErrUnsupported) || errors.Is(err, context.Canceled)
}

// probe is Ping's one round trip.
func (b *Backend) probe(ctx context.Context) error {
	if b.cfg.AdminURL != "" {
		return b.brokerHealth(ctx)
	}
	topic := b.pingTarget()
	if topic == "" {
		return errNoPingTarget
	}
	// The lookup takes no context and waits for the broker under the
	// client's OperationTimeout, so on a broker that answers nothing a Ping
	// outlived its deadline by that much. A late lookup leaves nothing to
	// close.
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return mq.ErrClosed
	}
	b.creating[creation{}]++
	b.mu.Unlock()
	err := b.create(ctx, creation{}, func() error {
		_, err := b.cl.TopicPartitions(topic)
		return err
	}, func() {})
	if err != nil {
		return b.errs.Map(mq.OpOpen, topic, "", err)
	}
	return nil
}

// pingTarget is the topic Ping looks up: the configured one, or the first this
// backend opened a handle on.
func (b *Backend) pingTarget() string {
	if b.cfg.PingTopic != "" {
		if t, err := TopicOf(b.cfg, b.cfg.PingTopic); err == nil {
			return t.String()
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pingTopic
}

// producer returns the cached producer for a topic, creating it if this is the
// first sink on it, and takes a reference.
//
// The client call happens OUTSIDE the mutex, and the loser of a race closes its
// own producer rather than replacing the winner's. Holding the lock across the
// creation would make a slow lookup block every other open and close on the
// backend — including the Close that is trying to tear the backend down, which
// the specification requires to be prompt.
//
// A cached producer the client has closed for good is replaced before the
// sink is handed it, so the open is refused with what a fresh creation
// answers rather than handed a producer that fails every publication.
func (b *Backend) producer(ctx context.Context, topic TopicName) (*producerEntry, error) {
	name := topic.String()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, mq.ErrClosed
	}
	if e := b.producers[name]; e != nil {
		e.refs++
		b.mu.Unlock()
		if _, err := b.current(ctx, e); err != nil {
			b.releaseProducer(ctx, name)
			return nil, err
		}
		return e, nil
	}
	what := creation{topic: topic.Local}
	b.creating[what]++
	b.mu.Unlock()

	var prod pulsarapi.Producer
	err := b.create(ctx, what, func() (err error) {
		prod, err = b.cl.CreateProducer(b.producerOptions(name))
		return err
	}, func() { prod.Close() })
	if err != nil {
		return nil, b.errs.Map(mq.OpOpen, topic.Local, "", err)
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		prod.Close()
		return nil, mq.ErrClosed
	}
	if e := b.producers[name]; e != nil {
		// Another sink on the same topic won the race. Its producer is
		// the cached one and ours is closed rather than leaked. One the
		// client has closed for good is replaced as on the cached path
		// above, by [Backend.current]. Making ours the replacement here
		// instead meant retiring the winner's on the caller's goroutine,
		// which waited for other sinks' sends past this open's ctx, and
		// out of the sight of a Close.
		e.refs++
		b.mu.Unlock()
		prod.Close()
		if _, err := b.current(ctx, e); err != nil {
			b.releaseProducer(ctx, name)
			return nil, err
		}
		return e, nil
	}
	e := &producerEntry{name: name, local: topic.Local, refs: 1}
	e.cur.Store(newLiveProducer(prod, roomFor(b.cfg)))
	b.producers[name] = e
	b.mu.Unlock()
	return e, nil
}

// create runs open, a call pulsar-client-go runs under its own
// OperationTimeout because it takes no context (CreateProducer, Subscribe,
// and Ping's TopicPartitions), on a goroutine of its own, and waits for it no
// longer than ctx.
//
// A creation on a broker that accepted the connection and answers nothing
// held the caller's open for several OperationTimeouts, whatever its
// deadline. When ctx ends first, create returns ctx's error, which is
// definite: nothing was published or acknowledged. The goroutine then runs
// drop on what open created once it arrives, so a handle the caller gave up
// on is closed rather than leaked; a subscription the late creation made on
// the broker stays there, as any subscription does when its consumer
// closes.
//
// The caller has added one to creating under mu while the backend was open,
// and the goroutine is the backend's: teardown waits for creating before
// the client is closed ([Backend.awaitCreations]). A caller still waiting when
// the backend closes is answered ErrClosed, because ctx may never end.
func (b *Backend) create(ctx context.Context, what creation, open func() error, drop func()) error {
	done := make(chan struct{})
	// claimed is taken by whichever of the caller and the goroutine
	// finishes first: the caller giving up, or the goroutine handing over.
	var claimed atomic.Bool
	var err error
	go func() {
		defer b.creationDone(what)
		oerr := open()
		if !claimed.CompareAndSwap(false, true) {
			if oerr == nil {
				drop()
			}
			return
		}
		err = oerr
		close(done)
	}()
	gaveUp := mq.ErrClosed
	select {
	case <-done:
		return err
	case <-ctx.Done():
		gaveUp = ctx.Err()
	case <-b.closing:
	}
	if claimed.CompareAndSwap(false, true) {
		return gaveUp
	}
	<-done
	return err
}

// creationDone records that a call counted in creating has returned.
func (b *Backend) creationDone(what creation) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.creating[what]--
	if b.creating[what] == 0 {
		delete(b.creating, what)
	}
	if len(b.creating) == 0 && b.created != nil {
		close(b.created)
		b.created = nil
	}
}

// errLeftOpen is an open that [Backend.awaitCreations] left behind on a
// borrowed client.
var errLeftOpen = errcode.New(errcode.DeadlineExceeded,
	"iqmq/pulsar: the Pulsar client has not returned from this open within Config.OperationTimeout, and what the open has made can stay on the broker until the client closes; this backend only borrowed the client, so close it yourself")

// awaitCreations waits for the calls counted in creating, no longer than
// OperationTimeout, and leaves behind what has not returned by then.
//
// pulsar-client-go v0.21 has a Subscribe that never returns. It opens the
// partitions of a topic together, and when one is refused it closes the
// consumers of the others, one after another. A consumer whose partition has
// moved to another broker meanwhile never answers that: it is waiting for its
// dispatcher, and the dispatchers start once every partition is open. Closing
// the client does not end the call either. What it still makes is closed as
// it arrives ([Backend.create]), and it cannot connect to the broker any more
// ([lifetime]).
//
// The backend does not close a borrowed client. What such a call has made there
// stays on the broker, where its consumers keep others from the subscription,
// until the caller closes the client. So the error names each open that was
// left behind.
func (b *Backend) awaitCreations() error {
	b.mu.Lock()
	if len(b.creating) == 0 {
		b.mu.Unlock()
		return nil
	}
	b.created = make(chan struct{})
	created := b.created
	b.mu.Unlock()
	t := time.NewTimer(b.cfg.OperationTimeout)
	defer t.Stop()
	select {
	case <-created:
		return nil
	case <-t.C:
	}
	if !b.borrowed {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	var left error
	for what := range b.creating {
		if what != (creation{}) {
			left = errors.Join(left, b.errs.Map(mq.OpClose, what.topic, what.sub, errLeftOpen))
		}
	}
	return left
}

// live is the producer a publication on e sends through, as [Backend.current]
// finds it, admitted for one send ([liveProducer.use]). The caller ends the
// send with [liveProducer.done] once it has finished, whatever its outcome.
//
// A producer is retired only after its replacement is in the entry, so one
// found retired here has been replaced, and the next look finds what replaced
// it.
func (b *Backend) live(ctx context.Context, e *producerEntry) (*liveProducer, error) {
	for {
		h, err := b.current(ctx, e)
		if err != nil {
			return nil, err
		}
		if h.use() {
			return h, nil
		}
	}
}

// current is the producer a publication on e goes through: the cached one, or
// its replacement when the client has closed that one for good.
//
// The replacement is created once for every sink on the topic, on a goroutine
// of its own, and each publication waits for it no longer than its own ctx:
// pulsar-client-go's CreateProducer takes no context, so a publication that
// called it would outlive its deadline by up to OperationTimeout. Nothing has
// been sent when it gives up, so that answer is definite. A refused creation
// is the answer too, mapped as the open it is (a terminated topic is a
// definite Conflict), and the next publication asks again.
func (b *Backend) current(ctx context.Context, e *producerEntry) (*liveProducer, error) {
	if h := e.cur.Load(); !h.gone.Load() {
		return h, nil
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, mq.ErrClosed
	}
	if h := e.cur.Load(); !h.gone.Load() {
		b.mu.Unlock()
		return h, nil
	}
	done := e.renewing
	if done == nil {
		done = make(chan struct{})
		e.renewing = done
		b.renewals.Add(1)
		go b.replace(e, done)
	}
	b.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	h := e.cur.Load()
	if h.gone.Load() && e.refused != nil {
		return nil, e.refused
	}
	// A replacement the client has closed again fails this publication on
	// its own, and that failure marks it gone in turn.
	return h, nil
}

// replace creates the producer that takes the place of one the client closed
// for good, and then closes the closed one once the sends in flight on it have
// finished, or once [Backend.retireBound] is up ([liveProducer.retire]).
//
// A backend that has closed meanwhile, or an entry whose last sink has gone,
// has nobody to hand the new producer to, so it is closed at once: teardown or
// releaseProducer has already closed the one the entry held.
//
// Its owner is the backend: [Backend.current] counts it in renewals, and
// teardown waits for it before the client is closed. A Close that returned
// first left it calling CreateProducer on a client the backend had closed, or
// creating a producer after Close had returned. The producer it retires is
// recorded in retiring while it waits and until its close has finished, so
// that teardown, or the last sink's Close on the topic, can close it and end
// the wait, and a sink's Flush can wait for what it still holds.
//
// A creation that fails once the backend is closing does not degrade its
// health: nothing will use the producer, and a closed backend's health is
// Closed.
func (b *Backend) replace(e *producerEntry, done chan struct{}) {
	defer b.renewals.Done()
	prod, err := b.cl.CreateProducer(b.producerOptions(e.name))
	b.mu.Lock()
	var (
		stale   pulsarapi.Producer
		retired *liveProducer
	)
	switch {
	case err != nil:
		e.refused = b.errs.Map(mq.OpOpen, e.local, "", err)
	case b.closed || e.refs == 0:
		stale, e.refused = prod, mq.ErrClosed
	default:
		retired = e.cur.Load()
		e.cur.Store(newLiveProducer(prod, roomFor(b.cfg)))
		e.refused = nil
		b.retiring[retired] = e
	}
	refused, closing := e.refused, b.closed
	e.renewing = nil
	close(done)
	b.mu.Unlock()
	if !closing && mq.CodeOf(refused) == mq.CodeUnavailable {
		b.degrade(refused)
	}
	// Outside the mutex, because closing a producer is a round trip: each
	// partition producer the client left open sends CLOSE_PRODUCER and fails
	// what it still holds.
	if retired != nil {
		retired.retire(b.retireBound())
		retired.close()
		b.mu.Lock()
		delete(b.retiring, retired)
		b.mu.Unlock()
	}
	if stale != nil {
		stale.Close()
	}
}

// retireBound is how long a replacement waits for the sends in flight on the
// producer it retires before it closes that producer: SendTimeout, by which
// every send the client still holds has its receipt or has timed out, so the
// close only answers what the client dropped; or OperationTimeout, the bound
// every close in this driver flushes for, when SendTimeout is disabled.
func (b *Backend) retireBound() time.Duration {
	if b.cfg.SendTimeout > 0 {
		return b.cfg.SendTimeout
	}
	return b.cfg.OperationTimeout
}

// releaseProducer drops one sink's reference and, when the last one goes,
// flushes the producer under ctx and at most OperationTimeout, and closes it,
// with every producer a replacement is still retiring from the same entry: no
// sink is left to wait for those, and the sink closing now may be waiting for
// its own publications on them.
//
// The producers stay in releasing until they are closed, because the backend's
// Close can run meanwhile: it used to find the producer gone from the cache,
// return, and close the client under this flush and close.
func (b *Backend) releaseProducer(ctx context.Context, name string) {
	b.mu.Lock()
	e := b.producers[name]
	if e == nil {
		b.mu.Unlock()
		return
	}
	e.refs--
	if e.refs > 0 {
		b.mu.Unlock()
		return
	}
	delete(b.producers, name)
	hs := append([]*liveProducer{e.cur.Load()}, b.retiringFrom(e)...)
	for _, h := range hs {
		b.releasing[h] = struct{}{}
	}
	b.mu.Unlock()
	// Outside the mutex: the flush and the close are round trips.
	b.flush(ctx, hs...)
	for _, h := range hs {
		h.close()
	}
	b.mu.Lock()
	for _, h := range hs {
		delete(b.releasing, h)
	}
	b.mu.Unlock()
}

// retiringFrom is the producers a replacement is retiring from e. The caller
// holds b.mu.
func (b *Backend) retiringFrom(e *producerEntry) []*liveProducer {
	var hs []*liveProducer
	for h, owner := range b.retiring {
		if owner == e {
			hs = append(hs, h)
		}
	}
	return hs
}

// flush hands the broker what the client still holds for hs, in its send
// queue and in each producer's batch, and waits for the answers, until ctx
// ends and for at most OperationTimeout across all of them. It is what a close
// does first.
//
// pulsar-client-go v0.21's Producer.Close fails only the messages waiting for
// their receipt (doClose, failPendingMessages). A message still queued, or in
// a batch the batching delay has not flushed yet, keeps its callback where the
// close never looks, so it never gets one. After the flush everything is either
// answered or waiting for its receipt, which the close fails as ambiguous.
//
// The library's flush of a partitioned producer stops at the first partition
// that fails, and a partition the client has closed for good fails at once,
// so the partitions after it are not flushed. Each producer's flush therefore
// also waits for every asynchronous publication handed to it to be answered
// ([liveProducer.settle]), which the batching delay sends on those partitions.
// What is still unanswered when the time is up is left to the close, which
// answers it as ambiguous ([liveProducer.close]).
//
// The flush is a call into the producer like a sink's Flush ([liveProducer.call]),
// because another goroutine can close the same producer meanwhile: teardown
// flushes a producer a replacement is retiring, and the replacement closes it
// once its wait is up. A producer whose close has begun is not flushed, and a
// close that begins during the flush ends it before it closes the producer.
func (b *Backend) flush(ctx context.Context, hs ...*liveProducer) {
	ctx, cancel := context.WithTimeout(ctx, b.cfg.OperationTimeout)
	defer cancel()
	for _, h := range hs {
		fctx, end, ok := h.call(ctx)
		if !ok {
			continue
		}
		_ = h.prod.FlushWithCtx(fctx)
		end()
		h.settle(ctx)
	}
}

// producerOptions is the pulsar-client-go producer configuration for one topic.
//
// DisableBlockIfQueueFull is always set: under Config.BlockIfQueueFull the
// driver waits for room itself ([room]), because v0.21's own wait is not safe
// to give up on.
func (b *Backend) producerOptions(topic string) pulsar.ProducerOptions {
	o := pulsar.ProducerOptions{
		Topic:                           topic,
		Name:                            b.cfg.ProducerName,
		Properties:                      b.cfg.ProducerProperties,
		SendTimeout:                     b.cfg.SendTimeout,
		DisableBlockIfQueueFull:         true,
		MaxPendingMessages:              b.cfg.MaxPendingMessages,
		DisableBatching:                 b.cfg.DisableBatching,
		BatchingMaxPublishDelay:         b.cfg.BatchingMaxPublishDelay,
		BatchingMaxMessages:             uint(b.cfg.BatchingMaxMessages),
		BatchingMaxSize:                 uint(b.cfg.BatchingMaxSize),
		PartitionsAutoDiscoveryInterval: b.cfg.AutoDiscoveryPeriod,
		CompressionType:                 b.cfg.Compression.Native(),
		HashingScheme:                   b.cfg.Hashing.Native(),
	}
	if b.cfg.SubscriptionType == SubscriptionKeyShared {
		// The KEY-BASED batcher, and this is a correctness requirement
		// rather than a tuning choice.
		//
		// Pulsar dispatches an ENTRY to one consumer, and with the
		// default batcher one entry holds whatever messages arrived
		// within BatchingMaxPublishDelay of each other — which is
		// several keys. A Key_Shared subscription would then have to send
		// an entry holding keys belonging to two different consumers to
		// one of them, and the per-key ordering this driver claims for
		// Key_Shared would be false for every key that shared an entry
		// with another. The key-based batcher puts one key in one entry,
		// which is what makes the claim true.
		o.BatcherBuilderType = pulsar.KeyBasedBatchBuilder
	}
	return o
}

// OpenSink opens a publication channel to one topic.
func (b *Backend) OpenSink(ctx context.Context, cfg mq.SinkConfig) (mq.Sink, error) {
	if err := b.CheckOpen(ctx); err != nil {
		return nil, err
	}
	topic, err := TopicOf(b.cfg, cfg.Topic)
	if err != nil {
		return nil, err
	}
	if cfg.Confirmation.Resolve() == mq.ConfirmDurable && !topic.Persistent() {
		// A non-persistent topic's send receipt is given by a broker
		// that has the message in memory and will never write it down.
		// The specification requires a publisher asking for a durable boundary to
		// fail at construction rather than be given a weaker one
		// silently.
		return nil, errNoDurableConfirm
	}
	if !cfg.Metadata.Valid() {
		return nil, errMetadataMode
	}
	mode := b.metadataMode(cfg.Metadata)
	env, err := driverkit.NewEnvelope(driverkit.EnvelopeConfig{Mode: mode, Limits: b.limit, Capabilities: b.caps})
	if err != nil {
		return nil, err
	}
	forced, err := driverkit.NewEnvelope(driverkit.EnvelopeConfig{
		Mode: mq.MetadataPortableEnvelope, Limits: b.limit, Capabilities: b.caps,
	})
	if err != nil {
		return nil, err
	}
	if b.cfg.EnsureTopology {
		if err := b.ensureTopic(ctx, topic); err != nil {
			return nil, err
		}
	}
	entry, err := b.producer(ctx, topic)
	if err != nil {
		return nil, err
	}
	s := &sink{
		b: b, entry: entry, topic: topic, name: topic.String(), iqTopic: cfg.Topic,
		meta: mode, env: env, forced: forced, receipts: cfg.Receipts,
		confirm:  cfg.Confirmation.Resolve(),
		props:    make(map[string]string, 8),
		stopping: make(chan struct{}),
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		b.releaseProducer(ctx, s.name)
		return nil, mq.ErrClosed
	}
	b.sinks[s] = struct{}{}
	if b.pingTopic == "" {
		b.pingTopic = s.name
	}
	b.mu.Unlock()
	return s, nil
}

// Admin returns the topology surface, which for Pulsar is its HTTP
// administrative API.
func (b *Backend) Admin() (mq.Admin, error) {
	if b.cfg.AdminURL == "" {
		return nil, errNoAdminURL
	}
	return &admin{b: b}, nil
}

// forget drops a closed child.
func (b *Backend) forget(src *source, snk *sink) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if src != nil {
		delete(b.srcs, src)
	}
	if snk != nil {
		delete(b.sinks, snk)
	}
}

// teardown is what NewBase calls on Close: close every source, stop every sink,
// flush and close every cached producer, every producer a replacement is
// retiring and every producer the last sink's Close on a topic is closing, wait
// for the sinks' callbacks and for any producer replacement under way, and then
// the client.
//
// The children are collected under the mutex and closed outside it, because a
// source's Close gives back what it still holds and that is a round trip to the
// broker — holding the backend's mutex across it would make a slow broker block
// every other open and close on the backend.
func (b *Backend) teardown() error {
	b.mu.Lock()
	b.closed = true
	close(b.closing)
	srcs := make([]*source, 0, len(b.srcs))
	for s := range b.srcs {
		srcs = append(srcs, s)
	}
	sinks := make([]*sink, 0, len(b.sinks))
	for s := range b.sinks {
		sinks = append(sinks, s)
	}
	prods := make([]*liveProducer, 0, len(b.producers)+len(b.retiring)+len(b.releasing))
	for _, e := range b.producers {
		prods = append(prods, e.cur.Load())
	}
	// A producer a replacement is retiring waits for the sends in flight on
	// it for up to SendTimeout, or OperationTimeout with SendTimeout
	// disabled ([Backend.retireBound]). Closing it here fails them,
	// ambiguously, as closing a cached producer fails its own, which ends the
	// replacement's wait at once. The replacement's own close of it
	// afterwards waits for this one.
	for h := range b.retiring {
		prods = append(prods, h)
	}
	// A producer the last sink's Close on its topic is flushing or closing
	// has left the cache, and its close may still be on its way: closing it
	// here too waits for that close ([liveProducer.close]), so the client is
	// not closed under it.
	for h := range b.releasing {
		if _, retiring := b.retiring[h]; !retiring {
			prods = append(prods, h)
		}
	}
	b.srcs, b.sinks = map[*source]struct{}{}, map[*sink]struct{}{}
	b.producers = map[string]*producerEntry{}
	b.mu.Unlock()

	var first error
	for _, s := range srcs {
		if err := s.Close(); err != nil && first == nil {
			first = err
		}
	}
	// The sinks stop admitting first, and every publication they admitted is
	// waited for until it has returned from SendAsync; the producers are
	// flushed and closed next, and only then does anything wait for the
	// asynchronous publications' callbacks. Waiting for the callbacks before
	// the close waited for every receipt, for ever with SendTimeout
	// disabled, because only the close fails what never gets one; closing
	// before the flush lost the callbacks of what the client was still
	// batching ([Backend.flush]); and a flush and a close with a SendAsync
	// still on its way in either dropped that publication's callback or
	// panicked it on the producer's closed queue ([sink.handing]). Each
	// producer's close ends the synchronous Sends and the Flushes still
	// inside it first, for the same reason, and answers what it dropped
	// ([liveProducer.close]).
	for _, s := range sinks {
		s.stop()
	}
	for _, s := range sinks {
		s.handing.Wait()
	}
	b.flush(context.Background(), prods...)
	for _, h := range prods {
		h.close()
	}
	// Every sink, including one whose own Close got to it first, so that no
	// callback runs after Close has returned.
	for _, s := range sinks {
		s.inflight.Wait()
	}
	// A producer replacement under way is either inside CreateProducer, which
	// takes no context and is bounded by OperationTimeout, or waiting for the
	// sends on the producer it retired, which the loop above has just failed.
	// It has to end before the client is closed under it, and it closes what
	// it created, because the backend is closed. No new one can start, and
	// none can retire a producer after the snapshot above: both happen only
	// under mu while closed is false. A first creation an open gave up on
	// ([Backend.create]) closes what it created too, but it is waited for no
	// longer than OperationTimeout.
	b.renewals.Wait()
	first = errors.Join(first, b.awaitCreations())
	// The administrative transport is this backend's own (newAdminClient),
	// so the connections it pooled are this backend's to release. A request
	// still in flight releases its own on the way out (admin.do,
	// ).
	b.http.CloseIdleConnections()
	b.health.Close()
	return first
}

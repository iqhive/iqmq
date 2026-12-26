package rabbitmq

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/internal/rabbit"
	"github.com/iqhive/iqmq/internal/rabbit/confirm"
	"github.com/iqhive/iqmq/internal/rabbit/delay"
	"github.com/iqhive/iqmq/internal/rabbit/protocol"
)

// The compile-time proof of what this backend is. Asserting it here makes a
// change to any of these a build failure rather than a surface that quietly
// stops being offered.
//
// The absences are as deliberate as the presences. There is no
// [mq.BatchSink]: AMQP 0-9-1 has no batch frame, so a batch is N publishes on
// one channel and the core's own loop runs them. Each is a
// synchronous Publish that waits for its own confirm, so a batch costs one
// round trip per message under every confirm strategy (see the
// FeatureBatchPublish note in capabilities.go), and no batch on this protocol
// can be atomic. There is no [mq.BatchSettler]:
// `basic.ack{multiple=true}` settles every delivery up to a tag, which is safe
// only when deliveries are settled in the order they arrived, and the specification asks
// for "individual acks unless cumulative proven safe". And there is no
// [mq.DeadlineExtender]: a delivery's lease on this broker is the channel's
// lifetime, so there is nothing to extend and nothing to expire.
var (
	_ mq.Backend        = (*Backend)(nil)
	_ mq.HealthReporter = (*Backend)(nil)
	_ mq.AdminBackend   = (*Backend)(nil)
)

// Backend is the RabbitMQ [mq.Backend].
//
// It owns one connection, the topology ledger, the capability table, the error
// mapping, the health state machine and the dial loop, and it hands out one
// AMQP CHANNEL per sink and per source. The channel-per-handle shape is the
// one decision here that everything else follows from:
//
//   - A channel in confirm mode has ONE delivery-tag sequence, so two
//     publishers sharing a channel would share a confirm window and a
//     `basic.return` would be attributable to either. One channel per sink
//     makes each publisher's confirms its own.
//   - `basic.qos` is per channel, so two consumers sharing one would share a
//     prefetch, and a delivery tag from one would be settleable by the other.
//   - A CHANNEL EXCEPTION closes the channel. Anything sharing it fails too,
//     and on a confirm channel every publication whose confirm had not
//     arrived becomes ambiguous. Isolating the blast radius to one handle is
//     what keeps one malformed publication from failing another publisher's
//     in-flight messages.
//
// The cost is a channel per handle, which is a small integer to the broker and
// no socket at all: AMQP multiplexes every channel over one connection.
type Backend struct {
	*driverkit.BaseBackend
	cfg   Config
	errs  *driverkit.ErrorMapper
	proto protocol.Protocol
	caps  mq.Capabilities
	// fx is what the broker said plus what the configuration decided, and it
	// is written ONLY by [Backend.readFacts] and [Backend.probe], both of
	// which run on the opening goroutine before any handle exists. It is
	// immutable from then on, which is what makes it safe to read from every
	// handle with no lock -- `source.admit` reads `fx.quorum` per delivery.
	// A write to it after open is a data race and, for `fx.delayKind`, a
	// silent change of what this client does.
	fx    facts
	clock mq.Clock
	topo  *topology
	dial  client.Dialer

	// declTurn is the turn to declare a delay queue: a delayed nack holds it
	// for its declaration, so the delay queues are declared one at a time, on
	// declCh. declCh is the channel they are declared on, opened on declConn
	// when a delayed nack first needs it and again after a refusal closed it
	// or the connection was replaced; both are guarded by the turn. See
	// [settler.ensureDelay].
	declTurn turn
	declCh   client.Channel
	declConn client.Conn

	// health is held separately from the base's copy so that the dial loop
	// can drive it before the base exists: a first dial that fails has to
	// report Degraded and there is no base yet.
	health *driverkit.Health
	// rc is the dial loop. See reconnect.go for what its Dial
	// closure does and why the driver rather than the client library owns
	// it.
	rc *driverkit.Reconnector
	// openRefused ends Open's dial loop on a refusal no retry changes
	// ([refusedForGood]), and openFailed is the last other dial failure, for
	// Open to report when its context ends first. Both are written only
	// during the first Connect, which runs Dial on Open's own goroutine, and
	// openRefused is cleared before the supervisor starts, so the
	// supervisor's redials, which keep trying a broker an operator is fixing,
	// never see it.
	openRefused context.CancelCauseFunc
	openFailed  error

	// connMu guards the connection pointer and gone, and is a read-write lock
	// because every publication and every settlement reads it and only a
	// reconnection writes it.
	connMu sync.RWMutex
	cn     client.Conn
	// lost and blocks are cn's close and `connection.blocked` listeners,
	// which [Backend.redial] registers as it installs cn and before anything
	// is published on it, and the supervision loop reads once the dial loop
	// has returned (see [Backend.watched]). Guarded by connMu, with cn.
	lost   chan *amqp.Error
	blocks chan amqp.Blocking
	// gone is why no connection will be installed again, once none will be:
	// the dial loop stopped at Config.MaxReconnects. It is nil until then,
	// and it is what tells "a connection is coming" from "nothing is coming"
	// while cn is nil. Guarded by connMu, and never cleared.
	gone error
	// lent is the connection the caller lent this client under
	// [driverkit.ClientBorrowed], which this driver never closes, or nil.
	// Ownership is per connection: once the lent one dies, the dial loop's
	// replacements are the driver's own and the driver closes them. It is
	// written once, by the first dial, which [Backend.start] runs before any
	// goroutine reads it; lending says the first dial's connection is lent.
	lent    client.Conn
	lending bool

	// blocked is `connection.blocked`: RabbitMQ telling a publisher that the
	// broker is under resource pressure and has stopped reading from this
	// connection (NotifyBlocked). It is an atomic rather than a
	// channel because every publication reads it and nothing waits on it:
	// the TCP back-pressure is what actually stops the publisher, and this
	// is what lets the driver report WHY through health and hooks instead of
	// leaving a caller with an unexplained stall.
	blocked atomic.Bool
	// blockMu orders every change of `blocked`, and of the health state it
	// drives, and guards blockGen, which counts those changes and the
	// connections they belong to. Two goroutines change it: the supervision
	// loop, from the broker's notifications, and a closer whose round trip
	// has shown the broker reading again ([Backend.readAgain]).
	blockMu  sync.Mutex
	blockGen uint64
	// blockErr is the alarm's error while the connection is blocked, and nil
	// otherwise; reading is closed when the driver reads the connection as
	// unblocked again, and nil while it does not read it as blocked. Both
	// change with `blocked`, in [Backend.setBlockedLocked].
	blockErr error
	reading  chan struct{}
	// halted is the other edge: it is closed once the driver reads the
	// connection as blocked, and replaced by an open one when it reads it as
	// unblocked again. A delayed nack waiting for a turn gives up on it
	// ([Backend.takeOrRefuse]).
	halted chan struct{}
	// asked is the blockGen of the alarm [Backend.untilRead] has a round trip
	// waiting for the end of.
	asked uint64
	// restoring says the dial loop is restoring the client on the current
	// connection ([Backend.redial]). The health state is the dial loop's
	// then, so an alarm heard meanwhile changes `blocked` and reaches the
	// hook, and [Backend.repair] reports it once the dial loop has reported
	// the client restored.
	restoring bool
	// closersDone is set, under blockMu, once the teardown has begun to wait
	// for the closers, after which a close is made in place: a WaitGroup may
	// not gain a goroutine while it is being waited for.
	closersDone bool
	// blockEvents are the alarm events not yet reported to the OnReconnect
	// hook, in the order the state changed, and reportingBlock says a
	// goroutine is reporting them (see [Backend.reportBlockEvents]).
	blockEvents    []error
	reportingBlock bool
	// closers are the goroutines closing the channels of handles closed
	// while the connection was blocked (see [Backend.dropChannel]), and of
	// consumers the broker cancelled ([source.retire]), and subscribing
	// a consumer again on a new channel ([source.repairAside]).
	// The teardown waits for them after the connection's close, which ends
	// any that is still waiting for the broker.
	closers sync.WaitGroup

	// staleCloses counts the channel-close notifications a sink's loop read
	// for a channel that had already been replaced. See [sink.gen] for what
	// makes them ordinary rather than exceptional: every reconnection
	// produces one per publisher, because the supervision loop detaches the
	// sinks itself before it redials.
	//
	// Nothing in the driver reads it; it is what makes the reordering
	// observable to a test, which otherwise has to wait for the absence of a
	// symptom and cannot tell a fix from a race it happened to win.
	staleCloses atomic.Uint64
	// staleConfirms counts the publisher confirms a sink's loop read for a
	// channel that had already been replaced, and dropped: such a confirm
	// names a tag in the OLD channel's sequence, and applying it to the new
	// tracker would resolve a different publication. It exists for
	// staleCloses' reason -- a test cannot otherwise tell a dropped confirm
	// from one that has not arrived yet.
	staleConfirms atomic.Uint64

	// channelRepairs counts the channel exceptions a handle answered ITSELF:
	// its loop read the channel's close notification, found the loss
	// unclaimed, and attached a replacement without the dial loop. It is the
	// repair route, and nothing in the driver reads it.
	//
	// declinedCloses is the other side: a close notification whose loss
	// somebody else had already claimed -- the supervision loop before a
	// redial, or Close. Both exist for `staleCloses`' reason. "The repair
	// happened once" and "the repair did NOT happen" are otherwise both
	// invisible: a test can see the channel that is there afterwards, and not
	// how many attaches made it, nor whether a loop that should have declined
	// had even run.
	channelRepairs atomic.Uint64
	declinedCloses atomic.Uint64

	// absences counts the publishers that wait for their exchange ([absence]),
	// so that a client with thousands of publishers does not look through them
	// for one each time it opens another.
	absences atomic.Int32

	// movesAbandoned is [Backend.MovesAbandoned], and movesRepeated
	// [Backend.MovesRepeated].
	movesAbandoned atomic.Uint64
	movesRepeated  atomic.Uint64

	// mu guards the open children and the closed flag. A backend closes what
	// it opened, which is the obligation and the reason a parked Fetch is
	// woken rather than left holding a goroutine after Close.
	mu     sync.Mutex
	sinks  map[*sink]struct{}
	srcs   map[*source]struct{}
	closed bool

	// ctx bounds every background goroutine this backend starts, and cancel
	// is what Close uses to stop them. A goroutine that outlived its backend
	// would be a leak goleak reports and a caller cannot reclaim.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	// loops bounds what restores the client, which stopLoops ends: the
	// supervision loop, the dial loop and a handle's repair of its channel.
	// It is ctx's child, so the teardown ends it too, and [Backend.BeginClose]
	// ends it on its own, which leaves the handles their graceful close on a
	// connection the broker reads while nothing reconnects (see
	// [Backend.closing]).
	loops     context.Context
	stopLoops context.CancelFunc
	// closeBy is when the closes of the consumers stop waiting for the moves of
	// undecodable messages ([source.awaitMoves]), and nil until
	// [Backend.BeginClose].
	closeBy atomic.Pointer[time.Time]

	// seq numbers the consumer tags and the confirm correlation tokens, so
	// that two sinks of one client cannot collide.
	seq atomic.Uint64

	// rq is the direct reply-to endpoint, built on the first request. Most
	// clients never make one, and a consumer on `amq.rabbitmq.reply-to` that
	// nobody uses is a consumer in every broker's management view for no
	// reason.
	rqOnce sync.Once
	rq     *requester

	// replySinks are the publishers every reply address shares, one per
	// [replyShare], guarded by replySinksMu, which is never held across I/O.
	// replyMu is held while one is opened, so that two first replies open
	// one (see [Backend.replySink]).
	replyMu      sync.Mutex
	replySinksMu sync.Mutex
	replySinks   map[replyShare]*sink
}

// newBackend builds the backend's constant parts. The connection is not made
// here: [Backend.start] dials, because a dial is I/O and everything above it
// has to be constructible without one.
func newBackend(cfg Config) (*Backend, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	proto, err := protocol.New(protocol.AMQP091)
	if err != nil {
		return nil, err
	}
	b := &Backend{
		cfg:   cfg.resolve(),
		errs:  newErrorMapper(),
		proto: proto,
		clock: cfg.Clock,
		topo:  newTopology(),
		dial:  client.Real{},
		sinks: map[*sink]struct{}{},
		srcs:  map[*source]struct{}{},

		declTurn: newTurn(),
		halted:   make(chan struct{}),
	}
	if b.clock == nil {
		b.clock = wallClock{}
	}
	// No onChange: the dial loop reports every dial to OnReconnect itself,
	// and `connection.blocked` is reported by [Backend.reportBlocked].
	b.health = driverkit.NewHealth(nil)
	b.ctx, b.cancel = context.WithCancel(context.Background())
	b.loops, b.stopLoops = context.WithCancel(b.ctx)
	return b, nil
}

// reportBlocked tells the caller's OnReconnect hook that the broker has
// blocked this connection, with the broker's reason in err, or unblocked it,
// with a nil err.
//
// The specification asks for a driver's background failures to surface
// through hooks and health rather than only in logs, and `mq.Hooks` has no
// health-transition point, so `connection.blocked` goes through
// OnReconnect's event, the nearest thing the hook set has. The dials are the
// dial loop's to report, one event each ([driverkit.Reconnector.Connect]),
// and nothing else is. Every health transition used to be forwarded here as
// well, so each failed dial reached the hook three times: the Connecting
// before it, with a nil error the event's contract reads as "the connection
// was re-established", the dial, and the Degraded after it with the same
// error again (TestEachDialReachesTheReconnectHookOnce). The Attempt is zero,
// which the specification makes "the driver did not say": this is not a dial.
func (b *Backend) reportBlocked(err error) {
	if b.cfg.Hooks.OnReconnect == nil {
		return
	}
	b.cfg.Hooks.OnReconnect(b.ctx, mq.ReconnectEvent{Driver: DriverName, Err: err})
}

// conn is the current connection. It is nil while a reconnection is in
// flight, and every caller has to cope with that rather than assume.
func (b *Backend) conn() client.Conn {
	b.connMu.RLock()
	defer b.connMu.RUnlock()
	return b.cn
}

// reconnectPending reports that the dial loop is on its way with a connection
// and will re-attach every handle when it arrives.
//
// It is the predicate that tells "a channel is coming for this handle" from
// "nothing is coming", which is the difference between a refusal a caller
// should retry and one it should answer by opening a new handle. It is LIVE
// state on purpose, and it is the union of two windows because
// `FuzzRabbitTagSettlement` found each of them in turn:
//
//   - NO USABLE CONNECTION. Either there is none, or the one there is has
//     closed and the supervision loop has not yet reacted. The reporter is
//     still Ready in that second window -- `closeconn` then `publish`, which
//     the fuzzer minimised to in three steps.
//   - A RECONNECTION IN FLIGHT. `redial` installs the new connection, replays
//     the topology and only then re-attaches the handles, so between the
//     install and the re-attach the connection is open and the handle is
//     still detached. The reporter is what knows: `Reconnector.Connect`
//     reports Ready only after the re-attach, which is what
//     `Health.Ready meaning what it says` in reconnect.go's step 4 is about.
//     The fuzzer reached it with two `closeconn`s in a row.
//
// What it replaced was a STICKY record of "the repair failed", which two
// separate races made say the opposite of the truth. Nothing here is stored,
// so nothing can be stale.
//
// It is false once the dial loop has given up ([Backend.gone]), whatever the
// two windows say: no connection is coming then. Answering true kept every
// publication refused as retryable for ever, and a caller that retries a
// retryable refusal spun. That record cannot go stale, because nothing
// restarts a dial loop that has stopped.
//
// A Degraded that `connection.blocked` reported is not a reconnection either:
// the connection is up and nothing is attaching anything. Reading it as one
// made a publisher whose re-attach the broker refused answer "the driver is
// attaching another", retryable, for as long as an alarm lasted
// (TestARefusedPublisherIsNotRetryableUnderConnectionBlocked). The reporter's
// error says which it is, and the supervision loop, which is the only thing
// that reports either, handles a lost connection and a blocked one one at a
// time, so a reconnection's Degraded always replaces the alarm's.
func (b *Backend) reconnectPending() bool {
	if b.lostForGood() != nil {
		return false
	}
	cn := b.conn()
	if cn == nil || cn.IsClosed() {
		return true
	}
	snap := b.health.Snapshot()
	if snap.State == mq.HealthReady {
		return false
	}
	var blk *blockedError
	return !errors.As(snap.Err, &blk)
}

// outage reports that the dial loop is replacing the connection: before, read
// ahead of an operation that then failed, or the current connection is missing
// or closed, and the loop has not given up.
func (b *Backend) outage(before client.Conn) bool {
	if b.lostForGood() != nil {
		return false
	}
	now := b.conn()
	return before == nil || before.IsClosed() || now == nil || now.IsClosed()
}

// closing reports that the client has begun to close ([Backend.BeginClose] or
// the teardown): nothing reconnects, re-attaches or repairs a channel from
// then on, so an operation that needs one is answered ErrClosed at once.
func (b *Backend) closing() bool { return b.loops.Err() != nil }

// lostForGood is why no connection will be installed again, or nil while the
// dial loop may still install one.
func (b *Backend) lostForGood() error {
	b.connMu.RLock()
	defer b.connMu.RUnlock()
	return b.gone
}

// noConnection is the refusal for an operation that needs a connection while
// there is none: retryable while the dial loop may still make one, and not
// once it has given up.
//
// A backend that has begun to close is answered ErrClosed: nothing dials again
// once [Backend.BeginClose] or the teardown has stopped the loops, and a
// handle's operation can still start until its own close.
func (b *Backend) noConnection() error {
	if b.closing() {
		return mq.ErrClosed
	}
	gone := b.lostForGood()
	if gone == nil {
		return errReconnecting
	}
	return &mq.OpError{
		Driver: DriverName, Operation: mq.OpOpen,
		Code: mq.CodeUnavailable, Retryable: false, Err: gone,
	}
}

// channelOnWithin opens a channel on cn, which the caller read with
// [Backend.conn], with a bound on how long the broker may take to answer.
//
// It is the one place a handle or an entry point opens a channel, so that
// "there is no connection right now" has one answer: CodeUnavailable with
// Retryable set, which is what a reconnection in flight is. A caller that
// waited here instead would hold a goroutine for the whole outage. The caller
// passes the connection because a handle's attach records it, so that a later
// attach can tell a live channel on the current connection -- which it must
// leave alone -- from one left behind on a connection that has since been
// replaced.
//
// Ping, every Admin call, a consumer's open, the delayed-message probe and
// the reply endpoint's start used to open theirs with no bound, and each
// waited for the broker past its caller's context
// (TestEntryPointsHonourTheirContextAtChannelOpen), and so did the topology
// replay, which held the dial loop
// (TestTheTopologyReplayHonoursDialTimeoutAtChannelOpen).
//
// `channel.open` is a round trip and the library's `Channel()` is synchronous
// with no deadline of its own, so a broker that holds the TCP connection open
// and then stops answering parks the caller for ever. **That park is not
// confined to the goroutine doing the waiting**, which is the reason this
// exists: every attach path holds its handle's `attachMu` across this call,
// and that handle's own loop needs the same mutex to report a channel it has
// just lost -- so the loop blocks, `wg.Wait()` in Close blocks on the loop,
// and Close never returns. CI found exactly that cycle, four-way, on
// `TestRedialDoesNotAttachASinkTheCoreIsClosing` in
// `drivers/rabbitmq/b18race_test.go`: that test's gate holds a redial's
// attach inside this very call, so the `attachMu` it holds is the one the
// sink's own loop then needs to report its lost channel. A real broker slow
// to open a channel produces the same stall, so it is a product hazard and
// not a test artefact.
//
// The bound is Config.DialTimeout rather than a new knob: that field already
// means "how long the broker may take over a connection-establishment round
// trip", and `channel.open` is one. The caller's context wins when it expires
// first, which is what makes a closing handle's bounded context the shorter
// bound on this path.
//
// A late channel is CLOSED rather than leaked. `Channel()` cannot be
// cancelled, so the goroutine stays until the library answers; whatever it
// hands back after the bound has expired belongs to nobody, and an orphaned
// channel on a live connection is the exact hazard the specification is about.
// The buffered send means that goroutine never blocks on a receiver that has
// gone.
func (b *Backend) channelOnWithin(ctx context.Context, cn client.Conn) (client.Channel, error) {
	if cn == nil {
		return nil, b.noConnection()
	}
	type opened struct {
		ch  client.Channel
		err error
	}
	done := make(chan opened, 1)
	go func() {
		ch, err := cn.Channel()
		done <- opened{ch: ch, err: err}
	}()
	discardLate := func() {
		go func() {
			if o := <-done; o.ch != nil {
				_ = o.ch.Close()
			}
		}()
	}
	t := b.clock.NewTimer(b.cfg.DialTimeout)
	defer t.Stop()
	select {
	case o := <-done:
		if o.err != nil {
			return nil, b.errs.Map(mq.OpOpen, "", "", o.err)
		}
		return o.ch, nil
	case <-ctx.Done():
		discardLate()
		return nil, b.errs.Map(mq.OpOpen, "", "", ctx.Err())
	case <-t.C():
		discardLate()
		return nil, errChannelOpenTimeout
	}
}

// Info describes the driver and the library behind it. Every field the
// driver does not know is empty, which the specification makes "the driver did not say"
// rather than a claim.
func (b *Backend) info() mq.DriverInfo {
	return mq.DriverInfo{
		Name:          DriverName,
		Profile:       "amqp091",
		DriverVersion: Version,
		ClientName:    ClientModule,
		ClientVersion: ClientVersion,
		BrokerVersion: b.fx.version.String(),
	}
}

// Facts is what the connected broker and this client's configuration said,
// which is what every conditional capability claim is read off.
//
// It is exported because a claim that cannot be checked against its own
// evidence is a claim on trust: TestCapabilityClaimsFollowTheFacts reads this
// and the capability table together, and a driver page that says "the attempt
// count needs a quorum queue" has somewhere to point.
func (b *Backend) Facts() string {
	var sb []byte
	sb = append(sb, "version="...)
	sb = append(sb, b.fx.version.String()...)
	sb = append(sb, " quorum="...)
	sb = strconv.AppendBool(sb, b.fx.quorum)
	sb = append(sb, " declare="...)
	sb = strconv.AppendBool(sb, b.fx.declare)
	sb = append(sb, " deadletter="...)
	sb = strconv.AppendBool(sb, b.fx.deadLetter)
	sb = append(sb, " delayplugin="...)
	sb = strconv.AppendBool(sb, b.fx.delayPlugin)
	sb = append(sb, " delaykind="...)
	sb = append(sb, b.fx.delayKind.Resolve().String()...)
	sb = append(sb, " maxpriority="...)
	sb = strconv.AppendUint(sb, uint64(b.fx.maxPriority), 10)
	sb = append(sb, " keyasroutingkey="...)
	sb = strconv.AppendBool(sb, b.fx.keyAsRoutingKey)
	sb = append(sb, " mandatory="...)
	sb = strconv.AppendBool(sb, b.fx.mandatory)
	sb = append(sb, " frameMax="...)
	sb = strconv.AppendInt(sb, int64(b.fx.frameMax), 10)
	return string(sb)
}

// Blocked reports whether the broker has told this connection to stop
// publishing (`connection.blocked`).
//
// It is exported because it is the only explanation a stalled publisher has.
// RabbitMQ under a memory or disk alarm stops READING from a publishing
// connection, so a publication waits until the alarm clears or its context
// ends; without this a caller sees a slow Publish and nothing else. The
// specification asks for that to surface, and the hook fires on the transition.
func (b *Backend) Blocked() bool { return b.blocked.Load() }

// MovesAbandoned is how many deliveries this client could not decode and
// rejected, because the broker refused to let it move them to the back of their
// queue either.
//
// Such a delivery goes to the queue's dead-letter route if an operator gave it
// one and is dropped if not, and nothing else reports it: the caller never saw
// the delivery. The broker has refused that delivery's own copy 20 times, over
// about a second, as it does while the queue is full. A client whose user may
// not publish to the default exchange has one delivery refused 20 times, and
// each later one once, until a move succeeds.
//
// So a permissions change or an auth backend failure that lasts longer than
// about a second can make a consumer reject every undecodable message it holds
// or receives until it ends, and a queue with no dead-letter route loses them.
// With [Config.DeadLetter] on nothing is moved, this stays zero, and they are in
// the dead-letter queue.
func (b *Backend) MovesAbandoned() uint64 { return b.movesAbandoned.Load() }

// MovesRepeated is how many deliveries this client could not decode of messages
// that had been moved to the back of their queue before, by this client or by
// another consumer.
//
// Such a message goes round its queue until a dead-letter route, an operator or
// a consumer that can decode it takes it, and it waits longer before each move,
// up to 5 seconds. So a count that goes on rising says that there is one, and
// nothing else does. With [Config.DeadLetter] on nothing is moved and this stays
// zero.
func (b *Backend) MovesRepeated() uint64 { return b.movesRepeated.Load() }

// Ping is the liveness check it consumes no message and creates no
// topology.
//
// It opens a channel and closes it, which is one round trip to the broker and
// the cheapest thing AMQP 0-9-1 offers that proves the connection is alive
// end to end. The obvious alternative -- reading `conn.IsClosed()` -- proves
// only that the library has not noticed a failure yet, which is exactly the
// case a liveness check exists to catch.
func (b *Backend) Ping(ctx context.Context) error {
	if err := b.CheckOpen(ctx); err != nil {
		return err
	}
	ch, err := b.channelOnWithin(ctx, b.conn())
	if err != nil {
		return err
	}
	if err := ch.Close(); err != nil {
		return b.errs.MapNet(mq.OpOpen, "", "", err, false)
	}
	return nil
}

// Native returns the library's own connection, for a caller that needs the
// escape hatch.
//
// It also carries this driver's native request/reply: the backend implements
// [reqreply.NativeRequester] through direct reply-to, and `reqreply.New` finds
// it by type-asserting exactly this value.
func (b *Backend) Native() any { return b }

// Conn returns the current AMQP connection, or nil while a reconnection is in
// flight. It is this driver's typed escape hatch.
func (b *Backend) Conn() client.Conn { return b.conn() }

// OpenSink opens a publication channel to one topic.
func (b *Backend) OpenSink(ctx context.Context, cfg mq.SinkConfig) (mq.Sink, error) {
	if err := b.CheckOpen(ctx); err != nil {
		return nil, err
	}
	if IsReplyAddress(cfg.Topic) {
		// A direct reply-to address is not a topic: it is a routing key the
		// broker minted, on the default exchange, under the reserved "amq."
		// prefix that `internal/rabbit` will not derive a name from. A
		// responder reaches it by publishing to
		// `Delivery.Properties.ReplyTo`, so the sink has to accept it --
		// this is the one place a topic bypasses the naming layer, and
		// `IsReplyAddress` is where it is documented. Every reply address
		// shares one channel ([Backend.openReplyPublisher]).
		return b.openReplyPublisher(ctx, cfg)
	}
	names, err := b.names(cfg.Topic, "")
	if err != nil {
		return nil, err
	}
	mode := cfg.Confirmation.Resolve()
	if mode == mq.ConfirmDurable && !b.fx.quorum {
		// The specification: a publisher asking for a durable boundary fails at
		// construction on a profile that cannot define one. A classic
		// non-durable queue returns a confirm once the broker holds the
		// message in memory, which is not a durable boundary, and this
		// driver will not pretend otherwise.
		return nil, b.errs.Map(mq.OpOpen, cfg.Topic, "", errNoDurableBoundary)
	}
	s, err := b.newSink(ctx, cfg, names, mode)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		_ = s.Close()
		return nil, mq.ErrClosed
	}
	b.sinks[s] = struct{}{}
	b.mu.Unlock()
	return s, nil
}

// OpenSource opens a consumer on a subscription's queue.
func (b *Backend) OpenSource(ctx context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	if err := b.CheckOpen(ctx); err != nil {
		return nil, err
	}
	if cfg.Prefetch <= 0 {
		return nil, errUnresolvedPrefetch
	}
	switch cfg.Start.Resolve().Kind() {
	case mq.StartKindTime, mq.StartKindSequence:
		// A queue has no history and no position: a message that has not
		// been settled is at the head and one that has is gone. So there is
		// nothing to seek to, and refusing at open is what makes the
		// capability table's Unsupported provable -- a driver that accepted
		// the position and ignored it would leave a caller planning on a
		// replay that silently never happens.
		return nil, b.errs.Map(mq.OpOpen, cfg.Topic, cfg.Subscription, errNoSeek)
	case mq.StartKindUnset, mq.StartKindLatest, mq.StartKindEarliest:
		// Both resolve to the same place, because a queue has only one: the
		// head. A consumer that opens after a publication receives it, and
		// one that opens before receives it too.
	}
	names, err := b.names(cfg.Topic, cfg.Subscription)
	if err != nil {
		return nil, err
	}
	src, err := b.newSource(ctx, cfg, names)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		_ = src.Close()
		return nil, mq.ErrClosed
	}
	b.srcs[src] = struct{}{}
	b.mu.Unlock()
	return src, nil
}

// names derives the topology one topic and one subscription map to.
//
// A wildcard topic is accepted for a SUBSCRIPTION and refused for a
// publication, which is `internal/rabbit`'s asymmetry: a topic is its own
// routing key, so a wildcard in one would bind a queue to other topics'
// traffic, while a wildcard subscription is a legitimate binding key.
func (b *Backend) names(topic, sub string) (rabbit.Names, error) {
	if rabbit.HasWildcard(topic) {
		// A pattern is refused as UNSUPPORTED and not as an invalid
		// argument, because it is a thing this driver cannot do rather than
		// a thing the caller got wrong: a topic maps to its own exchange, so
		// a pattern over topic names would have to span exchanges. The
		// capability table says FeatureWildcardSubscribe is unsupported and
		// this is the refusal that proves it.
		return rabbit.Names{}, b.errs.Map(mq.OpOpen, topic, sub, errNoWildcards)
	}
	n, err := rabbit.Derive(rabbit.Config{
		Prefix:          b.cfg.Prefix,
		Topic:           topic,
		Subscription:    sub,
		KeyAsRoutingKey: b.cfg.KeyAsRoutingKey,
		DeadLetterTopic: b.cfg.DeadLetterTopic,
	})
	if err != nil {
		return rabbit.Names{}, b.errs.Map(mq.OpOpen, topic, sub, err)
	}
	n.DelayExchange += delayedTypeSuffix
	if err := b.checkDelayExchange(n.DelayExchange); err != nil {
		return rabbit.Names{}, b.errs.Map(mq.OpOpen, topic, sub, err)
	}
	return n, nil
}

// checkDelayExchange refuses a delayed exchange's name the broker would
// refuse, on the plugin arm, which is the only one that declares it or parks
// in it. Checked for every handle, the longer name took 7 bytes off every
// topic's limit, and a topic whose exchange name, prefix included, was 241 to
// 247 bytes long no longer opened at all
// (TestALongTopicOpensOffThePluginArm). The arm is what counts
// ([pluginArm]), and not the plugin's presence, which a client on the
// ttldlx arm may have found as well.
func (b *Backend) checkDelayExchange(name string) error {
	if !pluginArm(b.fx) {
		return nil
	}
	return rabbit.CheckName(name)
}

// forget drops a closed child.
func (b *Backend) forget(s *sink, src *source) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if s != nil {
		delete(b.sinks, s)
	}
	if src != nil {
		delete(b.srcs, src)
	}
}

// children is a snapshot of the open handles, taken under the lock and used
// outside it.
//
// Every caller of this function then calls back into a sink or a source, and
// doing that under b.mu would be a lock inversion: a sink's own close takes
// b.mu through forget. The specification lost the Kafka driver's first test to the same
// shape through `BaseBackend.Close`, and this is the
// driver-side half of that repair.
func (b *Backend) children() (sinks []*sink, srcs []*source) {
	b.mu.Lock()
	defer b.mu.Unlock()
	sinks = make([]*sink, 0, len(b.sinks))
	for s := range b.sinks {
		sinks = append(sinks, s)
	}
	srcs = make([]*source, 0, len(b.srcs))
	for s := range b.srcs {
		srcs = append(srcs, s)
	}
	return sinks, srcs
}

var _ mq.ClosingBackend = (*Backend)(nil)

// BeginClose is the client telling the backend that it is closing
// (mq.ClosingBackend). Client.Close calls it first, before it closes any
// publisher or consumer, and their closes and Backend.Close follow it.
// Client.Shutdown calls it once every handle's own shutdown has returned and
// the publishers have shut down, and only Backend.Close follows it there.
// Behind a consumer still draining under a longer bound another caller gave
// its shutdown, Client.Shutdown keeps the publishers open for that drain,
// shuts them down once the drain has ended, is stuck or has been cut short by
// a Close, and calls BeginClose only then. A handle whose close another caller
// began, a prompt Close or a publisher's Shutdown under a longer bound, may
// still reach its source or sink after it. So may a handle whose driver was
// still closing its source or sink when its shutdown's bound passed.
//
// An iqmq root older than v1.1.2 never calls it. It may run while handles are
// still publishing and settling, and nothing reconnects after it.
//
// While the broker has blocked the connection, a publication whose write began
// before the driver heard can be parked inside a full socket. It holds the
// client library's connection-wide write lock, and only the broker reading
// again or the connection closing ends it. A publisher's Close waits for its publications,
// and the client closes every publisher before the backend, so Client.Close
// waited for as long as the alarm lasted: behind an ordinary publisher's write
// (TestClientCloseEndsAPublicationParkedInAFullSocket) and behind a reply's,
// which the reply publisher's Close leaves to its write
// (TestClientCloseEndsAReplyParkedInAFullSocket). So while the connection is
// blocked the close begins here: the connection is closed with no wait
// ([Backend.closeConn]), which fails
// the parked write and every round trip waiting for the broker. The handles'
// closes then find their channels closed, and the broker puts back what the
// connection held once it reads again, as it does at the end of
// [Backend.teardown].
//
// Whatever the alarm, the loops stop: nothing reconnects or repairs a channel
// from here on, and an operation that needs a connection or a channel it does
// not have is answered ErrClosed ([Backend.closing]). With the loops left
// running, a connection lost while the handles closed was dialled again and
// every handle attached to it, only for the teardown to close it
// (TestNothingReconnectsAfterBeginClose). While the driver reads the
// connection as unblocked nothing else happens, and the close goes as before:
// each handle ends its own work, then the connection closes. An alarm the
// driver hears from then on, while the handles close, closes the connection
// as this would have ([Backend.onBlocked]): the publisher's Close after
// BeginClose waited for the alarm behind a write parked after it
// (TestAnAlarmHeardAfterBeginCloseEndsAPublicationParkedInAFullSocket). The
// broker says it has blocked the connection only after it has stopped
// reading, so a write parked before that word arrives waits until it does.
// The connection the caller lent under ClientBorrowed stays open: the driver
// hears no alarm on it ([Backend.redial]).
//
// The consumers, which the client closes one after another, have one
// Config.DialTimeout from here for what they are still moving. With one each, 10
// consumers of a broker that confirms nothing would hold the close for 150 s
// (TestAClientHasOneBoundForTheMovesOfAllItsConsumers).
func (b *Backend) BeginClose() {
	by := b.clock.Now().Add(b.cfg.DialTimeout)
	b.closeBy.CompareAndSwap(nil, &by)
	b.stopLoops()
	if b.blocked.Load() {
		b.shutBlocked()
	}
}

// shutBlocked is a close's first step while the broker has blocked the
// connection: the backend is closed, its context cancelled and the connection
// closed with no wait ([Backend.closeConn]), which fails a write parked in the
// full socket and every round trip waiting for the broker. [Backend.BeginClose]
// takes it when the alarm came first, and [Backend.onBlocked] when the alarm
// comes after BeginClose. The two can both take it, once each: only one of
// them finds the connection to close.
func (b *Backend) shutBlocked() {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	b.cancel()
	_ = b.closeConn()
}

// teardown closes everything this backend opened, before the connection goes.
//
// The order is sources first and sinks second, and it matters: a source's
// close requeues what it was holding, and a requeue is a frame on the
// connection. A backend that closed the connection first would leave those
// deliveries to the broker's own redelivery instead, which is correct but
// slower by a lease.
func (b *Backend) teardown() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	b.cancel()

	sinks, srcs := b.children()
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
	// The reply endpoint's channel is this backend's too, and the connection
	// it is on may be the caller's (see [requester.stop]).
	b.endpoint().stop(nil)
	// The connection goes last. It is closed here and not by the base's
	// ownership rule, which decides for the whole client: under
	// ClientBorrowed that closed nothing, and a connection the dial loop had
	// dialled after the lent one died stayed open. [Backend.closeConn] leaves
	// the lent one alone.
	//
	// It is closed BEFORE the wait for the supervision loop, and again after
	// it. The dial loop may be in a round trip on the connection it is
	// restoring, which a broker that has blocked the connection answers only
	// when the alarm clears, or which a slow broker does not answer at all:
	// the context cancelled above ends none of them, and the wait lasted as
	// long as the broker did (TestAnAlarmThatBeginsDuringAReconnectionIsHeard).
	// The bounded close ends them. The second close is for a connection the
	// loop installed after the first, which it stops using at its next look
	// at the context.
	if err := b.closeConn(); err != nil && first == nil {
		first = err
	}
	b.closeDeclChannel()
	b.wg.Wait()
	b.topo.forget()
	if err := b.closeConn(); err != nil && first == nil {
		first = err
	}
	// The closers of the channels handles closed during an alarm end with the
	// connection's close; on the connection the caller lent, which stays
	// open, they end when the broker reads again (see [Backend.dropChannel]).
	b.blockMu.Lock()
	b.closersDone = true
	b.blockMu.Unlock()
	b.closers.Wait()
	return first
}

// dropChannel closes the channel of a handle that is closing, which is on cn,
// and reports what the close reported, without waiting for a broker that has
// stopped reading the connection.
//
// `channel.close` is a round trip, and under a memory or disk alarm RabbitMQ
// stops reading a publishing connection and answers nothing until the alarm
// clears. Every handle's Close waited for it, and Client.Close closes every
// handle before the backend, so it lasted as long as the alarm, which an
// operator may leave for hours (TestCloseReturnsUnderAResourceAlarm). So:
//
//   - While the connection is blocked, the close is handed to a goroutine of
//     its own, which [Backend.closers] owns and the teardown waits for after
//     the connection's close, and the handle's Close returns. The broker would
//     not have read the close any sooner, so it holds what the channel holds
//     for exactly as long; only the caller no longer waits. The goroutine
//     ends when the broker answers or the connection closes. The handle's own
//     goroutine ended with its Close, so this one reads the channel's
//     confirms and returns until then ([closeReading]). Nobody did, and one
//     publisher closed during an alarm held every other handle of the client
//     for five seconds per confirm it was still owed
//     (TestAPublisherClosedDuringAnAlarmHoldsNobodyUp).
//   - While the backend is closing, a channel on a connection of the driver's
//     own is left to that connection's close, which comes at the end of
//     [Backend.teardown], is bounded ([Backend.closeConn]) and closes every
//     channel on it at the broker. The broker sends what it owes the channel
//     before it answers that close, so a goroutine of [Backend.closers] reads
//     it until then. The publisher that replies share is closed here, and
//     Client.Close waited five seconds for each of its confirms past the
//     buffer (TestClientCloseIsNotHeldByUnconfirmedReplies).
//
// The supervision loop used to close the kept channels when the broker said
// `connection.unblocked`, which is a round trip on the one goroutine that
// hears the broker's notifications. An alarm that came straight back parked
// the loop there, deaf to the second `connection.blocked`, so Client.Close
// waited for the whole second alarm, and on RabbitMQ the library abandoned
// the second `connection.unblocked` and the driver stayed blocked for good
// (TestCloseReturnsUnderAFlappingAlarm). A close the broker answers is also
// the proof that it reads again, which is how such an abandoned notification
// is made up for ([Backend.readAgain]).
//
// The connection the caller lent under ClientBorrowed stays open after Close,
// so the teardown waits for these closes there. The notification that the
// broker is blocking comes after it has stopped reading, so a handle closed in
// between waits as before.
//
// confirms and returns are the channel's notifications, for a channel with a
// listener on them, and nil otherwise.
func (b *Backend) dropChannel(ch client.Channel, cn client.Conn, confirms <-chan amqp.Confirmation, returns <-chan amqp.Return) error {
	if cn == nil {
		return closeReading(ch, confirms, returns)
	}
	if b.ctx.Err() != nil && cn != b.lent {
		b.aside(func() { readUntilClosed(confirms, returns) })
		return nil
	}
	b.blockMu.Lock()
	if !b.blocked.Load() || cn != b.conn() || b.closersDone || ch.IsClosed() {
		// A channel that has already closed is answered by the library at
		// once, with no round trip, so its close waits for nothing and
		// proves nothing about the broker (see below).
		b.blockMu.Unlock()
		return closeReading(ch, confirms, returns)
	}
	gen := b.blockGen
	b.closers.Add(1)
	b.blockMu.Unlock()
	go func() {
		defer b.closers.Done()
		if ch.IsClosed() {
			_ = ch.Close()
			return
		}
		if closeReading(ch, confirms, returns) == nil {
			b.readAgain(cn, gen)
		}
	}()
	return nil
}

// closeReading closes ch, and reads its confirms and returns until the close
// has returned. What arrives is dropped: whoever closes a channel has already
// answered for what it was holding.
//
// The library hands each one over from the goroutine that reads the
// connection, and waits five seconds for somebody to take it. The broker can
// send any number of them before it answers the close, and one that nobody
// takes holds the close and every other channel of the connection behind it.
func closeReading(ch client.Channel, confirms <-chan amqp.Confirmation, returns <-chan amqp.Return) error {
	closed := make(chan error, 1)
	go func() { closed <- ch.Close() }()
	for {
		select {
		case err := <-closed:
			return err
		case _, ok := <-confirms:
			if !ok {
				confirms = nil
			}
		case _, ok := <-returns:
			if !ok {
				returns = nil
			}
		}
	}
}

// readUntilClosed reads a channel's confirms and returns, and drops them, until
// the library closes both, which it does when the channel or its connection
// closes.
func readUntilClosed(confirms <-chan amqp.Confirmation, returns <-chan amqp.Return) {
	for confirms != nil || returns != nil {
		select {
		case _, ok := <-confirms:
			if !ok {
				confirms = nil
			}
		case _, ok := <-returns:
			if !ok {
				returns = nil
			}
		}
	}
}

// aside runs fn on a goroutine of [Backend.closers], for round trips a handle
// must be able to stop waiting for: a broker that has blocked the connection
// answers none until it reads again. The teardown waits for the closers after
// the connection's close, which ends any round trip fn is still in. It reports
// false, and runs nothing, when the teardown is already waiting for them,
// because a WaitGroup may not gain a goroutine then.
func (b *Backend) aside(fn func()) bool {
	b.blockMu.Lock()
	owned := !b.closersDone
	if owned {
		b.closers.Add(1)
	}
	b.blockMu.Unlock()
	if !owned {
		return false
	}
	go func() {
		defer b.closers.Done()
		fn()
	}()
	return true
}

// readAgain records that the broker answered a round trip on cn while the
// driver thought it blocked, which it does only while it reads the
// connection: the `connection.unblocked` that said so went missing. gen is
// the [Backend.blockGen] the round trip began under, and a notification, a
// reconnection or another readAgain since then leaves the state to what came
// later.
//
// amqp091 abandons a notification its listener does not take within five
// seconds, and the driver then went on reading the connection as blocked with
// no alarm on the broker: Health stayed Degraded, and every handle closed from
// then on kept its channel, and what the channel held, until the next alarm
// (TestADroppedUnblockedDoesNotLeaveTheConnectionBlocked).
//
// Only a close that went to the broker counts. The library answers the close
// of a channel that has already closed at once, and the reply endpoint, or a
// handle whose channel the broker closed before its loop noticed, closes such
// a channel during an alarm; reading that nil as the proof marked the
// connection Ready mid-alarm (TestAClosedChannelIsNoProofTheBrokerReads). So
// [Backend.dropChannel] closes a closed channel in place, and its closer looks
// again just before the close. A channel the broker closes in the instant
// between that look and the library's own is the one case left.
func (b *Backend) readAgain(cn client.Conn, gen uint64) {
	b.blockMu.Lock()
	if gen != b.blockGen || !b.blocked.Load() || cn != b.conn() {
		b.blockMu.Unlock()
		return
	}
	b.setBlockedLocked(nil)
	if !b.restoring {
		b.health.Ready()
	}
	b.blockEvents = append(b.blockEvents, nil)
	b.blockMu.Unlock()
	b.reportBlockEvents()
}

// setBlockedLocked records whether the broker has blocked the current
// connection: err is the alarm's, or nil once it reads the connection again.
// It reports whether the connection was blocked before. blockMu is held.
//
// Every change counts as one in [Backend.blockGen], and the waits on the
// broker reading again ([Backend.readingAgain]), or on it stopping
// ([Backend.haltedNow]), are woken here.
func (b *Backend) setBlockedLocked(err error) bool {
	b.blockGen++
	was := b.blocked.Swap(err != nil)
	b.blockErr = err
	switch {
	case err != nil && b.reading == nil:
		b.reading = make(chan struct{})
		close(b.halted)
	case err == nil && b.reading != nil:
		close(b.reading)
		b.reading = nil
		b.halted = make(chan struct{})
	}
	return was
}

// haltedNow is closed once the driver reads the current connection as
// blocked, at once when it already does.
func (b *Backend) haltedNow() <-chan struct{} {
	b.blockMu.Lock()
	defer b.blockMu.Unlock()
	return b.halted
}

// alarm is the broker's `connection.blocked` as an error, a [blockedError],
// while the driver reads the current connection as blocked, and nil otherwise.
func (b *Backend) alarm() error {
	b.blockMu.Lock()
	defer b.blockMu.Unlock()
	return b.blockErr
}

// readingAgain is closed once the driver reads cn as unblocked, or nil when it
// does not read cn, the current connection, as blocked.
func (b *Backend) readingAgain(cn client.Conn) <-chan struct{} {
	b.blockMu.Lock()
	defer b.blockMu.Unlock()
	if !b.blocked.Load() || cn != b.conn() {
		return nil
	}
	return b.reading
}

// stillBlocked reports the alarm once the dial loop has reported the client
// restored, when the broker blocked the connection while the loop restored the
// client: the loop reports Ready as it returns, and the alarm is the newer
// news.
func (b *Backend) stillBlocked() {
	b.blockMu.Lock()
	defer b.blockMu.Unlock()
	if b.blocked.Load() {
		b.health.Degraded(b.blockErr)
	}
}

// reportBlockEvents hands the alarm events queued in [Backend.blockEvents] to
// the OnReconnect hook, one at a time, in the order the state changed.
//
// Two goroutines change the state, the supervision loop and a closer
// ([Backend.readAgain]), and the hook is called with no lock held, so each
// used to call it itself, and the hook could run twice at once and hear
// "unblocked" after a later "blocked". The goroutine that finds nobody
// reporting reports what is queued, including what is queued while it does;
// the other returns at once. A hook that panics leaves what is queued behind
// it to the next event, and the panic goes on to its caller.
func (b *Backend) reportBlockEvents() {
	b.blockMu.Lock()
	if b.reportingBlock {
		b.blockMu.Unlock()
		return
	}
	b.reportingBlock = true
	b.blockMu.Unlock()
	done := false
	defer func() {
		if !done {
			b.blockMu.Lock()
			b.reportingBlock = false
			b.blockMu.Unlock()
		}
	}()
	for {
		b.blockMu.Lock()
		if len(b.blockEvents) == 0 {
			b.blockEvents, b.reportingBlock = nil, false
			b.blockMu.Unlock()
			done = true
			return
		}
		err := b.blockEvents[0]
		b.blockEvents = b.blockEvents[1:]
		b.blockMu.Unlock()
		b.reportBlocked(err)
	}
}

// closeConn closes the current connection, if there is one and it is not the
// one the caller lent (see [Backend.lent]).
//
// The close handshake is bounded. Under `connection.blocked` the broker has
// stopped reading the connection and will not answer `connection.close`
// until the alarm clears, so the close does not wait at all: the socket goes,
// the broker reads what was written before it once it reads again, and it
// requeues what this client was holding, as it does for any connection that
// goes. Otherwise it waits up to Config.DialTimeout, which is what the
// broker may take over a connection-establishment round trip and this is
// one: the broker may have stopped reading before the notification that says
// so has arrived. The library's own Close has no bound, so either wait used to
// be the alarm's length.
func (b *Backend) closeConn() error {
	b.connMu.Lock()
	cn := b.cn
	b.cn = nil
	b.connMu.Unlock()
	if cn == nil || cn == b.lent {
		return nil
	}
	return b.closeBounded(cn)
}

// closeBounded closes cn, one of the driver's own connections, with the bound
// [Backend.closeConn] describes.
//
// A connection that has already closed is not closed again. amqp091 answers
// that with 504, and a connection lost after the teardown had stopped the
// supervision loop, which uninstalls a lost one, stayed installed for the
// teardown to close: Client.Close returned the 504
// (TestAConnectionLostAsTheBackendClosesLeavesCloseClean).
func (b *Backend) closeBounded(cn client.Conn) error {
	if cn.IsClosed() {
		return nil
	}
	if b.blocked.Load() {
		// The deadline is the point, and its error is the one this asked
		// for: the connection is closed either way.
		_ = cn.CloseDeadline(time.Now())
		return nil
	}
	return cn.CloseDeadline(time.Now().Add(b.cfg.DialTimeout))
}

// confirmStrategy builds the publisher-confirm strategy this client uses
func (b *Backend) confirmStrategy() (confirm.Strategy, error) {
	return confirm.New(b.cfg.ConfirmKind, confirm.Config{Window: b.cfg.ConfirmWindow})
}

// delayStrategy builds the delayed-redelivery strategy this client uses
// after the detection at open has settled which arm is
// available.
func (b *Backend) delayStrategy() (delay.Strategy, error) {
	return delay.New(b.fx.delayKind, delay.Config{
		Ladder:   b.cfg.DelayLadder,
		QueueTTL: b.cfg.DelayQueueTTL,
	})
}

// options is the protocol mapping's option set for one handle.
func (b *Backend) options(meta mq.MetadataMode) protocol.Options {
	o := protocol.Options{
		Metadata:   meta,
		Persistent: true,
		Limits:     b.caps.Limits(),
	}
	if !b.cfg.KeyAsRoutingKey {
		o.KeyHeader = KeyHeader
	}
	return o
}

// nextSeq is the next number for a consumer tag or a correlation token.
func (b *Backend) nextSeq() uint64 { return b.seq.Add(1) }

// blockingTable is the client-properties table this connection advertises.
//
// `connection_name` is what `rabbitmqctl list_connections` shows, and
// `product`/`version` are what a broker's own management view attributes a
// connection to. A deployment with a hundred connections can find one
// application's.
func (b *Backend) clientProperties() amqp.Table {
	t := amqp.Table{
		"product":  "iqmq/" + DriverName,
		"version":  Version,
		"platform": "Go",
		// `capabilities` is what the broker reads to decide whether it may
		// send this client a `basic.cancel` when a queue is deleted, and
		// whether `connection.blocked` may be sent at all. Both are things
		// this driver handles, and a client that did not advertise them
		// would silently not be told.
		"capabilities": amqp.Table{
			"connection.blocked":         true,
			"consumer_cancel_notify":     true,
			"basic.nack":                 true,
			"publisher_confirms":         true,
			"exchange_exchange_bindings": true,
		},
	}
	if b.cfg.ConnectionName != "" {
		t["connection_name"] = b.cfg.ConnectionName
	}
	return t
}

// wallClock is the default time source.
//
// It is the driver's own rather than driverkit's, which keeps that package's
// single reviewed `time.Now` exception where it is: a driver module is outside
// forbidigo's perf-critical set, so reading the clock here needs no exception
// at all. Everything on a path that matters takes the injected
// [mq.Clock] instead, which is what makes a delay's accuracy and a
// reconnection's backoff testable without waiting.
type wallClock struct{}

// Now is the current time.
func (wallClock) Now() time.Time { return time.Now() }

// NewTimer is a timer on the wall clock.
func (wallClock) NewTimer(d time.Duration) mq.Timer { return &wallTimer{t: time.NewTimer(d)} }

// wallTimer adapts *time.Timer to mq.Timer.
type wallTimer struct{ t *time.Timer }

// C is the timer's channel.
func (w *wallTimer) C() <-chan time.Time { return w.t.C }

// Stop stops the timer.
func (w *wallTimer) Stop() bool { return w.t.Stop() }

// Reset restarts the timer.
func (w *wallTimer) Reset(d time.Duration) bool { return w.t.Reset(d) }

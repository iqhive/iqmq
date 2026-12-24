package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/internal/rabbit"
	"github.com/iqhive/iqmq/internal/rabbit/delay"
)

// start makes the first connection and begins the supervision loop.
//
// It is separate from [newBackend] because it performs I/O and everything
// above it has to be constructible without any: the configuration's own
// validation, the capability table's inputs and the error mapping are all
// decided before a socket exists, so a typo is refused in microseconds rather
// than after a dial timeout.
func (b *Backend) start(ctx context.Context, own driverkit.Ownership) error {
	rc, err := driverkit.NewReconnector(driverkit.ReconnectConfig{
		Dial: b.redial,
		// The handles' invalidation is the helper's now, and the helper runs
		// it between the generation bump and the first dial attempt -- which
		// is the order `repair` used to arrange by hand and the order the specification
		// depends on.
		Invalidate:  b.detachChildren,
		Base:        b.cfg.ReconnectBase,
		Max:         b.cfg.ReconnectMax,
		Growth:      b.cfg.ReconnectGrowth,
		Policy:      b.cfg.BackoffPolicy,
		Clock:       b.clock,
		MaxAttempts: b.cfg.MaxReconnects,
		OnReconnect: b.cfg.Hooks.OnReconnect,
		Health:      b.health,
		Driver:      DriverName,
	})
	if err != nil {
		return err
	}
	b.rc = rc
	// The first dial hands over the caller's connection (see [borrowed]), and
	// it stays the caller's: the failures below leave it open, and so does
	// Close. [Backend.redial] records it in b.lent.
	b.lending = !own.Owned()

	// The FIRST dial is bounded by the caller's context and by MaxAttempts,
	// and it is deliberately the same loop as a reconnection: a broker that
	// is starting up when a process starts up is the common case, and a
	// driver whose first dial did not retry would make every deployment's
	// start order load-bearing.
	//
	// It stops early only at a refusal the broker sent that every attempt
	// would meet again ([refusedForGood]): a dial that meets one cancels the
	// loop's context with the refusal as its cause, and that cause is what
	// Open reports, as the STOMP driver does
	// (TestOpenStopsAtARefusalTheBrokerSent). Every other failure is dialled
	// again, because it can pass or cannot be told from one that can
	// (TestOpenDialsAgainWhatMayPass). When the caller's context ends first,
	// Open reports the context's error with the last dial's failure in its
	// text, which used to be dropped (TestOpenReportsItsLastDialFailure).
	dctx, refuse := context.WithCancelCause(ctx)
	b.openRefused, b.openFailed = refuse, nil
	err = rc.Connect(dctx)
	b.openRefused = nil
	refused, last := context.Cause(dctx), b.openFailed
	refuse(nil)
	if err != nil {
		switch {
		case refused != nil && ctx.Err() == nil:
			err = refused
		case ctx.Err() != nil && last != nil:
			//nolint:errorlint // the context decides the code; the dial failure is only its text
			err = fmt.Errorf("%w (the last dial failed: %v)", err, last)
		}
		b.health.Degraded(err)
		return b.errs.MapNet(mq.OpOpen, "", "", err, false)
	}
	// The broker's own facts are read ONCE, here, and never again. It used to
	// happen inside `redial`, and that was wrong twice over.
	//
	// It was a DATA RACE: `b.fx` is a plain struct with no lock, `redial`
	// rewrote the whole of it on every reconnection, and by then handles
	// exist and read it -- `source.admit` reads `b.fx.quorum` on the pump
	// goroutine for every delivery it maps. Nothing ordered the two.
	//
	// It was also a REGRESSION against [Backend.probe]'s own rule. Everything
	// `readFacts` sets except the version comes from `b.cfg`, which cannot
	// change; the version cannot change what this client CLAIMS, because
	// the specification makes the capability table constant per client and `b.caps` is
	// derived from `b.fx` a few lines below and never again. What a
	// reconnection did change is `b.fx.delayKind`, which `probe` UPGRADES to
	// `delay.Plugin` when it detects the plugin -- and a re-read put it back
	// to `b.cfg.DelayKind`, so a client that had detected the plugin silently
	// fell back to the TTL+DLX arm after its first outage, which is the very
	// thing `probe`'s comment says must not happen.
	cn := b.conn()
	if cn == nil {
		// The dial succeeded, so this cannot happen; answering it is
		// cheaper than assuming it.
		return b.errs.MapNet(mq.OpOpen, "", "", errReconnecting, true)
	}
	b.readFacts(cn)
	// The probe's `exchange.declare` is a round trip the client library gives
	// no deadline, so a broker that stopped answering after the handshake held
	// Open past the caller's context, and Open then succeeded late
	// (TestOpenEndsAtTheCallersDeadlineInTheProbe). The connection is closed
	// when the context ends, which fails the round trip, and Open answers with
	// the context's error; the close is waited for, and not made when the
	// probe finishes first. The dial before it is bounded the same way, in the
	// client seam. A connection the caller lent is not the driver's to close
	// ([Backend.closeConn]), so on one the probe waits for the broker.
	closed := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(closed)
		_ = b.closeConn()
	})
	perr := b.probe(ctx)
	if !stop() {
		<-closed
		return b.errs.MapNet(mq.OpOpen, "", "", ctx.Err(), false)
	}
	if perr != nil {
		_ = b.closeConn()
		return perr
	}

	caps, err := capabilities(b.fx)
	if err != nil {
		_ = b.closeConn()
		return err
	}
	b.caps = caps
	// No CloseNative: the ownership is per connection here, so the
	// teardown closes the connection itself (see [Backend.lent]).
	base, err := driverkit.NewBase(driverkit.BaseConfig{
		Info:         b.info(),
		Capabilities: caps,
		Native:       b,
		Ownership:    own,
		Health:       b.health,
	}, b.teardown)
	if err != nil {
		_ = b.closeConn()
		return err
	}
	b.BaseBackend = base

	b.wg.Add(1)
	go b.supervise()
	b.health.Ready()
	b.stillBlocked()
	return nil
}

// redial is the [driverkit.Reconnector]'s Dial step, and it is the whole of
// what this driver's reconnection means.
//
// It is one function because the four things it does have to happen in this
// order and a failure of the connection in any of them has to be answered by
// another attempt rather than by a half-restored client. A refusal the broker
// sends for one declaration, one publisher or one consumer is a channel
// exception and not such a failure: the next attempt would meet it again, so
// it is answered by the item it belongs to and the attempt goes on (see
// [Backend.replay] and the two loops below).
//
//  1. **Dial.** The endpoints are tried in order; the first that answers wins.
//  2. **Watch.** The connection's own close and its `connection.blocked`
//     notifications are registered before anything is published, because a
//     connection that failed between the dial and the registration would never
//     be noticed, and an alarm that began then would never be heard. The
//     alarm is heard while the rest of this runs ([Backend.heedBlocked]).
//  3. **Replay the topology.** Everything this client declared is declared
//     again, in the order it was declared. The specification asks for exactly this, and it
//     is not merely tidiness: the durable exchanges and quorum queues survive,
//     and the DELAY queues may not — `x-expires` deletes an unused one — so a
//     client that did not replay would come back unable to delay a
//     redelivery. An exchange found deleted that nothing of this client is
//     bound to is left out ([topology.toReplay]).
//  4. **Re-attach the handles.** Every sink gets a new confirm-mode channel
//     and every source a new consumer with its prefetch. Until this has
//     happened the client is connected and useless, so it happens inside the
//     dial step rather than after it: `Reconnector.Connect` does not return
//     until the client can work again, and `Health.Ready` therefore means
//     what it says. A re-attach that a resource alarm holds up waits for the
//     broker to read the connection again ([Backend.restoreHandle]).
//
// The client library can do (1) to (4) itself since v1.14, and this driver
// does not use that. The reasons are in `internal/client`'s package comment;
// the one that decides it is that a reconnection invalidates every delivery
// tag this client has handed out, and the driver has to bump its own
// generation at exactly that moment or a settlement for an old delivery lands
// on whatever took its tag.
//
// While Open waits, a dial refused for good ends Open's loop, and any other
// failure is recorded for Open to report ([Backend.openRefused]).
func (b *Backend) redial(ctx context.Context) (err error) {
	cn, err := b.dial.Dial(ctx, b.cfg.urls(), client.DialConfig{
		Vhost:      b.cfg.Vhost,
		Heartbeat:  b.cfg.Heartbeat,
		Timeout:    b.cfg.DialTimeout,
		ChannelMax: b.cfg.ChannelMax,
		FrameSize:  b.cfg.FrameSize,
		TLS:        b.cfg.TLS,
		Properties: b.clientProperties(),
	})
	if err != nil {
		if b.openRefused != nil {
			if refusedForGood(err) {
				b.openRefused(err)
			} else if ctx.Err() == nil {
				b.openFailed = err
			}
		}
		return err
	}
	cn = client.Guard(cn)

	// The connection's own close and its `connection.blocked` are registered
	// as it is installed, before anything can publish on it. The supervision
	// loop used to register them once this had returned, and a publisher
	// re-attached below publishes at once, so an alarm in effect at a
	// reconnection blocked the connection with nobody listening. One slot each
	// is enough: their readers handle a notification in a few instructions,
	// and amqp091 gives up on a send that waits five seconds rather than
	// block its reader, so a slot only has to cover the moment between two
	// notifications.
	//
	// The connection the caller lent gets no `connection.blocked` listener.
	// The library cannot take a listener off a connection, and the caller's
	// connection outlives this client: once the client had closed, nothing
	// read its listener, and the library held each later notification on it
	// for five seconds before the caller's own listeners heard it, for as long
	// as the caller kept the connection
	// (TestAClosedBorrowedClientLeavesNoAlarmListenerOnTheLentConnection). The
	// caller owns that connection and hears its alarms itself, so Blocked,
	// Health and the hook report none there; with no listener, `blocks` is nil
	// and its readers wait on it for nothing.
	if b.lending && b.lent == nil {
		b.lent = cn
	}
	lost := make(chan *amqp.Error, 1)
	cn.NotifyClose(lost)
	var blocks chan amqp.Blocking
	if cn != b.lent {
		blocks = make(chan amqp.Blocking, 1)
		cn.NotifyBlocked(blocks)
	}
	b.connMu.Lock()
	b.cn, b.lost, b.blocks = cn, lost, blocks
	b.connMu.Unlock()
	// A new connection is not blocked, whatever the last one was told, and a
	// round trip on the last one proves nothing about this one.
	b.blockMu.Lock()
	b.setBlockedLocked(nil)
	b.restoring = true
	b.blockMu.Unlock()
	stop := make(chan struct{})
	var heed sync.WaitGroup
	heed.Go(func() { b.heedBlocked(blocks, stop) })
	defer func() {
		close(stop)
		heed.Wait()
		b.blockMu.Lock()
		b.restoring = false
		if err != nil {
			// The connection the alarm was on is closed by now, with the
			// bound the alarm called for (the deferred dropConn below runs
			// first), and Blocked is about the connection there is: between
			// this attempt and the next there is none, and the next one's
			// starts unblocked. Left set, it read true through the backoff,
			// and for good after the last attempt MaxReconnects allows.
			b.setBlockedLocked(nil)
		}
		b.blockMu.Unlock()
	}()
	// A connection whose replay or re-attach failed is closed below and must
	// not stay installed. If it did, and this was the attempt that reached
	// MaxReconnects, `supervise` would find it still in `b.cn`, re-arm
	// NotifyClose on a closed connection -- which answers at once -- and
	// start a fresh dial loop with a fresh attempt count: a replay that kept
	// failing then retried for ever, and the bound the caller asked for was
	// never reached.
	defer func() {
		if err != nil {
			b.dropConn(cn)
		}
	}()

	// The topology replay uses throwaway channels of its own, because a
	// declaration that fails takes its channel with it and the handles' own
	// channels must not be the ones that die. A declaration the broker
	// refuses is not this dial's failure: see [Backend.replay].
	if rerr := b.replay(ctx, cn, b.topo.toReplay()); rerr != nil {
		return rerr
	}

	// `children` is a SNAPSHOT, and a handle in it can be closed by its owner
	// at any moment -- the core closes a publisher from a `t.Cleanup`, a
	// defer or a shutdown, and it does not and should not wait for a dial
	// loop it cannot see. So `mq.ErrClosed` from a re-attach is the normal
	// answer to "that handle is gone" and not a failure of this dial: the
	// handle has already detached its publications, resolved its waiters and
	// dropped itself from `b.sinks`, and there is nothing left to restore.
	// Treating it as a dial failure threw away a perfectly good connection
	// and spent another attempt to reach the same state.
	//
	// A channel exception is the broker refusing this one publisher's
	// topology, and it is not a dial failure either: the passive declare of
	// an exchange deleted during the outage (404), or the declaration of one
	// somebody has declared again with other arguments (406). The connection
	// is sound and the next attempt would meet the same refusal, so returning
	// it kept the whole client from reconnecting, with every other publisher
	// refused for good, because of one topic. The publisher is left with no
	// channel and the refusal recorded, as a channel repair that failed
	// leaves it: Publish reports it, not retryable, and so does Health. One
	// whose exchange is missing attaches once it is there ([absence]), and any
	// other at the next reconnection.
	sinks, srcs := b.children()
	for _, s := range sinks {
		attach := func(ctx context.Context) error { return s.attach(ctx, restoring) }
		if aerr := b.restoreHandle(ctx, cn, lost, attach); aerr != nil {
			if errors.Is(aerr, mq.ErrClosed) {
				continue
			}
			if IsChannelException(aerr) {
				//nolint:contextcheck // the questions outlive this dial; attachAside bounds each from the backend's context
				s.notAttached(aerr)
				continue
			}
			return aerr
		}
	}
	for _, s := range srcs {
		// `reattach` and not `attach`: a source whose first Fetch has not
		// happened has no consumer to restore, and starting one here would
		// make an outage the thing that began the delivery flow. A
		// `basic.consume` the broker refuses is answered inside it as well,
		// so an error that comes back here is the connection's and not one
		// consumer's.
		if aerr := b.restoreHandle(ctx, cn, lost, s.reattach); aerr != nil {
			if errors.Is(aerr, mq.ErrClosed) {
				continue
			}
			return aerr
		}
	}
	b.endpoint().askAgain()
	return nil
}

// refusedForGood reports whether a dial failure is a refusal the broker sent
// that every later attempt would meet again: none of the client's SASL
// mechanisms in the broker's `connection.start` (amqp091's ErrSASL), or a
// `connection.close` with 403 ACCESS_REFUSED during the handshake.
//
// Nothing else is, measured on RabbitMQ 4.3.5 with amqp091 v1.16. RabbitMQ
// answers a wrong user name or password by closing the socket, about 3 s
// later, unless the client asks for a close frame (authentication_failure_close),
// and amqp091 does not ask, so that is the library's ErrCredentials fallback,
// which a connection dropped during login is as well; ErrVhost is the same
// fallback one step later. And RabbitMQ answers `connection.open` with 530
// NOT_ALLOWED for a vhost the user may not use or that does not exist, and
// also for a vhost or user at its connection limit and a vhost that is down,
// which pass: v1.1.4 opened 3 s after a vhost's connection limit was lifted
// (TestOpenRidesOutAVhostConnectionLimitOnABroker).
func refusedForGood(err error) bool {
	if errors.Is(err, amqp.ErrSASL) {
		return true
	}
	var e *amqp.Error
	return errors.As(err, &e) && e.Server && e.Code == amqp.AccessRefused
}

// restoreHandle runs attach, the re-attach of one handle on cn, the connection
// the dial loop is restoring the client on, whose close notifications are in
// lost.
//
// While the broker has blocked cn it answers no `channel.open` until the alarm
// clears, so the attach fails on Config.DialTimeout. Failing the attempt for
// it dialled another connection, which the broker blocked the same way at the
// first publication, once every DialTimeout for as long as the alarm lasted,
// and spent Config.MaxReconnects on an alarm. So the attach waits for the
// broker to read cn again, or for cn or the client to close, and runs again.
// The round trips after a channel open wait for the broker anyway, and a
// Close ends them by closing the connection ([Backend.teardown]).
func (b *Backend) restoreHandle(ctx context.Context, cn client.Conn, lost <-chan *amqp.Error, attach func(context.Context) error) error {
	for {
		err := attach(ctx)
		if !errors.Is(err, errChannelOpenTimeout) {
			return err
		}
		reading := b.readingAgain(cn)
		if reading == nil {
			return err
		}
		select {
		case <-reading:
		case <-ctx.Done():
			return ctx.Err()
		case aerr := <-lost:
			return reasonOf(aerr)
		}
	}
}

// dropConn uninstalls cn, if it is still the current connection, and closes
// it, with [Backend.closeConn]'s bound: the library's own close waits for the
// broker with none, and a broker that has blocked cn, or stopped answering on
// it, never does, which kept the dial loop, and Client.Close behind it,
// waiting for as long as it did.
//
// It compares before it clears because a Close of the client may already have
// taken the connection out of `b.cn` (see [Backend.closeConn]), and that is
// not this dial attempt's to undo.
func (b *Backend) dropConn(cn client.Conn) {
	b.connMu.Lock()
	if b.cn == cn {
		b.cn = nil
	}
	b.connMu.Unlock()
	_ = b.closeBounded(cn)
}

// watched is the current connection and the close and `connection.blocked`
// listeners [Backend.redial] registered on it, or nils while there is none.
func (b *Backend) watched() (client.Conn, <-chan *amqp.Error, <-chan amqp.Blocking) {
	b.connMu.RLock()
	defer b.connMu.RUnlock()
	if b.cn == nil {
		return nil, nil, nil
	}
	return b.cn, b.lost, b.blocks
}

// readFacts reads what the connected broker said, which is the input to every
// version-gated capability claim.
//
// It runs ONCE, from [Backend.start], on the goroutine that is opening the
// client and before any handle exists. `b.fx` is immutable from then on, which
// is what makes it safe to read without a lock from every handle: see the
// comment at its one call site for what re-reading it on a reconnection cost.
func (b *Backend) readFacts(cn client.Conn) {
	b.fx.version = versionOf(cn)
	b.fx.quorum = b.cfg.QueueType == QueueQuorum && b.cfg.MaxPriority == 0
	b.fx.declare = b.cfg.Declare
	b.fx.deadLetter = b.cfg.DeadLetter
	b.fx.deadLetterTopic = b.cfg.DeadLetterTopic
	b.fx.delayKind = b.cfg.DelayKind
	b.fx.maxPriority = b.cfg.MaxPriority
	b.fx.keyAsRoutingKey = b.cfg.KeyAsRoutingKey
	b.fx.mandatory = b.cfg.Mandatory
	b.fx.frameMax = b.cfg.FrameSize
	b.fx.lease = deliveryLease(b.cfg.ConsumerTimeout, b.fx.quorum, b.fx.version)
}

// versionOf is the version of the node cn is connected to, zero when it did not
// say.
func versionOf(cn client.Conn) rabbit.Version {
	v, _ := rabbit.ParseVersion(stringProp(cn.ServerProperties(), "version"))
	return v
}

// deliveryLease is the lease a delivery from a queue of this client reports:
// the broker's consumer timeout, which is when it takes a delivery back from a
// consumer that has not settled it.
//
// It is zero, no lease, when [Config.ConsumerTimeout] says the broker has no
// timeout, and for a classic queue on RabbitMQ 4.3 or later. Measured on 4.3.5
// with a global `consumer_timeout` of 3 s, a quorum queue's consumer holding a
// delivery was cancelled after 3 s and a classic queue's was left alone for
// the 100 s the probe waited; the queue's policy and argument do not reach a
// classic queue there either (TestAConsumerTimeoutDoesNotEndTheConsumerOnABroker).
// A broker that did not say its version is taken to time out every queue.
func deliveryLease(timeout time.Duration, quorum bool, v rabbit.Version) time.Duration {
	if timeout < 0 || !quorum && v.AtLeast(timeoutCancels) {
		return 0
	}
	return timeout
}

// stringProp reads one entry of the broker's `connection.start` table.
//
// The table's values are AMQP field-table values, so a version can arrive as a
// string or as a byte array depending on the broker, and a driver that
// asserted the one it happened to see in a test would read "" from the other
// and satisfy no version gate at all. That is the shape of the lesson in
// miniature.
func stringProp(t amqp.Table, key string) string {
	switch v := t[key].(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return ""
	}
}

// probe is the one-off detection at open: whether the broker has the
// delayed-message exchange, and therefore which arm this
// client uses.
//
// It runs once, at open, because the specification makes a capability table constant per
// client: a client that discovered the plugin later would have to change a
// table a caller has already read. A reconnection does NOT re-probe, and that
// is deliberate — a broker that lost the plugin across a restart would
// otherwise silently change what this client claims.
func (b *Backend) probe(ctx context.Context) error {
	if !b.cfg.DetectDelayPlugin {
		if b.cfg.DelayKind.Resolve() == delay.Plugin {
			// The configuration asked for the plugin outright. Believing it
			// without a probe is what [Config.DetectDelayPlugin] exists to
			// avoid, and refusing it would refuse a deployment that knows
			// its own broker, so the claim is made and the first delayed
			// nack is what finds out.
			b.fx.delayPlugin = true
		}
		return nil
	}
	// The probe needs a name to declare, and the delay exchange's name is
	// derived from a TOPIC -- which at open there is not one of. The probe
	// therefore uses a reserved probe topic under the configured prefix,
	// which is a real exchange this client then owns; naming it after the
	// driver is what makes it recognisable in a broker's own exchange list.
	n, err := b.names(delayProbeTopic, "")
	if err != nil {
		return err
	}
	ok, perr := b.detectDelayPlugin(ctx, n)
	if perr != nil {
		return perr
	}
	b.fx.delayPlugin = ok
	if ok && b.cfg.DelayKind == delay.Auto {
		// Auto resolves to the arm that needs no plugin, because Auto is
		// what a caller gets by not choosing and a default that assumed a
		// plugin would fail at open on a stock broker. With the plugin
		// really present, the detection upgrades -- which is
		// "plugin when detected, TTL+DLX fallback" exactly.
		b.fx.delayKind = delay.Plugin
	}
	return nil
}

// delayProbeTopic is the topic the delayed-message probe declares its exchange
// under.
//
// It is a topic and not a bare exchange name so that the probe goes through
// the same naming as everything else: a deployment with a prefix gets a
// prefixed probe exchange, and one without gets
// `iqmq.delay-probe.delayed.direct`.
const delayProbeTopic = "iqmq.delay-probe"

// supervise is the goroutine that notices a lost connection and repairs it.
//
// It is the half of the reconnection `driverkit.Reconnector` does NOT provide,
// and the division is the right one: the helper owns the backoff, the attempt
// counting, the health transitions and the hook, and the driver owns knowing
// that something has broken. Only the driver can know that, because "broken"
// is a notification from a client library and every library spells it
// differently.
//
// The order a loss goes through is the part that has to be right, and
// it is the helper that arranges it: [driverkit.Reconnector.Lost] bumps
// the generation, calls [Backend.detachChildren] -- which is where the sinks'
// and sources' own order is written down -- and reports Degraded. `repair`
// then runs the dial loop, which re-dials, replays the topology and re-attaches
// every handle.
func (b *Backend) supervise() {
	defer b.wg.Done()
	for {
		// The listeners are the ones the dial loop registered as it installed
		// the connection ([Backend.redial]), so nothing the broker said
		// since then is lost. With no connection, because the dial loop gave
		// up or the client is closing, both are nil and the loop waits for
		// the close.
		cn, lost, blocked := b.watched()
		if cn == nil && b.closing() {
			return
		}
		for watching := true; watching; {
			select {
			case <-b.ctx.Done():
				return
			case blk, ok := <-blocked:
				if !ok {
					blocked = nil
					continue
				}
				b.onBlocked(blk)
			case aerr := <-lost:
				// A client that has begun to close is not restored
				// ([Backend.BeginClose]). The alarm is still heard until
				// then, because the handles' closes depend on it. The dead
				// connection is uninstalled, as [Backend.repair] does: left
				// in place, the teardown closed it again and amqp091
				// answered 504, which Client.Close returned
				// (TestALossAfterBeginCloseLeavesCloseClean).
				if b.closing() {
					b.connMu.Lock()
					if b.cn == cn {
						b.cn = nil
					}
					b.connMu.Unlock()
					return
				}
				b.repair(reasonOf(aerr))
				watching = false
			}
		}
	}
}

// onBlocked records `connection.blocked` and `connection.unblocked`.
//
// RabbitMQ under a memory or disk alarm stops READING from a publishing
// connection. Recording it is what holds publications back while it does
// ([Backend.takeToPublish]), and what turns an unexplained stall into a
// reportable condition (NotifyBlocked): the health state goes Degraded with the
// broker's own reason, and Ready again when the alarm clears, and the
// OnReconnect hook hears both ([Backend.reportBlocked]).
//
// It makes no round trip, and nothing it does waits for the broker: it runs on
// the supervision loop, or while the dial loop restores the client on
// [Backend.heedBlocked], which are the only readers of these notifications,
// and the library abandons one that its one-slot listener does not take
// within five seconds. The state is always the latest notification's. While
// the dial loop restores the client the health state is the loop's, and the
// alarm reaches it once the loop has finished ([Backend.stillBlocked]).
//
// An alarm heard once the client has begun to close closes the connection,
// as [Backend.BeginClose] does when the alarm comes first. BeginClose runs
// once, before the handles close, and with the connection unblocked it closes
// nothing; the alarm used only to be recorded after it, and a publication
// that then parked in the socket the alarm filled held the publisher's Close,
// and Client.Close, until the alarm cleared. The order between the two does
// not matter: each records its own news before it reads the other's, so at
// least one of them closes the connection.
func (b *Backend) onBlocked(blk amqp.Blocking) {
	var err error
	if blk.Active {
		err = &blockedError{reason: blk.Reason}
	}
	b.blockMu.Lock()
	was := b.setBlockedLocked(err)
	switch {
	case blk.Active:
		if !b.restoring {
			b.health.Degraded(err)
		}
		b.blockEvents = append(b.blockEvents, err)
	case was:
		if !b.restoring {
			b.health.Ready()
		}
		b.blockEvents = append(b.blockEvents, nil)
	}
	b.blockMu.Unlock()
	b.reportBlockEvents()
	if blk.Active && b.closing() {
		b.shutBlocked()
	}
}

// heedBlocked applies the broker's `connection.blocked` and
// `connection.unblocked` on the connection the dial loop is restoring the
// client on, until stop is closed, when the dial loop is done with it and the
// supervision loop reads the same listener from then on.
//
// It is a goroutine of its own because the dial loop's own goroutine is the
// one that would otherwise read them, and it may be waiting in a round trip
// that the broker answers only once the alarm clears: a publisher the loop has
// re-attached publishes at once, which is what makes the broker block the
// connection. Unheard, the alarm left every handle's Close waiting for it, as
// though the broker were reading, and Blocked and the hook silent
// (TestAnAlarmThatBeginsDuringAReconnectionIsHeard). [Backend.redial] starts
// it and waits for it.
func (b *Backend) heedBlocked(blocks <-chan amqp.Blocking, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case blk, ok := <-blocks:
			if !ok {
				return
			}
			b.onBlocked(blk)
		}
	}
}

// blockedError is `connection.blocked` as an error, so that the health
// snapshot carries the broker's own reason.
//
// The specification forbids a payload, a credential or an address in an error, and the
// broker's reason is none of those: it is a word such as "low on disk space".
type blockedError struct{ reason string }

// Error implements error.
func (e *blockedError) Error() string {
	return "iqmq/rabbitmq: the broker has blocked this connection: " + e.reason
}

// Unwrap makes it Backpressure, which is what it is to a publisher: the broker
// is refusing to read, so the right response is to slow down rather than to
// retry faster.
func (e *blockedError) Unwrap() error { return mq.ErrBackpressure }

// detachChildren is the [driverkit.ReconnectConfig.Invalidate] seam: everything
// this client was holding when the connection died.
//
// The order inside it is load-bearing and is the driver's own, which is why the
// helper takes a function rather than doing this itself:
//
//  1. Every sink detaches, which resolves the publications it was holding as
//     AMBIGUOUS. It is first because a caller blocked in Publish is the one
//     waiting on an answer, and the answer has to be "the broker may have taken
//     it" rather than a timeout. A confirm the library had already handed a
//     publisher without `mandatory` is applied first, because that one is the
//     broker's answer (see [sink.takeBufferedLocked]).
//  2. Every source invalidates, which bumps its token generation and discards
//     the deliveries it had buffered. It is second because a settlement
//     carrying a token from before the bump must be refused, and a delivery
//     that was never handed to a caller must not be handed out after the broker
//     has already taken it back.
//
// [driverkit.Reconnector.Lost] calls it after bumping the generation a caller
// reads through Health and the hook and before the Degraded report, so nothing
// observes a client whose generation still names a connection whose handles are
// already dead.
func (b *Backend) detachChildren(cause error) {
	sinks, srcs := b.children()
	for _, s := range sinks {
		s.detach(cause)
	}
	for _, s := range srcs {
		s.invalidate()
	}
}

// repair answers a lost connection.
//
// It is called from the supervision loop alone, so nothing in it has to be
// re-entrant, and it returns once the client works again or the client is
// closing.
func (b *Backend) repair(cause error) {
	// The alarm went with the connection, and so did what the publications
	// waiting for its end were to be written on ([Backend.takeToPublish]). The
	// new blockGen is for [Backend.readAgain]: a round trip a closer saw
	// answered on the lost connection says nothing about the health the dial
	// loop is about to report.
	b.blockMu.Lock()
	b.setBlockedLocked(nil)
	b.blockMu.Unlock()
	b.connMu.Lock()
	b.cn = nil
	b.connMu.Unlock()

	// One call: the helper bumps the generation, runs `detachChildren` and
	// reports Degraded, in that order. This used to be fifteen lines here and
	// the same fifteen in two other drivers.
	b.rc.Lost(cause)

	err := b.rc.Connect(b.loops)
	if err == nil {
		b.stillBlocked()
		return
	}
	// The loop gave up: the context is done (the client is closing) or
	// MaxReconnects was reached. Either way this client cannot work again,
	// and saying so through health is the only honest answer -- a driver that
	// kept trying for ever with MaxReconnects set would be ignoring the bound
	// its caller asked for.
	//
	// Only the second is recorded, because a closing client answers ErrClosed
	// first. From here nothing installs a connection, so the refusals that
	// need one say so rather than ask for a retry.
	if !b.closing() {
		b.connMu.Lock()
		b.gone = fmt.Errorf("%w: %w", errRedialsSpent, err)
		b.connMu.Unlock()
	}
	b.health.Degraded(err)
}

// reasonOf turns the library's close notification into an error.
//
// A nil notification means the connection was closed by this client, which is
// not a failure; the supervision loop still has to repair nothing and return,
// and the distinction is what keeps a deliberate Close from being reported as
// an outage.
func reasonOf(aerr *amqp.Error) error {
	if aerr == nil {
		return errClosedChannel
	}
	return aerr
}

// waitDeadline gives a context a deadline when the caller did not, which is
// what a round trip needs in order not to wait for ever on a link that is up
// and silent.
//
// A caller who has a deadline keeps it: a driver that added a second one would
// shorten a deadline the caller chose. It is the same rule every driver in
// this repository follows.
func (b *Backend) waitDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok || b.cfg.PublishTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, b.cfg.PublishTimeout)
}

// isTransportFailure reports whether an error means the channel or the
// connection has gone, rather than that the broker refused the operation.
//
// The distinction decides whether a publication's outcome is AMBIGUOUS. A
// broker that refused a publication definitely did not store it; a socket that
// failed mid-frame may have delivered every byte. The specification makes the second
// ambiguous and the specification names reporting it as a definite failure a settlement
// disqualifier.
func isTransportFailure(err error) bool {
	if err == nil {
		return false
	}
	if code, ok := ReplyCode(err); ok {
		// A reply code means the broker answered, so the outcome is
		// definite -- except for the three that mean the conversation
		// itself broke down.
		switch code {
		case amqp.ChannelError, amqp.ConnectionForced, amqp.FrameError,
			amqp.UnexpectedFrame:
			return true
		default:
			return false
		}
	}
	// Everything else is a TRANSPORT failure only if it really is one. The
	// tempting fallback -- "anything that is not a cancellation" -- is wrong
	// in the direction that costs most: this driver's own definite refusals
	// would then be reported as unknown outcomes, and the specification makes an unknown
	// settlement STICKY, so a delivery whose delayed redelivery the broker
	// refused would become permanently unsettleable instead of being
	// retried. TestCriticalDelayedNackDoesNotLoseTheMessageWhenTheParkFails
	// is what caught it.
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return true
	case errors.Is(err, net.ErrClosed):
		return true
	case errors.Is(err, context.DeadlineExceeded):
		return true
	}
	var nerr net.Error
	return errors.As(err, &nerr)
}

// connectionFailed reports whether err says the channel or the connection
// went: [isTransportFailure], without the caller's context ending, which that
// counts as well.
func connectionFailed(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return isTransportFailure(err)
}

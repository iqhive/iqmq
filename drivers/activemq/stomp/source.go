package stomp

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gostomp "github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/internal/activemq"
	"github.com/iqhive/iqmq/internal/activemq/protocol"
)

// Source is one subscription's consuming handle.
//
// # STOMP pushes, so the broker's window is the backpressure
//
// A receiving link in AMQP 1.0 has credit and this does not: a SUBSCRIBE frame
// tells the broker to start sending and the broker sends. What stops it is the
// broker's own flow-control window, which counts what the subscription has not
// acknowledged, and the two brokers count in different units: Artemis's
// `consumer-window-size` is BYTES (Config.ConsumerWindow) and Classic's
// `activemq.prefetchSize` is a MESSAGE COUNT (the resolved prefetch). So
// `SourceConfig.Prefetch` -- a count -- can be passed to one of them and not
// the other, and the count is enforced here as well, where it means what the
// specification says it means: what a fetch reads is a
// [driverkit.PushAdapter] whose count and byte budget come from the prefetch.
//
// # The subscription's channel is always read
//
// The pump that fills that buffer waits while it is full, and it used to be
// the reader of go-stomp's subscription channel too. Its wait stopped
// go-stomp's process loop, which is the only writer of the client's
// heart-beats, so a caller that left a full buffer unfetched for longer than
// the window Config.HeartbeatSend negotiated had its connection dropped and
// every unacknowledged delivery redelivered. The channel now has a reader of
// its own, [Source.drain], which queues what it reads in an [overflow] bounded
// by the broker's window, and the pump takes from that queue. A full buffer
// parks the pump and nothing else, so heart-beats, receipts and
// acknowledgements keep flowing however long the caller pauses. overflow.go
// has the measurement and the bound.
//
// # The subscription is the unit of recovery
//
// There is no per-delivery negative settlement on either broker (doc.go says
// what was measured), so a requeue is a subscription RESET: unsubscribe,
// re-subscribe, and the broker redelivers every unacknowledged delivery with
// `redelivered: true`. That makes the subscription the unit of invalidation as
// well: every token issued before a reset is stale afterwards, which
// [driverkit.TokenTable.InvalidateAll] is exactly for.
type Source struct {
	b     *Backend
	topic string
	sub   string
	dest  string
	cfg   mq.SourceConfig
	// address is the Artemis address this source's queue belongs to, which
	// every delivery's `destination` header has to name, and queue is that
	// queue's name, which none may end with when it is not also the address
	// ([Source.foreign]).
	address string
	queue   string

	proto    protocol.Protocol
	envelope *driverkit.Envelope

	table *driverkit.TokenTable
	set   *settler

	// prefetch is the bound on both the buffer and the token table, kept so
	// that a replacement buffer is the same size as the one it replaces.
	prefetch int

	// subMu serialises everything that sends a SUBSCRIBE or retires a
	// subscription: [Source.subscribe], [Source.reset] and
	// [Source.ensureSubscribed]. Each of them reads "is there a live
	// subscription?" and then does network I/O, so without it a requeue's
	// reset and a fetch's re-subscribe both saw none and both subscribed,
	// leaving a second subscription on one connection whose pump drops every
	// delivery unacknowledged. It is held across that I/O, so mu, which the
	// pump and the settler take, never is.
	//
	// It is a one-slot channel rather than a sync.Mutex because the I/O it is
	// held across is a broker round trip (an UNSUBSCRIBE's receipt, up to
	// Config.ReceiptTimeout) or a dial (up to Config.DialTimeout), and a fetch
	// or a second requeue waiting behind it has a deadline of its own. With a
	// plain Lock that caller returned only when the holder did, whatever its
	// context said. [Source.lockSub] takes it and gives up when the caller's
	// context ends; [Source.unlockSub] lets it go. The holder's own I/O ends
	// with the holder's context: a dial takes it, and an UNSUBSCRIBE's wait
	// drops the connection when it ends ([Source.unsubscribe]), or at
	// Config.ReceiptTimeout if that is sooner.
	subMu chan struct{}
	// settleMu orders a settlement's frame against the subscription moving
	// on. A settlement holds it for reading from its last staleness check
	// until its frame is queued ([settler.write]); a reset, the re-subscribe
	// that retires a subscription and Close hold it for writing while they
	// bump `subGen` or set `closed`. So a settlement checked before the move
	// has its frame ahead of the UNSUBSCRIBE in go-stomp's write queue, and
	// one checked after is refused. The order is subMu, settleMu, mu.
	settleMu sync.RWMutex
	// queueMu makes [hasRoom]'s check and the queueing of an ACK or a NACK one
	// step on this source's connection, so that two settlements holding
	// settleMu for reading cannot both take the last slot. It is taken after
	// settleMu, never with mu held, and never across a wait for room or for
	// an answer.
	queueMu sync.Mutex
	// mu guards the live subscription, its connection, the buffer and the
	// pump's identity.
	mu sync.Mutex
	// conn is THIS SOURCE's own connection, not the backend's, and the
	// reason is a deadlock: a STOMP connection multiplexes MESSAGE and
	// RECEIPT frames on one socket and go-stomp reads them with one loop,
	// so a consumer that stops reading -- which this source did whenever
	// its buffer was full, and still does past the broker's window
	// (overflow.go) -- blocks every receipt behind the delivery it is
	// holding. A publisher on the
	// same connection then waits its whole receipt timeout for an answer
	// the broker already sent. [Backend.dialOne] has the measurement.
	conn *gostomp.Conn
	// dying is the connection whose socket died last and that go-stomp may
	// not have finished with: it closes the connection itself once it has
	// handed out what it read ([Source.socketDied]), and the subscription's
	// reader then still has to hand over the last message. It is linked to
	// any earlier one still in that state. Close gives each its bounded time
	// for both and drops it if it has not finished. It is a chain and not a
	// list so that Source stays comparable. Guarded by mu.
	dying *dyingConn
	// dialAttempt and nextDial pace the source's own re-dial. A source that
	// dialled on every fetch would busy-spin against a broker that is down,
	// which the specification forbids -- and the backend's Reconnector cannot pace it,
	// because the connection is not the backend's. So the delay is the policy the backend was configured with, applied here
	// without blocking: a fetch before `nextDial` reports the remembered
	// failure rather than waiting inside the caller's call.
	dialAttempt int
	nextDial    time.Time
	dialErr     error
	lastDelay   time.Duration
	dialled     bool
	sub2        *gostomp.Subscription
	pending     *driverkit.PushAdapter
	subGen      uint64
	gen         uint32
	closed      bool
	// pumpsWG counts every subscription's drain and pump. One is added under
	// mu and only while closed is false, so that Close waits for them all.
	pumpsWG sync.WaitGroup
	// pumpDone is closed when the pump of the newest subscription has
	// stopped, by which time it has recorded whatever terminal error it read.
	// Guarded by mu.
	pumpDone chan struct{}
	// lost is a connection that DIED -- the socket, the broker, or the
	// backend's own connection -- as against one this source let go itself:
	// a requeue whose UNSUBSCRIBE went unanswered drops the connection on
	// purpose (Source.retire) and dials a replacement as part of the
	// requeue, which is not a reconnection and which NoReconnect must not
	// refuse. A dial that succeeds clears it. Guarded by mu.
	lost bool
	// addr is where this source is in its own walk of Config.Addrs, once
	// walking says it has started one ([Source.nextAddr]), and connAt is the
	// index of the address its connection reached. Guarded by mu.
	addr    int
	walking bool
	connAt  int
	// replacing says the next dial replaces a connection this source let go
	// itself ([Source.replaceConnection]). Guarded by mu.
	replacing bool
	// refusal is why this source will never subscribe again: its queue
	// turned out to be bound to another address ([Source.refuseForeign],
	// [Source.verifyQueue]). Guarded by mu.
	refusal error
	// verified is the connection on which the broker last said this source's
	// queue is bound to its address, under Config.VerifyQueueAddress, so that
	// the question is asked once per connection. Guarded by mu.
	verified *gostomp.Conn
	// dropped is the generation of the last subscription whose connection a
	// retire dropped to end its wait for the UNSUBSCRIBE's receipt, because
	// the caller's context or Config.ReceiptTimeout ended it
	// ([Source.unsubscribe]).
	// The terminal error that subscription's pump then reads is this source's
	// own doing, and it is not remembered for a fetch ([Source.reportTerminal]).
	// Guarded by mu.
	dropped uint64

	// resets counts subscription resets, so that a deployment can see what
	// its nack rate is costing it and a test can prove one happened.
	resets atomic.Uint64
	// stale counts settlements refused because their subscription had gone.
	// It is counted where the REFUSAL happens (settler.go) and nowhere else:
	// the invalidations that make a delivery stale used to add every live
	// token as well, so one refused settlement after a reset counted once for
	// the reset and again for the refusal, and deliveries still in the buffer
	// -- never handed to anyone, never settled -- counted too.
	stale atomic.Uint64
	// redials counts the connections this source has dialled beyond its
	// first, which is what a reconnection is for a handle that owns its own
	// socket. The BACKEND's Reconnects counter cannot report it: the
	// connection is not the backend's.
	redials atomic.Uint64

	// lastErr is the terminal error the pump read, which a fetch reports
	// once and then forgets: the broker's own sentence is the only
	// diagnosis STOMP offers and a fetch that dropped it would leave a
	// caller with "Unavailable" and nothing else.
	lastErr error
	// tokenWaits counts deliveries that had to WAIT for a token because
	// every slot was in use. It is not an error: it is this driver's
	// backpressure reaching the one place that used to answer it by
	// throwing the delivery away.
	tokenWaits atomic.Uint64
	// undecodable counts deliveries this driver could not map, which are
	// left UNACKNOWLEDGED rather than discarded.
	undecodable atomic.Uint64

	// kept is what the live subscription holds of its window for good. Guarded
	// by mu.
	kept kept

	// dl is the dead-letter sink, opened on first use.
	dlmu sync.Mutex
	dl   mq.Sink

	closing chan struct{}
	once    sync.Once
	// stopPumps is closed by Close once the connection is gone and go-stomp
	// has had its time to finish with it, and ends every drain still waiting
	// on its channel and every pump waiting on its overflow. go-stomp does not
	// close every subscription's channel when its connection goes: it knows
	// nothing of one whose SUBSCRIBE it never took ([Backend.taken]), and a
	// process loop that something else has stopped reaches none of them.
	stopPumps chan struct{}
}

var _ mq.Source = (*Source)(nil)

// dyingConn is a source connection whose socket died and that go-stomp may not
// have finished with, and the one that died before it ([Source.socketDied]).
// done is closed when the pump of the newest subscription at the death has
// stopped, which is after go-stomp has handed that subscription its last
// message and closed its channel; nil when there was none. Nodes are written
// under the source's mu and are not changed once Close has taken the chain.
type dyingConn struct {
	conn  *gostomp.Conn
	done  <-chan struct{}
	prior *dyingConn
}

// OpenSource subscribes and returns a consuming handle.
func (b *Backend) OpenSource(ctx context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	if err := b.CheckOpen(ctx); err != nil {
		return nil, err
	}
	if cfg.Subscription == "" {
		return nil, b.errs.Map(mq.OpOpen, cfg.Topic, "", errNoSubscription)
	}
	if b.noAddrs {
		// Refused rather than dialled: the address a source would dial is
		// the resolved default, localhost, and not the broker the caller's
		// connection reaches -- a consumer of some other broker, or of
		// nothing, behind a client that otherwise works.
		return nil, b.errs.Map(mq.OpOpen, cfg.Topic, cfg.Subscription, errSourceNeedsAddrs)
	}
	n, err := b.cfg.Names(cfg.Topic, cfg.Subscription)
	if err != nil {
		return nil, b.errs.Map(mq.OpOpen, cfg.Topic, cfg.Subscription, err)
	}
	p, err := protocol.New(protocol.STOMP)
	if err != nil {
		return nil, err
	}
	dest, err := p.Destination(n, protocol.Consume)
	if err != nil {
		return nil, b.errs.Map(mq.OpOpen, cfg.Topic, cfg.Subscription, err)
	}
	prefetch := cfg.Prefetch
	if prefetch <= 0 {
		prefetch = b.cfg.Prefetch
	}
	pending, err := driverkit.NewPushAdapter(driverkit.PushConfig{
		Capacity: prefetch,
		MaxBytes: b.cfg.PrefetchBytes,
	})
	if err != nil {
		return nil, err
	}
	// TWICE the prefetch: a delivery claims its token BEFORE it is pushed
	// into the bounded buffer, and a delivery the caller is holding has
	// left the buffer and still holds its token -- so the live token count
	// reaches the buffer's capacity PLUS whatever the caller has not
	// settled. With a table the same size as the buffer, `Claim` failed
	// once both were full, and the specification measured that as
	// `publish/concurrent-eight-goroutines` receiving 256 of 400.
	//
	// The factor is a MARGIN and never a guarantee, which is the half
	// the specification did not say: what the caller holds unsettled is bounded by
	// nothing, so no finite number here is safe. Doubling lowered the odds
	// far enough that the remaining case took a second broker and a second
	// consumer to find -- `groups/competing-consumers` on Artemis, six of
	// forty messages lost with the table at 16 of 16. What makes the size
	// merely a tuning choice rather than a correctness one is
	// [Source.claimSlot], which waits instead of dropping.
	table, err := driverkit.NewTokenTable(2 * prefetch)
	if err != nil {
		return nil, err
	}
	env, err := newEnvelope(b.cfg, b.Capabilities())
	if err != nil {
		return nil, err
	}
	s := &Source{
		b:         b,
		topic:     cfg.Topic,
		sub:       cfg.Subscription,
		dest:      dest,
		cfg:       cfg,
		address:   n.Address,
		queue:     n.Queue,
		proto:     p,
		envelope:  env,
		pending:   pending,
		prefetch:  prefetch,
		table:     table,
		subMu:     make(chan struct{}, 1),
		closing:   make(chan struct{}),
		stopPumps: make(chan struct{}),
	}
	s.set = &settler{src: s}
	// The SUBSCRIBE frame is sent HERE, eagerly, and the choice is worth
	// stating because `drivers/amqp10` makes the opposite one for a link.
	//
	// On ActiveMQ Classic a SUBSCRIBE is the only topology operation this
	// protocol has: a consumer queue comes into existence when a
	// subscription attaches to it and nothing else creates one over STOMP.
	// A lazy subscribe would therefore make `OpenSource` create nothing,
	// and a deployment that opened its consumers and then published would
	// lose everything published before the first fetch -- the virtual-topic
	// hazard this driver's documentation opens with.
	//
	// What it costs is measured and is in the capability table: a STOMP
	// subscription is a PUSH, so from the moment it exists the broker sends
	// and this driver buffers, and two things the broker does AT DISPATCH
	// stop being observable through it -- the priority ordering of a
	// destination's messages and the expiry of a message whose TTL has
	// passed. The priority probe reads "low" first and its TTL probe is
	// delivered a message three seconds past its expiry, and both are the
	// same fact: the dispatch happened while the messages were being
	// published. The lazy alternative was written and reverted, because it
	// buys those two claims by making the consumer queue's existence depend
	// on somebody calling Fetch.
	if err := s.lockSub(ctx); err != nil {
		_ = pending.Close()
		return nil, b.errs.MapNet(mq.OpOpen, cfg.Topic, cfg.Subscription, err, false)
	}
	err = s.subscribe(ctx)
	s.unlockSub()
	if err != nil {
		// Close rather than the buffer alone: the subscribe may have dialled
		// this source's own connection before it failed, and the backend
		// losing its connection during that dial is one way it fails.
		_ = s.Close() //nolint:contextcheck // mq.Source.Close takes no context by design
		return nil, err
	}
	// The backend is asked again, under the lock its teardown takes to list
	// the sources it closes. The subscribe above can take a dial and a
	// handshake, and a Close in that time listed every source but this one:
	// it was registered afterwards and kept its connection, its subscription
	// and its pump after Close had returned. Close marks the backend closed
	// before its teardown lists anything, so a source either joins the list
	// in time or sees the mark here.
	b.mu.Lock()
	if b.Closed() {
		b.mu.Unlock()
		_ = s.Close() //nolint:contextcheck // mq.Source.Close takes no context by design
		return nil, b.errs.Map(mq.OpOpen, cfg.Topic, cfg.Subscription, mq.ErrClosed)
	}
	b.srcs[s] = struct{}{}
	b.mu.Unlock()
	return s, nil
}

// Destination is the destination this source consumes from, in the broker's
// own form: an Artemis fully qualified queue name, or a Classic virtual-topic
// consumer queue.
func (s *Source) Destination() string { return s.dest }

// Resets is how many subscription resets this source has performed, which is
// what a requeue costs on this protocol.
func (s *Source) Resets() uint64 { return s.resets.Load() }

// StaleSettlements is how many settlements were refused because their
// subscription had gone.
func (s *Source) StaleSettlements() uint64 { return s.stale.Load() }

// Redials is how many connections this source has dialled beyond its first,
// which is what a reconnection is for a handle that owns its own socket.
func (s *Source) Redials() uint64 { return s.redials.Load() }

// subscribe sends the SUBSCRIBE frame and starts the pump.
//
// # There is no receipt on this frame, and that is deliberate
//
// go-stomp's wait for one (SubscribeOpt.Receipt; v3.1.5 panicked on a
// `receipt` header here) takes no context, and every requeue would pay the
// round trip, because a requeue is a new SUBSCRIBE. So the broker's answer is
// not waited for, and a destination which does not exist surfaces on the FIRST
// FETCH: the broker sends an ERROR frame, the pump reads it, and the fetch
// reports [mq.CodeNotFound].
//
// What subscribe does wait for is go-stomp taking the frame ([Backend.taken]).
// A subscription exists in the library only from then on, and one whose frame
// it never took hears nothing, not even its connection's end.
//
// # The channel is read from the moment the frame is queued
//
// The broker answers a SUBSCRIBE with all it has room for in the
// subscription's window, and go-stomp's process loop stops at the 18th message
// that nothing reads (overflow.go). So the drain starts before the wait, and
// goes on when this call gives up on the subscription. Close can come during
// the wait, and ctx can end in it, and go-stomp takes the frame all the same.
// Nothing read the subscription then, and the loop never got to the RECEIPT of
// Close's DISCONNECT: with a backlog in the queue Close waited for the whole
// of Config.ReceiptTimeout, and either way three of go-stomp's goroutines
// stayed blocked for good.
//
// The caller holds subMu.
func (s *Source) subscribe(ctx context.Context) error {
	if err := s.b.CheckOpen(ctx); err != nil {
		return s.b.errs.MapNet(mq.OpOpen, s.topic, s.sub, err, false)
	}
	// A source that will never dial again says so before the backend is
	// asked anything. The backend's connection dying takes this source's with
	// it, and the backend's answer was then the reconnect window's retryable
	// one, so this source's own refusal was never reached.
	s.mu.Lock()
	refused := s.redialRefused()
	s.mu.Unlock()
	if refused != nil {
		return s.b.errs.MapNet(mq.OpOpen, s.topic, s.sub, refused, false)
	}
	// The backend's connection is asked for next, for its liveness check: a
	// source that dialled while the client was closing, or while the backend
	// had no connection at all, would be a handle outliving the client that
	// made it.
	if _, _, err := s.b.connection(ctx); err != nil {
		return s.b.errs.MapNet(mq.OpOpen, s.topic, s.sub, err, false)
	}
	conn, err := s.connection(ctx)
	if err != nil {
		return s.b.errs.MapNet(mq.OpOpen, s.topic, s.sub, err, false)
	}
	if err := s.verifyQueue(ctx, conn); err != nil {
		return err
	}
	// The GENERATION the subscription carries is asked for AFTER the dial,
	// and the liveness check with it. It was read before, and the dial can
	// take up to DialTimeout: a backend connection that died in between
	// bumped the generation and invalidated this source, and the
	// subscription made right after it still carried the old one. Every
	// delivery it handed out was then refused on settlement while the broker
	// kept it on a live subscription, and the next fetch retired that
	// subscription and the broker redelivered messages whose handlers had
	// run. Read here, a loss that lands after this line reaches the source
	// through [Source.connectionLost] like any other (or, for a source
	// OpenSource has not registered yet, through the retire in
	// [Source.ensureSubscribed] at its first fetch), and a backend that has
	// not reconnected yet gets the retryable answer a fetch during the outage
	// gets.
	_, gen, err := s.b.connection(ctx)
	if err != nil {
		return s.b.errs.MapNet(mq.OpOpen, s.topic, s.sub, err, false)
	}
	opts := s.subscribeOptions()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return errClosed
	}
	s.pumpsWG.Add(1) // the drain
	s.mu.Unlock()
	sub, err := conn.Subscribe(s.dest, gostomp.AckClientIndividual, opts...)
	if err != nil {
		s.pumpsWG.Done()
		if isConnGone(err) {
			// The socket that died is the one five lines above, which is
			// THIS SOURCE's  -- so the repair is this
			// source's too, with the identity check `socketDied` carries.
			// Telling the backend instead tore down its own healthy
			// connection, bumped the generation every other handle compares
			// against and invalidated every other source's deliveries and
			// every sink, for a socket none of them was using. That is the
			// rule [Source.fail] states and this call broke; the death the
			// BACKEND is told about is the one the liveness check above
			// reports, which it does by returning rather than by reporting.
			s.socketDied(conn)
		}
		return s.b.errs.MapNet(mq.OpOpen, s.topic, s.sub, err, false)
	}
	q := newOverflow(s.overflowBounds())
	go s.drain(sub, q)
	err = s.b.taken(ctx, conn)
	if err != nil {
		s.abandon(ctx, conn, q, err)
	}
	s.mu.Lock()
	if s.closed {
		// Close ran while the frame was going out. Its pump would be added
		// after Close's wait had begun, so there is none: the subscription
		// dies with the connection Close disconnects, and the broker takes
		// back whatever it sent to it.
		s.mu.Unlock()
		return errClosed
	}
	if err != nil {
		// There is no subscription to pump, so nothing is installed and this
		// call says so: an open fails as it does when the dial does, and the
		// next fetch subscribes again.
		s.mu.Unlock()
		return s.b.errs.MapNet(mq.OpOpen, s.topic, s.sub, err, false)
	}
	if s.conn == conn {
		s.sub2 = sub
	}
	// Otherwise the connection went while the frame was going out: a death
	// notice forgot it, or the client's repair dropped it. The pump still
	// starts, so that whatever go-stomp hands the subscription is read and
	// discarded and Close waits for it, but the subscription is not the live
	// one, and the next fetch subscribes again.
	s.subGen++
	s.gen = gen
	which := s.subGen
	done := make(chan struct{})
	s.pumpDone = done
	// Two goroutines per subscription, the drain and the pump (overflow.go
	// says why one is not enough).
	s.pumpsWG.Add(1)
	s.mu.Unlock()
	// The pump outlives the fetch that started it, so it gets the caller's
	// context with its cancellation removed rather than a fresh
	// Background: the specification forbids retaining a caller's context beyond its
	// operation, and a pump that died with the first fetch's context would
	// stop reading the subscription it just made.
	go func() {
		defer close(done)
		s.pump(context.WithoutCancel(ctx), conn, q, which, gen)
	}()
	return nil
}

// abandon gives up on the subscription whose SUBSCRIBE was queued on conn and
// for which [Backend.taken] returned err, and ends its drain once nothing can
// come to it any more.
//
// When ctx ended first, the broker may be about to deliver to that
// subscription, and the connection's end is the one thing that rules it out
// ([Source.retire]). It also settles whether go-stomp took the frame. If it
// did, it closes the subscription's channel in time, which ends the drain, and
// until then the drain has to read. If it did not, nothing ever closes that
// channel, and the drain stops here.
//
// A source that is closing is left to Close, which has the connection to
// disconnect and gives the drain its time. The frame still in the queue may
// then be Close's DISCONNECT, with the SUBSCRIBE taken.
func (s *Source) abandon(ctx context.Context, conn *gostomp.Conn, q *overflow, err error) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return
	}
	if isConnGone(err) {
		s.socketDied(conn)
	} else {
		s.replaceConnection()
		s.b.writerOf(conn).cut() // by name too: a death notice may have had the source forget it
	}
	lost := s.b.taken(context.WithoutCancel(ctx), conn) != nil
	s.mu.Lock()
	defer s.mu.Unlock()
	if lost && !s.closed {
		q.finish()
	}
}

// overflowBounds is the broker's flow-control window in the broker's own unit,
// as the bound on a subscription's overflow: the prefetch COUNT on Classic and
// the ConsumerWindow BYTES on Artemis, which are the two values
// [Source.subscribeOptions] asks each broker for.
func (s *Source) overflowBounds() (int, int64) {
	if s.b.brokerIsArtemis() {
		return 0, int64(s.b.cfg.ConsumerWindow)
	}
	return s.prefetch, 0
}

// connection is this source's own connection, dialled on first use.
func (s *Source) connection(ctx context.Context) (*gostomp.Conn, error) {
	live := s.b.liveAddr()
	s.mu.Lock()
	refused := s.redialRefused()
	switch {
	case s.closed:
		s.mu.Unlock()
		return nil, errClosed
	case s.conn != nil:
		conn := s.conn
		s.mu.Unlock()
		return conn, nil
	case refused != nil:
		s.mu.Unlock()
		return nil, refused
	case !s.nextDial.IsZero() && s.b.now().Before(s.nextDial):
		// Too soon. The remembered failure is what the caller gets, so a
		// fetch loop against a broker that is down costs one error per
		// fetch and no dial at all.
		err := s.dialErr
		s.mu.Unlock()
		if err == nil {
			err = errClosed
		}
		return nil, err
	}
	at, addr := s.nextAddr(live)
	replacing := s.replacing
	s.replacing = false
	s.mu.Unlock()
	// The socket is watched, so that a broker that drops this source's
	// connection while nothing is fetching is noticed at once rather than on
	// the next operation that fails for a reason the rule table has to guess
	// at (watch.go).
	//
	// The notice names the connection it is ABOUT. Without that identity a
	// notice delivered late -- the pump saw the death first, the next fetch
	// re-dialled, and only then did the notice run -- would drop the fresh
	// connection and cost the fetch after it an error for a socket that was
	// working. The pointer is stored after the dial returns and read by the
	// reader goroutine, so it is atomic. A death in the gap between a
	// successful dial and the store finds no connection to name, and is not
	// noticed again. The SUBSCRIBE that follows on that connection meets it:
	// go-stomp refuses the frame or ends without taking it, and
	// [Source.subscribe] reports either, or takes it and hands the pump the
	// connection's end.
	//
	// A CLOSE is a death like any other here. go-stomp closes the connection
	// itself when a heart-beat it was owed does not arrive and when it has
	// handled a broker's ERROR frame before its reader met the socket's end,
	// and a source used to ignore the close and leave the repair to its pump,
	// which reads the terminal message go-stomp hands the subscription. A pump
	// parked on a full buffer reads nothing, so the source kept the closed
	// connection and its subscription as the live ones, and the next fetch
	// handed out what the closed connection had buffered. Measured, with the
	// heart-beats stopped behind a full buffer:
	//
	//	the fetches handed out [before-0 before-1 before-2 before-3], and the
	//	Ack of each reports a lost lease
	//
	// Every close the driver makes of a source's connection of its own accord
	// forgets the connection first ([Source.connectionLost],
	// [Source.replaceConnection], [Source.fail], [Source.unsubscribe] and
	// Close), so the identity check in
	// [Source.socketDied] leaves those alone, a requeue's drop among them,
	// which NoReconnect must not refuse to replace.
	var owner atomic.Pointer[gostomp.Conn]
	conn, _, err := s.b.dialOne(ctx, addr, func(error) {
		// The CAUSE is deliberately dropped here; [Source.socketDied] says
		// why. The pump owns the fetch's terminal error.
		if c := owner.Load(); c != nil {
			s.socketDied(c)
		}
	})
	if err != nil && ctx.Err() != nil {
		// The CALLER ended this dial, which says nothing about the broker:
		// the dial runs inside the fetch that needed it, so a fetch with a
		// short deadline cuts short a dial that was on its way to working.
		// Counting it spent ReconnectAttempts on the caller's deadlines, and
		// remembering it handed a later fetch with a live context this
		// fetch's context.Canceled, reported as CodeCanceled. So it is
		// neither counted nor remembered, the next fetch dials again, and
		// only this caller hears about its own context. A replacement cut
		// short gets that next dial at the same node, once, as an ordinary
		// dial: it was owed again every time, and a node that takes the
		// socket and never answers CONNECT then kept a source whose fetch
		// deadlines were shorter than DialTimeout for good, with none of
		// those dials counted and the standby never tried.
		if replacing {
			s.mu.Lock()
			if !s.lost {
				s.addr = at
			}
			s.mu.Unlock()
		}
		if !errors.Is(err, ctx.Err()) {
			err = fmt.Errorf("%w: %w", ctx.Err(), err)
		}
		return nil, err
	}
	if err != nil && replacing {
		// A replacement is part of the operation that let the old
		// connection go (a requeue, or a retire after the client's
		// connection moved) and not a reconnection, so its failure is
		// neither counted against ReconnectAttempts nor remembered: it used
		// to spend a budget of one on a node the source had just left in
		// working order. The next fetch dials the next node of the walk, and
		// that dial is the reconnection the budget counts.
		return nil, err
	}
	if err != nil {
		s.mu.Lock()
		prev := time.Duration(0)
		if !s.nextDial.IsZero() {
			prev = s.lastDelay
		}
		s.dialAttempt++
		s.lastDelay = s.b.Backoff(s.dialAttempt, prev)
		s.nextDial = s.b.now().Add(s.lastDelay)
		s.dialErr = err
		s.mu.Unlock()
		return nil, err
	}
	s.mu.Lock()
	s.dialAttempt, s.nextDial, s.dialErr, s.lastDelay = 0, time.Time{}, nil, 0
	if s.closed {
		s.mu.Unlock()
		_ = conn.MustDisconnect()
		return nil, errClosed
	}
	if s.conn != nil {
		// Another fetch dialled first. One connection per source, so this
		// one goes rather than being kept beside it.
		existing := s.conn
		s.mu.Unlock()
		_ = conn.MustDisconnect()
		return existing, nil
	}
	first := s.dialled
	s.dialled, s.lost = true, false
	s.conn, s.connAt = conn, at
	s.mu.Unlock()
	owner.Store(conn)
	if first {
		s.redials.Add(1)
	}
	return conn, nil
}

// nextAddr is the endpoint this source's next dial uses, and its index, from
// its OWN walk of Config.Addrs: round-robin across its attempts like the dial
// loop's ([Backend.nextAddr]), and starting at live, the address the client's
// connection reached. A source that took its addresses from the dial loop's
// counter shared one walk with every other dialler, which is how one dead node
// failed every second OpenSource. The caller holds s.mu.
func (s *Source) nextAddr(live int) (int, string) {
	addrs := s.b.cfg.Addrs
	if !s.walking {
		s.addr, s.walking = live, true
	}
	at := s.addr % len(addrs)
	s.addr = at + 1
	return at, addrs[at]
}

// redialRefused is why this source will not dial another connection, or nil
// while it may. The caller holds s.mu.
func (s *Source) redialRefused() error {
	switch {
	case s.refusal != nil:
		// Every subscription this source could make attaches to the same
		// queue of another address's, so it makes none.
		return s.refusal
	case s.lost && s.b.cfg.NoReconnect:
		// A RE-dial, and the configuration made a lost connection terminal.
		// The backend's own loop honours it (Backend.supervise) and the
		// source's has to as well: it is the same promise about the same
		// client, and a source that re-dialled anyway was a reconnection the
		// caller had switched off.
		return errSourceNoReconnect
	case s.dialled && redialsExhausted(s.dialAttempt, s.b.cfg.ReconnectAttempts):
		// The attempt budget is the reconnector's own reading of
		// ReconnectAttempts -- consecutive failed dials in ONE outage -- and
		// it ends this source's re-dialling the way it ends the backend's:
		// for good, with the last failure attached.
		return redialsSpent(s.dialErr)
	}
	return nil
}

// redialsExhausted reports whether a source has spent its re-dial budget:
// `failed` consecutive failed dials against a ReconnectAttempts of `budget`,
// where zero is no limit.
func redialsExhausted(failed, budget int) bool { return budget > 0 && failed >= budget }

// redialsSpent is the terminal answer of a source that has used its whole
// re-dial budget, carrying the last dial's failure.
func redialsSpent(last error) error {
	if last == nil {
		return errSourceRedialsSpent
	}
	return fmt.Errorf("%w: %w", errSourceRedialsSpent, last)
}

// socketDied is the death notice for this source's OWN socket (watch.go).
//
// It takes the CONNECTION and not the cause, and both halves of that are
// deliberate. The connection is an identity check: a notice can be delivered
// after the pump has already seen the same death and the next fetch has
// re-dialled, and one that acted then would forget the connection that works.
// The cause is dropped because the PUMP owns the fetch's terminal error --
// see the bottom of this method.
//
// The check and the repair are one use of mu, as [Source.fail]'s are. The
// notice used to let mu go after its check. The pump could then repair the same
// death and the next fetch subscribe again, and the notice went on to
// invalidate the tokens of the NEW subscription. The Ack of each reported a
// lost lease and the broker never got one, so a consumer that held its whole
// window received nothing more, with Run still running and the client Ready.
func (s *Source) socketDied(conn *gostomp.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != conn {
		// The notice is about a connection this source has already replaced
		// or given up, so there is nothing to invalidate and nothing to
		// forget: acting on it would take away the one that works. The pump
		// can be here first: a broker's ERROR frame reaches it whether or not
		// go-stomp's reader has met the socket's end behind that frame.
		return
	}
	// The tokens go first and they go IMMEDIATELY: this is the earliest
	// moment anything in the process knows, so it is the moment from which a
	// settlement carrying an older delivery has to be refused.
	s.table.InvalidateAll()
	// The connection is forgotten, so that the next dial replaces it as a
	// RECONNECTION, which the configuration may forbid. It is NOT dropped:
	// go-stomp closes it itself once its process loop has handed out what its
	// reader read, and the broker's last frame is among that. A drop here
	// closed the library's write channel while the loop was still handing
	// deliveries the consumer had not caught up with to the subscription, and
	// the loop picks between its read queue and a closed write channel at
	// random each time round: once it took the closed channel it handed the
	// subscription "write channel closed" and stopped, and a broker's ERROR
	// frame behind those deliveries was never read. Measured, with 80
	// deliveries still to hand out:
	//
	//	the fetch reports activemq: fetch topic=orders subscription=workers:
	//	Unavailable: write channel closed (code Unavailable, retryable true),
	//	want NotFound
	//
	// This runs on that reader, or on the loop itself when go-stomp closes the
	// connection, inside go-stomp's close mutex, so nothing may hold mu across
	// a call into go-stomp. It cannot wait for the loop to finish, as the
	// backend's repair does ([Backend.connectionLostFor]); the loop needs
	// the drains reading, which they do until Close, and Close drops the
	// connection if the loop has not finished by then (dying).
	//
	// An earlier dying connection go-stomp has not finished with stays in the
	// chain beside this one, so Close gives both their time. A second death
	// used to drop the older connection here, after waiting up to
	// libraryCloseWait for it on this reader (or on the fetch or settlement
	// that met the death, whatever its context said), and the wait could not
	// end early: what held the older loop was its pump, parked on a full
	// buffer that only a fetch frees. The drop then left that loop where Close
	// no longer knew of it, and once Close let the drains go it stayed blocked
	// handing out its backlog for good. Measured, with the replacement dying
	// before anything had read the buffer:
	//
	//	the replacement's socket closed 1.002s after its death
	//	2 go-stomp process loops are still running 1.5 s after Source.Close
	//
	// The newest subscription's pump goes in the chain with the connection.
	// The socket closes when go-stomp's process loop returns, and the
	// subscription's reader may still be pushing the last message into the
	// subscription's channel then; the pump stops only once its drain has
	// seen that channel close. Close used to wait for the socket alone, let
	// the drains go, and leave that reader blocked for good: in 11 of 200
	// runs with one dying connection, and 17 of 200 with two.
	s.lost, s.replacing = true, false
	s.conn, s.sub2 = nil, nil
	s.dying = &dyingConn{conn: conn, done: s.pumpDone, prior: s.stillDying(s.dying)}
	// What this deliberately does NOT do is remember the cause or wake a
	// parked fetch. The PUMP owns the fetch's terminal error, because the
	// pump is what saw whatever the broker said before it hung up -- and a
	// broker that refuses a SUBSCRIBE answers with an ERROR frame and THEN
	// closes the socket, so a notice that remembered `EOF` would displace
	// `AMQ339001 Destination does not exist` and report a retryable
	// transport failure instead of a cause. Measured, as the regression this
	// comment exists to prevent:
	//
	//	the fetch reports activemq: fetch topic=orders subscription=workers:
	//	Unavailable: EOF (code Unavailable), want NotFound
	//
	// Every pump terminates once its socket has died, and remembering is its
	// job on the way out. go-stomp hands a last message to every subscription
	// whose SUBSCRIBE it took, and one whose SUBSCRIBE it did not take, which
	// it tells nothing, has no pump ([Backend.taken]).
}

// stillDying is the chain d without the connections go-stomp has finished
// with since: the socket has closed, so it has left the backend's writers
// ([watchedConn.Close]), and the pump has stopped. The caller holds s.mu.
func (s *Source) stillDying(d *dyingConn) *dyingConn {
	for d != nil && s.b.writerOf(d.conn) == nil && stopped(d.done) {
		d = d.prior
	}
	if d != nil {
		d.prior = s.stillDying(d.prior)
	}
	return d
}

// awaitStopped waits until done is closed or until has passed. A nil done
// returns at once.
func awaitStopped(done <-chan struct{}, until time.Time) {
	if stopped(done) {
		return
	}
	t := time.NewTimer(time.Until(until))
	defer t.Stop()
	select {
	case <-done:
	case <-t.C:
	}
}

// stopped reports whether done is nil or closed.
func stopped(done <-chan struct{}) bool {
	if done == nil {
		return true
	}
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// replaceConnection drops a connection this source lets go itself while it
// still works ([Source.retire], from a requeue's reset or from
// [Source.ensureSubscribed] once the client's connection has moved).
// The next dial is part of the same operation and not a reconnection, so it
// goes back to the node this connection reached, and a failed one is not
// counted against Config.ReconnectAttempts ([Source.connection]). It used to
// take the next node of the walk, so with a live node and a standby a requeue
// that met one slow UNSUBSCRIBE receipt dialled the standby, failed, and under
// ReconnectAttempts=1 left the source refusing every fetch for good.
func (s *Source) replaceConnection() {
	s.mu.Lock()
	conn := s.letGoLocked()
	s.mu.Unlock()
	if conn != nil {
		s.b.writerOf(conn).cut()
	}
}

// letGoLocked forgets this source's connection as one it lets go itself while
// it still works ([Source.replaceConnection]) and returns it, for the caller
// to drop once it has let mu go. Forgotten first, the connection's close is
// one its death notice leaves alone ([Source.socketDied]). The caller holds
// s.mu.
func (s *Source) letGoLocked() *gostomp.Conn {
	conn := s.conn
	if conn != nil && !s.lost {
		s.addr, s.replacing = s.connAt, true
	}
	s.conn, s.sub2 = nil, nil
	return conn
}

// subscribeOptions are the SUBSCRIBE frame's headers.
//
// Three of them are the broker's own vocabulary and each was measured:
//
//	subscription-type: MULTICAST   Artemis only. Without it a SUBSCRIBE to a
//	                               fully qualified queue name is read as an
//	                               ANYCAST consumer, which is a different
//	                               routing type on the same address. It is
//	                               ANYCAST under AddressQueue, which is what
//	                               a JMS queue's consumer is.
//	consumer-window-size           Artemis's flow control, in BYTES.
//	activemq.prefetchSize          Classic's flow control, in MESSAGES.
//	selector                       a JMS message selector. Measured: it
//	                               filters on Classic and is IGNORED on
//	                               Artemis when the subscription is an FQQN,
//	                               which is why Config.Validate refuses one
//	                               there rather than accepting it.
func (s *Source) subscribeOptions() []func(*frame.Frame) error {
	prefetch := s.cfg.Prefetch
	if prefetch <= 0 {
		prefetch = s.b.cfg.Prefetch
	}
	out := make([]func(*frame.Frame) error, 0, 4)
	if s.b.brokerIsArtemis() {
		out = append(out,
			gostomp.SubscribeOpt.Header("subscription-type", subscriptionType(s.b.cfg.Addressing)),
			gostomp.SubscribeOpt.Header("consumer-window-size", strconv.Itoa(s.b.cfg.ConsumerWindow)),
		)
	} else {
		out = append(out, gostomp.SubscribeOpt.Header("activemq.prefetchSize", strconv.Itoa(prefetch)))
	}
	if s.b.cfg.Selector != "" {
		out = append(out, gostomp.SubscribeOpt.Header("selector", s.b.cfg.Selector))
	}
	return out
}

// subscriptionType is the routing type an Artemis SUBSCRIBE asks for.
func subscriptionType(a Addressing) string {
	if a == AddressQueue {
		return "ANYCAST"
	}
	return "MULTICAST"
}

// pump moves one subscription's deliveries from its overflow into the bounded
// buffer.
//
// It is the only reader of that queue and the only writer of the buffer, and
// the one drain fills the queue in the channel's own order, so the ordering a
// queue gives is the ordering a caller sees. It exits when the drain has ended
// and the queue is empty, which is what an unsubscribe and a connection death
// come to; when it has repaired the source after its subscription's terminal
// error; or when Close lets it go once the connection is gone. Its exit ends
// the drain as well ([overflow.done]).
//
// `which` is the subscription generation it belongs to: a pump whose
// generation is no longer the source's has been superseded by a reset and must
// not write, or a delivery from a subscription the broker has already taken
// back would be handed to a caller who cannot settle it. `conn` is the
// connection the subscription is on, which every delivery it reads is settled
// on.
func (s *Source) pump(ctx context.Context, conn *gostomp.Conn, q *overflow, which uint64, gen uint32) {
	defer s.pumpsWG.Done()
	defer q.finish()
	for {
		m, ok := q.take(s.stopPumps)
		if !ok {
			return
		}
		if m.Err != nil {
			// A terminal error is answered BEFORE the supersession check and
			// never after it, and that order is the whole an error is not a delivery. It carries no token, it
			// belongs to no subscription a caller can settle against, and it
			// is the only diagnosis this protocol offers -- so "am I still
			// the current subscription?", which is the right question to ask
			// about a MESSAGE, discards the broker's sentence when it is
			// asked about an ERROR. [Source.reportTerminal] is what a
			// superseded pump may still do with one, and whether this pump is
			// finished is ITS answer rather than this loop's: only the pump
			// that repaired the source may stop. A superseded one keeps
			// taking, because its exit ends its drain, and a drain that
			// stopped reading a channel the library still writes to would
			// fill its sixteen-deep buffer and then block
			// `Subscription.readLoop`, which blocks `processLoop` on its
			// UNBUFFERED handoff and stalls every subscription on that
			// connection. go-stomp did write to a channel after a terminal
			// message, when `Unsubscribe`'s own receipt timer pushed one and
			// left the channel open; that timer is off ([Backend.dialOne]),
			// and the library closes the channel with every other terminal
			// message.
			if s.reportTerminal(which, conn, withoutQuotes(m.Err)) {
				return
			}
			continue
		}
		// The buffer is read under the SAME lock as the check, and the
		// delivery goes into that buffer and no other. Decoding and claiming a
		// slot happen between the check and the push, and a requeue landing
		// there bumps the generation, invalidates the table and swaps in a
		// fresh buffer: a push into whatever `buffer()` said by then put the
		// superseded subscription's delivery in front of the caller after its
		// Nack had returned, already unsettleable, and the broker redelivered
		// the same message on the new subscription -- one message processed
		// twice. Pushed here, it lands in the buffer the reset closed, the
		// push fails, and the slot is released below.
		//
		// The connection is part of the question. Once the source has let
		// it go (a death notice, a repair), a delivery that came over it can
		// no longer be settled, and a pump that pushed one could park on a
		// buffer nothing fetches from, ahead of the terminal message a fetch
		// is waiting for ([Source.awaitTerminal]).
		s.mu.Lock()
		current := s.subGen == which && !s.closed && s.conn == conn && s.refusal == nil
		buf := s.pending
		s.mu.Unlock()
		if !current {
			// A superseded pump drops what it reads, and so does one whose
			// connection has gone. The broker will redeliver it to the live
			// subscription, which is the whole mechanism a reset rests on.
			continue
		}
		if dest, ok := s.foreign(m); ok {
			s.refuseForeign(which, dest)
			continue
		}
		d, ok := s.deliveryFor(ctx, conn, m, which, gen)
		if !ok {
			continue
		}
		if err := buf.Push(ctx, d); err != nil {
			// The buffer was closed under a parked push: the source is
			// closing, or a reset swapped it. Releasing the token keeps the
			// accounting straight, and the pump keeps TAKING, because its
			// return would end the drain and the unsubscribe that follows
			// waits for a RECEIPT that go-stomp's single process loop delivers
			// only while the channel drains. A pump that returned here left
			// Close and reset waiting out the receipt timeout, and then
			// blocked for ever on the library's own send of the timeout into
			// the channel when go-stomp still had a timer of its own.
			_ = s.table.Release(d.Token)
			continue
		}
	}
}

// foreign reports whether a delivery came from a queue bound to another
// address than this source's, and the address it came from.
//
// # Artemis attaches a STOMP consumer by the queue's name alone
//
// An Artemis queue name is unique across the whole broker, and a fan-out
// subscription's queue is `<topic>.<subscription>`: topic "orders" with
// subscription "billing" and a JMS queue called "orders.billing" (this
// driver's own AddressQueue topic of that name, or another application's)
// derive one name on two addresses. Measured against the pinned Artemis, a
// SUBSCRIBE to `orders::orders.billing` attaches to whichever queue has that
// name, whatever its address, and so do the FQQN with either
// `subscription-type`, the address with a `durable-subscription-name`, and an
// ANYCAST SUBSCRIBE to `orders.billing` over the subscription's queue. A
// selector does not stop it: Artemis drops one on a multicast-only address.
// So this source consumed and acknowledged the other application's messages.
// The AMQP 1.0 profile is refused at the attach, by a check Artemis's STOMP
// protocol does not have, and STOMP has no frame that asks which address a
// queue is bound to.
//
// What a STOMP delivery does say is where its message was published: Artemis
// puts the message's address in the MESSAGE frame's `destination` header
// (measured: `orders` for a publication to the topic, `orders.billing` for one
// to the JMS queue). So the first delivery from another address's queue is
// what shows the attach was wrong, and it is never handed out or
// acknowledged. Classic has no address model and is not asked.
func (s *Source) foreign(m *gostomp.Message) (string, bool) {
	if !s.b.brokerIsArtemis() || m.Header == nil {
		return "", false
	}
	dest, ok := m.Header.Contains(frame.Destination)
	if !ok {
		return "", false
	}
	return dest, !fromAddress(dest, s.address, s.queue)
}

// fromAddress reports whether a delivery's `destination` header names address,
// for a source whose queue is called queue.
//
// Two forms besides the address itself were measured on the pinned Artemis: a
// publication to a fully qualified queue name carries the whole
// `address::queue`, and one through an acceptor that has a multicast prefix
// carries that prefix in front (`jms.topic.orders` through the image's port
// 5445). A prefix is the acceptor's configuration and not knowable here, so
// any text in front of the address is accepted.
//
// Except the queue's own name. A JMS queue that collides with a fan-out
// subscription is a queue of that name on an address of the same name, so its
// messages carry the queue name, and a subscription named like its topic
// (topic `orders`, subscription `orders`, queue `orders.orders`) put that name
// at the end of its own address: the prefix rule accepted the other
// application's messages. A publication of this source's own carries the
// address with a prefix in front at most, which ends with the queue name only
// when the prefix itself ends with `<topic>.` too.
//
// What is still undetected is a queue of this source's name on an address
// that ends with this source's address and is not that name (`eu.orders`
// holding a queue `orders.billing`), which takes another application naming
// its queue after this subscription on such an address.
func fromAddress(dest, address, queue string) bool {
	dest, _, _ = strings.Cut(dest, activemq.FQQN)
	if queue != address && strings.HasSuffix(dest, queue) {
		return false
	}
	return strings.HasSuffix(dest, address)
}

// refused reports whether [Source.refuseForeign] has ended this source.
func (s *Source) refused() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.refusal != nil
}

// refuseForeign ends subscription `which` for good: its queue is another
// address's, and every subscription this source could make attaches to the
// same queue.
//
// The refusal is recorded and the buffer is swapped, which wakes a parked
// fetch. That fetch, or the next one, retires the subscription with an
// UNSUBSCRIBE under subMu ([Source.ensureSubscribed]) and reports the
// refusal. The pump does not retire it itself: it holds no subMu, and the
// UNSUBSCRIBE gives the other application's messages back as they were.
// Measured, after an UNSUBSCRIBE their own consumer receives them with
// `redelivered: false`, where a dropped connection would count a delivery
// attempt against each of them on every restart of a consumer that fails
// here.
func (s *Source) refuseForeign(which uint64, dest string) {
	err := fmt.Errorf("%w: %s delivered a message published to %q, and this subscription's address is %q",
		errForeignQueue, s.dest, dest, s.address)
	s.mu.Lock()
	first := s.subGen == which && s.refusal == nil
	if first {
		s.refusal = err
	}
	s.mu.Unlock()
	if first {
		s.swapBuffer()
	}
}

// drain reads one subscription's channel into its overflow and does nothing
// else, so that go-stomp's process loop -- and with it this connection's
// heart-beats, receipts and acknowledgements -- never waits on a caller who is
// not fetching (overflow.go).
//
// It exits when the channel closes, when the pump has stopped, when
// [Source.abandon] says that nothing can come, or when Close lets the pumps go,
// and it ends the queue on the way out so that the pump takes what is left and
// then stops too. Its only wait is a queue holding the broker's whole window,
// which a broker that honours the window it was asked for never fills.
func (s *Source) drain(sub *gostomp.Subscription, q *overflow) {
	defer s.pumpsWG.Done()
	defer q.end()
	for {
		m, ok := s.next(sub, q)
		if !ok {
			return
		}
		if m == nil {
			continue
		}
		if !q.put(m, s.stopPumps) {
			return
		}
	}
}

// next is the subscription's next message, or false once its channel closes,
// its queue is finished, or Close has let the pumps go.
func (s *Source) next(sub *gostomp.Subscription, q *overflow) (*gostomp.Message, bool) {
	select {
	case m, ok := <-sub.C:
		return m, ok
	case <-q.done():
		return nil, false
	case <-s.stopPumps:
		return nil, false
	}
}

// reportTerminal records subscription `which`'s terminal error, repairs this
// source only when that subscription is still the live one, and reports whether
// the pump that read the error is finished.
//
// # Why the record is unconditional and the repair is not
//
// The pump is this driver's only carrier of the broker's sentence: an ERROR
// frame's `message` header is the whole of what STOMP says about a refusal, and
// [Source.socketDied] drops the CAUSE deliberately so that a synthetic `EOF`
// cannot displace `AMQ339001 Destination does not exist`. That made the pump's
// authority to speak revocable by the other observer of the same event, and the
// revocation happens on a different goroutine with no ordering between them:
// both brokers write the ERROR frame and then close the socket, `watchedConn`
// fires [Source.socketDied] INLINE on go-stomp's reader goroutine one read
// later, and `socketDied` clears `sub2` -- so the next fetch re-subscribes,
// [Source.subscribe] bumps `subGen`, and the pump that is still carrying the
// sentence five goroutine hops behind (`readLoop` -> `processLoop` ->
// `Subscription.readLoop` -> `sub.C` -> [Source.drain]) was superseded before
// it could speak.
// The sentence was then discarded, `lastErr` stayed nil, and the fetch reported
// its own deadline. Measured, and with the sentence named in the counter that
// dropped it.
//
// What a superseded pump may NOT do is repair: the connection and the
// subscription belong to a later generation, so dropping either takes away the
// one that works -- which is the damage and the specification are
// about, one hop along -- and swapping the buffer would strand whatever the
// LIVE subscription has already buffered, because STOMP has no per-delivery
// redelivery and an unacknowledged delivery comes back only on a reset.
// So it remembers and keeps reading, and the fetch that
// superseded it reads `lastErr` when its own call returns -- at its own deadline
// in the worst case, which is bounded by the caller's context and is the one
// thing this shape gives up. Waking it would mean closing the buffer, and that
// buffer is the LIVE subscription's.
//
// `false` therefore means "not yours to end": only the pump that repaired the
// source stops reading.
//
// # The live subscription is the newest one on the connection the source holds
//
// conn is the connection subscription `which` is on. Once a death notice has
// forgotten it ([Source.socketDied]) the source may dial a replacement before
// it subscribes again, and `subGen` moves only at that subscribe: a question
// under Config.VerifyQueueAddress sits between the two. A pump that read its
// terminal message in that gap was the live one by generation alone, and its
// repair dropped the connection the fetch had just dialled. The fetch's
// SUBSCRIBE then met a closed connection, the fetch failed, and the next one
// had to dial again. Measured:
//
//	the re-dialling fetch returned activemq: fetch topic=orders
//	subscription=workers: Unavailable: connection closed; redials=1
//	SUBSCRIBE frames=1
//
// So a pump whose connection the source no longer holds, while it holds
// another, is superseded too.
func (s *Source) reportTerminal(which uint64, conn *gostomp.Conn, err error) bool {
	s.mu.Lock()
	current := s.subGen == which && (s.conn == nil || s.conn == conn)
	closed, dropped := s.closed, s.dropped == which
	s.mu.Unlock()
	switch {
	case closed:
		// The specification has already decided what every later call answers, so there
		// is nothing to report and nothing to repair.
		return false
	case current:
		return s.fail(which, conn, err)
	case dropped:
		// The connection this subscription was on is one this source
		// dropped itself ([Source.unsubscribe]), and the error says so and
		// nothing more.
		return false
	default:
		s.remember(err)
		return false
	}
}

// fail records a subscription's terminal error and wakes a parked fetch.
//
// An ERROR frame is fatal to the CONNECTION on both brokers -- measured: the
// broker closes the socket after it -- so the connection is dropped here and
// the next fetch dials a new one. The backend is NOT told, and the paragraph
// below is the whole reason; this comment used to say the opposite of its own
// body, and the two call sites that did tell the backend were a defect.
//
// which and conn are the failed subscription's generation and connection. The
// repair is decided again under mu and made in that same step: the connection
// forgotten, every token invalidated, the error recorded and the buffer
// replaced. A subscription the next fetch installs takes mu, so it comes before
// all of that, and then this is not the live subscription's repair, or after
// it, and then none of it touches the new subscription. The check
// [Source.reportTerminal] made has let mu go, and a re-subscribing fetch could
// dial, subscribe and hand out deliveries before this ran; the repair then
// invalidated those deliveries and dropped what the new subscription had
// buffered, which the broker gives back only on a reset. Measured, with the
// window held open by calling this after the replacement had subscribed:
//
//	after fail(old): sub2 live true, holds replacement true; Ack of the
//	handed-out delivery: iqmq: lease lost; next fetch n=0
//
// So a subscription that is no longer the live one only records the error, as
// a superseded pump does, and fail reports false: only the pump that repaired
// the source stops reading. The connection this drops is conn, while the
// source still holds it. One a death notice has forgotten is left for go-stomp
// to close ([Source.socketDied]).
func (s *Source) fail(which uint64, conn *gostomp.Conn, err error) bool {
	// The connection is THIS SOURCE's, so a death here is this source's to
	// repair and not the backend's: telling the backend would invalidate
	// every other handle's deliveries for a socket none of them was using.
	// What the backend is told is a death of ITS connection, which a source
	// meets only through the liveness check in `subscribe` -- and which that
	// check reports by RETURNING the error rather than by tearing anything
	// down, because `Backend.connection` is read-only.
	s.mu.Lock()
	if s.subGen != which || (s.conn != nil && s.conn != conn) {
		s.mu.Unlock()
		s.remember(err)
		return false
	}
	s.lost, s.replacing = true, false
	drop := s.conn
	s.conn, s.sub2 = nil, nil
	s.table.InvalidateAll()
	if err != nil && s.lastErr == nil {
		s.lastErr = err
	}
	old := s.replaceBufferLocked()
	s.mu.Unlock()
	if drop != nil {
		_ = drop.MustDisconnect()
	}
	s.discardBuffer(old)
	return true
}

// remember records the terminal error a fetch should report once.
func (s *Source) remember(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.lastErr == nil {
		s.lastErr = err
	}
	s.mu.Unlock()
}

// claimSlot takes a token for one delivery, WAITING for a slot rather than
// throwing the delivery away when every slot is in use.
//
// The wait is this driver's backpressure reaching the last place that did not
// apply it. The pump already blocks on a full buffer -- that is what `Push`
// blocking means, and the broker's own window is what stops the broker
// (overflow.go) -- and the token table was the one bound that answered
// exhaustion by dropping.
// A dropped delivery is not "left with the broker" in any useful sense: STOMP
// has no per-delivery requeue on either broker, so it comes back only when the
// subscription is RESET, and a long-lived consumer never resets. It is a lost
// message.
//
// The specification found this and made the table twice the buffer, which
// lowers the odds and does not remove the path: the caller's unsettled
// holdings are bounded by nothing, so no finite table is safe. Measured
// against Artemis with `prefetch=8` and two competing consumers, the table
// still reached 16 of 16 and `groups/competing-consumers` lost six of forty
// messages -- the LAST six, with both consumers then idle for the whole
// deadline because the broker considered them dispatched.
//
// Blocking here cannot deadlock against the settlement that would free a
// slot: go-stomp's `Conn.Ack` does not wait for a receipt, and the process
// loop that writes its frame is kept reading by the drain, not by this
// goroutine. It once was this goroutine, and then an acknowledgement waited in
// go-stomp's twenty-slot write queue for a loop this wait had stopped.
//
// # It does not poll, and the exits are not the RabbitMQ driver's
//
// This was a 500-microsecond poll, because `driverkit.TokenTable` had no
// release signal to wait on. It has one now
// ([driverkit.TokenTable.ClaimOrWait]): the
// table waits on a broadcast that every release closes, and it decides the
// claim and starts that wait inside ONE critical section, so there is no
// ordering here for a caller to get wrong. An earlier design
// exposed the channel through a separate accessor the caller had to read
// BEFORE retrying its claim; the gap between the two was a lost wakeup, and withdrew it. A read-then-claim sequence must not come
// back.
//
// `drivers/rabbitmq`'s equivalent waits on four things, and only two of them
// have a counterpart here, because a stomp source owns its OWN socket
//
//	rather than sharing the backend's channel:
//
//	 - The release broadcast, which is the one that makes the wait end for the
//	   reason the wait exists.
//	 - The pump's context, which is kept for the same reason `Push` is given
//	   one and is NOT what ends this wait: `subscribe` starts the pump with
//	   `context.WithoutCancel`, whose `Done` channel is nil, so this case can
//	   never fire while the only caller is the pump. It is here so that a
//	   future caller with a cancellable context is honoured rather than as an
//	   exit this driver relies on.
//
// The two RabbitMQ cases with no counterpart are the second `NotifyClose`
// listener and `s.closed`, and in both cases the release broadcast IS the
// edge:
//
//   - A dead SOCKET. RabbitMQ needs a second close listener because the pump
//     is the only reader of the first one and the pump is the goroutine parked
//     here. Here the socket is watched independently (watch.go), the notice
//     runs on go-stomp's own reader goroutine, and [Source.socketDied]
//     invalidates the whole table before it drops the connection -- so the
//     death is reported by a goroutine that is not this one, and
//     `InvalidateAll` closes the broadcast.
//   - A SUPERSEDED subscription and a CLOSING source. Every path that bumps
//     `subGen` or sets `closed` invalidates the table first or immediately
//     after: [Source.reset] (bump, then `InvalidateAll`), [Source.Close]
//     (`closed`, then a Drain that releases every buffered token, then
//     `InvalidateAll`), [Source.fail], [Source.socketDied],
//     [Source.connectionLost] and the retire in [Source.ensureSubscribed]
//     (bump, then `InvalidateAll`). `subscribe`'s own bump installs a new
//     subscription and follows one of those. So the wake always arrives and
//     the `current` re-check below is what turns it into a refusal.
//
// A second exit for each of those would be one no mutation could
// kill, which the contributor notes calls an instrument nobody has watched fail.
// What IS watched is the claim above:
// `TestASlotWaitEndsWhenTheSubscriptionIsReset` and
// `TestASlotWaitEndsWhenTheSourceCloses` both park the pump here and both go
// red when the broadcast is not waited on.
func (s *Source) claimSlot(ctx context.Context, h *held, which uint64) (uint64, bool) {
	if token, ok := s.table.Claim(h); ok {
		return token, true
	}
	s.tokenWaits.Add(1)
	for {
		s.mu.Lock()
		current := s.subGen == which && !s.closed && s.conn == h.conn
		s.mu.Unlock()
		if !current {
			return 0, false
		}
		// The claim and the start of the wait happen together, under the
		// table's own lock, so a release landing between them is impossible
		// rather than merely unlikely. A wake is not a claim, so the loop
		// re-checks the subscription before it claims again.
		token, ok, err := s.table.ClaimOrWait(ctx, h)
		if ok {
			return token, true
		}
		if err != nil {
			return 0, false
		}
	}
}

// deliveryFor builds one DriverDelivery, or reports that the message is not
// being handed over.
func (s *Source) deliveryFor(ctx context.Context, conn *gostomp.Conn, m *gostomp.Message, which uint64, gen uint32) (mq.DriverDelivery, bool) {
	h := &held{msg: m, conn: conn, subGen: which, gen: gen}
	var f protocol.Fields
	readFields(&f, m)
	var raw mq.Message
	po := s.b.cfg.protocolOptions()
	po.Limits = s.b.Capabilities().Limits()
	if err := s.proto.Restore(&raw, &f, po); err != nil {
		s.giveBack(ctx, h, err)
		return mq.DriverDelivery{}, false
	}
	raw.Body = m.Body
	if s.b.cfg.Broker == activemq.Classic && m.Header != nil && m.Header.Get(amqpNativeHeader) == "true" {
		// An AMQP 1.0 publication, whose body Classic hands over encoded.
		// It used to reach the caller as the body, with nothing to say so
		// (TestAClassicDeliveryOfAnAMQPPublicationCarriesItsPayload).
		body, err := nativeBody(m.Body)
		if err != nil {
			s.giveBack(ctx, h, err)
			return mq.DriverDelivery{}, false
		}
		raw.Body = body
	}
	if s.b.cfg.Broker == activemq.Classic {
		// Before the unwrap, because a header that comes out of an envelope
		// goes back into one when the message is published again.
		dropMessageType(&raw)
	}
	// The two arguments are deliberately DIFFERENT messages: the specification recorded
	// that `Envelope.Unwrap` must not be given the same pointer twice, and
	// the shape of the defect is that the decode reads the body it is
	// overwriting.
	msg := mq.Message{}
	if err := s.envelope.Unwrap(&msg, &raw); err != nil {
		s.giveBack(ctx, h, err)
		return mq.DriverDelivery{}, false
	}
	token, ok := s.claimSlot(ctx, h, which)
	if !ok {
		// The source is closing or this pump has been superseded. The
		// delivery stays unacknowledged, and a reset is what brings it
		// back -- which is the one case where "the broker has it" is true.
		return mq.DriverDelivery{}, false
	}
	// Attempt is ZERO here, which is its own documented answer: "the
	// broker does not count attempts". Measured on both brokers, a STOMP
	// delivery carries no `delivery-count`, no `JMSXDeliveryCount` and no
	// `_AMQ_DELIVERY_COUNT` -- and the `redelivered` header is not even a
	// reliable boolean: measured on Artemis, the redelivery a REQUEUE
	// produces arrives with `redelivered: false`, and only one after a
	// reconnection arrives with true.
	//
	// Reporting 1 and 2 from that boolean was this driver's first answer and
	// it was worse than zero: the specification's `nack/immediate-redelivery` compares
	// the redelivery's attempt against the first delivery's and read "the
	// redelivery reports attempt 1 after a first delivery at 1", because
	// Artemis had said the redelivery was not one. A caller cannot tell that
	// 1 from a first delivery's. Zero says truthfully that the number is not
	// available, which is what makes a `MaxAttempts` policy above this
	// driver refuse to act rather than act on a number the wire never
	// carried; the boolean itself travels on `DeliveryInfo.Redelivered`, for
	// what it is worth.
	const attempt = 0
	return mq.DriverDelivery{
		Message: &msg,
		Info: mq.DeliveryInfo{
			Topic:        s.topic,
			Source:       s.dest,
			Subscription: s.sub,
			ReceivedAt:   s.b.now(),
			// Attempt: zero, meaning unavailable. See above.
			Attempt:     uint32(attempt),
			Redelivered: f.Redelivered,
		},
		Token: token,
		Gen:   gen,
		Ref:   m,
	}, true
}

// giveBack answers a delivery this driver cannot decode, so that it stops
// holding the consumer's credit.
//
// It is not handed over and it is not acknowledged: an ACK would destroy it,
// and the specification makes an undecodable body the caller's to see rather
// than the driver's to discard. So the delivery goes where the settler's own
// `Nack(NackDeadLetter())` would send it:
//
//   - with Config.DeadLetterTopic set, a copy is published there and the
//     original is acknowledged only once the copy's RECEIPT arrives, on the
//     backend's connection and not this source's, whose process loop this
//     pump is part of;
//   - on Classic with no topic, a NACK frame, which Classic treats as a
//     POISON_ACK and hands to its own dead-letter strategy (ActiveMQ.DLQ by
//     default).
//
// Artemis with no topic has no frame that gives a delivery back without
// destroying it -- a NACK there is an acknowledgement -- and Classic has none,
// with a topic or without, for one it will not settle ([classicRefuses]). Such
// a delivery stays unacknowledged, as does one whose dead-letter copy failed,
// and holds its part of the window until the subscription goes. [Source.keep]
// counts what they hold between them, and says so once it is all of it.
//
// One that Classic will not settle is not copied to the topic: the original
// would stay in the queue, and be copied again at every redelivery. A STOMP
// client has one other way to take a message out of a queue, an `ack:auto`
// subscription whose selector names it, and the driver does not use it. No
// name a selector has is one message's alone. Measured on 6.2.0, such a
// subscription also took messages this source could decode, one of them in a
// handler's hands, and lost some when a connection dropped as they came.
//
// The copy ends when the source closes. The pump's context never does, and
// Close waits for the pump, so a broker that never answered the copy held
// Close for the whole of the receipt timeout. A copy cut short is one that
// failed: the delivery is not acknowledged and the broker redelivers it once
// the subscription goes.
//
// The ACK or NACK is a settlement like a caller's, so it goes through
// [settler.write] and its staleness check. A requeue of another delivery
// during the copy's round trip resets the subscription h came from, and the
// ACK used to go out after the requeue's UNSUBSCRIBE and new SUBSCRIBE, naming
// a delivery the broker had taken back. It is refused now: the reset brings
// the delivery back and it is dead-lettered a second time, the cost the
// settler's own dead-letter route states. A frame that gives up waiting for
// room in go-stomp's write queue leaves the delivery unacknowledged the same
// way, and holds the pump for no longer than [Backend.room] allows.
func (s *Source) giveBack(ctx context.Context, h *held, cause error) {
	s.undecodable.Add(1)
	ctx, cancel := s.untilClosed(ctx)
	defer cancel()
	settle := (*gostomp.Conn).Nack
	switch {
	case classicRefuses(s.b.cfg.Broker, h.msg):
		s.keep(h, kept{immovable: 1})
		return
	case s.b.cfg.DeadLetterTopic != "":
		if err := s.copyOut(ctx, h.msg, "undecodable: "+cause.Error()); err != nil {
			s.keep(h, kept{undecodable: 1, failed: err})
			return
		}
		settle = (*gostomp.Conn).Ack
	case s.b.cfg.Broker != activemq.Classic:
		s.keep(h, kept{undecodable: 1})
		return
	}
	_, err := s.set.write(ctx, h, settle)
	if errIsLeaseLost(err) {
		// Refused because its subscription had gone, which StaleSettlements
		// counts for every settlement. Any other failure is left to the pump,
		// which reads the connection's death.
		s.stale.Add(1)
	}
	if err != nil {
		s.keep(h, kept{undecodable: 1, failed: err})
	}
}

// copyOut publishes m, a message with no decoded form, to
// Config.DeadLetterTopic, and returns once the broker has it or it failed.
//
// It is the raw frame body, unlike the settler's copy (deadLetterCopy), which
// publishes the decoded message. The sink wraps these bytes once more under
// MetadataPortableEnvelope, and that is the point: the bytes that failed to
// decode reach the dead-letter topic intact, inside an envelope a consumer
// there CAN decode, rather than as a second copy of the same undecodable frame.
func (s *Source) copyOut(ctx context.Context, m *gostomp.Message, reason string) error {
	snk, err := s.deadLetterSink(ctx)
	if err != nil {
		return err
	}
	out := &mq.Message{Body: m.Body}
	out.Headers.Add(DeadLetterReasonHeader, []byte(reason))
	out.Headers.Add(DeadLetterAttemptHeader, []byte("0"))
	return snk.Publish(ctx, out, nil)
}

// untilClosed is ctx, ended as well when the source closes.
func (s *Source) untilClosed(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-s.closing:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// readFields reads a delivery's frame headers into the shared mapping's form.
func readFields(f *protocol.Fields, m *gostomp.Message) {
	f.Reset()
	if m.Header == nil {
		return
	}
	for i := range m.Header.Len() {
		k, v := m.Header.GetAt(i)
		switch k {
		case "content-type":
			f.ContentType = v
		case "message-id":
			f.MessageID = v
		case "correlation-id":
			f.CorrelationID = v
		case "reply-to":
			f.ReplyTo = v
		case "redelivered":
			f.Redelivered = v == "true"
		case "persistent":
			f.Durable = v == "true"
		case "priority":
			if n, err := strconv.Atoi(v); err == nil && n >= 0 && n <= 255 {
				f.Priority, f.HasPriority = uint8(n), true
			}
		case "expires":
			if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
				f.Expiry = millis(n)
			}
		case "timestamp":
			if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
				f.Timestamp = millis(n)
			}
		default:
			if protocol.ReservedFrameHeader(k) {
				// A header the protocol or the broker owns, which the
				// mapping reads through its own named fields. Carrying it
				// into the caller's headers would put `subscription: 1` and
				// `ack: 1082,1088` in a message.
				continue
			}
			f.Props = append(f.Props, protocol.Entry{Key: k, Text: v, Kind: protocol.Text})
		}
	}
}

// Fetch hands over buffered deliveries.
//
// A fetch parked on a buffer that a reset replaced ([Source.reset], the
// requeue) goes on waiting on the new one. The swap is what wakes it, and a
// wake with nothing recorded and the source open is not a failure: it read as
// the connection's death and returned `Unavailable`, and Run, which returns
// the error a fetch returns, ended at the first requeue its own handler made.
func (s *Source) Fetch(ctx context.Context, dst []mq.DriverDelivery) (int, error) {
	if err := s.b.CheckOpen(ctx); err != nil {
		return 0, err
	}
	for {
		n, err := s.fetchOnce(ctx, dst)
		if !errors.Is(err, errBufferReplaced) {
			return n, err
		}
	}
}

// errBufferReplaced is [Source.fetchOnce]'s answer when its buffer was replaced
// before it waited, or while it waited with no reason recorded and the source
// still open, which is a reset; [Source.Fetch] then starts again with the new
// buffer. It never leaves Fetch.
var errBufferReplaced = errors.New("iqmq/activemq/stomp: the buffer was replaced under a fetch")

// fetchOnce is one wait on the live buffer.
//
// It takes the buffer before it asks whether the source is subscribed. Whatever
// ends a subscription records that first and closes the buffer after
// ([Source.swapBuffer]), so the fetch either gets the answer or holds the
// buffer that is closed. Taken after the question, the buffer could be the
// fresh one that an end had just put there. Nothing fills or closes that one
// until a fetch subscribes again, and the fetch that would have was waiting on
// it: Run gives its fetch no deadline, so the consumer received nothing more
// while Run went on and the client reported itself Ready. Measured, with busy
// consumers whose connections the server dropped again and again:
//
//	401847 drops, 22 consumers stopped for good
//
// A buffer that has been replaced by the time the question is answered belongs
// to a subscription that has gone, and this fetch may have replaced it itself
// to subscribe again. What it still holds and the error its pump recorded are
// not this fetch's answer, so the fetch starts again. Every new start takes
// another replacement. The fetch can make that one itself, at the price of a
// new connection each time, so it cannot spin, but nothing pauses it either:
// with a broker that ends each connection as it is made, one fetch can dial
// several times.
func (s *Source) fetchOnce(ctx context.Context, dst []mq.DriverDelivery) (int, error) {
	buf := s.buffer()
	// A subscription whose connection died is re-established here rather
	// than by the supervisor, for the reason `drivers/amqp10` gives: the
	// generation bump and the invalidation are EAGER because they are the
	// correctness half, and the re-subscribe is lazy because the next fetch
	// is the first thing that needs it.
	if err := s.ensureSubscribed(ctx); err != nil {
		// What the pump recorded about the connection that died is reported
		// first. A source that may not re-dial (NoReconnect, or a spent
		// ReconnectAttempts budget) fails HERE on every fetch after the
		// death, so a terminal error left for the branch below would never be
		// read, and the broker's own sentence -- the only diagnosis STOMP has
		// -- would be replaced by "the source does not reconnect". The pump
		// may not have read it yet, so it is waited for ([Source.awaitTerminal]).
		if terminal := s.awaitTerminal(ctx); terminal != nil {
			return 0, s.terminalError(terminal)
		}
		return 0, err
	}
	if s.buffer() != buf {
		return 0, errBufferReplaced
	}
	n, err := buf.Fetch(ctx, dst)
	if n > 0 {
		return n, nil
	}
	if s.refused() {
		// The pump found that this subscription's queue is another
		// address's ([Source.refuseForeign]). The subscription is given back
		// now, by the retire in ensureSubscribed, and not at the next fetch:
		// a consumer told Conflict may never make one, and until then the
		// other application's messages are held here.
		return 0, s.ensureSubscribed(ctx)
	}
	if terminal := s.takeErr(); terminal != nil {
		return 0, s.terminalError(terminal)
	}
	if err == nil {
		return 0, nil
	}
	if spent := s.windowSpent(); spent != nil && errors.Is(err, mq.ErrClosed) {
		// The pump closed the buffer because nothing more will come into it
		// ([Source.keep]).
		return 0, spent
	}
	// A buffer that was CLOSED while this fetch was parked is a buffer that
	// was replaced, and any reason for it was already taken above: the
	// specification makes ErrClosed the answer only when the SOURCE is
	// closed. With no reason, the replacement was a reset, a requeue or a
	// retire, which is this driver's own doing and no failure, so the fetch
	// waits on the new buffer. Only a buffer that could not be replaced (the
	// fresh one failed to build) is still reported, as a retryable failure.
	s.mu.Lock()
	closed, replaced := s.closed, s.pending != buf
	s.mu.Unlock()
	if !closed && errors.Is(err, mq.ErrClosed) {
		if replaced && ctx.Err() == nil {
			return 0, errBufferReplaced
		}
		return 0, s.b.errs.MapNet(mq.OpFetch, s.topic, s.sub, gostomp.ErrClosedUnexpectedly, false)
	}
	return 0, s.b.errs.MapNet(mq.OpFetch, s.topic, s.sub, err, false)
}

// terminalError maps a terminal error the pump recorded for a fetch.
func (s *Source) terminalError(terminal error) error {
	if isConnGone(terminal) {
		return s.b.errs.MapNet(mq.OpFetch, s.topic, s.sub, terminal, false)
	}
	return s.b.errs.Map(mq.OpFetch, s.topic, s.sub, terminal)
}

// awaitTerminal is the terminal error the pump recorded, waiting for the pump
// of a subscription that has gone when it has not stopped yet.
//
// A broker's ERROR frame reaches this source twice, on two goroutines: the
// socket's death notice ([Source.socketDied]) marks the connection lost at
// once, and the pump reads the frame a few hops later and records the
// sentence. A fetch between the two found the source refusing to re-dial and
// nothing recorded, and reported the refusal in place of the broker's reason:
// on a NoReconnect source against the in-process server, 28 runs in 100, and
// 79 under the race detector. So with
// nothing recorded and no live subscription, the fetch waits for the dead
// subscription's pump, under its own context. That pump stops once its socket
// has died: go-stomp took its SUBSCRIBE ([Backend.taken]), so it hands it a
// terminal message, and the overflow puts that message ahead of every delivery
// still queued. A pump started for a SUBSCRIBE go-stomp had not taken never
// stopped, and held every such fetch until the fetch's own context ended.
//
// The buffer is closed first ([Source.swapBuffer]), because the pump may be
// parked pushing into it and nothing fetches from it while the source cannot
// subscribe: every delivery in it came over the connection that died and can
// no longer be settled. subMu is held for the decision and the swap, so that
// no new subscription can start filling the buffer in between.
func (s *Source) awaitTerminal(ctx context.Context) error {
	if err := s.takeErr(); err != nil {
		return err
	}
	if done := s.deadPump(ctx); done != nil {
		select {
		case <-done:
		case <-ctx.Done():
		}
	}
	return s.takeErr()
}

// deadPump is the done channel of the pump of a subscription that has gone,
// or nil when there is none still running or ctx ended while subMu was held
// elsewhere. It closes the buffer that pump may be parked on.
func (s *Source) deadPump(ctx context.Context) <-chan struct{} {
	if s.lockSub(ctx) != nil {
		return nil
	}
	defer s.unlockSub()
	return s.closeDeadBuffer()
}

// closeDeadBuffer swaps the buffer when there is no live subscription and the
// pump of the one that went is still running, and returns that pump's done
// channel; otherwise it does nothing and returns nil. Every delivery in that
// buffer came over a connection the source has let go and can no longer be
// settled, and the pump may be parked pushing one more into it, which only
// closing the buffer frees ([Source.awaitTerminal]). The caller holds subMu.
func (s *Source) closeDeadBuffer() <-chan struct{} {
	s.mu.Lock()
	done, live, closed := s.pumpDone, s.sub2 != nil, s.closed
	s.mu.Unlock()
	if done == nil || live || closed {
		return nil
	}
	select {
	case <-done:
		return nil
	default:
	}
	s.swapBuffer()
	return done
}

// takeErr returns and clears the terminal error the pump recorded.
func (s *Source) takeErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.lastErr
	s.lastErr = nil
	return err
}

// ensureSubscribed re-sends the SUBSCRIBE frame when there is no live
// subscription and the source is not closing.
func (s *Source) ensureSubscribed(ctx context.Context) error {
	if s.subscribed() {
		return nil
	}
	if err := s.lockSub(ctx); err != nil {
		return s.b.errs.MapNet(mq.OpFetch, s.topic, s.sub, err, false)
	}
	defer s.unlockSub()
	s.mu.Lock()
	sub, closed, gen, refusal := s.sub2, s.closed, s.gen, s.refusal
	s.mu.Unlock()
	if closed {
		return errClosed
	}
	if sub != nil && gen == s.b.Generation() && refusal == nil {
		// A reset or another fetch subscribed while this one waited.
		return nil
	}
	if err := ctx.Err(); err != nil && refusal == nil {
		// lockSub takes a free lock whatever ctx says, and a retire with an
		// ended context drops the connection at once where an UNSUBSCRIBE
		// would do, which costs the next fetch a dial. The subscribe after it
		// would fail on ctx anyway. A refused subscription is still retired:
		// the source never subscribes again, so the drop costs nothing, and it
		// gives the other address's messages back now.
		return s.b.errs.MapNet(mq.OpFetch, s.topic, s.sub, err, false)
	}
	if sub != nil {
		// The backend's connection moved under it, or its queue turned out
		// to be another address's. This source's own connection may still
		// be up, so the subscription is retired rather than forgotten: one
		// left on the socket is a second consumer whose deliveries nothing
		// reads.
		s.settleMu.Lock()
		s.mu.Lock()
		retiring, conn := s.subGen, s.conn
		s.sub2 = nil
		s.subGen++
		s.mu.Unlock()
		s.settleMu.Unlock()
		// The retire is a reset, so it invalidates and swaps the buffer as
		// [Source.reset] does, and before the UNSUBSCRIBE for the same reason.
		// It did neither: a delivery handed out before it lost its lease
		// only when it was settled, and the deliveries still buffered were
		// handed out AFTER the UNSUBSCRIBE that gave them back, to be
		// processed and then redelivered.
		s.table.InvalidateAll()
		s.swapBuffer()
		s.retire(ctx, conn, sub, retiring)
	}
	if refusal != nil {
		return s.b.errs.Map(mq.OpFetch, s.topic, s.sub, refusal)
	}
	if sub == nil {
		// The subscription went with its connection: a death notice forgot it
		// ([Source.socketDied]) or the client's repair dropped it
		// ([Source.connectionLost]). Its pump empties the buffer when it reads
		// the subscription's terminal message ([Source.fail]), and until then
		// the buffer is closed here, before the subscribe, as the retire above
		// closes it. A consumer that was behind had a full buffer and its pump
		// parked pushing one more delivery into it, so the pump could not read
		// that message: this fetch re-subscribed and then handed out what the
		// dead connection had buffered, none of it settleable, and the broker
		// redelivered each on the new subscription after its handler had run.
		// Measured, prefetch 4 with the socket dropped and no fetch between:
		//
		//	after the source's socket died with a full buffer, the fetches that
		//	re-subscribed handed out 5 deliveries that came over the dead
		//	connection, and the Ack of each reports iqmq: lease lost
		s.closeDeadBuffer()
	}
	return s.subscribe(ctx)
}

// lockSub takes subMu, or returns ctx's error when ctx ends first.
//
// A free lock is taken even when ctx has already ended, so that a caller
// meeting no contention behaves exactly as it did with a plain Lock: what its
// context then decides is decided by the operation itself.
func (s *Source) lockSub(ctx context.Context) error {
	select {
	case s.subMu <- struct{}{}:
		return nil
	default:
	}
	select {
	case s.subMu <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// unlockSub lets subMu go.
func (s *Source) unlockSub() { <-s.subMu }

// subscribed reports whether the live subscription is current, without
// waiting for a subscribe in progress: it is every fetch's first question.
func (s *Source) subscribed() bool {
	s.mu.Lock()
	live, gen := s.sub2 != nil && !s.closed && s.refusal == nil, s.gen
	s.mu.Unlock()
	return live && gen == s.b.Generation()
}

// retire unsubscribes a subscription this source no longer uses, and drops the
// connection when the broker cannot be shown to have let it go.
//
// An UNSUBSCRIBE that failed for any reason but the socket's death leaves the
// subscription in doubt, and a subscription in doubt is one the broker may
// still be dispatching to. Dropping the connection is the one answer that ends
// it for certain, and it is what a requeue wants anyway: the broker takes back
// every unacknowledged delivery on a socket that goes. A receipt that did not
// come within the bound [Source.unsubscribe] puts on the wait is the common
// case, and that wait has dropped the connection already.
//
// conn is the connection sub is on, read with sub under s.mu. When it is nil
// the source has let that connection go already, and the subscription went
// with it.
//
// go-stomp's ErrCompletedSubscription is the connection's death. go-stomp
// answers it for a subscription that has already ended, and one this source
// unsubscribes only once ends before that only with its connection: go-stomp's
// process loop has handed it its last message and has not yet reached the
// disconnect whose close notice tells this source. The death is reported here
// ([Source.socketDied]), so that the subscribe after the retire dials again,
// as a reconnection. It used to be taken for an UNSUBSCRIBE in doubt, and the
// connection was replaced as one the source had let go itself. Read as nothing
// left to unsubscribe, as Close reads it, the connection stays held and the
// requeue subscribes on it again: go-stomp never sends that SUBSCRIBE, its
// reader for the subscription stays blocked for good, and Close waits
// libraryCloseWait for its pump. Measured, with go-stomp's loop held between
// the two:
//
//	the requeue subscribed again on the connection go-stomp was ending;
//	Close took 1.001s, and go-stomp's reader for that subscription is still
//	running after it
func (s *Source) retire(ctx context.Context, conn *gostomp.Conn, sub *gostomp.Subscription, which uint64) {
	if conn == nil {
		return
	}
	cut, err := s.unsubscribe(ctx, conn, sub, which)
	switch {
	case errors.Is(err, gostomp.ErrCompletedSubscription):
		s.socketDied(conn)
	case !cut && err != nil && !isConnGone(err):
		s.replaceConnection()
	}
}

// unsubscribe sends sub's UNSUBSCRIBE on conn and waits for the broker's
// receipt until ctx ends or Config.ReceiptTimeout has passed, whichever is
// first. It reports whether it dropped conn to end the wait, and Unsubscribe's
// own error.
//
// go-stomp's Unsubscribe takes no context and has no timer of its own here
// ([Backend.dialOne] says why), so the bound is this method's, and the caller
// holds subMu across it: a requeue or a fetch with a short deadline used to
// wait out a slow broker's answer whatever its deadline said. When the bound
// ends first conn is dropped, which hands the subscription the connection's end
// and so ends the wait, with the same certainty as a receipt that never came.
// The drop runs on the goroutine [context.AfterFunc] starts, and unsubscribe
// waits for it before it returns. which is sub's generation, recorded as
// dropped ahead of the drop: the error its pump then reads is the drop's, and a
// fetch that reported it would report a failure nothing outside this source
// caused (a Conflict lost to it, measured).
//
// A bound that ends after Unsubscribe has returned, and before the callback can
// be stopped, finds answered set and drops nothing: the wait it would end is
// over, and it used to cost a connection that was working a re-dial. A ctx
// that has ended already drops conn without an UNSUBSCRIBE, which the drop
// would race: go-stomp v3.2.1's Unsubscribe on a connection already closed
// closes the subscription's channel on the caller's goroutine while the
// library's reader may still be sending a delivery on it (see [Backend.ask]).
// answered and cut are guarded by s.mu.
//
// A drop lets the connection go first when the source still holds it, as a
// connection this source lets go itself ([Source.replaceConnection]), so that
// the close's death notice leaves it alone ([Source.connection]): a requeue's
// drop is not a lost connection, and NoReconnect must not refuse its
// replacement.
//
// go-stomp's ErrCompletedSubscription is returned as it came: the subscription
// had already ended with its connection, which Close reads as nothing left to
// unsubscribe and [Source.retire] as the connection's death.
func (s *Source) unsubscribe(ctx context.Context, conn *gostomp.Conn, sub *gostomp.Subscription, which uint64) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, s.b.cfg.ReceiptTimeout)
	defer cancel()
	if ctx.Err() != nil {
		s.mu.Lock()
		s.dropped = which
		if s.conn == conn {
			s.letGoLocked()
		}
		s.mu.Unlock()
		s.b.writerOf(conn).cut()
		return true, nil
	}
	answered, cut := false, false
	finished := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(finished)
		s.mu.Lock()
		if answered {
			s.mu.Unlock()
			return
		}
		cut = true
		s.dropped = which
		if s.conn == conn {
			s.letGoLocked()
		}
		s.mu.Unlock()
		s.b.writerOf(conn).cut()
	})
	err := sub.Unsubscribe()
	s.mu.Lock()
	answered = true
	s.mu.Unlock()
	if !stop() {
		<-finished
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return cut, err
}

// Settler settles this source's deliveries.
func (s *Source) Settler() mq.Settler { return s.set }

// Close releases the source, unsubscribes, and unblocks a parked fetch.
//
// The order is the contract. The buffer is closed FIRST, so that a parked
// fetch wakes with ErrClosed rather than with whatever the unsubscribe did to
// the channel; the token table is invalidated SECOND, so that a pump parked
// waiting for a slot wakes and goes back to taking from its queue, where the
// wait at the end of Close can let it go; and only then is the subscription
// dropped, which is what makes the broker redeliver everything this consumer
// never acknowledged. A settlement racing the close is
// refused either way: `closed` is set before any of it, under settleMu, and
// [settler.begin] and [settler.conn] both read it.
func (s *Source) Close() error {
	s.settleMu.Lock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.settleMu.Unlock()
		return nil
	}
	s.closed = true
	sub, conn, which, dying := s.sub2, s.conn, s.subGen, s.dying
	s.sub2, s.conn, s.dying = nil, nil, nil
	s.mu.Unlock()
	s.settleMu.Unlock()
	s.once.Do(func() { close(s.closing) })
	buf := s.buffer()
	// Whatever the buffer still holds was never handed to a caller. Its
	// tokens are released so the accounting is clean; the messages
	// themselves stay unacknowledged, which is what makes the broker
	// redeliver them. Closing it is the one thing that wakes a pump parked
	// on a full buffer, and that pump has to be gone before the wait at the
	// end of Close can return. It once had to go before the unsubscribe as
	// well, when the pump was also the channel's reader and the
	// unsubscribe's RECEIPT sat behind it in go-stomp's process loop; the
	// drain reads the channel now.
	buf.Drain(func(d *mq.DriverDelivery) { _ = s.table.Release(d.Token) })
	_ = buf.Close()
	// The table goes next, for the same reason. A caller holding every token
	// leaves the pump parked in [Source.claimSlot], settling the held
	// deliveries cannot free it because a closed source refuses settlements,
	// and that wait does not watch stopPumps -- so invalidating is what wakes
	// the parked claim, the pump sees `closed`, and it goes back to taking
	// from its queue until Close lets it go. Before the drain existed that
	// parked pump also stopped go-stomp's loop, the UNSUBSCRIBE's RECEIPT was
	// never read, and Close hung for ever, Backend.Close with it.
	s.table.InvalidateAll()
	var err error
	if sub != nil && conn != nil {
		// Unsubscribing is what returns the unacknowledged deliveries: the
		// broker redelivers everything this subscription held, marked
		// `redelivered`. A close that only dropped the socket would leave
		// them in the broker's delivering set until it timed out. A broker
		// that does not answer within Config.ReceiptTimeout has the
		// connection dropped under the wait, the one answer left, and Close
		// says the answer never came.
		//
		// go-stomp's ErrCompletedSubscription says the subscription had
		// already ended with its connection ([Source.retire]), so there was
		// nothing left to unsubscribe. go-stomp ends it on a goroutine of its
		// own a moment before the close notice that tells this source, and a
		// Close in between reported "Unknown: subscription is unsubscribed".
		cut, uerr := s.unsubscribe(context.Background(), conn, sub, which)
		switch {
		case cut:
			err = gostomp.ErrUnsubscribeReceiptTimeout
		case uerr != nil && !isConnGone(uerr) && !errors.Is(uerr, gostomp.ErrCompletedSubscription):
			err = uerr
		}
	}
	if conn != nil {
		// The polite DISCONNECT is what tells the broker to release this
		// subscription's delivering set rather than waiting for the socket
		// to time out, which is what makes everything this consumer never
		// acknowledged available to the next one.
		if derr := conn.Disconnect(); derr != nil {
			_ = conn.MustDisconnect()
		}
	}
	// One bound for all that go-stomp still has to finish, as the backend's
	// repair bounds one connection.
	until := time.Now().Add(libraryCloseWait)
	if dying != nil {
		// A connection whose socket died is left for go-stomp to close
		// ([Source.socketDied]), which it does once its process loop has
		// handed out everything it read, and that needs the drains still
		// reading. The subscription's reader then hands over the last message
		// and closes the channel, which needs them too, and the pump stops
		// once its drain has seen the channel close. So every one in the
		// chain gets that time for its socket and its pump, and each is then
		// dropped whatever it has done. The waits come first and the drops
		// after, so that the loops still running carry on while Close waits
		// for another.
		for d := dying; d != nil; d = d.prior {
			s.b.writerOf(d.conn).settle(time.Until(until))
			awaitStopped(d.done, until)
		}
		for d := dying; d != nil; d = d.prior {
			_ = d.conn.MustDisconnect()
		}
	}
	// The pumps are let go only once the connections are gone. Until then
	// their drains have to keep reading, because the RECEIPTs the unsubscribe
	// and the disconnect wait for are read by the same go-stomp loop that
	// feeds their channels.
	//
	// They then get what is left of that time to end on their own. go-stomp
	// still has to hand a subscription what it had read of it and close its
	// channel, and its loop and its readers stay blocked for good when nothing
	// reads that. A subscription that Close came in the middle of making has
	// all of it to come: nothing unsubscribed it ([Source.subscribe]). Waiting
	// with no bound hung Close for ever on a broker that never answered:
	// go-stomp closes a channel only when its UNSUBSCRIBE is answered or its
	// connection goes, and not always then (see stopPumps).
	ended := make(chan struct{})
	go func() {
		s.pumpsWG.Wait()
		close(ended)
	}()
	awaitStopped(ended, until)
	close(s.stopPumps)
	<-ended
	s.dlmu.Lock()
	dl := s.dl
	s.dl = nil
	s.dlmu.Unlock()
	if dl != nil {
		if derr := dl.Close(); derr != nil && err == nil {
			err = derr
		}
	}
	s.b.forget(s, nil)
	if err != nil {
		return s.b.errs.Map(mq.OpClose, s.topic, s.sub, err)
	}
	return nil
}

// connectionLost invalidates everything this source was holding.
//
// It is the step that has to happen before anything else: from the instant the
// connection died every delivery this source handed out is stale, and a
// settlement carrying one must be refused rather than applied to whatever
// takes its place.
//
// The BACKEND's connection died, which for a source means the client is being
// repaired around it: its own connection goes too, so that the next fetch
// re-establishes both and a settlement in flight is refused rather than
// written to a subscription nothing will answer for.
//
// All of that is one use of mu, as in [Source.fail]. It used to be four, with
// the buffer swapped last, after the socket's close. The client can dial again
// before this returns and the next fetch subscribe again, and a close that took
// its time then had the swap throw away what the NEW subscription had buffered.
// Nothing was left to acknowledge those deliveries, so when they were the
// broker's whole window the consumer received nothing more, with Run still
// running and the client Ready.
func (s *Source) connectionLost(cause error) {
	s.mu.Lock()
	s.table.InvalidateAll()
	s.lost, s.replacing = true, false
	conn := s.conn
	s.conn, s.sub2 = nil, nil
	if cause != nil && s.lastErr == nil {
		s.lastErr = cause
	}
	old := s.replaceBufferLocked()
	s.mu.Unlock()
	// The buffer goes first, because only its close wakes a waiting fetch or
	// the pump [Source.Close] waits for, and the socket's can take seconds.
	s.discardBuffer(old)
	if conn != nil {
		s.b.writerOf(conn).cut()
	}
}

// reset is the requeue mechanism: unsubscribe, re-subscribe, and let the
// broker redeliver.
//
// It is the whole of this driver's answer to Nack, and the reason is
// measured rather than argued (doc.go): a STOMP NACK frame returns nothing on
// either broker. What DOES return a message is the subscription going away,
// so that is what a requeue does.
//
// Its cost is the one the capability note states: EVERY unacknowledged
// delivery of this subscription comes back, so every token issued before the
// reset is invalidated and a later settlement of one reports a lost lease.
//
// `which` is the subscription generation the requeued delivery came from, and
// a reset of any other is refused with [mq.ErrLeaseLost]. Two requeues of one
// subscription's deliveries can both pass [settler.begin] before either
// resets, and the second used to reset again: it retired the subscription the
// first had just made, so a delivery handed out in between lost its lease
// after its handler had run and came back to be processed twice. The first
// reset has already returned the second requeue's delivery to the broker.
//
// The wait for subMu ends with ctx. A requeue arriving while another holds it
// across its UNSUBSCRIBE round trip waited out that round trip whatever its
// own deadline said. One whose context ends first has done nothing at all,
// and says so with a definite refusal, and so does one whose context had
// ended by the time it took the lock. Its delivery is still settleable only
// when nothing else moved the subscription on meanwhile: when the holder was
// another reset of the same subscription, that reset has already invalidated
// the token and given the delivery back to the broker, so a later settlement
// of it reports a lost lease ([settler.Nack]).
//
// Its own wait for the UNSUBSCRIBE's receipt ends with ctx as well
// ([Source.unsubscribe]). Once the UNSUBSCRIBE has gone out, or the connection
// has, the requeue is done: the broker has every unacknowledged delivery of the
// subscription back. So a re-subscribe that fails after that does not fail the
// requeue. It used to, definitely and retryably under op "open", and a retry
// of the requeue was refused as a lost lease. The subscription stays absent
// and the next fetch subscribes again ([Source.ensureSubscribed]), meeting
// whatever made this one fail and reporting it itself.
func (s *Source) reset(ctx context.Context, which uint64) error {
	if err := s.lockSub(ctx); err != nil {
		return s.b.errs.MapNet(mq.OpNack, s.topic, s.sub, err, false)
	}
	defer s.unlockSub()
	if err := ctx.Err(); err != nil {
		// lockSub takes a free lock whatever ctx says. Going on would drop the
		// connection at once ([Source.unsubscribe]) for a caller who has
		// already stopped waiting, so nothing is moved and the delivery stays
		// settleable.
		return s.b.errs.MapNet(mq.OpNack, s.topic, s.sub, err, false)
	}
	// settleMu makes the bump below a line no settlement is on both sides
	// of: one that checked its subscription before it has queued its frame
	// by the time this has the lock, and that frame goes out ahead of the
	// UNSUBSCRIBE.
	s.settleMu.Lock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.settleMu.Unlock()
		return errClosed
	}
	if s.subGen != which {
		s.mu.Unlock()
		s.settleMu.Unlock()
		return mq.ErrLeaseLost
	}
	sub, conn := s.sub2, s.conn
	s.sub2 = nil
	s.subGen++
	s.mu.Unlock()
	s.settleMu.Unlock()

	// Invalidate BEFORE the unsubscribe: from the moment the broker is told
	// to take the subscription back, every delivery it held is its own
	// again, and a settlement in flight must be refused rather than written
	// to a subscription that is going.
	s.table.InvalidateAll()
	s.swapBuffer()
	if sub != nil {
		// A failed unsubscribe used to end the reset here, with the old
		// subscription possibly still on the socket and no new one: the
		// consumer stopped receiving and the next fetch subscribed beside the
		// orphan. Retiring drops the connection in that case, which is a
		// requeue by other means, so the reset carries on.
		s.retire(ctx, conn, sub, which)
	}
	s.resets.Add(1)
	// The requeue is done whatever this returns; see above.
	_ = s.subscribe(ctx)
	return nil
}

// held is what a token resolves to: the library's own message, the connection
// its subscription is on, and the two generations that say whether it is still
// settleable.
type held struct {
	msg    *gostomp.Message
	conn   *gostomp.Conn
	subGen uint64
	gen    uint32
	// kept says [Source.keep] has counted it, which is once however often its
	// settlement is refused. Guarded by the source's mu.
	kept bool
}

// buffer is the live bounded buffer.
func (s *Source) buffer() *driverkit.PushAdapter {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pending
}

// swapBuffer closes the live buffer, which wakes every parked fetch, and
// installs a fresh one.
//
// It is how a terminal error reaches a PARKED fetch, and it is the only way:
// `driverkit.PushAdapter` wakes a parked Fetch when it is CLOSED and has no
// other signal, so a driver that merely recorded the error would leave a
// consumer parked on a buffer nothing will ever push to. Closing it drops
// whatever it held, which is correct -- those deliveries were never handed to
// a caller and are still the broker's, unacknowledged -- and the fresh buffer
// is what the re-subscription fills.
//
// The caller has already recorded what makes [Source.ensureSubscribed] refuse
// the old subscription or replace it. A fetch that has not parked yet finds
// that or holds the buffer closed here ([Source.fetchOnce]).
//
// The replacement is skipped once the source is closing, so that a close
// cannot be undone by a racing failure.
func (s *Source) swapBuffer() {
	s.mu.Lock()
	old := s.replaceBufferLocked()
	s.mu.Unlock()
	s.discardBuffer(old)
}

// replaceBufferLocked installs a fresh buffer unless the source is closing, and
// returns the one it replaces, which the caller passes to
// [Source.discardBuffer] once it has let mu go. The caller holds s.mu.
func (s *Source) replaceBufferLocked() *driverkit.PushAdapter {
	old := s.pending
	if !s.closed {
		fresh, err := driverkit.NewPushAdapter(driverkit.PushConfig{
			Capacity: s.prefetch,
			MaxBytes: s.b.cfg.PrefetchBytes,
		})
		if err == nil {
			s.pending = fresh
		}
	}
	return old
}

// discardBuffer releases the tokens of what old holds and closes it, which
// wakes every fetch parked on it.
func (s *Source) discardBuffer(old *driverkit.PushAdapter) {
	if old != nil {
		old.Drain(func(d *mq.DriverDelivery) { _ = s.table.Release(d.Token) })
		_ = old.Close()
	}
}

// deadLetterSink is the sink a dead-lettered delivery is published to.
//
// It is opened lazily and kept, because a source that never rejects anything
// should not pay for a handle it does not use -- and because opening it at the
// source's own open would make a configuration error in the dead-letter topic
// a failure of the CONSUMER, which is not where a caller would look for it.
func (s *Source) deadLetterSink(ctx context.Context) (mq.Sink, error) {
	s.dlmu.Lock()
	defer s.dlmu.Unlock()
	if s.dl != nil {
		return s.dl, nil
	}
	snk, err := s.b.OpenSink(ctx, mq.SinkConfig{
		Topic: s.b.cfg.DeadLetterTopic,
		// The specification: the original may not be acknowledged until the dead-letter
		// publication is durable, so the boundary is the strongest one this
		// protocol has rather than the caller's.
		Confirmation: mq.ConfirmDurable,
	})
	if err != nil {
		return nil, err
	}
	s.dl = snk
	return snk, nil
}

// Undecodable is how many deliveries this source could not map. None of them
// is discarded: each is dead-lettered where this configuration has a route,
// and is otherwise left unacknowledged, so it is redelivered when the
// subscription goes away (see [Source.giveBack]). A redelivered one counts
// again. Once those left hold the broker's whole window, Fetch returns
// [mq.CodeResourceExhausted] and [Backend.Health] is degraded.
func (s *Source) Undecodable() uint64 { return s.undecodable.Load() }

// TokenWaits is how many deliveries waited for a settlement to free a token
// slot. A non-zero count is the prefetch being smaller than what the caller
// holds unsettled, which is a tuning fact rather than a fault; before
// the fix each one of these was a message thrown away instead.
func (s *Source) TokenWaits() uint64 { return s.tokenWaits.Load() }

// millis is an epoch-millisecond instant.
func millis(n int64) time.Time { return time.UnixMilli(n) }

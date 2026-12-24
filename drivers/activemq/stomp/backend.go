package stomp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gostomp "github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/internal/activemq"
	"github.com/iqhive/iqmq/internal/backoff"
)

// wallClock is the default time source.
//
// It is the driver's own rather than driverkit's, which keeps that package's
// single reviewed `time.Now` exception where it is: a driver module is outside
// forbidigo's perf-critical set, so reading the clock here needs no exception
// at all. Everything on a path that matters takes the injected [mq.Clock]
// instead, which is what makes a delay's accuracy and a reconnection's backoff
// testable without waiting -- and it matters more here than in most drivers,
// because STOMP's `expires` header is an absolute instant and a TTL is
// resolved against this clock on every publication.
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

// Reset re-arms the timer.
func (w *wallTimer) Reset(d time.Duration) bool { return w.t.Reset(d) }

// Backend is the SPI backend.
//
// # It owns its dial loop
//
// go-stomp does not reconnect: a connection whose socket died is a
// `*gostomp.Conn` whose every method reports it, and nothing re-establishes
// one. So this driver owns the loop, and it owns it with
// [driverkit.Reconnector] for the four obligations that helper really does
// discharge — the jittered backoff, the attempt counter, the generation the
// staleness guard reads, and the health transitions.
//
// The backoff policy is named EXPLICITLY and not left to the variant family's
// `Auto`, which is the maintenance notes's third recorded gap in that helper:
// `ReconnectConfig.Policy`'s zero value resolves to `None`, which is no delay
// at all, and the specification forbids exactly that ("reconnect with backoff (never
// busy-spin)"). This is the third driver to work around the same default.
//
// # A reconnection invalidates every source
//
// The order is the contract and it is the one `drivers/amqp10` records: the
// generation is bumped FIRST, so that from the instant the connection died
// every delivery a source handed out is stale and a settlement carrying one is
// refused rather than applied to whatever takes its place. Only then
// does the loop re-dial, and the SUBSCRIBE frames are re-sent by each source
// when it next fetches.
type Backend struct {
	*driverkit.BaseBackend

	cfg    Config
	errs   *driverkit.ErrorMapper
	health *driverkit.Health
	reconn *driverkit.Reconnector
	clock  mq.Clock

	// mu guards the connection and the live handle sets.
	mu    sync.Mutex
	conn  *gostomp.Conn
	sock  *watchedConn // conn's socket, nil for a connection the caller lent
	own   driverkit.Ownership
	srcs  map[*Source]struct{}
	sinks map[*Sink]struct{}
	// addr is where the backend's own dial loop is in its walk of
	// Config.Addrs, and connAddr is the index of the address conn reached.
	// A source walks the list itself and starts at connAddr
	// ([Source.nextAddr]).
	addr     int
	connAddr int
	// stranded are the reply queues of Config.VerifyQueueAddress questions
	// cut short after their createQueue went out, which the broker does not
	// remove on its own ([Backend.queueAddress]). Guarded by mu.
	stranded []strandedReply
	// asking counts the questions running, which Close waits for before it
	// drops the reply queues stranded on its node: one cut short after that
	// would strand its reply where nothing drops it. A question is counted
	// in under mu, and only while the backend is open ([Backend.beginQuestion]).
	asking sync.WaitGroup

	// receipts numbers every publication receipt this backend asks for. It
	// is the backend's and not a sink's because every sink shares the one
	// connection and go-stomp keys a pending receipt by its id: two sinks
	// counting from one each would overwrite each other's wait. It is never
	// reset, so ids stay unique across a reconnect as well.
	receipts atomic.Uint64

	// unanswered counts the frames written on conn that the broker has not
	// answered, and is nil while conn is a connection the caller gave rather
	// than one this backend dialled: the caller may write frames of its own
	// on it, which nothing here can count. [Backend.dial] assigns it with
	// conn, under mu, so a new connection starts at zero and a late
	// publication on a replaced one counts against that one's.
	//
	// It exists for the one ERROR frame a publication may claim without a
	// receipt-id ([answers]): a count of one, the publication's own,
	// says every other frame on the connection was answered -- which a
	// receipt-less SEND never is, and a receipt that timed out never was.
	unanswered *atomic.Int64

	// queueMu makes [hasRoom]'s check and the queueing of a SEND one step on
	// this backend's connection, whichever connection that is; the SEND lets
	// it go as go-stomp queues the frame ([Backend.handOver]).
	// It is never held with mu, never across a wait for room, and never
	// across a wait for an answer.
	queueMu sync.Mutex
	// writers maps every connection this backend has dialled, its own and
	// each source's, to its watched socket, which is what tells a frame
	// waiting for room whether go-stomp's writer is moving ([Backend.room]).
	// A socket removes its own entry when it closes.
	writers sync.Map

	// superCtx is the supervisor's own context: the caller's, with its
	// cancellation removed and one of this backend's own put in its place.
	// The specification forbids retaining a caller's context beyond its operation, and a
	// dial loop that lived on the context Open was given would stop
	// reconnecting the moment the caller cancelled it -- which for a
	// request-scoped context is immediately.
	superCtx    context.Context
	superCancel context.CancelFunc

	// closing is closed by Close, so that the supervisor stops and a parked
	// fetch wakes.
	closing chan struct{}
	once    sync.Once
	// lost WAKES the supervisor and carries nothing; the notice itself lives
	// in noticeMu/notice beside it. A death notice reaches the supervisor
	// from whichever operation or watcher met it, and the supervisor is what
	// invalidates on the watcher's behalf: a notice from watch.go arrives on
	// go-stomp's reader goroutine, which must not be blocked (watch.go says
	// why) and must not act on a connection that has already been replaced --
	// so it signals and does nothing else, and the supervisor does the work
	// in one place where the ordering is its own.
	//
	// EVERY notice names the connection GENERATION it is about, the
	// operation path's as much as the watcher's. The supervisor used to act
	// on every notice by tearing down whatever connection was current, so a
	// watcher that reported the OLD socket's death late -- after the dial
	// loop had already put a new connection in place -- disconnected the new
	// one, and the next publication failed with "the connection is not
	// established". It took a slow two-CPU runner under coverage to show it:
	// TestCriticalSinkRecoversAfterTheConnectionDies on the first GitHub run.
	// The operation path was left saying generation
	// zero, "the one current when this was sent", which is unorderable
	// against the dial loop and reproduced the same symptom at about one run
	// in two hundred; it now names the generation it tore down, and
	// [Backend.stale] has no zero case left.
	//
	// # Why the notice is a FIELD and the channel only a bell
	//
	// This used to be a `chan lostNotice` of capacity one, written with a
	// `default` that dropped the notice when the buffer was full. Collapsing
	// two handles' reports of ONE death into one re-dial is what the buffer
	// of one is for, but a full buffer does not mean "the same death": a
	// stale notice about an already-replaced generation could sit in the slot
	// while the CURRENT connection died, and the genuine notice was then the
	// one dropped. The supervisor read the stale one, discarded it as stale
	// and went back to sleep with nothing left to wake it -- a client
	// Degraded with no connection and no re-dial. Keeping the notice in a
	// field lets a NEWER death displace an older one instead of losing to it,
	// which is what collapsing was always meant to do.
	lost     chan struct{}
	noticeMu sync.Mutex
	notice   lostNotice
	pending  bool

	// connGen is the generation of conn, and dialGen hands them out. Both
	// exist so a death notice can be matched to the connection it is about,
	// and TWO INVARIANTS carry that. They are written here, beside the
	// fields they constrain, because nothing in the type system states
	// either one and a later change would break them silently.
	//
	//  1. Generations are UNIQUE, and `conn` and `connGen` are assigned
	//     TOGETHER under `b.mu` -- [Backend.dial] does both in one critical
	//     section. This is what [Backend.stale] needs and ALL it needs:
	//     `connGen` is then exactly the generation of `conn`, so
	//     `n.gen == b.connGen` iff the notice is about the connection
	//     installed right now. It compares for equality and never for
	//     order, so it does not care which dial won; a change that dialled
	//     concurrently would not break it. A change that split those two
	//     assignments across two critical sections WOULD, and that is the
	//     reader this paragraph exists for.
	//
	//  2. `connGen` is MONOTONIC across installations. This one is not for
	//     `stale`; it is for [Backend.reportLostFor], which keeps the newer
	//     of two waiting notices by comparing `gen >= b.notice.gen`.
	//     That comparison means "not older" only while
	//     a later-installed connection carries a higher generation.
	//     `dialGen` is an atomic counter, so the generations themselves are
	//     unique and ascending unconditionally -- but two CONCURRENT dials
	//     could still install them out of order, and a genuine notice about
	//     the live connection would then be dropped as older than a stale
	//     one still waiting, which is the exact loss exists to
	//     prevent. What buys it today is that there is one dialler at a
	//     time: every dial goes through `reconn.Connect`, from
	//     [Backend.supervise] or once from [OpenBackend] before the
	//     supervisor starts. A second concurrent dialler would need
	//     `reportLostFor` to order notices by something other than the
	//     generation.
	connGen uint64
	dialGen atomic.Uint64
	// staleNotices counts death notices that arrived about a connection
	// already replaced, and were therefore ignored rather than acted on.
	staleNotices atomic.Uint64

	// openRefused ends OpenBackend's dial loop on a refusal no retry changes
	// ([Backend.refusedForGood]). It is set only for the length of that one
	// `Connect`, which runs Dial on OpenBackend's own goroutine, and cleared
	// before the supervisor starts -- so the supervisor's re-dials, which
	// SHOULD keep trying a broker an operator is fixing, never see it.
	openRefused context.CancelCauseFunc

	// noAddrs is a client opened over a connection the caller gave, with no
	// Config.Addrs of its own. The resolved default would name localhost, so
	// without this a source on such a client -- which dials a connection of
	// its own -- and the dial loop of an owned one dialled localhost:61613,
	// whatever broker the caller's connection reached.
	noAddrs bool

	// gone is why conn will never be replaced, once it will not be, and nil
	// before that. [Backend.connection] answers with it in place of the
	// retryable errNotConnected, whose promise that the dial loop is running
	// is false by then. Guarded by mu.
	gone error

	// reconnects counts completed reconnections, for a test that has to wait
	// for one rather than sleep.
	reconnects atomic.Uint64
	// ambiguous counts publications whose outcome nobody knows, which is the window as a number a deployment can read.
	ambiguous atomic.Uint64
}

var _ mq.Backend = (*Backend)(nil)

// Open dials the broker and returns a client.
func Open(ctx context.Context, cfg Config) (*mq.Client, error) {
	b, err := OpenBackend(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return mq.NewClient(b, clientOptions(cfg)...), nil
}

// OpenBackend dials the broker and returns the SPI backend.
func OpenBackend(ctx context.Context, cfg Config) (*Backend, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	r := cfg.resolve()
	b, err := newBackend(r, nil, driverkit.ClientOwned)
	if err != nil {
		return nil, err
	}
	// The specification: the dial happens before Open returns, so a client that came back
	// ready cannot fail on its first publish for a reason the caller could
	// have been told at construction.
	//
	// The loop retries what a retry can fix and NOTHING else. A broker of the
	// other product, one too old for the mapping, and a refused credential
	// are each the same answer on every attempt, and the reconnector retries
	// any failure until its context ends -- so with a context that never ends
	// and no attempt limit, Open never returned and the caller was told
	// nothing. A dial that meets one of them cancels the loop's context with
	// the refusal as its cause, and that cause is what Open reports.
	dctx, refuse := context.WithCancelCause(ctx)
	b.openRefused = refuse
	err = b.reconn.Connect(dctx)
	b.openRefused = nil
	refused := context.Cause(dctx)
	refuse(nil)
	if err != nil {
		_ = b.Close()
		if refused != nil && ctx.Err() == nil {
			err = refused
		}
		return nil, b.errs.Map(mq.OpOpen, "", "", err)
	}
	b.startSupervisor(ctx)
	return b, nil
}

// OpenWithClient opens a client over a connection the caller already has
// (the specification's `OpenWithClient`).
//
// own says whether iqmq closes it. A BORROWED connection is never redialled:
// dialling would replace a connection the caller still holds, so a borrowed
// client goes Degraded when the socket dies and stays there, refusing every
// publication with a non-retryable CodeUnavailable.
//
// The connection is held to the same product and version gate a dial is, and
// refused when the broker it reached is not the one cfg names. It carries the
// client's PUBLICATIONS; a source dials a connection of its own from
// cfg.Addrs, so a source is refused when cfg.Addrs is empty -- and an owned
// connection with no cfg.Addrs is not redialled either, because there is no
// address to dial.
func OpenWithClient(ctx context.Context, conn *gostomp.Conn, own driverkit.Ownership, cfg Config) (*mq.Client, error) {
	b, err := BackendWithClient(ctx, conn, own, cfg)
	if err != nil {
		return nil, err
	}
	return mq.NewClient(b, clientOptions(cfg)...), nil
}

// BackendWithClient is [OpenWithClient] at the SPI.
func BackendWithClient(ctx context.Context, conn *gostomp.Conn, own driverkit.Ownership, cfg Config) (*Backend, error) {
	if conn == nil {
		return nil, errNilConn
	}
	if err := driverkit.CheckOwnership(own); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	b, err := newBackend(cfg.resolve(), conn, own)
	if err != nil {
		return nil, err
	}
	// The gate a dial applies, applied to the connection the caller dialled.
	// It is the same hazard whoever opened the socket: a client configured
	// for one product and given a connection to the other derives every
	// destination the wrong way and publishes to names nothing consumes. The
	// caller's connection is left as it is -- refusing it is not taking it
	// over.
	if err := b.checkBroker(conn.Server()); err != nil {
		return nil, b.errs.Map(mq.OpOpen, "", "", err)
	}
	b.noAddrs = len(cfg.Addrs) == 0
	b.health.Ready()
	if own == driverkit.ClientOwned {
		b.startSupervisor(ctx)
	}
	return b, nil
}

// clientOptions is what the client is built with: the driver's clock, so that
// a test's fake clock reaches the core as well as the driver.
func clientOptions(cfg Config) []mq.ClientOption {
	if cfg.Clock == nil {
		return nil
	}
	return []mq.ClientOption{mq.WithClock(cfg.Clock)}
}

// newBackend builds the backend without dialling.
func newBackend(cfg Config, conn *gostomp.Conn, own driverkit.Ownership) (*Backend, error) {
	caps, err := cfg.capabilities()
	if err != nil {
		return nil, err
	}
	b := &Backend{
		cfg:     cfg,
		errs:    newErrorMapper(),
		clock:   cfg.Clock,
		conn:    conn,
		own:     own,
		srcs:    make(map[*Source]struct{}, 4),
		sinks:   make(map[*Sink]struct{}, 4),
		closing: make(chan struct{}),
		lost:    make(chan struct{}, 1),
	}
	if b.clock == nil {
		b.clock = wallClock{}
	}
	b.health = driverkit.NewHealth(nil)
	base, err := driverkit.NewBase(driverkit.BaseConfig{
		Info:         cfg.info(),
		Capabilities: caps,
		Native:       b,
		Ownership:    own,
		CloseNative:  b.closeNative,
		Health:       b.health,
	}, b.teardown)
	if err != nil {
		return nil, err
	}
	b.BaseBackend = base
	rc, err := driverkit.NewReconnector(driverkit.ReconnectConfig{
		Dial: b.dial,
		// "Restore the client" and not "open a socket", which is
		// the maintenance notes's first recorded gap in this helper: Connect
		// returns when Dial returns and Health.Ready therefore means
		// whatever Dial decided it means. Here Dial sends CONNECT and waits
		// for CONNECTED, so a ready client really can publish -- and the
		// SUBSCRIBE frames are each source's own, re-sent on its next
		// fetch.
		// Named explicitly. The maintenance notes records this as the third
		// gap in the helper: the zero value is `backoff.Auto`, which
		// resolves to `AutoKind`, which is `None` -- no delay at all -- and the specification forbids exactly that. This is the third driver to name a
		// jittered policy to work around one default.
		Policy:      backoff.Full,
		Base:        cfg.ReconnectBase,
		Max:         cfg.ReconnectMax,
		Growth:      cfg.ReconnectGrowth,
		MaxAttempts: cfg.ReconnectAttempts,
		Health:      b.health,
		Clock:       b.clock,
		Driver:      DriverName,
		OnReconnect: b.onReconnect,
	})
	if err != nil {
		return nil, err
	}
	b.reconn = rc
	return b, nil
}

// dial opens one connection and puts it in place.
//
// It is the whole of "the client can work again": the CONNECT frame is sent
// and the CONNECTED frame read before this returns, so a caller whose
// [mq.Client] is Ready has a connection the broker has accepted. What it does
// NOT do is re-subscribe: each source re-sends its own SUBSCRIBE on its next
// fetch, because a subscription belongs to a source and the backend does not
// know what any of them asked for.
func (b *Backend) dial(ctx context.Context) error {
	gen := b.dialGen.Add(1)
	at, addr := b.nextAddr()
	conn, sock, err := b.dialOne(ctx, addr, func(cause error) {
		if errors.Is(cause, errSocketClosed) {
			b.reportClosed(gen, cause)
			return
		}
		b.reportLostFor(gen, cause)
	})
	if err != nil {
		if b.openRefused != nil && b.refusedForGood(err) {
			b.openRefused(err)
		}
		return err
	}
	b.mu.Lock()
	if b.Closed() {
		// Close cancels this dial's context, but only a dial still in its
		// handshake notices ([Backend.dialOne]). One whose CONNECTED had
		// already arrived used to install its connection after closeNative
		// had taken the old one, and nothing ever closed it. Close marks the
		// backend closed before closeNative takes this lock, so the mark is
		// seen here or the connection is installed in time to be taken.
		b.mu.Unlock()
		_ = conn.MustDisconnect()
		return mq.ErrClosed
	}
	old := b.conn
	b.conn, b.sock = conn, sock
	b.connGen = gen
	b.connAddr = at
	b.unanswered = new(atomic.Int64)
	b.mu.Unlock()
	if old != nil {
		// The old connection is dead; disconnecting it politely would
		// block on a receipt that is not coming, so it is dropped.
		_ = old.MustDisconnect()
	}
	return nil
}

// dialOne opens ONE connection to addr and returns it, with its socket when
// dead watches one, without installing it. The caller picks addr from its own
// walk of Config.Addrs: [Backend.nextAddr] for the dial loop and
// [Source.nextAddr] for a source.
//
// It is separate from [Backend.dial] because a SOURCE dials its own
// connection, and the reason is a deadlock rather than tidiness: a STOMP
// connection multiplexes MESSAGE frames and RECEIPT frames on one socket and
// go-stomp reads them with one loop, so a consumer that stops reading -- which
// a source did whenever its bounded buffer was full, and still does past the
// broker's flow-control window (overflow.go) -- blocks that loop, and every RECEIPT
// behind the delivery it is holding stops arriving. A publisher on the same
// connection then waits its whole receipt timeout for an answer the broker
// already sent.
//
// Measured: the specification's `publish/concurrent-eight-goroutines` publishes 400
// messages from eight goroutines with one consumer open and hung for seven
// minutes, which is eight publishers each waiting 30 s several times over.
//
// It is the same coupling `drivers/amqp10` refuses one layer up, for the same
// reason stated the same way: a session shared by a sink and a source makes a
// source that stops fetching throttle a sink that is publishing perfectly
// well. AMQP 1.0 can separate them with a session because its flow control is
// per session; STOMP has no such scope, so the separation has to be the
// connection.
func (b *Backend) dialOne(ctx context.Context, addr string, dead func(error)) (*gostomp.Conn, *watchedConn, error) {
	// DialTimeout bounds every dial, whatever deadline the caller brought:
	// the sooner of the two ends it. It used to apply only to a context with
	// no deadline, so a source re-dialling inside a fetch with a long
	// deadline waited out the whole of it on a node that never answered.
	// `drivers/amqp10` bounds a dial the same way.
	caller := ctx
	if d := b.cfg.DialTimeout; d > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d)
		defer cancel()
	}
	sock, err := b.dialNet(ctx, addr)
	if err != nil {
		return nil, nil, dialTimedOut(caller, ctx, err)
	}
	netConn := watch(sock, dead)
	watched, _ := netConn.(*watchedConn)
	if watched != nil {
		// Before the socket is used, so that its Close can read it.
		watched.writers = &b.writers
	}
	opts := []func(*gostomp.Conn) error{
		gostomp.ConnOpt.AcceptVersion(gostomp.V12),
		gostomp.ConnOpt.HeartBeat(b.cfg.HeartbeatSend, b.cfg.HeartbeatReceive),
		gostomp.ConnOpt.MsgSendTimeout(b.cfg.ReceiptTimeout),
		gostomp.ConnOpt.RcvReceiptTimeout(b.cfg.ReceiptTimeout),
		// Both of these default to THIRTY SECONDS in go-stomp and neither
		// is derived from the two above, so a configuration that asked for a
		// 100 ms receipt timeout still waited half a minute for an
		// UNSUBSCRIBE's answer, and this driver's requeue IS an
		// unsubscribe (source.go), so the default made a Nack cost 30 s
		// and report `SettlementUnknown`. Measured:
		// `TestCriticalRequeueSendsNoNackFrame (30.13s) ... unsubscribe
		// receipt timeout`.
		//
		// The UNSUBSCRIBE's wait has no timer of the library's at all, and
		// the driver bounds it by Config.ReceiptTimeout itself
		// ([Source.unsubscribe], and the question's own bound in
		// [Backend.queueAddress]). go-stomp v3.2.1's timer, when it fires,
		// sends the timeout into Subscription.C while the library's
		// subscription reader closes that channel once the connection ends,
		// and nothing orders the two: a connection dropped as the timer
		// fired, which a requeue whose deadline met ReceiptTimeout did, was
		// a data race and, when the close came first, a "send on closed
		// channel" panic on the goroutine that called Nack. Without the
		// timer the wait ends only when that reader closes the channel, on
		// the RECEIPT or the connection's end.
		gostomp.ConnOpt.UnsubscribeReceiptTimeout(0),
		gostomp.ConnOpt.DisconnectReceiptTimeout(b.cfg.ReceiptTimeout),
		// The library's default is the same number and is not exported, and
		// [hasRoom] has to know it.
		gostomp.ConnOpt.WriteChannelCapacity(writeQueue),
		gostomp.ConnOpt.Logger(noLog{}),
	}
	if b.cfg.Login != "" || b.cfg.Passcode != "" {
		opts = append(opts, gostomp.ConnOpt.Login(b.cfg.Login, b.cfg.Passcode.Reveal()))
	}
	host := b.cfg.Host
	if host == "" {
		host, _ = splitHostPort(stripScheme(addr))
	}
	if host != "" {
		opts = append(opts, gostomp.ConnOpt.Host(host))
	}
	// The CONNECT/CONNECTED exchange is part of the dial and is bounded like
	// it: a peer that takes the socket and never answers would otherwise
	// hold OpenBackend, a source's redial and the supervisor for ever.
	// go-stomp honours only the context's DEADLINE, as a read deadline, so a
	// cancellation closes the socket. The close is reported as a death like
	// any other (watch.go), and nothing acts on it, which is right, because
	// this connection was never anyone's: the backend's notice wants the
	// connection installed, and a source's wants the connection the source
	// holds, which it records only once this dial has returned.
	stop := context.AfterFunc(ctx, func() { _ = netConn.Close() })
	conn, err := gostomp.ConnectWithContext(ctx, netConn, opts...)
	if !stop() && err == nil {
		_ = conn.MustDisconnect()
		err = ctx.Err()
	}
	if err != nil {
		_ = netConn.Close()
		return nil, nil, dialTimedOut(caller, ctx, withoutQuotes(err))
	}
	// the product gate, and the one `internal/activemq.CheckProduct`
	// exists for: a client configured for Classic and pointed at Artemis
	// maps its destinations the other broker's way and silently publishes to
	// a name nothing consumes. The CONNECTED frame's `server` header is what
	// settles it and it has just arrived.
	if err := b.checkBroker(conn.Server()); err != nil {
		_ = conn.MustDisconnect()
		return nil, nil, err
	}
	if watched != nil {
		watched.own(conn)
	}
	return conn, watched, nil
}

// noLog is go-stomp's logger on every connection this driver dials, and writes
// nothing, because this library has no log. go-stomp's default writes to the log
// package's: among other things the whole text of an ERROR frame that ends a
// subscription, with any message the broker quotes in it ([sentence]). The
// fetch returns that error.
type noLog struct{}

func (noLog) Debugf(string, ...any)   {}
func (noLog) Infof(string, ...any)    {}
func (noLog) Warningf(string, ...any) {}
func (noLog) Errorf(string, ...any)   {}
func (noLog) Debug(string)            {}
func (noLog) Info(string)             {}
func (noLog) Warning(string)          {}
func (noLog) Error(string)            {}

// writeQueue is the capacity of go-stomp's write queue on every connection
// this driver dials, and writeReserve is how much of it a gated frame (a
// SEND, an ACK, a NACK) leaves to the frames that are not gated.
//
// go-stomp's `Send` without a receipt, `Ack` and `Nack` take no context and
// return once the frame is queued. On a full queue each waited for a slot for
// MsgSendTimeout, which is Config.ReceiptTimeout, holding the library's
// closeMutex, which `Disconnect` takes too, and for a settlement the source's
// settleMu, which a requeue takes. A broker that stops reading a socket it
// still holds open fills the socket's buffers and then the queue, so a
// publication with a 100 ms deadline took the whole receipt timeout, and Close
// and a requeue waited behind it. Those three frames now wait for room
// themselves, holding nothing ([Backend.room]), and go to go-stomp only once
// there is some. A receipted SEND does too, before it starts the goroutine
// that waits for its RECEIPT ([Sink.send]).
//
// A full queue is not a refusal on its own. A broker that is reading still
// falls behind a burst: measured against both pinned images, the conformance
// suite's consumer had up to 70 ACK frames queued ahead of go-stomp's writer,
// and refusing at a fixed depth failed four of its scenarios on a broker that
// was working. Waiting costs such a burst the time the writer takes to catch
// up.
//
// The capacity is go-stomp's own default, set explicitly because the library
// does not export it and [hasRoom] has to know it. A larger queue would hold
// more frames on a broker that has stopped reading, each with its body: a
// ConfirmNone publication returns once its frame is queued, so the queue is
// where the bodies of publications the caller already thinks are sent wait.
// 20 bounds that as it always has.
//
// The other frames are not gated. An UNSUBSCRIBE (which go-stomp gives a
// receipt of its own) and a DISCONNECT return only with their answer, so a
// lock held across them would be held for a round trip, and a SUBSCRIBE is
// the source's own, sent by a requeue or a re-subscribe. The reserve is their
// room, and one slot of it is a SEND's: [Backend.handOver] lets the gate go a
// moment before go-stomp queues that frame, so the next look can be one frame
// stale. A gated frame still waits as it used to in one case: when
// the ungated frames and that stale look together take more than
// writeReserve slots after [hasRoom] found room under the gate and before the
// gated frame is queued. On a source's connection that cannot happen: its
// SUBSCRIBE, UNSUBSCRIBE and DISCONNECT go out only when no settlement can
// pass its staleness check, because a requeue, a re-subscribe and a close
// first move the subscription on under settleMu, which a settlement holds from
// that check until its frame is queued, and a new subscription has delivered
// nothing yet. On the backend's own connection it cannot happen either: the
// only ungated frame there is Close's DISCONNECT, and with the one stale look
// that is two slots of the four. Close's drops of stranded reply queues
// ([Backend.closeNative]) go before it, gated: one look under the gate for
// each pair of frames, which leaves the DISCONNECT room. On a connection the
// caller gave [OpenWithClient], the caller's own frames are ungated too, and
// it can.
const (
	writeQueue   = 20
	writeReserve = 4
)

// hasRoom reports whether conn's write queue has room for a gated frame,
// leaving writeReserve to the frames that are not gated.
//
// The caller that acts on it holds the queueMu of whoever owns conn,
// [Backend.queueMu] for a publication and [Source.queueMu] for a settlement,
// until go-stomp is about to queue the frame ([Backend.handOver]) or has
// queued it (an ACK or a NACK, whose library calls take no options), so that
// two gated frames cannot both take the last slot. Neither holds the lock for
// a round trip.
//
// A connection the caller gave [OpenWithClient] is held to the same capacity,
// go-stomp's default, because the library does not say what a connection was
// built with. One built with a larger ConnOpt.WriteChannelCapacity waits
// before it is full. One built with a capacity under 16 is never found full,
// and one of 16 to 19 is found full with less room left than writeReserve: on
// either, a frame let through can wait inside go-stomp as before.
func hasRoom(conn *gostomp.Conn) bool {
	return conn.Stats().CurrentWriteChanSize < writeQueue-writeReserve
}

// mayQueue is the look a frame takes under its gate after [Backend.room] let
// it go: its context is live, and the queue still has room or the socket has
// closed (gone), in which case go-stomp refuses the frame at once.
func mayQueue(ctx context.Context, conn *gostomp.Conn, gone bool) bool {
	return ctx.Err() == nil && (gone || hasRoom(conn))
}

// stallAfter is how long a connection's socket may take none of the Write in
// progress before a frame waiting for room in its write queue gives up, and
// before every frame after it is refused at once: the whole of
// Config.ReceiptTimeout.
//
// Not less, because the socket says when it has taken bytes only coarsely.
// [watchedConn.Write] restamps its progress each time the socket takes a
// piece of a frame, but a blocked write in Go waits for the kernel to call the
// socket writable, which Linux does only once the send buffer's free space is
// at least half of what is still queued in it, and Linux grows that buffer to
// tcp_wmem's ceiling (4 MiB by default) for a peer that reads slowly. From a
// full buffer that is a third of it drained, about 1.3 MiB, so the stamp of a
// broker reading at 100 KB/s can stand still for about 13 s (13.4 s
// measured). Measured too: with a
// quarter of ReceiptTimeout and the chunks, a broker reading 512 KiB a second
// with an 8 s receipt timeout had its publisher refused after 2.0 s, five
// runs of five.
//
// The whole of it is the bound go-stomp's own MsgSendTimeout put on a wait
// for a slot, so a link this calls stopped is one whose frames were already
// timing out before. What it adds is the "at once": once the socket has taken
// nothing for that long, a frame that arrives is refused without waiting
// another receipt timeout of its own. The heart-beat interval was the other
// candidate, and it is off unless a deployment sets it.
func stallAfter(receipt time.Duration) time.Duration { return receipt }

// roomPoll is how soon a frame waiting for room on a connection the caller
// gave [OpenWithClient] looks again, and roomPollMax is the longest it lets
// the interval double to. This driver does not wrap that connection's socket,
// so no Write wakes the wait, no stall can be seen and no close is reported:
// the wait polls, asks go-stomp each time whether the connection has closed
// ([libraryClosed]), and is bounded by its context and the outer bound like
// any other. Polling every millisecond cost 2.3 cores with 2048 waiters;
// doubling to 50 ms costs a frame at most that much of a wait once room comes.
const (
	roomPoll    = time.Millisecond
	roomPollMax = 50 * time.Millisecond
)

// room waits until conn's write queue has room for a gated frame, holding no
// lock, so that neither Close (which takes go-stomp's
// closeMutex) nor a requeue (which takes settleMu for writing) waits behind
// it. The caller then takes its gate and asks [hasRoom] again, because the
// room can be gone by then, and comes back here if it is.
//
// The wait wakes on the socket's own writes ([watchedConn.progressed]): a
// Write starts as go-stomp's writer takes a frame off the queue. It ends
// with nothing queued, so every refusal is definite:
//
//   - ctx's error once ctx has ended;
//   - [errWriteStalled] once the socket has taken none of the Write in
//     progress for [stallAfter], a broker that has stopped reading, and at
//     once for a frame that arrives after that;
//   - [errWriteQueueFull] at until, the outer bound, which the caller sets
//     Config.ReceiptTimeout after its first attempt began, as go-stomp's own
//     MsgSendTimeout bounded the wait, so that a context with no deadline
//     cannot wait for ever. It is also the end of a wait on a queue that
//     stays full with no Write in progress, which is go-stomp's process loop
//     held up delivering a MESSAGE rather than the broker.
//
// Each Write wakes every waiter, not one per slot it frees: a waiter woken
// without room takes the next channel, and only one that sees room takes the
// gate. Waking one per slot would need each waiter to leave the queue of
// waiters when its context ends, or a wake spent on one that left would leave
// room unused until a stall timer fired, seconds later. Measured against an
// in-process server with a wake at both ends of each Write, the broadcast
// cost a publication 57 to 86 µs of CPU with 64 to 2048 concurrent
// publishers, against 33 to 45 µs when go-stomp parked them on its own queue,
// and 1.2 to 2 times the wall time. Waking at the start only halves the
// wakes.
//
// gone is a socket that has closed, or on a connection the caller gave
// [OpenWithClient], a connection go-stomp has closed. go-stomp refuses a frame
// on it at once, so the caller hands the frame over without asking for room,
// and the refusal reports the death as it would without the gate
// ([Sink.sent]).
func (b *Backend) room(ctx context.Context, conn *gostomp.Conn, until time.Time) (gone bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if conn == nil || hasRoom(conn) {
		return false, nil
	}
	sock := b.writerOf(conn)
	if sock == nil && !b.lent(conn) {
		// Every socket this driver dials is in writers until it closes.
		return true, nil
	}
	stall := stallAfter(b.cfg.ReceiptTimeout)
	poll := roomPoll
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		var progress, closed <-chan struct{}
		next := poll
		if sock != nil {
			// Taken before the queue is read, so that a slot freed after
			// the read wakes this wait.
			progress, closed = sock.progressed(), sock.closed
		}
		if hasRoom(conn) {
			return false, nil
		}
		if sock == nil && libraryClosed(conn) {
			return true, nil
		}
		if sock != nil {
			blocked := sock.stalled()
			if blocked >= stall {
				return false, errWriteStalled
			}
			next = stall - blocked
		}
		left := time.Until(until)
		if left <= 0 {
			return false, errWriteQueueFull
		}
		timer.Reset(min(next, left))
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-closed:
			return true, nil
		case <-progress:
		case <-timer.C:
			poll = min(2*poll, roomPollMax)
		}
	}
}

// handOver is how a SEND gives the backend's queueMu back. A receipted one
// cannot hold it across go-stomp's Send, because that call returns only with
// the RECEIPT, and a receipt-less one should not hold it across the library's
// own wait for a slot, which a frame the driver does not gate can force on it.
//
// The caller takes queueMu, finds room ([mayQueue]) and adds opt to the
// frame's options. go-stomp runs a frame's options while it holds its own
// closeMutex, right before it queues the frame, so opt lets queueMu go at a
// moment no other frame can be queued ahead of this one;
// TestHandOverRunsUnderGoStompsLock pins that. The next frame that takes
// queueMu may look before this one is queued, which makes its look one frame
// stale at most, inside writeReserve. after lets queueMu go when Send returned
// without running the options, as it does on a closed connection; otherwise
// it does nothing. Both run on the goroutine that calls Send.
func (b *Backend) handOver() (opt func(*frame.Frame) error, after func()) {
	held := true
	let := func() {
		if held {
			held = false
			b.queueMu.Unlock()
		}
	}
	return func(*frame.Frame) error { let(); return nil }, let
}

// writerOf is conn's socket, when this driver dialled conn and the socket has
// not closed.
func (b *Backend) writerOf(conn *gostomp.Conn) *watchedConn {
	v, ok := b.writers.Load(conn)
	if !ok {
		return nil
	}
	w, _ := v.(*watchedConn)
	return w
}

// taken waits until go-stomp has taken the SUBSCRIBE just queued on conn, a
// connection this driver dialled, and returns [gostomp.ErrClosedUnexpectedly]
// when conn ended without taking it.
//
// go-stomp's Subscribe returns once the frame is in the write queue. The
// subscription starts when the library's process loop takes that frame: only
// then is it in the map that deliveries, the broker's errors and the
// connection's own end are handed out from. A loop that is ending takes
// nothing more. It has read an ERROR frame or the end of the socket, or a
// heart-beat it was owed never came. A SUBSCRIBE queued then stays in the
// queue, and nothing tells its subscription (the "TODO is this safe?" in
// go-stomp's Subscribe), whose channel stays open and silent. A source that
// went on with one waited for a delivery for good, on a client that reported
// itself healthy. Measured, with a proxy that drops a source's re-dialled
// connection as it is made: 35 of 100 consumers never received again.
//
// The queue says which it was. The loop is the queue's only reader, and
// nothing is queued behind a SUBSCRIBE that no delivery can have come from
// yet, so an empty queue is a frame that was taken, and one that is not empty
// once the socket has closed is a frame that never will be. Only Close queues
// a frame behind it, its DISCONNECT, and that one is taken or ends the
// connection too. The queue is read before the socket is asked whether it has
// closed, because a broker that refuses a SUBSCRIBE closes the socket right
// after its answer, and that subscription has the answer to report.
//
// The wait wakes on the socket's own writes, as [Backend.room]'s does: the
// Write of a frame starts right after the loop has taken it. It holds nothing
// of go-stomp's, and its error is ctx's when ctx ends first, which leaves the
// SUBSCRIBE in doubt.
func (b *Backend) taken(ctx context.Context, conn *gostomp.Conn) error {
	sock := b.writerOf(conn)
	for {
		var progress, closed <-chan struct{}
		if sock != nil {
			progress, closed = sock.progressed(), sock.closed
		}
		if conn.Stats().CurrentWriteChanSize == 0 {
			return nil
		}
		if sock == nil {
			return gostomp.ErrClosedUnexpectedly
		}
		select {
		case <-progress:
		case <-closed:
			sock = nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// lent reports whether conn is the connection the caller gave
// [OpenWithClient] and the backend still has, whose socket this driver does
// not wrap.
func (b *Backend) lent(conn *gostomp.Conn) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return conn == b.conn && b.sock == nil
}

// libraryClosed reports whether go-stomp has closed conn, a connection the
// caller gave [OpenWithClient], whose socket this driver does not watch.
//
// Nothing else says so. A connection whose process loop ends with frames in
// its write queue keeps them there: go-stomp closes the queue's channel, which
// keeps what it holds, so the queue reads full for good and [Backend.room]
// never let a frame through to meet the ErrAlreadyClosed that used to report
// the death. Every publication then waited for the outer bound and was told
// to retry, and the client stayed Ready. go-stomp's Send answers the question
// at once, though: it returns ErrAlreadyClosed under its closeMutex before it
// builds the frame, and otherwise runs the frame's options before it queues
// anything, so a Send whose only option refuses queues nothing.
// TestLibraryClosedWritesNoFrame pins that.
//
// It is not asked while the queue is full at go-stomp's default capacity. A
// frame waits inside go-stomp for a slot only then, holding closeMutex for the
// connection's MsgSendTimeout, and the question would wait behind it. Only the
// caller's own frames fill the queue that far, because the driver's stop at
// the gate. The library does not say what capacity a connection was built
// with, so on one built with ConnOpt.WriteChannelCapacity of 16 to 19 the
// queue is full below 20, a frame the caller wrote can be waiting there, and
// the question waits behind it for up to MsgSendTimeout (measured: 2.9 s of a
// 3 s one, for a publication with a 100 ms deadline). With a MsgSendTimeout of
// zero go-stomp's own wait has no bound, and nor has this one.
func libraryClosed(conn *gostomp.Conn) bool {
	if conn.Stats().CurrentWriteChanSize >= writeQueue {
		return false
	}
	return errors.Is(conn.Send("", "", nil, refuseFrame), gostomp.ErrAlreadyClosed)
}

// errNoFrame is how [refuseFrame] stops a Send before it queues anything.
var errNoFrame = errors.New("iqmq/activemq/stomp: no frame")

// refuseFrame is the one option of [libraryClosed]'s Send.
func refuseFrame(*frame.Frame) error { return errNoFrame }

// dialTimedOut is err, or [errDialTimedOut] carrying err's sentence when
// Config.DialTimeout ended the dial (dial is done) and the caller's own
// context had not (caller is not). That failure used to come back as the
// context's DeadlineExceeded, which told a caller with time left that its own
// deadline was the problem. The context error is not kept in the chain, so
// nothing reads it as the caller's.
func dialTimedOut(caller, dial context.Context, err error) error {
	if caller.Err() != nil || dial.Err() == nil {
		return err
	}
	return fmt.Errorf("%w: %v", errDialTimedOut, err) //nolint:errorlint // the sentence only: see above
}

// checkBroker is the gate, read off the CONNECTED frame's `server` header.
//
// Two questions, and both of them are answered by one string. The PRODUCT
// decides the whole destination mapping -- a client configured for Classic and
// pointed at Artemis publishes to `VirtualTopic.orders` on a broker that has no
// such convention, and nothing consumes it -- and the VERSION decides whether
// the mapping this driver emits exists at all: Artemis's FQQN, which is how a
// shared durable subscription is named here, arrived in 2.7, and STOMP 1.2
// with `client-individual` acknowledgement arrived in Classic 5.6. A broker
// that sends no header at all is accepted, because absence is not disagreement
// (`activemq.CheckAtLeast`).
func (b *Backend) checkBroker(server string) error {
	if err := activemq.CheckProduct(b.cfg.Broker, server); err != nil {
		return err
	}
	got, ok := activemq.ParseVersion(server)
	if !ok {
		return nil
	}
	if b.cfg.Broker == activemq.Classic {
		return activemq.CheckAtLeast(got, activemq.MinClassicSTOMP, "ActiveMQ Classic's STOMP transport")
	}
	return activemq.CheckAtLeast(got, activemq.MinArtemisFQQN,
		"Artemis's STOMP acceptor with a fully qualified queue name")
}

// dialNet opens the socket, with TLS when the configuration or the address
// asks for it.
func (b *Backend) dialNet(ctx context.Context, addr string) (net.Conn, error) {
	target := withPort(stripScheme(addr), b.cfg.TLS != nil || isTLSAddr(addr))
	var d net.Dialer
	if b.cfg.TLS == nil && !isTLSAddr(addr) {
		return d.DialContext(ctx, "tcp", target)
	}
	cfg := b.cfg.TLS
	if cfg == nil {
		cfg = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if b.cfg.InsecureSkipVerify {
		cfg = cfg.Clone()
		cfg.InsecureSkipVerify = true
	}
	if cfg.ServerName == "" && !cfg.InsecureSkipVerify {
		host, _ := splitHostPort(target)
		cfg = cfg.Clone()
		cfg.ServerName = host
	}
	raw, err := d.DialContext(ctx, "tcp", target)
	if err != nil {
		return nil, err
	}
	tc := tls.Client(raw, cfg)
	if err := tc.HandshakeContext(ctx); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return tc, nil
}

// nextAddr is the endpoint the dial loop's next attempt uses, and its index in
// Config.Addrs.
//
// The list is tried round-robin ACROSS attempts rather than all of them per
// attempt, so that the backoff is what paces the loop: an attempt that tried
// every address would make the delay between attempts a function of the list's
// length, and a five-address failover set would hammer a down broker five
// times per interval. It is `drivers/amqp10`'s rule and the reasoning is the
// same.
//
// The walk is the dial loop's alone. Every source used to draw from this one
// counter as well, so the attempts of different diallers interleaved: with a
// live node and a dead one, the client's own dial took the live node and every
// second OpenSource drew the dead one and failed, and two sources re-dialling
// together could keep handing each other the live node and drawing the dead
// one themselves. A source walks the list itself ([Source.nextAddr]).
func (b *Backend) nextAddr() (int, string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	at := b.addr % len(b.cfg.Addrs)
	b.addr = at + 1
	return at, b.cfg.Addrs[at]
}

// liveAddr is the index in Config.Addrs of the address the backend's
// connection reached, which is where a source starts its own walk: the one
// node the client has just shown to be up. It is zero for a connection the
// caller gave, which no address of this backend's dialled.
func (b *Backend) liveAddr() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.connAddr
}

// startSupervisor derives the supervisor's context from the caller's and
// starts the loop.
func (b *Backend) startSupervisor(ctx context.Context) {
	superCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	b.superCtx, b.superCancel = superCtx, cancel
	go b.supervise(superCtx)
}

// supervise drives the reconnect loop.
//
// It does NOT poll the connection. go-stomp exposes no predicate for a
// connection's death -- `Session`, `Server`, `Version` and `Stats` are all
// answered from memory, and the only frames that would prove liveness either
// publish a message or make the broker answer with an ERROR frame that closes
// the connection -- so the honest design is the opposite of a health poll: the
// OPERATION that meets the failure reports it and this goroutine is what acts
// on the report. A driver that polled would have to send something, and there
// is nothing safe to send.
//
// The two reporting entry points are [Backend.connectionLostFor], which a sink
// calls with the connection it met the failure on, and [Backend.reportLostFor],
// which is all a socket watcher may do from go-stomp's reader goroutine. A
// SOURCE reaches neither: it owns its own connection and repairs it through
// [Source.socketDied].
func (b *Backend) supervise(superCtx context.Context) {
	for {
		select {
		case <-b.closing:
			return
		case <-superCtx.Done():
			return
		case <-b.lost:
		}
		if b.Closed() {
			return
		}
		notice, ok := b.takeNotice()
		if !ok {
			// The bell rang for a notice a previous round already took,
			// which is what two reports of one death sound like.
			continue
		}
		if b.stale(notice) {
			// About a connection that has already been replaced by a working
			// one: acting on it would disconnect the replacement.
			b.staleNotices.Add(1)
			continue
		}
		cause := notice.cause
		// The invalidation happens HERE and not in the watcher, and the
		// order is the specification: the generation is bumped and every handle's
		// tokens are invalidated before anything is re-dialled. A notice
		// that did this itself would race the operation path, which also
		// reports a death it met -- and the loser would have found b.conn
		// already replaced and disconnected a connection that was working.
		// This is a no-op when the operation that met the death got here
		// first, because there is nothing left to invalidate.
		//
		// A NIL connection is "whatever is current", and this is the one
		// place that meaning is right: the supervisor is acting on a notice
		// it has just found not stale, so the connection it is about is the
		// connection in place. Everywhere else the caller knows which socket
		// it met the failure on and says so.
		b.connectionLostFor(nil, cause)
		// Anything reported behind this notice is the SAME death: two
		// handles and a watcher can all report one socket, and the teardown
		// above has just reported the one it did.
		// Discarding collapses them into the single re-dial they deserve,
		// and nothing newer can exist yet because there is no connection to
		// die until the dial below makes one.
		b.takeNotice()
		select {
		case <-b.lost:
		default:
		}
		b.mu.Lock()
		final := b.neverRedials()
		b.mu.Unlock()
		if final != nil {
			// A borrowed connection is the caller's, and a client that was
			// told not to reconnect asked for this: Degraded is terminal
			// and the honest answer. So is a client handed its connection
			// with no address to dial a replacement at: the resolved
			// default is localhost, which is not where that connection went.
			// [Backend.connectionLostFor] has already put the reason where
			// every later operation reads it, and Health reports the same
			// one. It used to report errClosed, which is errors.Is
			// mq.ErrClosed, so a caller watching Health read a client nobody
			// had closed as closed and never learnt which setting stopped it.
			b.health.Degraded(final)
			return
		}
		ctx, cancel := context.WithCancel(superCtx)
		stop := make(chan struct{})
		go func() {
			select {
			case <-b.closing:
				cancel()
			case <-stop:
			}
		}()
		err := b.reconn.Connect(ctx)
		close(stop)
		cancel()
		if err != nil {
			// Connect gives up only when the client is closing or when
			// ReconnectAttempts is spent, and only the second is this
			// loop's to report: a closed client answers ErrClosed first.
			if !b.Closed() {
				b.mu.Lock()
				b.gone = fmt.Errorf("%w: %w", errRedialsSpent, err)
				b.mu.Unlock()
			}
			b.health.Degraded(err)
			return
		}
		b.reconnects.Add(1)
	}
}

// neverRedials is the configuration's reason never to replace a lost
// connection, or nil when the dial loop replaces it. The caller holds b.mu.
func (b *Backend) neverRedials() error {
	switch {
	case b.own != driverkit.ClientOwned:
		return errBorrowedLost
	case b.cfg.NoReconnect:
		return errNoReconnect
	case b.noAddrs:
		return errNoAddrsLost
	}
	return nil
}

// connectionLostFor tears down the backend's connection and invalidates every
// handle on it, for a caller that knows which connection it met the failure
// on.
//
// go-stomp reports a dead connection as an error on the next frame and has no
// event of its own, so the place that knows is the one that met it: a SINK, on
// the backend's connection (`Sink.Publish`), or [Backend.supervise] acting on
// a notice a watcher left. A SOURCE never reaches here -- it owns its own
// socket and repairs it through [Source.socketDied] -- and the sentence this
// replaced said a source calls it, which is the belief exists to remove. It said so because a source once did.
//
// The generation is bumped FIRST, so that from this instant every delivery
// every source handed out is stale and a settlement carrying one is refused
// rather than applied to whatever takes its place -- and only then is
// the reconnect loop woken.
//
// When `failed` is no longer the current connection the report is about one
// the supervisor has already replaced, and acting on it would tear down the
// replacement -- so it does nothing. A NIL connection means "whatever is
// current", which only the supervisor may say, because only the supervisor has
// just established that the notice it holds is not stale.
//
// The notice it leaves BEHIND it names the generation it tore down, which is
// what keeps the same rule true one hop later: the supervisor may read that
// notice after a re-dial has already succeeded.
func (b *Backend) connectionLostFor(failed *gostomp.Conn, cause error) {
	b.mu.Lock()
	if failed != nil && b.conn != failed {
		b.mu.Unlock()
		b.staleNotices.Add(1)
		return
	}
	conn, sock := b.conn, b.sock
	// The generation of the connection this call is tearing down, read
	// under the same lock that clears it, so that the notice posted at the
	// end names a connection rather than "whatever is current when the
	// supervisor reads it".
	gen := b.connGen
	b.conn, b.sock = nil, nil
	// A loss the configuration makes terminal is recorded HERE, under the
	// lock that clears the connection, and not when the supervisor gets to
	// it: a borrowed connection has no supervisor at all, and an operation
	// in between would be told to retry a client nothing will repair.
	if b.gone == nil {
		b.gone = b.neverRedials()
	}
	srcs := make([]*Source, 0, len(b.srcs))
	for s := range b.srcs {
		srcs = append(srcs, s)
	}
	sinks := make([]*Sink, 0, len(b.sinks))
	for s := range b.sinks {
		sinks = append(sinks, s)
	}
	b.mu.Unlock()
	if conn == nil {
		// Another goroutine got here first; the generation has already been
		// bumped and the handles already invalidated.
		return
	}
	b.reconn.Lost(cause)
	for _, s := range srcs {
		s.connectionLost(cause)
	}
	for _, s := range sinks {
		s.connectionLost()
	}
	// The broker's last frames reach the publications waiting on them
	// before the connection is dropped (watchedConn.settle).
	sock.settle(libraryCloseWait)
	_ = conn.MustDisconnect()
	b.reportLostFor(gen, cause)
}

// libraryCloseWait bounds how long a repair waits for go-stomp to close a
// socket the broker dropped, and how long [Source.Close] waits for it to finish
// with that source's connections and subscriptions. go-stomp closes one as soon
// as its process loop has handed out what it read, which takes microseconds, so
// the bound only matters to a loop that cannot finish.
const libraryCloseWait = time.Second

// reportLostFor wakes the supervisor about ONE connection generation, and is
// the WHOLE of what a death notice from watch.go does.
//
// It never blocks and it never touches the connection, so it is safe to call
// from go-stomp's reader goroutine and safe to call about a connection that
// has already been replaced -- the supervisor decides what, if anything, is
// still there to repair. `noticeMu` is held for two field
// writes and across no I/O and no other lock, which is what keeps that true.
//
// A report about a generation at least as new as the one already waiting
// REPLACES it; an older one is dropped. That is the collapsing the single
// buffered slot used to do by refusing the second writer, done the right way
// round: a stale report can no longer hide a live one.
func (b *Backend) reportLostFor(gen uint64, cause error) {
	b.noticeMu.Lock()
	if !b.pending || gen >= b.notice.gen {
		b.notice, b.pending = lostNotice{gen: gen, cause: cause}, true
	}
	b.noticeMu.Unlock()
	select {
	case b.lost <- struct{}{}:
	default:
	}
}

// reportClosed is the death notice for a socket that was CLOSED, about
// connection generation gen.
//
// It reports only while that connection is still the installed one, because a
// close is either the library's or this driver's and the installation is what
// tells them apart: every close the driver makes of its own accord uninstalls
// the connection first -- [Backend.dial] replaces it, [Backend.connectionLostFor]
// and [Backend.closeNative] clear it -- and a dial that failed never installed
// it. What is left is go-stomp closing a connection this backend is still
// using: a heart-beat timeout, or an ERROR frame nobody was waiting on. That
// is a death the supervisor has to hear about, and before this it heard
// nothing: health stayed Ready and nothing re-dialled.
//
// It may run on go-stomp's process loop while that holds the connection's
// `closeMutex`, so it takes `b.mu` for two field reads and nothing else -- the
// lock is never held across a call into the library -- and the report itself
// is [Backend.reportLostFor], which never blocks.
func (b *Backend) reportClosed(gen uint64, cause error) {
	b.mu.Lock()
	installed := b.conn != nil && b.connGen == gen
	b.mu.Unlock()
	if installed {
		b.reportLostFor(gen, cause)
	}
}

// refusedForGood reports whether a dial failed for a reason no retry changes:
// the product gate, the version gate, and the broker refusing the credentials.
func (b *Backend) refusedForGood(err error) bool {
	code := mq.CodeOf(b.errs.Map(mq.OpOpen, "", "", err))
	return code == mq.CodeUnsupported || code == mq.CodeUnauthorized || code == mq.CodeForbidden
}

// takeNotice removes the waiting death notice, if there is one.
func (b *Backend) takeNotice() (lostNotice, bool) {
	b.noticeMu.Lock()
	defer b.noticeMu.Unlock()
	n, ok := b.notice, b.pending
	b.notice, b.pending = lostNotice{}, false
	return n, ok
}

// stale reports whether a death notice is about a connection that has since
// been replaced by one that is still in place. A notice arriving while there
// is no connection at all is never stale: then there is nothing a re-dial
// could damage.
//
// EVERY notice names a generation, and that is the whole of the rule.
// There used to be an escape: generation zero meant "the
// one current when this was sent", which the operation path used because it
// had just met the death on the current connection -- and it is exactly the
// notice that cannot be ordered against the dial loop. [Backend.supervise]
// drains the channel after invalidating and before re-dialling, so an
// operation whose report landed in the gap between the drain and the new
// connection left a never-stale notice behind; the supervisor read it after
// the re-dial had succeeded, tore down the connection it had just made, and
// the next publication failed with "the connection is not established". That
// is `TestCriticalSinkRecoversAfterTheConnectionDies` failing once per two
// hundred runs on a two-CPU runner -- the same symptom the specification fixed for the WATCHER's report, from the one reporter it left uncovered.
//
// Generation zero survives as an honest value: it is the generation of a
// connection handed to [BackendWithClient], which no dial produced.
func (b *Backend) stale(n lostNotice) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.conn != nil && n.gen != b.connGen
}

// lostNotice is one death notice: the connection generation it is about, and
// why. See [Backend.lost].
type lostNotice struct {
	gen   uint64
	cause error
}

// onReconnect fires the hook.
//
// It is wired from [Config.Hooks] and not from the client's, because a driver
// cannot reach its client's hooks: a Backend is built before the Client that
// holds them. That is the gap the maintenance notes records as the specification, unchanged
// through six increments, and taking Hooks in the driver's own Config is what
// every driver in this repository does about it.
func (b *Backend) onReconnect(ctx context.Context, ev mq.ReconnectEvent) {
	if b.cfg.Hooks.OnReconnect != nil {
		b.cfg.Hooks.OnReconnect(ctx, ev)
	}
}

// connection returns the live connection and the generation it belongs to.
// With none, it says whether one is coming: the retryable errNotConnected while
// the dial loop may still make one, and [Backend.gone] once nothing will.
func (b *Backend) connection(ctx context.Context) (*gostomp.Conn, uint32, error) {
	if err := b.CheckOpen(ctx); err != nil {
		return nil, 0, err
	}
	b.mu.Lock()
	conn, gone := b.conn, b.gone
	b.mu.Unlock()
	switch {
	case conn != nil:
		return conn, b.reconn.Generation(), nil
	case gone != nil:
		return nil, 0, gone
	}
	return nil, 0, errNotConnected
}

// goneForGood reports whether the backend's connection will never be replaced
// ([Backend.gone]).
func (b *Backend) goneForGood() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.gone != nil
}

// unansweredOn is conn's count of unanswered frames, or nil when conn is not
// the connection this backend dialled and still has in place -- the caller's
// own, or one already replaced. nil proves nothing, which is the safe answer
// for both.
func (b *Backend) unansweredOn(conn *gostomp.Conn) *atomic.Int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if conn != b.conn {
		return nil
	}
	return b.unanswered
}

// Backoff is the delay for one dial attempt, which a source uses
// to pace its OWN re-dial: the connection a source dials is not the backend's,
// so the Reconnector cannot pace it, and a source that dialled on every fetch
// would busy-spin against a broker that is down.
func (b *Backend) Backoff(attempt int, prev time.Duration) time.Duration {
	return b.reconn.Backoff(attempt, prev)
}

// Generation is the connection generation, which rises on every loss.
func (b *Backend) Generation() uint32 { return b.reconn.Generation() }

// Reconnects is how many reconnections have completed.
func (b *Backend) Reconnects() uint64 { return b.reconnects.Load() }

// Ambiguous is how many publications this backend could not resolve, which is the window as a number a deployment can read.
func (b *Backend) Ambiguous() uint64 { return b.ambiguous.Load() }

// Ping reports whether the connection is usable.
//
// STOMP has no ping frame a client may send, so what this does is the
// cheapest thing that reaches the broker and changes nothing: a receipted
// SEND would publish, and a receipted UNSUBSCRIBE of an id nobody holds is an
// ERROR frame that closes the connection. So it reports what the driver
// knows -- whether there is a live connection -- and says so rather than
// pretending to a round trip.
func (b *Backend) Ping(ctx context.Context) error {
	if err := b.CheckOpen(ctx); err != nil {
		return err
	}
	_, _, err := b.connection(ctx)
	if err != nil {
		return b.errs.Map(mq.OpOpen, "", "", err)
	}
	return nil
}

// Health is the backend's current state, answered without I/O.
//
// It is the client's own connection's, as the dial loop reports it, unless that
// is Ready and a source's window is held for good ([Source.keep]): then it is
// Degraded with that source's error, which counts what holds it. The sources
// are asked here rather than reporting to the dial loop's state, so that no
// source can clear another's failure, or leave its own behind.
func (b *Backend) Health() mq.HealthSnapshot {
	snap := b.BaseBackend.Health()
	if snap.State != mq.HealthReady {
		return snap
	}
	b.mu.Lock()
	srcs := slices.Collect(maps.Keys(b.srcs))
	b.mu.Unlock()
	for _, s := range srcs {
		// The same one of several each time, so that polling sees no change
		// where there is none.
		if err := s.windowSpent(); err != nil && (snap.Err == nil || err.Error() < snap.Err.Error()) {
			snap = mq.HealthSnapshot{State: mq.HealthDegraded, Err: err}
		}
	}
	return snap
}

// Admin is absent deliberately: STOMP has no topology frame, so this backend
// does not satisfy [mq.AdminBackend] and `Client.Admin()` reports
// ErrUnsupported rather than returning a surface that refuses every call. See
// admin.go.

// teardown closes every handle this backend made.
func (b *Backend) teardown() error {
	b.once.Do(func() { close(b.closing) })
	if b.superCancel != nil {
		b.superCancel()
	}
	b.mu.Lock()
	srcs := make([]*Source, 0, len(b.srcs))
	for s := range b.srcs {
		srcs = append(srcs, s)
	}
	sinks := make([]*Sink, 0, len(b.sinks))
	for s := range b.sinks {
		sinks = append(sinks, s)
	}
	b.srcs = map[*Source]struct{}{}
	b.sinks = map[*Sink]struct{}{}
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
	b.health.Close()
	return first
}

// closeNative disconnects the connection iqmq owns.
//
// The polite DISCONNECT is tried first, because it is what tells the broker to
// release the subscriptions' delivering sets rather than waiting for the
// socket to time out; a connection that will not answer its receipt is then
// dropped.
//
// On a connection this backend dialled, the reply queues stranded on its node
// are dropped first ([Backend.queueAddress]), the DISCONNECT's receipt being
// the broker saying it has processed every frame before it. Only as many go
// as the write queue has room for, under the publication gate, so that a
// broker that has stopped reading still costs Close its one DISCONNECT and
// nothing more.
//
// On such a connection, and only while it is up, the questions still running
// are waited for first, since nothing else could drop what they strand. Close
// does not cut a question short, so one waiting for its answer is cut later,
// by its own bound or its caller's context, and only then strands its reply
// queue: Close used to have dropped what was stranded by then and returned,
// and nothing asked again, so that reply queue was left on the broker for
// good. A question ends within Config.ReceiptTimeout of its dial, and one that
// would start after this point is refused before it makes a reply queue
// ([Backend.beginQuestion]).
func (b *Backend) closeNative() error {
	b.mu.Lock()
	conn, dialled, at := b.conn, b.sock != nil, b.cfg.Addrs[b.connAddr]
	b.conn, b.sock = nil, nil
	b.mu.Unlock()
	if conn == nil {
		return nil
	}
	if dialled {
		b.asking.Wait()
		b.queueMu.Lock()
		dropReplies(conn, b.strandedAt(at))
		b.queueMu.Unlock()
	}
	if err := conn.Disconnect(); err != nil {
		_ = conn.MustDisconnect()
	}
	return nil
}

// forget drops a handle from the backend's sets.
func (b *Backend) forget(src *Source, snk *Sink) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if src != nil {
		delete(b.srcs, src)
	}
	if snk != nil {
		delete(b.sinks, snk)
	}
}

// now reads the injected clock.
func (b *Backend) now() time.Time { return b.clock.Now() }

// stripScheme removes a leading scheme, such as `stomp://` or `stomp+ssl://`,
// from an endpoint.
//
// Only a scheme at the start is one: a scheme name and then "://", as
// [isTLSAddr] reads it. This cut at the first "://" anywhere, and a DSN host
// can hold one once decoded ("x%3A%2F%2F%5B127.0.0.1", or the same inside an
// IPv6 zone), so the dial and the CONNECT frame's login went to whatever
// followed it. A DSN host with "://" in it has a colon, so it is bracketed and
// never starts with a scheme.
func stripScheme(a string) string {
	i := strings.Index(a, "://")
	if i < 0 || !schemeName(a[:i]) {
		return a
	}
	return a[i+3:]
}

// schemeName reports whether s can stand before "://" as a scheme: a URL
// scheme name as RFC 3986 writes one, a letter and then letters, digits, "+",
// "-" or ".". An empty one passes too, so a typed "://host" still dials host
// as it did; a DSN host cannot start that way, because it is bracketed.
func schemeName(s string) bool {
	for i := range len(s) {
		switch c := s[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z':
		case i > 0 && (c >= '0' && c <= '9' || c == '+' || c == '-' || c == '.'):
		default:
			return false
		}
	}
	return true
}

// isTLSAddr reports whether an endpoint names a protected scheme.
//
// A scheme is case-insensitive, and [stripScheme] strips one in any case, so
// this reads it in any case too. It compared lower case only, and
// "STOMP+SSL://h" was stripped to "h" and dialled in plain text.
func isTLSAddr(a string) bool {
	i := strings.Index(a, "://")
	if i < 0 {
		return false
	}
	switch strings.ToLower(a[:i]) {
	case "stomp+ssl", "ssl", "stomps", "tls":
		return true
	}
	return false
}

// withPort gives an endpoint the default port when it names none.
func withPort(a string, useTLS bool) string {
	if _, port := splitHostPort(a); port != "" {
		return a
	}
	if useTLS {
		return a + ":" + DefaultTLSPort
	}
	return a + ":" + DefaultPort
}

// splitHostPort separates an endpoint's host from its port, IPv6 literals
// included.
func splitHostPort(s string) (host, port string) {
	if i := strings.LastIndex(s, "]"); i >= 0 {
		if j := strings.Index(s[i:], ":"); j >= 0 {
			return s[:i+1], s[i+j+1:]
		}
		return s, ""
	}
	i := strings.LastIndex(s, ":")
	if i < 0 {
		return s, ""
	}
	return s[:i], s[i+1:]
}

// brokerIsArtemis is a shorthand the sink and the source read.
func (b *Backend) brokerIsArtemis() bool { return b.cfg.Broker == activemq.Artemis }

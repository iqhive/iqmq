package rabbitfake

import (
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
)

// frameKind is which frame a dispatcher is delivering.
type frameKind uint8

// The frames the dispatcher carries. There is one queue per connection and
// they all travel in it, because the ORDER between them is the behaviour: a
// `basic.return` and the `basic.ack` that follows it are two frames on two Go
// channels, and the only thing that makes the driver see them in the right
// order is that one goroutine sent them in the order the broker produced them.
const (
	frDeliver frameKind = iota
	frReturn
	frConfirm
	frCancel
	frFlow
	frChanClose
	frConnClose
	frBlocking
	frBarrier
)

// frame is one thing the broker has to tell a client, in wire order.
type frame struct {
	kind frameKind
	ch   *fakeChan

	delivery amqp.Delivery
	ret      amqp.Return
	conf     amqp.Confirmation
	multiple bool
	tag      string
	active   bool
	notify   bool
	err      *amqp.Error
	blocking amqp.Blocking

	// out is the consumer's delivery channel for a `basic.deliver`. It is on
	// the frame rather than looked up when the frame is dispatched, because
	// by then the consumer may be gone and the delivery still has to reach
	// the channel that was handed to the driver.
	out chan amqp.Delivery

	// done is closed once the frame has been dispatched. It is what makes
	// [Broker.Sync] a barrier and what makes a close synchronous, so that a
	// test never has to poll for a tear-down that has already been decided.
	done chan struct{}
}

// fakeConn is one AMQP connection.
//
// The dispatcher is the whole design of this type. amqp091-go has one reader
// goroutine per connection; it decodes a frame, hands it to the channel it
// belongs to, and BLOCKS on the send -- which is why a slow listener can wedge
// a connection and why `notifyAll` has a timeout at all. So this has one
// goroutine per connection too, draining one FIFO, blocking on each send.
// Anything else -- a goroutine per channel, a goroutine per notification --
// would let two frames overtake each other and the driver's `basic.return`
// handling rests on them not doing that.
type fakeConn struct {
	b   *Broker
	id  int
	cfg client.DialConfig

	// stateMu guards the connection's own state. It is never held across a
	// send and never taken under the broker's mutex the other way round: the
	// broker takes b.mu and then reaches in here, so nothing in here may take
	// b.mu while holding stateMu.
	stateMu sync.Mutex
	closed  bool
	chans   []*fakeChan
	closes  []chan *amqp.Error
	blocks  []chan amqp.Blocking
	nextCh  int

	// dmu, dcond and frames are the dispatcher's queue. It is unbounded
	// because a bound would deadlock the broker against its own client: the
	// operation that enqueues a frame holds b.mu, and a bounded queue would
	// park it there until the dispatcher drained -- which may be waiting on a
	// listener that is waiting on a broker operation. The socket buffer a real
	// connection has is the same unbounded-enough thing.
	dmu      sync.Mutex
	dcond    *sync.Cond
	frames   []frame
	draining bool
	dead     bool

	// hard is closed when the broker is being torn down, and it releases
	// every blocking send. Without it a listener the driver stopped reading
	// would park the dispatcher for ever and no tear-down could finish.
	hard     chan struct{}
	hardOnce sync.Once
	wg       sync.WaitGroup

	// readMu guards the broker's reading of this connection, which a
	// resource alarm stops (see [ConnHandle.Alarm]). It is a leaf: it is
	// taken under the broker's mutex and nothing is taken under it.
	readMu sync.Mutex
	// alarm is the reason of an alarm raised and not yet met by a
	// publication, and armed says one is.
	alarm string
	armed bool
	// stopped is non-nil while the broker is not reading this connection,
	// and closed when it reads again. deferred holds what was written
	// meanwhile, in the order it was written, for the broker to read then.
	stopped  chan struct{}
	deferred []func()
	// limit is [Config.SocketBuffer], and held is how many bytes the socket
	// holds that the broker has not read. writing is non-nil while a write
	// that did not fit waits inside the socket, holding the connection's
	// write lock, and closed when it lets go (see [fakeConn.write]). cut says
	// the socket deadline of [fakeConn.CloseDeadline] ended that wait.
	limit   int
	held    int
	writing chan struct{}
	cut     bool
	// gone is closed when the connection closes, from either side, which is
	// what ends a round trip waiting on a broker that is not reading: the
	// library answers every call in flight when its connection shuts down.
	gone     chan struct{}
	goneOnce sync.Once
	// closeOnce has [fakeConn.close] shut the connection down once.
	closeOnce sync.Once
	// frameSize is the frame size the connection negotiated, zero for none
	// ([fakeConn.FrameSize]). It is fixed at the dial.
	frameSize int
}

var _ client.Conn = (*fakeConn)(nil)

// newConnLocked registers a new connection. The broker's mutex is held.
func (b *Broker) newConnLocked(cfg client.DialConfig) *fakeConn {
	c := &fakeConn{
		b: b, id: len(b.conns), cfg: cfg, limit: b.cfg.SocketBuffer,
		hard: make(chan struct{}), gone: make(chan struct{}),
		frameSize: negotiateFrameSize(cfg.FrameSize, b.cfg.FrameMax),
	}
	c.dcond = sync.NewCond(&c.dmu)
	b.conns = append(b.conns, c)
	return c
}

// start launches the dispatcher.
func (c *fakeConn) start() { c.wg.Go(c.loop) }

// goIfLive registers fn on the connection's goroutine group unless the
// connection has already drained, and reports whether it did.
//
// It exists because `c.wg` is the connection's accounting and [fakeConn.drain]
// is the only thing allowed to find it empty. A caller that has released the
// broker's mutex and then calls `c.wg.Go` is racing the whole of a connection
// close: `drain` sets `draining`, releases `dmu` and only then waits, so a
// `Go` that lands after that wait returned is `sync.WaitGroup`'s one
// documented misuse ("calls with a positive delta that occur when the counter
// is zero must happen before a Wait"). The race detector reports it as a
// write/read pair on the WaitGroup's semaphore with `drain` on one side, and
// `sync` may answer it with a panic instead.
//
// Deciding under `dmu` removes the window, for the driver's own `sink.attach`
// reason and with the same shape: either this registration completes before
// `drain` takes `dmu`, and the `Add` strictly precedes the `Wait` -- or `drain`
// got there first, `draining` is already set, and nothing is registered at all.
func (c *fakeConn) goIfLive(fn func()) bool {
	c.dmu.Lock()
	defer c.dmu.Unlock()
	if c.draining || c.dead {
		return false
	}
	c.wg.Go(fn)
	return true
}

// loop is the dispatcher: one frame at a time, in the order they were
// produced, until the connection drains.
func (c *fakeConn) loop() {
	for {
		f, ok := c.next()
		if !ok {
			return
		}
		c.dispatch(f)
		if f.done != nil {
			close(f.done)
		}
	}
}

// next waits for the head of the queue.
func (c *fakeConn) next() (frame, bool) {
	c.dmu.Lock()
	defer c.dmu.Unlock()
	for len(c.frames) == 0 {
		if c.draining {
			return frame{}, false
		}
		c.dcond.Wait()
	}
	f := c.frames[0]
	c.frames[0] = frame{}
	c.frames = c.frames[1:]
	return f, true
}

// post puts a frame at the back of the queue.
//
// force is for the close frame itself, which has to be accepted after the
// connection has stopped taking anything else -- otherwise a close would have
// to race its own queue. Anything refused has its done channel closed rather
// than dropped, so nothing waiting on a frame can be left waiting for ever.
func (c *fakeConn) post(f frame, force bool) {
	c.dmu.Lock()
	if c.dead || (c.draining && !force) {
		c.dmu.Unlock()
		if f.done != nil {
			close(f.done)
		}
		return
	}
	c.frames = append(c.frames, f)
	c.dcond.Signal()
	c.dmu.Unlock()
}

// enqueue posts a frame from a broker operation.
func (c *fakeConn) enqueue(f frame) { c.post(f, false) }

// sync waits until every frame already enqueued has been dispatched.
func (c *fakeConn) sync() {
	done := make(chan struct{})
	c.post(frame{kind: frBarrier, done: done}, false)
	<-done
}

// abort releases every blocking send, once.
func (c *fakeConn) abort() { c.hardOnce.Do(func() { close(c.hard) }) }

// drain stops the dispatcher, waits for it, and releases anything that was
// waiting on a frame it will now never dispatch.
//
// The dispatcher finishes what is already queued before it exits -- next()
// only gives up when the queue is EMPTY -- so a close frame posted just before
// a drain is still delivered. The cleanup afterwards is for the narrow window
// between the loop exiting and this flag being set, in which a force-posted
// frame can still arrive: closing its done channel is what keeps whoever
// posted it from waiting for ever.
func (c *fakeConn) drain() {
	c.dmu.Lock()
	if c.dead {
		c.dmu.Unlock()
		return
	}
	c.draining = true
	c.dcond.Broadcast()
	c.dmu.Unlock()
	c.wg.Wait()
	c.dmu.Lock()
	c.dead = true
	for i := range c.frames {
		if done := c.frames[i].done; done != nil {
			close(done)
		}
	}
	c.frames = nil
	c.dmu.Unlock()
}

// notifyTimeout reads the broker's abandonment policy.
func (c *fakeConn) notifyTimeout() time.Duration {
	c.b.mu.Lock()
	defer c.b.mu.Unlock()
	return c.b.cfg.NotifyTimeout
}

// dispatch delivers one frame, blocking on the send exactly as the library's
// reader does.
func (c *fakeConn) dispatch(f frame) {
	timeout := c.notifyTimeout()
	switch f.kind {
	case frBarrier:
		return
	case frDeliver:
		if f.ch.closed.Load() {
			// The channel closed while this delivery was in the queue, so
			// the broker has already put the message back (or, for a
			// `no-ack` consumer, already recorded it as gone) and the
			// consumer's channel is about to be closed. Sending now would
			// deliver a message twice and then panic on a closed channel.
			return
		}
		// A delivery is the one send that does not go through notifyAll: the
		// library never abandons a delivery, it buffers it. See
		// [DefaultConsumeBuffer] for what this fake does instead and why.
		select {
		case f.out <- f.delivery:
		case <-c.hard:
		}
	case frReturn:
		f.ch.notifyMu.RLock()
		listeners := f.ch.returns
		f.ch.notifyMu.RUnlock()
		notifyAll(listeners, f.ret, timeout, c.hard)
	case frConfirm:
		// The library's own dispatch: `basic.ack{multiple}` becomes
		// `confirms.Multiple`, which EXPANDS it per tag, and a single ack
		// becomes `confirms.One`, which resequences it. Both of them notify
		// from this goroutine, which is what keeps a confirm behind the
		// return that preceded it.
		if f.multiple {
			f.ch.confirms.multiple(f.conf, timeout, c.hard)
		} else {
			f.ch.confirms.one(f.conf, timeout, c.hard)
		}
	case frCancel:
		f.ch.notifyMu.RLock()
		listeners := f.ch.cancels
		f.ch.notifyMu.RUnlock()
		if f.notify {
			// Only a cancel the BROKER decided reaches `NotifyCancel`. A
			// client's own `basic.cancel` closes the delivery channel and
			// says nothing, because a driver that heard its own cancel back
			// would tear the subscription down a second time.
			notifyAll(listeners, f.tag, timeout, c.hard)
		}
		f.ch.closeConsumer(f.tag)
	case frFlow:
		f.ch.notifyMu.RLock()
		listeners := f.ch.flows
		f.ch.notifyMu.RUnlock()
		notifyAll(listeners, f.active, timeout, c.hard)
	case frChanClose:
		f.ch.teardown(f.err, timeout)
	case frConnClose:
		c.stateMu.Lock()
		chans := append([]*fakeChan(nil), c.chans...)
		closes, blocks := c.closes, c.blocks
		c.closes, c.blocks = nil, nil
		c.stateMu.Unlock()
		if f.err != nil {
			notifyAll(closes, f.err, timeout, c.hard)
		}
		for _, ch := range chans {
			ch.teardown(f.err, timeout)
		}
		for _, l := range closes {
			close(l)
		}
		for _, l := range blocks {
			close(l)
		}
	case frBlocking:
		c.stateMu.Lock()
		listeners := append([]chan amqp.Blocking(nil), c.blocks...)
		c.stateMu.Unlock()
		notifyAll(listeners, f.blocking, timeout, c.hard)
	}
}

// Channel opens a channel on this connection. `channel.open` is a round trip,
// so it waits for as long as the broker is not reading (see
// [ConnHandle.Alarm]).
func (c *fakeConn) Channel() (client.Channel, error) {
	if err := c.await(nil); err != nil {
		return nil, err
	}
	// Read before stateMu is taken: where both mutexes are held, the broker's
	// comes first ([Broker.InFlight]).
	maxCh, script := c.b.channelConfig()
	c.stateMu.Lock()
	if c.closed {
		c.stateMu.Unlock()
		return nil, amqp.ErrClosed
	}
	if maxCh > 0 && len(c.chans) >= maxCh {
		c.stateMu.Unlock()
		// The library's own refusal, not a broker frame: it runs out of
		// channel ids before it writes anything.
		return nil, amqp.ErrChannelMax
	}
	c.nextCh++
	ch := newChannel(c, c.nextCh, script)
	c.chans = append(c.chans, ch)
	c.stateMu.Unlock()
	if hook := c.b.channelHook(); hook != nil {
		hook(&ChannelHandle{ch: ch})
	}
	return ch, nil
}

// NotifyClose registers a connection-close listener.
func (c *fakeConn) NotifyClose(ch chan *amqp.Error) chan *amqp.Error {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.closed {
		close(ch)
		return ch
	}
	c.closes = append(c.closes, ch)
	return ch
}

// NotifyBlocked registers a `connection.blocked` listener.
func (c *fakeConn) NotifyBlocked(ch chan amqp.Blocking) chan amqp.Blocking {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.closed {
		close(ch)
		return ch
	}
	c.blocks = append(c.blocks, ch)
	return ch
}

// IsClosed reports whether the connection has closed.
func (c *fakeConn) IsClosed() bool {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.closed
}

// Close closes the connection and every channel on it, the way a client's own
// Close does: no error reaches a `NotifyClose` listener, but every
// notification channel is closed.
//
// `connection.close` is a round trip, and the library's Close waits for its
// answer with no bound, so this waits for as long as the broker is not reading
// (see [ConnHandle.Alarm]). [fakeConn.CloseDeadline] is the bounded form.
//
// A connection that has already closed, from either side, is answered with
// amqp091's ErrClosed (504), as the library answers it: this fake answered
// nil, so a driver that closed a dead connection again passed here and
// returned the library's 504 from Client.Close on a broker.
func (c *fakeConn) Close() error {
	if c.IsClosed() {
		return amqp.ErrClosed
	}
	if err := c.await(nil); err != nil {
		return err
	}
	c.close(nil, false)
	return nil
}

// CloseDeadline is [fakeConn.Close] with the library's bound on the close
// handshake: the socket deadline. A broker that is not reading never answers,
// so the deadline passes and the call reports the library's I/O timeout. The
// connection is closed either way, as the library's is, and what was written
// and not yet read the broker reads before it notices the socket has gone.
// The deadline is the socket's, so it also fails a write waiting inside a
// full socket (see [Config.SocketBuffer]), with the same timeout.
func (c *fakeConn) CloseDeadline(deadline time.Time) error {
	if c.IsClosed() {
		return amqp.ErrClosed
	}
	t := time.NewTimer(time.Until(deadline))
	defer t.Stop()
	err := c.await(t.C)
	if err != nil {
		c.readMu.Lock()
		c.cut = true
		c.readMu.Unlock()
		c.goneOnce.Do(func() { close(c.gone) })
		c.resume(false)
	}
	c.close(nil, false)
	return err
}

// ServerProperties is the `connection.start` table, which is where the
// broker's version comes from.
func (c *fakeConn) ServerProperties() amqp.Table { return c.b.serverProperties() }

// FrameSize is the frame size the connection negotiated, zero for none.
func (c *fakeConn) FrameSize() int { return c.frameSize }

// rabbitFrameMax is RabbitMQ's default `frame_max`, which is amqp091's
// default proposal too.
const rabbitFrameMax = 131072

// negotiateFrameSize is `connection.tune` as amqp091 v1.16.0 negotiates it:
// the client proposes [rabbitFrameMax] when its configuration names none and
// no limit when it is negative, the smaller of two proposals wins and zero on
// one side gives the other's, and a limit under 4096 is raised to it.
func negotiateFrameSize(client, server int) int {
	switch {
	case client == 0:
		client = rabbitFrameMax
	case client < 0:
		client = 0
	}
	switch {
	case server == 0:
		server = rabbitFrameMax
	case server < 0:
		server = 0
	}
	size := max(client, server)
	if client > 0 && server > 0 {
		size = min(client, server)
	}
	if size > 0 && size < 4096 {
		size = 4096
	}
	return size
}

// maxShortstr is the most an AMQP 0-9-1 shortstr holds: its length is one
// octet.
const maxShortstr = 255

// overlong is the first of ss that is longer than a shortstr holds, which
// amqp091 cannot encode.
func overlong(ss ...string) (string, bool) {
	for _, s := range ss {
		if len(s) > maxShortstr {
			return s, true
		}
	}
	return "", false
}

// overlongShortstr is [overlong] over a publication's shortstrs: the exchange,
// the routing key and the string properties.
func overlongShortstr(exchange, key string, pub *amqp.Publishing) (string, bool) {
	return overlong(exchange, key, pub.ContentType, pub.ContentEncoding, pub.CorrelationId, pub.ReplyTo,
		pub.Expiration, pub.MessageId, pub.Type, pub.UserId, pub.AppId)
}

// routingHeaders are the headers RabbitMQ reads as sender-selected
// distribution, matched as they are spelt.
var routingHeaders = [...]string{"CC", "BCC"}

// routingHeaderRefused reports the first of [routingHeaders] in h whose value
// is not an array, which RabbitMQ refuses, with the type it names in the
// refusal.
func routingHeaderRefused(h amqp.Table) (key, kind string, refused bool) {
	for _, k := range routingHeaders {
		v, ok := h[k]
		if !ok {
			continue
		}
		switch v.(type) {
		case []any:
			continue
		case []byte:
			return k, "binary", true
		case string:
			return k, "longstr", true
		case int32:
			return k, "signedint", true
		case int64:
			return k, "long", true
		default:
			return k, "unknown", true
		}
	}
	return "", "", false
}

// headerFramePayload is the payload of the content header frame a client
// writes for pub, worked out from AMQP 0-9-1's encoding: the class, the
// weight, the body size and the property flags, then each property that is
// set, a shortstr as a length octet and its bytes and the header table as a
// longstr of its entries. RabbitMQ refuses a frame whose payload is larger
// than the negotiated frame size less the frame's header and end octet.
func headerFramePayload(pub *amqp.Publishing) int {
	n := 2 + 2 + 8 + 2
	shortstrs := [...]string{
		pub.ContentType, pub.ContentEncoding, pub.CorrelationId, pub.ReplyTo,
		pub.Expiration, pub.MessageId, pub.Type, pub.UserId, pub.AppId,
	}
	for _, s := range shortstrs {
		if s != "" {
			n += 1 + len(s)
		}
	}
	if len(pub.Headers) > 0 {
		n += tablePayload(pub.Headers)
	}
	if pub.DeliveryMode > 0 {
		n++
	}
	if pub.Priority > 0 {
		n++
	}
	if !pub.Timestamp.IsZero() {
		n += 8
	}
	return n
}

// tablePayload is a field table's encoding: its length and, per entry, the
// key as a shortstr and the value with its type octet.
func tablePayload(t amqp.Table) int {
	n := 4
	for k, v := range t {
		n += 1 + len(k) + valuePayload(v)
	}
	return n
}

// valuePayload is one field value's encoding, type octet included.
func valuePayload(v any) int {
	switch v := v.(type) {
	case nil:
		return 1
	case bool, byte, int8:
		return 2
	case int16, uint16:
		return 3
	case int, int32, uint32, float32:
		return 5
	case amqp.Decimal:
		return 6
	case int64, float64, time.Time:
		return 9
	case string:
		return 5 + len(v)
	case []byte:
		return 5 + len(v)
	case amqp.Table:
		return 1 + tablePayload(v)
	case []any:
		n := 5
		for _, e := range v {
			n += valuePayload(e)
		}
		return n
	default:
		return 1
	}
}

// Native is the escape hatch the real connection has. There is no
// *amqp091.Connection behind a fake, so it returns nil -- and it is here so
// that a driver that reaches for the hatch gets a nil it can test for rather
// than failing to compile against the fake.
func (c *fakeConn) Native() *amqp.Connection { return nil }

// close closes the connection once, with a cause or without one.
//
// abort is for the broker's own tear-down: it releases every blocking send
// first, so a notification with nowhere to go is dropped instead of parking
// the dispatcher. A FAULT does not abort -- the point of
// [ConnHandle.CloseWith] is that the driver's listener really receives the
// error -- so it blocks on the send like the library does.
//
// Two may close a connection at once, and the second waits for the first, as
// in the library's shutdown. It used to go on and stop the dispatcher, which
// could be before the first had posted its close: every listener of every
// channel then stayed open for good.
func (c *fakeConn) close(cause *amqp.Error, abort bool) {
	if abort {
		c.abort()
	}
	c.closeOnce.Do(func() {
		c.stateMu.Lock()
		c.closed = true
		chans := append([]*fakeChan(nil), c.chans...)
		c.stateMu.Unlock()
		c.goneOnce.Do(func() { close(c.gone) })
		// Every channel goes with the connection, and every delivery those
		// channels were holding goes back to its queue. Doing it here rather
		// than in the dispatcher means the broker's state is already correct
		// by the time the driver is told, which is the order a broker does it
		// in: the requeue happens at the broker, the notification is what
		// travels.
		c.b.mu.Lock()
		for _, ch := range chans {
			ch.markClosedLocked(cause)
		}
		c.b.pumpLocked()
		c.b.mu.Unlock()
		done := make(chan struct{})
		c.post(frame{kind: frConnClose, err: cause, done: done}, true)
		<-done
	})
	c.drain()
}

// await is where a round trip waits for a broker that is not reading this
// connection (see [ConnHandle.Alarm]), and for a write waiting inside a full
// socket, which holds the connection's write lock that the round trip's
// request needs (see [fakeConn.write]). It returns at once while the broker
// is reading and nothing holds the lock; otherwise when both are so, when the
// connection closes from either side, or when timeout fires, which is how
// [fakeConn.CloseDeadline] models the library's socket deadline.
func (c *fakeConn) await(timeout <-chan time.Time) error {
	for {
		c.readMu.Lock()
		wait := c.stopped
		if wait == nil {
			wait = c.writing
		}
		c.readMu.Unlock()
		if wait == nil {
			return nil
		}
		select {
		case <-wait:
		case <-c.gone:
		case <-c.hard:
		case <-timeout:
			return os.ErrDeadlineExceeded
		}
		if !c.live() {
			return amqp.ErrClosed
		}
	}
}

// live reports whether the connection is still open from both sides.
func (c *fakeConn) live() bool {
	select {
	case <-c.gone:
		return false
	case <-c.hard:
		return false
	default:
		return true
	}
}

// frameBytes is what a frame with no body costs the socket: AMQP 0-9-1's frame
// header and its end octet.
const frameBytes = 8

// noRelease is what [fakeConn.write] returns for a write that did not wait.
func noRelease() {}

// write is the client writing a frame of n bytes, and it returns once the
// socket has taken it, with the function that lets go of the connection's
// write lock, which the caller runs once the frame is written.
//
// While the broker reads the connection, or the socket has room
// ([Config.SocketBuffer]), the socket takes it at once. Otherwise the write
// waits inside the socket, as amqp091's does, holding the connection's write
// lock, so every other write and every round trip waits behind it; it goes on
// when the broker reads again, after what was written before it. It fails
// when the connection closes: with the socket deadline's I/O timeout when
// [fakeConn.CloseDeadline] cut it, and with a closed socket's error otherwise.
// A write waiting for the lock fails with [amqp091.ErrClosed] then. Neither
// wait looks at a context, as the library's do not.
func (c *fakeConn) write(n int) (func(), error) {
	for {
		c.readMu.Lock()
		if w := c.writing; w != nil {
			c.readMu.Unlock()
			select {
			case <-w:
			case <-c.gone:
			case <-c.hard:
			}
			if !c.live() {
				return noRelease, amqp.ErrClosed
			}
			continue
		}
		if c.stopped == nil || c.limit == 0 || c.held+n <= c.limit {
			if c.stopped != nil {
				c.held += n
			}
			c.readMu.Unlock()
			return noRelease, nil
		}
		w := make(chan struct{})
		c.writing = w
		stopped := c.stopped
		c.readMu.Unlock()
		release := func() {
			c.readMu.Lock()
			c.writing = nil
			c.readMu.Unlock()
			close(w)
		}
		select {
		case <-stopped:
		case <-c.gone:
		case <-c.hard:
		}
		if c.live() {
			return release, nil
		}
		c.readMu.Lock()
		cause := net.ErrClosed
		if c.cut {
			cause = os.ErrDeadlineExceeded
		}
		c.readMu.Unlock()
		release()
		return noRelease, &net.OpError{Op: "write", Net: "tcp", Err: cause}
	}
}

// deferLocked is how a frame the client WRITES and does not wait for -- a
// publication or a settlement -- meets a broker that is not reading: read is
// what the broker does with it, and it is kept, in order, for when the broker
// reads again. It reports whether it kept read; when it did not, the caller
// does the reading itself, now. The broker's mutex is held.
//
// A raised alarm stops the reading at the first publication (see
// [ConnHandle.Alarm]), and that publication is the first frame kept.
func (c *fakeConn) deferLocked(publish bool, read func()) bool {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if c.stopped == nil && c.armed && publish {
		c.stopLocked()
	}
	if c.stopped == nil {
		return false
	}
	c.deferred = append(c.deferred, read)
	return true
}

// stopLocked is a raised alarm stopping the reading: the broker says so and
// reads nothing more. The connection's readMu is held.
func (c *fakeConn) stopLocked() {
	c.armed = false
	c.stopped = make(chan struct{})
	c.enqueue(frame{kind: frBlocking, blocking: amqp.Blocking{Active: true, Reason: c.alarm}})
}

// stopInside is a raised alarm meeting a publication of n bytes that the socket
// cannot hold. The broker stops at the publication's header, with most of it
// still to be written, so its own write is the one that waits.
func (c *fakeConn) stopInside(n int) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if c.stopped == nil && c.armed && c.limit > 0 && n > c.limit {
		c.stopLocked()
	}
}

// resume makes the broker read this connection again: everything written
// while it was not reading is read first, in the order it was written, and
// only then does a round trip waiting in [fakeConn.await] go on. A frame
// written while that catch-up runs joins the end of it.
func (c *fakeConn) resume(notify bool) {
	c.readMu.Lock()
	c.armed = false
	was := c.stopped != nil
	c.readMu.Unlock()
	if was && notify {
		c.enqueue(frame{kind: frBlocking, blocking: amqp.Blocking{Active: false}})
	}
	for {
		c.readMu.Lock()
		read := c.deferred
		c.deferred = nil
		if len(read) == 0 {
			stopped := c.stopped
			c.stopped, c.held = nil, 0
			c.readMu.Unlock()
			if stopped != nil {
				close(stopped)
			}
			return
		}
		c.readMu.Unlock()
		for _, r := range read {
			r()
		}
	}
}

// channelConfig reads the per-connection channel bound and the confirm framing
// new channels get.
func (b *Broker) channelConfig() (maxChannels int, script ConfirmScript) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.cfg.MaxChannels, b.cfg.Confirms
}

// channelHook reads the per-channel hook.
func (b *Broker) channelHook() func(*ChannelHandle) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.cfg.OnChannel
}

// serverProperties is the `connection.start` table.
//
// "product" and "version" are the two fields the version gates read, and
// "capabilities" is where a broker says what it can do. They are built fresh
// on every call so that a caller who mutates the table it was given cannot
// change what the next connection reports.
func (b *Broker) serverProperties() amqp.Table {
	b.mu.Lock()
	defer b.mu.Unlock()
	caps := amqp.Table{
		"publisher_confirms":           true,
		"consumer_cancel_notify":       true,
		"exchange_exchange_bindings":   true,
		"basic.nack":                   true,
		"connection.blocked":           true,
		"per_consumer_qos":             true,
		"authentication_failure_close": true,
	}
	for k, v := range b.cfg.Capabilities {
		caps[k] = v
	}
	return amqp.Table{
		"product":      b.cfg.Product,
		"version":      b.cfg.Version,
		"platform":     "Erlang/OTP",
		"copyright":    "rabbitfake",
		"cluster_name": "rabbitfake@localhost",
		"capabilities": caps,
	}
}

// ConnHandle is a test's handle on one connection the driver opened.
//
// It exists because the driver dials and opens its own channels: a test that
// wants to close the connection the driver is publishing on cannot be handed
// the connection at construction time, because it does not exist yet.
// [Config.OnConnection] hands it over at the moment it opens, and
// [Broker.Connections] finds it afterwards.
type ConnHandle struct{ c *fakeConn }

// ID is the connection's index in the order the broker accepted them, counting
// from zero.
func (h *ConnHandle) ID() int { return h.c.id }

// DialConfig is the configuration this connection was dialled with.
func (h *ConnHandle) DialConfig() client.DialConfig { return h.c.cfg }

// Channels are the channels open on this connection, in the order they were
// opened. A channel that has closed is not in the list.
func (h *ConnHandle) Channels() []*ChannelHandle {
	h.c.stateMu.Lock()
	chans := append([]*fakeChan(nil), h.c.chans...)
	h.c.stateMu.Unlock()
	out := make([]*ChannelHandle, 0, len(chans))
	for _, ch := range chans {
		if !ch.IsClosed() {
			out = append(out, &ChannelHandle{ch: ch})
		}
	}
	return out
}

// LastChannel is the most recently opened channel that is still open, or nil.
func (h *ConnHandle) LastChannel() *ChannelHandle {
	chans := h.Channels()
	if len(chans) == 0 {
		return nil
	}
	return chans[len(chans)-1]
}

// CloseWith closes the connection as the BROKER would, delivering err to every
// `NotifyClose` listener on the connection and on each of its channels.
//
// It is the fault the specification's "driver owns bounded reconnection" is tested with,
// and the important half is what it does to state rather than what it
// notifies: every delivery every channel was holding goes back to its queue,
// and every publication whose confirm had not arrived is resolved the way
// `deferredConfirmations.Close` resolves it. A driver that settles a delivery
// tag from before this point is settling a tag the new channel has reissued,
// which is the disqualifier.
func (h *ConnHandle) CloseWith(err *amqp.Error) { h.c.close(err, false) }

// Block emits `connection.blocked` with a reason, which is how RabbitMQ tells
// a publisher it is under resource pressure.
func (h *ConnHandle) Block(reason string) {
	h.c.enqueue(frame{kind: frBlocking, blocking: amqp.Blocking{Active: true, Reason: reason}})
	h.c.sync()
}

// Unblock emits `connection.unblocked`.
func (h *ConnHandle) Unblock() {
	h.c.enqueue(frame{kind: frBlocking, blocking: amqp.Blocking{Active: false}})
	h.c.sync()
}

// Alarm raises a memory or disk alarm against this connection, as RabbitMQ
// does to a publishing connection, with reason as the broker's reason.
//
// [ConnHandle.Block] only sends the notification. A real broker under an
// alarm also STOPS READING the connection, and that is what Alarm adds: the
// next publication on it is the last frame the broker reads, then it sends
// `connection.blocked`, and from there
//
//   - a frame the client writes and does not wait for -- a publication, a
//     settlement, a `basic.cancel` with noWait -- is written at once and read
//     only when the alarm clears, in the order it was written, so a confirm
//     for a publication arrives only then;
//   - a round trip -- `channel.open`, a declaration, `basic.qos`,
//     `basic.consume`, `basic.cancel`, `channel.close`, `connection.close` --
//     waits for the alarm to clear, or for the connection to close, or for
//     the deadline of [fakeConn.CloseDeadline].
//
// That is what RabbitMQ 4.3.5 does, observed under a disk alarm: a
// `queue.declare` written after the publication waited 72.8 seconds of a
// 60-second hold, and a `basic.publish` and a `basic.ack` returned at once.
// Deliveries go on flowing to the client meanwhile. [ConnHandle.ClearAlarm]
// ends it.
//
// A write returns at once only while the socket has room. With
// [Config.SocketBuffer] set, a write that does not fit waits inside the
// socket, and every frame after it waits behind it, as on RabbitMQ 4.3.5 once
// a few megabytes of publications have filled the buffers. The publication the
// alarm meets is one of those when it does not fit by itself: RabbitMQ stops
// reading at its header.
func (h *ConnHandle) Alarm(reason string) {
	h.c.readMu.Lock()
	defer h.c.readMu.Unlock()
	if h.c.stopped == nil {
		h.c.alarm, h.c.armed = reason, true
	}
}

// ClearAlarm clears an alarm [ConnHandle.Alarm] raised: the broker sends
// `connection.unblocked` if it had blocked the connection, reads what was
// written meanwhile, in order, and then answers the round trips that were
// waiting. It returns once all of that has been dispatched.
func (h *ConnHandle) ClearAlarm() {
	h.c.resume(true)
	h.c.sync()
}

// Reading reports whether the broker is reading this connection, which it
// stops doing under an alarm (see [ConnHandle.Alarm]).
func (h *ConnHandle) Reading() bool {
	h.c.readMu.Lock()
	defer h.c.readMu.Unlock()
	return h.c.stopped == nil
}

// WriteBlocked reports whether a write is waiting inside this connection's
// full socket, holding its write lock (see [Config.SocketBuffer]).
func (h *ConnHandle) WriteBlocked() bool {
	h.c.readMu.Lock()
	defer h.c.readMu.Unlock()
	return h.c.writing != nil
}

// Sync waits until this connection's dispatcher has drained.
func (h *ConnHandle) Sync() { h.c.sync() }

// IsClosed reports whether the connection has closed.
func (h *ConnHandle) IsClosed() bool { return h.c.IsClosed() }

// Connections are every connection the driver has opened, in order, closed
// ones included -- a test about reconnection needs to see that the first one
// is gone as well as that the second one exists.
func (b *Broker) Connections() []*ConnHandle {
	b.mu.Lock()
	conns := append([]*fakeConn(nil), b.conns...)
	b.mu.Unlock()
	out := make([]*ConnHandle, 0, len(conns))
	for _, c := range conns {
		out = append(out, &ConnHandle{c: c})
	}
	return out
}

// Connection is the i'th connection, or nil when there is no such connection.
func (b *Broker) Connection(i int) *ConnHandle {
	conns := b.Connections()
	if i < 0 || i >= len(conns) {
		return nil
	}
	return conns[i]
}

// LastConnection is the most recently opened connection, or nil.
func (b *Broker) LastConnection() *ConnHandle {
	conns := b.Connections()
	if len(conns) == 0 {
		return nil
	}
	return conns[len(conns)-1]
}

// Channels are every open channel across every connection, in the order they
// were opened.
func (b *Broker) Channels() []*ChannelHandle {
	var out []*ChannelHandle
	for _, c := range b.Connections() {
		out = append(out, c.Channels()...)
	}
	return out
}

// Channel is the i'th open channel, or nil.
func (b *Broker) Channel(i int) *ChannelHandle {
	chans := b.Channels()
	if i < 0 || i >= len(chans) {
		return nil
	}
	return chans[i]
}

// LastChannel is the most recently opened channel that is still open, or nil.
// It is what a test reaches for after letting the driver open its publisher.
func (b *Broker) LastChannel() *ChannelHandle {
	chans := b.Channels()
	if len(chans) == 0 {
		return nil
	}
	return chans[len(chans)-1]
}

// OpenChannels counts the channels open across every connection.
func (b *Broker) OpenChannels() int { return len(b.Channels()) }

// consumerTag generates a tag for a `basic.consume` that named none.
//
// The library generates one from the process name and a counter and never lets
// the SERVER choose, so the fake's generated tags look like a broker's and are
// numbered from a counter of the broker's own: a test that reads a tag out of
// an observation gets the same string on every run.
func (b *Broker) consumerTag() string {
	b.consumerSeq++
	return "ctag-rabbitfake-" + strconv.FormatUint(b.consumerSeq, 10)
}

package jetstream

import (
	"cmp"
	"context"
	"errors"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	natsgo "github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
)

// The asynchronous handlers are where the specification lives for this driver.
//
// A NATS client reports everything that goes wrong in the background through
// callbacks: the link dropped, the link came back, a subscription fell behind.
// JetStream adds a second channel — the consume error handler — which is how a
// deleted consumer, a leadership change and a missing heartbeat reach the
// driver. None of it surfaces on a publish or a fetch, so a driver that did not
// wire these would leave a caller polling a Health that never changed while its
// consumer had stopped existing.

// Health is the backend's current state. It is answered without I/O.
//
// The connection's part is what the handlers below set. Each source adds what
// is failing there ([source.failing]), read here and not set as it happens,
// because a source that has got over a failure tells nobody. So one source
// getting over its failure does not hide another's, and a source that closes
// takes its own along. Of all the failures that stand, the latest is the
// reason given.
func (b *Backend) Health() mq.HealthSnapshot {
	latest := b.linkFailure.Load()
	snap := b.health.Snapshot()
	if snap.State != mq.HealthReady && snap.State != mq.HealthDegraded {
		return snap
	}
	if snap.State == mq.HealthReady {
		latest = 0
	}
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	for s := range b.srcs {
		if f := s.failing(now); f.stands(now) && f.seq > latest {
			latest = f.seq
			snap = mq.HealthSnapshot{State: mq.HealthDegraded, Err: f.err}
		}
	}
	return snap
}

// onHealth runs after every transition of the connection's part of the health.
// It exists so that a transition has one place to fan out from, and it is where
// the Degraded reason is counted.
func (b *Backend) onHealth(snap mq.HealthSnapshot) {
	if snap.State == mq.HealthDegraded {
		b.degraded.Add(1)
	}
}

// degrade records a failure that belongs to the connection, or to no one
// source. It stands until the next reconnection.
func (b *Backend) degrade(err error) {
	b.linkFailure.Store(b.failures.Add(1))
	b.health.Degraded(err)
}

// onAsyncError is nats.go's catch-all for a failure that belongs to no call.
func (b *Backend) onAsyncError(_ *natsgo.Conn, sub *natsgo.Subscription, err error) {
	if err == nil {
		return
	}
	if errors.Is(err, natsgo.ErrPermissionViolation) {
		b.refuseWaits(err)
		b.refuseAsync(err)
		if refusesLookUp(err, b.cfg.Stream) {
			return
		}
	}
	if errors.Is(err, natsgo.ErrMaxSubscriptionsExceeded) {
		b.countRefusal()
		b.calls.wake()
	}
	if isSlowConsumer(err) {
		b.slow.Add(1)
		topic := ""
		if sub != nil {
			topic = TopicOf(b.cfg.SubjectPrefix, sub.Subject)
		}
		b.degrade(b.errs.Map(mq.OpFetch, topic, "", err))
		return
	}
	b.degrade(b.errs.Map(mq.OpFetch, "", "", err))
}

// onDisconnect records that the link went away. The client is retrying, so the
// state is Degraded and not Closed: Degraded is "usable but something is
// wrong, or not usable and may recover", which is exactly a NATS client between
// two connections.
func (b *Backend) onDisconnect(_ *natsgo.Conn, err error) {
	if err == nil {
		err = natsgo.ErrDisconnected
	}
	b.degrade(b.errs.Map(mq.OpOpen, "", "", err))
}

// onReconnect records that the link came back, clears the error and fires the
// caller's hook. The client library asks again for every source as the link
// comes back, so a consume loop that was failing starts afresh too. A message
// a source cannot decode is still there.
//
// It deliberately does NOT invalidate the source token tables. On JetStream an
// acknowledgement is a message to a delivery's own `$JS.ACK.…` reply subject,
// and that subject survives a reconnection: the consumer, its pending state and
// its ack floor are the server's, not the connection's. So a settlement made
// after a reconnection is still the right settlement for its delivery, and
// invalidating the generation here would answer ErrLeaseLost to a caller whose
// ack would have worked. What DOES make a token stale on this broker is a
// redelivery of the same record, which source.go detects by stream sequence.
func (b *Backend) onReconnect(nc *natsgo.Conn) {
	b.calls.enter()
	defer b.calls.leave()
	n := int(b.reconnects.Add(1))
	b.health.Ready()
	b.mu.Lock()
	for src := range b.srcs {
		if !src.loopFailure.forGood() {
			src.loopFailure = sourceFailure{}
		}
		src.askedAgain()
	}
	b.mu.Unlock()
	if h := b.cfg.Hooks.OnReconnect; h != nil {
		// The nats client gives its callback no context, so the hook gets
		// Background: there is no operation here to be part of.
		h(context.Background(), mq.ReconnectEvent{Driver: DriverName, Attempt: n})
	}
	_ = nc
}

// onClosed records that the connection will not come back. Closed is terminal in
// driverkit.Health, so a connection the server closed for good cannot be
// reported Ready again by a late callback.
func (b *Backend) onClosed(*natsgo.Conn) { b.health.Close() }

// callbacks follows nats.go's callback goroutine through the driver's
// handlers on one connection, for a confirmation waiting on a refusal that
// goroutine has yet to count ([Backend.countHeard]). Hooks.OnReconnect, and on
// a borrowed connection the connection's own handlers, run inside the
// driver's handlers, and they are what can hold the goroutine.
type callbacks struct {
	mu sync.Mutex
	// inside is how deep the goroutine is in the driver's handlers: a
	// chain's handler calls a backend's.
	inside int
	// changed is closed when the goroutine enters a handler, leaves the
	// last, or a refusal is counted; nil while nobody waits.
	changed chan struct{}
}

func (c *callbacks) enter() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.inside++
	c.wakeLocked()
}

func (c *callbacks) leave() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inside--; c.inside == 0 {
		c.wakeLocked()
	}
}

// wake tells a waiting confirmation that a refusal has been counted.
func (c *callbacks) wake() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wakeLocked()
}

func (c *callbacks) wakeLocked() {
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
}

// watch reports whether the goroutine is in one of the driver's handlers,
// and returns a channel closed at the next change.
func (c *callbacks) watch() (busy bool, changed <-chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.changed == nil {
		c.changed = make(chan struct{})
	}
	return c.inside > 0, c.changed
}

// onConsumeError is the JetStream consume loop's own error channel: a deleted
// consumer, a leadership change, a missing heartbeat, a pull request the server
// refused.
//
// It is a background failure in exactly the sense — nothing on the fetch
// path reports it, and the symptom is a consumer that simply stops receiving —
// so it reaches health and a counter. The topic and subscription are the
// source's, which is what makes the snapshot readable when a client has several.
//
// A loop that hears nothing from the server says so every two heartbeats,
// which is one pull. So a source that has gone two pulls without a failure has
// got over the last one. The library ends the loop when the durable is gone or
// the server calls its pull invalid, and that failure lasts until the source
// closes.
func (b *Backend) onConsumeError(src *source, err error) {
	if err == nil {
		return
	}
	until := b.now().Add(2 * cmp.Or(src.expiry, js.DefaultExpires))
	if errors.Is(err, js.ErrConsumerDeleted) || errors.Is(err, js.ErrBadRequest) {
		until = time.Time{}
	}
	b.sourceFailed(src, &src.loopFailure, err, until)
}

// onUndecodable reports a message src could neither decode nor settle. The
// message comes back a little over a lease later ([source.awayFor]) for as long
// as it is pending, so the failure is over once it has stayed away for twice
// that ([undecoded]).
func (b *Backend) onUndecodable(src *source, err error) {
	b.sourceFailed(src, &src.messageFailure, err, b.now().Add(src.undecoded.keep))
}

// prolong has health keep the latest message src could not use until until at
// least, for a time in which src asks for none ([source.standAside]).
func (b *Backend) prolong(src *source, until time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if f := &src.messageFailure; until.After(f.until) {
		f.until = until
	}
}

// sourceFailed counts a failure of src, and keeps it in slot for health until
// until.
func (b *Backend) sourceFailed(src *source, slot *sourceFailure, err error, until time.Time) {
	b.consumeErrs.Add(1)
	if !b.health.Closed() {
		b.degraded.Add(1)
	}
	err = b.errs.Map(mq.OpFetch, src.topic, src.subscription, err)
	b.mu.Lock()
	defer b.mu.Unlock()
	if !slot.forGood() {
		*slot = sourceFailure{err: err, seq: b.failures.Add(1), until: until}
	}
}

// sourceFailure is something that went wrong at a source, for health to report
// while it stands.
type sourceFailure struct {
	err error
	// seq is its place among the backend's failures ([Backend.failures]).
	seq uint64
	// until is when it is over if it has not come again, and zero for one
	// that is over only when the source closes.
	until time.Time
}

// stands reports whether health should report f. The zero sourceFailure is
// none.
func (f *sourceFailure) stands(now time.Time) bool {
	return f.err != nil && (f.until.IsZero() || now.Before(f.until))
}

// forGood reports whether f lasts until the source closes.
func (f *sourceFailure) forGood() bool { return f.err != nil && f.until.IsZero() }

// failing is the latest failure of s that stands, if one does. Messages that
// hold the whole window ([source.stays]) are one failure, and the reason given
// for them is that. The caller holds [Backend.mu].
func (s *source) failing(now time.Time) *sourceFailure {
	f := &s.messageFailure
	if held := s.stuck.Load(); held != nil && held.stands(now) {
		f = held
	}
	if loop := &s.loopFailure; loop.stands(now) && (loop.seq > f.seq || !f.stands(now)) {
		f = loop
	}
	return f
}

// chainHandlers puts this backend behind the driver's connection handlers on
// a connection handed to [BackendWithClient]: in the [chain] already in front
// of the connection's own handlers, or in a new one put in front of them.
// The connection's own handlers still run after the driver's.
//
// nats.go keeps one handler of each kind. Setting the driver's own would
// silence the caller's, and setting none, which is what a handed-over
// connection used to get, left Health blind to a lost link, a reconnection, a
// closed connection and a slow consumer, and Hooks.OnReconnect never fired.
// A handler the caller sets later replaces the chain's, and with it the
// driver's half.
func (b *Backend) chainHandlers(nc *natsgo.Conn) {
	// b.calls is set before a callback can reach b through the chain: the
	// handlers use it, and a callback in between found it nil and ended the
	// process.
	if _, ch := chains(nc); ch != nil {
		b.calls = ch.calls
		if ch.join(b) {
			b.chain = ch
			return
		}
	}
	b.calls = &callbacks{}
	asyncErr, disconnect, reconnect, closed := nc.ErrorHandler(), nc.DisconnectErrHandler(), nc.ReconnectHandler(), nc.ClosedHandler()
	ch := &chain{
		nc:         nc,
		calls:      b.calls,
		backends:   []*Backend{b},
		asyncErr:   asyncErr,
		disconnect: disconnect,
		reconnect:  reconnect,
		closed:     closed,
		// The deprecated disconnect handler has no getter, and nats.go
		// calls it only when no DisconnectErrHandler is set, which
		// installing one here would otherwise stop.
		legacyDisconnect: nc.Opts.DisconnectedCB,
		onChain:          isChain(asyncErr, disconnect, reconnect, closed),
	}
	nc.SetErrorHandler(ch.onAsyncError)
	nc.SetDisconnectErrHandler(ch.onDisconnect)
	nc.SetReconnectHandler(ch.onReconnect)
	nc.SetClosedHandler(ch.onClosed)
	b.chain = ch
}

// chain is the driver's handlers on one handed-over connection, one of each
// kind, in front of the handlers the connection had, serving every backend of
// this driver open behind it.
//
// A func cannot be compared, so a handler cannot safely be taken off a
// connection once anything may have been set after it. Each backend used to
// put four forwarders of its own in front, each calling the one it replaced,
// and they stayed after it closed: every event made one nested call per
// backend ever opened on the connection, and some millions of open and close
// cycles on a long-lived connection overflowed the stack of nats.go's callback
// goroutine, which ends the process. Now a backend joins this driver's chain
// on the connection, wherever it sits among the chains of the two NATS
// drivers, and leaves it when it closes. A chain whose last backend has left
// puts back the handlers it captured once it is in front, and then asks the
// chain those belong to to do the same if it serves nobody either. So a
// connection carries at most one chain of each NATS driver, and none once
// their backends have closed.
type chain struct {
	nc    *natsgo.Conn
	calls *callbacks
	// The handlers the connection had when the chain was put in front of
	// them, never written after.
	asyncErr         natsgo.ErrHandler
	disconnect       natsgo.ConnErrHandler
	legacyDisconnect natsgo.ConnHandler
	reconnect        natsgo.ConnHandler
	closed           natsgo.ConnHandler
	// onChain says those handlers are a chain's, of either NATS driver, so
	// the questions in [chainQuestion] and [chainIdle] go on to them. Never
	// written after.
	onChain bool

	mu sync.Mutex
	// backends are the backends the chain serves. The slice is replaced and
	// never written in place, so a handler ranges over the one it read.
	backends []*Backend
	// retired says the handlers the chain captured are back and the chain
	// serves nobody.
	retired bool
}

// The two NATS drivers can share a connection, which is how natsunified serves
// both profiles, and each must find its own chain however the other's sits in
// front of it: when it did not, every interleaving left another chain behind.
// The drivers share no code, so they share a protocol: two questions, passed
// to a chain's error handler as an error and recognised by their method
// names, which a chain answers and passes on only to handlers that are a
// chain's too, never to the caller's. drivers/nats declares the same two; the
// method names are the contract between them.

// chainQuestion is a question for the chains in front of a connection, front
// to back: each chain calls AskIQMQHandlerChain with itself, and passes the
// question on until the call answers true.
type chainQuestion interface {
	error
	AskIQMQHandlerChain(chain any) (answered bool)
}

// chainIdle asks the chain that receives it to put back the handlers it
// captured if it serves nobody and is in front ([chain.retireIfIdle]).
type chainIdle interface {
	error
	RetireIdleIQMQHandlerChain()
}

// probe is this driver's [chainQuestion]: which chain is in front of nc, and
// which is this driver's chain for nc.
type probe struct {
	nc    *natsgo.Conn
	front any
	own   *chain
}

func (*probe) Error() string { return "iqmq/jetstream: a question for the drivers' own handlers" }

// AskIQMQHandlerChain notes the first chain it is asked by and stops at this
// driver's chain for the connection. A chain made for another connection,
// whose handlers the caller copied onto this one, is not it.
func (p *probe) AskIQMQHandlerChain(c any) bool {
	if p.front == nil {
		p.front = c
	}
	ch, ok := c.(*chain)
	if !ok || ch.nc != p.nc {
		return false
	}
	p.own = ch
	return true
}

// idle is this driver's [chainIdle].
type idle struct{}

func (idle) Error() string { return "iqmq/jetstream: a chain whose backends have all closed" }

func (idle) RetireIdleIQMQHandlerChain() {}

// chains asks the chains in front of nc, if its handlers are a chain's, for
// the chain in front, of either NATS driver, and for this driver's chain for
// nc, each nil when there is none.
func chains(nc *natsgo.Conn) (front any, own *chain) {
	asyncErr := nc.ErrorHandler()
	if !isChain(asyncErr, nc.DisconnectErrHandler(), nc.ReconnectHandler(), nc.ClosedHandler()) {
		return nil, nil
	}
	p := &probe{nc: nc}
	asyncErr(nc, nil, p)
	return p.front, p.own
}

// isChain reports whether the four handlers are a chain's, of either NATS
// driver.
//
// A func cannot be compared, but reflect reports the code a func value runs,
// and a method value runs the method's wrapper, which the runtime names
// "<package>.(*chain).<method>-fm" for every method value of that method and
// for no other function. So the four are told from any other handler before
// one of them is ever asked a question.
func isChain(asyncErr natsgo.ErrHandler, disconnect natsgo.ConnErrHandler, reconnect, closed natsgo.ConnHandler) bool {
	return chainMethod(asyncErr, "onAsyncError") && chainMethod(disconnect, "onDisconnect") &&
		chainMethod(reconnect, "onReconnect") && chainMethod(closed, "onClosed")
}

// chainMethod reports whether the handler h is a method value of a NATS
// driver chain's method.
func chainMethod(h any, method string) bool {
	v := reflect.ValueOf(h)
	if v.Kind() != reflect.Func || v.IsNil() {
		return false
	}
	f := runtime.FuncForPC(v.Pointer())
	if f == nil {
		return false
	}
	switch f.Name() {
	case "github.com/iqhive/iqmq/drivers/nats.(*chain)." + method + "-fm",
		"github.com/iqhive/iqmq/drivers/jetstream.(*chain)." + method + "-fm":
		return true
	default:
		return false
	}
}

// join adds b to the chain, unless the chain has retired since it was found.
func (ch *chain) join(b *Backend) bool {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	if ch.retired {
		return false
	}
	ch.backends = append(slices.Clip(ch.backends), b)
	return true
}

// leave takes b out of the chain, and retires the chain when b was the last.
func (ch *chain) leave(b *Backend) {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	kept := make([]*Backend, 0, len(ch.backends))
	for _, o := range ch.backends {
		if o != b {
			kept = append(kept, o)
		}
	}
	ch.backends = kept
	if len(kept) == 0 {
		ch.retire()
	}
}

// retireIfIdle retires the chain if it serves nobody.
func (ch *chain) retireIfIdle() {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	if len(ch.backends) == 0 {
		ch.retire()
	}
}

// retire puts back the handlers the chain captured when its own are the
// connection's, and then asks the chain those belong to, if they are a
// chain's, to do the same if it serves nobody either: that chain's last
// backend may have closed while this one was in front of it. A chain with
// something in front of it stays until it is in front and idle, or until a
// backend of this driver joins it again. ch.mu is held, and the chains below
// lock theirs in turn, front to back.
func (ch *chain) retire() {
	if ch.retired {
		return
	}
	if front, _ := chains(ch.nc); front != any(ch) {
		return
	}
	ch.nc.SetErrorHandler(ch.asyncErr)
	ch.nc.SetDisconnectErrHandler(ch.disconnect)
	ch.nc.SetReconnectHandler(ch.reconnect)
	ch.nc.SetClosedHandler(ch.closed)
	ch.retired = true
	if ch.onChain {
		ch.asyncErr(ch.nc, nil, idle{})
	}
}

// serving is the backends the chain serves, for one event.
func (ch *chain) serving() []*Backend {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	return ch.backends
}

// The four handlers pass each event to every backend the chain serves whose
// health is not closed, then to the connection's own handler. A backend's
// health closes before it leaves, so no hook fires for an event after Close.
// Each tells [callbacks] while it runs.

func (ch *chain) onAsyncError(c *natsgo.Conn, sub *natsgo.Subscription, err error) {
	var q chainQuestion
	if errors.As(err, &q) {
		if !q.AskIQMQHandlerChain(ch) && ch.onChain {
			ch.asyncErr(c, sub, err)
		}
		return
	}
	var i chainIdle
	if errors.As(err, &i) {
		ch.retireIfIdle()
		return
	}
	ch.calls.enter()
	defer ch.calls.leave()
	for _, b := range ch.serving() {
		if !b.health.Closed() {
			b.onAsyncError(c, sub, err)
		}
	}
	if ch.asyncErr != nil {
		ch.asyncErr(c, sub, err)
	}
}

func (ch *chain) onDisconnect(c *natsgo.Conn, err error) {
	ch.calls.enter()
	defer ch.calls.leave()
	for _, b := range ch.serving() {
		if !b.health.Closed() {
			b.onDisconnect(c, err)
		}
	}
	switch {
	case ch.disconnect != nil:
		ch.disconnect(c, err)
	case ch.legacyDisconnect != nil:
		ch.legacyDisconnect(c)
	}
}

func (ch *chain) onReconnect(c *natsgo.Conn) {
	ch.calls.enter()
	defer ch.calls.leave()
	for _, b := range ch.serving() {
		if !b.health.Closed() {
			b.onReconnect(c)
		}
	}
	if ch.reconnect != nil {
		ch.reconnect(c)
	}
}

func (ch *chain) onClosed(c *natsgo.Conn) {
	ch.calls.enter()
	defer ch.calls.leave()
	for _, b := range ch.serving() {
		if !b.health.Closed() {
			b.onClosed(c)
		}
	}
	if ch.closed != nil {
		ch.closed(c)
	}
}

// unlink takes this backend out of the chain on a handed-over connection,
// when it closes or fails to open. The chain held a closed backend, and every
// backend ever opened on a borrowed connection stayed alive for as long as
// the connection lived, about 12 KB each.
func (b *Backend) unlink() {
	if b.chain != nil {
		b.chain.leave(b)
	}
}

// seedHealth is the health a backend starts with: the state of its
// connection, which a handed-over one may have lost or closed. It used to be
// Ready whatever the connection was doing.
func (b *Backend) seedHealth(nc *natsgo.Conn) {
	switch {
	case nc.IsClosed():
		b.health.Close()
	case nc.IsConnected():
		b.health.Ready()
	default:
		b.health.Degraded(b.errs.Map(mq.OpOpen, "", "", natsgo.ErrDisconnected))
	}
}

// SlowConsumers is how many times a subscription of this backend has been
// reported as a slow consumer.
//
// It matters less here than on the Core profile — a delivery the client dropped
// is unacked, so the server redelivers it — but it is still the signal that the
// prefetch and the pending limits disagree, and the health carries only the
// latest reason.
func (b *Backend) SlowConsumers() uint64 { return b.slow.Load() }

// Reconnects is how many times this backend's connection has been
// re-established.
func (b *Backend) Reconnects() uint64 { return b.reconnects.Load() }

// DegradedTransitions is how many times this backend has entered the Degraded
// state, for a caller that samples health rather than watching it.
func (b *Backend) DegradedTransitions() uint64 { return b.degraded.Load() }

// ConsumeErrors is how many failures the JetStream consume loops of this backend
// have reported.
func (b *Backend) ConsumeErrors() uint64 { return b.consumeErrs.Load() }

// StaleSettlements is how many settlements this backend has refused because the
// record had already been redelivered, or because the delivery's lease had run
// out and the server may have redelivered it to another consumer.
//
// It is the counter the stale-ack guard is read off. A deployment whose handlers
// routinely take longer than their lease sees it climb. An increment is a message
// that would otherwise have been acknowledged out from under the delivery that
// owned it or, on a durable with a MaxDeliver, one that was handled after the lease
// of its last delivery, which nobody owns any more.
func (b *Backend) StaleSettlements() uint64 { return b.stale.Load() }

// Redeliveries is how many times this backend has seen a record delivered again.
func (b *Backend) Redeliveries() uint64 { return b.redeliveries.Load() }

// SupersededDeliveries is how many deliveries this backend dropped from a fetch
// ring because the record had been delivered again, or their lease had run
// out, while they waited, counting those whose lease ran out in the client
// library before they reached the ring.
//
// It is the cost of a lease that is too short for the handlers: every increment
// is a delivery the broker sent, the client buffered and nobody will ever
// process. A deployment that sees it climb raises Config.AckWait or the
// consumer's AckDeadline.
func (b *Backend) SupersededDeliveries() uint64 { return b.superseded.Load() }

// AsyncBodyCopies is how many payloads this backend has copied because the
// publication was asynchronous.
//
// It is the obligation made countable. Every asynchronous path copies the
// caller's payload, because the JetStream client retains the message it was
// given and republishes it on a "no responders" retry and after a reconnection —
// a retry that read the caller's slice would put whatever the caller wrote next
// on the wire. The counter is also the honest answer to "what does PublishAsync
// allocate": one payload copy per publication, and nothing else.
func (b *Backend) AsyncBodyCopies() uint64 { return b.bodyCopies.Load() }

// DeadLettered is how many messages this backend has routed to the dead-letter
// subject. It terminated each of them, except those that the server had given up by
// then, after the lease of their last delivery.
func (b *Backend) DeadLettered() uint64 { return b.deadLettered.Load() }

// now reads the driver's clock, which is the injected one when the caller gave
// us one and the wall clock otherwise.
func (b *Backend) now() time.Time {
	if b.clock != nil {
		return b.clock.Now()
	}
	return time.Now()
}

// dropped counts one piece of metadata left out under MetadataLenientDrop.
//
// The specification asks for a hook and a metric; the SPI gives a sink neither, so this is
// the metric and [Backend.DroppedMetadata] is how a caller reads it. The missing
// hook is recorded in the maintenance notes.
func (b *Backend) dropped(string) { b.drops.Add(1) }

// DroppedMetadata is how many header or property values this backend has left
// out under MetadataLenientDrop.
func (b *Backend) DroppedMetadata() uint64 { return b.drops.Load() }

// counters is the backend's background bookkeeping, split out so that the struct
// literal in backend.go stays about the connection.
type counters struct {
	slow         atomic.Uint64
	reconnects   atomic.Uint64
	degraded     atomic.Uint64
	drops        atomic.Uint64
	consumeErrs  atomic.Uint64
	stale        atomic.Uint64
	superseded   atomic.Uint64
	redeliveries atomic.Uint64
	deadLettered atomic.Uint64
	bodyCopies   atomic.Uint64
	// failures numbers everything health can report, in the order it
	// happened, and linkFailure is the number of the connection's latest
	// ([Backend.degrade]).
	failures    atomic.Uint64
	linkFailure atomic.Uint64
	// overLimit is how many subscriptions the server has refused because
	// the connection held as many as it allows, less those a confirmation
	// answered before the count ([Backend.refusedOverLimit]). heard counts
	// every one, owed is whether an answer waits for its count (never more
	// than one), and limitMu orders the three.
	overLimit atomic.Uint64
	limitMu   sync.Mutex
	heard     uint64
	owed      uint64
}

// consumeErrHandler adapts a source to the client library's consume error
// callback.
func (b *Backend) consumeErrHandler(src *source) js.ConsumeErrHandlerFunc {
	return func(_ js.ConsumeContext, err error) {
		if pullsAgain(err) {
			src.repulls.Add(1)
			src.askedAgain()
		}
		b.onConsumeError(src, err)
	}
}

// pullsAgain reports whether nats.go v1.56.0 reports err to a consume loop
// that has reset its count of the messages it asked for and asked for a whole
// prefetch, without counting what it already held: a missed heartbeat, and a
// change of the consumer's leader. The messages that prefetch brings can queue
// behind the ones already held ([arrivals]).
//
// A leadership change counts although the old leader's requests end with it:
// the library sets its count to zero there, which forgets the messages it has
// been sent and not yet counted off, and any request it made after the change.
// A missed heartbeat counts although its re-pull may never have reached a
// consumer: the library reports a 503 for it without correcting its count,
// and nothing ties that 503 to the re-pull rather than to a smaller request,
// so taking it back could undercount.
func pullsAgain(err error) bool {
	return errors.Is(err, js.ErrNoHeartbeat) || errors.Is(err, js.ErrConsumerLeadershipChanged)
}

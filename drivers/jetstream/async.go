package jetstream

import (
	"errors"

	natsgo "github.com/nats-io/nats.go"
	js "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/internal/errcode"
)

// asyncPub is one asynchronous publication waiting for its PubAck.
//
// It holds the sink so that a closing sink can resolve its own publications and
// nobody else's, the caller's message so that the callback can be checked
// against it, and the callback itself — which the specification requires to run exactly once.
type asyncPub struct {
	sink *sink
	msg  *mq.Message
	done func(error)
	// subject is the subject the publication went to, which a schedule
	// makes other than the sink's ([Backend.refuseAsync]).
	subject string
	// schedule reports a scheduled publication, whose receipt names no
	// message ([sink.fillReceipt]).
	schedule bool
}

// trackAsync records a publication before it is written.
//
// The order matters and it is the engine's recurring defect class in miniature:
// the entry goes in BEFORE the publish, because the client library may resolve
// the publication from its own goroutine before PublishMsgAsync has returned, and
// a callback that arrived before the entry existed would be dropped and the
// caller's done would never run.
func (b *Backend) trackAsync(native *natsgo.Msg, pub *asyncPub) {
	b.amu.Lock()
	b.async[native] = pub
	b.amu.Unlock()
}

// untrackAsync takes a publication back, for the one case where the write never
// happened, and reports whether it was still waiting.
//
// It was not when the library registered the publication and then answered it
// before its write failed: a disconnection dropped it, or its PubAck timer
// fired. Its callback has then run, or is running, and the caller must not be
// told a second time.
func (b *Backend) untrackAsync(native *natsgo.Msg) bool {
	return b.takeAsync(native) != nil
}

// takeAsync removes and returns the publication a native message names, or nil
// when nothing is waiting for it.
//
// A nil answer is normal rather than exceptional: PublishBatch and Flush use the
// client library's own futures, so their publications reach these callbacks too
// and belong to nobody here.
func (b *Backend) takeAsync(native *natsgo.Msg) *asyncPub {
	b.amu.Lock()
	defer b.amu.Unlock()
	pub := b.async[native]
	if pub != nil {
		delete(b.async, native)
	}
	return pub
}

// onAsyncAck resolves one asynchronous publication the stream accepted.
//
// It fills the receipt in under the lock, before the publication leaves the
// map. A sink's Close resolves what the map holds and waits for nothing else,
// and once it has returned the core runs the callbacks still outstanding, after
// which the message and its receipt are the caller's again.
func (b *Backend) onAsyncAck(_ js.JetStream, native *natsgo.Msg, ack *js.PubAck) {
	b.amu.Lock()
	pub := b.async[native]
	if pub != nil {
		pub.sink.fillReceipt(pub.msg, ack, pub.schedule)
		delete(b.async, native)
	}
	b.amu.Unlock()
	if pub != nil {
		pub.done(nil)
	}
}

// onAsyncErr resolves one asynchronous publication that failed.
//
// Every failure the client library reports here reaches the caller as an
// AMBIGUOUS publication, because every one of them happened after the message
// left the socket: a PubAck that timed out, a link that dropped with the
// publication outstanding, a JetStream context that was cleaned up. The specification
// forbids reporting those as definite failures, and a caller that retried one as
// though it were definite would duplicate the message.
//
// A dropped publication is answered here by name, because the error the library
// gives it, ErrDisconnected, is the one its synchronous calls return before
// anything was sent, and the error map reads it that way. The library drops
// every publication outstanding when the link goes and reports each one at
// once, outside its publisher lock, so a callback that publishes again does not
// wait on it. The message may have reached the stream and only its PubAck been
// lost, so the answer is SettlementUnknown.
func (b *Backend) onAsyncErr(_ js.JetStream, native *natsgo.Msg, err error) {
	pub := b.takeAsync(native)
	if pub == nil {
		return
	}
	switch {
	case errors.Is(err, js.ErrAsyncPublishTimeout):
		b.resolveLate(pub, pub.sink.fail(err, true))
	case errors.Is(err, natsgo.ErrDisconnected):
		pub.done(errPublishUnknownAtReconnect)
	default:
		pub.done(pub.sink.fail(err, true))
	}
}

// lateAsync is an asynchronous publication whose callback waits to run with
// its outcome.
type lateAsync struct {
	pub     *asyncPub
	outcome error
}

// resolveLate runs a publication's callback with its outcome on the backend's
// late goroutine, starting it when none is running.
//
// The client library reports a PubAck timeout from its PubAck timer while it
// still holds its publisher lock. The core lets a callback publish again, a
// publication takes that lock, and so a callback run there would wait for
// ever on the goroutine that holds it. A refusal is heard on nats.go's
// callback goroutine ([Backend.refuseAsync]), which delivers every event of
// the connection, the caller's own handlers' included, so a callback run
// there would hold them all up, and one that published again to the refused
// subject would wait out PublishTimeout for a refusal queued behind it. Every
// other failure is reported after the library has let go, which is why the
// rest still run where they are reported and no goroutine exists until one
// of these two is waiting.
func (b *Backend) resolveLate(pub *asyncPub, outcome error) {
	start, closed := b.queueLate(lateAsync{pub: pub, outcome: outcome})
	switch {
	case closed:
		// Teardown has closed every sink, so a callback that publishes
		// again is refused before it reaches the library's lock.
		pub.done(outcome)
	case start:
		go b.runLate()
	}
}

// queueLate adds one timed-out publication to the queue and reports whether
// the caller must start the goroutine that drains it, or whether teardown has
// already stopped taking any.
func (b *Backend) queueLate(l lateAsync) (start, closed bool) {
	b.lmu.Lock()
	defer b.lmu.Unlock()
	if b.lateClosed {
		return false, true
	}
	b.late = append(b.late, l)
	if b.resolving {
		return false, false
	}
	b.resolving = true
	b.lateWG.Add(1)
	return true, false
}

// takeLate empties the queue, and marks the goroutine gone when there was
// nothing in it, so that the next timeout starts another.
func (b *Backend) takeLate() []lateAsync {
	b.lmu.Lock()
	defer b.lmu.Unlock()
	batch := b.late
	b.late = nil
	if len(batch) == 0 {
		b.resolving = false
	}
	return batch
}

// runLate is the late goroutine: it runs queued callbacks until none is left.
func (b *Backend) runLate() {
	defer b.lateWG.Done()
	for batch := b.takeLate(); len(batch) > 0; batch = b.takeLate() {
		for _, l := range batch {
			l.pub.done(l.outcome)
		}
	}
}

// stopLate waits for the late goroutine, and makes any timeout reported after
// it run its callback where it is reported.
func (b *Backend) stopLate() {
	b.lmu.Lock()
	b.lateClosed = true
	b.lmu.Unlock()
	b.lateWG.Wait()
}

// resolveSinkAsync resolves every asynchronous publication of one sink with
// CodeSettlementUnknown, which is what a Close that outruns a PubAck means.
//
// It is taken under the same lock the callbacks use, so a publication either
// resolves through its callback or through here and never through both: the specification's
// "exactly once" has to hold across a close, and a double release corrupts a
// caller's message pool rather than merely losing a report.
func (b *Backend) resolveSinkAsync(s *sink) {
	b.amu.Lock()
	var held []*asyncPub
	for native, pub := range b.async {
		if pub.sink == s {
			held = append(held, pub)
			delete(b.async, native)
		}
	}
	b.amu.Unlock()
	for _, pub := range held {
		pub.done(errPublishUnknownAtClose)
	}
}

// refuseAsync resolves every asynchronous publication outstanding to a
// subject the server has now refused to publish to, as a definite
// CodeForbidden. The server discards a refused publication and sends no
// PubAck, so it was resolved only when its PubAck timed out, as one the
// stream may hold. The client library still counts it in its pending window
// until then, and its timeout finds it resolved. The callbacks run on the
// late goroutine ([Backend.resolveLate]), not on nats.go's callback goroutine
// this is called on.
func (b *Backend) refuseAsync(refusal error) {
	b.amu.Lock()
	var refused []*asyncPub
	for native, pub := range b.async {
		if refuses(refusal, pub.subject) {
			refused = append(refused, pub)
			delete(b.async, native)
		}
	}
	b.amu.Unlock()
	for _, pub := range refused {
		b.resolveLate(pub, pub.sink.fail(refusal, false))
	}
}

// AsyncPending is how many asynchronous publications of this backend are
// outstanding, which is the number [Config.PublishAsyncMaxPending] bounds.
func (b *Backend) AsyncPending() int { return b.js.PublishAsyncPending() }

// The asynchronous publication path's own answers.
var (
	errNilCallback = errcode.New(errcode.InvalidArgument,
		"iqmq/jetstream: PublishAsync was given no callback; the specification makes the callback the only report an asynchronous publication has")
	errPublishUnknownAtClose = errcode.New(errcode.SettlementUnknown,
		"iqmq/jetstream: the publisher closed while this publication was outstanding, so whether the stream holds it is unknown")
	errPublishUnknownAtReconnect = errcode.New(errcode.SettlementUnknown,
		"iqmq/jetstream: the connection was lost while this publication was outstanding, so whether the stream holds it is unknown")
	errDedupKey = errcode.New(errcode.InvalidArgument,
		"iqmq/jetstream: the de-duplication key is not a value a Nats-Msg-Id header can carry")
)

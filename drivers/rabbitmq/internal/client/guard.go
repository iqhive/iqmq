package client

import (
	"context"
	"sync"
	"sync/atomic"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Guard returns cn with the cancel and the close of every channel it opens kept
// out of that channel's other writes.
//
// amqp091 writes a publish as a method frame, a header frame and body frames,
// each on its own, under a lock of the channel's that Cancel and Close do not
// take. One of those between two frames of a publish is answered with 505
// UNEXPECTED_FRAME, and any frame that follows the close, a publish or an
// acknowledgement, with 504 CHANNEL_ERROR. Both are CONNECTION exceptions: a
// consumer closed while a delayed nack or the move of an undecodable delivery
// was being written took every publisher and consumer of its client down.
//
// So a write and a cancel take turns, and the close waits for the write under way
// and refuses every later one with [amqp.ErrClosed]. A write parked in a socket
// the broker has stopped reading holds the close up for as long, as it did
// before: it holds the connection's own write lock, which the close frame needs
// as well. A channel the broker has already closed needs no frame, so its close
// waits for nothing. The lock is held only to write, never for an answer.
func Guard(cn Conn) Conn { return &guardedConn{Conn: cn} }

// guardedConn is [Guard]'s connection.
type guardedConn struct{ Conn }

// Channel opens a channel whose writes take turns.
func (c *guardedConn) Channel() (Channel, error) {
	ch, err := c.Conn.Channel()
	if err != nil {
		return nil, err
	}
	return &guarded{Channel: ch}, nil
}

// Native is the connection's own native connection, or nil when it has none.
func (c *guardedConn) Native() *amqp.Connection {
	if n, ok := c.Conn.(interface{ Native() *amqp.Connection }); ok {
		return n.Native()
	}
	return nil
}

// guarded is a [guardedConn]'s channel. What it does not override is a round trip that
// nothing publishes beside.
type guarded struct {
	Channel
	// write is held over each write that has to be whole on the wire.
	write sync.Mutex
	// closing is set under write once the close is next.
	closing   atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

// IsClosed reports a channel whose close has begun as closed, because it takes
// nothing more.
func (g *guarded) IsClosed() bool { return g.closing.Load() || g.Channel.IsClosed() }

// PublishWithContext is the channel's, and is refused once the close has begun.
func (g *guarded) PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	g.write.Lock()
	defer g.write.Unlock()
	if g.closing.Load() {
		return amqp.ErrClosed
	}
	return g.Channel.PublishWithContext(ctx, exchange, key, mandatory, immediate, msg)
}

// Ack is the channel's, and is refused once the close has begun.
func (g *guarded) Ack(tag uint64, multiple bool) error {
	g.write.Lock()
	defer g.write.Unlock()
	if g.closing.Load() {
		return amqp.ErrClosed
	}
	return g.Channel.Ack(tag, multiple)
}

// Nack is the channel's, and is refused once the close has begun.
func (g *guarded) Nack(tag uint64, multiple, requeue bool) error {
	g.write.Lock()
	defer g.write.Unlock()
	if g.closing.Load() {
		return amqp.ErrClosed
	}
	return g.Channel.Nack(tag, multiple, requeue)
}

// Reject is the channel's, and is refused once the close has begun.
func (g *guarded) Reject(tag uint64, requeue bool) error {
	g.write.Lock()
	defer g.write.Unlock()
	if g.closing.Load() {
		return amqp.ErrClosed
	}
	return g.Channel.Reject(tag, requeue)
}

// Cancel is the channel's. The driver cancels with noWait, so this only writes.
func (g *guarded) Cancel(consumer string, noWait bool) error {
	g.write.Lock()
	defer g.write.Unlock()
	if g.closing.Load() {
		return amqp.ErrClosed
	}
	return g.Channel.Cancel(consumer, noWait)
}

// Close is the channel's, once whoever calls it: a second close frame would
// follow the first. A later call waits for the first and has its answer.
func (g *guarded) Close() error {
	if g.Channel.IsClosed() {
		return g.Channel.Close()
	}
	g.closeOnce.Do(func() {
		g.write.Lock()
		g.closing.Store(true)
		g.write.Unlock()
		g.closeErr = g.Channel.Close()
	})
	return g.closeErr
}

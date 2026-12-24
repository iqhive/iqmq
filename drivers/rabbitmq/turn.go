package rabbitmq

import (
	"context"
	"fmt"

	mq "github.com/iqhive/iqmq"
)

// turn is a lock whose wait can end: a one-slot channel, full while somebody
// holds it. A publication holds its channel's from taking its delivery tag to
// the end of its write, because the broker numbers publications in the order
// their frames reach it, and a delayed nack holds [Backend.declTurn] while it
// declares its delay queue.
//
// It is not a mutex because either holder can be waiting for the broker for as
// long as an alarm lasts, and what waits behind it has to be able to give up
// on its context, its handle's close and the alarm.
type turn chan struct{}

func newTurn() turn { return make(turn, 1) }

// give lets the next one have the turn.
func (t turn) give() { <-t }

// takeToPublish takes t for a publication to topic, once the broker reads the
// connection. It gives up on ctx, or on Config.PublishTimeout when ctx has no
// deadline, on closed and closing, which are the closes of the publisher and of
// the reply publisher the publication comes from, and on the client's. A
// publication that gave up was not written, and its error is definite.
//
// RabbitMQ under a memory or disk alarm stops reading a publishing connection,
// and the client library's write looks at no context. Publications filled the
// socket's buffers, and the one that did not fit stayed inside its write until
// the alarm cleared, with the connection-wide write lock held: it, every
// publication, ack and close behind it on any channel ignored its deadline for
// as long (TestNothingWaitsBehindAPublicationDuringAnAlarm). So a publication
// waits here instead, and memory stays bounded, because an asynchronous one
// holds its caller here too.
//
// The broker says it has blocked the connection only after it has stopped
// reading, so a publication whose write had begun by then can still be parked
// in the socket.
func (b *Backend) takeToPublish(ctx context.Context, t turn, topic string, closed, closing <-chan struct{}) error {
	select {
	case t <- struct{}{}:
		if b.untilRead() == nil {
			return nil
		}
		t.give()
	default:
	}
	ctx, cancel := b.waitDeadline(ctx)
	defer cancel()
	for {
		reading, free := b.untilRead(), t
		if reading != nil {
			free = nil
		}
		select {
		case free <- struct{}{}:
			// The alarm may have been heard while this waited behind another.
			if b.untilRead() == nil {
				return nil
			}
			t.give()
		case <-reading:
		case <-ctx.Done():
			return b.unpublished(topic, ctx.Err())
		case <-closed:
			return mq.ErrClosed
		case <-closing:
			return mq.ErrClosed
		case <-b.ctx.Done():
			return mq.ErrClosed
		}
	}
}

// unpublished is the answer for a publication to topic that was never written,
// because cause, its context's error, came first: Backpressure during an alarm,
// which it names, as a publication that found no room in its window is, and
// what the client library answers for an expired context otherwise.
func (b *Backend) unpublished(topic string, cause error) error {
	alarm := b.alarm()
	if alarm == nil {
		return b.errs.Map(mq.OpPublish, topic, "", cause)
	}
	return &mq.OpError{
		Driver: DriverName, Operation: mq.OpPublish, Topic: topic,
		Code: mq.CodeBackpressure, Retryable: true, Err: fmt.Errorf("%w: %w", alarm, cause),
	}
}

// takeOrRefuse takes t, for a delayed nack that has a delay queue to declare
// or a copy to park. It gives up on ctx, on the backend closing, on
// lost, which is closed once the delivery the nack is for has gone
// ([settler.held]), when it returns ErrLeaseLost, and on the driver hearing
// that the broker has blocked the connection, when it returns the alarm.
func (b *Backend) takeOrRefuse(ctx context.Context, t turn, lost <-chan struct{}) error {
	for {
		select {
		case t <- struct{}{}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-b.ctx.Done():
			return mq.ErrClosed
		case <-lost:
			// lost is a pump context's, and a pump's context derives from
			// the backend's: once the backend's context is done (the
			// teardown, or BeginClose under an alarm), the answer is
			// ErrClosed. After BeginClose with no alarm it is still live,
			// and a lost channel is ErrLeaseLost.
			if b.ctx.Err() != nil {
				return mq.ErrClosed
			}
			return mq.ErrLeaseLost
		case <-b.haltedNow():
			if err := b.alarm(); err != nil {
				return err
			}
		}
	}
}

// untilRead is closed once the broker reads the current connection again, for
// what waits to be written on it, and nil while the driver does not read the
// connection as blocked.
//
// The broker's `connection.unblocked` is what closes it, and the client library
// abandons one its listener does not take within five seconds, as it does
// behind a slow OnReconnect hook. Nothing would be published again until the
// next alarm then. So the first wait of each alarm also opens a channel, which
// the broker answers only once it reads ([Backend.readAgain]).
func (b *Backend) untilRead() <-chan struct{} {
	if !b.blocked.Load() {
		return nil
	}
	b.blockMu.Lock()
	defer b.blockMu.Unlock()
	if cn := b.conn(); b.reading != nil && cn != nil && b.asked != b.blockGen && !b.closersDone {
		gen := b.blockGen
		b.asked = gen
		b.closers.Add(1)
		go func() {
			defer b.closers.Done()
			ch, err := cn.Channel()
			if err != nil {
				return
			}
			b.readAgain(cn, gen)
			_ = ch.Close()
		}()
	}
	return b.reading
}

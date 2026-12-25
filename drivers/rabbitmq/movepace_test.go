package rabbitmq_test

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
	"github.com/iqhive/iqmq/testkit"
)

// The headers a copy of an undecodable message carries from its move to the
// back of the queue. drivers/rabbitmq/amqp10 reads and writes the first one as
// a message annotation.
const (
	movesHeader = "x-iqmq-undecodable-moves"
	dueHeader   = "x-iqmq-due"
)

// paced is an enveloping consumer that is receiving, and a clock that it and its
// broker share and only the test moves.
type paced struct {
	broker *rabbitfake.Broker
	client *mq.Client
	cons   *mq.ConsumerHandle
	pub    *mq.PublisherHandle
	clock  *boundClock
}

// boundClock counts the timers of [rq.DefaultDialTimeout] that were armed. A test
// knows by it that a close waits for a move. The client has the same clock, and a
// Shutdown arms timers of its own before it closes a consumer.
type boundClock struct {
	*testkit.Clock
	bounds atomic.Int64
}

func (c *boundClock) NewTimer(d time.Duration) mq.Timer {
	t := c.Clock.NewTimer(d)
	if d == rq.DefaultDialTimeout {
		c.bounds.Add(1)
	}
	return t
}

func openPaced(t *testing.T, bcfg rabbitfake.Config, prefetch int, shape ...func(*rq.Config)) *paced {
	t.Helper()
	p := &paced{clock: &boundClock{Clock: testkit.NewClock(time.Time{})}}
	p.runWhileClosing(t)
	bcfg.Clock = p.clock
	p.broker, p.client = openFakeWith(t, bcfg, func(c *rq.Config) {
		c.Declare, c.Clock = true, p.clock
		for _, f := range shape {
			f(c)
		}
	})
	p.cons, p.pub = envelopeConsumer(t, p.client, prefetch)
	return p
}

// runWhileClosing moves the clock on by itself once the test is over and closes
// its handles. A wait that outlived its consumer would hold a close for good
// otherwise, and the test would time out without saying why it had failed.
func (p *paced) runWhileClosing(t *testing.T) {
	t.Helper()
	closed := make(chan struct{})
	var running sync.WaitGroup
	t.Cleanup(func() {
		close(closed)
		running.Wait()
	})
	running.Go(func() {
		<-t.Context().Done()
		for {
			select {
			case <-closed:
				return
			case <-time.After(time.Millisecond):
				p.clock.Advance(time.Second)
			}
		}
	})
}

// movedBefore is the headers of a copy moved so many times, the last of them
// ago before now.
func (p *paced) movedBefore(moves int64, ago time.Duration) amqp.Table {
	return amqp.Table{movesHeader: moves, dueHeader: p.clock.Now().Add(-ago).UnixMilli()}
}

// put puts a message the consumer cannot decode in its queue.
func (p *paced) put(t *testing.T, headers amqp.Table) {
	t.Helper()
	if _, err := p.broker.Publish("", "orders.workers", amqp.Publishing{Headers: headers, Body: unmappable.Body}); err != nil {
		t.Fatal(err)
	}
}

// moving replaces p's consumer with one that holds so many undecodable messages,
// each of which has come back to its queue so many times from consumers that closed
// on it. One of them is being moved: its copy is in the queue, and the broker
// confirms it only when the test does, on the channel moving returns, which is the
// consumer's own for a message that has never come back. A prefetch of as many
// keeps the copy from the consumer.
func (p *paced) moving(t *testing.T, messages, returns, prefetch int) *rabbitfake.ChannelHandle {
	t.Helper()
	if err := p.cons.Close(); err != nil {
		t.Fatal(err)
	}
	for range messages {
		p.put(t, nil)
	}
	cn, err := p.broker.Dialer().Dial(t.Context(), []string{"amqp://fake/"}, client.DialConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cn.Close() }()
	for range returns {
		ch, err := cn.Channel()
		if err != nil {
			t.Fatal(err)
		}
		held, err := ch.ConsumeWithContext(t.Context(), "orders.workers", "", false, false, false, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		for range messages {
			<-held
		}
		if err := ch.Close(); err != nil {
			t.Fatal(err)
		}
	}
	p.broker.SetConfirmScript(rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual})
	p.cons = consumeOnWith(t, p.client, "orders", "workers", func(c *mq.ConsumerConfig) {
		c.Metadata, c.Prefetch = mq.MetadataPortableEnvelope, prefetch
	})
	ctx, cancel := context.WithCancel(t.Context())
	received := make(chan struct{})
	go func() {
		defer close(received)
		_, _ = p.cons.Receive(ctx, make([]mq.Delivery, 1))
	}()
	ch := p.moved(t)
	cancel()
	<-received
	return ch
}

// moved waits for a copy the broker has yet to confirm, and returns its channel.
func (p *paced) moved(t *testing.T) *rabbitfake.ChannelHandle {
	t.Helper()
	var ch *rabbitfake.ChannelHandle
	waitFor(t, 5*time.Second, func() bool {
		ch = p.broker.LastChannel()
		return len(ch.PendingConfirms()) == 1
	})
	return ch
}

// closeWaits begins a close, and returns what it will answer once the close waits
// for a move.
func (p *paced) closeWaits(t *testing.T, end func() error) <-chan error {
	t.Helper()
	armed := p.clock.bounds.Load()
	closed := make(chan error, 1)
	go func() { closed <- end() }()
	for deadline := time.Now().Add(5 * time.Second); p.clock.bounds.Load() == armed; time.Sleep(time.Millisecond) {
		select {
		case err := <-closed:
			t.Fatalf("the close returned with the copy unconfirmed: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the close neither returned nor waits under a bound")
		}
	}
	return closed
}

// left is how often each undecodable message in the queue has come back, by its
// count of moves: nil for an original, and 1 for its first copy.
func (p *paced) left() map[any][]uint64 {
	left, ready := map[any][]uint64{}, p.broker.Ready("orders.workers")
	for i := range ready {
		if m := &ready[i]; bytes.Equal(m.Body, unmappable.Body) {
			moves := m.Headers[movesHeader]
			left[moves] = append(left[moves], m.Attempts)
		}
	}
	return left
}

// leaves asserts what is left in the queue once the consumer has closed.
func (p *paced) leaves(t *testing.T, want map[any][]uint64) {
	t.Helper()
	if left := p.left(); !maps.EqualFunc(left, want, slices.Equal) {
		t.Errorf("the queue holds messages by moves, with their returns: %v, want %v", left, want)
	}
}

// awaitWait waits until the consumer holds one message, with this count of
// moves, and one timer runs for it.
func (p *paced) awaitWait(t *testing.T, moves any) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		held := p.broker.InFlight()
		if p.clock.Timers() == 1 && len(held) == 1 && held[0].Message.Headers[movesHeader] == moves {
			return
		}
		if time.Now().After(deadline) {
			var counts []any
			for i := range held {
				counts = append(counts, held[i].Message.Headers[movesHeader])
			}
			t.Fatalf("no message moved %v time(s) is waiting for its next move: %d timer(s) run, and the consumer holds "+
				"messages moved %v times, the last of them delivery %d", moves, p.clock.Timers(), counts,
				consumerChannel(t, p.broker).DeliveryTagsIssued())
		}
		time.Sleep(time.Millisecond)
	}
}

// waits asserts that the one message waiting for its next move goes on waiting
// for pause and not longer.
func (p *paced) waits(t *testing.T, pause time.Duration) {
	t.Helper()
	p.clock.Advance(pause - 1)
	if n := p.clock.Timers(); n != 1 {
		t.Fatalf("%d timer(s) just before the end of the wait, want the one of %v", n, pause)
	}
	p.clock.Advance(1)
}

// TestAnUndecodableMessageWaitsLongerBeforeEachMove is one message no consumer
// can decode, alone in a queue with no dead-letter route.
//
// It was moved to the back of the queue as soon as it arrived, and arrived as
// soon as it had been moved, so it went round at the broker's speed: 574 times a
// second on a quorum queue and 3,450 on a classic one (measured on RabbitMQ
// 4.3.5).
func TestAnUndecodableMessageWaitsLongerBeforeEachMove(t *testing.T) {
	p := openPaced(t, rabbitfake.Config{}, 8)
	p.put(t, nil)
	pauses := []time.Duration{
		100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond,
		1600 * time.Millisecond, 3200 * time.Millisecond, 5 * time.Second, 5 * time.Second,
	}
	for i, pause := range pauses {
		p.awaitWait(t, int64(i+1))
		p.waits(t, pause)
	}
	last := int64(len(pauses) + 1)
	p.awaitWait(t, last)
	if got := backendOf(t, p.client).MovesRepeated(); got != uint64(last) {
		t.Errorf("%d deliveries counted as moved before, want %d", got, last)
	}
	if got := p.broker.Dropped(); len(got) != 0 {
		t.Errorf("the broker dropped %d message(s), want none", len(got))
	}
}

// TestTheCountOfMovesIsReadWhoeverWroteIt: another client can put any value
// under the header, and an AMQP 1.0 consumer that moves a message writes the
// count and not the time of the move. The message then waits from its arrival.
func TestTheCountOfMovesIsReadWhoeverWroteIt(t *testing.T) {
	for _, tc := range []struct {
		count any
		pause time.Duration
		next  int64
	}{
		{int64(0), 0, 1},
		{int32(2), 200 * time.Millisecond, 3},
		{int64(7), 5 * time.Second, 8},
		{int64(math.MaxInt64), 5 * time.Second, math.MaxInt32 + 1},
		{int64(math.MinInt64), 0, 1},
		{"many", 0, 1},
	} {
		t.Run(fmt.Sprintf("%T %v", tc.count, tc.count), func(t *testing.T) {
			p := openPaced(t, rabbitfake.Config{}, 8)
			p.put(t, amqp.Table{movesHeader: tc.count})
			if tc.pause > 0 {
				p.awaitWait(t, tc.count)
				p.waits(t, tc.pause)
			}
			p.awaitWait(t, tc.next)
		})
	}
}

// TestAProducersDeliveryCountDoesNotCutTheWait: the broker counts returns under
// the same header, on a redelivery only, and a message that has come back often is
// moved without a wait.
func TestAProducersDeliveryCountDoesNotCutTheWait(t *testing.T) {
	p := openPaced(t, rabbitfake.Config{}, 8)
	headers := p.movedBefore(3, 0)
	headers[rq.DeliveryCountHeader] = int64(99)
	p.put(t, headers)
	p.awaitWait(t, int64(3))
	p.waits(t, 400*time.Millisecond)
	p.awaitWait(t, int64(4))
}

// TestAMoveStillToComeDoesNotProlongTheWait: the time of the last move is on the
// clock of the consumer that made it, or anything another client wrote. A
// message whose last move is an hour ahead waits from its arrival.
func TestAMoveStillToComeDoesNotProlongTheWait(t *testing.T) {
	p := openPaced(t, rabbitfake.Config{}, 8)
	p.put(t, p.movedBefore(3, -time.Hour))
	p.awaitWait(t, int64(3))
	p.waits(t, 400*time.Millisecond)
	p.awaitWait(t, int64(4))
}

// TestAWaitingMoveHoldsUpNoMessageForLong: a delivery that waits holds one slot
// of the prefetch, and the broker sends nothing more while they are all taken.
// Its wait is then cut to 50 ms since its last move, and a message that spent
// that time behind others in the queue does not wait at all.
func TestAWaitingMoveHoldsUpNoMessageForLong(t *testing.T) {
	const short = 50 * time.Millisecond
	t.Run("under a prefetch of one", func(t *testing.T) {
		p := openPaced(t, rabbitfake.Config{}, 1)
		p.put(t, p.movedBefore(7, 0))
		p.awaitWait(t, int64(7))
		publishGood(t, p.pub, "behind")
		p.waits(t, short)
		receiveGood(t, p.cons, "behind")
	})
	t.Run("with the rest of the prefetch in handlers", func(t *testing.T) {
		p := openPaced(t, rabbitfake.Config{}, 2)
		p.put(t, p.movedBefore(7, 0))
		p.awaitWait(t, int64(7))
		publishGood(t, p.pub, "in a handler")
		publishGood(t, p.pub, "behind")
		d := receiveOne(t, p.cons)
		p.clock.Advance(short)
		receiveGood(t, p.cons, "behind")
		if err := d.Ack(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("with more of them than the prefetch", func(t *testing.T) {
		p := openPaced(t, rabbitfake.Config{}, 4)
		// They are all in the queue before a consumer moves the first: a copy
		// moved ahead of the last message would wait its 50 ms.
		if err := p.cons.Close(); err != nil {
			t.Fatal(err)
		}
		moved := p.movedBefore(7, short)
		for range 40 {
			p.put(t, moved)
		}
		publishGood(t, p.pub, "behind")
		receiveGood(t, consumeOnWith(t, p.client, "orders", "workers", func(c *mq.ConsumerConfig) {
			c.Metadata, c.Prefetch = mq.MetadataPortableEnvelope, 4
		}), "behind")
	})
}

// TestAWaitBeforeAMoveEndsWithItsConsumer: a close gives the waiting message
// back and does not wait for it, and the next consumer holds it for what is left
// of the wait. So consumers that each live for less than the wait still move the
// message on.
func TestAWaitBeforeAMoveEndsWithItsConsumer(t *testing.T) {
	p := openPaced(t, rabbitfake.Config{}, 8)
	p.put(t, p.movedBefore(7, 0))
	p.awaitWait(t, int64(7))
	p.clock.Advance(time.Second)
	closed := make(chan error, 1)
	go func() { closed <- p.cons.Close() }()
	if err := receiveWithinBound(t, closed); err != nil {
		t.Fatal(err)
	}
	if n := p.clock.Timers(); n != 0 {
		t.Errorf("%d timer(s) left by the close", n)
	}
	ready := p.broker.Ready("orders.workers")
	if len(ready) != 1 || ready[0].Headers[movesHeader] != int64(7) {
		t.Fatalf("the close left %+v in the queue, want the one message, moved seven times", ready)
	}
	envelopeConsumer(t, p.client, 8)
	p.awaitWait(t, int64(7))
	p.waits(t, 4*time.Second)
	p.awaitWait(t, int64(8))
}

// TestAWaitBeforeAMoveEndsWithItsChannel: the broker has the message back once
// the channel it came on is gone, so a move after that would make a second one.
func TestAWaitBeforeAMoveEndsWithItsChannel(t *testing.T) {
	p := openPaced(t, rabbitfake.Config{}, 8)
	p.put(t, p.movedBefore(7, 0))
	p.awaitWait(t, int64(7))
	p.clock.Advance(time.Second)
	lost := consumerChannel(t, p.broker)
	lost.CloseWith(&amqp.Error{Code: amqp.PreconditionFailed, Reason: "PRECONDITION_FAILED - delivery acknowledgement on channel 1 timed out"})
	waitFor(t, 5*time.Second, func() bool { return consumerTags(p.broker) == 1 && lost.IsClosed() })
	p.awaitWait(t, int64(7))
	p.waits(t, 4*time.Second)
	p.awaitWait(t, int64(8))
	if ready := p.broker.Ready("orders.workers"); len(ready) != 0 {
		t.Errorf("%d more message(s) in the queue, want the one the consumer holds alone", len(ready))
	}
}

// TestAMessageThatConsumersKeepReturningIsMovedInTime returns a message to its
// queue each time before it has waited: a consumer opened for each poll closes on
// it, or a consumer loses its channel. From RabbitMQ 4.0 a quorum queue drops a
// message that has come back more than 20 times, and up to 4.2 it counts the closes
// as well.
func TestAMessageThatConsumersKeepReturningIsMovedInTime(t *testing.T) {
	closed := func(t *testing.T, p *paced) {
		if err := p.cons.Close(); err != nil {
			t.Fatal(err)
		}
		p.cons, _ = envelopeConsumer(t, p.client, 8)
	}
	lost := func(t *testing.T, p *paced) {
		consumerChannel(t, p.broker).CloseWith(&amqp.Error{Code: amqp.PreconditionFailed, Reason: "PRECONDITION_FAILED - delivery acknowledgement on channel 1 timed out", Server: true})
	}
	for _, tc := range []struct {
		name, version string
		back          func(*testing.T, *paced)
	}{
		{"closed on/4.0.9", "4.0.9", closed},
		{"lost/4.0.9", "4.0.9", lost},
		{"lost/4.3.5", "4.3.5", lost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := openPaced(t, rabbitfake.Config{Version: tc.version}, 8)
			p.put(t, nil)
			p.awaitWait(t, int64(1))
			for poll := 1; poll <= 30; poll++ {
				tc.back(t, p)
				p.awaitWait(t, int64(1+poll/10))
			}
		})
	}
}

// TestACloseWaitsForAMoveThatIsUnderWay: a program that takes one message and exits,
// and one that opens a consumer for a poll shorter than a move, close while the
// undecodable message ahead of theirs is being moved. Each close returned it to the
// head of its queue. So consumers with a prefetch of one received nothing else, and a
// quorum queue dropped the message once 21 to 35 of them had returned it.
func TestACloseWaitsForAMoveThatIsUnderWay(t *testing.T) {
	for name, end := range map[string]func(p *paced) error{
		"the consumer's Close": func(p *paced) error { return p.cons.Close() },
		"Client.Close":         func(p *paced) error { return p.client.Close() },
		"Client.Shutdown":      func(p *paced) error { return p.client.Shutdown(context.Background()) },
	} {
		for where, returns := range map[string]int{"on the consumer's channel": 0, "on a channel of its own": 1} {
			t.Run(name+"/"+where, func(t *testing.T) {
				p := openPaced(t, rabbitfake.Config{}, 8)
				ch := p.moving(t, 1, returns, 1)
				closed := p.closeWaits(t, func() error { return end(p) })
				ch.AckPublication(ch.PendingConfirms()[0])
				if err := receiveWithinBound(t, closed); err != nil {
					t.Fatal(err)
				}
				p.leaves(t, map[any][]uint64{int64(1): {0}})
				if n := p.clock.Timers(); n != 0 {
					t.Errorf("%d timer(s) left by the close", n)
				}
			})
		}
	}
}

// TestACloseBeginsAMoveOnlyNearTheDeliveryLimit: moves on a channel of their own are
// made one at a time, so one can be behind another as the consumer closes. Its
// message is returned at once. One that has come back ten times is moved as well,
// because its quorum queue drops it after ten more.
func TestACloseBeginsAMoveOnlyNearTheDeliveryLimit(t *testing.T) {
	for _, version := range []string{"4.0.9", "4.3.5"} {
		t.Run(version+"/after nine", func(t *testing.T) {
			var opened atomic.Int64
			p := openPaced(t, rabbitfake.Config{
				Version: version, OnChannel: func(*rabbitfake.ChannelHandle) { opened.Add(1) },
			}, 8)
			first := p.moving(t, 2, 9, 2)
			// Nothing shows that the second move has come to wait for the first.
			time.Sleep(5 * time.Millisecond)
			before := opened.Load()
			closed := p.closeWaits(t, p.cons.Close)
			first.AckPublication(first.PendingConfirms()[0])
			if err := receiveWithinBound(t, closed); err != nil {
				t.Fatal(err)
			}
			time.Sleep(20 * time.Millisecond)
			if n := opened.Load() - before; n != 0 {
				t.Errorf("%d channel(s) opened for the move behind the first, want none", n)
			}
			p.leaves(t, map[any][]uint64{nil: {10}, int64(1): {0}})
		})
		t.Run(version+"/after ten", func(t *testing.T) {
			p := openPaced(t, rabbitfake.Config{Version: version}, 8)
			first := p.moving(t, 2, 10, 2)
			closed := p.closeWaits(t, p.cons.Close)
			first.AckPublication(first.PendingConfirms()[0])
			second := p.moved(t)
			second.AckPublication(second.PendingConfirms()[0])
			if err := receiveWithinBound(t, closed); err != nil {
				t.Fatal(err)
			}
			p.leaves(t, map[any][]uint64{int64(1): {0, 0}})
		})
	}
}

// TestACloseGivesUpOnAMoveTheBrokerDoesNotAnswer: the close waits no longer than
// it does for the broker's answer to a round trip of its own, and the message goes
// back to its queue.
func TestACloseGivesUpOnAMoveTheBrokerDoesNotAnswer(t *testing.T) {
	forced := &amqp.Error{Code: amqp.ConnectionForced, Reason: "CONNECTION_FORCED - broker forced connection closure"}
	for _, tc := range []struct {
		name string
		// before happens ahead of the close, and during while it waits. ch is the
		// consumer's channel.
		before, during func(t *testing.T, p *paced, ch *rabbitfake.ChannelHandle)
	}{
		{name: "for as long as a round trip may take", during: func(t *testing.T, p *paced, _ *rabbitfake.ChannelHandle) {
			p.waits(t, rq.DefaultDialTimeout)
		}},
		{name: "once the broker blocks the connection", during: func(t *testing.T, p *paced, ch *rabbitfake.ChannelHandle) {
			raiseAlarm(t, ch.Connection(), backendOf(t, p.client), p.pub)
		}},
		{name: "once the consumer's channel goes", during: func(_ *testing.T, _ *paced, ch *rabbitfake.ChannelHandle) {
			ch.CloseWith(&amqp.Error{Code: amqp.PreconditionFailed, Reason: "PRECONDITION_FAILED - delivery acknowledgement on channel 1 timed out"})
		}},
		{name: "once the connection goes", during: func(_ *testing.T, _ *paced, ch *rabbitfake.ChannelHandle) {
			ch.Connection().CloseWith(forced)
		}},
		{name: "during an alarm", before: func(t *testing.T, p *paced, ch *rabbitfake.ChannelHandle) {
			raiseAlarm(t, ch.Connection(), backendOf(t, p.client), p.pub)
		}},
		{name: "with the connection down", before: func(_ *testing.T, p *paced, ch *rabbitfake.ChannelHandle) {
			p.broker.SetDown(true)
			ch.Connection().CloseWith(forced)
		}},
	} {
		for where, returns := range map[string]int{"on the consumer's channel": 0, "on a channel of its own": 1} {
			t.Run(tc.name+"/"+where, func(t *testing.T) {
				p := openPaced(t, rabbitfake.Config{}, 8)
				moving := p.moving(t, 1, returns, 1)
				ch := consumerChannel(t, p.broker)
				var closed <-chan error
				if tc.during != nil {
					closed = p.closeWaits(t, p.cons.Close)
					tc.during(t, p, ch)
				} else {
					tc.before(t, p, ch)
					answer := make(chan error, 1)
					go func() { answer <- p.cons.Close() }()
					closed = answer
				}
				if err := receiveWithinBound(t, closed); err != nil {
					t.Fatal(err)
				}
				ch.Connection().ClearAlarm()
				waitFor(t, 5*time.Second, func() bool {
					return slices.Equal(p.left()[nil], []uint64{uint64(returns) + 1}) && moving.IsClosed()
				})
			})
		}
	}
}

// TestAClientHasOneBoundForTheMovesOfAllItsConsumers closes a client whose three
// consumers each have a move under way that the broker does not confirm, as when a
// quorum queue has lost its majority. The client closes them one after another, and
// each close waited as long as the one before it.
func TestAClientHasOneBoundForTheMovesOfAllItsConsumers(t *testing.T) {
	p := openPaced(t, rabbitfake.Config{}, 8)
	p.broker.SetConfirmScript(rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	for _, sub := range []string{"a", "b", "c"} {
		cons := consumeOnWith(t, p.client, "orders", sub, func(c *mq.ConsumerConfig) { c.Metadata = mq.MetadataPortableEnvelope })
		if _, err := p.broker.Publish("", "orders."+sub, unmappable); err != nil {
			t.Fatal(err)
		}
		go func() { _, _ = cons.Receive(ctx, make([]mq.Delivery, 1)) }()
	}
	waitFor(t, 5*time.Second, func() bool {
		moving := 0
		for _, ch := range p.broker.Channels() {
			moving += len(ch.PendingConfirms())
		}
		return moving == 3
	})
	closed := p.closeWaits(t, p.client.Close)
	p.clock.Advance(rq.DefaultDialTimeout)
	if err := receiveWithinBound(t, closed); err != nil {
		t.Fatal(err)
	}
}

// TestACloseInsideTheReconnectHookWaitsForAMove: the hook is called on the goroutine
// that hears of the broker's alarms and restores a lost connection. The move needs
// neither, so a close called there does not wait for itself.
func TestACloseInsideTheReconnectHookWaitsForAMove(t *testing.T) {
	for where, returns := range map[string]int{"on the consumer's channel": 0, "on a channel of its own": 1} {
		t.Run(where, func(t *testing.T) {
			var toClose atomic.Pointer[mq.ConsumerHandle]
			closed := make(chan error, 1)
			p := openPaced(t, rabbitfake.Config{}, 8, func(c *rq.Config) {
				c.Hooks.OnReconnect = func(_ context.Context, ev mq.ReconnectEvent) {
					if cons := toClose.Load(); cons != nil && ev.Err == nil {
						closed <- cons.Close()
					}
				}
			})
			ch := p.moving(t, 1, returns, 1)
			conn := ch.Connection()
			raiseAlarm(t, conn, backendOf(t, p.client), p.pub)
			toClose.Store(p.cons)
			answer := p.closeWaits(t, func() error {
				conn.ClearAlarm()
				return <-closed
			})
			ch.AckPublication(ch.PendingConfirms()[0])
			if err := receiveWithinBound(t, answer); err != nil {
				t.Fatal(err)
			}
			p.leaves(t, map[any][]uint64{int64(1): {0}})
		})
	}
}

// TestNoOtherMoveBeginsWhileACloseWaits: the wait of other undecodable messages can
// end while the close waits for the one move. They go back to the queue with the
// close, and a copy of one would be a duplicate.
func TestNoOtherMoveBeginsWhileACloseWaits(t *testing.T) {
	const others = 7
	p := openPaced(t, rabbitfake.Config{}, 8)
	// The consumer holds the original and its copy, which waits as well, and has a
	// slot to spare: a wait is cut short once they are all taken.
	ch := p.moving(t, 1, 1, 2+others+1)
	for range others {
		p.put(t, p.movedBefore(7, 0))
	}
	waitFor(t, 5*time.Second, func() bool { return p.clock.Timers() == 1+others })
	closed := p.closeWaits(t, p.cons.Close)
	p.clock.Advance(5 * time.Second)
	ch.AckPublication(ch.PendingConfirms()[0])
	if err := receiveWithinBound(t, closed); err != nil {
		t.Fatal(err)
	}
	p.leaves(t, map[any][]uint64{int64(1): {1}, int64(7): slices.Repeat([]uint64{1}, others)})
}

// TestAClosingConsumerRejectsNothing: the broker may refuse a move 20 times before
// the consumer rejects the message, so that one nobody can move does not stop it. A
// consumer that is closing gives the message back after the last refusal as well.
func TestAClosingConsumerRejectsNothing(t *testing.T) {
	for where, returns := range map[string]int{"on the consumer's channel": 0, "on a channel of its own": 1} {
		t.Run(where, func(t *testing.T) {
			p := openPaced(t, rabbitfake.Config{}, 8)
			ch := p.moving(t, 1, returns, 1)
			for range 19 {
				ch.NackPublication(ch.PendingConfirms()[0])
				waitFor(t, 5*time.Second, func() bool { return p.clock.Timers() == 1 })
				p.clock.Advance(50 * time.Millisecond)
				ch = p.moved(t)
			}
			closed := p.closeWaits(t, p.cons.Close)
			ch.NackPublication(ch.PendingConfirms()[0])
			if err := receiveWithinBound(t, closed); err != nil {
				t.Fatal(err)
			}
			if got := p.broker.Dropped(); len(got) != 0 {
				t.Errorf("the closing consumer had the broker drop %d message(s), want none", len(got))
			}
			if got, want := p.left()[nil], []uint64{uint64(returns) + 1}; !slices.Equal(got, want) {
				t.Errorf("the message came back to its queue %v time(s), want %v", got, want)
			}
		})
	}
}

// TestAConsumerThatHoldsAnUndecodableMessageOutlivesItsTimeout: RabbitMQ 4.3
// answers a delivery held for longer than the consumer timeout by cancelling the
// consumer, and cancels it with the same frame when its queue is deleted. The
// driver tells the two apart by whether the consumer holds a delivery, and it
// did not count one it could not decode, so the consumer ended with
// CodeNotFound although its queue was still there.
func TestAConsumerThatHoldsAnUndecodableMessageOutlivesItsTimeout(t *testing.T) {
	const frameMax = 4096
	p := openPaced(t, rabbitfake.Config{Version: "4.3.5", FrameMax: frameMax}, 8)
	// Its copy would not fit the frame, so the driver leaves it unsettled.
	p.put(t, amqp.Table{"h": make([]byte, frameMax-8-52-25-30)})
	// The consumer has it once the message behind it has arrived.
	publishGood(t, p.pub, "behind")
	receiveGood(t, p.cons, "behind")
	ch := consumerChannel(t, p.broker)
	if tags := ch.Consumers(); len(tags) != 1 || !ch.CancelConsumer(tags[0]) {
		t.Fatalf("cancelling the consumer at the broker: tags %v", tags)
	}
	// The driver asks for about 3 s whether the queue is still there.
	waitFor(t, 5*time.Second, func() bool {
		p.clock.Advance(100 * time.Millisecond)
		return consumerTags(p.broker) == 1
	})
	publishGood(t, p.pub, "after")
	receiveGood(t, p.cons, "after")
}

// TestTheCountOfMovesIsKeptFromHandlersAndDelayedNacks: a message that one
// consumer could not decode can reach another that can, with the count of its
// moves still on it.
func TestTheCountOfMovesIsKeptFromHandlersAndDelayedNacks(t *testing.T) {
	broker, cl := openFake(t, declaring)
	cons := consumeOn(t, cl, "orders", "workers")
	if _, err := broker.Publish("", "orders.workers", amqp.Publishing{
		Headers: amqp.Table{movesHeader: int64(4), dueHeader: time.Now().UnixMilli(), "tenant": "acme"},
		Body:    []byte("readable"),
	}); err != nil {
		t.Fatal(err)
	}
	d := receiveOne(t, cons)
	for k, v := range d.Headers.All() {
		if k != "tenant" {
			t.Errorf("the handler sees the header %s: %q", k, v)
		}
	}
	if err := d.Nack(mq.NackDelay(100 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	parked := broker.Publications("orders.workers.delay.100")
	if len(parked) != 1 {
		t.Fatalf("%d copies parked, want 1", len(parked))
	}
	if v, there := parked[0].Headers[movesHeader]; there {
		t.Errorf("the copy a delayed nack parked carries the count of moves %v", v)
	}
}

// TestAnUndecodableMessageDoesNotGoRoundAtTheBrokersSpeedOnABroker is one
// message no consumer can decode, in a queue with nothing else in it, and then
// one behind it that the consumer can decode.
//
// IQMQ_RABBITMQ_ADDR is the broker.
func TestAnUndecodableMessageDoesNotGoRoundAtTheBrokersSpeedOnABroker(t *testing.T) {
	for _, kind := range []rq.QueueType{rq.QueueQuorum, rq.QueueClassic} {
		for _, tc := range []struct {
			prefetch int
			// first is the least time between the first move and the second, and
			// each time after it is grows times as long as the one before.
			first time.Duration
			grows time.Duration
		}{
			{1, 50 * time.Millisecond, 1},
			{16, 100 * time.Millisecond, 2},
		} {
			t.Run(kind.String()+"/prefetch "+strconv.Itoa(tc.prefetch), func(t *testing.T) {
				cfg := brokerConfig(t)
				cfg.QueueType = kind
				cl, b := openSubscription(t, cfg, true)
				names, err := b.Names("orders", "workers")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { dropSubscription(t, cfg, names) })
				cons, pub := envelopeConsumer(t, cl, tc.prefetch)
				raw := rawChannel(t, cfg)

				start := time.Now()
				if err := raw.PublishWithContext(t.Context(), "", names.Queue, false, false, unmappable); err != nil {
					t.Fatal(err)
				}
				time.Sleep(1500 * time.Millisecond)
				got, elapsed := b.MovesRepeated(), time.Since(start)
				most := uint64(1)
				for at, pause := tc.first, tc.first; at <= elapsed; at += pause {
					most++
					pause *= tc.grows
				}
				t.Logf("%d deliveries of the moved message in %v, %d at most", got, elapsed, most)
				if got < 2 || got > most {
					t.Errorf("the moved message came round %d times in %v, want at least 2 and at most %d", got, elapsed, most)
				}

				start = time.Now()
				publishGood(t, pub, "behind")
				receiveGood(t, cons, "behind")
				if took := time.Since(start); took > time.Second {
					t.Errorf("the message behind it took %v", took)
				}

				_ = cl.Close()
				waitFor(t, 10*time.Second, func() bool {
					m, ok, err := raw.Get(names.Queue, true)
					if err != nil {
						t.Fatal(err)
					}
					if !ok {
						return false
					}
					if moves, _ := m.Headers[movesHeader].(int64); moves < int64(got) || !bytes.Equal(m.Body, unmappable.Body) {
						t.Errorf("the queue holds %q with the headers %v, want the message with at least %d moves", m.Body, m.Headers, got)
					}
					return true
				})
			})
		}
	}
}

// TestAMessageThatConsumersKeepReturningIsMovedInTimeOnABroker is
// TestAMessageThatConsumersKeepReturningIsMovedInTime on RabbitMQ. The time of the
// message's last move is still to come, so it waits 5 s with each consumer,
// however slowly they follow one another.
//
// IQMQ_RABBITMQ_ADDR is the broker.
func TestAMessageThatConsumersKeepReturningIsMovedInTimeOnABroker(t *testing.T) {
	for _, back := range []string{"closed on", "lost"} {
		t.Run(back, func(t *testing.T) {
			cfg := brokerConfig(t)
			direct := cfg
			addr, lose := farFrom(t, cfg.Addrs[0], 0)
			cfg.Addrs, cfg.ReconnectBase, cfg.ReconnectMax = []string{addr}, time.Millisecond, 10*time.Millisecond
			cl, b := openSubscription(t, cfg, true)
			names, err := b.Names("orders", "workers")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { dropSubscription(t, direct, names) })
			ensureOrders(t, cl, "workers")
			raw := rawChannel(t, direct)
			if err := raw.PublishWithContext(t.Context(), "", names.Queue, false, false, amqp.Publishing{
				Headers: amqp.Table{movesHeader: int64(7), dueHeader: time.Now().Add(time.Hour).UnixMilli()},
				Body:    unmappable.Body,
			}); err != nil {
				t.Fatal(err)
			}
			comesBy := func(deliveries uint64, within time.Duration) bool {
				for deadline := time.Now().Add(within); b.MovesRepeated() < deliveries; time.Sleep(time.Millisecond) {
					if time.Now().After(deadline) {
						return false
					}
				}
				return true
			}
			counted := back == "lost" || !brokerAtLeast(t, cl, 4, 3)
			var before uint64
			cons, _ := envelopeConsumer(t, cl, 8)
			for poll := range 30 {
				if !comesBy(before+1, 10*time.Second) {
					t.Fatalf("the message has not come back after %d return(s): the queue has dropped it", poll)
				}
				// The move takes a few round trips, and this consumer receives the
				// copy.
				if poll == 10 && counted && !comesBy(before+2, 4*time.Second) {
					t.Error("a message that has come back ten times is not moved")
				}
				if back == "lost" {
					before = b.MovesRepeated()
					lose()
					continue
				}
				if err := cons.Close(); err != nil {
					t.Fatal(err)
				}
				before = b.MovesRepeated()
				cons, _ = envelopeConsumer(t, cl, 8)
			}
			// The last loss can meet this close, which then says so.
			if err := cons.Close(); err != nil && back != "lost" {
				t.Fatal(err)
			}
			waitFor(t, 10*time.Second, func() bool {
				_, ok, err := raw.Get(names.Queue, true)
				if err != nil {
					t.Fatal(err)
				}
				return ok
			})
		})
	}
}

// TestConsumersThatCloseAtOnceLoseNoMessageOnABroker is programs that take one
// message and exit, one after another, on a queue with an undecodable message ahead
// of theirs. A quorum queue dropped that one after 21 to 35 of them, unless each
// stayed open 1 ms longer. A classic queue drops no message for its returns.
//
// IQMQ_RABBITMQ_ADDR is the broker.
func TestConsumersThatCloseAtOnceLoseNoMessageOnABroker(t *testing.T) {
	for _, kind := range []rq.QueueType{rq.QueueQuorum, rq.QueueClassic} {
		for _, life := range []time.Duration{0, time.Millisecond, 5 * time.Millisecond} {
			t.Run(kind.String()+"/"+life.String(), func(t *testing.T) {
				cfg := brokerConfig(t)
				cfg.QueueType = kind
				cl, b := openSubscription(t, cfg, true)
				names, err := b.Names("orders", "workers")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { dropSubscription(t, cfg, names) })
				ensureOrders(t, cl, "workers")
				raw := rawChannel(t, cfg)
				if err := raw.PublishWithContext(t.Context(), "", names.Queue, false, false, unmappable); err != nil {
					t.Fatal(err)
				}
				pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: mq.MetadataPortableEnvelope})
				if err != nil {
					t.Fatal(err)
				}
				for range 60 {
					cons := consumeOnWith(t, cl, "orders", "workers", func(c *mq.ConsumerConfig) {
						c.Metadata, c.Prefetch = mq.MetadataPortableEnvelope, 8
					})
					publishGood(t, pub, "behind")
					receiveGood(t, cons, "behind")
					time.Sleep(life)
					if err := cons.Close(); err != nil {
						t.Fatal(err)
					}
				}
				waitFor(t, 10*time.Second, func() bool {
					m, ok, err := raw.Get(names.Queue, true)
					if err != nil {
						t.Fatal(err)
					}
					return ok && bytes.Equal(m.Body, unmappable.Body)
				})
			})
		}
	}
}

// farConn is a connection that carries everything late, in both directions.
type farConn struct {
	net.Conn
	late time.Duration
}

func (c farConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	time.Sleep(c.late)
	return n, err
}

func (c farConn) Write(b []byte) (int, error) {
	time.Sleep(c.late)
	return c.Conn.Write(b)
}

// farFrom is the address of a relay to upstream that is late by so much in each
// direction, and what breaks the connections through it.
func farFrom(t *testing.T, upstream string, late time.Duration) (addr string, lose func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	var mu sync.Mutex
	var open []net.Conn
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			open = append(open, c)
			mu.Unlock()
			wg.Go(func() { relay(farConn{c, late}, upstream, false) })
		}
	})
	return ln.Addr().String(), func() {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range open {
			_ = c.Close()
		}
		open = nil
	}
}

// TestShortPollsGetPastAnUndecodableMessageOnABroker opens a consumer with a
// prefetch of one for each poll, on a queue with an undecodable message ahead of 20
// good ones. A poll ends with a good message, or as soon as the undecodable one has
// arrived, which is before a broker 20 ms away can have moved it. The message
// was back at the head of the queue for the next poll each time. A classic queue
// counts no returns, so nothing ended that.
//
// IQMQ_RABBITMQ_ADDR is the broker.
func TestShortPollsGetPastAnUndecodableMessageOnABroker(t *testing.T) {
	const good, polls = 20, 40
	for _, kind := range []rq.QueueType{rq.QueueQuorum, rq.QueueClassic} {
		t.Run(kind.String(), func(t *testing.T) {
			cfg := brokerConfig(t)
			cfg.QueueType = kind
			cl, b := openSubscription(t, cfg, true)
			names, err := b.Names("orders", "workers")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { dropSubscription(t, cfg, names) })
			ensureOrders(t, cl, "workers")
			// Moved long ago, so that it is counted as it arrives and is moved at once.
			if err := rawChannel(t, cfg).PublishWithContext(t.Context(), "", names.Queue, false, false, amqp.Publishing{
				Headers: amqp.Table{movesHeader: int64(7), dueHeader: int64(1)},
				Body:    unmappable.Body,
			}); err != nil {
				t.Fatal(err)
			}
			pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: mq.MetadataPortableEnvelope})
			if err != nil {
				t.Fatal(err)
			}
			for range good {
				publishGood(t, pub, "good")
			}

			farCfg := cfg
			addr, _ := farFrom(t, cfg.Addrs[0], 10*time.Millisecond)
			farCfg.Addrs = []string{addr}
			far, fb := openSubscription(t, farCfg, true)
			received := 0
			for range polls {
				before := fb.MovesRepeated()
				cons := consumeOnWith(t, far, "orders", "workers", func(c *mq.ConsumerConfig) {
					c.Metadata, c.Prefetch = mq.MetadataPortableEnvelope, 1
				})
				ctx, cancel := contextWithTimeout(t, 10*time.Second)
				arrived := make(chan struct{})
				go func() {
					defer close(arrived)
					for ctx.Err() == nil && fb.MovesRepeated() == before {
						time.Sleep(time.Millisecond)
					}
					cancel()
				}()
				dst := make([]mq.Delivery, 1)
				if n, _ := cons.Receive(ctx, dst); n == 1 {
					received++
					if err := dst[0].Ack(); err != nil {
						t.Error(err)
					}
				}
				cancel()
				<-arrived
				if err := cons.Close(); err != nil {
					t.Fatal(err)
				}
				if received == good {
					return
				}
			}
			t.Errorf("%d of the %d good messages received in %d polls", received, good, polls)
		})
	}
}

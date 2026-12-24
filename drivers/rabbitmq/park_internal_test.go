package rabbitmq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/internal/rabbit/confirm"
	"github.com/iqhive/iqmq/internal/rabbit/delay"
)

// publishCounter counts the publications written through it. Every other
// method is the embedded nil interface, which a test that reaches it fails on
// loudly.
type publishCounter struct {
	client.Channel
	n atomic.Int32
}

func (c *publishCounter) PublishWithContext(context.Context, string, string, bool, bool, amqp.Publishing) error {
	c.n.Add(1)
	return nil
}

// TestAParkOnAReplacedChannelIsRefusedBeforeItIsNumbered holds the channel
// identity a park depends on: the tracker numbers the CURRENT channel's
// publications, so a park for a delivery whose channel has since been replaced
// must be refused before it takes a tag, or every confirm on the new channel
// resolves the wrong publication from then on.
func TestAParkOnAReplacedChannelIsRefusedBeforeItIsNumbered(t *testing.T) {
	old, cur := &publishCounter{}, &publishCounter{}
	src := &source{b: &Backend{}, ch: cur, tr: confirm.NewTracker(4), parks: map[uint64]*parkWait{}}
	gave := 0
	err := (*settler)(src).park(t.Context(), old, &amqp.Delivery{}, &delay.Plan{}, &amqp.Publishing{}, func() { gave++ }, nil)
	if !errors.Is(err, mq.ErrLeaseLost) {
		t.Fatalf("a park on a replaced channel returned %v, want ErrLeaseLost", err)
	}
	if gave != 1 {
		t.Fatalf("a refused park gave its turn back %d times, want once", gave)
	}
	if n := old.n.Load() + cur.n.Load(); n != 0 {
		t.Fatalf("a refused park wrote %d publications, want 0", n)
	}
	if n := src.tr.Outstanding(); n != 0 {
		t.Fatalf("a refused park left %d tags outstanding on the current tracker, want 0", n)
	}
}

// TestAConfirmFromAReplacedConsumeChannelIsIgnored holds the consuming side to
// [sink.confirmTag]'s rule: a park's confirm names a tag in its own channel's
// sequence, and the tags of the channel that replaced it start again at one.
// The pump of a replaced channel can still take a confirm it had buffered
// before its context was cancelled, and applying it to the installed tracker
// resolved the park holding the same tag on the new channel before its own
// confirm, so the delayed nack acknowledged its original although the broker
// might yet return the parked copy. Only the installed channel's pump may
// resolve a park.
func TestAConfirmFromAReplacedConsumeChannelIsIgnored(t *testing.T) {
	for _, tc := range []struct {
		name     string
		pumpGen  uint32
		resolved bool
	}{
		{"the replaced channel's pump", 1, false},
		{"the installed channel's pump", 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &source{
				b: &Backend{}, tr: confirm.NewTracker(4), parks: map[uint64]*parkWait{}, gen: 2,
				closed: make(chan struct{}), cut: make(chan struct{}),
			}
			tag, err := src.tr.Submit("park")
			if err != nil {
				t.Fatal(err)
			}
			w := &parkWait{done: make(chan struct{}, 1)}
			src.parks[tag] = w

			confirms := make(chan amqp.Confirmation, 1)
			confirms <- amqp.Confirmation{DeliveryTag: tag, Ack: true}
			src.wg.Add(1)
			go src.pump(context.Background(), tc.pumpGen, nil, nil, confirms, nil, nil, nil, nil)
			for deadline := time.Now().Add(5 * time.Second); len(confirms) > 0; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the pump never took the confirm")
				}
			}
			close(src.closed)
			close(src.cut)
			src.wg.Wait()

			resolved := false
			select {
			case <-w.done:
				resolved = true
			default:
			}
			if resolved != tc.resolved {
				t.Errorf("a confirm read by %s resolved the park on the installed channel's tag %d: %v, want %v",
					tc.name, tag, resolved, tc.resolved)
			}
		})
	}
}

// TestAParkConfirmedBeforeItsChannelClosedIsNotReadAsRefused is two plugin
// parks in flight when the broker closes the consume channel with a 404 for the
// plugin's exchange: the first stored and confirmed before an operator deleted
// the exchange, the second refused.
//
// The broker sends the first park's confirm before the close, and the library
// hands it over first, so both wait for the pump at once, and `select` picks
// either. Woken by the close, the first park carried the 404 and read as
// refused, LeaseLost, although its copy comes back after the delay. The pump
// now applies the confirms it already holds before it answers the close. Fifty
// rounds, because without that each round picks wrong half the time.
func TestAParkConfirmedBeforeItsChannelClosedIsNotReadAsRefused(t *testing.T) {
	cause := &amqp.Error{Code: amqp.NotFound, Reason: "NOT_FOUND - no exchange 'orders.delayed.direct' in vhost '/'", Server: true}
	for round := range 50 {
		tokens, err := driverkit.NewTokenTable(4)
		if err != nil {
			t.Fatal(err)
		}
		adapter, err := driverkit.NewPushAdapter(driverkit.PushConfig{Capacity: 4})
		if err != nil {
			t.Fatal(err)
		}
		src := &source{
			b:  &Backend{ctx: context.Background(), loops: context.Background()},
			ch: &publishCounter{}, tr: confirm.NewTracker(4), parks: map[uint64]*parkWait{}, gen: 2,
			tokens: tokens, adapter: adapter, closed: make(chan struct{}),
		}
		stored, err := src.tr.Submit("stored")
		if err != nil {
			t.Fatal(err)
		}
		refused, err := src.tr.Submit("refused")
		if err != nil {
			t.Fatal(err)
		}
		first, second := &parkWait{done: make(chan struct{}, 1)}, &parkWait{done: make(chan struct{}, 1)}
		src.parks[stored], src.parks[refused] = first, second
		confirms := make(chan amqp.Confirmation, 2)
		confirms <- amqp.Confirmation{DeliveryTag: stored, Ack: true}
		lost := make(chan *amqp.Error, 1)
		lost <- cause

		src.wg.Add(1)
		src.pump(context.Background(), 2, nil, nil, confirms, nil, nil, lost, nil)

		<-first.done
		<-second.done
		if first.result != confirm.Confirmed {
			t.Fatalf("round %d: the park the broker confirmed before the close resolved %v (cause %v), want "+
				"Confirmed: its copy is stored", round, first.result, first.cause)
		}
		if second.result != confirm.Ambiguous || !parkExchangeMissing(second.cause, &delay.Plan{
			Header: delay.DelayHeader, Exchange: "orders.delayed.direct",
		}) {
			t.Fatalf("round %d: the refused park resolved %v with cause %v, want the close's 404", round,
				second.result, second.cause)
		}
	}
}

// TestAParkedCopyCarriesItsTTLPastTheDelay holds [parkExpiration] to both
// arms. A copy parked in a delay queue goes without `expiration`, which would
// cut the delay short, and carries the TTL and its due moment in the headers
// instead; every other park keeps `expiration`, restored from the header for a
// copy whose `expiration` an earlier delay queue's hop removed. A dead letter
// has no TTL, so the headers a copy kept when it was dead-lettered carry
// nothing into its next park.
func TestAParkedCopyCarriesItsTTLPastTheDelay(t *testing.T) {
	due := time.Date(2026, 1, 1, 0, 0, 3, 200_000_000, time.UTC)
	queue := &delay.Plan{Declare: &delay.QueueDecl{Name: "q.delay.3200", TTLMillis: 3200}, Granted: 3200 * time.Millisecond}
	plugin := &delay.Plan{Header: delay.DelayHeader, HeaderMillis: 3000}
	carried := func(reason, from string) amqp.Table {
		return amqp.Table{
			ttlHeader:   int64(1000),
			dueHeader:   int64(1),
			deathHeader: []any{amqp.Table{"reason": reason, "queue": from}},
		}
	}
	backFromAQueue := amqp.Delivery{RoutingKey: "q", Headers: carried("expired", "q.delay.3200")}
	deadLetter := amqp.Delivery{RoutingKey: "q", Headers: carried("rejected", "q")}
	for _, tc := range []struct {
		name           string
		d              amqp.Delivery
		plan           *delay.Plan
		wantExpiration string
		wantTTL        any
		wantDue        any
	}{
		{"a delay queue, a message with a TTL", amqp.Delivery{Expiration: "1000"}, queue, "", int64(1000), due.UnixMilli()},
		{"a delay queue, a copy back from one", backFromAQueue, queue, "", int64(1000), due.UnixMilli()},
		{"a delay queue, a dead letter that was a copy back from one", deadLetter, queue, "", nil, nil},
		{"a delay queue, a message without a TTL", amqp.Delivery{}, queue, "", nil, nil},
		{"the plugin, a message with a TTL", amqp.Delivery{Expiration: "1000"}, plugin, "1000", nil, nil},
		{"the plugin, a copy back from a delay queue", backFromAQueue, plugin, "1000", nil, nil},
		{"the plugin, a dead letter that was a copy back from a delay queue", deadLetter, plugin, "", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pub := amqp.Publishing{Headers: parkHeaders(tc.d.Headers, tc.plan, 1), Expiration: tc.d.Expiration}
			parkExpiration(&pub, &tc.d, "q", tc.plan, due)
			if pub.Expiration != tc.wantExpiration {
				t.Errorf("expiration = %q, want %q", pub.Expiration, tc.wantExpiration)
			}
			if got := pub.Headers[ttlHeader]; got != tc.wantTTL {
				t.Errorf("%s = %v, want %v", ttlHeader, got, tc.wantTTL)
			}
			if got := pub.Headers[dueHeader]; got != tc.wantDue {
				t.Errorf("%s = %v, want %v", dueHeader, got, tc.wantDue)
			}
		})
	}
}

// TestAParkedCopyLeavesTheOriginalRoutingHeadersOut holds [parkHeaders] to the
// sender-selected distribution headers. A native producer's `CC` is a valid
// array of routing keys, which RabbitMQ keeps on the delivery, and a copy that
// carried it was routed to those keys again on the default exchange: each
// delayed nack put one more copy in the queue the key names, and an
// undecodable delivery's move to the back of its queue flooded it. An AMQP 1.0
// publisher's `CC` arrives as a longstr, and a copy that carried it was
// refused with 406, which cost the consumer its channel.
func TestAParkedCopyLeavesTheOriginalRoutingHeadersOut(t *testing.T) {
	src := amqp.Table{
		"CC":                []any{"audit"},
		"BCC":               "audit",
		"cc":                []byte("kept"),
		DeliveryCountHeader: int64(2),
	}
	for _, plan := range []*delay.Plan{
		{Declare: &delay.QueueDecl{Name: "q.delay.3200", TTLMillis: 3200}, Granted: 3200 * time.Millisecond},
		{Header: delay.DelayHeader, HeaderMillis: 3000, Exchange: "orders.delayed.direct"},
		{RoutingKey: "q"},
	} {
		out := parkHeaders(src, plan, 3)
		for _, k := range []string{"CC", "BCC", DeliveryCountHeader} {
			if v, ok := out[k]; ok {
				t.Errorf("plan %+v: the parked copy carries %s = %v, which belongs to the original publication", plan, k, v)
			}
		}
		if v, ok := out["cc"]; !ok || string(v.([]byte)) != "kept" {
			t.Errorf("plan %+v: the caller's header cc = %v (carried %v), want it kept", plan, v, ok)
		}
		if _, ok := src["CC"]; !ok {
			t.Fatal("parkHeaders edited the delivery's own table")
		}
	}
}

// TestOnlyTheLatestDeadLetteringDecidesWhetherACopyIsBackFromADelay holds
// [expiredFromDelay] to the `x-death` entry it reads: the first, which is the
// latest, and only an expiry from one of the queue's own delay queues.
func TestOnlyTheLatestDeadLetteringDecidesWhetherACopyIsBackFromADelay(t *testing.T) {
	death := func(reason, from string) amqp.Table { return amqp.Table{"reason": reason, "queue": from} }
	for _, tc := range []struct {
		name   string
		deaths any
		want   bool
	}{
		{"an expiry from the queue's delay queue", []any{death("expired", "q.delay.3200")}, true},
		{"rejected since it came back", []any{death("rejected", "q"), death("expired", "q.delay.3200")}, false},
		{"back again after an earlier rejection", []any{death("expired", "q.delay.3200"), death("rejected", "q")}, true},
		{"an expiry from the queue itself", []any{death("expired", "q")}, false},
		{"an expiry from another queue's delay queue", []any{death("expired", "other.delay.3200")}, false},
		{"an expiry from a queue that only starts with the name", []any{death("expired", "q.delay.x")}, false},
		{"rejected from the delay queue", []any{death("rejected", "q.delay.3200")}, false},
		{"no dead-lettering", nil, false},
		{"an empty record", []any{}, false},
		{"a record of the wrong kind", "expired", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := amqp.Table{}
			if tc.deaths != nil {
				h[deathHeader] = tc.deaths
			}
			if got := expiredFromDelay(h, "q"); got != tc.want {
				t.Errorf("expiredFromDelay = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestAnUndecodableDeliveryFreesItsSlotWithItsChannel: a channel that goes has
// its slots freed at once, and a delivery the pump was taking in at that moment
// can claim one after that. Nothing else would free it, and the consumer would be
// a slot short of its prefetch for good.
func TestAnUndecodableDeliveryFreesItsSlotWithItsChannel(t *testing.T) {
	for _, tc := range []struct {
		name string
		// replacedFirst has the channel replaced before the delivery is found
		// to be undecodable, and not while it waits for its next move.
		replacedFirst bool
	}{
		{"before the delivery is moved", true},
		{"while it waits for its next move", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tokens, err := driverkit.NewTokenTable(1)
			if err != nil {
				t.Fatal(err)
			}
			ch, gone := &publishCounter{}, make(chan struct{})
			src := &source{b: &Backend{clock: wallClock{}}, ch: ch, tokens: tokens, pumpDone: gone, closed: make(chan struct{})}
			token, _ := tokens.Claim(&deliveryRef{})
			lose := func() {
				src.mu.Lock()
				src.ch = nil
				src.mu.Unlock()
				close(gone)
			}
			if tc.replacedFirst {
				lose()
			}
			d := &amqp.Delivery{Headers: amqp.Table{movesHeader: int64(7)}}
			if err := src.rejectUnmappable(&store{}, ch, d, token); err != nil {
				t.Fatal(err)
			}
			if !tc.replacedFirst {
				lose()
			}
			src.wg.Wait()
			if n := tokens.Live(); n != 0 {
				t.Errorf("%d slot(s) still taken", n)
			}
			if n := ch.n.Load(); n != 0 {
				t.Errorf("%d copies written on the channel that went", n)
			}
		})
	}
}

// returnedTo is an undecodable delivery that has come back to its queue so many
// times.
func returnedTo(returns int64) *amqp.Delivery {
	return &amqp.Delivery{Redelivered: true, Headers: amqp.Table{DeliveryCountHeader: returns}}
}

// TestNoMoveBeginsBehindAClose: a move can have its turn and find the consumer
// closing. The close has counted the moves it waits for by then, and returns every
// other message, so a copy of one would be a duplicate. A message near the delivery
// limit is the exception, because the close waits for it from its arrival.
func TestNoMoveBeginsBehindAClose(t *testing.T) {
	for _, tc := range []struct {
		name             string
		returns          int64
		closed, replaced bool
		want             bool
	}{
		{"an open consumer", 9, false, false, true},
		{"a closing consumer", 9, true, false, false},
		{"a closing consumer, near the delivery limit", 10, true, false, true},
		{"a channel that has been replaced", 10, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch, d := &publishCounter{}, returnedTo(tc.returns)
			src := &source{b: &Backend{ctx: t.Context()}, ch: ch, alone: newTurn(), closed: make(chan struct{})}
			if tc.replaced {
				src.ch = &publishCounter{}
			}
			if tc.closed {
				close(src.closed)
			}
			if got := src.beginMove(ch, d); got != tc.want {
				t.Fatalf("the move began: %v, want %v", got, tc.want)
			}
			if tc.want {
				// It panics for a move that Close would not wait for.
				src.moves.Done()
				return
			}
			if res := src.tryMove(ch, d, &delay.Plan{}, nil); res != moveOver || len(src.alone) != 0 {
				t.Errorf("the move ended with %d and the turn taken %d time(s), want %d and none", res, len(src.alone), moveOver)
			}
		})
	}
}

// TestACloseWaitsForAMoveNearTheDeliveryLimitFromItsArrival: a consumer can close
// before the goroutine that moves an undecodable message has run, and a program that
// takes one message and exits does so each time on one processor. A quorum queue
// drops the message after ten more of them.
func TestACloseWaitsForAMoveNearTheDeliveryLimitFromItsArrival(t *testing.T) {
	strategy, err := delay.New(delay.TTLDLX, delay.Config{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		returns int64
		waits   bool
	}{
		{"after nine", 9, false},
		{"after ten", 10, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tokens, err := driverkit.NewTokenTable(1)
			if err != nil {
				t.Fatal(err)
			}
			ch := &publishCounter{}
			src := &source{
				b:  &Backend{ctx: t.Context(), clock: wallClock{}, cfg: Config{DialTimeout: time.Minute}},
				ch: ch, tokens: tokens, delay: strategy, alone: newTurn(),
				closed: make(chan struct{}), cut: make(chan struct{}),
			}
			src.names.Queue = "q"
			// The move of another message has the turn, so this one has not begun.
			src.alone <- struct{}{}
			token, _ := tokens.Claim(&deliveryRef{})
			if err := src.rejectUnmappable(&store{}, ch, returnedTo(tc.returns), token); err != nil {
				t.Fatal(err)
			}
			close(src.closed)
			waited := make(chan struct{})
			go func() {
				defer close(waited)
				src.awaitMoves(nil)
			}()
			if tc.waits {
				select {
				case <-waited:
					t.Error("the close did not wait for the move")
				case <-time.After(20 * time.Millisecond):
				}
				close(src.cut)
			}
			select {
			case <-waited:
			case <-time.After(5 * time.Second):
				t.Fatal("the close still waits for the move")
			}
			src.wg.Wait()
		})
	}
}

// anySizeConn is a connection on which a frame of any size may be sent.
type anySizeConn struct{ client.Conn }

func (anySizeConn) FrameSize() int { return 0 }

// slowAckChannel takes a publication, and holds an ack until the test lets it go on.
type slowAckChannel struct {
	publishCounter
	acking, goOn chan struct{}
}

func (c *slowAckChannel) Ack(uint64, bool) error {
	close(c.acking)
	<-c.goOn
	return nil
}

// TestACloseWaitsForTheAckOfAMove: a close closes the channel as soon as it has
// stopped waiting. The broker returns every original it has no ack for by then, so a
// message whose copy it had confirmed was in the queue twice.
func TestACloseWaitsForTheAckOfAMove(t *testing.T) {
	ch := &slowAckChannel{acking: make(chan struct{}), goOn: make(chan struct{})}
	src := &source{
		b:  &Backend{ctx: t.Context(), clock: wallClock{}, cfg: Config{DialTimeout: time.Minute, PublishTimeout: time.Minute}},
		ch: ch, chConn: anySizeConn{}, turn: newTurn(), tr: confirm.NewTracker(1), parks: map[uint64]*parkWait{},
		closed: make(chan struct{}), cut: make(chan struct{}),
	}
	moved := make(chan moveResult, 1)
	go func() { moved <- src.tryMove(ch, &amqp.Delivery{}, &delay.Plan{RoutingKey: "q"}, src.closed) }()
	for deadline := time.Now().Add(5 * time.Second); ch.n.Load() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the copy was never published")
		}
	}
	close(src.closed)
	waited := make(chan struct{})
	go func() {
		defer close(waited)
		src.awaitMoves(nil)
	}()
	src.confirmTag(0, 1, true)
	<-ch.acking
	select {
	case <-waited:
		t.Error("the close did not wait for the ack")
	case <-time.After(20 * time.Millisecond):
	}
	close(ch.goOn)
	if res := <-moved; res != moveDone {
		t.Errorf("the move ended with %d, want %d", res, moveDone)
	}
	select {
	case <-waited:
	case <-time.After(5 * time.Second):
		t.Fatal("the close still waits for the move")
	}
}

// closedChannel refuses a settlement as a channel that has closed does.
type closedChannel struct{ client.Channel }

func (closedChannel) Nack(uint64, bool, bool) error { return amqp.ErrClosed }

// TestAPumpReadsOnWhileACloseWaitsForAMove: the client library hands each confirm
// and return over from the goroutine that reads the connection, and waits five
// seconds for somebody to take it. The confirm of a move can be behind others, so
// the pump of a closing consumer takes them all until the close has stopped waiting.
// A delivery that arrives as the consumer closes is refused, and ended the pump.
// Twenty rounds, because it takes that delivery first in half of them.
func TestAPumpReadsOnWhileACloseWaitsForAMove(t *testing.T) {
	expired := amqp.Delivery{RoutingKey: "q", Headers: amqp.Table{
		ttlHeader: int64(1), dueHeader: int64(1),
		deathHeader: []any{amqp.Table{"reason": "expired", "queue": "q.delay.100"}},
	}}
	for round := range 20 {
		src := &source{
			b: &Backend{clock: wallClock{}}, ch: closedChannel{}, gen: 1,
			closed: make(chan struct{}), cut: make(chan struct{}),
		}
		src.names.Queue = "q"
		deliveries := make(chan amqp.Delivery, 1)
		deliveries <- expired
		confirms, returns := make(chan amqp.Confirmation), make(chan amqp.Return)
		close(src.closed)
		src.wg.Add(1)
		go src.pump(context.Background(), 1, &store{}, deliveries, confirms, returns, nil, nil, nil)
		for range 2 {
			select {
			case confirms <- amqp.Confirmation{}:
			case <-time.After(5 * time.Second):
				t.Fatalf("round %d: nobody took a confirm", round)
			}
			select {
			case returns <- amqp.Return{}:
			case <-time.After(5 * time.Second):
				t.Fatalf("round %d: nobody took a return", round)
			}
		}
		close(src.cut)
		src.wg.Wait()
	}
}

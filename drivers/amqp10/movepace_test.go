package amqp10_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	aq "github.com/iqhive/iqmq/drivers/amqp10"
	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
	"github.com/iqhive/iqmq/testkit"
)

// movesKey is the annotation that counts the moves of a message, which
// drivers/rabbitmq keeps under the same name.
const movesKey = "x-iqmq-undecodable-moves"

// movedBefore is a message this driver cannot decode, as a broker hands it over
// with moves in its count, or with no count when moves is nil.
func movedBefore(tag string, moves any) *amqp.Message {
	m := &amqp.Message{
		DeliveryTag: []byte(tag),
		Header:      &amqp.MessageHeader{Durable: true},
		Annotations: amqp.Annotations{"x-opt-origin": "a JMS StreamMessage"},
		Sequence:    [][]any{{int64(1)}},
	}
	if moves != nil {
		m.Annotations[movesKey] = moves
	}
	return m
}

// openPaced opens a backend whose profile moves what it cannot decode to the
// back, on a clock that only the test moves.
func openPaced(t *testing.T) (*fixture, *testkit.Clock) {
	t.Helper()
	p := testProfile()
	p.Undecodable = aq.UndecodableToBack
	clock := testkit.NewClock(time.Time{})
	return openWith(t, p, aq.Config{Clock: clock}, newPeer()), clock
}

// awaitPaused waits until n deliveries wait for their next move.
func awaitPaused(t *testing.T, clock *testkit.Clock, n int) {
	t.Helper()
	waitFor(t, budget, strconv.Itoa(n)+" deliveries to wait for their next move", func() bool { return clock.Timers() == n })
}

// TestARepeatedMoveToTheBackWaitsLongerEachTime is a message that comes round
// its queue again after each move, under a prefetch of 1.
//
// It used to be moved as soon as it arrived, so one that was alone in its queue
// went round at the broker's speed: about 570 times a second on a quorum queue
// (measured on RabbitMQ 4.3.5).
func TestARepeatedMoveToTheBackWaitsLongerEachTime(t *testing.T) {
	for _, tc := range []struct {
		moves any
		pause time.Duration
		next  int64
	}{
		{moves: nil, next: 1},
		{moves: int64(0), next: 1},
		{moves: int64(1), pause: 100 * time.Millisecond, next: 2},
		{moves: int32(2), pause: 200 * time.Millisecond, next: 3},
		{moves: uint32(3), pause: 400 * time.Millisecond, next: 4},
		{moves: int64(6), pause: 3200 * time.Millisecond, next: 7},
		{moves: int64(7), pause: 5 * time.Second, next: 8},
		{moves: int64(1000), pause: 5 * time.Second, next: 1001},
		{moves: uint64(1 << 63), pause: 5 * time.Second, next: 1<<31 + 1},
		{moves: "3", next: 1},
		{moves: int64(-3), next: 1},
	} {
		t.Run(fmt.Sprintf("%T %v", tc.moves, tc.moves), func(t *testing.T) {
			f, clock := openPaced(t)
			src := f.source(mq.SourceConfig{Prefetch: 1})
			go func() { f.receiver(budget).Deliver(movedBefore("bad", tc.moves), message("good", "readable")) }()
			d := fetchOne(t, src, budget)
			if string(d.Message.Body) != "readable" {
				t.Fatalf("the fetch handed over %q", d.Message.Body)
			}
			var repeated uint64
			if tc.pause > 0 {
				repeated = 1
				awaitPaused(t, clock, 1)
				clock.Advance(tc.pause - 1)
				awaitPaused(t, clock, 1)
				if got := movedToTheBack(f); len(got) != 0 {
					t.Fatalf("the delivery was moved before its wait of %v was over", tc.pause)
				}
				clock.Advance(1)
			}
			disp := waitDispositions(t, f.receiver(budget), 1)[0]
			if disp.Tag != "bad" || disp.Disposition.Outcome != client.OutcomeAccepted {
				t.Fatalf("the original was settled %+v, want accepted once its copy was", disp)
			}
			moved := movedToTheBack(f)
			if len(moved) != 1 || moved[0].Annotations[movesKey] != tc.next || moved[0].Annotations["x-opt-origin"] == nil {
				t.Fatalf("%d copies went to the back, the first with annotations %v, want one with the count int64(%d)",
					len(moved), moved[0].Annotations, tc.next)
			}
			if got := f.b.Stats().MovesRepeated; got != repeated {
				t.Errorf("Stats().MovesRepeated = %d, want %d", got, repeated)
			}
			if err := src.Settler().Ack(context.Background(), &d); err != nil {
				t.Fatalf("Ack: %v", err)
			}
		})
	}
}

// TestAWaitingMoveHoldsNothingElseUp keeps a delivery waiting for its next move
// while a source with a prefetch of 1 receives what is behind it, and then
// closes the source, which gives the delivery back instead of moving it.
func TestAWaitingMoveHoldsNothingElseUp(t *testing.T) {
	f, clock := openPaced(t)
	src := f.source(mq.SourceConfig{Prefetch: 1})
	go func() {
		rcv := f.receiver(budget)
		rcv.Deliver(movedBefore("bad", int64(4)))
		for i := range 5 {
			rcv.Deliver(message("good-"+strconv.Itoa(i), strconv.Itoa(i)))
		}
	}()
	for i := range 5 {
		d := fetchOne(t, src, budget)
		if got := string(d.Message.Body); got != strconv.Itoa(i) {
			t.Fatalf("message %d behind the waiting delivery is %q", i, got)
		}
		if err := src.Settler().Ack(context.Background(), &d); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	awaitPaused(t, clock, 1)
	rcv := f.receiver(budget)
	if err := src.Close(); err != nil {
		t.Fatalf("Close while a delivery waits: %v", err)
	}
	disps := rcv.Dispositions()
	if last := disps[len(disps)-1]; last.Tag != "bad" || last.Disposition.Outcome != client.OutcomeReleased {
		t.Errorf("the waiting delivery was settled %+v by the close, want released", last)
	}
	if moved := movedToTheBack(f); len(moved) != 0 {
		t.Errorf("%d copies went to the back, want none: the wait was not over", len(moved))
	}
	if clock.Timers() != 0 {
		t.Error("the close left a timer running")
	}
}

// TestADeliveryThatCameBackOftenIsMovedBeforeItsSourceCloses closes a source on a
// delivery that was moved before, while the peer is slow to attach a link for the
// next move.
//
// One that waits for its next move is released at once, and RabbitMQ 4.0 to 4.2
// counts a release towards a quorum queue's delivery limit, in the annotation and
// not in the header. So one that has come back ten times does not wait, and the
// close waits for its move.
func TestADeliveryThatCameBackOftenIsMovedBeforeItsSourceCloses(t *testing.T) {
	const countKey = "x-delivery-count"
	for _, tc := range []struct {
		name   string
		header uint32
		count  any
		moved  bool
	}{
		{name: "9 times by the header", header: 9},
		{name: "10 times by the header", header: 10, moved: true},
		{name: "9 times by the annotation", count: int64(9)},
		{name: "10 times by the annotation", count: int64(10), moved: true},
		{name: "more often by the annotation", header: 3, count: int64(12), moved: true},
		{name: "more often by the header", header: 12, count: int64(3), moved: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, clock := openPaced(t)
			src := f.source(mq.SourceConfig{Prefetch: 4})
			rcv, first := deliverAndFetch(t, f, src, "first", "readable")
			letGo := f.peer.HoldSessions()
			defer letGo()
			bad := movedBefore("bad", int64(4))
			bad.Header.DeliveryCount = tc.header
			if tc.count != nil {
				bad.Annotations[countKey] = tc.count
			}
			rcv.Deliver(bad, message("second", "readable too"))
			second := fetchOne(t, src, budget)
			for _, d := range []*mq.DriverDelivery{&first, &second} {
				if err := src.Settler().Ack(context.Background(), d); err != nil {
					t.Fatalf("Ack: %v", err)
				}
			}
			if tc.moved {
				conn := f.peer.LastConn()
				waitFor(t, budget, "the session of the move's link", func() bool { return conn.ParkedSessions() == 1 })
			} else {
				awaitPaused(t, clock, 1)
			}
			granted := rcv.Granted()
			closed := make(chan error, 1)
			go func() { closed <- src.Close() }()
			if tc.moved {
				select {
				case err := <-closed:
					t.Fatalf("Close returned (%v) before the move was over", err)
				case <-time.After(20 * time.Millisecond):
				}
				letGo()
			}
			select {
			case err := <-closed:
				if err != nil {
					t.Fatalf("Close: %v", err)
				}
			case <-time.After(budget):
				t.Fatal("Close waits for a delivery whose wait it ends")
			}
			want, copies := client.OutcomeReleased, 0
			if tc.moved {
				want, copies = client.OutcomeAccepted, 1
			}
			var got []client.Disposition
			for _, d := range rcv.Dispositions() {
				if d.Tag == "bad" {
					got = append(got, d.Disposition)
				}
			}
			if len(got) != 1 || got[0].Outcome != want {
				t.Errorf("the delivery was settled %+v, want one %v", got, want)
			}
			moved := movedToTheBack(f)
			if len(moved) != copies {
				t.Fatalf("%d copies went to the back, want %d", len(moved), copies)
			}
			for _, m := range moved {
				if m.Annotations[movesKey] != int64(5) || m.Annotations[countKey] != nil || m.Header.DeliveryCount != 0 {
					t.Errorf("the copy has header %+v and annotations %v, want 5 moves and no return", m.Header, m.Annotations)
				}
			}
			if n := f.b.Stats().MovesRepeated; n != 1 {
				t.Errorf("Stats().MovesRepeated = %d, want 1", n)
			}
			// It would get what it releases straight back.
			if n := rcv.Granted() - granted; n != 0 {
				t.Errorf("the source issued %d credit while it closed", n)
			}
		})
	}
}

// TestAWaitThatOutlivesItsLinkMovesNothing detaches the link a waiting delivery
// came on. The broker has the delivery back then, so a copy of it would be a
// second one.
func TestAWaitThatOutlivesItsLinkMovesNothing(t *testing.T) {
	f, clock := openPaced(t)
	src := f.source(mq.SourceConfig{Prefetch: 1})
	go func() { f.receiver(budget).Deliver(movedBefore("bad", int64(1)), message("good", "readable")) }()
	d := fetchOne(t, src, budget)
	if err := src.Settler().Ack(context.Background(), &d); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	awaitPaused(t, clock, 1)
	old := f.receiver(budget)
	old.Detach(&amqp.LinkError{RemoteErr: &amqp.Error{Condition: amqp.ErrCondDetachForced}})
	if n, err := src.Fetch(context.Background(), make([]mq.DriverDelivery, 1)); n != 0 || err == nil {
		t.Fatalf("Fetch on a detached link = %d, %v, want its error", n, err)
	}
	clock.Advance(time.Minute)
	go func() { f.receiverExcept([]*client.FakeReceiver{old}, budget).Deliver(message("next", "still going")) }()
	d = fetchOne(t, src, budget)
	if err := src.Settler().Ack(context.Background(), &d); err != nil {
		t.Fatalf("Ack on the next link: %v", err)
	}
	// Close waits for the delivery's goroutine, so what it did is over then.
	if err := src.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if moved := movedToTheBack(f); len(moved) != 0 {
		t.Errorf("%d copies of a delivery the broker has back went to the back of the queue, want none", len(moved))
	}
}

// TestOnlySoManyDeliveriesWaitForTheirNextMove: the deliveries that wait are
// held in memory beside the prefetch, so there is a bound, and one more is
// moved at once rather than held in the way of the messages behind it.
func TestOnlySoManyDeliveriesWaitForTheirNextMove(t *testing.T) {
	const waiting = 256
	f, clock := openPaced(t)
	src := f.source(mq.SourceConfig{Prefetch: 1})
	go func() {
		rcv := f.receiver(budget)
		for i := range waiting + 1 {
			rcv.Deliver(movedBefore("bad-"+strconv.Itoa(i), int64(7)))
		}
		rcv.Deliver(message("good", "readable"))
	}()
	d := fetchOne(t, src, budget)
	if err := src.Settler().Ack(context.Background(), &d); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	awaitPaused(t, clock, waiting)
	moved := func(n int) func() bool { return func() bool { return len(movedToTheBack(f)) == n } }
	waitFor(t, budget, "the one delivery too many to be moved", moved(1))
	clock.Advance(5 * time.Second)
	waitFor(t, budget, "the rest to be moved after their wait", moved(waiting+1))
	if got := f.b.Stats().MovesRepeated; got != waiting+1 {
		t.Errorf("Stats().MovesRepeated = %d, want %d", got, waiting+1)
	}

	// Their places are free again.
	rcv := f.receiver(budget)
	waitDispositions(t, rcv, waiting+2)
	rcv.Deliver(movedBefore("bad-later", int64(7)))
	rcv.Deliver(message("good-later", "readable"))
	fetchOne(t, src, budget)
	awaitPaused(t, clock, 1)
}

// TestAMoveWaitsForASession has a peer that allows the connection no more
// sessions, so that no link can be attached for a move to the back.
//
// The message is not at fault, and the client has that for as long as its other
// links are open. A failed move gives the delivery back 20 times, and the next
// failure drops it on a broker without a route for it: all that took 20 round
// trips.
func TestAMoveWaitsForASession(t *testing.T) {
	const beside = 256
	for _, tc := range []struct {
		name                 string
		prefetch, deliveries int
	}{
		{"beside the prefetch", 1, 1},
		{"in the prefetch when many wait beside it", 2, beside + 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, clock := openPaced(t)
			src := f.source(mq.SourceConfig{Prefetch: tc.prefetch})
			go func() {
				rcv := f.receiver(budget)
				f.peer.RefuseAttach("topic::sub", &amqp.Error{Condition: amqp.ErrCondResourceLimitExceeded})
				for i := range tc.deliveries {
					rcv.Deliver(movedBefore("bad-"+strconv.Itoa(i), nil))
				}
				rcv.Deliver(message("good", "readable"))
			}()
			fetching, cancel := context.WithTimeout(t.Context(), budget)
			defer cancel()
			fetched := make(chan string, 1)
			go func() {
				dst := make([]mq.DriverDelivery, 1)
				if n, err := src.Fetch(fetching, dst); n != 1 {
					fetched <- fmt.Sprintf("nothing, %v", err)
					return
				}
				fetched <- string(dst[0].Message.Body)
			}()
			for range 25 {
				awaitPaused(t, clock, tc.deliveries)
				clock.Advance(5 * time.Second)
			}
			awaitPaused(t, clock, tc.deliveries)
			if tc.deliveries < beside {
				if got := <-fetched; got != "readable" {
					t.Fatalf("the fetch handed over %s, want the message behind the waiting one", got)
				}
			}
			rcv := f.receiver(budget)
			if disps := rcv.Dispositions(); len(disps) != 0 {
				t.Fatalf("%d deliveries were settled without a move, the first %+v", len(disps), disps[0])
			}
			f.peer.AllowAttach("topic::sub")
			clock.Advance(5 * time.Second)
			for _, disp := range waitDispositions(t, rcv, tc.deliveries) {
				if disp.Disposition.Outcome != client.OutcomeAccepted {
					t.Errorf("a delivery was settled %+v, want accepted once its copy was", disp)
				}
			}
			if moved := movedToTheBack(f); len(moved) != tc.deliveries {
				t.Errorf("%d copies went to the back, want %d", len(moved), tc.deliveries)
			}
			if got := f.b.Stats(); got.MovesAbandoned != 0 || got.MovesRepeated != 0 {
				t.Errorf("Stats() = %+v, want no move abandoned or repeated", got)
			}
		})
	}
}

// awaitingSession opens a source with a prefetch of 1 on a peer that allows the
// connection no more sessions, and returns once a delivery waits for one to be
// moved to the back. The message behind it has been received and settled.
func awaitingSession(t *testing.T, lease time.Duration) (*fixture, *testkit.Clock, *aq.Source) {
	t.Helper()
	p := testProfile()
	p.Undecodable, p.DeliveryLease = aq.UndecodableToBack, lease
	clock := testkit.NewClock(time.Time{})
	f := openWith(t, p, aq.Config{Clock: clock}, newPeer())
	src := f.source(mq.SourceConfig{Prefetch: 1})
	go func() {
		rcv := f.receiver(budget)
		f.peer.RefuseAttach("topic::sub", &amqp.Error{Condition: amqp.ErrCondResourceLimitExceeded})
		rcv.Deliver(movedBefore("bad", nil), message("good", "readable"))
	}()
	d := fetchOne(t, src, budget)
	if string(d.Message.Body) != "readable" {
		t.Fatalf("the fetch handed over %q", d.Message.Body)
	}
	if err := src.Settler().Ack(context.Background(), &d); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	awaitPaused(t, clock, 1)
	return f, clock, src
}

// TestAWaitForASessionEndsAtHalfTheLease: a broker takes a delivery back that is
// held past its lease, and RabbitMQ 4.3 then sends a quorum queue's consumer
// nothing more until it has been settled. The wait had no end, so one message
// stopped a client at its session limit once the consumer timeout had passed.
func TestAWaitForASessionEndsAtHalfTheLease(t *testing.T) {
	for _, tc := range []struct {
		name  string
		allow bool
		want  client.Outcome
	}{
		{"without a session", false, client.OutcomeReleased},
		{"with one just in time", true, client.OutcomeAccepted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, clock, _ := awaitingSession(t, 22*time.Second)
			rcv := f.receiver(budget)
			for _, step := range []time.Duration{5 * time.Second, 5 * time.Second, time.Second - 1} {
				clock.Advance(step)
				awaitPaused(t, clock, 1)
			}
			if disps := rcv.Dispositions(); len(disps) != 1 {
				t.Fatalf("the source has settled %+v before half the lease, want the good message only", disps)
			}
			if tc.allow {
				f.peer.AllowAttach("topic::sub")
			}
			clock.Advance(1)
			got := waitDispositions(t, rcv, 2)[1]
			if want := (client.Disposition{Outcome: tc.want}); got.Tag != "bad" || !reflect.DeepEqual(got.Disposition, want) {
				t.Errorf("%s was settled %+v at half the lease, want bad %+v", got.Tag, got.Disposition, want)
			}
			// The broker may have taken it back already, and RabbitMQ 4.3 then sends
			// this consumer nothing more until new credit follows the release.
			if !tc.allow {
				waitFor(t, budget, "one credit more", func() bool { return rcv.Credit() == 1 })
			}
			if got := f.b.Stats(); got.MovesAbandoned != 0 {
				t.Errorf("Stats() = %+v, want no move abandoned", got)
			}
		})
	}
}

// TestWhatWaitedGoesBackWithOneCreditEach gives back deliveries that waited for a
// session beside a prefetch of 2, twice three of them and each with one credit more
// for the peer.
//
// What the peer may send and what is not settled stay at five together, the
// prefetch and what waited at one time. The caller gets two messages at a time all
// the same, and the source issues nothing until it is back at its prefetch.
func TestWhatWaitedGoesBackWithOneCreditEach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const prefetch, waiting, good = 2, 3, 10
		p := testProfile()
		p.Undecodable, p.DeliveryLease = aq.UndecodableToBack, 8*time.Second
		f := open(t, p, aq.Config{})
		src := f.source(mq.SourceConfig{Prefetch: prefetch})
		fetched := make(chan []mq.DriverDelivery)
		go func() {
			defer close(fetched)
			for {
				ds := make([]mq.DriverDelivery, good)
				n, err := src.Fetch(context.Background(), ds)
				if err != nil {
					return
				}
				fetched <- ds[:n]
			}
		}()
		defer func() {
			_ = src.Close()
			<-fetched
		}()
		rcv := f.receiver(budget)
		f.peer.RefuseAttach("topic::sub", &amqp.Error{Condition: amqp.ErrCondResourceLimitExceeded})
		sent := 0
		within := func(want int, when string) {
			t.Helper()
			synctest.Wait()
			unsettled := sent - rcv.Queued() - len(rcv.Dispositions())
			if got := int(rcv.Credit()) + unsettled; got > want {
				t.Errorf("%s the peer has %d credit beside %d unsettled messages, want %d together at most",
					when, rcv.Credit(), unsettled, want)
			}
		}
		for range 2 {
			for range waiting {
				rcv.Deliver(movedBefore("bad-"+strconv.Itoa(sent), nil))
				sent++
			}
			within(prefetch+waiting, "while three messages wait")
			before := rcv.Credit()
			time.Sleep(4 * time.Second)
			within(prefetch+waiting, "once they have gone back")
			if got := rcv.Credit(); got != before+waiting {
				t.Fatalf("the peer has %d credit once they have gone back, want one more for each than its %d", got, before)
			}
		}
		for i := range good {
			rcv.Deliver(message("good-"+strconv.Itoa(i), "readable"))
			sent++
		}
		for n := 0; n < good; {
			within(prefetch+waiting, "with "+strconv.Itoa(n)+" good messages settled")
			ds := <-fetched
			if len(ds) > prefetch {
				t.Fatalf("a fetch handed over %d messages with a prefetch of %d", len(ds), prefetch)
			}
			for i := range ds {
				if err := src.Settler().Ack(t.Context(), &ds[i]); err != nil {
					t.Fatalf("Ack: %v", err)
				}
			}
			n += len(ds)
		}
		within(prefetch, "at the end")
	})
}

// TestANackBringsItsCreditAfterAWaitHasGoneBack gives a message back while the
// window is one past its prefetch, because a message that waited for a session has
// gone back with a credit of its own.
//
// The Nack brought no credit then. After the consumer timeout of RabbitMQ 4.3 the
// fetch that waited received nothing more.
func TestANackBringsItsCreditAfterAWaitHasGoneBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testProfile()
		p.Undecodable, p.DeliveryLease = aq.UndecodableToBack, 8*time.Second
		f := open(t, p, aq.Config{})
		src := f.source(mq.SourceConfig{Prefetch: 2})
		rcv, d := deliverAndFetch(t, f, src, "held", "x")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _, _ = src.Fetch(ctx, make([]mq.DriverDelivery, 1)) }()
		synctest.Wait()
		f.peer.RefuseAttach("topic::sub", &amqp.Error{Condition: amqp.ErrCondResourceLimitExceeded})
		rcv.Deliver(movedBefore("bad", nil))
		synctest.Wait()
		time.Sleep(4 * time.Second)
		synctest.Wait()
		before := rcv.Credit()
		if before != 2 {
			t.Fatalf("the peer has %d credit once the message that waited has gone back, want 2 beside the one held", before)
		}
		if err := src.Settler().Nack(t.Context(), &d, mq.NackOptions{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := rcv.Credit(); got != before+1 {
			t.Errorf("the peer has %d credit after the Nack, want one more than %d", got, before)
		}
	})
}

// TestAGiveBackOnALinkThatWentLeavesTheNextOneItsCredit has the link go while the
// last try to move a waiting delivery is under way. The credit that comes with the
// give-back is for that link. Counted for the next one, it would never be spent,
// and with a prefetch of 1 no message would arrive there.
func TestAGiveBackOnALinkThatWentLeavesTheNextOneItsCredit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testProfile()
		p.Undecodable, p.DeliveryLease = aq.UndecodableToBack, 8*time.Second
		f := open(t, p, aq.Config{})
		src := f.source(mq.SourceConfig{Prefetch: 1})
		fetched := make(chan error, 1)
		go func() {
			_, err := src.Fetch(context.Background(), make([]mq.DriverDelivery, 1))
			fetched <- err
		}()
		rcv := f.receiver(budget)
		f.peer.RefuseAttach("topic::sub", &amqp.Error{Condition: amqp.ErrCondResourceLimitExceeded})
		rcv.Deliver(movedBefore("bad", nil))
		synctest.Wait()
		letGo := f.peer.HoldSessions()
		defer letGo()
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if n := f.peer.LastConn().ParkedSessions(); n != 1 {
			t.Fatalf("%d sessions wait for the peer at half the lease, want the move's", n)
		}
		rcv.Detach(&amqp.LinkError{RemoteErr: &amqp.Error{Condition: amqp.ErrCondDetachForced}})
		if err := <-fetched; err == nil {
			t.Fatal("a fetch on a detached link has no error")
		}
		letGo()
		synctest.Wait()
		if stats := src.CreditStats(); stats.Issued != 0 || stats.Held != 0 {
			t.Errorf("the window of the next link is %+v before there is one", stats)
		}
		f.peer.AllowAttach("topic::sub")
		go func() { f.receiverExcept([]*client.FakeReceiver{rcv}, budget).Deliver(message("good", "readable")) }()
		fetchOne(t, src, budget)
	})
}

// TestACloseGivesBackADeliveryThatFindsNoSession closes a source while the peer is
// slow to refuse a session for the delivery's move. The delivery was left to the
// detach, which RabbitMQ counts as a failed attempt on a classic queue.
func TestACloseGivesBackADeliveryThatFindsNoSession(t *testing.T) {
	f, _ := openPaced(t)
	src := f.source(mq.SourceConfig{Prefetch: 2})
	rcv, _ := deliverAndFetch(t, f, src, "good", "readable")
	letGo := f.peer.HoldSessions()
	defer letGo()
	fetching, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _, _ = src.Fetch(fetching, make([]mq.DriverDelivery, 1)) }()
	rcv.Deliver(movedBefore("bad", nil))
	conn := f.peer.LastConn()
	waitFor(t, budget, "the session of the move's link", func() bool { return conn.ParkedSessions() == 1 })
	closed := make(chan error, 1)
	go func() { closed <- src.Close() }()
	waitFor(t, budget, "the source to close", func() bool {
		_, err := src.Fetch(t.Context(), make([]mq.DriverDelivery, 1))
		return errors.Is(err, mq.ErrClosed)
	})
	f.peer.RefuseAttach("topic::sub", &amqp.Error{Condition: amqp.ErrCondResourceLimitExceeded})
	letGo()
	if err := <-closed; err != nil {
		t.Fatalf("Close: %v", err)
	}
	var got []client.Disposition
	for _, d := range rcv.Dispositions() {
		if d.Tag == "bad" {
			got = append(got, d.Disposition)
		}
	}
	if len(got) != 1 || got[0].Outcome != client.OutcomeReleased {
		t.Errorf("the delivery was settled %+v by the close, want released once", got)
	}
}

// TestHealthSaysThatAMessageWaitsForASession: the connection is up and no call
// has failed, so nothing said why the message was not moved. Health says so while
// it waits and no longer, and says it of a message on the next link too.
func TestHealthSaysThatAMessageWaitsForASession(t *testing.T) {
	for _, tc := range []struct {
		name     string
		end      func(t *testing.T, f *fixture, clock *testkit.Clock, src *aq.Source)
		nextLink bool
	}{
		{"until there is one", func(_ *testing.T, f *fixture, clock *testkit.Clock, _ *aq.Source) {
			f.peer.AllowAttach("topic::sub")
			clock.Advance(5 * time.Second)
		}, false},
		{"until the source closes", func(t *testing.T, _ *fixture, _ *testkit.Clock, src *aq.Source) {
			if err := src.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}, false},
		{"until the link goes", func(_ *testing.T, f *fixture, _ *testkit.Clock, _ *aq.Source) {
			f.receiver(budget).Detach(nil)
		}, true},
		{"until the connection goes", func(_ *testing.T, f *fixture, _ *testkit.Clock, _ *aq.Source) {
			f.peer.LastConn().Kill(nil)
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, clock, src := awaitingSession(t, 0)
			fetching, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() {
				for fetching.Err() == nil {
					_, _ = src.Fetch(fetching, make([]mq.DriverDelivery, 1))
				}
			}()
			waiting := func() {
				t.Helper()
				awaitPaused(t, clock, 1)
				if h := f.b.Health(); h.State != mq.HealthDegraded || mq.CodeOf(h.Err) != mq.CodeResourceExhausted {
					t.Fatalf("Health() = %+v while a message waits for a session, want Degraded and %v", h, mq.CodeResourceExhausted)
				}
			}
			for range 3 {
				waiting()
				clock.Advance(5 * time.Second)
			}
			waiting()
			first := f.receiver(budget)
			tc.end(t, f, clock, src)
			waitFor(t, budget, "a healthy client", func() bool { return f.b.Health() == mq.HealthSnapshot{State: mq.HealthReady} })
			if !tc.nextLink {
				return
			}
			// The wait on the first link comes to its end only now.
			clock.Advance(5 * time.Second)
			f.peer.AllowAttach("topic::sub")
			next := f.receiverExcept([]*client.FakeReceiver{first}, budget)
			f.peer.RefuseAttach("topic::sub", &amqp.Error{Condition: amqp.ErrCondResourceLimitExceeded})
			next.Deliver(movedBefore("next", nil))
			for range 20 {
				waiting()
				time.Sleep(time.Millisecond)
			}
		})
	}
}

// TestTheCountOfMovesStaysOutOfHandlersAndCopies: a message that one consumer
// could not decode may reach another that can, with the count still on it.
func TestTheCountOfMovesStaysOutOfHandlersAndCopies(t *testing.T) {
	p := testProfile()
	m := message("tag-1", "readable")
	m.Annotations = amqp.Annotations{movesKey: int64(4), "x-opt-origin": "elsewhere"}
	m.ApplicationProperties = map[string]any{movesKey: int64(4), "tenant": "acme"}
	caps, err := aq.CapabilitiesForTest(p, aq.Facts{})
	if err != nil {
		t.Fatalf("building the capability table: %v", err)
	}
	mapper, err := aq.MapperForTest(p, mq.MetadataNativeStrict, caps, true)
	if err != nil {
		t.Fatalf("building the mapping: %v", err)
	}
	var got mq.Message
	lossy, err := mapper.Decode(&got, m)
	if _, there := got.Headers.Get(movesKey); err != nil || lossy != 0 || there || got.Headers.Len() != 2 {
		t.Errorf("the delivery decoded to headers %v (lossy %d, %v), want the two that are the message's", headerKeys(&got), lossy, err)
	}
	cp := deadLetteredCopy(t, p, m)
	if cp.Annotations[movesKey] != nil || cp.ApplicationProperties[movesKey] != nil {
		t.Errorf("the dead-letter copy carries the count: annotations %v, properties %v", cp.Annotations, cp.ApplicationProperties)
	}
	own := &mq.Message{Body: []byte("x")}
	own.Headers.Add(movesKey, []byte("4"))
	if _, err := mapper.Encode(aq.NewBuf(), own, nil); mq.CodeOf(err) != mq.CodeInvalidArgument {
		t.Errorf("a caller's header under the count's name under NativeStrict = %v, want CodeInvalidArgument", err)
	}
}

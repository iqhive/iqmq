package amqp10_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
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

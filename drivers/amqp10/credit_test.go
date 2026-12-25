package amqp10_test

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	aq "github.com/iqhive/iqmq/drivers/amqp10"
	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
)

// The credit accounting. The invariant is
//
//	issued + held <= prefetch
//
// and every test here is one way to break it.

// TestCreditNeverExceedsThePrefetch is the bound made real: "Prefetch is how
// many messages the source may hold unclaimed".
//
// A driver that issued credit per fetch rather than per free slot would let the
// peer send more unsettled deliveries than the prefetch, and the token table
// would then be the only thing between the caller and a settlement that names
// somebody else's delivery.
func TestCreditNeverExceedsThePrefetch(t *testing.T) {
	for _, prefetch := range []int{1, 2, 8} {
		t.Run("prefetch="+itoa(prefetch), func(t *testing.T) {
			f := open(t, testProfile(), aq.Config{})
			src := f.source(mq.SourceConfig{Prefetch: prefetch})
			set := src.Settler()
			rcv, first := deliverAndFetch(t, f, src, "tag-0", "x")
			held := []mq.DriverDelivery{first}
			// Queue far more than the prefetch and fetch as much as the window
			// allows.
			for i := 1; i <= prefetch*4; i++ {
				rcv.Deliver(message("tag-"+itoa(i), "x"))
			}
			for len(held) < prefetch {
				held = append(held, fetchOne(t, src, budget))
			}
			stats := src.CreditStats()
			if stats.Held != prefetch || stats.Issued != 0 {
				t.Fatalf("the window is %+v, want %d held and no credit outstanding", stats, prefetch)
			}
			if got := rcv.Credit(); got != 0 {
				t.Fatalf("the peer holds %d credit with the window full", got)
			}
			if got := rcv.Granted(); int(got) != prefetch {
				t.Fatalf("the source issued %d credit in total for a prefetch of %d; every credit has to be matched "+
					"by a free slot", got, prefetch)
			}
			// Settle them all and the credit comes back, one per settlement.
			for i := range held {
				if err := set.Ack(context.Background(), &held[i]); err != nil {
					t.Fatalf("Ack %d: %v", i, err)
				}
			}
			if got := src.CreditStats(); got.Held != 0 {
				t.Fatalf("the window still holds %d deliver(ies) after settling everything: %+v", got.Held, got)
			}
			next := fetchOne(t, src, budget)
			if got := rcv.Granted(); int(got) <= prefetch {
				t.Fatalf("the source has issued only %d credit in total after settling %d deliveries; a settlement "+
					"has to return the credit or the window shrinks for ever", got, prefetch)
			}
			if err := set.Ack(context.Background(), &next); err != nil {
				t.Fatalf("Ack: %v", err)
			}
		})
	}
}

// TestCreditReturnsCreditItCouldNotIssue is the one place the invariant can
// drift silently: credit the peer does not hold must not stay counted, or the
// window shrinks by that much for ever.
//
// It was written for a world in which a detached link was never replaced, and
// asserted that the count did not GROW past what the dead peer held. The specification
// changed the behaviour it was pinning: a link that dies is now dropped and
// re-attached, so the credit the dead link held is credit NOBODY holds and the
// window is reset with the link — which is what
// [Source.connectionLost]'s own documentation has always said credit is for
// ("credit belongs to a link and the link is gone"). The invariant is the
// same and the observable is stronger: the reattached link must be granted the
// whole prefetch, which is false the moment the window keeps a dead link's
// numbers.
func TestCreditReturnsCreditItCouldNotIssue(t *testing.T) {
	f := open(t, testProfile(), aq.Config{})
	const prefetch = 4
	src := f.source(mq.SourceConfig{Prefetch: prefetch})
	rcv, first := deliverAndFetch(t, f, src, "tag-0", "x")
	if err := src.Settler().Ack(context.Background(), &first); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	before := src.CreditStats()
	if before.Issued == 0 {
		t.Fatalf("the window counts no outstanding credit (%+v), so this test has nothing to measure", before)
	}
	rcv.Detach(nil)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	dst := make([]mq.DriverDelivery, 1)
	if _, err := src.Fetch(ctx, dst); err == nil {
		t.Fatal("a fetch on a detached link succeeded")
	}
	if got := src.CreditStats(); got.Issued != 0 || got.Held != 0 {
		t.Fatalf("the window still counts %d issued and %d held credit after the link it belonged to died (%+v): "+
			"credit belongs to a link, so what a dead link held is credit nobody holds", got.Issued, got.Held, got)
	}
	// The reattached link is the observable half. A window that had kept the
	// dead link's numbers would issue the difference and no more, so the new
	// peer would be granted less than the prefetch and the consumer would be
	// permanently slower with nothing saying why.
	next, second := deliverAndFetch(t, f, src, "tag-1", "y")
	if next == rcv {
		t.Fatal("the source is still using the link that was detached")
	}
	if got := next.Granted(); int(got) != prefetch {
		t.Errorf("the reattached link was granted %d credit in total, want the whole prefetch of %d: a window that "+
			"kept a dead link's issued count issues the difference and the consumer is slower for ever", got, prefetch)
	}
	if err := src.Settler().Ack(context.Background(), &second); err != nil {
		t.Fatalf("Ack on the reattached link: %v", err)
	}
}

// TestCreditUnknownOutcomesShrinkTheWindowVisibly is the stickiness reaching
// the throughput a deployment sees.
//
// A delivery whose settlement outcome nobody knows keeps its slot for ever, so
// the effective prefetch falls. That is CORRECT — a slot reused under a token
// whose fate nobody knows is how an unknown settlement becomes a successful one
// by accident — and the point of the counter is that the condition has a name
// and a number rather than being an unexplained loss of throughput.
func TestCreditUnknownOutcomesShrinkTheWindowVisibly(t *testing.T) {
	f := open(t, testProfile(), aq.Config{ReceiverSettle: aq.ReceiverSettleSecond})
	src := f.source(mq.SourceConfig{Prefetch: 2})
	rcv, first := deliverAndFetch(t, f, src, "tag-0", "x")
	rcv.Deliver(message("tag-1", "x"))
	second := fetchOne(t, src, budget)

	// Neither settlement's confirmation arrives, which under `second` is an
	// unknown outcome. The link stays attached: a link that went would take
	// both deliveries back to the node, and its replacement would start with
	// the whole prefetch.
	release := rcv.HoldDispositions()
	defer release()
	for i, d := range []*mq.DriverDelivery{&first, &second} {
		assertCode(t, unconfirmedAck(src, d), mq.CodeSettlementUnknown, "settlement "+itoa(i))
	}
	stats := src.CreditStats()
	if stats.Unknown != 2 || stats.Held != 2 {
		t.Fatalf("the window is %+v, want both slots held by an unknown outcome", stats)
	}
	// Every slot is now held by a delivery nothing will ever free, so a fetch
	// reports the condition rather than waiting for ever. That is a diagnosis
	// and not a hang, and it is not a spin either: the state is terminal for
	// this source.
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	dst := make([]mq.DriverDelivery, 1)
	_, err := src.Fetch(ctx, dst)
	assertCode(t, err, mq.CodeResourceExhausted, "a fetch whose whole window is held by unknown outcomes")
}

// TestCreditCountsAnOutcomeAmbiguousOnlyByItsFlag is an unknown settlement
// whose code is not CodeSettlementUnknown.
//
// A disposition that fails with an EOF after the frame was handed to the
// library is mapped with sentAlready set, which keeps the transport's code
// and says the outcome is unknown through the Ambiguous flag alone. The token
// table keeps that slot as unknown, as it must, but the window counted only
// CodeSettlementUnknown, so its Unknown stayed at zero and a source whose
// whole prefetch was stuck that way parked every fetch until its deadline
// instead of reporting the exhaustion.
func TestCreditCountsAnOutcomeAmbiguousOnlyByItsFlag(t *testing.T) {
	f := open(t, testProfile(), aq.Config{ReceiverSettle: aq.ReceiverSettleFirst})
	src := f.source(mq.SourceConfig{Prefetch: 1})
	rcv, d := deliverAndFetch(t, f, src, "tag-0", "x")
	rcv.Detach(io.EOF)
	err := src.Settler().Ack(context.Background(), &d)
	if !mq.IsAmbiguous(err) || mq.CodeOf(err) == mq.CodeSettlementUnknown {
		t.Fatalf("the settlement failed with %v (code %v, ambiguous %v), want an outcome ambiguous by its flag "+
			"alone, which is the case this test is about", err, mq.CodeOf(err), mq.IsAmbiguous(err))
	}
	if stats := src.CreditStats(); stats.Unknown != 1 || stats.Held != 1 {
		t.Fatalf("the window is %+v, want its one slot held by an unknown outcome", stats)
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	_, err = src.Fetch(ctx, make([]mq.DriverDelivery, 1))
	assertCode(t, err, mq.CodeResourceExhausted, "a fetch whose whole window is held by an unknown outcome")
}

// TestCreditWindowResetsOnAReconnection is the other half of the stickiness: a
// delivery whose settlement was ambiguous on a link that no longer EXISTS has
// been returned to the node by the detach, so its outcome is no longer unknown —
// it is a redelivery.
//
// A window that kept the old numbers would issue less than the prefetch on the
// new link and would go on doing so for the client's whole life.
func TestCreditWindowResetsOnAReconnection(t *testing.T) {
	f := open(t, testProfile(), aq.Config{ReceiverSettle: aq.ReceiverSettleSecond})
	src := f.source(mq.SourceConfig{Prefetch: 2})
	rcv, first := deliverAndFetch(t, f, src, "tag-0", "x")
	release := rcv.HoldDispositions()
	defer release()
	assertCode(t, unconfirmedAck(src, &first), mq.CodeSettlementUnknown, "the settlement")
	if got := src.CreditStats(); got.Unknown != 1 {
		t.Fatalf("the window records %d unknown outcome(s), want 1", got.Unknown)
	}

	gen := f.b.Generation()
	f.peer.LastConn().Kill(nil)
	if !aq.AwaitGenerationForTest(f.b, gen, budget) {
		t.Fatal("the generation did not move")
	}
	if !aq.AwaitReconnectForTest(f.b, 1, budget) {
		t.Fatal("the dial loop did not re-establish the connection")
	}
	stats := src.CreditStats()
	if stats.Unknown != 0 || stats.Held != 0 || stats.Issued != 0 {
		t.Fatalf("the window is %+v after a reconnection, want every number reset: the credit the peer was holding "+
			"died with the link, and a delivery returned to the node by the detach is a redelivery rather than an "+
			"unknown outcome", stats)
	}
	// And the new link gets the whole prefetch.
	_, fresh := deliverAndFetch(t, f, src, "tag-1", "y")
	newRcv := f.receiver(budget)
	if got := newRcv.Granted(); int(got) != 2 {
		t.Fatalf("the new link was issued %d credit, want the whole prefetch of 2", got)
	}
	if err := src.Settler().Ack(context.Background(), &fresh); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

// TestAGiveBackIssuesItsCreditToAWaitingFetch settles a delivery while a fetch
// waits on the link, which is what a consumer with nothing else to do does.
//
// The credit went out with the next fetch only. RabbitMQ 4.3 waits for new credit
// after a give-back that came later than its consumer timeout, so that fetch waited
// for good. A consumer that has stopped fetching is to give back what it holds, and
// must not be sent more for it.
func TestAGiveBackIssuesItsCreditToAWaitingFetch(t *testing.T) {
	nack := func(set mq.Settler, d *mq.DriverDelivery) error {
		return set.Nack(context.Background(), d, mq.NackOptions{})
	}
	ack := func(set mq.Settler, d *mq.DriverDelivery) error { return set.Ack(context.Background(), d) }
	for _, tc := range []struct {
		name   string
		lease  time.Duration
		waits  bool
		settle func(mq.Settler, *mq.DriverDelivery) error
		credit uint32
	}{
		{"a give-back", time.Minute, true, nack, 2},
		{"a give-back while no fetch waits", time.Minute, false, nack, 1},
		{"a give-back to a broker without a lease", 0, true, nack, 1},
		{"an acknowledgement", time.Minute, true, ack, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := testProfile()
				p.DeliveryLease = tc.lease
				f := open(t, p, aq.Config{})
				src := f.source(mq.SourceConfig{Prefetch: 2})
				rcv, d := deliverAndFetch(t, f, src, "tag-0", "x")
				fetch := func(ctx context.Context) {
					_, _ = src.Fetch(ctx, make([]mq.DriverDelivery, 1))
				}
				waiting, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.waits {
					go fetch(waiting)
					synctest.Wait()
				}
				if err := tc.settle(src.Settler(), &d); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if got := rcv.Credit(); got != tc.credit {
					t.Errorf("the peer has %d credit once the delivery is settled, want %d", got, tc.credit)
				}
				cancel()
				synctest.Wait()
				next, end := context.WithCancel(t.Context())
				defer end()
				go fetch(next)
				synctest.Wait()
				if got, stats := rcv.Credit(), src.CreditStats(); got != 2 || stats.Issued != 2 || stats.Held != 0 {
					t.Errorf("the peer has %d credit in the next fetch and the window is %+v, want the prefetch of 2", got, stats)
				}
			})
		})
	}
}

// TestAFailedMoveIssuesItsCreditToAWaitingFetch is the same for a delivery that
// the driver gives back itself, because it could neither be decoded nor be moved to
// the back of its queue. It may have lain in the prefetch for longer than the
// broker's timeout.
//
// One that has been moved before waits beside the window first, where its slot has
// its credit already. It brings one more once it has gone back, unless the broker
// has no such timeout. One that does not go back, because it was moved or refused
// for good, brings none.
func TestAFailedMoveIssuesItsCreditToAWaitingFetch(t *testing.T) {
	full := &amqp.StateRejected{}
	forbidden := &amqp.StateRejected{Error: &amqp.Error{Condition: amqp.ErrCondUnauthorizedAccess}}
	for _, tc := range []struct {
		name   string
		answer amqp.DeliveryState // to the copy
		moves  any
		past   bool // another one has gone back after a wait, with a credit of its own
		lease  time.Duration
		at     uint32 // the peer's credit when the delivery is settled
		credit uint32 // and after it
	}{
		{"in its slot", full, nil, false, time.Minute, 1, 2},
		{"in its slot with the window past the prefetch", full, nil, true, time.Minute, 2, 3},
		{"after a wait beside the window", full, int64(1), false, time.Minute, 2, 3},
		{"after a wait on a broker without a lease", full, int64(1), false, 0, 2, 2},
		{"refused for good after a wait", forbidden, int64(1), false, time.Minute, 2, 2},
		{"moved after a wait", &amqp.StateAccepted{}, int64(1), false, time.Minute, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := testProfile()
				p.Undecodable, p.DeliveryLease = aq.UndecodableToBack, tc.lease
				f := open(t, p, aq.Config{})
				f.peer.PlanSends(client.SendPlan{State: tc.answer})
				src := f.source(mq.SourceConfig{Prefetch: 2})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				go func() { _, _ = src.Fetch(ctx, make([]mq.DriverDelivery, 1)) }()
				synctest.Wait()
				rcv := f.receiver(budget)
				if tc.past {
					f.peer.RefuseAttach("topic::sub", &amqp.Error{Condition: amqp.ErrCondResourceLimitExceeded})
					rcv.Deliver(movedBefore("tag-1", nil))
					time.Sleep(tc.lease / 2)
					synctest.Wait()
					f.peer.AllowAttach("topic::sub")
				}
				rcv.Deliver(movedBefore("tag-0", tc.moves))
				time.Sleep(time.Second)
				synctest.Wait()
				want := client.OutcomeModified
				if _, moved := tc.answer.(*amqp.StateAccepted); moved {
					want = client.OutcomeAccepted
				}
				ds := rcv.Dispositions()
				if len(ds) == 0 || ds[len(ds)-1].Tag != "tag-0" || ds[len(ds)-1].Disposition.Outcome != want {
					t.Fatalf("the source settled %+v, want tag-0 last and as %v", ds, want)
				}
				if at, got := ds[len(ds)-1].Credit, rcv.Credit(); at != tc.at || got != tc.credit {
					t.Errorf("the peer has %d credit when the delivery is settled and %d after it, want %d and %d", at, got, tc.at, tc.credit)
				}
			})
		})
	}
}

// TestFailedMovesOweTheNextFetchOneCredit has two moves fail while the caller works on
// a message and no fetch waits. A credit for each brought messages that lay behind
// that work, while another consumer could have had them.
func TestFailedMovesOweTheNextFetchOneCredit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testProfile()
		p.Undecodable, p.DeliveryLease = aq.UndecodableToBack, time.Minute
		f := open(t, p, aq.Config{})
		full := client.SendPlan{State: &amqp.StateRejected{}}
		f.peer.PlanSends(full, full)
		src := f.source(mq.SourceConfig{Prefetch: 2})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		fetch := func() { _, _ = src.Fetch(ctx, make([]mq.DriverDelivery, 1)) }
		go fetch()
		synctest.Wait()
		rcv := f.receiver(budget)
		for _, m := range []*amqp.Message{movedBefore("bad-0", int64(1)), movedBefore("bad-1", int64(1)), message("good", "x")} {
			rcv.Deliver(m)
			synctest.Wait() // the fetch tops the window up before the next one
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if ds := rcv.Dispositions(); len(ds) != 2 {
			t.Fatalf("the source settled %+v, want the two that could not be moved", ds)
		}
		if got := rcv.Credit(); got != 1 {
			t.Errorf("the peer has %d credit while no fetch waits, want 1 beside the message in hand", got)
		}
		go fetch()
		synctest.Wait()
		if got := rcv.Credit(); got != 2 {
			t.Errorf("the peer has %d credit in the next fetch, want one more for the two of them", got)
		}
	})
}

// TestAFetchThatWaitsForRoomGetsNoCreditForFailedMoves has the next fetch begin while
// the caller holds all that the prefetch allows. That fetch takes nothing before the
// caller has settled, so what a credit brought would lie behind the caller's work.
func TestAFetchThatWaitsForRoomGetsNoCreditForFailedMoves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testProfile()
		p.Undecodable, p.DeliveryLease = aq.UndecodableToBack, time.Minute
		f := open(t, p, aq.Config{})
		full := client.SendPlan{State: &amqp.StateRejected{}}
		f.peer.PlanSends(full, full)
		src := f.source(mq.SourceConfig{Prefetch: 1})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		held := make([]mq.DriverDelivery, 1)
		go func() { _, _ = src.Fetch(ctx, held) }()
		synctest.Wait()
		rcv := f.receiver(budget)
		for _, m := range []*amqp.Message{movedBefore("bad-0", int64(1)), movedBefore("bad-1", int64(1)), message("good", "x")} {
			rcv.Deliver(m)
			synctest.Wait()
		}
		go func() { _, _ = src.Fetch(ctx, make([]mq.DriverDelivery, 1)) }()
		time.Sleep(time.Second)
		synctest.Wait()
		if ds := rcv.Dispositions(); len(ds) != 2 {
			t.Fatalf("the source settled %+v, want the two that could not be moved", ds)
		}
		if got := rcv.Credit(); got != 0 {
			t.Errorf("the peer has %d credit while the caller holds the one message it may, want 0", got)
		}
		if err := src.Settler().Ack(ctx, &held[0]); err != nil {
			t.Fatalf("Ack: %v", err)
		}
		synctest.Wait()
		if got := rcv.Credit(); got != 1 {
			t.Errorf("the peer has %d credit once the fetch has room, want 1", got)
		}
	})
}

// TestAMoveThatFailsDuringATopUpIssuesItsCredit has a move fail between the credit a
// fetch books and its wait on the link. No later top-up of that fetch brings what the
// move is owed, so the fetch has to count as under way before it books.
func TestAMoveThatFailsDuringATopUpIssuesItsCredit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := testProfile()
		p.Undecodable, p.DeliveryLease = aq.UndecodableToBack, time.Minute
		f := open(t, p, aq.Config{})
		f.peer.PlanSends(client.SendPlan{State: &amqp.StateRejected{}})
		src := f.source(mq.SourceConfig{Prefetch: 1})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _, _ = src.Fetch(ctx, make([]mq.DriverDelivery, 1)) }()
		synctest.Wait()
		rcv := f.receiver(budget)
		release := rcv.HoldCredits()
		defer release()
		rcv.Deliver(movedBefore("bad", int64(1)))
		time.Sleep(time.Second)
		synctest.Wait()
		if ds, got := rcv.Dispositions(), rcv.Credit(); len(ds) != 1 || got != 0 {
			t.Fatalf("the source settled %+v and the peer has %d credit during the top-up, want the one that could not be moved and 0", ds, got)
		}
		release()
		synctest.Wait()
		if got := rcv.Credit(); got != 2 {
			t.Errorf("the peer has %d credit while the fetch waits, want its own and the failed move's", got)
		}
	})
}

// unconfirmedAck acknowledges d on a link whose dispositions are held, so the
// confirmation `second` waits for never arrives and the outcome is unknown.
func unconfirmedAck(src *aq.Source, d *mq.DriverDelivery) error {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	return src.Settler().Ack(ctx, d)
}

// TestCreditFetchWaitsOnDeterministicTime is the parked-fetch wait under
// testing/synctest, where the bubble's clock makes "it really did block" an
// assertion rather than a sleep.
//
// synctest is what the specification asks for wherever time matters: the bubble advances
// time only when every goroutine in it is blocked, so a fetch that returned
// early would show up as a bubble that never became idle.
func TestCreditFetchWaitsOnDeterministicTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := open(t, testProfile(), aq.Config{})
		src := f.source(mq.SourceConfig{Prefetch: 1})
		set := src.Settler()
		_, held := deliverAndFetch(t, f, src, "tag-0", "x")

		type result struct {
			n   int
			err error
		}
		parked := make(chan result, 1)
		go func() {
			dst := make([]mq.DriverDelivery, 1)
			n, err := src.Fetch(context.Background(), dst)
			parked <- result{n, err}
		}()
		// Every goroutine in the bubble is now blocked, which is what
		// synctest.Wait waits for — and a fetch that had returned would have
		// sent on the channel instead.
		synctest.Wait()
		select {
		case r := <-parked:
			t.Fatalf("the Fetch returned (%d, %v) with the whole window held", r.n, r.err)
		default:
		}
		// One settlement, and the delivery the peer was holding back arrives.
		f.receiver(budget).Deliver(message("tag-1", "y"))
		if err := set.Ack(context.Background(), &held); err != nil {
			t.Fatalf("Ack: %v", err)
		}
		synctest.Wait()
		select {
		case r := <-parked:
			if r.err != nil || r.n != 1 {
				t.Fatalf("the woken Fetch returned (%d, %v)", r.n, r.err)
			}
		default:
			t.Fatal("a settlement did not wake the parked Fetch")
		}
	})
}

package amqp10_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	aq "github.com/iqhive/iqmq/drivers/amqp10"
	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
)

// TestSettlerSurfaces is the compile-time claim as a run-time check. Both
// absences are the protocol's or the library's rather than this driver's taste,
// and claiming either would be worse than not having it: the core asserts them
// once, when the source is opened, and records the answer in the capability
// table.
func TestSettlerSurfaces(t *testing.T) {
	f := open(t, testProfile(), aq.Config{})
	set := f.source(mq.SourceConfig{Prefetch: 2}).Settler()
	if _, ok := set.(mq.BatchSettler); ok {
		t.Error("the settler claims mq.BatchSettler; go-amqp's range disposition is unexported, so a batch here " +
			"would be a loop and FeatureBatchSettle would advertise a round trip it does not save")
	}
	if _, ok := set.(mq.DeadlineExtender); ok {
		t.Error("the settler claims mq.DeadlineExtender; AMQP 1.0 grants no lease, so there is no deadline to extend")
	}
}

// TestSettlerVerbsBecomeTheRightOutcomes is the table over AMQP 1.0's four
// terminal outcomes, and none of the four is the others.
func TestSettlerVerbsBecomeTheRightOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		settle  func(context.Context, mq.Settler, *mq.DriverDelivery) error
		outcome client.Outcome
		check   func(*testing.T, client.Disposition)
	}{
		{
			name: "Ack",
			settle: func(ctx context.Context, s mq.Settler, d *mq.DriverDelivery) error {
				return s.Ack(ctx, d)
			},
			outcome: client.OutcomeAccepted,
		},
		{
			name: "Nack(requeue)",
			settle: func(ctx context.Context, s mq.Settler, d *mq.DriverDelivery) error {
				return s.Nack(ctx, d, mq.NackOptions{Action: mq.NackActionRequeue})
			},
			// `modified{delivery-failed}` and NOT `released`: a caller that
			// nacks has tried and failed, so Attempt has to rise or
			// MaxAttempts is compared against a number that never moves and a
			// poison message is retried for ever. `released` is what the
			// DRIVER gives back — the close path's own release, which is a
			// different function for exactly this reason.
			outcome: client.OutcomeModified,
			check: func(t *testing.T, d client.Disposition) {
				if !d.DeliveryFailed {
					t.Error("a requeue did not count the attempt: the redelivery would arrive with the same " +
						"delivery-count, so the message contract's MaxAttempts would never fire and a poison " +
						"message would be retried for ever")
				}
				if len(d.Annotations) != 0 {
					t.Errorf("a plain requeue carries %d annotation(s); the delay's annotation belongs to a "+
						"DELAYED requeue and a broker reading one here would hold the message back", len(d.Annotations))
				}
			},
		},
		{
			name: "Nack(requeue) with a delay",
			settle: func(ctx context.Context, s mq.Settler, d *mq.DriverDelivery) error {
				return s.Nack(ctx, d, mq.NackOptions{Action: mq.NackActionRequeue, Delay: 90 * time.Second})
			},
			outcome: client.OutcomeModified,
			check: func(t *testing.T, d client.Disposition) {
				if !d.DeliveryFailed {
					t.Error("a delayed requeue did not count the attempt, although the profile asked it to")
				}
				got, ok := d.Annotations["x-opt-redelivery-delay"].(int64)
				if !ok || got != 90_000 {
					t.Errorf("the delay reached the `modified` outcome as %v, want 90000 milliseconds under the "+
						"profile's own annotation", d.Annotations)
				}
			},
		},
		{
			name: "Nack(drop)",
			settle: func(ctx context.Context, s mq.Settler, d *mq.DriverDelivery) error {
				return s.Nack(ctx, d, mq.NackOptions{Action: mq.NackActionDrop, Reason: "poison"})
			},
			outcome: client.OutcomeRejected,
			check: func(t *testing.T, d client.Disposition) {
				if d.Error == nil {
					t.Fatal("the rejection carries no condition, so a broker's dead-letter queue records no reason")
				}
				if !contains(d.Error.Description, "poison") {
					t.Errorf("the rejection's description is %q, which does not carry the caller's reason",
						d.Error.Description)
				}
			},
		},
		{
			name: "Nack(deadletter)",
			settle: func(ctx context.Context, s mq.Settler, d *mq.DriverDelivery) error {
				return s.Nack(ctx, d, mq.NackOptions{Action: mq.NackActionDeadLetter})
			},
			outcome: client.OutcomeRejected,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := open(t, testProfile(), aq.Config{})
			src := f.source(mq.SourceConfig{Prefetch: 2})
			rcv, d := deliverAndFetch(t, f, src, "tag-1", "x")
			if err := tc.settle(context.Background(), src.Settler(), &d); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			disps := rcv.Dispositions()
			if len(disps) != 1 {
				t.Fatalf("the peer received %d disposition(s), want 1", len(disps))
			}
			if got := disps[0].Disposition.Outcome; got != tc.outcome {
				t.Fatalf("%s became the `%v` outcome, want `%v`", tc.name, got, tc.outcome)
			}
			if tc.check != nil {
				tc.check(t, disps[0].Disposition)
			}
		})
	}
}

// TestADelayedNackPastTheProfilesCeilingIsHeldByRun is a handler that asks
// for a redelivery further off than Profile.NackDelay.Max allows.
//
// The settler refused that delay as an invalid argument, where the SPI asks a
// driver that cannot honour a delayed requeue for ErrUnsupported. The runner
// read the refusal as a failed settlement, offered it twice more and abandoned
// the delivery, so nothing reached the broker and the message waited for the
// link to end. On ErrUnsupported the runner then requeued it at once, so the
// handler ran again straight away; from root v1.1.3 it holds the delivery for
// the delay instead, and requeues it with a plain `modified` when it stops.
func TestADelayedNackPastTheProfilesCeilingIsHeldByRun(t *testing.T) {
	if have, before := rootModuleBefore(t, "v1.1.3"); before {
		t.Skipf("root module %s requeues a delay the driver refuses at once; from v1.1.3 Run holds it", have)
	}
	f := open(t, testProfile(), aq.Config{})
	cons, err := mq.NewClient(f.b).Consumer(context.Background(), mq.ConsumerConfig{Topic: "topic", Subscription: "sub"})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ran := make(chan error, 1)
	var runErr error
	stop := sync.OnceFunc(func() {
		cancel()
		runErr = <-ran
	})
	t.Cleanup(func() {
		stop()
		_ = cons.Close()
	})
	handled := make(chan struct{}, 4)
	go func() {
		ran <- cons.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			handled <- struct{}{}
			return mq.RetryAfter(errors.New("not yet"), 2*time.Hour)
		}))
	}()
	rcv := f.receiver(5 * time.Second)
	rcv.Deliver(message("tag-1", "x"))
	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("the handler never saw the message")
	}
	// Held: nothing reaches the peer while the runner waits out the delay.
	time.Sleep(200 * time.Millisecond)
	if n := len(rcv.Dispositions()); n != 0 {
		t.Fatalf("%d dispositions reached the peer while the runner held the delivery: %+v", n, rcv.Dispositions())
	}
	stop()
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		t.Errorf("Run: %v", runErr)
	}
	waitFor(t, 5*time.Second, "the held delivery's requeue as the runner stopped", func() bool { return len(rcv.Dispositions()) > 0 })
	d := rcv.Dispositions()[0].Disposition
	if d.Outcome != client.OutcomeModified || d.Annotations["x-opt-redelivery-delay"] != nil {
		t.Fatalf("the runner settled the message with %+v, want an immediate requeue (`modified` with no "+
			"redelivery delay)", d)
	}
}

// TestSettlerRefusesWhatItCannotDoAndSettlesNothing is the rule outright: "a
// driver that cannot honour the action asked for returns ErrUnsupported and
// settles nothing", so the delivery is still settleable and the message is not
// lost.
//
// The second half is the one a driver gets wrong. A driver that had already
// moved the slot to settling would leave the delivery unsettleable for ever, so
// the check is that the SAME delivery can still be acknowledged afterwards.
func TestSettlerRefusesWhatItCannotDoAndSettlesNothing(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile func() aq.Profile
		opts    mq.NackOptions
	}{
		{
			name: "a delayed requeue on a profile that cannot hold one back",
			profile: func() aq.Profile {
				p := testProfile()
				p.NackDelay = aq.NackDelayRule{}
				return p
			},
			opts: mq.NackOptions{Action: mq.NackActionRequeue, Delay: time.Minute},
		},
		{
			name:    "a delay beyond the profile's ceiling",
			profile: testProfile,
			opts:    mq.NackOptions{Action: mq.NackActionRequeue, Delay: 2 * time.Hour},
		},
		{
			name: "a dead-letter route on a profile that has none",
			profile: func() aq.Profile {
				p := testProfile()
				p.Capabilities = func(aq.Facts) []aq.Claim { return []aq.Claim{aq.Withdraw(mq.FeatureDeadLetter)} }
				return p
			},
			opts: mq.NackOptions{Action: mq.NackActionDeadLetter},
		},
		{
			name:    "an action outside the enumeration",
			profile: testProfile,
			opts:    mq.NackOptions{Action: mq.NackAction(99)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := open(t, tc.profile(), aq.Config{})
			src := f.source(mq.SourceConfig{Prefetch: 2})
			rcv, d := deliverAndFetch(t, f, src, "tag-1", "x")
			err := src.Settler().Nack(context.Background(), &d, tc.opts)
			if err == nil {
				t.Fatalf("%s was accepted", tc.name)
			}
			if len(rcv.Dispositions()) != 0 {
				t.Fatalf("%s settled something at the peer; the specification says a driver that cannot honour the action "+
					"settles NOTHING", tc.name)
			}
			// And the delivery really is still settleable, which is the half a
			// driver that had already taken the slot would have broken.
			if aerr := src.Settler().Ack(context.Background(), &d); aerr != nil {
				t.Fatalf("the delivery could no longer be acknowledged after the refusal: %v; a refusal that took "+
					"the slot leaves the delivery unsettleable for ever", aerr)
			}
		})
	}
}

// TestSettlerSecondSettlementIsRefused is the exactly-once rule at the
// driver's own layer: "a second terminal action after success returns
// ErrAlreadySettled (not silently ignored — catches bugs)".
func TestSettlerSecondSettlementIsRefused(t *testing.T) {
	f := open(t, testProfile(), aq.Config{})
	src := f.source(mq.SourceConfig{Prefetch: 2})
	rcv, d := deliverAndFetch(t, f, src, "tag-1", "x")
	if err := src.Settler().Ack(context.Background(), &d); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	err := src.Settler().Ack(context.Background(), &d)
	if !errors.Is(err, mq.ErrLeaseLost) && !errors.Is(err, mq.ErrAlreadySettled) {
		t.Fatalf("a second Ack = %v, want ErrAlreadySettled or ErrLeaseLost; the specification forbids ignoring it silently", err)
	}
	if got := len(rcv.Dispositions()); got != 1 {
		t.Fatalf("the peer received %d dispositions for one delivery", got)
	}
}

// TestSettlerFailureLeavesTheDeliverySettleable is the settlement state machine
// a DEFINITE settlement rejection returns the delivery to active, and
// the caller may try again.
func TestSettlerFailureLeavesTheDeliverySettleable(t *testing.T) {
	f := open(t, testProfile(), aq.Config{ReceiverSettle: aq.ReceiverSettleSecond})
	src := f.source(mq.SourceConfig{Prefetch: 2})
	rcv, d := deliverAndFetch(t, f, src, "tag-1", "x")

	// A disposition the peer answers with a condition of its own on a link
	// that stays attached, which is a definite answer rather than an unknown
	// one. A detach is not: its condition says why the link went (see
	// TestAConditionalDetachWithAFullWindowReattachesTheSource).
	rcv.RefuseDispositions(&amqp.Error{Condition: amqp.ErrCondNotFound})
	err := src.Settler().Ack(context.Background(), &d)
	if err == nil {
		t.Fatal("the settlement succeeded although the peer refused it")
	}
	assertCode(t, err, mq.CodeNotFound, "a disposition the peer refused with a condition")
	// A definite refusal leaves the delivery settleable, so a retry is
	// possible: refused the same way while the peer still refuses it, and
	// settled once it does not.
	again := src.Settler().Ack(context.Background(), &d)
	assertCode(t, again, mq.CodeNotFound, "the retried settlement while the peer still refuses it")
	rcv.RefuseDispositions(nil)
	if err := src.Settler().Ack(context.Background(), &d); err != nil {
		t.Fatalf("the settlement after the peer stopped refusing it: %v", err)
	}
}

// TestSettlerUnknownOutcomeIsSticky is the stickiness: a delivery whose
// settlement outcome nobody knows is never settled again, because a second
// disposition under a token whose fate nobody knows is how an unknown
// settlement becomes a successful one by accident.
//
// The unknown here comes from a link that closed under the disposition, and
// the link takes the slot with it. The source drops the link when the
// settlement hears it went, so a source whose every slot was held does not wait
// for ever on a link nothing would replace.
func TestSettlerUnknownOutcomeIsSticky(t *testing.T) {
	f := open(t, testProfile(), aq.Config{ReceiverSettle: aq.ReceiverSettleSecond})
	src := f.source(mq.SourceConfig{Prefetch: 4})
	rcv, d := deliverAndFetch(t, f, src, "tag-1", "x")

	// A link that simply closed, with no condition: under `second` the peer
	// confirms a settlement, so a failure may be a settlement it took and a
	// confirmation nobody heard.
	rcv.Detach(&amqp.LinkError{})
	err := src.Settler().Ack(context.Background(), &d)
	assertCode(t, err, mq.CodeSettlementUnknown, "a settlement whose confirmation never arrived")
	if !mq.IsAmbiguous(err) {
		t.Fatalf("the unknown settlement is not reported as ambiguous: %v", err)
	}
	// A second attempt is refused rather than retried, which is what "nothing
	// later turns it into a success" means. The slot went back with the link,
	// which returned the delivery to the node, so the token names a slot this
	// source no longer holds: ErrLeaseLost, and nothing is written.
	if again := src.Settler().Ack(context.Background(), &d); !errors.Is(again, mq.ErrLeaseLost) {
		t.Fatalf("a second settlement of an unknown delivery whose link went = %v, want ErrLeaseLost", again)
	}
	if n := len(rcv.Dispositions()); n != 0 {
		t.Fatalf("the peer received %d disposition(s) on a link that was detached", n)
	}
	// The window keeps no unknown outcome for a link that is gone: the next
	// link starts with the whole prefetch, as credit.go's reset says. On a
	// link that lives, the unknown slot is held for ever, which is
	// TestSettlerUnconfirmedSettlementIsUnknown.
	if stats := src.CreditStats(); stats.Unknown != 0 || stats.Held != 0 {
		t.Fatalf("the credit window is %+v after the delivery's link went, want nothing held and no unknown "+
			"outcome", stats)
	}
}

// TestSettlerUnconfirmedSettlementIsUnknown is the same stickiness reached by
// a deadline rather than a closed link: under `second` the disposition is
// written and the call waits for the peer's confirmation, so a context that
// expires in that wait leaves a settlement the peer may have taken. Mapped as
// a plain deadline it put the delivery back to active, and the retry wrote a
// second disposition for a delivery that may already be settled.
func TestSettlerUnconfirmedSettlementIsUnknown(t *testing.T) {
	f := open(t, testProfile(), aq.Config{ReceiverSettle: aq.ReceiverSettleSecond})
	src := f.source(mq.SourceConfig{Prefetch: 4})
	rcv, d := deliverAndFetch(t, f, src, "tag-1", "x")

	release := rcv.HoldDispositions()
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := src.Settler().Ack(ctx, &d)
	assertCode(t, err, mq.CodeSettlementUnknown, "a settlement whose confirmation did not arrive in time")
	if !mq.IsAmbiguous(err) {
		t.Fatalf("the unconfirmed settlement is not reported as ambiguous: %v", err)
	}
	if stats := src.CreditStats(); stats.Unknown != 1 || stats.Held != 1 {
		t.Fatalf("the credit window is %+v, want the unconfirmed delivery held as one unknown outcome", stats)
	}
	release()
	if again := src.Settler().Ack(context.Background(), &d); !errors.Is(again, mq.ErrSettlementUnknown) {
		t.Fatalf("a second settlement of an unconfirmed delivery = %v, want ErrSettlementUnknown", again)
	}
	if n := len(rcv.Dispositions()); n != 1 {
		t.Fatalf("the peer received %d disposition(s), want the one whose confirmation went unheard", n)
	}
}

// TestSettlerFirstModeContextThatEndsBeforeTheWriteIsDefinite is an Ack under
// ReceiverSettleFirst whose context ends while its disposition frame waits for
// the connection writer.
//
// Under `first` go-amqp v1.7.0 returns the context's error only when its
// connection writer found the context done BEFORE it wrote the frame: a write
// that starts and fails kills the connection and comes back as a
// *amqp.ConnError, and there is no confirmation to wait for. So the
// disposition never left and the delivery is still unsettled on a live link.
// It was reported ambiguous all the same: the slot was kept as an unknown
// outcome for good, every later settlement answered ErrSettlementUnknown, and
// with Prefetch 1 the source reported CodeResourceExhausted for ever while the
// message sat on the link, never redelivered.
func TestSettlerFirstModeContextThatEndsBeforeTheWriteIsDefinite(t *testing.T) {
	f := open(t, testProfile(), aq.Config{ReceiverSettle: aq.ReceiverSettleFirst})
	src := f.source(mq.SourceConfig{Prefetch: 1})
	rcv, d := deliverAndFetch(t, f, src, "tag-1", "x")

	release := rcv.HoldDispositions()
	err := unconfirmedAck(src, &d)
	release()
	if err == nil || mq.IsAmbiguous(err) || mq.CodeOf(err) != mq.CodeDeadlineExceeded {
		t.Fatalf("an Ack whose context ended before its frame was written = %v (code %v, ambiguous %v), want a "+
			"definite DeadlineExceeded", err, mq.CodeOf(err), mq.IsAmbiguous(err))
	}
	if stats := src.CreditStats(); stats.Unknown != 0 {
		t.Fatalf("the credit window is %+v, want no unknown outcome for a disposition that never left", stats)
	}
	if again := src.Settler().Ack(context.Background(), &d); again != nil {
		t.Fatalf("the retry of an Ack that was never written = %v (code %v), want nil", again, mq.CodeOf(again))
	}
	if n := len(rcv.Dispositions()); n != 1 {
		t.Fatalf("the peer received %d disposition(s), want the retry's alone", n)
	}
	if stats := src.CreditStats(); stats.Held != 0 || stats.Unknown != 0 {
		t.Fatalf("the credit window is %+v after the retry settled the delivery, want its slot free", stats)
	}
}

// TestSettlerExpiredContextSettlesNothing is the other side of that line: a
// context that has already expired writes no disposition, so the outcome is
// definite and the delivery stays settleable.
func TestSettlerExpiredContextSettlesNothing(t *testing.T) {
	f := open(t, testProfile(), aq.Config{ReceiverSettle: aq.ReceiverSettleSecond})
	src := f.source(mq.SourceConfig{Prefetch: 4})
	rcv, d := deliverAndFetch(t, f, src, "tag-1", "x")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := src.Settler().Ack(ctx, &d); mq.CodeOf(err) == mq.CodeSettlementUnknown || err == nil {
		t.Fatalf("Ack under an expired context = %v, want a definite failure", err)
	}
	if err := src.Settler().Ack(context.Background(), &d); err != nil {
		t.Fatalf("Ack after the expired attempt: %v", err)
	}
	if n := len(rcv.Dispositions()); n != 1 {
		t.Fatalf("the peer received %d disposition(s), want 1", n)
	}
}

// TestSettlerDeadLetterRouteOrdersThePublicationFirst is the rule: "a failed
// or ambiguous dead-letter publish never acknowledges the original".
//
// The order is the contract. A rejection that ran first would destroy or
// dead-letter the message before its copy was durable, so a failure in between
// would lose it outright.
func TestSettlerDeadLetterRouteOrdersThePublicationFirst(t *testing.T) {
	p := testProfile()
	p.DeadLetterAddress = func(topic, sub string) (string, error) { return "DLQ." + topic, nil }

	t.Run("the publication succeeds, then the rejection", func(t *testing.T) {
		f := open(t, p, aq.Config{})
		src := f.source(mq.SourceConfig{Prefetch: 2})
		rcv, d := deliverAndFetch(t, f, src, "tag-1", "poison")
		if err := src.Settler().Nack(context.Background(), &d,
			mq.NackOptions{Action: mq.NackActionDeadLetter, Reason: "unparseable"}); err != nil {
			t.Fatalf("Reject: %v", err)
		}
		// The copy reached the profile's address.
		var dlq *client.FakeSender
		for _, s := range f.peer.LastConn().Senders() {
			if s.Address() == "DLQ.topic" {
				dlq = s
			}
		}
		if dlq == nil {
			t.Fatal("no sending link attached to the profile's dead-letter address")
		}
		sent := dlq.Sent()
		if len(sent) != 1 {
			t.Fatalf("the dead-letter address received %d message(s), want 1", len(sent))
		}
		if got := string(sent[0].Data[0]); got != "poison" {
			t.Fatalf("the dead-lettered copy carries %q", got)
		}
		if got, ok := sent[0].Annotations[aq.AnnotationDeadLetterReason].(string); !ok || got != "unparseable" {
			t.Fatalf("the copy's reason annotation is %v; a dead-letter destination with no reason in it is a queue "+
				"somebody has to guess about", sent[0].Annotations[aq.AnnotationDeadLetterReason])
		}
		if _, ok := sent[0].Annotations[aq.AnnotationDeadLetterAttempt]; !ok {
			t.Fatalf("the copy carries no attempt annotation: %v", sent[0].Annotations)
		}
		// And only then was the original rejected.
		disps := rcv.Dispositions()
		if len(disps) != 1 || disps[0].Disposition.Outcome != client.OutcomeRejected {
			t.Fatalf("the original was settled with %+v, want one `rejected`", disps)
		}
	})

	t.Run("the publication fails, so nothing is settled", func(t *testing.T) {
		peer := newPeer()
		peer.RefuseAttach("DLQ.topic", &amqp.LinkError{RemoteErr: &amqp.Error{Condition: amqp.ErrCondNotFound}})
		f := openWith(t, p, aq.Config{}, peer)
		src := f.source(mq.SourceConfig{Prefetch: 2})
		rcv, d := deliverAndFetch(t, f, src, "tag-1", "must-not-vanish")
		err := src.Settler().Nack(context.Background(), &d, mq.NackOptions{Action: mq.NackActionDeadLetter})
		if err == nil {
			t.Fatal("the settlement succeeded while the dead-letter publication was refused: the message has been " +
				"rejected on the source address and written nowhere ")
		}
		if len(rcv.Dispositions()) != 0 {
			t.Fatalf("the original was settled although the copy was never written: %+v", rcv.Dispositions())
		}
		// The delivery is still settleable, which is the whole point: a
		// definite refusal leaves it so.
		if aerr := src.Settler().Ack(context.Background(), &d); aerr != nil {
			t.Fatalf("the delivery could no longer be settled: %v", aerr)
		}
	})

	t.Run("the publication is not accepted, so nothing is settled", func(t *testing.T) {
		peer := newPeer()
		peer.PlanSends(client.SendPlan{State: &amqp.StateRejected{
			Error: &amqp.Error{Condition: amqp.ErrCondResourceLimitExceeded},
		}})
		f := openWith(t, p, aq.Config{}, peer)
		src := f.source(mq.SourceConfig{Prefetch: 2})
		rcv, d := deliverAndFetch(t, f, src, "tag-1", "must-not-vanish")
		err := src.Settler().Nack(context.Background(), &d, mq.NackOptions{Action: mq.NackActionDeadLetter})
		if err == nil {
			t.Fatal("the settlement succeeded while the peer refused the dead-letter copy")
		}
		assertCode(t, err, mq.CodeResourceExhausted, "a dead-letter copy the peer refused")
		if len(rcv.Dispositions()) != 0 {
			t.Fatalf("the original was settled although the copy was refused: %+v", rcv.Dispositions())
		}
	})
}

// TestSettlerDeadLetterLinkFailureKeepsTheDeliverySettleable is a dead-letter
// link that died after it was attached. The original was never settled with the
// broker, so the failure must be a definite, retryable refusal — not a lost
// lease or an unknown outcome, either of which strands the delivery and its
// credit slot — and the dead link must not be reused by the next attempt.
// TestSettlerDeadLetterLinkAsksForThePublishersNodeKind is the dead-letter
// copy on Artemis under queue addressing: the activemq driver puts the
// `queue` capability in Publisher.TargetCapabilities, and a dead-letter link
// that did not ask for it too had its copy routed multicast on an
// auto-created address, with no queue behind it, while the original was
// rejected as if the copy had landed.
func TestSettlerDeadLetterLinkAsksForThePublishersNodeKind(t *testing.T) {
	p := testProfile()
	p.DeadLetterAddress = func(topic, sub string) (string, error) { return "DLQ." + topic, nil }
	cfg := aq.Config{Publisher: aq.PublisherOptions{TargetCapabilities: []string{"queue"}}}
	f := open(t, p, cfg)
	src := f.source(mq.SourceConfig{Prefetch: 2})
	_, d := deliverAndFetch(t, f, src, "tag-1", "poison")
	if err := src.Settler().Nack(context.Background(), &d, mq.NackOptions{Action: mq.NackActionDeadLetter}); err != nil {
		t.Fatalf("Reject: %v", err)
	}
	var dlq *client.FakeSender
	for _, s := range f.peer.LastConn().Senders() {
		if s.Address() == "DLQ.topic" {
			dlq = s
		}
	}
	if dlq == nil {
		t.Fatal("no sending link attached to the profile's dead-letter address")
	}
	if got := dlq.TargetCapabilities(); !slices.Equal(got, []string{"queue"}) {
		t.Fatalf("the dead-letter link asked for target capabilities %v, want the publisher's [queue]", got)
	}
}

// TestSettlerDeadLetterCopyDropsTheDedupAndDelayKeys is a delivery that was
// published with a de-duplication key and a delay, dead-lettered.
//
// The copy carried the original's application properties and annotations
// whole, and Artemis delivers both as they were published. So the copy
// published `_AMQ_DUPL_ID` again, and Artemis keeps a de-duplication cache per
// address: two subscriptions dead-lettering one publication to one dead-letter
// address had the second copy accepted and dropped as a duplicate while its
// original was rejected. It published `x-opt-delivery-delay` again too, and
// the copy waited out the original's delay a second time before the
// dead-letter address saw it. Every other property and annotation is the
// message's and stays.
func TestSettlerDeadLetterCopyDropsTheDedupAndDelayKeys(t *testing.T) {
	p := testProfile()
	m := message("tag-1", "poison")
	m.ApplicationProperties = map[string]any{p.Dedup.Key: "order-42", "tenant": "acme"}
	m.Annotations = amqp.Annotations{p.Delay.Key: int64(time.Hour / time.Millisecond), "x-opt-jms-dest": int64(0)}
	cp := deadLetteredCopy(t, p, m)
	if v, ok := cp.ApplicationProperties[p.Dedup.Key]; ok {
		t.Errorf("the copy carries the original's %s %v: a second subscription's copy of the same publication is "+
			"then a duplicate at the dead-letter address, accepted and dropped", p.Dedup.Key, v)
	}
	if v, ok := cp.Annotations[p.Delay.Key]; ok {
		t.Errorf("the copy carries the original's %s %v, so it is delayed again at the dead-letter address",
			p.Delay.Key, v)
	}
	if got := cp.ApplicationProperties["tenant"]; got != "acme" {
		t.Errorf("the copy's application property tenant is %v, want the original's acme", got)
	}
	if _, ok := cp.Annotations["x-opt-jms-dest"]; !ok {
		t.Errorf("the copy lost the annotation x-opt-jms-dest, which is the message's: %v", cp.Annotations)
	}
	if got := m.ApplicationProperties[p.Dedup.Key]; got != "order-42" {
		t.Errorf("building the copy changed the delivery's own %s to %v", p.Dedup.Key, got)
	}
}

// TestANackReasonThatIsNotUTF8IsCleaned: NackOptions.Reason goes on the wire as
// AMQP strings, the rejection's error description and the dead-letter copy's
// AnnotationDeadLetterReason. go-amqp encodes a disposition inside the
// connection's writer, where a string that is not UTF-8 ends the connection:
// against Artemis 2.44.0 a Nack(drop) with such a reason failed LeaseLost, the
// other delivery on the link was lost, and the client reconnected. A copy with
// such an annotation failed to marshal, and the Nack failed on every retry. The
// reason is diagnostics, so the settler cleans it, as the root's dead-letter
// route cleans its own, and every path writes valid UTF-8 the library can
// encode.
func TestANackReasonThatIsNotUTF8IsCleaned(t *testing.T) {
	const reason, cleaned = "bad \xff reason", "bad \uFFFD reason"
	described := func(t *testing.T, e *amqp.Error) {
		t.Helper()
		if e == nil || !utf8.ValidString(e.Description) || !strings.HasSuffix(e.Description, ": "+cleaned) {
			t.Errorf("the rejection's error is %+v, want a valid UTF-8 description ending %q", e, cleaned)
		}
	}
	for _, tc := range []struct {
		name   string
		action mq.NackAction
	}{
		{"Nack(drop)", mq.NackActionDrop},
		{"Nack(deadletter) by the broker's own policy", mq.NackActionDeadLetter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := open(t, testProfile(), aq.Config{})
			src := f.source(mq.SourceConfig{Prefetch: 2})
			rcv, d := deliverAndFetch(t, f, src, "tag-1", "x")
			if err := src.Settler().Nack(context.Background(), &d, mq.NackOptions{Action: tc.action, Reason: reason}); err != nil {
				t.Fatalf("Nack: %v", err)
			}
			disps := rcv.Dispositions()
			if len(disps) != 1 {
				t.Fatalf("the peer received %+v, want one rejection", disps)
			}
			described(t, disps[0].Disposition.Error)
		})
	}
	t.Run("Nack(deadletter) to the profile's address", func(t *testing.T) {
		p := testProfile()
		p.DeadLetterAddress = func(topic, sub string) (string, error) { return "DLQ." + topic, nil }
		f := open(t, p, aq.Config{})
		src := f.source(mq.SourceConfig{Prefetch: 2})
		rcv, d := deliverAndFetch(t, f, src, "tag-1", "x")
		if err := src.Settler().Nack(context.Background(), &d, mq.NackOptions{Action: mq.NackActionDeadLetter, Reason: reason}); err != nil {
			t.Fatalf("Nack: %v", err)
		}
		var sent []*amqp.Message
		for _, s := range f.peer.LastConn().Senders() {
			if s.Address() == "DLQ.topic" {
				sent = append(sent, s.Sent()...)
			}
		}
		if len(sent) != 1 {
			t.Fatalf("the dead-letter address received %d message(s), want 1", len(sent))
		}
		if got := sent[0].Annotations[aq.AnnotationDeadLetterReason]; got != cleaned {
			t.Errorf("the copy's reason annotation is %q, want %q", got, cleaned)
		}
		if _, err := sent[0].MarshalBinary(); err != nil {
			t.Errorf("go-amqp cannot marshal the dead-letter copy: %v", err)
		}
		disps := rcv.Dispositions()
		if len(disps) != 1 {
			t.Fatalf("the peer received %+v, want one rejection after the copy", disps)
		}
		described(t, disps[0].Disposition.Error)
	})
}

// TestALongNackReasonIsCutInTheRejection: a disposition is one frame, and
// go-amqp closes the connection rather than write one larger than the peer
// takes, so a 140 KiB reason on RabbitMQ 4.3.5 lost every delivery the
// connection held. The rejection's description carries 1,024 bytes of the
// reason, cut at a character boundary, and the dead-letter copy, a transfer
// that may span frames, carries all of it.
func TestALongNackReasonIsCutInTheRejection(t *testing.T) {
	const prefix = "iqmq: the consumer refused the delivery: "
	whole := strings.Repeat("x", 1024)
	for _, tc := range []struct{ name, reason, want string }{
		{"the longest that is carried whole", whole, whole},
		{"one byte longer", whole + "x", whole[:1021] + "..."},
		{"longer than a frame", strings.Repeat("x", 140<<10), whole[:1021] + "..."},
		// The cut would fall inside the second two-byte character.
		{"cut inside a character", whole[:1020] + strings.Repeat("\u00e9", 100), whole[:1020] + "..."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testProfile()
			p.DeadLetterAddress = func(topic, _ string) (string, error) { return "DLQ." + topic, nil }
			for _, action := range []mq.NackAction{mq.NackActionDrop, mq.NackActionDeadLetter} {
				f := open(t, p, aq.Config{})
				src := f.source(mq.SourceConfig{Prefetch: 2})
				rcv, d := deliverAndFetch(t, f, src, "tag", "x")
				if err := src.Settler().Nack(t.Context(), &d, mq.NackOptions{Action: action, Reason: tc.reason}); err != nil {
					t.Fatalf("Nack(%v): %v", action, err)
				}
				disps := rcv.Dispositions()
				if len(disps) != 1 || disps[0].Disposition.Error == nil {
					t.Fatalf("Nack(%v): the peer received %d disposition(s), want a rejection with an error", action, len(disps))
				}
				if got := disps[0].Disposition.Error.Description; got != prefix+tc.want {
					t.Errorf("Nack(%v): the description is %d bytes ending %q, want %d ending %q", action,
						len(got), got[max(0, len(got)-8):], len(prefix+tc.want), tc.want[len(tc.want)-8:])
				}
				if action != mq.NackActionDeadLetter {
					continue
				}
				copies := f.peer.LastConn().Senders()
				if len(copies) != 1 || len(copies[0].Sent()) != 1 {
					t.Fatalf("the dead-letter address has %d link(s), want one with one copy", len(copies))
				}
				if got := copies[0].Sent()[0].Annotations[aq.AnnotationDeadLetterReason]; got != tc.reason {
					t.Error("the dead-letter copy's reason is not the caller's whole reason")
				}
			}
		})
	}
}

// TestSettlerDeadLetterCopyDropsTheBrokersOwnNames is a delivery from a
// foreign producer that set controls the broker acts on, dead-lettered on a
// profile whose [aq.Profile.BrokerHeader] names them.
//
// The decode leaves such a name out of what a caller sees, because a forwarder
// would publish it again, and the copy is such a forwarder: it kept every
// application property and annotation but the profile's own dedup, delay and
// attempt keys. drivers/activemq names ActiveMQ's controls, and a broker hands
// them back as they were published (a caller's JMSXDeliveryCount among them),
// so the copy published them again at the dead-letter address: Classic
// delivers a publication with JMSXDeliveryCount 5 as attempt 5, and one with
// AMQ_SCHEDULED_REPEAT 3 four times. Every other name is the message's and
// stays.
func TestSettlerDeadLetterCopyDropsTheBrokersOwnNames(t *testing.T) {
	p := testProfile()
	p.BrokerHeader = func(k string) bool {
		return k == "JMSXDeliveryCount" || strings.HasPrefix(k, "AMQ_SCHEDULED_") || k == "x-opt-delivery-time"
	}
	m := message("tag-1", "poison")
	m.ApplicationProperties = map[string]any{
		"JMSXDeliveryCount": int32(5), "AMQ_SCHEDULED_REPEAT": int32(3), "AMQ_SCHEDULED_PERIOD": int64(200), "tenant": "acme",
	}
	m.Annotations = amqp.Annotations{"x-opt-delivery-time": int64(1), "x-opt-jms-dest": int64(0)}
	cp := deadLetteredCopy(t, p, m)
	for _, k := range []string{"JMSXDeliveryCount", "AMQ_SCHEDULED_REPEAT", "AMQ_SCHEDULED_PERIOD"} {
		if v, ok := cp.ApplicationProperties[k]; ok {
			t.Errorf("the copy carries the original's %s %v, which the broker acts on again at the dead-letter address", k, v)
		}
	}
	if v, ok := cp.Annotations["x-opt-delivery-time"]; ok {
		t.Errorf("the copy carries the original's x-opt-delivery-time %v, which the broker acts on again", v)
	}
	if got := cp.ApplicationProperties["tenant"]; got != "acme" {
		t.Errorf("the copy's application property tenant is %v, want the original's acme", got)
	}
	if _, ok := cp.Annotations["x-opt-jms-dest"]; !ok {
		t.Errorf("the copy lost the annotation x-opt-jms-dest, which this profile does not name: %v", cp.Annotations)
	}
	if got := m.ApplicationProperties["JMSXDeliveryCount"]; got != int32(5) {
		t.Errorf("building the copy changed the delivery's own JMSXDeliveryCount to %v", got)
	}
	if _, ok := m.Annotations["x-opt-delivery-time"]; !ok {
		t.Errorf("building the copy removed the delivery's own x-opt-delivery-time")
	}
}

// TestSettlerDeadLetterCopyDropsADelayCarriedAsAProperty is the same rule for
// a profile whose delay is an application property, which is ActiveMQ
// Classic's `AMQ_SCHEDULED_DELAY`.
func TestSettlerDeadLetterCopyDropsADelayCarriedAsAProperty(t *testing.T) {
	p := testProfile()
	p.Delay = aq.DelayRule{Slot: aq.SlotApplicationProperty, Key: "AMQ_SCHEDULED_DELAY"}
	p.Dedup = aq.SlotRule{}
	m := message("tag-1", "poison")
	m.ApplicationProperties = map[string]any{p.Delay.Key: int64(5000), "tenant": "acme"}
	cp := deadLetteredCopy(t, p, m)
	if v, ok := cp.ApplicationProperties[p.Delay.Key]; ok {
		t.Errorf("the copy carries the original's %s %v, so it is delayed again at the dead-letter address",
			p.Delay.Key, v)
	}
	if got := cp.ApplicationProperties["tenant"]; got != "acme" {
		t.Errorf("the copy's application property tenant is %v, want the original's acme", got)
	}
}

// TestSettlerDeadLetterCopyStartsItsDeliveryCountAgain is a delivery that had
// been redelivered, dead-lettered.
//
// The copy carried the original's header section, delivery-count included. A
// broker hands a header on as it was published until a delivery fails
// (Artemis sends the encoding it was given while its own count is one or
// less), so the copy arrived at the dead-letter address already counted as
// redelivered, and a consumer there with WithMaxAttempts at or below that
// count treated every copy as exhausted on arrival. The copy is a new message: its count starts at zero,
// it was acquired by nobody, and it keeps the original's durability, priority
// and time to live. The attempt it failed on is in its own annotation.
func TestSettlerDeadLetterCopyStartsItsDeliveryCountAgain(t *testing.T) {
	p := testProfile()
	m := message("tag-1", "poison")
	m.Header = &amqp.MessageHeader{
		Durable: true, Priority: 7, TTL: time.Hour, FirstAcquirer: true, DeliveryCount: 5,
	}
	cp := deadLetteredCopy(t, p, m)
	if cp.Header == nil {
		t.Fatal("the copy has no header section, so it lost the original's durability, priority and time to live")
	}
	if cp.Header.DeliveryCount != 0 || cp.Header.FirstAcquirer {
		t.Errorf("the copy's header has delivery-count %d and first-acquirer %v, want 0 and false: its first "+
			"delivery from the dead-letter address is attempt 1", cp.Header.DeliveryCount, cp.Header.FirstAcquirer)
	}
	if !cp.Header.Durable || cp.Header.Priority != 7 || cp.Header.TTL != time.Hour {
		t.Errorf("the copy's header is %+v, want the original's durable, priority 7 and a one-hour TTL", *cp.Header)
	}
	if got := cp.Annotations[aq.AnnotationDeadLetterAttempt]; got != uint32(6) {
		t.Errorf("the copy's attempt annotation is %v (%T), want the attempt it failed on, 6", got, got)
	}
	if m.Header.DeliveryCount != 5 {
		t.Errorf("building the copy changed the delivery's own delivery-count to %d", m.Header.DeliveryCount)
	}
}

// TestSettlerDeadLetterCopyStartsAnAnnotatedCountAgain is the same rule for a
// profile that reads the attempt count from a broker annotation
// (AttemptFromAnnotation).
//
// The copy kept the original's count annotation, so a consumer at the
// dead-letter address with the same profile read every copy as already
// redelivered. The copy's attempt annotation came from the header section,
// which such a broker does not count in, so it named attempt 1 for a delivery
// that had failed on its fourth.
func TestSettlerDeadLetterCopyStartsAnAnnotatedCountAgain(t *testing.T) {
	const key = "x-opt-delivery-count"
	for _, slot := range []aq.Slot{aq.SlotMessageAnnotation, aq.SlotApplicationProperty} {
		t.Run(slot.String(), func(t *testing.T) {
			p := testProfile()
			p.Attempt = aq.AttemptRule{Source: aq.AttemptFromAnnotation, Slot: slot, Key: key, FirstIsOne: true}
			m := message("tag-1", "poison")
			m.Annotations = amqp.Annotations{"x-opt-jms-dest": int64(0)}
			m.ApplicationProperties = map[string]any{"tenant": "acme"}
			if slot == aq.SlotMessageAnnotation {
				m.Annotations[key] = uint32(4)
			} else {
				m.ApplicationProperties[key] = uint32(4)
			}
			cp := deadLetteredCopy(t, p, m)
			if v, ok := cp.Annotations[key]; ok {
				t.Errorf("the copy carries the original's %s annotation %v, so its first delivery from the "+
					"dead-letter address is read as a redelivery", key, v)
			}
			if v, ok := cp.ApplicationProperties[key]; ok {
				t.Errorf("the copy carries the original's %s property %v, so its first delivery from the "+
					"dead-letter address is read as a redelivery", key, v)
			}
			if got := cp.Annotations[aq.AnnotationDeadLetterAttempt]; got != uint32(4) {
				t.Errorf("the copy's attempt annotation is %v (%T), want the attempt it failed on, 4", got, got)
			}
			if _, ok := cp.Annotations["x-opt-jms-dest"]; !ok {
				t.Errorf("the copy lost the annotation x-opt-jms-dest, which is the message's: %v", cp.Annotations)
			}
			if got := cp.ApplicationProperties["tenant"]; got != "acme" {
				t.Errorf("the copy's application property tenant is %v, want the original's acme", got)
			}
			if _, ok := m.Annotations[key]; !ok && slot == aq.SlotMessageAnnotation {
				t.Errorf("building the copy removed the delivery's own %s annotation", key)
			}
			if _, ok := m.ApplicationProperties[key]; !ok && slot == aq.SlotApplicationProperty {
				t.Errorf("building the copy removed the delivery's own %s property", key)
			}
		})
	}
}

// TestSettlerDeadLetterCopyOfACopyCarriesOnlyItsOwnAttempt is a dead-letter
// copy dead-lettered again, by a consumer of the first dead-letter address, on
// a delivery that carries no count where the profile reads it: a broker
// annotation the broker has not added yet, or a header section the message
// does not have.
//
// The copy took every message annotation of its source and overwrote
// AnnotationDeadLetterAttempt and AnnotationDeadLetterReason only when it had
// new ones, so the second copy said it failed on the first copy's attempt, for
// the first copy's reason, where it should carry no attempt at all.
func TestSettlerDeadLetterCopyOfACopyCarriesOnlyItsOwnAttempt(t *testing.T) {
	annotated := aq.AttemptRule{
		Source: aq.AttemptFromAnnotation, Slot: aq.SlotMessageAnnotation, Key: "x-opt-delivery-count", FirstIsOne: true,
	}
	for _, tc := range []struct {
		name    string
		attempt aq.AttemptRule
	}{
		{"annotation", annotated},
		{"header", testProfile().Attempt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testProfile()
			p.Attempt = tc.attempt
			m := message("tag-1", "poison")
			m.Header = nil
			// The first copy, as the first dead-lettering wrote it.
			m.Annotations = amqp.Annotations{
				aq.AnnotationDeadLetterAttempt: uint32(7),
				aq.AnnotationDeadLetterReason:  "the first copy's reason",
				"x-opt-jms-dest":               int64(0),
			}
			cp := deadLetteredCopy(t, p, m)
			if v, ok := cp.Annotations[aq.AnnotationDeadLetterAttempt]; ok {
				t.Errorf("the second copy of a delivery that carried no count says it failed on attempt %v, the "+
					"first copy's; want the annotation absent", v)
			}
			if v, ok := cp.Annotations[aq.AnnotationDeadLetterReason]; ok {
				t.Errorf("the second copy, dead-lettered with no reason, carries the reason %q; want it absent", v)
			}
			if _, ok := cp.Annotations["x-opt-jms-dest"]; !ok {
				t.Errorf("the copy lost the annotation x-opt-jms-dest, which is the message's: %v", cp.Annotations)
			}
		})
	}
}

// TestADeadLetterCopyKeepsTheFooter: the footer is a part of the message, and
// what a producer signs it with goes there. The copy used to lose it.
func TestADeadLetterCopyKeepsTheFooter(t *testing.T) {
	m := message("tag-1", "signed")
	m.Footer = amqp.Annotations{"x-opt-signature": "s"}
	if cp := deadLetteredCopy(t, testProfile(), m); cp.Footer["x-opt-signature"] != "s" {
		t.Errorf("the copy's footer is %v, want the original's", cp.Footer)
	}
}

// deadLetteredCopy delivers m to a source of a profile p with a dead-letter
// address, dead-letters it, and returns the one copy the address received.
func deadLetteredCopy(t *testing.T, p aq.Profile, m *amqp.Message) *amqp.Message {
	t.Helper()
	p.DeadLetterAddress = func(topic, sub string) (string, error) { return "DLQ." + topic, nil }
	f := open(t, p, aq.Config{})
	src := f.source(mq.SourceConfig{Prefetch: 2})
	go func() { f.receiver(budget).Deliver(m) }()
	d := fetchOne(t, src, budget)
	if err := src.Settler().Nack(context.Background(), &d, mq.NackOptions{Action: mq.NackActionDeadLetter}); err != nil {
		t.Fatalf("Reject: %v", err)
	}
	var sent []*amqp.Message
	for _, s := range f.peer.LastConn().Senders() {
		if s.Address() == "DLQ.topic" {
			sent = append(sent, s.Sent()...)
		}
	}
	if len(sent) != 1 {
		t.Fatalf("the dead-letter address received %d message(s), want 1", len(sent))
	}
	return sent[0]
}

// TestSettlerDeadLetterWorksUnderASettledSenderMode is a source whose
// configuration asks for pre-settled sending links.
//
// The dead-letter copy waits for its disposition before the original is
// rejected, and go-amqp refuses SendWithReceipt on a link attached settled
// before it writes anything. The dead-letter link used to take
// Config.SenderSettle as it stood, so under sendersettle=settled every
// dead-letter Nack failed and no message could be dead-lettered at all.
func TestSettlerDeadLetterWorksUnderASettledSenderMode(t *testing.T) {
	p := testProfile()
	p.DeadLetterAddress = func(topic, sub string) (string, error) { return "DLQ." + topic, nil }
	f := open(t, p, aq.Config{SenderSettle: aq.SenderSettleSettled})
	src := f.source(mq.SourceConfig{Prefetch: 2})
	rcv, d := deliverAndFetch(t, f, src, "tag-0", "a")
	if err := src.Settler().Nack(context.Background(), &d, mq.NackOptions{Action: mq.NackActionDeadLetter}); err != nil {
		t.Fatalf("a dead-letter under sendersettle=settled: %v", err)
	}
	var copies int
	for _, s := range f.peer.LastConn().Senders() {
		if s.Address() == "DLQ.topic" {
			copies += len(s.Sent())
		}
	}
	if copies != 1 {
		t.Fatalf("the dead-letter address received %d copies, want 1", copies)
	}
	if got := rcv.Dispositions(); len(got) != 1 {
		t.Fatalf("the original was settled %d times, want once, after its copy was accepted", len(got))
	}
}

func TestSettlerDeadLetterLinkFailureKeepsTheDeliverySettleable(t *testing.T) {
	for _, mode := range []aq.ReceiverSettleMode{aq.ReceiverSettleFirst, aq.ReceiverSettleSecond} {
		t.Run(mode.String(), func(t *testing.T) {
			p := testProfile()
			p.DeadLetterAddress = func(topic, sub string) (string, error) { return "DLQ." + topic, nil }
			f := open(t, p, aq.Config{ReceiverSettle: mode})
			src := f.source(mq.SourceConfig{Prefetch: 2})
			dl := mq.NackOptions{Action: mq.NackActionDeadLetter}

			// The first dead-letter attaches the link; then the broker takes it away.
			rcv, d0 := deliverAndFetch(t, f, src, "tag-0", "a")
			if err := src.Settler().Nack(context.Background(), &d0, dl); err != nil {
				t.Fatalf("first dead-letter: %v", err)
			}
			dlqs := func() []*client.FakeSender {
				var out []*client.FakeSender
				for _, s := range f.peer.LastConn().Senders() {
					if s.Address() == "DLQ.topic" {
						out = append(out, s)
					}
				}
				return out
			}
			if n := len(dlqs()); n != 1 {
				t.Fatalf("%d dead-letter link(s) attached, want 1", n)
			}
			dlqs()[0].Detach(&amqp.LinkError{})

			rcv.Deliver(message("tag-1", "b"))
			d1 := fetchOne(t, src, budget)
			err := src.Settler().Nack(context.Background(), &d1, dl)
			if err == nil {
				t.Fatal("the dead-letter succeeded over a detached link")
			}
			if c := mq.CodeOf(err); c == mq.CodeLeaseLost || c == mq.CodeSettlementUnknown || mq.IsAmbiguous(err) {
				t.Fatalf("a failed dead-letter copy = %v (code %v, ambiguous %v), want a definite refusal: "+
					"the original was never settled", err, c, mq.IsAmbiguous(err))
			}
			var oe *mq.OpError
			if !asOpError(err, &oe) || !oe.Retryable {
				t.Fatalf("a failed dead-letter copy is not retryable: %v", err)
			}
			if len(rcv.Dispositions()) != 1 {
				t.Fatalf("the original was settled although its copy failed: %+v", rcv.Dispositions())
			}

			// The delivery is still settleable, and settling it frees its slot.
			if aerr := src.Settler().Nack(context.Background(), &d1, mq.NackOptions{Action: mq.NackActionRequeue}); aerr != nil {
				t.Fatalf("the delivery could no longer be settled: %v", aerr)
			}
			if st := src.CreditStats(); st.Held != 0 || st.Unknown != 0 {
				t.Fatalf("credit window after settling = %+v, want nothing held", st)
			}

			// The next dead-letter reattaches rather than reusing the dead link.
			rcv.Deliver(message("tag-2", "c"))
			d2 := fetchOne(t, src, budget)
			if err := src.Settler().Nack(context.Background(), &d2, dl); err != nil {
				t.Fatalf("dead-letter after the link died: %v", err)
			}
			if got := dlqs(); len(got) != 2 || len(got[1].Sent()) != 1 {
				t.Fatalf("the dead-letter did not go out on a fresh link (%d link(s))", len(got))
			}
		})
	}
}

// TestSettlerRefusesANilDelivery keeps the surface total: a settlement that
// names no delivery is a caller's mistake and not a panic.
func TestSettlerRefusesANilDelivery(t *testing.T) {
	f := open(t, testProfile(), aq.Config{})
	set := f.source(mq.SourceConfig{Prefetch: 2}).Settler()
	assertCode(t, set.Ack(context.Background(), nil), mq.CodeInvalidArgument, "Ack with no delivery")
	assertCode(t, set.Nack(context.Background(), nil, mq.NackOptions{}), mq.CodeInvalidArgument,
		"Nack with no delivery")
	// A delivery a caller built itself names no slot, so it is a lost lease
	// rather than a settlement of whatever occupies slot zero.
	assertIs(t, set.Ack(context.Background(), &mq.DriverDelivery{}), mq.ErrLeaseLost,
		"Ack of a delivery a caller built itself")
}

// contains is strings.Contains under a name the table above reads with.
func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

// indexOf is strings.Index, spelled out so that this file imports no more than
// it needs.
func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

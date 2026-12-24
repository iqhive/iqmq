package stomp_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/go-stomp/stomp/v3/frame"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	stomp "github.com/iqhive/iqmq/drivers/activemq/stomp"
	"github.com/iqhive/iqmq/drivers/activemq/stomp/internal/stompsrv"
	"github.com/iqhive/iqmq/internal/activemq"
)

// Both brokers stop sending once a subscription holds a window of deliveries it
// has not acknowledged, and no frame says so: Classic counts messages, Artemis
// the bytes of their frames. A delivery nothing settles keeps its part of the
// window until the subscription goes, so a window of them ends the consumer.
//
// The in-process server has no window of its own. The tests here deliver one
// window's worth, as a broker would, and then nothing.

// unreadable is a delivery the driver cannot decode under
// [mq.MetadataPortableEnvelope]. id is its `message-id`, or "" for one of the
// broker's own.
func unreadable(id string) stompsrv.Message {
	return stompsrv.Message{Body: poisonBody, MessageID: id, Headers: [][2]string{{"timestamp", "1798145798036"}}}
}

// readable is a delivery of text the driver can decode in that mode.
func readable(t *testing.T, id, text string) stompsrv.Message {
	t.Helper()
	env, err := driverkit.NewEnvelope(driverkit.EnvelopeConfig{Mode: mq.MetadataPortableEnvelope})
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	m, err := env.Wrap(&mq.Message{Body: []byte(text)})
	if err != nil {
		t.Fatalf("Wrap: %v", err)
	}
	return stompsrv.Message{Body: m.Body, MessageID: id}
}

// unparsable is the `message-id` of an AMQP 1.0 publication, whose producer
// chose it: Classic applies no ACK and no NACK that names one.
const unparsable = "ID:order-17"

// enveloped is a configuration for a server that reads the portable envelope.
func enveloped(srv *stompsrv.Server, broker activemq.Broker, deadLetter string) stomp.Config {
	cfg := settings(broker)
	cfg.Addrs = []string{srv.Addr()}
	cfg.Metadata = mq.MetadataPortableEnvelope
	cfg.DeadLetterTopic = deadLetter
	return cfg
}

// noReceipt is what a dead-letter copy the broker never answered fails with.
const noReceipt = "msg receipt timeout"

// fetchResult is one Fetch's answer.
type fetchResult struct {
	d   mq.DriverDelivery
	n   int
	err error
}

// parkFetch starts one Fetch, bounded by the budget, on a goroutine of its own.
func parkFetch(src mq.Source) <-chan fetchResult {
	out := make(chan fetchResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		dst := make([]mq.DriverDelivery, 1)
		n, err := src.Fetch(ctx, dst)
		out <- fetchResult{dst[0], n, err}
	}()
	return out
}

// saysTheWindowIsHeld checks an error for a window nothing will free: a
// ResourceExhausted a retry cannot help, which names what does.
func saysTheWindowIsHeld(t *testing.T, what string, err error, remedy string) {
	t.Helper()
	if mq.CodeOf(err) != mq.CodeResourceExhausted || mq.IsRetryable(err) || mq.IsAmbiguous(err) {
		t.Fatalf("%s: %v (code %v, retryable %v, ambiguous %v), want a ResourceExhausted that is neither",
			what, err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
	}
	if !strings.Contains(err.Error(), remedy) {
		t.Errorf("%s: %v, which does not say %q", what, err, remedy)
	}
}

// TestAWindowOfUndecodableDeliveriesEndsTheFetch fills a source's window with
// deliveries it can neither decode nor give back. The consumer used to wait
// there for good, with Health ready and only [stomp.Source.Undecodable] to say
// otherwise.
//
// A window that still has room for one more is not reported: the good delivery
// among the undecodable ones is handed out and the client stays ready.
func TestAWindowOfUndecodableDeliveriesEndsTheFetch(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		broker     activemq.Broker
		deadLetter string
		id         string
		remedy     string
	}{
		{"artemis with no dead-letter topic", activemq.Artemis, "", "", "set Config.DeadLetterTopic"},
		{"artemis whose copies fail", activemq.Artemis, "poison", "", noReceipt},
		{"classic whose copies fail", activemq.Classic, "poison", "", noReceipt},
		{"amqp on classic with no dead-letter topic", activemq.Classic, "", unparsable, "with an AMQP 1.0 consumer"},
		{"amqp on classic with a dead-letter topic", activemq.Classic, "poison", unparsable, "Config.DeadLetterTopic does not help"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const window = 4
			srv := brokerServer(t, tc.broker)
			cfg := enveloped(srv, tc.broker, tc.deadLetter)
			// Artemis's window is bytes. Three of these frames, about 145
			// bytes each, leave some of it and a fourth takes the last.
			cfg.ConsumerWindow = 500
			if tc.deadLetter != "" {
				copies, _ := destinations(t, cfg, tc.deadLetter, "any")
				srv.HoldReceiptsOn(copies, window)
			}
			b := openBackend(t, cfg)
			src, consume := openSource(t, b, cfg, srv, "orders", "workers", window)
			bad := deliver(t, srv, consume, unreadable(tc.id), unreadable(tc.id), unreadable(tc.id))
			deliver(t, srv, consume, readable(t, "", "fine"))
			good := fetchN(t, src, 1)
			if got := string(good[0].Message.Body); got != "fine" {
				t.Fatalf("the source handed out %q, want the delivery it could decode", got)
			}
			if err := src.Settler().Ack(context.Background(), &good[0]); err != nil {
				t.Fatalf("Ack: %v", err)
			}
			if h := b.Health(); h.State != mq.HealthReady {
				t.Fatalf("health is %v (%v) with room left in the window, want ready", h.State, h.Err)
			}

			parked := parkFetch(src)
			bad = append(bad, deliver(t, srv, consume, unreadable(tc.id))...)
			saysTheWindowIsHeld(t, "the parked fetch", (<-parked).err, tc.remedy)
			saysTheWindowIsHeld(t, "the next fetch", fetchError(t, src, budget), tc.remedy)
			h := b.Health()
			if h.State != mq.HealthDegraded {
				t.Errorf("health is %v once the broker sends the source nothing more, want degraded", h.State)
			}
			saysTheWindowIsHeld(t, "health", h.Err, "4 ")
			for _, command := range []string{frame.ACK, frame.NACK} {
				for _, id := range srv.SettledIDs(command) {
					if slices.Contains(bad, id) {
						t.Errorf("the source settled the undecodable delivery %s with %s%s", id, command, frameLog(srv))
					}
				}
			}
			if err := src.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
			if h := b.Health(); h.State != mq.HealthReady {
				t.Errorf("health is %v (%v) after the source closed, want ready", h.State, h.Err)
			}
		})
	}
}

// TestAClientHearsThatAWindowIsHeld is the same end for a caller that holds an
// [mq.Client] and none of this driver's types: Run returns, and it and the
// client's health both say how many messages could not be decoded.
func TestAClientHearsThatAWindowIsHeld(t *testing.T) {
	t.Parallel()
	srv := artemisServer(t)
	cfg := enveloped(srv, activemq.Artemis, "")
	cfg.ConsumerWindow = 200 // two of these frames and not one
	client := mq.NewClient(openBackend(t, cfg))
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	consumer, err := client.Consumer(ctx, mq.ConsumerConfig{Topic: "orders", Subscription: "workers"})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	_, consume := destinations(t, cfg, "orders", "workers")
	if err := srv.WaitSubscribed(consume, 1, budget); err != nil {
		t.Fatal(err)
	}
	deliver(t, srv, consume, unreadable(""), unreadable(""))
	err = consumer.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return nil }))
	saysTheWindowIsHeld(t, "Run", err, "2 could not be decoded")
	if h := client.Health(); h.State != mq.HealthDegraded {
		t.Errorf("the client's health is %v, want degraded", h.State)
	}
	saysTheWindowIsHeld(t, "the client's health", client.Health().Err, "2 could not be decoded")
}

// TestDeliveriesClassicWillNotSettleEndTheFetch is the same end by another way:
// deliveries the driver hands out and then cannot acknowledge, because Classic
// applies no ACK of an AMQP 1.0 publication with its producer's message-id.
// Each Ack says so, and under Run that is a counter and nothing else, so the
// consumer stopped after a window of them and nothing said why.
//
// The error lasts as long as the subscription does: a requeue makes another,
// and the source goes on.
func TestDeliveriesClassicWillNotSettleEndTheFetch(t *testing.T) {
	t.Parallel()
	srv := classicServer(t)
	cfg := enveloped(srv, activemq.Classic, "")
	b := openBackend(t, cfg)
	src, consume := openSource(t, b, cfg, srv, "orders", "workers", 2)
	deliver(t, srv, consume, readable(t, unparsable, "a"), readable(t, unparsable, "b"))
	got := fetchN(t, src, 2)
	parked := parkFetch(src)
	for i := range got {
		// Twice, as Run does: one delivery holds one place however often it
		// is refused.
		for range 2 {
			if err := src.Settler().Ack(context.Background(), &got[i]); !errors.Is(err, mq.ErrUnsupported) {
				t.Fatalf("Ack of a delivery Classic will not settle: %v, want ErrUnsupported", err)
			}
		}
		if i == 0 && b.Health().State != mq.HealthReady {
			t.Fatalf("health is %v with room left in the window, want ready", b.Health().State)
		}
	}
	saysTheWindowIsHeld(t, "the parked fetch", (<-parked).err, "drivers/activemq")
	if h := b.Health(); h.State != mq.HealthDegraded {
		t.Errorf("health is %v once the broker sends the source nothing more, want degraded", h.State)
	}

	if err := src.Settler().Nack(context.Background(), &got[0], nackOptions(t)); err != nil {
		t.Fatalf("the requeue: %v", err)
	}
	if err := srv.WaitSubscribed(consume, 2, budget); err != nil {
		t.Fatalf("the requeue did not subscribe again: %v%s", err, frameLog(srv))
	}
	if h := b.Health(); h.State != mq.HealthReady {
		t.Errorf("health is %v (%v) after a requeue gave the deliveries back, want ready", h.State, h.Err)
	}
	deliver(t, srv, consume, readable(t, "", "next"))
	if d := fetchN(t, src, 1); string(d[0].Message.Body) != "next" {
		t.Errorf("the source handed out %q after the requeue, want the next delivery", d[0].Message.Body)
	}
}

// TestAHeldWindowSaysWhatHoldsEachPart fills one window with every kind of
// delivery that nothing can settle: one the driver could not decode and failed
// to copy, two it could not decode and Classic will not settle, and one it
// handed out that Classic will not settle. Each kind has a remedy of its own,
// so the error counts them apart.
func TestAHeldWindowSaysWhatHoldsEachPart(t *testing.T) {
	t.Parallel()
	srv := classicServer(t)
	cfg := enveloped(srv, activemq.Classic, "poison")
	copies, _ := destinations(t, cfg, "poison", "any")
	srv.HoldReceiptsOn(copies, 1)
	src, consume := openSource(t, openBackend(t, cfg), cfg, srv, "orders", "workers", 4)
	deliver(t, srv, consume, unreadable(""), unreadable(unparsable), unreadable("ID:order-18"), readable(t, unparsable, "handled"))
	got := fetchN(t, src, 1)
	if err := src.Settler().Ack(context.Background(), &got[0]); !errors.Is(err, mq.ErrUnsupported) {
		t.Fatalf("Ack of a delivery Classic will not settle: %v, want ErrUnsupported", err)
	}
	err := fetchError(t, src, budget)
	for _, part := range []string{
		"1 could not be decoded, and dead-lettering one of them failed: ",
		"2 could not be decoded, and ActiveMQ Classic applies no ACK or NACK of them",
		"1 were handed out",
	} {
		saysTheWindowIsHeld(t, "the fetch", err, part)
	}
}

// TestASourceGoesOnAfterAHeldWindowsConnectionEnds drops the connection of a
// source whose window is held. The broker has the deliveries back, so the
// client is well again and the next fetch subscribes and hands out what comes.
func TestASourceGoesOnAfterAHeldWindowsConnectionEnds(t *testing.T) {
	t.Parallel()
	srv := artemisServer(t)
	cfg := reconnecting(enveloped(srv, activemq.Artemis, ""))
	cfg.ConsumerWindow = 1
	b := openBackend(t, cfg)
	src, consume := openSource(t, b, cfg, srv, "orders", "workers", 4)
	deliver(t, srv, consume, unreadable(""))
	saysTheWindowIsHeld(t, "the fetch", fetchError(t, src, budget), "Config.DeadLetterTopic")
	if err := srv.DropConnection(); err != nil {
		t.Fatalf("DropConnection: %v", err)
	}
	await(t, "health to say the window is free", func() bool { return b.Health().State == mq.HealthReady })
	awaitRedial(t, src, 1, func() { fetchQuietly(src, shortReceipt) })
	if err := srv.WaitLive(consume, 1, budget); err != nil {
		t.Fatalf("the source did not subscribe again: %v%s", err, frameLog(srv))
	}
	deliver(t, srv, consume, readable(t, "", "next"))
	if d := fetchN(t, src, 1); string(d[0].Message.Body) != "next" {
		t.Errorf("the source handed out %q on its new connection, want the next delivery", d[0].Message.Body)
	}
}

// TestHealthFollowsEachSourcesWindow holds the windows of two of three sources.
// The client is degraded until the last of them has closed: neither the source
// that works nor the first of the two to close may report it well.
func TestHealthFollowsEachSourcesWindow(t *testing.T) {
	t.Parallel()
	srv := artemisServer(t)
	cfg := enveloped(srv, activemq.Artemis, "")
	cfg.ConsumerWindow = 1
	b := openBackend(t, cfg)
	stuck := make([]*stomp.Source, 2)
	for i, topic := range []string{"orders", "invoices"} {
		src, consume := openSource(t, b, cfg, srv, topic, "workers", 4)
		deliver(t, srv, consume, unreadable(""))
		saysTheWindowIsHeld(t, "the fetch on "+topic, fetchError(t, src, budget), "Config.DeadLetterTopic")
		stuck[i] = src
	}
	fine, _ := openSource(t, b, cfg, srv, "payments", "workers", 4)
	degraded := func(when string) {
		t.Helper()
		if h := b.Health(); h.State != mq.HealthDegraded {
			t.Errorf("health is %v %s, want degraded", h.State, when)
		}
	}
	degraded("with two windows held")
	if err := fine.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	degraded("after a source with nothing wrong closed")
	if err := stuck[0].Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	degraded("with one window still held")
	if err := stuck[1].Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if h := b.Health(); h.State != mq.HealthReady {
		t.Errorf("health is %v (%v) with no window held, want ready", h.State, h.Err)
	}
}

// TestAnUndecodableDeliveryClassicWillNotSettleIsLeftInTheQueue ends the
// subscription that holds one, on a client with a dead-letter topic: by the
// requeue of another delivery, and by a close. The end of the subscription is
// all that becomes of it. The source copies nothing, settles nothing, and asks
// the broker for no message by name.
//
// A second subscription could take it out of the queue, with a selector that
// names its message-id and time. It would take every other message that has
// both. One of them here is in a handler's hands: on a real Classic such a
// subscription took that one as well, and the message was lost when the
// connection dropped as it came.
func TestAnUndecodableDeliveryClassicWillNotSettleIsLeftInTheQueue(t *testing.T) {
	t.Parallel()
	for name, end := range map[string]func(*stomp.Source, *mq.DriverDelivery) error{
		"a requeue": func(src *stomp.Source, other *mq.DriverDelivery) error {
			return src.Settler().Nack(context.Background(), other, mq.NackOptions{Action: mq.NackActionRequeue})
		},
		"a close": func(src *stomp.Source, _ *mq.DriverDelivery) error { return src.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := classicServer(t)
			cfg := enveloped(srv, activemq.Classic, "poison")
			src, consume := openSource(t, openBackend(t, cfg), cfg, srv, "orders", "workers", 4)
			bad, namesake := unreadable(unparsable), readable(t, unparsable, "in a handler's hands")
			namesake.Headers = bad.Headers
			deliver(t, srv, consume, bad, namesake, readable(t, "", "other"))
			got := fetchN(t, src, 2)
			if err := end(src, &got[1]); err != nil {
				t.Errorf("%s: %v", name, err)
			}
			for _, command := range []string{frame.SEND, frame.ACK, frame.NACK} {
				if n := srv.Count(command); n != 0 {
					t.Errorf("the source wrote %d %s frames, want none%s", n, command, frameLog(srv))
				}
			}
			for _, sub := range srv.FramesOf(frame.SUBSCRIBE) {
				if sub.Has("selector") || sub.Get(frame.Ack) != "client-individual" {
					t.Errorf("the source asked for messages with %v, want its ordinary subscription", sub)
				}
			}
		})
	}
}

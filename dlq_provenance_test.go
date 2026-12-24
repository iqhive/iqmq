package iqmq_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/internal/errcode"
	"github.com/iqhive/iqmq/memory"
)

// the dead-letter route publishes a copy stamped with five reserved-prefix
// headers through the ORDINARY publish path, so every driver has to carry
// those five — and for six shipped drivers it did not, because their
// Representable applied the rule about a CALLER's header to the core's own.
// driverkit.ReservedHeaderAllowed is the one
// predicate that says which keys are the core's; this file is what keeps it
// honest, by reading the keys off a message the route really published rather
// than off a list somebody typed twice.

// deadLetteredCopy runs the core dead-letter route over the memory driver and
// returns the copy it published.
func deadLetteredCopy(t *testing.T, cause error) *mq.Message {
	t.Helper()
	cl, b, c := memoryConsumer(t, "orders", "billing", "orders.dlq")
	dlq, err := cl.Consumer(context.Background(), mq.ConsumerConfig{Topic: "orders.dlq", Subscription: "audit"})
	if err != nil {
		t.Fatalf("opening the dead-letter consumer: %v", err)
	}
	publishToMemory(t, cl, "orders", 1)
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error { return cause }),
		mq.WithMaxAttempts(1),
		mq.WithDeadLetter("orders.dlq"),
	)
	waitFor(t, "the original to be acked", func() bool {
		return inspect(t, b, "orders", "billing").Acked == 1
	})
	got, derr := memory.Drain(context.Background(), dlq, 1)
	if derr != nil {
		t.Fatalf("draining the dead-letter topic: %v", derr)
	}
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if len(got) != 1 {
		t.Fatalf("the dead-letter topic holds %d messages, want 1", len(got))
	}
	return got[0]
}

// TestProvenanceHeadersAreExactlyWhatTheRouteWrites is the instrument that
// makes driverkit.ReservedHeaderAllowed maintainable: it reads the reserved
// keys off a copy the route really published, so a sixth provenance header
// added to dlq.go fails HERE — beside the twelve drivers that would otherwise
// refuse it one at a time and count a DeadLetterFailures for ever.
func TestProvenanceHeadersAreExactlyWhatTheRouteWrites(t *testing.T) {
	m := deadLetteredCopy(t, errors.New("undecodable"))

	var wrote []string
	for k := range m.Headers.All() {
		if strings.HasPrefix(k, mq.ReservedHeaderPrefix) {
			wrote = append(wrote, k)
		}
	}
	// The route writes iqmq-first-delivered-at only when this delivery IS the
	// first one, which it is here, so all five are present.
	want := driverkit.ProvenanceHeaders()
	if len(wrote) != len(want) {
		t.Fatalf("the route wrote %d reserved headers %q; driverkit.ProvenanceHeaders names %d %q",
			len(wrote), wrote, len(want), want)
	}
	for _, k := range wrote {
		if !driverkit.ReservedHeaderAllowed(k) {
			t.Errorf("the dead-letter route wrote %q and driverkit.ReservedHeaderAllowed refuses it: "+
				"every driver will refuse the publication, requeue the message and count a DeadLetterFailures", k)
		}
	}
	for _, k := range want {
		if _, ok := m.Headers.Get(k); !ok {
			t.Errorf("driverkit.ProvenanceHeaders names %q and the route does not write it: "+
				"a driver would be widened for a header nothing sends", k)
		}
	}
}

// TestReservedHeaderAllowedAdmitsNothingElse is the other direction: the
// widening is exactly five keys, so the protection against a caller
// colliding with the library survives it.
func TestReservedHeaderAllowedAdmitsNothingElse(t *testing.T) {
	for _, k := range []string{
		"", "iqmq", "iqmq-", driverkit.EnvelopeMarker,
		mq.ReservedHeaderPrefix + "key",
		mq.ReservedHeaderPrefix + "id",
		mq.ReservedHeaderPrefix + "attempt",
		mq.ReservedHeaderPrefix + "origin",
		mq.ReservedHeaderPrefix + "origin-partition",
		mq.ReservedHeaderPrefix + "origin-offset",
		mq.HeaderOriginTopic + "x",
		strings.ToUpper(mq.HeaderFailure),
		"origin-topic",
	} {
		if driverkit.ReservedHeaderAllowed(k) {
			t.Errorf("ReservedHeaderAllowed(%q) = true, want false", k)
		}
	}
	if n := driverkit.ProvenanceHeaderCount; n != 5 {
		t.Errorf("ProvenanceHeaderCount = %d, want 5: the specification names five provenance headers", n)
	}
}

// TestTheFailureHeaderIsFramableEverywhere pins a handler's
// error text is arbitrary, and several brokers cannot carry a control
// character in a header value at all — NATS and JetStream frame headers as
// text lines, so a newline in the reason would put the route back where the specification
// found it, refused before any I/O on a driver the fix was meant to repair.
//
// The route therefore renders the reason with its control characters replaced
// by spaces, and says so on mq.HeaderFailure. The transformation is the
// core's own diagnostic string and not a caller's metadata, which is why the specification's
// no-silent-loss rule is not what governs it.
func TestTheFailureHeaderIsFramableEverywhere(t *testing.T) {
	cause := errors.New("line one\r\nInjected: yes\tand a tab\x00and a NUL")
	m := deadLetteredCopy(t, cause)
	v, ok := m.Headers.Get(mq.HeaderFailure)
	if !ok {
		t.Fatalf("the dead-lettered copy carries no %s", mq.HeaderFailure)
	}
	for i := range v {
		if c := v[i]; c < 0x20 || c == 0x7f {
			t.Fatalf("%s = %q: byte %d is the control character %#x, which NATS, JetStream and "+
				"every text-framed broker refuse — the route is refused before any I/O", mq.HeaderFailure, v, i, c)
		}
	}
	if len(v) == 0 || v[0] == ' ' || v[0] == '\t' || v[len(v)-1] == ' ' || v[len(v)-1] == '\t' {
		t.Fatalf("%s = %q: a leading or trailing space is unframable on NATS", mq.HeaderFailure, v)
	}
	if want := "line one  Injected: yes and a tab and a NUL"; string(v) != want {
		t.Fatalf("%s = %q, want %q", mq.HeaderFailure, v, want)
	}
}

// TestTheAttemptsHeaderCountsTheRunnersOwnRetries pins.
//
// Under OrderingStrict a retry never leaves the process, so the BROKER's
// attempt counter does not move — and on a broker that counts no attempts at
// all it never moves. The route used to stamp d.Attempt, which is the broker's
// number, so `iqmq-attempts` said "1" however many attempts had been made and
// was absent altogether on drivers/nats, drivers/nsq and every other broker
// with no counter. It now stamps attemptOf, which is the count the runner
// bounded the retries with, so the header says what the policy acted on.
func TestTheAttemptsHeaderCountsTheRunnersOwnRetries(t *testing.T) {
	cl, b, c := memoryConsumer(t, "orders", "billing", "orders.dlq")
	dlq, err := cl.Consumer(context.Background(), mq.ConsumerConfig{Topic: "orders.dlq", Subscription: "audit"})
	if err != nil {
		t.Fatalf("opening the dead-letter consumer: %v", err)
	}
	publishToMemory(t, cl, "orders", 1)
	var calls atomic.Int64
	run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
		calls.Add(1)
		return errors.New("undecodable")
	}),
		mq.WithMaxAttempts(3),
		mq.WithDeadLetter("orders.dlq"),
		mq.WithOrderingByKey(mq.OrderingStrict),
		mq.WithRetryBackoff(mq.ConstantBackoff(0)),
	)
	waitFor(t, "the original to be acked", func() bool {
		return inspect(t, b, "orders", "billing").Acked == 1
	})
	got, derr := memory.Drain(context.Background(), dlq, 1)
	if derr != nil {
		t.Fatalf("draining the dead-letter topic: %v", derr)
	}
	if err := run.stop(); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	if len(got) != 1 {
		t.Fatalf("the dead-letter topic holds %d messages, want 1", len(got))
	}
	// The handler ran three times and the broker's own counter never moved,
	// because the message was never given back.
	if n := calls.Load(); n != 3 {
		t.Fatalf("the handler ran %d times, want 3", n)
	}
	v, ok := got[0].Headers.Get(mq.HeaderAttempts)
	if !ok {
		t.Fatalf("the dead-lettered copy carries no %s", mq.HeaderAttempts)
	}
	if string(v) != "3" {
		t.Fatalf("%s = %q, want %q: the header is the broker's counter rather than the count the "+
			"attempt bound was applied to", mq.HeaderAttempts, v, "3")
	}
}

// reservedHeaderRule is the admission rule the drivers of Kafka, NATS,
// JetStream, Pulsar and AMQP 1.0 share: a key under the reserved prefix is
// refused before any I/O unless it is one of the five the route writes.
func reservedHeaderRule(_ int, m *mq.Message) error {
	for k := range m.Headers.All() {
		if strings.HasPrefix(k, mq.ReservedHeaderPrefix) && !driverkit.ReservedHeaderAllowed(k) {
			return errcode.New(errcode.InvalidArgument, "fake: a header key uses the reserved prefix: "+k)
		}
	}
	return nil
}

// TestADeadLetterCopyGoesWithoutTheReservedHeadersItsDriverRefuses: a driver
// hands a header under the reserved prefix that it does not know to the
// consumer, one a newer iqmq, another driver or a raw client wrote, and
// refuses the same key from a publisher. The route's copy kept it, so every
// copy was refused before any I/O, and the message went back to the broker
// and through its handler again for ever: on Kafka it blocked its partition.
// The route now publishes such a copy once more without the reserved headers
// that are not its own.
func TestADeadLetterCopyGoesWithoutTheReservedHeadersItsDriverRefuses(t *testing.T) {
	for _, tc := range []struct {
		name string
		// limit is the MaxHeaderCount the broker advertises.
		limit int
	}{
		{name: "no header limit"},
		// The message's own three headers and the five are more than the
		// limit, and the own one that is left and the five are not.
		{name: "a limit the reserved headers took the copy past", limit: 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl, b := openFakeWith(t, fakeConfig{maxHeaders: tc.limit}, "orders", "orders.dlq")
			c := consume(t, cl, mq.ConsumerConfig{})
			dlq := consumeOn(t, cl, "orders.dlq", "audit")
			unknown := []string{mq.ReservedHeaderPrefix + "reply-to", mq.ReservedHeaderPrefix + "shard"}
			m := &mq.Message{Key: []byte("customer-7"), Body: []byte("body")}
			m.Headers.Set(unknown[0], []byte("answers"))
			m.Headers.Set("content-kind", []byte("order"))
			m.Headers.Set(unknown[1], []byte("7"))
			if err := cl.Publish(t.Context(), "orders", m); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			b.setRefuse(reservedHeaderRule)
			var calls atomic.Int64
			run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				calls.Add(1)
				return errors.New("undecodable")
			}), mq.WithMaxAttempts(1), mq.WithRetryBackoff(mq.ConstantBackoff(0)), mq.WithDeadLetter("orders.dlq"))
			waitFor(t, "the original to be acked or the route to count a failure", func() bool {
				st := c.Stats()
				return st.Acked > 0 || st.DeadLetterFailures > 0
			})
			st := c.Stats()
			if st.Acked != 1 || st.DeadLetterPublished != 1 || st.DeadLetterFailures != 0 || calls.Load() != 1 {
				t.Fatalf("Acked = %d, DeadLetterPublished = %d and DeadLetterFailures = %d after %d handler calls: "+
					"want the copy published and the original acked after one call",
					st.Acked, st.DeadLetterPublished, st.DeadLetterFailures, calls.Load())
			}
			d := receiveOne(t, dlq)
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled", err)
			}
			for _, k := range unknown {
				if v, ok := d.Headers.Get(k); ok {
					t.Errorf("the copy carries %s=%q, which its driver refuses", k, v)
				}
			}
			if v, _ := d.Headers.Get("content-kind"); string(v) != "order" || string(d.Key) != "customer-7" || string(d.Body) != "body" {
				t.Errorf("the copy has key %q, body %q and content-kind %q, want the message's own", d.Key, d.Body, v)
			}
			for _, k := range driverkit.ProvenanceHeaders() {
				if _, ok := d.Headers.Get(k); !ok {
					t.Errorf("the copy carries no %s", k)
				}
			}
			if err := d.Ack(); err != nil {
				t.Fatalf("acking the dead-lettered message: %v", err)
			}
		})
	}
}

// TestADeadLetterCopyIsPublishedAgainOnlyForAReservedHeader: the second
// publication, without the reserved headers that are not the route's, is for
// a copy that was refused for its arguments and has such a header. Another
// refusal says nothing about the headers, and an answer that leaves the
// outcome open may mean that the broker has the first copy already.
func TestADeadLetterCopyIsPublishedAgainOnlyForAReservedHeader(t *testing.T) {
	invalid := errcode.New(errcode.InvalidArgument, "fake: refused")
	shard := mq.ReservedHeaderPrefix + "shard"
	for _, tc := range []struct {
		name    string
		header  string
		answer  error
		publish int
	}{
		{"no reserved header to leave out", "content-kind", invalid, 1},
		{"a refusal that is not about the arguments", shard, mq.ErrMessageTooLarge, 1},
		{"an open outcome", shard, &mq.OpError{Code: mq.CodeInvalidArgument, Ambiguous: true, Err: invalid}, 1},
		{"a copy refused without them too", shard, invalid, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl, b := openFakeWith(t, fakeConfig{}, "orders", "orders.dlq")
			c := consume(t, cl, mq.ConsumerConfig{})
			m := &mq.Message{Body: []byte("body")}
			m.Headers.Set(tc.header, []byte("7"))
			if err := cl.Publish(t.Context(), "orders", m); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			b.setRefuse(func(int, *mq.Message) error { return tc.answer })
			before := b.nativeCalls()
			// The backoff outlasts the test, so the message is dead-lettered
			// once: the runner holds it until the run stops.
			run := startRun(t, c, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				return errors.New("undecodable")
			}), mq.WithMaxAttempts(1), mq.WithRetryBackoff(mq.ConstantBackoff(time.Hour)), mq.WithDeadLetter("orders.dlq"))
			waitFor(t, "the route to count a failure", func() bool { return c.Stats().DeadLetterFailures > 0 })
			if err := run.stop(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want context.Canceled", err)
			}
			if n := b.nativeCalls() - before; n != tc.publish {
				t.Errorf("the route published %d copies, want %d", n, tc.publish)
			}
			st := c.Stats()
			if st.DeadLetterFailures != 1 || st.DeadLetterPublished != 0 || st.Acked != 0 {
				t.Errorf("DeadLetterFailures = %d, DeadLetterPublished = %d and Acked = %d, want the one failure and no ack",
					st.DeadLetterFailures, st.DeadLetterPublished, st.Acked)
			}
			if got := b.counts("orders", "billing"); !got.conserved() || got.requeued != 1 {
				t.Errorf("the message was not given back once: %+v", got)
			}
		})
	}
}

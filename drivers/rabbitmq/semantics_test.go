package rabbitmq_test

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
	"github.com/iqhive/iqmq/internal/rabbit/confirm"
	"github.com/iqhive/iqmq/internal/rabbit/delay"
)

// TestTopologyMapping is the naming, checked against what the broker really
// holds rather than against the derivation that produced it.
//
// The derivation is already pinned in `internal/rabbit`; what this adds is
// that the driver DECLARES what it derived, with the arguments the specification asks for,
// and in an order that works: the dead-letter exchange has to exist before the
// queue that names it, because RabbitMQ accepts a queue whose
// `x-dead-letter-exchange` does not exist and then drops every dead-lettered
// message silently.
func TestTopologyMapping(t *testing.T) {
	broker, client := openFake(t, func(c *rq.Config) {
		c.Prefix, c.Declare, c.DeadLetter = "iqmq.", true, true
	})
	consumeOn(t, client, "orders", "workers")

	q, ok := broker.Queue("iqmq.orders.workers")
	if !ok {
		t.Fatalf("the subscription's queue was not declared; the broker holds %v", queueNames(broker))
	}
	if got := q.Args["x-queue-type"]; got != "quorum" {
		t.Errorf("x-queue-type = %v, want quorum: the specification asks for a quorum queue per <topic>.<subscription>", got)
	}
	if got := q.Args["x-dead-letter-exchange"]; got != "iqmq.orders.workers.dlx" {
		t.Errorf("x-dead-letter-exchange = %v", got)
	}
	if _, ok := broker.Queue("iqmq.orders.workers.dlq"); !ok {
		t.Errorf("the dead-letter queue was not declared; the broker holds %v", queueNames(broker))
	}
	ex, ok := broker.Exchange("iqmq.orders")
	if !ok {
		t.Fatal("the topic's exchange was not declared")
	}
	if ex.Kind != "topic" {
		t.Errorf("the exchange is %q, want topic", ex.Kind)
	}
	bound := false
	for _, b := range ex.Bindings {
		if b.Queue == "iqmq.orders.workers" && b.Key == "orders" {
			bound = true
		}
	}
	if !bound {
		t.Errorf("the queue is not bound to the exchange with the topic as the routing key: %+v", ex.Bindings)
	}
}

// TestNoHiddenCreation is the rule, and the test is that the driver REFUSES
// rather than that it happens not to declare.
//
// A driver that merely omitted the declaration would open successfully and
// then consume nothing for ever, which is indistinguishable from an idle
// topic. The passive declare is what turns that into an error at open.
func TestNoHiddenCreation(t *testing.T) {
	broker, client := openFake(t, func(c *rq.Config) { c.Declare = false })
	_, err := client.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers"})
	if err == nil {
		t.Fatal("a consumer opened against a queue nobody declared: the API forbids creating it, and opening successfully would leave the caller waiting for ever on a queue that does not exist")
	}
	if code := mq.CodeOf(err); code != mq.CodeNotFound {
		t.Fatalf("the refusal carries %v, want %v: %v", code, mq.CodeNotFound, err)
	}
	if len(broker.Queues()) != 0 {
		t.Errorf("the broker holds %v: nothing may be created", queueNames(broker))
	}
	// And the positive direction, so the test is not satisfied by a driver
	// that refuses everything.
	_, client2 := openFake(t, func(c *rq.Config) { c.Declare = true })
	if _, err := client2.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers"}); err != nil {
		t.Fatalf("a consumer with Declare on was refused: %v", err)
	}
}

// TestPublishRoundTrip is the ordinary path, end to end through the driver and
// the fake: publish, receive, acknowledge.
func TestPublishRoundTrip(t *testing.T) {
	broker, client := openFake(t, declaring)
	cons := consumeOn(t, client, "orders", "workers")
	pub := publishOn(t, client, "orders")

	m := &mq.Message{Body: []byte("hello"), Key: []byte("k1")}
	m.Headers.Add("trace", []byte("abc"))
	if err := pub.Publish(t.Context(), m); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	d := receiveOne(t, cons)
	if string(d.Body) != "hello" {
		t.Errorf("body = %q", d.Body)
	}
	if string(d.Key) != "k1" {
		t.Errorf("key = %q, want k1: with the key in a header it has to come back from the header", d.Key)
	}
	if got, ok := d.Headers.Get("trace"); !ok || string(got) != "abc" {
		t.Errorf("header trace = %q (present=%v)", got, ok)
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("acknowledging: %v", err)
	}
	broker.Sync()
	if settled := broker.Settlements(); len(settled) != 1 || settled[0].Kind != rabbitfake.SettleAck {
		t.Fatalf("the broker recorded %+v, want one ack", settled)
	}
}

// TestOnlyAHeaderKeyIsBoundedTo255Bytes is the one header ceiling AMQP 0-9-1
// has: a field-table key is a shortstr, at most 255 bytes, and its value is a
// longstr with no such bound.
//
// The driver advertised MaxHeaderBytes = 255 for the key's ceiling and refused
// any one header whose key and value together passed it, so a bearer token or
// a baggage header over about 240 bytes was refused with MessageTooLarge,
// though the protocol carries it. The root defines MaxHeaderBytes as the whole
// header set, for which the protocol sets no number, so nothing is
// advertised; a long value and a header set over 255 bytes go through, and
// only a key over 255 bytes is refused, before any I/O, with MessageTooLarge.
func TestOnlyAHeaderKeyIsBoundedTo255Bytes(t *testing.T) {
	_, client := openFake(t, declaring)
	if lim := client.Capabilities().Limit(mq.LimitMaxHeaderBytes); lim.Known {
		t.Errorf("MaxHeaderBytes is advertised as %d: it is the whole header set, for which AMQP 0-9-1 sets no number", lim.Value)
	}
	cons := consumeOn(t, client, "orders", "workers")
	pub := publishOn(t, client, "orders")

	m := &mq.Message{Body: []byte("b")}
	m.Headers.Add("authorization", []byte(strings.Repeat("t", 300)))
	m.Headers.Add(strings.Repeat("k", 255), []byte("v"))
	for i := range 4 {
		m.Headers.Add("baggage-"+strconv.Itoa(i), []byte(strings.Repeat("b", 100)))
	}
	if err := pub.Publish(t.Context(), m); err != nil {
		t.Fatalf("publishing a 300-byte header value, a 255-byte key and 4 headers of 100 bytes: %v", err)
	}
	d := receiveOne(t, cons)
	for k, want := range m.Headers.All() {
		if got, ok := d.Headers.Get(k); !ok || !bytes.Equal(got, want) {
			t.Errorf("the header %.20q... came back as %d bytes (present %v), want %d", k, len(got), ok, len(want))
		}
	}
	if err := d.Ack(); err != nil {
		t.Fatal(err)
	}

	long := &mq.Message{Body: []byte("b")}
	long.Headers.Add(strings.Repeat("k", 256), []byte("v"))
	if err := pub.Publish(t.Context(), long); mq.CodeOf(err) != mq.CodeMessageTooLarge {
		t.Errorf("publishing a 256-byte header key = %v (code %v), want CodeMessageTooLarge: a field-table key "+
			"is a shortstr", err, mq.CodeOf(err))
	}
}

// TestAHeaderKeyIsBoundedInEveryMetadataMode is what each metadata mode does
// with a header key the field table cannot hold, as the driver page states it:
// a 256-byte key is one byte over a shortstr, which MetadataNativeStrict and
// MetadataAdaptive refuse, MetadataLenientDrop drops and counts, and
// MetadataPortableEnvelope carries in the envelope; a 300-byte key is over the
// envelope's own 256 bytes too, and every mode refuses it.
func TestAHeaderKeyIsBoundedInEveryMetadataMode(t *testing.T) {
	_, client := openFake(t, declaring)
	for _, tc := range []struct {
		mode mq.MetadataMode
		// published is whether the 256-byte key's message is published,
		// and arrives is whether the key arrives with it.
		published, arrives bool
	}{
		{mq.MetadataNativeStrict, false, false},
		{mq.MetadataAdaptive, false, false},
		{mq.MetadataLenientDrop, true, false},
		{mq.MetadataPortableEnvelope, true, true},
	} {
		t.Run(tc.mode.String(), func(t *testing.T) {
			sub := "workers-" + strconv.Itoa(int(tc.mode))
			cons := consumeOnWith(t, client, "orders", sub, func(c *mq.ConsumerConfig) { c.Metadata = tc.mode })
			pub, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: tc.mode})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = pub.Close() })
			keyed := func(n int) *mq.Message {
				m := &mq.Message{Body: []byte("b")}
				m.Headers.Add(strings.Repeat("k", n), []byte("v"))
				return m
			}
			if err := pub.Publish(t.Context(), keyed(300)); mq.CodeOf(err) != mq.CodeMessageTooLarge {
				t.Errorf("a 300-byte key = %v (code %v), want CodeMessageTooLarge", err, mq.CodeOf(err))
			}
			err = pub.Publish(t.Context(), keyed(256))
			if published := err == nil; published != tc.published {
				t.Fatalf("a 256-byte key = %v (code %v), want published %v", err, mq.CodeOf(err), tc.published)
			}
			if !tc.published {
				if mq.CodeOf(err) != mq.CodeMessageTooLarge {
					t.Errorf("a 256-byte key = %v, want CodeMessageTooLarge", err)
				}
				return
			}
			d := receiveOne(t, cons)
			if _, ok := d.Headers.Get(strings.Repeat("k", 256)); ok != tc.arrives {
				t.Errorf("the 256-byte key arrived %v, want %v", ok, tc.arrives)
			}
		})
	}
}

// TestAShortstrPropertyIsBoundedInEveryMetadataMode is what each metadata mode
// does with a property AMQP 0-9-1 carries as a shortstr, at most 255 bytes:
// the identifier, the content type and encoding, the correlation ID and the
// reply-to address. amqp091 cannot encode a longer one and answers it by
// closing the whole connection, so the publication was reported ambiguous,
// every handle on the connection reconnected and every publication in flight
// on it became ambiguous too. MetadataNativeStrict and MetadataLenientDrop,
// which drops only headers, refuse it with MessageTooLarge before any I/O;
// MetadataPortableEnvelope and MetadataAdaptive carry it in the envelope. 255
// bytes go through in every mode.
func TestAShortstrPropertyIsBoundedInEveryMetadataMode(t *testing.T) {
	broker, client := openFake(t, declaring)
	b := backendOf(t, client)
	props := []struct {
		name  string
		field func(m *mq.Message) *string
	}{
		{"identifier", func(m *mq.Message) *string { return &m.ID }},
		{"content type", func(m *mq.Message) *string { return &m.Properties.ContentType }},
		{"content encoding", func(m *mq.Message) *string { return &m.Properties.ContentEncoding }},
		{"correlation ID", func(m *mq.Message) *string { return &m.Properties.CorrelationID }},
		{"reply-to address", func(m *mq.Message) *string { return &m.Properties.ReplyTo }},
	}
	for _, tc := range []struct {
		mode    mq.MetadataMode
		carried bool
	}{
		{mq.MetadataNativeStrict, false},
		{mq.MetadataAdaptive, true},
		{mq.MetadataLenientDrop, false},
		{mq.MetadataPortableEnvelope, true},
	} {
		t.Run(tc.mode.String(), func(t *testing.T) {
			sub := "workers-" + strconv.Itoa(int(tc.mode))
			cons := consumeOnWith(t, client, "orders", sub, func(c *mq.ConsumerConfig) { c.Metadata = tc.mode })
			pub, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: tc.mode})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = pub.Close() })
			for _, p := range props {
				for _, n := range []int{255, 256} {
					restores, conn := rq.RestoresForTest(b), broker.LastConnection()
					v := strings.Repeat("p", n)
					m := &mq.Message{Body: []byte("b")}
					*p.field(m) = v
					err := pub.Publish(t.Context(), m)
					switch {
					case n == 255 || tc.carried:
						if err != nil {
							t.Fatalf("publishing a %d-byte %s: %v", n, p.name, err)
						}
						d := receiveOne(t, cons)
						if got := *p.field(&d.Message); got != v {
							t.Errorf("the %d-byte %s came back as %d bytes", n, p.name, len(got))
						}
						if err := d.Ack(); err != nil {
							t.Fatal(err)
						}
					case mq.CodeOf(err) != mq.CodeMessageTooLarge || mq.IsAmbiguous(err):
						t.Errorf("publishing a %d-byte %s = %v (code %v, ambiguous %v), want CodeMessageTooLarge "+
							"before any I/O: AMQP 0-9-1 carries it as a shortstr", n, p.name, err, mq.CodeOf(err),
							mq.IsAmbiguous(err))
					}
					if got := rq.RestoresForTest(b); got != restores || conn.IsClosed() {
						t.Fatalf("publishing a %d-byte %s cost the connection: restores %d to %d", n, p.name,
							restores, got)
					}
				}
			}
		})
	}
}

// TestACallersCCOrBCCHeaderIsRefusedBeforeAnyIO is a header RabbitMQ reads.
// It takes `CC` and `BCC`, as they are spelt, as more routing keys, and only
// in an array; the driver writes a header value as a byte array, so RabbitMQ
// answered 406 PRECONDITION_FAILED, which closed the publisher's channel, and
// the publication was reported ambiguous with every other one in flight on the
// channel, though the broker had refused it. MetadataNativeStrict refuses it
// with Unsupported before any I/O, MetadataLenientDrop drops it, and
// MetadataPortableEnvelope and MetadataAdaptive carry it in the envelope. A
// `cc` header is not read and goes through.
func TestACallersCCOrBCCHeaderIsRefusedBeforeAnyIO(t *testing.T) {
	_, client := openFake(t, declaring)
	b := backendOf(t, client)
	for _, tc := range []struct {
		mode mq.MetadataMode
		// published is whether a CC or BCC header's message is published,
		// and arrives is whether the header arrives with it.
		published, arrives bool
	}{
		{mq.MetadataNativeStrict, false, false},
		{mq.MetadataAdaptive, true, true},
		{mq.MetadataLenientDrop, true, false},
		{mq.MetadataPortableEnvelope, true, true},
	} {
		t.Run(tc.mode.String(), func(t *testing.T) {
			sub := "workers-" + strconv.Itoa(int(tc.mode))
			cons := consumeOnWith(t, client, "orders", sub, func(c *mq.ConsumerConfig) { c.Metadata = tc.mode })
			pub, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: tc.mode})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = pub.Close() })
			for _, key := range []string{"CC", "BCC", "cc"} {
				repairs := rq.ChannelRepairsForTest(b)
				m := &mq.Message{Body: []byte("b-" + key)}
				m.Headers.Add(key, []byte("audit"))
				m.Headers.Add("trace", []byte("t-1"))
				err := pub.Publish(t.Context(), m)
				read := key != "cc"
				if published := err == nil; published != (tc.published || !read) {
					t.Fatalf("a %s header = %v (code %v, ambiguous %v), want published %v", key, err,
						mq.CodeOf(err), mq.IsAmbiguous(err), tc.published || !read)
				}
				switch {
				case err != nil:
					if mq.CodeOf(err) != mq.CodeUnsupported || mq.IsAmbiguous(err) {
						t.Errorf("a %s header = %v (code %v, ambiguous %v), want CodeUnsupported before any I/O",
							key, err, mq.CodeOf(err), mq.IsAmbiguous(err))
					}
				default:
					d := receiveOne(t, cons)
					if _, ok := d.Headers.Get(key); ok != (tc.arrives || !read) {
						t.Errorf("the %s header arrived %v, want %v", key, ok, tc.arrives || !read)
					}
					if v, _ := d.Headers.Get("trace"); string(v) != "t-1" {
						t.Errorf("the trace header beside %s arrived as %q", key, v)
					}
					if err := d.Ack(); err != nil {
						t.Fatal(err)
					}
				}
				if got := rq.ChannelRepairsForTest(b); got != repairs {
					t.Fatalf("publishing a %s header cost the publisher's channel: repairs %d to %d", key, repairs, got)
				}
			}
		})
	}
}

// TestACallersDeliveryCountHeaderIsRefusedBeforeAnyIO is a header RabbitMQ
// writes. It counts a message's deliveries in `x-delivery-count` and, from
// 4.3, `x-acquired-count`, and the driver reads both as the broker's count
// and hands neither back, so a caller's header under either name was
// published under MetadataNativeStrict and lost without a word (hunt 10,
// ra10-11, measured on 3.13.7, 4.2.9 and 4.3.5). It is refused as a CC header
// is now: with Unsupported before any I/O under MetadataNativeStrict, dropped
// under MetadataLenientDrop, and carried in the envelope under
// MetadataPortableEnvelope and MetadataAdaptive.
func TestACallersDeliveryCountHeaderIsRefusedBeforeAnyIO(t *testing.T) {
	_, client := openFake(t, declaring)
	for _, tc := range []struct {
		mode               mq.MetadataMode
		published, arrives bool
	}{
		{mq.MetadataNativeStrict, false, false},
		{mq.MetadataAdaptive, true, true},
		{mq.MetadataLenientDrop, true, false},
		{mq.MetadataPortableEnvelope, true, true},
	} {
		t.Run(tc.mode.String(), func(t *testing.T) {
			sub := "workers-" + strconv.Itoa(int(tc.mode))
			cons := consumeOnWith(t, client, "orders", sub, func(c *mq.ConsumerConfig) { c.Metadata = tc.mode })
			pub, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: tc.mode})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = pub.Close() })
			for _, key := range []string{rq.DeliveryCountHeader, rq.AcquiredCountHeader} {
				m := &mq.Message{Body: []byte("b-" + key)}
				m.Headers.Add(key, []byte("50"))
				err := pub.Publish(t.Context(), m)
				if published := err == nil; published != tc.published {
					t.Fatalf("a %s header = %v (code %v), want published %v", key, err, mq.CodeOf(err), tc.published)
				}
				if err != nil {
					if mq.CodeOf(err) != mq.CodeUnsupported || mq.IsAmbiguous(err) {
						t.Errorf("a %s header = %v (code %v, ambiguous %v), want CodeUnsupported before any I/O",
							key, err, mq.CodeOf(err), mq.IsAmbiguous(err))
					}
					continue
				}
				d := receiveOne(t, cons)
				if v, ok := d.Headers.Get(key); ok != tc.arrives || (ok && string(v) != "50") {
					t.Errorf("the %s header arrived %v (%q), want %v", key, ok, v, tc.arrives)
				}
				if d.Info().Attempt != 1 {
					t.Errorf("a %s header made the first delivery's Attempt %d, want 1", key, d.Info().Attempt)
				}
				if err := d.Ack(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// TestAdaptiveEnvelopesOnlyWhatTheNativeMappingRefuses is MetadataAdaptive's
// half of the two tests above, read by a consumer that does not unwrap: a
// message with a property over a shortstr or a `CC` or `BCC` header arrives as
// an envelope, with none of its metadata native, and one whose metadata fits
// arrives native. Under Adaptive they were refused, unless something else,
// such as a repeated header, made the kit envelope the message, when they were
// carried (review 11, N1 and B2).
func TestAdaptiveEnvelopesOnlyWhatTheNativeMappingRefuses(t *testing.T) {
	_, client := openFake(t, declaring)
	cons := consumeOn(t, client, "orders", "workers")
	pub, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Metadata: mq.MetadataAdaptive})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pub.Close() })
	header := func(k string) *mq.Message {
		m := &mq.Message{Body: []byte("b")}
		m.Headers.Add(k, []byte("audit"))
		return m
	}
	for _, tc := range []struct {
		name      string
		m         *mq.Message
		enveloped bool
	}{
		{"a 255-byte correlation ID", &mq.Message{Body: []byte("b"), Properties: mq.Properties{CorrelationID: strings.Repeat("c", 255)}}, false},
		{"a 256-byte correlation ID", &mq.Message{Body: []byte("b"), Properties: mq.Properties{CorrelationID: strings.Repeat("c", 256)}}, true},
		{"a 256-byte identifier", &mq.Message{Body: []byte("b"), ID: strings.Repeat("i", 256)}, true},
		{"a CC header", header("CC"), true},
		{"a BCC header", header("BCC"), true},
		{"a cc header", header("cc"), false},
	} {
		if err := pub.Publish(t.Context(), tc.m); err != nil {
			t.Fatalf("%s under MetadataAdaptive: %v", tc.name, err)
		}
		d := receiveOne(t, cons)
		if enveloped := string(d.Body) != "b"; enveloped != tc.enveloped {
			t.Errorf("%s arrived enveloped %v, want %v", tc.name, enveloped, tc.enveloped)
		}
		if tc.enveloped && (d.Headers.Len() != 0 || d.Properties.CorrelationID != "" || d.ID != "") {
			t.Errorf("%s arrived enveloped with native metadata: %d headers, a %d-byte correlation ID, a %d-byte ID",
				tc.name, d.Headers.Len(), len(d.Properties.CorrelationID), len(d.ID))
		}
		if err := d.Ack(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestAHeaderSetPastTheFrameSizeIsRefusedBeforeAnyIO is the bound AMQP 0-9-1
// does put on the header set: the headers travel in the content header frame
// with the other properties, and RabbitMQ answers a frame larger than the
// negotiated frame size with 501 FRAME_ERROR, which closes the CONNECTION and
// every publisher and consumer on it.
//
// Three header values of 50 KB do it at the default frame size of 131072
// bytes, now that a value is no longer held to 255 bytes. The driver works the
// frame out before it writes and refuses one that does not fit with
// MessageTooLarge, so the connection stays up and the publisher goes on. The
// boundary is exact: at a frame size of 4096 the largest header the driver
// takes arrives in a frame of exactly 4036 octets, the frame size less its
// header and end and less the 52 octets a requeue adds on RabbitMQ 4.3, and
// one byte more is refused.
func TestAHeaderSetPastTheFrameSizeIsRefusedBeforeAnyIO(t *testing.T) {
	t.Run("default frame size", func(t *testing.T) {
		broker, client := openFake(t, declaring)
		b := backendOf(t, client)
		cons := consumeOn(t, client, "orders", "workers")
		pub := publishOn(t, client, "orders")
		big := &mq.Message{Body: []byte("b")}
		for i := range 3 {
			big.Headers.Add("big-"+strconv.Itoa(i), bytes.Repeat([]byte("x"), 50_000))
		}
		restores := rq.RestoresForTest(b)
		err := pub.Publish(t.Context(), big)
		if mq.CodeOf(err) != mq.CodeMessageTooLarge || mq.IsAmbiguous(err) {
			t.Fatalf("publishing three 50 KB headers = %v (code %v, ambiguous %v), want CodeMessageTooLarge "+
				"before any I/O: the header frame is larger than the negotiated 131072 bytes",
				err, mq.CodeOf(err), mq.IsAmbiguous(err))
		}
		fits := &mq.Message{Body: []byte("b")}
		for i := range 2 {
			fits.Headers.Add("big-"+strconv.Itoa(i), bytes.Repeat([]byte("x"), 50_000))
		}
		if err := pub.Publish(t.Context(), fits); err != nil {
			t.Fatalf("publishing two 50 KB headers after the refusal: %v", err)
		}
		d := receiveOne(t, cons)
		if got, _ := d.Headers.Get("big-1"); len(got) != 50_000 {
			t.Errorf("the publication that fitted arrived with a %d-byte header, want 50000", len(got))
		}
		if got := rq.RestoresForTest(b); got != restores || broker.LastConnection().IsClosed() {
			t.Errorf("the refusal cost the connection: restores %d to %d, closed %v", restores, got, broker.LastConnection().IsClosed())
		}
	})
	t.Run("boundary", func(t *testing.T) {
		broker, client := openFakeWith(t, rabbitfake.Config{FrameMax: 4096}, declaring)
		consumeOn(t, client, "orders", "workers")
		pub := publishOn(t, client, "orders")
		publish := func(n int) error {
			m := &mq.Message{Body: []byte("b")}
			m.Headers.Add("h", make([]byte, n))
			return pub.Publish(t.Context(), m)
		}
		// fits is a header the frame takes and over one it does not; the
		// search keeps it so.
		fits, over := 3000, 4096
		for over-fits > 1 {
			mid := (fits + over) / 2
			switch err := publish(mid); {
			case err == nil:
				fits = mid
			case mq.CodeOf(err) == mq.CodeMessageTooLarge && !mq.IsAmbiguous(err):
				over = mid
			default:
				t.Fatalf("publishing a %d-byte header at a frame size of 4096 = %v (code %v): want it published "+
					"or refused with MessageTooLarge before any I/O", mid, err, mq.CodeOf(err))
			}
		}
		broker.Sync()
		largest := 0
		for _, p := range broker.Ready("orders.workers") {
			if v, ok := p.Headers["h"].([]byte); ok && len(v) == fits {
				largest = p.HeaderFrame
			}
		}
		if want := 4096 - 8 - 52; largest != want {
			t.Errorf("the largest header the driver took, %d bytes, arrived in a header frame of %d octets, "+
				"want exactly %d: the driver's frame arithmetic is off by %d", fits, largest, want, want-largest)
		}
	})
}

// TestPrefetchBoundsTheUnacknowledged is the specification's `Qos(prefetch)` and the
// backpressure the whole consume path rests on.
//
// The order in which the driver sends the two frames is what this really
// checks: RabbitMQ applies a prefetch to the consumers started AFTER it, so a
// driver that consumed before it set the QoS would have an unbounded consumer
// for its whole life and the ring would be the only bound — which means the
// broker's own flow control never sees a slow consumer.
func TestPrefetchBoundsTheUnacknowledged(t *testing.T) {
	broker, client := openFake(t, declaring)
	cons := consumeOnWith(t, client, "orders", "workers", func(c *mq.ConsumerConfig) { c.Prefetch = 3 })
	pub := publishOn(t, client, "orders")
	for i := range 10 {
		if err := pub.Publish(t.Context(), &mq.Message{Body: []byte{byte('a' + i)}}); err != nil {
			t.Fatalf("publishing %d: %v", i, err)
		}
	}
	// Receive one and hold it: the broker may then have at most the prefetch
	// outstanding at this consumer.
	d := receiveOne(t, cons)
	broker.Sync()
	// The consumer's channel is not the last one opened -- the driver opens a
	// throwaway channel for the declarations and one per publisher -- so the
	// prefetch is looked for rather than assumed.
	found := false
	for _, ch := range broker.Channels() {
		if n, _ := ch.Prefetch(); n == 3 {
			found = true
		}
	}
	if !found {
		t.Errorf("no channel has a prefetch of 3: the QoS was not sent")
	}
	unacked := 0
	for _, ch := range broker.Channels() {
		unacked += ch.Unacked()
	}
	if unacked > 3 {
		t.Fatalf("%d deliveries are unacknowledged with a prefetch of 3: the QoS was not applied before the consume", unacked)
	}
	if err := d.Ack(); err != nil {
		t.Fatal(err)
	}
}

// TestNackRequeueRedelivers is the immediate negative settlement, and the
// attempt count that comes with it.
func TestNackRequeueRedelivers(t *testing.T) {
	broker, client := openFake(t, declaring)
	cons := consumeOn(t, client, "orders", "workers")
	pub := publishOn(t, client, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	first := receiveOne(t, cons)
	if first.Info().Attempt != 1 {
		t.Errorf("the first delivery reports Attempt %d, want 1", first.Info().Attempt)
	}
	if err := first.Nack(); err != nil {
		t.Fatalf("nacking: %v", err)
	}
	second := receiveOne(t, cons)
	if !second.Info().Redelivered {
		t.Error("the redelivery is not marked redelivered")
	}
	if got := second.Info().Attempt; got != 2 {
		t.Errorf("the redelivery reports Attempt %d, want 2: x-delivery-count is the attempt counter and a quorum queue is what carries it", got)
	}
	if err := second.Ack(); err != nil {
		t.Fatal(err)
	}
	_ = broker
}

// TestDropIsAnAckAndNotANack is the mapping that looks wrong and is right.
//
// Drop destroys the message. `basic.ack` is the frame that removes a
// message from a queue without routing it anywhere; `basic.nack{requeue=false}`
// would DEAD-LETTER it whenever the queue has a dead-letter exchange, which is
// the opposite of destroying it. So Drop is an ack, and this is what would
// fail if somebody "fixed" it to a nack.
func TestDropIsAnAckAndNotANack(t *testing.T) {
	broker, client := openFake(t, func(c *rq.Config) { c.Declare, c.DeadLetter = true, true })
	cons := consumeOn(t, client, "orders", "workers")
	pub := publishOn(t, client, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	d := receiveOne(t, cons)
	if err := d.Nack(mq.NackDrop()); err != nil {
		t.Fatalf("dropping: %v", err)
	}
	broker.Sync()
	if dl := broker.DeadLettered(); len(dl) != 0 {
		t.Fatalf("a dropped message was dead-lettered to %+v: Drop destroys the message, and a nack with requeue=false would route it", dl)
	}
	settled := broker.Settlements()
	if len(settled) != 1 || settled[0].Kind != rabbitfake.SettleAck {
		t.Fatalf("the broker recorded %+v, want one ack", settled)
	}
}

// TestDeadLetterRoutesToTheDLQ is the dead-letter action and the specification's
// `<queue>.dlq`.
func TestDeadLetterRoutesToTheDLQ(t *testing.T) {
	broker, client := openFake(t, func(c *rq.Config) { c.Declare, c.DeadLetter = true, true })
	cons := consumeOn(t, client, "orders", "workers")
	pub := publishOn(t, client, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("poison")}); err != nil {
		t.Fatal(err)
	}
	d := receiveOne(t, cons)
	if err := d.Nack(mq.NackDeadLetter()); err != nil {
		t.Fatalf("dead-lettering: %v", err)
	}
	broker.Sync()
	dl := broker.DeadLettered()
	if len(dl) != 1 {
		t.Fatalf("the broker recorded %d dead-letter hops, want 1", len(dl))
	}
	if dl[0].Exchange != "orders.workers.dlx" || dl[0].Reason != rabbitfake.DeathRejected {
		t.Errorf("the hop went to %q for %q", dl[0].Exchange, dl[0].Reason)
	}
	if got := broker.Ready("orders.workers.dlq"); len(got) != 1 || string(got[0].Body) != "poison" {
		t.Errorf("the dead-letter queue holds %d messages", len(got))
	}
}

// TestDeadLetterIsRefusedWithoutARoute is the rule for a driver that cannot
// honour a nack's action: ErrUnsupported, and NOTHING settled.
//
// The second half is the one that matters. A driver that refused the action and
// acknowledged the delivery anyway would have destroyed the message while
// telling the caller it had not acted.
func TestDeadLetterIsRefusedWithoutARoute(t *testing.T) {
	broker, client := openFake(t, declaring)
	cons := consumeOn(t, client, "orders", "workers")
	pub := publishOn(t, client, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	d := receiveOne(t, cons)
	err := d.Nack(mq.NackDeadLetter())
	if !errors.Is(err, mq.ErrUnsupported) {
		t.Fatalf("a dead-letter nack with no route = %v, want ErrUnsupported", err)
	}
	broker.Sync()
	if settled := broker.Settlements(); len(settled) != 0 {
		t.Fatalf("the refused settlement settled something: %+v", settled)
	}
	// The delivery is still settleable, which is what makes the refusal
	// recoverable: the core's own policy can take over.
	if err := d.Nack(); err != nil {
		t.Fatalf("the delivery was not settleable after the refusal: %v", err)
	}
}

// TestDelayedNackParksAndDeadLettersBack is the specification's `ttldlx` arm,
// end to end.
//
// What it proves is the whole mechanism: a delay queue is declared with the
// bucket's TTL, the message is published into it, the ORIGINAL is
// acknowledged only after the parked copy is confirmed, and the broker
// dead-letters it back to this subscription's own queue when the clock
// advances.
func TestDelayedNackParksAndDeadLettersBack(t *testing.T) {
	broker, client := openFake(t, func(c *rq.Config) {
		c.Declare, c.DeadLetter = true, true
		c.DelayKind = delay.TTLDLX
	})
	cons := consumeOn(t, client, "orders", "workers")
	pub := publishOn(t, client, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("retry-me")}); err != nil {
		t.Fatal(err)
	}
	d := receiveOne(t, cons)
	if err := d.Nack(mq.NackDelay(3 * time.Second)); err != nil {
		t.Fatalf("a delayed nack: %v", err)
	}
	broker.Sync()

	// The bucket: the default ladder doubles from 100 ms, so a three-second
	// delay is granted the 3.2-second bucket and the queue is named after it.
	const bucket = "orders.workers.delay.3200"
	q, ok := broker.Queue(bucket)
	if !ok {
		t.Fatalf("the delay queue %q was not declared; the broker holds %v", bucket, queueNames(broker))
	}
	if got := q.Args["x-message-ttl"]; got != int64(3200) {
		t.Errorf("x-message-ttl = %v, want 3200", got)
	}
	if got := q.Args["x-dead-letter-exchange"]; got != "" {
		t.Errorf("x-dead-letter-exchange = %v, want the default exchange: the topic's exchange would fan the redelivery out to every subscription", got)
	}
	if got := q.Args["x-dead-letter-routing-key"]; got != "orders.workers" {
		t.Errorf("x-dead-letter-routing-key = %v, want the subscription's own queue", got)
	}
	if got := broker.Ready(bucket); len(got) != 1 {
		t.Fatalf("the delay queue holds %d messages, want 1", len(got))
	}

	// Nothing comes back before the TTL elapses, which is the half a test
	// that only advanced the clock would not prove.
	broker.Advance(2 * time.Second)
	if got := broker.Ready("orders.workers"); len(got) != 0 {
		t.Fatalf("the message came back after 2s of a 3.2s delay: %d in the queue", len(got))
	}
	broker.Advance(2 * time.Second)
	again := receiveOne(t, cons)
	if string(again.Body) != "retry-me" {
		t.Fatalf("the redelivered body is %q", again.Body)
	}
	if err := again.Ack(); err != nil {
		t.Fatal(err)
	}
}

// TestDelayedNackUsesThePluginWhenItIsDetected is the other arm and
// the detection the specification asks for.
//
// The two halves are both here: with the plugin installed the driver upgrades
// from the fallback and publishes to the delayed exchange with an `x-delay`
// header and NO delay queue at all; without it, the fallback is what runs.
func TestDelayedNackUsesThePluginWhenItIsDetected(t *testing.T) {
	broker, client := openFakeWith(t,
		rabbitfake.Config{DelayedMessagePlugin: true},
		func(c *rq.Config) {
			c.Declare, c.DeadLetter, c.DetectDelayPlugin = true, true, true
		})
	cons := consumeOn(t, client, "orders", "workers")
	pub := publishOn(t, client, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("later")}); err != nil {
		t.Fatal(err)
	}
	d := receiveOne(t, cons)
	if err := d.Nack(mq.NackDelay(3 * time.Second)); err != nil {
		t.Fatalf("a delayed nack: %v", err)
	}
	broker.Sync()
	if _, ok := broker.Queue("orders.workers.delay.3200"); ok {
		t.Error("the plugin arm declared a delay queue: the exchange holds the message and no queue is needed")
	}
	delayed := broker.Delayed()
	if len(delayed) != 1 {
		t.Fatalf("the broker is holding %d delayed messages, want 1", len(delayed))
	}
	if got := delayed[0].Headers["x-delay"]; got != int64(3000) {
		t.Errorf("x-delay = %v, want 3000: the plugin arm's delay is exact", got)
	}
	broker.Advance(3 * time.Second)
	again := receiveOne(t, cons)
	if err := again.Ack(); err != nil {
		t.Fatal(err)
	}
}

// TestDelayPluginDetectionIsNegativeWhenAbsent is the other direction of the
// detection, and it is the one that decides the default.
//
// answer is "plugin when detected, TTL+DLX fallback", and the
// fallback is the default precisely because the plugin is not in the official
// image. A driver that claimed the plugin without probing would fail at open
// against a stock broker.
func TestDelayPluginDetectionIsNegativeWhenAbsent(t *testing.T) {
	_, client := openFakeWith(t,
		rabbitfake.Config{DelayedMessagePlugin: false},
		func(c *rq.Config) { c.Declare, c.DetectDelayPlugin = true, true })
	b, ok := rq.BackendForTest(client)
	if !ok {
		t.Fatal("the client's Native is not this driver's backend")
	}
	facts := rq.FactsForTest(b)
	if !contains(facts, "delayplugin=false") {
		t.Errorf("the detection reported %s, want delayplugin=false", facts)
	}
	if !contains(facts, "delaykind=ttldlx") {
		t.Errorf("the driver did not fall back: %s", facts)
	}
	// And the capability table says so, which is what a caller reads.
	if s := client.Capabilities().Support(mq.FeatureScheduledPublish); s.Level != mq.Unsupported {
		t.Errorf("FeatureScheduledPublish is %v without the plugin: there is no other way to schedule a publication on this broker", s.Level)
	}
}

// TestAScheduledPublicationIsRefusedEvenWithThePlugin is the claim the
// detection used to make and nothing honoured.
//
// With the delayed-message plugin detected, the table claimed a scheduled
// publication and the driver accepted Delay and DeliverAt, but nothing set
// `x-delay` or routed through `<exchange>.delayed`: the message went to the
// topic's own exchange and every subscriber received it at once, an hour
// early. Routing it through `<exchange>.delayed` would not have worked
// either, because that exchange is bound to each subscription's queue by the
// queue's NAME, which is what keeps a delayed redelivery with the one
// subscription that nacked it. So the claim is withdrawn, the core refuses
// both options before any I/O, and the driver refuses them itself for a
// caller of its SPI.
func TestAScheduledPublicationIsRefusedEvenWithThePlugin(t *testing.T) {
	broker, client := openFakeWith(t,
		rabbitfake.Config{DelayedMessagePlugin: true},
		func(c *rq.Config) { c.Declare, c.DetectDelayPlugin = true, true })
	b := backendOf(t, client)
	if facts := rq.FactsForTest(b); !contains(facts, "delayplugin=true") {
		t.Fatalf("the detection reported %s, want delayplugin=true, or this test proves nothing", facts)
	}
	if s := client.Capabilities().Support(mq.FeatureScheduledPublish); s.Level != mq.Unsupported {
		t.Errorf("FeatureScheduledPublish is %v with the plugin detected, want Unsupported: nothing this driver "+
			"declares delivers a delayed publication to every subscription of a topic", s.Level)
	}
	_ = consumeOn(t, client, "orders", "a")
	pub := publishOn(t, client, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("later")}, mq.Delay(time.Hour)); !errors.Is(err, mq.ErrUnsupported) {
		t.Errorf("Publish with a Delay = %v, want ErrUnsupported", err)
	}

	sink, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: "orders"})
	if err != nil {
		t.Fatalf("opening a sink: %v", err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	for name, o := range map[string]*mq.PublishOptions{
		"Delay":     {Delay: time.Hour},
		"DeliverAt": {DeliverAt: time.Now().Add(time.Hour)},
	} {
		if err := sink.Publish(t.Context(), &mq.Message{Body: []byte(name)}, o); mq.CodeOf(err) != mq.CodeUnsupported {
			t.Errorf("the sink's Publish with %s = %v, want CodeUnsupported", name, err)
		}
	}

	broker.Sync()
	if q, ok := broker.Queue("orders.a"); !ok || q.Depth != 0 {
		t.Fatalf("the subscription's queue holds %d message(s) after every scheduled publication was refused", q.Depth)
	}
	if held := broker.Delayed(); len(held) != 0 {
		t.Fatalf("the delayed exchanges hold %d message(s) after every scheduled publication was refused", len(held))
	}
}

// TestConfirmStrategiesAllDeliver is the three arms driven through
// the real driver, under the confirm framings the LIBRARY interposes.
//
// The model already holds each strategy to its own cost claims; what this adds
// is that all three really publish when the broker confirms CUMULATIVELY (an
// ack the library expands into one confirmation per tag) and OUT OF ORDER (one
// the library resequences). A driver tested only against a broker that
// confirmed one tag at a time in tag order would never run either path.
//
// The batch width and the publication call are chosen per kind, and the reason
// is the specification's own result rather than a convenience. A framing that
// withholds confirms until N publications have arrived needs N publications in
// flight, and a SYNCHRONOUS `Publish` has exactly one: the specification makes the call's
// own confirm the boundary, so every blocking strategy waits for its own tag
// however wide its window is. So the window is only reachable through
// `PublishAsync` — or through several goroutines publishing at once — and that
// is what "windowed/async for batch" means in practice. The core's own batch
// loop does NOT reach it either: `PublisherHandle.publishBatch` calls
// `sink.Publish` once per message, serially, for a driver with no native
// BatchSink, so a batch of a hundred through a windowed publisher is a hundred
// round trips (recorded in the maintenance notes).
func TestConfirmStrategiesAllDeliver(t *testing.T) {
	for _, kind := range []confirm.Kind{confirm.PerMessage, confirm.Windowed, confirm.Async} {
		for _, style := range []rabbitfake.ConfirmStyle{
			rabbitfake.ConfirmPerTag, rabbitfake.ConfirmCumulative, rabbitfake.ConfirmReversed,
		} {
			t.Run(kind.String()+"/"+confirmStyleName(style), func(t *testing.T) {
				const n = 12
				batch := 1
				if kind.Resolve() != confirm.PerMessage {
					batch = 4
				}
				broker, client := openFakeWith(t,
					rabbitfake.Config{Confirms: rabbitfake.ConfirmScript{Style: style, Batch: batch}},
					func(c *rq.Config) {
						c.Declare = true
						c.ConfirmKind = kind
						if kind != confirm.PerMessage {
							c.ConfirmWindow = 8
						}
					})
				cons := consumeOn(t, client, "orders", "workers")
				pub := publishOn(t, client, "orders")

				if batch == 1 {
					for i := range n {
						if err := pub.Publish(t.Context(), &mq.Message{Body: []byte{byte('a' + i)}}); err != nil {
							t.Fatalf("publishing %d: %v", i, err)
						}
					}
				} else {
					// Asynchronously, so that `batch` publications really are
					// in flight and the framing has something to coalesce.
					done := make(chan error, n)
					for i := range n {
						if err := pub.PublishAsync(t.Context(), &mq.Message{Body: []byte{byte('a' + i)}},
							func(r mq.PublishResult) { done <- r.Err }); err != nil {
							t.Fatalf("publishing %d: %v", i, err)
						}
					}
					for i := range n {
						select {
						case err := <-done:
							if err != nil {
								t.Fatalf("publication %d: %v", i, err)
							}
						case <-time.After(10 * time.Second):
							t.Fatalf("publication %d never completed", i)
						}
					}
				}
				if err := pub.Flush(t.Context()); err != nil {
					t.Fatalf("flushing: %v", err)
				}
				broker.Sync()
				for i := range n {
					d := receiveOne(t, cons)
					if err := d.Ack(); err != nil {
						t.Fatalf("acknowledging %d: %v", i, err)
					}
				}
			})
		}
	}
}

// confirmStyleName names a framing for a subtest.
func confirmStyleName(s rabbitfake.ConfirmStyle) string {
	switch s {
	case rabbitfake.ConfirmPerTag:
		return "pertag"
	case rabbitfake.ConfirmCumulative:
		return "cumulative"
	case rabbitfake.ConfirmReversed:
		return "reversed"
	default:
		return "manual"
	}
}

// TestUnroutablePublicationIsRejected is the specification's "Mandatory + NotifyReturn =
// Rejected".
//
// A publication no queue is bound for comes back as `basic.return` and is then
// acked: the broker took the message and threw it away. Reporting that ack as
// a success is the most expensive mistake this driver could make, because the
// caller then believes a message is in a queue that never received it.
func TestUnroutablePublicationIsRejected(t *testing.T) {
	broker, client := openFake(t, mandating)
	// A publisher on a topic whose exchange exists and has no binding: the
	// publication is routable nowhere.
	pub := publishOn(t, client, "orders")
	err := pub.Publish(t.Context(), &mq.Message{Body: []byte("nowhere")})
	if err == nil {
		t.Fatal("an unroutable publication succeeded: the broker returned it and then acked it, and reporting that as success tells the caller a message is in a queue that never received it")
	}
	if code := mq.CodeOf(err); code != mq.CodeNotFound {
		t.Fatalf("the refusal carries %v, want %v: %v", code, mq.CodeNotFound, err)
	}
	var oe *mq.OpError
	if errors.As(err, &oe) && oe.Retryable {
		t.Error("the refusal is marked retryable: retrying will throw the message away again, and the fix is the topology")
	}
	broker.Sync()
	if dropped := broker.Dropped(); len(dropped) != 1 {
		t.Errorf("the broker recorded %d drops, want 1", len(dropped))
	}
	// And the positive direction: with a queue bound, the same publication
	// succeeds.
	_ = consumeOn(t, client, "orders", "workers")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("somewhere")}); err != nil {
		t.Fatalf("a routable publication was refused: %v", err)
	}
}

// TestConfirmNoneDoesNotWait is the weakest boundary, and the point is that
// it is REACHABLE: a publisher that asked for no confirmation must not be put
// on the confirm path at all.
func TestConfirmNoneDoesNotWait(t *testing.T) {
	broker, client := openFakeWith(t,
		// The broker confirms nothing at all, so a publisher that waited
		// would hang.
		rabbitfake.Config{Confirms: rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual}},
		declaring)
	// A consumer is opened so that the queue exists and the publication is
	// routable, and then CLOSED: a live consumer would take the message into
	// its own prefetch and the queue would read as empty.
	cons := consumeOn(t, client, "orders", "workers")
	if err := cons.Close(); err != nil {
		t.Fatal(err)
	}
	pub, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Confirmation: mq.ConfirmNone})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pub.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := pub.Publish(ctx, &mq.Message{Body: []byte("x")}); err != nil {
		t.Fatalf("a ConfirmNone publication waited for a confirm that never comes: %v", err)
	}
	broker.Sync()
	if got := broker.Ready("orders.workers"); len(got) != 1 {
		t.Errorf("the queue holds %d messages", len(got))
	}
}

// TestConfirmNoneRunsTheAsyncCallback is the same boundary on the asynchronous
// surface. A nil return from PublishAsync promises the callback runs exactly
// once, and under ConfirmNone no confirm ever arrives to run it, so the sink
// has to. Without it the core's async slot was never released and a Flush
// waited for ever.
func TestConfirmNoneRunsTheAsyncCallback(t *testing.T) {
	_, client := openFakeWith(t,
		rabbitfake.Config{Confirms: rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual}},
		declaring)
	_ = consumeOn(t, client, "orders", "workers")
	pub, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Confirmation: mq.ConfirmNone})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pub.Close() })
	got := make(chan error, 1)
	if err := pub.PublishAsync(t.Context(), &mq.Message{Body: []byte("x")}, func(r mq.PublishResult) { got <- r.Err }); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-got:
		if err != nil {
			t.Errorf("the callback reported %v, want nil: the socket write is ConfirmNone's whole boundary", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("PublishAsync returned nil under ConfirmNone and its callback never ran")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := pub.Flush(ctx); err != nil {
		t.Fatalf("Flush after a ConfirmNone PublishAsync: %v", err)
	}
}

// TestDurableConfirmNeedsAQuorumQueue is the rule that a publisher asking
// for a durable boundary fails at CONSTRUCTION on a profile that cannot define
// one.
func TestDurableConfirmNeedsAQuorumQueue(t *testing.T) {
	_, client := openFake(t, func(c *rq.Config) {
		c.Declare, c.QueueType = true, rq.QueueClassic
	})
	_, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Confirmation: mq.ConfirmDurable})
	if !errors.Is(err, mq.ErrUnsupported) {
		t.Fatalf("ConfirmDurable on a classic queue = %v, want ErrUnsupported: a confirm there is returned once the broker holds the message in memory, which is not a durable boundary", err)
	}
	// And the positive direction.
	_, quorum := openFake(t, declaring)
	if _, err := quorum.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Confirmation: mq.ConfirmDurable}); err != nil {
		t.Fatalf("ConfirmDurable on a quorum queue was refused: %v", err)
	}
}

// TestSeekIsRefused is the negative direction of the two seek claims, made
// provable.
//
// A queue has no history and no position, so a driver that accepted a start
// position and ignored it would leave a caller planning on a replay that
// silently never happens. Refusing at open is what makes the capability
// table's Unsupported mean something.
func TestSeekIsRefused(t *testing.T) {
	_, client := openFake(t, declaring)
	for _, start := range []mq.StartPosition{
		mq.StartAt(time.Unix(0, 0)),
		mq.StartAtSequence(1),
	} {
		_, err := client.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers", Start: start})
		if !errors.Is(err, mq.ErrUnsupported) {
			t.Errorf("a consumer with start %v = %v, want ErrUnsupported", start, err)
		}
	}
	// The two a queue CAN express are accepted, and they are the same place.
	for _, start := range []mq.StartPosition{mq.StartLatest(), mq.StartEarliest()} {
		c, err := client.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers", Start: start})
		if err != nil {
			t.Errorf("a consumer with start %v was refused: %v", start, err)
			continue
		}
		_ = c.Close()
	}
}

// TestAPartitionIsRefusedBeforeAnyIO is mq.Partition on a broker with no
// partitions. The sink refused a priority without a priority queue, a delay
// and a dedup key, and never read the partition, so the publication went out
// and the partition was dropped without a word (hunt 10, ra10-9), where the
// specification asks for ErrUnsupported before any I/O, as drivers/amqp10
// answers.
func TestAPartitionIsRefusedBeforeAnyIO(t *testing.T) {
	_, client := openFake(t, declaring)
	cons := consumeOn(t, client, "orders", "workers")
	pub := publishOn(t, client, "orders")
	err := pub.Publish(t.Context(), &mq.Message{Body: []byte("partitioned")}, mq.Partition(3))
	if !errors.Is(err, mq.ErrUnsupported) || mq.IsAmbiguous(err) {
		t.Fatalf("Publish with mq.Partition(3) = %v (code %v), want ErrUnsupported before any I/O", err, mq.CodeOf(err))
	}
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("plain")}); err != nil {
		t.Fatalf("the publication after the refusal: %v", err)
	}
	if d := receiveOne(t, cons); string(d.Body) != "plain" {
		t.Errorf("the first delivery is %q, want the plain one: the refused publication reached the broker", d.Body)
	}
}

// TestPriorityIsRefusedWithoutTheQueueArgument is the refusal that makes
// Priority honest on this broker.
//
// RabbitMQ IGNORES a priority on a message to a queue that was not declared
// with `x-max-priority`: the publication succeeds and the ordering is not what
// the caller asked for, which is the worst kind of unsupported. The driver
// advertises it Unsupported and refuses the option.
func TestPriorityIsRefusedWithoutTheQueueArgument(t *testing.T) {
	_, client := openFake(t, declaring)
	_ = consumeOn(t, client, "orders", "workers")
	pub := publishOn(t, client, "orders")
	err := pub.Publish(t.Context(), &mq.Message{Body: []byte("x")}, mq.Priority(5))
	if !errors.Is(err, mq.ErrUnsupported) {
		t.Fatalf("a priority with no x-max-priority = %v, want ErrUnsupported: the broker would accept the publication and ignore the priority", err)
	}
	// With the ceiling declared the same publication is accepted.
	_, withPriority := openFake(t, func(c *rq.Config) {
		c.Declare, c.MaxPriority, c.QueueType = true, 9, rq.QueueClassic
	})
	_ = consumeOn(t, withPriority, "orders", "workers")
	pub2 := publishOn(t, withPriority, "orders")
	if err := pub2.Publish(t.Context(), &mq.Message{Body: []byte("x")}, mq.Priority(5)); err != nil {
		t.Fatalf("a priority with x-max-priority declared was refused: %v", err)
	}
}

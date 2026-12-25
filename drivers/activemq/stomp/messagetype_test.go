package stomp_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	mq "github.com/iqhive/iqmq"
	stomp "github.com/iqhive/iqmq/drivers/activemq/stomp"
	"github.com/iqhive/iqmq/drivers/activemq/stomp/internal/stompsrv"
	"github.com/iqhive/iqmq/internal/activemq"
)

// messageType is a value of `amq-msg-type` with a body, and whether ActiveMQ
// Classic hands a STOMP consumer the body as it was published.
type messageType struct {
	kind, body string
	kept       bool
}

// messageTypes were measured on Classic 6.2.0. Where it did not keep the body,
// U+FFFD had replaced what is not UTF-8. Artemis 2.44.0 kept every one.
var messageTypes = []messageType{
	{"text", "héllo", true},
	{"text", "", true},
	{"Text", "a\x00z\r\n", true},
	{"text", "\ufeff\ufffd\uffff\U0010ffff", true},
	{"bytes", "a\xffz", true},
	{"BYTES", "\x00\xc0\x80", true},
	{"text", "a\xffz", false},
	{"TEXT", "caf\xe9", false},
	{"text", "\xc0\x80", false},
	// Classic put one U+FFFD for each of these, and it is three bytes as they
	// are: a consumer could read the frame, and got another body.
	{"text", "\xed\xa0\x80", false},
	{"text", "\xf0\x9f\x98", false},
}

// metadataModes are the four a Config can name.
var metadataModes = []mq.MetadataMode{
	mq.MetadataNativeStrict, mq.MetadataPortableEnvelope, mq.MetadataAdaptive, mq.MetadataLenientDrop,
}

// TestABodyClassicWouldChangeIsNotSentAsText publishes each of messageTypes in
// each metadata mode, to a server that answers as each broker, and reads what
// reached it and what a consumer gets.
//
// Up to v1.1.6 every one went out as it was. Classic replaced what is not UTF-8
// with U+FFFD, three bytes, and kept the publication's `content-length`. No
// STOMP consumer could read a frame that had grown, and the queue stopped there.
// Now MetadataNativeStrict refuses such a message before any I/O,
// MetadataPortableEnvelope and MetadataAdaptive carry the header in the
// envelope, and MetadataLenientDrop leaves it out. In every mode, a consumer
// gets each body that went out as it was published.
func TestABodyClassicWouldChangeIsNotSentAsText(t *testing.T) {
	t.Parallel()
	for _, broker := range activemq.Brokers() {
		for _, mode := range metadataModes {
			for _, tc := range messageTypes {
				t.Run(fmt.Sprintf("%v/%v/%s %q", broker, mode, tc.kind, tc.body), func(t *testing.T) {
					t.Parallel()
					srv := brokerServer(t, broker)
					cfg := settings(broker)
					cfg.Addrs = []string{srv.Addr()}
					cfg.Metadata = mode
					b := openBackend(t, cfg)
					src, consume := openSource(t, b, cfg, srv, "orders", "workers", 4)
					err := openSink(t, b, "orders", mq.ConfirmAccepted).Publish(t.Context(), typed(tc.kind, tc.body), nil)
					kept := tc.kept || broker != activemq.Classic
					if !kept && mode == mq.MetadataNativeStrict {
						requireTextRefused(t, err)
						if n := srv.Count("SEND"); n != 0 {
							t.Errorf("%d SEND frames reached the server, want the refusal before any I/O", n)
						}
						return
					}
					if err != nil {
						t.Fatalf("Publish: %v", err)
					}
					send := srv.FramesOf("SEND")[0]
					inEnvelope := mode == mq.MetadataPortableEnvelope || mode == mq.MetadataAdaptive && !kept
					if got := bytes.HasPrefix(send.Body, []byte("IQMQ")); got != inEnvelope {
						t.Errorf("the frame's body is %q, enveloped %v, want %v", send.Body, got, inEnvelope)
					}
					if want := kept && !inEnvelope; send.Has("amq-msg-type") != want {
						t.Errorf("the frame has an amq-msg-type %v, want %v", !want, want)
					}
					publish, _ := destinations(t, cfg, "orders", "workers")
					relay(t, srv, publish, consume)
					requireTyped(t, fetchN(t, src, 1)[0].Message, tc.kind, tc.body, kept || inEnvelope)
				})
			}
		}
	}
}

// TestARefusedTextBodyCostsNothingElse publishes one by itself and one in the
// middle of a batch, with each kind of confirmation. The refusal is the bad
// message's alone, no frame of it goes out, and the sink goes on.
func TestARefusedTextBodyCostsNothingElse(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		confirm    mq.ConfirmationMode
		noReceipts bool
	}{
		{"accepted", mq.ConfirmAccepted, false},
		{"durable", mq.ConfirmDurable, false},
		{"none", mq.ConfirmNone, false},
		{"receipts off", mq.ConfirmNone, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := classicServer(t)
			cfg := settings(activemq.Classic)
			cfg.Addrs = []string{srv.Addr()}
			cfg.NoReceipts = tc.noReceipts
			snk := openSink(t, openBackend(t, cfg), "orders", tc.confirm).(*stomp.Sink)
			requireTextRefused(t, snk.Publish(t.Context(), typed("text", "a\xffz"), nil))
			err := snk.PublishBatch(t.Context(), []*mq.Message{
				typed("text", "first"), typed("text", "a\xffz"), typed("text", "third"),
			}, nil)
			var batch *mq.BatchError
			if !errors.As(err, &batch) || len(batch.Errs) != 3 {
				t.Fatalf("PublishBatch = %v, want an answer for each of the three", err)
			}
			if batch.Errs[0] != nil || !mq.IsRetryable(batch.Errs[2]) {
				t.Errorf("the messages around it: %v and %v, want the first sent and the third to be sent again",
					batch.Errs[0], batch.Errs[2])
			}
			requireTextRefused(t, batch.Errs[1])
			if err := snk.Publish(t.Context(), typed("bytes", "a\xffz"), nil); err != nil {
				t.Errorf("the same body as bytes: %v", err)
			}
			if err := srv.WaitFrames("SEND", 2, budget); err != nil {
				t.Fatal(err)
			}
			sends := srv.FramesOf("SEND")
			sent := make([]string, len(sends))
			for i, f := range sends {
				sent[i] = f.Get("amq-msg-type") + " " + string(f.Body)
			}
			if want := []string{"text first", "bytes a\xffz"}; !slices.Equal(sent, want) {
				t.Errorf("the server received %q, want %q", sent, want)
			}
			if n := srv.Accepted(); n != 1 {
				t.Errorf("the client made %d connections, want the one", n)
			}
		})
	}
}

// TestADeliveryLeavesOutATypeItsBodyCannotHave delivers each of messageTypes,
// and two types Classic does not know, as an AMQP 1.0 producer's application
// property, which Classic copies into a frame header.
//
// Each came back as a header, so a forwarder published it again. The driver
// leaves out the ones it would refuse on Classic, in every mode that reads a
// message without an envelope, and hands back the rest with the body whole.
func TestADeliveryLeavesOutATypeItsBodyCannotHave(t *testing.T) {
	t.Parallel()
	cases := append(slices.Clone(messageTypes), messageType{"map", "b", false}, messageType{"", "b", false})
	for _, broker := range activemq.Brokers() {
		for _, mode := range []mq.MetadataMode{mq.MetadataNativeStrict, mq.MetadataAdaptive, mq.MetadataLenientDrop} {
			t.Run(broker.String()+"/"+mode.String(), func(t *testing.T) {
				t.Parallel()
				srv := brokerServer(t, broker)
				cfg := settings(broker)
				cfg.Addrs = []string{srv.Addr()}
				cfg.Metadata = mode
				src, consume := openSource(t, openBackend(t, cfg), cfg, srv, "orders", "workers", len(cases))
				for _, tc := range cases {
					deliver(t, srv, consume, fromAMQP(broker, tc.kind, tc.body))
				}
				for i, d := range fetchN(t, src, len(cases)) {
					tc := cases[i]
					requireTyped(t, d.Message, tc.kind, tc.body, tc.kept || broker != activemq.Classic)
				}
			})
		}
	}
}

// TestATypedDeliveryReachesItsDeadLetterTopic dead-letters a delivery Classic
// would not take back with its `amq-msg-type`, by the driver's own route and by
// the runner's.
//
// Up to v1.1.6 the copy went out with the header. With `text` the original was
// acknowledged, and the copy stopped the dead-letter topic's consumers. With
// any type but `text` and `bytes` Classic refused the copy, and the message was
// never dead-lettered.
func TestATypedDeliveryReachesItsDeadLetterTopic(t *testing.T) {
	t.Parallel()
	for route, option := range deadLetterRoutes {
		for _, kind := range []string{"text", "map"} {
			t.Run(route+"/"+kind, func(t *testing.T) {
				t.Parallel()
				srv := classicServer(t)
				cfg := settings(activemq.Classic)
				cfg.Addrs = []string{srv.Addr()}
				cfg.DeadLetterTopic = "poison"
				ctx, cancel := context.WithTimeout(context.Background(), budget)
				defer cancel()
				deadLetterOne(ctx, t, openBackend(t, cfg), option, func() {
					_, consume := destinations(t, cfg, "orders", "workers")
					if err := srv.WaitSubscribed(consume, 1, budget); err != nil {
						t.Fatal(err)
					}
					deliver(t, srv, consume, fromAMQP(activemq.Classic, kind, "a\xffz"))
				})
				poison, _ := destinations(t, cfg, "poison", "workers")
				sends := srv.FramesOf("SEND")
				if len(sends) != 1 || sends[0].Get("destination") != poison {
					t.Fatalf("the server received %v, want one copy to %s", sends, poison)
				}
				if f := sends[0]; f.Has("amq-msg-type") || f.Get("tenant") != "acme" || string(f.Body) != "a\xffz" {
					t.Errorf("the copy is %v %q, want the body and tenant as they came and no amq-msg-type", f.Headers(), f.Body)
				}
				if err := srv.WaitFrames("ACK", 1, budget); err != nil {
					t.Errorf("the original was not acknowledged: %v", err)
				}
			})
		}
	}
}

// deadLetterRoutes are the two ways to a dead-letter topic, "poison": the
// driver's own, Config.DeadLetterTopic, and a copy the runner publishes.
var deadLetterRoutes = map[string]mq.RunOption{
	"the driver's": mq.WithNativeDeadLetter(),
	"the runner's": mq.WithDeadLetter("poison"),
}

// deadLetterOne has a handler fail the message that send puts on the topic
// "orders", and returns once Run has dead-lettered it by route and the consumer
// has closed. A broker then has the message back unless it was acknowledged.
func deadLetterOne(ctx context.Context, t *testing.T, b *stomp.Backend, route mq.RunOption, send func()) {
	t.Helper()
	consumer, err := mq.NewClient(b).Consumer(ctx, mq.ConsumerConfig{Topic: "orders", Subscription: "workers"})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	send()
	running, stop := context.WithCancel(ctx)
	defer stop()
	ran := make(chan error, 1)
	go func() {
		ran <- consumer.Run(running, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			return mq.DeadLetter(errors.New("bad"))
		}), route)
	}()
	await(t, "the message to be dead-lettered", func() bool {
		s := consumer.Stats()
		return s.DeadLettered+s.DeadLetterPublished+s.DeadLetterFailures > 0
	})
	stop()
	err = <-ran
	if s := consumer.Stats(); s.DeadLetterFailures > 0 {
		t.Fatalf("Run = %v with %d dead-letterings failed, want the message dead-lettered", err, s.DeadLetterFailures)
	}
	if err := consumer.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// typed is a message whose `amq-msg-type` is kind, with a header of the
// application's own.
func typed(kind, body string) *mq.Message {
	return withHeader(withHeader(&mq.Message{Body: []byte(body)}, "amq-msg-type", kind), "tenant", "acme")
}

// fromAMQP is what broker sends a STOMP consumer for an AMQP 1.0 publication
// with the properties [typed] sets as headers. Classic sends the encoded
// message; Artemis converts it.
func fromAMQP(broker activemq.Broker, kind, body string) stompsrv.Message {
	m := stompsrv.Message{Body: []byte(body), Headers: [][2]string{{"amq-msg-type", kind}, {"tenant", "acme"}}}
	if broker == activemq.Classic {
		m.Body = []byte(amqpData(body))
		m.Headers = append(m.Headers, [2]string{"JMS_AMQP_NATIVE", "true"})
	}
	return m
}

// requireTyped requires m to be what [typed] made of kind and body, or, with
// there false, that without the `amq-msg-type`.
func requireTyped(t *testing.T, m *mq.Message, kind, body string, there bool) {
	t.Helper()
	if string(m.Body) != body {
		t.Errorf("%q arrived with the body %q, want %q", kind, m.Body, body)
	}
	if got, ok := m.Headers.Get("amq-msg-type"); ok != there || there && string(got) != kind {
		t.Errorf("%q on %q arrived as %q, present %v, want present %v", kind, body, got, ok, there)
	}
	if tenant, _ := m.Headers.Get("tenant"); string(tenant) != "acme" {
		t.Errorf("%q on %q: tenant arrived as %q", kind, body, tenant)
	}
}

// requireTextRefused requires the driver's refusal of `amq-msg-type: text`: a
// definite InvalidArgument that names the header, the reason and the way out.
func requireTextRefused(t *testing.T, err error) {
	t.Helper()
	if mq.CodeOf(err) != mq.CodeInvalidArgument || mq.IsRetryable(err) || mq.IsAmbiguous(err) {
		t.Errorf("a body that is not UTF-8 as text: %v (retryable %v, ambiguous %v), want a definite InvalidArgument",
			err, mq.IsRetryable(err), mq.IsAmbiguous(err))
		return
	}
	for _, says := range []string{"amq-msg-type", "text", "not valid UTF-8", "leave the header out", "bytes"} {
		if !strings.Contains(err.Error(), says) {
			t.Errorf("the refusal %q does not say %q", err, says)
		}
	}
}

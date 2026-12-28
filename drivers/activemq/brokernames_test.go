package activemq_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	amq "github.com/iqhive/iqmq/drivers/activemq"
	core "github.com/iqhive/iqmq/drivers/amqp10"
	"github.com/iqhive/iqmq/dsn"
	"github.com/iqhive/iqmq/internal/activemq"
	"github.com/iqhive/iqmq/testkit"
)

// brokerReadHeaders are a caller's headers under names a broker acts on when
// they arrive on an AMQP 1.0 transfer, one or two per family, with what each did
// when it was carried as an ordinary header, up to v1.1.4 or to the release
// before since. Measured against apache/activemq-classic:6.2.0 with its
// scheduler on and apache/activemq-artemis:2.44.0-alpine, through this driver
// under MetadataNativeStrict (TestBrokerReadHeadersOnABroker), and with go-amqp
// alone for the names with a since.
var brokerReadHeaders = []struct {
	name, value string
	// also is a second header the first needs to do anything, or none.
	also [2]string
	// twice publishes two different messages with the header, which is what
	// a de-duplication ID needs to do anything.
	twice bool
	// delay is the driver's own delay, which is what a scheduledJobId needs
	// to do anything.
	delay time.Duration
	did   string
	// since is the root release that reserves the name, for the names a
	// GOWORK=off build may not have yet.
	since string
}{
	{name: "AMQ_SCHEDULED_REPEAT", value: "3", also: [2]string{"AMQ_SCHEDULED_PERIOD", "200"}, did: "Classic delivered one publication four times"},
	{name: "AMQ_SCHEDULED_CRON", value: "0 0 1 1 *", did: "Classic held the message until its schedule"},
	{name: "scheduledJobId", value: "forged-job", delay: 2 * time.Second, did: "Classic skipped the driver's own delay"},
	{name: "JMSExpiration", value: "1", did: "Classic expired the message on arrival and accepted it"},
	{name: "_AMQ_DUPL_ID", value: "order-42", twice: true, did: "Artemis discarded a different message that carried the same value"},
	{name: "x-opt-jms-dest", value: "0", did: "Artemis refused the transfer: a String cannot be cast to a Number"},
	{name: "x-opt-delivery-delay", value: "60000", did: "Artemis ignored a delay of text and handed it back"},
	{name: "JMSXDeliveryCount", value: "5", did: "Classic delivered it as attempt 5, redelivered, on its first delivery"},
	{name: "JMSRedelivered", value: "true", did: "Classic delivered it as attempt 2, redelivered, on its first delivery"},
	{name: "JMSDeliveryMode", value: "1", did: "Classic lost the accepted message when it restarted"},
	{name: "JMSXGroupSeq", value: "abc", did: "Artemis removed every STOMP consumer the message was delivered to"},
	{name: "x-opt-ingress-time", value: "1798120449027", since: "v1.2.0", did: "Artemis removed every STOMP and JMS consumer offered the message"},
	{name: "x-opt-amq-fed-hops", value: "1", since: "v1.2.0", did: "Artemis lost the message on its way to a federated broker"},
	{name: "x-opt-delivery-repeat", value: "3", since: "v1.2.0", did: "Classic ignored the message's TTL, and no selector matched it"},
	{name: "x-opt-delivery-period", value: "200", since: "v1.2.0", did: "Classic ignored the message's TTL, and no selector matched it"},
	{name: "x-opt-delivery-cron", value: "0 0 1 1 *", since: "v1.2.0", did: "Classic held the message until its schedule"},
}

// notReservedYet skips a test of a name that the root module this binary was
// built with does not reserve yet.
func notReservedYet(t *testing.T, name, since string) {
	t.Helper()
	if since == "" {
		return
	}
	if v, old := rootModuleBefore(t, since); old {
		t.Skipf("the root module %s does not reserve %s; it does from %s", v, name, since)
	}
}

// jmsHeadersAsBefore are JMS names, and Artemis and Classic plumbing, that
// travelled over AMQP 1.0 as ordinary application properties before the
// reserved lists grew and changed nothing either product delivered, or whether
// it survived a restart, so they go on travelling that way. Measured on both
// pinned images.
var jmsHeadersAsBefore = [][2]string{
	{"JMSType", "OrderCreated"},
	{"JMSCorrelationID", "c-1"},
	{"JMSXGroupID", "g1"},
	{"JMSPriority", "high"},
	{"JMSTimestamp", "1"},
	{"JMSReplyTo", "queue://"},
	{"JMSXUserID", "producer"},
	{"JMS_vendor", "v"},
	{"JMS_AMQP_NATIVE", "true"},
	{"_AMQ_SCHED_DELIVERY", "1"},
}

// TestANameTheBrokerReadsIsNotCarried publishes each of brokerReadHeaders in
// each metadata mode, to the scripted peer, and reads what it received.
//
// A header under a name the broker reads is refused before any I/O under
// MetadataNativeStrict, as the shared mapping refuses it over STOMP;
// MetadataPortableEnvelope and MetadataAdaptive carry it in the envelope, in the
// body, where no broker reads it; and MetadataLenientDrop leaves it out of the
// transfer. Up to v1.1.4, or to the release before the name's since, every mode
// but the portable one carried it as an application property or a message
// annotation.
func TestANameTheBrokerReadsIsNotCarried(t *testing.T) {
	t.Parallel()
	for _, h := range brokerReadHeaders {
		for _, mode := range []mq.MetadataMode{
			mq.MetadataNativeStrict, mq.MetadataPortableEnvelope, mq.MetadataAdaptive, mq.MetadataLenientDrop,
		} {
			t.Run(h.name+"/"+mode.String(), func(t *testing.T) {
				t.Parallel()
				notReservedYet(t, h.name, h.since)
				cfg := artemisConfig()
				b, p := openPeer(t, cfg, artemisProps())
				sink, _ := addresses(t, cfg, "orders", "")
				snk := openModeSink(t, b, "orders", mode)
				m := &mq.Message{Body: []byte("b")}
				m.Headers.Add("tenant", []byte("acme"))
				m.Headers.Add(h.name, []byte(h.value))
				if h.also[0] != "" {
					m.Headers.Add(h.also[0], []byte(h.also[1]))
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				err := snk.Publish(ctx, m, nil)
				sent := p.Sent(sink)
				if mode == mq.MetadataNativeStrict {
					if mq.CodeOf(err) != mq.CodeInvalidArgument || len(sent) != 0 {
						t.Fatalf("a caller's %q header under MetadataNativeStrict: Publish = %v and %d transfers, "+
							"want InvalidArgument before any I/O (%s)", h.name, err, len(sent), h.did)
					}
					return
				}
				if err != nil || len(sent) != 1 {
					t.Fatalf("a caller's %q header under %v: Publish = %v and %d transfers, want one", h.name, mode,
						err, len(sent))
				}
				out := sent[0]
				for _, k := range []string{h.name, h.also[0]} {
					_, prop := out.ApplicationProperties[k]
					_, anno := out.Annotations[k]
					if k != "" && (prop || anno) {
						t.Errorf("under %v the transfer carries %q natively (%s)", mode, k, h.did)
					}
				}
				enveloped := len(out.Data) == 1 && bytes.HasPrefix(out.Data[0], []byte("IQMQ"))
				if enveloped != (mode != mq.MetadataLenientDrop) {
					t.Errorf("under %v the transfer's body is enveloped %v", mode, enveloped)
				}
				if mode == mq.MetadataLenientDrop && out.ApplicationProperties["tenant"] != "acme" {
					t.Errorf("MetadataLenientDrop dropped the ordinary header as well: %v", out.ApplicationProperties)
				}
			})
		}
	}
}

// TestJMSHeadersGoOutAsBefore publishes each of jmsHeadersAsBefore under
// MetadataNativeStrict and MetadataAdaptive to the scripted peer: each goes
// out as an application property, as it did before, and a delivery hands it
// back.
func TestJMSHeadersGoOutAsBefore(t *testing.T) {
	t.Parallel()
	for _, mode := range []mq.MetadataMode{mq.MetadataNativeStrict, mq.MetadataAdaptive} {
		t.Run(mode.String(), func(t *testing.T) {
			t.Parallel()
			cfg := artemisConfig()
			b, p := openPeer(t, cfg, artemisProps())
			sink, _ := addresses(t, cfg, "orders", "")
			snk := openModeSink(t, b, "orders", mode)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			m := &mq.Message{Body: []byte("b")}
			for _, h := range jmsHeadersAsBefore {
				m.Headers.Add(h[0], []byte(h[1]))
			}
			if err := snk.Publish(ctx, m, nil); err != nil {
				t.Fatalf("Publish under %v: %v, want it published as before", mode, err)
			}
			sent := p.Sent(sink)
			if len(sent) != 1 {
				t.Fatalf("%d transfers, want one", len(sent))
			}
			for _, h := range jmsHeadersAsBefore {
				if got := sent[0].ApplicationProperties[h[0]]; got != h[1] {
					t.Errorf("under %v %q went out as %v, want the application property %q", mode, h[0], got, h[1])
				}
			}
		})
	}
	cfg := artemisConfig()
	b, p := openPeer(t, cfg, artemisProps())
	_, source := addresses(t, cfg, "orders", "workers")
	src := openSource(t, b, "orders", "workers", 4)
	warm(t, b)
	m := tagged("t1", "b")
	m.ApplicationProperties = map[string]any{}
	for _, h := range jmsHeadersAsBefore {
		m.ApplicationProperties[h[0]] = h[1]
	}
	if err := p.Deliver(source, m); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	d := fetchOne(t, src, 5*time.Second)
	for _, h := range jmsHeadersAsBefore {
		if got, _ := d.Message.Headers.Get(h[0]); string(got) != h[1] {
			t.Errorf("a delivery's %q came back as %q, want %q", h[0], got, h[1])
		}
	}
}

// TestADeliveryDoesNotHandBackANameTheBrokerReads delivers, from the scripted
// peer, a message carrying what the brokers were measured handing back, and
// reads the caller's headers.
//
// Up to v1.1.4 each came back as an application header, so a forwarder, or
// the runner's dead-letter copy, published it again: Classic's
// `AMQ_SCHEDULED_DELAY` on a message this driver had delayed delayed the copy
// as well, Artemis's `_AMQ_DUPL_ID` on one it had de-duplicated made the copy a
// duplicate, Artemis refused a copy whose `x-opt-jms-dest` had become text, and
// Classic read a caller's `JMSXDeliveryCount` again as the copy's delivery
// count. Artemis puts the last three on a JMS producer's message.
func TestADeliveryDoesNotHandBackANameTheBrokerReads(t *testing.T) {
	t.Parallel()
	cfg := artemisConfig()
	b, p := openPeer(t, cfg, artemisProps())
	_, source := addresses(t, cfg, "orders", "workers")
	src := openSource(t, b, "orders", "workers", 4)
	warm(t, b)
	m := tagged("t1", "b")
	m.ApplicationProperties = map[string]any{
		"AMQ_SCHEDULED_DELAY": "300", "_AMQ_DUPL_ID": "d-1", "scheduledJobId": "j1", "JMSExpiration": "1",
		"JMSXDeliveryCount": "", "JMSRedelivered": "true", "JMSDeliveryMode": "1", "JMSXGroupSeq": "abc",
		"JMSXUserID": "producer", "tenant": "acme",
	}
	m.Annotations = amqp.Annotations{
		"x-opt-delivery-delay": int64(300), "x-opt-jms-dest": int8(1), "x-opt-jms-msg-type": int8(5),
		"x-opt-other": "v",
	}
	if err := p.Deliver(source, m); err != nil {
		t.Fatalf("Deliver: %v", err)
	}
	d := fetchOne(t, src, 5*time.Second)
	for k, v := range d.Message.Headers.All() {
		if k != "tenant" && k != "x-opt-other" && k != "JMSXUserID" {
			t.Errorf("the delivery handed the caller %q = %q, a name the broker reads", k, v)
		}
	}
	if d.Message.Headers.Len() != 3 {
		t.Errorf("the delivery has %d headers, want tenant, x-opt-other and JMSXUserID", d.Message.Headers.Len())
	}
}

// TestAnArtemisRoutingTypeIsNotCarried is the annotation Artemis reads off
// every publication as its routing type, casting it to a Number. A caller's
// `x-opt-routing-type` header went out as a text annotation, under the
// profile's `x-opt-` prefix, and Artemis refused the transfer, "class
// java.lang.String cannot be cast to class java.lang.Number": CodeUnknown after
// I/O under MetadataNativeStrict, a refusal under MetadataAdaptive as well, and
// a publication lost with no error under ConfirmNone (hunt 11, ra11-6,
// measured on Artemis 2.44.0). It is reserved as `x-opt-jms-dest` is: refused
// before any I/O, enveloped, or dropped, and a delivery's own is left out.
//
// The reserved list is the root module's, so a GOWORK=off build against a
// root release from before it skips this.
func TestAnArtemisRoutingTypeIsNotCarried(t *testing.T) {
	t.Parallel()
	if v, old := rootModuleBefore(t, "v1.1.5"); old {
		t.Skipf("the root module %s does not reserve x-opt-routing-type; it does from v1.1.5", v)
	}
	for _, mode := range []mq.MetadataMode{
		mq.MetadataNativeStrict, mq.MetadataPortableEnvelope, mq.MetadataAdaptive, mq.MetadataLenientDrop,
	} {
		t.Run(mode.String(), func(t *testing.T) {
			t.Parallel()
			cfg := artemisConfig()
			b, p := openPeer(t, cfg, artemisProps())
			sink, _ := addresses(t, cfg, "orders", "")
			snk := openModeSink(t, b, "orders", mode)
			m := &mq.Message{Body: []byte("b")}
			m.Headers.Add("x-opt-routing-type", []byte("1"))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := snk.Publish(ctx, m, nil)
			sent := p.Sent(sink)
			if mode == mq.MetadataNativeStrict {
				if mq.CodeOf(err) != mq.CodeInvalidArgument || len(sent) != 0 {
					t.Fatalf("Publish = %v and %d transfers, want InvalidArgument before any I/O", err, len(sent))
				}
				return
			}
			if err != nil || len(sent) != 1 {
				t.Fatalf("Publish = %v and %d transfers, want one", err, len(sent))
			}
			if _, anno := sent[0].Annotations["x-opt-routing-type"]; anno {
				t.Errorf("the transfer carries x-opt-routing-type as an annotation: %v", sent[0].Annotations)
			}
		})
	}
	t.Run("delivery", func(t *testing.T) {
		t.Parallel()
		cfg := artemisConfig()
		b, p := openPeer(t, cfg, artemisProps())
		_, source := addresses(t, cfg, "orders", "workers")
		src := openSource(t, b, "orders", "workers", 4)
		warm(t, b)
		m := tagged("t1", "b")
		m.Annotations = amqp.Annotations{"x-opt-routing-type": int8(0), "x-opt-other": "v"}
		if err := p.Deliver(source, m); err != nil {
			t.Fatalf("Deliver: %v", err)
		}
		d := fetchOne(t, src, 5*time.Second)
		if _, ok := d.Message.Headers.Get("x-opt-routing-type"); ok || d.Message.Headers.Len() != 1 {
			t.Errorf("the delivery's headers are %v, want x-opt-other alone", d.Message.Headers)
		}
	})
}

// TestAnArtemisRoutingTypeOnABroker is TestAnArtemisRoutingTypeIsNotCarried
// on the broker IQMQ_ARTEMIS_ADDR names: under MetadataNativeStrict a
// caller's `x-opt-routing-type` is refused before any I/O, and under
// MetadataAdaptive it is delivered once, from the envelope, with the header as
// it was published.
func TestAnArtemisRoutingTypeOnABroker(t *testing.T) {
	if os.Getenv("IQMQ_ARTEMIS_ADDR") == "" {
		t.Skip("set IQMQ_ARTEMIS_ADDR (and IQMQ_ACTIVEMQ_USER, IQMQ_ACTIVEMQ_PASSWORD) to run this against Artemis")
	}
	if v, old := rootModuleBefore(t, "v1.1.5"); old {
		t.Skipf("the root module %s does not reserve x-opt-routing-type; it does from v1.1.5", v)
	}
	cfg := brokerAt(t, "iqmq.routing.")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, mode := range []mq.MetadataMode{mq.MetadataNativeStrict, mq.MetadataAdaptive} {
		c := cfg
		c.Prefix += mode.String() + "."
		m := &mq.Message{Body: []byte("named")}
		m.Headers.Add("x-opt-routing-type", []byte("1"))
		got := publishAndRead(ctx, t, c, mode, []*mq.Message{m}, nil, "x-opt-routing-type")
		if got.counts["control"] != 1 {
			t.Errorf("under %v: the control delivered %d times, want once", mode, got.counts["control"])
		}
		if mode == mq.MetadataNativeStrict {
			if mq.CodeOf(got.err) != mq.CodeInvalidArgument || got.counts["named"] != 0 {
				t.Errorf("under %v: Publish = %.200v and %d deliveries, want InvalidArgument before any I/O", mode,
					got.err, got.counts["named"])
			}
			continue
		}
		if got.err != nil || got.counts["named"] != 1 || got.header != "1" {
			t.Errorf("under %v: Publish = %.200v, %d deliveries, header %q; want one from the envelope with \"1\"",
				mode, got.err, got.counts["named"], got.header)
		}
	}
}

// TestABrokersAnnotationIsNotRelayed delivers a message with each annotation a
// broker stamps on one, or a producer of another client schedules one with, in
// the type it has on the wire, and publishes the delivery's message again, as a
// forwarder or the runner's dead-letter copy does.
//
// Up to v1.1.6 the annotation came back as a header and went out as text, and
// the brokers cast it to a number or acted on it (brokerReadHeaders says what
// each did). The copy enters the broker as a message of its own, so the time
// it arrived, the federation links it has crossed and its schedule are not the
// original's.
func TestABrokersAnnotationIsNotRelayed(t *testing.T) {
	t.Parallel()
	for name, native := range map[string]any{
		"x-opt-ingress-time": int64(1798120449027), "x-opt-amq-fed-hops": int32(1),
		"x-opt-delivery-repeat": int32(3), "x-opt-delivery-period": int64(200), "x-opt-delivery-cron": "0 0 1 1 *",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			notReservedYet(t, name, "v1.2.0")
			cfg := artemisConfig()
			b, p := openPeer(t, cfg, artemisProps())
			_, source := addresses(t, cfg, "orders", "workers")
			sink, _ := addresses(t, cfg, "relayed", "")
			src := openSource(t, b, "orders", "workers", 4)
			warm(t, b)
			m := tagged("t1", "b")
			m.Annotations = amqp.Annotations{name: native, "x-opt-other": "v"}
			if err := p.Deliver(source, m); err != nil {
				t.Fatalf("Deliver: %v", err)
			}
			d := fetchOne(t, src, 5*time.Second)
			if v, ok := d.Message.Headers.Get(name); ok {
				t.Errorf("the delivery handed the caller %s = %q", name, v)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := openModeSink(t, b, "relayed", mq.MetadataNativeStrict).Publish(ctx, d.Message, nil); err != nil {
				t.Fatalf("publishing the delivery's message again: %v", err)
			}
			sent := p.Sent(sink)
			if len(sent) != 1 {
				t.Fatalf("%d transfers, want one", len(sent))
			}
			if v, ok := sent[0].Annotations[name]; ok {
				t.Errorf("the copy carries %s as %T(%v)", name, v, v)
			}
			if sent[0].Annotations["x-opt-other"] != "v" {
				t.Errorf("the copy's annotations are %v, want the ordinary x-opt-other with them", sent[0].Annotations)
			}
		})
	}
}

// TestARelayedIngressTimeOnABroker relays a message that Artemis has stamped
// with its ingress time, on the broker IQMQ_ARTEMIS_ADDR names, and reads the
// copy over STOMP at the "stomp" address of IQMQ_ARTEMIS_ADDRS.
//
// The message goes in with the annotation as Artemis writes it, a long, so the
// broker needs no `enable-ingress-timestamp`. Up to v1.1.6 the copy had it as
// text, and Artemis closed the STOMP connection on it: "class java.lang.String
// cannot be cast to class java.lang.Number", AMQ222151.
func TestARelayedIngressTimeOnABroker(t *testing.T) {
	var stomp string
	for part := range strings.SplitSeq(os.Getenv("IQMQ_ARTEMIS_ADDRS"), ",") {
		if addr, ok := strings.CutPrefix(strings.TrimSpace(part), "stomp="); ok {
			stomp = addr
		}
	}
	if os.Getenv("IQMQ_ARTEMIS_ADDR") == "" || stomp == "" {
		t.Skip("set IQMQ_ARTEMIS_ADDR and IQMQ_ARTEMIS_ADDRS=stomp=host:port (and IQMQ_ACTIVEMQ_USER, " +
			"IQMQ_ACTIVEMQ_PASSWORD) to run this against Artemis")
	}
	notReservedYet(t, "x-opt-ingress-time", "v1.2.0")
	cfg := brokerAt(t, "iqmq.ingress.")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, topic := range []string{"stamped", "relayed"} {
		if err := amq.Provision(ctx, cfg, testkit.Need{Topic: topic, Subscriptions: []string{"workers"}}); err != nil {
			t.Fatalf("Provision(%q): %v", topic, err)
		}
	}
	b, err := amq.OpenBackend(ctx, cfg)
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	defer func() { _ = b.Close() }()
	src, err := b.OpenSource(ctx, mq.SourceConfig{Topic: "stamped", Subscription: "workers", Prefetch: 1})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	defer func() { _ = src.Close() }()

	address, _ := addresses(t, cfg, "stamped", "")
	stamped := amqp.NewMessage([]byte("relayed"))
	stamped.Annotations = amqp.Annotations{"x-opt-ingress-time": time.Now().UnixMilli()}
	sendRaw(ctx, t, cfg, address, stamped)

	d := fetchOne(t, src, 10*time.Second)
	snk := openModeSink(t, b, "relayed", mq.MetadataNativeStrict)
	if err := snk.Publish(ctx, d.Message, nil); err != nil {
		t.Fatalf("relaying the delivery's message: %v", err)
	}
	if err := snk.Publish(ctx, &mq.Message{Body: []byte("behind")}, nil); err != nil {
		t.Fatalf("publishing the message behind it: %v", err)
	}
	_, queue := addresses(t, cfg, "relayed", "workers")
	if got := readSTOMP(t, stomp, cfg, queue, 2); !slices.Equal(got, []string{"relayed", "behind"}) {
		t.Errorf("a STOMP consumer of the copy read %q, want the copy and the message behind it", got)
	}
}

// sendRaw publishes one message with go-amqp alone, as a client that is not
// iqmq would.
func sendRaw(ctx context.Context, t *testing.T, cfg amq.Config, address string, m *amqp.Message) {
	t.Helper()
	conn, err := amqp.Dial(ctx, "amqp://"+cfg.Addrs[0], &amqp.ConnOptions{
		SASLType: amqp.SASLTypePlain(cfg.Username, string(cfg.Password)),
	})
	if err != nil {
		t.Fatalf("dialling the broker: %v", err)
	}
	defer func() { _ = conn.Close() }()
	sess, err := conn.NewSession(ctx, nil)
	if err != nil {
		t.Fatalf("opening a session: %v", err)
	}
	snd, err := sess.NewSender(ctx, address, nil)
	if err != nil {
		t.Fatalf("attaching a sender to %s: %v", address, err)
	}
	if err := snd.Send(ctx, m, nil); err != nil {
		t.Fatalf("sending: %v", err)
	}
}

// readSTOMP reads up to want messages of one queue with a bare STOMP 1.2
// client, and stops at an ERROR frame, a closed connection or five seconds of
// silence, which it logs.
func readSTOMP(t *testing.T, addr string, cfg amq.Config, queue string, want int) []string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dialling STOMP: %v", err)
	}
	defer func() { _ = conn.Close() }()
	write := func(frame string) {
		if _, err := conn.Write([]byte(frame + "\x00")); err != nil {
			t.Logf("writing a STOMP frame: %v", err)
		}
	}
	write("CONNECT\naccept-version:1.2\nhost:localhost\nlogin:" + cfg.Username + "\npasscode:" + string(cfg.Password) + "\n\n")
	write("SUBSCRIBE\nid:1\ndestination:" + strings.ReplaceAll(queue, ":", "\\c") + "\nack:auto\n\n")
	var got []string
	rd := bufio.NewReader(conn)
	for len(got) < want {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		frame, err := rd.ReadString(0)
		if err != nil {
			t.Logf("the STOMP connection ended: %v", err)
			return got
		}
		head, body, _ := strings.Cut(strings.TrimLeft(strings.TrimSuffix(frame, "\x00"), "\n"), "\n\n")
		switch command, _, _ := strings.Cut(head, "\n"); command {
		case "MESSAGE":
			got = append(got, body)
		case "ERROR":
			t.Logf("the broker answered with a STOMP ERROR: %s", head)
			return got
		}
	}
	return got
}

// brokerAt is the configuration for the broker IQMQ_ARTEMIS_ADDR, or else
// IQMQ_ACTIVEMQ_CLASSIC_ADDR, names, with the credentials TestConformance
// reads, or a skip.
func brokerAt(t *testing.T, prefix string) amq.Config {
	t.Helper()
	addr, broker := os.Getenv("IQMQ_ARTEMIS_ADDR"), activemq.Artemis
	if addr == "" {
		addr, broker = os.Getenv("IQMQ_ACTIVEMQ_CLASSIC_ADDR"), activemq.Classic
	}
	if addr == "" {
		t.Skip("set IQMQ_ARTEMIS_ADDR or IQMQ_ACTIVEMQ_CLASSIC_ADDR (and IQMQ_ACTIVEMQ_USER, " +
			"IQMQ_ACTIVEMQ_PASSWORD, IQMQ_ACTIVEMQ_SCHEDULER for a Classic whose scheduler is on) to run this " +
			"against a broker; what it reads is the question")
	}
	return amq.Config{
		Broker:            broker,
		Addrs:             []string{addr},
		Username:          os.Getenv("IQMQ_ACTIVEMQ_USER"),
		Password:          dsn.Secret(os.Getenv("IQMQ_ACTIVEMQ_PASSWORD")),
		InsecurePlainSASL: true,
		Scheduler:         os.Getenv("IQMQ_ACTIVEMQ_SCHEDULER") != "",
		Prefix:            prefix + strconv.FormatInt(time.Now().UnixNano(), 36) + ".",
	}
}

// TestBrokerReadHeadersOnABroker publishes each of brokerReadHeaders to the
// broker IQMQ_ARTEMIS_ADDR or IQMQ_ACTIVEMQ_CLASSIC_ADDR names, under
// MetadataNativeStrict and then MetadataAdaptive, with a control message
// after each, and then reads what the broker hands back on a message the
// driver delayed and, on Artemis, one it de-duplicated.
//
// Each Strict publication is refused before any I/O; each Adaptive one is
// delivered once, with the header as it was published, and the control after
// it once; and the delayed and de-duplicated messages arrive with no headers.
func TestBrokerReadHeadersOnABroker(t *testing.T) {
	cfg := brokerAt(t, "iqmq.named.")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	for i, h := range brokerReadHeaders {
		if h.since != "" {
			if _, old := rootModuleBefore(t, h.since); old {
				continue
			}
		}
		for _, mode := range []mq.MetadataMode{mq.MetadataNativeStrict, mq.MetadataAdaptive} {
			c := cfg
			c.Prefix += strconv.Itoa(i) + mode.String() + "."
			m := &mq.Message{Body: []byte("named")}
			m.Headers.Add(h.name, []byte(h.value))
			if h.also[0] != "" {
				m.Headers.Add(h.also[0], []byte(h.also[1]))
			}
			ms := []*mq.Message{m}
			if h.twice {
				second := &mq.Message{Body: []byte("named")}
				second.Headers.Add(h.name, []byte(h.value))
				ms = append(ms, second)
			}
			var o *mq.PublishOptions
			if h.delay > 0 {
				if cfg.Broker == activemq.Classic && !cfg.Scheduler {
					continue
				}
				o = &mq.PublishOptions{Delay: h.delay}
			}
			got := publishAndRead(ctx, t, c, mode, ms, o, h.name)
			if h.delay > 0 && got.counts["named"] > 0 && got.after < h.delay {
				t.Errorf("%s under %v: delivered after %v, want the driver's own delay of %v (%s)", h.name, mode,
					got.after, h.delay, h.did)
			}
			if got.counts["named"] > 0 && (got.attempt != 1 || got.redelivered) {
				t.Errorf("%s under %v: the first delivery is attempt %d, redelivered %v; want attempt 1 (%s)", h.name,
					mode, got.attempt, got.redelivered, h.did)
			}
			if got.counts["control"] != 1 {
				t.Errorf("%s under %v: the control delivered %d times, want once (%s)", h.name, mode,
					got.counts["control"], h.did)
			}
			if mode == mq.MetadataNativeStrict {
				if mq.CodeOf(got.err) != mq.CodeInvalidArgument || got.counts["named"] != 0 {
					t.Errorf("%s under MetadataNativeStrict: Publish = %.200v and %d deliveries, want InvalidArgument "+
						"before any I/O (%s)", h.name, got.err, got.counts["named"], h.did)
				}
				continue
			}
			if got.err != nil || got.counts["named"] != len(ms) || got.header != h.value {
				t.Errorf("%s under MetadataAdaptive: Publish = %.200v, %d deliveries, header %q; want %d from the "+
					"envelope with %q (%s)", h.name, got.err, got.counts["named"], got.header, len(ms), h.value, h.did)
			}
		}
	}
	for i, h := range jmsHeadersAsBefore {
		c := cfg
		c.Prefix += "before" + strconv.Itoa(i) + "."
		m := &mq.Message{Body: []byte("named")}
		m.Headers.Add(h[0], []byte(h[1]))
		got := publishAndRead(ctx, t, c, mq.MetadataNativeStrict, []*mq.Message{m}, nil, h[0])
		if got.err != nil || got.counts["named"] != 1 || got.header != h[1] || got.counts["control"] != 1 {
			t.Errorf("%s = %q under MetadataNativeStrict: Publish = %.200v, %d deliveries, header %q; want one "+
				"delivery with it, as before", h[0], h[1], got.err, got.counts["named"], got.header)
		}
	}
	handedBack := map[string]*mq.PublishOptions{}
	if cfg.Broker == activemq.Artemis || cfg.Scheduler {
		handedBack["delayed"] = &mq.PublishOptions{Delay: 300 * time.Millisecond}
	}
	if cfg.Broker == activemq.Artemis {
		handedBack["de-duplicated"] = &mq.PublishOptions{DedupKey: "d-1"}
	}
	for what, o := range handedBack {
		c := cfg
		c.Prefix += what + "."
		got := publishAndRead(ctx, t, c, mq.MetadataNativeStrict, []*mq.Message{{Body: []byte("named")}}, o, "")
		if got.err != nil || got.counts["named"] != 1 || got.headers != "" {
			t.Errorf("a message the driver %s: Publish = %v, %d deliveries, headers %s; want one delivery with none",
				what, got.err, got.counts["named"], got.headers)
		}
	}
}

// readBack is what [publishAndRead] saw.
type readBack struct {
	// err is the first publication's failure, or nil.
	err error
	// counts is how many times each body was delivered.
	counts map[string]int
	// header is the value of the header asked for on the first "named"
	// delivery, and headers every header it carried.
	header, headers string
	// after is how long after the first publication the first "named"
	// delivery arrived, and attempt and redelivered what it said of its
	// history.
	after       time.Duration
	attempt     uint32
	redelivered bool
}

// publishAndRead publishes ms and then a control message on a backend of its
// own, in one metadata mode, and reads deliveries for three seconds.
func publishAndRead(ctx context.Context, t *testing.T, cfg amq.Config, mode mq.MetadataMode, ms []*mq.Message,
	o *mq.PublishOptions, header string,
) readBack {
	t.Helper()
	if err := amq.Provision(ctx, cfg, testkit.Need{Topic: "named", Subscriptions: []string{"workers"}}); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	b, err := amq.OpenBackend(ctx, cfg)
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	defer func() { _ = b.Close() }()
	src, err := b.OpenSource(ctx, mq.SourceConfig{Topic: "named", Subscription: "workers", Prefetch: 8, Metadata: mode})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	defer func() { _ = src.Close() }()
	if err := core.WarmForTest(ctx, b); err != nil {
		t.Fatalf("attaching the receiver: %v", err)
	}
	snk := openModeSink(t, b, "named", mode)
	got := readBack{counts: map[string]int{}}
	start := time.Now()
	for _, m := range ms {
		if err := snk.Publish(ctx, m, o); got.err == nil {
			got.err = err
		}
	}
	if err := snk.Publish(ctx, &mq.Message{Body: []byte("control")}, nil); err != nil {
		t.Errorf("the control publication: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	dst := make([]mq.DriverDelivery, 8)
	for time.Now().Before(deadline) {
		fctx, fcancel := context.WithDeadline(ctx, deadline)
		n, ferr := src.Fetch(fctx, dst)
		fcancel()
		for i := range dst[:n] {
			body := string(dst[i].Message.Body)
			if body == "named" && got.counts[body] == 0 {
				v, _ := dst[i].Message.Headers.Get(header)
				got.header, got.after = string(v), time.Since(start)
				got.attempt, got.redelivered = dst[i].Info.Attempt, dst[i].Info.Redelivered
				for k, v := range dst[i].Message.Headers.All() {
					got.headers += k + "=" + strconv.Quote(string(v)) + " "
				}
			}
			got.counts[body]++
			_ = src.Settler().Ack(ctx, &dst[i])
		}
		if ferr != nil && !errors.Is(ferr, context.DeadlineExceeded) && mq.CodeOf(ferr) != mq.CodeDeadlineExceeded {
			t.Errorf("Fetch: %v", ferr)
			break
		}
	}
	return got
}

// openModeSink opens a sink on one topic in one metadata mode, confirmed on
// acceptance.
func openModeSink(t *testing.T, b *core.Backend, topic string, mode mq.MetadataMode) mq.Sink {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	snk, err := b.OpenSink(ctx, mq.SinkConfig{Topic: topic, Confirmation: mq.ConfirmAccepted, Metadata: mode})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	t.Cleanup(func() { _ = snk.Close() })
	return snk
}

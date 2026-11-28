package stomp_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/drivers/activemq/stomp/internal/stompsrv"
	"github.com/iqhive/iqmq/internal/activemq"
)

// poisonBody is a body the portable envelope claims and cannot open: the
// magic and version are right and nothing after them is.
var poisonBody = []byte("IQMQ\x01\xff\xff\xff\xff")

// TestAnUndecodableDeliveryIsGivenBack is the consumer that stopped for good.
//
// A delivery the source could not decode used to stay unacknowledged with no
// way to settle it, and each one holds a message of the broker's flow-control
// window. `prefetch` of them stopped the subscription, and a reconnect
// redelivered them and stopped it again. Where the configuration has a
// dead-letter route the source now takes it: a copy to Config.DeadLetterTopic
// and then an ACK, or on Classic with no topic a NACK, which Classic
// poison-acks onto its own dead-letter strategy. Artemis with no topic has no
// frame that is not an acknowledgement, so there the delivery is still left
// alone, and the case below pins that it is not destroyed.
//
// So is a Classic delivery whose `message-id` Classic cannot parse back, an
// AMQP 1.0 producer's: Classic closes the connection on an ACK or a NACK of
// it, and a copy to the topic was published again on every redelivery that
// followed (hunt 11, ra11-4).
func TestAnUndecodableDeliveryIsGivenBack(t *testing.T) {
	for _, tc := range []struct {
		name       string
		broker     activemq.Broker
		deadLetter string
		// id is the delivery's `message-id`, or "" for one in Classic's form.
		id string
		// settle is the frame that must name the delivery, or "" for none.
		settle string
		copied bool
	}{
		{"classic/no-topic", activemq.Classic, "", "", "NACK", false},
		{"classic/topic", activemq.Classic, "poison", "", "ACK", true},
		{"artemis/topic", activemq.Artemis, "poison", "", "ACK", true},
		{"artemis/no-topic", activemq.Artemis, "", "", "", false},
		{"classic/no-topic/an id Classic cannot parse", activemq.Classic, "", "ID:order-17", "", false},
		{"classic/topic/an id Classic cannot parse", activemq.Classic, "poison", "ID:order-17", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := brokerServer(t, tc.broker)
			cfg := settings(tc.broker)
			cfg.Addrs = []string{srv.Addr()}
			cfg.Metadata = mq.MetadataPortableEnvelope
			cfg.DeadLetterTopic = tc.deadLetter
			b := openBackend(t, cfg)
			src, consume := openSource(t, b, cfg, srv, "orders", "workers", 4)
			ids := deliver(t, srv, consume, stompsrv.Message{Body: poisonBody, MessageID: tc.id})
			await(t, "the source to refuse the delivery", func() bool { return src.Undecodable() == 1 })
			if tc.settle != "" {
				await(t, "the "+tc.settle+" of the undecodable delivery", func() bool {
					return slices.Contains(srv.SettledIDs(tc.settle), ids[0])
				})
			}
			if tc.id != "" {
				// Nothing is written, so give a wrong answer the time to show.
				for _, cmd := range []string{"SEND", "ACK", "NACK"} {
					if srv.WaitFrames(cmd, 1, 300*time.Millisecond) == nil {
						t.Fatalf("a %s frame reached the server for a delivery Classic cannot settle\n%s", cmd, frameLog(srv))
					}
				}
			}
			for _, cmd := range []string{"ACK", "NACK"} {
				if cmd != tc.settle && slices.Contains(srv.SettledIDs(cmd), ids[0]) {
					t.Fatalf("the undecodable delivery was settled with %s; want %q\n%s", cmd, tc.settle, frameLog(srv))
				}
			}
			// The source publishes nothing else, so any SEND is the copy. Its
			// body is not compared: the dead-letter sink wraps it in the
			// configured envelope like any other publication.
			copied := len(srv.FramesOf("SEND")) > 0
			if copied != tc.copied {
				t.Fatalf("a dead-letter copy was published = %v, want %v\n%s", copied, tc.copied, frameLog(srv))
			}
		})
	}
}

// classicNativeBody is the body ActiveMQ Classic 6.2.0 sent a STOMP subscriber
// for drivers/activemq's publication of "from-amqp" with Message.ID "id-1" and
// the header tenant: acme, measured: the AMQP 1.0 header, properties and
// application-properties sections and then the data section.
const classicNativeBody = "\x00Sp\xd0\x00\x00\x00\a\x00\x00\x00\x02AP\x00" +
	"\x00Ss\xd0\x00\x00\x00\n\x00\x00\x00\x01\xa1\x04id-1" +
	"\x00St\xd1\x00\x00\x00\x12\x00\x00\x00\x02\xa1\x06tenant\xa1\x04acme" +
	"\x00Su\xa0\tfrom-amqp"

// TestAClassicDeliveryOfAnAMQPPublicationCarriesItsPayload is a STOMP
// consumer on Classic of a message an AMQP 1.0 producer sent. Classic stores
// such a message as it arrived and hands a STOMP subscriber the encoded AMQP
// message as the body, marked `JMS_AMQP_NATIVE: true`, and the consumer
// received those bytes as the body, with the marker filtered and no error
// (hunt 11, ra11-5). The payload is read out of the data section now, and the
// headers Classic copied from the application properties are kept. A marked
// body that is not one iqmq can carry is given back as an undecodable one. The
// marker means nothing to the driver on Artemis, which converts the message
// itself.
func TestAClassicDeliveryOfAnAMQPPublicationCarriesItsPayload(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		broker activemq.Broker
		body   string
		want   string
	}{
		{"classic", activemq.Classic, classicNativeBody, "from-amqp"},
		{"classic/an amqp-value string", activemq.Classic, "\x00Sw\xa1\x09from-amqp", "from-amqp"},
		{"classic/an amqp-sequence", activemq.Classic, "\x00Sv\xc0\x03\x01\x54\x01", ""},
		{"classic/an amqp-sequence with a message-id", activemq.Classic, "\x00Ss\xc0\x06\x01\xa1\x03a:1\x00Sv\xc0\x03\x01\x54\x01", ""},
		{"artemis", activemq.Artemis, classicNativeBody, classicNativeBody},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := brokerServer(t, tc.broker)
			cfg := settings(tc.broker)
			cfg.Addrs = []string{srv.Addr()}
			src, consume := openSource(t, openBackend(t, cfg), cfg, srv, "orders", "workers", 4)
			ids := deliver(t, srv, consume, stompsrv.Message{Body: []byte(tc.body), Headers: [][2]string{
				{"JMS_AMQP_NATIVE", "true"}, {"tenant", "acme"},
			}})
			if tc.want == "" {
				await(t, "the source to refuse the delivery", func() bool { return src.Undecodable() == 1 })
				if strings.HasPrefix(tc.body, "\x00Ss\xc0") {
					// Classic applies no NACK of a publication with its
					// producer's message-id, so none is written.
					if srv.WaitFrames("NACK", 1, 300*time.Millisecond) == nil {
						t.Fatalf("a NACK reached the server for a delivery Classic cannot settle\n%s", frameLog(srv))
					}
					return
				}
				await(t, "the NACK of the undecodable delivery", func() bool {
					return slices.Contains(srv.SettledIDs("NACK"), ids[0])
				})
				return
			}
			got := fetchN(t, src, 1)[0].Message
			if string(got.Body) != tc.want {
				t.Errorf("the delivery's body is %q, want %q", got.Body, tc.want)
			}
			if v, _ := got.Headers.Get("tenant"); string(v) != "acme" || got.Headers.Len() != 1 {
				t.Errorf("the delivery's headers are %v, want tenant: acme alone", got.Headers)
			}
		})
	}
}

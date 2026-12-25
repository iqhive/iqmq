package amqp10_test

import (
	"bytes"
	"net"
	"strconv"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
)

// textMark is what [badText] replaces.
const textMark = "\x01\x02\x03"

// badText is a connection that sends bytes that are not UTF-8 for textMark.
// go-amqp does not encode such text, and another producer's library may.
type badText struct{ net.Conn }

func (c badText) Write(b []byte) (int, error) {
	return c.Conn.Write(bytes.ReplaceAll(b, []byte(textMark), []byte("\xff\xfe\xfd")))
}

// badTextSession is a session on a [badText] connection to the broker.
func badTextSession(t *testing.T, addr string) *amqp.Session {
	t.Helper()
	nc, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	conn, err := amqp.NewConn(t.Context(), badText{nc}, &amqp.ConnOptions{
		HostName: "vhost:/", SASLType: amqp.SASLTypePlain("guest", "guest"),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	sess, err := conn.NewSession(t.Context(), nil)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	return sess
}

// TestAMessageThatCannotBeCopiedStaysInItsQueueOnABroker puts a message in front
// of others that the consumer cannot decode and cannot send a copy of. The others
// arrive, and the message is still in the queue once the consumer has closed.
//
// Every move of it failed and gave it back, and RabbitMQ dropped it after 21 of
// those, in a few milliseconds.
func TestAMessageThatCannotBeCopiedStaysInItsQueueOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.1.7"); old {
		t.Skipf("drivers/amqp10 %s gives the message back at once", v)
	}
	// RabbitMQ's max_message_size, less the 8 bytes in front of the body.
	const largest = 16<<20 - 8
	for _, tc := range []struct {
		name string
		msg  amqp.Message
	}{
		{"text that is not UTF-8", amqp.Message{
			ApplicationProperties: map[string]any{"k": textMark}, Data: [][]byte{[]byte("plain")},
		}},
		{"a size at the broker's limit", amqp.Message{Data: [][]byte{make([]byte, largest)}}},
	} {
		for _, qtype := range []string{"quorum", "classic"} {
			t.Run(tc.name+", "+qtype, func(t *testing.T) {
				prefix := "iqmq-test-nocopy-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
				queue := undecodableQueue(t, container, prefix, qtype)
				sess := badTextSession(t, addr)
				send(t, sess, queue, &tc.msg)
				b, cons := pacedConsumer(t, addr, prefix, mq.MetadataPortableEnvelope)
				snk := openSinks(t, b, 1, mq.MetadataPortableEnvelope)[0]
				for i := range 30 {
					if err := publishOn(t, snk); err != nil {
						t.Fatalf("publication %d: %v", i, err)
					}
					d := receiveWithin(t, cons)
					if err := d.Ack(); err != nil {
						t.Fatalf("Ack %d: %v", i, err)
					}
				}
				if got := b.Stats(); got.Undecodable != 1 || got.MovesAbandoned != 0 || got.Losses != 0 {
					t.Errorf("Stats() = %+v, want the message met once and held, on one connection", got)
				}
				if err := cons.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
				if n := drain(t, sess, queue); n != 1 {
					t.Errorf("%d messages are left in the queue, want the one that cannot be copied", n)
				}
			})
		}
	}
}

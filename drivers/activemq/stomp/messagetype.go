package stomp

import (
	"bytes"
	"unicode/utf8"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/internal/activemq"
	"github.com/iqhive/iqmq/internal/activemq/protocol"
)

// messageTypeHeader is the SEND frame header that says which JMS message
// ActiveMQ Classic makes of the frame: `text` or `bytes`, in any case. The
// shared mapping refuses every other value.
//
// `text` is for a body that is valid UTF-8. Classic reads the body as a string,
// with U+FFFD for each part it cannot decode, and sends that to a STOMP
// consumer under the publication's own `content-length`. U+FFFD is three bytes,
// so the frame is rarely as long as it says. go-stomp then cannot read it and
// ends the connection, and the message is at the head of the queue again.
// Measured on Classic 6.2.0: of 35 bodies it changed those that are not valid
// UTF-8 and no other, and with `a\xffz` every connection that was given the
// message ended, 5,875 of them in 8 s, so that what was behind it came late or
// not at all. Artemis 2.44.0 hands over every body as it was published, whatever
// the header says.
//
// So the driver does not publish such a message to Classic ([Sink.textBody]),
// and does not hand back a header it would then refuse ([dropMessageType]).
const messageTypeHeader = "amq-msg-type"

// isText reports whether Classic reads v, an `amq-msg-type`, as `text`.
func isText(v []byte) bool { return bytes.EqualFold(v, []byte("text")) }

// textBody keeps ActiveMQ Classic from making a text message of a body that is
// not valid UTF-8. It refuses the `amq-msg-type: text` in f, or drops and
// counts it under MetadataLenientDrop, which leaves Classic a bytes message.
//
// body is the one that goes on the wire, and is read only when the header is
// there. An enveloped frame has none of the application's headers, which is how
// MetadataAdaptive carries what this refuses ([Sink.frameFor]).
func (s *Sink) textBody(f *protocol.Fields, body []byte, lenient bool) error {
	if s.b.cfg.Broker != activemq.Classic {
		return nil
	}
	for i := range f.Props {
		if e := &f.Props[i]; e.Key != messageTypeHeader || !isText(e.Bin) || utf8.Valid(body) {
			continue
		}
		if !lenient {
			return errTextBody
		}
		// The mapping leaves one header of a name, so there is no other.
		f.Props = append(f.Props[:i], f.Props[i+1:]...)
		f.Dropped++
		return nil
	}
	return nil
}

// dropMessageType leaves the `amq-msg-type` out of m, a delivery as ActiveMQ
// Classic sent it, when the driver would refuse to publish m to Classic with
// it: a value Classic cannot read, or `text` on a body that is not valid UTF-8.
//
// An AMQP 1.0 producer can send either, as an application property of that name,
// because Classic copies those into frame headers and leaves the body alone.
// The dead-letter copy is published with the headers of the delivery, by this
// driver and by the runner alike. With the header on it, up to v1.1.6, a `text`
// copy stopped the consumers of the dead-letter topic, and Classic refused one
// of any other type, so the message was never dead-lettered.
func dropMessageType(m *mq.Message) {
	v, ok := m.Headers.Get(messageTypeHeader)
	if !ok || bytes.EqualFold(v, []byte("bytes")) || isText(v) && utf8.Valid(m.Body) {
		return
	}
	m.Headers.Delete(messageTypeHeader)
}

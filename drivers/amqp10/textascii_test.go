package amqp10_test

import (
	"testing"

	mq "github.com/iqhive/iqmq"
	aq "github.com/iqhive/iqmq/drivers/amqp10"
)

// TestALoneContinuationByteIsNotText holds the boundary of the text fields'
// ASCII fast path: the bytes are ORed together and a result below 0x80 is
// ASCII. 0x80 itself, a continuation byte with nothing before it, is not
// UTF-8, and the bound that let it through as ASCII would publish a message
// go-amqp then refuses to marshal; "\xff", which TestATextFieldThatIsNotUTF8
// uses, is above any bound and cannot tell.
func TestALoneContinuationByteIsNotText(t *testing.T) {
	const lone = "\x80"
	for _, mode := range []mq.MetadataMode{
		mq.MetadataNativeStrict, mq.MetadataLenientDrop, mq.MetadataAdaptive, mq.MetadataPortableEnvelope,
	} {
		for name, set := range map[string]func(m *mq.Message){
			"ID":              func(m *mq.Message) { m.ID = lone },
			"CorrelationID":   func(m *mq.Message) { m.Properties.CorrelationID = lone },
			"ContentType":     func(m *mq.Message) { m.Properties.ContentType = lone },
			"ContentEncoding": func(m *mq.Message) { m.Properties.ContentEncoding = lone },
			"ReplyTo":         func(m *mq.Message) { m.Properties.ReplyTo = lone },
			"CausationID":     func(m *mq.Message) { m.Properties.CausationID = lone },
		} {
			m := &mq.Message{Body: []byte("x")}
			set(m)
			if _, err := mapperFor(t, mode).Encode(aq.NewBuf(), m, nil); mq.CodeOf(err) != mq.CodeInvalidArgument {
				t.Errorf("%v, %s holding a lone 0x80: Encode = %v (code %v), want CodeInvalidArgument", mode, name,
					err, mq.CodeOf(err))
			}
		}
	}
}

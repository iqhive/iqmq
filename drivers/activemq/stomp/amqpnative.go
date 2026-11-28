package stomp

import (
	"encoding/binary"

	"github.com/iqhive/iqmq/internal/errcode"
)

// amqpNativeHeader is the frame header ActiveMQ Classic puts on a delivery
// whose body is an encoded AMQP 1.0 message.
//
// Classic stores an AMQP 1.0 publication as it arrived (the pinned image's
// default transformer is `native`) and hands a STOMP subscriber those bytes as
// the frame's body, with `JMS_AMQP_NATIVE: true`. It copies the application
// properties into frame headers, and the properties section into the fields it
// has headers for, so the body is the one thing that arrives wrong. Measured
// on 6.2.0: a publication of "from-amqp" through drivers/activemq arrived as a
// 33-byte body, the header and properties sections and then a data section
// with "from-amqp" at the end. Artemis converts the message and delivers the
// payload.
const amqpNativeHeader = "JMS_AMQP_NATIVE"

// nativeBody is the payload of an encoded AMQP 1.0 message, as drivers/amqp10
// decodes one: its data sections joined, or an amqp-value that holds a binary,
// a string or a null, or nil for a message with no body. An amqp-sequence, an
// amqp-value of another type and bytes that are not an AMQP message are
// refused, and the delivery goes where any delivery this driver cannot decode
// goes ([Source.giveBack]).
//
// Only the sections are read ([sections]), so nothing inside a header,
// properties or annotations section is decoded. The payload is b's own bytes
// unless several data sections have to be joined.
func nativeBody(b []byte) ([]byte, error) {
	var body []byte
	sawData, sawValue := false, false
	err := sections(b, func(code uint64, v []byte) error {
		switch code {
		case sectionData:
			payload, ok := binaryOrString(v, 0xa0)
			if !ok || sawValue {
				return errNativeBody
			}
			if sawData {
				// A full slice expression, so the join copies rather than
				// writing over the bytes after the first section.
				body = append(body[:len(body):len(body)], payload...)
			} else {
				body = payload
			}
			sawData = true
		case sectionValue:
			if sawData || sawValue {
				return errNativeBody
			}
			sawValue = true
			if payload, ok := binaryOrString(v, 0xa0, 0xa1); ok {
				body = payload
			} else if len(v) != 1 || v[0] != 0x40 { // null
				return errNativeBody
			}
		case sectionSequence:
			return errNativeBody
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return body, nil
}

// nativeMessageID reports whether b, an encoded AMQP 1.0 message, carries a
// message-id: the first field of its properties section, present and not
// null. Bytes that do not reach a properties section carry none.
//
// It is what makes such a delivery unsettleable over STOMP on Classic
// ([classicRefuses]). Classic's AMQP 1.0 receiver gives the stored message an
// identifier of its own and keeps the producer's message-id only as the text
// a STOMP subscriber sees as `message-id` (activemq-amqp 6.2.0, AmqpReceiver),
// and an ACK or a NACK names the message by that text.
func nativeMessageID(b []byte) bool {
	found := false
	_ = sections(b, func(code uint64, v []byte) error {
		if code == sectionProperties {
			found = firstFieldSet(v)
		}
		return nil
	})
	// An id already seen counts, even when a later section does not parse:
	// the properties come before the body, and Classic stored the message
	// under the id as it read it.
	return found
}

// firstFieldSet reports whether v, an encoded list, has a first element that
// is not null: list0 (0x45) has none, list8 (0xc0) and list32 (0xd0) a count
// after their size. Anything else is not a properties section and has none.
func firstFieldSet(v []byte) bool {
	var count uint32
	var first int
	switch {
	case len(v) >= 4 && v[0] == 0xc0:
		count, first = uint32(v[2]), 3
	case len(v) >= 10 && v[0] == 0xd0:
		count, first = binary.BigEndian.Uint32(v[5:9]), 9
	default:
		return false
	}
	return count > 0 && v[first] != 0x40
}

// sections calls each with the code and the encoded value of every section of
// b, an encoded AMQP 1.0 message, in order, and stops at the first error. Each
// section is a described type whose value is skipped by its encoded size,
// which the AMQP 1.0 type system puts in the format code's top nibble (part
// 1, section 1.2).
func sections(b []byte, each func(code uint64, v []byte) error) error {
	for len(b) > 0 {
		if b[0] != 0x00 {
			return errNativeBody
		}
		code, n, err := sectionCode(b[1:])
		if err != nil {
			return err
		}
		b = b[1+n:]
		size, err := valueSize(b, 0)
		if err != nil {
			return err
		}
		v := b[:size]
		b = b[size:]
		if err := each(code, v); err != nil {
			return err
		}
	}
	return nil
}

// The section descriptors of an AMQP 1.0 message, as small ulongs, from the
// header (0x70) to the footer (0x78).
const (
	sectionHeader     = 0x70
	sectionProperties = 0x73
	sectionData       = 0x75
	sectionSequence   = 0x76
	sectionValue      = 0x77
	sectionFooter     = 0x78
)

// sectionNames are the symbolic descriptors of the same sections.
var sectionNames = map[string]uint64{
	"amqp:header:list":                sectionHeader,
	"amqp:delivery-annotations:map":   0x71,
	"amqp:message-annotations:map":    0x72,
	"amqp:properties:list":            sectionProperties,
	"amqp:application-properties:map": 0x74,
	"amqp:data:binary":                sectionData,
	"amqp:amqp-sequence:list":         sectionSequence,
	"amqp:amqp-value:*":               sectionValue,
	"amqp:footer:map":                 sectionFooter,
}

// sectionCode reads a section's descriptor at the start of b, a small ulong,
// a ulong or a symbol, and returns the section's code and the descriptor's
// size.
func sectionCode(b []byte) (uint64, int, error) {
	size, err := valueSize(b, 0)
	if err != nil {
		return 0, 0, err
	}
	var code uint64
	switch b[0] {
	case 0x53: // smallulong
		code = uint64(b[1])
	case 0x80: // ulong
		code = binary.BigEndian.Uint64(b[1:9])
	case 0xa3, 0xb3: // sym8, sym32
		code = sectionNames[string(variable(b[:size]))]
	}
	if code < sectionHeader || code > sectionFooter {
		return 0, 0, errNativeBody
	}
	return code, size, nil
}

// binaryOrString is the bytes of v, an encoded value whose format code is one
// of codes or its four-byte form (0xa0 vbin8 and 0xb0 vbin32, 0xa1 str8 and
// 0xb1 str32), and false for any other value.
func binaryOrString(v []byte, codes ...byte) ([]byte, bool) {
	if len(v) == 0 {
		return nil, false
	}
	for _, c := range codes {
		if v[0] == c || v[0] == c+0x10 {
			return variable(v), true
		}
	}
	return nil, false
}

// variable is the bytes of v, a variable-width value of the size
// [valueSize] measured: after a one-byte size for a 0xa_ format code and a
// four-byte one for a 0xb_. Its capacity ends with v, so a caller that appends
// to a body made of it reallocates rather than writing over the sections after
// it, which [nativeMessageID] reads again at settlement
// (TestAnAppendToTheBodyLeavesTheFrameAlone).
func variable(v []byte) []byte {
	if v[0]>>4 == 0xa {
		return v[2:len(v):len(v)]
	}
	return v[5:len(v):len(v)]
}

// maxDescribed bounds how deeply described types may nest inside one value,
// so that a body of nothing but descriptors cannot exhaust the stack.
const maxDescribed = 16

// valueSize is the encoded size of the AMQP value at the start of b, checked
// against b's length. The format code's top nibble gives it: a fixed width of
// 0, 1, 2, 4, 8 or 16 bytes after the code, or a one- or four-byte size and
// then that many bytes for a variable, compound or array value. A described
// value is its descriptor and then its value.
func valueSize(b []byte, depth int) (int, error) {
	if len(b) == 0 {
		return 0, errNativeBody
	}
	if b[0] == 0x00 {
		if depth >= maxDescribed {
			return 0, errNativeBody
		}
		d, err := valueSize(b[1:], depth+1)
		if err != nil {
			return 0, err
		}
		v, err := valueSize(b[1+d:], depth+1)
		if err != nil {
			return 0, err
		}
		return 1 + d + v, nil
	}
	var size int
	switch b[0] >> 4 {
	case 0x4:
		size = 1
	case 0x5:
		size = 2
	case 0x6:
		size = 3
	case 0x7:
		size = 5
	case 0x8:
		size = 9
	case 0x9:
		size = 17
	case 0xa, 0xc, 0xe:
		if len(b) < 2 {
			return 0, errNativeBody
		}
		size = 2 + int(b[1])
	case 0xb, 0xd, 0xf:
		if len(b) < 5 {
			return 0, errNativeBody
		}
		n := binary.BigEndian.Uint32(b[1:5])
		if uint64(n) > uint64(len(b)-5) {
			return 0, errNativeBody
		}
		size = 5 + int(n)
	default:
		return 0, errNativeBody
	}
	if size > len(b) {
		return 0, errNativeBody
	}
	return size, nil
}

// errNativeBody is a Classic delivery marked as an encoded AMQP 1.0 message
// whose body this driver cannot read as one ([nativeBody]).
var errNativeBody = errcode.New(errcode.CorruptMessage,
	"iqmq/activemq/stomp: ActiveMQ Classic marked this delivery's body as an encoded AMQP 1.0 message (JMS_AMQP_NATIVE), and it is not one whose body iqmq can carry: an amqp-sequence, an amqp-value that is not a binary, a string or a null, or bytes that are not an AMQP message")

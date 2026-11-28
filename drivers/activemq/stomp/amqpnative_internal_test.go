package stomp

import (
	"bytes"
	"strings"
	"testing"
)

// TestNativeBodyReadsTheBodySection holds [nativeBody] to drivers/amqp10's
// reading of a body, on the bytes Classic 6.2.0 sent a STOMP subscriber for
// publications through drivers/activemq and on hand-made sections around them.
func TestNativeBodyReadsTheBodySection(t *testing.T) {
	t.Parallel()
	const (
		// header {durable: false} and the properties section with no
		// fields, as Classic sent them for a publication with no ID.
		header     = "\x00Sp\xd0\x00\x00\x00\a\x00\x00\x00\x02AP\x00"
		properties = "\x00SsE"
		// The properties section with message-id "id-1", and the
		// application properties {tenant: acme}.
		propertiesID = "\x00Ss\xd0\x00\x00\x00\n\x00\x00\x00\x01\xa1\x04id-1"
		appProps     = "\x00St\xd1\x00\x00\x00\x12\x00\x00\x00\x02\xa1\x06tenant\xa1\x04acme"
		data         = "\x00Su\xa0\tfrom-amqp"
	)
	symbolic := "\x00\xa3\x10amqp:data:binary\xb0\x00\x00\x00\x03abc"
	big := strings.Repeat("x", 300)
	for _, tc := range []struct {
		name string
		in   string
		want []byte
		bad  bool
	}{
		{name: "Classic's 33 bytes for a publication with no ID", in: header + properties + data, want: []byte("from-amqp")},
		{name: "Classic's 73 bytes for one with an ID and a header", in: header + propertiesID + appProps + data, want: []byte("from-amqp")},
		{name: "a data section alone", in: data, want: []byte("from-amqp")},
		{name: "a four-byte data section", in: "\x00Su\xb0\x00\x00\x01\x2c" + big, want: []byte(big)},
		{name: "two data sections are one body", in: data + "\x00Su\xa0\x01!", want: []byte("from-amqp!")},
		{name: "an empty data section is an empty body", in: "\x00Su\xa0\x00", want: []byte{}},
		{name: "an amqp-value string", in: "\x00Sw\xa1\x02hi", want: []byte("hi")},
		{name: "an amqp-value binary", in: "\x00Sw\xa0\x02\x00\xff", want: []byte{0x00, 0xff}},
		{name: "an amqp-value null is no body", in: header + "\x00Sw@", want: nil},
		{name: "no body section is no body", in: header + properties, want: nil},
		{name: "a ulong descriptor", in: "\x00\x80\x00\x00\x00\x00\x00\x00\x00\x75\xa0\x02ok", want: []byte("ok")},
		{name: "a symbolic descriptor", in: symbolic, want: []byte("abc")},
		{name: "a footer after the body", in: data + "\x00Sx\xc1\x01\x00", want: []byte("from-amqp")},
		{name: "an amqp-sequence", in: "\x00Sv\xc0\x03\x01\x54\x01", bad: true},
		{name: "an amqp-value integer", in: "\x00Sw\x54\x07", bad: true},
		{name: "a data section and an amqp-value", in: data + "\x00Sw\xa1\x02hi", bad: true},
		{name: "a data section that is a string", in: "\x00Su\xa1\x02hi", bad: true},
		{name: "a plain body", in: "from-amqp", bad: true},
		{name: "a truncated data section", in: "\x00Su\xa0\x09from", bad: true},
		{name: "a four-byte size past the end", in: "\x00Su\xb0\xff\xff\xff\xffx", bad: true},
		{name: "a section descriptor outside the message", in: "\x00S\x10\xa0\x01x", bad: true},
		{name: "an unknown symbolic descriptor", in: "\x00\xa3\x03foo\xa0\x01x", bad: true},
		{name: "a lone constructor", in: "\x00", bad: true},
		{name: "descriptors nested past the bound", in: "\x00Sw" + strings.Repeat("\x00", 100) + "S\x01@", bad: true},
		{name: "an invalid format code", in: "\x00Su\x21", bad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := nativeBody([]byte(tc.in))
			if tc.bad {
				if err == nil {
					t.Fatalf("nativeBody = %q, want a refusal", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("nativeBody: %v", err)
			}
			if !bytes.Equal(got, tc.want) || (got == nil) != (tc.want == nil) {
				t.Errorf("nativeBody = %q (nil %v), want %q (nil %v)", got, got == nil, tc.want, tc.want == nil)
			}
		})
	}
}

// TestNativeMessageIDReadsThePropertiesSection holds [nativeMessageID] to the
// first field of the properties section, on the two properties sections
// Classic 6.2.0 sent (no fields, and a list32 whose message-id is "id-1") and
// on hand-made ones. Anything that is not an AMQP message carries no id.
func TestNativeMessageIDReadsThePropertiesSection(t *testing.T) {
	t.Parallel()
	const data = "\x00Su\xa0\x01b"
	for _, tc := range []struct {
		name string
		in   string
		want bool
	}{
		{"Classic's properties with no fields", "\x00Sp\xd0\x00\x00\x00\a\x00\x00\x00\x02AP\x00\x00SsE" + data, false},
		{"Classic's list32 with message-id id-1", "\x00Ss\xd0\x00\x00\x00\n\x00\x00\x00\x01\xa1\x04id-1" + data, true},
		{"a list8 with a string id", "\x00Ss\xc0\x06\x01\xa1\x03a:1" + data, true},
		{"a ulong id", "\x00Ss\xc0\x0a\x01\x80\x00\x00\x00\x00\x00\x00\x00\x07" + data, true},
		{"a described id", "\x00Ss\xc0\x05\x01\x00S\x01@" + data, true},
		{"an id that is null, with a user-id after it", "\x00Ss\xc0\x05\x02@\xa0\x01u" + data, false},
		{"a list8 with no fields", "\x00Ss\xc0\x01\x00" + data, false},
		{"a list32 with no fields", "\x00Ss\xd0\x00\x00\x00\x04\x00\x00\x00\x00" + data, false},
		{"no properties section", data, false},
		{"a properties section that is not a list", "\x00Ss\xa1\x01x" + data, false},
		{"bytes that are not an AMQP message", "a:1:2:3", false},
		{"a truncated message after an id", "\x00Ss\xc0\x06\x01\xa1\x03a:1\x00Su\xa0\x09b", true},
		{"a truncated message before the properties", "\x00Su\xa0\x09b\x00Ss\xc0\x06\x01\xa1\x03a:1", false},
	} {
		if got := nativeMessageID([]byte(tc.in)); got != tc.want {
			t.Errorf("%s: nativeMessageID = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestAnAppendToTheBodyLeavesTheFrameAlone is a caller appending to the body
// [nativeBody] handed over, of a frame with a section after its data section.
// The body was a slice of the frame whose capacity ran to the frame's end, so
// the append wrote over the footer, [nativeMessageID] no longer parsed the
// frame at settlement, and the ACK of a delivery Classic cannot settle went out
// (review 12, round 2, N1). The payload's capacity ends with it now, for a data
// section and for an amqp-value.
func TestAnAppendToTheBodyLeavesTheFrameAlone(t *testing.T) {
	t.Parallel()
	const props = "\x00Ss\xd0\x00\x00\x00\n\x00\x00\x00\x01\xa1\x04id-1" // message-id "id-1"
	const footer = "\x00Sx\xc1\x01\x00"
	for _, body := range []string{"\x00Su\xa0\x01x", "\x00Sw\xa1\x01x", "\x00Su\xb0\x00\x00\x00\x01x"} {
		frame := []byte(props + body + footer)
		keep := bytes.Clone(frame)
		got, err := nativeBody(frame)
		if err != nil || string(got) != "x" {
			t.Fatalf("nativeBody = %q, %v", got, err)
		}
		_ = append(got, 'y', 'y', 'y')
		if !bytes.Equal(frame, keep) || !nativeMessageID(frame) {
			t.Errorf("after an append to the body (cap %d) the frame is %q and its message-id seen %v",
				cap(got), frame, nativeMessageID(frame))
		}
	}
}

// TestNativeBodyDoesNotWriteOverTheFrame is the join of several data sections:
// the first section's payload is the frame's own bytes, and appending the
// second to it must copy rather than write over what follows it in the frame.
func TestNativeBodyDoesNotWriteOverTheFrame(t *testing.T) {
	t.Parallel()
	in := []byte("\x00Su\xa0\x01a\x00Su\xa0\x01b")
	keep := bytes.Clone(in)
	got, err := nativeBody(in)
	if err != nil || string(got) != "ab" {
		t.Fatalf("nativeBody = %q, %v", got, err)
	}
	if !bytes.Equal(in, keep) {
		t.Errorf("nativeBody changed the frame's bytes to %q", in)
	}
}

// FuzzNativeBody: nativeBody reads bytes an AMQP 1.0 producer and the broker
// chose, so whatever they are it returns, without a panic, and a payload it
// returns lies inside them.
func FuzzNativeBody(f *testing.F) {
	f.Add([]byte("\x00Sp\xd0\x00\x00\x00\a\x00\x00\x00\x02AP\x00\x00SsE\x00Su\xa0\tfrom-amqp"))
	f.Add([]byte("\x00Su\xa0\x01a\x00Su\xa0\x01b"))
	f.Add([]byte("\x00Sw\xa1\x02hi"))
	f.Add([]byte("\x00\x00\x00\x00\x00"))
	f.Fuzz(func(t *testing.T, in []byte) {
		got, err := nativeBody(in)
		if err == nil && len(got) > len(in) {
			t.Fatalf("a %d-byte body from %d bytes", len(got), len(in))
		}
		_ = nativeMessageID(in)
	})
}

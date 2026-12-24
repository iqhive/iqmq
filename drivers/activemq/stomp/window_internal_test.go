package stomp

import (
	"strings"
	"testing"

	gostomp "github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"
)

// TestTheWindowChargeIsTheFrameOnTheWire compares a delivery's charge with the
// octets Artemis wrote for it, the line feed after the NUL among them. A
// charge one octet short is a window that is full and is not said to be.
func TestTheWindowChargeIsTheFrameOnTheWire(t *testing.T) {
	t.Parallel()
	for name, wire := range map[string]string{
		"no body":                "MESSAGE\nsubscription:1\nmessage-id:5\n\n\x00\n",
		"a body with a NUL":      "MESSAGE\nsubscription:1\ncontent-length:3\n\na\x00b\x00\n",
		"escapes":                "MESSAGE\nk\\cey:a\\\\b\\cc\\nd\\re\n\nbody\x00\n",
		"a repeated header":      "MESSAGE\nk:one\nk:two\n\nbody\x00\n",
		"letters of two octets":  "MESSAGE\nk:\u00fcn\u00ef\n\nbody\x00\n",
		"a header with no value": "MESSAGE\nk:\n\nbody\x00\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f, err := frame.NewReader(strings.NewReader(wire)).Read()
			if err != nil {
				t.Fatalf("reading the frame: %v", err)
			}
			if got := windowCharge(&gostomp.Message{Header: f.Header, Body: f.Body}); got != int64(len(wire)) {
				t.Errorf("the charge is %d, want the frame's %d octets", got, len(wire))
			}
		})
	}
}

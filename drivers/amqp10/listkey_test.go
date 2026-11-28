package amqp10_test

import (
	"runtime/debug"
	"slices"
	"testing"

	amqp "github.com/iqhive/go-amqp"

	aq "github.com/iqhive/iqmq/drivers/amqp10"
)

// unhashableKeyMessages are encoded AMQP messages with a map key no Go map can
// hold: a list or a binary in the message annotations, the delivery
// annotations or the footer, and a described type holding a list as a key of
// an amqp-value map. AMQP allows any type as a map key, and the peer, or any
// producer the broker relays, chooses it.
var unhashableKeyMessages = map[string]string{
	"message annotations, list key":   "\x00Sr\xc1\x03\x02\x45\x41\x00Su\xa0\x01x",
	"message annotations, binary key": "\x00Sr\xc1\x05\x02\xa0\x01\xff\x41\x00Su\xa0\x01x",
	"delivery annotations, list key":  "\x00Sq\xc1\x03\x02\x45\x41\x00Su\xa0\x01x",
	"footer, list key":                "\x00Su\xa0\x01x\x00Sx\xc1\x03\x02\x45\x41",
	"amqp-value map, described key":   "\x00Sw\xc1\x0d\x02\x00\x80\x00\x00\x00\x01\x00\x00\x00\x00\x45\x41",
}

// TestTheClientRefusesAnUnhashableMapKey (kp11-6): go-amqp v1.7.0 stores such
// a key in a Go map and panics, "hash of unhashable type []interface {}", and
// it decodes a delivery on its receiver's own goroutine (Receiver.muxReceive),
// where no caller can recover: one crafted message crashes every drivers/amqp10
// consumer process that receives it, measured through ActiveMQ Classic 6.2.0
// with a STOMP producer sending JMS_AMQP_NATIVE. The decode here is that same
// function, Message.Unmarshal, run on the test's goroutine so the panic can be
// caught. A fixed client refuses the message with an error, which closes the
// link, and the process survives: github.com/iqhive/go-amqp v1.8.0, the fork
// drivers/amqp10 requires, is upstream's main with that fix (offered upstream
// as Azure/go-amqp#390).
//
// It skips, saying so, if the module links a go-amqp known to panic, after
// checking that it still does, which is how it guards a move back to upstream
// before upstream releases the fix.
func TestTheClientRefusesAnUnhashableMapKey(t *testing.T) {
	version, broken := goAMQPPanicsOnUnhashableKeys(t)
	for label, encoded := range unhashableKeyMessages {
		var m amqp.Message
		panicked, err := unmarshalRecovering(&m, []byte(encoded))
		switch {
		case broken && panicked == nil:
			t.Fatalf("%s: go-amqp %s no longer panics (%v); move the gate in goAMQPPanicsOnUnhashableKeys", label, version, err)
		case broken:
		case panicked != nil:
			t.Errorf("%s: go-amqp %s panics decoding it: %v; on the receiver's goroutine that ends the process", label, version, panicked)
		case err == nil:
			t.Errorf("%s: go-amqp %s decoded it without an error", label, version)
		}
	}
	if broken {
		t.Skipf("go-amqp %s panics on a map key that is not a valid Go map key, on its receiver's goroutine, so one "+
			"crafted message crashes the consumer process (kp11-6); this test runs once drivers/amqp10 requires a "+
			"go-amqp that refuses such a key", version)
	}
}

// unmarshalRecovering decodes b into m and returns the panic value when the
// decode panicked, and its error.
func unmarshalRecovering(m *amqp.Message, b []byte) (panicked any, err error) {
	defer func() { panicked = recover() }()
	return nil, m.UnmarshalBinary(b)
}

// goAMQPPanicsOnUnhashableKeys reports the go-amqp version this test binary
// links, and whether it is one known to panic on an unhashable map key: every
// release of github.com/Azure/go-amqp up to v1.7.0 (main at 50f41d0, after
// v1.7.0, still does). github.com/iqhive/go-amqp carries the fix from its
// first release, v1.8.0, and a replacement is taken to carry it.
func goAMQPPanicsOnUnhashableKeys(t testing.TB) (string, bool) {
	t.Helper()
	info, ok := debug.ReadBuildInfo()
	if !ok {
		t.Fatal("this test binary carries no build information")
	}
	for _, dep := range info.Deps {
		if dep.Path != aq.ClientModule {
			continue
		}
		if dep.Replace != nil {
			return dep.Version, false
		}
		have, okHave := releaseNumbers(dep.Version)
		switch aq.ClientModule {
		case "github.com/Azure/go-amqp":
			return dep.Version, okHave && slices.Compare(have, []int{1, 7, 0}) <= 0
		case "github.com/iqhive/go-amqp":
			return dep.Version, !okHave || slices.Compare(have, []int{1, 8, 0}) < 0
		}
		return dep.Version, false
	}
	t.Fatalf("this test binary's build information does not list %s", aq.ClientModule)
	return "", false
}

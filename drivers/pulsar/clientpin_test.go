package pulsar

import (
	"testing"

	"github.com/iqhive/iqmq/testkit"
)

// TestClientPinMatchesTheLinkedModule checks that the advertised client
// version matches the module linked into this test binary.
//
// [testkit.CheckClientPin] uses runtime build information so the
// comparison includes module-graph version selection.
//
// A client upgrade fails it, and that is when to read again the texts of the
// client's errors the driver matches, which no test can see change: the
// refusal forms [refusalIn] reads, and the "consumer state is closed" and
// "ack response error: " that [unanswered] keeps definite. A reworded one of
// those two reads as an unknown settlement, the safe direction.
func TestClientPinMatchesTheLinkedModule(t *testing.T) {
	testkit.CheckClientPin(t, testkit.ClientInfo{Module: ClientModule, Version: ClientVersion})
}

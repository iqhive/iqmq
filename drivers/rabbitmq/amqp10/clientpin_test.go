package amqp10_test

import (
	"testing"

	core "github.com/iqhive/iqmq/drivers/amqp10"

	"github.com/iqhive/iqmq/testkit"
)

// TestClientPinMatchesTheLinkedModule checks that the advertised client
// version matches the module linked into this test binary.
//
// [testkit.CheckClientPin] uses runtime build information so the
// comparison includes module-graph version selection.
func TestClientPinMatchesTheLinkedModule(t *testing.T) {
	if v, old := driversAMQP10Before(t, "v1.2.0"); old {
		t.Skipf("drivers/amqp10 %s names the go-amqp release before the one this module requires", v)
	}
	testkit.CheckClientPin(t, testkit.ClientInfo{Module: core.ClientModule, Version: core.ClientVersion})
}

package rabbitmq

import (
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/iqhive/iqmq/internal/rabbit"
)

// ResolvedForTest is the defaulting a rendering writes out, for this package's
// tests only.
//
// Config.DSN renders every default, so a configuration parsed back from a
// rendering differs from its source wherever the source left a setting at
// zero. Comparing the two RESOLVED configurations field by field is what says
// the rendering lost nothing, where comparing renderings cannot fail when the
// rendering itself is what dropped the setting.
func ResolvedForTest(c Config) Config { return c.resolve() }

// URLsForTest is the dial URL list Config.urls builds, for this package's
// tests only. It is what reconnect.go hands amqp.DialConfig, so a test that
// reads it is reading what is really dialled.
func URLsForTest(c Config) []string { return c.resolve().urls() }

// AttemptForTest is the Attempt d says when it comes from the quorum queue of
// the topic "orders" and its subscription "workers", on a broker of that
// version, for this package's tests only.
func AttemptForTest(b *Backend, version string, d *amqp.Delivery) uint32 {
	v, _ := rabbit.ParseVersion(version)
	n, _ := b.names("orders", "workers")
	return counting{quorum: true, broker: v, queue: n.Queue, delayed: n.DelayExchange}.attempt(d)
}

// AwaitHandleLoopsForTest returns once no goroutine of b's publishers and
// consumers is running, the repair of a handle's own channel included, for
// this package's tests only.
//
// It is for a test that has taken the broker down and closed the connection.
// No handle can be attached then, so none starts another goroutine meanwhile,
// and the channels the client opens once the broker is back are the dial
// loop's.
func AwaitHandleLoopsForTest(b *Backend) {
	sinks, srcs := b.children()
	for _, s := range sinks {
		s.wg.Wait()
	}
	for _, s := range srcs {
		s.wg.Wait()
	}
}

package pulsar

import (
	"math"
	"sync/atomic"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/apache/pulsar-client-go/pulsar/auth"
	"github.com/apache/pulsar-client-go/pulsar/backoff"

	mq "github.com/iqhive/iqmq"
)

// lifetime says whether the backend has closed its client, which
// pulsar-client-go v0.21 does not ask itself. What is left of a call that was
// still running then ([Backend.awaitCreations]) dials the broker again through
// the closed client, as often as it takes, and nothing closes a connection it
// gets.
//
// It reaches the client through two of its options. The credentials end a new
// connection before its handshake, and the back-off ends the tries. A client
// the caller made has only the second, so one connection can stay open there.
type lifetime struct{ over atomic.Bool }

// end is called just before the client is closed.
func (l *lifetime) end() { l.over.Store(true) }

// credentials are a, or none if it is nil, for as long as the client is open.
func (l *lifetime) credentials(a pulsar.Authentication) pulsar.Authentication {
	p, ok := a.(auth.Provider)
	if !ok {
		p = auth.NewAuthDisabled()
	}
	return &credentials{Provider: p, life: l}
}

type credentials struct {
	auth.Provider
	life *lifetime
}

// GetData is what the client sends the broker as it connects.
func (c *credentials) GetData() ([]byte, error) {
	if c.life.over.Load() {
		return nil, mq.ErrClosed
	}
	return c.Provider.GetData()
}

// backOff is the library's default policy for as long as the client is open.
func (l *lifetime) backOff() backoff.Policy {
	return &backOff{Policy: backoff.NewDefaultBackoff(), life: l}
}

type backOff struct {
	backoff.Policy
	life *lifetime
}

// Next is how long a consumer that has lost its connection waits before it
// tries again.
func (b *backOff) Next() time.Duration {
	if b.life.over.Load() {
		return math.MaxInt64
	}
	return b.Policy.Next()
}

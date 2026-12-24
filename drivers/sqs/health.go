package sqs

import (
	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// Health is the backend's current state.
//
// It is answered without I/O, so a caller polling it never becomes load on the
// service — which matters more here than on a broker with a connection: every
// SQS operation is a priced request, so a Health that called the service would
// turn a liveness dashboard into a bill.
//
// The states this driver reaches, and what each one means:
//
//	Configured  the client exists and has made no request yet. It is where
//	            a backend starts and where it stays only briefly, because
//	            there is no connection to establish.
//	Ready       no open consumer's polls are failing.
//	Degraded    a consumer's ReceiveMessage is failing, with the latest
//	            failure of a consumer that is. It is not terminal: the next
//	            round retries, and a good poll of that consumer clears its
//	            failure, as closing it does. A good poll of another consumer
//	            does not. A queue that has been deleted, or a credential
//	            that has expired, shows up here and nowhere else.
//	Closed      terminal.
//
// There is no Connecting state and no reconnection, because SQS is
// request/response over HTTP: there is no link to lose. That is also why
// [github.com/iqhive/iqmq.Hooks.OnReconnect] is never fired — firing it for a
// poll that failed would report an event that did not happen — and it is why a
// caller who wants to know a poller is failing has to read Health. The specification asks
// for "hooks and health"; the SPI's hook set has no observation point for a
// health transition, which is recorded in the maintenance notes.
func (b *Backend) Health() mq.HealthSnapshot {
	snap := b.BaseBackend.Health()
	if snap.State != mq.HealthReady {
		return snap
	}
	if f := b.latestFailure(); f != nil {
		return mq.HealthSnapshot{State: mq.HealthDegraded, Err: f.err}
	}
	return snap
}

// pollFailure is the latest failed poll of one source, numbered by the backend
// so that Health can name the most recent of several.
type pollFailure struct {
	err error
	seq uint64
}

// latestFailure is the most recent failure of an open source whose polls are
// failing, and nil when there is none.
//
// The failures were one state for the whole backend, which any source's good
// poll cleared, so a consumer whose queue had been deleted was hidden by any
// other that was receiving.
func (b *Backend) latestFailure() *pollFailure {
	b.mu.Lock()
	defer b.mu.Unlock()
	var latest *pollFailure
	for s := range b.srcs {
		if f := s.failure.Load(); f != nil && (latest == nil || f.seq > latest.seq) {
			latest = f
		}
	}
	return latest
}

// failed records that a poll failed, which a poller has no caller to return to
// (the specification's "driver background failures surface via hooks and
// health, not only logs").
func (s *source) failed(err error) {
	s.failure.Store(&pollFailure{err: err, seq: s.b.failures.Add(1)})
}

// polled records a good poll, which clears this source's failure and no other's.
func (s *source) polled() {
	if s.failure.Load() != nil {
		s.failure.Store(nil)
	}
}

// compile-time proof that the health reporter is the kit's.
var _ = driverkit.NewHealth

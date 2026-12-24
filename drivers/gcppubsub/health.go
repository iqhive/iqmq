package gcppubsub

import (
	"time"

	mq "github.com/iqhive/iqmq"
)

// Health is the backend's current state, answered without I/O.
//
// Pub/Sub is a gRPC service the client library reconnects to on its own, so
// there is no dial loop here and no [github.com/iqhive/iqmq/driverkit.Reconnector]:
// what this reports is what the driver has SEEN fail with no caller to return
// it to, which is a consumer's streaming pull that returned a non-retryable
// error and a message a consumer could not decode. A publication or an
// administrative call that fails returns its error and does not come here.
//
// The state is Degraded while any open consumer has such a failure, with the
// latest one, and Ready once none has. The next message that consumer can decode
// clears its failure, as closing it does, and a message on another consumer does
// not. On a subscription nobody publishes to, a failure also ends once nothing
// has renewed it for a minute.
//
// That is deliberately weaker than a driver that owns its connection, and the
// driver page says so: a client that has never been asked to do anything
// reports Ready because nothing has failed, not because anything has been
// proved. [Backend.Ping] is the call that proves it.
func (b *Backend) Health() mq.HealthSnapshot {
	snap := b.health.Snapshot()
	if snap.State != mq.HealthReady {
		return snap
	}
	if f := b.latestFailure(); f != nil {
		return mq.HealthSnapshot{State: mq.HealthDegraded, Err: f.err}
	}
	return snap
}

// failureHold is how long a source's failure stands with nothing to renew it.
//
// A pull that is running says nothing until a message arrives, so on a quiet
// subscription nothing else would clear the failure. A pull the service refuses
// is started again after receiveBackoff and refused again within a round trip,
// so one that has not failed for this long is running. The exception is a
// refusal followed by nothing but codes the library repeats itself (Unavailable,
// DeadlineExceeded, Internal, Aborted): those do not reach the driver, so the
// failure ends although no pull has succeeded.
const failureHold = time.Minute

// sourceFailure is the latest background failure of one source, numbered by the
// backend so that Health can name the most recent of several, and when it stops
// counting if the source does not fail again.
type sourceFailure struct {
	err   error
	seq   uint64
	until time.Time
}

// latestFailure is the most recent failure still standing of an open source,
// and nil when there is none.
//
// The failures were one state for the whole backend, which any source's message
// cleared, so a consumer whose subscription had been deleted was hidden by any
// other that was receiving.
func (b *Backend) latestFailure() *sourceFailure {
	now := b.now()
	b.mu.Lock()
	defer b.mu.Unlock()
	var latest *sourceFailure
	for s := range b.srcs {
		f := s.failure.Load()
		if f == nil || !now.Before(f.until) {
			continue
		}
		if latest == nil || f.seq > latest.seq {
			latest = f
		}
	}
	return latest
}

// failed records a background failure, which has no call to return it from, for
// hold or until the source is seen to work.
func (s *source) failed(err error, hold time.Duration) {
	s.failure.Store(&sourceFailure{err: err, seq: s.b.failures.Add(1), until: s.b.now().Add(hold)})
}

// recovered records that a message arrived and could be decoded, which clears
// this source's failure and no other's. It costs one atomic load per message
// unless there is one.
func (s *source) recovered() {
	if s.failure.Load() != nil {
		s.failure.Store(nil)
	}
}

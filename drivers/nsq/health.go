package nsq

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	mq "github.com/iqhive/iqmq"
)

// counters are the driver's own background-failure numbers, which the specification asks
// for beside the health state.
type counters struct {
	reconnects  atomic.Uint64
	degraded    atomic.Uint64
	dropped     atomic.Uint64
	undecodable atomic.Uint64
	stale       atomic.Uint64
}

// Reconnects is how many times what the health had reported as failing worked
// again: a consumer has an nsqd once more, or a Ping passes after one, or a
// publication, had failed.
func (b *Backend) Reconnects() uint64 { return b.reconnects.Load() }

// DegradedTransitions is how many times the backend entered the degraded state.
func (b *Backend) DegradedTransitions() uint64 { return b.degraded.Load() }

// DroppedMetadata is how many pieces of metadata MetadataLenientDrop has
// discarded, which is the metric for the mode.
func (b *Backend) DroppedMetadata() uint64 { return b.dropped.Load() }

// Undecodable is how many deliveries could not be decoded.
//
// On this driver that is an envelope a producer wrote under wider limits than
// this consumer's, or a body a non-iqmq producer put on the topic while the
// subscription is in MetadataPortableEnvelope mode. There is no settlement to
// reject such a delivery with — nsqd's verbs are finish, requeue and touch,
// and none of them says "this is not my message" — so it is requeued and
// counted, and the specification makes the count the operator's evidence.
func (b *Backend) Undecodable() uint64 { return b.undecodable.Load() }

// Stale is how many settlements the local lease check refused.
//
// It is the number that says the check is doing something. A driver whose Stale
// is always zero under a workload that overruns its deadlines is not checking
// the lease, it is hoping.
func (b *Backend) Stale() uint64 { return b.stale.Load() }

// failure is one standing reason for the backend to be Degraded: a source left
// with no nsqd connection, or, with no source, a Ping or a publication that
// failed.
type failure struct {
	src *source
	err error
}

// failed records that src is failing, or with no src that a Ping or a
// publication has failed, until [Backend.recovered] or, for a source, its
// close takes the record away. The health names the latest failure standing.
func (b *Backend) failed(src *source, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.dropFailureLocked(src)
	b.failures = append(b.failures, failure{src: src, err: err})
	if b.health.State() == mq.HealthReady {
		b.degraded.Add(1)
	}
	b.health.Degraded(err)
}

// recovered records that src works again, or with no src that a Ping has
// passed, and fires OnReconnect if it had been failing. The health is Ready
// once nothing else is failing.
//
// OnReconnect is the one hook a driver fires: a Backend is built before the
// Client that holds the core's hooks, so the core cannot fire it (recorded in
// the maintenance notes). A caller that installs one Hooks value on both
// mq.WithHooks and Config.Hooks counts every reconnection twice; that is the
// recorded v0 shape and this driver documents it rather than guessing.
func (b *Backend) recovered(ctx context.Context, src *source) {
	b.mu.Lock()
	failing := b.dropFailureLocked(src)
	b.followFailuresLocked()
	b.mu.Unlock()
	if !failing {
		return
	}
	n := b.reconnects.Add(1)
	if b.cfg.Hooks.OnReconnect != nil {
		b.cfg.Hooks.OnReconnect(ctx, mq.ReconnectEvent{Driver: DriverName, Attempt: int(n)})
	}
}

// dropFailureLocked takes src's record away, reporting whether there was one.
func (b *Backend) dropFailureLocked(src *source) bool {
	before := len(b.failures)
	b.failures = slices.DeleteFunc(b.failures, func(f failure) bool { return f.src == src })
	return len(b.failures) < before
}

// followFailuresLocked sets the health from the failures left standing.
func (b *Backend) followFailuresLocked() {
	if n := len(b.failures); n > 0 {
		b.health.Degraded(b.failures[n-1].err)
		return
	}
	b.health.Ready()
}

// maxWatchInterval bounds how long a consumer that has lost or regained its
// nsqd goes unnoticed once it is due.
const maxWatchInterval = time.Second

// watch reports the source as failing while it has no nsqd connection, from
// the moment go-nsq is overdue with a new one until it has one.
//
// go-nsq makes the connections by itself and tells nobody when one is lost, or
// refused: it dials a lost nsqd again after a LookupdPollInterval, or asks
// nsqlookupd for another every LookupdPollInterval, and goes on for as long as
// the source is open. So a source gets two of those and a dial, from its open
// or from the last time it was seen with a connection. An nsqd that restarts
// takes less, and is not an outage.
func (s *source) watch() {
	overdue := 2*s.b.cfg.LookupdPollInterval + s.b.cfg.DialTimeout
	t := time.NewTicker(min(s.b.cfg.LookupdPollInterval, maxWatchInterval))
	defer t.Stop()
	connected, failing := s.b.now(), false
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-t.C:
		}
		now := s.b.now()
		switch {
		case s.cons.Connections() > 0:
			connected = now
			if failing {
				failing = false
				s.b.recovered(s.ctx, s)
			}
		case !failing && now.Sub(connected) > overdue:
			failing = true
			s.b.failed(s, s.b.errs.Map(mq.OpFetch, s.iqTopic, s.channel, errNoConnection))
		}
	}
}

package nsq

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gonsq "github.com/iqhive/go-nsq"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/nsq/internal/nsqapi"
	"github.com/iqhive/iqmq/drivers/nsq/nsqfake"
)

// TestHealthFollowsAConsumersNSQD is a consumer whose nsqd goes away, or stops
// letting it subscribe, and later comes back. go-nsq goes on dialling by
// itself and tells nobody, so the health stayed ready while the consumer
// received nothing. With only LookupdAddrs configured a Ping passed as well,
// because it asks nsqlookupd.
func TestHealthFollowsAConsumersNSQD(t *testing.T) {
	outages := map[string]func(w *wireNSQD, on bool){
		"nsqd is down": func(w *wireNSQD, on bool) { w.down = on },
		"nsqd refuses the subscription": func(w *wireNSQD, on bool) {
			w.subscribe = wireAnswer{}
			if on {
				w.subscribe = wireAnswer{frameType: gonsq.FrameTypeError, data: "E_UNAUTHORIZED AUTH failed for SUB on orders workers"}
			}
		},
	}
	for config, found := range map[string]struct{ addrs, lookupd bool }{
		"Addrs": {addrs: true}, "LookupdAddrs": {lookupd: true}, "both": {addrs: true, lookupd: true},
	} {
		for outage, set := range outages {
			t.Run(config+"/"+outage, func(t *testing.T) {
				t.Parallel()
				w := newWireNSQD(t)
				w.mu.Lock()
				// A connection go-nsq is owed an answer on is not closed.
				w.quiet[0] = true
				w.mu.Unlock()
				var reconnected atomic.Int32
				cfg := Config{
					LookupdPollInterval: 20 * time.Millisecond, DialTimeout: 500 * time.Millisecond, APITimeout: 2 * time.Second,
					Hooks: mq.Hooks{OnReconnect: func(context.Context, mq.ReconnectEvent) { reconnected.Add(1) }},
				}
				if found.addrs {
					cfg.Addrs = []string{w.ln.Addr().String()}
				}
				if found.lookupd {
					cfg.LookupdAddrs = []string{wireLookupd(t, w)}
				}
				b, err := OpenBackend(t.Context(), cfg)
				if err != nil {
					t.Fatalf("OpenBackend: %v", err)
				}
				t.Cleanup(func() { _ = b.Close() })
				src, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: "orders", Subscription: "workers", Prefetch: 1})
				if err != nil {
					t.Fatalf("OpenSource: %v", err)
				}
				t.Cleanup(func() { _ = src.Close() })
				waitUntil(t, "the consumer to subscribe", func() bool { return hasRDY(w.commandsOf(0)) })
				if snap := b.Health(); snap.State != mq.HealthReady {
					t.Fatalf("health is %v (%v) with the consumer connected", snap.State, snap.Err)
				}

				w.mu.Lock()
				set(w, true)
				w.mu.Unlock()
				w.drop()
				waitUntil(t, "health to be degraded with no nsqd to receive from", func() bool { return b.Health().State == mq.HealthDegraded })
				why := b.Health().Err
				if mq.CodeOf(why) != mq.CodeUnavailable || !strings.Contains(why.Error(), "topic=orders subscription=workers") ||
					strings.Contains(why.Error(), "127.0.0.1") {
					t.Errorf("health says %v (code %v), want an Unavailable that names the consumer and no address", why, mq.CodeOf(why))
				}
				if !found.addrs {
					if err := b.Ping(t.Context()); err != nil {
						t.Errorf("Ping, which asks nsqlookupd: %v", err)
					}
					if st := b.Health().State; st != mq.HealthDegraded {
						t.Errorf("health is %v after a Ping of nsqlookupd, with the consumer still receiving nothing", st)
					}
				}

				w.mu.Lock()
				set(w, false)
				w.mu.Unlock()
				waitUntil(t, "health to be ready again", func() bool { return b.Health().State == mq.HealthReady })
				waitUntil(t, "OnReconnect", func() bool { return reconnected.Load() > 0 })
				if hooks, count, degraded := reconnected.Load(), b.Reconnects(), b.DegradedTransitions(); hooks != 1 || count != 1 || degraded != 1 {
					t.Errorf("one outage made %d OnReconnect call(s), Reconnects %d and DegradedTransitions %d, want one of each",
						hooks, count, degraded)
				}
			})
		}
	}
}

// TestAReconnectionThatTakesItsUsualTimeIsNotReported is an nsqd that drops
// its connections and is there when go-nsq dials again.
func TestAReconnectionThatTakesItsUsualTimeIsNotReported(t *testing.T) {
	w := newWireNSQD(t)
	w.mu.Lock()
	w.quiet[0] = true
	w.mu.Unlock()
	b := openWireBackend(t, w, Config{LookupdPollInterval: 20 * time.Millisecond})
	src, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: "orders", Subscription: "workers", Prefetch: 1})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })
	waitUntil(t, "the consumer to subscribe", func() bool { return hasRDY(w.commandsOf(0)) })
	w.drop()
	waitUntil(t, "the consumer to subscribe again", func() bool { return hasRDY(w.commandsOf(1)) })
	if n, st := b.DegradedTransitions(), b.Health().State; n != 0 || st != mq.HealthReady {
		t.Errorf("a reconnection at the first attempt left health %v after %d degraded transition(s), want ready and none", st, n)
	}
}

// TestAConsumerIsReportedOnceItsConnectionIsOverdue holds the watch to its
// clock: a consumer has an hour here, from its open or from the last time it
// was connected.
func TestAConsumerIsReportedOnceItsConnectionIsOverdue(t *testing.T) {
	r := newWatchRig(t)
	c := r.open(t, "orders")
	for _, step := range []struct {
		what       string
		conns      int32
		passes     time.Duration
		want       mq.HealthState
		reconnects uint64
	}{
		{"it has yet to connect", 0, 59 * time.Minute, mq.HealthReady, 0},
		{"it is connected", 1, 5 * time.Hour, mq.HealthReady, 0},
		{"it has lost the connection", 0, 59 * time.Minute, mq.HealthReady, 0},
		{"it is connected again in time", 1, time.Minute, mq.HealthReady, 0},
		{"it has lost the connection again", 0, 59 * time.Minute, mq.HealthReady, 0},
		{"the connection is overdue", 0, 2 * time.Minute, mq.HealthDegraded, 0},
		{"the outage goes on", 0, 5 * time.Hour, mq.HealthDegraded, 0},
		{"it is connected again", 1, 0, mq.HealthReady, 1},
	} {
		c.conns.Store(step.conns)
		r.pass(t, step.passes)
		if snap := r.b.Health(); snap.State != step.want || r.b.Reconnects() != step.reconnects {
			t.Fatalf("%s: health is %v (%v) after %d reconnection(s), want %v after %d",
				step.what, snap.State, snap.Err, r.b.Reconnects(), step.want, step.reconnects)
		}
	}
	if n := r.b.DegradedTransitions(); n != 1 {
		t.Errorf("one outage made %d degraded transitions", n)
	}
}

// TestAFailureIsClearedByWhatFailed is one consumer without an nsqd beside
// another that is fine, a publication that failed and a Ping that passes. None
// of them says anything about another, and a consumer that has closed is
// missed by nobody.
func TestAFailureIsClearedByWhatFailed(t *testing.T) {
	r := newWatchRig(t)
	orders, refunds := r.open(t, "orders"), r.open(t, "refunds")
	expect := func(when, names string, reconnects uint64) {
		t.Helper()
		snap := r.b.Health()
		if named := snap.Err != nil && strings.Contains(snap.Err.Error(), names); names != "" && !named {
			t.Fatalf("%s: health is %v (%v), want degraded for %s", when, snap.State, snap.Err, names)
		}
		if names == "" && snap.State != mq.HealthReady {
			t.Fatalf("%s: health is %v (%v), want ready", when, snap.State, snap.Err)
		}
		if hooks := r.reconnected.Load(); r.b.Reconnects() != reconnects || uint64(hooks) != reconnects {
			t.Fatalf("%s: Reconnects is %d after %d OnReconnect call(s), want %d", when, r.b.Reconnects(), hooks, reconnects)
		}
	}
	ping := func() {
		t.Helper()
		if err := r.b.Ping(t.Context()); err != nil {
			t.Fatalf("Ping: %v", err)
		}
	}
	orders.conns.Store(1)
	refunds.conns.Store(1)
	r.pass(t, 5*time.Hour)
	expect("with both consumers connected", "", 0)

	orders.conns.Store(0)
	r.pass(t, 5*time.Hour)
	expect("with orders lost beside a consumer that is fine", "topic=orders", 0)
	refunds.conns.Store(0)
	r.pass(t, 5*time.Hour)
	expect("with refunds lost as well", "topic=refunds", 0)
	refunds.conns.Store(1)
	r.pass(t, 0)
	expect("with refunds back", "topic=orders", 1)
	ping()
	expect("after a Ping", "topic=orders", 1)

	snk, err := r.b.OpenSink(t.Context(), mq.SinkConfig{Topic: "invoices"})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	r.clock.FailPublishes(1, gonsq.ErrNotConnected)
	if err := snk.Publish(t.Context(), &mq.Message{Body: []byte("x")}, nil); err == nil {
		t.Fatal("Publish passed, want the injected failure")
	}
	expect("after a failed publication", "topic=invoices", 1)
	ping()
	expect("after a Ping that passed since", "topic=orders", 2)

	if err := orders.src.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	expect("with orders closed", "", 2)
}

// watchRig is a backend over the model whose consumers' connections are in the
// test's hands, and whose clock is the model's. A consumer has an hour to
// connect.
type watchRig struct {
	b           *Backend
	clock       *nsqfake.Server
	consumers   []*watchedConsumer
	reconnected atomic.Int32
}

// watchedConsumer is a consumer with as many connections as the test says.
type watchedConsumer struct {
	nsqapi.Consumer
	src          mq.Source
	conns, asked atomic.Int32
}

func (c *watchedConsumer) Connections() int {
	c.asked.Add(1)
	return int(c.conns.Load())
}

func newWatchRig(t *testing.T) *watchRig {
	t.Helper()
	r := &watchRig{clock: nsqfake.New()}
	b, err := BackendWithClient(t.Context(), r.clock.Producer(), driverkit.ClientOwned, Config{
		Addrs: []string{"127.0.0.1:4150"},
		Clock: r.clock, LookupdPollInterval: 20 * time.Millisecond, DialTimeout: time.Hour,
		Hooks: mq.Hooks{OnReconnect: func(context.Context, mq.ReconnectEvent) { r.reconnected.Add(1) }},
	})
	if err != nil {
		t.Fatalf("BackendWithClient: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	r.b = b
	return r
}

// open opens a consumer that has no connection yet.
func (r *watchRig) open(t *testing.T, topic string) *watchedConsumer {
	t.Helper()
	c := &watchedConsumer{}
	build := r.b.newConsumer
	r.b.newConsumer = func(topic, channel string, maxInFlight int, deadline time.Duration) (nsqapi.Consumer, error) {
		inner, err := build(topic, channel, maxInFlight, deadline)
		c.Consumer = inner
		return c, err
	}
	src, err := r.b.OpenSource(t.Context(), mq.SourceConfig{Topic: topic, Subscription: "workers", Prefetch: 1})
	r.b.newConsumer = build
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	c.src = src
	r.consumers = append(r.consumers, c)
	return c
}

// pass lets d go by, and returns once every consumer has been looked at since.
func (r *watchRig) pass(t *testing.T, d time.Duration) {
	t.Helper()
	r.clock.Advance(d)
	for _, c := range r.consumers {
		// The first look after this may have read the clock before it moved,
		// and the one after that has finished only once a third begins.
		n := c.asked.Load() + 3
		waitUntil(t, "the consumer's connections to be looked at", func() bool { return c.asked.Load() >= n })
	}
}

// wireLookupd is an nsqlookupd that lists w for every topic, and answers
// /ping.
func wireLookupd(t *testing.T, w *wireNSQD) string {
	t.Helper()
	host, port, err := net.SplitHostPort(w.ln.Addr().String())
	if err != nil {
		t.Fatalf("SplitHostPort: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header().Set("X-NSQ-Content-Type", "nsq; version=1.0")
		_, _ = fmt.Fprintf(rw, `{"channels":["workers"],"producers":[{"broadcast_address":%q,"tcp_port":%s}]}`, host, port)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

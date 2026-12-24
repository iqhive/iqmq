package goredis_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	redis "github.com/redis/go-redis/v9"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	rd "github.com/iqhive/iqmq/drivers/redis"
	"github.com/iqhive/iqmq/drivers/redis/goredis"
	"github.com/iqhive/iqmq/internal/streams"
	"github.com/iqhive/iqmq/internal/streams/fakestreams"
	"github.com/iqhive/iqmq/internal/streams/respsrv"
)

// silencer is a TCP proxy that can silence the connections it has: they stay
// open towards the client and carry nothing more, as one through a load
// balancer whose far side is gone does. Connections made later work. It is
// drivers/redis's own (silentread_test.go), copied, because a test helper of
// that module is not importable.
type silencer struct {
	ln net.Listener

	mu    sync.Mutex
	links []*link
	// unanswered counts what silent links have dropped.
	unanswered atomic.Int64
}

// link is one proxied connection.
type link struct {
	client, server net.Conn
	// read is the link having carried an XREADGROUP.
	read, silent atomic.Bool
}

// newSilencer proxies to addr until the returned function is called.
func newSilencer(t *testing.T, addr string) (*silencer, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	p := &silencer{ln: ln}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s, err := net.Dial("tcp", addr)
			if err != nil {
				_ = c.Close()
				continue
			}
			l := &link{client: c, server: s}
			p.mu.Lock()
			p.links = append(p.links, l)
			p.mu.Unlock()
			wg.Go(func() { p.pump(l, s, c, true) })
			wg.Go(func() { p.pump(l, c, s, false) })
		}
	})
	return p, func() {
		_ = ln.Close()
		p.mu.Lock()
		for _, l := range p.links {
			_ = l.client.Close()
			_ = l.server.Close()
		}
		p.mu.Unlock()
		wg.Wait()
	}
}

// pump copies src to dst until src ends, and drops what a silent link carries.
func (p *silencer) pump(l *link, dst io.Writer, src io.Reader, up bool) {
	buf := make([]byte, 64<<10)
	for {
		n, err := src.Read(buf)
		if up && bytes.Contains(buf[:n], []byte("XREADGROUP")) {
			l.read.Store(true)
		}
		switch {
		case n == 0:
		case l.silent.Load():
			p.unanswered.Add(1)
		default:
			_, _ = dst.Write(buf[:n])
		}
		if err != nil {
			if !l.silent.Load() {
				_ = l.client.Close()
				_ = l.server.Close()
			}
			return
		}
	}
}

// silence silences the links there are, or of them only those that have
// carried a read, and reports how many.
func (p *silencer) silence(readsOnly bool) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, l := range p.links {
		if (l.read.Load() || !readsOnly) && !l.silent.Swap(true) {
			n++
		}
	}
	return n
}

// silenceReads silences every link that has carried a read, and returns once
// a command waits for an answer one of them has dropped.
func (p *silencer) silenceReads(t *testing.T) {
	t.Helper()
	silenced := 0
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		silenced += p.silence(true)
		if silenced > 0 && p.unanswered.Load() > 0 {
			return
		}
	}
	t.Fatalf("setup: no read was left waiting on a silent connection within 10s (%d silenced)", silenced)
}

// lentClient is a go-redis client without a read timeout, as a caller can
// build one.
type lentClient struct {
	name    string
	cluster bool
	// read is -1, no timeout, or -2, which also keeps go-redis from setting a
	// deadline on the socket at all.
	read time.Duration
	// deadlines is ContextTimeoutEnabled.
	deadlines bool
}

var lentClients = []lentClient{
	{name: "ReadTimeout -1", read: -1},
	{name: "ReadTimeout -1 with ContextTimeoutEnabled", read: -1, deadlines: true},
	{name: "ReadTimeout -2", read: -2},
	{name: "cluster, ReadTimeout -1", read: -1, cluster: true},
	{name: "cluster, ReadTimeout -2 with ContextTimeoutEnabled", read: -2, cluster: true, deadlines: true},
}

// dial builds the client for the server at addr.
func (l lentClient) dial(addr string) redis.UniversalClient {
	if !l.cluster {
		return redis.NewClient(&redis.Options{Addr: addr, ReadTimeout: l.read, ContextTimeoutEnabled: l.deadlines})
	}
	return redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: []string{addr}, ReadTimeout: l.read, ContextTimeoutEnabled: l.deadlines,
		ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
			return []redis.ClusterSlot{{Start: 0, End: 16383, Nodes: []redis.ClusterNode{{Addr: addr}}}}, nil
		},
	})
}

// quickBound is a configuration under which the driver waits about a second
// for an answer: a second past the block.
func quickBound(fake *fakestreams.Server) rd.Config {
	cfg := baseConfig(fake)
	cfg.Block = 20 * time.Millisecond
	cfg.DialTimeout = 100 * time.Millisecond
	cfg.DurableTimeout = 100 * time.Millisecond
	return cfg
}

// longPast is far more than quickBound's second: what is still running after
// it is not going to end.
const longPast = 15 * time.Second

// lentRig is the driver over a lent client whose connections go through a
// silencer.
type lentRig struct {
	proxy  *silencer
	client *mq.Client
}

func newLentRig(t *testing.T, l lentClient, tweaks ...func(*rd.Config)) *lentRig {
	t.Helper()
	fake, srv := newServer(t, fakestreams.Options{AOF: true, Version: "7.4.2"})
	proxy, stop := newSilencer(t, srv.Addr())
	lent := l.dial(proxy.ln.Addr().String())
	t.Cleanup(func() { _ = lent.Close() })
	cfg := quickBound(fake)
	for _, tweak := range tweaks {
		tweak(&cfg)
	}
	client, err := goredis.OpenWithClient(t.Context(), lent, driverkit.ClientBorrowed, cfg)
	if err != nil {
		stop()
		t.Fatalf("OpenWithClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	// The first to run, so that a call still waiting for a silent connection
	// ends and the client can close.
	t.Cleanup(stop)
	return &lentRig{proxy: proxy, client: client}
}

// publish publishes one message.
func (r *lentRig) publish(t *testing.T) {
	t.Helper()
	if err := r.client.Publish(t.Context(), testTopic, &mq.Message{Body: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

// consumer opens the test subscription.
func (r *lentRig) consumer(t *testing.T) *mq.ConsumerHandle {
	t.Helper()
	cons, err := r.client.Consumer(t.Context(), mq.ConsumerConfig{
		Topic: testTopic, Subscription: testSub, Prefetch: 4, Start: mq.StartEarliest(),
	})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	return cons
}

// receiveOne receives one message.
func receiveOne(t *testing.T, cons *mq.ConsumerHandle) mq.Delivery {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dst := make([]mq.Delivery, 1)
	if n, err := cons.Receive(ctx, dst); n != 1 {
		t.Fatalf("Receive = (%d, %v), want one message", n, err)
	}
	return dst[0]
}

// parkedReceive runs one Receive with no deadline on its own goroutine.
func parkedReceive(ctx context.Context, cons *mq.ConsumerHandle) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := cons.Receive(ctx, make([]mq.Delivery, 4))
		done <- err
	}()
	return done
}

// TestAReadOnALentClientWithoutAReadTimeoutIsGivenUp: go-redis puts a client's
// timeouts on every command and a read timeout of -1 or -2 is none, so over
// such a client nothing ended a read whose connection had gone silent. The
// Receive was parked for good, on one connection, with Health Ready and the
// other connections working. The read is given up a second past its block now,
// as on a client the driver dials: a retryable failure that Health shows, and
// the next read dials again.
func TestAReadOnALentClientWithoutAReadTimeoutIsGivenUp(t *testing.T) {
	t.Parallel()
	for _, l := range lentClients {
		t.Run(l.name, func(t *testing.T) {
			t.Parallel()
			r := newLentRig(t, l)
			cons := r.consumer(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := parkedReceive(ctx, cons)
			r.proxy.silenceReads(t)
			var err error
			select {
			case err = <-done:
			case <-time.After(longPast):
				t.Fatalf("a Receive whose reads block for 20ms was still parked %v after its connection went silent; Health %v",
					longPast, r.client.Health())
			}
			if mq.CodeOf(err) != mq.CodeUnavailable || !mq.IsRetryable(err) {
				t.Errorf("the Receive = %v (code %v, retryable %v), want a retryable CodeUnavailable",
					err, mq.CodeOf(err), mq.IsRetryable(err))
			}
			if h := r.client.Health(); h.State != mq.HealthDegraded {
				t.Errorf("Health after a read that was never answered = %v, want Degraded", h)
			}
			r.publish(t)
			receiveOne(t, cons)
			if h := r.client.Health(); h.State != mq.HealthReady {
				t.Errorf("Health after the next read was answered = %v, want Ready", h)
			}
		})
	}
}

// TestAnIdleReadOnALentClientOutlastsItsBlock: a read of an idle subscription
// is answered at the end of its block and not before, so the timeout the
// driver gives its commands on such a client has to be longer than that, or
// every idle read fails. The tests beside this one block for 20ms, which any
// timeout outlasts.
func TestAnIdleReadOnALentClientOutlastsItsBlock(t *testing.T) {
	t.Parallel()
	// Longer than the second the driver waits past a block, so that a timeout
	// which left the block out would be too short as well.
	const block = 1500 * time.Millisecond
	for _, l := range lentClients {
		t.Run(l.name, func(t *testing.T) {
			t.Parallel()
			r := newLentRig(t, l, func(c *rd.Config) { c.Block = block })
			cons := r.consumer(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := parkedReceive(ctx, cons)
			select {
			case err := <-done:
				t.Fatalf("a Receive on an idle subscription ended although its reads block for %v: %v", block, err)
			case <-time.After(block + 500*time.Millisecond):
			}
			if h := r.client.Health(); h.State != mq.HealthReady {
				t.Errorf("Health of an idle subscription = %v, want Ready", h)
			}
			r.publish(t)
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("the Receive = %v, want the message published after its first block", err)
				}
			case <-time.After(longPast):
				t.Errorf("the Receive had not returned %v after a message was published", longPast)
			}
		})
	}
}

// TestARunOnALentClientWithoutAReadTimeoutCanBeStopped: go-redis does not
// watch a context while it reads, so cancelling a Run whose read had no
// timeout and no answer did not end it, and nor did Client.Shutdown.
func TestARunOnALentClientWithoutAReadTimeoutCanBeStopped(t *testing.T) {
	t.Parallel()
	for _, l := range lentClients {
		t.Run(l.name, func(t *testing.T) {
			t.Parallel()
			r := newLentRig(t, l)
			cons := r.consumer(t)
			r.publish(t)
			handled := make(chan struct{}, 1)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				done <- cons.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
					handled <- struct{}{}
					return nil
				}))
			}()
			select {
			case <-handled:
			case <-time.After(longPast):
				t.Fatal("setup: Run handled nothing before its connection went silent")
			}
			r.proxy.silenceReads(t)
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Errorf("Run = %v, want context.Canceled", err)
				}
			case <-time.After(longPast):
				t.Fatalf("Run was still running %v after its context was cancelled, with its read on a silent connection", longPast)
			}
		})
	}
}

// TestNothingWaitsForeverOnALentClientWithoutAReadTimeout: a publication, a
// settlement and a Close wait for the server too, and over such a client each
// of them waited for good on a connection that had gone silent. Only a Close
// over -1 with ContextTimeoutEnabled ended, at its own five seconds.
func TestNothingWaitsForeverOnALentClientWithoutAReadTimeout(t *testing.T) {
	t.Parallel()
	for _, op := range []struct {
		name string
		// call is made with every connection the client has gone silent, and
		// a delivery in hand.
		call func(ctx context.Context, r *lentRig, cons *mq.ConsumerHandle, d *mq.Delivery) error
		// fails is whether call reports what the server did not answer.
		fails bool
		// settled acknowledges the delivery first: a consumer that holds one
		// sends nothing as it closes.
		settled bool
	}{
		{"Publish", func(ctx context.Context, r *lentRig, _ *mq.ConsumerHandle, _ *mq.Delivery) error {
			return r.client.Publish(ctx, testTopic, &mq.Message{Body: []byte("y")})
		}, true, false},
		{"Ack", func(_ context.Context, _ *lentRig, _ *mq.ConsumerHandle, d *mq.Delivery) error { return d.Ack() }, true, false},
		{"Nack", func(_ context.Context, _ *lentRig, _ *mq.ConsumerHandle, d *mq.Delivery) error { return d.Nack() }, true, false},
		{"Extend", func(_ context.Context, _ *lentRig, _ *mq.ConsumerHandle, d *mq.Delivery) error {
			return d.Extend(testLease)
		}, true, false},
		{"Ping", func(ctx context.Context, r *lentRig, _ *mq.ConsumerHandle, _ *mq.Delivery) error {
			return r.client.Ping(ctx)
		}, true, false},
		{"Close", func(_ context.Context, _ *lentRig, cons *mq.ConsumerHandle, _ *mq.Delivery) error {
			return cons.Close()
		}, false, true},
	} {
		for _, l := range lentClients {
			t.Run(op.name+", "+l.name, func(t *testing.T) {
				t.Parallel()
				// The default strategy sends nothing for a Nack.
				r := newLentRig(t, l, func(c *rd.Config) { c.Nack = streams.ZSetMover })
				cons := r.consumer(t)
				r.publish(t)
				d := receiveOne(t, cons)
				if op.settled {
					if err := d.Ack(); err != nil {
						t.Fatalf("Ack: %v", err)
					}
				}
				if r.proxy.silence(false) == 0 {
					t.Fatal("setup: the client has no connection to silence")
				}
				done := make(chan error, 1)
				go func() { done <- op.call(context.Background(), r, cons, &d) }()
				select {
				case err := <-done:
					if op.fails && err == nil {
						t.Errorf("%s on a silent connection = nil, and the server never answered it", op.name)
					}
				case <-time.After(longPast):
					t.Fatalf("%s was still waiting %v after its connection went silent", op.name, longPast)
				}
			})
		}
	}
}

// TestTheDriversBoundIsNotTheLentClients: the timeout is on the driver's
// commands alone. The caller's own commands still have none, also on a
// connection the driver has used before them, and the client's options are as
// the caller set them. The pool has one connection, so the two share it, and
// a driver that took a second one for a command would wait for ever.
func TestTheDriversBoundIsNotTheLentClients(t *testing.T) {
	t.Parallel()
	for _, read := range []time.Duration{-1, -2} {
		t.Run(read.String(), func(t *testing.T) {
			t.Parallel()
			if read == -2 && runtime.GOOS == "windows" {
				t.Skip("go-redis clears a deadline on a pooled connection on Unix alone, and with -2 sets none itself")
			}
			fake, srv := newServer(t, fakestreams.Options{AOF: true, Version: "7.4.2"})
			lent := redis.NewClient(&redis.Options{Addr: srv.Addr(), ReadTimeout: read, PoolSize: 1})
			t.Cleanup(func() { _ = lent.Close() })
			before := *lent.Options()
			client, err := goredis.OpenWithClient(t.Context(), lent, driverkit.ClientBorrowed, quickBound(fake))
			if err != nil {
				t.Fatalf("OpenWithClient: %v", err)
			}
			t.Cleanup(func() { _ = client.Close() })
			if err := lent.XGroupCreateMkStream(t.Context(), "own", "g", "$").Err(); err != nil {
				t.Fatalf("XGROUP CREATE: %v", err)
			}
			if err := client.Publish(t.Context(), testTopic, &mq.Message{Body: []byte("x")}); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			// Blocks for longer than the second the driver waits.
			const block = 1500 * time.Millisecond
			start := time.Now()
			err = lent.Do(t.Context(), "XREADGROUP", "GROUP", "g", "c", "BLOCK", block.Milliseconds(), "STREAMS", "own", ">").Err()
			if took := time.Since(start); !errors.Is(err, redis.Nil) || took < block {
				t.Errorf("the caller's own read = %v after %v, want an empty answer after its %v block", err, took, block)
			}
			if after := lent.Options(); after.ReadTimeout != before.ReadTimeout || after.WriteTimeout != before.WriteTimeout {
				t.Errorf("the lent client's timeouts are %v and %v, want the %v and %v it was built with",
					after.ReadTimeout, after.WriteTimeout, before.ReadTimeout, before.WriteTimeout)
			}
			if s := lent.PoolStats(); s.Misses != 1 {
				t.Errorf("the client dialled %d connections, want the one its pool may have", s.Misses)
			}
		})
	}
}

// verbHook is a go-redis hook that records the commands that pass through it.
type verbHook struct {
	mu    sync.Mutex
	verbs []string
}

func (h *verbHook) record(cmds ...redis.Cmder) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, cmd := range cmds {
		if name := cmd.Name(); name != "hello" && name != "client" {
			h.verbs = append(h.verbs, string(bytes.ToUpper([]byte(name))))
		}
	}
}

func (h *verbHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *verbHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.record(cmd)
		return next(ctx, cmd)
	}
}

func (h *verbHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.record(cmds...)
		return next(ctx, cmds)
	}
}

// TestALentClientsHooksSeeEveryCommandOfTheDriver: a hook on a single-server
// client, or on each node of a cluster, sees what the driver sends, whether or
// not the client has a read timeout. A go-redis client made with WithTimeout
// starts without the hooks of the one it was made from, so sending through
// that alone would hide the driver's commands from a caller's tracing.
func TestALentClientsHooksSeeEveryCommandOfTheDriver(t *testing.T) {
	for _, l := range append([]lentClient{{name: "ReadTimeout 30s", read: 30 * time.Second}}, lentClients...) {
		t.Run(l.name, func(t *testing.T) {
			rec := &verbRecorder{Server: fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})}
			srv, err := respsrv.Serve(rec, respsrv.Options{Version: "7.4.2"})
			if err != nil {
				t.Fatalf("respsrv.Serve: %v", err)
			}
			t.Cleanup(func() { _ = srv.Close() })
			lent := l.dial(srv.Addr())
			t.Cleanup(func() { _ = lent.Close() })
			hook := &verbHook{}
			if cl, ok := lent.(*redis.ClusterClient); ok {
				cl.OnNewNode(func(node *redis.Client) { node.AddHook(hook) })
			} else {
				lent.AddHook(hook)
			}
			b, err := goredis.BackendWithClient(t.Context(), lent, driverkit.ClientBorrowed, quickBound(rec.Server))
			if err != nil {
				t.Fatalf("BackendWithClient: %v", err)
			}
			t.Cleanup(func() { _ = b.Close() })
			sink, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: testTopic, Confirmation: mq.ConfirmDurable})
			if err != nil {
				t.Fatalf("OpenSink: %v", err)
			}
			batch := []*mq.Message{{Topic: testTopic, Body: []byte("b")}, {Topic: testTopic, Body: []byte("c")}}
			if err := errors.Join(
				sink.Publish(t.Context(), &mq.Message{Topic: testTopic, Body: []byte("a")}, nil),
				sink.(mq.BatchSink).PublishBatch(t.Context(), batch, nil),
			); err != nil {
				t.Fatalf("publishing: %v", err)
			}
			src, err := b.OpenSource(t.Context(), mq.SourceConfig{
				Topic: testTopic, Subscription: testSub, Prefetch: 4, Start: mq.StartEarliest(),
			})
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			for range 3 {
				d := fetchOne(t, t.Context(), src)
				if err := src.Settler().Ack(t.Context(), &d); err != nil {
					t.Fatalf("Ack: %v", err)
				}
			}
			if err := src.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			hook.mu.Lock()
			seen := slices.Sorted(slices.Values(hook.verbs))
			hook.mu.Unlock()
			seen = slices.DeleteFunc(seen, func(v string) bool { return v == "PING" })
			sent := rec.sent()
			slices.Sort(sent)
			if !slices.Equal(seen, sent) {
				t.Errorf("the hook saw %v, and the server was sent %v", seen, sent)
			}
			if !slices.Contains(sent, "XREADGROUP") || !slices.Contains(sent, "XADD") || !slices.Contains(sent, "WAITAOF") {
				t.Errorf("setup: the server was sent %v, want a read and a durable publication among them", sent)
			}
		})
	}
}

// TestAClusterClientWithoutAReadTimeoutFollowsRedirects: the driver sends its
// commands to a master's own client over such a client, where nothing follows
// a redirect, so those a master answered with one go through the cluster
// client. A publication to a slot that has just moved reaches the new master
// at the first attempt, as it does over a client with a read timeout, and of a
// pipeline only the commands that met the redirect are sent again.
func TestAClusterClientWithoutAReadTimeoutFollowsRedirects(t *testing.T) {
	noReadTimeout := func(o *redis.ClusterOptions) { o.ReadTimeout = -1 }
	t.Run("a publication", func(t *testing.T) {
		b, move, next := movedCluster(t, noReadTimeout)
		sink, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: testTopic})
		if err != nil {
			t.Fatalf("OpenSink: %v", err)
		}
		if err := sink.Publish(t.Context(), &mq.Message{Body: []byte("before")}, nil); err != nil {
			t.Fatalf("Publish before the slot moved: %v", err)
		}
		move()
		if err := sink.Publish(t.Context(), &mq.Message{Body: []byte("after")}, nil); err != nil {
			t.Errorf("the first Publish after the slot moved = %v, want it to reach the new master", err)
		}
		if n := next.count("XADD"); n != 1 {
			t.Errorf("the new master took %d XADDs, want 1", n)
		}
	})
	t.Run("a pipeline", func(t *testing.T) {
		client, move, old, next := movedClusterClient(t, noReadTimeout)
		cmder := goredis.BoundedCommanderForTest(client, 5*time.Second)
		add := streams.XAdd(streams.XAddArgs{Key: "{moved}", ID: streams.IDAuto, Fields: []string{"f", "v"}})
		length := streams.Cmd{Tokens: []string{"XLEN", "{moved}"}, KeyStart: 1, KeyCount: 1}
		if _, err := cmder.Do(t.Context(), add); err != nil {
			t.Fatalf("XADD before the slot moved: %v", err)
		}
		move()
		res, err := cmder.DoMulti(t.Context(), []streams.Cmd{add, length, add})
		if err != nil || len(res) != 3 {
			t.Fatalf("DoMulti = (%d results, %v), want 3 and nil", len(res), err)
		}
		if err := errors.Join(res[0].Err, res[2].Err, streams.CheckXAdd(res[0].Value), streams.CheckXAdd(res[2].Value)); err != nil {
			t.Errorf("the XADDs answered %v", err)
		}
		// The old master answers this one itself, with the entry it has.
		if n, ok := res[1].Value.Int64(); res[1].Err != nil || !ok || n != 1 {
			t.Errorf("the XLEN answered (%d, %v), want the old master's 1", n, res[1].Err)
		}
		if o, n := old.count("XLEN"), next.count("XLEN"); o != 1 || n != 0 {
			t.Errorf("the masters took %d and %d XLENs, want it sent once", o, n)
		}
		if n := next.count("XADD"); n != 2 {
			t.Errorf("the new master took %d XADDs, want 2", n)
		}
	})
}

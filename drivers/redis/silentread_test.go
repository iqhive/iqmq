package redis_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	rd "github.com/iqhive/iqmq/drivers/redis"
	"github.com/iqhive/iqmq/internal/streams"
	"github.com/iqhive/iqmq/internal/streams/fakestreams"
	"github.com/iqhive/iqmq/internal/streams/respsrv"
)

// silencer is a TCP proxy that can silence a connection: it stays open towards
// the client and carries nothing more, as one through a load balancer or a
// proxy whose far side is gone does. Connections made later work.
type silencer struct {
	ln net.Listener

	mu    sync.Mutex
	links []*link
}

// link is one proxied connection.
type link struct {
	client, server net.Conn
	// read is the link having carried an XREADGROUP.
	read, silent atomic.Bool
}

// newSilencer proxies to addr.
func newSilencer(t *testing.T, addr string) *silencer {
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
			wg.Go(func() { l.pump(s, c, true) })
			wg.Go(func() { l.pump(c, s, false) })
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		p.mu.Lock()
		for _, l := range p.links {
			_ = l.client.Close()
			_ = l.server.Close()
		}
		p.mu.Unlock()
		wg.Wait()
	})
	return p
}

// pump copies src to dst until src ends, and drops what a silent link carries.
func (l *link) pump(dst io.Writer, src io.Reader, up bool) {
	buf := make([]byte, 64<<10)
	for {
		n, err := src.Read(buf)
		if up && bytes.Contains(buf[:n], []byte("XREADGROUP")) {
			l.read.Store(true)
		}
		if n > 0 && !l.silent.Load() {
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

// silenceReads silences every link that has carried a read, waiting for one.
func (p *silencer) silenceReads(t *testing.T) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		n := 0
		p.mu.Lock()
		for _, l := range p.links {
			if l.read.Load() && !l.silent.Swap(true) {
				n++
			}
		}
		p.mu.Unlock()
		if n > 0 {
			return
		}
	}
	t.Fatal("setup: no connection carried an XREADGROUP within 5s")
}

// silentRig is a fake server, a backend on it through a silencer, and one
// beside it.
type silentRig struct {
	srv    *fakestreams.Server
	proxy  *silencer
	b      *rd.Backend
	direct *rd.Backend
}

func newSilentRig(t *testing.T, cfg rd.Config) *silentRig {
	t.Helper()
	srv := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
	served, err := respsrv.Serve(srv, respsrv.Options{Version: "7.4.2"})
	if err != nil {
		t.Fatalf("respsrv.Serve: %v", err)
	}
	t.Cleanup(func() { _ = served.Close() })
	r := &silentRig{srv: srv, proxy: newSilencer(t, served.Addr())}
	cfg.AutoCreate, cfg.AckDeadline, cfg.Clock = true, testLease, fakeClock{srv}
	cfg.Addrs = []string{r.proxy.ln.Addr().String()}
	if r.b, err = rd.OpenBackend(t.Context(), cfg); err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	t.Cleanup(func() { _ = r.b.Close() })
	if r.direct, err = rd.BackendWithCommander(t.Context(), srv, driverkit.ClientBorrowed, cfg); err != nil {
		t.Fatalf("BackendWithCommander: %v", err)
	}
	t.Cleanup(func() { _ = r.direct.Close() })
	return r
}

// open opens a source on the test subscription.
func (r *silentRig) open(t *testing.T, b *rd.Backend) mq.Source {
	t.Helper()
	src, err := b.OpenSource(t.Context(), mq.SourceConfig{
		Topic: testTopic, Subscription: testSub, Prefetch: 4, Start: mq.StartEarliest(),
	})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })
	return src
}

// publish publishes n messages past the silencer.
func (r *silentRig) publish(t *testing.T, n int) {
	t.Helper()
	sink, err := r.direct.OpenSink(t.Context(), mq.SinkConfig{Topic: testTopic})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	defer func() { _ = sink.Close() }()
	for range n {
		if err := sink.Publish(t.Context(), &mq.Message{Topic: testTopic, Body: []byte("x")}, nil); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
}

// parked runs one Fetch of src on its own goroutine.
func parked(ctx context.Context, src mq.Source) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := src.Fetch(ctx, make([]mq.DriverDelivery, 4))
		done <- err
	}()
	return done
}

// TestAReadTheServerNeverAnswersIsGivenUp: rueidis puts no bound on a blocking
// command whose context has no deadline, and nothing else ended the read, so a
// Fetch whose connection had gone silent was parked for good. Nothing reported
// it: the sweep runs on another connection, and Health stayed Ready. The read
// is now given up DialTimeout after its block, as a retryable failure that
// Health shows, and the next one dials again.
func TestAReadTheServerNeverAnswersIsGivenUp(t *testing.T) {
	t.Parallel()
	r := newSilentRig(t, rd.Config{ClaimInterval: time.Hour, Block: 20 * time.Millisecond, DialTimeout: 500 * time.Millisecond})
	src := r.open(t, r.b)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := parked(ctx, src)
	r.proxy.silenceReads(t)
	var err error
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("a Fetch whose read blocks for 20ms was still parked 10s after its connection went silent; Health %v", r.b.Health())
	}
	if mq.CodeOf(err) != mq.CodeUnavailable || !mq.IsRetryable(err) || errors.Is(err, context.Canceled) {
		t.Errorf("the Fetch = %v (code %v, retryable %v), want a retryable CodeUnavailable that is not the caller's cancellation",
			err, mq.CodeOf(err), mq.IsRetryable(err))
	}
	if h := r.b.Health(); h.State != mq.HealthDegraded || mq.CodeOf(h.Err) != mq.CodeUnavailable {
		t.Errorf("Health after a read that was never answered = %v, want Degraded with its failure", h)
	}
	r.publish(t, 1)
	fetchOne(t, t.Context(), src)
	if h := r.b.Health(); h.State != mq.HealthReady {
		t.Errorf("Health after the next read was answered = %v, want Ready", h)
	}
}

// timedOutRead is a commander whose next read ends in the client's own read
// timeout, as a go-redis client's does when the server never answers it.
type timedOutRead struct {
	*fakestreams.Server
	armed atomic.Bool
}

func (c *timedOutRead) Do(ctx context.Context, cmd streams.Cmd) (streams.Value, error) {
	if strings.EqualFold(cmd.Name(), "XREADGROUP") && c.armed.CompareAndSwap(true, false) {
		return streams.Nil(), &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
	}
	return c.Server.Do(ctx, cmd)
}

// TestAReadTheClientTimesOutIsReportedAsUnanswered: a client with a read
// timeout of its own gives the read up itself. That is the same failure, and
// is reported and shown in Health the same way.
func TestAReadTheClientTimesOutIsReportedAsUnanswered(t *testing.T) {
	srv := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
	cmder := &timedOutRead{Server: srv}
	b, err := rd.BackendWithCommander(t.Context(), cmder, driverkit.ClientOwned, rd.Config{
		ClaimInterval: time.Hour, Block: time.Millisecond, AutoCreate: true, AckDeadline: testLease, Clock: fakeClock{srv},
	})
	if err != nil {
		t.Fatalf("BackendWithCommander: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	r := &silentRig{srv: srv, b: b, direct: b}
	src := r.open(t, b)
	cmder.armed.Store(true)
	_, err = src.Fetch(t.Context(), make([]mq.DriverDelivery, 1))
	if mq.CodeOf(err) != mq.CodeUnavailable || !mq.IsRetryable(err) {
		t.Errorf("a Fetch whose read timed out = %v (code %v, retryable %v), want a retryable CodeUnavailable",
			err, mq.CodeOf(err), mq.IsRetryable(err))
	}
	if h := b.Health(); h.State != mq.HealthDegraded {
		t.Errorf("Health after a read that timed out = %v, want Degraded", h)
	}
	r.publish(t, 1)
	fetchOne(t, t.Context(), src)
	if h := b.Health(); h.State != mq.HealthReady {
		t.Errorf("Health after the next read = %v, want Ready", h)
	}
}

// lateBlock is a commander whose blocking reads end 100ms late, as Redis's do
// at its default hz, unless their context ends first.
type lateBlock struct{ *fakestreams.Server }

func (c lateBlock) Do(ctx context.Context, cmd streams.Cmd) (streams.Value, error) {
	v, err := c.Server.Do(ctx, cmd)
	if strings.EqualFold(cmd.Name(), "XREADGROUP") {
		select {
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			return streams.Nil(), ctx.Err()
		}
	}
	return v, err
}

// TestAShortDialTimeoutDoesNotFailIdleReads: Redis ends a block at its next
// timer tick, up to 100ms late, so a DialTimeout shorter than that does not say
// when an answer is overdue. Taken as the whole bound it failed the idle reads
// of a healthy server, one after another, and Health with them.
func TestAShortDialTimeoutDoesNotFailIdleReads(t *testing.T) {
	srv := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
	b, err := rd.BackendWithCommander(t.Context(), lateBlock{srv}, driverkit.ClientOwned, rd.Config{
		ClaimInterval: time.Hour, Block: 20 * time.Millisecond, DialTimeout: 5 * time.Millisecond,
		AutoCreate: true, AckDeadline: testLease, Clock: fakeClock{srv},
	})
	if err != nil {
		t.Fatalf("BackendWithCommander: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	src := (&silentRig{srv: srv}).open(t, b)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond) // about four reads
	defer cancel()
	if _, err := src.Fetch(ctx, make([]mq.DriverDelivery, 1)); !errors.Is(err, context.DeadlineExceeded) || mq.CodeOf(err) == mq.CodeUnavailable {
		t.Errorf("a Fetch of an idle topic on a healthy server = %v, want its own deadline", err)
	}
	if h := b.Health(); h.State != mq.HealthReady {
		t.Errorf("Health after idle reads = %v, want Ready", h)
	}
}

// TestAReadThatSentNothingDoesNotRestoreHealth: with every shard held under the
// Stop strategy a read asks the server nothing and succeeds. That says nothing
// about a server that has not answered the read before it.
func TestAReadThatSentNothingDoesNotRestoreHealth(t *testing.T) {
	srv := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
	cmder := &timedOutRead{Server: srv}
	b, err := rd.BackendWithCommander(t.Context(), cmder, driverkit.ClientOwned, rd.Config{
		ClaimInterval: time.Hour, Block: time.Millisecond, AutoCreate: true, AckDeadline: time.Hour,
		Clock: fakeClock{srv}, Nack: streams.Stop,
	})
	if err != nil {
		t.Fatalf("BackendWithCommander: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	r := &silentRig{srv: srv, b: b, direct: b}
	src := r.open(t, b)
	r.publish(t, 1)
	d := fetchOne(t, t.Context(), src)
	cmder.armed.Store(true)
	if _, err := src.Fetch(t.Context(), make([]mq.DriverDelivery, 1)); mq.CodeOf(err) != mq.CodeUnavailable {
		t.Fatalf("setup: a Fetch whose read timed out = %v", err)
	}
	if err := src.Settler().Nack(t.Context(), &d, mq.NackOptions{}); err != nil {
		t.Fatalf("Nack: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if _, err := src.Fetch(ctx, make([]mq.DriverDelivery, 1)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("setup: a Fetch with its one shard held = %v, want its deadline", err)
	}
	if h := b.Health(); h.State != mq.HealthDegraded {
		t.Errorf("Health after a read that sent nothing = %v, want Degraded still", h)
	}
}

// TestACallerEndingAFetchOnASilentConnectionIsNotItsFailure: the caller's own
// cancellation or deadline ends the read with the context's error, and says
// nothing about the server.
func TestACallerEndingAFetchOnASilentConnectionIsNotItsFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		want error
	}{
		{"cancelled", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(300*time.Millisecond, cancel)
			return ctx, cancel
		}, context.Canceled},
		{"a deadline", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 300*time.Millisecond)
		}, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newSilentRig(t, rd.Config{ClaimInterval: time.Hour, Block: 20 * time.Millisecond, DialTimeout: 5 * time.Second})
			ctx, cancel := tc.ctx()
			defer cancel()
			done := parked(ctx, r.open(t, r.b))
			r.proxy.silenceReads(t)
			select {
			case err := <-done:
				if !errors.Is(err, tc.want) {
					t.Errorf("the Fetch = %v, want %v", err, tc.want)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("the Fetch outlived its context by far")
			}
			if h := r.b.Health(); h.State != mq.HealthReady {
				t.Errorf("Health after the caller ended its Fetch = %v, want Ready", h)
			}
		})
	}
}

// TestASourceWhoseReadIsOverdueClaimsNothing: a parked Fetch counts as a caller
// that is fetching, so the sweep of a source whose read was never coming back
// went on claiming other consumers' expired messages, and kept them fresh in a
// buffer nothing drained. A consumer that was fetching got none of them.
func TestASourceWhoseReadIsOverdueClaimsNothing(t *testing.T) {
	t.Parallel()
	r := newSilentRig(t, rd.Config{ClaimInterval: 20 * time.Millisecond, Block: 20 * time.Millisecond, DialTimeout: time.Minute})
	stalled := r.open(t, r.b)
	ctx, cancel := context.WithCancel(context.Background())
	done := parked(ctx, stalled)
	t.Cleanup(func() {
		cancel()
		if err := <-done; err == nil {
			t.Error("the stalled source's Fetch handed out a delivery")
		}
	})
	r.proxy.silenceReads(t)
	silenced := time.Now()
	const n = 4
	r.publish(t, n)
	crashed := r.open(t, r.direct)
	dst := make([]mq.DriverDelivery, n)
	for got := 0; got < n; {
		fctx, fcancel := context.WithTimeout(t.Context(), 2*time.Second)
		k, err := crashed.Fetch(fctx, dst)
		fcancel()
		if err != nil {
			// The server handed the rest to the silent read: they are
			// the stalled source's, and expire as the others do.
			break
		}
		got += k
	}
	if err := crashed.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Past the block and the second an answer is given, the read is overdue.
	time.Sleep(time.Until(silenced.Add(1200 * time.Millisecond)))
	r.srv.Advance(testLease + time.Second)
	time.Sleep(100 * time.Millisecond) // about five of the stalled source's sweeps
	healthy := r.open(t, r.direct)
	fctx, fcancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer fcancel()
	seen := 0
	for seen < n {
		k, err := healthy.Fetch(fctx, dst)
		if err != nil {
			t.Fatalf("a consumer that is fetching got %d of the %d expired messages, then %v: a source whose own "+
				"read is overdue took them (%d held there)", seen, n, err, len(r.srv.Pending("{"+testTopic+"}", testSub)))
		}
		seen += k
	}
}

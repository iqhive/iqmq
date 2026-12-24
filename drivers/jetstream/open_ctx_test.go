package jetstream_test

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	mq "github.com/iqhive/iqmq"
	nq "github.com/iqhive/iqmq/drivers/jetstream"
)

// silentServer accepts connections and never answers them, which is what a
// wedged broker, or a load balancer with nothing behind it, looks like to a
// client waiting for INFO. It returns its address and a release that closes
// the connections it holds; both happen on cleanup too.
func silentServer(tb testing.TB) (string, func()) {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("listen: %v", err)
	}
	var (
		mu    sync.Mutex
		held  []net.Conn
		owner sync.WaitGroup
	)
	owner.Add(1)
	go func() {
		defer owner.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			held = append(held, c)
			mu.Unlock()
		}
	}()
	release := func() {
		mu.Lock()
		defer mu.Unlock()
		for _, c := range held {
			_ = c.Close()
		}
	}
	tb.Cleanup(func() {
		_ = ln.Close()
		owner.Wait()
		release()
	})
	return ln.Addr().String(), release
}

// TestOpenEndsTheDialAtItsContextsDeadline is Open against a server that
// accepts the connection and never answers, under a context with a deadline.
//
// nats.go's connect takes no context, and once the server accepts, nats.go
// waits for its INFO for ConnectTimeout. Open checked its context before the
// dial and not during it, so a caller with a 200ms deadline waited the whole
// ConnectTimeout. The dial is held to the deadline now. A wss:// address is
// the case nats.go puts no deadline on at all: its TLS handshake runs before
// any, so it waited for as long as the server held the connection open.
// nats.go reports a handshake the deadline ended as a TLS error, which the
// driver read as a certificate refusal, a non-retryable Unavailable. Both are
// the deadline, a retryable DeadlineExceeded.
func TestOpenEndsTheDialAtItsContextsDeadline(t *testing.T) {
	for _, tc := range []struct {
		scheme string
		code   mq.ErrorCode
	}{
		{"nats://", mq.CodeDeadlineExceeded},
		{"wss://", mq.CodeDeadlineExceeded},
	} {
		t.Run(tc.scheme, func(t *testing.T) {
			addr, release := silentServer(t)
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			type opened struct {
				b    *nq.Backend
				err  error
				took time.Duration
			}
			done := make(chan opened, 1)
			go func() {
				start := time.Now()
				b, err := nq.OpenBackend(ctx, nq.Config{Addrs: []string{tc.scheme + addr}, ConnectTimeout: 5 * time.Second})
				done <- opened{b, err, time.Since(start)}
			}()
			var o opened
			select {
			case o = <-done:
			case <-time.After(8 * time.Second):
				// Closing the server's end ends the wait, so the
				// goroutine returns.
				release()
				o = <-done
				t.Fatalf("Open with a 200ms deadline was still dialling 8s later; closing the server's end released it (err %v)", o.err)
			}
			b, err, took := o.b, o.err, o.took
			if err == nil {
				_ = b.Close()
				t.Fatal("Open succeeded against a server that never answers")
			}
			if took > 2*time.Second {
				t.Fatalf("Open with a 200ms deadline returned after %v (err %v): the dial ignored the context", took.Round(time.Millisecond), err)
			}
			if code := mq.CodeOf(err); code != tc.code || !mq.IsRetryable(err) {
				t.Errorf("Open past its deadline = %v (code %v, retryable %v), want %v and retryable", err, code, mq.IsRetryable(err), tc.code)
			}
			t.Logf("Open returned after %v: %v (retryable %v)", took.Round(time.Millisecond), err, mq.IsRetryable(err))
		})
	}
}

// TestCancellingOpenEndsTheDial is Open whose context is cancelled while the
// server that accepted its connection says nothing.
//
// Open went on for the rest of ConnectTimeout, and for all of it at every
// other server, and then reported a deadline nobody had set. nats.go puts no
// deadline on the TLS handshake of a wss:// address, so there Open went on for
// as long as the server held the connection.
func TestCancellingOpenEndsTheDial(t *testing.T) {
	for _, tc := range []struct {
		name    string
		scheme  string
		servers int
	}{
		{"nats", "nats://", 1},
		{"three servers", "nats://", 3},
		{"tls", "tls://", 1},
		{"ws", "ws://", 1},
		{"wss", "wss://", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			accepted := make(chan struct{}, tc.servers)
			addrs := make([]string, tc.servers)
			for i := range addrs {
				addrs[i] = tc.scheme + listen(t, func(c net.Conn) {
					accepted <- struct{}{}
					_, _ = io.Copy(io.Discard, c)
				}).String()
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			opened := make(chan error, 1)
			go func() {
				b, err := nq.OpenBackend(ctx, nq.Config{Addrs: addrs})
				if err == nil {
					_ = b.Close()
				}
				opened <- err
			}()
			<-accepted
			// The dial takes a context, and what comes after it does not.
			time.Sleep(50 * time.Millisecond)
			cancel()
			select {
			case err := <-opened:
				if !errors.Is(err, context.Canceled) || mq.CodeOf(err) != mq.CodeCanceled || mq.IsRetryable(err) {
					t.Errorf("a cancelled Open = %v (code %v, retryable %v), want the context's own error, Canceled and not retryable",
						err, mq.CodeOf(err), mq.IsRetryable(err))
				}
			case <-time.After(3 * time.Second):
				t.Error("Open was still dialling 3s after its context was cancelled")
			}
		})
	}
}

// TestConnectTimeoutEndsAHandshakeNobodyAnswers holds Open to ConnectTimeout
// when its context has no deadline. nats.go sets none for the TLS handshake of
// a wss:// address, where Open waited for as long as the server held the
// connection.
func TestConnectTimeoutEndsAHandshakeNobodyAnswers(t *testing.T) {
	for _, scheme := range []string{"nats://", "ws://", "wss://"} {
		t.Run(strings.TrimSuffix(scheme, "://"), func(t *testing.T) {
			addr := listen(t, func(c net.Conn) { _, _ = io.Copy(io.Discard, c) })
			opened := make(chan error, 1)
			go func() {
				b, err := nq.OpenBackend(t.Context(), nq.Config{Addrs: []string{scheme + addr.String()}, ConnectTimeout: 200 * time.Millisecond})
				if err == nil {
					_ = b.Close()
				}
				opened <- err
			}()
			select {
			case err := <-opened:
				if mq.CodeOf(err) != mq.CodeDeadlineExceeded || !mq.IsRetryable(err) {
					t.Errorf("Open past its ConnectTimeout = %v (code %v, retryable %v), want DeadlineExceeded and retryable",
						err, mq.CodeOf(err), mq.IsRetryable(err))
				}
			case <-time.After(3 * time.Second):
				t.Error("Open with a ConnectTimeout of 200ms was still dialling 3s later")
			}
		})
	}
}

// websocketServer starts an embedded server that takes websocket clients over
// TLS too, and returns its addresses by scheme.
func websocketServer(t *testing.T) map[string]string {
	t.Helper()
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		JetStream: true, StoreDir: t.TempDir(),
		Websocket: server.WebsocketOpts{Host: "127.0.0.1", Port: -1, TLSConfig: selfSignedTLS(t)},
	})
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	srv.Start()
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("the server did not become ready")
	}
	return map[string]string{
		"nats://": srv.Addr().String(),
		"wss://":  strings.TrimPrefix(srv.WebsocketURL(), "wss://"),
	}
}

// websocketConfig is the configuration of a client of a [websocketServer] at
// addr.
func websocketConfig(t *testing.T, scheme, addr string) nq.Config {
	t.Helper()
	cfg := baseConfig(t)
	cfg.Addrs = []string{scheme + addr}
	cfg.ConnectTimeout, cfg.ReconnectWait = time.Second, 10*time.Millisecond
	if scheme == "wss://" {
		cfg.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
		cfg.InsecureSkipVerify = true
	}
	return cfg
}

// TestConnectTimeoutEndsAHandshakeThatIsTooSlow holds Open to ConnectTimeout
// at a server whose every answer comes within it and whose whole handshake
// does not. nats.go starts a wss:// connection's deadline afresh for the
// upgrade and again for the server's INFO, so such a handshake went on for
// several times as long.
func TestConnectTimeoutEndsAHandshakeThatIsTooSlow(t *testing.T) {
	addr := websocketServer(t)["wss://"]
	slow := listen(t, func(c net.Conn) {
		up, err := net.Dial("tcp", addr)
		if err != nil {
			t.Errorf("dial the server: %v", err)
			return
		}
		var owner sync.WaitGroup
		defer owner.Wait()
		defer func() { _ = up.Close() }()
		owner.Go(func() { _, _ = io.Copy(up, c) })
		answer := make([]byte, 64<<10)
		for {
			n, err := up.Read(answer)
			if err != nil {
				return
			}
			time.Sleep(400 * time.Millisecond)
			if _, err := c.Write(answer[:n]); err != nil {
				return
			}
		}
	})
	cfg := websocketConfig(t, "wss://", slow.String())
	start := time.Now()
	b, err := nq.OpenBackend(t.Context(), cfg)
	took := time.Since(start).Round(time.Millisecond)
	if err == nil {
		_ = b.Close()
		t.Fatalf("Open connected after %v, past its ConnectTimeout of %v", took, cfg.ConnectTimeout)
	}
	if mq.CodeOf(err) != mq.CodeDeadlineExceeded || !mq.IsRetryable(err) || took > cfg.ConnectTimeout+500*time.Millisecond {
		t.Errorf("Open = %v after %v (code %v, retryable %v), want a retryable DeadlineExceeded after %v",
			err, took, mq.CodeOf(err), mq.IsRetryable(err), cfg.ConnectTimeout)
	}
}

// TestAReconnectionNobodyAnswersLetsGoAfterConnectTimeout is a connection that
// reconnects to a server which accepts it and never answers.
//
// nats.go reconnects holding the lock a publication and Close need, so both
// wait for the attempt to end. ConnectTimeout ends it, but it did not at a
// wss:// address: there both waited for as long as the server held the
// connection, whatever deadline the caller had set.
func TestAReconnectionNobodyAnswersLetsGoAfterConnectTimeout(t *testing.T) {
	for _, scheme := range []string{"nats://", "wss://"} {
		t.Run(strings.TrimSuffix(scheme, "://"), func(t *testing.T) {
			t.Parallel()
			p := newStallingProxy(t, websocketServer(t)[scheme])
			b, err := nq.OpenBackend(t.Context(), websocketConfig(t, scheme, strings.TrimPrefix(p.addr(), "nats://")))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			c := mq.NewClient(b)
			returns := func(what string, call func() error) {
				t.Helper()
				done := make(chan struct{})
				go func() { defer close(done); _ = call() }()
				select {
				case <-done:
				case <-time.After(10 * time.Second):
					// Hanging up ends the attempt, and with it the call.
					p.cut()
					<-done
					t.Fatalf("%s was still waiting 10s into a reconnection nobody answers; ConnectTimeout is 1s", what)
				}
			}
			p.stall()
			if err := b.Conn().ForceReconnect(); err != nil {
				t.Fatalf("ForceReconnect: %v", err)
			}
			if !within(func() bool { return p.accepted() > 1 }) {
				t.Fatal("the connection did not reconnect")
			}
			returns("a publication with a deadline of 100ms", func() error {
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				return c.Publish(ctx, "t", &mq.Message{Body: []byte("x")})
			})
			returns("Close", c.Close)
		})
	}
}

// TestOpensDeadlineDoesNotOutliveOpen holds the connection an Open made to
// Open's context, and to ConnectTimeout, only while it connects.
//
// Both reach nats.go through the dialer and the socket it is handed. A write
// held to either afterwards, or a reconnection held to a context that has
// ended, would fail for the life of the connection. So once both have passed
// the connection has to answer a round trip without having reconnected, and
// again after it has reconnected and ConnectTimeout has passed once more.
func TestOpensDeadlineDoesNotOutliveOpen(t *testing.T) {
	for _, tc := range []struct {
		name   string
		scheme string
		cancel bool
	}{
		{name: "nats", scheme: "nats://"},
		{name: "wss", scheme: "wss://"},
		{name: "cancelled", scheme: "nats://", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := websocketConfig(t, tc.scheme, websocketServer(t)[tc.scheme])
			ctx, cancel := context.WithTimeout(t.Context(), cfg.ConnectTimeout)
			defer cancel()
			b, err := nq.OpenBackend(ctx, cfg)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = b.Close() }()
			if !b.Conn().Opts.SkipHostLookup {
				t.Error("nats.go looks the servers' names up before the dialer does, and Open's context does not end that")
			}
			if tc.cancel {
				cancel()
			}
			answers := func(reconnects uint64) {
				t.Helper()
				time.Sleep(cfg.ConnectTimeout + 100*time.Millisecond)
				if err := b.Ping(t.Context()); err != nil {
					t.Fatalf("a round trip once Open's context and ConnectTimeout have passed: %v", err)
				}
				if got := b.Conn().Stats().Reconnects; got != reconnects {
					t.Fatalf("the connection has reconnected %d times, want %d", got, reconnects)
				}
			}
			answers(0)
			if err := b.Conn().ForceReconnect(); err != nil {
				t.Fatalf("ForceReconnect: %v", err)
			}
			if !within(func() bool { return b.Conn().Stats().Reconnects == 1 && b.Conn().IsConnected() }) {
				t.Fatalf("the connection did not reconnect once Open's context had ended (status %v)", b.Conn().Status())
			}
			answers(1)
		})
	}
}

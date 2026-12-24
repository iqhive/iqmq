package nats_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	nq "github.com/iqhive/iqmq/drivers/nats"
)

// permissionedOptions is a server whose one user may publish only to the
// subjects in pub, and may subscribe to anything.
func permissionedOptions(pub ...string) *server.Options {
	return &server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		Users: []*server.User{{
			Username: "u", Password: "p",
			Permissions: &server.Permissions{
				Publish:   &server.SubjectPermission{Allow: pub},
				Subscribe: &server.SubjectPermission{Allow: []string{">"}},
			},
		}},
	}
}

// permissionedServer starts a server whose one user may publish only under
// "allowed.>" and "_INBOX.>".
func permissionedServer(t *testing.T) *server.Server {
	t.Helper()
	srv, err := server.NewServer(permissionedOptions("allowed.>", "_INBOX.>"))
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("the server did not become ready")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	return srv
}

// TestAPublicationThePermissionsRefuseIsForbidden holds that a publication the
// server refuses for permissions is reported as a definite CodeForbidden by
// every path that waits for the server. The server answers it with an -ERR
// written before the PONG of the confirmation flush, and the flush used to be
// all the driver waited for, so the message was discarded and Publish
// returned nil.
func TestAPublicationThePermissionsRefuseIsForbidden(t *testing.T) {
	srv := permissionedServer(t)
	url := srv.ClientURL()
	open := func(t *testing.T) (*nq.Backend, *mq.Client) {
		t.Helper()
		b, err := nq.OpenBackend(t.Context(), nq.Config{Addrs: []string{url}, Username: "u", Password: "p"})
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		t.Cleanup(func() { _ = b.Close() })
		return b, mq.NewClient(b)
	}
	forbidden := func(t *testing.T, what string, err error) {
		t.Helper()
		var oe *mq.OpError
		if mq.CodeOf(err) != mq.CodeForbidden || mq.IsAmbiguous(err) || !errors.As(err, &oe) || oe.Operation != mq.OpPublish {
			t.Fatalf("%s to a subject the user may not publish to = %v (code %v, ambiguous %v), want a definite Forbidden on publish",
				what, err, mq.CodeOf(err), mq.IsAmbiguous(err))
		}
	}

	t.Run("Publish", func(t *testing.T) {
		_, c := open(t)
		cons := consumerOn(t, c, "denied.orders", "watch")
		forbidden(t, "Publish", c.Publish(t.Context(), "denied.orders", &mq.Message{Body: []byte("x")}))
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		dst := make([]mq.Delivery, 1)
		if n, _ := cons.Receive(ctx, dst); n != 0 {
			t.Fatal("the server delivered a publication it refused, so the test proves nothing")
		}
		if err := c.Publish(t.Context(), "allowed.orders", &mq.Message{Body: []byte("x")}); err != nil {
			t.Fatalf("a permitted publication after a refused one = %v, want nil", err)
		}
	})
	t.Run("PublishBatch", func(t *testing.T) {
		_, c := open(t)
		p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: "denied.batch"})
		if err != nil {
			t.Fatalf("publisher: %v", err)
		}
		t.Cleanup(func() { _ = p.Close() })
		err = p.PublishBatch(t.Context(), []*mq.Message{{Body: []byte("a")}, {Body: []byte("b")}})
		forbidden(t, "PublishBatch", err)
	})
	t.Run("Respond", func(t *testing.T) {
		b, _ := open(t)
		forbidden(t, "Respond", b.Respond(t.Context(), "denied.reply", &mq.Message{Body: []byte("x")}))
	})
	// The refusal stays the connection's last error after the operator
	// grants the subject, and a publication made then is not refused.
	t.Run("AfterAGrant", func(t *testing.T) {
		_, c := open(t)
		forbidden(t, "Publish before the grant", c.Publish(t.Context(), "granted.orders", &mq.Message{Body: []byte("x")}))
		opts := permissionedOptions("allowed.>", "_INBOX.>", "granted.>")
		opts.Port = srv.Addr().(*net.TCPAddr).Port
		if err := srv.ReloadOptions(opts); err != nil {
			t.Fatalf("granting the subject: %v", err)
		}
		if err := c.Publish(t.Context(), "granted.orders", &mq.Message{Body: []byte("x")}); err != nil {
			t.Fatalf("a publication after the grant = %v (code %v), want nil", err, mq.CodeOf(err))
		}
	})
	// A request is a publication too. It used to wait out its whole context
	// for a reply that could never come and was then reported an ambiguous
	// DeadlineExceeded, which a retry loop retries for ever.
	t.Run("Request", func(t *testing.T) {
		b, c := open(t)
		answers := consumerOn(t, c, "denied.svc", "responders")
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		start := time.Now()
		_, err := b.Request(ctx, "denied.svc", &mq.Message{Body: []byte("x")})
		forbidden(t, "Request", err)
		if took := time.Since(start); took > 2*time.Second {
			t.Fatalf("a Request the server refused took %v of its 5s, want it ended by the refusal", took.Round(time.Millisecond))
		}
		rctx, rcancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer rcancel()
		if n, _ := answers.Receive(rctx, make([]mq.Delivery, 1)); n != 0 {
			t.Fatal("the server delivered a request it refused, so the test proves nothing")
		}
	})
	// The driver does not hear the refusal when the caller replaced its
	// error handler on a borrowed connection, and the request then waits out
	// its context. The connection's last error still says why.
	t.Run("RequestUnheard", func(t *testing.T) {
		nc, err := natsgo.Connect(url, natsgo.UserInfo("u", "p"))
		if err != nil {
			t.Fatalf("dialling: %v", err)
		}
		t.Cleanup(nc.Close)
		b, err := nq.BackendWithClient(t.Context(), nc, driverkit.ClientBorrowed, nq.Config{Addrs: []string{url}})
		if err != nil {
			t.Fatalf("BackendWithClient: %v", err)
		}
		t.Cleanup(func() { _ = b.Close() })
		nc.SetErrorHandler(func(*natsgo.Conn, *natsgo.Subscription, error) {})
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		_, err = b.Request(ctx, "denied.svc", &mq.Message{Body: []byte("x")})
		forbidden(t, "Request", err)
	})
}

// TestHealthHearsNoRefusalOfAJetStreamLookUp holds health to refusals of what
// this client does. A JetStream client on the same connection looks streams and
// consumers up, goes on without the answer where the account may not ask, or
// returns the refusal, and nats.go reports it to every client on the
// connection. This one stood Degraded for it until the next reconnection, with
// nothing of its own refused.
func TestHealthHearsNoRefusalOfAJetStreamLookUp(t *testing.T) {
	srv := permissionedServer(t)
	for _, tc := range []struct {
		subject  string
		degrades bool
	}{
		{subject: "$JS.API.STREAM.NAMES"},
		{subject: "$JS.API.STREAM.INFO.ORDERS"},
		{subject: "$JS.hub.API.STREAM.INFO.ORDERS"},
		{subject: "imported.api.CONSUMER.INFO.ORDERS.workers"},
		{subject: "$JS.API.CONSUMER.CREATE.ORDERS.workers", degrades: true},
		{subject: "denied.orders", degrades: true},
	} {
		t.Run(tc.subject, func(t *testing.T) {
			// The connection's own handler runs after the driver's, so the
			// driver has dealt with what it passes on.
			reported := make(chan error, 1)
			nc, err := natsgo.Connect(srv.ClientURL(), natsgo.UserInfo("u", "p"),
				natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, err error) { reported <- err }))
			if err != nil {
				t.Fatalf("dialling: %v", err)
			}
			t.Cleanup(nc.Close)
			c, err := nq.OpenWithClient(t.Context(), nc, driverkit.ClientBorrowed, nq.Config{})
			if err != nil {
				t.Fatalf("OpenWithClient: %v", err)
			}
			t.Cleanup(func() { _ = c.Close() })
			if err := nc.Publish(tc.subject, nil); err != nil {
				t.Fatalf("publishing: %v", err)
			}
			select {
			case err := <-reported:
				if !errors.Is(err, natsgo.ErrPermissionViolation) {
					t.Fatalf("the connection reports %v, want a refusal", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the server has not refused the publication within 10s")
			}
			want := mq.HealthReady
			if tc.degrades {
				want = mq.HealthDegraded
			}
			if h := c.Health(); h.State != want {
				t.Errorf("health is %v (%v) after a refusal of %s, want %v", h.State, h.Err, tc.subject, want)
			}
		})
	}
}

// subscribeOnlyOptions is a server whose one user may publish anywhere and
// subscribe only to the subjects in sub.
func subscribeOnlyOptions(sub ...string) *server.Options {
	return &server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		Users: []*server.User{{
			Username: "u", Password: "p",
			Permissions: &server.Permissions{
				Publish:   &server.SubjectPermission{Allow: []string{">"}},
				Subscribe: &server.SubjectPermission{Allow: sub},
			},
		}},
	}
}

// subscribeOnlyServer starts a server whose one user may publish anywhere and
// subscribe only under "allowed.>" and "_INBOX.>".
func subscribeOnlyServer(t *testing.T) *server.Server {
	t.Helper()
	srv, err := server.NewServer(subscribeOnlyOptions("allowed.>", "_INBOX.>"))
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("the server did not become ready")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	return srv
}

// TestASubscriptionThePermissionsRefuseIsForbidden holds that a consumer of a
// topic the user may not subscribe to is refused when it opens, with a
// definite CodeForbidden. The server refuses the subscription with an
// asynchronous -ERR, and the consumer used to open with a nil error and then
// receive nothing, while every publication to the topic went to the other
// subscribers and was lost here.
func TestASubscriptionThePermissionsRefuseIsForbidden(t *testing.T) {
	srv := subscribeOnlyServer(t)
	b, err := nq.OpenBackend(t.Context(), nq.Config{Addrs: []string{srv.ClientURL()}, Username: "u", Password: "p"})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	c := mq.NewClient(b)
	for range 2 {
		h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "denied.orders", Subscription: "workers"})
		var oe *mq.OpError
		if mq.CodeOf(err) != mq.CodeForbidden || mq.IsAmbiguous(err) || !errors.As(err, &oe) || oe.Operation != mq.OpOpen {
			if err == nil {
				_ = h.Close()
			}
			t.Fatalf("a consumer of a topic the user may not subscribe to = %v (code %v), want a definite Forbidden on open",
				err, mq.CodeOf(err))
		}
	}
	allowed := consumerOn(t, c, "allowed.orders", "workers")
	if err := c.Publish(t.Context(), "allowed.orders", &mq.Message{Body: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	receiveOne(t, allowed, 5*time.Second)

	// The refusal stays the connection's last error after the operator
	// grants the subject, and a consumer opened then is not refused.
	opts := subscribeOnlyOptions("allowed.>", "_INBOX.>", "denied.>")
	opts.Port = srv.Addr().(*net.TCPAddr).Port
	if err := srv.ReloadOptions(opts); err != nil {
		t.Fatalf("granting the subject: %v", err)
	}
	granted := consumerOn(t, c, "denied.orders", "workers")
	if err := c.Publish(t.Context(), "denied.orders", &mq.Message{Body: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	receiveOne(t, granted, 5*time.Second)
}

// TestASubscriptionTheServerRefusesForItsLimitIsResourceExhausted holds that a
// consumer the server will not subscribe because the connection already holds
// as many subscriptions as the server allows fails to open with a retryable
// CodeResourceExhausted, at every attempt, on a connection the driver dialled
// and on one handed to it, and that one opened once a subscription has closed
// is not refused. The server refuses such a subscription with an -ERR and
// keeps the connection, as it does one it refuses for permissions, and the
// consumer opened with a nil error and received nothing: every publication to
// its topic for its queue group was lost.
func TestASubscriptionTheServerRefusesForItsLimitIsResourceExhausted(t *testing.T) {
	for _, handedOver := range []bool{false, true} {
		name := "dialled"
		if handedOver {
			name = "handed over"
		}
		t.Run(name, func(t *testing.T) {
			srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, MaxSubs: 1})
			if err != nil {
				t.Fatalf("server: %v", err)
			}
			go srv.Start()
			if !srv.ReadyForConnections(10 * time.Second) {
				t.Fatal("the server did not become ready")
			}
			t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
			cfg := nq.Config{Addrs: []string{srv.ClientURL()}}
			var b *nq.Backend
			if handedOver {
				nc, err := natsgo.Connect(srv.ClientURL())
				if err != nil {
					t.Fatalf("dialling: %v", err)
				}
				t.Cleanup(nc.Close)
				b, err = nq.BackendWithClient(t.Context(), nc, driverkit.ClientBorrowed, cfg)
				if err != nil {
					t.Fatalf("BackendWithClient: %v", err)
				}
			} else if b, err = nq.OpenBackend(t.Context(), cfg); err != nil {
				t.Fatalf("open: %v", err)
			}
			t.Cleanup(func() { _ = b.Close() })
			c := mq.NewClient(b)

			first, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders.one", Subscription: "workers"})
			if err != nil {
				t.Fatalf("the consumer within the limit: %v", err)
			}
			for i := range 3 {
				h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders.two", Subscription: "workers"})
				var oe *mq.OpError
				if mq.CodeOf(err) != mq.CodeResourceExhausted || !mq.IsRetryable(err) || !errors.As(err, &oe) || oe.Operation != mq.OpOpen {
					if err == nil {
						_ = h.Close()
					}
					t.Fatalf("attempt %d at a consumer past the connection's subscription limit = %v (code %v, retryable %v), want a retryable ResourceExhausted on open",
						i+1, err, mq.CodeOf(err), mq.IsRetryable(err))
				}
			}

			// The refusal stays the connection's last error once the
			// first consumer has closed, and a consumer opened then is not
			// refused. The refusal does not name its subscription, so one
			// the driver heard late can be read as this one's, which a
			// retry gets past.
			if err := first.Close(); err != nil {
				t.Fatalf("closing the first consumer: %v", err)
			}
			var second *mq.ConsumerHandle
			for attempt := 1; second == nil; attempt++ {
				h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders.two", Subscription: "workers"})
				switch {
				case err == nil:
					second = h
					t.Cleanup(func() { _ = h.Close() })
				case attempt == 3 || mq.CodeOf(err) != mq.CodeResourceExhausted:
					t.Fatalf("a consumer opened once the connection was under its subscription limit = %v (code %v) at attempt %d",
						err, mq.CodeOf(err), attempt)
				}
			}
			if err := c.Publish(t.Context(), "orders.two", &mq.Message{Body: []byte("x")}); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			receiveOne(t, second, 5*time.Second)
		})
	}
}

// TestASubscriptionPastTheLimitIsRefusedWhileTheCallbacksAreBusy holds that a
// consumer past the connection's subscription limit fails to open with a
// retryable CodeResourceExhausted while nats.go's callback goroutine is held
// by the connection's own error handler on a borrowed connection, or by
// Hooks.OnReconnect, and that one opened once the connection is under its
// limit opens at the first attempt. The driver counts these refusals in its
// error handler, which runs on that goroutine behind the slow call, and it
// gave the count one more round trip: the consumer opened with a nil error
// and received nothing. nats.go's default error handler writes each error to
// stderr, so a slow stderr was enough, and it made the handed-over half of
// TestASubscriptionTheServerRefusesForItsLimitIsResourceExhausted flake.
func TestASubscriptionPastTheLimitIsRefusedWhileTheCallbacksAreBusy(t *testing.T) {
	for _, handedOver := range []bool{true, false} {
		name := "behind the connection's own error handler"
		if !handedOver {
			name = "behind a reconnect hook"
		}
		t.Run(name, func(t *testing.T) {
			srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, MaxSubs: 1})
			if err != nil {
				t.Fatalf("server: %v", err)
			}
			go srv.Start()
			if !srv.ReadyForConnections(10 * time.Second) {
				t.Fatal("the server did not become ready")
			}
			t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
			cfg := nq.Config{Addrs: []string{srv.ClientURL()}}
			var b *nq.Backend
			inHook := make(chan struct{})
			if handedOver {
				// The first refusal's call to this handler holds the
				// goroutine, as a log write to a slow sink does.
				var refusals atomic.Int32
				slow := func(_ *natsgo.Conn, _ *natsgo.Subscription, err error) {
					if errors.Is(err, natsgo.ErrMaxSubscriptionsExceeded) && refusals.Add(1) == 1 {
						time.Sleep(500 * time.Millisecond)
					}
				}
				nc, err := natsgo.Connect(srv.ClientURL(), natsgo.ErrorHandler(slow))
				if err != nil {
					t.Fatalf("dialling: %v", err)
				}
				t.Cleanup(nc.Close)
				if b, err = nq.BackendWithClient(t.Context(), nc, driverkit.ClientBorrowed, cfg); err != nil {
					t.Fatalf("BackendWithClient: %v", err)
				}
			} else {
				var once sync.Once
				cfg.Hooks.OnReconnect = func(context.Context, mq.ReconnectEvent) {
					once.Do(func() {
						close(inHook)
						time.Sleep(time.Second)
					})
				}
				if b, err = nq.OpenBackend(t.Context(), cfg); err != nil {
					t.Fatalf("open: %v", err)
				}
			}
			t.Cleanup(func() { _ = b.Close() })
			c := mq.NewClient(b)
			first := consumerOn(t, c, "orders.one", "workers")
			if !handedOver {
				// The hook holds the goroutine from the reconnection on,
				// while the attempts below are made.
				if err := b.Conn().ForceReconnect(); err != nil {
					t.Fatalf("ForceReconnect: %v", err)
				}
				select {
				case <-inHook:
				case <-time.After(10 * time.Second):
					t.Fatal("no reconnection")
				}
			}
			for i := range 3 {
				h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders.two", Subscription: "workers"})
				if mq.CodeOf(err) != mq.CodeResourceExhausted || !mq.IsRetryable(err) {
					if err == nil {
						_ = h.Close()
					}
					t.Fatalf("attempt %d at a consumer past the connection's subscription limit = %v (code %v, retryable %v), want a retryable ResourceExhausted on open",
						i+1, err, mq.CodeOf(err), mq.IsRetryable(err))
				}
			}
			if err := first.Close(); err != nil {
				t.Fatalf("closing the first consumer: %v", err)
			}
			second, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders.two", Subscription: "workers"})
			if err != nil {
				t.Fatalf("a consumer opened once the connection was under its subscription limit = %v (code %v)", err, mq.CodeOf(err))
			}
			t.Cleanup(func() { _ = second.Close() })
			if err := c.Publish(t.Context(), "orders.two", &mq.Message{Body: []byte("x")}); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			receiveOne(t, second, 5*time.Second)
		})
	}
}

// limitBehindAHook dials a backend on a server that allows one subscription,
// opens the consumer within that limit, and forces a reconnection whose
// Hooks.OnReconnect, once, runs hook and then holds nats.go's callback
// goroutine for hold. It returns once the hook has started; the reconnection
// has cleared the connection's last error.
func limitBehindAHook(t *testing.T, hold time.Duration, hook func(*mq.Client)) (*mq.Client, *mq.ConsumerHandle) {
	t.Helper()
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, MaxSubs: 1})
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("the server did not become ready")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	inHook, hookDone := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var c *mq.Client
	cfg := nq.Config{Addrs: []string{srv.ClientURL()}, Hooks: mq.Hooks{
		OnReconnect: func(context.Context, mq.ReconnectEvent) {
			once.Do(func() {
				defer close(hookDone)
				close(inHook)
				if hook != nil {
					hook(c)
				}
				time.Sleep(hold)
			})
		},
	}}
	b, err := nq.OpenBackend(t.Context(), cfg)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	c = mq.NewClient(b)
	first := consumerOn(t, c, "orders.one", "workers")
	if err := b.Conn().ForceReconnect(); err != nil {
		t.Fatalf("ForceReconnect: %v", err)
	}
	select {
	case <-inHook:
	case <-time.After(10 * time.Second):
		t.Fatal("no reconnection")
	}
	// nats.go's callback goroutine outlives the test until the hook returns.
	t.Cleanup(func() { <-hookDone })
	return c, first
}

// TestALateCountDoesNotRefuseTheNextConsumer holds that a refusal the last
// error answered is not counted against the next consumer. A consumer past
// the limit, opened while a reconnect hook holds nats.go's callback
// goroutine, is refused at once; the error handler's count of it comes when
// the hook ends, and a consumer opened in between, within the limit since the
// first closed, opens. It used to wait for that count, and one whose wait ran
// out left it to the next consumer, which was refused.
func TestALateCountDoesNotRefuseTheNextConsumer(t *testing.T) {
	c, first := limitBehindAHook(t, time.Second, nil)
	actx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	_, err := c.Consumer(actx, mq.ConsumerConfig{Topic: "orders.two", Subscription: "workers"})
	cancel()
	if mq.CodeOf(err) != mq.CodeResourceExhausted {
		t.Fatalf("a consumer past the limit = %v (code %v), want ResourceExhausted", err, mq.CodeOf(err))
	}
	if err := first.Close(); err != nil {
		t.Fatalf("closing the first consumer: %v", err)
	}
	h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders.two", Subscription: "workers"})
	if err != nil {
		t.Fatalf("a consumer within the limit, opened while the earlier refusal's count was late = %v (code %v)", err, mq.CodeOf(err))
	}
	_ = h.Close()
}

// TestAConsumerOpenedInsideTheReconnectHookIsAnsweredAtOnce holds that a
// consumer past the limit, opened from inside Hooks.OnReconnect, is refused
// without holding the hook: the reconnection cleared the connection's last
// error, so the refusal is new and certain. It used to wait for the error
// handler's count, which nats.go could only make once the hook returned, and
// held the callback goroutine for the whole FlushTimeout.
func TestAConsumerOpenedInsideTheReconnectHookIsAnsweredAtOnce(t *testing.T) {
	var took time.Duration
	var herr error
	answered := make(chan struct{})
	_, _ = limitBehindAHook(t, 0, func(c *mq.Client) {
		defer close(answered)
		start := time.Now()
		h, err := c.Consumer(context.Background(), mq.ConsumerConfig{Topic: "orders.two", Subscription: "workers"})
		took, herr = time.Since(start), err
		if err == nil {
			_ = h.Close()
		}
	})
	<-answered
	if mq.CodeOf(herr) != mq.CodeResourceExhausted || took > 2*time.Second {
		t.Fatalf("a consumer past the limit opened from inside the reconnect hook = %v (code %v) after %v, want ResourceExhausted at once",
			herr, mq.CodeOf(herr), took)
	}
}

// TestACancelledConsumerEndsWithItsContextsError holds that a consumer whose
// caller cancels while its open waits behind a reconnect hook fails with the
// cancellation, not with a refusal: it used to answer a retryable
// ResourceExhausted the caller had not met.
func TestACancelledConsumerEndsWithItsContextsError(t *testing.T) {
	c, _ := limitBehindAHook(t, 2*time.Second, nil)
	// The first refusal is answered from the last error; the second waits.
	if _, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders.two", Subscription: "workers"}); mq.CodeOf(err) != mq.CodeResourceExhausted {
		t.Fatalf("a consumer past the limit = %v (code %v), want ResourceExhausted", err, mq.CodeOf(err))
	}
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(300*time.Millisecond, cancel)
	_, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: "orders.two", Subscription: "workers"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("a consumer cancelled while its open waited behind the hook = %v (code %v), want context.Canceled", err, mq.CodeOf(err))
	}
}

// TestConcurrentOpensLeaveNoDebtThatHidesARefusal holds that two consumers
// opened at once, with one subscription free and a last error the
// reconnection has just cleared, leave nothing behind that hides a later
// refusal: a consumer then opened past the limit, which repeats the last
// error, is refused. Both opens could see the last error turn new for the one
// refusal and both recorded a debt for its count, and the debt left over
// swallowed the later refusal's count, so that consumer opened with a nil
// error on a subscription the server had refused.
func TestConcurrentOpensLeaveNoDebtThatHidesARefusal(t *testing.T) {
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, MaxSubs: 2})
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("the server did not become ready")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	b, err := nq.OpenBackend(t.Context(), nq.Config{Addrs: []string{srv.ClientURL()}})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	c := mq.NewClient(b)
	_ = consumerOn(t, c, "orders.one", "workers")
	open := func(topic string) (*mq.ConsumerHandle, error) {
		return c.Consumer(t.Context(), mq.ConsumerConfig{Topic: topic, Subscription: "workers"})
	}
	for trial := 1; trial <= 40; trial++ {
		reconnects := b.Reconnects()
		if err := b.Conn().ForceReconnect(); err != nil {
			t.Fatalf("ForceReconnect: %v", err)
		}
		for wait := time.Now().Add(5 * time.Second); b.Reconnects() == reconnects || !b.Conn().IsConnected(); time.Sleep(time.Millisecond) {
			if time.Now().After(wait) {
				t.Fatal("no reconnection")
			}
		}
		var wg sync.WaitGroup
		start := make(chan struct{})
		for _, topic := range []string{"orders.two", "orders.three"} {
			wg.Go(func() {
				<-start
				if h, err := open(topic); err == nil {
					_ = h.Close()
				}
			})
		}
		close(start)
		wg.Wait()
		// One within the limit, which a spare count may refuse once, and
		// one past it, which must be refused.
		within, err := open("orders.within")
		if mq.CodeOf(err) == mq.CodeResourceExhausted {
			within, err = open("orders.within")
		}
		if err != nil {
			t.Fatalf("trial %d: a consumer within the limit: %v", trial, err)
		}
		past, err := open("orders.past")
		_ = within.Close()
		if err == nil {
			_ = past.Close()
			t.Fatalf("trial %d: a consumer past the limit opened with a nil error after two consumers had opened at once", trial)
		}
		if mq.CodeOf(err) != mq.CodeResourceExhausted {
			t.Fatalf("trial %d: a consumer past the limit = %v (code %v), want ResourceExhausted", trial, err, mq.CodeOf(err))
		}
	}
}

// TestASubscriptionWithMoreTokensThanTheServerAllowsIsInvalidArgument holds
// that a consumer of a topic whose subject has more tokens than the server's
// max_sub_tokens fails to open with a definite CodeInvalidArgument that a
// retry cannot get past, and that one within the limit opens and receives.
// The server refuses such a subscription with a permissions violation that
// ends ", too many tokens" and names no queue, so the confirmation read it as
// another subscription's refusal, and the consumer opened with a nil error and
// received nothing.
func TestASubscriptionWithMoreTokensThanTheServerAllowsIsInvalidArgument(t *testing.T) {
	srv, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, MaxSubTokens: 3})
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("the server did not become ready")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	b, err := nq.OpenBackend(t.Context(), nq.Config{Addrs: []string{srv.ClientURL()}})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	c := mq.NewClient(b)
	for i := range 2 {
		h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders.eu.west.new", Subscription: "workers"})
		oe, ok := errors.AsType[*mq.OpError](err)
		if mq.CodeOf(err) != mq.CodeInvalidArgument || mq.IsRetryable(err) || mq.IsAmbiguous(err) ||
			!ok || oe.Operation != mq.OpOpen {
			if err == nil {
				_ = h.Close()
			}
			t.Fatalf("attempt %d at a consumer of four tokens on a server that allows three = %v (code %v, retryable %v), want a definite InvalidArgument on open",
				i+1, err, mq.CodeOf(err), mq.IsRetryable(err))
		}
	}
	within := consumerOn(t, c, "orders.eu.new", "workers")
	if err := c.Publish(t.Context(), "orders.eu.new", &mq.Message{Body: []byte("x")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	receiveOne(t, within, 5*time.Second)
}

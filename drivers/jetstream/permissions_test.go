package jetstream_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	sjs "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	nq "github.com/iqhive/iqmq/drivers/jetstream"
)

// deniedServer starts a JetStream server whose user "u" may publish anywhere
// but "perm.denied", which a stream under the prefix "perm" captures.
func deniedServer(t *testing.T) string { return denyingServer(t, "perm.denied") }

// denyingServer starts a JetStream server whose user "u" may publish anywhere
// but the subjects deny names, and whose user "admin" may publish anywhere.
func denyingServer(t *testing.T, deny ...string) string { return denyingServerIn(t, "", deny...) }

// denyingServerIn is denyingServer for a server whose JetStream domain is
// domain, or that has none when it is empty.
func denyingServerIn(t *testing.T, domain string, deny ...string) string {
	return permittingServer(t, domain, &server.Permissions{
		Publish: &server.SubjectPermission{Allow: []string{">"}, Deny: deny},
	})
}

// permittingServer starts a JetStream server whose JetStream domain is
// domain, or that has none when it is empty, whose user "u" has perms, and
// whose user "admin" may do anything.
func permittingServer(t *testing.T, domain string, perms *server.Permissions) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "iqmq-js-perm-*")
	if err != nil {
		t.Fatalf("store dir: %v", err)
	}
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		JetStream: true, StoreDir: dir, JetStreamDomain: domain,
		Users: []*server.User{
			{Username: "u", Password: "p", Permissions: perms},
			{Username: "admin", Password: "p"},
		},
	})
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(20 * time.Second) {
		t.Fatal("the server did not become ready")
	}
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
		_ = os.RemoveAll(dir)
	})
	return srv.ClientURL()
}

// TestAPublicationThePermissionsRefuseIsForbidden holds that a publication to
// a subject the bound stream captures but the user may not publish to is a
// definite CodeForbidden, reported when the server refuses it. The server
// discards it with an -ERR and sends no PubAck, and every path that waits for
// a PubAck used to wait out Config.PublishTimeout and report an ambiguous
// DeadlineExceeded: a message the server threw away reported as one the
// stream may hold, which a retry loop resends for ever.
func TestAPublicationThePermissionsRefuseIsForbidden(t *testing.T) {
	url := deniedServer(t)
	cfg := nq.Config{
		Addrs: []string{url}, Username: "u", Password: "p",
		Stream: "PERM", SubjectPrefix: "perm", ManageStream: true,
		PublishTimeout: 5 * time.Second,
	}
	open := func(t *testing.T) *nq.Backend {
		t.Helper()
		b, err := nq.OpenBackend(t.Context(), cfg)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		t.Cleanup(func() { _ = b.Close() })
		if err := mq.NewClient(b).Publish(t.Context(), "allowed", &mq.Message{Body: []byte("x")}); err != nil {
			t.Fatalf("a permitted publication: %v", err)
		}
		return b
	}
	forbidden := func(t *testing.T, what string, err error, took time.Duration) {
		t.Helper()
		var oe *mq.OpError
		if mq.CodeOf(err) != mq.CodeForbidden || mq.IsAmbiguous(err) || !errors.As(err, &oe) || oe.Operation != mq.OpPublish {
			t.Fatalf("%s to a subject the user may not publish to = %v (code %v, ambiguous %v) after %v, want a definite Forbidden on publish",
				what, err, mq.CodeOf(err), mq.IsAmbiguous(err), took.Round(time.Millisecond))
		}
		if took > 2500*time.Millisecond {
			t.Fatalf("%s the server refused took %v of the 5s PublishTimeout, want it ended by the refusal", what, took.Round(time.Millisecond))
		}
	}
	sinkOf := func(t *testing.T, b *nq.Backend) mq.Sink {
		t.Helper()
		s, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: "denied", Confirmation: mq.ConfirmDurable})
		if err != nil {
			t.Fatalf("OpenSink: %v", err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}

	t.Run("Publish", func(t *testing.T) {
		s := sinkOf(t, open(t))
		start := time.Now()
		err := s.Publish(t.Context(), &mq.Message{Body: []byte("x")}, nil)
		forbidden(t, "Publish", err, time.Since(start))
	})
	t.Run("PublishBatch", func(t *testing.T) {
		s := sinkOf(t, open(t))
		start := time.Now()
		err := s.(mq.BatchSink).PublishBatch(t.Context(), []*mq.Message{{Body: []byte("a")}, {Body: []byte("b")}}, nil)
		forbidden(t, "PublishBatch", err, time.Since(start))
	})
	t.Run("PublishAsync", func(t *testing.T) {
		s := sinkOf(t, open(t))
		start := time.Now()
		done := make(chan error, 1)
		if err := s.(mq.AsyncSink).PublishAsync(t.Context(), &mq.Message{Body: []byte("x")}, nil, func(err error) { done <- err }); err != nil {
			t.Fatalf("PublishAsync: %v", err)
		}
		select {
		case err := <-done:
			forbidden(t, "PublishAsync", err, time.Since(start))
		case <-time.After(10 * time.Second):
			t.Fatal("the asynchronous publication was never resolved")
		}
	})
	// The callback of a refused asynchronous publication publishes again to
	// the refused subject. It ran on nats.go's callback goroutine, where the
	// second refusal queued behind it, so that publication waited out the
	// whole PublishTimeout.
	t.Run("PublishAsyncCallbackPublishesAgain", func(t *testing.T) {
		s := sinkOf(t, open(t))
		type again struct {
			err  error
			took time.Duration
		}
		done := make(chan again, 1)
		if err := s.(mq.AsyncSink).PublishAsync(t.Context(), &mq.Message{Body: []byte("x")}, nil, func(error) {
			start := time.Now()
			err := s.Publish(context.Background(), &mq.Message{Body: []byte("again")}, nil)
			done <- again{err, time.Since(start)}
		}); err != nil {
			t.Fatalf("PublishAsync: %v", err)
		}
		select {
		case a := <-done:
			forbidden(t, "Publish from a refused publication's callback", a.err, a.took)
		case <-time.After(10 * time.Second):
			t.Fatal("the asynchronous publication was never resolved")
		}
	})
	// The driver does not hear the refusal when the caller replaced its
	// error handler on a borrowed connection, and the publication then waits
	// out PublishTimeout. The connection's last error still says why.
	t.Run("PublishUnheard", func(t *testing.T) {
		nc, err := natsgo.Connect(url, natsgo.UserInfo("u", "p"))
		if err != nil {
			t.Fatalf("dialling: %v", err)
		}
		t.Cleanup(nc.Close)
		unheard := cfg
		unheard.PublishTimeout = 300 * time.Millisecond
		b, err := nq.BackendWithClient(t.Context(), nc, driverkit.ClientBorrowed, unheard)
		if err != nil {
			t.Fatalf("BackendWithClient: %v", err)
		}
		t.Cleanup(func() { _ = b.Close() })
		nc.SetErrorHandler(func(*natsgo.Conn, *natsgo.Subscription, error) {})
		s := sinkOf(t, b)
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		start := time.Now()
		err = s.Publish(ctx, &mq.Message{Body: []byte("x")}, nil)
		forbidden(t, "Publish", err, time.Since(start))
	})
}

// dialHearing dials addr as the user "u", with an error handler that passes on
// what the connection reports. It runs after a driver's, so the driver has
// dealt with what comes out of the channel.
func dialHearing(t *testing.T, addr string) (*natsgo.Conn, <-chan error) {
	t.Helper()
	reported := make(chan error, 64)
	nc, err := natsgo.Connect(addr, natsgo.UserInfo("u", "p"), natsgo.ReconnectWait(10*time.Millisecond),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, err error) { reported <- err }))
	if err != nil {
		t.Fatalf("dialling: %v", err)
	}
	t.Cleanup(nc.Close)
	return nc, reported
}

// TestHealthHearsNoRefusalOfALookUp holds health to refusals the client cannot
// go on without. Every client on a connection hears a refusal, whoever caused
// it, and one of a request that looks a stream or a consumer up left them all
// Degraded until the next reconnection, while the call that asked had its
// answer and everything else worked. The subject tells such a request, behind
// any API prefix or domain. A refusal of a request about the client's own
// stream, of any other request and of a message still degrades.
func TestHealthHearsNoRefusalOfALookUp(t *testing.T) {
	for _, tc := range []struct {
		subject  string
		degrades bool
	}{
		{subject: "$JS.API.STREAM.NAMES"},
		{subject: "$JS.API.STREAM.INFO.OTHER"},
		{subject: "$JS.API.CONSUMER.INFO.WORK.workers"},
		{subject: "$JS.hub.API.STREAM.NAMES"},
		{subject: "imported.api.CONSUMER.INFO.OTHER.workers"},
		{subject: "imported.api.STREAM.INFO.WORK", degrades: true},
		{subject: "$JS.API.CONSUMER.CREATE.WORK.workers", degrades: true},
		{subject: "work.denied", degrades: true},
	} {
		t.Run(tc.subject, func(t *testing.T) {
			addr := denyingServer(t, tc.subject)
			admin, err := natsgo.Connect(addr, natsgo.UserInfo("admin", "p"))
			if err != nil {
				t.Fatalf("admin: %v", err)
			}
			t.Cleanup(admin.Close)
			jsc, err := sjs.New(admin)
			if err != nil {
				t.Fatalf("jetstream context: %v", err)
			}
			if _, err := jsc.CreateStream(t.Context(), sjs.StreamConfig{Name: "WORK", Subjects: []string{"work.>"}}); err != nil {
				t.Fatalf("creating the stream: %v", err)
			}
			nc, reported := dialHearing(t, addr)
			c, err := nq.OpenWithClient(t.Context(), nc, driverkit.ClientBorrowed, nq.Config{Stream: "WORK"})
			if err != nil {
				t.Fatalf("OpenWithClient: %v (code %v)", err, mq.CodeOf(err))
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

// TestARefusalOfTheTopicDoesNotFailAScheduledBatch holds that a scheduled
// PublishBatch is not answered by a refusal of its topic's subject. Its
// messages go to schedule subjects of their own, which the user may publish
// to, so the stream stores every one, while other publications to the topic
// are refused. The batch's wait was tracked under the topic's subject and any
// refusal answered a message, so in a test every one of 4,000 stored
// messages was reported a definite Forbidden, which a caller resends or gives
// up as lost.
func TestARefusalOfTheTopicDoesNotFailAScheduledBatch(t *testing.T) {
	url := deniedServer(t)
	b, err := nq.OpenBackend(t.Context(), nq.Config{
		Addrs: []string{url}, Username: "u", Password: "p",
		Stream: "PERM", SubjectPrefix: "perm", ManageStream: true,
		PublishTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	s, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: "denied", Confirmation: mq.ConfirmDurable})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Publish(t.Context(), &mq.Message{Body: []byte("x")}, &mq.PublishOptions{Delay: time.Hour}); err != nil {
		t.Fatalf("a scheduled publication to the topic = %v (code %v), want nil: its schedule subject is allowed", err, mq.CodeOf(err))
	}

	var stop atomic.Bool
	refusing := make(chan struct{})
	go func() {
		defer close(refusing)
		for !stop.Load() {
			_ = s.Publish(t.Context(), &mq.Message{Body: []byte("refused")}, nil)
		}
	}()
	defer func() { stop.Store(true); <-refusing }()

	accepted, refused := 0, 0
	var other []error
	for range 10 {
		ms := make([]*mq.Message, 200)
		for i := range ms {
			ms[i] = &mq.Message{Body: []byte("scheduled")}
		}
		err := s.(mq.BatchSink).PublishBatch(t.Context(), ms, &mq.PublishOptions{Delay: time.Hour})
		outcomes := make([]error, len(ms))
		var be *mq.BatchError
		switch {
		case err == nil:
		case errors.As(err, &be):
			outcomes = be.Errs
		default:
			for i := range outcomes {
				outcomes[i] = err
			}
		}
		for _, e := range outcomes {
			switch {
			case e == nil:
				accepted++
			case mq.CodeOf(e) == mq.CodeForbidden:
				refused++
			default:
				other = append(other, e)
			}
		}
	}
	if refused > 0 || len(other) > 0 {
		first := error(nil)
		if len(other) > 0 {
			first = other[0]
		}
		t.Fatalf("of 2,000 scheduled messages to an allowed schedule subject, %d were accepted, %d reported Forbidden and %d failed otherwise (the first: %v), while other publications to the topic were refused; want every one accepted",
			accepted, refused, len(other), first)
	}
}

// TestARefusalOfTheLocalAPIDoesNotEndARequestToAnotherDomain holds that a
// JetStream API request made under Config.Domain, on a server that does not
// own that domain, is not ended by the server's refusal of a request to its
// own API for a stream of the same name. That server does not map the
// request, so "$JS.API.<rest>" is its local API and not this request's
// subject: the driver read such a refusal, made for another request on the
// connection, as this one's, a definite Forbidden for a request nobody
// refused. A responder on the domain's API subjects that never answers
// stands in for a slow hub, so the request waits out its bound.
func TestARefusalOfTheLocalAPIDoesNotEndARequestToAnotherDomain(t *testing.T) {
	t.Parallel()
	url := denyingServerIn(t, "leaf", "$JS.API.STREAM.>")
	admin, err := natsgo.Connect(url, natsgo.UserInfo("admin", "p"))
	if err != nil {
		t.Fatalf("dialling as admin: %v", err)
	}
	t.Cleanup(admin.Close)
	arrived := make(chan struct{}, 8)
	if _, err := admin.Subscribe("$JS.hub.API.>", func(*natsgo.Msg) { arrived <- struct{}{} }); err != nil {
		t.Fatalf("the silent hub: %v", err)
	}
	if err := admin.Flush(); err != nil {
		t.Fatalf("the silent hub: %v", err)
	}
	nc, err := natsgo.Connect(url, natsgo.UserInfo("u", "p"))
	if err != nil {
		t.Fatalf("dialling: %v", err)
	}
	t.Cleanup(nc.Close)

	type opened struct {
		err  error
		took time.Duration
	}
	res := make(chan opened, 1)
	start := time.Now()
	go func() {
		b, err := nq.BackendWithClient(context.Background(), nc, driverkit.ClientBorrowed, nq.Config{
			Stream: "API", SubjectPrefix: "api", ManageStream: true, Domain: "hub", PublishTimeout: time.Second,
		})
		if err == nil {
			_ = b.Close()
		}
		res <- opened{err, time.Since(start)}
	}()
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("the request to the hub's API never arrived")
	}
	// Another request on the connection, to the server's own API for a
	// stream of the same name, which the server refuses.
	if _, err := nc.Request("$JS.API.STREAM.INFO.API", nil, 300*time.Millisecond); err == nil {
		t.Fatal("the server answered a request to its own stream API the user may not publish to")
	}
	o := <-res
	if mq.CodeOf(o.err) != mq.CodeDeadlineExceeded {
		t.Fatalf("Open under another domain while the server refused another request = %v (code %v) after %v, want the request's own DeadlineExceeded: the refusal was not its",
			o.err, mq.CodeOf(o.err), o.took.Round(time.Millisecond))
	}
}

// deniedDeadLetter opens a backend on deniedServer whose dead-letter topic is
// the one subject the user may not publish to.
func deniedDeadLetter(t *testing.T) *nq.Backend {
	t.Helper()
	b, err := nq.OpenBackend(t.Context(), nq.Config{
		Addrs: []string{deniedServer(t)}, Username: "u", Password: "p",
		Stream: "PERM", SubjectPrefix: "perm", ManageStream: true,
		DeadLetterTopic: "denied",
		PublishTimeout:  5 * time.Second,
		AckWait:         30 * time.Second,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// TestADeadLetterCopyThePermissionsRefuseIsForbidden holds that Reject, whose
// dead-letter copy the server refuses for permissions, is a definite
// CodeForbidden reported when the refusal arrives, and leaves the delivery
// settleable. The server discards the copy and sends no PubAck, and the copy
// waited out Config.PublishTimeout and was reported an ambiguous
// DeadlineExceeded, so the delivery could not be settled again until its
// lease ran out, and the same happened at every redelivery.
func TestADeadLetterCopyThePermissionsRefuseIsForbidden(t *testing.T) {
	c := mq.NewClient(deniedDeadLetter(t))
	cons := consumerOn(t, c, "orders", "workers")
	publish(t, c, "orders", &mq.Message{Body: []byte("x")})
	d := receiveOne(t, cons, 10*time.Second)

	start := time.Now()
	err := d.Reject()
	took := time.Since(start)
	if mq.CodeOf(err) != mq.CodeForbidden || mq.IsAmbiguous(err) || took > 2500*time.Millisecond {
		t.Fatalf("Reject whose dead-letter copy the server refused = %v (code %v, ambiguous %v) after %v of the 5s PublishTimeout, want a definite Forbidden when the refusal arrives",
			err, mq.CodeOf(err), mq.IsAmbiguous(err), took.Round(time.Millisecond))
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack after a Reject the server refused = %v (code %v), want the delivery still settleable", err, mq.CodeOf(err))
	}
}

// TestADeadLetterCopyWhoseConsumerListIsRefusedIsForbidden holds that Reject
// on a stream with interest retention, which lists the stream's consumers
// before its copy goes out, is a definite CodeForbidden when the server
// refuses the list for permissions, reported when the refusal arrives, and
// leaves the delivery settleable: nothing was sent.
func TestADeadLetterCopyWhoseConsumerListIsRefusedIsForbidden(t *testing.T) {
	url := denyingServer(t, "$JS.API.CONSUMER.LIST.>")
	admin, err := natsgo.Connect(url, natsgo.UserInfo("admin", "p"))
	if err != nil {
		t.Fatalf("admin: %v", err)
	}
	t.Cleanup(admin.Close)
	jsc, err := sjs.New(admin)
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	if _, err := jsc.CreateStream(t.Context(), sjs.StreamConfig{
		Name: "PERM", Subjects: []string{"perm.>"}, Retention: sjs.InterestPolicy,
	}); err != nil {
		t.Fatalf("creating the stream: %v", err)
	}
	b, err := nq.OpenBackend(t.Context(), nq.Config{
		Addrs: []string{url}, Username: "u", Password: "p",
		Stream: "PERM", SubjectPrefix: "perm", DeadLetterTopic: "dead",
		PublishTimeout: 5 * time.Second, AckWait: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	c := mq.NewClient(b)
	cons := consumerOn(t, c, "orders", "workers")
	publish(t, c, "orders", &mq.Message{Body: []byte("x")})
	d := receiveOne(t, cons, 10*time.Second)

	start := time.Now()
	err = d.Reject()
	took := time.Since(start)
	if mq.CodeOf(err) != mq.CodeForbidden || mq.IsAmbiguous(err) || took > 2500*time.Millisecond {
		t.Fatalf("Reject whose consumer list the server refused = %v (code %v, ambiguous %v) after %v of the 5s PublishTimeout, want a definite Forbidden when the refusal arrives",
			err, mq.CodeOf(err), mq.IsAmbiguous(err), took.Round(time.Millisecond))
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack after a Reject the server refused = %v (code %v), want the delivery still settleable", err, mq.CodeOf(err))
	}
}

// TestAnUndecodableMessageWhoseCopyIsRefusedDoesNotHoldUpTheSubscription holds
// that an undecodable message whose dead-letter copy the server refuses for
// permissions holds up the consume callback, and every message behind it, no
// longer than the refusal takes to arrive, and that health reports the
// refusal. The callback waited out Config.PublishTimeout for a PubAck the
// refusal had ruled out, at every redelivery of the message, and health then
// reported that wait's DeadlineExceeded.
func TestAnUndecodableMessageWhoseCopyIsRefusedDoesNotHoldUpTheSubscription(t *testing.T) {
	b := deniedDeadLetter(t)
	c := mq.NewClient(b)
	cons := consumerWith(t, c, mq.ConsumerConfig{
		Topic: "orders", Subscription: "workers", Prefetch: 2,
		Metadata: mq.MetadataPortableEnvelope,
	})
	publishPoison(t, c, "orders")
	start := time.Now()
	publishGood(t, c, "orders")
	d := receiveOne(t, cons, 15*time.Second)
	took := time.Since(start)
	_ = d.Ack()
	if took > 2500*time.Millisecond {
		t.Fatalf("the message behind an undecodable one whose dead-letter copy the server refused arrived after %v of the 5s PublishTimeout, want it held up only until the refusal arrived",
			took.Round(time.Millisecond))
	}
	if h := b.Health(); mq.CodeOf(h.Err) != mq.CodeForbidden {
		t.Fatalf("health after a refused dead-letter copy is %v %v (code %v), want the refusal (Forbidden)", h.State, h.Err, mq.CodeOf(h.Err))
	}
}

// TestAnAccountThatMayNotReadItsDurableHasTheDecodeErrorInHealth has a message
// that nobody can decode hold the window of an account that may not ask the
// server whether it is full. The consumer goes on without the answer, and
// health gives the decode error for as long as the message comes back. It gave
// the server's refusal instead, as a failure of the connection, which stood
// until the next reconnection although the message had gone.
func TestAnAccountThatMayNotReadItsDurableHasTheDecodeErrorInHealth(t *testing.T) {
	t.Parallel()
	url := denyingServer(t, "$JS.API.CONSUMER.INFO.>")
	admin, err := natsgo.Connect(url, natsgo.UserInfo("admin", "p"))
	if err != nil {
		t.Fatalf("admin: %v", err)
	}
	t.Cleanup(admin.Close)
	jsc, err := sjs.New(admin)
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	stream, err := jsc.CreateStream(t.Context(), sjs.StreamConfig{Name: "PERM", Subjects: []string{"perm.>"}})
	if err != nil {
		t.Fatalf("creating the stream: %v", err)
	}
	// The connection's own handler runs after the driver's.
	refused := make(chan error, 8)
	nc, err := natsgo.Connect(url, natsgo.UserInfo("u", "p"), natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, err error) {
		select {
		case refused <- err:
		default:
		}
	}))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	b, err := nq.BackendWithClient(t.Context(), nc, driverkit.ClientOwned, nq.Config{
		Stream: "PERM", SubjectPrefix: "perm", AckWait: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if _, err := b.OpenSource(t.Context(), mq.SourceConfig{
		Topic: "orders", Subscription: "workers", Prefetch: 1, Metadata: mq.MetadataPortableEnvelope,
	}); err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	if _, err := jsc.Publish(t.Context(), "perm.orders", []byte("not an envelope")); err != nil {
		t.Fatalf("publishing: %v", err)
	}
	select {
	case err := <-refused:
		if !strings.Contains(err.Error(), "$JS.API.CONSUMER.INFO.PERM.") {
			t.Fatalf("the server refused something else: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the driver did not ask for the state of its durable")
	}
	if h := b.Health(); h.State != mq.HealthDegraded || mq.CodeOf(h.Err) != mq.CodeCorruptMessage {
		t.Errorf("health is %v (%v) after the refusal, want Degraded with the decode error", h.State, h.Err)
	}
	if err := stream.Purge(t.Context()); err != nil {
		t.Fatalf("deleting the message: %v", err)
	}
	waitFor(t, 30*time.Second, func() bool { return b.Health().State == mq.HealthReady })
}

// TestAJetStreamAPIRequestThePermissionsRefuseIsForbidden holds that Open and
// OpenSource, whose JetStream API request the server refuses for permissions,
// fail with a definite CodeForbidden when the refusal arrives. The server
// discards the request and sends no reply, so each one waited out
// Config.PublishTimeout and failed with a retryable DeadlineExceeded, which a
// caller retried for ever at that cost per attempt. A refusal to create a
// durable still binds to the durable when it exists, as any failure to
// create one does.
func TestAJetStreamAPIRequestThePermissionsRefuseIsForbidden(t *testing.T) {
	cfg := nq.Config{
		Username: "u", Password: "p",
		Stream: "API", SubjectPrefix: "api", ManageStream: true,
		PublishTimeout: 5 * time.Second,
	}
	open := func(t *testing.T, url string, cfg nq.Config) (*nq.Backend, error) {
		t.Helper()
		cfg.Addrs = []string{url}
		b, err := nq.OpenBackend(t.Context(), cfg)
		if err == nil {
			t.Cleanup(func() { _ = b.Close() })
		}
		return b, err
	}
	forbidden := func(t *testing.T, what string, err error, took time.Duration) {
		t.Helper()
		if mq.CodeOf(err) != mq.CodeForbidden || mq.IsRetryable(err) || took > 2500*time.Millisecond {
			t.Fatalf("%s whose API request the server refused = %v (code %v, retryable %v) after %v of the 5s PublishTimeout, want a definite Forbidden when the refusal arrives",
				what, err, mq.CodeOf(err), mq.IsRetryable(err), took.Round(time.Millisecond))
		}
	}
	src := mq.SourceConfig{Topic: "orders", Subscription: "workers", Prefetch: 1}

	t.Run("Open", func(t *testing.T) {
		url := denyingServer(t, "$JS.API.STREAM.>")
		start := time.Now()
		_, err := open(t, url, cfg)
		forbidden(t, "Open", err, time.Since(start))
	})
	// Under Config.Domain the requests go to $JS.<domain>.API. subjects. The
	// server whose domain that is maps them to $JS.API. before it checks
	// permissions, so its refusal names the mapped subject; any other server,
	// a leaf node connected to that domain's hub say, refuses the subject the
	// client wrote. Only the second used to end the request.
	t.Run("Open under its server's domain", func(t *testing.T) {
		url := denyingServerIn(t, "hub", "$JS.API.STREAM.>")
		inDomain := cfg
		inDomain.Domain = "hub"
		start := time.Now()
		_, err := open(t, url, inDomain)
		forbidden(t, "Open under its server's domain", err, time.Since(start))
	})
	t.Run("Open under another server's domain", func(t *testing.T) {
		url := denyingServer(t, "$JS.hub.API.STREAM.>")
		inDomain := cfg
		inDomain.Domain = "hub"
		start := time.Now()
		_, err := open(t, url, inDomain)
		forbidden(t, "Open under another server's domain", err, time.Since(start))
	})
	t.Run("OpenSource", func(t *testing.T) {
		b, err := open(t, denyingServer(t, "$JS.API.CONSUMER.>"), cfg)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		start := time.Now()
		s, err := b.OpenSource(t.Context(), src)
		if err == nil {
			_ = s.Close()
		}
		forbidden(t, "OpenSource", err, time.Since(start))
	})
	t.Run("OpenSource of a durable it may not create", func(t *testing.T) {
		url := denyingServer(t, "$JS.API.CONSUMER.CREATE.>")
		admin := cfg
		admin.Username = "admin"
		a, err := open(t, url, admin)
		if err != nil {
			t.Fatalf("open as admin: %v", err)
		}
		s, err := a.OpenSource(t.Context(), src)
		if err != nil {
			t.Fatalf("creating the durable as admin: %v", err)
		}
		_ = s.Close()

		b, err := open(t, url, cfg)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		start := time.Now()
		s, err = b.OpenSource(t.Context(), src)
		took := time.Since(start)
		if err != nil || took > 2500*time.Millisecond {
			t.Fatalf("OpenSource of a durable that exists, whose creation the server refused = %v (code %v) after %v of the 5s PublishTimeout, want it bound to the durable when the refusal arrives",
				err, mq.CodeOf(err), took.Round(time.Millisecond))
		}
		_ = s.Close()
	})
	// The durable exists with other settings, so the create is refused
	// because it exists and the open has to read the durable to bind to it.
	// The lookup's refusal is the answer, not the create's Conflict.
	t.Run("OpenSource of a durable it may not read", func(t *testing.T) {
		url := denyingServer(t, "$JS.API.CONSUMER.INFO.>")
		admin := cfg
		admin.Username = "admin"
		a, err := open(t, url, admin)
		if err != nil {
			t.Fatalf("open as admin: %v", err)
		}
		other := src
		other.Prefetch = 2
		s, err := a.OpenSource(t.Context(), other)
		if err != nil {
			t.Fatalf("creating the durable as admin: %v", err)
		}
		_ = s.Close()

		b, err := open(t, url, cfg)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		start := time.Now()
		s, err = b.OpenSource(t.Context(), src)
		if err == nil {
			_ = s.Close()
		}
		forbidden(t, "OpenSource of a durable that exists", err, time.Since(start))
	})
}

// TestAConsumerWhosePullOrSubscriptionThePermissionsRefuseIsForbidden holds
// that a consumer whose first pull request, or whose subscription to the
// inbox the pulled messages come to, the server refuses for permissions fails
// to open with a definite CodeForbidden. The server refuses either with an
// -ERR and keeps the connection, and nats.go keeps it only as the
// connection's last error, so the consumer opened with a nil error and
// received nothing: every pull was refused, or the messages pulled went to a
// subscription the server never made.
func TestAConsumerWhosePullOrSubscriptionThePermissionsRefuseIsForbidden(t *testing.T) {
	for _, tc := range []struct {
		name, domain string
		perms        *server.Permissions
	}{
		{"pull", "", &server.Permissions{
			Publish: &server.SubjectPermission{Allow: []string{">"}, Deny: []string{"$JS.API.CONSUMER.MSG.NEXT.>"}},
		}},
		// The server whose domain the client names maps $JS.<domain>.API.
		// to $JS.API. before it checks permissions, so its refusal names
		// the mapped subject.
		{"pull under its server's domain", "hub", &server.Permissions{
			Publish: &server.SubjectPermission{Allow: []string{">"}, Deny: []string{"$JS.API.CONSUMER.MSG.NEXT.>"}},
		}},
		// The API requests' replies come to one subscription of two tokens
		// under the inbox prefix, and the consume inbox has one, so a
		// server that allows the first and refuses the second lets every
		// request through and the consumer receive nothing.
		{"subscription", "", &server.Permissions{
			Publish:   &server.SubjectPermission{Allow: []string{">"}},
			Subscribe: &server.SubjectPermission{Allow: []string{">"}, Deny: []string{"_INBOX.*"}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := nq.Open(t.Context(), nq.Config{
				Addrs: []string{permittingServer(t, tc.domain, tc.perms)}, Username: "u", Password: "p",
				Stream: "PULL", SubjectPrefix: "pull", ManageStream: true, Domain: tc.domain,
				PublishTimeout: 5 * time.Second,
			})
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			t.Cleanup(func() { _ = c.Close() })
			start := time.Now()
			h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers"})
			took := time.Since(start)
			if !failedOpen(err, mq.CodeForbidden, false) || took > 2500*time.Millisecond {
				if err == nil {
					_ = h.Close()
				}
				t.Fatalf("a consumer whose %s the server refused = %v (code %v, retryable %v) after %v, want a definite Forbidden on open",
					tc.name, err, mq.CodeOf(err), mq.IsRetryable(err), took.Round(time.Millisecond))
			}
		})
	}
}

// TestAConsumerTheServerWillNotSubscribeForItsLimitIsResourceExhausted holds
// that a consumer whose subscription the server refuses because the
// connection already holds as many as it allows fails to open with a
// retryable CodeResourceExhausted, at every attempt, on a connection the
// driver dialled and on one handed to it, and that one opened once a
// consumer has closed is not refused. The server refuses such a subscription
// with an -ERR and keeps the connection, and the consumer opened with a nil
// error and received nothing, while the messages it pulled went nowhere.
func TestAConsumerTheServerWillNotSubscribeForItsLimitIsResourceExhausted(t *testing.T) {
	for _, handedOver := range []bool{false, true} {
		name := "dialled"
		if handedOver {
			name = "handed over"
		}
		t.Run(name, func(t *testing.T) {
			// Open's API requests take one subscription, nats.go's reply
			// subscription, and the first consumer a second.
			srv, err := server.NewServer(&server.Options{
				Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
				JetStream: true, StoreDir: t.TempDir(), MaxSubs: 2,
			})
			if err != nil {
				t.Fatalf("server: %v", err)
			}
			go srv.Start()
			if !srv.ReadyForConnections(10 * time.Second) {
				t.Fatal("the server did not become ready")
			}
			t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
			cfg := nq.Config{
				Addrs: []string{srv.ClientURL()}, Stream: "LIMIT", SubjectPrefix: "limit",
				ManageStream: true, AckWait: 5 * time.Second,
			}
			c := dialledOrHandedOver(t, handedOver, cfg)

			first, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "one", Subscription: "first"})
			if err != nil {
				t.Fatalf("the consumer within the limit: %v", err)
			}
			for i := range 3 {
				h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "two", Subscription: "second"})
				if !failedOpen(err, mq.CodeResourceExhausted, true) {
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
				h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "two", Subscription: "second"})
				switch {
				case err == nil:
					second = h
					t.Cleanup(func() { _ = h.Close() })
				case attempt == 3 || mq.CodeOf(err) != mq.CodeResourceExhausted:
					t.Fatalf("a consumer opened once the connection was under its subscription limit = %v (code %v) at attempt %d",
						err, mq.CodeOf(err), attempt)
				}
			}
			publish(t, c, "two", &mq.Message{Body: []byte("x")})
			d := receiveOne(t, second, 10*time.Second)
			_ = d.Ack()
		})
	}
}

// TestAConsumerPastTheLimitIsRefusedWhileTheCallbacksAreBusy holds that a
// consumer whose subscription the server refuses for the connection's limit
// fails to open with a retryable CodeResourceExhausted while nats.go's
// callback goroutine is held by the connection's own error handler on a
// borrowed connection, or by Hooks.OnReconnect, and that one opened once the
// connection is under its limit opens at the first attempt. The driver counts
// these refusals in its error handler, which runs on that goroutine behind
// the slow call, and it gave the count one more round trip: the consumer
// opened with a nil error on an inbox the server never subscribed.
func TestAConsumerPastTheLimitIsRefusedWhileTheCallbacksAreBusy(t *testing.T) {
	t.Parallel()
	for _, handedOver := range []bool{true, false} {
		name := "behind the connection's own error handler"
		if !handedOver {
			name = "behind a reconnect hook"
		}
		t.Run(name, func(t *testing.T) {
			srv, err := server.NewServer(&server.Options{
				Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
				JetStream: true, StoreDir: t.TempDir(), MaxSubs: 2,
			})
			if err != nil {
				t.Fatalf("server: %v", err)
			}
			go srv.Start()
			if !srv.ReadyForConnections(10 * time.Second) {
				t.Fatal("the server did not become ready")
			}
			t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
			cfg := nq.Config{
				Addrs: []string{srv.ClientURL()}, Stream: "LIMIT", SubjectPrefix: "limit",
				ManageStream: true, AckWait: 5 * time.Second,
			}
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
			first, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "one", Subscription: "first"})
			if err != nil {
				t.Fatalf("the consumer within the limit: %v", err)
			}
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
				h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "two", Subscription: "second"})
				if !failedOpen(err, mq.CodeResourceExhausted, true) {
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
			second, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "two", Subscription: "second"})
			if err != nil {
				t.Fatalf("a consumer opened once the connection was under its subscription limit = %v (code %v)", err, mq.CodeOf(err))
			}
			t.Cleanup(func() { _ = second.Close() })
			publish(t, c, "two", &mq.Message{Body: []byte("x")})
			d := receiveOne(t, second, 10*time.Second)
			_ = d.Ack()
		})
	}
}

// limitBehindAHook dials a backend on a server that allows two subscriptions (the reply subscription and one),
// opens the consumer within that limit, and forces a reconnection whose
// Hooks.OnReconnect, once, runs hook and then holds nats.go's callback
// goroutine for hold. It returns once the hook has started; the reconnection
// has cleared the connection's last error.
func limitBehindAHook(t *testing.T, hold time.Duration, hook func(*mq.Client)) (*mq.Client, *mq.ConsumerHandle) {
	t.Helper()
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		JetStream: true, StoreDir: t.TempDir(), MaxSubs: 2,
	})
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
	cfg := nq.Config{Addrs: []string{srv.ClientURL()}, Stream: "LIMIT", SubjectPrefix: "limit", ManageStream: true, AckWait: 5 * time.Second, Hooks: mq.Hooks{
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
	first, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "one", Subscription: "first"})
	if err != nil {
		t.Fatalf("the consumer within the limit: %v", err)
	}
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
	// Serial: the refusal has 300ms to arrive.
	c, first := limitBehindAHook(t, time.Second, nil)
	actx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	_, err := c.Consumer(actx, mq.ConsumerConfig{Topic: "two", Subscription: "second"})
	cancel()
	if mq.CodeOf(err) != mq.CodeResourceExhausted {
		t.Fatalf("a consumer past the limit = %v (code %v), want ResourceExhausted", err, mq.CodeOf(err))
	}
	if err := first.Close(); err != nil {
		t.Fatalf("closing the first consumer: %v", err)
	}
	h, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "two", Subscription: "second"})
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
		h, err := c.Consumer(context.Background(), mq.ConsumerConfig{Topic: "two", Subscription: "second"})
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
	t.Parallel()
	c, _ := limitBehindAHook(t, 2*time.Second, nil)
	// The first refusal is answered from the last error; the second waits.
	if _, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "two", Subscription: "second"}); mq.CodeOf(err) != mq.CodeResourceExhausted {
		t.Fatalf("a consumer past the limit = %v (code %v), want ResourceExhausted", err, mq.CodeOf(err))
	}
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(300*time.Millisecond, cancel)
	_, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: "two", Subscription: "second"})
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
	t.Parallel()
	// The reply subscription, one consumer, and one free.
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		JetStream: true, StoreDir: t.TempDir(), MaxSubs: 3,
	})
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("the server did not become ready")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	b, err := nq.OpenBackend(t.Context(), nq.Config{
		Addrs: []string{srv.ClientURL()}, Stream: "LIMIT", SubjectPrefix: "limit", ManageStream: true, AckWait: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	c := mq.NewClient(b)
	held, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "one", Subscription: "held"})
	if err != nil {
		t.Fatalf("the consumer within the limit: %v", err)
	}
	t.Cleanup(func() { _ = held.Close() })
	open := func(topic string) (*mq.ConsumerHandle, error) {
		return c.Consumer(t.Context(), mq.ConsumerConfig{Topic: topic, Subscription: "s-" + topic})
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
		for _, topic := range []string{"two", "three"} {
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
		within, err := open("within")
		if mq.CodeOf(err) == mq.CodeResourceExhausted {
			within, err = open("within")
		}
		if err != nil {
			t.Fatalf("trial %d: a consumer within the limit: %v", trial, err)
		}
		past, err := open("past")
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

// failedOpen reports whether err is an open's failure with code, retryable
// as retryable says.
func failedOpen(err error, code mq.ErrorCode, retryable bool) bool {
	oe, ok := errors.AsType[*mq.OpError](err)
	return ok && oe.Operation == mq.OpOpen && mq.CodeOf(err) == code && mq.IsRetryable(err) == retryable
}

// dialledOrHandedOver opens a client on cfg, over a connection the driver
// dials or one the test dialled and lends it, closed on cleanup.
func dialledOrHandedOver(t *testing.T, handedOver bool, cfg nq.Config) *mq.Client {
	t.Helper()
	open := func() (*mq.Client, error) { return nq.Open(t.Context(), cfg) }
	if handedOver {
		nc, err := natsgo.Connect(cfg.Addrs[0])
		if err != nil {
			t.Fatalf("dialling: %v", err)
		}
		t.Cleanup(nc.Close)
		open = func() (*mq.Client, error) { return nq.OpenWithClient(t.Context(), nc, driverkit.ClientBorrowed, cfg) }
	}
	c, err := open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

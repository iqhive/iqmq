package jetstream_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	sjs "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	nq "github.com/iqhive/iqmq/drivers/jetstream"
)

// This file holds the driver's own dead-letter route, Reject and the copy of
// an undecodable message. deadletter_test.go holds the core's route over this
// driver.

// TestADeadLetterCopyCarriesOnlyItsOwnReason holds the copy's reason header to
// the Reject that made it. The copy keeps the original's headers, so a message
// read off one dead-letter topic and rejected again with no reason went on
// with the first hop's iqmq-dead-letter-reason, and the second destination
// read a diagnosis nobody had given it. The other two dead-letter headers were
// already the new hop's.
func TestADeadLetterCopyCarriesOnlyItsOwnReason(t *testing.T) {
	_, cfg := openBackendCfg(t, func(cfg *nq.Config) { cfg.DeadLetterTopic = "dead.first" })
	first, err := nq.Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = first.Close() })
	cfg.DeadLetterTopic = "dead.second"
	second, err := nq.Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = second.Close() })
	topic := newTopic("hops")
	cons := consumerOn(t, first, topic, "workers")
	firstDead := consumerWith(t, second, mq.ConsumerConfig{Topic: "dead.first", Subscription: "triage", Start: mq.StartEarliest()})
	secondDead := consumerWith(t, second, mq.ConsumerConfig{Topic: "dead.second", Subscription: "audit", Start: mq.StartEarliest()})
	publish(t, first, topic, &mq.Message{Body: []byte("poison")})

	d := receiveOne(t, cons, 10*time.Second)
	if err := d.Nack(mq.NackDeadLetter(), mq.NackReason("unparsable")); err != nil {
		t.Fatalf("the first Reject: %v", err)
	}
	copied := receiveOne(t, firstDead, 10*time.Second)
	if got := headerOf(copied, nq.HeaderDeadLetterReason); got != "unparsable" {
		t.Fatalf("the first copy carries reason %q, want unparsable", got)
	}
	if err := copied.Reject(); err != nil {
		t.Fatalf("the second Reject: %v", err)
	}
	again := receiveOne(t, secondDead, 10*time.Second)
	if got, ok := again.Headers.Get(nq.HeaderDeadLetterReason); ok {
		t.Errorf("a copy rejected with no reason carries the earlier hop's reason %q", got)
	}
	if from := headerOf(again, nq.HeaderDeadLetterFrom); from != cfg.SubjectPrefix+".dead.first" {
		t.Errorf("the second copy names %q as where it came from, want %q", from, cfg.SubjectPrefix+".dead.first")
	}
	if string(again.Body) != "poison" {
		t.Errorf("the second copy carries %q, want the original payload", again.Body)
	}
	_ = again.Ack()
}

// TestADeadLetterCopyOnAnInterestStreamWaitsForItsConsumer holds both
// dead-letter routes where the copy lands on a stream with interest retention,
// the bound one or another. The server stores a message there only when a
// consumer filters its subject, and acknowledges it either way, so with no
// consumer of the dead-letter topic yet the copy was acknowledged and never
// stored, the original was terminated, and the message was in neither place. A
// Reject now fails with a definite NotFound and settles nothing, an
// undecodable message stays in the stream, and both are copied once a consumer
// of the dead-letter topic exists.
func TestADeadLetterCopyOnAnInterestStreamWaitsForItsConsumer(t *testing.T) {
	t.Parallel()
	const ackWait = 2 * time.Second
	for _, tc := range []struct {
		name    string
		reject  bool
		another bool
	}{
		{"Reject", true, false},
		{"an undecodable message", false, false},
		{"Reject to another stream", true, true},
		{"an undecodable message to another stream", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var prefix string
			stream := provisionStream(t, func(sc *sjs.StreamConfig) {
				prefix = strings.ToLower(sc.Name)
				if tc.another {
					sc.Subjects = []string{prefix + ".work.>"}
					return
				}
				sc.Retention = sjs.InterestPolicy
			})
			onStream := func(cfg *nq.Config) {
				cfg.SubjectPrefix = prefix
				cfg.DeadLetterTopic = "dead"
				cfg.AckWait = ackWait
			}
			deadStream := stream
			if tc.another {
				deadStream = provisionStream(t, func(sc *sjs.StreamConfig) {
					sc.Subjects = []string{prefix + ".dead"}
					sc.Retention = sjs.InterestPolicy
				})
			}
			c := openOnStream(t, stream, onStream)
			if note := c.Capabilities().Support(mq.FeatureDeadLetter).Note; !strings.Contains(note, "interest retention") {
				t.Errorf("the dead-letter claim does not say that a copy needs a consumer: %q", note)
			}
			topic := newTopic("work")
			cfg := mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest()}
			if !tc.reject {
				cfg.Metadata = mq.MetadataPortableEnvelope
			}
			cons := consumerWith(t, c, cfg)
			publishPoison(t, c, topic)
			var again mq.Delivery
			if tc.reject {
				d := receiveOne(t, cons, 10*time.Second)
				err := d.Reject()
				if mq.CodeOf(err) != mq.CodeNotFound || mq.IsAmbiguous(err) || mq.IsRetryable(err) {
					t.Fatalf("Reject with no consumer of the dead-letter topic = %v (code %v, ambiguous %v), want a definite NotFound",
						err, mq.CodeOf(err), mq.IsAmbiguous(err))
				}
				if d.Settled() {
					t.Fatal("a Reject whose copy could not be stored settled the delivery")
				}
				// The original was not terminated, so it comes back.
				var ok bool
				if again, ok = tryReceive(t, cons, 2*ackWait); !ok {
					t.Fatal("the rejected original did not come back: it was terminated with no copy stored")
				}
			} else {
				// Every delivery of it until then finds no consumer.
				time.Sleep(ackWait)
			}
			dlq := consumerWith(t, openOnStream(t, deadStream, onStream),
				mq.ConsumerConfig{Topic: "dead", Subscription: "audit", Start: mq.StartEarliest()})
			if tc.reject {
				if err := again.Reject(); err != nil {
					t.Fatalf("Reject with a consumer of the dead-letter topic: %v (code %v)", err, mq.CodeOf(err))
				}
			}
			copied, ok := tryReceive(t, dlq, 3*ackWait)
			if !ok {
				t.Fatal("the message is in neither place: no copy reached the dead-letter consumer")
			}
			if string(copied.Body) != "not an envelope" {
				t.Errorf("the dead-letter copy carries %q, want the original payload", copied.Body)
			}
			_ = copied.Ack()
		})
	}
}

// relayAPI puts the JetStream API requests subjects name under a prefix of
// their own, as an account that imports them from another does, and returns the
// prefix. A request answer reports true for never reaches the server.
func relayAPI(t *testing.T, subjects []string, answer func(*natsgo.Msg) bool) string {
	t.Helper()
	prefix := strings.ToLower(streamName(t)) + ".API"
	relayAPITo(t, prefix, subjects, answer)
	return prefix
}

// relayAPITo is relayAPI under a prefix the caller has.
func relayAPITo(t *testing.T, prefix string, subjects []string, answer func(*natsgo.Msg) bool) {
	t.Helper()
	nc := natsConn(t)
	for _, subject := range subjects {
		if _, err := nc.Subscribe(prefix+"."+subject, func(m *natsgo.Msg) {
			if answer == nil || !answer(m) {
				_ = nc.PublishRequest("$JS.API"+strings.TrimPrefix(m.Subject, prefix), m.Reply, m.Data)
			}
		}); err != nil {
			t.Fatalf("relaying %s: %v", subject, err)
		}
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// TestAnAccountThatMayNotLookStreamsUpStillDeadLetters holds Reject to working
// as it did for an account that may not ask which stream captures the
// dead-letter subject, one the server refuses or one whose imports leave the
// request out. Such an account goes without the check for a consumer, and its
// health stays Ready: a refusal the driver goes on without is not a failure.
func TestAnAccountThatMayNotLookStreamsUpStillDeadLetters(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  func(t *testing.T) nq.Config
	}{
		{"the server refuses the request", func(t *testing.T) nq.Config {
			return nq.Config{Addrs: []string{denyingServer(t, "$JS.API.STREAM.NAMES")}, Username: "u", Password: "p"}
		}},
		{"nothing answers the request", func(t *testing.T) nq.Config {
			return nq.Config{Addrs: []string{sharedAddr}, APIPrefix: relayAPI(t, []string{"STREAM.INFO.*", "CONSUMER.>"}, nil)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg(t)
			cfg.Stream = streamName(t)
			cfg.SubjectPrefix = strings.ToLower(cfg.Stream)
			cfg.DeadLetterTopic = "dead"
			cfg.PublishTimeout, cfg.AckWait = 5*time.Second, 30*time.Second
			admin, err := natsgo.Connect(cfg.Addrs[0], natsgo.UserInfo("admin", "p"))
			if err != nil {
				t.Fatalf("admin: %v", err)
			}
			t.Cleanup(admin.Close)
			jsc, err := sjs.New(admin)
			if err != nil {
				t.Fatalf("jetstream context: %v", err)
			}
			if _, err := jsc.CreateStream(t.Context(), sjs.StreamConfig{Name: cfg.Stream, Subjects: []string{cfg.SubjectPrefix + ".work"}}); err != nil {
				t.Fatalf("creating the stream: %v", err)
			}
			dead, err := jsc.CreateStream(t.Context(), sjs.StreamConfig{Name: cfg.Stream + "_DEAD", Subjects: []string{cfg.SubjectPrefix + ".dead"}})
			if err != nil {
				t.Fatalf("creating the dead-letter stream: %v", err)
			}

			c, err := nq.Open(t.Context(), cfg)
			if err != nil {
				t.Fatalf("Open: %v (code %v)", err, mq.CodeOf(err))
			}
			t.Cleanup(func() { _ = c.Close() })
			cons := consumerOn(t, c, "work", "workers")
			// The first copy hears the refusal, and the second goes by it.
			for range 2 {
				publish(t, c, "work", &mq.Message{Body: []byte("poison")})
				d := receiveOne(t, cons, 10*time.Second)
				if err := d.Reject(); err != nil {
					t.Fatalf("Reject: %v (code %v)", err, mq.CodeOf(err))
				}
			}
			info, err := dead.Info(t.Context())
			if err != nil {
				t.Fatalf("dead-letter stream: %v", err)
			}
			if info.State.Msgs != 2 {
				t.Errorf("the dead-letter stream holds %d messages after two Rejects, want both copies", info.State.Msgs)
			}
			if h := c.Health(); h.State != mq.HealthReady {
				t.Errorf("health is %v (%v) after two dead letters that worked, want ready", h.State, h.Err)
			}
		})
	}
}

// TestAnAccountThatMayNotLookStreamsUpHearsThatItsOwnHasNoConsumer holds the
// refusal of a copy to its own reason. The bound stream lists no consumer of
// the dead-letter subject, so the driver asks whether another stream has the
// subject now, and an account that may not ask was told that its request is
// forbidden, which is not what an operator has to put right. Its health stays
// Ready, as it does wherever the driver goes on without that answer.
func TestAnAccountThatMayNotLookStreamsUpHearsThatItsOwnHasNoConsumer(t *testing.T) {
	addr := denyingServer(t, "$JS.API.STREAM.NAMES")
	admin, err := natsgo.Connect(addr, natsgo.UserInfo("admin", "p"))
	if err != nil {
		t.Fatalf("admin: %v", err)
	}
	t.Cleanup(admin.Close)
	jsc, err := sjs.New(admin)
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	b := &deadLetterBench{t: t, js: jsc, work: streamName(t)}
	b.prefix = strings.ToLower(b.work)
	b.subject = b.prefix + ".dead"
	if _, err := jsc.CreateStream(t.Context(), sjs.StreamConfig{
		Name: b.work, Subjects: []string{b.prefix + ".>"}, Retention: sjs.InterestPolicy,
	}); err != nil {
		t.Fatalf("creating the stream: %v", err)
	}
	b.open(t.Context(), func(cfg *nq.Config) {
		cfg.Addrs, cfg.Username, cfg.Password = []string{addr}, "u", "p"
	})
	// The first copy hears the refusal, and the second goes by it.
	for range 2 {
		d := b.poison()
		b.wantHeld(&d, d.Reject())
		if err := d.Ack(); err != nil {
			t.Fatalf("Ack after the Reject that failed: %v", err)
		}
	}
	if h := b.client.Health(); h.State != mq.HealthReady {
		t.Errorf("health is %v (%v), want ready", h.State, h.Err)
	}
}

// TestARefusedLookUpIsNotMadeAgainUntilAReconnection counts what the server
// refuses an account that may not look the dead-letter stream up. The driver
// goes on without the answer, and it asked again before every copy, so each
// Reject cost a line in the server's log and a call of the connection's error
// handler. An operator can have allowed the request by the time a connection
// comes back, so the first copy after that asks.
func TestARefusedLookUpIsNotMadeAgainUntilAReconnection(t *testing.T) {
	for _, request := range []string{"$JS.API.STREAM.NAMES", "$JS.API.STREAM.INFO.DEAD"} {
		t.Run(request, func(t *testing.T) {
			addr := denyingServer(t, request, "last")
			admin, err := natsgo.Connect(addr, natsgo.UserInfo("admin", "p"))
			if err != nil {
				t.Fatalf("admin: %v", err)
			}
			t.Cleanup(admin.Close)
			jsc, err := sjs.New(admin)
			if err != nil {
				t.Fatalf("jetstream context: %v", err)
			}
			for name, subject := range map[string]string{"WORK": "work", "DEAD": "dead"} {
				if _, err := jsc.CreateStream(t.Context(), sjs.StreamConfig{Name: name, Subjects: []string{subject}}); err != nil {
					t.Fatalf("creating the stream: %v", err)
				}
			}
			nc, reported := dialHearing(t, addr)
			c, err := nq.OpenWithClient(t.Context(), nc, driverkit.ClientBorrowed,
				nq.Config{Stream: "WORK", DeadLetterTopic: "dead", AckWait: 30 * time.Second})
			if err != nil {
				t.Fatalf("OpenWithClient: %v (code %v)", err, mq.CodeOf(err))
			}
			t.Cleanup(func() { _ = c.Close() })
			cons := consumerOn(t, c, "work", "workers")
			// refusalsOf rejects n messages and counts the refusals the
			// connection reports up to that of a last message.
			refusalsOf := func(n int) int {
				t.Helper()
				for range n {
					publish(t, c, "work", &mq.Message{Body: []byte("poison")})
					d := receiveOne(t, cons, 10*time.Second)
					if err := d.Reject(); err != nil {
						t.Fatalf("Reject: %v (code %v)", err, mq.CodeOf(err))
					}
				}
				if err := nc.Publish("last", nil); err != nil {
					t.Fatalf("publishing: %v", err)
				}
				for seen := 0; ; seen++ {
					select {
					case err := <-reported:
						if strings.HasSuffix(err.Error(), `Publish to "last"`) {
							return seen
						}
						if !strings.HasSuffix(err.Error(), "Publish to "+strconv.Quote(request)) {
							t.Fatalf("the connection reports %v, want a refusal of %s", err, request)
						}
					case <-time.After(10 * time.Second):
						t.Fatal("the server has not refused the last message within 10s")
					}
				}
			}
			if n := refusalsOf(3); n != 1 {
				t.Errorf("the server refused %s %d times for three Rejects, want once", request, n)
			}
			before := nc.Stats().Reconnects
			if err := nc.ForceReconnect(); err != nil {
				t.Fatalf("ForceReconnect: %v", err)
			}
			waitFor(t, 10*time.Second, func() bool { return nc.Stats().Reconnects > before })
			if n := refusalsOf(3); n != 1 {
				t.Errorf("the server refused %s %d times for three Rejects after a reconnection, want once", request, n)
			}
		})
	}
}

// TestOpenDoesNotAskWhichStreamTakesDeadLetters holds Open to what it needs,
// the bound stream, and the first dead-letter copy to a bound of its own on
// the question which stream that copy lands in. The server that answers it, a
// cluster's leader, can have gone, and then nobody answers. An Open that asked
// would wait for as long as its context lets it, and then fail for something it
// can do without. A Reject whose question is not answered fails with most of
// its time left and settles nothing, and the next one asks again.
func TestOpenDoesNotAskWhichStreamTakesDeadLetters(t *testing.T) {
	t.Parallel()
	for _, unanswered := range []string{"STREAM.NAMES", "STREAM.INFO"} {
		t.Run(unanswered, func(t *testing.T) {
			t.Parallel()
			b := provisionDeadLetterBench(t)
			dead := b.stream(sjs.InterestPolicy, true)
			var silent atomic.Bool
			var asked atomic.Int64
			silent.Store(true)
			api := relayAPI(t, []string{">"}, func(m *natsgo.Msg) bool {
				if !strings.Contains(m.Subject, "."+unanswered) || strings.HasSuffix(m.Subject, "."+b.work) {
					return false
				}
				asked.Add(1)
				return silent.Load()
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			b.open(ctx, func(cfg *nq.Config) { cfg.APIPrefix, cfg.AckWait = api, 30*time.Second })
			if n := asked.Load(); n != 0 {
				t.Errorf("Open asked %d times which stream takes dead letters, want none", n)
			}
			d := b.poison()
			start := time.Now()
			err := d.Reject()
			if took := time.Since(start); mq.CodeOf(err) != mq.CodeDeadlineExceeded || mq.IsAmbiguous(err) || d.Settled() || took > nq.DefaultPublishTimeout/2 {
				t.Fatalf("Reject while nothing answers = %v after %v (ambiguous %v, settled %v), want a definite DeadlineExceeded well before the %v PublishTimeout that settles nothing",
					err, took.Round(time.Millisecond), mq.IsAmbiguous(err), d.Settled(), nq.DefaultPublishTimeout)
			}
			silent.Store(false)
			if err := d.Reject(); err != nil {
				t.Fatalf("Reject once the look-up is answered: %v (code %v)", err, mq.CodeOf(err))
			}
			if got := b.taken(dead); got != 1 {
				t.Errorf("the dead-letter stream took %d copies, want 1", got)
			}
		})
	}
}

// TestADeadLetterCopyIsNotSentWhileTheServerCannotSayWhereItLands holds
// Reject to the check for a consumer when the server answers that it cannot say
// for the moment, as a cluster without a leader and a stream whose servers are
// all away do. Reject fails with a retryable Unavailable and settles nothing
// until it has the answer. Both answers used to be Unknown and not retryable,
// which is what a refusal for good is.
func TestADeadLetterCopyIsNotSentWhileTheServerCannotSayWhereItLands(t *testing.T) {
	t.Parallel()
	for name, answer := range map[string]string{
		"no leader":      `{"error":{"code":503,"err_code":10008,"description":"JetStream system temporarily unavailable"}}`,
		"offline stream": `{"error":{"code":500,"err_code":10118,"description":"stream is offline"}}`,
	} {
		for _, request := range []string{"STREAM.NAMES", "STREAM.INFO", "CONSUMER.LIST"} {
			t.Run(name+" "+request, func(t *testing.T) {
				t.Parallel()
				var unavailable atomic.Bool
				api := relayAPI(t, []string{">"}, func(m *natsgo.Msg) bool {
					return unavailable.Load() && strings.Contains(m.Subject, "."+request) && m.Respond([]byte(answer)) == nil
				})
				b := provisionDeadLetterBench(t)
				b.stream(sjs.InterestPolicy, false)
				b.open(t.Context(), func(cfg *nq.Config) { cfg.APIPrefix = api })
				unavailable.Store(true)
				d := b.poison()
				if err := d.Reject(); mq.CodeOf(err) != mq.CodeUnavailable || !mq.IsRetryable(err) || mq.IsAmbiguous(err) || d.Settled() {
					t.Fatalf("Reject while the dead-letter stream cannot be looked up = %v (code %v, retryable %v, ambiguous %v, settled %v), want a definite, retryable Unavailable that settles nothing",
						err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err), d.Settled())
				}
				unavailable.Store(false)
				b.wantHeld(&d, d.Reject())
				if err := d.Ack(); err != nil {
					t.Errorf("Ack after the Rejects that failed: %v", err)
				}
			})
		}
	}
}

// noStreams is the server's answer when no stream captures a subject, and
// notFound when it has no stream of a name.
const (
	noStreams = `{"type":"io.nats.jetstream.api.v1.stream_names_response","total":0,"offset":0,"limit":1024,"streams":null}`
	notFound  = `{"error":{"code":404,"err_code":10059,"description":"stream not found"}}`
)

// deadLetterBench is a client whose dead-letter subject its own stream does
// not capture, and the streams a test puts there while the client is open.
type deadLetterBench struct {
	t       *testing.T
	js      sjs.JetStream
	work    string // the bound stream
	prefix  string
	subject string // the dead-letter subject
	client  *mq.Client
	cons    *mq.ConsumerHandle
}

// provisionDeadLetterBench makes the bound stream, and opens nothing yet.
func provisionDeadLetterBench(t *testing.T, mutate ...func(*sjs.StreamConfig)) *deadLetterBench {
	t.Helper()
	jsc, err := sjs.New(natsConn(t))
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	b := &deadLetterBench{t: t, js: jsc}
	b.work = provisionStream(t, func(sc *sjs.StreamConfig) {
		b.prefix = strings.ToLower(sc.Name)
		b.subject = b.prefix + ".dead"
		sc.Subjects = []string{b.prefix + ".work"}
		for _, m := range mutate {
			m(sc)
		}
	})
	return b
}

// config is what the client is opened with.
func (b *deadLetterBench) config(mutate ...func(*nq.Config)) nq.Config {
	cfg := nq.Config{Addrs: []string{sharedAddr}, Stream: b.work, SubjectPrefix: b.prefix, DeadLetterTopic: "dead", AckWait: 30 * time.Second}
	for _, m := range mutate {
		m(&cfg)
	}
	return cfg
}

// open opens the client under ctx, and its consumer.
func (b *deadLetterBench) open(ctx context.Context, mutate ...func(*nq.Config)) {
	b.t.Helper()
	c, err := nq.Open(ctx, b.config(mutate...))
	if err != nil {
		b.t.Fatalf("Open: %v (code %v)", err, mq.CodeOf(err))
	}
	b.t.Cleanup(func() { _ = c.Close() })
	b.client, b.cons = c, consumerOn(b.t, c, "work", "workers")
}

// openWithout opens a backend that gets answers to a JetStream API request, one
// after the other and the last from there on, where an empty one is no answer at
// all. It hears that no stream captures a subject when unknown is set. asked
// gets a value once a request has been left with the last answer.
func (b *deadLetterBench) openWithout(request string, unknown bool, answers ...string) (backend *nq.Backend, asked <-chan struct{}) {
	b.t.Helper()
	made := make(chan struct{}, 1)
	api := relayAPI(b.t, []string{">"}, func(m *natsgo.Msg) bool {
		switch {
		case strings.HasSuffix(m.Subject, ".STREAM.NAMES"):
			return unknown && m.Respond([]byte(noStreams)) == nil
		case strings.HasSuffix(m.Subject, "."+request):
			if answer := answers[0]; len(answers) > 1 {
				answers = answers[1:]
				return m.Respond([]byte(answer)) == nil
			}
			select {
			case made <- struct{}{}:
			default:
			}
			return answers[0] == "" || m.Respond([]byte(answers[0])) == nil
		default:
			return false
		}
	})
	backend, err := nq.OpenBackend(b.t.Context(), b.config(func(cfg *nq.Config) { cfg.APIPrefix = api }))
	if err != nil {
		b.t.Fatalf("OpenBackend: %v (code %v)", err, mq.CodeOf(err))
	}
	b.t.Cleanup(func() { _ = backend.Close() })
	return backend, made
}

// stream makes a stream that takes the dead-letter subject, with a consumer of
// it when heard is set.
func (b *deadLetterBench) stream(retention sjs.RetentionPolicy, heard bool) string {
	b.t.Helper()
	name := provisionStream(b.t, func(sc *sjs.StreamConfig) {
		sc.Subjects, sc.Retention = []string{b.subject}, retention
	})
	if heard {
		b.hear(name)
	}
	return name
}

// hear makes a consumer of the dead-letter subject on a stream.
func (b *deadLetterBench) hear(stream string) {
	b.t.Helper()
	if err := b.addReader(stream); err != nil {
		b.t.Fatalf("a consumer of the dead-letter subject: %v", err)
	}
}

// addReader is hear for a goroutine that is not the test's.
func (b *deadLetterBench) addReader(stream string) error {
	_, err := b.js.CreateConsumer(b.t.Context(), stream, sjs.ConsumerConfig{
		Durable: "audit", FilterSubject: b.subject, AckPolicy: sjs.AckExplicitPolicy,
	})
	return err
}

// cede takes the dead-letter subject from a stream, which stays up with its
// messages and its consumers, as an operator does who moves the subject to a
// new stream and reads the old one out.
func (b *deadLetterBench) cede(stream string) {
	b.t.Helper()
	s, err := b.js.Stream(b.t.Context(), stream)
	if err != nil {
		b.t.Fatalf("%s: %v", stream, err)
	}
	cfg := s.CachedInfo().Config
	cfg.Subjects = slices.DeleteFunc(cfg.Subjects, func(subject string) bool { return subject == b.subject })
	cfg.Subjects = append(cfg.Subjects, b.prefix+".was-dead")
	if _, err := b.js.UpdateStream(b.t.Context(), cfg); err != nil {
		b.t.Fatalf("taking the dead-letter subject from %s: %v", stream, err)
	}
}

// drop deletes a stream.
func (b *deadLetterBench) drop(stream string) {
	b.t.Helper()
	if err := b.js.DeleteStream(b.t.Context(), stream); err != nil {
		b.t.Fatalf("deleting %s: %v", stream, err)
	}
}

// poison publishes a message and returns its delivery.
func (b *deadLetterBench) poison() mq.Delivery {
	b.t.Helper()
	publish(b.t, b.client, "work", &mq.Message{Body: []byte("poison")})
	return receiveOne(b.t, b.cons, 10*time.Second)
}

// taken is how many messages a stream has stored, those consumed since too.
func (b *deadLetterBench) taken(stream string) uint64 {
	b.t.Helper()
	s, err := b.js.Stream(b.t.Context(), stream)
	if err != nil {
		b.t.Fatalf("%s: %v", stream, err)
	}
	return s.CachedInfo().State.LastSeq
}

// holds is how many messages a stream has now. The server counts one it
// acknowledged and did not store in the stream's last sequence, and so in
// taken, and not here.
func (b *deadLetterBench) holds(stream string) uint64 {
	b.t.Helper()
	s, err := b.js.Stream(b.t.Context(), stream)
	if err != nil {
		b.t.Fatalf("%s: %v", stream, err)
	}
	return s.CachedInfo().State.Msgs
}

// wantHeld fails the test unless err is the refusal of a copy nobody would
// hear, and the delivery is still the caller's to settle.
func (b *deadLetterBench) wantHeld(d *mq.Delivery, err error) {
	b.t.Helper()
	if mq.CodeOf(err) != mq.CodeNotFound || mq.IsAmbiguous(err) || d.Settled() || !strings.Contains(fmt.Sprint(err), "no consumer that filters it") {
		b.t.Fatalf("Reject onto an interest stream with no consumer = %v (ambiguous %v, settled %v), want the definite NotFound for that and nothing settled",
			err, mq.IsAmbiguous(err), d.Settled())
	}
}

// wantNoStream fails the test unless err is the failure of a copy no stream
// takes, and the delivery is still the caller's to settle.
func (b *deadLetterBench) wantNoStream(d *mq.Delivery, err error) {
	b.t.Helper()
	if !errors.Is(err, sjs.ErrNoStreamResponse) || d.Settled() {
		b.t.Fatalf("Reject with no stream to take the copy = %v (settled %v), want ErrNoStreamResponse and nothing settled", err, d.Settled())
	}
}

// wantTaken fails the test unless a Reject worked and its copy is on stream.
func (b *deadLetterBench) wantTaken(stream string, copies uint64, err error) {
	b.t.Helper()
	if err != nil {
		b.t.Fatalf("Reject: %v (code %v), want the copy on %s", err, mq.CodeOf(err), stream)
	}
	if got := b.taken(stream); got != copies {
		b.t.Fatalf("%s took %d copies, want %d", stream, got, copies)
	}
}

// TestADeadLetterCopyIsHeldToTheStreamThatTakesItNow holds the check before a
// copy to the stream that captures the dead-letter subject at that moment,
// whatever the client found before. With an answer kept for the client's life
// every copy is refused once the stream it names has been deleted and another
// has the subject. And a client that found no stream lost its copies once an
// operator created one with interest retention: the server acknowledged each
// and stored nothing, and the original was terminated.
func TestADeadLetterCopyIsHeldToTheStreamThatTakesItNow(t *testing.T) {
	t.Parallel()
	t.Run("another stream has taken the subject over", func(t *testing.T) {
		t.Parallel()
		b := provisionDeadLetterBench(t)
		first := b.stream(sjs.InterestPolicy, true)
		b.open(t.Context())
		d := b.poison()
		b.wantTaken(first, 1, d.Reject())
		b.drop(first)
		second := b.stream(sjs.InterestPolicy, true)
		d = b.poison()
		b.wantTaken(second, 1, d.Reject())
	})
	t.Run("another stream with no consumer has taken the subject over", func(t *testing.T) {
		t.Parallel()
		b := provisionDeadLetterBench(t)
		first := b.stream(sjs.InterestPolicy, true)
		b.open(t.Context())
		d := b.poison()
		b.wantTaken(first, 1, d.Reject())
		b.drop(first)
		second := b.stream(sjs.InterestPolicy, false)
		d = b.poison()
		b.wantHeld(&d, d.Reject())
		b.hear(second)
		b.wantTaken(second, 1, d.Reject())
	})
	t.Run("another stream has taken the subject over in a cluster", func(t *testing.T) {
		t.Parallel()
		// A cluster lists no consumers for a stream it no longer has, where
		// a single server says that there is no such stream.
		b := provisionDeadLetterBench(t)
		first := b.stream(sjs.InterestPolicy, true)
		var gone atomic.Bool
		api := relayAPI(t, []string{">"}, func(m *natsgo.Msg) bool {
			if !gone.Load() || !strings.HasSuffix(m.Subject, ".CONSUMER.LIST."+first) {
				return false
			}
			_ = m.Respond([]byte(`{"type":"io.nats.jetstream.api.v1.consumer_list_response","total":0,"offset":0,"limit":256,"consumers":[]}`))
			return true
		})
		b.open(t.Context(), func(cfg *nq.Config) { cfg.APIPrefix = api })
		d := b.poison()
		b.wantTaken(first, 1, d.Reject())
		b.drop(first)
		gone.Store(true)
		second := b.stream(sjs.InterestPolicy, true)
		d = b.poison()
		b.wantTaken(second, 1, d.Reject())
	})
	t.Run("a stream is created once a copy has found none", func(t *testing.T) {
		t.Parallel()
		b := provisionDeadLetterBench(t)
		b.open(t.Context())
		d := b.poison()
		b.wantNoStream(&d, d.Reject())
		dead := b.stream(sjs.InterestPolicy, false)
		b.wantHeld(&d, d.Reject())
		b.hear(dead)
		b.wantTaken(dead, 1, d.Reject())
	})
	t.Run("a stream with interest retention follows one with limits", func(t *testing.T) {
		t.Parallel()
		b := provisionDeadLetterBench(t)
		limits := b.stream(sjs.LimitsPolicy, false)
		b.open(t.Context())
		d := b.poison()
		b.wantTaken(limits, 1, d.Reject())
		b.drop(limits)
		d = b.poison()
		b.wantNoStream(&d, d.Reject())
		b.stream(sjs.InterestPolicy, false)
		b.wantHeld(&d, d.Reject())
	})
	t.Run("one of the same name with interest retention follows one with limits", func(t *testing.T) {
		t.Parallel()
		b := provisionDeadLetterBench(t)
		limits := b.stream(sjs.LimitsPolicy, false)
		b.open(t.Context())
		d := b.poison()
		b.wantTaken(limits, 1, d.Reject())
		b.drop(limits)
		d = b.poison()
		b.wantNoStream(&d, d.Reject())
		if _, err := b.js.CreateStream(t.Context(), sjs.StreamConfig{Name: limits, Subjects: []string{b.subject}, Retention: sjs.InterestPolicy}); err != nil {
			t.Fatalf("the stream again: %v", err)
		}
		b.wantHeld(&d, d.Reject())
	})
	t.Run("the stream is the same and still has no consumer", func(t *testing.T) {
		t.Parallel()
		var lists atomic.Int64
		api := relayAPI(t, []string{">"}, func(m *natsgo.Msg) bool {
			if strings.Contains(m.Subject, ".CONSUMER.LIST.") {
				lists.Add(1)
			}
			return false
		})
		b := provisionDeadLetterBench(t)
		b.stream(sjs.InterestPolicy, false)
		b.open(t.Context(), func(cfg *nq.Config) { cfg.APIPrefix = api })
		d := b.poison()
		b.wantHeld(&d, d.Reject())
		before := lists.Load()
		b.wantHeld(&d, d.Reject())
		if n := lists.Load() - before; n != 1 {
			t.Errorf("a refused copy listed the stream's consumers %d times, want once", n)
		}
	})
	t.Run("the stream's retention is changed to limits", func(t *testing.T) {
		t.Parallel()
		b := provisionDeadLetterBench(t)
		dead := b.stream(sjs.InterestPolicy, false)
		b.open(t.Context())
		d := b.poison()
		b.wantHeld(&d, d.Reject())
		if _, err := b.js.UpdateStream(t.Context(), sjs.StreamConfig{Name: dead, Subjects: []string{b.subject}, Retention: sjs.LimitsPolicy}); err != nil {
			t.Fatalf("changing the retention: %v", err)
		}
		b.wantTaken(dead, 1, d.Reject())
	})
	t.Run("the server cannot say which stream has the subject now", func(t *testing.T) {
		t.Parallel()
		// The stream the driver knows has no consumer, and that is still
		// what is wrong.
		var unavailable atomic.Bool
		api := relayAPI(t, []string{">"}, func(m *natsgo.Msg) bool {
			return unavailable.Load() && strings.HasSuffix(m.Subject, ".STREAM.NAMES") &&
				m.Respond([]byte(`{"error":{"code":503,"err_code":10008,"description":"JetStream system temporarily unavailable"}}`)) == nil
		})
		b := provisionDeadLetterBench(t)
		dead := b.stream(sjs.InterestPolicy, false)
		b.open(t.Context(), func(cfg *nq.Config) { cfg.APIPrefix = api })
		d := b.poison()
		b.wantHeld(&d, d.Reject())
		unavailable.Store(true)
		b.wantHeld(&d, d.Reject())
		b.hear(dead)
		if err := d.Reject(); err != nil {
			t.Fatalf("Reject with a consumer of the dead-letter subject: %v (code %v)", err, mq.CodeOf(err))
		}
	})
	t.Run("a stream is created once the look-up has found none", func(t *testing.T) {
		t.Parallel()
		// The copy goes out all the same, because one no stream takes fails
		// by itself. This one is taken, by a stream nobody has looked at:
		// the first answer is from before it was there.
		var before atomic.Bool
		before.Store(true)
		api := relayAPI(t, []string{">"}, func(m *natsgo.Msg) bool {
			return strings.HasSuffix(m.Subject, ".STREAM.NAMES") && before.CompareAndSwap(true, false) && m.Respond([]byte(noStreams)) == nil
		})
		b := provisionDeadLetterBench(t)
		dead := b.stream(sjs.InterestPolicy, false)
		b.open(t.Context(), func(cfg *nq.Config) { cfg.APIPrefix = api })
		d := b.poison()
		b.wantHeld(&d, d.Reject())
		b.hear(dead)
		if err := d.Reject(); err != nil || b.holds(dead) != 1 {
			t.Fatalf("Reject with a consumer of the dead-letter subject = %v, and the stream holds %d copies, want 1", err, b.holds(dead))
		}
	})
	t.Run("nobody answered the first look-up", func(t *testing.T) {
		t.Parallel()
		// Nobody is subscribed to the request, so the client hears that
		// there are no responders, which says nothing of the stream.
		b := provisionDeadLetterBench(t)
		b.stream(sjs.InterestPolicy, false)
		api := relayAPI(t, []string{"STREAM.INFO.*", "CONSUMER.>"}, nil)
		b.open(t.Context(), func(cfg *nq.Config) { cfg.APIPrefix = api })
		d := b.poison()
		if err := d.Reject(); err != nil {
			t.Fatalf("Reject for an account that cannot look streams up: %v (code %v)", err, mq.CodeOf(err))
		}
		relayAPITo(t, api, []string{"STREAM.NAMES"}, nil)
		d = b.poison()
		b.wantHeld(&d, d.Reject())
	})
}

// TestADeadLetterCopyFollowsItsSubjectToAnotherStream holds a copy to the
// stream that took it when that is not the one it was checked against. An
// operator gives the dead-letter subject to a new stream and leaves the old one
// up, with its consumer, until it has been read out. The driver went on asking
// the old stream, whose consumer still filters the subject, and sent. The new
// stream had no consumer yet, so the server acknowledged each copy and stored
// nothing, and the original was terminated. The PubAck names the stream.
func TestADeadLetterCopyFollowsItsSubjectToAnotherStream(t *testing.T) {
	t.Parallel()
	for _, old := range []struct {
		name      string
		bound     bool // the client's own stream has the subject first
		retention sjs.RetentionPolicy
	}{
		{"from a stream with interest retention", false, sjs.InterestPolicy},
		{"from a stream with limits retention", false, sjs.LimitsPolicy},
		{"from the bound stream with interest retention", true, sjs.InterestPolicy},
		{"from the bound stream with limits retention", true, sjs.LimitsPolicy},
	} {
		// move opens the client, dead-letters a message to the old stream and
		// moves the subject.
		move := func(t *testing.T, to sjs.RetentionPolicy, heard bool, mutate ...func(*nq.Config)) (b *deadLetterBench, fresh string) {
			t.Helper()
			b = provisionDeadLetterBench(t, func(sc *sjs.StreamConfig) {
				if old.bound {
					sc.Subjects, sc.Retention = append(sc.Subjects, strings.ToLower(sc.Name)+".dead"), old.retention
				}
			})
			first := b.work
			if old.bound {
				b.hear(first)
			} else {
				first = b.stream(old.retention, true)
			}
			b.open(t.Context(), mutate...)
			d := b.poison()
			if err := d.Reject(); err != nil {
				t.Fatalf("Reject before the move: %v (code %v)", err, mq.CodeOf(err))
			}
			b.cede(first)
			fresh = b.stream(to, heard)
			return b, fresh
		}
		t.Run(old.name+" to one with no consumer", func(t *testing.T) {
			t.Parallel()
			b, fresh := move(t, sjs.InterestPolicy, false)
			d := b.poison()
			b.wantHeld(&d, d.Reject())
			b.wantHeld(&d, d.Reject())
			b.hear(fresh)
			if err := d.Reject(); err != nil || b.holds(fresh) != 1 {
				t.Fatalf("Reject with a consumer on the new stream = %v, and it holds %d copies, want 1", err, b.holds(fresh))
			}
		})
		t.Run(old.name+" to one with a consumer", func(t *testing.T) {
			t.Parallel()
			b, fresh := move(t, sjs.InterestPolicy, true)
			d := b.poison()
			if err := d.Reject(); err != nil || b.holds(fresh) == 0 {
				t.Fatalf("Reject after the move = %v, and the new stream holds %d copies, want one at least", err, b.holds(fresh))
			}
			before := b.holds(fresh)
			d = b.poison()
			if err := d.Reject(); err != nil || b.holds(fresh) != before+1 {
				t.Fatalf("the Reject after that = %v, and the new stream holds %d copies, want %d", err, b.holds(fresh), before+1)
			}
		})
		t.Run(old.name+" to one with limits retention", func(t *testing.T) {
			t.Parallel()
			b, fresh := move(t, sjs.LimitsPolicy, false)
			for n := range uint64(2) {
				d := b.poison()
				b.wantTaken(fresh, n+1, d.Reject())
			}
		})
		t.Run(old.name+" to one whose consumer comes after the copy", func(t *testing.T) {
			t.Parallel()
			// The consumer is there by the time the driver asks, and was not
			// when the server took the copy, so the server did not store it.
			var b *deadLetterBench
			var fresh string
			var due atomic.Bool
			api := relayAPI(t, []string{">"}, func(m *natsgo.Msg) bool {
				aboutIt := due.Load() && (strings.HasSuffix(m.Subject, "."+fresh) || strings.HasSuffix(m.Subject, ".STREAM.NAMES"))
				if aboutIt && due.CompareAndSwap(true, false) {
					if err := b.addReader(fresh); err != nil {
						t.Errorf("a consumer of the dead-letter subject: %v", err)
					}
				}
				return false
			})
			b, fresh = move(t, sjs.InterestPolicy, false, func(cfg *nq.Config) { cfg.APIPrefix = api })
			d := b.poison()
			due.Store(true)
			if err := d.Reject(); err != nil || b.holds(fresh) == 0 {
				t.Fatalf("Reject = %v, and the new stream holds %d copies: the message is in neither place", err, b.holds(fresh))
			}
		})
	}
	t.Run("the bound stream has no consumer of it", func(t *testing.T) {
		t.Parallel()
		// Reject says that the stream has no consumer, and the operator
		// gives the subject a stream that needs none.
		b := provisionDeadLetterBench(t, func(sc *sjs.StreamConfig) {
			sc.Subjects, sc.Retention = append(sc.Subjects, strings.ToLower(sc.Name)+".dead"), sjs.InterestPolicy
		})
		b.open(t.Context())
		d := b.poison()
		b.wantHeld(&d, d.Reject())
		b.cede(b.work)
		fresh := b.stream(sjs.LimitsPolicy, false)
		b.wantTaken(fresh, 1, d.Reject())
	})
}

// TestADeadLetterCopyWhoseStreamDoesNotAnswer leaves what the driver asks about
// the dead-letter stream without an answer. Before the copy that is a definite
// failure, because nothing was sent. The driver asks after a copy when a stream
// it did not know took it, and that stream holds the copy if it had a consumer
// at the time. So the failure is ambiguous then, whatever its code. The wait
// ends when the backend closes, and does not take all of PublishTimeout.
func TestADeadLetterCopyWhoseStreamDoesNotAnswer(t *testing.T) {
	t.Parallel()
	none := []string{""}
	outage := []string{`{"error":{"code":503,"err_code":10008,"description":"JetStream system temporarily unavailable"}}`}
	for _, tc := range []struct {
		name    string
		unknown bool     // the driver knows the stream from the PubAck alone
		request string   // about the stream, and answered with
		answers []string // these ([deadLetterBench.openWithout])
		closes  bool     // the backend, while the driver waits
		code    mq.ErrorCode
		says    string
	}{
		{"Close before the copy", false, "CONSUMER.LIST", none, true, mq.CodeClosed, "closed"},
		{"Close while it asks for the stream", true, "STREAM.INFO", none, true, mq.CodeSettlementUnknown, "whether the dead-letter subject's stream holds it is unknown"},
		{"Close while it asks again for a stream the server did not know", true, "STREAM.INFO", []string{notFound, ""}, true, mq.CodeSettlementUnknown, "whether the dead-letter subject's stream holds it is unknown"},
		{"Close while it asks for the consumers", true, "CONSUMER.LIST", none, true, mq.CodeSettlementUnknown, "whether the dead-letter subject's stream holds it is unknown"},
		{"the server cannot say what the stream is", true, "STREAM.INFO", outage, false, mq.CodeUnavailable, "whether it holds the copy is unknown"},
		{"the server cannot say who the consumers are", true, "CONSUMER.LIST", outage, false, mq.CodeUnavailable, "whether it holds the copy is unknown"},
		{"nothing answers", true, "STREAM.INFO", none, false, mq.CodeDeadlineExceeded, "whether it holds the copy is unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := provisionDeadLetterBench(t)
			dead := b.stream(sjs.InterestPolicy, true)
			backend, asked := b.openWithout(tc.request+"."+dead, tc.unknown, tc.answers...)
			src, err := backend.OpenSource(t.Context(), mq.SourceConfig{Topic: "work", Subscription: "workers", Prefetch: 1})
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			if _, err := b.js.Publish(t.Context(), b.prefix+".work", []byte("poison")); err != nil {
				t.Fatalf("publishing: %v", err)
			}
			dst := make([]mq.DriverDelivery, 1)
			if n, err := src.Fetch(t.Context(), dst); n != 1 {
				t.Fatalf("Fetch = %d, %v", n, err)
			}
			nacked := make(chan error, 1)
			start := time.Now()
			go func() {
				nacked <- src.Settler().Nack(context.Background(), &dst[0], mq.NackOptions{Action: mq.NackActionDeadLetter})
			}()
			select {
			case <-asked:
			case err := <-nacked:
				t.Fatalf("a dead-letter Nack = %v, and the driver never asked for %s", err, tc.request)
			}
			if tc.closes {
				if err := backend.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}
			err = <-nacked
			if mq.CodeOf(err) != tc.code || mq.IsAmbiguous(err) != tc.unknown || mq.IsRetryable(err) || !strings.Contains(fmt.Sprint(err), tc.says) {
				t.Errorf("a dead-letter Nack = %v (code %v, ambiguous %v, retryable %v), want %v, ambiguous %v and not retryable, that says %q",
					err, mq.CodeOf(err), mq.IsAmbiguous(err), mq.IsRetryable(err), tc.code, tc.unknown, tc.says)
			}
			if !tc.unknown && !errors.Is(err, mq.ErrClosed) {
				t.Errorf("a Nack that Close ended before the copy = %v, want ErrClosed", err)
			}
			if took := time.Since(start); took > nq.DefaultPublishTimeout/2 {
				t.Errorf("the Nack took %v", took)
			}
			copies := uint64(0)
			if tc.unknown {
				copies = 1
			}
			if n := b.holds(dead); n != copies {
				t.Errorf("the stream holds %d copies, want %d", n, copies)
			}
		})
	}
}

// TestADeadLetterCopyIsHeldToAStreamTheServerHasYetToList has a stream take a
// copy while the server's API does not know the stream. A server that makes one
// has it take messages first and registers it last, so for a millisecond or two
// STREAM.INFO says that there is none. The driver took it for a stream of
// another account, which nobody can ask it about, and each copy in that time
// was acknowledged and lost. For a stream that is another account's the answer
// never changes: its copies go on unchecked, and those after the first ask once.
func TestADeadLetterCopyIsHeldToAStreamTheServerHasYetToList(t *testing.T) {
	t.Parallel()
	// serve makes an interest stream the server does not know until it has
	// been asked about it unknown times, and counts these.
	serve := func(t *testing.T, heard bool, unknown int64) (b *deadLetterBench, dead, api string, asks *atomic.Int64) {
		t.Helper()
		b = provisionDeadLetterBench(t)
		dead = b.stream(sjs.InterestPolicy, heard)
		asks = new(atomic.Int64)
		api = relayAPI(t, []string{">"}, func(m *natsgo.Msg) bool {
			switch {
			case strings.HasSuffix(m.Subject, ".STREAM.NAMES"):
				return m.Respond([]byte(noStreams)) == nil
			case strings.HasSuffix(m.Subject, ".STREAM.INFO."+dead):
				return asks.Add(1) <= unknown && m.Respond([]byte(notFound)) == nil
			default:
				return false
			}
		})
		return b, dead, api, asks
	}
	t.Run("it has no consumer", func(t *testing.T) {
		t.Parallel()
		b, dead, api, _ := serve(t, false, 3)
		b.open(t.Context(), func(cfg *nq.Config) { cfg.APIPrefix = api })
		d := b.poison()
		b.wantHeld(&d, d.Reject())
		b.hear(dead)
		if err := d.Reject(); err != nil || b.holds(dead) != 1 {
			t.Fatalf("Reject with a consumer there = %v, and the stream holds %d copies, want 1", err, b.holds(dead))
		}
	})
	t.Run("it has a consumer", func(t *testing.T) {
		t.Parallel()
		b, dead, api, _ := serve(t, true, 3)
		b.open(t.Context(), func(cfg *nq.Config) { cfg.APIPrefix = api })
		d := b.poison()
		if err := d.Reject(); err != nil || b.holds(dead) == 0 {
			t.Fatalf("Reject = %v, and the stream holds %d copies, want one at least", err, b.holds(dead))
		}
	})
	t.Run("it is another account's", func(t *testing.T) {
		t.Parallel()
		b, dead, api, asks := serve(t, true, math.MaxInt64)
		b.open(t.Context(), func(cfg *nq.Config) { cfg.APIPrefix = api })
		for n := range uint64(3) {
			d := b.poison()
			before := asks.Load()
			b.wantTaken(dead, n+1, d.Reject())
			if asked := asks.Load() - before; n > 0 && asked != 1 {
				t.Errorf("Reject %d asked about the stream %d times, want once", n+1, asked)
			}
		}
	})
	t.Run("it is another account's and the lease is short", func(t *testing.T) {
		t.Parallel()
		// The copy of an undecodable message has no longer than its lease. A
		// wait that used the lease up would fail the copy, and the next
		// delivery's after it, for ever.
		b, _, api, _ := serve(t, true, math.MaxInt64)
		backend, err := nq.OpenBackend(t.Context(), b.config(func(cfg *nq.Config) {
			cfg.APIPrefix, cfg.AckWait = api, 600*time.Millisecond
		}))
		if err != nil {
			t.Fatalf("OpenBackend: %v", err)
		}
		t.Cleanup(func() { _ = backend.Close() })
		if _, err := backend.OpenSource(t.Context(), mq.SourceConfig{
			Topic: "work", Subscription: "workers", Prefetch: 1, Metadata: mq.MetadataPortableEnvelope,
		}); err != nil {
			t.Fatalf("OpenSource: %v", err)
		}
		if _, err := b.js.Publish(t.Context(), b.prefix+".work", []byte("not an envelope")); err != nil {
			t.Fatalf("publishing: %v", err)
		}
		waitFor(t, 10*time.Second, func() bool { return backend.DeadLettered() > 0 })
	})
}

// TestTwoStreamsOfAnotherAccountAreWaitedForOnceEach has two streams of another
// account and one of the client's own take the copies in turn, as they do where
// the account spreads the dead-letter subject over all of them. The server knows
// neither of the two by name, and says the same of a stream of its own it has
// yet to register, so the first copy on each asks for half a second. The driver
// knew only the last one, and asked for as long after every change of stream.
func TestTwoStreamsOfAnotherAccountAreWaitedForOnceEach(t *testing.T) {
	t.Parallel()
	b := provisionDeadLetterBench(t)
	streams := []string{b.work + "_ONE", b.work, b.work + "_TWO"}
	// What the client sees of a stream is its PubAck.
	copies := 0
	nc := natsConn(t)
	if _, err := nc.Subscribe(b.subject, func(m *natsgo.Msg) {
		stream := streams[copies%len(streams)]
		copies++
		_ = m.Respond(fmt.Appendf(nil, `{"stream":%q,"seq":%d}`, stream, copies))
	}); err != nil {
		t.Fatalf("answering for the other account: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	var asks atomic.Int64
	api := relayAPI(t, []string{">"}, func(m *natsgo.Msg) bool {
		if slices.ContainsFunc(streams, func(name string) bool { return strings.HasSuffix(m.Subject, ".STREAM.INFO."+name) }) {
			asks.Add(1)
		}
		return false
	})
	b.open(t.Context(), func(cfg *nq.Config) { cfg.APIPrefix = api })
	for n := range 6 {
		d := b.poison()
		before := asks.Load()
		if err := d.Reject(); err != nil {
			t.Fatalf("Reject %d: %v (code %v)", n+1, err, mq.CodeOf(err))
		}
		if asked := asks.Load() - before; n >= len(streams) && asked != 1 {
			t.Errorf("Reject %d asked %d times about a stream that has taken a copy before, want once", n+1, asked)
		}
	}
}

// TestCloseIsNoFailureOfAnUndecodableMessage closes the backend while the driver
// waits for what it asks about the dead-letter stream, before the copy of an
// undecodable message and after it. A message health reports is one an operator
// has to look at, and Close says nothing of the kind about this one.
func TestCloseIsNoFailureOfAnUndecodableMessage(t *testing.T) {
	t.Parallel()
	for name, unknown := range map[string]bool{"before the copy": false, "after the copy": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := provisionDeadLetterBench(t)
			dead := b.stream(sjs.InterestPolicy, true)
			backend, asked := b.openWithout("CONSUMER.LIST."+dead, unknown, "")
			if _, err := backend.OpenSource(t.Context(), mq.SourceConfig{
				Topic: "work", Subscription: "workers", Prefetch: 1, Metadata: mq.MetadataPortableEnvelope,
			}); err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			if _, err := b.js.Publish(t.Context(), b.prefix+".work", []byte("not an envelope")); err != nil {
				t.Fatalf("publishing: %v", err)
			}
			select {
			case <-asked:
			case <-time.After(10 * time.Second):
				t.Fatal("the driver did not list the consumers of the dead-letter stream")
			}
			if err := backend.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
			if n := backend.ConsumeErrors(); n != 0 {
				t.Errorf("Close counted %d failures of the message, want none", n)
			}
		})
	}
}

// TestNoDeadLetterCopyIsLostWhileItsSubjectMoves rejects from eight handlers at
// once while the dead-letter subject moves from one stream with interest
// retention to another, whose consumer opens at once or only after a while.
// Every message Reject settled is in one of the two streams. A hundred and more
// were in neither.
func TestNoDeadLetterCopyIsLostWhileItsSubjectMoves(t *testing.T) {
	t.Parallel()
	const messages, handlers = 800, 8
	for _, tc := range []struct {
		name string
		// unheard is how many more Rejects end before the new stream has a
		// consumer.
		unheard int64
	}{
		{"its consumer opens at once", 0},
		{"its consumer opens after a while", 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := provisionDeadLetterBench(t)
			first := b.stream(sjs.InterestPolicy, true)
			b.open(t.Context())
			for i := range messages {
				publish(t, b.client, "work", &mq.Message{Body: strconv.AppendInt(nil, int64(i), 10)})
			}
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			var ended atomic.Int64 // Rejects, those that failed too
			var mu sync.Mutex
			settled := map[string]bool{}
			var wg sync.WaitGroup
			for range handlers {
				wg.Go(func() {
					for {
						dst := make([]mq.Delivery, 1)
						if n, _ := b.cons.Receive(ctx, dst); n != 1 {
							return
						}
						d := &dst[0]
						body := string(d.Body)
						err := d.Reject()
						ended.Add(1)
						if err != nil {
							_ = d.Nack()
							continue
						}
						mu.Lock()
						settled[body] = true
						if len(settled) == messages {
							cancel()
						}
						mu.Unlock()
					}
				})
			}
			await := func(n int64) {
				for ended.Load() < n && ctx.Err() == nil {
					time.Sleep(time.Millisecond)
				}
			}
			await(messages / 4)
			b.cede(first)
			second := b.stream(sjs.InterestPolicy, false)
			await(ended.Load() + tc.unheard)
			b.hear(second)
			wg.Wait()
			if len(settled) != messages {
				t.Fatalf("Reject settled %d of %d messages in a minute", len(settled), messages)
			}
			for _, stream := range []string{first, second} {
				s, err := b.js.Stream(t.Context(), stream)
				if err != nil {
					t.Fatalf("%s: %v", stream, err)
				}
				for seq := range s.CachedInfo().State.LastSeq {
					if m, err := s.GetMsg(t.Context(), seq+1); err == nil {
						delete(settled, string(m.Data))
					}
				}
			}
			if len(settled) != 0 {
				t.Errorf("Reject settled %d messages of %d that neither dead-letter stream holds", len(settled), messages)
			}
		})
	}
}

// TestADeadLetterCopyToAStreamThatTransformsSubjectsIsSent holds a copy to the
// stream's own subjects. A stream with a SubjectTransform stores the copy
// under another subject, and that is the one its consumers filter. The check
// compares their filters with the dead-letter subject, so it found none and
// refused every copy for ever.
func TestADeadLetterCopyToAStreamThatTransformsSubjectsIsSent(t *testing.T) {
	for _, own := range []bool{true, false} {
		t.Run(fmt.Sprintf("the bound stream %v", own), func(t *testing.T) {
			var prefix string
			buried := func(sc *sjs.StreamConfig) {
				sc.Retention = sjs.InterestPolicy
				sc.SubjectTransform = &sjs.SubjectTransformConfig{Source: prefix + ".dead", Destination: "graveyard." + prefix}
			}
			work := provisionStream(t, func(sc *sjs.StreamConfig) {
				prefix = strings.ToLower(sc.Name)
				sc.Subjects = []string{prefix + ".work"}
				if own {
					sc.Subjects = append(sc.Subjects, prefix+".dead")
					buried(sc)
				}
			})
			dead := work
			if !own {
				dead = provisionStream(t, func(sc *sjs.StreamConfig) {
					sc.Subjects = []string{prefix + ".dead"}
					buried(sc)
				})
			}
			jsc, err := sjs.New(natsConn(t))
			if err != nil {
				t.Fatalf("jetstream context: %v", err)
			}
			audit, err := jsc.CreateConsumer(t.Context(), dead, sjs.ConsumerConfig{
				Durable: "audit", FilterSubject: "graveyard." + prefix, AckPolicy: sjs.AckExplicitPolicy,
			})
			if err != nil {
				t.Fatalf("a consumer of the transformed subject: %v", err)
			}
			c := openOnStream(t, work, func(cfg *nq.Config) { cfg.DeadLetterTopic = "dead" })
			cons := consumerOn(t, c, "work", "workers")
			publish(t, c, "work", &mq.Message{Body: []byte("poison")})
			d := receiveOne(t, cons, 10*time.Second)
			if err := d.Reject(); err != nil {
				t.Fatalf("Reject: %v (code %v)", err, mq.CodeOf(err))
			}
			copied, err := audit.Next(sjs.FetchMaxWait(10 * time.Second))
			if err != nil {
				t.Fatalf("the consumer of the transformed subject got no copy: %v", err)
			}
			if got := string(copied.Data()); got != "poison" {
				t.Errorf("the consumer of the transformed subject got %q, want the rejected message", got)
			}
		})
	}
}

// TestADeadLetterCopyTheAccountMapsToAnotherSubjectIsSent has an account whose
// mappings turn the dead-letter subject into one that a stream with interest
// retention captures. No stream lists the dead-letter subject, the PubAck names
// that one, and its consumers filter the mapped subject. Compared with the
// dead-letter subject none of them hears the copy, so Reject failed every time,
// and every time the stream had stored one more.
func TestADeadLetterCopyTheAccountMapsToAnotherSubjectIsSent(t *testing.T) {
	srv := embeddedServer(t)
	if err := srv.GlobalAccount().AddMapping("s.dead", "graveyard"); err != nil {
		t.Fatalf("mapping the dead-letter subject: %v", err)
	}
	nc, err := natsgo.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	jsc, err := sjs.New(nc)
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	if _, err := jsc.CreateStream(t.Context(), sjs.StreamConfig{Name: "WORK", Subjects: []string{"s.work"}}); err != nil {
		t.Fatalf("creating the stream: %v", err)
	}
	dead, err := jsc.CreateStream(t.Context(), sjs.StreamConfig{Name: "DEAD", Subjects: []string{"graveyard"}, Retention: sjs.InterestPolicy})
	if err != nil {
		t.Fatalf("creating the dead-letter stream: %v", err)
	}
	if _, err := dead.CreateConsumer(t.Context(), sjs.ConsumerConfig{Durable: "audit", FilterSubject: "graveyard", AckPolicy: sjs.AckExplicitPolicy}); err != nil {
		t.Fatalf("a consumer of the mapped subject: %v", err)
	}
	c, err := nq.Open(t.Context(), nq.Config{Addrs: []string{srv.ClientURL()}, Stream: "WORK", SubjectPrefix: "s", DeadLetterTopic: "dead"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	cons := consumerOn(t, c, "work", "workers")
	for n := range uint64(2) {
		publish(t, c, "work", &mq.Message{Body: []byte("poison")})
		d := receiveOne(t, cons, 10*time.Second)
		if err := d.Reject(); err != nil {
			t.Fatalf("Reject: %v (code %v)", err, mq.CodeOf(err))
		}
		info, err := dead.Info(t.Context())
		if err != nil {
			t.Fatalf("dead-letter stream: %v", err)
		}
		if info.State.Msgs != n+1 {
			t.Fatalf("the dead-letter stream holds %d copies after %d Rejects", info.State.Msgs, n+1)
		}
	}
}

// TestADeadLetterCopyListsConsumersOnlyUntilOneFiltersIt holds the list a
// copy on a stream with interest retention is checked against to the pages it
// needs. The server lists consumers by name, 256 to a page, and the list went
// on to the last page after one had matched. Here a consumer of the
// dead-letter topic sorts first among 302, so one page answers.
func TestADeadLetterCopyListsConsumersOnlyUntilOneFiltersIt(t *testing.T) {
	stream := provisionStream(t, func(sc *sjs.StreamConfig) { sc.Retention = sjs.InterestPolicy })
	prefix := strings.ToLower(stream)
	nc := natsConn(t)
	jsc, err := sjs.New(nc)
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	if _, err := jsc.CreateConsumer(t.Context(), stream, sjs.ConsumerConfig{
		Durable: "a-audit", FilterSubject: prefix + ".dead", AckPolicy: sjs.AckExplicitPolicy,
	}); err != nil {
		t.Fatalf("the dead-letter consumer: %v", err)
	}
	for i := range 300 {
		if _, err := jsc.CreateConsumer(t.Context(), stream, sjs.ConsumerConfig{
			Durable: fmt.Sprintf("z-%03d", i), FilterSubject: fmt.Sprintf("%s.other.%d", prefix, i), AckPolicy: sjs.AckExplicitPolicy,
		}); err != nil {
			t.Fatalf("consumer %d: %v", i, err)
		}
	}
	var lists atomic.Int64
	if _, err := nc.Subscribe("$JS.API.CONSUMER.LIST."+stream, func(*natsgo.Msg) { lists.Add(1) }); err != nil {
		t.Fatalf("watching the list requests: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	c := openOnStream(t, stream, func(cfg *nq.Config) { cfg.DeadLetterTopic = "dead" })
	topic := newTopic("dl-pages")
	cons := consumerOn(t, c, topic, "workers")
	publish(t, c, topic, &mq.Message{Body: []byte("poison")})
	d := receiveOne(t, cons, 10*time.Second)
	if err := d.Reject(); err != nil {
		t.Fatalf("Reject with a consumer of the dead-letter topic: %v (code %v)", err, mq.CodeOf(err))
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	if got := lists.Load(); got != 1 {
		t.Errorf("one copy listed the stream's consumers in %d requests, want 1: the first page holds a consumer of the dead-letter topic", got)
	}
}

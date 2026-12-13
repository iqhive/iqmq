package jetstream_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	sjs "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	nq "github.com/iqhive/iqmq/drivers/jetstream"
)

// TestCapabilitiesConsidersEveryFeature is what keeps the table honest as the inventory grows.
//
// A feature nobody mentioned renders as unsupported, which is the safe answer —
// and indistinguishable from one the driver forgot. The builder's Missing() is
// what tells them apart, and the driver refuses to open at all when the table is
// incomplete, so this test is the inventory's ratchet.
func TestCapabilitiesConsidersEveryFeature(t *testing.T) {
	caps := openClient(t).Capabilities()
	for i := range mq.FeatureCount {
		f := mq.Feature(i)
		s := caps.Support(f)
		if !s.Level.Valid() {
			t.Errorf("%v is advertised at a level outside the five", f)
		}
	}
	// The table is not empty and not everything: a driver that claimed
	// nothing, or everything, would pass a shape check and fail a caller.
	claimed, unclaimed := 0, 0
	for i := range mq.FeatureCount {
		if caps.Has(mq.Feature(i)) {
			claimed++
		} else {
			unclaimed++
		}
	}
	if claimed == 0 || unclaimed == 0 {
		t.Fatalf("%d features claimed and %d not: the specification makes the absent half as load-bearing as the present half", claimed, unclaimed)
	}
}

// TestConditionalClaimsStateTheirCondition holds the rule about claims
// themselves: "conditional" with no note tells a program that something might
// work under conditions nobody wrote down.
func TestConditionalClaimsStateTheirCondition(t *testing.T) {
	caps := openClient(t).Capabilities()
	for i := range mq.FeatureCount {
		f := mq.Feature(i)
		s := caps.Support(f)
		switch s.Level {
		case mq.Conditional:
			if s.Note == "" {
				t.Errorf("%v is conditional with no condition", f)
			}
		case mq.EmulatedVolatile, mq.EmulatedDurable:
			if s.Note == "" {
				t.Errorf("%v is %v with no note saying what the emulation is", f, s.Level)
			}
		case mq.Native, mq.Unsupported:
		}
		// The requirement machinery answers about the claim the way the specification
		// says it must.
		if err := caps.Require(mq.RequireAtLeast(f, s.Level)); err != nil {
			t.Errorf("a requirement for %v at its own level %v was refused: %v", f, s.Level, err)
		}
		if s.Level != mq.Native {
			if err := caps.Require(mq.RequireAtLeast(f, mq.Native)); err == nil {
				t.Errorf("%v is advertised at %v and accepted a requirement for native support", f, s.Level)
			} else if !errors.Is(err, mq.ErrUnsupported) {
				t.Errorf("an unmet requirement for %v reported %v", f, err)
			}
		}
	}
}

// TestCapabilityClaimsFollowTheStream is the version matrix, reachable from one
// server.
//
// Every conditional claim is read off the stream the client is really bound to
// rather than off a version string, and this is the proof: the same driver
// against a stream with AllowMsgTTL claims MessageTTL, and against a stream
// without it claims nothing and refuses the control. A server older than 2.11
// produces exactly the second stream, because it ignores the field.
func TestCapabilityClaimsFollowTheStream(t *testing.T) {
	for _, c := range []struct {
		name          string
		mutate        func(*sjs.StreamConfig)
		wantTTL       bool
		wantSchedules bool
		wantDurable   bool
	}{
		{
			name:        "a 2.10-shaped stream claims neither",
			mutate:      nil,
			wantDurable: true,
		},
		{
			name:        "a 2.11-shaped stream claims the TTL",
			mutate:      func(cfg *sjs.StreamConfig) { cfg.AllowMsgTTL = true },
			wantTTL:     true,
			wantDurable: true,
		},
		{
			name: "a 2.12-shaped stream claims both",
			mutate: func(cfg *sjs.StreamConfig) {
				cfg.AllowMsgTTL = true
				cfg.AllowMsgSchedules = true
			},
			wantTTL: true, wantSchedules: true, wantDurable: true,
		},
		{
			name:        "a memory stream withdraws durability",
			mutate:      func(cfg *sjs.StreamConfig) { cfg.Storage = sjs.MemoryStorage },
			wantDurable: false,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			stream := provisionStream(t, func(cfg *sjs.StreamConfig) {
				// The schedule tree has to be captured or the claim is
				// withdrawn for a second, equally real reason: a control
				// message the stream does not hold is a schedule that
				// never fires.
				cfg.Subjects = append(cfg.Subjects, nq.DefaultScheduleSubject+"."+cfg.Name+".>")
				if c.mutate != nil {
					c.mutate(cfg)
				}
			})
			caps := openOnStream(t, stream).Capabilities()
			if got := caps.Has(mq.FeatureMessageTTL); got != c.wantTTL {
				t.Errorf("MessageTTL claimed = %v, want %v", got, c.wantTTL)
			}
			if got := caps.Has(mq.FeatureScheduledPublish); got != c.wantSchedules {
				t.Errorf("ScheduledPublish claimed = %v, want %v", got, c.wantSchedules)
			}
			// Durability is the third fact the stream decides, and the one
			// a caller must never read off a driver name.
			if got := caps.Has(mq.FeatureDurableStorage); got != c.wantDurable {
				t.Errorf("DurableStorage claimed = %v, want %v", got, c.wantDurable)
			}
			if got := caps.Has(mq.FeatureDurableConfirm); got != c.wantDurable {
				t.Errorf("DurableConfirm claimed = %v, want %v", got, c.wantDurable)
			}
		})
	}
}

// TestAStreamThatCannotHoldTheSchedulesDoesNotClaimThem holds the claim to the
// subjects schedules are written to, <root>.<backend token>.<seq>, two tokens
// under the schedule root. The check asked about one token under it, the
// layout before v1.0.7, so a stream that captured "<root>.*" claimed
// FeatureScheduledPublish and every schedule went to a subject it does not
// capture: a confirmed one failed with a NotFound naming no reason, and a
// ConfirmNone one was accepted and never fired.
func TestAStreamThatCannotHoldTheSchedulesDoesNotClaimThem(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		entry string
		want  bool
	}{
		{".*", false},
		// The counter runs from 1 and on, so one value of it holds almost
		// none of a backend's schedules, and 0 holds none.
		{".*.0", false},
		{".*.1", false},
		{".*.*", true},
		{".*.>", true},
		{".>", true},
	} {
		t.Run("<root>"+c.entry, func(t *testing.T) {
			stream := provisionStream(t, func(cfg *sjs.StreamConfig) {
				cfg.Subjects = append(cfg.Subjects, nq.DefaultScheduleSubject+"."+cfg.Name+c.entry)
				cfg.AllowMsgTTL = true
				cfg.AllowMsgSchedules = true
			})
			cl := openOnStream(t, stream)
			if got := cl.Capabilities().Has(mq.FeatureScheduledPublish); got != c.want {
				t.Fatalf("ScheduledPublish claimed = %v on a stream whose schedule entry is <root>%s, want %v", got, c.entry, c.want)
			}
			topic := newTopic("sched")
			if c.want {
				cons := consumerWith(t, cl, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest()})
				publish(t, cl, topic, &mq.Message{Body: []byte("x")}, mq.Delay(500*time.Millisecond))
				if _, ok := tryReceive(t, cons, 10*time.Second); !ok {
					t.Fatalf("a stream whose schedule entry is <root>%s claims ScheduledPublish and the schedule never fired", c.entry)
				}
				return
			}
			err := cl.Publish(t.Context(), topic, &mq.Message{Body: []byte("x")}, mq.Delay(time.Second))
			if !errors.Is(err, mq.ErrUnsupported) {
				t.Errorf("a scheduled publication on a stream that cannot hold its schedule reported %v (code %v), want ErrUnsupported",
					err, mq.CodeOf(err))
			}
		})
	}
}

// TestTheHistoryClaimsFollowTheStreamsRetention holds the replay, seek and
// fan-out claims to the bound stream's retention, and the consumer `iqmq sub
// --start earliest` opens (from the earliest message, requiring FeatureReplay
// at least conditional) to every kind of stream. Limits retention claims them
// natively, and a later subscription from the earliest message re-reads a
// message another acknowledged. Interest retention claims replay and seek
// conditionally: a later subscription reads the message another still holds
// and not the one it acknowledged. Work-queue retention claims replay
// conditionally, and refuses a start at a sequence and a second subscription
// of a topic with ErrUnsupported. The claims were native on every stream,
// and the work-queue refusals were CodeUnknown.
func TestTheHistoryClaimsFollowTheStreamsRetention(t *testing.T) {
	t.Parallel()
	cli := []mq.Requirement{mq.RequireAtLeast(mq.FeatureReplay, mq.Conditional)}
	for _, c := range []struct {
		name                 string
		retention            sjs.RetentionPolicy
		replay, seek, fanOut mq.Level
		kept                 uint64
		reread               []string
	}{
		{"limits", sjs.LimitsPolicy, mq.Native, mq.Native, mq.Native, 2, []string{"acknowledged", "held"}},
		{"interest", sjs.InterestPolicy, mq.Conditional, mq.Conditional, mq.Native, 1, []string{"held"}},
		{"work queue", sjs.WorkQueuePolicy, mq.Conditional, mq.Unsupported, mq.Unsupported, 1, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			stream := provisionStream(t, func(cfg *sjs.StreamConfig) { cfg.Retention = c.retention })
			cl := openOnStream(t, stream, func(cfg *nq.Config) { cfg.DoubleAck = true })
			caps := cl.Capabilities()
			for f, want := range map[mq.Feature]mq.Level{
				mq.FeatureReplay: c.replay, mq.FeatureSeekByTime: c.seek, mq.FeatureSeekBySequence: c.seek, mq.FeatureFanOut: c.fanOut,
			} {
				s := caps.Support(f)
				if s.Level != want {
					t.Errorf("%v is claimed at %v on a stream with %s retention, want %v", f, s.Level, c.name, want)
				}
				if s.Level == mq.Conditional && s.Note == "" {
					t.Errorf("%v is conditional on a stream with %s retention with no condition", f, c.name)
				}
			}

			topic := newTopic("retention")
			first, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: topic, Subscription: "first", Start: mq.StartEarliest(), Requirements: cli, Prefetch: 1})
			if err != nil {
				t.Fatalf("the consumer iqmq sub --start earliest opens, on a stream with %s retention: %v", c.name, err)
			}
			t.Cleanup(func() { _ = first.Close() })
			publish(t, cl, topic, &mq.Message{Body: []byte("acknowledged")})
			d := receiveOne(t, first, 5*time.Second)
			if err := d.Ack(); err != nil {
				t.Fatalf("Ack: %v", err)
			}
			publish(t, cl, topic, &mq.Message{Body: []byte("held")})
			_ = receiveOne(t, first, 5*time.Second)
			if c.seek == mq.Unsupported {
				seek, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: newTopic("seek"), Subscription: "seek", Start: mq.StartAtSequence(1)})
				if err == nil {
					_ = seek.Close()
				}
				if !errors.Is(err, mq.ErrUnsupported) {
					t.Errorf("a subscription from a sequence on a stream with %s retention = %v (code %v), want ErrUnsupported",
						c.name, err, mq.CodeOf(err))
				}
			}
			// The stream removes an acknowledged message after the ack's
			// reply, so the later subscription waits for that.
			waitForStreamMessages(t, stream, c.kept)
			later, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: topic, Subscription: "later", Start: mq.StartEarliest(), Requirements: cli})
			if c.fanOut == mq.Unsupported {
				if err == nil {
					_ = later.Close()
				}
				if !errors.Is(err, mq.ErrUnsupported) {
					t.Fatalf("a second subscription of a topic on a stream with %s retention = %v (code %v), want ErrUnsupported",
						c.name, err, mq.CodeOf(err))
				}
				return
			}
			if err != nil {
				t.Fatalf("a second subscription of a topic on a stream with %s retention: %v", c.name, err)
			}
			t.Cleanup(func() { _ = later.Close() })
			var got []string
			for {
				d, ok := tryReceive(t, later, 2*time.Second)
				if !ok {
					break
				}
				got = append(got, string(d.Body))
				_ = d.Ack()
			}
			if !slices.Equal(got, c.reread) {
				t.Errorf("a later subscription from the earliest message on a stream with %s retention read %q, want %q", c.name, got, c.reread)
			}
		})
	}
}

// waitForStreamMessages waits until the stream holds n messages.
func waitForStreamMessages(t *testing.T, stream string, n uint64) {
	t.Helper()
	jsc, err := sjs.New(natsConn(t))
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	s, err := jsc.Stream(t.Context(), stream)
	if err != nil {
		t.Fatalf("stream %s: %v", stream, err)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		info, err := s.Info(t.Context())
		if err != nil {
			t.Fatalf("stream info: %v", err)
		}
		if info.State.Msgs == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("stream %s holds %d messages, want %d", stream, info.State.Msgs, n)
		}
	}
}

// TestAManagedStreamWithAShortMaxAgeOpens holds ManageStream to a stream whose
// MaxAge is under the default two-minute duplicate window and whose
// configuration names no window: the window is the MaxAge, as the server
// would choose. The driver sent two minutes, which the server refuses as
// longer than MaxAge, and Open failed with CodeUnknown.
func TestAManagedStreamWithAShortMaxAgeOpens(t *testing.T) {
	b := openBackend(t, func(cfg *nq.Config) { cfg.MaxAge = time.Minute })
	if facts := b.Facts(); !strings.Contains(facts, "duplicates=1m0s") {
		t.Errorf("the managed stream's duplicate window is not its MaxAge of 1m: %s", facts)
	}
}

// TestDisableSchedulesReopensAStreamTheDriverCreatedWithThem holds
// DisableSchedules to this client alone on a stream the driver manages and
// created with schedules: the stream keeps AllowMsgSchedules, which the
// server cannot turn off, and the client opens and claims no scheduled
// publication. The update asked to turn the flag off, the server refused it,
// and Open failed with CodeUnknown.
func TestDisableSchedulesReopensAStreamTheDriverCreatedWithThem(t *testing.T) {
	cfg := baseConfig(t)
	first, err := nq.OpenBackend(t.Context(), cfg)
	if err != nil {
		t.Fatalf("opening the managed stream with schedules on: %v", err)
	}
	if !strings.Contains(first.Facts(), "allowmsgschedules=true") {
		_ = first.Close()
		t.Skip("this server does not keep schedules")
	}
	_ = first.Close()
	cfg.DisableSchedules = true
	c, err := nq.Open(t.Context(), cfg)
	if err != nil {
		t.Fatalf("reopening the managed stream with DisableSchedules: %v (code %v)", err, mq.CodeOf(err))
	}
	t.Cleanup(func() { _ = c.Close() })
	if c.Capabilities().Has(mq.FeatureScheduledPublish) {
		t.Error("a client with DisableSchedules claims FeatureScheduledPublish")
	}
	if err := c.Publish(t.Context(), newTopic("sched"), &mq.Message{Body: []byte("x")}, mq.Delay(time.Second)); !errors.Is(err, mq.ErrUnsupported) {
		t.Errorf("a scheduled publication with DisableSchedules = %v (code %v), want ErrUnsupported", err, mq.CodeOf(err))
	}
}

// TestMemoryStreamRefusesADurableRequirement is what the withdrawn claim buys a
// caller: a program that requires durable storage fails at construction against
// a memory-backed stream rather than losing messages on the next restart.
func TestMemoryStreamRefusesADurableRequirement(t *testing.T) {
	stream := provisionStream(t, func(cfg *sjs.StreamConfig) { cfg.Storage = sjs.MemoryStorage })
	c := openOnStream(t, stream)
	_, err := c.Publisher(t.Context(), mq.PublisherConfig{
		Topic:        newTopic("durable"),
		Requirements: []mq.Requirement{mq.RequireAtLeast(mq.FeatureDurableStorage, mq.Native)},
	})
	if err == nil {
		t.Fatal("a publisher requiring durable storage was accepted against a memory-backed stream")
	}
	if !errors.Is(err, mq.ErrUnsupported) {
		t.Errorf("the refusal reported %v, want ErrUnsupported", err)
	}
	// A file-backed stream meets it, which is what makes the refusal above a
	// fact about the deployment rather than about the driver.
	if _, err := openClient(t).Publisher(t.Context(), mq.PublisherConfig{
		Topic:        newTopic("durable"),
		Requirements: []mq.Requirement{mq.RequireAtLeast(mq.FeatureDurableStorage, mq.Native)},
	}); err != nil {
		t.Fatalf("a file-backed stream refused a durable requirement: %v", err)
	}
}

// TestDeadLetterClaimNamesItsCondition holds for the one claim whose
// condition is a configuration field: the note says whether this client has a
// destination, because a caller reading "conditional" needs to know which side
// of the condition it is on.
func TestDeadLetterClaimNamesItsCondition(t *testing.T) {
	without := openClient(t).Capabilities().Support(mq.FeatureDeadLetter)
	if without.Level != mq.Conditional {
		t.Fatalf("DeadLetter is advertised at %v, want conditional", without.Level)
	}
	if !strings.Contains(without.Note, "No destination is configured") {
		t.Errorf("the note does not say this client has no destination: %q", without.Note)
	}
	with := openClient(t, func(cfg *nq.Config) { cfg.DeadLetterTopic = "dlq.holding" }).
		Capabilities().Support(mq.FeatureDeadLetter)
	if !strings.Contains(with.Note, "This client routes to") {
		t.Errorf("the note does not name the destination: %q", with.Note)
	}
	if !strings.Contains(with.Note, "and only then sends +TERM") {
		t.Errorf("the note does not state the order the route depends on: %q", with.Note)
	}
}

// TestExactlyOnceDeliveryIsNotClaimed is the line between what JetStream markets
// and what the inventory names.
//
// Publication de-duplication is real and advertised. Exactly-once DELIVERY is
// not: a delivery whose lease expires is redelivered, so a handler may run
// twice. The claim is therefore unsupported, and the reason it cannot be proved
// negatively by the conformance kit is that the kit exercises
// ExactlyOnceDelivery with the de-duplication probe — which this broker passes.
// That is recorded in the maintenance notes and skipped with a reason in the report.
func TestExactlyOnceDeliveryIsNotClaimed(t *testing.T) {
	caps := openClient(t).Capabilities()
	if caps.Has(mq.FeatureExactlyOnceDelivery) {
		t.Error("ExactlyOnceDelivery is claimed: a lease that expires redelivers, so a handler may run twice")
	}
	if !caps.Has(mq.FeatureDeduplication) {
		t.Error("Deduplication is not claimed although Nats-Msg-Id works")
	}
	dedup := caps.Support(mq.FeatureDeduplication)
	if !strings.Contains(dedup.Note, "de-duplicates PUBLICATIONS and never deliveries") {
		t.Errorf("the de-duplication note does not draw the line a caller acts on: %q", dedup.Note)
	}
}

// TestCapabilityLimitsAreOnlyWhatIsKnown holds the rule that an unadvertised
// limit is never an overloaded zero.
func TestCapabilityLimitsAreOnlyWhatIsKnown(t *testing.T) {
	caps := openClient(t).Capabilities()
	if lim := caps.Limit(mq.LimitMaxMessageBytes); !lim.Known || lim.Value <= 0 {
		t.Errorf("MaxMessageBytes = %v: the server's own max_payload is the one limit this driver knows", lim)
	}
	for _, key := range []mq.LimitKey{
		mq.LimitMaxBatchMessages, mq.LimitMaxBatchBytes,
		mq.LimitMaxHeaderCount, mq.LimitMaxHeaderBytes,
		mq.LimitMaxDelay, mq.LimitMaxLease,
	} {
		if lim := caps.Limit(key); lim.Known {
			t.Errorf("limit %v is advertised as %v: the driver does not know it, and the specification forbids guessing", key, lim.Value)
		}
	}
}

// TestFactsAreReadable holds the evidence surface: a conditional claim that
// cannot be checked against its own inputs is a claim on trust.
func TestFactsAreReadable(t *testing.T) {
	b := openBackend(t, func(cfg *nq.Config) { cfg.DoubleAck = true; cfg.DuplicateWindow = time.Minute })
	facts := b.Facts()
	for _, want := range []string{
		"storage=file", "allowmsgttl=", "allowmsgschedules=",
		"schedulesconfigured=", "duplicates=1m0s", "maxpayload=", "doubleack=true",
	} {
		if !strings.Contains(facts, want) {
			t.Errorf("Facts() does not carry %q: %s", want, facts)
		}
	}
}

// TestInfoNamesTheProfile holds the driver names itself, its profile, the
// library behind it and the broker version, and every field it does not know is
// empty rather than guessed.
func TestInfoNamesTheProfile(t *testing.T) {
	c := openClient(t)
	info := c.Info()
	if info.Name != nq.DriverName {
		t.Errorf("Name = %q, want %q", info.Name, nq.DriverName)
	}
	if info.Profile != "jetstream" {
		t.Errorf("Profile = %q, want jetstream: it is what keeps this driver's answers apart from the Core driver's", info.Profile)
	}
	if info.ClientName != "github.com/nats-io/nats.go" {
		t.Errorf("ClientName = %q", info.ClientName)
	}
	if info.ClientVersion == "" {
		t.Error("ClientVersion is empty")
	}
	if info.BrokerVersion == "" {
		t.Error("BrokerVersion is empty: the client reports one and the specification asks for it")
	}
	if info.DriverVersion != "" {
		t.Errorf("DriverVersion = %q, want empty until the module is tagged", info.DriverVersion)
	}
	// Info and Health answer after Close, from any goroutine.
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if c.Info().Name != nq.DriverName {
		t.Error("a closed client stopped naming its driver")
	}
	if h := c.Health(); h.State != mq.HealthClosed {
		t.Errorf("a closed client reports health %v, want closed", h.State)
	}
}

// TestAdminIsUnsupported holds the answer for a backend with no topology
// surface, and the capability that says so. JetStream HAS an administrative API;
// this driver does not wrap it, and the honest answer is a refusal rather than a
// half-implementation.
func TestAdminIsUnsupported(t *testing.T) {
	c := openClient(t)
	if c.Capabilities().Has(mq.FeatureAdmin) {
		t.Error("FeatureAdmin is claimed although this driver implements no AdminBackend")
	}
	if _, err := c.Admin(); !errors.Is(err, mq.ErrUnsupported) {
		t.Errorf("Admin() reported %v, want ErrUnsupported", err)
	}
}

// TestHealthBecomesReadyAndThenClosed holds the state machine at the two
// transitions a test can make without breaking a link.
func TestHealthBecomesReadyAndThenClosed(t *testing.T) {
	b := openBackend(t)
	if got := b.Health().State; got != mq.HealthReady {
		t.Fatalf("a freshly opened backend reports health %v, want ready", got)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := b.Health().State; got != mq.HealthClosed {
		t.Errorf("a closed backend reports health %v, want closed", got)
	}
	if got := b.DegradedTransitions(); got != 0 {
		t.Errorf("a backend that never lost its link counted %d degraded transitions", got)
	}
}

// TestOpenRefusesAMissingStream is at the other end: without
// ManageStream the driver creates nothing, so a stream nobody provisioned is a
// refusal at Open and not a client that fails later.
func TestOpenRefusesAMissingStream(t *testing.T) {
	cfg := nq.Config{Addrs: []string{sharedAddr}, Stream: "NOSUCHSTREAM_B02"}
	_, err := nq.Open(t.Context(), cfg)
	if err == nil {
		t.Fatal("Open succeeded against a stream nobody created")
	}
	if mq.CodeOf(err) != mq.CodeNotFound {
		t.Errorf("the refusal reported %v (code %v), want NotFound", err, mq.CodeOf(err))
	}
}

// TestBorrowedConnectionSurvivesClose holds explicit ownership, both ways: iqmq
// never closes a connection it was not asked to close, and always closes the one
// it dialled.
func TestBorrowedConnectionSurvivesClose(t *testing.T) {
	nc := natsConn(t)
	name := streamName(t)
	cfg := nq.Config{
		Stream:        name,
		SubjectPrefix: strings.ToLower(name),
		ManageStream:  true,
	}
	c, err := nq.OpenWithClient(t.Context(), nc, driverkit.ClientBorrowed, cfg)
	if err != nil {
		t.Fatalf("OpenWithClient: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if nc.IsClosed() {
		t.Fatal("closing a client with a BORROWED connection closed the caller's connection")
	}
	owned, err := nq.OpenWithClient(t.Context(), nc, driverkit.ClientOwned, cfg)
	if err != nil {
		t.Fatalf("OpenWithClient (owned): %v", err)
	}
	if err := owned.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !nc.IsClosed() {
		t.Fatal("closing a client with an OWNED connection left it open")
	}
	if _, err := nq.OpenWithClient(t.Context(), nil, driverkit.ClientOwned, cfg); err == nil {
		t.Error("OpenWithClient accepted a nil connection")
	}
}

// TestBorrowedConnectionKeepsNoPublisherSubscription holds the other half of
// borrowing: the asynchronous publisher's reply subscription belongs to the
// client, so closing the client takes it off a connection the caller keeps.
func TestBorrowedConnectionKeepsNoPublisherSubscription(t *testing.T) {
	nc := natsConn(t)
	name := streamName(t)
	cfg := nq.Config{
		Stream:        name,
		SubjectPrefix: strings.ToLower(name),
		ManageStream:  true,
	}
	c, err := nq.OpenWithClient(t.Context(), nc, driverkit.ClientBorrowed, cfg)
	if err != nil {
		t.Fatalf("OpenWithClient: %v", err)
	}
	// The connection's own request multiplexer is the caller's, and opening
	// the client already made it.
	before := nc.NumSubscriptions()
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: "borrowed"})
	if err != nil {
		_ = c.Close()
		t.Fatalf("opening a publisher: %v", err)
	}
	done := make(chan struct{})
	if err := p.PublishAsync(t.Context(), &mq.Message{Body: []byte("x")}, func(mq.PublishResult) { close(done) }); err != nil {
		_ = c.Close()
		t.Fatalf("PublishAsync: %v", err)
	}
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		_ = c.Close()
		t.Fatal("the asynchronous callback did not run")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n := nc.NumSubscriptions(); n != before {
		t.Fatalf("the borrowed connection holds %d subscriptions after Close, want the %d it had before publishing", n, before)
	}
}

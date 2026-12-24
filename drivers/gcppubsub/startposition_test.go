package gcppubsub_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	gps "github.com/iqhive/iqmq/drivers/gcppubsub"
	"github.com/iqhive/iqmq/drivers/gcppubsub/internal/psapi"
	"github.com/iqhive/iqmq/drivers/gcppubsub/internal/psfake"
)

// TestStartEarliestOnANewSubscriptionIsRefused holds the driver to what a
// Pub/Sub subscription can read. Its backlog begins at its own creation, so a
// subscription the open creates reads nothing the topic was sent before
// unless the topic retains messages and the subscription seeks into them.
// OpenSource used to accept StartEarliest, create the subscription and read
// from there, which is StartLatest under another name: a consumer that asked
// for the topic's history received none of it and was told nothing. On a
// topic with no message retention it is refused with ErrUnsupported, before
// the subscription is created, and the refusal names the setting that would
// make it work.
//
// A subscription that exists has a position of its own, its backlog, and
// StartEarliest leaves it there; a new one opened at StartLatest begins at its
// creation, which is what that asks for.
func TestStartEarliestOnANewSubscriptionIsRefused(t *testing.T) {
	c, srv := scripted(t)
	topic := newTopic("earliest")
	ctx := context.Background()
	provision(t, c, topic, "existing")
	if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("history")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	late, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: mq.StartEarliest()})
	if err == nil {
		_ = late.Close()
	}
	if !errors.Is(err, mq.ErrUnsupported) {
		t.Fatalf("opening a new subscription at StartEarliest = %v, want ErrUnsupported: it reads from its own "+
			"creation, so none of the topic's history reaches it", err)
	}
	if !strings.Contains(err.Error(), "TopicRetention") {
		t.Errorf("the refusal does not name Config.TopicRetention, the setting that makes StartEarliest work: %v", err)
	}
	if subInfo(t, srv, topic, "late").Exists {
		t.Error("the refused open created the subscription anyway, so the next open at StartEarliest finds it and reads from its creation")
	}

	existing, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "existing", Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("opening an existing subscription at StartEarliest: %v", err)
	}
	defer func() { _ = existing.Close() }()
	if d := receiveOne(t, existing, 5*time.Second); string(d.Body) != "history" {
		t.Errorf("the existing subscription delivered %q, want the message in its backlog", d.Body)
	}

	fresh, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "fresh", Start: mq.StartLatest()})
	if err != nil {
		t.Fatalf("opening a new subscription at StartLatest: %v", err)
	}
	_ = fresh.Close()
}

// TestStartEarliestOnANewSubscriptionReadsWhatTheTopicRetains is the other
// half: on a topic with message retention a new subscription can read what was
// published before it existed, and StartEarliest is the request for exactly
// that. The topic here is provisioned with retention by somebody other than
// the driver, which is the case the driver has to find out about from the
// service rather than from its own configuration.
//
// The fake starts a new subscription with an empty backlog whatever the topic
// retains, as the managed service does, so the history arriving at all is the
// proof that the open sought back into the retention window. An existing
// subscription is left where it is: it already acknowledged "first", and
// StartEarliest must not hand it back.
func TestStartEarliestOnANewSubscriptionReadsWhatTheTopicRetains(t *testing.T) {
	c, srv := scripted(t)
	topic := newTopic("retained")
	srv.CreateRetainedTopic(topic, time.Hour)
	provision(t, c, topic, "existing")
	ctx := context.Background()
	if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("first")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	existing, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "existing"})
	if err != nil {
		t.Fatalf("opening the existing subscription: %v", err)
	}
	first := receiveOne(t, existing, 5*time.Second)
	if err := first.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	_ = existing.Close()

	late, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("opening a new subscription at StartEarliest on a topic that retains messages: %v", err)
	}
	defer func() { _ = late.Close() }()
	if d := receiveOne(t, late, 5*time.Second); string(d.Body) != "first" {
		t.Fatalf("the new subscription delivered %q, want \"first\", published before it existed", d.Body)
	}
	if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("second")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if d := receiveOne(t, late, 5*time.Second); string(d.Body) != "second" {
		t.Errorf("after its history the new subscription delivered %q, want \"second\"", d.Body)
	}

	again, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "existing", Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("opening the existing subscription at StartEarliest: %v", err)
	}
	defer func() { _ = again.Close() }()
	d := receiveOne(t, again, 5*time.Second)
	if string(d.Body) != "second" {
		t.Errorf("the existing subscription delivered %q, want \"second\": StartEarliest sought it back and handed "+
			"it a message it had already acknowledged", d.Body)
	}
}

// TestStartLatestOnARetainingTopicDoesNotReplay is the conformance kit's
// start/positions check on a topic with message retention, held here because
// the emulator cannot hold it there: it hands a new subscription on a
// retaining topic the retained messages at once, and the managed service,
// which this fake follows, does not. The emulator run therefore checks
// start/positions on a topic without retention. A topic that retains is no
// reason for StartLatest to seek, so a subscription opened there after a
// publication receives only what comes next.
func TestStartLatestOnARetainingTopicDoesNotReplay(t *testing.T) {
	c, srv := scripted(t, func(cfg *gps.Config) { cfg.TopicRetention = time.Hour })
	topic := newTopic("latest")
	srv.CreateRetainedTopic(topic, time.Hour)
	ctx := context.Background()
	if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	latest, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "latest", Start: mq.StartLatest()})
	if err != nil {
		t.Fatalf("opening a new subscription at StartLatest: %v", err)
	}
	defer func() { _ = latest.Close() }()
	receiveNone(t, latest, 200*time.Millisecond)
	if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("after")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if d := receiveOne(t, latest, 5*time.Second); string(d.Body) != "after" {
		t.Errorf("the StartLatest subscription delivered %q, want \"after\"", d.Body)
	}
}

// TestAFailedSeekLeavesNoSubscriptionBehind is the decision about the seek,
// the step that comes straight after the create. A subscription created for
// StartEarliest or StartAt whose seek failed reads from its own creation, and
// the next open would find it and accept it as an existing subscription, whose
// position a start leaves alone. So the open deletes what it created and
// reports the seek's failure, and a retry starts from nothing and gets the
// history. The create's own failure and what fails after the seek have tests
// of their own below.
func TestAFailedSeekLeavesNoSubscriptionBehind(t *testing.T) {
	forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
		c, srv := scripted(t)
		topic := newTopic("seekfail")
		srv.CreateRetainedTopic(topic, time.Hour)
		ctx := context.Background()
		if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("history")}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		boom := errors.New("the service refused the seek")
		srv.AdminErr = func(op, _ string) error {
			if op == "Seek" {
				return boom
			}
			return nil
		}

		late, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: start})
		if err == nil {
			_ = late.Close()
			t.Fatal("the open succeeded although the seek into the topic's retention failed: the subscription reads from its own creation")
		}
		if !errors.Is(err, boom) {
			t.Fatalf("the open failed with %v, want the seek's own failure", err)
		}
		if subInfo(t, srv, topic, "late").Exists {
			t.Fatal("the subscription whose seek failed was left in place; the next open would accept it as an " +
				"existing subscription and read from its creation")
		}

		srv.AdminErr = nil
		late, err = c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: start})
		if err != nil {
			t.Fatalf("retrying the open: %v", err)
		}
		defer func() { _ = late.Close() }()
		if d := receiveOne(t, late, 5*time.Second); string(d.Body) != "history" {
			t.Errorf("the retried open delivered %q, want the topic's history", d.Body)
		}
	})
}

// TestAFailedSeekWhoseCleanupFailsSaysSo is the path where the subscription
// cannot be taken back either. It then exists and reads from its creation,
// and the error has to say so in terms a caller can act on: it is a conflict
// rather than a retryable failure, because opening the subscription again does
// not seek it. The next open used to take it for an existing one and read none
// of the history, and gets the conflict again now.
func TestAFailedSeekWhoseCleanupFailsSaysSo(t *testing.T) {
	forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
		c, srv := scripted(t)
		topic := newTopic("seekstuck")
		srv.CreateRetainedTopic(topic, time.Hour)
		boom := errors.New("the service is refusing administration")
		srv.AdminErr = func(op, _ string) error {
			if op == "Seek" || op == "DeleteSubscription" {
				return boom
			}
			return nil
		}

		cfg := mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: start}
		_, err := c.Consumer(t.Context(), cfg)
		wantLeftBehind(t, err)
		if !errors.Is(err, boom) {
			t.Errorf("the open failed with %v, want it to carry the service's failure", err)
		}
		if !subInfo(t, srv, topic, "late").Exists {
			t.Error("the fake refused the deletion and the subscription is gone anyway; the test proves nothing")
		}
		srv.AdminErr = nil
		openLeftBehind(t, c, cfg)
	})
}

// forEachSeekingStart runs a test at each start position that a new
// subscription needs a seek for.
func forEachSeekingStart(t *testing.T, run func(t *testing.T, start mq.StartPosition)) {
	t.Helper()
	for name, start := range map[string]mq.StartPosition{
		"StartEarliest": mq.StartEarliest(),
		"StartAt":       mq.StartAt(time.Now().Add(-time.Minute)),
	} {
		t.Run(name, func(t *testing.T) { run(t, start) })
	}
}

// wantLeftBehind checks the error for a subscription that may exist without
// the seek its start position needs: a conflict, not retryable, that tells the
// caller to delete it.
func wantLeftBehind(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("the open took a subscription that may read from its creation, and said nothing")
	}
	if got := mq.CodeOf(err); got != mq.CodeConflict {
		t.Errorf("the open failed with code %v, want %v: the subscription exists in a state the start position cannot use: %v",
			got, mq.CodeConflict, err)
	}
	if mq.IsRetryable(err) {
		t.Error("the failure is reported as retryable, and a retry opens the half-made subscription as an existing one")
	}
	if !strings.Contains(err.Error(), "delete") {
		t.Errorf("the error does not tell the caller to delete the subscription: %v", err)
	}
}

// openLeftBehind opens a subscription that may be there without its seek, which
// has to end in the error of [wantLeftBehind].
func openLeftBehind(t *testing.T, c *mq.Client, cfg mq.ConsumerConfig) {
	t.Helper()
	_, err := c.Consumer(t.Context(), cfg)
	wantLeftBehind(t, err)
}

// TestACreateThatLandedTwiceIsStillSought covers the client library's own
// retry. CreateSubscription is retried on UNAVAILABLE, so a first attempt that
// created the subscription and lost its answer comes back as AlreadyExists.
// The open saw no subscription a moment before, so the subscription is at most
// moments old and it is sought all the same: not seeking it would leave this
// open reading from the subscription's creation and reporting success. What
// the open does NOT do is delete a subscription it cannot be sure it made, so
// a seek that fails there is the conflict above rather than a cleanup.
func TestACreateThatLandedTwiceIsStillSought(t *testing.T) {
	srv := psfake.New("iqmq-test")
	cfg := gps.Config{ProjectID: "iqmq-test", AutoCreate: true}
	b, err := gps.BackendWithAPI(context.Background(), createdThen{srv, psapi.ErrAlreadyExists}, driverkit.ClientOwned, cfg)
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	c := gps.ClientFor(b, cfg)
	t.Cleanup(func() { _ = c.Close() })
	topic := newTopic("landedtwice")
	srv.CreateRetainedTopic(topic, time.Hour)
	ctx := context.Background()
	if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("history")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	late, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("opening at StartEarliest when the create answered AlreadyExists: %v", err)
	}
	if d := receiveOne(t, late, 5*time.Second); string(d.Body) != "history" {
		t.Errorf("the subscription delivered %q, want the topic's history", d.Body)
	}
	_ = late.Close()

	boom := errors.New("the service refused the seek")
	srv.AdminErr = func(op, _ string) error {
		if op == "Seek" {
			return boom
		}
		return nil
	}
	other, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "other", Start: mq.StartEarliest()})
	if err == nil {
		_ = other.Close()
		t.Fatal("the open succeeded although the seek failed")
	}
	if got := mq.CodeOf(err); got != mq.CodeConflict || !errors.Is(err, boom) {
		t.Errorf("the open failed with %v (code %v), want a conflict carrying the seek's failure", err, got)
	}
	if !subInfo(t, srv, topic, "other").Exists {
		t.Error("the open deleted a subscription whose create answered AlreadyExists, which may be another consumer's")
	}
}

// TestTopicRetentionIsAppliedToTopicsThisDriverCreates holds Config's half of
// the option. A topic the driver creates, through Admin.EnsureTopic or
// AutoCreate on either side, gets the configured retention, and a new
// subscription opened at StartEarliest then reads what the topic retained.
// A topic that already exists is not reconfigured, the same rule Ensure
// keeps for subscriptions, so one without retention still refuses
// StartEarliest whatever the configuration says.
func TestTopicRetentionIsAppliedToTopicsThisDriverCreates(t *testing.T) {
	c, srv := scripted(t, func(cfg *gps.Config) { cfg.TopicRetention = 2 * time.Hour })
	ctx := context.Background()
	admin, err := c.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	ensured, published, plain := newTopic("ensured"), newTopic("published"), newTopic("plain")
	if err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: ensured}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	if err := c.Publish(ctx, published, &mq.Message{Body: []byte("history")}); err != nil {
		t.Fatalf("Publish with AutoCreate: %v", err)
	}
	srv.CreateTopic(plain)
	if err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: plain}); err != nil {
		t.Fatalf("EnsureTopic on an existing topic: %v", err)
	}
	for topic, want := range map[string]time.Duration{ensured: 2 * time.Hour, published: 2 * time.Hour, plain: 0} {
		got, err := srv.Admin().(psapi.TopicRetainer).TopicRetention(ctx, topic)
		if err != nil {
			t.Fatalf("TopicRetention(%s): %v", topic, err)
		}
		if got != want {
			t.Errorf("topic %s has retention %s, want %s", topic, got, want)
		}
	}

	late, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: published, Subscription: "late", Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("opening a new subscription at StartEarliest: %v", err)
	}
	defer func() { _ = late.Close() }()
	if d := receiveOne(t, late, 5*time.Second); string(d.Body) != "history" {
		t.Errorf("the new subscription delivered %q, want the history published before it existed", d.Body)
	}

	refused, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: plain, Subscription: "late", Start: mq.StartEarliest()})
	if err == nil {
		_ = refused.Close()
	}
	if !errors.Is(err, mq.ErrUnsupported) {
		t.Errorf("StartEarliest on an existing topic without retention = %v, want ErrUnsupported", err)
	}
}

// TestStartEarliestOnATopicThatDoesNotExistYet is the AutoCreate case with
// nothing provisioned: the open creates the topic with Config.TopicRetention
// and the subscription with it, and the subscription reads everything the
// topic will ever be sent. Without the option the open is refused before it
// creates anything, the topic included.
func TestStartEarliestOnATopicThatDoesNotExistYet(t *testing.T) {
	ctx := context.Background()
	c, _ := scripted(t, func(cfg *gps.Config) { cfg.TopicRetention = time.Hour })
	topic := newTopic("unborn")
	src, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "first", Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("opening at StartEarliest on a topic that does not exist yet: %v", err)
	}
	defer func() { _ = src.Close() }()
	if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("one")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if d := receiveOne(t, src, 5*time.Second); string(d.Body) != "one" {
		t.Errorf("delivered %q, want \"one\"", d.Body)
	}

	bare, bareSrv := scripted(t)
	other := newTopic("unborn-bare")
	refused, err := bare.Consumer(ctx, mq.ConsumerConfig{Topic: other, Subscription: "first", Start: mq.StartEarliest()})
	if err == nil {
		_ = refused.Close()
	}
	if !errors.Is(err, mq.ErrUnsupported) {
		t.Fatalf("StartEarliest without TopicRetention on a missing topic = %v, want ErrUnsupported", err)
	}
	if _, err := bareSrv.Admin().(psapi.TopicRetainer).TopicRetention(ctx, other); !errors.Is(err, psapi.ErrNotFound) {
		t.Errorf("the refused open created the topic (%v); it should refuse before it creates anything", err)
	}
}

// TestStartAtWithTopicRetentionIsASeek keeps FeatureSeekByTime in step with
// Replay. A topic with message retention lets any attached subscription seek
// back inside it, so on such a topic StartAt is a seek of the new subscription,
// and it reaches messages published before the subscription existed. What
// counts is the TOPIC's retention as the service reports it: a topic provisioned
// elsewhere with retention is enough with no setting at all, and
// Config.TopicRetention on its own is not enough for a topic that already
// exists without retention, because it applies only to topics this driver
// creates and the seek would reach nothing. Config.RetainAcked is not enough
// either: it keeps what a subscription has acknowledged, and a new one has
// acknowledged nothing, so StartAt with it alone began at the subscription's
// creation and said nothing.
func TestStartAtWithTopicRetentionIsASeek(t *testing.T) {
	ctx := context.Background()
	c, _ := scripted(t, func(cfg *gps.Config) { cfg.TopicRetention = time.Hour })
	topic := newTopic("startat")
	if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("history")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	src, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: mq.StartAt(time.Now().Add(-time.Minute))})
	if err != nil {
		t.Fatalf("StartAt with TopicRetention: %v", err)
	}
	defer func() { _ = src.Close() }()
	if d := receiveOne(t, src, 5*time.Second); string(d.Body) != "history" {
		t.Errorf("delivered %q, want the message published a moment before the subscription existed", d.Body)
	}

	bare, bareSrv := scripted(t)
	acked, ackedSrv := scripted(t, func(cfg *gps.Config) { cfg.RetainAcked, cfg.Retention = true, gps.MinRetention })
	for name, c := range map[string]*mq.Client{"no retention": bare, "RetainAcked alone": acked} {
		refused, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: mq.StartAt(time.Now())})
		if err == nil {
			_ = refused.Close()
		}
		if !errors.Is(err, mq.ErrUnsupported) {
			t.Errorf("StartAt on a new subscription with %s = %v, want ErrUnsupported", name, err)
		}
	}
	if subInfo(t, ackedSrv, topic, "late").Exists {
		t.Error("the refused open created the subscription anyway, so the next open at StartAt finds it and reads from its creation")
	}

	elsewhere := newTopic("startat-provisioned")
	bareSrv.CreateRetainedTopic(elsewhere, time.Hour)
	if err := bare.Publish(ctx, elsewhere, &mq.Message{Body: []byte("kept")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	kept, err := bare.Consumer(ctx, mq.ConsumerConfig{Topic: elsewhere, Subscription: "late", Start: mq.StartAt(time.Now().Add(-time.Minute))})
	if err != nil {
		t.Fatalf("StartAt on a topic provisioned elsewhere with retention, with no setting: %v", err)
	}
	defer func() { _ = kept.Close() }()
	if d := receiveOne(t, kept, 5*time.Second); string(d.Body) != "kept" {
		t.Errorf("delivered %q, want the message published before the subscription existed", d.Body)
	}

	configured, configuredSrv := scripted(t, func(cfg *gps.Config) { cfg.TopicRetention = time.Hour })
	plain := newTopic("startat-plain")
	configuredSrv.CreateTopic(plain)
	notKept, err := configured.Consumer(ctx, mq.ConsumerConfig{Topic: plain, Subscription: "late", Start: mq.StartAt(time.Now())})
	if err == nil {
		_ = notKept.Close()
	}
	if !errors.Is(err, mq.ErrUnsupported) {
		t.Errorf("StartAt with Config.TopicRetention on an existing topic WITHOUT retention = %v, want ErrUnsupported: "+
			"the setting does not reach a topic that already exists, and the seek would reach nothing", err)
	}
}

// TestStartAtLeavesAnExistingSubscriptionWhereItIs holds StartAt to what a
// start position is: where a subscription with no position of its own begins.
// The open used to seek every time, so a service that opened at "an hour ago"
// discarded, at each restart, whatever it had left unread for longer than an
// hour, with nothing logged, and one that opened at a fixed time received again
// everything it had acknowledged since. A subscription that exists keeps its
// position now, whether the driver may create one or not.
func TestStartAtLeavesAnExistingSubscriptionWhereItIs(t *testing.T) {
	for name, autoCreate := range map[string]bool{"with AutoCreate": true, "without AutoCreate": false} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			c, srv := scripted(t, func(cfg *gps.Config) { cfg.AutoCreate = autoCreate })
			topic := newTopic("keeps")
			srv.CreateRetainedTopic(topic, time.Hour)
			provision(t, c, topic, "billing")
			publish := func(body string) {
				t.Helper()
				if err := c.Publish(ctx, topic, &mq.Message{Body: []byte(body)}); err != nil {
					t.Fatalf("Publish(%s): %v", body, err)
				}
			}
			run := func(start mq.StartPosition, want int) []string {
				t.Helper()
				cons, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "billing", Start: start})
				if err != nil {
					t.Fatalf("opening the existing subscription at %v: %v", start, err)
				}
				defer func() { _ = cons.Close() }()
				return receiveBodies(t, cons, want)
			}

			beforeAll := time.Now()
			publish("handled")
			if got := run(mq.StartLatest(), 1); !slices.Equal(got, []string{"handled"}) {
				t.Fatalf("setup: the first run received %q", got)
			}
			publish("unread")
			time.Sleep(time.Millisecond)
			afterUnread := time.Now()
			publish("recent")

			got := run(mq.StartAt(afterUnread), 2)
			slices.Sort(got)
			if want := []string{"recent", "unread"}; !slices.Equal(got, want) {
				t.Errorf("a run opened at a time after an unread message received %q, want %q: the seek acknowledged "+
					"what nobody had read", got, want)
			}
			publish("next")
			if got, want := run(mq.StartAt(beforeAll), 1), []string{"next"}; !slices.Equal(got, want) {
				t.Errorf("a run opened at a time before everything received %q first, want %q: it was handed what it "+
					"had acknowledged", got, want)
			}
		})
	}
}

// TestStartAtOnAnExistingSubscriptionNeedsNoRetention is the check that goes
// with the seek. The topic's retention is what a seek reaches back into, and an
// open that seeks nothing has no use for it: StartAt on a subscription that
// exists opens on a topic that retains nothing, and over a client arm that
// cannot read a topic's retention, as StartEarliest does.
func TestStartAtOnAnExistingSubscriptionNeedsNoRetention(t *testing.T) {
	ctx := context.Background()
	for _, autoCreate := range []bool{true, false} {
		for _, retainer := range []bool{true, false} {
			t.Run(fmt.Sprintf("AutoCreate %v, an arm that reads retention %v", autoCreate, retainer), func(t *testing.T) {
				srv := psfake.New("iqmq-test")
				var api psapi.Client = srv
				if !retainer {
					api = withoutRetainer{srv}
				}
				cfg := gps.Config{ProjectID: "iqmq-test", AutoCreate: autoCreate}
				b, err := gps.BackendWithAPI(ctx, api, driverkit.ClientOwned, cfg)
				if err != nil {
					t.Fatalf("BackendWithAPI: %v", err)
				}
				c := gps.ClientFor(b, cfg)
				t.Cleanup(func() { _ = c.Close() })
				topic := newTopic("plainkeeps")
				srv.CreateTopic(topic)
				provision(t, c, topic, "billing")
				if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("unread")}); err != nil {
					t.Fatalf("Publish: %v", err)
				}

				calls := adminCalls(srv)
				cons, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "billing", Start: mq.StartAt(time.Now())})
				if err != nil {
					t.Fatalf("StartAt on an existing subscription of a topic without retention: %v", err)
				}
				defer func() { _ = cons.Close() }()
				if d := receiveOne(t, cons, 5*time.Second); string(d.Body) != "unread" {
					t.Errorf("delivered %q, want the message in its backlog", d.Body)
				}
				for _, op := range calls() {
					if op == "Seek" || op == "TopicRetention" {
						t.Errorf("the open of an existing subscription made a %s call; it made %q", op, calls())
					}
				}
			})
		}
	}
}

// TestAnOpenAnotherProcessOvertookSeeksNothing is two processes opening one new
// subscription at once, each at its own time. Both find it missing, one creates
// it and seeks it to its time, and the other's create answers AlreadyExists.
// The second used to seek it again, to its own later time, which acknowledged
// the messages in between that the first had not read. Nothing tells the driver
// where the other process put the subscription, so it leaves it there.
func TestAnOpenAnotherProcessOvertookSeeksNothing(t *testing.T) {
	ctx := context.Background()
	srv := psfake.New("iqmq-test")
	first := clientOver(t, srv)
	topic := newTopic("overtaken")
	srv.CreateRetainedTopic(topic, time.Hour)
	publish := func(body string) time.Time {
		t.Helper()
		if err := first.Publish(ctx, topic, &mq.Message{Body: []byte(body)}); err != nil {
			t.Fatalf("Publish(%s): %v", body, err)
		}
		time.Sleep(time.Millisecond)
		return time.Now()
	}
	firstsTime := publish("before both")
	secondsTime := publish("between")
	publish("after both")

	var once sync.Once
	cfg := gps.Config{ProjectID: "iqmq-test", AutoCreate: true}
	b, err := gps.BackendWithAPI(ctx, overtaken{Server: srv, first: func() {
		once.Do(func() {
			cons, err := first.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "shared", Start: mq.StartAt(firstsTime)})
			if err != nil {
				t.Errorf("the first process's open: %v", err)
				return
			}
			// Closed at once, so that everything unread is the second's to
			// receive.
			_ = cons.Close()
		})
	}}, driverkit.ClientBorrowed, cfg)
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	second := gps.ClientFor(b, cfg)
	t.Cleanup(func() { _ = second.Close() })

	cons, err := second.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "shared", Start: mq.StartAt(secondsTime)})
	if err != nil {
		t.Fatalf("the second process's open: %v", err)
	}
	defer func() { _ = cons.Close() }()
	got := receiveBodies(t, cons, 2)
	slices.Sort(got)
	if want := []string{"after both", "between"}; !slices.Equal(got, want) {
		t.Errorf("received %q, want the two published after the first's start time, %q: the second open's seek "+
			"discarded what nobody had read", got, want)
	}
}

// TestAStartAtThatCannotTellWhoseSubscriptionItFoundSaysSo is the create the
// client library sends again after losing the answer to the first. The second
// answers AlreadyExists, which is also what a subscription another process has
// just made answers. Seeking the other process's could discard what it has not
// read, and leaving this open's own would read from its creation and say
// nothing, so the open does neither: it reports a conflict that says what to do,
// and so does the next one at a start position. One without a start position
// takes the subscription as it is. An arm that cannot say whether its library
// repeated the create is taken to have done so.
func TestAStartAtThatCannotTellWhoseSubscriptionItFoundSaysSo(t *testing.T) {
	ctx := context.Background()
	for name, api := range map[string]func(*psfake.Server) psapi.Client{
		"a repeated create":               func(s *psfake.Server) psapi.Client { return landedTwice{s} },
		"an arm that cannot say":          func(s *psfake.Server) psapi.Client { return createdThen{s, psapi.ErrAlreadyExists} },
		"and the read after it fails too": func(s *psfake.Server) psapi.Client { return landedTwice{s} },
	} {
		t.Run(name, func(t *testing.T) {
			srv := psfake.New("iqmq-test")
			cfg := gps.Config{ProjectID: "iqmq-test", AutoCreate: true}
			b, err := gps.BackendWithAPI(ctx, api(srv), driverkit.ClientOwned, cfg)
			if err != nil {
				t.Fatalf("BackendWithAPI: %v", err)
			}
			c := gps.ClientFor(b, cfg)
			t.Cleanup(func() { _ = c.Close() })
			topic := newTopic("whose")
			srv.CreateRetainedTopic(topic, time.Hour)

			var mu sync.Mutex
			var ops []string
			srv.AdminErr = func(op, _ string) error {
				mu.Lock()
				defer mu.Unlock()
				ops = append(ops, op)
				if op == "GetSubscription" && slices.Contains(ops, "CreateSubscription") && strings.Contains(name, "read") {
					return status.Error(codes.Unavailable, "unavailable after the create")
				}
				return nil
			}
			late := mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: mq.StartAt(time.Now().Add(-time.Minute))}
			openLeftBehind(t, c, late)
			mu.Lock()
			for _, op := range ops {
				if op == "Seek" || op == "DeleteSubscription" {
					t.Errorf("the open made a %s call on a subscription that may be another process's", op)
				}
			}
			mu.Unlock()
			srv.AdminErr = nil
			openLeftBehind(t, c, late)
			late.Start = mq.StartLatest()
			cons, err := c.Consumer(ctx, late)
			if err != nil {
				t.Fatalf("opening the subscription without a start position: %v", err)
			}
			_ = cons.Close()
		})
	}
}

// TestAFailureAfterTheCreateLeavesNothingTheRetryMisreads is the review
// finding, held as a test. The open used to create the subscription, read it
// back with GetSubscription, and only then seek, cleaning up after the seek
// alone. A GetSubscription that failed in between (UNAVAILABLE here, or the
// caller's own deadline) returned a retryable error and left the subscription
// behind un-sought, and the retry took it for an existing one and read from
// its creation. The seek now comes straight after the create, so whatever
// fails afterwards leaves a subscription whose backlog is the history.
func TestAFailureAfterTheCreateLeavesNothingTheRetryMisreads(t *testing.T) {
	c, srv := scripted(t)
	topic := newTopic("getafter")
	srv.CreateRetainedTopic(topic, time.Hour)
	ctx := context.Background()
	if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("history")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	var mu sync.Mutex
	created := false
	srv.AdminErr = func(op, _ string) error {
		mu.Lock()
		defer mu.Unlock()
		switch op {
		case "CreateSubscription":
			created = true
		case "GetSubscription":
			if created {
				return status.Error(codes.Unavailable, "unavailable after the create")
			}
		}
		return nil
	}
	late, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: mq.StartEarliest()})
	if err == nil {
		_ = late.Close()
		t.Fatal("the open succeeded although its GetSubscription failed")
	}
	srv.AdminErr = nil

	late, err = c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("retrying the open: %v", err)
	}
	defer func() { _ = late.Close() }()
	if d := receiveOne(t, late, 5*time.Second); string(d.Body) != "history" {
		t.Errorf("the retried open delivered %q, want the topic's history", d.Body)
	}
}

// TestACreateThatLandedWithoutAnAnswerIsReported is the create that failed after
// the service made the subscription. What is there may be this open's own, or
// one another process made in the meantime and is reading, and nothing tells the
// two apart, so the open deletes nothing: it reports a conflict that says what
// to do, and so does the next open, which used to take the subscription for an
// existing one. A subscription the open cannot look for is reported the same
// way.
func TestACreateThatLandedWithoutAnAnswerIsReported(t *testing.T) {
	for name, looks := range map[string]bool{"and is found": true, "and cannot be looked for": false} {
		t.Run(name, func(t *testing.T) {
			forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
				srv := psfake.New("iqmq-test")
				lost := status.Error(codes.Unavailable, "the answer was lost")
				refused := status.Error(codes.Unavailable, "the service is unavailable")
				var once sync.Once
				c := overCreates(t, srv, func(_ context.Context, land func() error) error {
					err := land()
					once.Do(func() {
						err = lost
						if !looks {
							srv.AdminErr = func(op, _ string) error {
								if op == "GetSubscription" {
									return refused
								}
								return nil
							}
						}
					})
					return err
				})
				topic := retainedWithHistory(t, c, srv)
				cfg := mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: start}

				_, err := c.Consumer(t.Context(), cfg)
				wantLeftBehind(t, err)
				if !errors.Is(err, lost) || errors.Is(err, refused) == looks {
					t.Errorf("the open failed with %v, want the create's failure, and the look's when that failed too", err)
				}
				srv.AdminErr = nil
				if !subInfo(t, srv, topic, "late").Exists {
					t.Fatal("the open deleted a subscription it cannot know to be its own")
				}
				openLeftBehind(t, c, cfg)

				admin, err := c.Admin()
				if err != nil {
					t.Fatalf("Admin: %v", err)
				}
				if err := admin.DeleteSubscription(t.Context(), topic, "late"); err != nil {
					t.Fatalf("DeleteSubscription: %v", err)
				}
				cons, err := c.Consumer(t.Context(), cfg)
				if err != nil {
					t.Fatalf("opening again once the subscription was deleted: %v", err)
				}
				defer func() { _ = cons.Close() }()
				if d := receiveOne(t, cons, 5*time.Second); string(d.Body) != "history" {
					t.Errorf("the open after the deletion delivered %q, want the history", d.Body)
				}
			})
		})
	}
}

// TestARefusedCreateIsReportedAsItself is the other side of the clean-up. A
// create the service refused (a filter it cannot parse, here) made nothing, so
// there is nothing to delete: the open returns the refusal as it is. Deleting
// anyway could only go wrong, either into a misleading conflict when the
// principal may not delete subscriptions, which is the case here, or by
// removing a subscription another consumer's open created a moment before.
func TestARefusedCreateIsReportedAsItself(t *testing.T) {
	c, srv := scripted(t)
	topic := newTopic("refusedcreate")
	srv.CreateRetainedTopic(topic, time.Hour)
	var mu sync.Mutex
	deletes := 0
	srv.AdminErr = func(op, _ string) error {
		mu.Lock()
		defer mu.Unlock()
		switch op {
		case "CreateSubscription":
			return status.Error(codes.InvalidArgument, "the filter does not parse")
		case "DeleteSubscription":
			deletes++
			return status.Error(codes.PermissionDenied, "the principal may not delete subscriptions")
		}
		return nil
	}
	src, err := c.Consumer(context.Background(), mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: mq.StartEarliest()})
	if err == nil {
		_ = src.Close()
		t.Fatal("the open succeeded although its create was refused")
	}
	if got := mq.CodeOf(err); got != mq.CodeInvalidArgument {
		t.Errorf("the open failed with code %v, want the create's own %v: %v", got, mq.CodeInvalidArgument, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if deletes != 0 {
		t.Errorf("the open tried to delete after a refused create (%d times), which made nothing to delete", deletes)
	}
}

// TestStartEarliestWithoutAutoCreateIsStillNotFound keeps the refusal for a
// missing subscription what it was. With AutoCreate off nothing is created,
// so nothing can be left half-made, and a subscription that is not there is
// CodeNotFound rather than a conflict, even on a topic that retains.
func TestStartEarliestWithoutAutoCreateIsStillNotFound(t *testing.T) {
	c, srv := scripted(t, func(cfg *gps.Config) { cfg.AutoCreate = false })
	topic := newTopic("noautocreate")
	srv.CreateRetainedTopic(topic, time.Hour)
	src, err := c.Consumer(context.Background(), mq.ConsumerConfig{Topic: topic, Subscription: "missing", Start: mq.StartEarliest()})
	if err == nil {
		_ = src.Close()
		t.Fatal("the open of a missing subscription with AutoCreate off succeeded")
	}
	if !mq.IsSubscriptionNotFound(err) {
		t.Errorf("the open failed with %v (code %v), want the subscription reported missing", err, mq.CodeOf(err))
	}
}

// TestAClockAheadOfTheServiceStillReadsTheHistory is the second review
// finding. The seek used to target now less the topic's retention by
// Config.Clock, so a clock two hours ahead with an hour of retention sought
// past every message and the open succeeded reading nothing. The target is now
// a month before the wall clock, before any window the service allows.
func TestAClockAheadOfTheServiceStillReadsTheHistory(t *testing.T) {
	clk := &testClock{}
	clk.set(time.Now().Add(2 * time.Hour))
	c, srv := scripted(t, func(cfg *gps.Config) { cfg.Clock = clk })
	topic := newTopic("clockahead")
	srv.CreateRetainedTopic(topic, time.Hour)
	ctx := context.Background()
	if err := c.Publish(ctx, topic, &mq.Message{Body: []byte("history")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	late, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("opening at StartEarliest: %v", err)
	}
	defer func() { _ = late.Close() }()
	if d := receiveOne(t, late, 5*time.Second); string(d.Body) != "history" {
		t.Errorf("delivered %q, want the history", d.Body)
	}
}

// TestAnArmWithoutTopicRetentionRefusesWhatNeedsIt is the compatibility
// half. drivers/gcppubsub/v1compat up to v1.1.1 implements psapi.Admin and
// not psapi.TopicRetainer, and it has to go on compiling and working against
// this driver. What needs a topic's retention is refused with an error that
// names the upgrade; everything else, StartEarliest and StartAt on an existing
// subscription included, works.
func TestAnArmWithoutTopicRetentionRefusesWhatNeedsIt(t *testing.T) {
	ctx := context.Background()
	srv := psfake.New("iqmq-test")
	t.Cleanup(func() { _ = srv.Close() })
	open := func(cfg gps.Config) (*mq.Client, error) {
		b, err := gps.BackendWithAPI(ctx, withoutRetainer{srv}, driverkit.ClientBorrowed, cfg)
		if err != nil {
			return nil, err
		}
		c := gps.ClientFor(b, cfg)
		t.Cleanup(func() { _ = c.Close() })
		return c, nil
	}
	_, err := open(gps.Config{ProjectID: "iqmq-test", AutoCreate: true, TopicRetention: time.Hour})
	if !errors.Is(err, mq.ErrUnsupported) || !strings.Contains(err.Error(), "v1compat") {
		t.Fatalf("opening with TopicRetention over an arm without it = %v, want ErrUnsupported naming the v1compat upgrade", err)
	}

	c, err := open(gps.Config{ProjectID: "iqmq-test", AutoCreate: true})
	if err != nil {
		t.Fatalf("opening without TopicRetention: %v", err)
	}
	topic := newTopic("oldarm")
	srv.CreateRetainedTopic(topic, time.Hour)
	provision(t, c, topic, "existing")
	for _, start := range []mq.StartPosition{mq.StartEarliest(), mq.StartAt(time.Now())} {
		refused, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: start})
		if err == nil {
			_ = refused.Close()
		}
		if !errors.Is(err, mq.ErrUnsupported) || !strings.Contains(err.Error(), "v1compat") {
			t.Errorf("%v on a new subscription over an arm without topic retention = %v, want ErrUnsupported naming the upgrade", start.Kind(), err)
		}
	}
	existing, err := c.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "existing", Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("StartEarliest on an existing subscription: %v", err)
	}
	_ = existing.Close()

	retaining, err := open(gps.Config{ProjectID: "iqmq-test", AutoCreate: true, RetainAcked: true, Retention: gps.MinRetention})
	if err != nil {
		t.Fatalf("opening with RetainAcked: %v", err)
	}
	sought, err := retaining.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "existing", Start: mq.StartAt(time.Now())})
	if err != nil {
		t.Fatalf("StartAt with RetainAcked over an arm without topic retention: %v", err)
	}
	_ = sought.Close()
}

// TestTopicRetentionThroughTheV2Client runs the option through the real client
// library against pstest, which keeps a topic's retention and reports it back:
// the scripted fake proves what the driver decides, and this proves that the
// v2 arm's CreateRetainedTopic, TopicRetention and Seek carry it to a
// service. A topic created with Config.TopicRetention lets a new subscription
// open at StartEarliest, and one created without it does not. Nothing is
// published before the seek, because pstest's own Seek does not keep a
// replayed message's body.
func TestTopicRetentionThroughTheV2Client(t *testing.T) {
	l := newLive(t)
	retaining := l.open(t, func(cfg *gps.Config) { cfg.TopicRetention = time.Hour })
	plain := l.open(t)
	ctx := context.Background()
	kept, bare := newTopic("v2-kept"), newTopic("v2-bare")
	for c, topic := range map[*mq.Client]string{retaining: kept, plain: bare} {
		admin, err := c.Admin()
		if err != nil {
			t.Fatalf("Admin: %v", err)
		}
		if err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: topic}); err != nil {
			t.Fatalf("EnsureTopic(%s): %v", topic, err)
		}
	}

	src, err := plain.Consumer(ctx, mq.ConsumerConfig{Topic: kept, Subscription: "late", Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("StartEarliest on a topic created with an hour's retention, through a client that configures none: %v", err)
	}
	defer func() { _ = src.Close() }()
	if err := plain.Publish(ctx, kept, &mq.Message{Body: []byte("after")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if d := receiveOne(t, src, 10*time.Second); string(d.Body) != "after" {
		t.Errorf("delivered %q, want \"after\"", d.Body)
	}

	refused, err := retaining.Consumer(ctx, mq.ConsumerConfig{Topic: bare, Subscription: "late", Start: mq.StartEarliest()})
	if err == nil {
		_ = refused.Close()
	}
	if !errors.Is(err, mq.ErrUnsupported) {
		t.Errorf("StartEarliest on a topic created without retention = %v, want ErrUnsupported", err)
	}
}

// createdThen is the fake with a CreateSubscription that creates the
// subscription and then answers err. AlreadyExists is what the client
// library's retry of a create whose first attempt landed looks like to the
// driver.
type createdThen struct {
	*psfake.Server
	err error
}

// Admin is the fake's administration with that create, and with the fake's
// topic retention, which an Admin wrapped alone would hide.
func (c createdThen) Admin() psapi.Admin {
	a := c.Server.Admin()
	r, _ := a.(psapi.TopicRetainer)
	return createdThenAdmin{Admin: a, TopicRetainer: r, err: c.err}
}

// createdThenAdmin is the administration surface of [createdThen].
type createdThenAdmin struct {
	psapi.Admin
	psapi.TopicRetainer
	err error
}

// CreateSubscription creates the subscription and then answers the error.
func (a createdThenAdmin) CreateSubscription(ctx context.Context, spec psapi.SubscriptionSpec) error {
	if err := a.Admin.CreateSubscription(ctx, spec); err != nil {
		return err
	}
	return a.err
}

// withoutRetainer is the fake as drivers/gcppubsub/v1compat up to v1.1.1
// presents itself: an administration surface with no topic retention.
type withoutRetainer struct{ *psfake.Server }

// Admin is the fake's administration with everything but psapi.Admin hidden.
func (w withoutRetainer) Admin() psapi.Admin { return adminOnly{w.Server.Admin()} }

// adminOnly is psapi.Admin and nothing else.
type adminOnly struct{ psapi.Admin }

// landedTwice is the fake as the driver sees it when the client library sent a
// create twice, because the answer to the first was lost, and the second found
// what the first had made: the create answers AlreadyExists, and the arm says
// that it was repeated.
type landedTwice struct{ *psfake.Server }

// Admin is the fake's administration with that create.
func (l landedTwice) Admin() psapi.Admin {
	a := l.Server.Admin()
	r, _ := a.(psapi.TopicRetainer)
	return landedTwiceAdmin{Admin: a, TopicRetainer: r}
}

// landedTwiceAdmin is the administration surface of [landedTwice].
type landedTwiceAdmin struct {
	psapi.Admin
	psapi.TopicRetainer
}

// CreateSubscription creates the subscription and answers that it exists.
func (a landedTwiceAdmin) CreateSubscription(ctx context.Context, spec psapi.SubscriptionSpec) error {
	if err := a.Admin.CreateSubscription(ctx, spec); err != nil {
		return err
	}
	return psapi.ErrAlreadyExists
}

// CreateSubscriptionReported is that, and says the request was sent twice.
func (a landedTwiceAdmin) CreateSubscriptionReported(ctx context.Context, spec psapi.SubscriptionSpec) (int, error) {
	return 2, a.CreateSubscription(ctx, spec)
}

// overtaken is the fake as the driver sees it when another process creates the
// subscription after this open has found it missing: first runs ahead of every
// create this client sends, and each is sent once.
type overtaken struct {
	*psfake.Server
	first func()
}

// Admin is the fake's administration with that create.
func (o overtaken) Admin() psapi.Admin {
	a := o.Server.Admin()
	r, _ := a.(psapi.TopicRetainer)
	return overtakenAdmin{Admin: a, TopicRetainer: r, first: o.first}
}

// overtakenAdmin is the administration surface of [overtaken].
type overtakenAdmin struct {
	psapi.Admin
	psapi.TopicRetainer
	first func()
}

// CreateSubscription lets the other process in and then sends the create.
func (a overtakenAdmin) CreateSubscription(ctx context.Context, spec psapi.SubscriptionSpec) error {
	a.first()
	return a.Admin.CreateSubscription(ctx, spec)
}

// CreateSubscriptionReported is that, and says the request was sent once.
func (a overtakenAdmin) CreateSubscriptionReported(ctx context.Context, spec psapi.SubscriptionSpec) (int, error) {
	return 1, a.CreateSubscription(ctx, spec)
}

// receiveBodies receives and acknowledges up to n messages, stopping early when
// none arrives for five seconds, and returns their bodies.
func receiveBodies(t *testing.T, c *mq.ConsumerHandle, n int) []string {
	t.Helper()
	got := make([]string, 0, n)
	dst := make([]mq.Delivery, 1)
	for len(got) < n {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		k, err := c.Receive(ctx, dst)
		cancel()
		if k == 0 {
			t.Logf("no more messages after %q: %v", got, err)
			break
		}
		got = append(got, string(dst[0].Body))
		if err := dst[0].Ack(); err != nil {
			t.Fatalf("Ack(%s): %v", dst[0].Body, err)
		}
	}
	return got
}

// adminCalls records the administration calls the fake answers from now on, by
// name.
func adminCalls(srv *psfake.Server) func() []string {
	var mu sync.Mutex
	var ops []string
	srv.AdminErr = func(op, _ string) error {
		mu.Lock()
		defer mu.Unlock()
		ops = append(ops, op)
		return nil
	}
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(ops)
	}
}

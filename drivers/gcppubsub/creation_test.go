package gcppubsub_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	gps "github.com/iqhive/iqmq/drivers/gcppubsub"
	"github.com/iqhive/iqmq/drivers/gcppubsub/internal/psapi"
	"github.com/iqhive/iqmq/drivers/gcppubsub/internal/psfake"
)

// TestAnOpenItsCallerGaveUpOnIsFinished is a consumer told to stop, or out of
// time, while the service is still working on the create of its subscription.
// The caller gets its error at once, and the subscription still gets its seek.
// The open used to delete by name what the create might have left: the deletion
// found nothing yet, the create landed after it, and the next open read the
// subscription from its creation and said nothing.
func TestAnOpenItsCallerGaveUpOnIsFinished(t *testing.T) {
	for _, gaveUp := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(gaveUp.Error(), func(t *testing.T) {
			forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
				srv, held := psfake.New("iqmq-test"), newHeldCreate(t)
				c := overCreates(t, srv, held.create)
				topic := retainedWithHistory(t, c, srv)
				cfg := mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: start}

				ctx, end := contextEndedBy(t, gaveUp)
				go func() { <-held.arrived; end() }()
				if _, err := c.Consumer(ctx, cfg); !errors.Is(err, gaveUp) {
					t.Errorf("the open whose caller gave up = %v, want its context's error", err)
				}

				held.release()
				<-held.landed
				cons, err := c.Consumer(t.Context(), cfg)
				if err != nil {
					t.Fatalf("opening again after the create landed: %v", err)
				}
				defer func() { _ = cons.Close() }()
				if d := receiveOne(t, cons, 5*time.Second); string(d.Body) != "history" {
					t.Errorf("delivered %q, want the history", d.Body)
				}
			})
		})
	}
}

// TestAnOpenWaitsForACreationUnderWay is a second open of the subscription
// while the first is still making it. It waits, whatever start it asks for, and
// under its own context: used before the seek, the subscription reads from its
// creation, and one whose seek then fails is deleted. An open without a start
// position must not send a create of its own either, which could land first and
// leave the first open with a subscription it may not seek.
func TestAnOpenWaitsForACreationUnderWay(t *testing.T) {
	forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
		srv, held := psfake.New("iqmq-test"), newHeldCreate(t)
		c := overCreates(t, srv, held.create)
		topic := retainedWithHistory(t, c, srv)
		calls := adminCalls(srv)
		open := func(ctx context.Context, start mq.StartPosition) <-chan error {
			return openBeside(ctx, c, mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: start})
		}

		first := open(t.Context(), start)
		<-held.arrived
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		if err := <-open(ctx, start); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("a waiting open whose own context ended = %v, want its context's error", err)
		}
		waiting := []<-chan error{open(t.Context(), start), open(t.Context(), mq.StartLatest())}
		select {
		case err := <-waiting[0]:
			t.Fatalf("a second open at a start position did not wait: %v", err)
		case err := <-waiting[1]:
			t.Fatalf("a second open without a start position did not wait: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		held.release()
		for _, opened := range append(waiting, first) {
			if err := <-opened; err != nil {
				t.Errorf("an open failed: %v", err)
			}
		}
		ops := calls()
		sought := slices.Index(ops, "Seek")
		if sought < 0 || slices.Contains(ops[sought+1:], "Seek") {
			t.Fatalf("the opens made the calls %q, want one Seek", ops)
		}
		if made := slices.Index(ops, "CreateSubscription"); slices.Contains(ops[made+1:sought], "CreateSubscription") {
			t.Errorf("the opens made the calls %q: a second create was sent before the first was sought", ops)
		}
	})
}

// TestAnOpenWithoutAStartPositionWaitsForAnothersSeek is one whose own create
// was on its way when another open made the subscription. What its create finds
// there is not ready yet: used now, it reads from its creation.
func TestAnOpenWithoutAStartPositionWaitsForAnothersSeek(t *testing.T) {
	forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
		srv, create, seek := psfake.New("iqmq-test"), newGate(), newGate()
		c := overService(t, scriptedService{Server: srv, sent: 1, script: func(ctx context.Context, op string, do func() error) error {
			switch op {
			case "CreateSubscription":
				create.hold(ctx)
			case "Seek":
				seek.hold(ctx)
			}
			return do()
		}})
		cfg := mq.ConsumerConfig{Topic: retainedWithHistory(t, c, srv), Subscription: "late", Start: mq.StartLatest()}
		latest := openBeside(t.Context(), c, cfg)
		<-create.reached
		cfg.Start = start
		first := openBeside(t.Context(), c, cfg)
		<-seek.reached
		close(create.open)
		select {
		case err := <-latest:
			t.Fatalf("the open did not wait for the subscription to be sought: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		close(seek.open)
		for _, opened := range []<-chan error{first, latest} {
			if err := <-opened; err != nil {
				t.Errorf("an open failed: %v", err)
			}
		}
	})
}

// TestAnOpenOvertakenByACreationLooksAgain is an open that is slow to get the
// answer to its look, while another open on the client makes the subscription
// from start to finish. What the look found is no longer so. Going by it, the
// open sought a subscription a second time, which hands its consumer everything
// again, reported a conflict about one its own client had sought, or consumed
// from one that was gone. A create that was refused has made nothing, and sends
// nobody back: a slow open would go on looking for as long as others on the
// client kept trying.
func TestAnOpenOvertakenByACreationLooksAgain(t *testing.T) {
	for _, tc := range []struct {
		name string
		// sent is how many times the client library says it sent a create.
		sent int
		// deleted has the subscription there at the look. Another process
		// deletes it, and the open that makes it again cannot seek it.
		deleted bool
		// refused has the service refuse the other open's create, and accept the
		// slow one's.
		refused bool
		// others has the other open make another subscription, which is no
		// reason to look again.
		others bool
		// reads and seeks are what the two opens send between them.
		reads, seeks int32
	}{
		{name: "missing, and made since", sent: 1, reads: 4, seeks: 1},
		{name: "missing, and made since, over an arm that cannot say how often it sent a create", reads: 4, seeks: 1},
		{name: "there, and deleted since", sent: 1, deleted: true, reads: 4, seeks: 2},
		{name: "missing, and a create of it refused since", sent: 1, refused: true, reads: 3, seeks: 1},
		{name: "missing, and another one made since", sent: 1, others: true, reads: 4, seeks: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
				srv, look := psfake.New("iqmq-test"), newGate()
				var reads, creates, seeks atomic.Int32
				c := overService(t, scriptedService{Server: srv, sent: tc.sent, script: func(ctx context.Context, op string, do func() error) error {
					if op == "CreateSubscription" && creates.Add(1) == 1 && tc.refused {
						return status.Error(codes.PermissionDenied, "injected: may not create")
					}
					if op == "Seek" && seeks.Add(1) == 1 && tc.deleted {
						return status.Error(codes.PermissionDenied, "injected: may not seek")
					}
					err := do()
					if op == "GetSubscription" {
						reads.Add(1)
						look.hold(ctx)
					}
					return err
				}})
				cfg := mq.ConsumerConfig{Topic: retainedWithHistory(t, c, srv), Subscription: "late", Start: start}
				another := overService(t, scriptedService{Server: srv, sent: 1})
				if tc.deleted {
					provision(t, another, cfg.Topic, cfg.Subscription)
				}

				slow := openBeside(t.Context(), c, cfg)
				<-look.reached
				if tc.deleted {
					if err := deleteThrough(t, another, cfg); err != nil {
						t.Fatalf("DeleteSubscription: %v", err)
					}
				}
				meanwhile := cfg
				if tc.others {
					meanwhile.Subscription = "another"
				}
				cons, err := c.Consumer(t.Context(), meanwhile)
				if (tc.deleted || tc.refused) != (err != nil) {
					t.Fatalf("setup: the open that overtook the slow one = %v", err)
				}
				if err == nil {
					defer func() { _ = cons.Close() }()
				}
				close(look.open)
				if err := <-slow; err != nil {
					t.Errorf("the slow open = %v, want the subscription the client made", err)
				}
				if !subInfo(t, srv, cfg.Topic, cfg.Subscription).Exists {
					t.Error("the slow open took a subscription that is not there")
				}
				if r, s := reads.Load(), seeks.Load(); r != tc.reads || s != tc.seeks {
					t.Errorf("the client sent %d reads and %d seeks, want %d and %d", r, s, tc.reads, tc.seeks)
				}
			})
		})
	}
}

// TestCloseLetsACreationUnderWayFinish is the usual shutdown of a consumer that
// was still starting: its open is cancelled and its client closed a moment
// later. A create answered within a few seconds gets its seek before Close
// returns, so the next process finds a subscription that starts where it was
// asked to.
func TestCloseLetsACreationUnderWayFinish(t *testing.T) {
	forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
		srv, held := psfake.New("iqmq-test"), newHeldCreate(t)
		c := overCreates(t, srv, held.create)
		topic := retainedWithHistory(t, c, srv)
		cfg := mq.ConsumerConfig{Topic: topic, Subscription: "late", Start: start}
		ctx, end := contextEndedBy(t, context.Canceled)
		go func() { <-held.arrived; end() }()
		if _, err := c.Consumer(ctx, cfg); !errors.Is(err, context.Canceled) {
			t.Fatalf("setup: the cancelled open = %v", err)
		}

		closed := make(chan error, 1)
		go func() { closed <- c.Close() }()
		if !waitUntil(5*time.Second, func() bool { return c.Health().State == mq.HealthClosed }) {
			t.Fatal("setup: the client did not start to close")
		}
		held.release()
		<-held.landed
		if err := <-closed; err != nil {
			t.Fatalf("Close: %v", err)
		}
		next := overCreates(t, srv, held.create)
		cons, err := next.Consumer(t.Context(), cfg)
		if err != nil {
			t.Fatalf("the next process's open: %v", err)
		}
		defer func() { _ = cons.Close() }()
		if d := receiveOne(t, cons, 5*time.Second); string(d.Body) != "history" {
			t.Errorf("the next process received %q, want the history", d.Body)
		}
	})
}

// TestCloseCutsShortACreationNobodyAnswers holds Close to its bound: five
// seconds, or Config.APITimeout when that is shorter. The service answers
// nothing from the create on, so a Close that waited for the work would wait one
// APITimeout for the create and one for the look that follows it, and a Close
// that left it running would let it go on after the client is closed.
func TestCloseCutsShortACreationNobodyAnswers(t *testing.T) {
	for timeout, bound := range map[time.Duration]time.Duration{
		time.Minute:     5 * time.Second,
		2 * time.Second: 2 * time.Second,
	} {
		t.Run(timeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv, arrived := psfake.New("iqmq-test"), make(chan struct{})
				var silent atomic.Bool
				var waiting atomic.Int32
				c := overService(t, scriptedService{Server: srv, sent: 1, script: func(ctx context.Context, op string, do func() error) error {
					if op == "CreateSubscription" {
						silent.Store(true)
						close(arrived)
					}
					if !silent.Load() {
						return do()
					}
					waiting.Add(1)
					defer waiting.Add(-1)
					<-ctx.Done()
					return status.FromContextError(ctx.Err()).Err()
				}}, func(cfg *gps.Config) { cfg.APITimeout = timeout })
				opened := openBeside(t.Context(), c, mq.ConsumerConfig{
					Topic: retainedWithHistory(t, c, srv), Subscription: "late", Start: mq.StartEarliest(),
				})
				<-arrived
				began := time.Now()
				if err := c.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
				if took := time.Since(began); took != bound {
					t.Errorf("Close took %v beside a service that answers nothing, want %v", took, bound)
				}
				if n := waiting.Load(); n != 0 {
					t.Errorf("%d calls were still waiting for the service after Close had returned", n)
				}
				if err := <-opened; err == nil {
					t.Error("the open succeeded although its create got no answer")
				}
			})
		})
	}
}

// TestARefusedCreateLeavesNoDoubt is a credential that may not create
// subscriptions. The refusal says that nothing was made, so once the operator
// has made the subscription the client takes it as any other that exists. An arm
// that cannot say how often its library sent the create makes no difference:
// doubting every refusal there would leave the client refusing the operator's.
func TestARefusedCreateLeavesNoDoubt(t *testing.T) {
	for name, sent := range map[string]int{"sent once": 1, "the arm cannot say": 0} {
		t.Run(name, func(t *testing.T) {
			forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
				srv := psfake.New("iqmq-test")
				c := overService(t, scriptedService{Server: srv, sent: sent, script: func(_ context.Context, op string, do func() error) error {
					if op == "CreateSubscription" {
						return status.Error(codes.PermissionDenied, "injected: may not create subscriptions")
					}
					return do()
				}})
				cfg := mq.ConsumerConfig{Topic: retainedWithHistory(t, c, srv), Subscription: "late", Start: start}
				if _, err := c.Consumer(t.Context(), cfg); mq.CodeOf(err) != mq.CodeForbidden {
					t.Fatalf("an open whose create was refused = %v (code %v), want the refusal", err, mq.CodeOf(err))
				}
				provision(t, overService(t, scriptedService{Server: srv, sent: 1}), cfg.Topic, cfg.Subscription)
				cons, err := c.Consumer(t.Context(), cfg)
				if err != nil {
					t.Fatalf("the open after the operator had made the subscription: %v", err)
				}
				_ = cons.Close()
			})
		})
	}
}

// TestASubscriptionWhoseCreateGotNoAnswerIsNotOpenedInSilence is the create the
// service answers too late, after Config.APITimeout, or never. The subscription
// is missing when the open looks for it, so the open returns the create's
// failure, which a caller may retry. The create can still land, unsought, and
// the client remembers that: while the subscription is missing the next open
// starts from nothing, and once it is there an open at a start position is told
// so, every time, until somebody decides what becomes of it.
func TestASubscriptionWhoseCreateGotNoAnswerIsNotOpenedInSilence(t *testing.T) {
	// setup makes the open whose create gets no answer, and returns the client
	// and the configuration to open again with.
	setup := func(t *testing.T, start mq.StartPosition) (*mq.Client, *heldCreate, mq.ConsumerConfig) {
		t.Helper()
		srv, held := psfake.New("iqmq-test"), newHeldCreate(t)
		c := overCreates(t, srv, held.create, func(cfg *gps.Config) { cfg.APITimeout = 50 * time.Millisecond })
		cfg := mq.ConsumerConfig{Topic: retainedWithHistory(t, c, srv), Subscription: "late", Start: start}
		_, err := c.Consumer(t.Context(), cfg)
		if err == nil || !mq.IsRetryable(err) || mq.CodeOf(err) == mq.CodeConflict {
			t.Fatalf("an open whose create got no answer = %v (code %v), want the create's own failure, retryable", err, mq.CodeOf(err))
		}
		return c, held, cfg
	}
	wantHistory := func(t *testing.T, c *mq.Client, cfg mq.ConsumerConfig) {
		t.Helper()
		cons, err := c.Consumer(t.Context(), cfg)
		if err != nil {
			t.Fatalf("the next open: %v", err)
		}
		defer func() { _ = cons.Close() }()
		if d := receiveOne(t, cons, 5*time.Second); string(d.Body) != "history" {
			t.Errorf("the next open delivered %q, want the history", d.Body)
		}
	}
	remove := func(t *testing.T, c *mq.Client, cfg mq.ConsumerConfig) {
		t.Helper()
		if err := deleteThrough(t, c, cfg); err != nil {
			t.Fatalf("DeleteSubscription: %v", err)
		}
	}

	for name, run := range map[string]func(t *testing.T, start mq.StartPosition){
		"still missing": func(t *testing.T, start mq.StartPosition) {
			c, held, cfg := setup(t, start)
			wantHistory(t, c, cfg)
			held.release()
			<-held.landed
			// Nothing was acknowledged, so an existing subscription delivers
			// the message again.
			wantHistory(t, c, cfg)
		},
		"landed just before the next open's create": func(t *testing.T, start mq.StartPosition) {
			c, held, cfg := setup(t, start)
			held.landFirst = true
			if start.Kind() == mq.StartKindEarliest {
				// Moments old whoever made it, so it is sought: that can
				// repeat messages and loses none.
				wantHistory(t, c, cfg)
				return
			}
			openLeftBehind(t, c, cfg)
			openLeftBehind(t, c, cfg)
		},
		"landed, then deleted": func(t *testing.T, start mq.StartPosition) {
			c, held, cfg := setup(t, start)
			held.release()
			<-held.landed
			openLeftBehind(t, c, cfg)
			openLeftBehind(t, c, cfg)
			remove(t, c, cfg)
			wantHistory(t, c, cfg)
		},
		"landed, then deleted and made again by somebody else": func(t *testing.T, start mq.StartPosition) {
			c, held, cfg := setup(t, start)
			held.release()
			<-held.landed
			openLeftBehind(t, c, cfg)
			remove(t, c, cfg)
			provision(t, c, cfg.Topic, cfg.Subscription)
			cons, err := c.Consumer(t.Context(), cfg)
			if err != nil {
				t.Fatalf("the open after the subscription was deleted and made again: %v", err)
			}
			_ = cons.Close()
		},
		"deleted before it landed": func(t *testing.T, start mq.StartPosition) {
			c, held, cfg := setup(t, start)
			remove(t, c, cfg)
			held.release()
			<-held.landed
			openLeftBehind(t, c, cfg)
		},
		"landed, then opened as it is": func(t *testing.T, start mq.StartPosition) {
			c, held, cfg := setup(t, start)
			held.release()
			<-held.landed
			for _, start := range []mq.StartPosition{mq.StartLatest(), start} {
				cons, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: cfg.Topic, Subscription: cfg.Subscription, Start: start})
				if err != nil {
					t.Fatalf("opening the subscription at %v: %v", start.Kind(), err)
				}
				receiveNone(t, cons, 20*time.Millisecond)
				_ = cons.Close()
			}
		},
	} {
		t.Run(name, func(t *testing.T) { forEachSeekingStart(t, run) })
	}
}

// TestALaterDoubtOutlastsWhatSettlesAnEarlierOne deletes a subscription, and the
// create that makes it again loses its answer, so that one is there which nobody
// has sought. What settles a doubt is late here, and began before that create:
// the answer to the deletion, or the end of an open that has the old
// subscription. It says nothing about the new one, and used to clear the memory
// of it, so that the next open read from its creation and said nothing.
func TestALaterDoubtOutlastsWhatSettlesAnEarlierOne(t *testing.T) {
	// setup opens a client over a service that carries out every create, and
	// answers the first few of them only. After a create, the first answer to
	// late is held.
	setup := func(t *testing.T, start mq.StartPosition, answers int32, late string) (*mq.Client, *gate, mq.ConsumerConfig) {
		t.Helper()
		srv, held := psfake.New("iqmq-test"), newGate()
		var creates atomic.Int32
		c := overService(t, scriptedService{Server: srv, sent: 1, script: func(ctx context.Context, op string, do func() error) error {
			err := do()
			switch {
			case op == "CreateSubscription" && creates.Add(1) > answers:
				return status.Error(codes.Unavailable, "injected: the answer was lost")
			case op == late && creates.Load() > 0:
				held.hold(ctx)
			}
			return err
		}})
		return c, held, mq.ConsumerConfig{Topic: retainedWithHistory(t, c, srv), Subscription: "late", Start: start}
	}
	forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
		t.Run("a deletion", func(t *testing.T) {
			c, held, cfg := setup(t, start, 0, "DeleteSubscription")
			openLeftBehind(t, c, cfg)
			deleted := make(chan error, 1)
			go func() { deleted <- deleteThrough(t, c, cfg) }()
			<-held.reached
			openLeftBehind(t, c, cfg)
			close(held.open)
			if err := <-deleted; err != nil {
				t.Errorf("DeleteSubscription: %v", err)
			}
			openLeftBehind(t, c, cfg)
		})
		for name, older := range map[string]mq.StartPosition{
			"an open at a start position": start, "an open without a start position": mq.StartLatest(),
		} {
			t.Run(name, func(t *testing.T) {
				c, held, cfg := setup(t, start, 1, "GetSubscription")
				opened := openBeside(t.Context(), c, mq.ConsumerConfig{Topic: cfg.Topic, Subscription: cfg.Subscription, Start: older})
				<-held.reached
				if err := deleteThrough(t, c, cfg); err != nil {
					t.Fatalf("DeleteSubscription: %v", err)
				}
				openLeftBehind(t, c, cfg)
				close(held.open)
				if err := <-opened; err != nil {
					t.Errorf("the open that made the subscription that was deleted: %v", err)
				}
				openLeftBehind(t, c, cfg)
			})
		}
	})
}

// openBeside opens a consumer beside the test, closes it again, and returns
// where the open's outcome arrives.
func openBeside(ctx context.Context, c *mq.Client, cfg mq.ConsumerConfig) <-chan error {
	opened := make(chan error, 1)
	go func() {
		cons, err := c.Consumer(ctx, cfg)
		if err == nil {
			_ = cons.Close()
		}
		opened <- err
	}()
	return opened
}

// deleteThrough deletes a consumer's subscription through the client's Admin.
func deleteThrough(t *testing.T, c *mq.Client, cfg mq.ConsumerConfig) error {
	t.Helper()
	admin, err := c.Admin()
	if err != nil {
		return err
	}
	return admin.DeleteSubscription(t.Context(), cfg.Topic, cfg.Subscription)
}

// retainedWithHistory makes a topic that retains its messages and publishes one
// to it, "history", before any subscription exists.
func retainedWithHistory(t *testing.T, c *mq.Client, srv *psfake.Server) string {
	t.Helper()
	topic := newTopic("creation")
	srv.CreateRetainedTopic(topic, time.Hour)
	if err := c.Publish(t.Context(), topic, &mq.Message{Body: []byte("history")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	return topic
}

// heldCreate is a service that is slow to answer the first create it is asked
// for. It carries the create out once release is called, whatever has become of
// the request meanwhile, because a client that gives up does not stop a service.
type heldCreate struct {
	first sync.Once
	// landFirst has the held create carried out just ahead of the next one.
	landFirst bool
	// arrived is closed when the first create arrives, ended when its caller
	// stops waiting for it, and landed when the service has carried it out.
	arrived, ended, landed chan struct{}
	release                func()
	released               chan struct{}
	working                sync.WaitGroup
}

// newHeldCreate returns the service. The test's cleanup releases it.
func newHeldCreate(t *testing.T) *heldCreate {
	t.Helper()
	h := &heldCreate{
		arrived: make(chan struct{}), ended: make(chan struct{}),
		landed: make(chan struct{}), released: make(chan struct{}),
	}
	h.release = sync.OnceFunc(func() { close(h.released) })
	t.Cleanup(func() { h.release(); h.working.Wait() })
	return h
}

// create answers one create; land is the service carrying it out.
func (h *heldCreate) create(ctx context.Context, land func() error) error {
	held := false
	h.first.Do(func() { held = true })
	if !held {
		if h.landFirst {
			h.release()
			<-h.landed
		}
		return land()
	}
	close(h.arrived)
	defer close(h.ended)
	answer := make(chan error, 1)
	h.working.Go(func() {
		<-h.released
		answer <- land()
		close(h.landed)
	})
	select {
	case err := <-answer:
		return err
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	}
}

// gate holds the first call that comes to it, until the test closes open or the
// call's own context ends. reached is closed when that call has come.
type gate struct {
	taken         atomic.Bool
	reached, open chan struct{}
}

// newGate returns a gate that has not held a call yet.
func newGate() *gate { return &gate{reached: make(chan struct{}), open: make(chan struct{})} }

// hold is where a call comes to the gate.
func (g *gate) hold(ctx context.Context) {
	if !g.taken.CompareAndSwap(false, true) {
		return
	}
	close(g.reached)
	select {
	case <-g.open:
	case <-ctx.Done():
	}
}

// contextEndedBy returns a context that end ends, with err, so that a deadline
// can pass at a moment the test chooses.
func contextEndedBy(t *testing.T, err error) (ctx context.Context, end func()) {
	t.Helper()
	e := &endedBy{Context: t.Context(), done: make(chan struct{}), err: err}
	return e, sync.OnceFunc(func() { close(e.done) })
}

// endedBy is the context of [contextEndedBy].
type endedBy struct {
	context.Context
	done chan struct{}
	err  error
}

// Done is closed when the test ends the context.
func (e *endedBy) Done() <-chan struct{} { return e.done }

// Err is the error the context was ended with.
func (e *endedBy) Err() error {
	select {
	case <-e.done:
		return e.err
	default:
		return nil
	}
}

// overCreates opens a client over the fake with its creates answered by create,
// which is given the fake's own to call where the service carries one out.
func overCreates(t *testing.T, srv *psfake.Server, create func(ctx context.Context, land func() error) error, tweak ...func(*gps.Config)) *mq.Client {
	t.Helper()
	return overService(t, scriptedService{Server: srv, sent: 1, script: func(ctx context.Context, op string, do func() error) error {
		if op == "CreateSubscription" {
			return create(ctx, do)
		}
		return do()
	}}, tweak...)
}

// overService opens a client over a scripted service.
func overService(t *testing.T, s scriptedService, tweak ...func(*gps.Config)) *mq.Client {
	t.Helper()
	cfg := gps.Config{ProjectID: s.Project(), AutoCreate: true}
	for _, f := range tweak {
		f(&cfg)
	}
	b, err := gps.BackendWithAPI(t.Context(), s, driverkit.ClientBorrowed, cfg)
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	c := gps.ClientFor(b, cfg)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// scriptedService is the fake with the calls about subscriptions answered by
// script, unless that is nil. It is given the name of the call, and do to call
// where the service carries it out, which it does whatever has become of the
// request meanwhile.
type scriptedService struct {
	*psfake.Server
	script func(ctx context.Context, op string, do func() error) error
	// sent is how many times the client library says it sent a create, and 0 for
	// an arm that cannot say.
	sent int
}

// Admin is the fake's administration behind the script.
func (s scriptedService) Admin() psapi.Admin {
	a := s.Server.Admin()
	r, _ := a.(psapi.TopicRetainer)
	return scriptedAdmin{Admin: a, TopicRetainer: r, service: s}
}

// scriptedAdmin is the administration surface of [scriptedService].
type scriptedAdmin struct {
	psapi.Admin
	psapi.TopicRetainer
	service scriptedService
}

// answer is one call.
func (a scriptedAdmin) answer(ctx context.Context, op string, do func() error) error {
	if a.service.script == nil {
		return do()
	}
	return a.service.script(ctx, op, do)
}

// CreateSubscription is the fake's, behind the script.
func (a scriptedAdmin) CreateSubscription(ctx context.Context, spec psapi.SubscriptionSpec) error {
	return a.answer(ctx, "CreateSubscription", func() error { return a.Admin.CreateSubscription(context.WithoutCancel(ctx), spec) })
}

// CreateSubscriptionReported is that, and says how often it was sent.
func (a scriptedAdmin) CreateSubscriptionReported(ctx context.Context, spec psapi.SubscriptionSpec) (int, error) {
	return a.service.sent, a.CreateSubscription(ctx, spec)
}

// DeleteSubscription is the fake's, behind the script.
func (a scriptedAdmin) DeleteSubscription(ctx context.Context, sub string) error {
	return a.answer(ctx, "DeleteSubscription", func() error { return a.Admin.DeleteSubscription(context.WithoutCancel(ctx), sub) })
}

// GetSubscription is the fake's, behind the script.
func (a scriptedAdmin) GetSubscription(ctx context.Context, sub string) (info psapi.SubscriptionInfo, err error) {
	err = a.answer(ctx, "GetSubscription", func() error {
		var err error
		info, err = a.Admin.GetSubscription(context.WithoutCancel(ctx), sub)
		return err
	})
	return info, err
}

// Seek is the fake's, behind the script.
func (a scriptedAdmin) Seek(ctx context.Context, sub string, to time.Time) error {
	return a.answer(ctx, "Seek", func() error { return a.Admin.Seek(context.WithoutCancel(ctx), sub, to) })
}

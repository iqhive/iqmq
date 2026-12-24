package gcppubsub_test

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	gps "github.com/iqhive/iqmq/drivers/gcppubsub"
)

// The client library's publisher repeats a Publish RPC on DEADLINE_EXCEEDED,
// INTERNAL, RESOURCE_EXHAUSTED, ABORTED, UNAVAILABLE and a few more, and the
// result carries the last attempt's status alone. So when the service stored
// an earlier attempt and refused the retry (the topic deleted, an IAM binding
// removed, a credential lapsed between the attempts), the publication rules
// read a definite refusal while the message is on the topic, and a caller that
// repeats a definite failure publishes it twice. These tests put a gRPC server
// in front of pstest that stores an attempt and loses its answer, and refuses
// another, and open the driver with Open, so the client is one it dials.

// faultyPublish is pstest behind a gRPC server whose Publish answers follow
// script once armed: for the n-th Publish to a topic ending in topic, "store"
// stores it and answers DEADLINE_EXCEEDED, as when the answer to a stored
// publication is lost, and any other code refuses it.
type faultyPublish struct {
	*pstest.Server
	addr     string
	topic    string
	script   []codes.Code
	armed    atomic.Bool
	attempts atomic.Int32
}

// store is the script step that stores the attempt and loses its answer.
const store = codes.OK

// newFaultyPublish starts the server. It is stopped by the test's cleanup.
func newFaultyPublish(t *testing.T, script ...codes.Code) *faultyPublish {
	t.Helper()
	f := &faultyPublish{Server: pstest.NewServer(), script: script}
	gs := grpc.NewServer(grpc.UnaryInterceptor(f.intercept))
	pubsubpb.RegisterPublisherServer(gs, &f.GServer)
	pubsubpb.RegisterSubscriberServer(gs, &f.GServer)
	lis, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	f.addr = lis.Addr().String()
	var wg sync.WaitGroup
	wg.Go(func() { _ = gs.Serve(lis) })
	t.Cleanup(func() {
		gs.Stop()
		wg.Wait()
		_ = f.Close()
	})
	return f
}

func (f *faultyPublish) intercept(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	in, ok := req.(*pubsubpb.PublishRequest)
	if !ok || !f.armed.Load() || !strings.HasSuffix(in.GetTopic(), "/"+f.topic) {
		return handler(ctx, req)
	}
	n := int(f.attempts.Add(1))
	if n > len(f.script) {
		return handler(ctx, req)
	}
	if code := f.script[n-1]; code != store {
		return nil, status.Error(code, "injected: the attempt is refused")
	}
	if _, err := handler(ctx, req); err != nil {
		return nil, err
	}
	return nil, status.Error(codes.DeadlineExceeded, "injected: the answer to a stored publication was lost")
}

// open opens the driver over the server, dialling its own client.
func (f *faultyPublish) open(t *testing.T, tweak ...func(*gps.Config)) *mq.Client {
	t.Helper()
	cfg := gps.Config{
		ProjectID:             "iqmq-test",
		Endpoint:              f.addr,
		InsecureTransport:     true,
		AutoCreate:            true,
		PublishCountThreshold: 1,
		PublishDelayThreshold: time.Millisecond,
	}
	for _, fn := range tweak {
		fn(&cfg)
	}
	c, err := gps.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// storedOn is how many messages pstest holds for topics ending in topic.
func (f *faultyPublish) storedOn(topic string) int {
	n := 0
	for _, m := range f.Messages() {
		if strings.HasSuffix(m.Topic, "/"+topic) {
			n++
		}
	}
	return n
}

// TestAPublicationTheLibraryRetriedAfterItWasStoredIsAmbiguous is hunt 5's
// dk-1 on this driver: the first attempt is stored and its answer lost, and
// the library's retry is refused with a code it does not repeat. The
// publication was reported as a definite refusal; it is ambiguous now, with
// the refusal's own code. A refusal of a first attempt stays definite.
func TestAPublicationTheLibraryRetriedAfterItWasStoredIsAmbiguous(t *testing.T) {
	for _, refusal := range []codes.Code{codes.PermissionDenied, codes.NotFound, codes.InvalidArgument} {
		t.Run(refusal.String()+" after a stored attempt", func(t *testing.T) {
			f := newFaultyPublish(t, store, refusal)
			c := f.open(t)
			f.topic = newTopic("libretry")
			provision(t, c, f.topic, "s")

			f.armed.Store(true)
			err := c.Publish(t.Context(), f.topic, &mq.Message{Body: []byte("once")})
			t.Logf("%d attempt(s), %d stored: %v (code %v, ambiguous %v)",
				f.attempts.Load(), f.storedOn(f.topic), err, mq.CodeOf(err), mq.IsAmbiguous(err))
			if f.storedOn(f.topic) != 1 || f.attempts.Load() < 2 {
				t.Fatalf("setup: %d attempt(s), %d stored, want the first stored and a retry", f.attempts.Load(), f.storedOn(f.topic))
			}
			if err == nil || !mq.IsAmbiguous(err) {
				t.Fatalf("Publish = %v (code %v, ambiguous false), though the library's first attempt is on the "+
					"topic: a caller that repeats a definite failure duplicates the message", err, mq.CodeOf(err))
			}
			var e *mq.OpError
			if !errors.As(err, &e) || e.Retryable {
				t.Fatalf("Publish = %v, want the refusal's own judgement, not retryable", err)
			}
		})
	}

	t.Run("a refusal of the first attempt", func(t *testing.T) {
		f := newFaultyPublish(t, codes.PermissionDenied)
		c := f.open(t)
		f.topic = newTopic("libretry-first")
		provision(t, c, f.topic, "s")

		f.armed.Store(true)
		err := c.Publish(t.Context(), f.topic, &mq.Message{Body: []byte("never")})
		if f.storedOn(f.topic) != 0 || f.attempts.Load() != 1 {
			t.Fatalf("setup: %d attempt(s), %d stored, want one refused attempt", f.attempts.Load(), f.storedOn(f.topic))
		}
		if mq.CodeOf(err) != mq.CodeForbidden || mq.IsAmbiguous(err) {
			t.Fatalf("Publish = %v (code %v, ambiguous %v), want a definite Forbidden: nothing was stored",
				err, mq.CodeOf(err), mq.IsAmbiguous(err))
		}
	})
}

// TestADeadLetterCopyTheLibraryRetriedAfterItWasStoredIsAmbiguous is the same
// for a Reject's copy: the copy is on the dead-letter topic, so the Reject
// is ambiguous and a second one is refused rather than sending another copy.
func TestADeadLetterCopyTheLibraryRetriedAfterItWasStoredIsAmbiguous(t *testing.T) {
	f := newFaultyPublish(t, store, codes.PermissionDenied)
	dlq := newTopic("libretry-dlq")
	c := f.open(t, func(cfg *gps.Config) {
		cfg.DeadLetterTopic = dlq
		cfg.MaxDeliveryAttempts = 5
	})
	topic := newTopic("libretry-reject")
	provision(t, c, dlq, "d")
	provision(t, c, topic, "s")
	if err := c.Publish(t.Context(), topic, &mq.Message{Body: []byte("poison")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	cons, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: topic, Subscription: "s"})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	t.Cleanup(func() { _ = cons.Close() })
	d := receiveOne(t, cons, 5*time.Second)

	f.topic = dlq
	f.armed.Store(true)
	err = d.Reject()
	t.Logf("%d attempt(s), %d stored: %v (code %v, ambiguous %v)",
		f.attempts.Load(), f.storedOn(dlq), err, mq.CodeOf(err), mq.IsAmbiguous(err))
	if f.storedOn(dlq) != 1 || f.attempts.Load() < 2 {
		t.Fatalf("setup: %d attempt(s), %d stored, want the first stored and a retry", f.attempts.Load(), f.storedOn(dlq))
	}
	if err == nil || !mq.IsAmbiguous(err) {
		t.Fatalf("Reject = %v (code %v, ambiguous false), though its copy is on the dead-letter topic", err, mq.CodeOf(err))
	}
	if again := d.Reject(); !errors.Is(again, mq.ErrSettlementUnknown) {
		t.Fatalf("a second Reject = %v, want ErrSettlementUnknown rather than another copy", again)
	}
	if got := f.storedOn(dlq); got != 1 {
		t.Fatalf("the dead-letter topic holds %d copies, want 1", got)
	}
}

// createAnswer is a service's answer to one CreateSubscription. handler carries
// the request out.
type createAnswer func(ctx context.Context, req any, handler grpc.UnaryHandler) (any, error)

// landsUnanswered carries a create out and loses its answer, with a code that
// has the library send the create again.
func landsUnanswered(ctx context.Context, req any, handler grpc.UnaryHandler) (any, error) {
	if _, err := handler(ctx, req); err != nil {
		return nil, err
	}
	return nil, status.Error(codes.Unavailable, "injected: the answer to a create that landed was lost")
}

// openedOver is pstest behind a gRPC server that counts the CreateSubscription
// and Seek requests it is sent, and answers the first of the creates with
// answers, each with its own unless that is nil.
type openedOver struct {
	*pstest.Server
	addr    string
	answers []createAnswer

	mu      sync.Mutex
	creates int
	seeks   []time.Time
}

// newOpenedOver starts the server. It is stopped by the test's cleanup.
func newOpenedOver(t *testing.T, answers ...createAnswer) *openedOver {
	t.Helper()
	o := &openedOver{Server: pstest.NewServer(), answers: answers}
	gs := grpc.NewServer(grpc.UnaryInterceptor(o.intercept))
	pubsubpb.RegisterPublisherServer(gs, &o.GServer)
	pubsubpb.RegisterSubscriberServer(gs, &o.GServer)
	lis, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	o.addr = lis.Addr().String()
	var wg sync.WaitGroup
	wg.Go(func() { _ = gs.Serve(lis) })
	t.Cleanup(func() {
		gs.Stop()
		wg.Wait()
		_ = o.Close()
	})
	return o
}

func (o *openedOver) intercept(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	switch in := req.(type) {
	case *pubsubpb.Subscription:
		o.mu.Lock()
		n := o.creates
		o.creates++
		o.mu.Unlock()
		if n < len(o.answers) && o.answers[n] != nil {
			return o.answers[n](ctx, req, handler)
		}
	case *pubsubpb.SeekRequest:
		o.mu.Lock()
		o.seeks = append(o.seeks, in.GetTime().AsTime())
		o.mu.Unlock()
	}
	return handler(ctx, req)
}

// counts is how many creates the server was sent, and the time of each seek.
func (o *openedOver) counts() (creates int, seeks []time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.creates, slices.Clone(o.seeks)
}

// TestStartAtThroughTheLibrary runs StartAt through the real client library,
// over a client the driver dials and over one the caller lends it. The library
// sends a CreateSubscription again when it gets UNAVAILABLE, and only it knows
// that it did, so this is what holds the driver to telling a create that was
// repeated from one that found another process's subscription:
//
//   - a subscription this open creates is sought once, to the start time;
//   - opened again it is not sought;
//   - one another process created a moment before is not sought;
//   - one the library's first request may have created is reported, at this open
//     and the next, neither sought nor deleted.
func TestStartAtThroughTheLibrary(t *testing.T) {
	overtook := func(ctx context.Context, req any, handler grpc.UnaryHandler) (any, error) {
		if _, err := handler(ctx, req); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
	for _, tc := range []struct {
		name       string
		answer     createAnswer
		creates    int
		seeks      int
		leftBehind bool
	}{
		{name: "a subscription this open creates", creates: 1, seeks: 1},
		{name: "one another process created first", answer: overtook, creates: 1},
		{name: "one the library's first request created", answer: landsUnanswered, creates: 2, leftBehind: true},
	} {
		for _, lent := range []bool{false, true} {
			name := tc.name + ", on a client the driver dials"
			if lent {
				name = tc.name + ", on a client the caller lends"
			}
			t.Run(name, func(t *testing.T) {
				o := newOpenedOver(t, tc.answer)
				c := o.open(t, lent)
				topic := newTopic("startat-library")
				at := time.Now().Add(-time.Minute).Truncate(time.Microsecond)
				cfg := mq.ConsumerConfig{Topic: topic, Subscription: "s", Start: mq.StartAt(at)}
				open := func() (*mq.ConsumerHandle, error) { return c.Consumer(t.Context(), cfg) }
				cons, err := open()
				creates, seeks := o.counts()
				if creates != tc.creates || len(seeks) != tc.seeks {
					t.Errorf("the open sent %d creates and %d seeks, want %d and %d", creates, len(seeks), tc.creates, tc.seeks)
				}
				if tc.leftBehind {
					if err == nil {
						_ = cons.Close()
						t.Fatal("the open succeeded over a subscription the library's first request may have created: " +
							"it reads from its creation, or it was sought although it may be another process's")
					}
					wantLeftBehind(t, err)
					openLeftBehind(t, c, cfg)
					if creates, seeks := o.counts(); creates != tc.creates || len(seeks) != 0 {
						t.Errorf("the next open sent %d creates and %d seeks, want none", creates-tc.creates, len(seeks))
					}
					return
				}
				if err != nil {
					t.Fatalf("Consumer: %v", err)
				}
				_ = cons.Close()
				if len(seeks) == 1 && !seeks[0].Equal(at) {
					t.Errorf("the open sought to %v, want the start time %v", seeks[0], at)
				}
				cons, err = open()
				if err != nil {
					t.Fatalf("opening the subscription again: %v", err)
				}
				_ = cons.Close()
				if _, again := o.counts(); len(again) != len(seeks) {
					t.Errorf("opening the subscription again sought it to %v", again[len(seeks):])
				}
			})
		}
	}
}

// TestARefusedRepeatOfACreateThatLandedThroughTheLibrary is the library sending
// a create again after the answer to it was lost, and the service refusing the
// second one: an overloaded service that runs into a quota, say. The refusal says
// that the second request made nothing. The first made the subscription, so this
// open and the next say that nobody has sought it. Taken for the answer to the
// whole create, the refusal left the next open reading from the subscription's
// creation, with no error.
func TestARefusedRepeatOfACreateThatLandedThroughTheLibrary(t *testing.T) {
	for _, code := range []codes.Code{codes.ResourceExhausted, codes.PermissionDenied, codes.FailedPrecondition} {
		t.Run(code.String(), func(t *testing.T) {
			forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
				const refusal = "injected: the second request is refused"
				o := newOpenedOver(t, landsUnanswered, func(context.Context, any, grpc.UnaryHandler) (any, error) {
					return nil, status.Error(code, refusal)
				})
				c := o.open(t, false)
				cfg := mq.ConsumerConfig{Topic: newTopic("refusedrepeat"), Subscription: "s", Start: start}
				_, err := c.Consumer(t.Context(), cfg)
				wantLeftBehind(t, err)
				if !strings.Contains(err.Error(), refusal) {
					t.Errorf("the error does not say what the service answered: %v", err)
				}
				openLeftBehind(t, c, cfg)
				if creates, seeks := o.counts(); creates != 2 || len(seeks) != 0 {
					t.Errorf("the opens sent %d creates and %d seeks, want 2 and none", creates, len(seeks))
				}
			})
		})
	}
}

// TestAnOpenThatGaveUpOnItsCreateThroughTheLibrary is the create the service is
// slow to answer, through the real client library: what ends is the request, and
// the service carries the create out all the same. An open whose caller was
// cancelled is still finished, so the subscription gets its seek and the next
// open finds it ready. One whose create went past Config.APITimeout cannot be,
// and the next open says so.
func TestAnOpenThatGaveUpOnItsCreateThroughTheLibrary(t *testing.T) {
	forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
		for name, timedOut := range map[string]bool{"the caller was cancelled": false, "the create timed out": true} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				arrived, release, landed := make(chan struct{}), make(chan struct{}), make(chan struct{})
				o := newOpenedOver(t, func(ctx context.Context, req any, handler grpc.UnaryHandler) (any, error) {
					close(arrived)
					<-release
					defer close(landed)
					return handler(context.WithoutCancel(ctx), req)
				})
				c := o.open(t, false, func(cfg *gps.Config) {
					if timedOut {
						cfg.APITimeout = 2 * time.Second
					}
				})
				ctx, end := contextEndedBy(t, context.Canceled)
				if !timedOut {
					go func() { <-arrived; end() }()
				}
				cfg := mq.ConsumerConfig{Topic: newTopic("slowcreate"), Subscription: "s", Start: start}
				_, err := c.Consumer(ctx, cfg)
				if timedOut && !mq.IsRetryable(err) || !timedOut && !errors.Is(err, context.Canceled) {
					t.Errorf("the open that gave up = %v (code %v, retryable %v)", err, mq.CodeOf(err), mq.IsRetryable(err))
				}
				close(release)
				<-landed

				if timedOut {
					openLeftBehind(t, c, cfg)
					return
				}
				cons, err := c.Consumer(t.Context(), cfg)
				if err != nil {
					t.Fatalf("the next open = %v, want the subscription the first one finished", err)
				}
				_ = cons.Close()
				if _, seeks := o.counts(); len(seeks) != 1 {
					t.Errorf("the subscription was sought %d times, want once: it reads from its creation", len(seeks))
				}
			})
		}
	})
}

// TestAFailedCreateLeavesAnothersSubscriptionAlone is two replicas opening one
// new subscription together. The first's create wins, and it consumes. The
// second's create, on its way all that time, fails: its caller is cancelled or
// runs out of time, Config.APITimeout passes, or the service answers INTERNAL.
// The second made nothing, and used to delete by name what its create might
// have left, which was the subscription the first was reading.
func TestAFailedCreateLeavesAnothersSubscriptionAlone(t *testing.T) {
	internal := status.Error(codes.Internal, "injected: internal error")
	forEachSeekingStart(t, func(t *testing.T, start mq.StartPosition) {
		for _, tc := range []struct {
			name string
			// gaveUp ends the second's caller, and answer is what the service
			// says; with neither the create times out.
			gaveUp, answer error
			conflict       bool
		}{
			{name: "cancelled", gaveUp: context.Canceled},
			{name: "out of time", gaveUp: context.DeadlineExceeded},
			{name: "timed out", conflict: true},
			{name: "refused as internal", answer: internal, conflict: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				cfg := mq.ConsumerConfig{Topic: newTopic("twocreates"), Subscription: "s", Start: start}
				ctx, end := contextEndedBy(t, tc.gaveUp)
				var first *mq.Client
				opened := make(chan *mq.ConsumerHandle, 1)
				o := newOpenedOver(t, func(ctx context.Context, _ any, _ grpc.UnaryHandler) (any, error) {
					cons, err := first.Consumer(t.Context(), cfg)
					if err != nil {
						t.Errorf("the first replica's open: %v", err)
					}
					opened <- cons
					if tc.answer != nil {
						return nil, tc.answer
					}
					if tc.gaveUp != nil {
						end()
					}
					<-ctx.Done()
					return nil, status.FromContextError(ctx.Err()).Err()
				})
				first = o.open(t, false)
				second := o.open(t, false, func(cfg *gps.Config) { cfg.APITimeout = 2 * time.Second })
				_, err := second.Consumer(ctx, cfg)
				if tc.conflict {
					wantLeftBehind(t, err)
				} else if !errors.Is(err, tc.gaveUp) {
					t.Errorf("the second replica's open = %v, want its context's error", err)
				}
				// Closed, it has done all it will do to the subscription.
				_ = second.Close()
				reading := <-opened
				if reading == nil {
					t.Fatal("setup: the first replica has no consumer")
				}
				defer func() { _ = reading.Close() }()
				// Published only now: pstest's seek does not keep the body of a
				// message it hands out again.
				if err := first.Publish(t.Context(), cfg.Topic, &mq.Message{Body: []byte("later")}); err != nil {
					t.Fatalf("Publish: %v", err)
				}
				if got := receiveBodies(t, reading, 1); len(got) != 1 {
					t.Errorf("the first replica received %q, and its Health is %v (%v): the second deleted the subscription it was reading",
						got, first.Health().State, first.Health().Err)
				}
			})
		}
	})
}

// open opens the driver over the server, on a client it dials itself or on one
// the test builds and lends it.
func (o *openedOver) open(t *testing.T, lent bool, tweak ...func(*gps.Config)) *mq.Client {
	t.Helper()
	cfg := gps.Config{
		ProjectID: "iqmq-test", Endpoint: o.addr, InsecureTransport: true,
		AutoCreate: true, TopicRetention: time.Hour,
	}
	for _, f := range tweak {
		f(&cfg)
	}
	var c *mq.Client
	var err error
	if lent {
		var client *pubsub.Client
		client, err = pubsub.NewClient(t.Context(), cfg.ProjectID,
			option.WithEndpoint(o.addr), option.WithoutAuthentication(), option.WithTelemetryDisabled(),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())))
		if err != nil {
			t.Fatalf("pubsub.NewClient: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })
		c, err = gps.OpenWithClient(t.Context(), client, driverkit.ClientBorrowed, cfg)
	} else {
		c, err = gps.Open(t.Context(), cfg)
	}
	if err != nil {
		t.Fatalf("opening the driver: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

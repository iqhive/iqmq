package gcppubsub_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"google.golang.org/api/option"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	gps "github.com/iqhive/iqmq/drivers/gcppubsub"
)

// closeRaces is how many times each publication races its sink's Close. A
// publication that passed the closed check while Close ran lost the race to
// the library's Stop in about half of them before the fix.
const closeRaces = 200

// closedOrNil reports whether err is an answer a publication racing Close
// may get: nil, or ErrClosed for one the library never saw, at every index of
// a batch.
func closedOrNil(err error) bool {
	if be, ok := errors.AsType[*mq.BatchError](err); ok {
		for _, e := range be.Errs {
			if e != nil && !errors.Is(e, mq.ErrClosed) {
				return false
			}
		}
		return true
	}
	return err == nil || errors.Is(err, mq.ErrClosed)
}

// TestAPublicationRacingCloseIsPublishedOrRefusedWithErrClosed: a
// publication that passed a sink's closed check while Close ran was handed to
// the library's stopped publisher, which answers "pubsub: Stop has been
// called for this publisher". No rule maps that, so the publication was
// answered CodeUnknown, not retryable, though nothing was sent. The hand-over
// is now ordered against Close: a publication reaches the publisher before
// Stop, which publishes it, or is refused with ErrClosed. Each of the four
// publishing methods is raced, below the core.
func TestAPublicationRacingCloseIsPublishedOrRefusedWithErrClosed(t *testing.T) {
	live := newLive(t)
	cfg := gps.Config{
		ProjectID: "iqmq-test", AutoCreate: true, PublishCountThreshold: 1,
		PublishDelayThreshold: time.Millisecond,
	}
	native, err := pubsub.NewClient(context.Background(), cfg.ProjectID, option.WithGRPCConn(live.conn))
	if err != nil {
		t.Fatalf("pubsub.NewClient: %v", err)
	}
	b, err := gps.BackendWithClient(context.Background(), native, driverkit.ClientOwned, cfg)
	if err != nil {
		t.Fatalf("BackendWithClient: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	topic := newTopic("closerace")
	admin, err := b.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	if err := admin.EnsureTopic(t.Context(), mq.TopicSpec{Name: topic}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	msg := func() *mq.Message { return &mq.Message{Body: []byte("x")} }
	for _, tc := range []struct {
		name    string
		publish func(context.Context, mq.Sink) error
	}{
		{"Publish", func(ctx context.Context, s mq.Sink) error { return s.Publish(ctx, msg(), &mq.PublishOptions{}) }},
		{"PublishBatch", func(ctx context.Context, s mq.Sink) error {
			return s.(mq.BatchSink).PublishBatch(ctx, []*mq.Message{msg(), msg(), msg()}, &mq.PublishOptions{})
		}},
		{"PublishAsync", func(ctx context.Context, s mq.Sink) error {
			done := make(chan error, 1)
			if err := s.(mq.AsyncSink).PublishAsync(ctx, msg(), &mq.PublishOptions{}, func(err error) { done <- err }); err != nil {
				return err
			}
			select {
			case err := <-done:
				return err
			case <-time.After(10 * time.Second):
				return errors.New("done never ran")
			}
		}},
		{"PublishOwned", func(ctx context.Context, s mq.Sink) error {
			return s.(mq.OwnedSink).PublishOwned(ctx, mq.OwnedMessage{Message: msg(), Release: func(*mq.Message) {}},
				&mq.PublishOptions{})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counts := map[string]int{}
			var sample error
			for range closeRaces {
				snk, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic})
				if err != nil {
					t.Fatalf("OpenSink: %v", err)
				}
				var perr error
				start := make(chan struct{})
				var wg sync.WaitGroup
				wg.Go(func() {
					<-start
					perr = tc.publish(t.Context(), snk)
				})
				wg.Go(func() {
					<-start
					_ = snk.Close()
				})
				close(start)
				wg.Wait()
				switch {
				case perr == nil:
					counts["published"]++
				case closedOrNil(perr):
					counts["ErrClosed"]++
				default:
					counts[fmt.Sprintf("code %v", mq.CodeOf(perr))]++
					sample = perr
				}
			}
			if sample != nil {
				t.Errorf("of %d publications racing the sink's Close: %v; one was answered %v (code %v, retryable "+
					"%v, ambiguous %v), want nil or ErrClosed", closeRaces, counts, sample, mq.CodeOf(sample),
					mq.IsRetryable(sample), mq.IsAmbiguous(sample))
			}
		})
	}
}

// heldPublishes holds every Publish request until release is closed, and says
// on arrived that one is there.
type heldPublishes struct {
	arrived chan struct{}
	release chan struct{}
}

// React holds one request.
func (p heldPublishes) React(req any) (bool, any, error) {
	if _, ok := req.(*pubsubpb.PublishRequest); ok {
		select {
		case p.arrived <- struct{}{}:
		default:
		}
		<-p.release
	}
	return false, nil, nil
}

// TestAPublicationOrFlushBesideAWaitingCloseIsRefusedAtOnce: Close waits for a
// publication the library's flow control holds, and a Publish or a Flush that
// arrived meanwhile waited behind it, for as long, whatever its context said.
// Each is refused with ErrClosed at once.
func TestAPublicationOrFlushBesideAWaitingCloseIsRefusedAtOnce(t *testing.T) {
	held := heldPublishes{arrived: make(chan struct{}, 1), release: make(chan struct{})}
	live := newLive(t, pstest.ServerReactorOption{FuncName: "Publish", Reactor: held})
	release := sync.OnceFunc(func() { close(held.release) })
	t.Cleanup(release)
	cfg := gps.Config{
		ProjectID: "iqmq-test", AutoCreate: true, PublishCountThreshold: 1,
		PublishDelayThreshold: time.Millisecond, PublishFlowMaxOutstandingMessages: 1,
	}
	native, err := pubsub.NewClient(context.Background(), cfg.ProjectID, option.WithGRPCConn(live.conn))
	if err != nil {
		t.Fatalf("pubsub.NewClient: %v", err)
	}
	b, err := gps.BackendWithClient(context.Background(), native, driverkit.ClientOwned, cfg)
	if err != nil {
		t.Fatalf("BackendWithClient: %v", err)
	}
	snk, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: newTopic("heldclose")})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	publish := func(ctx context.Context) error {
		return snk.Publish(ctx, &mq.Message{Body: []byte("x")}, &mq.PublishOptions{})
	}
	// The service holds the first publication and flow control the second.
	admitted := make(chan error, 2)
	go func() { admitted <- publish(context.Background()) }()
	<-held.arrived
	go func() { admitted <- publish(context.Background()) }()
	time.Sleep(50 * time.Millisecond) // the second reaches flow control
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = snk.Close()
	}()
	for _, tc := range []struct {
		name string
		call func(context.Context) error
	}{
		{"Publish", publish},
		{"Flush", func(ctx context.Context) error { return snk.(mq.FlushSink).Flush(ctx) }},
	} {
		// Until Close has begun the call ends with its context.
		for refused := false; !refused; {
			answer := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer cancel()
				answer <- tc.call(ctx)
			}()
			select {
			case err := <-answer:
				refused = errors.Is(err, mq.ErrClosed)
			case <-time.After(5 * time.Second):
				release()
				t.Fatalf("%s under a 20 ms context, with a Close waiting for a held publication, had not returned after 5 s", tc.name)
			}
		}
	}
	select {
	case <-closed:
		t.Error("setup: Close returned while a publication it has to wait for was held")
	default:
	}
	release()
	<-closed
	for range 2 {
		if err := <-admitted; err != nil {
			t.Errorf("a publication admitted before Close = %v, want it published", err)
		}
	}
	_ = b.Close()
}

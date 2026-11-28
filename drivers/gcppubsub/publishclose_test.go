package gcppubsub_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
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

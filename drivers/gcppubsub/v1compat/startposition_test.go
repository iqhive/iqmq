package v1compat_test

import (
	"context"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	//nolint:staticcheck // as in client.go: the deprecated v1 client library is what this package exists to wrap
	"cloud.google.com/go/pubsub"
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
	"github.com/iqhive/iqmq/drivers/gcppubsub/v1compat"
)

// TestStartAtThroughTheV1Library is drivers/gcppubsub's
// TestStartAtThroughTheLibrary on this arm. A subscription the open creates is
// sought once, one that exists is never sought, and one that appeared while the
// open was creating it is left alone when the v1 library sent the create once.
// When the library sent it again, or on a client the caller lends, where this
// arm cannot see what the library sent, the open reports a conflict instead of
// guessing whose subscription it found, and so does the next open. A refusal of
// the create that was sent again ends in the same conflict, because the first
// may have made the subscription.
func TestStartAtThroughTheV1Library(t *testing.T) {
	if have, before := gcppubsubBefore(t, "v1.2.0"); before {
		t.Skipf("drivers/gcppubsub %s seeks at every open with StartAt; that a start position leaves an existing "+
			"subscription alone is in the tree and ships with v1.2.0", have)
	}
	lost := func(ctx context.Context, req any, handler grpc.UnaryHandler) (any, error) {
		if _, err := handler(ctx, req); err != nil {
			return nil, err
		}
		return nil, status.Error(codes.Unavailable, "injected: the answer to a create that landed was lost")
	}
	overtook := func(ctx context.Context, req any, handler grpc.UnaryHandler) (any, error) {
		if _, err := handler(ctx, req); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
	refused := func(context.Context, any, grpc.UnaryHandler) (any, error) {
		return nil, status.Error(codes.PermissionDenied, "injected: the second request is refused")
	}
	for _, tc := range []struct {
		name string
		lent bool
		// answer is the service's to the first create, and second its answer to
		// the next.
		answer, second func(ctx context.Context, req any, handler grpc.UnaryHandler) (any, error)
		seeks          int32
		conflict       bool
	}{
		{name: "a subscription this open creates", seeks: 1},
		{name: "one another process created first", answer: overtook},
		{name: "one the library's first request created", answer: lost, conflict: true},
		{name: "one the library's first request created, the second refused", answer: lost, second: refused, conflict: true},
		{name: "a subscription this open creates, on a lent client", lent: true, seeks: 1},
		{name: "one another process created first, on a lent client", lent: true, answer: overtook, conflict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var creates, seeks atomic.Int32
			addr := startService(t, func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
				switch req.(type) {
				case *pubsubpb.Subscription:
					switch n := creates.Add(1); {
					case n == 1 && tc.answer != nil:
						return tc.answer(ctx, req, handler)
					case n == 2 && tc.second != nil:
						return tc.second(ctx, req, handler)
					}
				case *pubsubpb.SeekRequest:
					seeks.Add(1)
				}
				return handler(ctx, req)
			})
			c := openOver(t, addr, tc.lent)
			topic := newName("startat")
			open := func() (*mq.ConsumerHandle, error) {
				return c.Consumer(t.Context(), mq.ConsumerConfig{
					Topic: topic, Subscription: "s", Start: mq.StartAt(time.Now().Add(-time.Minute)),
				})
			}
			cons, err := open()
			if got := seeks.Load(); got != tc.seeks {
				t.Errorf("the open sent %d seeks, want %d", got, tc.seeks)
			}
			if tc.conflict {
				for _, which := range []string{"the open", "the next open"} {
					if err == nil {
						_ = cons.Close()
					}
					if mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || !strings.Contains(err.Error(), "delete") {
						t.Fatalf("%s = %v (code %v, retryable %v), want a conflict, not retryable, that says to delete the subscription",
							which, err, mq.CodeOf(err), mq.IsRetryable(err))
					}
					cons, err = open()
				}
				return
			}
			if err != nil {
				t.Fatalf("Consumer: %v", err)
			}
			_ = cons.Close()
			if cons, err = open(); err != nil {
				t.Fatalf("opening the subscription again: %v", err)
			}
			_ = cons.Close()
			if got := seeks.Load(); got != tc.seeks {
				t.Errorf("opening the subscription again sent %d more seeks, want none", got-tc.seeks)
			}
		})
	}
}

// startService starts pstest behind a gRPC server with an interceptor, and
// returns its address. It is stopped by the test's cleanup.
func startService(t *testing.T, intercept grpc.UnaryServerInterceptor) string {
	t.Helper()
	srv := pstest.NewServer()
	gs := grpc.NewServer(grpc.UnaryInterceptor(intercept))
	pubsubpb.RegisterPublisherServer(gs, &srv.GServer)
	pubsubpb.RegisterSubscriberServer(gs, &srv.GServer)
	lis, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var wg sync.WaitGroup
	wg.Go(func() { _ = gs.Serve(lis) })
	t.Cleanup(func() {
		gs.Stop()
		wg.Wait()
		_ = srv.Close()
	})
	return lis.Addr().String()
}

// openOver opens the driver over the service at addr, on a v1 client this arm
// dials or on one the test builds and lends it.
func openOver(t *testing.T, addr string, lent bool) *mq.Client {
	t.Helper()
	cfg := gps.Config{
		ProjectID: "iqmq-test", Endpoint: addr, InsecureTransport: true,
		AutoCreate: true, TopicRetention: time.Hour,
	}
	var c *mq.Client
	var err error
	if lent {
		var client *pubsub.Client
		client, err = pubsub.NewClient(t.Context(), cfg.ProjectID,
			option.WithEndpoint(addr), option.WithoutAuthentication(), option.WithTelemetryDisabled(),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())))
		if err != nil {
			t.Fatalf("pubsub.NewClient: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })
		c, err = v1compat.OpenWithClient(t.Context(), client, driverkit.ClientBorrowed, cfg)
	} else {
		c, err = v1compat.Open(t.Context(), cfg)
	}
	if err != nil {
		t.Fatalf("opening the driver: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

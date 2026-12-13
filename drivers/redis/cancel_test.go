package redis_test

import (
	"context"
	"errors"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	rd "github.com/iqhive/iqmq/drivers/redis"
	"github.com/iqhive/iqmq/internal/streams/fakestreams"
	"github.com/iqhive/iqmq/internal/streams/respsrv"
)

// TestCancellingAFetchUnderADistantDeadlineEndsItsRead: rueidis ends a
// blocking read as its context is cancelled only when the context has no
// deadline; under one it runs the read on its connection with a socket
// deadline and does not watch the context. A Fetch under a deadline an hour
// away (the CLI's --timeout and --idle) that was then cancelled waited out
// its whole block, so the first Ctrl-C of a bounded `iqmq sub redis://` took
// up to Config.Block to stop it, where an unbounded one stopped at once. A
// Fetch whose deadline is near keeps it, and its block ends before it.
func TestCancellingAFetchUnderADistantDeadlineEndsItsRead(t *testing.T) {
	t.Parallel()
	fake := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
	srv, err := respsrv.Serve(fake, respsrv.Options{Version: "7.4.2"})
	if err != nil {
		t.Fatalf("respsrv.Serve: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	const block = 3 * time.Second
	b, err := rd.OpenBackend(t.Context(), rd.Config{
		Addrs: []string{srv.Addr()}, AckDeadline: time.Minute, ClaimInterval: time.Hour, Block: block, AutoCreate: true,
	})
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	src, err := b.OpenSource(t.Context(), mq.SourceConfig{
		Topic: testTopic, Subscription: testSub, Prefetch: 1, Start: mq.StartEarliest(),
	})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := src.Fetch(ctx, make([]mq.DriverDelivery, 1))
		done <- err
	}()
	time.Sleep(300 * time.Millisecond) // the read is parked at the server
	start := time.Now()
	cancel()
	select {
	case err := <-done:
		if took := time.Since(start); took > block/3 {
			t.Errorf("a Fetch cancelled under a deadline an hour away returned %v after the cancellation, "+
				"waiting for its %v block", took.Round(time.Millisecond), block)
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("the cancelled Fetch returned %v, want context.Canceled", err)
		}
	case <-time.After(2 * block):
		t.Fatal("the cancelled Fetch had not returned after twice its block")
	}

	// A deadline within the block keeps it: the block is fitted inside it and
	// the read returns empty-handed at its end, not as a cancellation.
	near, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	start = time.Now()
	_, err = src.Fetch(near, make([]mq.DriverDelivery, 1))
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > block {
		t.Errorf("a Fetch under a one-second deadline returned %v after %v, want the deadline within it",
			err, time.Since(start).Round(time.Millisecond))
	}
}

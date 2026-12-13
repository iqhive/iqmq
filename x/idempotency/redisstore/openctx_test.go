package redisstore_test

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/iqhive/iqmq/x/idempotency/redisstore"
)

// silentListener accepts connections and answers nothing on them.
func silentListener(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				_, _ = io.Copy(io.Discard, c)
				_ = c.Close()
			})
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	return ln.Addr().String()
}

// TestOpenEndsWithItsContextWhileItDials: rueidis takes no context for its
// dial and handshake, so an Open against a server that accepted and did not
// answer went on for DialTimeout whatever its context said.
func TestOpenEndsWithItsContextWhileItDials(t *testing.T) {
	addr := silentListener(t)
	for _, tc := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		want error
	}{
		{"a deadline", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 50*time.Millisecond)
		}, context.DeadlineExceeded},
		{"cancelled", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			time.AfterFunc(50*time.Millisecond, cancel)
			return ctx, cancel
		}, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := tc.ctx()
			defer cancel()
			start := time.Now()
			h, err := redisstore.Open(ctx, redisstore.Options{Addrs: []string{addr}, DialTimeout: 5 * time.Second})
			took := time.Since(start)
			if err == nil {
				_ = h.Close()
			}
			if !errors.Is(err, tc.want) {
				t.Errorf("Open under a context that ended = %v, want %v", err, tc.want)
			}
			if took > 2*time.Second {
				t.Errorf("Open outlived its 50ms context by %v, against a server that accepts and does not answer", took-50*time.Millisecond)
			}
		})
	}
}

// TestAStoreOutlivesTheContextItWasOpenedUnder: the open's context ends the
// connections of an Open still under way, and none of an opened store's.
func TestAStoreOutlivesTheContextItWasOpenedUnder(t *testing.T) {
	srv := miniredis.RunT(t)
	ctx, cancel := context.WithCancel(context.Background())
	s, err := redisstore.Open(ctx, redisstore.Options{Addrs: []string{srv.Addr()}})
	if err != nil {
		cancel()
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	cancel()
	time.Sleep(20 * time.Millisecond) // a connection still tied to ctx would be closed by now
	if _, err := s.Claim(t.Context(), "k", time.Minute); err != nil {
		t.Errorf("Claim after the open's context ended = %v", err)
	}
}

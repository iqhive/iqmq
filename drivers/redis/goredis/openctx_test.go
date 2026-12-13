package goredis_test

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	rd "github.com/iqhive/iqmq/drivers/redis"
	"github.com/iqhive/iqmq/drivers/redis/goredis"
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

// TestOpenEndsWithItsContextWhileItDials: go-redis honours its context's
// deadline and not its cancellation, so a cancelled open against a server that
// accepted and did not answer went on until its own timeouts passed.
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
			h, err := goredis.OpenBackend(ctx, rd.Config{Addrs: []string{addr}, DialTimeout: 5 * time.Second})
			took := time.Since(start)
			if err == nil {
				_ = h.Close()
			}
			if !errors.Is(err, tc.want) {
				t.Errorf("OpenBackend under a context that ended = %v, want %v", err, tc.want)
			}
			if oe, ok := errors.AsType[*mq.OpError](err); !ok || oe.Operation != mq.OpOpen {
				t.Errorf("OpenBackend under a context that ended = %v, want the *mq.OpError of an open that drivers/redis returns", err)
			}
			if took > 2*time.Second {
				t.Errorf("OpenBackend outlived its 50ms context by %v, against a server that accepts and does not answer", took-50*time.Millisecond)
			}
		})
	}
}

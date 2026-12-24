package jetstream

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// TestTheDialerTriesEveryAddressOfAName holds the dialer to what nats.go does
// for its own: a name stands for all of its addresses, tried in a random
// order, so the one server that answers is found behind either.
func TestTheDialerTriesEveryAddressOfAName(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("listener's address: %v", err)
	}
	d := &dialer{timeout: 5 * time.Second, dial: new(net.Dialer).DialContext, lookup: func(context.Context, string) ([]string, error) {
		// Nothing listens on the first.
		return []string{"::1", "127.0.0.1"}, nil
	}}
	ctx := t.Context()
	d.ctx.Store(&ctx)
	for range 16 {
		c, err := d.Dial("tcp", net.JoinHostPort("broker.invalid", port))
		if err != nil {
			t.Fatalf("Dial with one of two addresses answering: %v", err)
		}
		_ = c.Close()
	}
}

// TestTheAddressesOfANameShareConnectTimeout holds a name whose addresses are
// all dead to one ConnectTimeout. nats.go divides it between them for its own
// dialer and not for one it is given, so each could take the whole of it.
func TestTheAddressesOfANameShareConnectTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 4 * time.Second
		dials := 0
		d := &dialer{
			timeout: timeout,
			lookup: func(context.Context, string) ([]string, error) {
				return []string{"192.0.2.1", "192.0.2.2", "192.0.2.3", "192.0.2.4"}, nil
			},
			dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
				dials++
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		ctx := t.Context()
		d.ctx.Store(&ctx)
		start := time.Now()
		_, err := d.Dial("tcp", "broker.invalid:4222")
		if !errors.Is(err, context.DeadlineExceeded) || dials != 4 {
			t.Errorf("Dial tried %d of four dead addresses and returned %v, want all four and a deadline", dials, err)
		}
		if took := time.Since(start); took != timeout {
			t.Errorf("four dead addresses took %v, want the one timeout of %v", took, timeout)
		}
	})
}

// TestACancelledOpenEndsItsNameLookup holds the look-up of a server's name to
// Open's context. nats.go makes it with none, so a name server that did not
// answer held a cancelled Open for as long as the resolver went on asking.
func TestACancelledOpenEndsItsNameLookup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	asked := make(chan struct{})
	d := &dialer{timeout: time.Minute, dial: new(net.Dialer).DialContext, lookup: func(ctx context.Context, _ string) ([]string, error) {
		close(asked)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	d.ctx.Store(&ctx)
	dialled := make(chan error, 1)
	go func() {
		_, err := d.Dial("tcp", "broker.invalid:4222")
		dialled <- err
	}()
	<-asked
	cancel()
	select {
	case err := <-dialled:
		if err == nil {
			t.Error("Dial made a connection to a name that has no address")
		}
	case <-time.After(5 * time.Second):
		t.Error("Dial was still looking the name up 5s after its context was cancelled")
	}
}

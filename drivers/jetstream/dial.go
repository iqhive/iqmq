package jetstream

import (
	"context"
	"math/rand/v2"
	"net"
	"sync/atomic"
	"time"

	natsgo "github.com/nats-io/nats.go"
)

// connectWithin is [connectServers] held to ctx.
//
// nats.go's connect takes no context, so a [dialer] of the driver's own ends
// with ctx what nats.go waits for. A connection made as ctx ends is closed:
// Open answers with ctx's error and nothing else.
func connectWithin(ctx context.Context, addrs []string, timeout time.Duration, opts []natsgo.Option) (*natsgo.Conn, error) {
	dialling, dialled := context.WithCancel(ctx)
	defer dialled()
	d := &dialer{timeout: timeout, lookup: net.DefaultResolver.LookupHost, dial: new(net.Dialer).DialContext}
	d.ctx.Store(&dialling)
	nc, err := connectServers(addrs, append(opts, natsgo.SetCustomDialer(d), natsgo.SkipHostLookup()))
	reconnecting := context.WithoutCancel(ctx)
	d.ctx.Store(&reconnecting)
	if ctx.Err() == nil {
		return nc, err
	}
	if err == nil {
		nc.Close()
	}
	return nil, ctx.Err()
}

// dialer makes every socket of a connection the driver dials, the ones of its
// reconnections too, and gives each ConnectTimeout to become a connection.
//
// nats.go sets no deadline before the TLS handshake of a wss:// address, and
// it reconnects holding the lock that every publication and Close needs. So a
// server that accepted a reconnection and never answered held them all for as
// long as it kept the socket open.
type dialer struct {
	timeout time.Duration
	lookup  func(ctx context.Context, host string) ([]string, error)
	dial    func(ctx context.Context, network, address string) (net.Conn, error)
	// ctx is the context of the Open that is connecting, and one that never
	// ends once it has returned: a reconnection belongs to nobody's call.
	ctx atomic.Pointer[context.Context]
}

// Dial implements nats.CustomDialer.
//
// It looks a host name up and tries its addresses the way nats.go does for its
// own dialer, in a random order and with the timeout divided between them.
// nats.go does not divide it for a dialer it is given, and looks the name up
// with no context.
func (d *dialer) Dial(network, address string) (net.Conn, error) {
	ctx := *d.ctx.Load()
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	addrs, _ := d.lookup(ctx, host)
	if len(addrs) == 0 {
		// The dial looks the name up again and says why it cannot.
		addrs = []string{host}
	}
	//nolint:gosec // it spreads connections over a host's addresses, and hides nothing
	rand.Shuffle(len(addrs), func(i, j int) { addrs[i], addrs[j] = addrs[j], addrs[i] })
	var c net.Conn
	for _, addr := range addrs {
		actx, cancel := context.WithTimeout(ctx, d.timeout/time.Duration(len(addrs)))
		c, err = d.dial(actx, network, net.JoinHostPort(addr, port))
		cancel()
		if err == nil {
			return newSocket(ctx, c, d.timeout)
		}
	}
	return nil, err
}

// socket is a TCP connection that nats.go has yet to make a NATS connection of.
// Until it has, no deadline nats.go sets or clears puts off the socket's own,
// and the end of the context it was dialled under closes it.
type socket struct {
	net.Conn
	deadline time.Time
	release  func() bool
	made     atomic.Bool
}

func newSocket(ctx context.Context, c net.Conn, timeout time.Duration) (net.Conn, error) {
	s := &socket{Conn: c, deadline: time.Now().Add(timeout)}
	if err := c.SetDeadline(s.deadline); err != nil {
		_ = c.Close()
		return nil, err
	}
	s.release = context.AfterFunc(ctx, func() { _ = c.Close() })
	return s, nil
}

// SetDeadline with the zero time is how nats.go says it has finished
// connecting, which it does at no other time.
func (s *socket) SetDeadline(t time.Time) error {
	if t.IsZero() {
		s.made.Store(true)
		s.release()
	}
	return s.Conn.SetDeadline(s.capped(t))
}

func (s *socket) SetReadDeadline(t time.Time) error { return s.Conn.SetReadDeadline(s.capped(t)) }

func (s *socket) SetWriteDeadline(t time.Time) error { return s.Conn.SetWriteDeadline(s.capped(t)) }

// capped is t, or the socket's own deadline while that comes first.
func (s *socket) capped(t time.Time) time.Time {
	if s.made.Load() || !t.IsZero() && t.Before(s.deadline) {
		return t
	}
	return s.deadline
}

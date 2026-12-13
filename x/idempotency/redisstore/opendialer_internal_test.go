package redisstore

import (
	"context"
	"errors"
	"io"
	"net"
	"syscall"
	"testing"
	"time"
)

// dialPair is an openDialer under ctx and a listener for it to dial.
func dialPair(t *testing.T, ctx context.Context) (*openDialer, func() (net.Conn, error)) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	d := &openDialer{ctx: ctx}
	return d, func() (net.Conn, error) {
		return d.dial(context.Background(), ln.Addr().String(), &net.Dialer{Timeout: time.Second}, nil)
	}
}

// TestAnOpenItsContextClosedAConnectionOfHasFailed: a context that ended as the
// open finished could close a connection of a client that had been handed out
// as open, whose first command then failed.
func TestAnOpenItsContextClosedAConnectionOfHasFailed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	d, dial := dialPair(t, ctx)
	conn, err := dial()
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	cancel()
	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("setup: the connection of an open whose context ended reads %v, want it closed", err)
	}
	if err := d.opened(nil); !errors.Is(err, context.Canceled) {
		t.Errorf("an open whose context closed its connection answered %v, want the context's error", err)
	}
	// And the other way round, the context ends with every connection untied.
	ctx, cancel = context.WithCancel(context.Background())
	d, dial = dialPair(t, ctx)
	if conn, err = dial(); err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if err := d.opened(nil); err != nil {
		t.Fatalf("opened = %v", err)
	}
	cancel()
	_ = conn.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	if _, err := conn.Read(make([]byte, 1)); errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) {
		t.Errorf("the context closed a connection of a client already open: %v", err)
	}
}

// TestADialThatFinishesAfterAFailedOpenKeepsNoConnection: rueidis may still be
// dialling for a client it has given up on, and closes nothing it gets then.
func TestADialThatFinishesAfterAFailedOpenKeepsNoConnection(t *testing.T) {
	failure := errors.New("synthetic")
	d, dial := dialPair(t, t.Context())
	if err := d.opened(failure); err != failure { //nolint:errorlint // the error itself
		t.Fatalf("opened = %v, want the failure it was given", err)
	}
	if conn, err := dial(); err == nil {
		_ = conn.Close()
		t.Error("a dial begun after the open had failed kept its connection")
	}
	// One under way when the open fails: the failure lands before the dial
	// takes the lock to register its connection.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	d = &openDialer{ctx: t.Context()}
	dialer := &net.Dialer{Timeout: time.Second}
	dialer.Control = func(string, string, syscall.RawConn) error {
		_ = d.opened(failure)
		return nil
	}
	if conn, err := d.dial(context.Background(), ln.Addr().String(), dialer, nil); !errors.Is(err, failure) {
		t.Errorf("a dial that finished after the open had failed = %v, %v, want its failure", conn, err)
	}
	c, err := ln.Accept()
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	defer func() { _ = c.Close() }()
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Errorf("its connection reads %v at the server, want it closed", err)
	}
}

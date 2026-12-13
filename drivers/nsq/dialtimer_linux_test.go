package nsq

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"syscall"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
)

// lateContext has a deadline its own timer never reports: Done stays open and
// Err stays nil. A context's deadline and the socket deadline a dial takes
// from it are two timers for one moment, and this is the moment between them
// when the socket's has fired first.
type lateContext struct {
	context.Context
	deadline time.Time
}

func (c lateContext) Deadline() (time.Time, bool) { return c.deadline, true }

// TestADialThatOutrunsItsContextsTimerReportsTheDeadline: a dial the socket's
// deadline ended before the context's own timer fired comes back from go-nsq as
// the socket's timeout and not as the context's error. The driver reports it
// as the deadline it is all the same, so a caller cannot tell which timer won.
func TestADialThatOutrunsItsContextsTimerReportsTheDeadline(t *testing.T) {
	p, err := newProducer(Config{Addrs: []string{unansweredAddr(t)}}.resolve())
	if err != nil {
		t.Fatalf("newProducer: %v", err)
	}
	defer p.Close()
	// WithCancel gives the context the Done channel a dial needs before it
	// takes the deadline.
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = p.Ping(lateContext{parent, time.Now().Add(50 * time.Millisecond)})
	if !errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Ping = %v, want the socket's own timeout, or the test proves nothing", err)
	}
	mapped := newErrorMapper().Map(mq.OpOpen, "", "", err)
	if !errors.Is(mapped, context.DeadlineExceeded) || mq.CodeOf(mapped) != mq.CodeDeadlineExceeded {
		t.Errorf("the driver reports %v (code %v), want the deadline", mapped, mq.CodeOf(mapped))
	}
}

// unansweredAddr is a loopback address whose connections never finish: the
// socket listens and never accepts, its queue is full, and Linux then drops
// the next connection's SYN.
func unansweredAddr(t *testing.T) string {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("Socket: %v", err)
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := syscall.Listen(fd, 0); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatalf("Getsockname: %v", err)
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(sa.(*syscall.SockaddrInet4).Port))
	for range 16 {
		c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err != nil {
			return addr
		}
		t.Cleanup(func() { _ = c.Close() })
	}
	t.Fatal("16 connections were made to a listener that accepts none")
	return ""
}

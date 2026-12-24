package client_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
)

// The descriptors of the frames framePeer reads, as the third byte of the
// frame's body.
const (
	frameOpen        = 0x10
	frameBegin       = 0x11
	frameAttach      = 0x12
	frameFlow        = 0x13
	frameTransfer    = 0x14
	frameDisposition = 0x15
	frameDetach      = 0x16
	frameEnd         = 0x17
	frameClose       = 0x18
)

// The encoded values framePeer writes.
var (
	null   = []byte{0x40}
	yes    = []byte{0x41}
	no     = []byte{0x42}
	zero   = []byte{0x43}
	window = []byte{0x70, 0x7f, 0xff, 0xff, 0xff}
)

// linkName is the name of every link these tests attach, one to a session.
const linkName = "link"

// framePeer is the far end of a connection that go-amqp runs on, for what
// go-amqp does with its socket: [client.Fake] has none. It answers each frame
// with the least AMQP 1.0 asks for, accepts frames of 512 bytes, and sends one
// message when a receiving link grants credit.
//
// The connection is a pipe without a buffer, so a write of the client's lasts
// until the peer reads it.
type framePeer struct {
	conn net.Conn
	// stop is the descriptor of the frame before which the peer stops reading
	// once, after skip of them. stopped is closed when it does, and it goes
	// on when resume is.
	stop    byte
	skip    int
	stopped chan struct{}
	resume  chan struct{}
	// credit is what a sending link is granted when it attaches.
	credit byte

	transfers atomic.Int64

	mu sync.Mutex
	// ids are the delivery IDs of the transfers read, by session.
	ids map[byte][]byte
}

// dialFramePeer connects to p, which answers until the test ends.
func dialFramePeer(t *testing.T, p *framePeer) client.Conn {
	t.Helper()
	near, far := net.Pipe()
	p.conn, p.stopped, p.resume, p.ids = far, make(chan struct{}), make(chan struct{}), map[byte][]byte{}
	served := make(chan struct{})
	go func() { defer close(served); p.serve() }()
	nc, err := amqp.NewConn(t.Context(), near, nil)
	if err != nil {
		t.Fatalf("NewConn: %v", err)
	}
	conn := client.WrapConn(nc)
	t.Cleanup(func() { _ = conn.Close(); <-served })
	return conn
}

// attachSender begins a session on conn and attaches a sending link to it.
func attachSender(t *testing.T, conn client.Conn) client.Sender {
	t.Helper()
	sess, err := conn.NewSession(t.Context(), nil)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	snd, err := sess.NewSender(t.Context(), "to", &amqp.SenderOptions{Name: linkName})
	if err != nil {
		t.Fatalf("NewSender: %v", err)
	}
	return snd
}

// serve answers the client until the connection ends.
func (p *framePeer) serve() {
	head := make([]byte, 8)
	if _, err := io.ReadFull(p.conn, head); err != nil {
		return
	}
	_, _ = p.conn.Write(head)
	for {
		if _, err := io.ReadFull(p.conn, head); err != nil {
			return
		}
		if size := binary.BigEndian.Uint32(head); size == 8 {
			continue // a keep-alive
		}
		body := make([]byte, 3)
		if _, err := io.ReadFull(p.conn, body); err != nil {
			return
		}
		if body[2] == p.stop {
			if p.skip == 0 {
				p.stop = 0
				close(p.stopped)
				<-p.resume
			}
			p.skip--
		}
		rest := make([]byte, binary.BigEndian.Uint32(head)-11)
		if _, err := io.ReadFull(p.conn, rest); err != nil {
			return
		}
		p.answer(head[6:8], body[2], rest)
	}
}

// answer writes what the peer has to say to one frame.
func (p *framePeer) answer(channel []byte, code byte, fields []byte) {
	name := append([]byte{0xa1, byte(len(linkName))}, linkName...)
	switch code {
	case frameOpen:
		p.write(channel, frameOpen, nil, name, null, []byte{0x70, 0, 0, 2, 0})
	case frameBegin:
		p.write(channel, frameBegin, nil, append([]byte{0x60}, channel...), zero, window, window)
	case frameAttach:
		target := append([]byte{0, 0x53, 0x29}, list(name)...)
		source := append([]byte{0, 0x53, 0x28}, list(name)...)
		role := yes
		// The client's own role is the field after its name and its handle.
		if _, after, _ := bytes.Cut(fields, []byte(linkName)); bytes.IndexByte(after[:3], 0x41) >= 0 {
			role = no
		}
		p.write(channel, frameAttach, nil, name, zero, role, null, null, source, target, null, null, zero)
		if bytes.Equal(role, yes) && p.credit > 0 {
			p.grant(channel[1], p.credit)
		}
	case frameFlow:
		p.write(channel, frameTransfer, []byte{0, 0x53, 0x75, 0xa0, 1, 'x'}, zero, zero, []byte{0xa0, 1, 't'}, zero)
	case frameTransfer:
		p.transfers.Add(1)
		if id, ok := deliveryID(fields); ok {
			p.mu.Lock()
			p.ids[channel[1]] = append(p.ids[channel[1]], id)
			p.mu.Unlock()
		}
	case frameDetach:
		p.write(channel, frameDetach, nil, zero, yes)
	case frameEnd, frameClose:
		p.write(channel, code, nil)
	}
}

// grant gives the sending link of a session its credit, counted from the first
// delivery.
func (p *framePeer) grant(session, credit byte) {
	p.write([]byte{0, session}, frameFlow, nil, zero, window, zero, window, zero, zero, []byte{0x52, credit})
}

// deliveries returns the delivery IDs read on a session.
func (p *framePeer) deliveries(session byte) []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return bytes.Clone(p.ids[session])
}

// deliveryID is the second field of a transfer, behind the handle. Only the
// first frame of a delivery has it.
func deliveryID(fields []byte) (id byte, ok bool) {
	after := fields[3:] // a list of 8-bit size
	if fields[0] == 0xd0 {
		after = fields[9:]
	}
	if after[0] != zero[0] {
		return 0, false // a handle that is not the session's first
	}
	switch after[1] {
	case zero[0]:
		return 0, true
	case 0x52:
		return after[2], true
	}
	return 0, false
}

// write sends one frame: a performative's fields, and the payload behind it.
func (p *framePeer) write(channel []byte, code byte, payload []byte, fields ...[]byte) {
	body := append([]byte{0, 0x53, code}, list(fields...)...)
	body = append(body, payload...)
	frame := binary.BigEndian.AppendUint32(nil, uint32(8+len(body)))
	frame = append(frame, 2, 0)
	frame = append(append(frame, channel...), body...)
	_, _ = p.conn.Write(frame)
}

// list encodes a list of encoded fields.
func list(fields ...[]byte) []byte {
	body := bytes.Join(fields, nil)
	return append([]byte{0xc0, byte(1 + len(body)), byte(len(fields))}, body...)
}

// TestADeadlineLeavesTheConnection has the deadline of a call pass while a
// frame of its is being written, as it does on a network slower than the
// client: the socket's buffer is full, and the write waits for the peer.
//
// go-amqp made the deadline the socket's, so the write failed and the
// connection closed, and every link on it with it.
func TestADeadlineLeavesTheConnection(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop byte
		skip int
		// call makes the call whose deadline passes, on a session of its own.
		call func(t *testing.T, sess client.Session) func(ctx context.Context) error
	}{
		{"a transfer of many frames", frameTransfer, 3, func(t *testing.T, sess client.Session) func(ctx context.Context) error {
			snd, err := sess.NewSender(t.Context(), "to", &amqp.SenderOptions{Name: linkName})
			if err != nil {
				t.Fatalf("NewSender: %v", err)
			}
			return func(ctx context.Context) error {
				_, err := snd.SendWithReceipt(ctx, amqp.NewMessage(make([]byte, 8<<10)), nil)
				if _, cut := errors.AsType[*client.CutError](err); !cut {
					t.Errorf("a transfer whose deadline passed after a few frames ended with %v (%T), want a CutError", err, err)
				}
				return err
			}
		}},
		{"a disposition", frameDisposition, 0, func(t *testing.T, sess client.Session) func(ctx context.Context) error {
			rcv, err := sess.NewReceiver(t.Context(), "from", &amqp.ReceiverOptions{Name: linkName, Credit: -1})
			if err != nil {
				t.Fatalf("NewReceiver: %v", err)
			}
			if err := rcv.IssueCredit(1); err != nil {
				t.Fatalf("IssueCredit: %v", err)
			}
			m, err := rcv.Receive(t.Context(), nil)
			if err != nil {
				t.Fatalf("Receive: %v", err)
			}
			return func(ctx context.Context) error {
				return rcv.Dispose(ctx, m, client.Disposition{Outcome: client.OutcomeAccepted})
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &framePeer{stop: tc.stop, skip: tc.skip, credit: 100}
			conn := dialFramePeer(t, p)
			sess, err := conn.NewSession(t.Context(), nil)
			if err != nil {
				t.Fatalf("NewSession: %v", err)
			}
			call := tc.call(t, sess)

			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			ended := make(chan error, 1)
			go func() { ended <- call(ctx) }()
			<-p.stopped
			// The write is under way, and it still is after the deadline.
			<-ctx.Done()
			time.Sleep(20 * time.Millisecond)
			close(p.resume)
			t.Logf("the call ended with: %v", <-ended)
			select {
			case <-conn.Done():
				t.Fatalf("the connection closed: %v", conn.Err())
			default:
			}

			snd := attachSender(t, conn)
			before := p.transfers.Load()
			if err := snd.Send(t.Context(), amqp.NewMessage([]byte("x")), &amqp.SendOptions{Settled: true}); err != nil {
				t.Fatalf("Send after the call: %v", err)
			}
			if err := snd.Close(t.Context()); err != nil {
				t.Fatalf("detaching: %v", err)
			}
			if got := p.transfers.Load() - before; got != 1 {
				t.Errorf("the peer read %d transfers after the call, want the one sent", got)
			}
		})
	}
}

// TestATransferWithoutCreditLeavesItsLink ends a transfer that waits for the
// link's credit. go-amqp answers it as it answers one that stopped between two
// frames, but the peer has been sent nothing and the link can carry the next.
func TestATransferWithoutCreditLeavesItsLink(t *testing.T) {
	p := &framePeer{}
	snd := attachSender(t, dialFramePeer(t, p))
	for _, size := range []int{1, 8 << 10} {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
		_, err := snd.SendWithReceipt(ctx, amqp.NewMessage(make([]byte, size)), nil)
		cancel()
		if ae, ok := errors.AsType[*amqp.Error](err); !ok || ae.Condition != amqp.ErrCondTransferLimitExceeded {
			t.Fatalf("a transfer of %d bytes without credit: %v, want %s", size, err, amqp.ErrCondTransferLimitExceeded)
		}
		if _, cut := errors.AsType[*client.CutError](err); cut {
			t.Errorf("a transfer of %d bytes that sent nothing is a CutError", size)
		}
	}
	p.grant(0, 1)
	if err := snd.Send(t.Context(), amqp.NewMessage([]byte("x")), &amqp.SendOptions{Settled: true}); err != nil {
		t.Fatalf("Send with credit: %v", err)
	}
	if err := snd.Close(t.Context()); err != nil {
		t.Fatalf("detaching: %v", err)
	}
	if got := p.deliveries(0); !bytes.Equal(got, []byte{0}) {
		t.Errorf("the peer read the deliveries %v, want the one that was sent, numbered 0", got)
	}
}

// TestATransferOfOneFrameIsNeverCut ends the context of a transfer whose only
// frame waits for the connection's writer, which another link's transfer keeps.
//
// go-amqp has given the delivery its ID by then. Its writer used to skip the
// frame, and the gap in the IDs made Artemis close the connection on the next
// transfer.
func TestATransferOfOneFrameIsNeverCut(t *testing.T) {
	for _, end := range []struct {
		name    string
		timeout time.Duration
	}{{"cancelled", time.Minute}, {"timed out", 30 * time.Millisecond}} {
		t.Run(end.name, func(t *testing.T) {
			p := &framePeer{stop: frameTransfer, credit: 100}
			conn := dialFramePeer(t, p)
			ahead, snd := attachSender(t, conn), attachSender(t, conn)
			settled := &amqp.SendOptions{Settled: true}
			keeping := make(chan error, 1)
			go func() { keeping <- ahead.Send(t.Context(), amqp.NewMessage([]byte("ahead")), settled) }()
			<-p.stopped

			ctx, cancel := context.WithTimeout(t.Context(), end.timeout)
			defer cancel()
			ended := make(chan error, 1)
			go func() {
				_, err := snd.SendWithReceipt(ctx, amqp.NewMessage([]byte("late")), nil)
				ended <- err
			}()
			// Time for the frame to reach the writer.
			time.Sleep(20 * time.Millisecond)
			if end.timeout == time.Minute {
				cancel()
			}
			<-ctx.Done()
			close(p.resume)
			if err := <-keeping; err != nil {
				t.Fatalf("the transfer ahead: %v", err)
			}
			want := []byte{0, 1}
			if err := <-ended; err != nil {
				// On a slow host the frame may not have got that far.
				want = []byte{0}
				if _, cut := errors.AsType[*client.CutError](err); cut {
					t.Errorf("a transfer of one frame was cut: %v", err)
				}
			}
			if err := snd.Send(t.Context(), amqp.NewMessage([]byte("next")), settled); err != nil {
				t.Fatalf("the next transfer: %v", err)
			}
			if err := snd.Close(t.Context()); err != nil {
				t.Fatalf("detaching: %v", err)
			}
			if got := p.deliveries(1); !bytes.Equal(got, want) {
				t.Errorf("the peer read the deliveries %v on the link, want %v", got, want)
			}
		})
	}
}

// TestSendCarriesSettledTransfersOnly keeps a transfer that needs its answer off
// Send, on the library's link and on the fake peer's. go-amqp waits for the
// answer under the context of the transfer, which never says that it has ended,
// so a wait that timed out came back as a success.
func TestSendCarriesSettledTransfersOnly(t *testing.T) {
	p := &framePeer{credit: 100}
	fake, err := client.NewFake(nil).Dial(t.Context(), "amqp://peer", nil)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	for name, conn := range map[string]client.Conn{"go-amqp": dialFramePeer(t, p), "fake": fake} {
		t.Run(name, func(t *testing.T) {
			snd := attachSender(t, conn)
			for _, opts := range []*amqp.SendOptions{nil, {}} {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
				err := snd.Send(ctx, amqp.NewMessage([]byte("x")), opts)
				cancel()
				if err == nil {
					t.Errorf("Send with %+v succeeded without an answer", opts)
				}
			}
		})
	}
	if got := p.transfers.Load(); got != 0 {
		t.Errorf("the peer read %d transfers, want none", got)
	}
}

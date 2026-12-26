package stomp

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	gostomp "github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/activemq/stomp/internal/stompsrv"
)

// More than one goroutine repairs a source whose connection has gone: the
// socket's death notice ([Source.socketDied]), the subscription's pump
// ([Source.fail]) and the repair of the client's own connection
// ([Source.connectionLost]). The next fetch can subscribe again as soon as one
// of them has forgotten the connection, while another is still at work. The
// tests here hold one of them at work.

// TestADeathNoticeHoldsTheSourceUntilItsTokensAreInvalid has a death notice wait
// for the lock of the source's token table. mu has to be held meanwhile, so that
// nothing comes between the notice's check of the connection and the
// invalidation. It used to be free. The pump could repair the source there and
// the next fetch subscribe again, and the notice then invalidated the new
// subscription's tokens.
func TestADeathNoticeHoldsTheSourceUntilItsTokensAreInvalid(t *testing.T) {
	t.Parallel()
	s := probeSource(t, 1)
	conn := &gostomp.Conn{}
	s.conn = conn
	release := holdTable(t, s.table)
	noticed := make(chan struct{})
	go func() {
		defer close(noticed)
		s.socketDied(conn)
	}()
	eventually(t, "the death notice to come to the token table", func() bool {
		return parked("sync.Mutex.Lock", fmt.Sprintf("driverkit.(*TokenTable).InvalidateAll(%p", s.table))
	})
	if s.mu.TryLock() {
		s.mu.Unlock()
		t.Error("the source can be repaired and subscribed again between the death notice's check of the connection " +
			"and its invalidation, which then takes the new subscription's tokens")
	}
	release()
	<-noticed
	if s.conn != nil || s.sub2 != nil {
		t.Error("the death notice did not forget the connection it was about")
	}
}

// holdTable holds table's lock until the function it returns is called.
// [driverkit.TokenTable.Complete] asks, with the lock held, whether the outcome
// it records is ambiguous, and that unwraps the error it was given.
func holdTable(t *testing.T, table *driverkit.TokenTable) (release func()) {
	t.Helper()
	token, ok := table.Claim(nil)
	if !ok {
		t.Fatal("the token table is full")
	}
	if _, err := table.Settle(token); err != nil {
		t.Fatalf("Settle: %v", err)
	}
	outcome := slowOutcome{unwrapping: make(chan struct{}), let: make(chan struct{})}
	completed := make(chan struct{})
	go func() {
		defer close(completed)
		_ = table.Complete(token, outcome)
	}()
	release = sync.OnceFunc(func() {
		close(outcome.let)
		<-completed
	})
	t.Cleanup(release)
	select {
	case <-outcome.unwrapping:
	case <-time.After(requeueBudget):
		t.Fatal("the token table recorded an outcome without unwrapping it, so nothing holds its lock")
	}
	return release
}

// slowOutcome is an error whose Unwrap, called once, waits for let.
type slowOutcome struct{ unwrapping, let chan struct{} }

func (slowOutcome) Error() string { return "an outcome that is slow to unwrap" }

func (o slowOutcome) Unwrap() error {
	close(o.unwrapping)
	<-o.let
	return nil
}

// TestAClientLossThatIsSlowToCloseHoldsNothingUp loses the client's connection
// while the source's own socket is slow to close, so that the repair stands in
// that close. The rest of the source goes on without it.
func TestAClientLossThatIsSlowToCloseHoldsNothingUp(t *testing.T) {
	t.Parallel()

	// The client dials again and the next fetch subscribes again before the
	// close returns, with the broker's whole window in the new buffer. The
	// repair used to swap the buffer after the close and threw that window away.
	// Nothing was left to acknowledge it, so the broker sent nothing more.
	t.Run("the next subscription", func(t *testing.T) {
		t.Parallel()
		srv, b, s := requeueFixture(t, reconnecting)
		finish := loseClientHeld(t, b, s)
		eventually(t, "the client to dial again", func() bool { return b.Reconnects() == 1 })
		ctx, cancel := context.WithTimeout(context.Background(), requeueBudget)
		defer cancel()
		if err := s.ensureSubscribed(ctx); err != nil {
			t.Fatalf("subscribing again: %v", err)
		}
		if err := srv.WaitSubscribed(s.Destination(), 2, requeueBudget); err != nil {
			t.Fatal(err)
		}
		for i := range 4 {
			if _, err := srv.Deliver(s.Destination(), stompsrv.Message{Body: []byte(fmt.Sprint("after-", i))}); err != nil {
				t.Fatalf("Deliver: %v", err)
			}
		}
		eventually(t, "the window to be buffered", func() bool { return s.buffer().Len() == 4 })
		finish()
		if n := s.buffer().Len(); n != 4 {
			t.Fatalf("%d of the 4 deliveries the new subscription had buffered are left", n)
		}
		for _, d := range fetchAll(t, s, 4) {
			if err := s.Settler().Ack(ctx, &d); err != nil {
				t.Errorf("Ack of %s: %v", d.Message.Body, err)
			}
		}
		if err := srv.WaitFrames(frame.ACK, 4, requeueBudget); err != nil {
			t.Error(err)
		}
	})

	// Only the close of the buffer the repair replaced wakes a fetch that waits
	// on it, and Run gives its fetch no deadline.
	t.Run("a waiting fetch", func(t *testing.T) {
		t.Parallel()
		_, b, s := requeueFixture(t, reconnecting)
		waited := make(chan error, 1)
		buffer := s.buffer()
		go func() {
			_, err := s.Fetch(context.Background(), make([]mq.DriverDelivery, 1))
			waited <- err
		}()
		eventually(t, "the fetch to wait", func() bool {
			return parked("select", fmt.Sprintf("driverkit.(*PushAdapter).Fetch(%p", buffer))
		})
		loseClientHeld(t, b, s)
		select {
		case err := <-waited:
			if mq.CodeOf(err) != mq.CodeUnavailable {
				t.Errorf("the fetch returned %v, want the loss of the connection", err)
			}
		case <-time.After(requeueBudget):
			t.Errorf("the fetch was still waiting %v later, for the source's socket to close", requeueBudget)
		}
	})

	// The pump of a consumer that is behind is parked on that buffer too, and
	// Close waits for the pump. Close has a bound of its own for go-stomp
	// ([libraryCloseWait]), and the socket's close can take longer.
	t.Run("Close", func(t *testing.T) {
		t.Parallel()
		_, s := parkedBehindAFullBuffer(t, 6)
		loseClientHeld(t, s.b, s)
		closed := make(chan error, 1)
		go func() { closed <- s.Close() }()
		select {
		case err := <-closed:
			if err != nil {
				t.Errorf("Close: %v", err)
			}
		case <-time.After(requeueBudget):
			t.Errorf("Close was still waiting %v later, for the source's socket to close", requeueBudget)
		}
	})
}

// loseClientHeld loses the client's connection and returns once the repair
// stands in the close of the source's own socket. The client's socket closes
// too, which has the supervisor dial again. The function it returns lets the
// source's socket close and waits for the repair to end.
func loseClientHeld(t *testing.T, b *Backend, s *Source) (finish func()) {
	t.Helper()
	conn := sourceConn(s)
	slow := &slowClose{Conn: b.writerOf(conn), closing: make(chan struct{}), let: make(chan struct{})}
	b.writers.Store(conn, &watchedConn{Conn: slow, dead: func(error) {}, closed: make(chan struct{}), born: time.Now()})
	b.mu.Lock()
	client, sock := b.conn, b.sock
	b.mu.Unlock()
	repaired := make(chan struct{})
	go func() { // as a publication that met the loss does
		defer close(repaired)
		b.connectionLostFor(client, gostomp.ErrClosedUnexpectedly)
	}()
	finish = sync.OnceFunc(func() {
		close(slow.let)
		<-repaired
	})
	t.Cleanup(finish)
	select {
	case <-slow.closing:
	case <-time.After(requeueBudget):
		t.Fatal("the client's repair did not close the source's socket")
	}
	_ = sock.Conn.Close()
	return finish
}

// slowClose is a socket whose Close, called once, waits for let. crypto/tls's
// can wait up to five seconds for a peer that reads nothing to take its close
// notice.
type slowClose struct {
	net.Conn
	closing, let chan struct{}
}

func (c *slowClose) Close() error {
	close(c.closing)
	<-c.let
	return c.Conn.Close()
}

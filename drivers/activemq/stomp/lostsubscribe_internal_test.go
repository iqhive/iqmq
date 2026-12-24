package stomp

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	gostomp "github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"
	"go.uber.org/goleak"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/drivers/activemq/stomp/internal/stompsrv"
	"github.com/iqhive/iqmq/internal/activemq"
)

// go-stomp loses a SUBSCRIBE queued while its process loop for the connection
// is ending. The loop is the only reader of the write queue, and the only
// place that enters a subscription in the map every message and every error is
// handed out from. So the subscription whose SUBSCRIBE it never took hears
// nothing: no delivery, no terminal message, no close of its channel. The
// caller was told the subscribe worked.
//
// The tests here put a source's SUBSCRIBE in that place, and ask that the
// source finds out.

// holdAtItsEnd parks go-stomp's process loop for conn, the server's newest
// connection, on its way out, and returns the call that lets it finish. A
// frame queued on conn in between is one go-stomp never takes.
//
// What parks it is a frame it cannot get past: the broker's ERROR, after which
// it returns without another look at its write queue, and a subscription of the
// test's own whose channel is full and unread, which the loop blocks on as it
// hands that ERROR round. It answers a publication waiting for its receipt
// before any subscription, so the one made here says when the loop has taken
// the ERROR.
//
// end sends the ERROR. [stompsrv.Server.ErrorFrameOnly] leaves the socket
// open, so the driver has heard nothing yet; [stompsrv.Server.ErrorFrame]
// closes it, so the connection's death notice comes as well.
func holdAtItsEnd(t *testing.T, srv *stompsrv.Server, conn *gostomp.Conn, end func(string) error) func() {
	t.Helper()
	_, release := fillHeld(t, srv, conn, 0)
	srv.HoldReceiptsOn(heldDest, 1)
	sends := srv.Count(frame.SEND)
	answered := make(chan error, 1)
	go func() { answered <- conn.Send(heldDest, "", nil, gostomp.SendOpt.Receipt) }()
	if err := srv.WaitFrames(frame.SEND, sends+1, requeueBudget); err != nil {
		t.Fatalf("the publication that waits for the ERROR frame: %v", err)
	}
	if err := end("the broker is going away"); err != nil {
		t.Fatalf("sending the ERROR frame: %v", err)
	}
	select {
	case err := <-answered:
		if err == nil {
			t.Fatal("go-stomp reports a RECEIPT for the publication, and the server sent an ERROR frame")
		}
	case <-time.After(requeueBudget):
		t.Fatalf("go-stomp's process loop did not take the ERROR frame within %v", requeueBudget)
	}
	return release
}

// heldDest is what [fillHeld]'s subscription is on.
const heldDest = "held"

// fillHeld subscribes on conn, the server's newest connection, and has the
// server send that subscription all that go-stomp passes on while nothing
// reads it, and more messages beyond that. Its channel takes 16 and the
// library's reader holds one, so go-stomp's process loop blocks on the first
// one beyond, or on the subscription's error when the connection ends. The
// call it returns starts reading.
func fillHeld(t *testing.T, srv *stompsrv.Server, conn *gostomp.Conn, more int) (*gostomp.Subscription, func()) {
	t.Helper()
	held, err := conn.Subscribe(heldDest, gostomp.AckAuto)
	if err != nil {
		t.Fatalf("subscribing the held subscription: %v", err)
	}
	ended := make(chan struct{})
	release := sync.OnceFunc(func() {
		go func() {
			defer close(ended)
			for range held.C {
			}
		}()
	})
	t.Cleanup(func() {
		release()
		select {
		case <-ended:
		case <-time.After(requeueBudget):
			t.Error("go-stomp never closed the held subscription's channel: its connection has not ended")
		}
	})
	if err := srv.WaitLive(heldDest, 1, requeueBudget); err != nil {
		t.Fatalf("the held subscription: %v", err)
	}
	for i := range cap(held.C) + 1 + more {
		if _, err := srv.Deliver(heldDest, stompsrv.Message{Body: []byte(fmt.Sprint("held-", i))}); err != nil {
			t.Fatalf("Deliver to the held subscription: %v", err)
		}
	}
	return held, release
}

// holdLoop blocks go-stomp's process loop for conn, the server's newest
// connection, on a message for the subscription it returns. go-stomp takes no
// frame that is queued on conn until one more message of that subscription is
// read, or the call it returns has all of them read.
func holdLoop(t *testing.T, srv *stompsrv.Server, conn *gostomp.Conn) (*gostomp.Subscription, func()) {
	t.Helper()
	held, release := fillHeld(t, srv, conn, 1)
	// The loop stands in that send for a moment with every message it hands
	// over. It is there for good once the subscription's reader is blocked, on a
	// full channel that nothing reads.
	eventually(t, "the held subscription's reader to block", func() bool {
		return parked("chan send", fmt.Sprintf("go-stomp/stomp/v3.(*Subscription).readLoop(%p", held))
	})
	eventually(t, "go-stomp's process loop to block", func() bool { return loopBlocked(conn) })
	return held, release
}

// loopBlocked reports whether go-stomp's process loop for conn is handing a
// message to a subscription that does not take it.
func loopBlocked(conn *gostomp.Conn) bool {
	return parked("chan send", fmt.Sprintf("go-stomp/stomp/v3.processLoop(%p", conn))
}

// parked reports whether a goroutine waits in state, as a stack trace names it,
// with call on its stack.
func parked(state, call string) bool {
	stacks := make([]byte, 1<<22)
	stacks = stacks[:runtime.Stack(stacks, true)]
	for g := range strings.SplitSeq(string(stacks), "\n\n") {
		if strings.Contains(g, "["+state) && strings.Contains(g, call) {
			return true
		}
	}
	return false
}

// fetched is what one Fetch returned.
type fetched struct {
	d   mq.DriverDelivery
	n   int
	err error
}

// startFetch runs one Fetch, bounded by requeueBudget, on a goroutine of its
// own.
func startFetch(s *Source) <-chan fetched {
	out := make(chan fetched, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), requeueBudget)
		defer cancel()
		dst := make([]mq.DriverDelivery, 1)
		n, err := s.Fetch(ctx, dst)
		out <- fetched{dst[0], n, err}
	}()
	return out
}

// dropSource drops the source's connection, the server's newest, and returns
// once the source has forgotten it and its subscription has nothing more to
// say.
func dropSource(t *testing.T, srv *stompsrv.Server, b *Backend, s *Source) {
	t.Helper()
	s.mu.Lock()
	conn, pumpDone := s.conn, s.pumpDone
	s.mu.Unlock()
	if err := srv.DropConnection(); err != nil {
		t.Fatalf("DropConnection: %v", err)
	}
	socketForgotten(t, s)
	eventually(t, "the first subscription to end", func() bool { return stopped(pumpDone) && b.writerOf(conn) == nil })
	_ = s.takeErr()
}

// dialHeld runs dialling, which dials a connection for a source, and holds it
// at its first use of mu after the dial. It returns the connection, with mu
// locked.
func dialHeld(t *testing.T, srv *stompsrv.Server, b *Backend, mu *sync.Mutex, dialling func()) *gostomp.Conn {
	t.Helper()
	known := map[any]bool{}
	b.writers.Range(func(conn, _ any) bool {
		known[conn] = true
		return true
	})
	srv.GateConnects(true)
	connects := srv.Count(frame.CONNECT)
	dialling()
	if err := srv.WaitFrames(frame.CONNECT, connects+1, requeueBudget); err != nil {
		srv.GateConnects(false)
		t.Fatalf("nothing was dialled: %v", err)
	}
	mu.Lock()
	srv.GateConnects(false)
	var dialled *gostomp.Conn
	eventually(t, "the dial to finish", func() bool {
		b.writers.Range(func(conn, _ any) bool {
			if !known[conn] {
				dialled, _ = conn.(*gostomp.Conn)
			}
			return dialled == nil
		})
		return dialled != nil
	})
	return dialled
}

// awaitQueued waits until n frames are in conn's write queue, which its held
// process loop will never take.
func awaitQueued(t *testing.T, conn *gostomp.Conn, n int) {
	t.Helper()
	eventually(t, fmt.Sprint(n, " frame(s) to be queued on the ending connection"), func() bool {
		return conn.Stats().CurrentWriteChanSize >= n
	})
}

// saysTheConnectionWent fails the test unless f reported the connection's loss
// as something to retry. A fetch nobody woke reports its own deadline.
func saysTheConnectionWent(t *testing.T, f fetched) {
	t.Helper()
	if f.n != 0 || mq.CodeOf(f.err) != mq.CodeUnavailable || !mq.IsRetryable(f.err) {
		t.Fatalf("the fetch whose SUBSCRIBE go-stomp never sent returned n=%d err=%v (code %v, retryable %v), want a "+
			"retryable Unavailable: go-stomp tells nobody, so a fetch waiting for a delivery waits for good", f.n,
			f.err, mq.CodeOf(f.err), mq.IsRetryable(f.err))
	}
}

// consumes fetches from s until its queue has a subscription again, the
// server's subscribes-th for it, hands it one delivery and settles that, and
// asserts that nothing of the lost subscription is left.
func consumes(t *testing.T, srv *stompsrv.Server, s *Source, subscribes int) {
	t.Helper()
	out := startFetch(s)
	if err := srv.WaitLive(s.Destination(), 1, requeueBudget); err != nil {
		t.Fatalf("the source never subscribed again: %v", err)
	}
	if got := srv.Subscribes(s.Destination()); got != subscribes {
		t.Errorf("the server read %d SUBSCRIBE frames for the source, want %d", got, subscribes)
	}
	if _, err := srv.Deliver(s.Destination(), stompsrv.Message{Body: []byte("after")}); err != nil {
		t.Fatalf("Deliver on the new subscription: %v", err)
	}
	f := <-out
	if f.n != 1 || f.err != nil || string(f.d.Message.Body) != "after" {
		t.Fatalf("the fetch on the new subscription returned n=%d err=%v", f.n, f.err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), requeueBudget)
	defer cancel()
	if err := s.Settler().Ack(ctx, &f.d); err != nil {
		t.Errorf("acknowledging the delivery made on the new subscription: %v", err)
	}
	s.mu.Lock()
	dying := s.stillDying(s.dying)
	s.mu.Unlock()
	if dying != nil {
		t.Errorf("the connection whose SUBSCRIBE was lost is still kept, its pump stopped=%v: every one lost would "+
			"be kept until Close", stopped(dying.done))
	}
	start := time.Now()
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if took := time.Since(start); took >= libraryCloseWait/2 {
		t.Errorf("Close took %v: it waited for the lost subscription's pump", took.Round(time.Millisecond))
	}
}

// TestAParkedFetchHearsThatItsSubscribeWasLost is a consumer whose connection
// drops just as it is made. The fetch that dialled it subscribes and waits for
// a delivery, and go-stomp ends the connection without taking the SUBSCRIBE.
// Nothing told that fetch: Run sat on a queue filling up behind it, on a
// client that reported itself healthy, until the process was restarted.
//
// Each case is one order of the connection's end and the subscribe.
func TestAParkedFetchHearsThatItsSubscribeWasLost(t *testing.T) {
	t.Parallel()

	t.Run("go-stomp ends a connection the source has subscribed on", func(t *testing.T) {
		t.Parallel()
		srv, b, s := requeueFixture(t, reconnecting)
		dropSource(t, srv, b, s)
		ctx, cancel := context.WithTimeout(context.Background(), requeueBudget)
		defer cancel()
		conn, err := s.connection(ctx)
		if err != nil {
			t.Fatalf("dialling the replacement: %v", err)
		}
		release := holdAtItsEnd(t, srv, conn, srv.ErrorFrameOnly)
		out := startFetch(s)
		awaitQueued(t, conn, 1)
		release()
		saysTheConnectionWent(t, <-out)
		consumes(t, srv, s, 2)
	})

	t.Run("the socket dies before the source has the connection", func(t *testing.T) {
		t.Parallel()
		srv, b, s := requeueFixture(t, reconnecting)
		dropSource(t, srv, b, s)
		var out <-chan fetched
		conn := dialHeld(t, srv, b, &s.mu, func() { out = startFetch(s) })
		sock := b.writerOf(conn)
		release := holdAtItsEnd(t, srv, conn, srv.ErrorFrame)
		// The notice finds no connection to name, and is not given again: the
		// source goes on to take a dead connection for its own.
		eventually(t, "the death notice", sock.fired.Load)
		s.mu.Unlock()
		awaitQueued(t, conn, 1)
		release()
		saysTheConnectionWent(t, <-out)
		consumes(t, srv, s, 2)
	})

	t.Run("the source forgets the connection before it subscribes", func(t *testing.T) {
		t.Parallel()
		srv, b, s := requeueFixture(t, reconnecting)
		dropSource(t, srv, b, s)
		var out <-chan fetched
		conn := dialHeld(t, srv, b, &b.mu, func() { out = startFetch(s) })
		eventually(t, "the source to have the connection", func() bool { return sourceConn(s) == conn })
		release := holdAtItsEnd(t, srv, conn, srv.ErrorFrame)
		socketForgotten(t, s)
		b.mu.Unlock()
		awaitQueued(t, conn, 1)
		release()
		saysTheConnectionWent(t, <-out)
		consumes(t, srv, s, 2)
	})
}

// TestAnOpenWhoseSubscribeWasLostSaysSo is that loss on the connection a
// source is opened on. OpenSource returned no error, so a Consumer call handed
// back a consumer that had never subscribed: its Run received nothing, and on
// Classic, where the SUBSCRIBE is what creates the queue, everything published
// meanwhile went nowhere.
func TestAnOpenWhoseSubscribeWasLostSaysSo(t *testing.T) {
	t.Parallel()
	srv := artemisServer(t)
	cfg := Config{
		Broker:         activemq.Artemis,
		Addrs:          []string{srv.Addr()},
		ReceiptTimeout: requeueBudget,
		DialTimeout:    requeueBudget,
	}
	reconnecting(&cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 3*requeueBudget)
	defer cancel()
	b, err := OpenBackend(ctx, cfg)
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	source := mq.SourceConfig{Topic: "orders", Subscription: "workers", Prefetch: 4}

	type opened struct {
		src mq.Source
		err error
	}
	out := make(chan opened, 1)
	conn := dialHeld(t, srv, b, &b.mu, func() {
		go func() {
			src, err := b.OpenSource(ctx, source)
			out <- opened{src, err}
		}()
	})
	release := holdAtItsEnd(t, srv, conn, srv.ErrorFrameOnly)
	b.mu.Unlock()
	awaitQueued(t, conn, 1)
	release()
	got := <-out
	if got.err == nil {
		s, _ := got.src.(*Source)
		f := <-startFetch(s)
		t.Fatalf("OpenSource returned no error, and the server read %d SUBSCRIBE frames; the source's first fetch "+
			"returned n=%d err=%v", srv.Count(frame.SUBSCRIBE)-1, f.n, f.err)
	}
	if mq.CodeOf(got.err) != mq.CodeUnavailable || !mq.IsRetryable(got.err) {
		t.Fatalf("OpenSource returned %v (code %v, retryable %v), want a retryable Unavailable", got.err,
			mq.CodeOf(got.err), mq.IsRetryable(got.err))
	}

	src, err := b.OpenSource(ctx, source)
	if err != nil {
		t.Fatalf("opening the source again: %v", err)
	}
	s, ok := src.(*Source)
	if !ok {
		t.Fatalf("OpenSource returned %T", src)
	}
	consumes(t, srv, s, 1)
}

// TestAFetchDuringTheClientsOutageDoesNotWaitForALostSubscribe is that loss
// when the client's own connection dies, and its repair closes the connection
// the source has just dialled. A fetch made while the client reconnects waits
// for the dead subscription's pump, which has the broker's reason, before it
// answers, and the pump of a subscription go-stomp never knew has none to
// read: the fetch went on waiting once the client was back.
func TestAFetchDuringTheClientsOutageDoesNotWaitForALostSubscribe(t *testing.T) {
	t.Parallel()
	srv, b, s := requeueFixture(t, reconnecting)
	dropSource(t, srv, b, s)
	ctx, cancel := context.WithTimeout(context.Background(), 3*requeueBudget)
	defer cancel()
	conn, err := s.connection(ctx)
	if err != nil {
		t.Fatalf("dialling the replacement: %v", err)
	}
	release := holdAtItsEnd(t, srv, conn, srv.ErrorFrameOnly)
	out := startFetch(s)
	awaitQueued(t, conn, 1)
	srv.GateConnects(true)
	loseBackendConnection(t, b)
	release()
	saysTheConnectionWent(t, <-out)
	start := time.Now()
	saysTheConnectionWent(t, <-startFetch(s))
	if took := time.Since(start); took >= requeueBudget/2 {
		t.Errorf("a fetch made while the client reconnects returned after %v, its own deadline: it waited for a "+
			"subscription that go-stomp never knew to end", took.Round(time.Millisecond))
	}
	srv.GateConnects(false)
	awaitBackend(ctx, t, b)
	consumes(t, srv, s, 2)
}

// TestAFetchThatGivesUpOnItsSubscribeLeavesNoSubscriptionBehind is a fetch
// whose context ends while its SUBSCRIBE waits in go-stomp's write queue, on a
// connection the broker has stopped reading. The frame is still going out, so
// the source lets the connection go: kept, it would carry a subscription
// nothing reads once the broker reads again, and the broker would share the
// queue's messages with it.
func TestAFetchThatGivesUpOnItsSubscribeLeavesNoSubscriptionBehind(t *testing.T) {
	t.Parallel()
	srv, b, s := requeueFixture(t, reconnecting)
	dropSource(t, srv, b, s)
	ctx, cancel := context.WithTimeout(context.Background(), requeueBudget)
	defer cancel()
	conn, err := s.connection(ctx)
	if err != nil {
		t.Fatalf("dialling the replacement: %v", err)
	}
	if err := srv.StopReading(); err != nil {
		t.Fatal(err)
	}
	sock := b.writerOf(conn)
	for sock.stalled() < stallWindow {
		if conn.Stats().CurrentWriteChanSize == 0 {
			if err := conn.Send("/queue/filler", "", stalledBody()); err != nil {
				t.Fatalf("filling the socket's buffers: %v", err)
			}
		}
		time.Sleep(time.Millisecond)
	}
	fillers := conn.Stats().CurrentWriteChanSize

	fctx, stop := context.WithCancel(ctx)
	defer stop()
	out := make(chan fetched, 1)
	go func() {
		n, err := s.Fetch(fctx, make([]mq.DriverDelivery, 1))
		out <- fetched{n: n, err: err}
	}()
	awaitQueued(t, conn, fillers+1)
	stop()
	if f := <-out; f.n != 0 || mq.CodeOf(f.err) != mq.CodeCanceled {
		t.Fatalf("the fetch returned n=%d err=%v (code %v), want its own context's end", f.n, f.err, mq.CodeOf(f.err))
	}
	srv.ResumeReading()
	consumes(t, srv, s, 2)
}

// TestCloseEndsWhenGoStompLostTheSubscribe is a source closed as the
// connection it has just subscribed on ends, with the frame Close sends queued
// behind the SUBSCRIBE go-stomp never took. It was an UNSUBSCRIBE, and
// go-stomp's Unsubscribe waits for the subscription to end. Nothing ends one
// go-stomp never knew, the connection's own end included, so Close never
// returned, nor did Client.Close with it.
func TestCloseEndsWhenGoStompLostTheSubscribe(t *testing.T) {
	t.Parallel()
	srv, b, s := requeueFixture(t, reconnecting)
	dropSource(t, srv, b, s)
	ctx, cancel := context.WithTimeout(context.Background(), requeueBudget)
	defer cancel()
	conn, err := s.connection(ctx)
	if err != nil {
		t.Fatalf("dialling the replacement: %v", err)
	}
	release := holdAtItsEnd(t, srv, conn, srv.ErrorFrameOnly)
	out := startFetch(s)
	awaitQueued(t, conn, 1)
	// The subscription Close would unsubscribe is installed a moment after
	// its SUBSCRIBE is queued, when it is installed at all.
	for deadline := time.Now().Add(100 * time.Millisecond); !s.subscribed() && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	awaitQueued(t, conn, 2)
	release()
	select {
	case err := <-closed:
		if err != nil {
			t.Errorf("Close: %v", err)
		}
	case <-time.After(2 * requeueBudget):
		t.Fatalf("Close had not returned %v after the connection ended", 2*requeueBudget)
	}
	if f := <-out; f.n != 0 || mq.CodeOf(f.err) != mq.CodeClosed {
		t.Errorf("the fetch the close found subscribing returned n=%d err=%v (code %v), want ErrClosed", f.n, f.err,
			mq.CodeOf(f.err))
	}
}

// TestAQuestionWhoseSubscribeWasLostEndsWithItsConnection is that loss on the
// connection a question under Config.VerifyQueueAddress runs over, as the
// question subscribes to its reply queue. It went on waiting for the answer
// until Config.ReceiptTimeout, 30 seconds by default, and the open or the
// fetch that asked it waited as long.
func TestAQuestionWhoseSubscribeWasLostEndsWithItsConnection(t *testing.T) {
	t.Parallel()
	srv, b, _ := requeueFixture(t, reconnecting)
	ctx, cancel := context.WithTimeout(context.Background(), requeueBudget)
	defer cancel()
	conn, _, err := b.dialOne(ctx, srv.Addr(), func(error) {})
	if err != nil {
		t.Fatalf("dialling the question's connection: %v", err)
	}
	defer func() { _ = conn.MustDisconnect() }()
	release := holdAtItsEnd(t, srv, conn, srv.ErrorFrameOnly)
	asked := make(chan error, 1)
	go func() {
		_, err := b.ask(ctx, conn, replyQueuePrefix+"lost", "orders.workers")
		asked <- err
	}()
	awaitQueued(t, conn, 1)
	release()
	if err := <-asked; !isConnGone(err) {
		t.Errorf("the question returned %v, want the end of its connection: nothing else ends a subscription go-stomp "+
			"never knew, so the question waited for its own deadline", err)
	}
}

// The tests below are the other way round: go-stomp does take the SUBSCRIBE,
// after the subscribe that queued it has given up on it. The broker answers
// with what the queue holds, and go-stomp passes 17 messages on to a
// subscription nothing reads. The 18th stops its process loop, which every
// RECEIPT, every heart-beat and the connection's end go through as well.
//
// They are not parallel because they look at every goroutine there is.

// unreadBacklog is more than go-stomp passes on to a subscription nothing
// reads, by more than its queues between the socket and the process loop take.
func unreadBacklog() []stompsrv.Message {
	msgs := make([]stompsrv.Message, 60)
	for i := range msgs {
		msgs[i].Body = []byte(fmt.Sprint("backlog-", i))
	}
	return msgs
}

// readerWaits waits until go-stomp has read all it has room for on conn, whose
// process loop is blocked, so that its reader is blocked as well.
func readerWaits(t *testing.T, conn *gostomp.Conn) {
	t.Helper()
	eventually(t, "go-stomp to read all it has room for", func() bool {
		return loopBlocked(conn) && parked("chan send", fmt.Sprintf("go-stomp/stomp/v3.readLoop(%p", conn))
	})
}

// closesPromptly requires that the Close under way, which closed reports, waits
// neither for a RECEIPT nor for all of the time it gives go-stomp, and that
// nothing of conn is left after it.
func closesPromptly(t *testing.T, closed <-chan error, conn *gostomp.Conn, running goleak.Option) {
	t.Helper()
	start := time.Now()
	if err := <-closed; err != nil {
		t.Errorf("Close: %v", err)
	}
	if took := time.Since(start); took >= libraryCloseWait {
		t.Errorf("Close took %v, with Config.ReceiptTimeout at %v", took.Round(time.Millisecond), requeueBudget)
	}
	nothingLeft(t, conn, running)
}

// nothingLeft requires that no goroutine is left that was not there in running,
// and that go-stomp's process loop for conn took every frame its reader had
// queued. A loop that stops before that can leave the reader blocked for good.
// Whether it does is chance, and that it left frames is not.
func nothingLeft(t *testing.T, conn *gostomp.Conn, running goleak.Option) {
	t.Helper()
	if err := goleak.Find(running); err != nil {
		t.Errorf("goroutines left after Close: %v", err)
	}
	if n := conn.Stats().CurrentReadChanSize; n != 0 {
		t.Errorf("go-stomp's process loop stopped with %d frames still queued by its reader, which can stay for good", n)
	}
}

// TestCloseDuringASubscribeDoesNotWaitForItsReceipt closes a source while a
// fetch waits for go-stomp to take its SUBSCRIBE. go-stomp takes it, and
// Close's DISCONNECT behind it. Nothing read the subscription, so the RECEIPT
// stayed behind the backlog: Close waited for Config.ReceiptTimeout, 30 seconds
// by default, and go-stomp's goroutines for the connection stayed for good.
func TestCloseDuringASubscribeDoesNotWaitForItsReceipt(t *testing.T) {
	srv, b, s := requeueFixture(t, reconnecting)
	dropSource(t, srv, b, s)
	running := goleak.IgnoreCurrent()
	ctx, cancel := context.WithTimeout(context.Background(), requeueBudget)
	defer cancel()
	conn, err := s.connection(ctx)
	if err != nil {
		t.Fatalf("dialling the replacement: %v", err)
	}
	srv.OnSubscribe(s.Destination(), func() { _, _ = srv.Deliver(s.Destination(), unreadBacklog()...) })
	_, release := holdLoop(t, srv, conn)
	out := startFetch(s)
	awaitQueued(t, conn, 1)
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	awaitQueued(t, conn, 2)
	release()
	closesPromptly(t, closed, conn, running)
	if f := <-out; f.n != 0 || mq.CodeOf(f.err) != mq.CodeClosed {
		t.Errorf("the fetch the close found subscribing returned n=%d err=%v (code %v), want ErrClosed", f.n, f.err,
			mq.CodeOf(f.err))
	}
}

// TestAFetchThatGivesUpAsGoStompTakesItsSubscribeLeavesNothingRunning is a
// fetch whose context ends while its SUBSCRIBE is queued. go-stomp takes the
// frame before the fetch has dropped the connection, and has read part of the
// backlog when it does. go-stomp's goroutines for that connection stayed for
// good, three for each such fetch. Close comes with that part still to be
// handed out, and has to leave go-stomp the time to do it.
func TestAFetchThatGivesUpAsGoStompTakesItsSubscribeLeavesNothingRunning(t *testing.T) {
	srv, b, s := requeueFixture(t, reconnecting)
	dropSource(t, srv, b, s)
	running := goleak.IgnoreCurrent()
	ctx, cancel := context.WithTimeout(context.Background(), requeueBudget)
	defer cancel()
	conn, err := s.connection(ctx)
	if err != nil {
		t.Fatalf("dialling the replacement: %v", err)
	}
	// One more message for the held subscription stops the loop again, ahead of
	// the backlog.
	srv.OnSubscribe(s.Destination(), func() {
		_, _ = srv.Deliver(heldDest, stompsrv.Message{Body: []byte("again")})
		_, _ = srv.Deliver(s.Destination(), unreadBacklog()...)
	})
	held, release := holdLoop(t, srv, conn)
	fctx, stop := context.WithCancel(ctx)
	defer stop()
	out := make(chan fetched, 1)
	go func() {
		n, err := s.Fetch(fctx, make([]mq.DriverDelivery, 1))
		out <- fetched{n: n, err: err}
	}()
	awaitQueued(t, conn, 1)
	// The fetch takes mu between giving up and dropping the connection.
	s.mu.Lock()
	unlock := sync.OnceFunc(s.mu.Unlock)
	defer unlock()
	stop()
	eventually(t, "the fetch to give up on its SUBSCRIBE", func() bool {
		return parked("sync.Mutex.Lock", fmt.Sprintf("(*Source).subscribe(%p", s))
	})
	<-held.C
	readerWaits(t, conn)
	if n := conn.Stats().CurrentWriteChanSize; n != 0 {
		t.Errorf("go-stomp has %d frames to take, want the SUBSCRIBE taken", n)
	}
	unlock()
	if f := <-out; f.n != 0 || mq.CodeOf(f.err) != mq.CodeCanceled {
		t.Errorf("the fetch returned n=%d err=%v (code %v), want its own context's end", f.n, f.err, mq.CodeOf(f.err))
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	eventually(t, "Close to wait for go-stomp, or to return", func() bool {
		return len(closed) > 0 || parked("select", fmt.Sprintf("(*Source).Close(%p", s))
	})
	release()
	closesPromptly(t, closed, conn, running)
}

// TestAConnectionTheSourceDropsLeavesNothingRunning drops a connection that has
// a backlog still to hand out, in each of the ways a source does that. It used
// go-stomp's MustDisconnect, and the reader for that connection could stay for
// good.
func TestAConnectionTheSourceDropsLeavesNothingRunning(t *testing.T) {
	for _, tc := range []struct {
		name string
		// drop has s drop conn, and returns what waits for the call to end.
		drop func(t *testing.T, s *Source, conn *gostomp.Conn) (ended func())
	}{
		{"the client's own connection is lost", func(_ *testing.T, s *Source, _ *gostomp.Conn) func() {
			s.connectionLost(gostomp.ErrClosedUnexpectedly)
			return func() {}
		}},
		{"a subscription in doubt is replaced", func(_ *testing.T, s *Source, _ *gostomp.Conn) func() {
			s.replaceConnection()
			return func() {}
		}},
		{"a requeue gives up on its UNSUBSCRIBE", func(t *testing.T, s *Source, conn *gostomp.Conn) func() {
			t.Helper()
			s.mu.Lock()
			which := s.subGen
			s.mu.Unlock()
			ctx, stop := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() {
				defer close(done)
				_ = s.reset(ctx, which)
			}()
			// The frame stays in the queue, behind the blocked loop.
			awaitQueued(t, conn, 1)
			stop()
			return func() { <-done }
		}},
		{"a retire has no time for an UNSUBSCRIBE", func(_ *testing.T, s *Source, conn *gostomp.Conn) func() {
			s.mu.Lock()
			sub, which := s.sub2, s.subGen
			s.mu.Unlock()
			ctx, stop := context.WithCancel(context.Background())
			stop()
			s.retire(ctx, conn, sub, which)
			return func() {}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, b, s := requeueFixture(t, reconnecting)
			dropSource(t, srv, b, s)
			running := goleak.IgnoreCurrent()
			ctx, cancel := context.WithTimeout(context.Background(), requeueBudget)
			defer cancel()
			if err := s.ensureSubscribed(ctx); err != nil {
				t.Fatalf("subscribing again: %v", err)
			}
			if err := srv.WaitLive(s.Destination(), 1, requeueBudget); err != nil {
				t.Fatalf("subscribing again: %v", err)
			}
			conn := sourceConn(s)
			_, release := holdLoop(t, srv, conn)
			if _, err := srv.Deliver(s.Destination(), unreadBacklog()...); err != nil {
				t.Fatalf("Deliver: %v", err)
			}
			readerWaits(t, conn)
			ended := tc.drop(t, s, conn)
			eventually(t, "the source to drop the connection", func() bool { return b.writerOf(conn) == nil })
			release()
			ended()
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
			nothingLeft(t, conn, running)
		})
	}
}

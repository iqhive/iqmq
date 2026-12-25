package stomp

import (
	"context"
	"testing"
	"time"

	gostomp "github.com/go-stomp/stomp/v3"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/activemq/stomp/internal/stompsrv"
	"github.com/iqhive/iqmq/internal/activemq"
)

// Whatever ends a subscription records it in the source and then swaps the
// buffer, and closing the old buffer is what wakes a waiting fetch
// ([Source.swapBuffer]). Before it waits, a fetch takes the buffer and asks
// whether the source is subscribed, so an end can fall between any two of its
// steps.

// TestAnEndAtAnyStepOfAFetchWakesIt has each thing that ends a subscription do
// so after the fetch's first, second and third use of mu. After the third it
// has only its wait left. The fetch used to take the buffer after its question,
// and an end between the two left it waiting on the fresh one, which nothing
// fills or closes until a fetch subscribes again. Run makes one fetch at a time
// and gives it no deadline: the consumer received nothing more, Run did not
// return, and the client was Ready.
func TestAnEndAtAnyStepOfAFetchWakesIt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string // the method that ends the subscription
		end  func(*Source)
		want mq.ErrorCode
	}{
		{"refuseForeign", func(s *Source) { s.refuseForeign(1, "orders.orders") }, mq.CodeConflict},
		{"fail", func(s *Source) { s.fail(1, nil, gostomp.ErrClosedUnexpectedly) }, mq.CodeUnavailable},
		{"connectionLost", func(s *Source) { s.connectionLost(gostomp.ErrClosedUnexpectedly) }, mq.CodeUnavailable},
		// A requeue whose own SUBSCRIBE fails: the client has no connection.
		{"reset", func(s *Source) { _ = s.reset(context.Background(), 1) }, mq.CodeUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b, err := newBackend(Config{Broker: activemq.Artemis, Addrs: []string{"127.0.0.1:1"}}.resolve(), nil,
				driverkit.ClientOwned)
			if err != nil {
				t.Fatalf("newBackend: %v", err)
			}
			t.Cleanup(func() { _ = b.Close() })
			for uses := 1; uses <= 3; uses++ {
				for range 10 {
					s := probeSource(t, 1)
					s.b, s.gen, s.dialled = b, b.Generation(), true
					if err := fetchAcross(t, s, uses, tc.end); mq.CodeOf(err) != tc.want {
						t.Fatalf("the subscription ended after the fetch had used mu %d times, and the fetch returned %v "+
							"(code %v), want %v", uses, err, mq.CodeOf(err), tc.want)
					}
				}
			}
		})
	}
}

// fetchAcross runs a fetch from s, has end run once the fetch has used mu that
// many times, and returns what the fetch reported.
func fetchAcross(t *testing.T, s *Source, uses int, end func(*Source)) error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan error, 1)
	s.mu.Lock()
	go func() {
		_, err := s.Fetch(ctx, make([]mq.DriverDelivery, 1))
		out <- err
	}()
	for range uses - 1 {
		back := make(chan struct{})
		passMu(s, func() {
			s.mu.Lock() // for the test, which passes it on again
			close(back)
		})
		<-back
	}
	passMu(s, func() { end(s) })
	select {
	case err := <-out:
		return err
	case <-time.After(requeueBudget):
		t.Fatalf("the subscription ended after the fetch had used mu %d times, and the fetch was still waiting %v "+
			"later: nothing fills or closes the buffer it waits on, and Run gives its fetch no deadline", uses, requeueBudget)
		return nil
	}
}

// passMu hands mu, which the caller holds, to the fetch from s for one use, and
// from there straight to next.
//
// A [sync.Mutex] goes from one waiter to the next like that when the first has
// waited a millisecond and then lost it to a newcomer, here the TryLock. Nothing
// promises it, and on a busy machine either may come late, so a round can miss
// and the test runs ten of each. With the buffer taken after the question, at
// least 45 in 60 of the rounds that ended the subscription between the two left
// the fetch waiting, whatever ended it and however busy the machine was.
func passMu(s *Source, next func()) {
	time.Sleep(time.Millisecond) // the fetch comes to mu, or parks
	go next()
	time.Sleep(2 * time.Millisecond) // next comes to it as well
	s.mu.Unlock()
	if s.mu.TryLock() {
		time.Sleep(time.Millisecond)
		s.mu.Unlock()
	}
}

// TestAFetchThatSwapsTheBufferItselfReportsNothing is a fetch on a consumer that
// was behind when its connection died. It swaps the buffer to free the dead
// subscription's pump ([Source.closeDeadBuffer]) and subscribes again. The
// buffer it took before that is closed by then, the pump may have put one more
// delivery into it, and the connection's death is recorded. None of that is this
// fetch's answer: it subscribes once and hands out what comes next.
func TestAFetchThatSwapsTheBufferItselfReportsNothing(t *testing.T) {
	t.Parallel()
	srv, s := parkedBehindAFullBuffer(t, 6)
	if err := srv.DropConnection(); err != nil { // the source's socket is the newest
		t.Fatalf("DropConnection: %v", err)
	}
	socketForgotten(t, s)
	out := startFetch(s)
	if err := srv.WaitSubscribed(s.Destination(), 2, requeueBudget); err != nil {
		t.Fatalf("the fetch did not subscribe again: %v", err)
	}
	if _, err := srv.Deliver(s.Destination(), stompsrv.Message{Body: []byte("after")}); err != nil {
		t.Fatalf("Deliver on the new subscription: %v", err)
	}
	f := <-out
	if f.n != 1 || f.err != nil {
		t.Fatalf("the fetch that subscribed again returned n=%d err=%v, want the delivery made after it", f.n, f.err)
	}
	if got := string(f.d.Message.Body); got != "after" {
		t.Errorf("the fetch that subscribed again handed out %q, which came over the connection that died", got)
	}
	if got := srv.Subscribes(s.Destination()); got != 2 {
		t.Errorf("the server read %d SUBSCRIBE frames, want 2: the open's and the fetch's", got)
	}
}

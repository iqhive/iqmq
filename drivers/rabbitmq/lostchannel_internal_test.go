package rabbitmq

import (
	"context"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// TestALostChannelIsClearedAwayBeforeTheSourceHasAnother attaches a source
// again, as the dial loop does, while the pump of its old channel stands in the
// clean-up. The token table's lock holds the pump there. The attach has to wait
// for it, and the source then receives and settles the message the broker took
// back.
//
// The attach used to go through. The pump let go of the source's lock once it
// had marked the channel lost, and only then invalidated the tokens and emptied
// the ring. A pump that stood still in between for as long as a reconnection
// takes threw away what the new channel had delivered. The broker went on
// holding those messages for the consumer, and when they were its whole
// prefetch it received nothing more, with Run going on and Health Ready.
func TestALostChannelIsClearedAwayBeforeTheSourceHasAnother(t *testing.T) {
	_, src, _, conn := deliveredOverAFake(t)
	release := holdTable(t, src.tokens)
	for _, ch := range conn.Channels() {
		ch.CloseWith(&amqp.Error{Code: amqp.PreconditionFailed, Reason: "PRECONDITION_FAILED", Server: true})
	}
	for deadline := time.Now().Add(5 * time.Second); !src.stranded.Load(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the source still had its channel 5s after the broker closed it")
		}
	}

	attached := make(chan error, 1)
	go func() { attached <- src.reattach(t.Context()) }()
	var err error
	select {
	case err = <-attached:
		t.Error("the source had another channel before its old one was cleared away, so the clean-up can throw away " +
			"what the new channel has delivered")
		release()
	case <-time.After(200 * time.Millisecond):
		release()
		err = <-attached
	}
	if err != nil {
		t.Fatalf("attaching the source again: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	again := make([]mq.DriverDelivery, 1)
	if n, err := src.Fetch(ctx, again); n != 1 {
		t.Fatalf("Fetch on the new channel returned %d deliveries and %v, want the message the broker took back", n, err)
	}
	if err := (*settler)(src).Ack(ctx, &again[0]); err != nil {
		t.Errorf("acknowledging the message on the new channel: %v", err)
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
	case <-time.After(5 * time.Second):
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

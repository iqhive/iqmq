package pulsar

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/drivers/pulsar/internal/pulsarapi"
)

// nackCounter is a consumer that counts the negative acknowledgements written
// through it. Everything else is the embedded nil interface, which a test that
// reaches it fails on loudly.
type nackCounter struct {
	pulsar.Consumer
	nacks atomic.Int32
}

// NackID implements pulsar.Consumer.
func (c *nackCounter) NackID(pulsar.MessageID) { c.nacks.Add(1) }

// ackCounter is a consumer that counts the acknowledgements written through
// it, as nackCounter counts the negative ones.
type ackCounter struct {
	pulsar.Consumer
	acks atomic.Int32
}

// AckID implements pulsar.Consumer.
func (c *ackCounter) AckID(pulsar.MessageID) error { c.acks.Add(1); return nil }

// TestAnAckWithResponseOnAClosedSourceWritesNothing holds settler.ack's guard:
// under Config.AckWithResponse the acknowledgement is waited for on a
// goroutine Close accounts for, and one counted after Close has looked would
// run behind its back. A delivery claimed as its source closes, before Close
// marks it lost, writes nothing, is given back by the close, and answers
// ErrLeaseLost.
func TestAnAckWithResponseOnAClosedSourceWritesNothing(t *testing.T) {
	cons := &ackCounter{}
	src := &source{b: &Backend{cfg: Config{AckWithResponse: true}}, cons: cons, inflight: map[BatchPosition]*delivery{}}
	src.closed.Store(true)
	set := &settler{src: src}
	ref := &delivery{src: src, pos: BatchPosition{Entry: 1, Index: -1}}
	src.supersede(ref)
	d := mq.DriverDelivery{Ref: ref}
	if err := set.Ack(t.Context(), &d); !errors.Is(err, mq.ErrLeaseLost) {
		t.Fatalf("an Ack on a closed source = %v, want ErrLeaseLost", err)
	}
	if n := cons.acks.Load(); n != 0 {
		t.Fatalf("%d acknowledgement(s) written on a closed source, want none", n)
	}
	if got := ref.state.Load(); got != stateLost {
		t.Fatalf("the delivery's state is %d, want lost (%d)", got, stateLost)
	}
}

// lookupCounter is a client that counts Ping's lookups.
type lookupCounter struct {
	pulsarapi.Client
	lookups atomic.Int32
}

// TopicPartitions implements pulsarapi.Client.
func (c *lookupCounter) TopicPartitions(string) ([]string, error) { c.lookups.Add(1); return nil, nil }

// TestAPingDuringTeardownLooksNothingUp holds probe's guard: the lookup runs
// on a goroutine teardown waits for, and one added after teardown has set
// closed would run behind its back, against a client being closed.
func TestAPingDuringTeardownLooksNothingUp(t *testing.T) {
	cl := &lookupCounter{}
	b := &Backend{cl: cl, pingTopic: "persistent://public/default/pinged", closed: true}
	if err := b.probe(t.Context()); !errors.Is(err, mq.ErrClosed) {
		t.Fatalf("a probe during teardown = %v, want ErrClosed", err)
	}
	if n := cl.lookups.Load(); n != 0 {
		t.Fatalf("%d lookup(s) made during teardown, want none", n)
	}
}

// TestADeliveryPastItsGuardIsGivenBackAndForgotten holds the lease check's
// terminal transition: the sweeper only gives back an ACTIVE delivery, so a
// settlement that finds the guard passed and takes the delivery out of
// circulation has to give the message back and forget it itself, or the
// message is never redelivered and the in-flight map keeps it for ever.
func TestADeliveryPastItsGuardIsGivenBackAndForgotten(t *testing.T) {
	cons := &nackCounter{}
	src := &source{b: &Backend{}, cons: cons, lease: time.Minute, inflight: map[BatchPosition]*delivery{}}
	set := &settler{src: src}
	ref := &delivery{src: src, pos: BatchPosition{Entry: 1}}
	ref.expires.Store(1)
	src.supersede(ref)
	d := mq.DriverDelivery{Ref: ref}
	if err := set.Extend(t.Context(), &d, time.Second); !errors.Is(err, mq.ErrLeaseLost) {
		t.Fatalf("Extend past the guard returned %v, want ErrLeaseLost", err)
	}
	if n := cons.nacks.Load(); n != 1 {
		t.Fatalf("the lost delivery was given back %d times, want once", n)
	}
	src.mu.Lock()
	n := len(src.inflight)
	src.mu.Unlock()
	if n != 0 {
		t.Fatalf("the in-flight map holds %d lost deliveries, want 0", n)
	}
}

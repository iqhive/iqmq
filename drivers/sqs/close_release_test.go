package sqs_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/driverkit/flush"
	sq "github.com/iqhive/iqmq/drivers/sqs"
	"github.com/iqhive/iqmq/drivers/sqs/sqsfake"
)

// observedAPI is the fake with what a closing source does to it made visible:
// every receipt handle a ReceiveMessage minted, every release (a visibility
// change to zero, single or batched) per handle, and -- once hang is set -- a
// service that has stopped answering visibility changes and single sends,
// where every such call blocks until its context ends.
type observedAPI struct {
	*sqsfake.Server

	hang atomic.Bool
	// waits counts the visibility calls that found the service hanging with
	// time left on their context, so each one cost the caller a wait.
	waits atomic.Int64

	mu       sync.Mutex
	received map[string]bool
	released map[string]int
	// gate, when set, holds up every single send until it is closed, and held
	// counts the sends that came to it.
	gate chan struct{}
	held int
}

func newObservedAPI() *observedAPI {
	return &observedAPI{
		Server:   sqsfake.New(sqsfake.Options{StaleHandleDeletes: true}),
		received: map[string]bool{},
		released: map[string]int{},
	}
}

func (o *observedAPI) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, opts ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	out, err := o.Server.ReceiveMessage(ctx, in, opts...)
	if err == nil {
		o.mu.Lock()
		for i := range out.Messages {
			o.received[aws.ToString(out.Messages[i].ReceiptHandle)] = true
		}
		o.mu.Unlock()
	}
	return out, err
}

func (o *observedAPI) ChangeMessageVisibility(ctx context.Context, in *sqs.ChangeMessageVisibilityInput, opts ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error) {
	if in.VisibilityTimeout == 0 {
		o.count(aws.ToString(in.ReceiptHandle))
	}
	if o.hanging(ctx) {
		return nil, ctx.Err()
	}
	return o.Server.ChangeMessageVisibility(ctx, in, opts...)
}

func (o *observedAPI) ChangeMessageVisibilityBatch(ctx context.Context, in *sqs.ChangeMessageVisibilityBatchInput, opts ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	for i := range in.Entries {
		if in.Entries[i].VisibilityTimeout == 0 {
			o.count(aws.ToString(in.Entries[i].ReceiptHandle))
		}
	}
	if o.hanging(ctx) {
		return nil, ctx.Err()
	}
	return o.Server.ChangeMessageVisibilityBatch(ctx, in, opts...)
}

func (o *observedAPI) SendMessage(ctx context.Context, in *sqs.SendMessageInput, opts ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	o.mu.Lock()
	gate := o.gate
	if gate != nil {
		o.held++
	}
	o.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if o.hanging(ctx) {
		return nil, ctx.Err()
	}
	return o.Server.SendMessage(ctx, in, opts...)
}

// holdSends holds up every single send from now on, until the function it
// returns is called.
func (o *observedAPI) holdSends() (letGo func()) {
	gate := make(chan struct{})
	o.mu.Lock()
	o.gate = gate
	o.mu.Unlock()
	return func() { close(gate) }
}

// holds reports whether a send is being held up, or has been.
func (o *observedAPI) holds() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.held > 0
}

func (o *observedAPI) count(handle string) {
	o.mu.Lock()
	o.released[handle]++
	o.mu.Unlock()
}

// hanging blocks until ctx ends when the service has been told to hang, and
// reports whether it did.
func (o *observedAPI) hanging(ctx context.Context) bool {
	if !o.hang.Load() {
		return false
	}
	if ctx.Err() == nil {
		o.waits.Add(1)
	}
	<-ctx.Done()
	return true
}

// openObserved is openOn over the observed fake.
func openObserved(t *testing.T, api *observedAPI, opts ...func(*sq.Config)) *harness {
	t.Helper()
	cfg := sq.Config{
		Region:          "fake-region-1",
		AccessKeyID:     "AKIAFAKE",
		SecretAccessKey: "not-a-real-secret",
		AutoCreate:      true,
		WaitTime:        time.Second,
		AckDeadline:     time.Hour,
		Clock:           clock{s: api.Server},
	}
	for _, fn := range opts {
		fn(&cfg)
	}
	back, err := sq.BackendWithAPI(t.Context(), api, api.Server, driverkit.ClientBorrowed, cfg)
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	h := &harness{t: t, server: api.Server, back: back, cfg: cfg}
	h.client = mq.NewClient(back, mq.WithClock(cfg.Clock))
	t.Cleanup(func() {
		api.hang.Store(false)
		if err := h.client.Close(); err != nil {
			t.Errorf("closing the client: %v", err)
		}
	})
	return h
}

// heldAnswer is one ReceiveMessage answer that its poller is held up part-way
// through: first messages that reach the ring, undecodable ones after them and
// behind those the rest.
type heldAnswer struct{ first, undecodable, rest int }

// openHeld opens a consumer over api whose one poller is held up part-way
// through a, and returns it with its queue and with what lets the poller go on.
//
// A message that cannot be decoded is moved to the dead-letter queue as it is
// admitted, and here that queue does not answer. So the poller waits in the
// first move, with that message and the ones behind it in its hands. The
// messages before it are in the ring, and Close's drain owns those.
func openHeld(t *testing.T, api *observedAPI, a heldAnswer, opts ...func(*sq.Config)) (h *harness, name string, cons *mq.ConsumerHandle, letGo func()) {
	t.Helper()
	h = openObserved(t, api, append(opts, func(c *sq.Config) {
		c.Pollers = 1
		c.MaxMessages = 10
		c.DeadLetterQueue = "dead"
	})...)
	name = topic(t, "held-answer")
	for i := range a.first {
		h.publish(name, &mq.Message{Body: fmt.Appendf(nil, "first %d", i)})
	}
	sendUndecodable(t, h, api, name, a.undecodable)
	for i := range a.rest {
		h.publish(name, &mq.Message{Body: fmt.Appendf(nil, "rest %d", i)})
	}
	letGo = api.holdSends()
	cons = h.consumer(name, 128)
	waitFor(t, 10*time.Second, "the poller to be held up part-way through its answer", api.holds)
	if inv, want := h.invisible(name), a.first+a.undecodable+a.rest; inv != want {
		t.Fatalf("%d messages invisible with the poller held up, want %d", inv, want)
	}
	return h, name, cons, letGo
}

// assertReleasedExactlyOnce fails unless every receipt handle the fake minted
// was released once, and nothing else was.
func assertReleasedExactlyOnce(t *testing.T, api *observedAPI, received int) {
	t.Helper()
	api.mu.Lock()
	defer api.mu.Unlock()
	if len(api.received) != received {
		t.Fatalf("the fake minted %d receipt handles, want %d", len(api.received), received)
	}
	var twice, never, stranger []string
	for handle := range api.received {
		switch n := api.released[handle]; {
		case n == 0:
			never = append(never, handle)
		case n > 1:
			twice = append(twice, handle+"x"+strconv.Itoa(n))
		}
	}
	for handle := range api.released {
		if !api.received[handle] {
			stranger = append(stranger, handle)
		}
	}
	sort.Strings(twice)
	sort.Strings(never)
	if len(never) > 0 || len(twice) > 0 || len(stranger) > 0 {
		t.Fatalf("Close's releases do not match what the source received: never released %v; released more than "+
			"once %v; released but never received %v", never, twice, stranger)
	}
}

// TestCloseReleasesEveryReceivedMessageExactlyOnce is the accounting the
// fix for TestCloseReleasesUnfetchedDeliveries has to satisfy from BOTH sides.
// Every message a closing source received and did not
// hand out is released -- the lower bound the flaky test was about -- and
// none is released twice: the messages of the interrupted answer that were
// already admitted are in the ring, Close's drain releases those, and a
// poller that released from the start of its answer rather than from the
// message its push failed on would release them again.
func TestCloseReleasesEveryReceivedMessageExactlyOnce(t *testing.T) {
	api := newObservedAPI()
	h, name, cons, _ := openHeld(t, api, heldAnswer{first: 5, undecodable: 1, rest: 4})

	if err := cons.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if inv := h.invisible(name); inv != 0 {
		t.Fatalf("%d messages still invisible after Close returned", inv)
	}
	assertReleasedExactlyOnce(t, api, 10)
}

// TestCloseReleasesAnInterruptedAnswerWithItsUndecodableMessages: the
// undecodable messages of the answer a poller was admitting are released with
// the rest of that answer when Close interrupts it, once each. They are held
// back to be released with the answer rather than one call each, so an
// interrupted answer is the one place they could be lost.
//
// The poller is held up in the move of the first of three, whose dead-letter
// queue does not answer. Close ends that move, the other two are not moved any
// more, and all three are still on the queue.
func TestCloseReleasesAnInterruptedAnswerWithItsUndecodableMessages(t *testing.T) {
	api := newObservedAPI()
	h, name, cons, _ := openHeld(t, api, heldAnswer{first: 2, undecodable: 3, rest: 5})

	if err := cons.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if inv := h.invisible(name); inv != 0 {
		t.Fatalf("%d messages still invisible after Close returned", inv)
	}
	assertReleasedExactlyOnce(t, api, 10)
}

// TestCloseLeavesAReceiptWhoseWindowClosedAlone: Close makes visible again
// what the ring holds and what a poller was admitting, by receipt
// handle, and it used to do so without the lease check every settlement makes.
// Once those windows have closed and another consumer has received the
// messages, the handles are stale, and on the reading of the service this fake
// models (StaleHandleDeletes) the release made the OTHER consumer's copies
// visible, so a third consumer received them while the second still worked on
// them. A message whose window has closed is visible already and needs no
// release. Here the ring's delivery and the two messages in the poller's hands
// are all stale.
func TestCloseLeavesAReceiptWhoseWindowClosedAlone(t *testing.T) {
	h, name, cons, _ := openHeld(t, newObservedAPI(), heldAnswer{first: 1, undecodable: 1, rest: 1}, func(c *sq.Config) {
		c.AckDeadline = 30 * time.Second
	})

	h.server.Advance(31 * time.Second)
	out, err := h.server.ReceiveMessage(t.Context(), &sqs.ReceiveMessageInput{
		QueueUrl: aws.String(h.server.QueueURL(h.queue(name))), MaxNumberOfMessages: 10, VisibilityTimeout: 30,
	})
	if err != nil || len(out.Messages) != 3 {
		t.Fatalf("the other consumer's ReceiveMessage: %d message(s), %v; want all three", len(out.Messages), err)
	}
	if err := cons.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if inv := h.invisible(name); inv != 3 {
		t.Fatalf("after Close, %d of the 3 messages the other consumer holds are still invisible: Close released "+
			"receipt handles whose windows had closed, and made the other consumer's copies visible", inv)
	}
}

// TestCloseIsBoundedWhenTheServiceStopsAnswering: releasing is Close's work,
// so a service that has stopped answering visibility changes costs Close's
// releases their bound and no more. The bound is two
// waits of Config.APITimeout -- one for the answer the poller was admitting,
// one for the ring's drain -- whatever the number of messages, because each
// is one batched release under one deadline. It is the RELEASES' bound: a
// coalescing Settle policy's held settlements are flushed after them, each
// run with an APITimeout of its own, and this test uses the default policy,
// which holds none.
//
// It used to be one wait per MESSAGE: a release per handle, each with a fresh
// APITimeout because context.WithoutCancel strips the caller's deadline along
// with its cancellation. Here that is ten.
//
// The poller's own move to the dead-letter queue has the same bound, and Close
// is called well inside it.
func TestCloseIsBoundedWhenTheServiceStopsAnswering(t *testing.T) {
	const apiTimeout = time.Second
	api := newObservedAPI()
	_, _, cons, _ := openHeld(t, api, heldAnswer{first: 5, undecodable: 1, rest: 4}, func(c *sq.Config) {
		c.APITimeout = apiTimeout
	})

	api.hang.Store(true)
	start := time.Now()
	if err := cons.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	took := time.Since(start)
	// The count is the assertion; the duration is its consequence, with an
	// allowance for scheduling on a loaded two-core runner that is still a
	// fraction of the old cost.
	if waits := api.waits.Load(); waits > 2 {
		t.Errorf("Close waited out %d visibility calls against a service that stopped answering, want at most 2 "+
			"(the poller's answer and the ring's drain, one batch each under one deadline)", waits)
	}
	if limit := 2*apiTimeout + 600*time.Millisecond; took > limit {
		t.Errorf("Close took %v against a service that stopped answering, want under %v (two APITimeouts of %v)",
			took, limit, apiTimeout)
	}
}

// TestCloseGivesBackOnceWhatAReceiveHasDropped: a Receive comes to a2 and b2, which the
// driver gives back for the order of their groups, and the consumer is closed meanwhile.
// A request takes 5ms to reach the service and its answer as long. Whichever comes first,
// and wherever that request is, one has come there for each message by the time that both
// have returned: the message waits out its window without one, and a second may take it
// from the consumer that has it by then.
func TestCloseGivesBackOnceWhatAReceiveHasDropped(t *testing.T) {
	const window, trip = 30 * time.Second, 5 * time.Millisecond
	for after := time.Duration(0); after <= 5*trip; after += time.Millisecond {
		for range 2 {
			synctest.Test(t, func(t *testing.T) {
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				api := newDistantService(server, 0, 0)
				c := lateConsumer(t, api, server, window, []string{"a1", "b1"}, []string{"a2", "b2", "a3"})
				api.mu.Lock()
				held := []string{api.last["a2"], api.last["b2"], api.last["a3"]}
				api.mu.Unlock()
				api.slowDown(trip, trip)
				ended := make(chan struct{})
				go func() {
					defer close(ended)
					_, _ = c.Receive(context.Background(), make([]mq.Delivery, 1))
				}()
				time.Sleep(after)
				if err := c.Close(); err != nil {
					t.Errorf("Close = %v", err)
				}
				<-ended
				api.mu.Lock()
				defer api.mu.Unlock()
				for i, handle := range held {
					if n := api.released[handle]; n != 1 {
						t.Errorf("closed %v after the Receive began: %d requests came to give back message %d of 3, want one", after, n, i+1)
					}
				}
			})
		}
	}
}

// sendUndecodable puts n messages on the topic's queue that this driver
// cannot decode: an encoding attribute naming no encoding it knows.
func sendUndecodable(t *testing.T, h *harness, api *observedAPI, name string, n int) {
	t.Helper()
	out, err := api.GetQueueUrl(t.Context(), &sqs.GetQueueUrlInput{QueueName: aws.String(h.queue(name))})
	if err != nil {
		t.Fatalf("GetQueueUrl: %v", err)
	}
	entries := make([]types.SendMessageBatchRequestEntry, 0, n)
	for i := range n {
		entries = append(entries, types.SendMessageBatchRequestEntry{
			Id:          aws.String(strconv.Itoa(i)),
			MessageBody: aws.String("undecodable"),
			MessageAttributes: map[string]types.MessageAttributeValue{
				"iqmq-enc": {DataType: aws.String("String"), StringValue: aws.String("bogus")},
			},
		})
	}
	if _, err := api.SendMessageBatch(t.Context(), &sqs.SendMessageBatchInput{QueueUrl: out.QueueUrl, Entries: entries}); err != nil {
		t.Fatalf("SendMessageBatch: %v", err)
	}
}

// TestCloseIsBoundedWhenAnAnswerCannotBeDecoded: the messages of an answer
// this driver cannot decode are dead-lettered one send at a time, under the
// poller's round, which Close cancels, so a service that has stopped answering
// costs Close one APITimeout for them however many there are.
// They were released one call at a time, each with a fresh APITimeout: ten
// undecodable messages cost Close ten, and a send per message is that shape
// again.
func TestCloseIsBoundedWhenAnAnswerCannotBeDecoded(t *testing.T) {
	const apiTimeout = 200 * time.Millisecond
	api := newObservedAPI()
	h := openObserved(t, api, func(c *sq.Config) {
		c.Pollers = 1
		c.MaxMessages = 10
		c.APITimeout = apiTimeout
		c.DeadLetterQueue = "dead"
	})
	name := topic(t, "undecodable-close")
	h.publish(name, &mq.Message{Body: []byte("good")})
	cons := h.consumer(name, 15)
	d := h.receiveOne(cons, 5*time.Second)
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	api.hang.Store(true)
	sendUndecodable(t, h, api, name, 10)
	bound := time.Now().Add(10 * time.Second)
	for api.waits.Load() < 1 {
		if time.Now().After(bound) {
			t.Fatal("the poller never started dead-lettering the undecodable answer")
		}
		runtime.Gosched()
	}
	start := time.Now()
	if err := cons.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	took := time.Since(start)
	if waits := api.waits.Load(); waits > 1 {
		t.Errorf("dead-lettering an answer of ten undecodable messages waited out %d sends against a "+
			"service that stopped answering, want 1: Close cancels the move it interrupts and the rest", waits)
	}
	if limit := apiTimeout + 600*time.Millisecond; took > limit {
		t.Errorf("Close took %v with the poller dead-lettering an undecodable answer, want under %v", took, limit)
	}
}

// TestAConsumerOpenedBesideClientCloseIsStartedBeforeTheTeardownTakesIt holds
// OpenSource to one order: a source the backend has registered is a started
// one.
//
// OpenSource registered the source under the backend's lock and started its
// pollers after unlocking. A Client.Close whose teardown took the source in
// between closed it, waiting on the pollers' WaitGroup, while the opener's
// start was adding to it and launching them: a WaitGroup Add racing its Wait,
// and pollers started after Close had returned. The root reaches it with
// Client.Consumer beside Client.Close, which nothing serialises. It fails
// under -race only.
func TestAConsumerOpenedBesideClientCloseIsStartedBeforeTheTeardownTakesIt(t *testing.T) {
	for range 300 {
		server := sqsfake.New(sqsfake.Options{StaleHandleDeletes: true})
		cfg := sq.Config{
			Region: "fake-region-1", AccessKeyID: "AKIAFAKE", SecretAccessKey: "not-a-real-secret",
			AutoCreate: true, WaitTime: time.Second, AckDeadline: 30 * time.Second,
			Clock: clock{s: server}, Settle: flush.Hybrid,
		}
		b, err := sq.BackendWithAPI(t.Context(), server, server, driverkit.ClientBorrowed, cfg)
		if err != nil {
			t.Fatalf("BackendWithAPI: %v", err)
		}
		c := mq.NewClient(b, mq.WithClock(cfg.Clock))
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			<-start
			cons, err := c.Consumer(context.Background(), mq.ConsumerConfig{Topic: "t", Subscription: "s"})
			if err == nil {
				_ = cons.Close()
			}
		})
		wg.Go(func() {
			<-start
			_ = c.Close()
		})
		close(start)
		wg.Wait()
	}
}

// settlerTickers counts the coalescing settlers' ticker goroutines alive now.
func settlerTickers() int {
	buf := make([]byte, 1<<22)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), "driverkit.(*BatchSettler).tick")
}

// TestASettlerAskedForAfterItsSourceClosedLeavesNoTicker holds a source's
// Close to the settler the core is handed, whenever the core asks for it.
//
// The coalescing settler was built on the first Source.Settler call, and a
// source's Close closed it only if it already existed. The root asks for the
// settler after OpenSource returns, so a Client.Close whose teardown closed
// the source in between left the settler built afterwards open, and under the
// time and hybrid policies its ticker goroutine ran for the life of the
// process. This is that order made deterministic at the SPI.
func TestASettlerAskedForAfterItsSourceClosedLeavesNoTicker(t *testing.T) {
	for _, kind := range []flush.Kind{flush.Time, flush.Hybrid} {
		t.Run(kind.String(), func(t *testing.T) {
			before := settlerTickers()
			server := sqsfake.New(sqsfake.Options{StaleHandleDeletes: true})
			cfg := sq.Config{
				Region: "fake-region-1", AccessKeyID: "AKIAFAKE", SecretAccessKey: "not-a-real-secret",
				AutoCreate: true, WaitTime: time.Second, AckDeadline: 30 * time.Second,
				Clock: clock{s: server}, Settle: kind,
			}
			b, err := sq.BackendWithAPI(t.Context(), server, server, driverkit.ClientBorrowed, cfg)
			if err != nil {
				t.Fatalf("BackendWithAPI: %v", err)
			}
			src, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: topic(t, "late-settler"), Subscription: "s", Prefetch: 1})
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			if err := b.Close(); err != nil {
				t.Fatalf("closing the backend: %v", err)
			}
			set := src.Settler()
			if err := src.Close(); err != nil {
				t.Fatalf("closing the source again: %v", err)
			}
			bound := time.Now().Add(2 * time.Second)
			for settlerTickers() > before {
				if time.Now().After(bound) {
					t.Fatalf("%d coalescing-settler ticker goroutine(s) alive after the source and its backend closed: "+
						"the settler the core asked for after the close was never closed", settlerTickers()-before)
				}
				time.Sleep(5 * time.Millisecond)
			}
			if err := set.Ack(t.Context(), &mq.DriverDelivery{}); !errors.Is(err, mq.ErrClosed) {
				t.Errorf("an Ack through the settler of a closed source = %v, want ErrClosed", err)
			}
		})
	}
}

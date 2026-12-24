package sqs_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	sq "github.com/iqhive/iqmq/drivers/sqs"
	"github.com/iqhive/iqmq/drivers/sqs/sqsfake"
)

// One ReceiveMessage on a FIFO queue may return several messages of one
// group, in order, and the service holds the group against later receives
// while ANY of them is in flight. So when the first of them is requeued, the
// later ones the source still holds from that answer keep the group held: the
// requeued message cannot come back until they are settled, and handing them
// out first is exactly the overtaking a requeue under an ordering mode exists
// to prevent.

// publishGroup publishes bodies, in order, into one message group.
func publishGroup(h *harness, name string, bodies ...string) {
	for _, b := range bodies {
		h.publish(name, &mq.Message{Key: []byte("G"), Body: []byte(b)})
	}
}

// fifoHarness is a FIFO client whose single poller has taken the whole group
// into the ring in one receive by the time it returns.
func fifoHarness(t *testing.T) (*harness, string, *mq.ConsumerHandle) {
	t.Helper()
	h := open(t, func(c *sq.Config) {
		c.FIFO = true
		c.Pollers = 1
		c.AckDeadline = time.Hour
	})
	name := topic(t, "fifo-order")
	publishGroup(h, name, "m1", "m2", "m3")
	cons := h.consumer(name, 4)
	return h, name, cons
}

// bodiesOf is the bodies of ds, in order.
func bodiesOf(ds []mq.Delivery) []string {
	out := make([]string, len(ds))
	for i := range ds {
		out[i] = string(ds[i].Body)
	}
	return out
}

// TestARequeuedFIFOMessageComesBackBeforeTheRestOfItsGroup: the consumer took
// m1 of a group whose m2 and m3 came in the same answer, and requeued it. The
// source handed out m2 and m3 next, from its ring, and m1 came back only once
// they were settled. A requeue now gives the later messages of the group back
// to the service as well, without handing them out, so the group comes back
// in its own order. A delayed requeue holds them back for the delay too.
func TestARequeuedFIFOMessageComesBackBeforeTheRestOfItsGroup(t *testing.T) {
	t.Run("at once", func(t *testing.T) {
		h, _, cons := fifoHarness(t)
		first := h.receiveOne(cons, 5*time.Second)
		if string(first.Body) != "m1" {
			t.Fatalf("the first delivery is %q, want m1", first.Body)
		}
		if err := first.Nack(); err != nil {
			t.Fatalf("Nack: %v", err)
		}
		next := h.receive(cons, 3, 5*time.Second)
		if got := bodiesOf(next); got[0] != "m1" || got[1] != "m2" || got[2] != "m3" {
			t.Fatalf("after m1 was requeued the consumer was handed %v, want [m1 m2 m3]: the rest of its group "+
				"overtook it", got)
		}
		ackBodies(t, next, "m1", "m2", "m3")
	})

	t.Run("after a delay", func(t *testing.T) {
		h, _, cons := fifoHarness(t)
		first := h.receiveOne(cons, 5*time.Second)
		if err := first.Nack(mq.NackDelay(30 * time.Second)); err != nil {
			t.Fatalf("Nack: %v", err)
		}
		h.expectNothing(cons, 300*time.Millisecond, "later message of the group of a message whose requeue was delayed")
		h.server.Advance(31 * time.Second)
		next := h.receive(cons, 3, 5*time.Second)
		if got := bodiesOf(next); got[0] != "m1" || got[1] != "m2" || got[2] != "m3" {
			t.Fatalf("after m1's delay the consumer was handed %v, want [m1 m2 m3]", got)
		}
		ackBodies(t, next, "m1", "m2", "m3")
	})

	t.Run("another group is not held", func(t *testing.T) {
		h, name, cons := fifoHarness(t)
		h.publish(name, &mq.Message{Key: []byte("H"), Body: []byte("x1")})
		first := h.receiveOne(cons, 5*time.Second)
		if err := first.Nack(mq.NackDelay(30 * time.Second)); err != nil {
			t.Fatalf("Nack: %v", err)
		}
		if got := bodiesOf(h.receive(cons, 1, 5*time.Second)); got[0] != "x1" {
			t.Fatalf("the consumer was handed %v, want [x1]: only m1's own group waits for it", got)
		}
	})
}

// TestAMessageLeftOnTheQueueHoldsBackTheRestOfItsGroup: the source leaves a
// received message on the queue when its digest is wrong (or when it cannot
// decode it and has no dead-letter queue), and the later messages of its
// group from the same answer were handed out ahead of it. They are left on
// the queue with it, and the group comes back in order when the window
// passes.
func TestAMessageLeftOnTheQueueHoldsBackTheRestOfItsGroup(t *testing.T) {
	api := &skewedDigests{Server: sqsfake.New(sqsfake.Options{StaleHandleDeletes: true}), received: map[string]bool{"m1": true}}
	h := openOver(t, api, api.Server, func(c *sq.Config) {
		c.FIFO = true
		c.Pollers = 1
		c.AckDeadline = 30 * time.Second
	})
	name := topic(t, "fifo-left")
	publishGroup(h, name, "m1", "m2", "m3")
	h.publish(name, &mq.Message{Key: []byte("H"), Body: []byte("x1")})
	cons := h.consumer(name, 4)
	ackBodies(t, h.receive(cons, 1, 5*time.Second), "x1")
	h.expectNothing(cons, 300*time.Millisecond, "later message of the group of a message left on the queue")

	api.mended.Store(true)
	api.Advance(31 * time.Second)
	next := h.receive(cons, 3, 5*time.Second)
	if got := bodiesOf(next); got[0] != "m1" || got[1] != "m2" || got[2] != "m3" {
		t.Fatalf("once the window passed the consumer was handed %v, want [m1 m2 m3]", got)
	}
	ackBodies(t, next, "m1", "m2", "m3")
}

// TestStopOnFailureOnAFIFOQueueLetsNothingOvertakeTheFailedMessage is the
// reviewer's reproduction, which ElasticMQ confirmed: under
// OrderingStopOnFailure with one message in flight, m1 fails, Run requeues it
// and stops, and a second Run on the same consumer handled m2 and m3 before
// m1 came back (m1 m2 m3 m1). The mode promises that nothing overtakes the
// failed message.
func TestStopOnFailureOnAFIFOQueueLetsNothingOvertakeTheFailedMessage(t *testing.T) {
	_, _, cons := fifoHarness(t)
	var mu sync.Mutex
	var order []string
	handler := mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, string(d.Body))
		if string(d.Body) == "m1" && len(order) == 1 {
			return errors.New("m1 fails once")
		}
		return nil
	})
	opts := []mq.RunOption{mq.WithOrderingByKey(mq.OrderingStopOnFailure), mq.WithMaxInFlight(1)}
	if err := cons.Run(t.Context(), handler, opts...); err == nil {
		t.Fatal("the first Run returned nil, want the failure that stopped it")
	}
	runCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- cons.Run(runCtx, handler, opts...) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(order)
		mu.Unlock()
		if n >= 4 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled once stopped", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 4 || order[1] != "m1" || order[2] != "m2" || order[3] != "m3" {
		t.Fatalf("the handler saw %v, want [m1 m1 m2 m3]: a later message of the group overtook the failed one", order)
	}
}

// TestAStrictRunsGiveBackOnAFIFOQueueKeepsTheGroupInOrder is OrderingStrict's
// give-back, the same requeue: m1 fails and the runner holds it through a
// backoff on its worker, the run stops during the backoff and gives m1 back,
// and the next Run must see m1 before m2 and m3, which came in the same
// answer.
func TestAStrictRunsGiveBackOnAFIFOQueueKeepsTheGroupInOrder(t *testing.T) {
	_, _, cons := fifoHarness(t)
	var mu sync.Mutex
	var order []string
	failed := make(chan struct{})
	handler := mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, string(d.Body))
		if len(order) == 1 {
			close(failed)
			return errors.New("m1 fails once")
		}
		return nil
	})
	opts := []mq.RunOption{
		mq.WithOrderingByKey(mq.OrderingStrict), mq.WithMaxInFlight(1),
		mq.WithRetryBackoff(mq.ConstantBackoff(time.Hour)),
	}
	runCtx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- cons.Run(runCtx, handler, opts...) }()
	<-failed
	stop()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled once stopped", err)
	}

	runCtx, stop = context.WithCancel(t.Context())
	defer stop()
	done = make(chan error, 1)
	go func() { done <- cons.Run(runCtx, handler, opts...) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(order)
		mu.Unlock()
		if n >= 4 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled once stopped", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 4 || order[1] != "m1" || order[2] != "m2" || order[3] != "m3" {
		t.Fatalf("the handler saw %v, want [m1 m1 m2 m3]: a later message of the group overtook the one the "+
			"strict run gave back", order)
	}
}

// TestAFailingFIFOMessageIsDeadLetteredAlone is a group whose first message
// fails every time, on a queue that dead-letters a message after three
// receives, consumed one message at a time. Every receive asked for ten
// messages whatever the consumer's Prefetch, and each requeue of the first gave
// the other nine back, which costs a receive each: after three rounds the
// service moved all ten to the dead-letter queue, nine of them seen by no
// handler. The receive asks for no more than the Prefetch now, so the nine stay
// on the queue until the first has gone.
//
// It runs on the in-process server, and on the endpoint IQMQ_SQS_ADDR names
// when there is one: ElasticMQ dead-lettered all ten too.
func TestAFailingFIFOMessageIsDeadLetteredAlone(t *testing.T) {
	const dead = "dead"
	configure := func(c *sq.Config) {
		c.FIFO = true
		c.AckDeadline = time.Hour
		c.DeadLetterQueue = dead + ".fifo"
		c.MaxReceiveCount = 3
	}
	t.Run("in process", func(t *testing.T) {
		h := open(t, configure)
		failTheFirstOfTen(t, h.client, topic(t, "poison"), dead)
	})
	t.Run("endpoint", func(t *testing.T) {
		addr := os.Getenv("IQMQ_SQS_ADDR")
		if addr == "" {
			t.Skip("IQMQ_SQS_ADDR is not set")
		}
		cfg := endpointConfig(addr)
		configure(&cfg)
		// The endpoint keeps its queues between runs.
		cfg.QueuePrefix = "poison" + strconv.FormatInt(time.Now().UnixNano(), 36) + "-"
		cfg.DeadLetterQueue = cfg.QueuePrefix + cfg.DeadLetterQueue
		// The SDK's own HTTP client cannot be asked to close its idle
		// connections, which goleak would find after the last test.
		client, err := sq.OpenWithClient(t.Context(), awssqs.New(awssqs.Options{
			Region:       cfg.Region,
			BaseEndpoint: aws.String(cfg.Endpoint),
			Credentials:  credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey.Reveal(), ""),
			HTTPClient:   &http.Client{Transport: &http.Transport{}},
		}), driverkit.ClientOwned, cfg)
		if err != nil {
			t.Fatalf("OpenWithClient: %v", err)
		}
		defer func() { _ = client.Close() }()
		failTheFirstOfTen(t, client, "work", dead)
	})
}

// failTheFirstOfTen publishes ten messages of one group to name, runs a
// consumer with a Prefetch of one whose handler fails the first of them every
// time, and checks that the other nine were handled, once each and in order,
// and that the first alone is on the topic dead's queue.
func failTheFirstOfTen(t *testing.T, client *mq.Client, name, dead string) {
	t.Helper()
	want := []string{"m1", "m1", "m1"}
	for i := range 10 {
		body := "m" + strconv.Itoa(i+1)
		if i > 0 {
			want = append(want, body)
		}
		if err := client.Publish(t.Context(), name, &mq.Message{Key: []byte("G"), Body: []byte(body)}); err != nil {
			t.Fatalf("Publish(%s): %v", body, err)
		}
	}
	cons, err := client.Consumer(t.Context(), mq.ConsumerConfig{Topic: name, Subscription: "s", Prefetch: 1})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	defer func() { _ = cons.Close() }()

	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	var handled []string
	attempts := map[string]int{}
	err = cons.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		body := string(d.Body)
		handled = append(handled, body)
		attempts[body] = max(attempts[body], int(d.Info().Attempt))
		if body == "m1" {
			return errors.New("m1 always fails")
		}
		if body == "m10" {
			// The acknowledgement follows the handler, and Run finishes it
			// before it returns.
			stop()
		}
		return nil
	}), mq.WithMaxInFlight(1), mq.WithRetryBackoff(mq.ConstantBackoff(0)))
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled once the last message was handled", err)
	}
	if !slices.Equal(handled, want) {
		t.Errorf("the handler saw %v, want %v", handled, want)
	}
	for body, n := range attempts {
		if body != "m1" && n != 1 {
			t.Errorf("%s, which never failed, arrived at attempt %d", body, n)
		}
	}

	failed, err := client.Consumer(t.Context(), mq.ConsumerConfig{Topic: dead, Subscription: "s"})
	if err != nil {
		t.Fatalf("opening the dead-letter queue: %v", err)
	}
	defer func() { _ = failed.Close() }()
	var onDead []string
	dst := make([]mq.Delivery, 10)
	for {
		rctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		n, _ := failed.Receive(rctx, dst)
		cancel()
		if n == 0 {
			break
		}
		for i := range n {
			onDead = append(onDead, string(dst[i].Body))
			if err := dst[i].Ack(); err != nil {
				t.Fatalf("Ack(%s): %v", dst[i].Body, err)
			}
		}
	}
	if !slices.Equal(onDead, []string{"m1"}) {
		t.Errorf("the dead-letter queue holds %v, want m1 alone", onDead)
	}
}

// TestAFIFOReceiveAsksForNoMoreThanThePrefetch pins the size of a receive. A
// FIFO queue is asked for the consumer's Prefetch where that is less than
// Config.MaxMessages, and the default Prefetch is not: it still gets ten
// messages a request. A standard queue has no group to give back, so its
// receives are the size they were.
func TestAFIFOReceiveAsksForNoMoreThanThePrefetch(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		fifo                  bool
		prefetch, maxMessages int
		want                  int32
	}{
		{"one at a time", true, 1, 0, 1},
		{"three at a time", true, 3, 0, 3},
		{"the default Prefetch", true, 0, 0, sq.MaxBatchEntries},
		{"MaxMessages below the Prefetch", true, 5, 2, 2},
		{"a standard queue", false, 1, 0, sq.MaxBatchEntries},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &receiveSizes{Server: sqsfake.New(sqsfake.Options{StaleHandleDeletes: true})}
			h := openOver(t, api, api.Server, func(c *sq.Config) {
				c.FIFO = tc.fifo
				c.MaxMessages = tc.maxMessages
			})
			name := topic(t, "receive-size")
			h.publish(name, &mq.Message{Key: []byte("G"), Body: []byte("m1")})
			ackBodies(t, h.receive(h.consumer(name, tc.prefetch), 1, 5*time.Second), "m1")
			if got := api.asked.Load(); got != tc.want {
				t.Errorf("a receive asked for %d messages, want %d", got, tc.want)
			}
		})
	}
}

// receiveSizes is the fake, noting how many messages the last ReceiveMessage
// asked for.
type receiveSizes struct {
	*sqsfake.Server
	asked atomic.Int32
}

// ReceiveMessage notes the size and passes the call on.
func (r *receiveSizes) ReceiveMessage(ctx context.Context, in *awssqs.ReceiveMessageInput, opts ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error) {
	r.asked.Store(in.MaxNumberOfMessages)
	return r.Server.ReceiveMessage(ctx, in, opts...)
}

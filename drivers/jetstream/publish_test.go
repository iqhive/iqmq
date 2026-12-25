package jetstream_test

import (
	"bytes"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sjs "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
	nq "github.com/iqhive/iqmq/drivers/jetstream"
)

// TestConfirmationBoundaries holds for this profile. ConfirmDurable is NOT
// refused, which is the whole difference from the Core driver: a PubAck is sent
// after the message is committed to the stream's storage, so "accepted" and
// "durable" are the same round trip.
func TestConfirmationBoundaries(t *testing.T) {
	for _, mode := range []mq.ConfirmationMode{
		mq.ConfirmDefault, mq.ConfirmNone, mq.ConfirmAccepted, mq.ConfirmDurable,
	} {
		t.Run(mode.String(), func(t *testing.T) {
			c := openClient(t)
			topic := newTopic("confirm")
			cons := consumerOn(t, c, topic, "workers")
			p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Confirmation: mode})
			if err != nil {
				t.Fatalf("a publisher at %v was refused: %v", mode, err)
			}
			defer func() { _ = p.Close() }()
			if err := p.Publish(t.Context(), &mq.Message{Body: []byte("x")}); err != nil {
				t.Fatalf("Publish at %v: %v", mode, err)
			}
			d, ok := tryReceive(t, cons, 10*time.Second)
			if !ok {
				t.Fatalf("a publication at %v never arrived", mode)
			}
			if err := d.Ack(); err != nil {
				t.Fatalf("Ack: %v", err)
			}
		})
	}
}

// TestPublishToASubjectNoStreamCapturesIsNotFound is the specification's "no hidden
// creation", and the reason the refusal happens when the publisher is opened
// rather than at the first message: a ConfirmNone publication is a core publish
// with no reply, so a server that dropped it would tell nobody.
func TestPublishToASubjectNoStreamCapturesIsNotFound(t *testing.T) {
	c := openClient(t, func(cfg *nq.Config) {
		cfg.StreamSubjects = []string{cfg.SubjectPrefix + ".live.>"}
	})
	// ConfirmNone is the case that decides this, and it is the reason the
	// refusal happens when the publisher is OPENED. Under a confirmation the
	// server answers "no stream matches" and the failure is reported anyway;
	// under ConfirmNone the publication is a core publish with no reply, so a
	// driver that only relied on the server's answer would drop the message
	// and report success. A test that used the default confirmation would
	// therefore pass with the check removed.
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{
		Topic:        "elsewhere.orders",
		Confirmation: mq.ConfirmNone,
	})
	if err == nil {
		perr := p.Publish(t.Context(), &mq.Message{Body: []byte("x")})
		_ = p.Close()
		if perr == nil {
			t.Fatal("a ConfirmNone publication to a subject no stream captures reported success: the server drops it and tells nobody ")
		}
		err = perr
	}
	if !errors.Is(err, mq.ErrTopicNotFound) || mq.CodeOf(err) != mq.CodeNotFound {
		t.Errorf("the refusal reported %v (code %v), want ErrTopicNotFound", err, mq.CodeOf(err))
	}
	// A confirmed publication to the same subject is refused too, and the
	// subject the stream DOES capture is not refused: a check that refuses
	// everything proves nothing.
	if err := c.Publish(t.Context(), "elsewhere.orders", &mq.Message{Body: []byte("x")}); !errors.Is(err, mq.ErrTopicNotFound) {
		t.Errorf("a confirmed publication to an uncaptured subject reported %v", err)
	}
	if err := c.Publish(t.Context(), "live.orders", &mq.Message{Body: []byte("x")}); err != nil {
		t.Fatalf("publishing to a captured subject: %v", err)
	}
}

// TestBatchPublishIsIndexAligned holds the batch contract: every message gets
// its own PubAck, so each is durable, and the result is aligned with the batch.
func TestBatchPublishIsIndexAligned(t *testing.T) {
	c := openClient(t)
	topic := newTopic("batch")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Prefetch: 64})
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
	if err != nil {
		t.Fatalf("opening a publisher: %v", err)
	}
	defer func() { _ = p.Close() }()
	const n = 24
	ms := make([]*mq.Message, n)
	for i := range ms {
		ms[i] = &mq.Message{Body: []byte("batch-" + strconv.Itoa(i))}
	}
	if err := p.PublishBatch(t.Context(), ms); err != nil {
		var be *mq.BatchError
		if errors.As(err, &be) && len(be.Errs) != n {
			t.Fatalf("a partial batch reported %d outcomes for %d messages: index alignment is the whole contract", len(be.Errs), n)
		}
		t.Fatalf("PublishBatch: %v", err)
	}
	seen := map[string]bool{}
	for range n {
		d, ok := tryReceive(t, cons, 10*time.Second)
		if !ok {
			t.Fatalf("only %d of %d batched messages arrived", len(seen), n)
		}
		seen[string(d.Body)] = true
		if err := d.Ack(); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	for i := range n {
		if !seen["batch-"+strconv.Itoa(i)] {
			t.Errorf("batch-%d never arrived", i)
		}
	}
}

// TestReplyToSurvivesTheStream holds that Properties.ReplyTo reaches the
// consumer on every publication path. A stream keeps no native reply subject: a
// synchronous publication's is replaced by its PubAck inbox and an asynchronous
// one with a reply subject set is refused by the client library, so the
// reply-to has to travel in a header.
func TestReplyToSurvivesTheStream(t *testing.T) {
	const replyTo = "svc/replies"
	withReply := func(body string) *mq.Message {
		m := &mq.Message{Body: []byte(body)}
		m.Properties.ReplyTo = replyTo
		return m
	}
	for _, c := range []struct {
		name    string
		confirm mq.ConfirmationMode
		publish func(t *testing.T, p *mq.PublisherHandle)
		n       int
	}{
		{name: "sync", n: 1, publish: func(t *testing.T, p *mq.PublisherHandle) {
			if err := p.Publish(t.Context(), withReply("sync")); err != nil {
				t.Fatalf("Publish: %v", err)
			}
		}},
		{name: "confirm-none", confirm: mq.ConfirmNone, n: 1, publish: func(t *testing.T, p *mq.PublisherHandle) {
			if err := p.Publish(t.Context(), withReply("none")); err != nil {
				t.Fatalf("Publish: %v", err)
			}
		}},
		{name: "async", n: 1, publish: func(t *testing.T, p *mq.PublisherHandle) {
			done := make(chan error, 1)
			if err := p.PublishAsync(t.Context(), withReply("async"), func(r mq.PublishResult) { done <- r.Err }); err != nil {
				t.Fatalf("PublishAsync: %v", err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("the asynchronous publication failed: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the asynchronous callback never ran")
			}
		}},
		{name: "batch", n: 3, publish: func(t *testing.T, p *mq.PublisherHandle) {
			ms := []*mq.Message{withReply("b0"), withReply("b1"), withReply("b2")}
			if err := p.PublishBatch(t.Context(), ms); err != nil {
				t.Fatalf("PublishBatch: %v", err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			cl := openClient(t)
			topic := newTopic("reply")
			cons := consumerWith(t, cl, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Prefetch: 8})
			p, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Confirmation: c.confirm})
			if err != nil {
				t.Fatalf("opening a publisher: %v", err)
			}
			defer func() { _ = p.Close() }()
			c.publish(t, p)
			for range c.n {
				d := receiveOne(t, cons, 10*time.Second)
				if got := d.Properties.ReplyTo; got != "svc.replies" {
					t.Errorf("%q arrived with reply-to %q, want %q", d.Body, got, "svc.replies")
				}
				if err := d.Ack(); err != nil {
					t.Fatalf("Ack: %v", err)
				}
			}
		})
	}
}

// TestAsyncCallbackRunsExactlyOnce holds the contract clause by clause: a nil
// return means the callback runs exactly once, and it runs with the message that
// was published.
//
// It also holds the shape of the implementation: the callbacks are resolved from
// the client library's own reply goroutine through a map keyed by the native
// message, so there is no goroutine per publication. The
// goroutine count before and after is what says so.
func TestAsyncCallbackRunsExactlyOnce(t *testing.T) {
	c := openClient(t)
	topic := newTopic("async")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Prefetch: 64})
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
	if err != nil {
		t.Fatalf("opening a publisher: %v", err)
	}
	const n = 32
	var mu sync.Mutex
	calls := map[*mq.Message]int{}
	mismatched := 0
	fired := make(chan struct{}, n)
	ms := make([]*mq.Message, n)
	before := goroutines()
	for i := range ms {
		ms[i] = &mq.Message{Body: []byte("async-" + strconv.Itoa(i))}
		m := ms[i]
		if err := p.PublishAsync(t.Context(), m, func(res mq.PublishResult) {
			mu.Lock()
			calls[m]++
			if res.Message != m {
				mismatched++
			}
			mu.Unlock()
			fired <- struct{}{}
		}); err != nil {
			_ = p.Close()
			t.Fatalf("PublishAsync %d: %v", i, err)
		}
	}
	peak := goroutines()
	deadline := time.After(20 * time.Second)
	for range n {
		select {
		case <-fired:
		case <-deadline:
			mu.Lock()
			got := len(calls)
			mu.Unlock()
			_ = p.Close()
			t.Fatalf("only %d of %d asynchronous callbacks ran", got, n)
		}
	}
	if peak-before >= n {
		t.Errorf("%d asynchronous publications added %d goroutines: the specification forbids a goroutine per message", n, peak-before)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if mismatched != 0 {
		t.Errorf("%d callbacks reported a message other than the one published", mismatched)
	}
	for i, m := range ms {
		if calls[m] != 1 {
			t.Errorf("the callback for message %d ran %d times, want exactly once", i, calls[m])
		}
	}
	for range n {
		d, ok := tryReceive(t, cons, 10*time.Second)
		if !ok {
			t.Fatal("an asynchronously published message never arrived")
		}
		if err := d.Ack(); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
}

// TestAsyncPublicationCopiesTheBody is on the one path where the caller's
// buffer really is still in use after the call returns.
//
// The client library holds the message — payload included — until its PubAck, so
// an asynchronous publication that aliased the caller's body would publish
// whatever the caller wrote next. The test overwrites the buffer the instant
// PublishAsync returns, which is exactly what the specification says a caller may do.
func TestAsyncPublicationCopiesTheBody(t *testing.T) {
	b := openBackend(t)
	c := mq.NewClient(b)
	topic := newTopic("alias")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Prefetch: 8})
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
	if err != nil {
		t.Fatalf("opening a publisher: %v", err)
	}
	defer func() { _ = p.Close() }()
	body := []byte("original-payload")
	done := make(chan error, 1)
	before := b.AsyncBodyCopies()
	if err := p.PublishAsync(t.Context(), &mq.Message{Body: body}, func(res mq.PublishResult) {
		done <- res.Err
	}); err != nil {
		t.Fatalf("PublishAsync: %v", err)
	}
	// The specification: the caller owns its buffers again the instant the call returns.
	for i := range body {
		body[i] = 'X'
	}
	if err := <-done; err != nil {
		t.Fatalf("the asynchronous publication failed: %v", err)
	}
	// The delivered body is the first half of the property, and it holds even
	// without the copy: nats.go appends the payload to its own write buffer
	// inside PublishMsg, so the FIRST attempt never aliases. What the copy
	// protects is the retry — the JetStream client keeps the *nats.Msg and
	// republishes it on "no responders" and after a reconnection — and a
	// conformance-shaped test cannot make a retry happen on demand. So the
	// copy itself is counted, which is a check that fails when it is removed.
	if got := b.AsyncBodyCopies() - before; got != 1 {
		t.Fatalf("an asynchronous publication copied the payload %d times, want exactly 1: the client library republishes the message it was given, so a retry would read whatever the caller wrote next", got)
	}
	d := receiveOne(t, cons, 10*time.Second)
	if string(d.Body) != "original-payload" {
		t.Fatalf("the delivered body is %q: the asynchronous path aliased the caller's buffer", d.Body)
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	// A nil body stays nil through the copy, because the specification makes nil and
	// empty different things and this driver carries the distinction in a
	// header.
	nilDone := make(chan error, 1)
	if err := p.PublishAsync(t.Context(), &mq.Message{}, func(res mq.PublishResult) {
		nilDone <- res.Err
	}); err != nil {
		t.Fatalf("PublishAsync of a nil body: %v", err)
	}
	if err := <-nilDone; err != nil {
		t.Fatalf("the nil-body publication failed: %v", err)
	}
	nd := receiveOne(t, cons, 10*time.Second)
	if nd.Body != nil {
		t.Errorf("a nil body came back as %d bytes", len(nd.Body))
	}
	if err := nd.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

// TestAsyncPublicationsOutstandingAtCloseAreUnknown holds the close clause:
// the callback still runs exactly once, and what it reports is
// CodeSettlementUnknown — because the message had left and its PubAck had not
// arrived, so nobody knows whether the stream holds it.
func TestAsyncPublicationsOutstandingAtCloseAreUnknown(t *testing.T) {
	b := openBackend(t)
	topic := newTopic("closeasync")
	subject, err := nq.Subject("", topic)
	if err != nil {
		t.Fatalf("Subject: %v", err)
	}
	_ = subject
	sink, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	async, ok := sink.(mq.AsyncSink)
	if !ok {
		t.Fatal("the sink is not an AsyncSink")
	}
	results := make(chan error, 4)
	// The publications are made and the sink is closed at once, so at least
	// one of them is outstanding when the close runs. Whichever resolve first
	// report nil; the rest report the unknown.
	for range 4 {
		if err := async.PublishAsync(t.Context(), &mq.Message{Body: []byte("x")}, nil,
			func(err error) { results <- err }); err != nil {
			t.Fatalf("PublishAsync: %v", err)
		}
	}
	if err := sink.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	unknown, okCount := 0, 0
	for range 4 {
		select {
		case err := <-results:
			switch {
			case err == nil:
				okCount++
			case mq.CodeOf(err) == mq.CodeSettlementUnknown:
				unknown++
			default:
				t.Errorf("an outstanding publication reported %v (code %v), want nil or SettlementUnknown", err, mq.CodeOf(err))
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("only %d of 4 callbacks ran: the specification says exactly once, close included", unknown+okCount)
		}
	}
	if unknown+okCount != 4 {
		t.Fatalf("%d callbacks accounted for, want 4", unknown+okCount)
	}
}

// TestAsyncPublicationWhosePubAckNeverComesIsAmbiguous holds the asynchronous
// path to a bound when the stream stores a publication and its PubAck never
// arrives while the link stays up, which is what a reply lost across a cluster
// leader change looks like. A stream created with NoAck does that every time.
//
// The client library leaves such a publication pending for ever unless it is
// given a timeout, so the callback used to wait for the sink's Close and the
// publication held a place in PublishAsyncMaxPending until then. It is now
// resolved after PublishTimeout as ambiguous, and its place is given back.
//
// The callback publishes again, which the core allows. The library reports a
// timed-out PubAck while holding its publisher lock, so a callback run there
// would wait for that lock for ever on its own goroutine.
func TestAsyncPublicationWhosePubAckNeverComesIsAmbiguous(t *testing.T) {
	stream := provisionStream(t, func(cfg *sjs.StreamConfig) { cfg.NoAck = true })
	b := openBackend(t, func(cfg *nq.Config) {
		cfg.Stream, cfg.SubjectPrefix, cfg.ManageStream = stream, strings.ToLower(stream), false
		cfg.PublishTimeout = 300 * time.Millisecond
	})
	c := mq.NewClient(b)
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: newTopic("lostack")})
	if err != nil {
		t.Fatalf("opening a publisher: %v", err)
	}
	defer func() { _ = p.Close() }()
	results := make(chan error, 3)
	again := func(res mq.PublishResult) { results <- res.Err }
	first := func(res mq.PublishResult) {
		results <- res.Err
		if err := p.PublishAsync(t.Context(), &mq.Message{Body: []byte("again")}, again); err != nil {
			results <- err
		}
	}
	if err := p.PublishAsync(t.Context(), &mq.Message{Body: []byte("lost")}, first); err != nil {
		t.Fatalf("PublishAsync: %v", err)
	}
	for i := range 2 {
		select {
		case err := <-results:
			if !mq.IsAmbiguous(err) {
				t.Errorf("publication %d, whose PubAck never came, reported %v (code %v), want an ambiguous failure",
					i+1, err, mq.CodeOf(err))
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%d of 2 callbacks ran in 10s with a 300ms PublishTimeout: a publication whose PubAck never comes is never resolved", i)
		}
	}
	if n := b.AsyncPending(); n != 0 {
		t.Errorf("%d publications still hold a place in the pending window after their callbacks ran", n)
	}
}

// TestReceiptCarriesTheStreamSequence holds FeatureReceipts: what the broker
// said about an accepted publication, in storage the caller owns.
func TestReceiptCarriesTheStreamSequence(t *testing.T) {
	c := openClient(t)
	topic := newTopic("receipt")
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Receipts: true})
	if err != nil {
		t.Fatalf("opening a publisher with receipts: %v", err)
	}
	defer func() { _ = p.Close() }()
	var receipt mq.PublishReceipt
	m := &mq.Message{Body: []byte("x"), Receipt: &receipt}
	if err := p.Publish(t.Context(), m); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if receipt.Sequence == 0 {
		t.Error("the receipt carries no stream sequence")
	}
	if receipt.Confirmation != mq.ConfirmDurable {
		t.Errorf("the receipt reports confirmation %v, want durable: a PubAck IS the durable boundary here", receipt.Confirmation)
	}
	if receipt.ConfirmedAt.IsZero() {
		t.Error("the receipt carries no confirmation time")
	}
	if receipt.MessageID == "" {
		t.Error("the receipt carries no identifier")
	}
}

// heldClock is a wall clock whose next reading, once it is armed, waits until
// the test releases it.
type heldClock struct {
	armed             atomic.Bool
	reached, released chan struct{}
}

// Now is the time, after the wait when this reading is the armed one.
func (c *heldClock) Now() time.Time {
	if c.armed.CompareAndSwap(true, false) {
		close(c.reached)
		<-c.released
	}
	return time.Now()
}

// NewTimer is a timer of the wall clock.
func (c *heldClock) NewTimer(d time.Duration) mq.Timer { return wallTimer{time.NewTimer(d)} }

// wallTimer is a time.Timer as an mq.Timer.
type wallTimer struct{ *time.Timer }

// C is the timer's channel.
func (t wallTimer) C() <-chan time.Time { return t.Timer.C }

// TestCloseWaitsForAReceiptBeingFilledIn holds up the goroutine that fills a
// receipt in, as the scheduler may, while the publisher closes.
//
// A caller has its message back, the receipt with it, once the callback has
// run, and closing a publisher runs every callback still outstanding. The
// PubAck took its publication off the list before it filled the receipt in, so
// Close found nothing to wait for, the callback ran, and the driver then wrote
// into a receipt its caller was using for something else.
func TestCloseWaitsForAReceiptBeingFilledIn(t *testing.T) {
	clk := &heldClock{reached: make(chan struct{}), released: make(chan struct{})}
	c := openClient(t, func(cfg *nq.Config) { cfg.Clock = clk })
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: newTopic("receipt-close"), Receipts: true})
	if err != nil {
		t.Fatalf("opening a publisher with receipts: %v", err)
	}
	reused := mq.PublishReceipt{MessageID: "the next publication's"}
	m := &mq.Message{Body: []byte("x"), Receipt: &mq.PublishReceipt{}}
	done := make(chan struct{})
	clk.armed.Store(true)
	if err := p.PublishAsync(t.Context(), m, func(mq.PublishResult) {
		*m.Receipt = reused
		close(done)
	}); err != nil {
		t.Fatalf("PublishAsync: %v", err)
	}
	<-clk.reached

	closed := make(chan error, 1)
	go func() { closed <- p.Close() }()
	select {
	case err := <-closed:
		t.Errorf("Close returned (%v) while the driver was filling a receipt in", err)
		closed <- err
	case <-time.After(250 * time.Millisecond):
	}
	close(clk.released)
	if err := <-closed; err != nil {
		t.Errorf("Close: %v", err)
	}
	<-done
	if *m.Receipt != reused {
		t.Errorf("the driver wrote %+v into a receipt its caller had back", *m.Receipt)
	}
}

// TestAScheduledPublicationsReceiptNamesNoMessage holds a scheduled
// publication's receipt, synchronous, asynchronous or in a batch, to the
// confirmation alone, with no Sequence and no MessageID. The PubAck is the
// schedule's, which the server removes when it fires, storing the message it
// delivers under a sequence of its own, so the receipt named a message no
// consumer is handed.
func TestAScheduledPublicationsReceiptNamesNoMessage(t *testing.T) {
	c := openClient(t)
	if !c.Capabilities().Has(mq.FeatureScheduledPublish) {
		t.Skip("this server cannot schedule")
	}
	topic := newTopic("sched-receipt")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest(), Prefetch: 8})
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Receipts: true})
	if err != nil {
		t.Fatalf("opening a publisher with receipts: %v", err)
	}
	defer func() { _ = p.Close() }()
	delay := mq.Delay(300 * time.Millisecond)
	receipts := make([]mq.PublishReceipt, 4)
	ms := make([]*mq.Message, len(receipts))
	for i := range ms {
		ms[i] = &mq.Message{Body: []byte("x"), Receipt: &receipts[i]}
	}
	if err := p.Publish(t.Context(), ms[0], delay); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	done := make(chan mq.PublishResult, 1)
	if err := p.PublishAsync(t.Context(), ms[1], func(r mq.PublishResult) { done <- r }, delay); err != nil {
		t.Fatalf("PublishAsync: %v", err)
	}
	async := <-done
	if async.Err != nil {
		t.Fatalf("PublishAsync's outcome: %v", async.Err)
	}
	if err := p.PublishBatch(t.Context(), ms[2:], delay); err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	for i, r := range append(receipts, async.Receipt) {
		if r.Sequence != 0 || r.MessageID != "" {
			t.Errorf("scheduled publication %d's receipt names sequence %d (MessageID %q), the schedule's, which the server removes when it fires",
				i, r.Sequence, r.MessageID)
		}
		if r.Confirmation != mq.ConfirmDurable || r.ConfirmedAt.IsZero() {
			t.Errorf("scheduled publication %d's receipt does not carry its confirmation: %+v", i, r)
		}
	}
	for range receipts {
		d := receiveOne(t, cons, 10*time.Second)
		_ = d.Ack()
	}
}

// TestDeduplicationDiscardsARepeat holds the Nats-Msg-Id claim: the same key
// inside the stream's duplicate window is stored once.
func TestDeduplicationDiscardsARepeat(t *testing.T) {
	t.Parallel()
	c := openClient(t, func(cfg *nq.Config) { cfg.DuplicateWindow = time.Minute })
	topic := newTopic("dedup")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Prefetch: 8})
	for range 2 {
		publish(t, c, topic, &mq.Message{Body: []byte("dup")}, mq.DedupKey("k-1"))
	}
	d := receiveOne(t, cons, 10*time.Second)
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	if d, ok := tryReceive(t, cons, 2*time.Second); ok {
		t.Fatalf("both publications of one de-duplication key were delivered (the second is %q)", d.Body)
	}
	// A different key is a different message: a check that discards
	// everything proves nothing.
	publish(t, c, topic, &mq.Message{Body: []byte("other")}, mq.DedupKey("k-2"))
	other := receiveOne(t, cons, 10*time.Second)
	if string(other.Body) != "other" {
		t.Errorf("the second key was delivered as %q", other.Body)
	}
	if err := other.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

// TestMessageTTLExpiresAMessage holds the conditional MessageTTL claim on a
// stream that has AllowMsgTTL.
func TestMessageTTLExpiresAMessage(t *testing.T) {
	t.Parallel()
	stream := provisionStream(t, func(cfg *sjs.StreamConfig) { cfg.AllowMsgTTL = true })
	c := openOnStream(t, stream)
	if !c.Capabilities().Has(mq.FeatureMessageTTL) {
		t.Fatal("a stream created with AllowMsgTTL does not advertise MessageTTL")
	}
	topic := newTopic("ttl")
	publish(t, c, topic, &mq.Message{Body: []byte("expires")}, mq.TTL(time.Second))
	time.Sleep(2500 * time.Millisecond)
	cons := consumerWith(t, c, mq.ConsumerConfig{
		Topic: topic, Subscription: "workers", Start: mq.StartEarliest(),
	})
	if d, ok := tryReceive(t, cons, 2*time.Second); ok {
		t.Fatalf("a message past its TTL was still delivered: %q", d.Body)
	}
}

// TestMessageTTLIsRefusedWithoutTheStreamFlag is the negative direction of the
// same claim, and it is what makes the claim honest: a stream without
// AllowMsgTTL — which is every stream on a server older than 2.11 — advertises
// nothing and refuses the control before any I/O.
func TestMessageTTLIsRefusedWithoutTheStreamFlag(t *testing.T) {
	stream := provisionStream(t, nil)
	c := openOnStream(t, stream)
	if c.Capabilities().Has(mq.FeatureMessageTTL) {
		t.Fatal("a stream without AllowMsgTTL advertises MessageTTL")
	}
	err := c.Publish(t.Context(), newTopic("ttl"), &mq.Message{Body: []byte("x")}, mq.TTL(time.Second))
	if err == nil {
		t.Fatal("a per-message TTL was accepted on a stream that cannot honour one: the message would never expire and the caller would not know")
	}
	if !errors.Is(err, mq.ErrUnsupported) {
		t.Errorf("the refusal reported %v (code %v), want ErrUnsupported", err, mq.CodeOf(err))
	}
}

// TestAMessageTTLBelowASecondIsRefusedBeforeIO holds the TTL to what the
// server can store. nats-server keeps a message for whole seconds and refuses
// a Nats-TTL below one second (JSMessageTTLInvalid, 10165). The driver sent one
// as it was: a confirmed publication failed with CodeUnknown after the round
// trip, and a ConfirmNone one was accepted by Publish and never stored.
func TestAMessageTTLBelowASecondIsRefusedBeforeIO(t *testing.T) {
	t.Parallel()
	c := openClient(t)
	caps := c.Capabilities()
	if !caps.Has(mq.FeatureMessageTTL) || !caps.Has(mq.FeatureScheduledPublish) {
		t.Skip("this server does not support a per-message TTL and schedules")
	}
	topic := newTopic("ttl-short")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest()})
	none, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Confirmation: mq.ConfirmNone})
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	t.Cleanup(func() { _ = none.Close() })
	for _, tc := range []struct {
		name    string
		publish func() error
	}{
		{"confirmed", func() error {
			return c.Publish(t.Context(), topic, &mq.Message{Body: []byte("confirmed")}, mq.TTL(500*time.Millisecond))
		}},
		{"ConfirmNone", func() error {
			return none.Publish(t.Context(), &mq.Message{Body: []byte("none")}, mq.TTL(500*time.Millisecond))
		}},
		{"scheduled", func() error {
			return c.Publish(t.Context(), topic, &mq.Message{Body: []byte("scheduled")}, mq.TTL(999*time.Millisecond), mq.Delay(time.Second))
		}},
	} {
		if err := tc.publish(); mq.CodeOf(err) != mq.CodeInvalidArgument {
			t.Errorf("a %s publication with a TTL below one second reported %v (code %v), want InvalidArgument before any I/O",
				tc.name, err, mq.CodeOf(err))
		}
	}
	if err := none.Flush(t.Context()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if d, ok := tryReceive(t, cons, 2*time.Second); ok {
		t.Fatalf("a refused publication reached the stream: %q", d.Body)
	}
}

// TestAMessageTTLIsWrittenInWholeSecondsRoundedUp holds the TTL to at least
// what was asked. The server reads a Nats-TTL in whole seconds and truncates a
// fraction (parseMessageTTL), so a TTL of 1.5s written as it was kept the
// message for one second.
func TestAMessageTTLIsWrittenInWholeSecondsRoundedUp(t *testing.T) {
	c := openClient(t)
	if !c.Capabilities().Has(mq.FeatureMessageTTL) {
		t.Skip("this server does not support a per-message TTL")
	}
	topic := newTopic("ttl-fraction")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest()})
	for _, tc := range []struct{ ttl, want time.Duration }{
		{1500 * time.Millisecond, 2 * time.Second},
		{time.Hour, time.Hour},
		{time.Hour + time.Nanosecond, time.Hour + time.Second},
	} {
		publish(t, c, topic, &mq.Message{Body: []byte(tc.ttl.String())}, mq.TTL(tc.ttl))
		d := receiveOne(t, cons, 10*time.Second)
		native, ok := d.Native().(sjs.Msg)
		if !ok {
			t.Fatalf("Native() is %T, want jetstream.Msg", d.Native())
		}
		got, err := time.ParseDuration(native.Headers().Get(sjs.MsgTTLHeader))
		if err != nil || got != tc.want {
			t.Errorf("a TTL of %v was stored as Nats-TTL %q, want %v: the server keeps a message for the whole seconds it reads",
				tc.ttl, native.Headers().Get(sjs.MsgTTLHeader), tc.want)
		}
		if err := d.Ack(); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
}

// TestScheduledPublicationFiresLater holds the conditional ScheduledPublish
// claim: the driver writes a Nats-Schedule control message on its own subject
// tree with the topic as the target, and the server generates the message when
// the schedule fires.
func TestScheduledPublicationFiresLater(t *testing.T) {
	t.Parallel()
	c := openClient(t)
	if !c.Capabilities().Has(mq.FeatureScheduledPublish) {
		t.Skip("this server does not support message schedules")
	}
	topic := newTopic("sched")
	cons := consumerWith(t, c, mq.ConsumerConfig{
		Topic: topic, Subscription: "workers", Start: mq.StartEarliest(),
	})
	publish(t, c, topic, &mq.Message{Body: []byte("scheduled")}, mq.Delay(2*time.Second))
	if d, ok := tryReceive(t, cons, 700*time.Millisecond); ok {
		t.Fatalf("a scheduled publication was delivered early: %q", d.Body)
	}
	d, ok := tryReceive(t, cons, 15*time.Second)
	if !ok {
		t.Fatal("a scheduled publication never fired")
	}
	if string(d.Body) != "scheduled" {
		t.Errorf("the scheduled message arrived as %q", d.Body)
	}
	if d.Info().Topic != topic {
		t.Errorf("the scheduled message arrived on topic %q, want %q", d.Info().Topic, topic)
	}
	// The server's own schedule headers are not the caller's metadata.
	for k := range d.Headers.All() {
		if nq.IsNATSHeader(k) {
			t.Errorf("the scheduled delivery carries the server's header %q as a caller header", k)
		}
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

// TestScheduledPublicationsFromTwoProducersBothFire holds that two clients on
// one stream do not overwrite each other's pending schedules. The server keys
// a schedule by its subject, and each client numbers its schedules from one,
// so a subject built from that number alone made the second producer's first
// schedule replace the first producer's.
func TestScheduledPublicationsFromTwoProducersBothFire(t *testing.T) {
	t.Parallel()
	cfg := baseConfig(t)
	open := func() *mq.Client {
		c, err := nq.Open(t.Context(), cfg)
		if err != nil {
			t.Fatalf("opening a client: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	a, b := open(), open()
	if !a.Capabilities().Has(mq.FeatureScheduledPublish) {
		t.Skip("this server does not support message schedules")
	}
	topic := newTopic("sched")
	cons := consumerWith(t, a, mq.ConsumerConfig{
		Topic: topic, Subscription: "workers", Start: mq.StartEarliest(),
	})
	publish(t, a, topic, &mq.Message{Body: []byte("from a")}, mq.Delay(2*time.Second))
	publish(t, b, topic, &mq.Message{Body: []byte("from b")}, mq.Delay(2*time.Second))
	got := map[string]bool{}
	for range 2 {
		d, ok := tryReceive(t, cons, 15*time.Second)
		if !ok {
			t.Fatalf("only %v of the two scheduled publications fired", got)
		}
		got[string(d.Body)] = true
		if err := d.Ack(); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
	if !got["from a"] || !got["from b"] {
		t.Fatalf("the scheduled publications that fired were %v, want both", got)
	}
}

// TestScheduledPublicationIsNotDeliveredEarly holds the schedule to its
// fraction of a second.
//
// The `@at` time used to be written in whole seconds, which dropped the
// fraction: a publication due 900ms past a second fired at the second, 900ms
// early, and a sub-second Delay could name a time already past. The server
// parses the fraction and fires at the time it names, so the time is written in
// full and the message is not delivered before it.
func TestScheduledPublicationIsNotDeliveredEarly(t *testing.T) {
	t.Parallel()
	c := openClient(t)
	if !c.Capabilities().Has(mq.FeatureScheduledPublish) {
		t.Skip("this server does not support message schedules")
	}
	topic := newTopic("sched-fraction")
	cons := consumerWith(t, c, mq.ConsumerConfig{
		Topic: topic, Subscription: "workers", Start: mq.StartEarliest(),
	})
	due := time.Now().Truncate(time.Second).Add(2*time.Second + 900*time.Millisecond)
	publish(t, c, topic, &mq.Message{Body: []byte("on time")}, mq.Delay(time.Until(due)))
	d, ok := tryReceive(t, cons, 15*time.Second)
	if !ok {
		t.Fatal("a scheduled publication never fired")
	}
	if early := time.Until(due); early > 0 {
		t.Errorf("a publication scheduled for %s was delivered %v early", due.Format(time.RFC3339Nano), early)
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack: %v", err)
	}
}

// TestAScheduledPublicationGivesItsTTLToTheMessage holds Delay and TTL
// together to the root's meaning: the message stays deliverable for its TTL
// from when it becomes visible.
//
// The TTL used to go out as Nats-TTL on the schedule's control message, which
// is that message's own TTL, and not as Nats-Schedule-TTL, the TTL the server
// gives the message it generates. A TTL shorter than the delay expired the
// schedule before it fired, so a publication the stream had acknowledged was
// never delivered, and a longer one left the delivered message with none.
func TestAScheduledPublicationGivesItsTTLToTheMessage(t *testing.T) {
	t.Parallel()
	c := openClient(t)
	caps := c.Capabilities()
	if !caps.Has(mq.FeatureMessageTTL) || !caps.Has(mq.FeatureScheduledPublish) {
		t.Skip("this server does not support a per-message TTL and schedules")
	}
	t.Run("a TTL shorter than the delay", func(t *testing.T) {
		topic := newTopic("sched-ttl")
		cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest()})
		publish(t, c, topic, &mq.Message{Body: []byte("x")}, mq.Delay(4*time.Second), mq.TTL(2*time.Second))
		d, ok := tryReceive(t, cons, 10*time.Second)
		if !ok {
			t.Fatal("a publication with a Delay of 4s and a TTL of 2s was never delivered: the TTL expired the schedule before it fired")
		}
		_ = d.Ack()
	})
	t.Run("a TTL longer than the delay", func(t *testing.T) {
		topic := newTopic("sched-ttl")
		cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest()})
		publish(t, c, topic, &mq.Message{Body: []byte("y")}, mq.Delay(time.Second), mq.TTL(time.Hour))
		d, ok := tryReceive(t, cons, 10*time.Second)
		if !ok {
			t.Fatal("a scheduled publication never fired")
		}
		native, ok := d.Native().(sjs.Msg)
		if !ok {
			t.Fatalf("Native() is %T, want jetstream.Msg", d.Native())
		}
		if got, err := time.ParseDuration(native.Headers().Get(sjs.MsgTTLHeader)); err != nil || got != time.Hour {
			t.Errorf("the message the schedule generated carries Nats-TTL %q (headers %v), want 1h",
				native.Headers().Get(sjs.MsgTTLHeader), native.Headers())
		}
		_ = d.Ack()
	})
}

// TestScheduledPublicationIsRefusedWithoutTheStreamFlag is the negative
// direction: a stream without AllowMsgSchedules — every stream on a server older
// than 2.12 — advertises nothing and refuses Delay and DeliverAt before any I/O.
func TestScheduledPublicationIsRefusedWithoutTheStreamFlag(t *testing.T) {
	stream := provisionStream(t, nil)
	c := openOnStream(t, stream)
	if c.Capabilities().Has(mq.FeatureScheduledPublish) {
		t.Fatal("a stream without AllowMsgSchedules advertises ScheduledPublish")
	}
	topic := newTopic("sched")
	err := c.Publish(t.Context(), topic, &mq.Message{Body: []byte("x")}, mq.Delay(time.Second))
	if err == nil {
		t.Fatal("a scheduled publication was accepted on a stream that cannot schedule: it would be delivered at once")
	}
	if !errors.Is(err, mq.ErrUnsupported) {
		t.Errorf("the refusal reported %v (code %v), want ErrUnsupported", err, mq.CodeOf(err))
	}
}

// TestAScheduleOutlastsTheStreamsMaxAge holds a pending schedule to its firing
// on a stream with a MaxAge. A schedule is a control message the stream keeps
// until it fires, and MaxAge removed it like any other message, so a Delay
// longer than MaxAge was acknowledged and never delivered. On a stream that
// allows a per-message TTL the control message carries Nats-TTL "never", which
// MaxAge passes over, and the message it fires carries only the TTL the
// publication asked for.
func TestAScheduleOutlastsTheStreamsMaxAge(t *testing.T) {
	t.Parallel()
	c := openClient(t, func(cfg *nq.Config) {
		cfg.MaxAge = 2 * time.Second
		cfg.DuplicateWindow = time.Second
	})
	caps := c.Capabilities()
	if !caps.Has(mq.FeatureScheduledPublish) {
		t.Skip("this server cannot schedule")
	}
	if lim := caps.Limit(mq.LimitMaxDelay); lim.Known {
		t.Errorf("a stream that keeps its schedules past MaxAge advertises MaxDelay %v", time.Duration(lim.Value))
	}
	for _, ttl := range []time.Duration{0, 3 * time.Second} {
		t.Run("TTL "+ttl.String(), func(t *testing.T) {
			topic := newTopic("sched-age")
			cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest()})
			opts := []mq.PublishOption{mq.Delay(4 * time.Second)}
			if ttl > 0 {
				opts = append(opts, mq.TTL(ttl))
			}
			publish(t, c, topic, &mq.Message{Body: []byte("later")}, opts...)
			d, ok := tryReceive(t, cons, 10*time.Second)
			if !ok {
				t.Fatal("a publication with a Delay of 4s on a stream with MaxAge 2s was acknowledged and never delivered: MaxAge removed the schedule before it fired")
			}
			native, ok := d.Native().(sjs.Msg)
			if !ok {
				t.Fatalf("Native() is %T, want jetstream.Msg", d.Native())
			}
			got := native.Headers().Get(sjs.MsgTTLHeader)
			if parsed, err := time.ParseDuration(got); (ttl == 0 && got != "") || (ttl > 0 && (err != nil || parsed != ttl)) {
				t.Errorf("the message the schedule fired carries Nats-TTL %q, want the publication's TTL %v", got, ttl)
			}
			_ = d.Ack()
		})
	}
}

// TestADelayPastMaxAgeIsRefusedWhereTheScheduleCannotOutlastIt holds a stream
// with a MaxAge and no per-message TTL, where nothing can keep a schedule past
// MaxAge, to a ceiling a second inside it: MaxDelay is MaxAge less 1s, and a
// Delay or DeliverAt past it is refused before any I/O, by the core and by the
// driver's own sink. It used to be acknowledged and never delivered. A burst
// of schedules at exactly MaxDelay fires: at MaxDelay equal to MaxAge, the
// first ceiling, 1 in 20 did, because the server's scheduler fires after the
// age check removes the schedule.
func TestADelayPastMaxAgeIsRefusedWhereTheScheduleCannotOutlastIt(t *testing.T) {
	// Serial: a schedule at MaxDelay fires just before MaxAge removes it, so a
	// busy server could lose it.
	const maxAge, maxDelay = 2 * time.Second, time.Second
	stream := provisionStream(t, func(sc *sjs.StreamConfig) {
		sc.MaxAge = maxAge
		sc.Duplicates = time.Second
		sc.AllowMsgSchedules = true
		sc.Subjects = append(sc.Subjects, nq.DefaultScheduleSubject+"."+sc.Name+".>")
	})
	b, err := nq.OpenBackend(t.Context(), nq.Config{
		Addrs: []string{sharedAddr}, Stream: stream, SubjectPrefix: strings.ToLower(stream), AckWait: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("opening a backend on stream %s: %v", stream, err)
	}
	t.Cleanup(func() { _ = b.Close() })
	c := mq.NewClient(b)
	caps := c.Capabilities()
	if !caps.Has(mq.FeatureScheduledPublish) {
		t.Skip("this server cannot schedule")
	}
	if lim := caps.Limit(mq.LimitMaxDelay); !lim.Known || time.Duration(lim.Value) != maxDelay {
		t.Errorf("MaxDelay on a stream with MaxAge %v and no per-message TTL = %v (known %v), want %v",
			maxAge, time.Duration(lim.Value), lim.Known, maxDelay)
	}
	topic := newTopic("sched-age")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest(), Prefetch: 32})
	for _, d := range []time.Duration{maxDelay + time.Millisecond, 2 * maxAge} {
		if err := c.Publish(t.Context(), topic, &mq.Message{Body: []byte("lost")}, mq.Delay(d)); !errors.Is(err, mq.ErrUnsupported) {
			t.Errorf("a Delay of %v, past MaxDelay, reported %v (code %v), want ErrUnsupported", d, err, mq.CodeOf(err))
		}
	}
	// DeliverAt has no PublishOption token, so it is reached through the SPI,
	// where the driver's own check is the only one.
	s, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic, Confirmation: mq.ConfirmDurable})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	for _, o := range []mq.PublishOptions{{Delay: maxDelay + 50*time.Millisecond}, {DeliverAt: time.Now().Add(maxDelay + 50*time.Millisecond)}} {
		if err := s.Publish(t.Context(), &mq.Message{Body: []byte("lost")}, &o); !errors.Is(err, mq.ErrUnsupported) {
			t.Errorf("the driver's sink took a schedule past MaxDelay: %v (code %v), want ErrUnsupported", err, mq.CodeOf(err))
		}
	}
	// The ceiling as a caller reads it, clamping its delay to MaxDelay.
	ceiling := time.Duration(caps.Limit(mq.LimitMaxDelay).Value)
	const burst = 20
	for range burst {
		publish(t, c, topic, &mq.Message{Body: []byte("at the ceiling")}, mq.Delay(ceiling))
	}
	for i := range burst {
		d, ok := tryReceive(t, cons, maxAge+5*time.Second)
		if !ok {
			t.Fatalf("%d of %d schedules with a Delay of exactly MaxDelay (%v) on a stream with MaxAge %v fired", i, burst, ceiling, maxAge)
		}
		if string(d.Body) != "at the ceiling" {
			t.Errorf("the stream delivered %q, want a schedule at MaxDelay", d.Body)
		}
		_ = d.Ack()
	}
}

// TestTheScheduleClaimFollowsWhetherTheStreamStoresSchedules holds the claim
// to the streams that keep a pending schedule. A stream with interest
// retention stores a message only when a consumer filters its subject, and
// none may filter the schedule tree, so it stored no schedule at all and
// acknowledged it all the same; one with a MaxAge of 1s or less and no TTL
// removes every schedule before it can fire. Both withdraw the claim. A stream
// bounded by MaxMsgs or MaxBytes keeps it, and its note says that a schedule
// still waiting when the stream reaches a limit is evicted; a bound per
// subject keeps it with no such note, since every schedule has a subject of
// its own.
func TestTheScheduleClaimFollowsWhetherTheStreamStoresSchedules(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		mutate func(*sjs.StreamConfig)
		want   bool
		evicts bool
	}{
		{"interest retention", func(sc *sjs.StreamConfig) { sc.Retention = sjs.InterestPolicy }, false, false},
		{"a MaxAge of 1s and no TTL", func(sc *sjs.StreamConfig) {
			sc.AllowMsgTTL, sc.MaxAge, sc.Duplicates = false, time.Second, time.Second
		}, false, false},
		{"MaxMsgs", func(sc *sjs.StreamConfig) { sc.MaxMsgs = 3 }, true, true},
		{"MaxBytes", func(sc *sjs.StreamConfig) { sc.MaxBytes = 1 << 20 }, true, true},
		{"MaxMsgsPerSubject", func(sc *sjs.StreamConfig) { sc.MaxMsgsPerSubject = 1 }, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := provisionStream(t, func(sc *sjs.StreamConfig) {
				sc.AllowMsgTTL = true
				sc.AllowMsgSchedules = true
				sc.Subjects = append(sc.Subjects, nq.DefaultScheduleSubject+"."+sc.Name+".>")
				tc.mutate(sc)
			})
			c := openOnStream(t, stream)
			caps := c.Capabilities()
			if got := caps.Has(mq.FeatureScheduledPublish); got != tc.want {
				t.Fatalf("ScheduledPublish claimed = %v on a stream with %s, want %v", got, tc.name, tc.want)
			}
			if note := caps.Support(mq.FeatureScheduledPublish).Note; strings.Contains(note, "evicted") != tc.evicts {
				t.Errorf("the claim's note on a stream with %s says a pending schedule is evicted = %v, want %v: %q",
					tc.name, !tc.evicts, tc.evicts, note)
			}
			topic := newTopic("sched-kept")
			cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest()})
			err := c.Publish(t.Context(), topic, &mq.Message{Body: []byte("later")}, mq.Delay(500*time.Millisecond))
			if !tc.want {
				if !errors.Is(err, mq.ErrUnsupported) {
					t.Errorf("a scheduled publication on a stream with %s reported %v (code %v), want ErrUnsupported",
						tc.name, err, mq.CodeOf(err))
				}
				return
			}
			if err != nil {
				t.Fatalf("a scheduled publication on a stream with %s: %v", tc.name, err)
			}
			publish(t, c, topic, &mq.Message{Body: []byte("now")})
			for range 2 {
				d, ok := tryReceive(t, cons, 10*time.Second)
				if !ok {
					t.Fatalf("a stream with %s claims ScheduledPublish and the schedule never fired", tc.name)
				}
				_ = d.Ack()
			}
		})
	}
}

// TestAPendingScheduleCountsAgainstTheStreamsLimits holds what the schedule
// claim's note says of a stream bounded by MaxMsgs: the pending schedule is
// one of the stream's messages, so once later publications fill the stream it
// is the oldest and is evicted first. The publication was acknowledged, and
// the message is never delivered.
func TestAPendingScheduleCountsAgainstTheStreamsLimits(t *testing.T) {
	t.Parallel()
	stream := provisionStream(t, func(sc *sjs.StreamConfig) {
		sc.AllowMsgTTL = true
		sc.AllowMsgSchedules = true
		sc.MaxMsgs = 3
		sc.Subjects = append(sc.Subjects, nq.DefaultScheduleSubject+"."+sc.Name+".>")
	})
	c := openOnStream(t, stream)
	if !c.Capabilities().Has(mq.FeatureScheduledPublish) {
		t.Fatal("a stream bounded by MaxMsgs does not claim ScheduledPublish")
	}
	topic := newTopic("sched-bound")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest()})
	if err := c.Publish(t.Context(), topic, &mq.Message{Body: []byte("later")}, mq.Delay(2*time.Second)); err != nil {
		t.Fatalf("a scheduled publication on a bounded stream: %v", err)
	}
	jsc, err := sjs.New(natsConn(t))
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	st, err := jsc.Stream(t.Context(), stream)
	if err != nil {
		t.Fatalf("looking up the stream: %v", err)
	}
	info, err := st.Info(t.Context())
	if err != nil {
		t.Fatalf("reading the stream: %v", err)
	}
	if info.State.Msgs != 1 {
		t.Fatalf("the stream holds %d messages with one schedule pending, want 1: the schedule is one of them", info.State.Msgs)
	}
	for range 3 {
		publish(t, c, topic, &mq.Message{Body: []byte("now")})
	}
	got := map[string]int{}
	for {
		d, ok := tryReceive(t, cons, 4*time.Second)
		if !ok {
			break
		}
		got[string(d.Body)]++
		_ = d.Ack()
	}
	if got["now"] != 3 || got["later"] != 0 {
		t.Errorf("a bounded stream delivered %v, want the three plain messages and not the schedule they evicted", got)
	}
}

// TestAScheduleOutlastsAMaxAgeAddedAfterOpen holds the control message's
// Nats-TTL "never" to every stream that allows a per-message TTL. It was
// written only when the stream had a MaxAge when the client opened, so a
// MaxAge an operator added later removed every pending schedule further away
// than it.
func TestAScheduleOutlastsAMaxAgeAddedAfterOpen(t *testing.T) {
	t.Parallel()
	stream := provisionStream(t, func(sc *sjs.StreamConfig) {
		sc.AllowMsgTTL = true
		sc.AllowMsgSchedules = true
		sc.Duplicates = time.Second
		sc.Subjects = append(sc.Subjects, nq.DefaultScheduleSubject+"."+sc.Name+".>")
	})
	c := openOnStream(t, stream)
	if !c.Capabilities().Has(mq.FeatureScheduledPublish) {
		t.Skip("this server cannot schedule")
	}
	jsc, err := sjs.New(natsConn(t))
	if err != nil {
		t.Fatalf("jetstream context: %v", err)
	}
	st, err := jsc.Stream(t.Context(), stream)
	if err != nil {
		t.Fatalf("looking up the stream: %v", err)
	}
	cfg := st.CachedInfo().Config
	cfg.MaxAge = 2 * time.Second
	if _, err := jsc.UpdateStream(t.Context(), cfg); err != nil {
		t.Fatalf("adding a MaxAge: %v", err)
	}
	topic := newTopic("sched-later")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Start: mq.StartEarliest()})
	publish(t, c, topic, &mq.Message{Body: []byte("later")}, mq.Delay(4*time.Second))
	d, ok := tryReceive(t, cons, 10*time.Second)
	if !ok {
		t.Fatal("a Delay of 4s after the operator added a MaxAge of 2s was acknowledged and never delivered")
	}
	_ = d.Ack()
}

// TestUnsupportedPublishControlsAreRefusedBeforeIO holds a control this
// broker has no way to honour is refused, and nothing is published.
func TestUnsupportedPublishControlsAreRefusedBeforeIO(t *testing.T) {
	t.Parallel()
	c := openClient(t)
	topic := newTopic("controls")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Prefetch: 8})
	for _, c2 := range []struct {
		name string
		opt  mq.PublishOption
	}{
		{"priority", mq.Priority(3)},
		{"partition", mq.Partition(1)},
	} {
		t.Run(c2.name, func(t *testing.T) {
			err := c.Publish(t.Context(), topic, &mq.Message{Body: []byte("x")}, c2.opt)
			if err == nil {
				t.Fatalf("a %s was accepted", c2.name)
			}
			if !errors.Is(err, mq.ErrUnsupported) {
				t.Errorf("the refusal reported %v (code %v), want ErrUnsupported", err, mq.CodeOf(err))
			}
		})
	}
	if d, ok := tryReceive(t, cons, time.Second); ok {
		t.Fatalf("a refused publication reached the stream anyway: %q", d.Body)
	}
}

// TestScheduleInThePastIsRefused holds the one refusal a schedule has of its
// own: a caller who asked for a delay and got none has been told something
// untrue about when its message becomes visible.
func TestScheduleInThePastIsRefused(t *testing.T) {
	// DeliverAt has no PublishOption token in the frozen public API — only
	// Delay does — so the absolute form is reachable through the SPI alone.
	// The gap is recorded in the maintenance notes; this is the only route a test
	// has to the code that handles it.
	b := openBackend(t)
	sink, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: newTopic("past")})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	defer func() { _ = sink.Close() }()
	err = sink.Publish(t.Context(), &mq.Message{Body: []byte("x")},
		&mq.PublishOptions{DeliverAt: time.Now().Add(-time.Hour)})
	if err == nil {
		t.Fatal("a publication scheduled in the past was accepted")
	}
	if mq.CodeOf(err) != mq.CodeInvalidArgument {
		t.Errorf("the refusal reported code %v, want InvalidArgument", mq.CodeOf(err))
	}
	// Delay and DeliverAt together name one control twice, which is a mistake
	// rather than a request.
	err = sink.Publish(t.Context(), &mq.Message{Body: []byte("x")},
		&mq.PublishOptions{Delay: time.Second, DeliverAt: time.Now().Add(time.Hour)})
	if mq.CodeOf(err) != mq.CodeInvalidArgument {
		t.Errorf("Delay and DeliverAt together reported %v (code %v), want InvalidArgument", err, mq.CodeOf(err))
	}
}

// TestMetadataModes holds the four modes, all four of which behave
// differently on a broker whose headers are text lines.
func TestMetadataModes(t *testing.T) {
	t.Parallel()
	binary := func() *mq.Message {
		m := &mq.Message{Body: []byte("payload")}
		m.Headers.Set("trace", []byte{0x00, 0xff})
		return m
	}

	t.Run("strict refuses before any I/O", func(t *testing.T) {
		c := openClient(t)
		topic := newTopic("strict")
		cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Prefetch: 4})
		p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Metadata: mq.MetadataNativeStrict})
		if err != nil {
			t.Fatalf("opening a strict publisher: %v", err)
		}
		defer func() { _ = p.Close() }()
		err = p.Publish(t.Context(), binary())
		if !errors.Is(err, mq.ErrUnsupported) {
			t.Fatalf("a strict publisher accepted a binary header: %v", err)
		}
		if d, ok := tryReceive(t, cons, time.Second); ok {
			t.Fatalf("the refused publication reached the stream: %q", d.Body)
		}
	})

	t.Run("envelope carries everything", func(t *testing.T) {
		c := openClient(t)
		topic := newTopic("envelope")
		cons := consumerWith(t, c, mq.ConsumerConfig{
			Topic: topic, Subscription: "workers", Prefetch: 4, Metadata: mq.MetadataPortableEnvelope,
		})
		p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Metadata: mq.MetadataPortableEnvelope})
		if err != nil {
			t.Fatalf("opening an enveloping publisher: %v", err)
		}
		defer func() { _ = p.Close() }()
		m := binary()
		m.Key = []byte("k")
		m.ID = "id-9"
		m.Headers.Add("dup", []byte("one"))
		m.Headers.Add("dup", []byte("two"))
		if err := p.Publish(t.Context(), m); err != nil {
			t.Fatalf("an enveloped publication: %v", err)
		}
		d := receiveOne(t, cons, 10*time.Second)
		if string(d.Body) != "payload" || string(d.Key) != "k" || d.ID != "id-9" {
			t.Errorf("the envelope round trip gave body %q, key %q, id %q", d.Body, d.Key, d.ID)
		}
		if v, ok := d.Headers.Get("trace"); !ok || !bytes.Equal(v, []byte{0x00, 0xff}) {
			t.Errorf("the envelope lost the binary header: %q (present %v)", v, ok)
		}
		if vals := d.Headers.Values("dup"); len(vals) != 2 {
			t.Errorf("the envelope lost a duplicate header: %d values", len(vals))
		}
		if err := d.Ack(); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	})

	t.Run("lenient drops and counts", func(t *testing.T) {
		b := openBackend(t)
		c := mq.NewClient(b)
		topic := newTopic("drop")
		cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Prefetch: 4})
		p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Metadata: mq.MetadataLenientDrop})
		if err != nil {
			t.Fatalf("opening a lenient publisher: %v", err)
		}
		defer func() { _ = p.Close() }()
		if err := p.Publish(t.Context(), binary()); err != nil {
			t.Fatalf("a lenient publication: %v", err)
		}
		d := receiveOne(t, cons, 10*time.Second)
		if _, ok := d.Headers.Get("trace"); ok {
			t.Error("a header the broker cannot carry survived MetadataLenientDrop")
		}
		if string(d.Body) != "payload" {
			t.Errorf("the body changed: %q", d.Body)
		}
		if got := b.DroppedMetadata(); got == 0 {
			t.Error("DroppedMetadata did not count the drop: the specification asks for a metric")
		}
		if err := d.Ack(); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	})

	t.Run("adaptive envelopes only what needs it", func(t *testing.T) {
		c := openClient(t)
		topic := newTopic("adaptive")
		cons := consumerWith(t, c, mq.ConsumerConfig{
			Topic: topic, Subscription: "workers", Prefetch: 8, Metadata: mq.MetadataAdaptive,
		})
		p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Metadata: mq.MetadataAdaptive})
		if err != nil {
			t.Fatalf("opening an adaptive publisher: %v", err)
		}
		defer func() { _ = p.Close() }()
		plain := &mq.Message{Body: []byte("plain")}
		plain.Headers.Set("k", []byte("v"))
		if err := p.Publish(t.Context(), plain); err != nil {
			t.Fatalf("a plain adaptive publication: %v", err)
		}
		if err := p.Publish(t.Context(), binary()); err != nil {
			t.Fatalf("an adaptive publication needing the envelope: %v", err)
		}
		for range 2 {
			d := receiveOne(t, cons, 10*time.Second)
			switch string(d.Body) {
			case "plain":
				if v, ok := d.Headers.Get("k"); !ok || string(v) != "v" {
					t.Errorf("the native path lost the header: %q", v)
				}
			case "payload":
				if v, ok := d.Headers.Get("trace"); !ok || !bytes.Equal(v, []byte{0x00, 0xff}) {
					t.Errorf("the enveloped path lost the binary header: %q", v)
				}
			default:
				t.Errorf("an unexpected body: %q", d.Body)
			}
			if err := d.Ack(); err != nil {
				t.Fatalf("Ack: %v", err)
			}
		}
	})
}

// TestBodyRoundTripsEveryShape holds the observable body distinctions over a
// real server.
func TestBodyRoundTripsEveryShape(t *testing.T) {
	c := openClient(t)
	topic := newTopic("bodies")
	cons := consumerWith(t, c, mq.ConsumerConfig{Topic: topic, Subscription: "workers", Prefetch: 16})
	bodies := [][]byte{nil, {}, []byte("plain"), {0x00, 0xff, 0x7f, 0x80}, bytes.Repeat([]byte{0xa5}, 64<<10)}
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
	if err != nil {
		t.Fatalf("opening a publisher: %v", err)
	}
	defer func() { _ = p.Close() }()
	for i, body := range bodies {
		if err := p.Publish(t.Context(), &mq.Message{Body: body}); err != nil {
			t.Fatalf("publishing body %d (%d bytes): %v", i, len(body), err)
		}
	}
	for i, want := range bodies {
		d := receiveOne(t, cons, 15*time.Second)
		switch {
		case want == nil && d.Body != nil:
			t.Errorf("body %d: a nil body came back as %d bytes; the specification makes the distinction observable", i, len(d.Body))
		case want != nil && d.Body == nil:
			t.Errorf("body %d: a non-nil body came back nil", i)
		case !bytes.Equal(d.Body, want):
			t.Errorf("body %d: %d bytes, want %d", i, len(d.Body), len(want))
		}
		if err := d.Ack(); err != nil {
			t.Fatalf("Ack: %v", err)
		}
	}
}

// TestOversizedPublicationIsRefused holds the one limit this driver really knows:
// the smaller of the server's max_payload and the stream's own MaxMsgSize.
func TestOversizedPublicationIsRefused(t *testing.T) {
	stream := provisionStream(t, func(cfg *sjs.StreamConfig) { cfg.MaxMsgSize = 1024 })
	c := openOnStream(t, stream)
	lim := c.Capabilities().Limit(mq.LimitMaxMessageBytes)
	if !lim.Known {
		t.Fatal("the driver advertises no message-size limit although the stream has one")
	}
	if lim.Value != 1024 {
		t.Errorf("MaxMessageBytes = %d, want the stream's own 1024: the smaller of the two ceilings is the only answer that cannot lie", lim.Value)
	}
	err := c.Publish(t.Context(), newTopic("big"), &mq.Message{Body: bytes.Repeat([]byte{'x'}, 2048)})
	if !errors.Is(err, mq.ErrMessageTooLarge) {
		t.Errorf("an oversized publication reported %v (code %v), want ErrMessageTooLarge", err, mq.CodeOf(err))
	}
}

// TestFlushWaitsForOutstandingPublications holds the optional flush surface.
func TestFlushWaitsForOutstandingPublications(t *testing.T) {
	c := openClient(t)
	topic := newTopic("flush")
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic})
	if err != nil {
		t.Fatalf("opening a publisher: %v", err)
	}
	defer func() { _ = p.Close() }()
	for range 8 {
		if err := p.PublishAsync(t.Context(), &mq.Message{Body: []byte("x")}, func(mq.PublishResult) {}); err != nil {
			t.Fatalf("PublishAsync: %v", err)
		}
	}
	if err := p.Flush(t.Context()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if st := p.Stats(); st.Pending != 0 {
		t.Errorf("a flushed publisher reports %d pending publications", st.Pending)
	}
}

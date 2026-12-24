package gcppubsub_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"cloud.google.com/go/pubsub/v2/pstest"
	"google.golang.org/api/option"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	gps "github.com/iqhive/iqmq/drivers/gcppubsub"
	"github.com/iqhive/iqmq/drivers/gcppubsub/internal/psapi"
	"github.com/iqhive/iqmq/drivers/gcppubsub/internal/psfake"
)

// closeRaces is how many times each publication races its sink's Close. A
// publication that passed the closed check while Close ran lost the race to
// the library's Stop in about half of them before the fix.
const closeRaces = 200

// closedOrNil reports whether err is an answer a publication racing Close
// may get: nil, or ErrClosed for one the library never saw, at every index of
// a batch.
func closedOrNil(err error) bool {
	if be, ok := errors.AsType[*mq.BatchError](err); ok {
		for _, e := range be.Errs {
			if e != nil && !errors.Is(e, mq.ErrClosed) {
				return false
			}
		}
		return true
	}
	return err == nil || errors.Is(err, mq.ErrClosed)
}

// TestAPublicationRacingCloseIsPublishedOrRefusedWithErrClosed: a
// publication that passed a sink's closed check while Close ran was handed to
// the library's stopped publisher, which answers "pubsub: Stop has been
// called for this publisher". No rule maps that, so the publication was
// answered CodeUnknown, not retryable, though nothing was sent. The hand-over
// is now ordered against Close: a publication reaches the publisher before
// Stop, which publishes it, or is refused with ErrClosed. Each of the four
// publishing methods is raced, below the core.
func TestAPublicationRacingCloseIsPublishedOrRefusedWithErrClosed(t *testing.T) {
	live := newLive(t)
	cfg := gps.Config{
		ProjectID: "iqmq-test", AutoCreate: true, PublishCountThreshold: 1,
		PublishDelayThreshold: time.Millisecond,
	}
	native, err := pubsub.NewClient(context.Background(), cfg.ProjectID, option.WithGRPCConn(live.conn))
	if err != nil {
		t.Fatalf("pubsub.NewClient: %v", err)
	}
	b, err := gps.BackendWithClient(context.Background(), native, driverkit.ClientOwned, cfg)
	if err != nil {
		t.Fatalf("BackendWithClient: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	topic := newTopic("closerace")
	admin, err := b.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	if err := admin.EnsureTopic(t.Context(), mq.TopicSpec{Name: topic}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	msg := func() *mq.Message { return &mq.Message{Body: []byte("x")} }
	for _, tc := range []struct {
		name    string
		publish func(context.Context, mq.Sink) error
	}{
		{"Publish", func(ctx context.Context, s mq.Sink) error { return s.Publish(ctx, msg(), &mq.PublishOptions{}) }},
		{"PublishBatch", func(ctx context.Context, s mq.Sink) error {
			return s.(mq.BatchSink).PublishBatch(ctx, []*mq.Message{msg(), msg(), msg()}, &mq.PublishOptions{})
		}},
		{"PublishAsync", func(ctx context.Context, s mq.Sink) error {
			done := make(chan error, 1)
			if err := s.(mq.AsyncSink).PublishAsync(ctx, msg(), &mq.PublishOptions{}, func(err error) { done <- err }); err != nil {
				return err
			}
			select {
			case err := <-done:
				return err
			case <-time.After(10 * time.Second):
				return errors.New("done never ran")
			}
		}},
		{"PublishOwned", func(ctx context.Context, s mq.Sink) error {
			return s.(mq.OwnedSink).PublishOwned(ctx, mq.OwnedMessage{Message: msg(), Release: func(*mq.Message) {}},
				&mq.PublishOptions{})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counts := map[string]int{}
			var sample error
			for range closeRaces {
				snk, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic})
				if err != nil {
					t.Fatalf("OpenSink: %v", err)
				}
				var perr error
				start := make(chan struct{})
				var wg sync.WaitGroup
				wg.Go(func() {
					<-start
					perr = tc.publish(t.Context(), snk)
				})
				wg.Go(func() {
					<-start
					_ = snk.Close()
				})
				close(start)
				wg.Wait()
				switch {
				case perr == nil:
					counts["published"]++
				case closedOrNil(perr):
					counts["ErrClosed"]++
				default:
					counts[fmt.Sprintf("code %v", mq.CodeOf(perr))]++
					sample = perr
				}
			}
			if sample != nil {
				t.Errorf("of %d publications racing the sink's Close: %v; one was answered %v (code %v, retryable "+
					"%v, ambiguous %v), want nil or ErrClosed", closeRaces, counts, sample, mq.CodeOf(sample),
					mq.IsRetryable(sample), mq.IsAmbiguous(sample))
			}
		})
	}
}

// heldPublishes holds every Publish request until release is closed, and says
// on arrived that one is there.
type heldPublishes struct {
	arrived chan struct{}
	release chan struct{}
}

// React holds one request.
func (p heldPublishes) React(req any) (bool, any, error) {
	if _, ok := req.(*pubsubpb.PublishRequest); ok {
		select {
		case p.arrived <- struct{}{}:
		default:
		}
		<-p.release
	}
	return false, nil, nil
}

// TestAPublicationOrFlushBesideAWaitingCloseIsRefusedAtOnce: Close waits for a
// publication the library's flow control holds, and a Publish or a Flush that
// arrived meanwhile waited behind it, for as long, whatever its context said.
// Each is refused with ErrClosed at once.
func TestAPublicationOrFlushBesideAWaitingCloseIsRefusedAtOnce(t *testing.T) {
	held := heldPublishes{arrived: make(chan struct{}, 1), release: make(chan struct{})}
	live := newLive(t, pstest.ServerReactorOption{FuncName: "Publish", Reactor: held})
	release := sync.OnceFunc(func() { close(held.release) })
	t.Cleanup(release)
	cfg := gps.Config{
		ProjectID: "iqmq-test", AutoCreate: true, PublishCountThreshold: 1,
		PublishDelayThreshold: time.Millisecond, PublishFlowMaxOutstandingMessages: 1,
	}
	native, err := pubsub.NewClient(context.Background(), cfg.ProjectID, option.WithGRPCConn(live.conn))
	if err != nil {
		t.Fatalf("pubsub.NewClient: %v", err)
	}
	b, err := gps.BackendWithClient(context.Background(), native, driverkit.ClientOwned, cfg)
	if err != nil {
		t.Fatalf("BackendWithClient: %v", err)
	}
	snk, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: newTopic("heldclose")})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	publish := func(ctx context.Context) error {
		return snk.Publish(ctx, &mq.Message{Body: []byte("x")}, &mq.PublishOptions{})
	}
	// The service holds the first publication and flow control the second.
	admitted := make(chan error, 2)
	go func() { admitted <- publish(context.Background()) }()
	<-held.arrived
	go func() { admitted <- publish(context.Background()) }()
	time.Sleep(50 * time.Millisecond) // the second reaches flow control
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = snk.Close()
	}()
	for _, tc := range []struct {
		name string
		call func(context.Context) error
	}{
		{"Publish", publish},
		{"Flush", func(ctx context.Context) error { return snk.(mq.FlushSink).Flush(ctx) }},
	} {
		// Until Close has begun the call ends with its context.
		for refused := false; !refused; {
			answer := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				defer cancel()
				answer <- tc.call(ctx)
			}()
			select {
			case err := <-answer:
				refused = errors.Is(err, mq.ErrClosed)
			case <-time.After(5 * time.Second):
				release()
				t.Fatalf("%s under a 20 ms context, with a Close waiting for a held publication, had not returned after 5 s", tc.name)
			}
		}
	}
	select {
	case <-closed:
		t.Error("setup: Close returned while a publication it has to wait for was held")
	default:
	}
	release()
	<-closed
	for range 2 {
		if err := <-admitted; err != nil {
			t.Errorf("a publication admitted before Close = %v, want it published", err)
		}
	}
	_ = b.Close()
}

// TestAClosedPublisherLeavesItsAsynchronousMessagesAlone: once a publisher's
// Close has returned, the messages of its asynchronous publications are their
// caller's again, reported or not. The library's Stop has sent them by then,
// but the completion workers may still be waiting for another publisher's
// publication, and a worker that came round afterwards wrote the receipt of
// the old publication into a message the caller was using for the next one.
func TestAClosedPublisherLeavesItsAsynchronousMessagesAlone(t *testing.T) {
	live := newLive(t)
	// The library holds what it is given until its publisher closes, and
	// the one completion worker waits for the first publication it holds.
	c := live.open(t, func(cfg *gps.Config) {
		cfg.CompletionWorkers = 1
		cfg.PublishCountThreshold = 100
		cfg.PublishDelayThreshold = time.Hour
	})
	busy, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: newTopic("busy")})
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	if err := busy.PublishAsync(t.Context(), &mq.Message{Body: []byte("held")}, func(mq.PublishResult) {}); err != nil {
		t.Fatalf("PublishAsync: %v", err)
	}
	pub, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: newTopic("closed"), Receipts: true})
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	next := mq.PublishReceipt{MessageID: "the next publication's"}
	ms := make([]*mq.Message, 3)
	for i := range ms {
		ms[i] = &mq.Message{Body: []byte("first use"), Receipt: &mq.PublishReceipt{}}
		if err := pub.PublishAsync(t.Context(), ms[i], func(r mq.PublishResult) {
			copy(r.Message.Body, "next use!")
			*r.Message.Receipt = next
		}); err != nil {
			t.Fatalf("PublishAsync: %v", err)
		}
	}
	if err := pub.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	// The worker is free now, and has finished once the client is closed.
	_ = busy.Close()
	if err := c.Close(); err != nil {
		t.Errorf("closing the client: %v", err)
	}
	for i, m := range ms {
		if *m.Receipt != next {
			t.Errorf("message %d: after its publisher closed, the receipt its caller had taken back became %+v", i, *m.Receipt)
		}
	}
	for _, m := range live.srv.Messages() {
		if bytes.Contains(m.Data, []byte("next")) {
			t.Errorf("the service stored %q, which the caller wrote after its callback", m.Data)
		}
	}
}

// receiptSinks opens sinks below the core over one backend with one
// completion worker, so that a test can hold that worker.
func receiptSinks(t *testing.T, cfg gps.Config) (*psfake.Server, func(receipts bool) mq.Sink) {
	t.Helper()
	cfg.ProjectID, cfg.AutoCreate, cfg.CompletionWorkers = "iqmq-test", true, 1
	srv := psfake.New(cfg.ProjectID)
	b, err := gps.BackendWithAPI(context.Background(), srv, driverkit.ClientOwned, cfg)
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return srv, func(receipts bool) mq.Sink {
		t.Helper()
		snk, err := b.OpenSink(context.Background(), mq.SinkConfig{Topic: newTopic("receipts"), Receipts: receipts})
		if err != nil {
			t.Fatalf("OpenSink: %v", err)
		}
		return snk
	}
}

// publishAsync publishes m on snk and returns where its outcome arrives.
func publishAsync(t *testing.T, snk mq.Sink, m *mq.Message) <-chan error {
	t.Helper()
	outcome := make(chan error, 1)
	if err := snk.(mq.AsyncSink).PublishAsync(t.Context(), m, &mq.PublishOptions{}, func(err error) { outcome <- err }); err != nil {
		t.Fatalf("PublishAsync: %v", err)
	}
	return outcome
}

// TestAnOutcomeAfterCloseIsUnknownWhereItsReceiptIsMissing: the core gives an
// unknown outcome to the publications a close left outstanding, one after
// another, and until it has reached one it still takes the driver's own
// answer. The driver may no longer write that publication's receipt, so nil
// would be a success with an empty receipt. Where a receipt was due the driver
// answers as the core does; where none was, the success stands.
func TestAnOutcomeAfterCloseIsUnknownWhereItsReceiptIsMissing(t *testing.T) {
	srv, open := receiptSinks(t, gps.Config{})
	srv.GatePublishResults()
	busy := publishAsync(t, open(false), &mq.Message{Body: []byte("held")})
	lates := []struct {
		name     string
		receipts bool
		receipt  *mq.PublishReceipt
		outcome  <-chan error
	}{
		{name: "a receipt was due", receipts: true, receipt: &mq.PublishReceipt{}},
		{name: "the message has no receipt", receipts: true},
		{name: "the publisher has no receipts", receipt: &mq.PublishReceipt{}},
	}
	for i := range lates {
		snk := open(lates[i].receipts)
		lates[i].outcome = publishAsync(t, snk, &mq.Message{Body: []byte("x"), Receipt: lates[i].receipt})
		if err := snk.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	srv.ReleasePublishResults()
	if err := <-busy; err != nil {
		t.Errorf("setup: the publication that held the worker = %v", err)
	}
	for _, l := range lates {
		err := <-l.outcome
		if l.receipt != nil && *l.receipt != (mq.PublishReceipt{}) {
			t.Errorf("%s: written after Close: %+v", l.name, *l.receipt)
		}
		if !l.receipts || l.receipt == nil {
			if err != nil {
				t.Errorf("%s: %v, want nil: the service stored it", l.name, err)
			}
			continue
		}
		if mq.CodeOf(err) != mq.CodeSettlementUnknown || !mq.IsAmbiguous(err) {
			t.Errorf("%s: %v (code %v, ambiguous %v), want an unknown outcome: the receipt was never written",
				l.name, err, mq.CodeOf(err), mq.IsAmbiguous(err))
		}
	}
}

// heldStop is the fake with publishers that say on stopping when their Stop has
// begun, and hold it until stop is closed.
type heldStop struct {
	*psfake.Server
	stopping, stop chan struct{}
}

// Publisher is the fake's publisher with that Stop.
func (h heldStop) Publisher(cfg psapi.PublisherConfig) (psapi.Publisher, error) {
	p, err := h.Server.Publisher(cfg)
	return heldStopPublisher{Publisher: p, held: h}, err
}

// heldStopPublisher is a publisher of [heldStop].
type heldStopPublisher struct {
	psapi.Publisher
	held heldStop
}

// Stop waits for the test and is then the fake's.
func (p heldStopPublisher) Stop() {
	close(p.held.stopping)
	<-p.held.stop
	p.Publisher.Stop()
}

// TestAnOutcomeThatArrivesDuringStopHasItsReceipt: the library's Stop publishes
// what it still holds, so outcomes arrive while a publisher closes. The messages
// are lent to the driver until Close returns, so each of these outcomes is a
// success with its receipt, and not the unknown one of a publication whose
// receipt can no longer be written.
func TestAnOutcomeThatArrivesDuringStopHasItsReceipt(t *testing.T) {
	held := heldStop{Server: psfake.New("iqmq-test"), stopping: make(chan struct{}), stop: make(chan struct{})}
	b, err := gps.BackendWithAPI(t.Context(), held, driverkit.ClientOwned, gps.Config{ProjectID: "iqmq-test", AutoCreate: true})
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	snk, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: newTopic("stopping"), Receipts: true})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	held.GatePublishResults()
	receipt := &mq.PublishReceipt{}
	outcome := publishAsync(t, snk, &mq.Message{Body: []byte("x"), Receipt: receipt})
	closed := make(chan error, 1)
	go func() { closed <- snk.Close() }()
	<-held.stopping
	held.ReleasePublishResults()
	if err := <-outcome; err != nil {
		t.Errorf("a publication the library sent while it stopped = %v, want nil", err)
	}
	if receipt.MessageID == "" {
		t.Errorf("its receipt = %+v, want it written", *receipt)
	}
	close(held.stop)
	if err := <-closed; err != nil {
		t.Errorf("Close: %v", err)
	}
}

// heldClock holds a reading of the time until release is closed, and says on
// reading that one has begun.
type heldClock struct {
	*testClock
	reading chan struct{}
	release chan struct{}
}

// Now waits for release.
func (c heldClock) Now() time.Time {
	select {
	case c.reading <- struct{}{}:
		<-c.release
	case <-c.release:
	}
	return c.testClock.Now()
}

// TestCloseWaitsForAReceiptBeingWritten: a receipt is written field by field,
// its time read from the driver's clock last, so a worker can be half way
// through one when the publisher closes. Close waits for it: returning beside
// it would hand the message back with the rest of the receipt still to come.
func TestCloseWaitsForAReceiptBeingWritten(t *testing.T) {
	clk := heldClock{testClock: &testClock{}, reading: make(chan struct{}), release: make(chan struct{})}
	clk.set(time.Unix(1, 0))
	_, open := receiptSinks(t, gps.Config{Clock: clk})
	snk := open(true)
	receipt := &mq.PublishReceipt{}
	outcome := publishAsync(t, snk, &mq.Message{Body: []byte("x"), Receipt: receipt})
	<-clk.reading // the worker is writing the receipt
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = snk.Close()
	}()
	select {
	case <-closed:
		t.Error("Close returned while a completion was writing its message's receipt")
	case <-time.After(50 * time.Millisecond):
	}
	close(clk.release)
	<-closed
	if err := <-outcome; err != nil {
		t.Errorf("the outcome = %v, want nil", err)
	}
	if receipt.MessageID == "" || !receipt.ConfirmedAt.Equal(time.Unix(1, 0)) {
		t.Errorf("the receipt after Close = %+v, want it whole", *receipt)
	}
}

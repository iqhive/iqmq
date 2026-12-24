package rabbitmq_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
)

// smallSocket is a broker whose connections hold 4 KiB it has not read.
var smallSocket = rabbitfake.Config{SocketBuffer: 4 << 10}

// overSocket is a body [smallSocket] does not hold.
var overSocket = make([]byte, 64<<10)

// raiseAlarm raises an alarm against conn, which pub is on, and returns once
// the broker has blocked it and the driver has heard.
func raiseAlarm(t *testing.T, conn *rabbitfake.ConnHandle, b *rq.Backend, pub *mq.PublisherHandle) {
	t.Helper()
	conn.Alarm("low on memory")
	t.Cleanup(conn.ClearAlarm)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	caught := make(chan struct{})
	go func() {
		defer close(caught)
		_ = pub.Publish(ctx, &mq.Message{Body: []byte("caught")})
	}()
	waitFor(t, 5*time.Second, b.Blocked)
	cancel()
	<-caught
}

// answered is what c answers within three seconds of an alarm, and a failure
// that clears the alarm when it does not.
func answered(t *testing.T, conn *rabbitfake.ConnHandle, what string, c <-chan error) error {
	t.Helper()
	start := time.Now()
	select {
	case err := <-c:
		return err
	case <-time.After(3 * time.Second):
		conn.ClearAlarm()
		err := <-c
		t.Fatalf("%s was still waiting 3 s into the alarm, and returned %v only once it cleared, %v after it began",
			what, err, time.Since(start))
		return err
	}
}

// publishFunc publishes one body.
type publishFunc func(ctx context.Context, body []byte) error

// publishPath is one way a client publishes, and open readies it on cl.
type publishPath struct {
	name string
	open func(t *testing.T, cl *mq.Client) publishFunc
}

// publishPaths are the ways a client publishes to a broker's queue. responder
// is a client of its own for the request to be answered by.
func publishPaths(responder func() *mq.Client) []publishPath {
	publisher := func(mode mq.ConfirmationMode) func(*testing.T, *mq.Client) publishFunc {
		return func(t *testing.T, cl *mq.Client) publishFunc {
			pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders", Confirmation: mode})
			if err != nil {
				t.Fatal(err)
			}
			return func(ctx context.Context, body []byte) error {
				return pub.Publish(ctx, &mq.Message{Body: body})
			}
		}
	}
	return []publishPath{
		{"a confirmed publication", publisher(mq.ConfirmAccepted)},
		{"an unconfirmed publication", publisher(mq.ConfirmNone)},
		{"an asynchronous publication", func(t *testing.T, cl *mq.Client) publishFunc {
			pub := publishOn(t, cl, "orders")
			return func(ctx context.Context, body []byte) error {
				done := make(chan error, 1)
				err := pub.PublishAsync(ctx, &mq.Message{Body: body}, func(res mq.PublishResult) { done <- res.Err })
				if err != nil {
					return err
				}
				return <-done
			}
		}},
		{"a request", func(t *testing.T, cl *mq.Client) publishFunc {
			respondOn(t, responder(), "rpc", "workers", func(d mq.Delivery) *mq.Message { return &mq.Message{Body: d.Body} })
			b := backendOf(t, cl)
			return func(ctx context.Context, body []byte) error {
				_, err := b.RequestNative(ctx, "rpc", &mq.Message{Body: body})
				return err
			}
		}},
	}
}

// TestAPublicationDuringAnAlarmWaitsUnderItsContext publishes in every way the
// driver has while the broker has blocked the connection.
//
// The broker is not reading, and the client library's write looks at no
// context, so a publication with a deadline of 200 ms that the socket had no
// room for returned when the alarm cleared, which can be hours. Now it is not
// written: it waits, gives up at its deadline with a definite answer, and one
// with the time goes out when the alarm clears.
func TestAPublicationDuringAnAlarmWaitsUnderItsContext(t *testing.T) {
	var broker *rabbitfake.Broker
	paths := publishPaths(func() *mq.Client {
		cfg := base()
		cfg.Declare = true
		cl, err := rq.OpenWithDialer(t.Context(), broker.Dialer(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		closeBounded(t, cl)
		return cl
	})
	paths = append(paths, publishPath{"a reply", func(_ *testing.T, cl *mq.Client) publishFunc {
		return func(ctx context.Context, body []byte) error {
			return cl.Publish(ctx, rq.ReplyAddress+".aaaa.bbbb", &mq.Message{Body: body})
		}
	}})
	for _, path := range paths {
		t.Run(path.name, func(t *testing.T) {
			var cl *mq.Client
			broker, cl = openFakeWith(t, smallSocket, declaring)
			b := backendOf(t, cl)
			conn := broker.LastConnection()
			consumeOn(t, cl, "orders", "workers")
			publish := path.open(t, cl)
			// Its channel has to be open: opening one waits for the broker.
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := publish(ctx, []byte("before")); err != nil {
				t.Fatalf("publishing before the alarm: %v", err)
			}
			raiseAlarm(t, conn, b, publishOn(t, cl, "orders"))

			gaveUp := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer cancel()
				gaveUp <- publish(ctx, overSocket)
			}()
			err := answered(t, conn, "a publication with a deadline of 200 ms", gaveUp)
			if mq.CodeOf(err) != mq.CodeBackpressure || !mq.IsRetryable(err) || mq.IsAmbiguous(err) {
				t.Errorf("the publication reported %v, want a definite, retryable Backpressure", err)
			}
			if !errors.Is(err, context.DeadlineExceeded) || !contains(err.Error(), "low on memory") {
				t.Errorf("the publication reported %v, want its deadline and the broker's reason", err)
			}

			went := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				went <- publish(ctx, []byte("after"))
			}()
			select {
			case err := <-went:
				t.Fatalf("a publication returned %v during the alarm", err)
			case <-time.After(50 * time.Millisecond):
			}
			conn.ClearAlarm()
			if err := receiveWithinBound(t, went); err != nil {
				t.Errorf("the publication that waited for the alarm to clear: %v", err)
			}
			broker.Sync()
			for _, queue := range broker.ArrivalQueues() {
				for _, p := range broker.Publications(queue) {
					if len(p.Body) == len(overSocket) {
						t.Errorf("%s holds the publication that gave up", queue)
					}
				}
			}
		})
	}
}

// TestARefusedAsynchronousPublicationRunsNoCallback is PublishAsync giving up
// on an alarm: the error it returns is the answer, and its callback does not
// give the caller another.
func TestARefusedAsynchronousPublicationRunsNoCallback(t *testing.T) {
	broker, cl := openFakeWith(t, smallSocket, declaring)
	pub := publishOn(t, cl, "orders")
	conn := broker.LastConnection()
	raiseAlarm(t, conn, backendOf(t, cl), pub)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	var ran atomic.Int32
	err := pub.PublishAsync(ctx, &mq.Message{Body: overSocket}, func(mq.PublishResult) { ran.Add(1) })
	if mq.CodeOf(err) != mq.CodeBackpressure {
		t.Fatalf("PublishAsync returned %v, want Backpressure", err)
	}
	conn.ClearAlarm()
	if err := pub.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if n := ran.Load(); n != 0 {
		t.Errorf("the callback of a refused publication ran %d times", n)
	}
}

// TestNothingWaitsBehindAPublicationDuringAnAlarm has a publication the socket
// has no room for waiting for the alarm to clear, and then settles a delivery
// and closes handles.
//
// The publication was written, and stayed inside its write with the client
// library's connection-wide write lock held. An ack, and the close of any
// handle that had an ack or a publication behind it, waited for the alarm too.
func TestNothingWaitsBehindAPublicationDuringAnAlarm(t *testing.T) {
	broker, cl := openFakeWith(t, smallSocket, declaring)
	b := backendOf(t, cl)
	cons := consumeOn(t, cl, "orders", "workers")
	pub, other := publishOn(t, cl, "orders"), publishOn(t, cl, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("held")}); err != nil {
		t.Fatal(err)
	}
	d := receiveOne(t, cons)
	conn := broker.LastConnection()
	raiseAlarm(t, conn, b, other)

	waiting := map[*mq.PublisherHandle]chan error{pub: make(chan error, 1), other: make(chan error, 1)}
	for p, c := range waiting {
		go func() { c <- p.Publish(context.Background(), &mq.Message{Body: overSocket}) }()
	}
	// Long enough for both to be where they wait.
	time.Sleep(50 * time.Millisecond)

	for _, step := range []struct {
		name string
		do   func() error
	}{
		{"an ack", d.Ack},
		{"the close of a publisher with a publication waiting", other.Close},
		{"the close of a consumer", cons.Close},
		{"the close of the last publisher with a publication waiting", pub.Close},
	} {
		c := make(chan error, 1)
		go func() { c <- step.do() }()
		if err := answered(t, conn, step.name, c); err != nil {
			t.Errorf("%s: %v", step.name, err)
		}
	}
	for _, c := range waiting {
		if err := answered(t, conn, "a publication whose publisher closed", c); !errors.Is(err, mq.ErrClosed) || mq.IsAmbiguous(err) {
			t.Errorf("a publication waiting for the alarm when its publisher closed reported %v, want ErrClosed", err)
		}
	}
	if conn.WriteBlocked() {
		t.Error("a write is parked in the socket")
	}
}

// TestAPublicationWaitingForAnAlarmEndsWithItsHandle closes a reply publisher
// with a reply waiting for the alarm to clear, and a client with a request
// waiting. A publisher's own close is a step of
// [TestNothingWaitsBehindAPublicationDuringAnAlarm].
func TestAPublicationWaitingForAnAlarmEndsWithItsHandle(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(t *testing.T, cl *mq.Client) (publish publishFunc, end func() error)
	}{
		{"a reply", func(t *testing.T, cl *mq.Client) (publishFunc, func() error) {
			replies := publishOn(t, cl, rq.ReplyAddress+".aaaa.bbbb")
			return func(ctx context.Context, body []byte) error {
				return replies.Publish(ctx, &mq.Message{Body: body})
			}, replies.Close
		}},
		{"a request", func(t *testing.T, cl *mq.Client) (publishFunc, func() error) {
			respondOn(t, cl, "rpc", "workers", func(d mq.Delivery) *mq.Message { return &mq.Message{Body: d.Body} })
			return func(ctx context.Context, body []byte) error {
				_, err := backendOf(t, cl).RequestNative(ctx, "rpc", &mq.Message{Body: body})
				return err
			}, cl.Close
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker, cl := openFake(t, declaring)
			consumeOn(t, cl, "orders", "workers")
			publish, end := tc.open(t, cl)
			// Its channel has to be open: opening one waits for the broker.
			if err := publish(t.Context(), []byte("before")); err != nil {
				t.Fatalf("publishing before the alarm: %v", err)
			}
			conn := broker.LastConnection()
			raiseAlarm(t, conn, backendOf(t, cl), publishOn(t, cl, "orders"))
			waiting := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				waiting <- publish(ctx, []byte("during"))
			}()
			select {
			case err := <-waiting:
				t.Fatalf("it returned %v during the alarm", err)
			case <-time.After(50 * time.Millisecond):
			}
			ended := make(chan error, 1)
			go func() { ended <- end() }()
			if err := answered(t, conn, "a publication whose handle closed", waiting); !errors.Is(err, mq.ErrClosed) || mq.IsAmbiguous(err) {
				t.Errorf("it reported %v, want ErrClosed", err)
			}
			if err := answered(t, conn, "the close", ended); err != nil {
				t.Errorf("the close: %v", err)
			}
		})
	}
}

// TestAnAlarmHeardBehindAnotherPublicationHoldsTheNext has the driver hear of an
// alarm while one publication is being written and another waits for its turn on
// the same channel. The second is not written on a connection the broker does
// not read, so its answer is definite when its context ends.
func TestAnAlarmHeardBehindAnotherPublicationHoldsTheNext(t *testing.T) {
	broker, cl := openFake(t, declaring)
	pub := publishOn(t, cl, "orders")
	conn, ch := broker.LastConnection(), publisherChannel(t, broker)
	other := publishOn(t, cl, "orders")
	reached, release := ch.SplitNextPublish()
	defer release()
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- pub.Publish(context.Background(), &mq.Message{Body: []byte("first")}) }()
	<-reached
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { second <- pub.Publish(ctx, &mq.Message{Body: []byte("second")}) }()
	time.Sleep(50 * time.Millisecond)
	raiseAlarm(t, conn, backendOf(t, cl), other)
	release()
	time.Sleep(50 * time.Millisecond)
	cancel()
	err := answered(t, conn, "a publication whose context has ended", second)
	if mq.CodeOf(err) != mq.CodeBackpressure || mq.IsAmbiguous(err) {
		t.Errorf("the publication behind another when the alarm was heard = %v, want a definite Backpressure", err)
	}
	conn.ClearAlarm()
	if err := receiveWithinBound(t, first); err != nil {
		t.Errorf("the publication the alarm found in its write, once the alarm had cleared: %v", err)
	}
}

// TestAPublicationBehindAHeldWriteKeepsItsDeadline has one publication inside
// the client library's write and another behind it on the same channel.
//
// A channel's publications are written one at a time, and the second waited for
// its turn on a lock, whatever its deadline: for as long as an alarm, when the
// first was the publication the alarm stopped the broker inside, or when the
// connection is a lent one, on which the driver hears no alarm.
func TestAPublicationBehindAHeldWriteKeepsItsDeadline(t *testing.T) {
	broker, cl := openFake(t, declaring)
	b := backendOf(t, cl)
	pub := publishOn(t, cl, "orders")
	consumeOn(t, cl, "rpc", "workers")
	request := func(ctx context.Context) error {
		_, err := b.RequestNative(ctx, "rpc", &mq.Message{Body: []byte("ping")})
		return err
	}
	// Once, so that the reply channel is open.
	rctx, rcancel := context.WithCancel(t.Context())
	defer rcancel()
	opened := make(chan struct{})
	go func() {
		defer close(opened)
		_ = request(rctx)
	}()
	waitFor(t, 5*time.Second, func() bool { return len(broker.Publications("rpc.workers")) == 1 })
	rcancel()
	<-opened
	var replies *rabbitfake.ChannelHandle
	for _, ch := range broker.Channels() {
		for _, c := range ch.ConsumerStates() {
			if strings.HasPrefix(c.Queue, rq.ReplyAddress) {
				replies = ch
			}
		}
	}
	if replies == nil {
		t.Fatal("the client has no reply channel")
	}
	for _, tc := range []struct {
		name    string
		channel *rabbitfake.ChannelHandle
		publish func(context.Context) error
	}{
		{"a publication", publisherChannel(t, broker), func(ctx context.Context) error {
			return pub.Publish(ctx, &mq.Message{Body: []byte("x")})
		}},
		{"a request", replies, request},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reached, release := tc.channel.SplitNextPublish()
			defer release()
			fctx, fcancel := context.WithCancel(context.Background())
			defer fcancel()
			first := make(chan struct{})
			go func() {
				defer close(first)
				_ = tc.publish(fctx)
			}()
			<-reached
			second := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				defer cancel()
				second <- tc.publish(ctx)
			}()
			select {
			case err := <-second:
				if !errors.Is(err, context.DeadlineExceeded) || mq.IsAmbiguous(err) {
					t.Errorf("the second reported %v, want its deadline, and definite: it was not written", err)
				}
			case <-time.After(3 * time.Second):
				release()
				t.Fatalf("the second, with a deadline of 100 ms, was still waiting after 3 s, and reported %v once "+
					"the first was written", <-second)
			}
			release()
			// A request would wait for a reply that nobody sends.
			fcancel()
			<-first
		})
	}
}

// TestADelayedNackBehindAnotherParkIsRefusedOnceTheBrokerBlocks is two delayed
// nacks of one consumer, the first inside the write of its parked copy.
//
// The copies are written one at a time, and the second nack waited for its turn
// on a lock, for as long as an alarm that caught the first. It is refused with
// Backpressure once the driver hears the alarm, as one waiting for a delay
// queue's declaration is, and the delivery stays the caller's.
func TestADelayedNackBehindAnotherParkIsRefusedOnceTheBrokerBlocks(t *testing.T) {
	broker, cl := openFake(t, declaring)
	b := backendOf(t, cl)
	cons := consumeOn(t, cl, "orders", "workers")
	pub := publishOn(t, cl, "orders")
	for _, body := range []string{"earlier", "first", "second"} {
		if err := pub.Publish(t.Context(), &mq.Message{Body: []byte(body)}); err != nil {
			t.Fatal(err)
		}
	}
	// The delay queue is declared by the first nack, and trusted after that.
	earlier, first, second := receiveOne(t, cons), receiveOne(t, cons), receiveOne(t, cons)
	if err := earlier.Nack(mq.NackDelay(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	reached, release := consumerChannel(t, broker).SplitNextPublish()
	defer release()
	held := make(chan error, 1)
	go func() { held <- first.Nack(mq.NackDelay(3 * time.Second)) }()
	<-reached
	queued := make(chan error, 1)
	go func() { queued <- second.Nack(mq.NackDelay(3 * time.Second)) }()
	select {
	case err := <-queued:
		t.Fatalf("the second nack returned %v while the first was being written, so this test proves nothing", err)
	case <-time.After(50 * time.Millisecond):
	}

	conn := broker.LastConnection()
	blockConnection(t, conn, b, "low on memory")
	select {
	case err := <-queued:
		if mq.CodeOf(err) != mq.CodeBackpressure || !mq.IsRetryable(err) || mq.IsAmbiguous(err) {
			t.Errorf("the second nack reported %v, want a definite, retryable Backpressure", err)
		}
	case <-time.After(3 * time.Second):
		release()
		t.Fatalf("the second nack was still waiting 3 s after the driver heard the alarm, and reported %v once the "+
			"first was written", <-queued)
	}
	release()
	if err := receiveWithinBound(t, held); err != nil {
		t.Errorf("the first nack: %v", err)
	}
	conn.Unblock()
	waitFor(t, 5*time.Second, func() bool { return !b.Blocked() })
	if err := second.Nack(mq.NackDelay(3 * time.Second)); err != nil {
		t.Errorf("the second nack again, once the alarm cleared: %v", err)
	}
}

// TestAnUndecodableDeliveryIsNotMovedDuringAnAlarm has a delivery the consumer
// cannot decode, larger than the socket has room for, arrive while the broker
// has blocked the connection. Its move to the back of the queue is a
// publication, which filled the socket and held the consumer's Close.
func TestAnUndecodableDeliveryIsNotMovedDuringAnAlarm(t *testing.T) {
	for _, closing := range []bool{false, true} {
		name := "the alarm clears"
		if closing {
			name = "the consumer closes"
		}
		t.Run(name, func(t *testing.T) {
			broker, cl := openFakeWith(t, smallSocket, declaring)
			b := backendOf(t, cl)
			cons, pub := startedEnvelopeConsumer(t, cl)
			conn := broker.LastConnection()
			raiseAlarm(t, conn, b, pub)
			before := len(broker.Publications("orders.workers"))
			if _, err := broker.Publish("", "orders.workers", amqp.Publishing{Body: overSocket}); err != nil {
				t.Fatal(err)
			}
			ch := consumerChannel(t, broker)
			waitFor(t, 5*time.Second, func() bool { return ch.Unacked() == 1 })
			time.Sleep(50 * time.Millisecond)
			if conn.WriteBlocked() {
				t.Error("the copy was written, and is parked in the socket")
			}

			if closing {
				c := make(chan error, 1)
				go func() { c <- cons.Close() }()
				if err := answered(t, conn, "the consumer's Close", c); err != nil {
					t.Errorf("Close: %v", err)
				}
				return
			}
			conn.ClearAlarm()
			// The operator's publication, the one the alarm caught, and the copy.
			waitFor(t, 5*time.Second, func() bool { return len(broker.Publications("orders.workers")) >= before+3 })
			receiveGood(t, cons, "caught")
		})
	}
}

// TestAPublicationGoesOutAfterADroppedUnblocked is
// TestADroppedUnblockedDoesNotLeaveTheConnectionBlocked for a client that only
// publishes, and closes nothing. The publications wait for the broker to read
// again, so an abandoned `connection.unblocked` would hold every one of them
// until the next alarm.
func TestAPublicationGoesOutAfterADroppedUnblocked(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{NotifyTimeout: 50 * time.Millisecond})
	t.Cleanup(func() { _ = broker.Close() })
	hold, held, released := new(atomic.Bool), make(chan struct{}, 1), make(chan struct{})
	cfg := base()
	cfg.Declare = true
	cfg.Hooks.OnReconnect = func(_ context.Context, ev mq.ReconnectEvent) {
		if ev.Attempt == 0 && ev.Err == nil && hold.CompareAndSwap(true, false) {
			held <- struct{}{}
			<-released
		}
	}
	cl, err := rq.OpenWithDialer(t.Context(), broker.Dialer(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeBounded(t, cl)
	b := backendOf(t, cl)
	pub := publishOn(t, cl, "orders")
	conn := broker.LastConnection()
	blockConnection(t, conn, b, "low on memory")
	hold.Store(true)
	conn.Unblock()
	<-held
	conn.Block("low on memory")
	conn.Unblock() // abandoned: the loop's one slot holds the second blocked
	close(released)
	waitFor(t, 5*time.Second, b.Blocked)
	time.Sleep(50 * time.Millisecond)
	if !b.Blocked() {
		t.Fatal("the driver heard the abandoned connection.unblocked, so this test proves nothing")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := pub.Publish(ctx, &mq.Message{Body: []byte("x")}); err != nil {
		t.Fatalf("a publication with no alarm on the broker: %v", err)
	}
	if b.Blocked() {
		t.Error("the driver still reads the connection as blocked")
	}
}

// TestAPublicationWaitingForAnAlarmHearsItsConnectionGo loses the connection
// under a publication that is waiting for the alarm to clear. It was never
// written, so its answer is definite, and it does not wait out its deadline.
func TestAPublicationWaitingForAnAlarmHearsItsConnectionGo(t *testing.T) {
	broker, cl := openFakeWith(t, smallSocket, func(c *rq.Config) {
		c.Declare = true
		c.ReconnectBase, c.ReconnectMax = time.Second, time.Second
	})
	b := backendOf(t, cl)
	pub := publishOn(t, cl, "orders")
	conn := broker.LastConnection()
	raiseAlarm(t, conn, b, pub)
	waiting := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		waiting <- pub.Publish(ctx, &mq.Message{Body: overSocket})
	}()
	time.Sleep(50 * time.Millisecond)
	broker.SetDown(true)
	conn.CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "restart", Server: true})
	err := answered(t, conn, "a publication whose connection went", waiting)
	if mq.CodeOf(err) != mq.CodeUnavailable || !mq.IsRetryable(err) || mq.IsAmbiguous(err) {
		t.Errorf("the publication reported %v, want a definite, retryable Unavailable", err)
	}
	broker.SetDown(false)
	waitFor(t, 10*time.Second, func() bool { return cl.Health().State == mq.HealthReady })
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("again")}); err != nil {
		t.Errorf("publishing once reconnected: %v", err)
	}
	if n := len(broker.Connections()); n != 2 {
		t.Errorf("the client made %d connections, want 2", n)
	}
}

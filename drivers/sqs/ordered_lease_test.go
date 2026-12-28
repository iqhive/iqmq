package sqs_test

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/smithy-go"

	mq "github.com/iqhive/iqmq"
	sq "github.com/iqhive/iqmq/drivers/sqs"
	"github.com/iqhive/iqmq/drivers/sqs/internal/sqsapi"
	"github.com/iqhive/iqmq/drivers/sqs/sqsfake"
)

// TestAnOrderedRunKeepsAFIFOGroupThroughItsRetries: an ordered run retries the
// first message of a FIFO group on its lane, with the rest of the group, from
// the same answer, waiting behind it. A few backoffs, each well inside the
// visibility timeout, outlasted it together. The service then handed the group
// to another consumer, and this one handled its own copies again and could
// settle none of them. A message handled once had been received twice, which
// counts towards the queue's redrive policy. The run extends the window of
// everything it has received now, so the group stays with it until the group
// is handled.
func TestAnOrderedRunKeepsAFIFOGroupThroughItsRetries(t *testing.T) {
	if v, old := orderedRunsLoseTheirLeases(t); old {
		t.Skipf("built with root module %s: an ordered run keeps the leases of what its lanes hold from v1.2.0", v)
	}
	synctest.Test(t, func(t *testing.T) {
		const window = 30 * time.Second
		server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
		h := openOn(t, server, func(c *sq.Config) {
			c.FIFO = true
			c.Pollers = 1
			c.AckDeadline = window
			c.Clock = bubbleClock{}
		})
		name := topic(t, "fifo-lease")
		publishGroup(h, name, "m1", "m2", "m3")

		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		defer wg.Wait()
		defer cancel()
		// The service's clock keeps the bubble's time.
		wg.Go(func() {
			for ctx.Err() == nil {
				time.Sleep(time.Second)
				server.Advance(time.Second)
			}
		})
		var mu sync.Mutex
		var handled []string
		run := func(who string, fails int) *mq.ConsumerHandle {
			c := h.consumer(name, 3)
			wg.Go(func() {
				err := c.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
					if string(d.Body) == "m1" && fails > 0 {
						fails--
						return errors.New("not yet")
					}
					mu.Lock()
					defer mu.Unlock()
					handled = append(handled, fmt.Sprintf("%s: %s, receive %d", who, d.Body, d.Info().Attempt))
					return nil
				}), mq.WithOrderingByKey(), mq.WithMaxAttempts(10), mq.WithRetryBackoff(mq.ConstantBackoff(window*4/10)))
				if !errors.Is(err, context.Canceled) {
					t.Errorf("%s's Run = %v, want context.Canceled", who, err)
				}
			})
			return c
		}
		a := run("A", 4)
		synctest.Wait()
		run("B", 0)
		time.Sleep(4 * window)

		mu.Lock()
		defer mu.Unlock()
		if want := []string{"A: m1, receive 1", "A: m2, receive 1", "A: m3, receive 1"}; !slices.Equal(handled, want) {
			t.Errorf("handled %q, want %q", handled, want)
		}
		if st := a.Stats(); st.SettleFailures != 0 || st.Acked != 3 {
			t.Errorf("A settled %d deliveries and failed to settle %d, want three and none", st.Acked, st.SettleFailures)
		}
		if n := h.depth(name); n != 0 {
			t.Errorf("%d messages are left on the queue, want none", n)
		}
	})
}

// TestAHeldMessagesWindowDoesNotGrow: a run that holds a message for an hour
// extends its window again and again, and each time to the length the queue
// gives. An extension used to add that to whatever was left. After an hour the
// window was over 21 minutes long, and when the process died the message, with
// the rest of its group, was nobody's until it closed.
func TestAHeldMessagesWindowDoesNotGrow(t *testing.T) {
	if v, old := orderedRunsLoseTheirLeases(t); old {
		t.Skipf("built with root module %s: the lease scheduler asks a driver to keep a lease from v1.2.0", v)
	}
	// The hold ends between two extensions, so that none crosses the
	// acknowledgement.
	const window, backoff, hold = 30 * time.Second, 10 * time.Second, 61 * time.Minute
	for _, tc := range []struct {
		name string
		// fails is how often the handler fails before it takes the message.
		fails int
		// takes is how long the handler has the message for in the end.
		takes time.Duration
		opts  []mq.RunOption
	}{
		{
			name: "an ordered run between its retries", fails: int(hold / backoff),
			opts: []mq.RunOption{mq.WithOrderingByKey(), mq.WithRetryBackoff(mq.ConstantBackoff(backoff)), mq.WithMaxAttempts(1000)},
		},
		{
			name: "a relaxed run in its handler", takes: hold,
			opts: []mq.RunOption{mq.WithLeaseExtension(window / 4)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				api := &visibilityLog{API: server}
				h := openOver(t, api, server, func(c *sq.Config) {
					c.FIFO = true
					c.AckDeadline = window
					c.Clock = bubbleClock{}
				})
				name := topic(t, "held")
				publishGroup(h, name, "m")

				ctx, cancel := context.WithCancel(t.Context())
				var wg sync.WaitGroup
				defer wg.Wait()
				defer cancel()
				wg.Go(func() {
					for ctx.Err() == nil {
						time.Sleep(time.Second)
						server.Advance(time.Second)
					}
				})
				c := h.consumer(name, 1)
				handled, ran := make(chan struct{}), make(chan struct{})
				fails := tc.fails
				wg.Go(func() {
					defer close(ran)
					err := c.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
						if fails > 0 {
							fails--
							return errors.New("not yet")
						}
						time.Sleep(tc.takes)
						close(handled)
						return nil
					}), tc.opts...)
					if !errors.Is(err, context.Canceled) {
						t.Errorf("Run = %v, want context.Canceled", err)
					}
				})
				select {
				case <-handled:
				case <-ran:
				}
				synctest.Wait()

				asked := api.seconds()
				// One extension each time three quarters of the window have gone.
				if n := int(hold / (window * 3 / 4)); len(asked) < n-1 || len(asked) > n+1 {
					t.Errorf("the run extended the window %d times in %v, want %d or one more or less", len(asked), hold, n)
				}
				for i, s := range asked {
					if time.Duration(s)*time.Second != window {
						t.Fatalf("extension %d of %d asked for a window of %ds, want %v", i+1, len(asked), s, window)
					}
				}
				if st := c.Stats(); st.Acked != 1 || st.SettleFailures != 0 || st.LeaseExtensionFailures != 0 {
					t.Errorf("acknowledged %d, failed to settle %d and to extend %d, want one and none", st.Acked, st.SettleFailures, st.LeaseExtensionFailures)
				}
			})
		})
	}
}

// TestAnOutageDoesNotCostAnOrderedRunItsMessages: what the handlers need is down
// for ten minutes, and every message fails until it is back. A consumer without
// sqs:ChangeMessageVisibility cannot keep the windows of what it holds open. It
// receives the messages again, and may not do so often enough for the queue's
// redrive policy to give up on them.
func TestAnOutageDoesNotCostAnOrderedRunItsMessages(t *testing.T) {
	const messages, outage = 300, 10 * time.Minute
	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("concurrency %d", workers), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := newSlowQueue(t, false, true)
				q.fill(messages)
				c := q.consumer(q.name, 0)
				ctx, cancel := context.WithTimeout(t.Context(), outage+2*time.Minute)
				defer cancel()
				start, seen := time.Now(), sync.Map{}
				err := c.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
					seen.Store(string(d.Body), true)
					if time.Since(start) < outage {
						return errors.New("it is down")
					}
					return nil
				}), mq.WithOrderingByKey(), mq.WithConcurrency(workers), mq.WithMaxAttempts(1000),
					mq.WithRetryBackoff(mq.ConstantBackoff(5*time.Second)))
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Run = %v, want context.DeadlineExceeded", err)
				}
				dead, unseen := q.server.Bodies(q.dead), 0
				for _, body := range dead {
					if _, ok := seen.Load(body); !ok {
						unseen++
					}
				}
				if len(dead) > 0 {
					t.Errorf("%d messages are in the dead-letter queue, %d of them unseen by any handler, want none", len(dead), unseen)
				}
				if st := c.Stats(); st.Acked != messages {
					t.Errorf("%d messages acknowledged, want all %d", st.Acked, messages)
				}
			})
		})
	}
}

// TestAnOutageThatLetsACallThroughCostsAnOrderedRunNoMoreThanItUsedTo: as above,
// but one call in twenty succeeds, so every now and then a lane goes on and the
// run fetches messages. By then the windows of all that waits in the driver have
// closed. It drops them and receives them again, and each time that uses one of
// the receipts the redrive policy allows. The lanes are wide when the run finds
// out that it may not extend a window. It has to count what is on them, or it
// fetches whenever any of its workers is done.
//
// Chance has a part in which lane goes on, so this takes the middle one of three
// outages. None or 10 messages end as dead letters in each of them, and up to 80 in
// 1 of 30 when the race detector has the scheduler pick goroutines at random.
// Without the count it is 60 in every one. v1.1.6 lost 140 at the least, and 299 in
// nine outages of ten. Its runner counts nothing, and with this driver it lost up
// to 110.
func TestAnOutageThatLetsACallThroughCostsAnOrderedRunNoMoreThanItUsedTo(t *testing.T) {
	const messages, outage = 300, 10 * time.Minute
	most := 40
	if _, old := orderedRunsLoseTheirLeases(t); old {
		most = 140
	}
	dead := make([]int, 3)
	for i := range dead {
		synctest.Test(t, func(t *testing.T) {
			q := newSlowQueue(t, false, true)
			q.fill(messages)
			c := q.consumer(q.name, 0)
			ctx, cancel := context.WithTimeout(t.Context(), outage+5*time.Minute)
			defer cancel()
			start := time.Now()
			var calls atomic.Int64
			err := c.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				if n := calls.Add(1); n%20 != 0 && time.Since(start) < outage {
					return errors.New("it is down")
				}
				return nil
			}), mq.WithOrderingByKey(), mq.WithConcurrency(4), mq.WithMaxAttempts(1000),
				mq.WithRetryBackoff(mq.ConstantBackoff(5*time.Second)))
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Run = %v, want context.DeadlineExceeded", err)
			}
			dead[i] = len(q.server.Bodies(q.dead))
		})
	}
	if slices.Sort(dead); dead[1] > most {
		t.Errorf("%d of the %d messages are in the dead-letter queue after each outage, want %d at most after two of them", dead, messages, most)
	}
}

// TestAnOutageDoesNotCostARunThatLostItsPermission: as above, for a consumer that
// could extend the windows of its messages at first, until somebody took
// sqs:ChangeMessageVisibility away. One bad message is enough of an outage. The
// run went by the one extension it had been granted for good. It gave back what
// waited behind that message every time its window closed, and three receipts on
// that was in the dead-letter queue.
func TestAnOutageDoesNotCostARunThatLostItsPermission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages, outage = 300, 10 * time.Minute
		q := newSlowQueue(t, false, false)
		q.fill(messages)
		c := q.consumer(q.name, 0)
		ctx, cancel := context.WithTimeout(t.Context(), outage+2*time.Minute)
		defer cancel()
		start := time.Now()
		q.api.revoked = start.Add(45 * time.Second)
		err := c.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
			if string(d.Body) == "m000" && time.Since(start) < outage {
				return errors.New("it is down")
			}
			return nil
		}), mq.WithOrderingByKey(), mq.WithMaxAttempts(1000), mq.WithRetryBackoff(mq.ConstantBackoff(5*time.Second)))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Run = %v, want context.DeadlineExceeded", err)
		}
		if dead := q.server.Bodies(q.dead); len(dead) > 0 {
			t.Errorf("%d messages are in the dead-letter queue, want none", len(dead))
		}
		st := c.Stats()
		if st.Acked != messages {
			t.Errorf("%d messages acknowledged, want all %d", st.Acked, messages)
		}
		// Before v1.2.0 an ordered run asks for no extension.
		if _, old := orderedRunsLoseTheirLeases(t); !old && (st.LeaseExtensions == 0 || st.LeaseExtensionFailures == 0) {
			t.Errorf("%d extensions granted and %d refused, want some of each", st.LeaseExtensions, st.LeaseExtensionFailures)
		}
	})
}

// visibilityLog keeps the timeout of every ChangeMessageVisibility call.
type visibilityLog struct {
	sqsapi.API
	mu    sync.Mutex
	asked []int32
}

func (l *visibilityLog) ChangeMessageVisibility(ctx context.Context, in *sqs.ChangeMessageVisibilityInput, opts ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error) {
	l.mu.Lock()
	l.asked = append(l.asked, in.VisibilityTimeout)
	l.mu.Unlock()
	return l.API.ChangeMessageVisibility(ctx, in, opts...)
}

func (l *visibilityLog) seconds() []int32 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.asked)
}

// watchedAPI is the service with a note of what it was asked for.
type watchedAPI struct {
	sqsapi.API
	// refuses has every change of a message's visibility refused, as it is for
	// a consumer whose policy lacks sqs:ChangeMessageVisibility. revoked is when
	// that begins for one that had the permission, unless it is zero.
	refuses bool
	revoked time.Time
	// releases, when set, is asked before messages are made visible again
	// several at a time, as the driver does with those it has not handed out. The
	// request fails with its error.
	releases func(context.Context) error

	mu sync.Mutex
	// received is how often each message was received, by its body.
	received map[string]int
	// changed is how many changes of a visibility were asked for, one at a time
	// and in batches.
	changed int
}

func (a *watchedAPI) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, o ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	out, err := a.API.ReceiveMessage(ctx, in, o...)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, m := range out.Messages {
		a.received[aws.ToString(m.Body)]++
	}
	return out, nil
}

func (a *watchedAPI) change() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.changed++
	if a.refuses || !a.revoked.IsZero() && !time.Now().Before(a.revoked) {
		return &smithy.GenericAPIError{Code: "AccessDenied", Message: "not authorized to perform: sqs:ChangeMessageVisibility"}
	}
	return nil
}

func (a *watchedAPI) ChangeMessageVisibility(ctx context.Context, in *sqs.ChangeMessageVisibilityInput, o ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error) {
	if err := a.change(); err != nil {
		return nil, err
	}
	return a.API.ChangeMessageVisibility(ctx, in, o...)
}

func (a *watchedAPI) ChangeMessageVisibilityBatch(ctx context.Context, in *sqs.ChangeMessageVisibilityBatchInput, o ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	if err := a.change(); err != nil {
		return nil, err
	}
	if a.releases != nil && in.Entries[0].VisibilityTimeout == 0 {
		if err := a.releases(ctx); err != nil {
			return nil, err
		}
	}
	return a.API.ChangeMessageVisibilityBatch(ctx, in, o...)
}

// most is the most often any message was received.
func (a *watchedAPI) most() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	most := 0
	for _, n := range a.received {
		most = max(most, n)
	}
	return most
}

// slowQueue is a queue in a bubble, with a dead-letter queue that its messages
// go to once they have been received three times.
type slowQueue struct {
	*harness
	api        *watchedAPI
	name, dead string
}

// newSlowQueue makes the queue, and has the service's clock keep the bubble's
// time until the test ends.
func newSlowQueue(t *testing.T, fifo, refuses bool, opts ...func(*sqsfake.Options)) *slowQueue {
	o := sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true}
	for _, opt := range opts {
		opt(&o)
	}
	server := sqsfake.New(o)
	q := &slowQueue{
		api:  &watchedAPI{API: server, refuses: refuses, received: map[string]int{}},
		name: topic(t, "slow"),
		dead: "dead",
	}
	var attrs map[string]string
	if fifo {
		q.dead, attrs = "dead.fifo", map[string]string{"FifoQueue": "true"}
	}
	if _, err := server.CreateQueue(t.Context(), &sqs.CreateQueueInput{QueueName: aws.String(q.dead), Attributes: attrs}); err != nil {
		t.Fatal(err)
	}
	q.harness = openOver(t, q.api, server, func(c *sq.Config) {
		c.FIFO = fifo
		c.AckDeadline = 0 // the default
		c.WaitTime = 0
		c.Clock = bubbleClock{}
		c.DeadLetterQueue, c.MaxReceiveCount = q.dead, 3
	})
	keepTime(t, server)
	return q
}

// keepTime has the service's clock keep the time of the bubble that the test runs
// in, until it ends.
func keepTime(t *testing.T, server *sqsfake.Server) {
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for ctx.Err() == nil {
			time.Sleep(100 * time.Millisecond)
			server.Advance(100 * time.Millisecond)
		}
	}()
	t.Cleanup(func() { cancel(); <-ended })
}

// fill publishes n messages, m000 and so on, with fifty keys. On a FIFO queue
// those are their groups.
func (q *slowQueue) fill(n int) {
	for i := range n {
		q.publish(q.name, &mq.Message{Key: fmt.Appendf(nil, "g%02d", i%50), Body: fmt.Appendf(nil, "m%03d", i)})
	}
}

// bubbleClock is the time of the synctest bubble a test runs in.
type bubbleClock struct{}

func (bubbleClock) Now() time.Time { return time.Now() }

func (bubbleClock) NewTimer(d time.Duration) mq.Timer { return &realTimer{t: time.NewTimer(d)} }

// orderedRunsLoseTheirLeases reports the release of the root module this test
// binary was built with, and whether it is one before v1.2.0, whose ordered
// run holds a lane past the leases of the deliveries on it. CI also builds
// this module with GOWORK=off against the root release its go.mod requires; a
// workspace build uses the root module in the tree, which is (devel).
func orderedRunsLoseTheirLeases(t testing.TB) (string, bool) {
	t.Helper()
	info, ok := debug.ReadBuildInfo()
	if !ok {
		t.Fatal("this test binary carries no build information")
	}
	for _, dep := range info.Deps {
		if dep.Path != "github.com/iqhive/iqmq" {
			continue
		}
		if dep.Replace != nil {
			dep = dep.Replace
		}
		var major, minor, patch int
		if _, err := fmt.Sscanf(dep.Version, "v%d.%d.%d", &major, &minor, &patch); err != nil {
			return dep.Version, false
		}
		return dep.Version, slices.Compare([]int{major, minor, patch}, []int{1, 1, 7}) < 0
	}
	t.Fatal("this test binary's build information does not list the root module")
	return "", false
}

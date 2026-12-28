package snssqs_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	mq "github.com/iqhive/iqmq"
	sns "github.com/iqhive/iqmq/drivers/snssqs"
	"github.com/iqhive/iqmq/drivers/snssqs/internal/snsfake"
	sq "github.com/iqhive/iqmq/drivers/sqs"
	"github.com/iqhive/iqmq/drivers/sqs/sqsfake"
)

// bubbleClock is the time of the synctest bubble a test runs in.
type bubbleClock struct{}

func (bubbleClock) Now() time.Time { return time.Now() }

func (bubbleClock) NewTimer(d time.Duration) mq.Timer { return &realTimer{t: time.NewTimer(d)} }

// slowTopic opens a client over services that keep the time of the test's
// bubble, and returns what opens a consumer of one subscription and what
// publishes to its topic.
func slowTopic(t *testing.T) (consumer func(prefetch int) *mq.ConsumerHandle, publish func(body string)) {
	t.Helper()
	queues := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
	server := snsfake.New(snsfake.Options{Region: "fake-region-1", AccountID: "000000000000", Queues: queues})
	h := openOn(t, server, queues, func(c *sns.Config) { c.AckDeadline, c.Clock = 0, bubbleClock{} })
	name := topic(t, "slow")
	h.provision(name, "s")
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for ctx.Err() == nil {
			time.Sleep(100 * time.Millisecond)
			queues.Advance(100 * time.Millisecond)
		}
	}()
	t.Cleanup(func() { cancel(); <-ended })
	return func(prefetch int) *mq.ConsumerHandle { return h.consumer(name, "s", prefetch) },
		func(body string) { h.publish(name, &mq.Message{Body: []byte(body)}) }
}

// TestASlowRunHandlesEachMessageOnce: a run of one worker held more messages
// than its handlers got through in a visibility timeout, so the windows of the
// later ones closed as they waited, in the run or in the driver of the queue.
// The handler was called for them all the same, the service refused the delete
// and handed them out again, and the run got no further.
func TestASlowRunHandlesEachMessageOnce(t *testing.T) {
	if v, old := moduleBefore(t, "github.com/iqhive/iqmq", "v1.2.0"); old {
		t.Skipf("built with root module %s: a run keeps the leases of what waits from v1.2.0", v)
	}
	if v, old := sqsDriverBefore(t, "v1.2.0"); old {
		t.Skipf("built with drivers/sqs %s: it keeps the windows of what it holds from v1.2.0", v)
	}
	for _, tc := range []struct {
		name  string
		fails int
	}{
		{name: "every message succeeds"},
		{name: "one message in twenty fails once", fails: 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				consumer, publish := slowTopic(t)
				c := consumer(0)
				const messages = 500
				for i := range messages {
					publish(fmt.Sprintf("m%03d", i))
				}
				slowRun(t, c, messages, time.Second, tc.fails)
			})
		})
	}
}

// TestAHungHandlerKeepsNothingFromTheOthersForLong: a handler that hangs loses
// its message after one visibility timeout. What waits behind it, in the run and
// in the driver of the queue, goes to the other consumer soon after.
func TestAHungHandlerKeepsNothingFromTheOthersForLong(t *testing.T) {
	if v, old := moduleBefore(t, "github.com/iqhive/iqmq", "v1.2.0"); old {
		t.Skipf("built with root module %s: a run keeps the leases of what waits from v1.2.0", v)
	}
	if v, old := sqsDriverBefore(t, "v1.2.0"); old {
		t.Skipf("built with drivers/sqs %s: it keeps the windows of what it holds from v1.2.0", v)
	}
	synctest.Test(t, func(t *testing.T) {
		consumer, publish := slowTopic(t)
		hungRun(t, consumer, sq.DefaultAckDeadline, 0, publish)
	})
}

// slowRun has c handle n messages, which are on its queue already, one at a
// time. A handler takes that long, and one call in every fails returns an error,
// if fails is not zero, though none does twice for one message. The run has to
// get through them as fast as its handlers can, with each handled once, and to
// have settled every one.
func slowRun(t *testing.T, c *mq.ConsumerHandle, n int, takes time.Duration, fails int, opts ...mq.RunOption) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	handled, failed := map[string]int{}, map[string]bool{}
	calls := 0
	ran := make(chan error, 1)
	go func() {
		ran <- c.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
			calls++
			time.Sleep(takes)
			body := string(d.Body)
			if fails > 0 && calls%fails == 0 && !failed[body] {
				failed[body] = true
				return errors.New("not yet")
			}
			handled[body]++
			return nil
		}), opts...)
	}()
	ideal := time.Duration(n) * takes
	if fails > 0 {
		ideal += ideal / time.Duration(fails-1)
	}
	time.Sleep(ideal + ideal/50)
	if st := c.Stats(); st.Acked != int64(n) || st.SettleFailures != 0 {
		t.Errorf("%d messages acknowledged after %v and %d settlements refused, want all %d and none",
			st.Acked, ideal+ideal/50, st.SettleFailures, n)
	}
	cancel()
	if err := <-ran; !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled", err)
	}
	again := 0
	for _, times := range handled {
		if times > 1 {
			again++
		}
	}
	if len(handled) != n || again > 0 {
		t.Errorf("%d messages handled and %d of them again, want each of the %d once", len(handled), again, n)
	}
}

// hungRun has the only worker of one consumer hang on the first message there is,
// while another consumer handles what goes on arriving. That one has to get the
// first message after a lease and a half at the most, and what waits behind the
// handler that hangs within three leases. A message that goes there once more
// takes as long again. No more than left messages may still be with that consumer
// in the end, which its client library holds for it until it closes.
func hungRun(t *testing.T, consumer func(prefetch int) *mq.ConsumerHandle, lease time.Duration, left int, publish func(body string)) {
	t.Helper()
	const messages, first = 300, "m000"
	var wg sync.WaitGroup
	defer wg.Wait()
	run := func(c *mq.ConsumerHandle, h mq.HandlerFunc) (stop context.CancelFunc) {
		ctx, cancel := context.WithCancel(t.Context())
		wg.Go(func() {
			if err := c.Run(ctx, h, mq.WithDrainTimeout(time.Second)); !errors.Is(err, context.Canceled) {
				t.Errorf("Run = %v, want context.Canceled", err)
			}
		})
		return cancel
	}
	var mu sync.Mutex
	sent, handled := map[string]time.Time{}, map[string]bool{}
	send := func(i int) {
		body := fmt.Sprintf("m%03d", i)
		mu.Lock()
		sent[body] = time.Now()
		mu.Unlock()
		publish(body)
	}
	hangs := make(chan struct{}, messages)
	stuck := consumer(20)
	stop := run(stuck, func(ctx context.Context, _ *mq.Delivery) error {
		hangs <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	defer stop()
	send(0)
	select {
	case <-hangs:
	case <-time.After(lease):
		t.Fatal("the first message has not reached a handler after a lease")
	}
	// Open any sooner, this one might have had the first message.
	defer run(consumer(0), func(_ context.Context, d *mq.Delivery) error {
		time.Sleep(lease / 300)
		body := string(d.Body)
		mu.Lock()
		defer mu.Unlock()
		handled[body] = true
		took, most := time.Since(sent[body]), 3*lease*time.Duration(d.Attempt-1)+lease/2
		if body == first {
			most -= 2 * lease
		}
		if took > most {
			t.Errorf("%s was handled at attempt %d after %v, want it within %v", body, d.Attempt, took, most)
		}
		return nil
	})()
	for i := 1; i < messages; i++ {
		send(i)
		time.Sleep(lease / 120)
	}
	// wait gives the healthy consumer some leases to have handled n messages.
	wait := func(n, leases int) {
		t.Helper()
		got := 0
		for range 10 * leases {
			mu.Lock()
			got = len(handled)
			mu.Unlock()
			if got >= n {
				return
			}
			time.Sleep(lease / 10)
		}
		t.Errorf("%d messages handled, want %d", got, n)
	}
	wait(messages-left, 10)
	stop()
	if err := stuck.Close(); err != nil {
		t.Errorf("closing the consumer whose handler hangs: %v", err)
	}
	wait(messages, 2)
}

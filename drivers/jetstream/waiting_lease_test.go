package jetstream_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	nq "github.com/iqhive/iqmq/drivers/jetstream"
)

// slowTopic opens a client whose AckWait is that long, and returns what opens a
// consumer of one durable and what publishes to its stream. The server runs in
// real time.
func slowTopic(t *testing.T, ackWait time.Duration) (consumer func(prefetch int) *mq.ConsumerHandle, send func(body string)) {
	t.Helper()
	cl := openClient(t, func(c *nq.Config) { c.AckWait = ackWait })
	topic := newTopic("slow")
	return func(prefetch int) *mq.ConsumerHandle {
			return consumerWith(t, cl, mq.ConsumerConfig{Topic: topic, Subscription: "s", Start: mq.StartEarliest(), Prefetch: prefetch})
		},
		func(body string) { publish(t, cl, topic, &mq.Message{Body: []byte(body)}) }
}

// TestASlowRunHandlesEachMessageOnce: a run of one worker held more messages
// than its handlers got through in AckWait. The server sent the later ones again
// as they waited, the handler was called for the old copies all the same, their
// acknowledgement was refused, and the run got no further. It tells the server
// that what waits is in progress now.
func TestASlowRunHandlesEachMessageOnce(t *testing.T) {
	if v, old := rootModuleBefore(t, "v1.1.7"); old {
		t.Skipf("built with root module %s: a run keeps the leases of what waits from v1.1.7", v)
	}
	for _, tc := range []struct {
		name  string
		fails int
	}{
		{name: "every message succeeds"},
		{name: "one message in twenty fails once", fails: 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// What the run holds at first takes over twice AckWait.
			const messages, ackWait, takes = 160, 2 * time.Second, 40 * time.Millisecond
			consumer, send := slowTopic(t, ackWait)
			c := consumer(0)
			for i := range messages {
				send(fmt.Sprintf("m%03d", i))
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*messages*takes)
			defer cancel()
			handled, failed := map[string]int{}, map[string]bool{}
			calls := 0
			err := c.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
				calls++
				time.Sleep(takes)
				body := string(d.Body)
				if tc.fails > 0 && calls%tc.fails == 0 && !failed[body] {
					failed[body] = true
					return errors.New("not yet")
				}
				if handled[body]++; len(handled) == messages {
					// Whatever the server sends again is here by now.
					time.AfterFunc(takes, cancel)
				}
				return nil
			}))
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Run = %v, want context.Canceled once every message is handled", err)
			}
			again := 0
			for _, times := range handled {
				if times > 1 {
					again++
				}
			}
			if len(handled) != messages || again > 0 {
				t.Errorf("%d messages handled and %d of them again, want each of the %d once", len(handled), again, messages)
			}
			if st := c.Stats(); st.SettleFailures != 0 {
				t.Errorf("%d settlements refused, want none", st.SettleFailures)
			}
		})
	}
}

// TestAHungHandlerKeepsNothingFromTheOthersForLong: a handler that hangs loses
// its message after one AckWait, and the server is not told for much longer that
// what waits behind it is in progress.
func TestAHungHandlerKeepsNothingFromTheOthersForLong(t *testing.T) {
	if v, old := rootModuleBefore(t, "v1.1.7"); old {
		t.Skipf("built with root module %s: a run keeps the leases of what waits from v1.1.7", v)
	}
	t.Parallel()
	const ackWait = 2 * time.Second
	consumer, send := slowTopic(t, ackWait)
	// The durable's MaxAckPending is the Prefetch of the consumer that creates
	// it, and all of its consumers share that. Of twenty, the one that hangs
	// would leave the other nothing.
	if err := consumer(0).Close(); err != nil {
		t.Fatal(err)
	}
	hungRun(t, consumer, ackWait, 0, send)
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

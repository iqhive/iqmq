package jetstream_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	nq "github.com/iqhive/iqmq/drivers/jetstream"
)

// TestOneFailingKeyDoesNotHoldUpTheOthers: an ordered run with a worker for
// every key, and one message that fails for longer than AckWait. The messages
// of its key wait behind it. Their lane used to fill up, and the run's fetch
// loop then stood still with it: the other seven keys waited as well, and what
// the consumer had received for them outlived AckWait where the run could not
// extend it. The server sent all of that again, and keys with nothing wrong
// with them were handled twice and out of order.
func TestOneFailingKeyDoesNotHoldUpTheOthers(t *testing.T) {
	if v, old := rootModuleBefore(t, "v1.2.0"); old {
		t.Skipf("built with root module %s: a waiting lane no longer stops an ordered run's fetch loop from v1.2.0", v)
	}
	t.Parallel()
	const (
		ackWait        = 2 * time.Second
		keys, messages = 8, 240
	)
	cl := openClient(t, func(c *nq.Config) { c.AckWait = ackWait })
	topic := newTopic("failing-key")
	c := consumerWith(t, cl, mq.ConsumerConfig{Topic: topic, Subscription: "billing"})
	want := map[string][]string{}
	for i := range messages {
		key, id := "k"+strconv.Itoa(i%keys), strconv.Itoa(i)
		want[key] = append(want[key], id)
		publish(t, cl, topic, &mq.Message{ID: id, Key: []byte(key), Body: []byte(id)})
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var mu sync.Mutex
	handled := map[string][]string{}
	total, whileItFailed := 0, 0
	start := time.Now()
	err := c.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
		// The run extends leases three quarters of one after they began, and as
		// long again after that. The message goes through between the two: an
		// extension fails when its delivery is settled at that moment.
		id, failing := string(d.Body), time.Since(start) < ackWait*9/8
		if id == "0" && failing {
			return errors.New("not yet")
		}
		mu.Lock()
		defer mu.Unlock()
		handled[string(d.Key)] = append(handled[string(d.Key)], id)
		if failing {
			whileItFailed++
		}
		if total++; total == messages {
			// Whatever the server sends again is on its way by now.
			time.AfterFunc(ackWait/4, cancel)
		}
		return nil
	}), mq.WithOrderingByKey(), mq.WithConcurrency(2*keys), mq.WithMaxAttempts(1000),
		mq.WithRetryBackoff(mq.ConstantBackoff(ackWait/8)))
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Run = %v, want context.Canceled", err)
	}

	mu.Lock()
	defer mu.Unlock()
	for key, ids := range want {
		if got := handled[key]; !slices.Equal(got, ids) {
			t.Errorf("the messages of %s were handled in the order %v, want %v", key, got, ids)
		}
	}
	if healthy := messages - messages/keys; whileItFailed != healthy {
		t.Errorf("%d messages were handled while one of k0 failed, want the %d of the other keys", whileItFailed, healthy)
	}
	if st := c.Stats(); st.SettleFailures != 0 || st.LeaseExtensionFailures != 0 {
		t.Errorf("the run failed to settle %d deliveries and to extend %d, want none", st.SettleFailures, st.LeaseExtensionFailures)
	}
}

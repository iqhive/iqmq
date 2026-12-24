package rabbitmq_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
)

// TestAnOrderedRunKeepsTheOrderOfEveryKeyOnABroker: RabbitMQ gives a delivery
// ConsumerTimeout and cannot extend it, so an ordered run that has a message
// wait gives it back to the queue half-way there, with the later messages of
// its key. The queue puts them back where they were, ahead of what it has not
// sent yet. The run used to give back whatever the lane held, message by
// message. With other keys in between, the queue sent a later message of a key
// again before an earlier one had come back to it.
func TestAnOrderedRunKeepsTheOrderOfEveryKeyOnABroker(t *testing.T) {
	if v, old := rootModuleBefore(t, "v1.1.7"); old {
		t.Skipf("built with root module %s: an ordered run gives the messages of a key back together from v1.1.7", v)
	}
	cfg := brokerConfig(t)
	cfg.ConsumerTimeout = 6 * time.Second
	cl := openBroker(t, cfg)
	t.Cleanup(func() { _ = cl.Close() })
	for _, tc := range []struct {
		name                     string
		prefetch, keys, messages int
		// fails is how often the third message of k0 fails. It is postponed
		// once when it does not fail.
		fails int
	}{
		{name: "one key, postponed", prefetch: 16, keys: 1, messages: 200},
		{name: "four keys, postponed", prefetch: 16, keys: 4, messages: 200},
		{name: "four keys, retried", prefetch: 16, keys: 4, messages: 200, fails: 4},
		{name: "four keys at the default prefetch, postponed", keys: 4, messages: 600},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := strings.NewReplacer(" ", "-", ",", "").Replace(tc.name)
			c, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: topic, Subscription: "s", Prefetch: tc.prefetch})
			if err != nil {
				t.Fatal(err)
			}
			want := map[string][]string{}
			for i := range tc.messages {
				key, id := fmt.Sprintf("k%d", i%tc.keys), fmt.Sprintf("%03d", i)
				want[key] = append(want[key], id)
				if err := cl.Publish(t.Context(), topic, &mq.Message{ID: id, Key: []byte(key), Body: []byte(id)}); err != nil {
					t.Fatal(err)
				}
			}

			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var mu sync.Mutex
			handled := map[string][]string{}
			total, fails, postponed := 0, tc.fails, tc.fails > 0
			err = c.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
				time.Sleep(time.Millisecond)
				mu.Lock()
				defer mu.Unlock()
				key, id := string(d.Key), string(d.Body)
				if id == want["k0"][2] {
					if fails > 0 {
						fails--
						return errors.New("not yet")
					}
					if !postponed {
						postponed = true
						return mq.Postpone(errors.New("the circuit is open"), 5*time.Second)
					}
				}
				handled[key] = append(handled[key], id)
				if total++; total == tc.messages {
					time.AfterFunc(200*time.Millisecond, cancel)
				}
				return nil
			}), mq.WithOrderingByKey(), mq.WithMaxAttempts(1000), mq.WithRetryBackoff(mq.ConstantBackoff(cfg.ConsumerTimeout/4)))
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
			if st := c.Stats(); st.Nacked == 0 || st.SettleFailures != 0 {
				t.Errorf("the run gave back %d messages and failed to settle %d, want some and none", st.Nacked, st.SettleFailures)
			}
		})
	}
}

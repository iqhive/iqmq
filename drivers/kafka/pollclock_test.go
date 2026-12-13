package kafka_test

import (
	"context"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	kq "github.com/iqhive/iqmq/drivers/kafka"
	"github.com/iqhive/iqmq/internal/clock"
)

// pollClock is the internal fake clock as an mq.Clock.
type pollClock struct{ *clock.Fake }

func (c pollClock) NewTimer(d time.Duration) mq.Timer { return c.Fake.NewTimer(d) }

// TestAHeldRedeliveryWakesFetchOnTheConfiguredClock: a nack's delay is due on
// Config.Clock, and a Fetch with nothing else to do waits until it is. The
// poll's bound was a wall-clock deadline at the due time, so with the
// configured clock ahead of the wall clock a redelivery the configured clock
// had made due was not handed out until the Fetch's own context ended.
// kafkago's test of the same name is this test for that driver.
func TestAHeldRedeliveryWakesFetchOnTheConfiguredClock(t *testing.T) {
	fake := clock.NewFake(time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC))
	topic := newTopic("pollclock")
	cl := cluster(t, 1, []string{topic})
	c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.Clock = pollClock{fake} })
	publish(t, c, topic, &mq.Message{Body: []byte("held")})
	src, err := b.OpenSource(t.Context(), mq.SourceConfig{
		Topic: topic, Subscription: "g-pollclock", Prefetch: 16, Start: mq.StartEarliest(),
	})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })
	d := fetchN(t, t.Context(), src, 1)[0]
	if err := src.Settler().Nack(t.Context(), &d, mq.NackOptions{Action: mq.NackActionRequeue, Delay: time.Minute}); err != nil {
		t.Fatalf("Nack: %v", err)
	}

	type result struct {
		n   int
		err error
		at  time.Duration
	}
	done := make(chan result, 1)
	start := time.Now()
	go func() {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		n, err := src.Fetch(ctx, make([]mq.DriverDelivery, 1))
		done <- result{n, err, time.Since(start)}
	}()
	time.Sleep(300 * time.Millisecond)
	fake.Advance(2 * time.Minute)
	r := <-done
	if r.n != 1 || r.at > 3*time.Second {
		t.Fatalf("the held redelivery was not handed out when Config.Clock passed its due time: Fetch = (%d, %v) after %v", r.n, r.err, r.at)
	}
}

// TestABlockingNackKeepsThePartitionsOrder: records held by nacks go out as
// their delays end, and none goes out ahead of an earlier record that is still
// held. The source looked only at the record it had held first, so a record
// nacked with no delay waited out a minute given to a later one.
func TestABlockingNackKeepsThePartitionsOrder(t *testing.T) {
	t.Parallel()
	const min = time.Minute
	type nack struct {
		record int
		delay  time.Duration
	}
	// Each step nacks, moves the clock, and names what a Fetch hands out
	// then: nothing more, until the next step.
	type step struct {
		nacks   []nack
		advance time.Duration
		want    []string
	}
	for _, tc := range []struct {
		name  string
		steps []step
	}{
		{"the later record for a minute, then the earlier with no delay", []step{
			{[]nack{{1, min}, {0, 0}}, 0, []string{"r0"}},
			{nil, min, []string{"r1", "r2"}},
		}},
		{"the earlier record for a minute, then the later with no delay", []step{
			{[]nack{{0, min}, {1, 0}}, 0, nil},
			{nil, min, []string{"r0", "r1", "r2"}},
		}},
		{"the later record with no delay, then the earlier for a minute", []step{
			{[]nack{{1, 0}, {0, min}}, 0, nil},
			{nil, min, []string{"r0", "r1", "r2"}},
		}},
		{"delays that grow with each attempt", []step{
			{[]nack{{0, min}, {1, 2 * min}}, min, []string{"r0"}},
			{[]nack{{0, 4 * min}}, min, nil},
			{nil, 3 * min, []string{"r0", "r1", "r2"}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := clock.NewFake(time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC))
			topic := newTopic("held-order")
			cl := cluster(t, 1, []string{topic})
			c, b := openPair(t, cl, func(cfg *kq.Config) { cfg.Clock = pollClock{fake} })
			for _, body := range []string{"r0", "r1", "r2"} {
				publish(t, c, topic, &mq.Message{Body: []byte(body)})
			}
			src, err := b.OpenSource(t.Context(), mq.SourceConfig{
				Topic: topic, Subscription: "g-held-order", Prefetch: 16, Start: mq.StartEarliest(),
			})
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			t.Cleanup(func() { _ = src.Close() })
			out := map[int]mq.DriverDelivery{}
			fetch := func(want string) {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				dst := make([]mq.DriverDelivery, 1)
				if n, err := src.Fetch(ctx, dst); n != 1 || err != nil {
					t.Fatalf("Fetch = (%d, %v), want %s", n, err, want)
				}
				if got := string(dst[0].Message.Body); got != want {
					t.Fatalf("Fetch handed out %s, want %s", got, want)
				}
				out[int(dst[0].Info.Offset)] = dst[0]
			}
			fetch("r0")
			fetch("r1")
			for i, st := range tc.steps {
				for _, n := range st.nacks {
					d := out[n.record]
					if err := src.Settler().Nack(t.Context(), &d, mq.NackOptions{Action: mq.NackActionRequeue, Delay: n.delay}); err != nil {
						t.Fatalf("Nack: %v", err)
					}
				}
				fake.Advance(st.advance)
				for _, want := range st.want {
					fetch(want)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				dst := make([]mq.DriverDelivery, 1)
				n, _ := src.Fetch(ctx, dst)
				cancel()
				if n != 0 {
					t.Fatalf("step %d: Fetch handed out %s after %v, want nothing yet", i+1, dst[0].Message.Body, st.want)
				}
			}
		})
	}
}

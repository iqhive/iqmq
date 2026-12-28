package sqs_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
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

// This file is a run whose handlers are slow, on the default settings. It holds
// up to its prefetch of messages and the driver one answer more, and the
// visibility windows of what waits run down meanwhile.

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

// longPolls has a request for messages wait for a second while there are none. The fake
// answers after 25ms otherwise, and a run that goes on for hours in its bubble asks
// half a million times.
func longPolls(o *sqsfake.Options) { o.MaxWait = time.Second }

// TestASlowRunHandlesEachMessageOnce: a run of one worker held more messages
// than its handlers got through in a visibility timeout, so the windows of the
// later ones closed as they waited, in the run or in the driver. The handler was
// called for them all the same, the service refused the delete and handed them
// out again, and the run got no further. A redrive policy moved messages to the
// dead-letter queue, some of them before any handler had seen them. The run and
// the driver keep the windows of what waits open now.
func TestASlowRunHandlesEachMessageOnce(t *testing.T) {
	if v, old := orderedRunsLoseTheirLeases(t); old {
		t.Skipf("built with root module %s: a run keeps the leases of what waits from v1.2.0", v)
	}
	for _, tc := range []struct {
		name     string
		fifo     bool
		messages int
		takes    time.Duration
		fails    int
		opts     []mq.RunOption
		// receives is how often a message may be received.
		receives int
	}{
		{name: "a standard queue", messages: 500, takes: time.Second, receives: 1},
		{name: "a FIFO queue", fifo: true, messages: 500, takes: time.Second, receives: 1},
		{name: "one message in twenty fails once", messages: 500, takes: time.Second, fails: 20, receives: 2},
		{name: "handlers that need most of the window", messages: 200, takes: 20 * time.Second, receives: 1},
		// What the driver receives first waits for longer than any delivery did
		// before it, and the driver lets go of it once.
		{
			name: "WithLeaseExtension and handlers of two windows", messages: 200, takes: time.Minute, receives: 2,
			opts: []mq.RunOption{mq.WithLeaseExtension(5 * time.Second)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := newSlowQueue(t, tc.fifo, false, longPolls)
				q.fill(tc.messages)
				slowRun(t, q.consumer(q.name, 0), tc.messages, tc.takes, tc.fails, tc.opts...)
				if dead := q.server.Bodies(q.dead); len(dead) > 0 {
					t.Errorf("%d messages are in the dead-letter queue, want none: %.80q", len(dead), dead)
				}
				if most := q.api.most(); most > tc.receives {
					t.Errorf("a message was received %d times, want no more than %d", most, tc.receives)
				}
			})
		})
	}
}

// TestARunKeepsWhatHadWaitedInTheDriver: this run begins 21s after its consumer was
// opened, and fetches what the driver has by then. That has extended the window of the
// first message meanwhile, and received the others 15s ago. The run let go of those
// after another 15s, although its first handler was still at work and took no more than
// two thirds of a window.
func TestARunKeepsWhatHadWaitedInTheDriver(t *testing.T) {
	if v, old := orderedRunsLoseTheirLeases(t); old {
		t.Skipf("built with root module %s: a run keeps the leases of what waits from v1.2.0", v)
	}
	synctest.Test(t, func(t *testing.T) {
		const messages, takes = 8, 20 * time.Second
		q := newSlowQueue(t, false, false)
		c := q.consumer(q.name, 0)
		q.publish(q.name, &mq.Message{Body: []byte("first")})
		time.Sleep(6 * time.Second)
		q.fill(messages - 1)
		time.Sleep(15 * time.Second)
		slowRun(t, c, messages, takes, 0)
		if most := q.api.most(); most > 1 {
			t.Errorf("a message was received %d times, want once", most)
		}
	})
}

// TestASlowRunOfFewGroupsHandlesEachMessageOnce: a run without an order gives the
// messages of a group to one worker all the same, and on a FIFO queue it fetches
// no more while the next message is for a worker with enough to do. Here that is
// so for minutes at a time, in which its other handlers return and it settles
// their messages. The driver keeps what waits in it for as long as that goes on.
func TestASlowRunOfFewGroupsHandlesEachMessageOnce(t *testing.T) {
	if v, old := orderedRunsLoseTheirLeases(t); old {
		t.Skipf("built with root module %s: a run keeps the leases of what waits from v1.2.0", v)
	}
	synctest.Test(t, func(t *testing.T) {
		const messages, groups, takes = 300, 10, 20 * time.Second
		q := newSlowQueue(t, true, false, longPolls)
		for i := range messages {
			q.publish(q.name, &mq.Message{Key: fmt.Appendf(nil, "g%d", i%groups), Body: fmt.Appendf(nil, "m%d", i)})
		}
		ctx, cancel := context.WithTimeout(t.Context(), messages*takes)
		defer cancel()
		var handled atomic.Int64
		err := q.consumer(q.name, 32).Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			time.Sleep(takes)
			if handled.Add(1) == messages {
				time.AfterFunc(time.Second, cancel)
			}
			return nil
		}), mq.WithConcurrency(16))
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Run = %v after %d messages, want all %d handled", err, handled.Load(), messages)
		}
		if most, dead := q.api.most(), q.server.Bodies(q.dead); most > 1 || len(dead) > 0 {
			t.Errorf("a message was received %d times, and %d are in the dead-letter queue, want once and none", most, len(dead))
		}
	})
}

// TestAFailingMessageDoesNotTakeItsGroupAlong: a requeue on a FIFO queue takes
// back the later messages of the group that wait in the driver, and each of them
// counts one more receive. A run whose lanes had room for all it held left them
// there, because it fetched one message for each that was done, and one that kept
// failing took good ones to the dead-letter queue that no handler had seen. On
// such a queue a run waits for a lane, as it always had, and mostly holds the rest
// of the group by the time that its first message fails.
func TestAFailingMessageDoesNotTakeItsGroupAlong(t *testing.T) {
	const groups, row, tenth, takes = 100, 10, 10, 100 * time.Millisecond
	// Which messages come in one answer with a failing one depends on where that
	// one is.
	for at := range 5 {
		t.Run(fmt.Sprintf("the first of group %d and of every tenth after it", at), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := newSlowQueue(t, true, false)
				q.api.API = &farAPI{API: q.server, trip: 10 * time.Millisecond}
				fails := map[string]bool{}
				for i := range groups * row {
					m := &mq.Message{Key: fmt.Appendf(nil, "g%d", i/row), Body: fmt.Appendf(nil, "m%d", i)}
					fails[string(m.Body)] = i%row == 0 && i/row%tenth == at
					q.publish(q.name, m)
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
				defer cancel()
				go func() {
					for ctx.Err() == nil {
						time.Sleep(time.Second)
						if q.depth(q.name) == 0 {
							cancel()
						}
					}
				}()
				err := q.consumer(q.name, 0).Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
					if fails[string(d.Body)] {
						return errors.New("always")
					}
					time.Sleep(takes)
					return nil
				}), mq.WithConcurrency(8), mq.WithRetryBackoff(mq.ConstantBackoff(0)))
				if !errors.Is(err, context.Canceled) {
					t.Errorf("Run = %v, want it to get through all of the queue", err)
				}
				var bad, good int
				for _, body := range q.server.Bodies(q.dead) {
					if fails[body] {
						bad++
					} else {
						good++
					}
				}
				if bad != groups/tenth || good > 0 {
					t.Errorf("%d messages that always fail and %d others are in the dead-letter queue, want all %d and none", bad, good, groups/tenth)
				}
			})
		})
	}
}

// TestARunThatMayNotExtendGoesOnAsItWas: without the permission to change a
// message's visibility a run cannot keep what waits. It hands each message to a
// handler, however late, as it did before it tried, and does not give any back
// unhandled, which would count a receive towards the redrive policy each time.
func TestARunThatMayNotExtendGoesOnAsItWas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages, takes, runs = 500, 300 * time.Millisecond, 10 * time.Minute
		q := newSlowQueue(t, false, true)
		q.fill(messages)
		c := q.consumer(q.name, 0)
		ctx, cancel := context.WithTimeout(t.Context(), runs)
		defer cancel()
		seen := map[string]bool{}
		err := c.Run(ctx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
			seen[string(d.Body)] = true
			time.Sleep(takes)
			return nil
		}))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Run = %v, want context.DeadlineExceeded", err)
		}
		unseen := 0
		for _, body := range q.server.Bodies(q.dead) {
			if !seen[body] {
				unseen++
			}
		}
		// It was as many before the run and the driver looked at any lease.
		if unseen > 57 {
			t.Errorf("%d messages went to the dead-letter queue before any handler saw them, want no more than 57", unseen)
		}
		if st := c.Stats(); st.Nacked != 0 {
			t.Errorf("%d messages were given back, want none", st.Nacked)
		}
		if health := q.client.Health(); health.State != mq.HealthReady {
			t.Errorf("Health = %+v, want it ready: the queue is consumed", health)
		}
		// Eight times a window by the run and as often by the driver.
		if limit := 16 * int(runs/sq.DefaultAckDeadline); q.api.changed > limit {
			t.Errorf("%d changes of a visibility were asked for in %v, want no more than %d", q.api.changed, runs, limit)
		}
	})
}

// TestAHungHandlerKeepsNothingFromTheOthersForLong: a handler that hangs loses
// its message after one visibility timeout. What waits behind it, in the run and
// in the driver, goes to the other consumer soon after, while messages go on
// arriving.
func TestAHungHandlerKeepsNothingFromTheOthersForLong(t *testing.T) {
	if v, old := orderedRunsLoseTheirLeases(t); old {
		t.Skipf("built with root module %s: a run keeps the leases of what waits from v1.2.0", v)
	}
	synctest.Test(t, func(t *testing.T) {
		q := newSlowQueue(t, false, false)
		consumer := func(prefetch int) *mq.ConsumerHandle { return q.consumer(q.name, prefetch) }
		hungRun(t, consumer, sq.DefaultAckDeadline, 0, func(body string) {
			q.publish(q.name, &mq.Message{Body: []byte(body)})
		})
	})
}

// TestTheDriverHoldsOneAnswer: beyond what the consumer has taken, the driver
// holds the messages of one ReceiveMessage for each poller and asks for no more
// until there is room for all of them. It used to hold as many as the prefetch
// and one answer more, and the other consumers of the queue did not get them. So a
// program that wants one message, and sets MaxMessages and its prefetch to one,
// makes the driver receive two in all. For a consumer that takes many at once see
// TestTheDriverHoldsWhatAConsumerTakesAtOnce.
func TestTheDriverHoldsOneAnswer(t *testing.T) {
	for _, tc := range []struct {
		pollers, perAnswer, prefetch, want int
		fifo                               bool
	}{
		{pollers: 1, perAnswer: 10, prefetch: 128, want: 10},
		{pollers: 1, perAnswer: 10, prefetch: 1, want: 10},
		{pollers: 3, perAnswer: 10, prefetch: 128, want: 30},
		{pollers: 2, perAnswer: 4, prefetch: 128, want: 8},
		{pollers: 1, perAnswer: 3, prefetch: 3, want: 3},
		{pollers: 1, perAnswer: 1, prefetch: 1, want: 1},
		{pollers: 1, perAnswer: 10, prefetch: 4, want: 4, fifo: true},
	} {
		t.Run(fmt.Sprintf("%d pollers of %d and a prefetch of %d, FIFO %v", tc.pollers, tc.perAnswer, tc.prefetch, tc.fifo), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				h := openOn(t, server, func(c *sq.Config) {
					c.FIFO, c.Pollers, c.MaxMessages, c.Clock = tc.fifo, tc.pollers, tc.perAnswer, bubbleClock{}
				})
				name := topic(t, "room")
				for i := range 100 {
					h.publish(name, &mq.Message{Key: fmt.Appendf(nil, "g%d", i), Body: fmt.Appendf(nil, "m%d", i)})
				}
				c := h.consumer(name, tc.prefetch)
				answer := tc.want / tc.pollers
				for taken := range tc.want + 1 {
					if taken > 0 {
						h.receive(c, 1, time.Second)
					}
					// The service answers in the order it was asked, so each
					// poller has what it asked for once nothing moves any more.
					synctest.Wait()
					if got, want := h.invisible(name), tc.want+taken/answer*answer; got != want {
						t.Errorf("%d messages received with %d taken, want %d: an answer needs room for all of it", got, taken, want)
					}
				}
			})
		})
	}
}

// takesAtOnce is a consumer that asks for several messages at a time, on a queue
// with more of them than it takes.
type takesAtOnce struct {
	*harness
	c     *mq.ConsumerHandle
	name  string
	taken int
}

func newTakesAtOnce(t *testing.T, api sqsapi.API, server *sqsfake.Server, prefetch, messages int) *takesAtOnce {
	h := openOver(t, api, server, func(c *sq.Config) { c.Clock = bubbleClock{} })
	name := topic(t, "many")
	for i := range messages {
		h.publish(name, &mq.Message{Body: fmt.Appendf(nil, "m%d", i)})
	}
	return &takesAtOnce{harness: h, c: h.consumer(name, prefetch), name: name}
}

// take takes up to n messages once the driver has all that it asks for, and
// reports how many there were.
func (a *takesAtOnce) take(n int) int {
	synctest.Wait()
	got, err := a.c.Receive(a.t.Context(), make([]mq.Delivery, n))
	if err != nil {
		a.t.Fatal(err)
	}
	a.taken += got
	return got
}

// waiting is how many messages the driver holds for the consumer.
func (a *takesAtOnce) waiting() int {
	synctest.Wait()
	return a.invisible(a.name) - a.taken
}

// TestTheDriverHoldsWhatAConsumerTakesAtOnce: a consumer that asks for forty
// messages at a time gets forty, once it has taken a few times all there was. It
// got one answer each time, ten messages, for as long as the driver held no
// more. The first forty, its prefetch, are the consumer's as it fills up, and the
// driver finds out again after those. One that goes on to take them one by one
// finds one answer again.
func TestTheDriverHoldsWhatAConsumerTakesAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const prefetch = 40
		server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
		a := newTakesAtOnce(t, server, server, prefetch, 300)
		sizes := make([]int, 6)
		for i := range sizes {
			sizes[i] = a.take(prefetch)
		}
		if want := []int{10, 40, 10, 40, 40, 40}; !slices.Equal(sizes, want) {
			t.Errorf("a consumer that asks for %d messages at a time gets %v, want %v", prefetch, sizes, want)
		}
		for range prefetch + 10 {
			a.take(1)
		}
		if got := a.waiting(); got > 11 {
			t.Errorf("the driver holds %d messages for a consumer that takes one at a time, want an answer and one at the most", got)
		}
	})
}

// shortAPI is a service that answers with fewer messages than it is asked for, as
// SQS may: with no more than most, in as many of its first answers as short says.
type shortAPI struct {
	sqsapi.API
	most  int32
	short atomic.Int64
}

func newShortAPI(api sqsapi.API, most int32, short int64) *shortAPI {
	a := &shortAPI{API: api, most: most}
	a.short.Store(short)
	return a
}

func (a *shortAPI) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, o ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	if a.short.Add(-1) >= 0 {
		ask := *in
		ask.MaxNumberOfMessages = min(ask.MaxNumberOfMessages, a.most)
		in = &ask
	}
	return a.API.ReceiveMessage(ctx, in, o...)
}

// TestShortAnswersDoNotHoldBackAConsumerThatTakesSeveral: a consumer that asks for
// eight messages at a time gets eight, although the service puts no more than one
// or three into an answer. The driver asks again while those wait in it, up to four
// times what the consumer takes. It waited for room for ten, which there was only
// once nothing waited any more, so that each Receive got what one answer had
// brought.
func TestShortAnswersDoNotHoldBackAConsumerThatTakesSeveral(t *testing.T) {
	const asks = 8
	for _, most := range []int32{1, 3, 10} {
		t.Run(fmt.Sprintf("%d to an answer", most), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				a := newTakesAtOnce(t, newShortAPI(server, most, math.MaxInt64), server, 40, 200)
				sizes, waiting := make([]int, 10), make([]int, 10)
				for i := range sizes {
					sizes[i], waiting[i] = a.take(asks), a.waiting()
				}
				if slices.Min(sizes) < asks {
					t.Errorf("a consumer that asks for %d messages at a time gets %v, want %d each time", asks, sizes, asks)
				}
				if slices.Max(waiting) > 4*asks {
					t.Errorf("the driver holds %v messages for it, want no more than %d", waiting, 4*asks)
				}
			})
		})
	}
}

// TestAFullAnswerAfterShortOnesIsLessThanOneTooMany: the driver goes by what the
// last answers brought, and the next one may bring all that it asked for. That
// makes less than one answer more than it means to hold, and in no case more than
// the prefetch and one answer, as it was up to v1.1.6.
func TestAFullAnswerAfterShortOnesIsLessThanOneTooMany(t *testing.T) {
	for _, tc := range []struct {
		prefetch, want int
		short          int64
	}{
		{prefetch: 128, short: 9, want: 19},
		{prefetch: 4, short: 4, want: 14},
		// With five there is no room for a full answer.
		{prefetch: 4, short: 9, want: 5},
	} {
		t.Run(fmt.Sprintf("a prefetch of %d and %d short answers", tc.prefetch, tc.short), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				a := newTakesAtOnce(t, newShortAPI(server, 1, tc.short), server, tc.prefetch, 100)
				if got := a.waiting(); got != tc.want {
					t.Errorf("the driver holds %d messages after up to %d answers of one message, and a full one if it asked again, want %d", got, tc.short, tc.want)
				}
			})
		})
	}
}

// TestTheDriverHoldsNoLessWhereItMayNotExtend: a consumer without
// sqs:ChangeMessageVisibility finds as many at a time in the driver as any other.
// With less there one slow batch made for small ones, those for a longer wait of
// what the run holds, and a batch run lost half of its messages to the
// dead-letter queue.
func TestTheDriverHoldsNoLessWhereItMayNotExtend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const prefetch = 40
		server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
		api := &watchedAPI{API: server, received: map[string]int{}}
		a := newTakesAtOnce(t, api, server, prefetch, 800)
		for range 5 {
			a.take(prefetch)
		}
		if got := a.waiting(); got < prefetch {
			t.Fatalf("the driver holds %d messages for a consumer that takes %d at a time, want as many", got, prefetch)
		}
		permit := func(allowed bool) {
			api.mu.Lock()
			api.refuses = !allowed
			api.mu.Unlock()
			// The driver asks for more time for what waits once half of it has gone.
			time.Sleep(20 * time.Second)
		}
		permit(false)
		a.take(prefetch)
		a.take(prefetch)
		if got := a.waiting(); got < prefetch {
			t.Errorf("the driver holds %d messages while it may not extend them, want as many as the consumer takes at a time, %d", got, prefetch)
		}
		permit(true)
		for range 4 {
			a.take(prefetch)
		}
		if got := a.waiting(); got < prefetch {
			t.Errorf("the driver holds %d messages now that it may extend them again, want as many as the consumer takes at a time, %d", got, prefetch)
		}
	})
}

// TestOneSlowCallDoesNotMakeTheNextOnesSmall: a program without
// sqs:ChangeMessageVisibility takes up to a hundred messages at a time, and needs as
// long for one as for a hundred. Once, it needs two thirds of a window, and the
// service refuses the driver what that asks for meanwhile. While the driver held
// less for such a consumer, each call brought ten messages from then on. A batch
// run could not keep up any more with what it held, and half of its messages went
// to the dead-letter queue.
func TestOneSlowCallDoesNotMakeTheNextOnesSmall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages, takes, slow = 4000, 500 * time.Millisecond, 20 * time.Second
		q := newSlowQueue(t, false, true)
		q.api.API = &farAPI{API: q.server, trip: 10 * time.Millisecond}
		for i := range messages {
			q.publish(q.name, &mq.Message{Body: fmt.Appendf(nil, "m%d", i)})
		}
		c := q.consumer(q.name, 0)
		ds := make([]mq.Delivery, 100)
		calls := 0
		for got := 0; got < messages; {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			n, err := c.Receive(ctx, ds)
			cancel()
			if err != nil {
				t.Fatalf("Receive = %v after %d of %d messages, want all of them", err, got, messages)
			}
			if calls++; calls == 10 {
				time.Sleep(slow - takes)
			}
			time.Sleep(takes)
			for i := range n {
				if err := ds[i].Ack(); err != nil {
					t.Errorf("Ack of %s = %v, want nil", ds[i].Body, err)
				}
			}
			got += n
		}
		if most := messages / len(ds) * 3 / 2; calls > most {
			t.Errorf("the messages came in %d calls, want no more than %d", calls, most)
		}
	})
}

// farAPI is a service at a distance: each request takes a round trip.
type farAPI struct {
	sqsapi.API
	trip time.Duration
}

func (a *farAPI) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, o ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	time.Sleep(a.trip)
	return a.API.ReceiveMessage(ctx, in, o...)
}

func (a *farAPI) DeleteMessage(ctx context.Context, in *sqs.DeleteMessageInput, o ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	time.Sleep(a.trip)
	return a.API.DeleteMessage(ctx, in, o...)
}

func (a *farAPI) DeleteMessageBatch(ctx context.Context, in *sqs.DeleteMessageBatchInput, o ...func(*sqs.Options)) (*sqs.DeleteMessageBatchOutput, error) {
	time.Sleep(a.trip)
	return a.API.DeleteMessageBatch(ctx, in, o...)
}

func (a *farAPI) ChangeMessageVisibility(ctx context.Context, in *sqs.ChangeMessageVisibilityInput, o ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error) {
	time.Sleep(a.trip)
	return a.API.ChangeMessageVisibility(ctx, in, o...)
}

func (a *farAPI) ChangeMessageVisibilityBatch(ctx context.Context, in *sqs.ChangeMessageVisibilityBatchInput, o ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	time.Sleep(a.trip)
	return a.API.ChangeMessageVisibilityBatch(ctx, in, o...)
}

// TestTheDriverDoesNotHoldBackABatchRun: a batch handler takes as long however
// many messages it is given, as a bulk insert does, and a batch is what one fetch
// found in the driver. With too few there the batches fall apart into a message or
// two each, and the run takes that much longer. One poller has to be enough for
// several workers, as it was when the driver held as many as the prefetch.
func TestTheDriverDoesNotHoldBackABatchRun(t *testing.T) {
	const messages, answer, runs = 2000, 10, 5
	for _, tc := range []struct {
		workers int
		takes   time.Duration
	}{{1, 500 * time.Millisecond}, {4, 50 * time.Millisecond}} {
		t.Run(fmt.Sprintf("%d workers and %v a batch", tc.workers, tc.takes), func(t *testing.T) {
			var handled, batches atomic.Int64
			// How the batches fall depends on which goroutine is the first at an
			// instant, so it is the sum of several runs that counts.
			for range runs {
				synctest.Test(t, func(t *testing.T) {
					server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
					h := openOver(t, &farAPI{API: server, trip: 10 * time.Millisecond}, server, func(c *sq.Config) { c.Clock = bubbleClock{} })
					name := topic(t, "batches")
					for i := range messages {
						h.publish(name, &mq.Message{Body: fmt.Appendf(nil, "m%d", i)})
					}
					ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
					defer cancel()
					var n atomic.Int64
					err := h.consumer(name, 0).RunBatch(ctx, mq.BatchHandlerFunc(func(_ context.Context, ds []*mq.Delivery) error {
						time.Sleep(tc.takes)
						batches.Add(1)
						if n.Add(int64(len(ds))) >= messages {
							cancel()
						}
						return nil
					}), mq.WithConcurrency(tc.workers))
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("RunBatch = %v, want context.Canceled", err)
					}
					handled.Add(n.Load())
				})
			}
			if handled.Load() != runs*messages {
				t.Errorf("%d messages were handled, want all %d", handled.Load(), runs*messages)
			}
			const answers = runs * messages / answer
			// The race detector has the scheduler pick goroutines at random. A fetch
			// that waits then often runs before the poller has pushed more than the
			// first messages of an answer, so there are more batches however large the
			// ring is, and their number says nothing.
			if most := int64(answers * 3 / 2); !raceEnabled && batches.Load() > most {
				t.Errorf("there were %d batches, want no more than %d: the service sent the messages in %d answers", batches.Load(), most, answers)
			}
		})
	}
}

// TestTheDriverHoldsOneAnswerForARunThatHasFilledUp is the other side. A run with
// one worker takes all there is until it has its prefetch, and one message at a
// time after that. The driver then holds no more than one answer for it, from the
// first of those on, so that another consumer finds the rest in the queue. When
// the service puts one or three messages into an answer, that is one or three: the
// run finds enough, so the driver does not ask again while any of them waits.
func TestTheDriverHoldsOneAnswerForARunThatHasFilledUp(t *testing.T) {
	for _, tc := range []struct{ answer, prefetch, most int }{
		{answer: 10, prefetch: 100, most: 10},
		{answer: 3, prefetch: 39, most: 3},
		{answer: 1, prefetch: 20, most: 1},
		// The run leaves two of the answer that fills it, and the driver was asking
		// for the next one already.
		{answer: 3, prefetch: 40, most: 5},
	} {
		t.Run(fmt.Sprintf("%d to an answer and a prefetch of %d", tc.answer, tc.prefetch), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const messages, takes = 500, time.Second
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				api := &farAPI{API: newShortAPI(server, int32(tc.answer), math.MaxInt64), trip: 10 * time.Millisecond}
				h := openOver(t, api, server, func(c *sq.Config) { c.Clock = bubbleClock{} })
				name := topic(t, "one")
				for i := range messages {
					h.publish(name, &mq.Message{Body: fmt.Appendf(nil, "m%d", i)})
				}
				c := h.consumer(name, tc.prefetch)
				ctx, cancel := context.WithCancel(t.Context())
				ran := make(chan error, 1)
				go func() {
					ran <- c.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
						time.Sleep(takes)
						return nil
					}))
				}()
				time.Sleep(takes / 2)
				if got := c.Stats().InFlight; got != int64(tc.prefetch) {
					t.Fatalf("the run holds %d messages by now, want its prefetch of %d", got, tc.prefetch)
				}
				for n := range 30 {
					synctest.Wait()
					if got := h.invisible(name) - int(c.Stats().InFlight); got > tc.most || n > 5 && got > tc.answer {
						t.Errorf("the driver holds %d messages after %d were handled, want no more than %d, and one answer (%d) later on", got, n, tc.most, tc.answer)
					}
					time.Sleep(takes)
				}
				cancel()
				if err := <-ran; !errors.Is(err, context.Canceled) {
					t.Errorf("Run = %v, want context.Canceled", err)
				}
			})
		})
	}
}

// gatedPolls is the service, which answers a request for messages when the test
// says so: with what there is for nil, and with the error for any other.
type gatedPolls struct {
	sqsapi.API
	// open is how many requests wait for their answer.
	open   atomic.Int32
	answer chan error
}

func (g *gatedPolls) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, o ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	g.open.Add(1)
	defer g.open.Add(-1)
	select {
	case err := <-g.answer:
		if err != nil {
			return nil, err
		}
		return g.API.ReceiveMessage(ctx, in, o...)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// TestEachPollerAsksOnceThereIsRoom: when a consumer takes all that the driver
// holds, every poller asks for more, and not only the first one to notice. The
// room that a poller claimed goes to the next as its request fails.
func TestEachPollerAsksOnceThereIsRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
		api := &gatedPolls{API: server, answer: make(chan error)}
		h := openOver(t, api, server, func(c *sq.Config) { c.Pollers, c.Clock = 2, bubbleClock{} })
		name := topic(t, "asking")
		for i := range 40 {
			h.publish(name, &mq.Message{Body: fmt.Appendf(nil, "m%d", i)})
		}
		c := h.consumer(name, 20)
		wantAsking := func(want int32, when string) {
			t.Helper()
			synctest.Wait()
			if got := api.open.Load(); got != want {
				t.Errorf("%d pollers ask %s, want %d", got, when, want)
			}
		}
		wantAsking(2, "when the driver holds nothing")
		api.answer <- nil
		api.answer <- nil
		wantAsking(0, "when it holds an answer for each")
		h.receive(c, 20, time.Second)
		wantAsking(2, "once the consumer has taken all of that")
		api.answer <- nil
		wantAsking(1, "when it holds one answer")
		api.answer <- &smithy.GenericAPIError{Code: "InternalError", Message: "try again", Fault: smithy.FaultServer}
		wantAsking(1, "as the request of the other has failed")
	})
}

// TestTheDriverKeepsWhatWaitsForAFetch: the windows of what the driver holds
// stay open for as long as its consumer goes on fetching or settling, however
// slowly, and no longer than a window past that. A delivery says the lease it has
// as it is handed out, and a quick consumer has the service change nothing.
func TestTheDriverKeepsWhatWaitsForAFetch(t *testing.T) {
	const window = 30 * time.Second
	open := func(t *testing.T) (*watchedAPI, *harness, string) {
		server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
		api := &watchedAPI{API: server, received: map[string]int{}}
		h := openOver(t, api, server, func(c *sq.Config) { c.AckDeadline, c.Clock = window, bubbleClock{} })
		keepTime(t, server)
		name := topic(t, "kept")
		for i := range 10 {
			h.publish(name, &mq.Message{Body: fmt.Appendf(nil, "m%d", i)})
		}
		return api, h, name
	}
	t.Run("a slow consumer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			api, h, name := open(t)
			c := h.consumer(name, 1)
			for i := range 10 {
				time.Sleep(window * 9 / 10)
				d := h.receive(c, 1, time.Second)[0]
				info := d.Info()
				if left := time.Until(info.LeaseExpires); info.Attempt != 1 || left < window/3 || left > window {
					t.Errorf("message %d is handed out at receive %d with %v of its lease left, want the first and at least a third of %v",
						i, info.Attempt, left, window)
				}
				if length := info.LeaseExpires.Sub(info.ReceivedAt); length != window {
					t.Errorf("message %d says that its lease is %v long, want %v", i, length, window)
				}
				if err := d.Ack(); err != nil {
					t.Errorf("Ack = %v", err)
				}
			}
			if most := api.most(); most != 1 {
				t.Errorf("a message was received %d times, want once", most)
			}
		})
	})
	t.Run("a slow consumer, with the poller out asking", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			api, h, name := open(t)
			c := h.consumer(name, 40)
			// The queue is empty by the time that the driver has room for another
			// answer beside what waits, and the poller asks and asks.
			for _, n := range []int{3, 3, 3, 1} {
				time.Sleep(window * 9 / 10)
				for _, d := range h.receive(c, n, time.Second) {
					if left := time.Until(d.Info().LeaseExpires); left < window/3 {
						t.Errorf("%s is handed out with %v of its lease left, want at least a third of %v", d.Body, left, window)
					}
					if err := d.Ack(); err != nil {
						t.Errorf("Ack = %v", err)
					}
				}
			}
			if most := api.most(); most != 1 {
				t.Errorf("a message was received %d times, want once", most)
			}
		})
	})
	t.Run("a consumer that is back every two windows", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			api, h, name := open(t)
			c := h.consumer(name, 1)
			for range 10 {
				time.Sleep(2 * window)
				if err := h.receive(c, 1, time.Second)[0].Ack(); err != nil {
					t.Errorf("Ack = %v", err)
				}
			}
			// The driver lets go of what it holds first, not knowing yet how
			// long this consumer takes.
			if most := api.most(); most != 2 {
				t.Errorf("a message was received %d times, want twice", most)
			}
		})
	})
	t.Run("a consumer that has stopped", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, h, name := open(t)
			c := h.consumer(name, 1)
			for _, d := range h.receive(c, 2, time.Second) {
				if err := d.Ack(); err != nil {
					t.Errorf("Ack = %v", err)
				}
			}
			start := time.Now()
			for h.invisible(name) > 0 && time.Since(start) < 10*window {
				time.Sleep(time.Second)
			}
			if held := time.Since(start); held < window || held > 2*window {
				t.Errorf("the driver let go of the messages after %v, want one window to two (%v)", held, window)
			}
			// They have gone to another consumer, and come back.
			if d := h.receive(c, 1, time.Second)[0]; d.Info().Attempt != 2 || d.Ack() != nil {
				t.Errorf("handed out %s at receive %d, want the second one and to be able to settle it", d.Body, d.Info().Attempt)
			}
		})
	})
	// letsGo waits until the driver holds nothing any more, and fails when that
	// takes longer than most.
	letsGo := func(t *testing.T, h *harness, name string, most time.Duration) {
		t.Helper()
		start := time.Now()
		for h.invisible(name) > 0 && time.Since(start) < 50*window {
			time.Sleep(time.Second)
		}
		if held := time.Since(start); held > most {
			t.Errorf("the driver let go of the messages after %v, want it within %v", held, most)
		}
	}
	for _, pause := range []time.Duration{3 * window, 20 * window} {
		t.Run(fmt.Sprintf("a consumer that stood still for %v, some time before it stopped", pause), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, h, name := open(t)
				c := h.consumer(name, 1)
				time.Sleep(pause)
				// It is quick from now on, for more than two windows.
				for i := range 25 {
					h.publish(name, &mq.Message{Body: fmt.Appendf(nil, "n%d", i)})
					if err := h.receive(c, 1, time.Second)[0].Ack(); err != nil {
						t.Errorf("Ack = %v", err)
					}
					time.Sleep(window / 10)
				}
				// It asks for the last time a window and as long as the consumer
				// used to take after that one's last fetch.
				letsGo(t, h, name, 2*window+window/10)
			})
		})
	}
	t.Run("a consumer that stands still for three windows, and again soon after", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			api, h, name := open(t)
			c := h.consumer(name, 1)
			time.Sleep(3 * window)
			// It is quick for a window and a half, and ten messages wait all the time.
			for i := range 15 {
				h.publish(name, &mq.Message{Body: fmt.Appendf(nil, "n%d", i)})
				if err := h.receive(c, 1, time.Second)[0].Ack(); err != nil {
					t.Errorf("Ack = %v", err)
				}
				time.Sleep(window / 10)
			}
			api.mu.Lock()
			before := maps.Clone(api.received)
			api.mu.Unlock()
			time.Sleep(3 * window)
			for range 10 {
				d := h.receive(c, 1, time.Second)[0]
				if err := d.Ack(); err != nil {
					t.Errorf("Ack = %v", err)
				}
				// The first time the driver did not know that this consumer may take so long.
				if want := max(before[string(d.Body)], 1); d.Attempt != want {
					t.Errorf("after the second time %s came at receive %d, want %d", d.Body, d.Attempt, want)
				}
			}
		})
	})
	t.Run("a consumer that settles what it has and fetches nothing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			api, h, name := open(t)
			c := h.consumer(name, 5)
			const takes = 20 * time.Second
			// The other five wait for more than three windows, twice.
			for range 2 {
				taken := h.receive(c, 5, time.Second)
				for i := range 5 {
					h.publish(name, &mq.Message{Body: fmt.Appendf(nil, "%s again", taken[i].Body)})
				}
				for len(taken) > 0 {
					time.Sleep(takes)
					for _, d := range taken {
						if err := d.Extend(takes); err != nil {
							t.Errorf("Extend = %v", err)
						}
					}
					if err := taken[0].Ack(); err != nil {
						t.Errorf("Ack = %v", err)
					}
					taken = taken[1:]
				}
			}
			if most := api.most(); most != 1 {
				t.Errorf("a message was received %d times, want once", most)
			}
			// It has gone without settling for as long as takes, and without a
			// fetch for five times that.
			letsGo(t, h, name, 2*window+takes)
		})
	})
	t.Run("a quick consumer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			api, h, name := open(t)
			c := h.consumer(name, 1)
			for range 10 {
				time.Sleep(window / 25)
				if err := h.receive(c, 1, time.Second)[0].Ack(); err != nil {
					t.Errorf("Ack = %v", err)
				}
			}
			if api.changed != 0 {
				t.Errorf("%d changes of a visibility, want none", api.changed)
			}
		})
	})
}

// distantService is the service, which a request to change windows takes a while to
// reach, and whose answer takes another. It knows when each window closes.
type distantService struct {
	sqsapi.API

	mu            sync.Mutex
	there, answer time.Duration
	last          map[string]string    // the last receipt handle of a message, by its body
	ends          map[string]time.Time // when its window closes, by receipt handle
	// received is how often each message was received, by its body, and released how
	// often a request to make one visible has come, by its receipt handle.
	received, released map[string]int
	// closed is how many windows had closed when a request to change them came.
	closed int
}

func newDistantService(api sqsapi.API, there, answer time.Duration) *distantService {
	return &distantService{
		API: api, there: there, answer: answer, last: map[string]string{}, ends: map[string]time.Time{},
		received: map[string]int{}, released: map[string]int{},
	}
}

// slowDown has requests and answers take that long from now on.
func (a *distantService) slowDown(there, answer time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.there, a.answer = there, answer
}

// closes is when the window of the message closes that was received last with that body.
func (a *distantService) closes(body string) time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ends[a.last[body]]
}

// late is how many windows had closed when a request to change them came.
func (a *distantService) late() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.closed
}

func (a *distantService) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, o ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	out, err := a.API.ReceiveMessage(ctx, in, o...)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, m := range out.Messages {
		body, handle := aws.ToString(m.Body), aws.ToString(m.ReceiptHandle)
		a.last[body] = handle
		a.ends[handle] = time.Now().Add(time.Duration(in.VisibilityTimeout) * time.Second)
		a.received[body]++
	}
	return out, nil
}

func (a *distantService) ChangeMessageVisibilityBatch(ctx context.Context, in *sqs.ChangeMessageVisibilityBatchInput, o ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	a.mu.Lock()
	there, answer := a.there, a.answer
	a.mu.Unlock()
	if err := travel(ctx, there); err != nil {
		return nil, err
	}
	a.mu.Lock()
	for _, e := range in.Entries {
		handle := aws.ToString(e.ReceiptHandle)
		if e.VisibilityTimeout == 0 {
			a.released[handle]++
		}
		if !time.Now().Before(a.ends[handle]) {
			a.closed++
			continue
		}
		a.ends[handle] = time.Now().Add(time.Duration(e.VisibilityTimeout) * time.Second)
	}
	a.mu.Unlock()
	out, err := a.API.ChangeMessageVisibilityBatch(ctx, in, o...)
	if late := travel(ctx, answer); late != nil {
		return nil, late
	}
	return out, err
}

// travel is a request or an answer on its way for that long, unless ctx ends first.
func travel(ctx context.Context, takes time.Duration) error {
	if takes == 0 {
		return ctx.Err()
	}
	select {
	case <-time.After(takes):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestTheDriverExtendsWindowsInTime: the windows of all that waits in the driver
// are extended before they close, however many there are, with ten to a request
// and a service that takes its time to answer. Where that is too long for all of
// them, or the requests take long to get there, no request comes to the service for
// a window that has closed by then: another consumer may have the message, and a
// request with the old receipt can move that one's window. A delivery says no later
// end of its window than the service gave it, which counts from the request and not
// from the answer.
func TestTheDriverExtendsWindowsInTime(t *testing.T) {
	const window, perPoller = 30 * time.Second, 10
	for _, tc := range []struct {
		pollers       int
		there, answer time.Duration
		// all is whether every window can be extended.
		all bool
	}{
		{pollers: 1, answer: 2 * time.Second, all: true},
		{pollers: 5, answer: 10 * time.Millisecond, all: true},
		{pollers: 40, answer: time.Second, all: true},
		{pollers: 10, answer: 7 * time.Second},
		{pollers: 10, there: 5 * time.Second},
	} {
		messages := tc.pollers * perPoller
		t.Run(fmt.Sprintf("%d messages, %v for a request and %v for an answer", messages, tc.there, tc.answer), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				api := newDistantService(server, tc.there, tc.answer)
				h := openOver(t, api, server, func(c *sq.Config) { c.AckDeadline, c.Pollers, c.Clock = window, tc.pollers, bubbleClock{} })
				keepTime(t, server)
				name := topic(t, "late")
				for i := range messages {
					h.publish(name, &mq.Message{Body: fmt.Appendf(nil, "m%d", i)})
				}
				c := h.consumer(name, 1)
				synctest.Wait()
				if got := h.invisible(name); got != messages {
					t.Fatalf("the driver holds %d messages, want all %d", got, messages)
				}
				time.Sleep(window * 3 / 2)
				for range messages {
					d := h.receive(c, 1, time.Minute)[0]
					api.mu.Lock()
					received := api.received[string(d.Body)]
					api.mu.Unlock()
					if says, ends := d.Info().LeaseExpires, api.closes(string(d.Body)); says.After(ends) {
						t.Errorf("%s says that its window closes %v later than it does", d.Body, says.Sub(ends))
					}
					if tc.all && received != 1 {
						t.Errorf("%s was received %d times, want once", d.Body, received)
					}
					// The Ack waits for an extension that is on its way. If that one's
					// window closes before the answer comes, the message is lost.
					if err := d.Ack(); err != nil && (tc.all || !errors.Is(err, mq.ErrLeaseLost)) {
						t.Errorf("Ack of %s = %v", d.Body, err)
					}
				}
				if n := api.late(); n > 0 {
					t.Errorf("a request came for %d windows that had closed, want none", n)
				}
			})
		})
	}
}

// slowChange is the service, which takes a while to change the visibility of the
// first messages it is asked for, and lists what it did in the order it did it.
type slowChange struct {
	sqsapi.API
	takes time.Duration

	mu    sync.Mutex
	first bool
	log   []string
}

func (s *slowChange) ChangeMessageVisibilityBatch(ctx context.Context, in *sqs.ChangeMessageVisibilityBatchInput, o ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	s.mu.Lock()
	slow := !s.first
	s.first = true
	s.mu.Unlock()
	if slow {
		select {
		case <-time.After(s.takes):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	to := make([]int32, len(in.Entries))
	for i, e := range in.Entries {
		to[i] = e.VisibilityTimeout
	}
	slices.Sort(to)
	s.mu.Lock()
	s.log = append(s.log, fmt.Sprintf("%d to %v", len(to), slices.Compact(to)))
	s.mu.Unlock()
	return s.API.ChangeMessageVisibilityBatch(ctx, in, o...)
}

// TestARequeuedGroupGoesBackAfterItsExtension: the driver extends the windows of
// a group that waits in it, and the answer takes its time. The first message of
// the group is requeued meanwhile, and the rest is withdrawn from the driver. A
// release that reached the service before the extension had no effect: the
// message was held for a whole window by nobody, and its group with it. When the
// service does not answer at all, the driver gives up after a quarter of a window, or
// after Config.APITimeout if that is shorter, and the group goes back then.
func TestARequeuedGroupGoesBackAfterItsExtension(t *testing.T) {
	const window = 30 * time.Second
	for _, tc := range []struct {
		name                     string
		takes, apiTimeout, waits time.Duration
		want                     []string
	}{
		// The requeue of m1, the extension of the other two and their release.
		{"the service takes a while", 2 * time.Second, 0, 2 * time.Second, []string{"1 to [0]", "2 to [30]", "2 to [0]"}},
		{"the service does not answer", time.Hour, 0, window / 4, []string{"1 to [0]", "2 to [0]"}},
		{"the service does not answer within APITimeout", time.Hour, window / 6, window / 6, []string{"1 to [0]", "2 to [0]"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
				api := &slowChange{API: server, takes: tc.takes}
				h := openOver(t, api, server, func(c *sq.Config) {
					c.FIFO, c.AckDeadline, c.APITimeout, c.Clock = true, window, tc.apiTimeout, bubbleClock{}
				})
				name := topic(t, "crossing")
				publishGroup(h, name, "m1", "m2", "m3")
				c := h.consumer(name, 3)
				m1 := h.receive(c, 1, time.Second)[0]
				// The driver asks when more than half of the window has gone.
				time.Sleep(window*5/8 + time.Second)
				server.Advance(window*5/8 + time.Second)
				start := time.Now()
				if err := m1.Nack(); err != nil {
					t.Fatalf("Nack = %v", err)
				}
				if took := time.Since(start); took > tc.waits {
					t.Errorf("the requeue took %v, want it to wait for the extension on its way and no longer than %v", took, tc.waits)
				}
				time.Sleep(tc.waits + time.Second)
				api.mu.Lock()
				defer api.mu.Unlock()
				if !slices.Equal(api.log, tc.want) {
					t.Errorf("the service changed the windows of %s seconds, want %s",
						strings.Join(api.log, ", then "), strings.Join(tc.want, ", then "))
				}
			})
		})
	}
}

// TestWhatAReceiveDropsGoesBackAfterItsExtension: the same, but the service refuses the
// Ack of m1, and a Receive comes to the other two.
func TestWhatAReceiveDropsGoesBackAfterItsExtension(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const window, takes = 30 * time.Second, 2 * time.Second
		server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
		api := &slowChange{API: server, takes: takes}
		h := openOver(t, api, server, func(c *sq.Config) { c.FIFO, c.AckDeadline, c.Clock = true, window, bubbleClock{} })
		name := topic(t, "crossing")
		publishGroup(h, name, "m1", "m2", "m3")
		c := h.consumer(name, 3)
		m1 := h.receive(c, 1, time.Second)[0]
		time.Sleep(window*5/8 + time.Second)
		server.Fault(sqsfake.Fault{Op: "DeleteMessageBatch", Bodies: map[string]string{"m1": "ReceiptHandleIsInvalid"}, Count: 1})
		if err := m1.Ack(); !errors.Is(err, mq.ErrLeaseLost) {
			t.Fatalf("Ack = %v, want ErrLeaseLost", err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), takes)
		defer cancel()
		if n, err := c.Receive(ctx, make([]mq.Delivery, 3)); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Receive = %d, %v, want none of the group ahead of m1", n, err)
		}
		api.mu.Lock()
		defer api.mu.Unlock()
		if want := []string{"2 to [30]", "2 to [0]"}; !slices.Equal(api.log, want) {
			t.Errorf("the service changed the windows of %s seconds, want %s", strings.Join(api.log, ", then "), strings.Join(want, ", then "))
		}
	})
}

// TestCloseDoesNotWaitForAnExtension: the driver is extending the windows of what
// waits in it, and the service does not answer. A Close that comes then ends the
// call.
func TestCloseDoesNotWaitForAnExtension(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const window = 30 * time.Second
		server := sqsfake.New(sqsfake.Options{Start: time.Now(), StaleHandleDeletes: true})
		api := &slowChange{API: server, takes: time.Hour}
		h := openOver(t, api, server, func(c *sq.Config) { c.AckDeadline, c.Clock = window, bubbleClock{} })
		name := topic(t, "closing")
		h.publish(name, &mq.Message{Body: []byte("m")})
		c := h.consumer(name, 1)
		time.Sleep(window*5/8 + time.Second)
		api.mu.Lock()
		asked := api.first
		api.mu.Unlock()
		if !asked {
			t.Fatal("the driver has not asked for an extension")
		}
		start := time.Now()
		if err := c.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
		if took := time.Since(start); took > 0 {
			t.Errorf("Close took %v, want it not to wait for the service", took)
		}
	})
}

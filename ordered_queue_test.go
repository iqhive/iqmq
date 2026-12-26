package iqmq_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mq "github.com/iqhive/iqmq"
)

// This file is an ordered run on a broker that knows no keys, as RabbitMQ's
// queues, SQS's standard ones and a JetStream stream do not. It keeps one order
// for everything in its queue, and each settlement has it send the next message,
// whatever that one's key is.

// queueBroker is such a broker, with one queue and one consumer. A message that
// comes back, or whose lease has run out, takes its old place in the queue. The
// driver receives ahead of the run, as far as its prefetch goes, and the leases
// of what it has received run down from then on.
type queueBroker struct {
	mq.Backend
	// lease is how long a message stays with the consumer, and zero for a
	// broker that never takes one back.
	lease time.Duration
	// free, when set, says which messages have no lease all the same.
	free func(body string) bool
	// late is how much longer than the driver says the broker keeps one with it, as
	// a server does that counts from when it got the driver's last word.
	late time.Duration
	// extend is asked before each extension, with the body of the message, and
	// refuses the ones it fails. With none the driver cannot extend a lease.
	extend func(ctx context.Context, body string) error
	// giveBack, when set, is asked before a message goes back. One that it
	// fails stays with the consumer until its lease has run out.
	giveBack func(body string) error
	// drops, when set, says whether the broker gets rid of a message that comes
	// back from its attempt, as a queue with a delivery limit does.
	drops func(body string, attempt uint32) bool
	// limit, when set, is how many times the broker delivers a message at the
	// most. It drops one that comes back from the last, or that is not
	// acknowledged within its lease then.
	limit uint32
	// tells reports that the source says what the limit is (settlement.Dropper).
	tells bool
	// keeps reports that the driver's settler has a Keep as well.
	keeps bool
	// groups reports that the broker sends nothing of a key while a message of it
	// is out, as an SQS FIFO queue does. Several of one key may go out together.
	groups bool
	// ack, when set, is asked before a message is acknowledged. One that it fails
	// stays with the consumer until its lease has run out.
	ack func(body string) error
	// ahead reports that the driver receives as many messages as its prefetch
	// beyond what the run has fetched, as the SQS one does, and not beyond what
	// it has settled.
	ahead bool
	// clock is how far the driver's clock, which its stamps are from, is ahead of
	// the run's.
	clock time.Duration
	// counts, when set, is the attempt the driver reports for a message, where
	// that is not how many times the broker has sent it.
	counts func(m *queued) uint32
	// forgets reports that the broker is done with a message once it has sent
	// it, and that nothing settles one.
	forgets bool
	// withdraws is what the source says of its requeues (settlement.Withdrawer).
	withdraws bool
	// answers, when set, is how many messages a fetch brings at the most.
	answers int

	mu       sync.Mutex
	prefetch int
	queue    []*queued
	// published counts the messages ever published, and tag the deliveries.
	published uint32
	tag       uint64
	// received is what the driver has and the run has not fetched yet, and
	// arrived wakes a fetch waiting for one.
	received []mq.DriverDelivery
	arrived  chan struct{}
	// back is the body of every message given back, lapsed that of every one
	// whose lease ran out and dropped that of every one past the limit, each
	// with when it was.
	back, lapsed, dropped []queueEvent
	// extended and kept count the calls of Extend and of Keep.
	extended, kept int
	// wrong is what the run must not do to this broker.
	wrong []string
}

type queueEvent struct {
	body string
	at   time.Time
}

// queued is a message in the queue, until it is acknowledged.
type queued struct {
	key, id, body string
	// nth is which message of all that were published it is, from 0, and
	// attempts how many times it has been sent.
	nth, attempts uint32
	// tag names the delivery the message is out with, or is zero. That one went
	// out at since, its lease runs out at ends, and extending counts its
	// extensions in flight.
	tag         uint64
	since, ends time.Time
	extending   int
	// free reports that it has no lease (queueBroker.free).
	free bool
}

// newQueueRig opens a client over b, in a bubble. Every test of b checks at its
// end that the run did nothing wrong.
func newQueueRig(t *testing.T, b *queueBroker) *leaseRig {
	b.arrived = make(chan struct{}, 1)
	return &leaseRig{t: t, cl: mq.NewClient(b), start: time.Now()}
}

func (b *queueBroker) Info() mq.DriverInfo {
	return mq.DriverInfo{Name: "queue", DriverVersion: "v0"}
}

func (b *queueBroker) Capabilities() mq.Capabilities {
	var caps mq.Capabilities
	features := []mq.Feature{mq.FeatureAtLeastOnce, mq.FeatureExplicitAck, mq.FeatureNack}
	if b.extend != nil {
		features = append(features, mq.FeatureExtendLease)
	}
	for _, f := range features {
		if err := caps.Set(f, mq.Support{Level: mq.Native, Scope: mq.ScopeTopic}); err != nil {
			panic(err)
		}
	}
	return caps
}

func (b *queueBroker) OpenSink(context.Context, mq.SinkConfig) (mq.Sink, error) {
	return queueSink{b}, nil
}

func (b *queueBroker) OpenSource(_ context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.prefetch = cfg.Prefetch
	b.send()
	return queueSource{b}, nil
}

func (b *queueBroker) Close() error { return nil }

type queueSink struct{ b *queueBroker }

func (s queueSink) Publish(_ context.Context, m *mq.Message, _ *mq.PublishOptions) error {
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	s.b.queue = append(s.b.queue, &queued{key: string(m.Key), id: m.ID, body: string(m.Body), nth: s.b.published})
	s.b.published++
	s.b.send()
	return nil
}

func (s queueSink) Close() error { return nil }

// send has the consumer sent what it has room for, in the queue's order. The
// caller holds mu, as it does for the methods below.
func (b *queueBroker) send() {
	now := time.Now()
	b.queue = slices.DeleteFunc(b.queue, func(m *queued) bool {
		over := b.limit > 0 && m.tag == 0 && m.attempts >= b.limit
		if over {
			b.dropped = append(b.dropped, queueEvent{m.body, now})
		}
		return over
	})
	out, held := 0, map[string]bool{}
	for _, m := range b.queue {
		if m.tag != 0 {
			out++
			held[m.key] = b.groups
		}
	}
	if b.ahead {
		out = len(b.received)
	}
	for _, m := range b.queue {
		if out >= b.prefetch {
			break
		}
		if m.tag != 0 || held[m.key] {
			continue
		}
		out++
		b.tag++
		m.tag, m.since = b.tag, now
		m.attempts++
		info := mq.DeliveryInfo{
			Topic: "orders", Subscription: "billing",
			ReceivedAt: now.Add(b.clock), Attempt: m.attempts, Redelivered: m.attempts > 1,
		}
		if b.counts != nil {
			info.Attempt = b.counts(m)
		}
		if m.free = b.free != nil && b.free(m.body); b.lease > 0 && !m.free {
			info.LeaseExpires = info.ReceivedAt.Add(b.lease)
			b.runsOut(m, now.Add(b.lease+b.late))
		}
		b.received = append(b.received, mq.DriverDelivery{
			Message: &mq.Message{ID: m.id, Key: []byte(m.key), Body: []byte(m.body)},
			Info:    info, Token: m.tag, Gen: 1,
		})
	}
	if b.forgets {
		b.queue = slices.DeleteFunc(b.queue, func(m *queued) bool { return m.tag != 0 })
	}
	if len(b.received) > 0 {
		select {
		case b.arrived <- struct{}{}:
		default:
		}
	}
}

// runsOut has the lease of m run out at ends, unless it is moved or settled
// before.
func (b *queueBroker) runsOut(m *queued, ends time.Time) {
	m.ends = ends
	time.AfterFunc(time.Until(ends), func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.takeBack()
	})
}

// takeBack takes back the messages whose leases have run out, and sends them
// again.
func (b *queueBroker) takeBack() {
	now, some := time.Now(), false
	for _, m := range b.queue {
		if m.tag != 0 && b.lease > 0 && !m.free && !now.Before(m.ends) {
			m.tag, some = 0, true
			b.lapsed = append(b.lapsed, queueEvent{m.body, now})
		}
	}
	if some {
		b.send()
	}
}

// with is the message that d delivered, and an error once its lease has run
// out.
func (b *queueBroker) with(d *mq.DriverDelivery, what string) (*queued, error) {
	b.takeBack()
	for _, m := range b.queue {
		if m.tag == d.Token {
			if m.extending > 0 {
				b.wrong = append(b.wrong, fmt.Sprintf("%s %s with an extension of it on its way", what, m.body))
			}
			return m, nil
		}
	}
	b.wrong = append(b.wrong, fmt.Sprintf("%s %s after its lease", what, d.Message.Body))
	return nil, mq.ErrLeaseLost
}

type queueSource struct{ b *queueBroker }

func (s queueSource) Fetch(ctx context.Context, dst []mq.DriverDelivery) (int, error) {
	for {
		s.b.mu.Lock()
		if s.b.answers > 0 {
			dst = dst[:min(len(dst), s.b.answers)]
		}
		n := copy(dst, s.b.received)
		s.b.received = slices.Delete(s.b.received, 0, n)
		if s.b.ahead {
			s.b.send()
		}
		s.b.mu.Unlock()
		if n > 0 {
			return n, nil
		}
		select {
		case <-s.b.arrived:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func (s queueSource) Close() error { return nil }

func (s queueSource) RequeueWithdraws() bool { return s.b.withdraws }

func (s queueSource) DropsAfter() int {
	if !s.b.tells {
		return 0
	}
	return int(s.b.limit)
}

func (s queueSource) Settler() mq.Settler {
	switch extending := (extendingQueueSettler{queueSettler(s)}); {
	case s.b.forgets:
		return nil
	case s.b.extend == nil:
		return extending.queueSettler
	case s.b.keeps:
		return keepingQueueSettler{extending}
	default:
		return extending
	}
}

type queueSettler struct{ b *queueBroker }

func (s queueSettler) Ack(_ context.Context, d *mq.DriverDelivery) error {
	if s.b.ack != nil {
		if err := s.b.ack(string(d.Message.Body)); err != nil {
			return err
		}
	}
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	m, err := s.b.with(d, "acknowledged")
	if err != nil {
		return err
	}
	s.b.settled(m, true)
	return nil
}

func (s queueSettler) Nack(_ context.Context, d *mq.DriverDelivery, _ mq.NackOptions) error {
	if s.b.giveBack != nil {
		if err := s.b.giveBack(string(d.Message.Body)); err != nil {
			return err
		}
	}
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	m, err := s.b.with(d, "gave back")
	if err != nil {
		return err
	}
	s.b.back = append(s.b.back, queueEvent{m.body, time.Now()})
	s.b.settled(m, s.b.drops != nil && s.b.drops(m.body, m.attempts))
	return nil
}

// settled ends the delivery m is out with, and with gone the message as well.
func (b *queueBroker) settled(m *queued, gone bool) {
	m.tag = 0
	if gone {
		b.queue = slices.DeleteFunc(b.queue, func(q *queued) bool { return q == m })
	}
	b.send()
}

type extendingQueueSettler struct{ queueSettler }

func (s extendingQueueSettler) Extend(ctx context.Context, d *mq.DriverDelivery, by time.Duration) error {
	return s.move(ctx, d, by, &s.b.extended)
}

type keepingQueueSettler struct{ extendingQueueSettler }

func (s keepingQueueSettler) Keep(ctx context.Context, d *mq.DriverDelivery, by time.Duration) error {
	return s.move(ctx, d, by, &s.b.kept)
}

func (s extendingQueueSettler) move(ctx context.Context, d *mq.DriverDelivery, by time.Duration, calls *int) error {
	s.b.mu.Lock()
	*calls++
	m, err := s.b.with(d, "extended")
	if err != nil {
		s.b.mu.Unlock()
		return err
	}
	m.extending++
	s.b.mu.Unlock()
	err = s.b.extend(ctx, m.body)
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	m.extending--
	if err == nil && m.tag == d.Token {
		s.b.runsOut(m, time.Now().Add(by+s.b.late))
	}
	return err
}

// gaveBack is what the run gave back so far, in the order it did.
func (b *queueBroker) gaveBack() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bodies(b.back)
}

// sent is how many messages the broker has handed out so far.
func (b *queueBroker) sent() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return int(b.tag)
}

// ranOut is the messages whose leases have run out so far.
func (b *queueBroker) ranOut() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bodies(b.lapsed)
}

func bodies(events []queueEvent) []string {
	s := make([]string, 0, len(events))
	for _, e := range events {
		s = append(s, e.body)
	}
	return s
}

// check reports what the run did to the broker that it must not do: a
// settlement or an extension after the lease, or one that crossed an extension.
//
// A run may still extend a lease as the message is acknowledged, which does no
// harm. It counts here all the same, so no test may acknowledge a message at
// the moment its next extension is due.
func (b *queueBroker) check(t *testing.T) {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	if n := len(b.wrong); n > 0 {
		t.Errorf("%d operations the broker refuses: %q", n, b.wrong[:min(n, 5)])
	}
}

// interleaved is n messages with keys keys, one key after another, as "key/n"
// for leaseRig.publish: k0/k0-00, k1/k1-01, k2/k2-02 and so on.
func interleaved(keys, n int) []string {
	messages := make([]string, n)
	for i := range messages {
		messages[i] = fmt.Sprintf("k%d/k%[1]d-%02d", i%keys, i)
	}
	return messages
}

// wantEachOnceInOrder checks that each of the messages was handled once, and
// after the earlier ones of its key.
func (r *leaseRig) wantEachOnceInOrder(messages []string) {
	r.t.Helper()
	want, got := map[string][]string{}, map[string][]string{}
	for _, m := range messages {
		key, body, _ := strings.Cut(m, "/")
		want[key] = append(want[key], body)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, h := range r.handled {
		_, body, _ := strings.Cut(h, " ")
		key, _, _ := strings.Cut(body, "-")
		got[key] = append(got[key], body)
	}
	for _, key := range slices.Sorted(maps.Keys(want)) {
		if !slices.Equal(got[key], want[key]) {
			r.t.Errorf("the messages of %s were handled as %q, want %q", key, got[key], want[key])
		}
	}
	if r.t.Failed() && len(r.log) < 200 {
		r.t.Log(strings.Join(r.log, "\n"))
	}
}

// unlucky is the message of the tests below that has to wait.
const unlucky = "k0-08"

// extendsEvery is a broker that extends every lease it is asked to.
func extendsEvery(context.Context, string) error { return nil }

var errNoLonger = errors.New("no longer")

// refuses is one that extends every lease but that of the message body.
func refuses(body string) func(context.Context, string) error {
	return func(_ context.Context, b string) error {
		if b == body {
			return errNoLonger
		}
		return nil
	}
}

// refusesOnce is one that answers the first extension of the message body with
// err.
func refusesOnce(body string, err error) func(context.Context, string) error {
	refused := false
	return func(_ context.Context, b string) error {
		if b == body && !refused {
			refused = true
			return err
		}
		return nil
	}
}

// postponesOnce is a middleware that postpones the unlucky message for d the
// first time it comes.
func postponesOnce(d time.Duration) mq.RunOption {
	once := true
	return mq.WithMiddleware(func(next mq.Handler) mq.Handler {
		return mq.HandlerFunc(func(ctx context.Context, dl *mq.Delivery) error {
			if string(dl.Body) == unlucky && once {
				once = false
				return mq.Postpone(errors.New("the circuit is open"), d)
			}
			return next.Handle(ctx, dl)
		})
	})
}

// TestALaneGivenBackKeepsTheOrderOfEveryKeyOnIt: several keys share a lane, and
// a message of one of them waits for so long that the lane has to go back. The
// later messages of its key used to go back as the worker came to each, with
// messages of the other keys handled in between. Each of those acknowledgements
// had the broker send one more message, and one of the key that had not gone
// out before then got ahead of the ones still on the lane.
func TestALaneGivenBackKeepsTheOrderOfEveryKeyOnIt(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		refused, retried, manual, noIDs bool
	}{
		{name: "postponed"},
		{name: "postponed, the messages have no IDs", noIDs: true},
		{name: "postponed, under SettlementManual", manual: true},
		{name: "postponed, its extension is refused", refused: true},
		{name: "retried", retried: true},
		{name: "retried, its extension is refused", refused: true, retried: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease}
				if tc.refused {
					b.extend = refuses(unlucky)
				}
				r := newQueueRig(t, b)
				defer r.close()
				r.noIDs = tc.noIDs
				messages := interleaved(4, 60)
				r.publish(messages...)
				opts := []mq.RunOption{
					mq.WithOrderingByKey(), mq.WithMaxAttempts(20),
					mq.WithRetryBackoff(mq.ConstantBackoff(heldLease / 4)),
				}
				h := mq.HandlerFunc(atOnce)
				if tc.retried {
					h = failsFirst(4, unlucky)
				} else {
					opts = append(opts, postponesOnce(heldLease*9/10))
				}
				if tc.manual {
					opts = append(opts, mq.WithSettlement(mq.SettlementManual))
				}
				a := r.consumer("A", 16)
				a.run(func(ctx context.Context, d *mq.Delivery) error {
					time.Sleep(time.Millisecond)
					err := h(ctx, d)
					if d.HandlerSettles() && err == nil {
						return d.Ack()
					}
					return err
				}, opts...)
				time.Sleep(4 * heldLease)
				a.end()
				if back := b.gaveBack(); len(back) < 2 || back[0] != unlucky || slices.ContainsFunc(back, notOf("k0")) {
					t.Errorf("given back %q, want %s and the later messages of its key", back, unlucky)
				}
				r.wantEachOnceInOrder(messages)
				b.check(t)
			})
		})
	}
}

// TestMessagesThatAreAlikeKeepTheirOrder: a publisher that sets no IDs may send
// the states of a device, and two of them may be alike in all that a lane tells
// its messages apart by. Once the lane had given both back, the second had the
// place of the first, and the device ended in a state that was not its last. The
// broker's count tells them apart. A driver that says 1 every time does not, and
// must do no harm either.
func TestMessagesThatAreAlikeKeepTheirOrder(t *testing.T) {
	for name, counts := range map[string]func(*queued) uint32{
		"the broker counts":            nil,
		"the driver says 1 every time": func(*queued) uint32 { return 1 },
	} {
		for _, states := range []string{
			"on off on off", "on dim on off", "on dim off dim on", "on on off on", "on dim off dim on dim off",
		} {
			t.Run(name+"/"+states, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := &queueBroker{lease: heldLease, counts: counts}
					r := newQueueRig(t, b)
					defer r.close()
					r.noIDs = true
					var want []string
					for _, state := range strings.Fields(states) {
						r.publish("device/" + state)
						want = append(want, "A "+state)
					}
					a := r.consumer("A", 8)
					first := true
					a.run(func(context.Context, *mq.Delivery) error {
						if first {
							first = false
							return mq.RetryAfter(errors.New("not yet"), heldLease)
						}
						return nil
					}, mq.WithOrderingByKey())
					time.Sleep(3 * heldLease)
					a.end()
					if back := b.gaveBack(); len(back) != len(want) {
						t.Errorf("given back %q, want all %d of the lane once", back, len(want))
					}
					r.wantHandled(want...)
					b.check(t)
				})
			})
		}
	}
}

// TestMessagesThatAreAlikeDoNotTurnOneAnotherAwayWithoutEnd: a driver may report
// counts that never change and still differ between messages, as RabbitMQ's does
// for those of a classic queue that went back with a delay once. Taken for the
// broker's own count, they had a lane turn messages that are alike away again
// and again, each of them for the others, and handle none.
func TestMessagesThatAreAlikeDoNotTurnOneAnotherAwayWithoutEnd(t *testing.T) {
	for _, tc := range []struct {
		name     string
		messages []string
		counts   []uint32
	}{
		{"two of them", []string{"k/on", "k/dim", "k/on", "k/off"}, []uint32{2, 1, 3, 1}},
		{
			"three of them, once a message of another key has come again with a higher count",
			[]string{"other/x1", "k/on", "k/dim", "k/on", "k/on", "k/off"},
			[]uint32{0, 2, 1, 2, 3, 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{
					lease: heldLease,
					counts: func(m *queued) uint32 {
						if n := tc.counts[m.nth]; n > 0 {
							return n
						}
						return m.attempts
					},
					giveBack: func(string) error { time.Sleep(time.Millisecond); return nil },
				}
				r := newQueueRig(t, b)
				defer r.close()
				r.noIDs = true
				r.publish(tc.messages...)
				a := r.consumer("A", 8)
				failed := map[string]bool{}
				a.run(func(_ context.Context, d *mq.Delivery) error {
					if key := string(d.Key); !failed[key] {
						failed[key] = true
						return mq.RetryAfter(errors.New("not yet"), heldLease)
					}
					return nil
				}, mq.WithOrderingByKey())
				time.Sleep(3 * heldLease)
				a.end()
				if n := r.count(); n != len(tc.messages) {
					t.Errorf("%d messages were handled, want all %d once", n, len(tc.messages))
				}
				if n := len(b.gaveBack()); n > 100 {
					t.Errorf("%d messages were given back", n)
				}
				b.check(t)
			})
		})
	}
}

// TestAMessageSentAgainBeforeItWentBackKeepsItsPlace: a handler takes longer than
// a lease that cannot be extended, and fails. The broker has sent the message
// again by then, behind later ones of its key whose leases are still good. The
// lane gives them all back, and has to know that delivery for the message that
// went back first, also where the count that comes with it does not say so.
func TestAMessageSentAgainBeforeItWentBackKeepsItsPlace(t *testing.T) {
	for name, counts := range map[string]func(*queued) uint32{
		"the broker counts":            nil,
		"the broker does not count":    func(*queued) uint32 { return 0 },
		"the driver says 1 every time": func(*queued) uint32 { return 1 },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{
					lease: heldLease, counts: counts,
					giveBack: func(string) error { time.Sleep(time.Millisecond); return nil },
				}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k/m0")
				a := r.consumer("A", 8)
				late := true
				a.run(func(context.Context, *mq.Delivery) error {
					if late {
						late = false
						time.Sleep(heldLease * 11 / 10)
						return errors.New("too late")
					}
					return nil
				}, mq.WithOrderingByKey())
				time.Sleep(heldLease / 2)
				r.publish("k/m1", "k/m2", "k/m3")
				time.Sleep(4 * heldLease)
				a.end()
				r.wantHandled("A m0", "A m1", "A m2", "A m3")
			})
		})
	}
}

// notOf reports whether a message has another key than key.
func notOf(key string) func(string) bool {
	return func(body string) bool { return !strings.HasPrefix(body, key+"-") }
}

// TestOneFailingKeyDoesNotHoldUpTheOthers: a lane used to hold no more than its
// share of the run's messages. Once the lane of a failing key was full, the
// fetch loop waited for room in it, and every other key waited with the loop.
// What the driver had received meanwhile lost its leases, because the run could
// neither extend them nor give them back, and came again out of its order.
func TestOneFailingKeyDoesNotHoldUpTheOthers(t *testing.T) {
	for _, tc := range []struct {
		name   string
		lease  time.Duration
		extend func(context.Context, string) error
	}{
		{"the driver extends a lease", heldLease, extendsEvery},
		{"the driver cannot extend a lease", heldLease, nil},
		{"the driver grants no lease", 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: tc.lease, extend: tc.extend}
				r := newQueueRig(t, b)
				defer r.close()
				messages := interleaved(8, 240)
				r.publish(messages...)
				down := r.start.Add(heldLease * 5 / 2)
				a := r.consumer("A", 0)
				a.run(func(_ context.Context, d *mq.Delivery) error {
					if string(d.Body) == "k0-00" && time.Now().Before(down) {
						return errors.New("not yet")
					}
					return nil
				}, mq.WithOrderingByKey(), mq.WithConcurrency(16), mq.WithMaxAttempts(1000),
					mq.WithRetryBackoff(mq.ConstantBackoff(heldLease/4)))
				time.Sleep(time.Millisecond)
				if n := r.count(); n != 210 {
					t.Errorf("%d messages were handled while one key failed, want the 210 of the other seven", n)
				}
				time.Sleep(4 * heldLease)
				a.end()
				r.wantEachOnceInOrder(messages)
				b.check(t)
				if ran := b.ranOut(); len(ran) > 0 {
					t.Errorf("the leases of %q ran out", ran)
				}
				if back := b.gaveBack(); tc.extend != nil && len(back) > 0 {
					t.Errorf("given back %q, want nothing: every lease was extended", back)
				}
			})
		})
	}
}

// TestALaneGivesBackWhatTheFetchLoopHolds: a run with more workers and messages
// than its lanes have room for between them still has its fetch loop wait for a
// full lane, with the rest of a fetch in its hands. Those messages go back with
// the lane, in their order. A run that is stopped while they do leaves them to
// the lane's worker, too, and its fetch loop does not give them back itself.
func TestALaneGivesBackWhatTheFetchLoopHolds(t *testing.T) {
	messages := make([]string, mq.MaxPrefetch)
	want := make([]string, mq.MaxPrefetch)
	for i := range messages {
		want[i] = fmt.Sprintf("k-%04d", i)
		messages[i] = "k/" + want[i]
	}
	// The lane goes back once half of the lease has passed.
	for name, stop := range map[string]time.Duration{
		"the run goes on": heldLease, "the run is stopped meanwhile": heldLease * 6 / 10,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, giveBack: func(string) error {
					time.Sleep(time.Millisecond)
					return nil
				}}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish(messages...)
				a := r.consumer("A", mq.MaxPrefetch)
				h := failsFirst(1, want[0])
				for _, d := range []time.Duration{stop, heldLease} {
					a.run(h, mq.WithOrderingByKey(), mq.WithConcurrency(mq.MaxConcurrency),
						mq.WithRetryBackoff(mq.ConstantBackoff(heldLease)))
					time.Sleep(d)
					a.end()
				}
				if back := b.gaveBack(); !slices.Equal(back, want) {
					t.Errorf("%d messages given back, in order: %v; want all %d of the key in their order", len(back), slices.IsSorted(back), len(want))
				}
				r.wantEachOnceInOrder(messages)
				b.check(t)
			})
		})
	}
}

// TestALaneGivenBackLeavesTheRunItsSlots: the messages that went back with the
// one at the head are still queued on their lane, and another key may hold the
// lane before the worker comes to them. The run has room meanwhile for all that
// the broker sends in their place. With their slots taken, what did not fit
// stayed in the driver and lost its leases there.
func TestALaneGivenBackLeavesTheRunItsSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{lease: heldLease, extend: refusesOnce("k0-00", errNoLonger)}
		r := newQueueRig(t, b)
		defer r.close()
		messages := []string{"k0/k0-00", "k1/k1-01"}
		for i := 2; i < 8; i++ {
			messages = append(messages, fmt.Sprintf("k0/k0-%02d", i))
		}
		r.publish(messages...)
		down := map[string]time.Time{"k0-00": r.start.Add(heldLease), "k1-01": r.start.Add(5 * heldLease)}
		a := r.consumer("A", 8)
		a.run(func(_ context.Context, d *mq.Delivery) error {
			if time.Now().Before(down[string(d.Body)]) {
				return errors.New("not yet")
			}
			return nil
		}, mq.WithOrderingByKey(), mq.WithMaxAttempts(1000), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease/4)))
		time.Sleep(6 * heldLease)
		a.end()
		if ran := b.ranOut(); len(ran) > 0 {
			t.Errorf("the leases of %q ran out", ran)
		}
		if back := b.gaveBack(); len(back) != 7 {
			t.Errorf("given back %q, want the seven messages of k0 once each", back)
		}
		r.wantEachOnceInOrder(messages)
		b.check(t)
	})
}

// TestALaneKeepsTheLeasesOfWhatItIsGivingBack: each message of a lane goes back
// with a call of its own to the broker, and the last ones wait for all of those
// before them.
func TestALaneKeepsTheLeasesOfWhatItIsGivingBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{
			lease: heldLease, extend: refusesOnce("m1", errNoLonger),
			giveBack: func(string) error { time.Sleep(heldLease / 10); return nil },
		}
		r := newQueueRig(t, b)
		defer r.close()
		a := r.consumer("A", 8)
		a.run(func(context.Context, *mq.Delivery) error {
			if time.Since(r.start) < heldLease {
				return errors.New("not yet")
			}
			return nil
		}, mq.WithOrderingByKey(), mq.WithMaxAttempts(1000), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease/5)))
		r.publish("k/m1")
		// Long enough after m1 for no extension of theirs to be due when the
		// lane goes back.
		time.Sleep(heldLease * 3 / 10)
		r.publish("k/m2", "k/m3", "k/m4", "k/m5", "k/m6")
		time.Sleep(4 * heldLease)
		a.end()
		if ran, back := b.ranOut(), b.gaveBack(); len(ran) > 0 || !slices.Equal(back, []string{"m1", "m2", "m3", "m4", "m5", "m6"}) {
			t.Errorf("the leases of %q ran out and %q went back, want none run out and each message back once", ran, back)
		}
		r.wantHandled("A m1", "A m2", "A m3", "A m4", "A m5", "A m6")
		b.check(t)
	})
}

// TestALaneIsNotGivenBackForAnotherLanesLease: giving a message back uses one
// of its attempts. A lease on another lane that the driver refuses to extend is
// no reason for that.
func TestALaneIsNotGivenBackForAnotherLanesLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{lease: heldLease, extend: refuses("k0-00")}
		r := newQueueRig(t, b)
		defer r.close()
		messages := interleaved(2, 2)
		r.publish(messages...)
		fails := failsFirst(3, "k1-01")
		a := r.consumer("A", 8)
		a.run(func(ctx context.Context, d *mq.Delivery) error {
			if string(d.Body) == "k0-00" {
				time.Sleep(heldLease * 95 / 100)
				return nil
			}
			return fails(ctx, d)
		}, mq.WithOrderingByKey(), mq.WithConcurrency(16), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease*4/10)))
		time.Sleep(3 * heldLease)
		a.end()
		if back := b.gaveBack(); len(back) > 0 {
			t.Errorf("given back %q, want k1-01 held: its own lease was extended", back)
		}
		r.wantEachOnceInOrder(messages)
		b.check(t)
	})
}

// TestALaneIsNotGivenBackForALeaseThatHasRunOut: the message behind the held
// one is with the broker already, and giving the lane back would not bring it
// back.
func TestALaneIsNotGivenBackForALeaseThatHasRunOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{lease: heldLease, extend: refuses("m2")}
		r := newQueueRig(t, b)
		defer r.close()
		r.publish("k/m1", "k/m2")
		a := r.consumer("A", 8)
		fails := 2
		a.run(func(_ context.Context, d *mq.Delivery) error {
			if string(d.Body) != "m1" || fails == 0 {
				return nil
			}
			if fails--; fails == 1 {
				time.Sleep(heldLease * 12 / 10)
			}
			return errors.New("not yet")
		}, mq.WithOrderingByKey(), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease/20)))
		time.Sleep(3 * heldLease)
		a.end()
		if ran, back := b.ranOut(), b.gaveBack(); !slices.Equal(ran, []string{"m2"}) || slices.Contains(back, "m1") {
			t.Errorf("the leases of %q ran out and %q went back, want m2's and m1 held", ran, back)
		}
		r.wantHandled("A m1", "A m2")
	})
}

// TestAnOrderedRunDoesNotHandleWhatTheBrokerSaysIsGone: a broker may take a
// message back before its lease has ended, and says so when it is asked to
// extend that lease. It has handed the message on by then.
func TestAnOrderedRunDoesNotHandleWhatTheBrokerSaysIsGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{lease: heldLease, extend: refusesOnce("m2", mq.ErrLeaseLost)}
		r := newQueueRig(t, b)
		defer r.close()
		r.publish("k/m1", "k/m2", "k/m3")
		a := r.consumer("A", 8)
		a.run(func(_ context.Context, d *mq.Delivery) error {
			if string(d.Body) == "m1" {
				time.Sleep(heldLease * 8 / 10)
			}
			return nil
		}, mq.WithOrderingByKey())
		time.Sleep(2 * heldLease)
		a.end()
		if back := b.gaveBack(); !slices.Equal(back, []string{"m2", "m3"}) {
			t.Errorf("given back %q, want m2 and the message behind it", back)
		}
		r.wantHandled("A m1", "A m2", "A m3")
		b.check(t)
	})
}

// TestAnOrderedRunThatMayNotExtendHandlesWhatItHolds: the broker may not allow a
// consumer to extend a lease, SQS one without sqs:ChangeMessageVisibility say.
// The run gave back what had waited on its lane for longer than the lease, as it
// does where one extension fails. Each time cost the message an attempt, and a
// broker that allows a few dropped messages that no handler had seen. Such a run
// handles all it holds, at the price of the order.
func TestAnOrderedRunThatMayNotExtendHandlesWhatItHolds(t *testing.T) {
	const messages = 40
	for _, mode := range []mq.OrderingMode{mq.OrderingStrict, mq.OrderingStopOnFailure} {
		for _, refusal := range []error{
			&mq.OpError{Code: mq.CodeForbidden}, &mq.OpError{Code: mq.CodeUnauthorized}, errNoLonger,
		} {
			t.Run(fmt.Sprintf("%v/%v", mode, refusal), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					b := &queueBroker{
						lease: heldLease, limit: 3,
						extend: func(context.Context, string) error { return refusal },
					}
					r := newQueueRig(t, b)
					defer r.close()
					r.publish(interleaved(4, messages)...)
					a := r.consumer("A", messages)
					seen := map[string]bool{}
					a.run(func(_ context.Context, d *mq.Delivery) error {
						seen[string(d.Body)] = true
						time.Sleep(heldLease * 3 / 32)
						return nil
					}, mq.WithOrderingByKey(mode))
					time.Sleep(6 * heldLease)
					a.end()
					var unseen []string
					for _, m := range b.dropped {
						if !seen[m.body] {
							unseen = append(unseen, m.body)
						}
					}
					if len(b.dropped) == 0 || len(unseen) > 0 {
						t.Errorf("the broker dropped %d messages, and no handler has seen %q of them", len(b.dropped), unseen)
					}
				})
			})
		}
	}
}

// TestAnOrderedRunThatMayNotExtendWaitsOutARetry: a message that has to wait for
// longer than its lease went back in a run that may not extend one, with the
// later ones of its key, and those had cost an attempt without a handler too.
// Such a run holds the lane for the whole wait and handles what is on it, as it
// does with everything else it holds.
func TestAnOrderedRunThatMayNotExtendWaitsOutARetry(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		mode mq.OrderingMode
	}{
		{"a strict retry", mq.RetryAfter(errors.New("not yet"), heldLease*3/2), mq.OrderingStrict},
		{"a postponement", mq.Postpone(errors.New("the circuit is open"), heldLease*3/2), mq.OrderingStopOnFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, extend: func(context.Context, string) error {
					return &mq.OpError{Code: mq.CodeForbidden}
				}}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k/m1", "k/m2", "k/m3")
				a := r.consumer("A", 8)
				once := true
				a.run(func(context.Context, *mq.Delivery) error {
					if once {
						once = false
						return tc.err
					}
					return nil
				}, mq.WithOrderingByKey(tc.mode))
				time.Sleep(3 * heldLease)
				a.end()
				if back := b.gaveBack(); len(back) > 0 {
					t.Errorf("given back %q, want the lane held for the whole wait", back)
				}
				// The broker has sent all three again by then.
				r.wantHandled("A m1", "A m2", "A m3", "A m1", "A m2", "A m3")
			})
		})
	}
}

// The runs of a consumer that may not extend its leases hold up to narrowRun
// messages in these tests, on narrowWorkers lanes, and fetch up to narrowFetch
// at a time.
const narrowRun, narrowWorkers, narrowFetch = 64, 4, 8

// mayNotExtend starts such a run of h over b, which refuses to extend a lease,
// and returns once the run knows that. The driver receives ahead of the run.
func (b *queueBroker) mayNotExtend(t *testing.T, h mq.HandlerFunc, start func(*leaseRun, mq.HandlerFunc, ...mq.RunOption)) (*leaseRig, *leaseRun) {
	b.lease, b.ahead = heldLease, true
	if b.extend == nil {
		b.extend = func(context.Context, string) error { return &mq.OpError{Code: mq.CodeForbidden} }
	}
	r := newQueueRig(t, b)
	a := r.consumer("A", narrowFetch)
	start(a, func(ctx context.Context, d *mq.Delivery) error {
		switch string(d.Body) {
		case "first":
			// The run asks for its first extension meanwhile, that of the second
			// at the latest.
			time.Sleep(heldLease * 7 / 8)
			return nil
		case "second":
			return nil
		default:
			return h(ctx, d)
		}
	}, mq.WithConcurrency(narrowWorkers), mq.WithMaxInFlight(narrowRun))
	r.publish("k/first")
	synctest.Wait() // so that the second is not of the same batch
	r.publish("k/second")
	time.Sleep(heldLease)
	return r, a
}

// ordered is run for an ordered run.
func (l *leaseRun) ordered(h mq.HandlerFunc, opts ...mq.RunOption) {
	l.run(h, append(opts, mq.WithOrderingByKey())...)
}

// failsAtFirst is a handler that fails the message body the first time, after
// it took that long, for it to be handled again after wait.
func failsAtFirst(body string, took, wait time.Duration) mq.HandlerFunc {
	failed := false
	return func(_ context.Context, d *mq.Delivery) error {
		if string(d.Body) == body && !failed {
			failed = true
			time.Sleep(took)
			return mq.RetryAfter(errors.New("not yet"), wait)
		}
		return nil
	}
}

// TestAnOrderedRunThatMayNotExtendFetchesNoMoreThanItUsedTo: a lane may hold all
// that its run does, and behind a message that has to wait it did so in a run
// that may not extend its leases as well. Each of those messages lost its own
// lease and cost an attempt, and a broker that allows a few dropped more of them
// than under v1.1.6. A lane of that one held its share of the run, and the fetch
// loop waited for room.
func TestAnOrderedRunThatMayNotExtendFetchesNoMoreThanItUsedTo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages = 100
		b := &queueBroker{}
		r, a := b.mayNotExtend(t, failsAtFirst("k0-00", 0, heldLease*3/2), (*leaseRun).ordered)
		defer r.close()
		before := b.sent()
		r.publish(interleaved(1, messages)...)
		time.Sleep(4 * heldLease)
		a.end()
		// One is with the handler and a lane's share waits behind it, and the
		// fetch loop and the driver have up to a fetch each. v1.1.6 comes to as
		// many here, and a lane that takes all the run can hold to 172.
		most := messages + 1 + narrowRun/narrowWorkers + 2*narrowFetch
		if got := b.sent() - before; got > most {
			t.Errorf("the broker sent the %d messages %d times, want at most %d", messages, got, most)
		}
		if left := len(b.queue); left > 0 {
			t.Errorf("%d messages are left in the queue, want none", left)
		}
	})
}

// TestAFetchLoopThatWaitsForRoomGoesOnOnceTheRunMayExtend: the broker extends a
// lease after all, that of the message at the head of a full lane, while the
// fetch loop waits for room in it. So the lane goes back once that message has
// to wait. The room of the others comes free as the worker gets to where they
// were, though they are gone by then. Otherwise the loop would wait for ever.
func TestAFetchLoopThatWaitsForRoomGoesOnOnceTheRunMayExtend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{extend: func(_ context.Context, body string) error {
			if body == "k0-00" {
				return nil
			}
			return &mq.OpError{Code: mq.CodeForbidden}
		}}
		r, a := b.mayNotExtend(t, failsAtFirst("k0-00", heldLease*13/16, heldLease), (*leaseRun).ordered)
		defer r.close()
		messages := interleaved(1, 100)
		r.publish(messages...)
		time.Sleep(4 * heldLease)
		a.end()
		r.wantEachOnceInOrder(messages)
	})
}

// TestAFetchLoopThatWaitsForRoomEndsWithTheRun: a run that is stopped while its
// fetch loop waits behind a full lane gives back at once what the loop holds, and
// not after the handler that the lane is busy with.
func TestAFetchLoopThatWaitsForRoomEndsWithTheRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{}
		r, a := b.mayNotExtend(t, takes(heldLease/2), (*leaseRun).ordered)
		defer r.close()
		r.publish(interleaved(1, 100)...)
		time.Sleep(heldLease / 4)
		a.stop()
		synctest.Wait()
		if len(b.gaveBack()) == 0 {
			t.Error("nothing has gone back while the handler runs, want what the fetch loop held")
		}
		a.end()
	})
}

// TestAnOrderedRunGetsOverARefusalThatPasses: the broker refuses to extend a
// lease at first, as one does whose permissions take a while to arrive. The run
// has more to do by then than a lease is long, and all that it takes in has lost
// its lease in the driver already. It could not settle any of that, nor see that
// the broker would extend a lease now, and it handled the same messages without
// end.
func TestAnOrderedRunGetsOverARefusalThatPasses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages = 40
		start := time.Now()
		b := &queueBroker{lease: heldLease, ahead: true, extend: func(context.Context, string) error {
			if time.Since(start) < 2*heldLease {
				return &mq.OpError{Code: mq.CodeForbidden}
			}
			return nil
		}}
		r := newQueueRig(t, b)
		defer r.close()
		r.publish(interleaved(1, messages)...)
		a := r.consumer("A", 8)
		a.run(takes(heldLease/5), mq.WithOrderingByKey())
		time.Sleep(messages * heldLease)
		a.end()
		if left := len(b.queue); left > 0 {
			t.Errorf("%d of the %d messages are left in the queue after %d handler calls, want none", left, messages, r.count())
		}
	})
}

// TestAnOrderedRunThatMayNotExtendHoldsItsMessagesThroughAnOutage: what the
// handlers need is down for many leases, and every message fails. All lanes
// stand still, so no extension is asked for that the broker could refuse again.
// The run must not take its silence for a change of mind. It would give back all
// that it holds, take it in again and be refused, and do so again every few
// leases, at an attempt a message each time.
func TestAnOrderedRunThatMayNotExtendHoldsItsMessagesThroughAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const messages, workers = 40, 4
		b := &queueBroker{lease: heldLease, ahead: true, extend: func(context.Context, string) error {
			return &mq.OpError{Code: mq.CodeForbidden}
		}}
		r := newQueueRig(t, b)
		defer r.close()
		r.publish(interleaved(2*workers, messages)...)
		a := r.consumer("A", messages)
		a.run(func(context.Context, *mq.Delivery) error { return errors.New("it is down") },
			mq.WithOrderingByKey(), mq.WithConcurrency(workers), mq.WithMaxAttempts(1000),
			mq.WithRetryBackoff(mq.ConstantBackoff(heldLease/3)))
		time.Sleep(20 * heldLease)
		// The run holds each message once, and the driver has received it again.
		if got := b.sent(); got > 2*messages {
			t.Errorf("the broker sent the %d messages %d times in an outage of 20 leases, want at most %d", messages, got, 2*messages)
		}
		a.end()
	})
}

// TestAnExtensionThatFailsDoesNotCostTheOrder: a run whose first extensions fail
// for a reason that passes may extend its leases, and so may one that has done
// it before. One whose driver has no more to give, as Pub/Sub's has not, may give
// its messages back. What is over on the lane by the time the worker comes to it
// goes back, with the later messages of its key.
func TestAnExtensionThatFailsDoesNotCostTheOrder(t *testing.T) {
	// eachOnce has the first extension of every message fail as fails says.
	eachOnce := func(fails func(context.Context) error) func(context.Context, string) error {
		var asked sync.Map
		return func(ctx context.Context, body string) error {
			if _, again := asked.LoadOrStore(body, true); again {
				return nil
			}
			return fails(ctx)
		}
	}
	with := func(err error) func(context.Context) error {
		return func(context.Context) error { return err }
	}
	var granted atomic.Bool
	for _, tc := range []struct {
		name   string
		extend func(context.Context, string) error
		// held is how long the first message keeps the lane. The lease of the
		// next one has run out by then.
		held time.Duration
	}{
		{"the first are throttled", eachOnce(with(&mq.OpError{Code: mq.CodeThrottled, Retryable: true})), heldLease * 6 / 5},
		{"nobody answers the first", eachOnce(func(ctx context.Context) error {
			<-ctx.Done()
			return errors.New("no answer")
		}), heldLease * 6 / 5},
		{"the answers to the first are lost", eachOnce(with(&mq.OpError{Code: mq.CodeUnavailable, Retryable: true, Ambiguous: true})), heldLease * 6 / 5},
		{"one is refused for a reason of its own", refusesOnce("k-1", errNoLonger), heldLease * 6 / 5},
		{"the driver cannot extend any", func(context.Context, string) error { return mq.ErrUnsupported }, heldLease * 6 / 5},
		{"the first is granted, and no other for a reason of its own", func(context.Context, string) error {
			if granted.Swap(true) {
				return errNoLonger
			}
			return nil
		}, 2 * heldLease},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, extend: tc.extend}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("a/a-1", "k/k-1", "b/b-1")
				a := r.consumer("A", 8)
				a.run(func(_ context.Context, d *mq.Delivery) error {
					if string(d.Body) != "a-1" {
						return nil
					}
					// Its own lease needs no extension from here on.
					err := d.Ack()
					time.Sleep(tc.held)
					return err
				}, mq.WithOrderingByKey())
				time.Sleep(tc.held - heldLease*7/10)
				r.publish("k/k-2")
				time.Sleep(3 * heldLease)
				a.end()
				r.wantEachOnceInOrder([]string{"a/a-1", "k/k-1", "k/k-2", "b/b-1"})
			})
		})
	}
}

// TestALaneGivenBackLeavesAParkedMessageAlone: a message that is not the lane's
// any more, because the run waits for it to be due before it goes back, stays
// where it is when the lane goes back with the later messages of its key.
func TestALaneGivenBackLeavesAParkedMessageAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{lease: heldLease, extend: refuses("m2")}
		r := newQueueRig(t, b)
		defer r.close()
		r.publish("k/m1", "k/m2", "k/m3")
		a := r.consumer("A", 8)
		a.run(func(_ context.Context, d *mq.Delivery) error {
			switch {
			case d.Attempt > 1:
				return nil
			case string(d.Body) == "m1":
				return errors.New("not yet")
			case string(d.Body) == "m2":
				return mq.Postpone(errors.New("the circuit is open"), 3*heldLease)
			}
			return nil
		}, mq.WithOrderingByKey(), mq.WithMaxAttempts(1), mq.WithFailurePolicy(mq.FailureInfiniteRequeue),
			mq.WithRetryBackoff(mq.ConstantBackoff(2*heldLease)))
		time.Sleep(3 * heldLease)
		a.end()
		if back := b.gaveBack(); !slices.Equal(back, []string{"m2", "m3", "m1"}) {
			t.Errorf("given back %q, want m2 and m3 with their lane and m1 when it was due", back)
		}
		if ran := b.ranOut(); len(ran) > 0 {
			t.Errorf("the leases of %q ran out", ran)
		}
		r.wantHandled("A m2", "A m3", "A m1")
		b.check(t)
	})
}

// TestAnOrderedRunCountsTheTimeAMessageWaitedInTheDriver: with WithMaxInFlight
// below the prefetch a message waits in the driver first, and its lease runs
// down there. What is left of it is what the run goes by.
func TestAnOrderedRunCountsTheTimeAMessageWaitedInTheDriver(t *testing.T) {
	for _, tc := range []struct {
		name   string
		extend func(context.Context, string) error
		// h handles m2, which the run fetches when 0.6 of its lease has passed.
		h    mq.HandlerFunc
		back []string
	}{
		{"the driver extends a lease", extendsEvery, takes(heldLease * 6 / 10), nil},
		{"the driver cannot extend a lease", nil, failsFirst(1, "m2"), []string{"m2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, extend: tc.extend}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k/m1", "k/m2")
				a := r.consumer("A", 2)
				a.run(func(ctx context.Context, d *mq.Delivery) error {
					if string(d.Body) == "m1" {
						time.Sleep(heldLease * 6 / 10)
						return nil
					}
					return tc.h(ctx, d)
				}, mq.WithOrderingByKey(), mq.WithMaxInFlight(1),
					mq.WithRetryBackoff(mq.ConstantBackoff(heldLease*45/100)))
				time.Sleep(3 * heldLease)
				a.end()
				if back := b.gaveBack(); !slices.Equal(back, tc.back) {
					t.Errorf("given back %q, want %q", back, tc.back)
				}
				if ran := b.ranOut(); len(ran) > 0 {
					t.Errorf("the leases of %q ran out", ran)
				}
				r.wantHandled("A m1", "A m2")
				b.check(t)
			})
		})
	}
}

// TestALaneWaitsForAMessageItCannotGiveBack: a message whose give-back the
// broker refuses, or does not answer for, is handed on once its lease has run
// out. The later ones of its key used to go back before then, and were handled
// ahead of it.
func TestALaneWaitsForAMessageItCannotGiveBack(t *testing.T) {
	refused := errors.New("not now")
	for _, tc := range []struct {
		name string
		err  error
		// behind is when the later messages come. The give-back of the first
		// fails once half of its lease has passed.
		behind time.Duration
		late   time.Duration
	}{
		{"the broker refuses", refused, heldLease / 5, 0},
		{"the broker does not answer", mq.ErrSettlementUnknown, heldLease / 5, 0},
		{"the later ones come while the lane waits", refused, heldLease * 4 / 5, 0},
		{"the broker keeps it a little longer than the driver says", refused, heldLease / 5, heldLease / 50},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, late: tc.late, giveBack: func(body string) error {
					if body == "m1" {
						return tc.err
					}
					return nil
				}}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k/m1")
				a := r.consumer("A", 8)
				a.run(func(_ context.Context, d *mq.Delivery) error {
					if string(d.Body) == "m1" && d.Attempt == 1 {
						return mq.RetryAfter(errors.New("not yet"), heldLease)
					}
					return nil
				}, mq.WithOrderingByKey(), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease/20)))
				time.Sleep(tc.behind)
				r.publish("k/m2", "k/m3")
				time.Sleep(2 * heldLease)
				a.end()
				if ran, back := b.ranOut(), b.gaveBack(); !slices.Equal(ran, []string{"m1"}) || !slices.Equal(back, []string{"m2", "m3"}) {
					t.Errorf("the leases of %q ran out and %q went back, want m1's and the two messages behind it", ran, back)
				}
				r.wantHandled("A m1", "A m2", "A m3")
				b.check(t)
			})
		})
	}
}

// TestALaneGoesOnWithoutAMessageThatDoesNotComeBack: another consumer may get
// the message that went back first, or the broker drops it after so many
// attempts. The later ones of its key went back with it each time, and the
// broker sent them again knowing that. They are handled as they come. Turned
// away for as long as the first one might still come, they used up their own
// attempts.
func TestALaneGoesOnWithoutAMessageThatDoesNotComeBack(t *testing.T) {
	for times := 1; times <= 2; times++ {
		t.Run(fmt.Sprintf("dropped as it comes back for the time %d", times), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, drops: func(body string, attempt uint32) bool {
					return body == "m1" && int(attempt) == times
				}}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k/m1", "k/m2", "k/m3")
				attempts := map[string]int{}
				var last time.Duration
				a := r.consumer("A", 8)
				a.run(func(_ context.Context, d *mq.Delivery) error {
					if string(d.Body) == "m1" {
						return mq.RetryAfter(errors.New("not yet"), heldLease)
					}
					attempts[string(d.Body)], last = d.Attempt, time.Since(r.start)
					return nil
				}, mq.WithOrderingByKey())
				// The lane goes back each time half of the lease has passed.
				dropped := time.Duration(times) * heldLease / 2
				time.Sleep(dropped + time.Millisecond)
				// One the broker had not sent before.
				r.publish("k/m4")
				time.Sleep(heldLease)
				a.end()
				if want := map[string]int{"m2": times + 1, "m3": times + 1, "m4": 1}; !maps.Equal(attempts, want) {
					t.Errorf("handled at the attempts %v, want %v", attempts, want)
				}
				if last > dropped+heldLease/10 {
					t.Errorf("the last was handled after %v, want them handled as soon as m1 was dropped at %v", last, dropped)
				}
				r.wantHandled("A m2", "A m3", "A m4")
				b.check(t)
			})
		})
	}
}

// TestALaneRemembersTheFirstAsLongAsTheLast: a broker that keeps the order of a
// key sends none of it before it has all of them again, and the last of a lane may
// go back more than a lease after the first. The lane had forgotten the first by
// then, as it came to a message of another key, and remembered the last. The first
// was turned away as if it were behind that one, at an attempt, and the last was
// handled ahead of it.
func TestALaneRemembersTheFirstAsLongAsTheLast(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{lease: heldLease, groups: true, extend: refuses("k-1")}
		b.giveBack = func(body string) error {
			switch body {
			case "k-2":
				// The broker takes its time, and extends the lease of k-3 once more.
				time.Sleep(heldLease * 3 / 4)
			case "k-3":
				return errors.New("not now")
			}
			return nil
		}
		r := newQueueRig(t, b)
		defer r.close()
		r.publish("k/k-1", "k/k-2", "k/k-3")
		a := r.consumer("A", 8)
		a.run(func(_ context.Context, d *mq.Delivery) error {
			if string(d.Body) == "k-1" && d.Attempt == 1 {
				return mq.RetryAfter(errors.New("not yet"), 10*heldLease)
			}
			return nil
		}, mq.WithOrderingByKey(), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease/20)))
		// The lane is held until k-1 has an eighth of its lease left.
		time.Sleep(heldLease * 39 / 20)
		r.publish("o/o-1")
		time.Sleep(2 * heldLease)
		a.end()
		if ran, back := b.ranOut(), b.gaveBack(); !slices.Equal(ran, []string{"k-3"}) || !slices.Equal(back, []string{"k-1", "k-2"}) {
			t.Errorf("the leases of %q ran out and %q went back, want k-3's and the two messages ahead of it, once each", ran, back)
		}
		r.wantHandled("A o-1", "A k-1", "A k-2", "A k-3")
		b.check(t)
	})
}

// TestALaneKeepsThePlaceOfWhatItCouldNotAcknowledge: a message whose lease runs out
// under its handler comes again, and so does the one behind it, which goes back
// when the lane comes to it. The lane knew only that one. It turned the first away
// as if it were behind it, at an attempt, and had the two of them the wrong way
// round from then on.
func TestALaneKeepsThePlaceOfWhatItCouldNotAcknowledge(t *testing.T) {
	for _, tc := range []struct {
		name string
		// ack is what the first acknowledgement of k-1 fails with, and nil where the
		// broker says that the lease is over.
		ack        error
		settlement mq.SettlementMode
	}{
		{"its lease was over", nil, mq.SettlementAuto},
		{"its lease was over, under SettlementManual", nil, mq.SettlementManual},
		{"the broker does not answer", mq.ErrSettlementUnknown, mq.SettlementAuto},
		{"the broker does not answer, under SettlementManual", mq.ErrSettlementUnknown, mq.SettlementManual},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, groups: true}
				b.extend = func(ctx context.Context, _ string) error {
					<-ctx.Done()
					return ctx.Err()
				}
				failed := false
				b.ack = func(string) error {
					if failed || tc.ack == nil {
						return nil
					}
					failed = true
					return tc.ack
				}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k/k-1", "k/k-2")
				a := r.consumer("A", 8)
				a.run(func(_ context.Context, d *mq.Delivery) error {
					if d.Attempt == 1 {
						time.Sleep(heldLease * 6 / 5)
					}
					if tc.settlement == mq.SettlementManual {
						_ = d.Ack()
					}
					return nil
				}, mq.WithOrderingByKey(), mq.WithSettlement(tc.settlement))
				time.Sleep(3 * heldLease)
				a.end()
				r.wantHandled("A k-1", "A k-1", "A k-2")
				// Each came again as its lease ran out, and once more after the lane
				// had gone back.
				if n := b.sent(); n != 6 {
					t.Errorf("the broker sent %d messages, want both of them three times", n)
				}
			})
		})
	}
}

// TestALaneDoesNotWaitForWhatItHandled: when the broker does not say what became of
// an acknowledgement, the message may come again once its lease has run out. The
// ones behind it, whose leases still run, are handled meanwhile.
func TestALaneDoesNotWaitForWhatItHandled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{lease: heldLease, groups: true, extend: extendsEvery}
		failed := false
		b.ack = func(string) error {
			if failed {
				return nil
			}
			failed = true
			return mq.ErrSettlementUnknown
		}
		r := newQueueRig(t, b)
		defer r.close()
		r.publish("k/k-1", "k/k-2", "k/k-3")
		a := r.consumer("A", 8)
		a.run(func(context.Context, *mq.Delivery) error {
			time.Sleep(heldLease / 10)
			return nil
		}, mq.WithOrderingByKey())
		time.Sleep(heldLease / 2)
		r.wantHandled("A k-1", "A k-2", "A k-3")
		r.publish("k/k-4")
		time.Sleep(heldLease)
		a.end()
		r.wantHandled("A k-1", "A k-2", "A k-3", "A k-1", "A k-4")
		if back := b.gaveBack(); len(back) != 0 {
			t.Errorf("%q went back, want nothing to", back)
		}
		b.check(t)
	})
}

// TestAnOutageDoesNotCostAnOrderedRunItsOrder: a broker that keeps the order of a
// key answers nothing for some seconds, again and again. Leases run out on the
// lanes, acknowledgements fail and messages go back late. No message is handled
// for the first time after a later one of its key.
func TestAnOutageDoesNotCostAnOrderedRunItsOrder(t *testing.T) {
	for _, tc := range []struct {
		// The broker does not answer for the last outage of every period, with ahead
		// the driver receives ahead of the run, and with acks acknowledgements go
		// unanswered as well.
		period, outage             time.Duration
		keys, n, workers, prefetch int
		ahead, acks                bool
	}{
		{period: 34 * time.Second, outage: 7 * time.Second, keys: 3, n: 21, workers: 1, prefetch: 8, ahead: true, acks: true},
		{period: 40 * time.Second, outage: 16 * time.Second, keys: 2, n: 20, workers: 3, prefetch: 16, acks: true},
		{period: 47 * time.Second, outage: 5 * time.Second, keys: 4, n: 32, workers: 3, prefetch: 16},
		{period: 32 * time.Second, outage: 6 * time.Second, keys: 4, n: 32, workers: 2, prefetch: 16},
	} {
		t.Run(fmt.Sprintf("%v of every %v", tc.outage, tc.period), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, groups: true, ahead: tc.ahead}
				start := time.Now()
				// answers has a change wait as long as the driver waits for the answer.
				answers := func(patience time.Duration) error {
					if time.Since(start)%tc.period < tc.period-tc.outage {
						return nil
					}
					time.Sleep(patience)
					return mq.ErrSettlementUnknown
				}
				b.extend = func(ctx context.Context, _ string) error {
					end, _ := ctx.Deadline()
					return answers(time.Until(end))
				}
				b.giveBack = func(string) error { return answers(heldLease) }
				if tc.acks {
					b.ack = func(string) error { return answers(heldLease / 2) }
				}
				r := newQueueRig(t, b)
				defer r.close()
				messages := interleaved(tc.keys, tc.n)
				r.publish(messages...)
				a := r.consumer("A", tc.prefetch)
				a.run(func(context.Context, *mq.Delivery) error {
					time.Sleep(heldLease / 2)
					return nil
				}, mq.WithOrderingByKey(), mq.WithConcurrency(tc.workers), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease/20)))
				time.Sleep(20 * time.Minute)
				a.end()
				r.mu.Lock()
				first := slices.Clone(r.handled)
				r.mu.Unlock()
				seen := map[string]bool{}
				first = slices.DeleteFunc(first, func(h string) bool {
					again := seen[h]
					seen[h] = true
					return again
				})
				if len(first) != tc.n {
					t.Errorf("%d messages were handled, want all %d", len(first), tc.n)
				}
				if len(b.ranOut()) == 0 {
					t.Error("no lease ran out, want the outages to cost some")
				}
				last := map[string]string{}
				for _, h := range first {
					key, _, _ := strings.Cut(h, "-")
					if h < last[key] {
						t.Errorf("%s was handled after %s", h, last[key])
					}
					last[key] = max(last[key], h)
				}
			})
		})
	}
}

// TestALaneForgetsWhatAnotherConsumerTakes: no lease is extended for an hour. Most
// of what a slow run holds goes back, and here another consumer takes all of that.
// The lane remembers what went back for a few leases, and not for as long as the
// trouble lasts.
func TestALaneForgetsWhatAnotherConsumerTakes(t *testing.T) {
	for _, tc := range []struct {
		keys, atOnce int
		every        time.Duration
	}{
		// So soon after one another that a message that went back always may have
		// been on its way as the next one is received.
		{keys: 1, atOnce: 1, every: heldLease / 20},
		{keys: 4, atOnce: 10, every: heldLease * 3 / 10},
	} {
		t.Run(fmt.Sprintf("%d every %v", tc.atOnce, tc.every), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// The broker hands a message that comes back to another consumer.
				b := &queueBroker{lease: heldLease, limit: 1, extend: func(ctx context.Context, _ string) error {
					<-ctx.Done()
					return ctx.Err()
				}}
				r := newQueueRig(t, b)
				defer r.close()
				a := r.consumer("A", 32)
				a.run(func(context.Context, *mq.Delivery) error {
					time.Sleep(heldLease * 3 / 5)
					return nil
				}, mq.WithOrderingByKey())
				limit := int64(4*heldLease/tc.every) * int64(tc.atOnce)
				most := int64(0)
				for n := 0; time.Since(r.start) < time.Hour; {
					for range tc.atOnce {
						r.publish(fmt.Sprintf("k%d/m%d", n%tc.keys, n))
						n++
					}
					time.Sleep(tc.every)
					most = max(most, mq.GaveBackForTest(a.c))
				}
				a.end()
				if back := len(b.gaveBack()); back < 20*int(limit) {
					t.Errorf("%d messages went back in the hour, want many times %d", back, limit)
				}
				if most > limit {
					t.Errorf("the lane remembers %d messages, want no more than came in four leases, %d", most, limit)
				}
			})
		})
	}
}

// hangsOnce is a broker that does not answer the first extension of the message
// body, and answers every other one. patience is how long the driver was given
// for that one.
func hangsOnce(body string, patience *time.Duration) func(context.Context, string) error {
	return func(ctx context.Context, b string) error {
		if b != body || *patience != 0 {
			return nil
		}
		end, _ := ctx.Deadline()
		*patience = time.Until(end)
		select {
		case <-ctx.Done():
			// A driver takes a moment to give up.
			time.Sleep(time.Millisecond)
		case <-time.After(5 * heldLease):
		}
		return errors.New("no answer")
	}
}

// TestAnExtensionTheBrokerDoesNotAnswerIsGivenUp: an extension has half of what
// is left of the lease to be answered in. One that hung was waited for without
// end. No later lease of the run was extended meanwhile, and the run went on as
// if it held them all, while the broker handed the messages on.
func TestAnExtensionTheBrokerDoesNotAnswerIsGivenUp(t *testing.T) {
	// An extension is asked for a quarter of the lease before its end.
	const want = heldLease / 8
	t.Run("in an ordered run", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var patience time.Duration
			b := &queueBroker{lease: heldLease, extend: hangsOnce("m3", &patience)}
			r := newQueueRig(t, b)
			defer r.close()
			r.publish("k/m1", "k/m2", "k/m3")
			a := r.consumer("A", 8)
			a.run(failsFirst(4, "m1"), mq.WithOrderingByKey(), mq.WithMaxAttempts(20),
				mq.WithRetryBackoff(mq.ConstantBackoff(heldLease*4/10)))
			time.Sleep(4 * heldLease)
			a.end()
			if patience != want {
				t.Errorf("the driver had %v to answer in, want half of what was left, %v", patience, want)
			}
			if ran, back := b.ranOut(), b.gaveBack(); len(ran) > 0 || !slices.Equal(back, []string{"m1", "m2", "m3"}) {
				t.Errorf("the leases of %q ran out and %q went back, want none run out and the lane back in its order", ran, back)
			}
			r.wantHandled("A m1", "A m2", "A m3")
			b.check(t)
		})
	})
	t.Run("under WithLeaseExtension", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var patience time.Duration
			b := &queueBroker{lease: heldLease, extend: hangsOnce("m1", &patience)}
			r := newQueueRig(t, b)
			defer r.close()
			a := r.consumer("A", 8)
			a.run(func(_ context.Context, d *mq.Delivery) error {
				if string(d.Body) == "m1" {
					time.Sleep(heldLease * 9 / 10)
				} else {
					time.Sleep(3 * heldLease)
				}
				return nil
			}, mq.WithLeaseExtension(heldLease/4), mq.WithConcurrency(2))
			// Without keys the two go to different workers.
			r.publish("/m1")
			time.Sleep(heldLease / 20)
			r.publish("/m2")
			time.Sleep(4 * heldLease)
			a.end()
			if patience != want {
				t.Errorf("the driver had %v to answer in, want half of what was left, %v", patience, want)
			}
			if ran := b.ranOut(); len(ran) > 0 {
				t.Errorf("the leases of %q ran out under their handlers", ran)
			}
			r.wantHandled("A m1", "A m2")
			b.check(t)
		})
	})
}

// TestARunThatHasCutItsHandlersExtendsNothing: a handler that does not end with
// its context keeps Run waiting for it past the drain timeout. It kept its
// message as well, and in an ordered run the messages of its lane, for as long
// as it ran in a process that had been told to stop.
func TestARunThatHasCutItsHandlersExtendsNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		opt  mq.RunOption
		want []string
	}{
		{"an ordered run", mq.WithOrderingByKey(), []string{"m1", "m2", "m3"}},
		{"under WithLeaseExtension", mq.WithLeaseExtension(heldLease / 4), []string{"m1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, extend: extendsEvery}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k/m1", "k/m2", "k/m3")
				a := r.consumer("A", len(tc.want))
				a.run(takes(6*heldLease), tc.opt, mq.WithDrainTimeout(heldLease))
				time.Sleep(heldLease / 10)
				a.stop()
				time.Sleep(3 * heldLease)
				b.mu.Lock()
				ran := bodies(b.lapsed)
				if len(ran) >= len(tc.want) {
					ran = ran[:len(tc.want)]
				}
				if !slices.Equal(ran, tc.want) || b.lapsed[0].at.Sub(r.start) > 2*heldLease {
					t.Errorf("the leases ran out as %v, want those of %q within a lease of the drain timeout", b.lapsed, tc.want)
				}
				b.mu.Unlock()
				a.end()
			})
		})
	}
}

// TestARunThatHasCutItsHandlersHandlesNothingMore: a lane may hold everything
// an ordered run has. Once the drain timeout has passed, the rest of it goes
// back in its order, and is not handled one message after another with a context
// that has ended. Where nothing settles a message there is nothing to give back,
// and a run went on to handle all it held.
func TestARunThatHasCutItsHandlersHandlesNothingMore(t *testing.T) {
	for _, tc := range []struct {
		name string
		b    *queueBroker
		back []string
	}{
		{"the driver extends a lease", &queueBroker{lease: heldLease, extend: extendsEvery}, []string{"m2", "m3", "m4"}},
		{"the driver settles nothing", &queueBroker{forgets: true}, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newQueueRig(t, tc.b)
				defer r.close()
				a := r.consumer("A", 8)
				a.run(takes(heldLease*12/10), mq.WithOrderingByKey(), mq.WithDrainTimeout(heldLease))
				r.publish("k/m1", "k/m2", "k/m3", "k/m4")
				time.Sleep(heldLease / 10)
				stopped := time.Now()
				a.end()
				if took := time.Since(stopped); took > heldLease*11/10 {
					t.Errorf("Run returned %v after it was stopped, want it back with its first handler", took)
				}
				if back := tc.b.gaveBack(); !slices.Equal(back, tc.back) {
					t.Errorf("given back %q, want %q, which is what waited behind the handler", back, tc.back)
				}
				r.wantHandled("A m1")
				tc.b.check(t)
			})
		})
	}
}

// TestAStoppedRunGivesALaneWithNoLeaseBackInOrder: a run stopped while a lane
// waits out a retry gives the held message back. On a broker that grants no
// lease the lane still handled the later ones of its key as it drained, ahead
// of it.
func TestAStoppedRunGivesALaneWithNoLeaseBackInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{}
		r := newQueueRig(t, b)
		defer r.close()
		r.publish("k/m1", "other/x1", "k/m2", "k/m3")
		a := r.consumer("A", 8)
		opts := []mq.RunOption{mq.WithOrderingByKey(), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease))}
		a.run(failsFirst(1, "m1"), opts...)
		time.Sleep(heldLease / 2)
		a.end()
		if back := b.gaveBack(); !slices.Equal(back, []string{"m1", "m2", "m3"}) {
			t.Errorf("given back %q, want m1 and the later messages of its key", back)
		}
		r.wantHandled("A x1")
		a.run(atOnce, opts...)
		time.Sleep(heldLease)
		a.end()
		r.wantHandled("A x1", "A m1", "A m2", "A m3")
		b.check(t)
	})
}

// TestAStoppedRunLeavesAMessageWithoutAKeyToTheLaneItIsOn: a run stopped while
// some of its lanes wait out a retry goes by what those have given back. A
// message with no key is on any lane, and the worker that came to one asked the
// next lane's records about it, while that lane's own worker wrote to them. Only
// the race detector sees that, and only in some of the rounds.
func TestAStoppedRunLeavesAMessageWithoutAKeyToTheLaneItIsOn(t *testing.T) {
	for round := range 20 {
		t.Run(fmt.Sprint(round), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{}
				r := newQueueRig(t, b)
				defer r.close()
				keyless, messages := 0, make([]string, 512)
				for i := range messages {
					if i%10 == 0 {
						messages[i] = fmt.Sprintf("k%d/k%[1]d-%03d", i%200, i)
						continue
					}
					messages[i] = fmt.Sprintf("/m-%03d", i)
					keyless++
				}
				r.publish(messages...)
				a := r.consumer("A", len(messages))
				a.run(func(_ context.Context, d *mq.Delivery) error {
					if len(d.Key) > 0 {
						return errors.New("not yet")
					}
					time.Sleep(time.Millisecond)
					return nil
				}, mq.WithOrderingByKey(), mq.WithConcurrency(16), mq.WithRetryBackoff(mq.ConstantBackoff(heldLease)))
				time.Sleep(10 * time.Millisecond)
				a.end()
				if n, back := r.count(), b.gaveBack(); n != keyless || len(back) != len(messages)-keyless {
					t.Errorf("%d messages were handled and %d went back, want the %d without a key handled and the others back", n, len(back), keyless)
				}
				b.check(t)
			})
		})
	}
}

// TestASlotStartsEachDeliveryWithItsOwnLease: a delivery whose lease was
// extended leaves nothing of that behind in its slot. The scheduler asks for no
// extension of it any more, and the next delivery there is not held to the end
// of the one before.
func TestASlotStartsEachDeliveryWithItsOwnLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &queueBroker{lease: heldLease, extend: extendsEvery}
		r := newQueueRig(t, b)
		defer r.close()
		a := r.consumer("A", 1) // so that both messages have the one slot
		a.run(func(_ context.Context, d *mq.Delivery) error {
			switch {
			case string(d.Body) == "m1":
				time.Sleep(heldLease * 8 / 10)
			case time.Since(r.start) < heldLease*21/10:
				return mq.RetryAfter(errors.New("not yet"), heldLease/5)
			}
			return nil
		}, mq.WithOrderingByKey())
		r.publish("k/m1")
		time.Sleep(2 * heldLease)
		r.publish("k/m2")
		time.Sleep(heldLease)
		a.end()
		if st := a.c.Stats(); st.LeaseExtensions != 1 || st.LeaseExtensionFailures != 0 {
			t.Errorf("%d extensions and %d that failed, want the one of m1", st.LeaseExtensions, st.LeaseExtensionFailures)
		}
		if back := b.gaveBack(); len(back) > 0 {
			t.Errorf("given back %q, want m2 held for its retry", back)
		}
		r.wantHandled("A m1", "A m2")
		b.check(t)
	})
}

// TestTheLeaseSchedulerKeepsALease: a driver whose Extend adds to what is left
// of a lease offers Keep beside it, and the runner's lease scheduler calls that
// one. A caller that extends its own delivery still has the time added.
func TestTheLeaseSchedulerKeepsALease(t *testing.T) {
	for _, tc := range []struct {
		name string
		opt  mq.RunOption
	}{
		{"an ordered run", mq.WithOrderingByKey()},
		{"under WithLeaseExtension", mq.WithLeaseExtension(heldLease / 4)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &queueBroker{lease: heldLease, extend: extendsEvery, keeps: true}
				r := newQueueRig(t, b)
				defer r.close()
				r.publish("k/m1")
				a := r.consumer("A", 8)
				a.run(func(_ context.Context, d *mq.Delivery) error {
					time.Sleep(2 * heldLease)
					return d.Extend(heldLease)
				}, tc.opt)
				time.Sleep(3 * heldLease)
				a.end()
				// Asked at 7.5 and 15 seconds of the 20.
				if b.kept != 2 || b.extended != 1 {
					t.Errorf("%d calls of Keep and %d of Extend, want the scheduler's two and the handler's one", b.kept, b.extended)
				}
				r.wantHandled("A m1")
				b.check(t)
			})
		})
	}
}

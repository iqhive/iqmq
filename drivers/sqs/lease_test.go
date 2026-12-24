package sqs_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit/flush"
	sq "github.com/iqhive/iqmq/drivers/sqs"
	"github.com/iqhive/iqmq/drivers/sqs/sqsfake"
)

// The specification and mq.Delivery.Extend promise that an extension moves the deadline "at
// least by further into the future". The service's ChangeMessageVisibility
// measures its VisibilityTimeout from the moment of the CALL, so a driver that
// sends `by` as the timeout sets the window to `by` from now — and an
// extension shorter than what was left SHORTENS the lease, which is the worst
// direction for the defect to point (closed by).
//
// The window is ten seconds and the extension one, so a single second cannot
// be confused with the service's whole-second rounding.
const (
	leaseWindow    = 10 * time.Second
	shortExtension = time.Second
)

// extendHarness opens a driver whose lease is leaseWindow long and whose
// settlements leave immediately, so that an Ack's outcome is the service's
// answer and not a coalescing boundary.
func extendHarness(t *testing.T) *harness {
	t.Helper()
	return open(t, func(c *sq.Config) {
		c.AckDeadline = leaseWindow
		c.Settle = flush.Immediate
	})
}

// TestExtendDoesNotShortenARemainingWindow is the test, and it
// is the one to watch fail: before the fix the Ack below reported ErrLeaseLost
// because Extend(1s) replaced the ten seconds the delivery had with one.
//
// The wait is half a second SHORT of the deadline the specification promises, rather than just
// past the extension: an Ack that succeeds a second and a half in proves only
// that the lease outlived the extension, and what is being pinned here is the
// lower end of the new deadline itself.
func TestExtendDoesNotShortenARemainingWindow(t *testing.T) {
	h := extendHarness(t)
	name := topic(t, "extend-short")
	h.publish(name, &mq.Message{Body: []byte("shorten")})
	d := h.receiveOne(h.consumer(name, 1), 10*time.Second)
	if err := d.Extend(shortExtension); err != nil {
		t.Fatalf("Extend(%v): %v", shortExtension, err)
	}
	// Just inside the deadline the extension bought: the window the delivery
	// started with, plus the extension, less half a second.
	const wait = leaseWindow + shortExtension - 500*time.Millisecond
	h.server.Advance(wait)
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack %v after Extend(%v) on a %v window: %v; the specification makes an extension move the deadline at least %v BEYOND the one it had, so the lease runs to %v and this settlement is inside it ",
			wait, shortExtension, leaseWindow, err, shortExtension, leaseWindow+shortExtension)
	}
}

// TestExtendMovesTheDeadlineByTheExtensionAndNoFurther is the other side of the
// bracket: an extension is not a new lease of its own length either, so the
// window really ends leaseWindow+shortExtension after the receive.
//
// Together the two tests bracket the deadline inside one second of the 11 s the specification
// promises — settleable at 10.5 s, gone at 11.5 s — which is what makes the fix
// a statement about the deadline rather than about one settlement that happened
// to succeed.
func TestExtendMovesTheDeadlineByTheExtensionAndNoFurther(t *testing.T) {
	h := extendHarness(t)
	name := topic(t, "extend-bound")
	h.publish(name, &mq.Message{Body: []byte("bounded")})
	d := h.receiveOne(h.consumer(name, 1), 10*time.Second)
	if err := d.Extend(shortExtension); err != nil {
		t.Fatalf("Extend(%v): %v", shortExtension, err)
	}
	h.server.Advance(leaseWindow + shortExtension + 500*time.Millisecond)
	err := d.Ack()
	if !errors.Is(err, mq.ErrLeaseLost) {
		t.Fatalf("Ack %v after a %v window extended by %v reported %v, want mq.ErrLeaseLost: the window has closed and the driver's local check is what stops the delete leaving the process",
			leaseWindow+shortExtension+500*time.Millisecond, leaseWindow, shortExtension, err)
	}
}

// TestExtendRefusesWhatWouldPassTheServicesCeiling records the one case the fix
// has to answer for: `remaining + by` can exceed the service's twelve hours
// where `by` alone does not, and there is no timeout that grants it.
//
// Clamping to twelve hours and reporting success would be a lie — the deadline
// would move less than `by` — so the extension is refused with
// CodeInvalidArgument and the delivery is left exactly as settleable as it was.
func TestExtendRefusesWhatWouldPassTheServicesCeiling(t *testing.T) {
	h := open(t, func(c *sq.Config) {
		c.AckDeadline = sq.MaxVisibility
		c.Settle = flush.Immediate
	})
	name := topic(t, "extend-ceiling")
	h.publish(name, &mq.Message{Body: []byte("ceiling")})
	d := h.receiveOne(h.consumer(name, 1), 10*time.Second)
	err := d.Extend(time.Minute)
	if code := mq.CodeOf(err); code != mq.CodeInvalidArgument {
		t.Fatalf("Extend(%v) on a delivery holding the whole %v window reported %v (code %v), want %v: no visibility timeout moves the deadline a minute past the service's ceiling",
			time.Minute, sq.MaxVisibility, err, code, mq.CodeInvalidArgument)
	}
	// A refused extension changes nothing: the delivery still settles.
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack after a refused extension: %v; a failed extension leaves the delivery exactly as settleable as it was", err)
	}
}

// TestExtendRefusesWhatWouldPassTwelveHoursFromTheReceive holds the ceiling to
// where the service measures it: twelve hours from the receive, not from the
// call. Each extension below asks for a window well inside twelve hours, and
// the second still ends past the receive's ceiling, which the service would
// refuse; the driver refuses it first, with the same past-ceiling error.
func TestExtendRefusesWhatWouldPassTwelveHoursFromTheReceive(t *testing.T) {
	const deadline = 6 * time.Hour
	h := open(t, func(c *sq.Config) {
		c.AckDeadline = deadline
		c.Settle = flush.Immediate
	})
	name := topic(t, "extend-receive-ceiling")
	h.publish(name, &mq.Message{Body: []byte("ceiling")})
	d := h.receiveOne(h.consumer(name, 1), 10*time.Second)
	// One minute left; the extension ends the window twelve hours after the
	// receive, which is the most the service grants.
	h.server.Advance(deadline - time.Minute)
	if err := d.Extend(deadline); err != nil {
		t.Fatalf("Extend to exactly twelve hours after the receive: %v", err)
	}
	// Two minutes left; a one-hour extension is a window of an hour and two
	// minutes, ending fifty-eight minutes past the receive's ceiling.
	h.server.Advance(deadline - 2*time.Minute)
	err := d.Extend(time.Hour)
	if code := mq.CodeOf(err); code != mq.CodeInvalidArgument {
		t.Fatalf("Extend(%v) eleven hours and fifty-eight minutes after the receive reported %v (code %v), want %v: the service stops a message's visibility twelve hours after it was received",
			time.Hour, err, code, mq.CodeInvalidArgument)
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack after a refused extension: %v; a failed extension leaves the delivery exactly as settleable as it was", err)
	}
}

// TestExtendInsideTheLeaseGuardKeepsTheDelivery holds that Config.LeaseGuard
// refuses a settlement and not an extension. The extension used to go through
// the settlements' lease check, guard included, so an Extend with the window
// still open but inside the guard reported ErrLeaseLost and marked the
// delivery lost: a lease scheduler whose lead was shorter than the guard lost
// every delivery it tried to keep, and the Ack after it was refused as well.
func TestExtendInsideTheLeaseGuardKeepsTheDelivery(t *testing.T) {
	const guard = 5 * time.Second
	h := open(t, func(c *sq.Config) {
		c.AckDeadline = leaseWindow
		c.LeaseGuard = guard
		c.Settle = flush.Immediate
	})
	name := topic(t, "extend-guard")
	h.publish(name, &mq.Message{Body: []byte("guarded")})
	d := h.receiveOne(h.consumer(name, 1), 10*time.Second)
	// Two seconds of the window left: inside the guard, and still the
	// service's to extend.
	h.server.Advance(leaseWindow - 2*time.Second)
	if err := d.Extend(leaseWindow); err != nil {
		t.Fatalf("Extend(%v) with 2s of the window left and a %v guard: %v; the window is still open and the extension is what keeps it so",
			leaseWindow, guard, err)
	}
	if err := d.Ack(); err != nil {
		t.Fatalf("Ack after an extension inside the guard: %v; the window now runs %v past the extension, outside the guard", err, leaseWindow)
	}
	if got := h.depth(name); got != 0 {
		t.Fatalf("the queue holds %d message(s) after the Ack", got)
	}
}

// TestKeepLeavesALongerWindowAlone holds the settler's Keep to its contract
// (internal/settlement.Keeper): after it the window ends no sooner than
// asked, one that ends later already costs no call, and what is left is not
// added to what is asked for, which is Extend's promise and not this one.
// Extend's refusals hold.
func TestKeepLeavesALongerWindowAlone(t *testing.T) {
	if v, old := orderedRunsLoseTheirLeases(t); old {
		t.Skipf("built with root module %s: driverkit passes a settler's Keep on from v1.1.7", v)
	}
	server := sqsfake.New(sqsfake.Options{StaleHandleDeletes: true})
	api := &visibilityLog{API: server}
	h := openOver(t, api, server, func(c *sq.Config) {
		c.AckDeadline = leaseWindow
		c.Settle = flush.Immediate
	})
	name := topic(t, "keep")
	h.publish(name, &mq.Message{Body: []byte("kept")})
	src, err := h.back.OpenSource(t.Context(), mq.SourceConfig{Topic: name, Subscription: "s", Prefetch: 1})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	defer func() { _ = src.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	d := make([]mq.DriverDelivery, 1)
	if n, err := src.Fetch(ctx, d); n != 1 {
		t.Fatalf("Fetch = %d, %v", n, err)
	}
	st, ok := src.Settler().(interface {
		mq.Settler
		mq.DeadlineExtender
		// The root module names this method from v1.1.7.
		Keep(ctx context.Context, d *mq.DriverDelivery, by time.Duration) error
	})
	if !ok {
		t.Fatalf("the source's settler (%T) has no Keep", src.Settler())
	}
	asked := []int32{}
	keep := func(by time.Duration, sends ...int32) {
		t.Helper()
		asked = append(asked, sends...)
		if err := st.Keep(ctx, &d[0], by); err != nil {
			t.Fatalf("Keep(%v): %v", by, err)
		}
		if got := api.seconds(); !slices.Equal(got, asked) {
			t.Fatalf("after Keep(%v) the service has been asked for windows of %v seconds, want %v", by, got, asked)
		}
	}
	keep(leaseWindow - time.Second)
	h.server.Advance(leaseWindow - 2*time.Second)
	keep(leaseWindow, 10)
	keep(leaseWindow)
	h.server.Advance(time.Second)
	keep(leaseWindow, 10)
	if err := st.Keep(ctx, &d[0], 0); mq.CodeOf(err) != mq.CodeInvalidArgument {
		t.Errorf("Keep(0) = %v, want %v", err, mq.CodeInvalidArgument)
	}
	h.server.Advance(leaseWindow + time.Second)
	if err := st.Keep(ctx, &d[0], leaseWindow); !errors.Is(err, mq.ErrLeaseLost) {
		t.Errorf("Keep once the window has closed = %v, want mq.ErrLeaseLost", err)
	}
	if got := api.seconds(); !slices.Equal(got, asked) {
		t.Errorf("the service has been asked for windows of %v seconds, want %v", got, asked)
	}
}

// TestAFifoGroupWhoseWindowLapsedIsDeliveredAgain is the portable-API half, through the whole driver rather than against the fake's
// front door.
//
// It exists because the stranded group is reachable from ordinary use — a
// handler that takes longer than its lease — and because the fake is what four
// of this driver's critical scenarios rest on: a queue that can never be
// drained again is a test suite that deadlocks against its own server. The
// failure is a REPORT rather than a timeout: the receive is bounded, and when
// nothing arrives the queue's own depth and invisible count are what the
// message names.
func TestAFifoGroupWhoseWindowLapsedIsDeliveredAgain(t *testing.T) {
	h := open(t, func(c *sq.Config) {
		c.FIFO = true
		c.AckDeadline = 5 * time.Second
		c.Settle = flush.Immediate
	})
	name := topic(t, "fifo-lapse")
	for _, body := range []string{"one", "two"} {
		h.publish(name, &mq.Message{Key: []byte("g"), Body: []byte(body)})
	}
	cons := h.consumer(name, 2)
	first := h.receiveOne(cons, 10*time.Second)
	if got := string(first.Body); got != "one" {
		t.Fatalf("the first delivery was %q, want \"one\"", got)
	}
	// Nothing is settled and the window lapses by the clock alone, which is
	// what a handler slower than its lease does.
	h.server.Advance(6 * time.Second)
	if err := first.Ack(); !errors.Is(err, mq.ErrLeaseLost) {
		t.Fatalf("an Ack after the window reported %v, want mq.ErrLeaseLost", err)
	}
	// The group must be deliverable again: its only in-flight message became
	// visible, so nothing holds it.
	ds, err := receiveWithin(h, cons, 2*time.Second)
	if err != nil || len(ds) == 0 {
		t.Fatalf("no delivery arrived after the window lapsed (%v): the queue holds %d message(s) with %d invisible, so the FIFO group is held by a message that is VISIBLE and this consumer can never make progress again ",
			err, h.depth(name), h.invisible(name))
	}
	if err := ds[0].Ack(); err != nil {
		t.Fatalf("Ack of the redelivery: %v", err)
	}
}

// TestABlockedFifoGroupIsVisibleInTheQueueStats is.
//
// A receive that produces nothing says nothing about WHY: SQS delivers nothing
// else from a message group while one of its messages is in flight — which is
// what makes the order hold — and a blocked group therefore looks exactly like
// an empty queue through the portable API, with no error and no code.
// The only thing that can tell them apart is Admin.Stats,
// and that only works if a blocked group always has a message IN FLIGHT for
// Stats to report.
//
// The stranded group broke precisely that. A group held by a message that was
// VISIBLE made the two answers contradict each other: Stats said depth 1 with
// nothing in flight, which reads as "a message is available", while every
// receive returned nothing for ever. So the limitation of the specification is a
// limitation a caller can work with, and this test is what says so.
func TestABlockedFifoGroupIsVisibleInTheQueueStats(t *testing.T) {
	h := open(t, func(c *sq.Config) {
		c.FIFO = true
		c.AckDeadline = 5 * time.Second
		c.Settle = flush.Immediate
		// One message a receive: a receive may return several messages of
		// one group, and this test needs the second held back by the first.
		c.MaxMessages = 1
	})
	name := topic(t, "fifo-blocked")
	for _, body := range []string{"one", "two"} {
		h.publish(name, &mq.Message{Key: []byte("g"), Body: []byte(body)})
	}
	admin, err := h.client.Admin()
	if err != nil {
		t.Fatalf("this driver has no Admin (%v), so nothing at all can tell a blocked queue from an empty one", err)
	}
	cons := h.consumer(name, 1)
	held := h.receiveOne(cons, 10*time.Second)

	// Blocked by a message in flight: the poll is empty and Stats says why.
	if ds, err := receiveWithin(h, cons, 500*time.Millisecond); err != nil || len(ds) != 0 {
		t.Fatalf("a receive produced %d delivery(ies) (%v) while %q is in flight; a FIFO group holds its later messages", len(ds), err, held.Body)
	}
	stats, err := admin.Stats(t.Context(), name, "s")
	if err != nil {
		t.Fatalf("Admin.Stats: %v", err)
	}
	switch {
	case !stats.Depth.Known || !stats.InFlight.Known:
		t.Fatalf("Admin.Stats reports depth known=%v and in-flight known=%v; a caller with neither number cannot tell a blocked queue from an empty one",
			stats.Depth.Known, stats.InFlight.Known)
	case stats.InFlight.Value == 0:
		t.Fatalf("a receive produced nothing and Admin.Stats reports depth %d with %d in flight: the two answers contradict each other, so this queue is indistinguishable from one holding an available message ",
			stats.Depth.Value, stats.InFlight.Value)
	}

	// And the window lapses with nothing settled. The group is released, so
	// the poll is no longer empty — which is the state that used to report
	// depth 1, in flight 0 and deliver nothing at all.
	h.server.Advance(6 * time.Second)
	if err := held.Ack(); !errors.Is(err, mq.ErrLeaseLost) {
		t.Fatalf("an Ack after the window reported %v, want mq.ErrLeaseLost", err)
	}
	ds, err := receiveWithin(h, cons, 2*time.Second)
	if err != nil || len(ds) == 0 {
		after, serr := admin.Stats(t.Context(), name, "s")
		t.Fatalf("no delivery arrived after the window lapsed (%v): Admin.Stats reports depth %d with %d in flight (%v), so the queue says a message is available and the receive says there is none ",
			err, after.Depth.Value, after.InFlight.Value, serr)
	}
	if err := ds[0].Ack(); err != nil {
		t.Fatalf("Ack of the redelivery: %v", err)
	}
}

// receiveWithin takes whatever arrives inside the budget, without failing the
// test when nothing does: a test about an empty poll has to be able to observe
// one.
func receiveWithin(h *harness, c *mq.ConsumerHandle, budget time.Duration) ([]mq.Delivery, error) {
	ctx, cancel := contextWithTimeout(h.t, budget)
	defer cancel()
	dst := make([]mq.Delivery, 4)
	n, err := c.Receive(ctx, dst)
	if n > 0 {
		return dst[:n], nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return nil, nil
	}
	return nil, err
}

// TestLeaseRunsFromTheReceiveNotTheAdmit pins the lease of a message that
// waited for room in the ring to the ReceiveMessage that returned it.
//
// The service starts every returned message's visibility window when it
// answers. The poller then pushes the answer's messages into the ring one at a
// time, and a full ring blocks that push for as long as nobody fetches. A
// lease read from the clock after the wait outlives the window the service is
// enforcing by the length of the wait, and an Ack inside that surplus deletes
// a receipt the service may already have redelivered: with StaleHandleDeletes
// set, as on the real service, that deletes the message out from under its
// new owner.
//
// MaxMessages is two, so the ring holds two: the first answer fills it and
// the second answer's first push blocks. The clock then moves 25 s of the 30 s
// window before anything is fetched, and every delivery must still say its
// lease ends 30 s after the receive.
func TestLeaseRunsFromTheReceiveNotTheAdmit(t *testing.T) {
	h := open(t, func(c *sq.Config) { c.MaxMessages = 2 })
	name := topic(t, "lease-admit")
	for i := range 4 {
		h.publish(name, &mq.Message{Body: []byte{'0' + byte(i)}})
	}
	received := h.server.Now()
	c := h.consumer(name, 1)
	// Both answers are in: the first is in the ring and the second is held
	// by a poller blocked on its first push.
	waitFor(t, 10*time.Second, "both ReceiveMessage answers", func() bool {
		return h.invisible(name) == 4
	})
	const waited = 25 * time.Second
	h.server.Advance(waited)
	want := received.Add(h.cfg.AckDeadline)
	for _, d := range h.receive(c, 4, 10*time.Second) {
		if got := d.Info().LeaseExpires; got.After(want) {
			t.Errorf("delivery %q: lease expires %v after the receive; the service's window ends %v after it, so the %v this message waited for the ring were counted twice",
				d.Body, got.Sub(received), h.cfg.AckDeadline, got.Sub(want))
		}
	}
}

// TestAnExtensionInFlightDoesNotUndoANacksDelay holds Extend and a requeue
// Nack to the order the service applies them in. ChangeMessageVisibility sets
// the window from the moment the service reads it, so whichever call lands
// last decides when the message is visible again.
//
// The runner's lease scheduler extends a delivery while its handler runs, and
// the handler's Nack can come at any point of that. Extend refused a delivery
// whose settlement was in flight, but a Nack claiming the delivery after that
// check and before the extension reached the service was sent beside it. When
// the extension landed second, the message stayed hidden for the rest of its
// window plus the extension instead of the two seconds the Nack asked for. The
// extension holds the delivery until its call has returned, and the Nack waits
// for it, so the Nack's window is the last one set.
func TestAnExtensionInFlightDoesNotUndoANacksDelay(t *testing.T) {
	api := &heldExtension{
		Server:  sqsfake.New(sqsfake.Options{StaleHandleDeletes: true}),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	h := openOver(t, api, api.Server, func(c *sq.Config) { c.Settle = flush.Immediate })
	name := topic(t, "extend-nack")
	h.publish(name, &mq.Message{Body: []byte("requeued")})
	cons := h.consumer(name, 1)
	d := h.receiveOne(cons, 10*time.Second)

	extended := make(chan error, 1)
	go func() { extended <- d.Extend(time.Minute) }()
	<-api.entered
	nacked := make(chan error, 1)
	go func() { nacked <- d.Nack(mq.NackDelay(2 * time.Second)) }()
	select {
	case err := <-nacked:
		t.Errorf("the Nack returned (%v) while the extension was still on its way to the service, so its "+
			"visibility change went first", err)
		nacked <- err
	case <-time.After(100 * time.Millisecond):
	}
	close(api.release)
	if err := <-extended; err != nil {
		t.Fatalf("Extend: %v", err)
	}
	if err := <-nacked; err != nil {
		t.Fatalf("Nack: %v", err)
	}
	// The consumer's poller takes the message the moment it is visible, so the
	// redelivery is what shows it.
	h.server.Advance(3 * time.Second)
	ds, err := receiveWithin(h, cons, 2*time.Second)
	if err != nil || len(ds) == 0 {
		t.Fatalf("nothing was delivered 3s after Nack(NackDelay(2s)) (%v), and the queue holds %d message(s) "+
			"invisible: the extension's window replaced the Nack's delay", err, h.invisible(name))
	}
	if err := ds[0].Ack(); err != nil {
		t.Fatalf("Ack of the redelivery: %v", err)
	}
}

// heldExtension is the fake with each single ChangeMessageVisibility, which
// is the call Extend makes, held on its way to the service until the test lets
// it go. The first one says it has arrived by closing entered.
type heldExtension struct {
	*sqsfake.Server
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (h *heldExtension) ChangeMessageVisibility(ctx context.Context, in *sqs.ChangeMessageVisibilityInput, opts ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error) {
	h.once.Do(func() { close(h.entered) })
	<-h.release
	return h.Server.ChangeMessageVisibility(ctx, in, opts...)
}

// receiveCeiling is the fake with the service's ceiling on a message's
// visibility, which the fake does not model: the service refuses a visibility
// change whose timeout, added to the time since the receive, passes twelve
// hours, as InvalidParameterValue and the sender's fault, per entry of a
// batch. Extend already refuses what would pass it
// (TestExtendRefusesWhatWouldPassTwelveHoursFromTheReceive).
type receiveCeiling struct {
	*sqsfake.Server
	mu       sync.Mutex
	received map[string]time.Time
}

func (c *receiveCeiling) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, opts ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	out, err := c.Server.ReceiveMessage(ctx, in, opts...)
	if err == nil {
		now := c.Now()
		c.mu.Lock()
		for _, m := range out.Messages {
			c.received[aws.ToString(m.ReceiptHandle)] = now
		}
		c.mu.Unlock()
	}
	return out, err
}

func (c *receiveCeiling) ChangeMessageVisibilityBatch(ctx context.Context, in *sqs.ChangeMessageVisibilityBatchInput, opts ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	now := c.Now()
	out := &sqs.ChangeMessageVisibilityBatchOutput{}
	var pass []types.ChangeMessageVisibilityBatchRequestEntry
	for _, e := range in.Entries {
		c.mu.Lock()
		at, ok := c.received[aws.ToString(e.ReceiptHandle)]
		c.mu.Unlock()
		if ok && now.Sub(at)+time.Duration(e.VisibilityTimeout)*time.Second > sq.MaxVisibility {
			out.Failed = append(out.Failed, types.BatchResultErrorEntry{
				Id: e.Id, Code: aws.String("InvalidParameterValue"), SenderFault: true,
				Message: aws.String("Value " + strconv.Itoa(int(e.VisibilityTimeout)) + " for parameter " +
					"VisibilityTimeout is invalid. Reason: Total VisibilityTimeout for the message is beyond " +
					"the limit [43200 seconds]."),
			})
			continue
		}
		pass = append(pass, e)
	}
	if len(pass) > 0 {
		got, err := c.Server.ChangeMessageVisibilityBatch(ctx,
			&sqs.ChangeMessageVisibilityBatchInput{QueueUrl: in.QueueUrl, Entries: pass}, opts...)
		if err != nil {
			return nil, err
		}
		out.Successful = got.Successful
		out.Failed = append(out.Failed, got.Failed...)
	}
	return out, nil
}

// TestNackWithADelayPastTwelveHoursFromTheReceiveIsUnsupported is the bound of
// a delayed Nack measured where the service measures it: from the receive,
// as Extend's is. The driver refused only a delay longer than twelve hours on
// its own, and sent a delay of twelve hours, or a shorter one ending more than
// twelve hours after the receive. The service refused it as
// InvalidParameterValue, which the driver reported as InvalidArgument, so Run
// offered the same delay twice more and abandoned the delivery, and the
// message came back only when its window closed, at a time nobody chose. It
// is refused with ErrUnsupported before anything is sent, which leaves the
// delivery settleable, and Run then holds the delivery for the delay itself
// (from root v1.1.3; before it, it fell back to an immediate requeue). A delay
// that ends inside the twelve hours is sent as before.
func TestNackWithADelayPastTwelveHoursFromTheReceiveIsUnsupported(t *testing.T) {
	newAPI := func() *receiveCeiling {
		return &receiveCeiling{Server: sqsfake.New(sqsfake.Options{StaleHandleDeletes: true}), received: map[string]time.Time{}}
	}
	for _, tc := range []struct {
		name           string
		elapsed, delay time.Duration
		refused        bool
	}{
		{"twelve hours", 2 * time.Second, sq.MaxVisibility, true},
		{"a shorter delay that ends past them", time.Hour, sq.MaxVisibility - 30*time.Minute, true},
		{"a delay that ends inside them", time.Hour, sq.MaxVisibility - 2*time.Hour, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := newAPI()
			h := openOver(t, api, api.Server, func(c *sq.Config) { c.AckDeadline = 2 * time.Hour })
			name := topic(t, "nack-receive-ceiling")
			h.publish(name, &mq.Message{Body: []byte("m")})
			cons := h.consumer(name, 4)
			d := h.receiveOne(cons, 5*time.Second)
			api.Advance(tc.elapsed)
			err := d.Nack(mq.NackDelay(tc.delay))
			if !tc.refused {
				if err != nil {
					t.Fatalf("Nack(NackDelay(%v)) %v after the receive = %v; it ends inside the twelve hours",
						tc.delay, tc.elapsed, err)
				}
				return
			}
			if !errors.Is(err, mq.ErrUnsupported) {
				t.Fatalf("Nack(NackDelay(%v)) %v after the receive = %v (code %v), want ErrUnsupported: the "+
					"service refuses a visibility that ends more than twelve hours after the receive",
					tc.delay, tc.elapsed, err, mq.CodeOf(err))
			}
			// The refusal settled nothing, so the delivery can still be
			// requeued at once.
			if err := d.Nack(); err != nil {
				t.Fatalf("the immediate Nack after the refused delayed one: %v", err)
			}
			if err := h.receiveOne(cons, 5*time.Second).Ack(); err != nil {
				t.Fatalf("Ack of the redelivery: %v", err)
			}
		})
	}

	t.Run("Run holds it", func(t *testing.T) {
		if v, ok := linkedRootRelease(t); ok && releaseBefore(v, "v1.1.3") {
			t.Skipf("root module %s requeues a delay the driver refuses at once; from v1.1.3 Run holds it", v)
		}
		api := newAPI()
		h := openOver(t, api, api.Server, func(c *sq.Config) { c.AckDeadline = time.Hour })
		name := topic(t, "nack-receive-ceiling-run")
		h.publish(name, &mq.Message{Body: []byte("m")})
		cons := h.consumer(name, 4)
		var calls atomic.Int32
		runCtx, stop := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			done <- cons.Run(runCtx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
				if calls.Add(1) == 1 {
					api.Advance(2 * time.Second)
					return mq.RetryAfter(errors.New("not yet"), sq.MaxVisibility)
				}
				return nil
			}))
		}()
		deadline := time.Now().Add(5 * time.Second)
		for calls.Load() < 1 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		// Held: the message stays invisible, the refusal is the one
		// settlement failure, and the handler is not called again.
		time.Sleep(200 * time.Millisecond)
		if n, st := h.invisible(name), cons.Stats(); calls.Load() != 1 || n != 1 || st.SettleFailures != 1 || st.InFlight != 1 {
			t.Errorf("while Run held the delivery the handler ran %d time(s), %d message(s) were invisible and "+
				"Stats were %+v, want one call, the message invisible and in flight and one settlement failure",
				calls.Load(), n, st)
		}
		// Run requeues it at once as it stops.
		stop()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Run returned %v, want context.Canceled", err)
		}
		if st := cons.Stats(); st.Nacked != 1 || st.InFlight != 0 {
			t.Errorf("after Run stopped Stats were %+v, want the held delivery requeued", st)
		}
		// The source goes on polling, so the requeued message comes straight
		// back to it rather than waiting out the delay.
		if err := h.receiveOne(cons, 5*time.Second).Ack(); err != nil {
			t.Fatalf("Ack of the redelivery: %v", err)
		}
	})
}

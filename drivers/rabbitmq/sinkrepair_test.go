package rabbitmq_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
	"github.com/iqhive/iqmq/internal/rabbit/confirm"
)

// The publisher's repair route, and the health answer that
// goes with it,.
//
// A CHANNEL exception leaves the connection up, so the supervision loop never
// runs and the dial loop -- which is the only thing that ever attached a sink
// -- never re-attaches it. The sink's loop detached on the close notification
// and returned, and that was the end of the publisher: every Publish from then
// on was refused Unavailable and Retryable with a message naming a dial loop
// that was not running, for ever, while Health answered Ready. Probed against
// the fake before the fix, a `PRECONDITION_FAILED` on the publisher's channel
// was followed by 296 refusals in three seconds with one connection open and
// no recovery at all.

// TestCriticalAPublisherRepairsItsOwnChannelException is the defect itself: one
// exception, one repair, and a publisher that works again.
//
// The counts are exact rather than "more than none". "The publisher works
// again" is also true of a driver that attached TWO channels, which is the orphan reached from this route -- the broker would go on
// confirming tags on a channel whose confirms resolve the other channel's
// publications. So the assertion is on the number of channels the broker was
// asked to open and on the repair counter, both of which are one.
func TestCriticalAPublisherRepairsItsOwnChannelException(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	// Not armed: this dialler is here only for its count of channel opens,
	// which the broker's own view cannot give -- `Broker.Channels` lists the
	// channels that are OPEN, and a repair closes the one it declared on.
	dialer := newChannelGateDialer(t, broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	pub := publishOn(t, cl, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatalf("publishing before the exception: %v", err)
	}
	b := backendOf(t, cl)
	opens := dialer.opens.Load()
	repairs, restores := rq.ChannelRepairsForTest(b), rq.RestoresForTest(b)

	// A channel exception: the broker closes this one channel and leaves the
	// connection alone. A publication to an exchange somebody deleted reaches
	// exactly this state on a real broker.
	publisherChannel(t, broker).CloseWith(&amqp.Error{
		Code: amqp.PreconditionFailed, Reason: "unknown delivery tag", Server: true,
	})
	waitFor(t, 10*time.Second, func() bool { return rq.ChannelRepairsForTest(b) > repairs })
	waitFor(t, 10*time.Second, func() bool { return cl.Health().State == mq.HealthReady })
	broker.Sync()

	if got := rq.ChannelRepairsForTest(b) - repairs; got != 1 {
		t.Fatalf("the exception was repaired %d times, want exactly 1: a second attach orphans the first "+
			"channel and its confirms then resolve the second channel's publications ", got)
	}
	if n := rq.RestoresForTest(b) - restores; n != 0 {
		t.Fatalf("the dial loop restored the client %d more time(s): a channel exception leaves the connection "+
			"up and must not cost a reconnection", n)
	}
	if n := len(broker.Connections()); n != 1 {
		t.Fatalf("the client holds %d connections, want 1: the repair re-dialled", n)
	}
	// One channel for the topology and one to publish on, which is what a
	// single `sink.attach` opens. Four would be two attaches.
	if got := dialer.opens.Load() - opens; got != 2 {
		t.Fatalf("the repair opened %d channels, want 2 (one for the topology, one to publish on): anything "+
			"more is a second attach", got)
	}
	if got := confirmingChannels(broker); got != 1 {
		t.Fatalf("%d publisher confirm channels are open after the repair, want 1: a second one is an orphan "+
			"the broker goes on confirming tags on", got)
	}
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("after")}); err != nil {
		t.Fatalf("publishing after the repair: %v -- the publisher never recovered from a channel exception, "+
			"which is what the specification is about", err)
	}
}

// TestCriticalAPublisherRepairDoesNotRaceARedial is the close-vs-redial half.
//
// A lost CONNECTION closes every channel on it, so the sink's own loop gets a
// close notification for a channel the supervision loop has ALREADY detached
// and is about to replace. The generation has not moved at that point --
// `Backend.detachChildren` does not bump it -- so a repair keyed on the
// generation alone would fire here, attach a second channel beside the one the
// dial loop is installing, and leave the publisher with two channels and two
// confirm trackers: the orphan, reached from the repair route
// instead of from a late open.
//
// The interleaving is arranged and not raced for. The declaration gate parks
// the dial loop inside its topology replay, which is strictly AFTER
// `detachChildren` and strictly BEFORE the re-attach; the dialler holds the
// first connection's channel-close notifications until then, so the sink's
// loop reads its notification in exactly that window.
func TestCriticalAPublisherRepairDoesNotRaceARedial(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer, deliverLateCloses := holdChannelCloses(broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cfg.ReconnectBase = time.Millisecond
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	pub := publishOn(t, cl, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatalf("publishing before the outage: %v", err)
	}
	b := backendOf(t, cl)
	restores, repairs := rq.RestoresForTest(b), rq.ChannelRepairsForTest(b)
	declined := rq.DeclinedClosesForTest(b)

	gate := broker.HoldDeclarations()
	t.Cleanup(gate.Release)
	broker.LastConnection().CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "restart", Server: true})
	// The dial loop is now inside the replay: it has detached every handle,
	// dialled, installed the new connection and not yet re-attached anything.
	waitFor(t, 10*time.Second, func() bool { return gate.Parked() > 0 })

	// Only now does the publisher's own close notification reach its loop.
	deliverLateCloses()
	waitFor(t, 10*time.Second, func() bool { return rq.DeclinedClosesForTest(b) > declined })
	if got := rq.ChannelRepairsForTest(b) - repairs; got != 0 {
		t.Fatalf("the publisher repaired its channel %d time(s) while the dial loop was mid-replay: the "+
			"supervision loop had already claimed that loss, and a second attach here is the orphan of "+
			"", got)
	}

	gate.Release()
	waitFor(t, 10*time.Second, func() bool { return rq.RestoresForTest(b) > restores })
	waitFor(t, 10*time.Second, func() bool { return cl.Health().State == mq.HealthReady })
	broker.Sync()
	if got := confirmingChannels(broker); got != 1 {
		t.Fatalf("the publisher holds %d open confirm channels after the reconnection, want 1", got)
	}
	if err := publishRetrying(t.Context(), pub, "after"); err != nil {
		t.Fatalf("publishing after the reconnection: %v", err)
	}
}

// TestCriticalAPublisherRepairRacingCloseInstallsNothing puts the repair and
// [sink.Close] in the one order that can go wrong, and holds them there.
//
// The repair runs on the sink's own loop goroutine, which is registered in the
// sink's WaitGroup, and it performs I/O: it opens a channel for the topology
// and another to publish on. So a Close that arrives while the first of those
// is in flight meets an attach that is past its early `isClosed` check. If the
// install section were not that check's second home, the
// attach would install a channel on a closed sink -- one nothing will ever
// close, because `b.forget` has already dropped the handle -- and call
// `wg.Add` while Close is inside `wg.Wait`.
//
// The dialler parks the repair's first channel open, so the order is arranged
// rather than won: Close is entered, and only then is the attach let through.
//
// The attach runs on one of the backend's closers and not on the loop
// goroutine since hunt 10 (ra10-7), so Close no longer waits for it: it
// returns while the attach is parked, and the attach then finds the sink
// closed.
func TestCriticalAPublisherRepairRacingCloseInstallsNothing(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer := newChannelGateDialer(t, broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	pub := publishOn(t, cl, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatalf("publishing before the exception: %v", err)
	}

	dialer.arm()
	publisherChannel(t, broker).CloseWith(&amqp.Error{
		Code: amqp.PreconditionFailed, Reason: "unknown delivery tag", Server: true,
	})
	// The repair is inside `sink.attach`, parked on its first channel open.
	dialer.waitReached(t)
	if got := confirmingChannels(broker); got != 0 {
		t.Fatalf("%d publisher confirm channels are open while the repair is still opening its first channel, "+
			"want 0", got)
	}

	closed := make(chan error, 1)
	go func() { closed <- pub.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("closing the publisher while its repair was in flight: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return while the repair's attach was parked: it waits for the loop goroutine, " +
			"and that goroutine waited for the attach")
	}
	// Close has dropped the handle by now, so this is not the `!isClosed()`
	// guard in `sink.detached`, which only a handle still closing reaches:
	// TestCriticalAClosingPublisherIsNotReportedDetached holds that one.
	if st := cl.Health().State; st != mq.HealthReady {
		t.Fatalf("the client reports %v while its one publisher's repair is still parked after Close, want "+
			"ready: a closed handle is nobody's problem", st)
	}
	// The attach resumes in a closed sink: it closes the channel it declared
	// on and then the one it opened to publish on, at the install, which is
	// its last step.
	closes := dialer.closes.Load()
	dialer.release()
	waitFor(t, 10*time.Second, func() bool { return dialer.closes.Load() >= closes+2 })
	broker.Sync()
	if got := confirmingChannels(broker); got != 0 {
		t.Fatalf("%d publisher confirm channels are still open after Close, want 0: the repair installed a "+
			"channel on a closed sink, and nothing will ever close it ", got)
	}
	if st := cl.Health().State; st != mq.HealthReady {
		t.Fatalf("the client reports %v after its one publisher was closed, want ready: a closed handle is not "+
			"a detached one", st)
	}
}

// TestCriticalAClosingPublisherIsNotReportedDetached is the `!isClosed()` guard
// in `sink.detached`, read while a publisher's Close waits for its channel's
// close: the sink is closed, has no channel and is still among the client's
// handles, and a handle on its way out is nobody's problem. Reporting it
// detached makes every Close look like a fault for as long as the broker
// takes to answer. The dialler holds the channel's close, so the window is
// held open rather than sampled. The test that read the guard while a repair
// held Close (TestCriticalAPublisherRepairRacingCloseInstallsNothing) lost that
// window when the repair moved off the publisher's goroutine (review 11, N2).
func TestCriticalAClosingPublisherIsNotReportedDetached(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer := newChannelGateDialer(t, broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	b := backendOf(t, cl)
	pub := publishOn(t, cl, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatal(err)
	}

	dialer.armClose()
	closed := make(chan error, 1)
	go func() { closed <- pub.Close() }()
	dialer.waitCloseReached(t)
	waitFor(t, 10*time.Second, func() bool { return rq.ClosingSinksForTest(b) > 0 })
	if st := cl.Health().State; st != mq.HealthReady {
		t.Errorf("the client reports %v while its one publisher is closing, want ready: a handle on its way "+
			"out is nobody's problem", st)
	}
	dialer.releaseClose()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("closing the publisher: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return once its channel's close was let through")
	}
}

// TestCriticalAPublisherWithNoChannelIsNotReady is.
//
// Health is the state machine of the CONNECTION, and a channel exception does
// not touch the connection -- so a client whose only publisher had lost its
// channel answered Ready while refusing every publication with CodeUnavailable.
// That is the one pair of answers a caller cannot act on: Ready says "use me",
// and the publisher's own error said "the driver's own dial loop is retrying",
// which was not happening either.
//
// The window is HELD OPEN by parking the repair's first channel open, rather
// than sampled between the exception and the repair, so the assertion is about
// the state and not about who won a race.
func TestCriticalAPublisherWithNoChannelIsNotReady(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer := newChannelGateDialer(t, broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	pub := publishOn(t, cl, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatalf("publishing before the exception: %v", err)
	}
	if st := cl.Health().State; st != mq.HealthReady {
		t.Fatalf("the client reports %v before anything went wrong, want ready", st)
	}

	dialer.arm()
	publisherChannel(t, broker).CloseWith(&amqp.Error{
		Code: amqp.PreconditionFailed, Reason: "unknown delivery tag", Server: true,
	})
	dialer.waitReached(t)

	snap := cl.Health()
	if snap.State == mq.HealthReady {
		t.Fatal("the client reports ready while its only publisher has no channel and refuses every " +
			"publication: Ready is the one state a caller acts on, and answering it here is the defect " +
			"The specification is about")
	}
	if snap.Err == nil {
		t.Fatalf("health reports %v with no reason: the specification asks a degraded client to say why", snap.State)
	}
	// The refusal a publication meets in this window says what is true, and
	// not that a dial loop is retrying: none is.
	perr := pub.Publish(t.Context(), &mq.Message{Body: []byte("during")})
	if perr == nil {
		t.Fatal("a publication succeeded although the publisher has no channel")
	}
	var oe *mq.OpError
	if !errors.As(perr, &oe) || !oe.Retryable || oe.Code != mq.CodeUnavailable {
		t.Fatalf("the refusal is %v, want a retryable CodeUnavailable", perr)
	}
	if contains(perr.Error(), "dial loop") {
		t.Fatalf("the refusal blames the dial loop: %v. A channel exception leaves the connection up, so no "+
			"dial loop is running and the caller is told to wait for something that is not happening", perr)
	}

	dialer.release()
	waitFor(t, 10*time.Second, func() bool { return cl.Health().State == mq.HealthReady })
	if err := publishRetrying(t.Context(), pub, "after"); err != nil {
		t.Fatalf("publishing after the repair: %v", err)
	}
}

// TestCriticalAForeignConsumerCancelDoesNotStrandThePump is the fourth pump exit that skipped the channel's close notification.
//
// The pump is the only reader of `lost`, so every exit has to be one the close
// has already been answered on -- that is the rule, and three
// exits were fixed to obey it. The `basic.cancel` branch was not: it returned
// on ANY cancel notification, including one naming a consumer tag this source
// never registered, and a pump that returns on one leaves the source holding a
// channel whose exception nothing will ever repair.
//
// One channel carries one consumer here, so a foreign tag takes a broker that
// cancels by a name it was not given. The pump does not have to be right about
// that to be safe, and the test injects one through the channel the library's
// own `NotifyCancel` listener is registered on.
func TestCriticalAForeignConsumerCancelDoesNotStrandThePump(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer := &cancelInjectingDialer{inner: broker.Dialer()}
	cfg := base()
	declaring(&cfg)
	cfg.ReconnectBase = time.Millisecond
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	cons := consumeOn(t, cl, "orders", "a")
	if _, err := broker.Publish("", "orders.a", amqp.Publishing{Body: []byte("first")}); err != nil {
		t.Fatal(err)
	}
	if d := receiveOne(t, cons); d.Ack() != nil {
		t.Fatal("acknowledging the first delivery failed")
	}
	b := backendOf(t, cl)

	// A `basic.cancel` for a consumer this source never registered, and then
	// the wait that makes the order the defect needs: the pump has READ it
	// before the channel exception below is armed. Without that wait the pump
	// could answer the exception first and the test would pass on a driver
	// that returns on a foreign cancel.
	if !dialer.injectCancel("iqmq-somebody-elses-consumer") {
		t.Fatal("no cancel listener was registered, so nothing was injected")
	}
	waitFor(t, 10*time.Second, dialer.cancelsDrained)

	// The pump has to still be reading its channel's close notification, which
	// is only observable through what that notification does: repair the
	// channel.
	repairs := rq.ChannelRepairsForTest(b)
	consumerChannel(t, broker).CloseWith(&amqp.Error{
		Code: amqp.PreconditionFailed, Reason: "unknown delivery tag", Server: true,
	})
	waitFor(t, 10*time.Second, func() bool { return rq.ChannelRepairsForTest(b) > repairs })

	if _, err := broker.Publish("", "orders.a", amqp.Publishing{Body: []byte("second")}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dst := make([]mq.Delivery, 1)
	n, err := cons.Receive(ctx, dst)
	if err != nil || n != 1 || string(dst[0].Body) != "second" {
		t.Fatalf("after a cancel naming another consumer: n=%d err=%v -- the pump returned on a cancel that "+
			"was not its own, so nobody read the channel's close notification and the source was stranded "+
			"", n, err)
	}
	_ = dst[0].Ack()
}

// TestCriticalHealthDoesNotWaitForAPublicationInFlight is the hazard the
// derived health answer of the specification would otherwise have created.
//
// `sink.admit` holds a lock across the socket write -- the tag, the encode and
// the write are one critical section, and they have to be -- so a Health that
// read `s.ch` under that lock would wait for the write. Under
// `connection.blocked` the broker STOPS READING from a publishing connection,
// so the write blocks for as long as the alarm lasts, and Health is the only
// thing that can explain the stall (`Backend.onBlocked` exists for
// exactly that). Reading a lock under a socket write is how a status call
// becomes an I/O call.
//
// The publication is parked inside `PublishWithContext` and stays parked until
// Health has answered, so a Health that took the lock does not return slowly
// here -- it does not return at all, and the test says so instead of timing
// anything.
func TestCriticalHealthDoesNotWaitForAPublicationInFlight(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer := newChannelGateDialer(t, broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	pub := publishOn(t, cl, "orders")

	dialer.armPublish()
	published := make(chan error, 1)
	go func() { published <- pub.Publish(t.Context(), &mq.Message{Body: []byte("held")}) }()
	dialer.waitPublishReached(t)

	answered := make(chan mq.HealthSnapshot, 1)
	go func() { answered <- cl.Health() }()
	select {
	case snap := <-answered:
		if snap.State != mq.HealthReady {
			t.Fatalf("health answered %v while a publication was in flight, want ready: the publisher has its "+
				"channel, and a write in progress is not a degraded client", snap.State)
		}
	case <-time.After(10 * time.Second):
		dialer.releasePublish()
		t.Fatal("Health did not answer while a publication was parked in the socket write: it is reading the " +
			"sink's state under a lock `admit` holds across that write, so a broker under a memory alarm " +
			"would hang the one call that explains the stall ")
	}

	dialer.releasePublish()
	if err := <-published; err != nil {
		t.Fatalf("the held publication failed once released: %v", err)
	}
}

// TestCriticalAReturnIsNotLostBehindABlockedWrite holds the notification loop
// clear of a socket write that does not finish.
//
// Under `connection.blocked` the broker stops reading, so a publication's
// write blocks for as long as the alarm lasts, while confirms and returns for
// EARLIER publications keep arriving. `admit` used to hold the sink's lock
// across that write, and the loop needs the same lock to apply a confirm, so
// it parked on its first notification. The return channel is unbuffered on
// purpose, and the library abandons a send it cannot make within its timeout:
// the next `basic.return` was dropped, the ack behind it was buffered, and a
// message the broker had thrown away was reported Confirmed once the write
// finished.
//
// The fake reproduces both halves: a held write, and a dispatcher whose
// frames for the publisher queue up behind a consumer that is not reading, so
// that they all arrive while the write is held. The notification timeout is
// short so that an abandoned send happens in milliseconds.
func TestCriticalAReturnIsNotLostBehindABlockedWrite(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{ConsumeBuffer: 1, NotifyTimeout: 100 * time.Millisecond})
	t.Cleanup(func() { _ = broker.Close() })
	dialer := newChannelGateDialer(t, broker.Dialer())
	cfg := base()
	mandating(&cfg)
	cfg.ConfirmKind, cfg.ConfirmWindow = confirm.Async, 8
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	closeBounded(t, cl)
	// No queue is bound to the topic, so every publication is returned and
	// then acked.
	pub := publishOn(t, cl, "orders")

	// A consumer on the same connection that reads nothing: its second
	// delivery parks the connection's dispatcher until the test reads.
	raw, err := backendOf(t, cl).Conn().Channel()
	if err != nil {
		t.Fatalf("opening a raw channel: %v", err)
	}
	if _, err := raw.QueueDeclare("stall", false, true, false, false, nil); err != nil {
		t.Fatalf("declaring the stall queue: %v", err)
	}
	stalled, err := raw.ConsumeWithContext(t.Context(), "stall", "stall", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("consuming the stall queue: %v", err)
	}
	for range 2 {
		if _, err := broker.Publish("", "stall", amqp.Publishing{Body: []byte("stall")}); err != nil {
			t.Fatal(err)
		}
	}

	outcomes := make(chan error, 3)
	publish := func(body string) error {
		return pub.PublishAsync(t.Context(), &mq.Message{Body: []byte(body)},
			func(r mq.PublishResult) { outcomes <- r.Err })
	}
	for _, body := range []string{"X", "A"} {
		if err := publish(body); err != nil {
			t.Fatalf("publishing %s: %v", body, err)
		}
	}
	dialer.armPublish()
	published := make(chan error, 1)
	go func() { published <- publish("B") }()
	dialer.waitPublishReached(t)

	// X's and A's returns and acks reach the publisher now, with B's write
	// still held.
	<-stalled
	<-stalled
	broker.Sync()
	dialer.releasePublish()
	if err := <-published; err != nil {
		t.Fatalf("publishing B: %v", err)
	}
	for range 3 {
		select {
		case err := <-outcomes:
			if code := mq.CodeOf(err); err == nil || code != mq.CodeNotFound {
				t.Fatalf("an unroutable publication completed with %v (code %v), want the broker's return: its "+
					"basic.return was abandoned while the notification loop waited behind a held write", err, code)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a publication never completed")
		}
	}
}

// confirmingChannels is how many open publisher channels the broker holds: in
// confirm mode, with no consumer on them.
func confirmingChannels(b *rabbitfake.Broker) int {
	n := 0
	for _, ch := range b.Channels() {
		if ch.IsConfirming() && len(ch.Consumers()) == 0 && !ch.IsClosed() {
			n++
		}
	}
	return n
}

// channelGateDialer parks ONE `Conn.Channel()` call, the next one after it is
// armed, until a test releases it.
//
// It is how a test stands inside `sink.attach`: between the detach that made
// the sink channel-less and the install that gives it one again, which is the
// state the publisher spends every repair in and the state
// and the specification are about. The declaration gate cannot hold that window, because
// a repair re-declares nothing -- the topology ledger already knows this
// publisher's exchange, so `Backend.ensure` issues no frame at all.
type channelGateDialer struct {
	inner client.Dialer
	// abandon is the test's own context, and it is how a parked channel open
	// frees itself when the test body ends -- on a FAILURE as much as on a
	// pass. A release registered as a cleanup cannot do it: cleanups run LIFO
	// and `publishOn` registers a `pub.Close` of its own, `sink.Close` waits
	// for the loop goroutine, and the loop goroutine is the one parked here.
	// So the close ran first and waited for a goroutine only a later cleanup
	// could free, and a failing run hung until the package timed out. The
	// instrument is part of the code under test, and this one deadlocked
	// exactly when it had something to report.
	abandon context.Context
	// pubArmed, pubReached and pubReleased are the same gate on a
	// `basic.publish` instead of a channel open, which is where the driver
	// holds the sink's publish-order lock across a socket write.
	pubArmed    atomic.Bool
	pubReached  chan struct{}
	pubReleased chan struct{}
	pubHit      sync.Once
	pubFreed    sync.Once
	// refuse is how many of the next channel opens fail, which is how a test
	// makes the one-shot repair's attach FAIL.
	refuse atomic.Int64
	// opens counts every channel this client has asked for, which is what
	// says how many times an attach ran: the broker lists the channels that
	// are open, and an attach closes the one it declared on.
	opens atomic.Int64
	// closes counts every channel this client has closed, which is how a
	// test knows an attach it let through has finished: its last step closes
	// the channel it opened to publish on when the sink closed meanwhile.
	closes atomic.Int64
	// closeArmed, closeReached and closeReleased are the same gate on a
	// channel's close, which is where a handle's Close waits for the broker.
	closeArmed    atomic.Bool
	closeReached  chan struct{}
	closeReleased chan struct{}
	closeHit      sync.Once
	closeFreed    sync.Once
	// asking and declaring are hooks a test runs, on the goroutine that declares,
	// ahead of each question whether an exchange is there and ahead of each
	// declaration.
	asking    atomic.Pointer[func()]
	declaring atomic.Pointer[func()]

	armed    atomic.Pointer[func() bool]
	reached  chan struct{}
	released chan struct{}
	hit      sync.Once
	freed    sync.Once
}

func newChannelGateDialer(t *testing.T, inner client.Dialer) *channelGateDialer {
	t.Helper()
	return &channelGateDialer{
		inner:       inner,
		abandon:     t.Context(),
		reached:     make(chan struct{}),
		released:    make(chan struct{}),
		pubReached:  make(chan struct{}),
		pubReleased: make(chan struct{}),

		closeReached:  make(chan struct{}),
		closeReleased: make(chan struct{}),
	}
}

func (d *channelGateDialer) arm() { d.armWhen(func() bool { return true }) }

// armWhen is [channelGateDialer.arm] for the first channel open at which parks
// is true.
func (d *channelGateDialer) armWhen(parks func() bool) { d.armed.Store(&parks) }

func (d *channelGateDialer) release() { d.freed.Do(func() { close(d.released) }) }

func (d *channelGateDialer) armClose() { d.closeArmed.Store(true) }

func (d *channelGateDialer) releaseClose() { d.closeFreed.Do(func() { close(d.closeReleased) }) }

// waitCloseReached blocks until the armed channel close has parked.
func (d *channelGateDialer) waitCloseReached(t *testing.T) {
	t.Helper()
	select {
	case <-d.closeReached:
	case <-time.After(10 * time.Second):
		t.Fatal("no channel was closed")
	}
}

// waitReached blocks until the armed channel open has parked.
func (d *channelGateDialer) waitReached(t *testing.T) {
	t.Helper()
	select {
	case <-d.reached:
	case <-time.After(10 * time.Second):
		t.Fatal("no channel was opened after the exception: nothing tried to repair the publisher, which is " +
			"the defect the specification is about")
	}
}

func (d *channelGateDialer) armPublish() { d.pubArmed.Store(true) }

func (d *channelGateDialer) releasePublish() { d.pubFreed.Do(func() { close(d.pubReleased) }) }

// waitPublishReached blocks until the armed publication has parked INSIDE
// `client.Channel.PublishWithContext`, which is where `sink.admit` holds the
// sink's publish-order lock: the tag, the encode and the write are one
// critical section.
func (d *channelGateDialer) waitPublishReached(t *testing.T) {
	t.Helper()
	select {
	case <-d.pubReached:
	case <-time.After(10 * time.Second):
		t.Fatal("no publication reached the channel")
	}
}

func (d *channelGateDialer) Dial(ctx context.Context, urls []string, cfg client.DialConfig) (client.Conn, error) {
	cn, err := d.inner.Dial(ctx, urls, cfg)
	if err != nil {
		return cn, err
	}
	return &channelGateConn{Conn: cn, d: d}, nil
}

type channelGateConn struct {
	client.Conn
	d *channelGateDialer
}

// errRefusedChannel is what a channel open fails with when a test has armed
// [channelGateDialer.refuseChannels]: a broker at `channel_max`, or one that
// refuses the repair's declaration.
var errRefusedChannel = errors.New("test: the broker refuses to open another channel")

// refuseChannels makes the next n channel opens fail, which is how a test
// makes the one-shot repair's attach FAIL and reaches the state the specification is about.
func (d *channelGateDialer) refuseChannels(n int64) { d.refuse.Store(n) }

func (c *channelGateConn) Channel() (client.Channel, error) {
	c.d.opens.Add(1)
	if c.d.refuse.Load() > 0 {
		c.d.refuse.Add(-1)
		return nil, errRefusedChannel
	}
	if parks := c.d.armed.Load(); parks != nil && (*parks)() && c.d.armed.CompareAndSwap(parks, nil) {
		c.d.hit.Do(func() { close(c.d.reached) })
		select {
		case <-c.d.released:
		case <-c.d.abandon.Done():
		}
	}
	ch, err := c.Conn.Channel()
	if err != nil {
		return nil, err
	}
	return &channelGateChannel{Channel: ch, d: c.d}, nil
}

type channelGateChannel struct {
	client.Channel
	d *channelGateDialer
}

func runHook(hook *atomic.Pointer[func()]) {
	if f := hook.Load(); f != nil {
		(*f)()
	}
}

func (ch *channelGateChannel) ExchangeDeclarePassive(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error {
	runHook(&ch.d.asking)
	return ch.Channel.ExchangeDeclarePassive(name, kind, durable, autoDelete, internal, noWait, args)
}

func (ch *channelGateChannel) ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error {
	runHook(&ch.d.declaring)
	return ch.Channel.ExchangeDeclare(name, kind, durable, autoDelete, internal, noWait, args)
}

func (ch *channelGateChannel) QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error) {
	runHook(&ch.d.declaring)
	return ch.Channel.QueueDeclare(name, durable, autoDelete, exclusive, noWait, args)
}

func (ch *channelGateChannel) QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error {
	runHook(&ch.d.declaring)
	return ch.Channel.QueueBind(name, key, exchange, noWait, args)
}

func (ch *channelGateChannel) Close() error {
	ch.d.closes.Add(1)
	if ch.d.closeArmed.CompareAndSwap(true, false) {
		ch.d.closeHit.Do(func() { close(ch.d.closeReached) })
		select {
		case <-ch.d.closeReleased:
		case <-ch.d.abandon.Done():
		}
	}
	return ch.Channel.Close()
}

func (ch *channelGateChannel) PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	if ch.d.pubArmed.CompareAndSwap(true, false) {
		ch.d.pubHit.Do(func() { close(ch.d.pubReached) })
		select {
		case <-ch.d.pubReleased:
		case <-ch.d.abandon.Done():
		}
	}
	return ch.Channel.PublishWithContext(ctx, exchange, key, mandatory, immediate, msg)
}

// cancelInjectingDialer remembers every `NotifyCancel` listener its channels
// register, so that a test can deliver a `basic.cancel` the broker would not
// send: one naming a consumer tag this client never asked for.
type cancelInjectingDialer struct {
	inner client.Dialer
	mu    sync.Mutex
	// cancels are the listeners, in registration order.
	cancels []chan string
}

func (d *cancelInjectingDialer) injectCancel(tag string) bool {
	d.mu.Lock()
	listeners := append([]chan string(nil), d.cancels...)
	d.mu.Unlock()
	for _, c := range listeners {
		select {
		case c <- tag:
		default:
		}
	}
	return len(listeners) > 0
}

// cancelsDrained reports that every injected cancel has been taken off its
// listener, which is the pump having read it.
func (d *cancelInjectingDialer) cancelsDrained() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.cancels {
		if len(c) > 0 {
			return false
		}
	}
	return true
}

func (d *cancelInjectingDialer) Dial(ctx context.Context, urls []string, cfg client.DialConfig) (client.Conn, error) {
	cn, err := d.inner.Dial(ctx, urls, cfg)
	if err != nil {
		return cn, err
	}
	return &cancelInjectingConn{Conn: cn, d: d}, nil
}

type cancelInjectingConn struct {
	client.Conn
	d *cancelInjectingDialer
}

func (c *cancelInjectingConn) Channel() (client.Channel, error) {
	ch, err := c.Conn.Channel()
	if err != nil {
		return nil, err
	}
	return &cancelInjectingChannel{Channel: ch, d: c.d}, nil
}

type cancelInjectingChannel struct {
	client.Channel
	d *cancelInjectingDialer
}

func (ch *cancelInjectingChannel) NotifyCancel(c chan string) chan string {
	ch.d.mu.Lock()
	ch.d.cancels = append(ch.d.cancels, c)
	ch.d.mu.Unlock()
	return ch.Channel.NotifyCancel(c)
}

// TestCriticalAPublicationThatMetADeadChannelStillLeavesTheRepairToTheLoop
// pins the one decision this branch rests on that looks like an oversight:
// `sink.publishFailedLocked` detaches WITHOUT claiming the loss.
//
// The two other detaches claim, and the natural tidy-up -- make every detach
// consistent -- silently reinstates the original defect. amqp091's
// `Channel.shutdown` marks the channel closed BEFORE it broadcasts to its
// NotifyClose listeners, so a publication that runs between those two points
// takes the `publishFailedLocked` path while the sink's loop has not yet seen
// the notification. That is the ORDINARY case when a publisher's own publish
// is what provoked the exception. If that detach claimed, the close
// notification would find the loss taken, decline, and nobody would ever
// attach a channel again.
//
// Every other repair test injects the exception and lets the loop see it
// first, so none of them reaches this ordering. `holdChannelCloses` is what
// arranges it: the channel's close notification is held until after the
// publication has discovered the dead channel (review round 1, rigour-1).
func TestCriticalAPublicationThatMetADeadChannelStillLeavesTheRepairToTheLoop(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer, deliverLateCloses := holdChannelCloses(broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	t.Cleanup(deliverLateCloses)

	pub := publishOn(t, cl, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatalf("publishing before the exception: %v", err)
	}
	b := backendOf(t, cl)
	repairs := rq.ChannelRepairsForTest(b)

	// The channel dies, and its close notification is held, so the sink's loop
	// still believes it has a channel.
	publisherChannel(t, broker).CloseWith(&amqp.Error{
		Code: amqp.PreconditionFailed, Reason: "unknown delivery tag", Server: true,
	})
	broker.Sync()

	// This publication is what discovers the dead channel, so
	// `publishFailedLocked` is the detacher. The client library wrote
	// nothing on the closed channel, so the outcome is not ambiguous: the
	// publication is refused, retryably, as one that finds no channel is.
	perr := pub.Publish(t.Context(), &mq.Message{Body: []byte("into the dead channel")})
	if perr == nil {
		t.Fatal("publishing on a channel the broker had closed succeeded")
	}
	if mq.IsAmbiguous(perr) || !mq.IsRetryable(perr) {
		t.Fatalf("the publication that met the dead channel reported %v, want a retryable refusal: the library wrote nothing", perr)
	}
	if got := rq.ChannelRepairsForTest(b) - repairs; got != 0 {
		t.Fatalf("a publication's own detach repaired the channel %d time(s): the repair belongs to the loop, "+
			"which is the only thing that reads the close notification", got)
	}

	// Now the notification arrives. The loss must still be unclaimed.
	deliverLateCloses()
	waitFor(t, 10*time.Second, func() bool { return rq.ChannelRepairsForTest(b) > repairs })
	if got := rq.ChannelRepairsForTest(b) - repairs; got != 1 {
		t.Fatalf("the exception was repaired %d times, want exactly 1", got)
	}
	waitFor(t, 10*time.Second, func() bool { return cl.Health().State == mq.HealthReady })
	if err := publishRetrying(t.Context(), pub, "after"); err != nil {
		t.Fatalf("the publisher never worked again: %v. A publication that met the dead channel had claimed "+
			"the loss, so the close notification declined it and nothing attached a channel -- which is the "+
			"original defect, reached by the route the specification says must not claim", err)
	}
}

// TestAPublisherWhoseRepairIsComingDoesNotSayItHasFinished publishes between
// the loss of a publisher's channel and the start of its repair.
//
// The publisher knew of its repair only once the repair had started, so a
// publication just before that was told that the repair had failed, not
// retryably, and to close the publisher. Health said the same. Client.Publish
// goes by that answer, and closed a publisher that was about to work again.
func TestAPublisherWhoseRepairIsComingDoesNotSayItHasFinished(t *testing.T) {
	lost := &amqp.Error{Code: amqp.PreconditionFailed, Reason: "test: the channel is lost", Server: true}
	check := func(t *testing.T, cl *mq.Client, err error) {
		t.Helper()
		if !mq.IsRetryable(err) || mq.IsAmbiguous(err) {
			t.Errorf("a publication before the repair started = %v (retryable %v), want a retryable refusal", err, mq.IsRetryable(err))
		}
		if h := cl.Health(); h.Err == nil || contains(h.Err.Error(), "failed") {
			t.Errorf("Health before the repair started = %v (%v), want degraded with a repair to come", h.State, h.Err)
		}
	}

	t.Run("a publication has met the closed channel first", func(t *testing.T) {
		broker := rabbitfake.New(rabbitfake.Config{})
		t.Cleanup(func() { _ = broker.Close() })
		dialer, deliverCloses := holdChannelCloses(broker.Dialer())
		cfg := base()
		declaring(&cfg)
		cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
		if err != nil {
			t.Fatalf("opening a client over the fake broker: %v", err)
		}
		t.Cleanup(func() { _ = cl.Close() })
		t.Cleanup(deliverCloses)
		pub := publishOn(t, cl, "orders")
		publisherChannel(t, broker).CloseWith(lost)
		broker.Sync()
		if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("first")}); !mq.IsRetryable(err) {
			t.Fatalf("the publication that met the closed channel = %v, want a retryable refusal", err)
		}
		check(t, cl, pub.Publish(t.Context(), &mq.Message{Body: []byte("second")}))
		deliverCloses()
		if err := publishRetrying(t.Context(), pub, "third"); err != nil {
			t.Fatalf("publishing once the channel was repaired: %v", err)
		}
	})

	t.Run("the loss is answering the publications it caught", func(t *testing.T) {
		broker, cl := openFakeWith(t, rabbitfake.Config{Confirms: rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual}}, declaring)
		pub := publishOn(t, cl, "orders")
		answered := make(chan struct{})
		err := pub.PublishAsync(t.Context(), &mq.Message{Body: []byte("first")}, func(r mq.PublishResult) {
			defer close(answered)
			if !mq.IsAmbiguous(r.Err) {
				t.Errorf("the publication the loss caught = %v, want ambiguous", r.Err)
			}
			check(t, cl, pub.Publish(t.Context(), &mq.Message{Body: []byte("second")}))
		})
		if err != nil {
			t.Fatal(err)
		}
		publisherChannel(t, broker).CloseWith(lost)
		select {
		case <-answered:
		case <-time.After(5 * time.Second):
			t.Fatal("the publication the loss caught was not answered")
		}
	})
}

// TestAReconnectionThatCannotRestoreAPublisherEndsItsRepair loses the connection
// while a publisher waits for the repair of its channel, and has the new one
// refuse the publisher, because somebody has declared the exchange with another
// type. Nothing repairs the publisher after that, and a publication that was
// told to try again would be told so for good.
func TestAReconnectionThatCannotRestoreAPublisherEndsItsRepair(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer, deliverCloses := holdChannelCloses(broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	t.Cleanup(deliverCloses)
	pub := publishOn(t, cl, "orders")
	conn, op := broker.LastConnection(), operatorOn(t, broker)
	publisherChannel(t, broker).CloseWith(&amqp.Error{Code: amqp.PreconditionFailed, Reason: "test: the channel is lost", Server: true})
	broker.Sync()
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("first")}); !mq.IsRetryable(err) {
		t.Fatalf("the publication that met the closed channel = %v, want a retryable refusal", err)
	}
	if err := op.ExchangeDelete("orders", false, false); err != nil {
		t.Fatal(err)
	}
	if err := op.ExchangeDeclare("orders", amqp.ExchangeFanout, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	conn.CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "the node restarted", Server: true})
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		err := pub.Publish(t.Context(), &mq.Message{Body: []byte("second")})
		if mq.CodeOf(err) == mq.CodeUnavailable && !mq.IsRetryable(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a publication 5 s after the connection was lost = %v (retryable %v), want one that says the publisher "+
				"has finished", err, mq.IsRetryable(err))
		}
	}
}

// TestCriticalAPublisherWhoseRepairFailedSaysSoAndStopsBlaming is the state the one-shot repair leaves behind when it does not work.
//
// `sink.attach` is called from the open, from this repair and from the dial
// loop. `Publish` is none of them, and a channel that is already gone sends no
// second close notification, so a repair that fails is the END of the
// publisher until the CONNECTION is replaced -- which, on a channel exception,
// may be never. `errDetached` told that caller "the driver re-attaches it in
// the background": the same lie removed, narrowed from
// "always" to "after a failed repair", and measured at 1,831 refusals in two
// seconds with the broker healthy.
//
// So the assertions are the three a caller acts on: the refusal is NOT
// retryable (a retry fails identically, and telling a caller to spin is the
// original defect), it says what to do instead, and Health says the client
// will not mend itself.
func TestCriticalAPublisherWhoseRepairFailedSaysSoAndStopsBlaming(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer := newChannelGateDialer(t, broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	pub := publishOn(t, cl, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatalf("publishing before the exception: %v", err)
	}
	b := backendOf(t, cl)
	repairs := rq.ChannelRepairsForTest(b)

	// The repair's channel opens all fail, which is a broker at `channel_max`
	// or one that refuses the declaration -- the driver page's own example
	// (publish to a deleted exchange) reaches the same place.
	dialer.refuseChannels(8)
	publisherChannel(t, broker).CloseWith(&amqp.Error{
		Code: amqp.PreconditionFailed, Reason: "unknown delivery tag", Server: true,
	})
	waitFor(t, 10*time.Second, func() bool { return rq.ChannelRepairsForTest(b) > repairs })
	// Wait for the repair to have FAILED, not merely for the publisher to have
	// lost its channel. "Health is not Ready" is satisfied by the detach, which
	// happens before the repair even starts -- and in THAT window the retryable
	// answer is the correct one, because a repair really is in flight. Waiting
	// on the weaker condition made this test assert on whichever answer it
	// happened to catch: it passed at `-count=1` and failed under
	// `GOMAXPROCS=2 -race -count=50`, reporting the refusal as retryable when
	// what it had caught was the repair still running.
	//
	// The failure's own cause reaching Health is the edge that says the repair
	// is over, because that is the moment `repairFailed` is stored.
	waitFor(t, 10*time.Second, func() bool {
		snap := cl.Health()
		return snap.Err != nil && errors.Is(snap.Err, errRefusedChannel)
	})
	broker.Sync()

	// The connection is up and nothing is re-dialling: this state is permanent.
	if n := len(broker.Connections()); n != 1 {
		t.Fatalf("the client holds %d connections, want 1: this test is about a live connection", n)
	}
	perr := pub.Publish(t.Context(), &mq.Message{Body: []byte("after")})
	if perr == nil {
		t.Fatal("a publication succeeded although the repair failed and the publisher has no channel")
	}
	var oe *mq.OpError
	if !errors.As(perr, &oe) {
		t.Fatalf("the refusal is %v, want an *mq.OpError", perr)
	}
	if oe.Retryable {
		t.Fatalf("the refusal after a FAILED repair is marked retryable: %v. Nothing is attaching a channel "+
			"and nothing will until the connection is replaced, so Retryable tells the caller to spin "+
			"for ever -- which is the defect the specification was opened for", perr)
	}
	if contains(perr.Error(), "re-attaches it in the background") || contains(perr.Error(), "dial loop") {
		t.Fatalf("the refusal claims something is working on it: %v. The repair is one-shot and it failed", perr)
	}
	if !contains(perr.Error(), "close this publisher and open a new one") {
		t.Fatalf("the refusal does not say what the caller can actually do: %v", perr)
	}
	// The broker's own reason travels with it, so an operator can see WHY.
	if !errors.Is(perr, errRefusedChannel) {
		t.Fatalf("the refusal does not carry the reason the repair failed: %v", perr)
	}

	snap := cl.Health()
	if snap.State == mq.HealthReady {
		t.Fatal("the client reports ready although its only publisher will never publish again")
	}
	if snap.Err == nil || !errors.Is(snap.Err, errRefusedChannel) {
		t.Fatalf("health reports %v, which does not name the failure that will not mend itself: a handle "+
			"whose repair failed is different news from one that is merely between channels", snap.Err)
	}
}

// TestCriticalAFailedRepairDoesNotPinHealthDegraded is the other half, and the failure mode this branch's own design argument
// predicted for the half that still reported into the state machine.
//
// `health.Degraded` writes the CONNECTION's state, and nothing clears that
// while the connection stays up: not a redial, because there is none, and not
// `connection.unblocked`. So one transient channel failure left the client
// Degraded through the caller doing exactly what the refusal now tells them --
// closing the broken publisher and opening a new one -- and publishing
// successfully on it.
func TestCriticalAFailedRepairDoesNotPinHealthDegraded(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer := newChannelGateDialer(t, broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	broken, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders"})
	if err != nil {
		t.Fatalf("opening a publisher: %v", err)
	}
	if err := broken.Publish(t.Context(), &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatalf("publishing before the exception: %v", err)
	}
	b := backendOf(t, cl)
	repairs := rq.ChannelRepairsForTest(b)

	dialer.refuseChannels(8)
	publisherChannel(t, broker).CloseWith(&amqp.Error{
		Code: amqp.PreconditionFailed, Reason: "unknown delivery tag", Server: true,
	})
	waitFor(t, 10*time.Second, func() bool { return rq.ChannelRepairsForTest(b) > repairs })
	// The repair has FAILED, not merely started: its cause reaching Health is
	// the edge, for the reason the test above gives at length.
	waitFor(t, 10*time.Second, func() bool {
		snap := cl.Health()
		return snap.Err != nil && errors.Is(snap.Err, errRefusedChannel)
	})

	// The channel opens work again -- the alarm, or whatever the broker was
	// short of, has passed. Nothing re-attaches the broken publisher even so:
	// that is the whole point of the state.
	dialer.refuseChannels(0)
	// The caller does the documented thing.
	if err := broken.Close(); err != nil {
		t.Fatalf("closing the publisher whose repair failed: %v", err)
	}
	fresh, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders"})
	if err != nil {
		t.Fatalf("opening a replacement publisher: %v", err)
	}
	t.Cleanup(func() { _ = fresh.Close() })
	if err := fresh.Publish(t.Context(), &mq.Message{Body: []byte("after")}); err != nil {
		t.Fatalf("publishing on the replacement: %v", err)
	}

	if snap := cl.Health(); snap.State != mq.HealthReady {
		t.Fatalf("the client reports %v (%v) although every open handle has a channel and a publication just "+
			"succeeded: a handle-level failure was written into the connection's state machine, which nothing "+
			"clears while the connection is up -- so the client is Degraded for ever after one transient "+
			"channel failure ", snap.State, snap.Err)
	}
}

// TestCriticalAConsumerWithNoChannelIsNotReady is the consumer half, which review round 1 found had no test at all: both
// directions of the mutation passed the whole package.
//
// The window is held open by parking the repair's channel open, so the
// assertion is about the state rather than about who won a race.
func TestCriticalAConsumerWithNoChannelIsNotReady(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer := newChannelGateDialer(t, broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	cons := consumeOn(t, cl, "orders", "a")
	if _, err := broker.Publish("", "orders.a", amqp.Publishing{Body: []byte("first")}); err != nil {
		t.Fatal(err)
	}
	if d := receiveOne(t, cons); d.Ack() != nil {
		t.Fatal("acknowledging the first delivery failed")
	}
	if st := cl.Health().State; st != mq.HealthReady {
		t.Fatalf("the client reports %v before anything went wrong, want ready", st)
	}

	dialer.arm()
	consumerChannel(t, broker).CloseWith(&amqp.Error{
		Code: amqp.PreconditionFailed, Reason: "unknown delivery tag", Server: true,
	})
	dialer.waitReached(t)

	snap := cl.Health()
	if snap.State == mq.HealthReady {
		t.Fatal("the client reports ready while its only consumer has no channel and no consumer on the " +
			"broker: a Fetch in this window waits for a delivery nothing will send")
	}
	if snap.Err == nil {
		t.Fatalf("health reports %v with no reason: the specification asks a degraded client to say why", snap.State)
	}

	dialer.release()
	waitFor(t, 10*time.Second, func() bool { return cl.Health().State == mq.HealthReady })
	if _, err := broker.Publish("", "orders.a", amqp.Publishing{Body: []byte("second")}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dst := make([]mq.Delivery, 1)
	n, err := cons.Receive(ctx, dst)
	if err != nil || n != 1 {
		t.Fatalf("receiving after the repair: n=%d err=%v", n, err)
	}
	_ = dst[0].Ack()
}

// TestCriticalAConsumerThatNeverFetchedStaysReady is the `started` exclusion, which review round 1 found unpinned -- and which is worse
// than it looks: a source attaches on its FIRST Fetch, so nothing ever clears
// the state, and a client with one idle consumer would report Degraded for
// ever after any reconnection.
func TestCriticalAConsumerThatNeverFetchedStaysReady(t *testing.T) {
	broker, cl := openFake(t, func(c *rq.Config) {
		c.Declare = true
		c.ReconnectBase = time.Millisecond
	})
	// Opened and never read from, which the specification makes an ordinary thing to do: the
	// `basic.consume` is deliberately deferred to the first Fetch.
	_ = consumeOn(t, cl, "orders", "idle")
	pub := publishOn(t, cl, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatal(err)
	}
	b := backendOf(t, cl)
	restores := rq.RestoresForTest(b)

	broker.LastConnection().CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "restart", Server: true})
	waitFor(t, 10*time.Second, func() bool { return rq.RestoresForTest(b) > restores })
	if err := publishRetrying(t.Context(), pub, "after"); err != nil {
		t.Fatalf("publishing after the reconnection: %v", err)
	}

	if snap := cl.Health(); snap.State != mq.HealthReady {
		t.Fatalf("the client reports %v (%v) after a reconnection, want ready: its only consumer has never "+
			"fetched, so having no channel is its ordinary state and not a fault -- and since the consumer "+
			"only attaches on a Fetch, nothing would ever clear this", snap.State, snap.Err)
	}
}

// TestCriticalAConsumerTheBrokerCancelledStaysReady is the `cancelled`
// exclusion, also unpinned before round 1.
//
// A consumer the broker cancelled -- its queue was deleted -- has no channel
// and is not coming back, and the driver's documented answer is CodeNotFound
// from Fetch. Reporting the whole client Degraded for ever instead would
// replace a precise answer with a permanent alarm.
func TestCriticalAConsumerTheBrokerCancelledStaysReady(t *testing.T) {
	broker, cl := openFake(t, declaring)
	cons := consumeOn(t, cl, "orders", "a")
	if _, err := broker.Publish("", "orders.a", amqp.Publishing{Body: []byte("first")}); err != nil {
		t.Fatal(err)
	}
	if d := receiveOne(t, cons); d.Ack() != nil {
		t.Fatal("acknowledging the first delivery failed")
	}
	b := backendOf(t, cl)

	ch := consumerChannel(t, broker)
	tags := ch.Consumers()
	if len(tags) != 1 {
		t.Fatalf("the consumer channel carries %d consumers, want 1", len(tags))
	}
	if !ch.CancelConsumer(tags[0]) {
		t.Fatal("the broker did not cancel the consumer")
	}
	waitFor(t, 10*time.Second, func() bool { return rq.AttachedForTest(b) == 0 })

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dst := make([]mq.Delivery, 1)
	if _, err := cons.Receive(ctx, dst); err == nil || mq.CodeOf(err) != mq.CodeNotFound {
		t.Fatalf("Receive after the broker cancelled the consumer reported %v, want CodeNotFound", err)
	}
	if snap := cl.Health(); snap.State != mq.HealthReady {
		t.Fatalf("the client reports %v (%v) after the BROKER cancelled one consumer, want ready: Fetch "+
			"already reports CodeNotFound, which says exactly what happened, and a permanent Degraded says "+
			"less", snap.State, snap.Err)
	}
}

// TestCriticalARepairInFlightIsStillRetryable is the near side of the line
// the specification draws, and the reason the state is DERIVED rather than
// stored.
//
// A publisher with no channel gets one of two answers, and they differ in the
// only thing a caller acts on: retry, or close and reopen. The first design
// kept a sticky record of "the repair failed" and made it the decision, and
// `FuzzRabbitTagSettlement` then found two separate races that made the record
// say the opposite of the truth -- a publisher the dial loop had just
// re-attached, refused as one that would never work again, not retryably, with
// advice to throw it away (seeds `12dfa8e3ef11d855` and `dca0feaa105c4983`).
//
// Neither race is reachable now, because there is nothing to corrupt: the
// answer is read from a flag that says a repair is owed or under way, which
// changes only with the channel itself. This test stands on the near side of
// that flag, and `TestCriticalAPublisherWhoseRepairFailedSaysSoAndStopsBlaming`
// stands on the far side.
func TestCriticalARepairInFlightIsStillRetryable(t *testing.T) {
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	dialer := newChannelGateDialer(t, broker.Dialer())
	cfg := base()
	declaring(&cfg)
	cl, err := rq.OpenWithDialer(t.Context(), dialer, cfg)
	if err != nil {
		t.Fatalf("opening a client over the fake broker: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	pub := publishOn(t, cl, "orders")
	if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("before")}); err != nil {
		t.Fatalf("publishing before the exception: %v", err)
	}
	b := backendOf(t, cl)

	// A repair that FAILED, so that there is a recorded cause to be wrong
	// about, and then the publisher is put back into "a repair is in flight".
	repairs := rq.ChannelRepairsForTest(b)
	dialer.refuseChannels(8)
	publisherChannel(t, broker).CloseWith(&amqp.Error{
		Code: amqp.PreconditionFailed, Reason: "unknown delivery tag", Server: true,
	})
	waitFor(t, 10*time.Second, func() bool { return rq.ChannelRepairsForTest(b) > repairs })
	waitFor(t, 10*time.Second, func() bool {
		snap := cl.Health()
		return snap.Err != nil && errors.Is(snap.Err, errRefusedChannel)
	})

	if err := rq.RepairInFlightForTest(b, func() {
		perr := pub.Publish(t.Context(), &mq.Message{Body: []byte("during")})
		if perr == nil {
			t.Error("a publication succeeded while the publisher had no channel")
			return
		}
		var oe *mq.OpError
		if !errors.As(perr, &oe) || !oe.Retryable {
			t.Errorf("a publication refused WHILE a repair is attaching reported %v, want a retryable "+
				"refusal: a channel really is coming, and telling the caller to close the publisher "+
				"would throw away one that is about to work", perr)
			return
		}
		if contains(perr.Error(), "close this publisher") {
			t.Errorf("the refusal tells the caller to reopen while a repair is in flight: %v", perr)
		}
		if snap := cl.Health(); snap.Err != nil && contains(snap.Err.Error(), "re-attach attempt failed") {
			t.Errorf("health reports a failed repair while one is in flight: %v", snap.Err)
		}
	}); err != nil {
		t.Fatalf("driving the in-flight state: %v", err)
	}
}

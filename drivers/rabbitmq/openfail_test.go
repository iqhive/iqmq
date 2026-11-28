package rabbitmq_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
)

// What happens when opening a handle FAILS.
//
// Every test in this package opens against a broker that says yes, so the
// error paths of `OpenSink` and `OpenSource` -- the declare that is refused,
// the channel that will not open -- ran nowhere. They are the paths where a
// driver leaks a channel: the open has taken one, the declare has failed, and
// the only thing that closes it is the code being tested.

// failingDeclares is a broker configuration that refuses the nth declare a
// channel makes, counting channels from one.
//
// The fault is armed in OnChannel, which is called at the instant the driver
// opens the channel and before its first frame -- the only moment at which
// "the declare fails" can be expressed, because by the time a test can see
// the channel the declare has already happened.
func failingDeclares(after int32, cause *amqp.Error) rabbitfake.Config {
	var n atomic.Int32
	return rabbitfake.Config{
		OnChannel: func(h *rabbitfake.ChannelHandle) {
			if n.Add(1) > after {
				h.FailNextDeclare(cause)
			}
		},
	}
}

// TestAPublisherWhoseDeclareIsRefusedFailsAndLeavesNoChannel.
//
// A topology conflict is the case this really happens in: somebody declared
// the exchange with different arguments, and every client that follows is
// answered PRECONDITION_FAILED.
//
// The channel count is checked but does NOT prove the driver closes what it
// took: a channel exception closes the channel at the BROKER, so the count
// is zero whether or not the driver calls Close. It guards the other
// direction -- an open that failed having taken a second channel -- and the
// mapping is what this really pins, since a 406 on open is a topology
// conflict and not the lost lease the same code means on a settlement.
func TestAPublisherWhoseDeclareIsRefusedFailsAndLeavesNoChannel(t *testing.T) {
	t.Parallel()
	cause := amqp.Error{Code: amqp.PreconditionFailed, Reason: "inequivalent arg 'x-queue-type'"}
	broker, client := openFakeWith(t, failingDeclares(0, &cause), declaring)

	_, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders"})
	if err == nil {
		t.Fatal("opening a publisher succeeded while every declare was refused")
	}
	if got := mq.CodeOf(err); got != mq.CodeConflict {
		t.Errorf("a refused declare is code %v, want CodeConflict: 406 on open is a topology conflict", got)
	}
	// Nothing is left open. A driver that returned the error and kept the
	// channel would leak one per retry, which on a process that reconnects
	// is a slow death nothing else notices.
	if n := broker.OpenChannels(); n != 0 {
		t.Errorf("%d channel(s) are open after the publisher failed to open, want none", n)
	}
}

// TestAConsumerWhoseDeclareIsRefusedFailsAndLeavesNoChannel.
func TestAConsumerWhoseDeclareIsRefusedFailsAndLeavesNoChannel(t *testing.T) {
	t.Parallel()
	cause := amqp.Error{Code: amqp.PreconditionFailed, Reason: "inequivalent arg 'x-max-length'"}
	broker, client := openFakeWith(t, failingDeclares(0, &cause), declaring)

	_, err := client.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers"})
	if err == nil {
		t.Fatal("opening a consumer succeeded while every declare was refused")
	}
	if got := mq.CodeOf(err); got != mq.CodeConflict {
		t.Errorf("a refused declare is code %v, want CodeConflict", got)
	}
	if n := broker.OpenChannels(); n != 0 {
		t.Errorf("%d channel(s) are open after the consumer failed to open, want none", n)
	}
}

// TestOpeningAgainstABrokerThatIsDownFails.
//
// The broker is held DOWN rather than failing one dial, because a single
// refused dial is not a failure at all: the driver retries, and it should --
// a broker restarting while a process starts is the ordinary case. What has
// to fail is an open against one that stays down, and it has to fail within
// the caller's deadline rather than retrying past it.
func TestOpeningAgainstABrokerThatIsDownFails(t *testing.T) {
	t.Parallel()
	broker := rabbitfake.New(rabbitfake.Config{})
	t.Cleanup(func() { _ = broker.Close() })
	broker.SetDown(true)

	cfg := base()
	declaring(&cfg)
	ctx, cancel := contextWithTimeout(t, 2*time.Second)
	defer cancel()

	start := time.Now()
	_, err := rq.OpenWithDialer(ctx, broker.Dialer(), cfg)
	if err == nil {
		t.Fatal("opening against a broker that is down succeeded")
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Errorf("the open took %s against a 2s deadline", took)
	}
}

// refusingDialer answers the first failures dials with err and every later one
// through next, or with err for ever when next is nil, and counts the dials.
type refusingDialer struct {
	err      error
	failures int64
	next     client.Dialer
	calls    atomic.Int64
}

func (d *refusingDialer) Dial(ctx context.Context, urls []string, cfg client.DialConfig) (client.Conn, error) {
	if n := d.calls.Add(1); d.next == nil || n <= d.failures {
		return nil, d.err
	}
	return d.next.Dial(ctx, urls, cfg)
}

// The handshake failures amqp091 v1.16 reports from RabbitMQ 4.3.5, as the
// broker sends them.
var (
	// loginRefusedClose is the `connection.close` RabbitMQ answers a refused
	// login with when the client asks for one (authentication_failure_close).
	loginRefusedClose = &amqp.Error{
		Code: amqp.AccessRefused, Server: true,
		Reason: "ACCESS_REFUSED - Login was refused using authentication mechanism PLAIN. For details see the broker logfile.",
	}
	// vhostLimitClose and vhostRefusedClose are the `connection.close`
	// RabbitMQ answers `connection.open` with for a vhost at its connection
	// limit and for one the user may not use.
	vhostLimitClose = &amqp.Error{
		Code: amqp.NotAllowed, Server: true,
		Reason: "NOT_ALLOWED - access to vhost 'v' refused for user 'guest': connection limit (0) is reached",
	}
	vhostRefusedClose = &amqp.Error{
		Code: amqp.NotAllowed, Server: true,
		Reason: "NOT_ALLOWED - access to vhost 'v' refused for user 'guest'",
	}
)

// TestOpenStopsAtARefusalTheBrokerSent is the first dial meeting a refusal the
// broker sent and every attempt would meet again: none of the client's SASL
// mechanisms offered, or a 403 `connection.close` during login. Open handed its
// first dial to the reconnector, which retries every failure until its context
// ends, so it dialled them once per backoff, reported the context's
// DeadlineExceeded, and with a context that never ends and no MaxReconnects
// never returned (hunt 11, re11-1). It stops at the first now, as the STOMP
// driver does, and reports the refusal.
func TestOpenStopsAtARefusalTheBrokerSent(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		cause *amqp.Error
		code  mq.ErrorCode
	}{
		{amqp.ErrSASL, mq.CodeUnauthorized},
		{loginRefusedClose, mq.CodeForbidden},
	} {
		t.Run(tc.cause.Reason, func(t *testing.T) {
			t.Parallel()
			d := &refusingDialer{err: tc.cause}
			cfg := base()
			cfg.ReconnectBase, cfg.ReconnectMax = 5*time.Millisecond, 20*time.Millisecond
			ctx, cancel := contextWithTimeout(t, 10*time.Second)
			defer cancel()
			start := time.Now()
			cl, err := rq.OpenWithDialer(ctx, d, cfg)
			took := time.Since(start)
			if cl != nil {
				_ = cl.Close()
			}
			if mq.CodeOf(err) != tc.code || !errors.Is(err, tc.cause) || d.calls.Load() != 1 {
				t.Fatalf("Open = %v (code %v) after %v and %d dials, want %v wrapping the refusal after one dial",
					err, mq.CodeOf(err), took.Round(time.Millisecond), d.calls.Load(), tc.code)
			}
		})
	}
}

// TestOpenDialsAgainWhatMayPass is the first dial failing in a way a later one
// can get past, three times, and then reaching the broker: Open succeeds. A
// wrong password and a connection dropped during login are the same failure to
// amqp091, its ErrCredentials, because RabbitMQ answers the first by closing the
// socket; ErrVhost is the same one step later; and RabbitMQ refuses a vhost at
// its connection limit with the same 530 as one the user may not use, which a
// provisioning job may be about to grant. Round 1 of the re11-1 fix stopped at
// each of them, and a connection limit lifted 2 s later, which v1.1.4 rode out,
// failed Open at once (review 12, B2).
func TestOpenDialsAgainWhatMayPass(t *testing.T) {
	t.Parallel()
	for _, cause := range []*amqp.Error{amqp.ErrCredentials, amqp.ErrVhost, vhostLimitClose, vhostRefusedClose} {
		t.Run(cause.Reason, func(t *testing.T) {
			t.Parallel()
			broker := rabbitfake.New(rabbitfake.Config{})
			t.Cleanup(func() { _ = broker.Close() })
			d := &refusingDialer{err: cause, failures: 3, next: broker.Dialer()}
			cfg := base()
			cfg.ReconnectBase, cfg.ReconnectMax = 5*time.Millisecond, 20*time.Millisecond
			ctx, cancel := contextWithTimeout(t, 10*time.Second)
			defer cancel()
			cl, err := rq.OpenWithDialer(ctx, d, cfg)
			if err != nil {
				t.Fatalf("Open = %v (code %v) after %d dials, want it open after the fourth", err, mq.CodeOf(err), d.calls.Load())
			}
			_ = cl.Close()
			if n := d.calls.Load(); n != 4 {
				t.Errorf("Open dialled %d times, want 4", n)
			}
		})
	}
}

// TestOpenReportsItsLastDialFailure is a first dial that fails until the
// caller's context ends. Open reports the context's error, and the last
// dial's failure with it: it used to report a bare DeadlineExceeded, which
// says nothing of a wrong password (hunt 11, re11-1).
func TestOpenReportsItsLastDialFailure(t *testing.T) {
	t.Parallel()
	d := &refusingDialer{err: amqp.ErrCredentials}
	cfg := base()
	cfg.ReconnectBase, cfg.ReconnectMax = 5*time.Millisecond, 20*time.Millisecond
	ctx, cancel := contextWithTimeout(t, 300*time.Millisecond)
	defer cancel()
	cl, err := rq.OpenWithDialer(ctx, d, cfg)
	if cl != nil {
		_ = cl.Close()
	}
	if mq.CodeOf(err) != mq.CodeDeadlineExceeded || !errors.Is(err, context.DeadlineExceeded) ||
		!strings.Contains(err.Error(), amqp.ErrCredentials.Reason) || d.calls.Load() < 2 {
		t.Fatalf("Open = %v (code %v) after %d dials, want DeadlineExceeded naming the last dial's failure, %q",
			err, mq.CodeOf(err), d.calls.Load(), amqp.ErrCredentials.Reason)
	}
}

// TestAHandleOpenedOnAClosedClientIsRefused.
//
// It is the shutdown race from the other side: Close has run and something is
// still opening. The answer has to be ErrClosed rather than a channel on a
// connection that is going away.
func TestAHandleOpenedOnAClosedClientIsRefused(t *testing.T) {
	t.Parallel()
	_, client := openFake(t, declaring)
	if err := client.Close(); err != nil {
		t.Fatalf("closing the client: %v", err)
	}

	if _, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders"}); err == nil {
		t.Error("a publisher opened on a closed client succeeded")
	}
	if _, err := client.Consumer(t.Context(), mq.ConsumerConfig{
		Topic: "orders", Subscription: "workers",
	}); err == nil {
		t.Error("a consumer opened on a closed client succeeded")
	}
}

// TestATopicTheNamingRefusesFailsBeforeAChannelIsTaken.
//
// The refusal is before any I/O, which is what makes a bad topic an immediate
// error naming the rule rather than a channel opened and thrown away.
func TestATopicTheNamingRefusesFailsBeforeAChannelIsTaken(t *testing.T) {
	t.Parallel()
	broker, client := openFake(t, declaring)

	before := broker.OpenChannels()
	if _, err := client.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders.*"}); err == nil {
		t.Fatal("a publisher on a wildcard topic opened")
	}
	if got := broker.OpenChannels(); got != before {
		t.Errorf("the refused open left the channel count at %d, was %d; the naming refusal has to come "+
			"before a channel is taken", got, before)
	}
}

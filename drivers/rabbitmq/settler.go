package rabbitmq

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/internal/rabbit"
	"github.com/iqhive/iqmq/internal/rabbit/confirm"
	"github.com/iqhive/iqmq/internal/rabbit/delay"
)

var _ mq.Settler = (*settler)(nil)

// settler settles one source's deliveries.
//
// It is the source itself under another name — there is one settler per source
// and it holds no state of its own — which is what keeps a settlement free of
// an allocation: the core hands back a pointer to its copy of the
// DriverDelivery, and everything needed to settle it is the token.
//
// The four actions map onto three AMQP frames and one re-publication:
//
//	Ack                       basic.ack
//	Nack(requeue), no delay   basic.nack{requeue=true}
//	Nack(requeue), with delay ack + re-publish through Nack(deadletter) basic.nack{requeue=false} onto the queue's DLX
//	Nack(drop)                basic.ack
//
// The last one is the surprising mapping and it is the right one. Drop
// destroys the message, and `basic.ack` is the frame that removes a message
// from a queue without routing it anywhere; `basic.nack{requeue=false}` would
// dead-letter it whenever the queue has a dead-letter exchange, which is the
// opposite of destroying it. So Drop is an ack, and the driver page says so
// where a reader will look for it.
type settler source

// Ack settles the delivery positively: `basic.ack`.
func (s *settler) Ack(ctx context.Context, d *mq.DriverDelivery) error {
	return s.settle(ctx, d, mq.OpAck, func(ref *deliveryRef) error {
		return ref.ch.Ack(ref.tag, false)
	})
}

// Nack settles the delivery negatively under o.
func (s *settler) Nack(ctx context.Context, d *mq.DriverDelivery, o mq.NackOptions) error {
	switch o.Action {
	case mq.NackActionDrop:
		return s.settle(ctx, d, mq.OpNack, func(ref *deliveryRef) error {
			// See the type comment: `basic.ack` is the frame that destroys a
			// message, because a nack with `requeue=false` dead-letters it
			// whenever the queue has a route.
			return ref.ch.Ack(ref.tag, false)
		})
	case mq.NackActionDeadLetter:
		if !s.b.cfg.DeadLetter {
			// Refusing is what the specification asks of a driver that "cannot honour o's
			// action — a delayed requeue or a dead-letter route it has
			// neither natively nor by an enabled emulation": it returns
			// ErrUnsupported and settles NOTHING, so the delivery stays
			// settleable and the core's own policy can take over.
			return s.b.errs.Map(mq.OpNack, s.topic, s.sub, errNoDeadLetterRoute)
		}
		return s.settle(ctx, d, mq.OpNack, func(ref *deliveryRef) error {
			return ref.ch.Nack(ref.tag, false, false)
		})
	case mq.NackActionRequeue:
		if o.Delay <= 0 {
			return s.settle(ctx, d, mq.OpNack, func(ref *deliveryRef) error {
				return ref.ch.Nack(ref.tag, false, true)
			})
		}
		return s.requeueLater(ctx, d, o)
	default:
		return s.b.errs.Map(mq.OpNack, s.topic, s.sub, mq.ErrUnsupported)
	}
}

// settle is the one settlement path, and the staleness guard is in it.
//
// Two checks stand between a settlement and the wrong delivery, and both are
// needed:
//
//  1. [driverkit.TokenTable.Settle] refuses a token whose generation the slot
//     no longer has, which catches every settlement for a delivery handed out
//     before a reconnection or a channel exception. That is the rule.
//  2. The delivery's own channel is compared with the source's current one.
//     Sending an old channel's tag on a NEW channel would acknowledge
//     whatever delivery holds that tag there, which is the disqualifier
//     in AMQP's clothing and what `FuzzRabbitTagSettlement` exists for.
//
// The two checks are REDUNDANT BY CONSTRUCTION and neither is load-bearing on
// its own, which a mutation campaign has to report rather than pick a favourite
// from. Removing the token table's invalidation leaves the channel comparison
// to catch every case, removing the channel comparison leaves the generation to
// catch every case, and TestCriticalStaleTagNeverSettlesOnANewChannel passes in
// both single-mutation runs. Removing BOTH is what it fails, verbatim:
//
//	acknowledging a delivery from the OLD channel = rabbitmq: ack
//	topic=orders subscription=workers: SettlementUnknown: Exception (504)
//	Reason: "channel/connection is not open", want ErrLeaseLost: its tag
//	names a different delivery on the new channel
//
// The redundancy is kept deliberately and cheaply -- the second check is two
// integer comparisons against fields the reference already carries -- because
// the two fail in different directions: the generation catches a settlement
// whose SLOT has been reused and the channel comparison catches one whose
// channel has been replaced without the table being told, which is what a
// future fourth repair route would produce if it forgot the invalidation.
//
// The second check now also refuses a delivery whose channel reports CLOSED,
// which the mutation above predates: a stale tag's
// channel is always closed by the time a new one exists, so that single-and
// double-mutation result now needs this condition removed as well. It is here
// for a different case -- a channel that has closed and not yet been noticed,
// where neither of the first two can fire -- and
// `TestCriticalASettlementOnAClosedChannelIsLeaseLost` is its own test.
func (s *settler) settle(ctx context.Context, d *mq.DriverDelivery, op string, act func(*deliveryRef) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if (*source)(s).isClosed() {
		return mq.ErrClosed
	}
	raw, err := s.tokens.Settle(d.Token)
	if err != nil {
		// ErrAlreadySettled, ErrSettlementInProgress, ErrSettlementUnknown
		// and ErrLeaseLost all arrive here, and every one of them is the
		// portable answer the specification asks for. They are NOT mapped through the error
		// mapper: they are already the SPI's own sentinels, and wrapping
		// them in an *OpError carrying a driver name would change nothing a
		// caller reads and would allocate on a settlement path.
		return err
	}
	ref, ok := raw.(*deliveryRef)
	if !ok {
		_ = s.tokens.Complete(d.Token, mq.ErrLeaseLost)
		return mq.ErrLeaseLost
	}
	if _, gen := (*source)(s).current(); ref.gen != gen || ref.ch == nil || ref.ch.IsClosed() {
		// The second guard. The slot is released rather than completed: the
		// delivery is gone, and the broker has already requeued it.
		//
		// A CLOSED channel is the same answer, and it is not the generation's
		// to give: the source learns of a close through a notification a
		// caller can outrun, and a settlement that got there first used to
		// be sent to the dead channel and reported SettlementUnknown -- an
		// outcome that is in fact known, because a closed channel writes no
		// frame and the broker takes back what it held.
		// A close that lands between this check and the write is still
		// reported unknown, which it then genuinely is.
		_ = s.tokens.Release(d.Token)
		return mq.ErrLeaseLost
	}

	aerr := act(ref)
	if aerr == nil {
		_ = s.tokens.Complete(d.Token, nil)
		return nil
	}
	mapped := s.settlementError(op, aerr)
	if errors.Is(aerr, errParkAmbiguous) {
		// The outcome is unknown and the delivery is still gone: a park that
		// may not have landed hands the original back to the broker, by a
		// requeueing nack or with its channel (see [settler.park]). Recording
		// it unknown would keep the slot until the channel closes, and the
		// nack leaves that channel up, so the source would be a slot short of
		// its prefetch for good. A settlement retried on the old token is
		// refused with ErrLeaseLost, which is what it now is.
		_ = s.tokens.Release(d.Token)
		return mapped
	}
	if errors.Is(mapped, mq.ErrLeaseLost) {
		// The delivery is gone, which is the guard's answer above, and the
		// slot is released as it is there. Completing it as a definite
		// refusal put it back to active for a delivery nobody can settle.
		_ = s.tokens.Release(d.Token)
		return mapped
	}
	_ = s.tokens.Complete(d.Token, mapped)
	return mapped
}

// settlementError classifies a settlement that did not land.
//
// The distinction turns on is whether the outcome is KNOWN. A broker that
// refused the frame answered, so the settlement definitely did not happen and
// the delivery stays settleable. A channel that went away while the frame was
// in the socket is not an answer: the broker may have applied it, and the specification
// makes an unknown settlement STICKY — so it is reported as
// CodeSettlementUnknown, which the token table then records permanently rather
// than leaving the delivery settleable again.
//
// Getting this backwards is the failure the specification names: a settlement reported as
// a definite failure when it may have landed invites a retry, and on this
// broker a second `basic.ack` for a tag the broker has already forgotten is a
// channel exception that takes every publication on that channel with it.
func (s *settler) settlementError(op string, err error) error {
	if isTransportFailure(err) {
		return &mq.OpError{
			Driver: DriverName, Operation: op, Topic: s.topic, Subscription: s.sub,
			Code: mq.CodeSettlementUnknown, Retryable: false, Ambiguous: true,
			Err: err,
		}
	}
	return s.b.errs.Map(op, s.topic, s.sub, err)
}

// requeueLater is the delayed requeue and the whole
// subject.
//
// AMQP 0-9-1 has no delayed nack, so the message is RE-PUBLISHED: either into
// a queue whose `x-message-ttl` is the delay and whose dead-letter route is
// this subscription's own queue, or to the delayed-message exchange when the
// plugin is there. Either way the original delivery is then acknowledged,
// because a message that exists twice is a duplicate and this driver's job is
// to move it rather than to copy it.
//
// The ORDER is the part that decides what a crash costs, and it is: publish,
// wait for the confirm, then ack.
//
//   - Publishing first and acking second means a crash between them leaves
//     both copies, so the message is delivered twice. The at-least-once is
//     what iqmq promises and a duplicate is inside it.
//   - Acking first and publishing second would mean a crash between them
//     loses the message entirely, which is outside every guarantee this
//     driver makes.
//
// Waiting for the confirm is what makes the first option safe at all: without
// it the park might never have landed and the ack would destroy the only
// copy. It is why a CONSUME channel is in confirm mode in this driver.
func (s *settler) requeueLater(ctx context.Context, d *mq.DriverDelivery, o mq.NackOptions) error {
	if !s.b.cfg.Declare && s.b.fx.delayKind.Resolve() == delay.TTLDLX {
		return s.b.errs.Map(mq.OpNack, s.topic, s.sub, errDelayNeedsDeclare)
	}
	native, ok := d.Native.(*amqp.Delivery)
	if !ok {
		return s.b.errs.Map(mq.OpNack, s.topic, s.sub, mq.ErrUnsupported)
	}
	plan, err := s.delay.Plan(delay.Request{
		Target:        delay.RedeliveryTarget(s.names.Queue),
		Delay:         o.Delay,
		DelayExchange: s.names.DelayExchange,
	})
	if err != nil {
		return s.b.errs.Map(mq.OpNack, s.topic, s.sub, err)
	}
	if plan.Declare != nil && !delayFits(plan.Declare) {
		// Refused before anything is settled, as a delay past the ladder is:
		// the queue could be deleted before the copy leaves it, and the
		// original would already be acknowledged.
		return s.b.errs.Map(mq.OpNack, s.topic, s.sub, errDelayOutlivesQueue)
	}
	// The answers below say the delivery is still the caller's, so first
	// that it is: a client whose close has closed the connection, and a
	// delivery whose channel has gone, are answered as a settlement is
	// (TestADelayedNackOfADeliveryAlreadyGoneIsNotRetryable).
	if s.b.ctx.Err() != nil {
		return mq.ErrClosed
	}
	if err := s.gone(d); err != nil {
		return err
	}
	// Nothing is written while the broker has blocked the connection. Its
	// answer to a declaration, and its confirm of a park, come only once the
	// alarm clears: the nack waited for as long as it lasted, or, on the
	// plugin arm, for PublishTimeout, and then reported an unknown outcome
	// while the broker went on to store the copy and requeue the original
	// (TestADelayedNackDuringAnAlarmIsRefusedAtOnce). The delivery stays the
	// caller's, to nack again once the alarm clears.
	if err := s.b.alarm(); err != nil {
		return s.declareError(d, err)
	}
	// The delay queue is declared before the settlement begins, on a channel
	// that is not the consumer's (see [settler.ensureDelay]): a refusal
	// settles nothing, and the delivery stays the caller's.
	if err := s.ensureDelay(ctx, d, &plan); err != nil {
		return s.declareError(d, err)
	}
	// So is the turn to write the copy taken, which waits behind another park
	// of this consumer's, for as long as an alarm if that one is in its write.
	lost, err := s.held(d)
	if err != nil {
		return err
	}
	if err := s.b.takeOrRefuse(ctx, s.turn, lost); err != nil {
		return s.declareError(d, err)
	}
	written := sync.OnceFunc(s.turn.give)
	defer written()
	if err := s.b.alarm(); err != nil {
		return s.declareError(d, err)
	}
	return s.settle(ctx, d, mq.OpNack, func(ref *deliveryRef) error {
		pub := s.parkedCopy(native, &plan, d.Info.Attempt)
		if err := s.park(ctx, ref.ch, native, &plan, &pub, written, s.closed); err != nil {
			return err
		}
		return ref.ch.Ack(ref.tag, false)
	})
}

// declareError is a delayed nack's answer when it wrote nothing of its own: the
// broker had blocked the connection, the delivery went while the nack waited
// for a turn, or the delay queue could not be declared. The answers are looked
// at in this order.
//
//   - A client that has begun to close is ErrClosed when the connection went
//     or the backend closed: [Backend.BeginClose] closes a blocked connection
//     under a declaration the broker is not answering, and nothing reconnects
//     after that.
//   - A delivery that has gone is ErrLeaseLost whatever the nack met, because
//     a retry could only meet that. The connection going takes the delivery
//     with it, because the consumer's channel is on it, as v1.1.1 reported a
//     declaration made on the consumer's own channel. The wait for the
//     declaration turn has no bound of its own: a nack queued behind a
//     declaration its connection's loss ended took the turn with no
//     connection left, and reported "the connection is being re-established",
//     Unavailable and retryable; and one whose delivery went while it waited,
//     and that then gave up on an alarm, reported Backpressure, retryable.
//   - The alarm is Backpressure, and retryable: the nack can succeed once the
//     broker reads the connection again.
//   - The broker's refusal of the declaration is read with the rules of an
//     open, where a 406 is a Conflict and a 404 is NotFound, and not with a
//     settlement's, where both mean the delivery is gone: the declaration
//     channel closed, and the consumer's did not.
//   - The declaration channel going on its own is Unavailable and retryable,
//     because the next nack opens another channel. It is not CodeClosed,
//     which a caller reads as the consumer closed.
func (s *settler) declareError(d *mq.DriverDelivery, err error) error {
	if s.b.closing() && (connectionFailed(err) || errors.Is(err, mq.ErrClosed)) {
		return mq.ErrClosed
	}
	if gerr := s.gone(d); gerr != nil {
		return gerr
	}
	var blk *blockedError
	if errors.As(err, &blk) {
		return &mq.OpError{
			Driver: DriverName, Operation: mq.OpNack, Topic: s.topic, Subscription: s.sub,
			Code: mq.CodeBackpressure, Retryable: true, Err: err,
		}
	}
	if connectionFailed(err) {
		return &mq.OpError{
			Driver: DriverName, Operation: mq.OpNack, Topic: s.topic, Subscription: s.sub,
			Code: mq.CodeUnavailable, Retryable: true, Err: err,
		}
	}
	mapped := s.b.errs.Map(mq.OpOpen, s.topic, s.sub, err)
	var oe *mq.OpError
	if errors.As(mapped, &oe) {
		oe.Operation = mq.OpNack
	}
	return mapped
}

// gone is [settler.settle]'s staleness guard, run before a delayed nack writes
// anything and without taking the delivery: ErrLeaseLost for a delivery whose
// channel has been replaced or has closed, or whose connection has, and the
// token table's own answer for a token that no longer names a delivery. A
// slot it leaves is freed when the source hears its channel close.
func (s *settler) gone(d *mq.DriverDelivery) error {
	_, err := s.held(d)
	return err
}

// held is [settler.gone] with what ends the delivery's hold while it is still
// the caller's: a channel closed once the source gives up the channel the
// delivery came on ([source.pumpDone]). The source hears a channel or a
// connection go a little after the client library marks it closed, which is
// what the error looks at, so the channel is for a wait to give up on and the
// error is the answer.
func (s *settler) held(d *mq.DriverDelivery) (<-chan struct{}, error) {
	raw, err := s.tokens.Resolve(d.Token)
	if err != nil {
		return nil, err
	}
	ref, ok := raw.(*deliveryRef)
	if !ok {
		return nil, mq.ErrLeaseLost
	}
	src := (*source)(s)
	src.mu.Lock()
	gen, cn, done := src.gen, src.chConn, src.pumpDone
	src.mu.Unlock()
	if ref.gen != gen || ref.ch == nil || ref.ch.IsClosed() || cn == nil || cn.IsClosed() {
		return nil, mq.ErrLeaseLost
	}
	return done, nil
}

// parkExchangeMissing reports whether cause, the reason a plugin park's
// channel closed, is the broker's 404 for the park's own exchange.
//
// The reason text is matched for the exchange's name, which RabbitMQ writes as
// "NOT_FOUND - no exchange '<name>' in vhost ...": the code alone does not
// say which exchange. The close resolves only the parks the broker had not
// confirmed. One it stored before an operator deleted the exchange was
// confirmed before the close, and the pump applies that confirm first
// ([source.applyBuffered]), so every park the close wakes was refused.
func parkExchangeMissing(cause error, plan *delay.Plan) bool {
	if plan.Header == "" {
		return false
	}
	code, ok := ReplyCode(cause)
	return ok && code == amqp.NotFound && strings.Contains(cause.Error(), "'"+plan.Exchange+"'")
}

// parkMandatory reports whether a park is published `mandatory`, which is what
// makes a delay queue that has gone answer with a `basic.return`.
//
// A park the delayed-message plugin holds is not. The plugin routes it to no
// queue when it is published, so it returns a `mandatory` one with 312
// NO_ROUTE, acks it, and goes on holding it: every delayed nack on the plugin
// arm read as refused, its original was left unacknowledged, and the parked
// copy was delivered after the delay as well (TestDelayedNackUsesThePluginWhenItIsDetected,
// with the fake taught the plugin's answer).
func parkMandatory(plan *delay.Plan) bool { return plan.Header == "" }

// park publishes pub, the copy of d ([settler.parkedCopy]), through the delay
// plan and waits for its confirm.
//
// The republication carries the message's own properties and body unchanged,
// including the header table — which is what makes the delivery that comes
// back the same message. The one thing it does NOT carry
// unchanged is the delivery count: RabbitMQ's `x-delivery-count` belongs to
// the queue entry, and a new publication is a new entry, so the BROKER's count
// restarts. The driver therefore carries the count itself in [AttemptHeader],
// which is what keeps Attempt rising across a delayed redelivery
// rather than reporting 1 for ever.
//
// The message's own TTL is the other property that cannot travel unchanged;
// [parkExpiration] explains why.
//
// The caller holds the source's turn, and written gives it back: park calls it
// once the copy has been written or refused, before it waits for the confirm. That
// wait gives up on end.
func (s *settler) park(ctx context.Context, ch client.Channel, d *amqp.Delivery, plan *delay.Plan, pub *amqp.Publishing, written func(), end <-chan struct{}) error {
	w := &parkWait{done: make(chan struct{}, 1)}
	tag, err := s.writePark(ctx, ch, plan, pub, w)
	written()
	if err != nil {
		return err
	}

	ctx, cancel := s.b.waitDeadline(ctx)
	defer cancel()
	select {
	case <-w.done:
		switch w.result {
		case confirm.Confirmed:
			return nil
		case confirm.Ambiguous:
			if parkExchangeMissing(w.cause, plan) {
				// The broker closed the channel because the plugin's exchange
				// does not exist: it stored no copy, and the original went
				// back with the channel. That outcome is known, and the
				// broker's 404 names the exchange. Settled as a settlement's
				// 404 is, it reports LeaseLost; it reported
				// SettlementUnknown, which said neither
				// (TestADelayedNackToAMissingDelayedExchangeNamesIt).
				return w.cause
			}
			// The channel went while the park was in flight, so the parked
			// copy may or may not be stored. Acknowledging the original now
			// could lose the message, so the settlement reports an unknown
			// outcome and the original stays unacknowledged: the broker
			// redelivers it, which is the duplicate-over-loss choice
			// [settler.requeueLater] explains.
			return errParkAmbiguous
		default:
			// A nack or a `basic.return` on the parked copy: the broker or
			// the delay queue did not take it, so the original must NOT be
			// acknowledged. Only a park in a delay queue is `mandatory`
			// ([parkMandatory]), so only it can come back.
			if w.returned {
				// Nothing was bound to route it to, which for a delay
				// queue means the queue has gone: an operator deleted a
				// permanent one the ledger still records, or one with
				// `x-expires` went between its declaration and this park.
				// Forgetting it is what makes the next park declare a
				// permanent queue again.
				s.b.forgetDelay(plan)
			}
			return errParkRefused
		}
	case <-ctx.Done():
		// The confirm did not come in time, and unlike the Ambiguous outcome
		// above this does not mean the channel went. While it stays up the
		// broker goes on holding the original for this consumer and gives it
		// back only when the channel closes, which on a healthy connection is
		// never. Leaving it there held its prefetch slot for good, and with a
		// prefetch of one the consumer received nothing again. So the
		// original is handed back with a requeueing `basic.nack`, which keeps
		// the duplicate-over-loss choice [settler.requeueLater] explains: it
		// is redelivered now, and once more after the delay if the parked
		// copy was stored. On a channel that has closed meanwhile the nack
		// fails and the close has handed it back already.
		//
		// The waiter is dropped so that the map stays bounded by the
		// deliveries in flight, and a late confirm then finds no waiter. It
		// is compared first because a replacement channel numbers its parks
		// from one again, and the tag may now be another park's.
		s.mu.Lock()
		if s.parks[tag] == w {
			delete(s.parks, tag)
		}
		s.mu.Unlock()
		_ = ch.Nack(d.DeliveryTag, false, true)
		return errParkAmbiguous
	case <-end:
		return mq.ErrClosed
	}
}

// parkedCopy is d as [settler.park] re-publishes it through plan.
func (s *settler) parkedCopy(d *amqp.Delivery, plan *delay.Plan, attempt uint32) amqp.Publishing {
	pub := amqp.Publishing{
		Headers:         parkHeaders(d.Headers, plan, attempt),
		ContentType:     d.ContentType,
		ContentEncoding: d.ContentEncoding,
		DeliveryMode:    d.DeliveryMode,
		Priority:        d.Priority,
		CorrelationId:   d.CorrelationId,
		ReplyTo:         d.ReplyTo,
		Expiration:      d.Expiration,
		MessageId:       d.MessageId,
		Timestamp:       d.Timestamp,
		Type:            d.Type,
		AppId:           d.AppId,
		Body:            d.Body,
	}
	if _, carried := pub.Headers[KeyHeader]; s.b.cfg.KeyAsRoutingKey && !carried {
		// The parked copy is routed by the subscription's queue, so its
		// routing key is no longer the key and the key travels in the header
		// (see [routedKey]). Every publication of this driver under
		// KeyAsRoutingKey carries it already; one from a publisher that does
		// not, an older iqmq or a native client, was keyed by its routing
		// key.
		pub.Headers[KeyHeader] = []byte(d.RoutingKey)
	}
	var due time.Time
	if plan.Declare != nil {
		due = s.b.clock.Now().Add(plan.Granted)
	}
	parkExpiration(&pub, d, s.names.Queue, plan, due)
	return pub
}

// movedCopy is d as [source.parkUnmappable] moves it to the back of its queue:
// a parked copy with no delay that counts the move and says when it was made.
func (s *settler) movedCopy(d *amqp.Delivery, plan *delay.Plan) amqp.Publishing {
	pub := s.parkedCopy(d, plan, 0)
	pub.Headers[movesHeader] = movesBefore(d.Headers) + 1
	pub.Headers[dueHeader] = s.b.clock.Now().UnixMilli()
	return pub
}

// writePark takes the parked copy's delivery tag, registers w as its waiter
// and writes it, and returns the tag.
//
// The caller holds the source's turn from the tag to the end of the write, for
// the reason [sink] gives: the broker numbers publications in the order their
// frames reach it. `mu` is NOT held across the write, for [sink]'s other
// reason. A write that began before the driver heard of an alarm can wait for
// as long as the alarm lasts, and the pump needs `mu` to admit a delivery, to
// apply a confirm and to record a `basic.return`. The broker goes on
// delivering through an alarm, so a pump parked behind the write left an
// earlier park's return to the library, which abandoned it after five seconds;
// that park then read Confirmed, and its original was acknowledged although
// the broker had thrown the parked copy away
// (TestAParkReturnIsNotLostBehindABlockedParkWrite).
func (s *settler) writePark(ctx context.Context, ch client.Channel, plan *delay.Plan, pub *amqp.Publishing, w *parkWait) (uint64, error) {
	s.mu.Lock()
	tr := s.tr
	if tr == nil {
		// No channel: a CHANNEL exception nils the tracker through
		// `source.claimLost` with the connection up and no dial loop running,
		// so naming the dial loop here was the lie on the
		// consuming side.
		s.mu.Unlock()
		return 0, errNoChannel
	}
	if s.ch != ch {
		// The delivery's channel was replaced after settle checked it. tr
		// numbers the NEW channel's publications, so a tag taken from it for
		// a publication on the old one would put both trackers one tag off.
		// Nothing is written, and the broker takes back what the old channel
		// held.
		s.mu.Unlock()
		return 0, mq.ErrLeaseLost
	}
	// The token is how [source.onReturn] attributes a `basic.return` to this
	// park: the frame carries the message but not its delivery tag.
	token := confirmToken(s.b.nextSeq())
	pub.Headers[ConfirmHeader] = token
	// Checked with the token in place, which travels with the copy, and
	// before the tag is taken: a refusal writes nothing and settles nothing.
	if err := parkFits(pub, plan, s.chConn, s.b.fx.version); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	tag, err := tr.Submit(token)
	if err != nil {
		s.mu.Unlock()
		return 0, err
	}
	s.parks[tag] = w
	s.mu.Unlock()
	perr := ch.PublishWithContext(ctx, plan.Exchange, plan.RoutingKey, parkMandatory(plan), false, *pub)
	if perr != nil {
		s.mu.Lock()
		if s.tr != tr {
			// The channel was detached or replaced while the frame was being
			// written, and whoever did it resolved this park with the rest
			// of what the channel held: it may have reached the broker.
			s.mu.Unlock()
			return 0, errParkAmbiguous
		}
		if s.parks[tag] == w {
			delete(s.parks, tag)
		}
		if ch.IsClosed() {
			s.mu.Unlock()
			return 0, errParkAmbiguous
		}
		// The library refused before it wrote anything, so the tag goes
		// back. Nothing else can have taken one since: every park takes its
		// tag in its turn, which is held here.
		_ = tr.Unsubmit(tag)
		s.mu.Unlock()
		return 0, perr
	}
	return tag, nil
}

// parkHeaders is the header table the parked copy carries.
//
// Three edits, and each one matters. The plugin's delay goes in (`x-delay`);
// the queue entry's `x-delivery-count` comes OUT, because that counter belongs
// to the entry rather than to the message and a broker that saw it in a
// publication would hand the next delivery a count that was not its own; and
// the attempt this delivery WAS goes in under [AttemptHeader], which is what
// replaces the count the new queue entry will not have.
//
// The sender-selected distribution headers, `CC` and `BCC`, come out too: like
// the count, they belong to the original publication. RabbitMQ keeps a native
// producer's `CC` on the delivery, and a copy that carried it was routed to
// its keys again, on the default exchange, which reaches any queue named like
// one: each delayed nack put one more copy there, and an undecodable
// delivery's move to the back of its queue ([source.parkUnmappable]) flooded
// it, about 500 copies a second. One from an AMQP 1.0 publisher arrives as a
// longstr, which RabbitMQ refused on the copy with 406 and the channel
// (TestAParkedCopyLeavesTheOriginalRoutingHeadersOut).
//
// [movesHeader] comes out as well: only a move goes on counting
// ([settler.movedCopy]), and a delayed nack is a consumer's that decoded the
// message.
//
// The attempt floors at one. A classic queue reports attempt zero -- "the
// broker is not counting" -- and a parked copy of such a delivery has still
// been delivered once, so carrying zero would say it had not.
//
// The table is COPIED rather than edited in place, because the delivery's own
// table is the library's storage and a caller may still be reading the message
// it belongs to.
func parkHeaders(src amqp.Table, plan *delay.Plan, attempt uint32) amqp.Table {
	if attempt == 0 {
		attempt = 1
	}
	out := make(amqp.Table, len(src)+2)
	for k, v := range src {
		switch k {
		case DeliveryCountHeader, AcquiredCountHeader, ccHeader, bccHeader, movesHeader:
			continue
		}
		out[k] = v
	}
	if plan.Header != "" {
		out[plan.Header] = plan.HeaderMillis
	}
	out[AttemptHeader] = int32(attempt)
	return out
}

// parkExpiration decides how the parked copy carries the message's own TTL.
//
// A copy parked in a delay queue goes WITHOUT its `expiration`. A queue entry
// dies at the shorter of the queue's `x-message-ttl` and its own, so a message
// whose TTL was shorter than the bucket left the delay queue when the TTL ran
// out and was dead-lettered straight back: NackDelay(3s) of a message with a
// 1-second TTL came back after 1 second, and a delay is a minimum. The
// TTL is not dropped either. RabbitMQ removes `expiration` from a message it
// dead-letters, so the copy that comes back could not expire again, and the
// TTL goes in [ttlHeader] instead, with the moment the copy is due back in
// [dueHeader]. The source applies it from then ([source.expiredOnReturn]),
// which is what the plugin arm gets from the broker: the delayed-message
// exchange routes the message with its `expiration` when the delay is over,
// and the queue starts the TTL on arrival.
//
// Every other park reaches its queue with its properties as they are, so it
// carries the TTL in `expiration` again, taken from the header when an earlier
// delay queue's hop removed the property, and the headers go.
//
// queue is the subscription's queue d was delivered from, and due is when a
// copy parked in a delay queue is back in it.
func parkExpiration(pub *amqp.Publishing, d *amqp.Delivery, queue string, plan *delay.Plan, due time.Time) {
	ttl, ok := ownTTL(d, queue)
	delete(pub.Headers, ttlHeader)
	delete(pub.Headers, dueHeader)
	if plan.Declare == nil {
		if ok && pub.Expiration == "" {
			pub.Expiration = strconv.FormatInt(ttl, 10)
		}
		return
	}
	pub.Expiration = ""
	if ok {
		pub.Headers[ttlHeader] = ttl
		pub.Headers[dueHeader] = due.UnixMilli()
	}
}

// ownTTL is the message's own TTL in milliseconds: its `expiration`, or the
// TTL a copy back from one of queue's delay queues carries ([carriedTTL])
// because the dead-letter hop removed the property.
func ownTTL(d *amqp.Delivery, queue string) (int64, bool) {
	if d.Expiration != "" {
		ms, err := strconv.ParseInt(d.Expiration, 10, 64)
		return ms, err == nil && ms >= 0
	}
	ttl, _, ok := carriedTTL(d, queue)
	return ttl, ok
}

// carriedTTL is the TTL in [ttlHeader], and the moment in [dueHeader] it runs
// from, of a copy back from one of queue's delay queues.
//
// The two headers stay on the copy wherever it goes next, and they mean
// something only on the way back from the delay. A copy rejected onto its
// queue's dead-letter route is a dead letter, and RabbitMQ removes
// `expiration` on every dead-letter hop, so a dead letter has no TTL. Moved
// back to its queue by a shovel or the management UI, which publish to the
// default exchange with the queue's name and keep the headers, it would
// otherwise look like a copy back from the delay whose TTL ran out long ago,
// and go back to the dead-letter queue on every attempt. So the headers count
// only on a delivery whose latest dead-lettering ([expiredFromDelay]) was its
// expiry from one of queue's delay queues, and that reached queue by the route
// out of one: the default exchange, with the queue's own name.
func carriedTTL(d *amqp.Delivery, queue string) (ttl, due int64, ok bool) {
	if d.Exchange != "" || d.RoutingKey != queue || !expiredFromDelay(d.Headers, queue) {
		return 0, 0, false
	}
	ttl, ok = asInt(d.Headers[ttlHeader])
	if !ok || ttl < 0 {
		return 0, 0, false
	}
	due, ok = asInt(d.Headers[dueHeader])
	if !ok {
		return 0, 0, false
	}
	return ttl, due, true
}

// expiredFromDelay reports whether the latest dead-lettering recorded in h was
// an expiry from one of queue's delay queues.
//
// RabbitMQ keeps `x-death` latest first: a new entry goes to the front, and
// an entry for a queue and reason already listed moves there. The first entry
// is therefore the hop that put the message where it is now.
func expiredFromDelay(h amqp.Table, queue string) bool {
	deaths, ok := h[deathHeader].([]any)
	if !ok || len(deaths) == 0 {
		return false
	}
	latest, ok := deaths[0].(amqp.Table)
	if !ok {
		return false
	}
	if reason, _ := latest["reason"].(string); reason != deathExpired {
		return false
	}
	from, _ := latest["queue"].(string)
	bucket, ok := strings.CutPrefix(from, queue+rabbit.DelayPrefix)
	if !ok {
		return false
	}
	ms, err := strconv.ParseInt(bucket, 10, 64)
	return err == nil && ms > 0
}

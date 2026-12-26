package rabbitmq

import (
	"context"
	"errors"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/internal/errcode"
	"github.com/iqhive/iqmq/internal/rabbit"
	"github.com/iqhive/iqmq/internal/rabbit/confirm"
	"github.com/iqhive/iqmq/internal/rabbit/delay"
	"github.com/iqhive/iqmq/internal/rabbit/protocol"
)

var _ mq.Source = (*source)(nil)

// source is one consumer: one AMQP channel, one `basic.qos` prefetch, one
// delivery-tag space and one token table.
//
// RabbitMQ PUSHES: `basic.consume` gives the client a stream of deliveries and
// the client's only flow control is the prefetch and the pace at which it
// settles. The SPI asks for a pull `Fetch`. [driverkit.PushAdapter] is what
// makes the two meet, and its bound is what makes the meeting safe — a
// consumer that buffered without bound would turn a slow handler into
// unbounded memory growth, which the specification forbids.
//
// The prefetch is the ring's capacity, the token table's size and the
// per-delivery storage's length, all three, and that is not a coincidence: the
// broker will not have more than `prefetch` deliveries unsettled at this
// consumer, so anything sized larger would be storage nothing can fill and
// anything smaller would be a ring the broker can overrun. The broker's count
// and the table's are not the same count at every instant, though: a
// settlement frees its slot only after its frame is written, and the broker
// can send the next delivery in between, which is why a full table is WAITED
// on rather than read as a broker that overran its prefetch ([source.claimSlot]).
type source struct {
	b        *Backend
	topic    string
	sub      string
	names    rabbit.Names
	prefetch int
	env      *driverkit.Envelope
	opts     protocol.Options
	delay    delay.Strategy
	adapter  *driverkit.PushAdapter
	// tokens resolves a settlement back to its delivery tag, and its
	// generation is what makes a stale settlement detectable: a reconnection
	// invalidates every token, so a settlement carrying one from before is
	// refused with ErrLeaseLost rather than applied to whatever delivery
	// took the slot.
	tokens *driverkit.TokenTable
	// tag is this consumer's own `basic.consume` tag, which is what
	// `rabbitmqctl list_consumers` shows and what a broker-side cancel
	// names.
	tag string

	// attachMu serialises attachment. It is a second lock and not a flag,
	// because an attach performs I/O -- a declaration, a `basic.qos`, a
	// `basic.consume` -- and holding `mu` across that would block every
	// settlement for the length of a round trip.
	//
	// It exists because TWO routes repair a broken source and they can run at
	// once: the pump's own `NotifyClose` handler, and the backend's
	// supervision loop after a lost connection. Without it both attach, the
	// source ends up with two channels and two `basic.consume`s for one
	// subscription, and the broker then hands the same message to each --
	// which is a delivery the caller sees twice with only one of them
	// settleable. `FuzzRabbitTagSettlement` found it.
	attachMu sync.Mutex
	// turn keeps the order of the delayed nacks' re-publications on the
	// consume channel: [settler.writePark] runs with it held, from taking the
	// tag to the end of the write. It is [sink.turn] on the consuming side,
	// and it is separate from `mu` for the same reason: the write can wait for
	// as long as a `connection.blocked` alarm lasts, and the pump needs `mu`.
	// Taken before `mu`, never while holding it.
	turn turn

	mu sync.Mutex
	// ch is the current channel, or nil while a reconnection is in flight.
	ch client.Channel
	// chConn is the connection ch was opened on. It is what lets an attach
	// tell a live channel on the CURRENT connection -- which it must leave
	// alone -- from one a failed dial attempt left behind on a connection
	// that has since been replaced.
	chConn client.Conn
	// tr is the confirm bookkeeping for the RE-PUBLICATIONS a delayed nack
	// makes. The consume channel is in confirm mode for that one reason:
	// parking a message in a delay queue and then acknowledging the original
	// is only safe if the parked copy is known to be stored, and a confirm
	// is the only thing that knows.
	tr *confirm.Tracker
	// confirms and returns are the current channel's notifications, which its
	// pump reads. Close needs them for [Backend.dropChannel].
	confirms <-chan amqp.Confirmation
	returns  <-chan amqp.Return
	// gen is the channel generation. It is carried on every delivery and
	// checked at settlement, which is the second of the two staleness
	// guards: the token table catches a token from before an invalidation,
	// and this catches a delivery whose channel has been replaced without
	// one.
	gen uint32
	// pumpCancel stops the CURRENT channel's pump, and it is what keeps a
	// delivery from the old channel out of the ring.
	//
	// The window it closes is the engine's own recurring defect class in a
	// driver's clothing: a record placed somewhere the source holds it while
	// the source is being torn down. `admit` checks the generation before it
	// claims a token, and then BLOCKS in `PushAdapter.Push` while the ring is
	// full -- which is the normal case under backpressure. If the channel
	// goes during that block, the drain in `invalidate` runs and the blocked
	// push then inserts a delivery the broker has already requeued, so the
	// caller is handed a delivery nobody can settle AND the same message
	// arrives again on the new channel. `FuzzRabbitTagSettlement` found it in
	// forty seconds.
	//
	// Cancelling the pump's context makes the blocked push return rather than
	// insert, and `invalidate` cancels BEFORE it drains, so a push that had
	// already completed is drained and one that had not is refused.
	pumpCancel context.CancelFunc
	// pumpDone is the current pump's context's Done, closed once the channel
	// is given up (pumpCancel), replaced, or the backend closes. A delayed
	// nack waiting for the declaration turn gives up on it
	// ([settler.ensureDelay]), because the deliveries the channel handed out
	// went with it. It is set with `gen`, under `mu`.
	pumpDone <-chan struct{}
	// parks are the delayed-nack re-publications waiting for their confirm,
	// keyed by delivery tag. There is at most one per in-flight settlement,
	// so the map is bounded by the prefetch.
	parks map[uint64]*parkWait
	// started records that the caller has asked for a delivery at least
	// once, which is when the `basic.consume` happens. See [source.attach].
	started bool

	// cancelled records that the BROKER cancelled this consumer, which
	// happens when the queue it was consuming is deleted. It is a different
	// condition from a close and is reported differently: the caller did not
	// close anything, and the queue is gone. A reconnection whose
	// `basic.consume` meets 404 sets it too (see [source.markGone]), because
	// that is the same deletion seen by a source that had no channel to hear
	// the cancel on. A cancel that can be RabbitMQ 4.3's consumer timeout
	// sets it only once the broker has said the queue is gone
	// ([source.resubscribe]).
	cancelled atomic.Bool
	// refused records that the broker refused a reconnection's
	// `basic.consume` for this started source with something other than 404
	// (see [source.consumeRefused]), and that nothing has attached it since.
	// While it is set a Fetch asks the broker again, as the first Fetch of a
	// source that has never started does, instead of only waiting for the
	// next reconnection: an active/standby pair whose standby took the
	// exclusive consumer during an outage would otherwise never fail back
	// to this client. It is set under `attachMu` and cleared where a channel
	// is installed.
	refused atomic.Bool
	// stale counts the deliveries this source dropped because their channel
	// had been replaced before they reached the ring. It is exported for a
	// test because the property is invisible from the portable API: a source
	// that handed out a superseded delivery would fail a settlement the
	// caller can do nothing about, and the only way to tell that apart from
	// a source that never reached the case is to count.
	stale atomic.Uint64
	// slotWaits counts the deliveries that found the token table full and
	// waited for a slot, which is [source.claimSlot]'s path. It is exported
	// for a test for [source.stale]'s reason: the wait is invisible from the
	// portable API, and a test that did not force it would pass without ever
	// reaching it.
	slotWaits atomic.Uint64
	// stranded mirrors "this consumer has started and has no channel" OUTSIDE
	// `mu`, and it is the only thing [Backend.Health] reads from a source.
	//
	// It is an atomic for [sink.stranded]'s reason: `settler.settle` held
	// `mu` across the `basic.publish` a delayed nack parks with, so a Health
	// that took `mu` could wait on the socket. The write holds only the turn
	// now, and Health still takes neither. It is written only where `ch`
	// is, under `mu`, and it carries `started` with it because a source that
	// has never fetched has no channel ON PURPOSE (see [source.attach]).
	stranded atomic.Bool
	// repairing and repairCause are [sink.repairing] and [sink.repairCause] on
	// the consuming side, and carry the same trade-off: the state a caller is
	// told about is DERIVED from a flag the repair goroutine owns for exactly
	// its own lifetime, and the cause is best effort.
	repairing   atomic.Bool
	repairCause atomic.Pointer[repairFailure]

	// alone is the turn of the moves made on a channel of their own, so a
	// source has at most one open for them ([source.moveAlone]).
	alone turn
	// denied records that the broker last refused this client's user the
	// default exchange, which every move needs. A move is then made alone, and
	// its first refusal is final ([source.parkUnmappable]).
	denied atomic.Bool
	// moves are the moves Close waits for ([source.awaitMoves]). cut is closed
	// once it has stopped waiting, and ends those that are left.
	moves sync.WaitGroup
	cut   chan struct{}

	closed    chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

// store is ONE ATTACHMENT's delivery storage: the decoded message and the
// protocol fields for each of the token table's slots, indexed by the slot.
//
// It belongs to the attachment and not to the source, and that is the whole
// point of the type. The slot INDEX comes from the token table, whose
// `InvalidateAll` frees every slot at once on a reconnection or a channel
// exception -- so the replacement channel's pump can claim a slot whose
// previous delivery the old pump is still decoding into, or whose *Message a
// CALLER is still holding. Source-wide storage made both of those the same
// memory: two pumps writing one `mq.Message` (which the race detector found
// through `FuzzRabbitTagSettlement`) and, worse and silently, a body the specification
// says stays borrowed until the delivery is settled being overwritten under a
// caller who is reading it.
//
// One allocation pair per attachment is the whole cost, and an attachment
// happens on the first Fetch and once per outage.
type store struct {
	msgs []mq.Message
	flds []protocol.Fields
	// counts is how the broker this attachment is on counts its deliveries.
	counts counting
	// crowded ends the long waits of the undecodable deliveries once every
	// slot of the prefetch is taken ([source.awaitMove]): it is closed then,
	// and nil until a delivery needs the next one. Only the pump touches it.
	crowded chan struct{}
}

// newStore is the storage of an attachment on cn, sized to the prefetch because
// that is the token table's capacity and therefore the highest slot index it
// can hand out.
func (s *source) newStore(cn client.Conn) *store {
	return &store{
		msgs: make([]mq.Message, s.prefetch),
		flds: make([]protocol.Fields, s.prefetch),
		counts: counting{
			quorum: s.b.fx.quorum, broker: versionOf(cn),
			queue: s.names.Queue, delayed: s.names.DelayExchange,
		},
	}
}

// deliveryRef is what a settlement needs in order to act: the delivery tag,
// the channel it was issued on, and the generation that channel had.
//
// The CHANNEL is in the reference and not read from the source, and that is
// the guard: a settlement resolved against the source's current channel would
// send an ack for an old tag on a new channel, which is the disqualifier.
// Holding the channel means a stale settlement can be recognised by comparing
// generations and refused before any frame is written.
type deliveryRef struct {
	ch  client.Channel
	tag uint64
	gen uint32
}

// newSource builds a consumer and attaches its first channel.
func (b *Backend) newSource(ctx context.Context, cfg mq.SourceConfig, n rabbit.Names) (*source, error) {
	env, err := driverkit.NewEnvelope(driverkit.EnvelopeConfig{
		Mode:         cfg.Metadata,
		Capabilities: b.caps,
	})
	if err != nil {
		return nil, err
	}
	tokens, err := driverkit.NewTokenTable(cfg.Prefetch)
	if err != nil {
		return nil, err
	}
	adapter, err := driverkit.NewPushAdapter(driverkit.PushConfig{Capacity: cfg.Prefetch})
	if err != nil {
		return nil, err
	}
	strategy, err := b.delayStrategy()
	if err != nil {
		return nil, err
	}
	s := &source{
		b:        b,
		topic:    cfg.Topic,
		sub:      cfg.Subscription,
		names:    n,
		prefetch: cfg.Prefetch,
		env:      env,
		opts:     b.options(cfg.Metadata),
		delay:    strategy,
		adapter:  adapter,
		tokens:   tokens,
		tag:      b.cfg.ConsumerTagPrefix + "-" + strconv.FormatUint(b.nextSeq(), 36),
		turn:     newTurn(),
		alone:    newTurn(),
		parks:    make(map[uint64]*parkWait, 4),
		cut:      make(chan struct{}),
		closed:   make(chan struct{}),
	}
	if err := s.declare(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// declare creates or asserts this subscription's topology.
//
// It is separate from [source.attach] and runs at OPEN, which is the half of
// the lazy attachment that is not lazy and must not be: a publication made
// between opening a consumer and its first Fetch has to reach the queue, and a
// queue that did not exist yet would have discarded it. Every conformance
// scenario opens its consumer first and publishes second, and so does every
// sensible caller.
//
// The declaration is on a channel of its own and the channel is closed again,
// for the reason [Backend.ensure] gives: a declaration the broker refuses is a
// channel exception, and a channel exception on the consume channel would take
// the consumer with it.
//
// Opening its consumers again is what a caller is told to do once somebody has
// deleted the topic's exchange ([errExchangeDeleted]), and how one goes on from a
// deleted queue. So with [Config.Declare] on the open brings back all of the
// subscription's route, whatever the ledger says of it.
func (s *source) declare(ctx context.Context) error {
	decl, err := s.b.channelOnWithin(ctx, s.b.conn())
	if err != nil {
		return err
	}
	if err := s.b.ensure(ctx, decl, s.names, true); err != nil {
		_ = decl.Close()
		return err
	}
	if err := decl.Close(); err != nil {
		return s.b.errs.Map(mq.OpOpen, s.topic, s.sub, err)
	}
	return nil
}

// attach opens a channel, sets the prefetch, starts the consumer and starts
// the goroutine that moves deliveries into the ring.
//
// The order is the one that matters: `basic.qos` BEFORE `basic.consume`. The
// broker applies a prefetch to the consumers started after it, so a consume
// that ran first would be an unbounded one for its whole life — the ring would
// then be the only bound, and a broker pushing into a full ring is a broker
// whose own flow control never sees the slow consumer.
//
// It is called from the FIRST Fetch and not from the open, and the lateness is
// deliberate. RabbitMQ pushes: a `basic.consume` makes the broker start
// sending, and every message it sends counts against the prefetch and starts
// its acknowledgement deadline whether or not anybody has asked for a
// delivery. A source that consumed at open would therefore hold `prefetch`
// messages unacknowledged from the moment it existed — a lease ticking against
// a caller who has not called Fetch — and the SPI's Source is a PULL shape
// whose deliveries are asked for.
//
// Two properties fall out of it that no amount of care inside an
// eagerly-attached source recovers, because both are properties of the
// BROKER's queue and not of the client's buffer: a message expires by its own
// TTL while it is queued and not after it has been pushed, and a priority
// queue serves the most urgent message it HOLDS. Both were failing their
// conformance probes against a real broker before this, with the message
// already sitting in this driver's ring.
func (s *source) attach(ctx context.Context) error {
	s.attachMu.Lock()
	defer s.attachMu.Unlock()
	return s.attachLocked(ctx)
}

// reattach starts the consumer again after a reconnection, and does nothing at
// all for a source whose first Fetch has not happened yet or whose consumer
// the broker cancelled.
//
// The first exception is what lazy attachment costs the dial loop: a source
// that had never consumed must not start consuming because the connection was
// replaced, or a caller who opened a consumer and never read from it would
// find the broker pushing into it after an outage and not before one.
//
// The second is a source whose queue went away (see [source.onCancel]). Its
// ring is closed and every Fetch answers CodeNotFound, so a consumer started
// for it would take up to `prefetch` messages that nothing ever reads. And
// when the queue has stayed gone, the `basic.consume` meets a 404 that fails
// the whole dial attempt, every attempt, and one deleted subscription keeps
// the client from reconnecting at all. A cancel that lands while this attach
// is under way is the same source, so its refusal is not a dial failure
// either.
//
// A `basic.consume` the broker REFUSES is this source's failure too, and not
// the dial's. The refusal is a channel exception, so the connection it came
// on is sound, and the next attempt would meet the same refusal. With
// [Config.Declare] off, a queue deleted while the client was disconnected
// answers 404 on every attempt, because nothing declares it again. With
// Declare on, the topology replay that runs before this has declared it
// again, so the consume succeeds and the source reads the new, empty queue.
// A standby that took the exclusive consumer during the outage earns a 403 on
// every attempt either way. Returning the refusal used to keep the whole
// client from reconnecting, with every publisher refused for good, because of
// one consumer. See [source.consumeRefused] for what the source does instead.
// Only a failure that is not a channel exception, which is the connection's,
// goes back to the dial loop.
func (s *source) reattach(ctx context.Context) error {
	s.attachMu.Lock()
	defer s.attachMu.Unlock()
	s.mu.Lock()
	started := s.started
	s.mu.Unlock()
	if !started || s.cancelled.Load() {
		return nil
	}
	err := s.attachLocked(ctx)
	if err == nil || s.cancelled.Load() {
		return nil
	}
	if !IsChannelException(err) {
		return err
	}
	s.consumeRefused(err)
	return nil
}

// consumeRefused answers the broker refusing a `basic.consume` for this
// started source, on a reconnection or on the Fetch that asks again after
// one. attachMu is held, so no other route can install a channel while it
// runs and the source it marks is the one that was refused.
//
// A 404 is the queue deleted while this source had no channel, which is the
// news a broker cancel brings when it has one, and the answer is the same:
// the source is gone and every Fetch reports CodeNotFound. RabbitMQ also
// answers 404 for a classic queue whose node is down, during a rolling
// restart for example, and the source cannot tell that from a deletion. The
// broker cancels a connected consumer of such a queue as well, so this is
// the answer a connected consumer already gets, and the caller opens a new
// consumer once the node is back.
//
// Any other refusal leaves the source with no channel. Health reports it with
// the broker's reason, and [source.refused] makes each new Fetch ask the
// broker again and report the refusal, as a standby that has never started
// does, until a consume succeeds. The next reconnection asks again too. A
// Fetch that was already waiting goes on waiting, because nothing short of
// closing the ring can wake it.
func (s *source) consumeRefused(err error) {
	if code, _ := ReplyCode(err); code == amqp.NotFound {
		s.markGone()
		return
	}
	s.repairCause.Store(&repairFailure{advice: errConsumeRefused, cause: err})
	s.refused.Store(true)
}

// markGone is [source.onCancel]'s answer for a source whose queue was deleted
// while it had no channel, or that the broker cancelled when the cancel could
// have been a consumer timeout ([source.resubscribe]). The ring is closed,
// which wakes a parked Fetch, and the tokens are invalidated. `cancelled` is
// set under `mu` for [source.attachLocked]'s install check.
func (s *source) markGone() {
	s.mu.Lock()
	s.cancelled.Store(true)
	s.mu.Unlock()
	s.invalidate()
	_ = s.adapter.Close()
}

// attachLocked is [source.attach]'s body. attachMu is held.
func (s *source) attachLocked(ctx context.Context) error {
	// The caller's context bounds the DECISION to attach and not the
	// consumer's life: a Fetch whose context has already expired must not
	// open a channel and start the broker sending, because nothing would then
	// read what arrives. `basic.consume` itself is given the BACKEND's
	// context, for the reason below.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.gone(); err != nil {
		return err
	}
	// A source with a channel on the CURRENT connection is attached, and
	// attaching it again would orphan that channel rather than replace it.
	// `attachMu` serialises the three routes that attach -- the first Fetch,
	// a channel exception's repair and the dial loop's re-attach -- but it
	// does not stop them running one after another, and the second of two
	// back-to-back attaches used to install a new channel over a live one
	// without closing it or cancelling its consumer. The broker then went on
	// filling the orphan's prefetch with messages no pump reads and nothing
	// redelivers until the connection dies, and it bumped the generation, so
	// the delivery the caller held from the live channel was refused as stale.
	//
	// The sequence that does it is a consumer whose FIRST Fetch -- the one
	// that starts it; a started source's Fetch attaches only while
	// `refused` is set and no reconnection is under way -- lands while
	// the dial loop is between installing the new connection and reaching
	// this source: the Fetch attaches on the new connection and sets
	// `started`, and the dial loop's `reattach` then attaches again. Every
	// double attach `FuzzRabbitTagSettlement` produced was that one, and its
	// seed 2fb2f184e2f948b5 saw it as a "stale" drop that succeeded: the
	// channel the target's fault closed was the orphan, so the delivery's own
	// channel had never been replaced.
	//
	// "Has a channel" is not the test, because a channel can be installed on
	// a connection that is gone. A dial attempt that fails part-way closes the
	// connection it has just made, and the next attempt runs without the
	// invalidation that clears `s.ch` before the first -- so a source it had
	// already attached arrives still holding a channel on the closed
	// connection. Skipping it left the repair to that channel's own close
	// notification and nothing else
	// (`TestCriticalARedialThatFailsPartwayReattachesEveryHandle`). Such a
	// channel is retired here exactly as a lost one is, and replaced. The
	// connection is compared rather than the channel's own closed flag
	// because every caller that can find a channel installed is the dial loop
	// on a NEW connection, so "on the current connection" is the whole
	// question; a channel that dies on the current connection is its pump's
	// to answer.
	cn := s.b.conn()
	s.mu.Lock()
	cur, curConn := s.ch, s.chConn
	s.mu.Unlock()
	if cur != nil {
		if curConn == cn {
			return nil
		}
		s.invalidate()
	}
	s.restoreDelayExchange(ctx, cn)
	ch, err := s.b.channelOnWithin(ctx, cn)
	if err != nil {
		return err
	}
	if err := ch.Qos(s.prefetch, 0, false); err != nil {
		_ = ch.Close()
		return s.b.errs.Map(mq.OpOpen, s.topic, s.sub, err)
	}
	// Confirm mode on a CONSUME channel, for the one reason given on
	// [source.tr]: a delayed nack parks the message and then acknowledges
	// the original, and doing that without a confirm would lose the message
	// whenever the park did not land.
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return s.b.errs.Map(mq.OpOpen, s.topic, s.sub, err)
	}
	confirms := make(chan amqp.Confirmation, s.prefetch+1)
	ch.NotifyPublish(confirms)
	// A park in a delay queue is `mandatory` ([parkMandatory]), so a delay
	// queue that has gone (an operator deleted it, or it expired between its
	// declaration and the park) answers with a `basic.return` and then a
	// `basic.ack`. Without this listener the library drops the return and the ack alone
	// reads as a park that landed. UNBUFFERED, as on [sink.attach]: that is
	// what keeps the return ahead of the confirm behind it.
	returns := make(chan amqp.Return)
	ch.NotifyReturn(returns)
	cancels := make(chan string, 1)
	ch.NotifyCancel(cancels)
	lost := make(chan *amqp.Error, 1)
	ch.NotifyClose(lost)
	// A SECOND close listener, for [source.claimSlot] alone. `NotifyClose`
	// registers listeners rather than replacing one -- amqp091 appends to
	// `Channel.closes` and broadcasts to all of them, and the fake does the
	// same -- so a slot wait can select on this one without consuming the
	// notification the pump repairs from. The alternative was to peek at
	// `lost` and put the value back, which cannot be done safely: the library
	// CLOSES that channel after broadcasting, and a send on it panics.
	dead := make(chan *amqp.Error, 1)
	ch.NotifyClose(dead)

	// `autoAck` is false: the explicit settlement is the whole point, and
	// an auto-acknowledged consumer would acknowledge a message before the
	// handler ran. `exclusive` is [Config.ExclusiveConsumer], off by
	// default because the competing consumers are what a subscription
	// means. `noLocal` is not implemented by RabbitMQ at all and is false.
	// The BACKEND's lifetime context and not the caller's, and it is
	// deliberate: `basic.consume`'s context bounds the consumer's whole life
	// rather than the call that started it, so passing the caller's would
	// cancel the consumer when whoever opened it returned. It is what
	// `Close` and the backend's own teardown cancel. contextcheck cannot
	// know that, hence the exemption.
	//nolint:contextcheck // the consumer outlives the call that opens it; the backend's context is what bounds it
	deliveries, err := ch.ConsumeWithContext(s.b.ctx, s.names.Queue, s.tag, false, s.b.cfg.ExclusiveConsumer, false, false, amqp.Table(s.b.cfg.ConsumeArgs))
	if err != nil {
		_ = ch.Close()
		return s.b.errs.Map(mq.OpFetch, s.topic, s.sub, err)
	}

	pctx, pcancel := context.WithCancel(s.b.ctx)
	st := s.newStore(cn)
	// The closed check, the install and the pump's REGISTRATION are one
	// critical section, for [sink.attach]'s reason and with the same
	// consequence if they are not: the check at the top of this function is
	// an early-out, the whole of [source.Close] can run between it and here,
	// and `s.wg.Add(1)` would then land while Close is inside `s.wg.Wait()`.
	// `sync` calls that a data race and may answer it with "WaitGroup misuse:
	// Add called concurrently with Wait", and the source would be left with a
	// consumer and a pump goroutine that nothing closes, because `b.forget`
	// has already dropped it.
	//
	// A broker cancel is checked here too, and for the same reason:
	// [source.onCancel] sets the flag under `mu`, so an attach that passed the
	// early check either installs first, and the cancel is then about a
	// channel this source has already replaced, or sees the flag and installs
	// nothing. Installing after the flag was set was the dial loop's zombie
	// consumer by another route.
	s.mu.Lock()
	if err := s.gone(); err != nil {
		s.mu.Unlock()
		pcancel()
		_ = ch.Close()
		return err
	}
	if s.pumpCancel != nil {
		s.pumpCancel()
	}
	s.ch, s.chConn = ch, cn
	s.tr, s.confirms, s.returns = confirm.NewTracker(s.prefetch), confirms, returns
	s.pumpCancel, s.pumpDone = pcancel, pctx.Done()
	s.started = true
	s.stranded.Store(false)
	// A channel installed answers every earlier failure to get one, so
	// neither a refusal nor its reason can outlive it. A reason left behind
	// would be reported for this source after a later loss, in the window
	// before the repair or the dial loop takes over.
	s.refused.Store(false)
	s.repairCause.Store(nil)
	s.gen++
	gen := s.gen
	s.wg.Add(1)
	s.mu.Unlock()

	// The pump's context is derived from the BACKEND's and not from the
	// caller's, which is the whole point of [source.pumpCancel]: the pump
	// outlives the attach that started it and is stopped by the generation
	// changing, not by whoever asked for the re-attach returning.
	//nolint:contextcheck // the pump outlives the call that starts it; its own cancel is what bounds it
	go s.pump(pctx, gen, st, deliveries, confirms, returns, cancels, lost, dead)
	return nil
}

// pump moves deliveries from the library's channel into the ring, and reads
// this channel's other notifications.
//
// It is one goroutine per attached channel, and it exits when the channel goes
// or the source has closed. The generation it was started with is what it stamps
// on every delivery, so a delivery that was in flight when the channel was
// replaced is recognisable afterwards.
//
// While the source closes, the pump takes in no more deliveries. It reads the
// broker's other answers until Close has stopped waiting for the moves that need
// them ([source.awaitMoves]).
//
// It is also the ONLY reader of the channel's close notification, and so the
// only thing that repairs a channel exception. Every exit is therefore one of
// two kinds: the pump has answered the close itself (`lost`, or a broker-side
// cancel), or somebody else has already claimed the channel -- its context is
// cancelled by `claimLost` and by a replacing attach -- or the source is
// closing. An exit of any other kind leaves the source holding a dead channel
// that nothing will ever replace.
func (s *source) pump(ctx context.Context, gen uint32, st *store, deliveries <-chan amqp.Delivery, confirms <-chan amqp.Confirmation, returns <-chan amqp.Return, cancels <-chan string, lost, dead <-chan *amqp.Error) {
	defer s.wg.Done()
	closed, cut := s.closed, chan struct{}(nil)
	for {
		select {
		case d, ok := <-deliveries:
			if !ok {
				// The library closes the delivery channel when the consumer
				// ends, which is either a cancel or the channel closing.
				// Both are reported through their own notifications, so this
				// branch only stops reading.
				//
				// It must not RETURN, even when the confirm and cancel
				// channels have closed as well. They all close together when
				// the channel shuts down, and the close error is still
				// waiting on `lost` -- which is the one notification that
				// repairs the source. It used to return here, and whenever
				// `select` happened to take the three closed channels before
				// `lost` the channel exception was never answered: the source
				// kept the dead channel with its generation unchanged, no
				// consumer on the broker, and a Fetch that waited for ever.
				// About one channel exception in a hundred and fifty went
				// that way against the fake. `lost` is
				// closed on every shutdown, so the loop always reaches it.
				deliveries = nil
				continue
			}
			if err := s.admit(ctx, gen, st, dead, &d); err != nil {
				// A failed admission is the end of this pump only when the
				// pump is finished anyway. `admit` also fails when its own
				// `basic.nack` of an unmappable delivery meets a channel that
				// has just closed, and returning then was the second way the
				// pump left without reading `lost`: a poison message arriving
				// as its channel took an exception stranded the source. A
				// closing source refuses every delivery, and a move may still
				// need the pump then.
				if ctx.Err() != nil {
					return
				}
			}
			if st.crowded != nil && s.tokens.Live() >= s.prefetch {
				// The broker sends nothing more until a slot is free.
				close(st.crowded)
				st.crowded = nil
			}
		case c, ok := <-confirms:
			if !ok {
				confirms = nil
				continue
			}
			s.confirmTag(gen, c.DeliveryTag, c.Ack)
		case r, ok := <-returns:
			if !ok {
				returns = nil
				continue
			}
			s.onReturn(gen, &r)
		case tag, ok := <-cancels:
			if !ok {
				cancels = nil
				continue
			}
			cancelled, ours, again := s.onCancel(gen, tag)
			if !ours {
				// A `basic.cancel` for a consumer that is not this source's
				// is not this pump's news, and returning on it was a fourth
				// exit that skipped `lost` -- the class, with
				// the source left holding a dead channel nothing repairs.
				// One channel carries one consumer here, so it takes a broker
				// that cancels by a tag it was not given; the pump does not
				// need to be right about that to be safe.
				continue
			}
			if cancelled != nil {
				s.retire(cancelled, confirms, returns)
			}
			if again {
				// NOT the pump's context, for the reason on the `lost`
				// branch: `onCancel` has cancelled it.
				s.resubscribe()
			}
			return
		case aerr := <-lost:
			// The confirms the library handed over before the close are the
			// broker's answers, sent before it closed the channel, and are
			// applied first. `select` picks at random between this and
			// `confirms` when both are ready, so a park the broker had stored
			// and confirmed was woken by the close half the time: with a 404
			// for the plugin's exchange it then read as refused, LeaseLost,
			// although its copy comes back after the delay
			// (TestAParkConfirmedBeforeItsChannelClosedIsNotReadAsRefused).
			s.applyBuffered(gen, confirms)
			// NOT the pump's context. `onChannelLost` calls `claimLost`
			// first, and that cancels this very context -- so a repair given
			// it would start with it already done and fail every time. It
			// derives its own bound from the backend's.
			//nolint:contextcheck // claimLost cancels the pump's context, so the repair cannot be bounded by it
			s.onChannelLost(gen, reasonOf(aerr))
			return
		case <-ctx.Done():
			return
		case <-closed:
			deliveries, cancels, closed, cut = nil, nil, nil, s.cut
		case <-cut:
			return
		}
	}
}

// admit turns one AMQP delivery into a [mq.DriverDelivery] and pushes it into
// the ring, blocking while the ring is full.
//
// The block is the backpressure: the library's delivery goroutine waits here,
// so the broker's own prefetch accounting sees a consumer that is not
// settling. It returns an error when the ring refuses the delivery -- the pump's
// context is done or the source is closing -- and when rejecting an unmappable
// delivery fails, which on this protocol means the channel has closed. The
// pump reads only the first as the end of its work (see [source.pump]).
func (s *source) admit(ctx context.Context, gen uint32, st *store, dead <-chan *amqp.Error, d *amqp.Delivery) error {
	s.mu.Lock()
	if s.ch == nil || s.gen != gen {
		// The channel was replaced while this delivery was in flight. The
		// broker has already taken the delivery back -- an unacknowledged
		// delivery on a closed channel is requeued -- so handing it to a
		// caller would hand out a delivery nobody can settle.
		s.mu.Unlock()
		s.stale.Add(1)
		return nil
	}
	ch := s.ch
	s.mu.Unlock()

	if s.expiredOnReturn(d) {
		// The broker would have expired it had the dead-letter hop left its
		// `expiration` alone, so it goes where an expired message goes: onto
		// the queue's dead-letter route, or nowhere when there is none.
		return ch.Nack(d.DeliveryTag, false, false)
	}
	token, ok := s.claimSlot(ctx, gen, dead, &deliveryRef{ch: ch, tag: d.DeliveryTag, gen: gen})
	if !ok {
		// The wait for a slot ended because the channel died or was
		// replaced, or the source is closing, so the broker has taken the
		// delivery back (or will, when the channel closes) and nothing is
		// handed out. Only the first two are a STALE delivery; a closing
		// source is not replacing anything.
		if !s.isClosed() {
			s.stale.Add(1)
		}
		return nil
	}
	slot := uint32(token)
	msg, fields := &st.msgs[slot], &st.flds[slot]
	info, err := decode(s.b.proto, msg, fields, d, s.opts, s.topic, s.sub, st.counts, s.b.clock.Now())
	if err != nil {
		// A delivery this driver cannot map is a poison message: it is in
		// the queue and nothing can read it. It is rejected onto the
		// dead-letter route when there is one and moved to the back of the
		// queue when there is not (see rejectUnmappable).
		//nolint:contextcheck // a move outlives the pump that met the delivery; the backend's context bounds it
		return s.rejectUnmappable(st, ch, d, token)
	}
	if lease := s.b.fx.lease; lease > 0 {
		info.LeaseExpires = info.ReceivedAt.Add(lease)
	}
	if s.env.Mode() != mq.MetadataNativeStrict {
		if uerr := s.env.Unwrap(msg, msg); uerr != nil {
			//nolint:contextcheck // a move outlives the pump that met the delivery; the backend's context bounds it
			return s.rejectUnmappable(st, ch, d, token)
		}
	}
	dd := mq.DriverDelivery{
		Message: msg,
		Info:    info,
		Token:   token,
		Ref:     nil,
		Native:  d,
		Gen:     gen,
	}
	if err := s.adapter.Push(ctx, dd); err != nil {
		// The ring is closed, which means the source is closing. The
		// delivery is left unsettled so that the broker redelivers it,
		// which is what the specification asks a closing source to do with what it never
		// handed out.
		_ = s.tokens.Release(token)
		return err
	}
	return nil
}

// expiredOnReturn reports whether d is a copy back from this subscription's
// delay queue that has waited in the queue for longer than its own TTL since
// it came back.
//
// The broker cannot tell: it removed the copy's `expiration` on the
// dead-letter hop out of the delay queue, so the park carried the TTL and the
// moment it starts to run instead (see [parkExpiration]). Only a copy whose
// latest hop was out of one of this queue's delay queues counts
// ([carriedTTL]). Dead-lettered from there, whether it stays a dead letter or
// is moved back to this queue later, it is a dead letter, and RabbitMQ does not
// expire those.
//
// The two clocks are the parking client's and this one's, so a skew between
// them moves the expiry by as much.
func (s *source) expiredOnReturn(d *amqp.Delivery) bool {
	ttl, due, ok := carriedTTL(d, s.names.Queue)
	if !ok || due > math.MaxInt64-ttl {
		return false
	}
	return s.b.clock.Now().UnixMilli() > due+ttl
}

// claimSlot takes a token for one delivery, WAITING for a slot rather than
// leaving the delivery unsettled when every slot is in use.
//
// The table is prefetch-sized and the broker never has more than the prefetch
// unacknowledged at this consumer, so a full table used to be read as "the
// broker sent more than it said it would" and the delivery was left unsettled
// and counted. It is not that. A settlement WRITES its frame and only then
// frees its slot (`settler.settle`: the act, then `Complete`), and the broker
// answers the frame by sending the next delivery at once -- so the pump can
// meet that delivery in the window between the two, with the table still
// full. Left unsettled on a LIVE channel, the delivery is not redelivered:
// RabbitMQ gives an unacknowledged delivery back only when its channel closes,
// so it sat in the consumer's prefetch, never handed to anybody, for as long
// as the channel lived, and the prefetch was one smaller for all of that time.
// `drivers/activemq/stomp` met the same drop and answered
// it the same way.
//
// The wait is short on a live channel: the slot it waits for belongs to a
// settlement that has already written its frame, and that settlement frees the
// slot without needing this goroutine -- `basic.ack` and `basic.nack` are
// written and not answered. It ends early, and reports false, in three cases,
// because in each the delivery is the broker's again:
//
//   - The channel DIES. This is the one that nothing else would notice: the
//     pump is the only reader of the channel's close notification and it is
//     waiting here, so a wait that asked only whether the channel had been
//     REPLACED would wait for the replacement that its own caller is the one
//     to start -- until a caller happened to settle something, and for ever
//     when the caller was waiting for this very delivery before settling.
//     `TestCriticalAChannelExceptionDuringASlotWaitIsAnswered`.
//   - The channel is replaced, or the source closes. Both also invalidate every
//     token, which frees a slot, and a close also closes the channel, which
//     the first exit sees; so these exits are one of several ways the wait
//     ends, and `TestCriticalAConnectionLossDuringASlotWaitRecovers` and
//     `TestCriticalACloseDuringASlotWaitReturns` fail only when every one of
//     them is gone.
//
// It does not poll. It used to, at two hundred microseconds, because
// `driverkit.TokenTable` had no release signal; it has one now
// ([driverkit.TokenTable.ClaimOrWait]), and the
// three exits above
// are three more things that end the wait:
//
//   - `dead` is a SECOND `NotifyClose` listener on this attachment's channel,
//     registered beside the pump's own (see [source.attachLocked]). Reading it
//     here does not consume the pump's, so the close is still answered by the
//     pump afterwards -- and it is the edge the poll's `ref.ch.IsClosed()`
//     check stood in for. Without it, nothing wakes this wait when the channel
//     dies: the pump is the only reader of that notification and it is the
//     goroutine parked here.
//   - `ctx` is the PUMP's context, which `source.claimLost` cancels before it
//     drains -- so a replaced channel and a closing source both end the wait
//     through it.
//   - `s.closed` is the same answer from the other direction, for a Close that
//     has not reached `claimLost` yet.
//
// There is no ordering here to get wrong, which is deliberate. The first
// version read the release broadcast and then retried the claim, and the gap
// between the two was a lost wakeup waiting to happen -- a release landing in
// it closed a channel this goroutine did not hold yet and handed it a fresh
// one nothing would close, so the delivery waited for ever rather than for
// 200 microseconds. Review round 1 found that nothing pinned that ordering
// (rigour-2). `ClaimOrWait` takes the claim and starts the wait under the
// table's one lock, so the window does not exist to be pinned.
//
// The table's wait takes one context, so `dead` and `s.closed` reach it as a
// cancellation: [source.slotWaitContext] spends one goroutine for the length
// of a slot wait -- never per delivery, and only on a full table -- and
// claimSlot waits for it before returning.
func (s *source) claimSlot(ctx context.Context, gen uint32, dead <-chan *amqp.Error, ref *deliveryRef) (uint64, bool) {
	if token, ok := s.tokens.Claim(ref); ok {
		return token, true
	}
	s.slotWaits.Add(1)
	wctx, stop := s.slotWaitContext(ctx, dead)
	defer stop()
	for {
		s.mu.Lock()
		current := s.ch != nil && s.gen == gen
		s.mu.Unlock()
		if !current || ref.ch.IsClosed() {
			return 0, false
		}
		token, ok, err := s.tokens.ClaimOrWait(wctx, ref)
		if ok {
			return token, true
		}
		if err != nil {
			return 0, false
		}
	}
}

// slotWaitContext is ctx, ended as well by a closing source or a dead
// channel. The returned stop ends the goroutine that watches those two and
// waits for it, so the goroutine never outlives the slot wait it serves.
func (s *source) slotWaitContext(ctx context.Context, dead <-chan *amqp.Error) (context.Context, func()) {
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		select {
		case <-wctx.Done():
		case <-s.closed:
		case <-dead: //nolint:errcheck // a signal only: dead is the slot wait's own close listener, and the pump repairs from lost
		}
	}()
	return wctx, func() {
		cancel()
		<-done
	}
}

// rejectUnmappable answers a delivery this driver cannot turn into a message.
//
// It is one of the two places the driver settles a delivery the caller never
// saw, and the reason is that the alternative is worse: a message the mapping
// refuses is unreadable for ever, so leaving it unsettled redelivers it for
// ever and blocks nothing else only because this broker has no head-of-line
// ordering guarantee to break. The dead-letter route is where an
// unprocessable message belongs, and the driver page lists this among the
// settlements the driver makes on its own. The other is a delayed redelivery
// whose own TTL ran out after it came back ([source.expiredOnReturn]), which
// the broker would have expired itself.
//
// Without a dead-letter route the message is not destroyed -- that is what
// `basic.ack` would do, and silently dropping a message is worse than a queue
// that visibly does not drain -- and it is not left unsettled either, which
// was this driver's first answer: every unsettled delivery holds one of the
// channel's `basic.qos` slots, so `prefetch` poison messages stopped the
// consumer for good, and a reconnection redelivered them and stopped it
// again. A `basic.nack` with requeue is no better on a classic queue, which
// puts the message back at the HEAD: once `prefetch` of them are queued the
// consumer receives nothing else, as fast as the broker can send. So the
// message is parked at the queue's TAIL ([source.parkUnmappable]) and the
// messages behind it are delivered.
//
// token is the delivery's slot. The delivery keeps it until it is settled or its
// channel goes, as one a caller holds does, so that the token table says what
// the broker counts against the prefetch, and so that a consumer timeout on the
// delivery is told apart from a deleted queue ([source.mayHaveTimedOut]).
func (s *source) rejectUnmappable(st *store, ch client.Channel, d *amqp.Delivery, token uint64) error {
	if s.b.cfg.DeadLetter {
		_ = s.tokens.Release(token)
		return ch.Nack(d.DeliveryTag, false, false)
	}
	// The park waits for a confirm, and confirms reach it through this
	// pump, so it cannot run here. The closed check and the registration are
	// one critical section for [source.attachLocked]'s reason: a `wg.Add`
	// may not race Close's `wg.Wait`.
	s.mu.Lock()
	if s.isClosed() || s.ch != ch {
		// Close returns what the channel holds to the broker, which has the
		// delivery back already when the channel was replaced.
		s.mu.Unlock()
		_ = s.tokens.Release(token)
		return nil
	}
	gone, must := s.pumpDone, mustMove(d)
	s.wg.Add(1)
	if must {
		s.moves.Add(1)
	}
	s.mu.Unlock()
	if st.crowded == nil {
		st.crowded = make(chan struct{})
	}
	native, crowded := *d, st.crowded
	go func() {
		defer s.wg.Done()
		if must {
			defer s.moves.Done()
		}
		settled := s.awaitMove(&native, crowded, gone) && s.parkUnmappable(ch, &native)
		if cur, _ := s.current(); settled || cur != ch {
			_ = s.tokens.Release(token)
		}
	}()
	return nil
}

// awaitMove holds the undecodable delivery d until it may be moved to the back of
// its queue again, and reports false when there is nothing left to move, because
// the source closed or gave up the channel (gone).
//
// The first move is not held. A message that no consumer of its queue can decode
// is back as soon as it has been moved, and one that was alone in its queue went
// round at the broker's speed: 574 times a second on a quorum queue and 3,450 on
// a classic one (measured on RabbitMQ 4.3.5). So each later move waits for longer
// than the one before ([movePause]). The wait runs from the last move, whichever
// consumer made it, so the time a message spends behind others in the queue
// counts, and consumers that each live for less than the wait still move it.
//
// The delivery keeps its slot of the prefetch while it waits, because AMQP 0-9-1
// frees one only for a settlement. Once every slot is taken (crowded) the broker
// has stopped sending, and a message this consumer can decode may be next, so the
// wait is cut to [moveRetryEvery] since the last move. Under a prefetch of one it
// always is: a shorter wait would hold the next message up for less and move this
// one round faster.
//
// A consumer that closes during the wait returns the message to its queue, so one
// that has come back too often is not held ([mustMove]): consumers opened for each
// poll, 100 to 230 ms apart, lost it in 6 to 12 s (measured on RabbitMQ 4.2.9 and
// 4.3.5).
func (s *source) awaitMove(d *amqp.Delivery, crowded, gone <-chan struct{}) bool {
	moves := movesBefore(d.Headers)
	if moves == 0 {
		return true
	}
	s.b.movesRepeated.Add(1)
	if mustMove(d) {
		return true
	}
	last, pause := movedAt(d.Headers, s.b.clock.Now()), movePause(moves)
	for {
		left := last.Add(pause).Sub(s.b.clock.Now())
		if left <= 0 {
			return true
		}
		t := s.b.clock.NewTimer(left)
		select {
		case <-t.C():
			return true
		case <-crowded:
			t.Stop()
			pause, crowded = moveRetryEvery, nil
		case <-gone:
			t.Stop()
			return false
		}
	}
}

// The pace of the moves of one undecodable message. drivers/amqp10 keeps the
// same one.
const (
	firstMovePause = 100 * time.Millisecond
	maxMovePause   = 5 * time.Second
	// returnsBeforeMove is half the default delivery limit, so that a message
	// whose move fails is still returned as often again.
	returnsBeforeMove = defaultDeliveryLimit / 2
)

// mustMove reports whether the undecodable delivery d has come back to its queue
// [returnsBeforeMove] times or more. A quorum queue drops a message that has come
// back too often, and counts the copy a move makes from zero. So d is moved without
// a wait, and a close waits for its move from the moment d arrives, because a
// consumer can close before the move has begun. A classic queue counts no returns
// and drops no message for them.
func mustMove(d *amqp.Delivery) bool {
	return d.Redelivered && countIn(d, DeliveryCountHeader) >= returnsBeforeMove
}

// movePause is how long an undecodable message stays where it is after so many
// moves: [firstMovePause] after the first, and twice as long after each later
// one, up to [maxMovePause].
func movePause(moves int64) time.Duration {
	return min(firstMovePause<<min(moves-1, 6), maxMovePause)
}

// movesBefore is how many times the message with headers h has been moved to the
// back of its queue. Another client can write anything under the header, and it
// sets nothing but the pace of this message's own moves.
func movesBefore(h amqp.Table) int64 {
	n, _ := asInt(h[movesHeader])
	return min(max(n, 0), maxAttempt)
}

// movedAt is when the message with headers h was last moved, on the clock of the
// consumer that moved it, or now when h does not say, as after a move through
// AMQP 1.0, or gives a time still to come.
func movedAt(h amqp.Table, now time.Time) time.Time {
	at, ok := asInt(h[dueHeader])
	if !ok || at > now.UnixMilli() {
		return now
	}
	return time.UnixMilli(at)
}

// parkUnmappable moves a delivery this driver cannot map to the tail of its
// own queue: a re-publication with no delay, its confirm, and then the ack of
// the original -- [settler.requeueLater]'s order, for its reason. A crash
// between the confirm and the ack leaves both copies, which is the duplicate
// at-least-once already allows.
//
// A park the broker refuses is tried again, [moveAttempts] times,
// [moveRetryEvery] apart, and then the original is rejected ([source.abandonMove]).
// It used to be left unsettled, in its prefetch slot: at a prefetch of one a
// full queue stopped the consumer for good, with Health reporting Ready.
//
// Only the broker's refusal of this delivery's own copy counts, so that no
// message is dropped for another one's. A nack names its publication. A channel
// exception, as a user with no write permission gets, does not: it ends every
// park on the channel, and an acknowledgement timeout on the consumer's channel
// is one too. So a delivery that comes back, as each of them does, is moved on a
// channel of its own ([source.moveAlone]), where an exception can only be about
// it. Up to v1.1.4 it was parked on the new consume channel and closed that as
// well, for ever on a classic queue.
//
// Everything else keeps the message. A copy that would come back too large to
// read ([parkFits]) is never written, and the original stays unsettled until its
// channel closes. A park whose answer did not come may have been stored, so the
// original goes back to the queue. While the broker has blocked the connection
// nothing is written, for [Backend.takeToPublish]'s reason, and the original
// waits for the alarm to clear.
//
// The copy is a new queue entry, so a quorum queue's delivery limit does not
// see it come round: it circulates until a dead-letter route or an operator
// takes it, which is what [Config.DeadLetter] is for.
//
// It reports whether the original was settled.
func (s *source) parkUnmappable(ch client.Channel, d *amqp.Delivery) (settled bool) {
	plan, err := s.delay.Plan(delay.Request{Target: delay.RedeliveryTarget(s.names.Queue)})
	if err != nil {
		return false
	}
	end := s.closed
	if mustMove(d) {
		end = s.cut
	}
	for refusals := 0; ; {
		if !s.awaitRead(end) {
			return false
		}
		res := s.tryMove(ch, d, &plan, end)
		switch res {
		case moveDone, moveInDoubt, moveReturned:
			return true
		case moveRefused:
			refusals++
		case moveDenied:
			if refusals++; s.denied.Load() {
				refusals = moveAttempts
			}
		case moveNotTried:
		case moveOver:
			return false
		}
		if refusals >= moveAttempts {
			s.denied.Store(res == moveDenied)
			s.abandonMove(ch, d)
			return true
		}
		if !s.waitToMove() {
			return false
		}
		if cur, _ := s.current(); cur != ch || ch.IsClosed() {
			// The broker has the original back.
			return false
		}
	}
}

const (
	// moveAttempts is how many times the broker may refuse the copy of one
	// unmappable delivery before the delivery is rejected. It is a quorum
	// queue's default delivery limit, and the AMQP 1.0 profile's bound.
	moveAttempts = 20
	// moveRetryEvery is the wait between two tries, which makes them about a
	// second long together: a full queue has that long to make room, and a
	// consumer with a prefetch of one waits that long at most.
	moveRetryEvery = 50 * time.Millisecond
)

// moveResult is what became of one try at moving an unmappable delivery.
type moveResult uint8

const (
	// moveOver is a try after which there is nothing more to do: the original
	// stays unsettled, or went with its channel.
	moveOver moveResult = iota
	// moveDone is a copy the broker confirmed.
	moveDone
	// moveRefused is the broker's refusal of this copy and no other.
	moveRefused
	// moveDenied is [moveRefused] because this client's user may not publish to
	// the default exchange, which the next copy would meet too.
	moveDenied
	// moveNotTried is a copy that was not published, for want of a channel or
	// of a broker that reads it.
	moveNotTried
	// moveInDoubt is a copy the broker may have stored.
	moveInDoubt
	// moveReturned is [moveInDoubt] with the original handed back already.
	moveReturned
)

// tryMove is one try at moving d, which ch holds, and settles d once its copy is in
// the queue or may be. A close waits for both, because it would otherwise return d as
// well ([source.awaitMoves]).
func (s *source) tryMove(ch client.Channel, d *amqp.Delivery, plan *delay.Plan, end <-chan struct{}) moveResult {
	alone, t := d.Redelivered || s.denied.Load(), s.turn
	if alone {
		t = s.alone
	}
	if err := s.b.takeOrRefuse(s.b.ctx, t, end); err != nil {
		if isDone(end) || s.b.ctx.Err() != nil {
			return moveOver
		}
		return moveNotTried
	}
	if !s.beginMove(ch, d) {
		t.give()
		return moveOver
	}
	defer s.moves.Done()
	var res moveResult
	if alone {
		res = s.moveAlone(ch, d, plan)
	} else {
		pub := (*settler)(s).movedCopy(d, plan)
		res = parkResult((*settler)(s).park(s.b.ctx, ch, d, plan, &pub, t.give, s.cut))
	}
	switch {
	case res == moveDone:
		if alone {
			s.denied.Store(false)
		}
		_ = ch.Ack(d.DeliveryTag, false)
	case s.isClosed():
		return moveOver
	case res == moveInDoubt:
		_ = ch.Nack(d.DeliveryTag, false, true)
	}
	return res
}

// beginMove counts a try at moving d, which ch holds, among the moves Close waits
// for. It reports false when the source closes or has given ch up, because the broker
// then has d back or is about to, and a copy would be a duplicate. One that has come
// back too often ([mustMove]) is moved while the source closes as well.
//
// The check and the count are one critical section for [source.rejectUnmappable]'s
// reason.
func (s *source) beginMove(ch client.Channel, d *amqp.Delivery) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ch != ch || (s.isClosed() && !mustMove(d)) {
		return false
	}
	s.moves.Add(1)
	return true
}

// parkResult reads the error of a park on the consume channel. Only a nack or a
// `basic.return` is about this copy. A park that timed out has handed the
// original back already, and a channel that closed has too.
func parkResult(err error) moveResult {
	if err == nil {
		return moveDone
	}
	// The identity and not errors.Is, which compares codes: a handle with no
	// channel is Unavailable as well.
	coded, _ := errors.AsType[*errcode.Error](err)
	switch coded {
	case errParkRefused:
		return moveRefused
	case errParkAmbiguous:
		return moveReturned
	}
	return moveOver
}

// moveAlone is one try at moving d, which ch holds, on a channel opened for it
// and closed after it. Nothing else is published there, so an exception on it is
// the broker's refusal of this copy, and it costs the consumer nothing.
//
// The try runs on one of the backend's closers, because opening a channel waits
// for the broker, and a closing source waits for that only so long
// ([source.awaitMoves]). A move that ends under it leaves the original to the close,
// which gives it back, and the try may leave a copy behind. The caller holds the
// turn, which the try gives back once its channel has closed.
func (s *source) moveAlone(ch client.Channel, d *amqp.Delivery, plan *delay.Plan) moveResult {
	ctx, cancel := context.WithCancel(s.b.ctx)
	defer cancel()
	done := make(chan moveResult, 1)
	if !s.b.aside(func() {
		defer s.alone.give()
		done <- s.tryAlone(ctx, ch, d, plan)
	}) {
		s.alone.give()
		return moveOver
	}
	select {
	case res := <-done:
		return res
	case <-s.cut:
	case <-ctx.Done():
	}
	return moveOver
}

// tryAlone is [source.moveAlone]'s try, which ctx ends.
func (s *source) tryAlone(ctx context.Context, ch client.Channel, d *amqp.Delivery, plan *delay.Plan) moveResult {
	s.mu.Lock()
	cur, cn := s.ch, s.chConn
	s.mu.Unlock()
	if cur != ch || cn == nil {
		return moveOver
	}
	pub := (*settler)(s).movedCopy(d, plan)
	if parkFits(&pub, plan, cn, s.b.fx.version) != nil {
		return moveOver
	}
	ctx, cancel := s.b.waitDeadline(ctx)
	defer cancel()
	own, err := s.b.channelOnWithin(ctx, cn)
	if err != nil {
		return moveNotTried
	}
	// Nobody has to read the channel's notifications while it closes: there is
	// room for all of them below.
	defer func() { _ = s.b.dropChannel(own, cn, nil, nil) }()
	lost := make(chan *amqp.Error, 1)
	own.NotifyClose(lost)
	// One publication: one return at most, which comes before its confirm, and
	// one confirm.
	returns := make(chan amqp.Return, 1)
	own.NotifyReturn(returns)
	confirms := make(chan amqp.Confirmation, 1)
	own.NotifyPublish(confirms)
	if err := own.Confirm(false); err != nil {
		return moveNotTried
	}
	if err := own.PublishWithContext(ctx, plan.Exchange, plan.RoutingKey, parkMandatory(plan), false, pub); err != nil {
		if own.IsClosed() {
			return moveInDoubt
		}
		// The library will not write it, and nothing says the broker would
		// refuse it.
		return moveOver
	}
	confirmed := func(c amqp.Confirmation) moveResult {
		if !c.Ack || len(returns) > 0 {
			return moveRefused
		}
		return moveDone
	}
	for {
		select {
		case c, ok := <-confirms:
			if !ok {
				confirms = nil
				continue
			}
			return confirmed(c)
		case aerr := <-lost:
			select {
			case c, ok := <-confirms:
				if ok {
					return confirmed(c)
				}
			default:
			}
			return closedOver(aerr)
		case <-ctx.Done():
			return moveInDoubt
		}
	}
}

// closedOver reads the close of a channel that carried one copy alone.
func closedOver(aerr *amqp.Error) moveResult {
	if aerr == nil || !IsChannelException(aerr) {
		// The connection went, or this client closed it.
		return moveInDoubt
	}
	if aerr.Code == amqp.AccessRefused {
		return moveDenied
	}
	return moveRefused
}

// awaitRead waits while the broker has blocked the connection, and reports
// false when the move's end came or its backend closed instead.
func (s *source) awaitRead(end <-chan struct{}) bool {
	for {
		reading := s.b.untilRead()
		if reading == nil {
			return !isDone(end)
		}
		select {
		case <-reading:
		case <-end:
			return false
		case <-s.b.ctx.Done():
			return false
		}
	}
}

// waitToMove waits [moveRetryEvery], and reports false when the source or its
// backend closed instead.
func (s *source) waitToMove() bool {
	t := s.b.clock.NewTimer(moveRetryEvery)
	defer t.Stop()
	select {
	case <-t.C():
		return true
	case <-s.closed:
		return false
	case <-s.b.ctx.Done():
		return false
	}
}

// abandonMove rejects an unmappable delivery whose move the broker refused for
// good, and counts it. It goes to the queue's dead-letter route if an operator
// gave it one, and is dropped if not.
func (s *source) abandonMove(ch client.Channel, d *amqp.Delivery) {
	if ch.Nack(d.DeliveryTag, false, false) == nil {
		s.b.movesAbandoned.Add(1)
	}
}

// parkWait is one delayed-nack re-publication waiting for its confirm.
//
// `done` is buffered and sent to rather than closed, so that a settlement
// whose context expired leaves nothing for the pump to block on.
type parkWait struct {
	done   chan struct{}
	result confirm.Result
	// returned records that the park came back through `basic.return`: the
	// delay queue it was routed to is not there.
	returned bool
	// cause is why the channel closed, for a park its close resolved
	// ([source.claimLost]), or nil.
	cause error
}

// confirmTag resolves a delayed nack's re-publication and wakes whatever is
// waiting for it, for the pump of the channel of generation gen.
//
// A confirm from a channel that is no longer installed names a tag in THAT
// channel's sequence, and the installed tracker's restarted at one: applying
// it resolved the park holding the same tag on the new channel before its own
// confirm, and the delayed nack then acknowledged its original although the
// broker might yet return the parked copy. A replaced channel's pump can still
// take a confirm it had buffered before its context was cancelled, so the
// confirm is dropped here, as [sink.confirmTag] drops one. What the old
// channel held was resolved when it was replaced ([source.claimLost]).
func (s *source) confirmTag(gen uint32, tag uint64, ack bool) {
	s.mu.Lock()
	if s.tr == nil || s.gen != gen {
		s.mu.Unlock()
		return
	}
	var out []confirm.Outcome
	if ack {
		out = s.tr.Ack(tag, false)
	} else {
		out = s.tr.Nack(tag, false, false)
	}
	woken := s.wakeParksLocked(out)
	s.mu.Unlock()
	for _, w := range woken {
		select {
		case w.done <- struct{}{}:
		default:
		}
	}
}

// applyBuffered applies the confirms waiting in confirms, for the pump of the
// channel of generation gen, and returns when none is waiting: it is
// [sink.takeBufferedLocked] on the consuming side.
func (s *source) applyBuffered(gen uint32, confirms <-chan amqp.Confirmation) {
	for {
		select {
		case c, ok := <-confirms:
			if !ok {
				return
			}
			s.confirmTag(gen, c.DeliveryTag, c.Ack)
		default:
			return
		}
	}
}

// onReturn records a `basic.return` for a park, which the `basic.ack` behind
// it then resolves as Rejected. A park carries a correlation token because
// several settlements may each have one outstanding; a return with no token is
// not a park's and is ignored, and so is one a replaced channel's pump read,
// for [source.confirmTag]'s reason.
func (s *source) onReturn(gen uint32, r *amqp.Return) {
	token := tokenOfReturn(r)
	if token == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tr != nil && s.gen == gen {
		s.tr.Returned(token)
	}
}

// wakeParksLocked pairs each resolved outcome with its waiter and removes it
// from the map. The waiters are woken outside the lock by the caller.
func (s *source) wakeParksLocked(out []confirm.Outcome) []*parkWait {
	if len(out) == 0 {
		return nil
	}
	woken := make([]*parkWait, 0, len(out))
	for i := range out {
		w := s.parks[out[i].Tag]
		if w == nil {
			continue
		}
		delete(s.parks, out[i].Tag)
		w.result, w.returned = out[i].Result, out[i].Returned
		woken = append(woken, w)
	}
	return woken
}

// onCancel answers the BROKER cancelling this consumer.
//
// RabbitMQ cancels a consumer when its queue is deleted, or, for a classic
// queue, when the queue's node goes down. That is the queue gone, and it is
// not a close: the caller closed nothing. So the ring is closed, which wakes
// a parked Fetch, and the tokens are invalidated, because an unacknowledged
// delivery from a deleted queue can never be settled. Fetch then reports
// CodeNotFound rather than ErrClosed, which is the difference between "you
// closed this" and "the thing you were reading is gone".
//
// RabbitMQ 4.3 also cancels the consumer of a quorum queue when one of its
// deliveries outlives the queue's consumer timeout, and keeps the queue and
// the channel, and puts the delivery back; 3.13 to 4.2 close the channel with
// 406 instead, which the channel's repair answers. The cancel names the
// consumer and not the reason, so when it can be a timeout
// ([source.mayHaveTimedOut]) it is answered as a channel exception is: the
// source gives the channel up and invalidates every delivery it handed out,
// and the pump [source.retire]s the channel and [source.resubscribe]s the
// source, which asks the broker whether the queue is still there. Up to v1.1.2
// every cancel was read as the queue deleted, so on RabbitMQ 4.3 one handler
// slower than the consumer timeout ended the consumer for good while its
// queue still held the messages, and Health went on reporting Ready.
//
// It reports whether the cancel was THIS source's, which is what the pump
// reads: a cancel that is not ours ends nothing, and a pump that returned on
// one would leave without answering its channel's close notification. It also
// returns the cancelled channel when the source still held it, for the pump
// to [source.retire]: the source gives it up here, so nothing else would close
// it; and whether the pump should resubscribe the source.
//
// gen is the generation of the pump that read the cancel. A cancel for a
// channel the dial loop has since REPLACED ends that pump and nothing else:
// the replacement subscribed again, which a queue that is gone would have
// refused, so the consumer the source has now is not the one the broker
// cancelled. A cancel for a channel that was lost and not yet replaced is
// the source's, and is what keeps the dial loop from subscribing it again
// (see [source.reattach]). `cancelled` is set under `mu` for
// [source.attachLocked]'s install check.
func (s *source) onCancel(gen uint32, tag string) (ch client.Channel, ours, again bool) {
	if tag != "" && tag != s.tag {
		return nil, false, false
	}
	timedOut := s.mayHaveTimedOut()
	s.mu.Lock()
	if s.ch != nil && s.gen != gen {
		s.mu.Unlock()
		return nil, true, false
	}
	ch = s.ch
	if ch != nil && timedOut {
		s.mu.Unlock()
		// claimLost succeeds only while gen is current and has a channel,
		// and the channel changes only with the generation or with Close,
		// which leaves none: the channel read above is the one it gives up.
		if !s.claimLost(gen, nil) {
			return nil, true, false
		}
		return ch, true, true
	}
	s.cancelled.Store(true)
	s.mu.Unlock()
	s.invalidate()
	_ = s.adapter.Close()
	return ch, true, false
}

// timeoutCancels is the first RabbitMQ release that answers a consumer timeout
// by cancelling the consumer instead of closing its channel.
var timeoutCancels = rabbit.Version{Major: 4, Minor: 3}

// mayHaveTimedOut reports whether a broker cancel of this consumer can be a
// consumer timeout rather than its queue gone: the broker is RabbitMQ 4.3 or
// later, or did not say which it is, and the consumer holds a delivery it has
// not settled, which is the only thing a consumer timeout fires on. Any other
// cancel is the queue gone, answered at once and with no round trip, as up to
// v1.1.2.
//
// One cancel is read as the queue gone although it is a timeout: one that
// crosses the settlement of the consumer's last delivery, which the broker
// timed out before the settlement reached it. The consumer then reports
// CodeNotFound with its queue still there. The version is the one the broker
// reported when the client opened ([Backend.readFacts]), so a client that
// stays connected through an upgrade from 4.2 to 4.3 reads a timeout as the
// queue gone, as up to v1.1.2, until it is opened again.
func (s *source) mayHaveTimedOut() bool {
	v := s.b.fx.version
	return (v.IsZero() || v.AtLeast(timeoutCancels)) && s.tokens.Live() > 0
}

// The wait before a resubscription, which is what keeps it out of a quorum
// queue's deletion (see [source.resubscribe]).
const (
	// resubscribeFirstLook is how long after the cancel the source first asks
	// whether the queue is still there.
	resubscribeFirstLook = 25 * time.Millisecond
	// resubscribeSettle is how long the queue must go on answering that it
	// is there before the source consumes from it again. The deletion window
	// measured 5 to 25 ms on an idle or loaded broker, and about 400 ms on a
	// broker whose CPU was throttled.
	resubscribeSettle = 3 * time.Second
)

// resubscribe subscribes the source again once the pump has retired the
// channel of a consumer the broker cancelled with a delivery held, on a
// broker that cancels for a consumer timeout ([source.onCancel]).
//
// It does not consume at once, because the cancel may be the queue's
// deletion, and RabbitMQ 4.2 and 4.3 cancel a quorum queue's consumers before
// they have finished deleting it: a `basic.consume` that arrives in between is
// answered with 541 INTERNAL_ERROR, a CONNECTION exception, which took every
// publisher and consumer of the client down and, with Config.Declare on, had
// the topology replay declare the deleted queue again and subscribe the
// consumer to it. A passive `queue.declare` is a channel's answer and is safe
// at any time, though it still finds the queue in that window. So the source
// asks with one first at [resubscribeFirstLook] after the cancel, and again
// at doubling intervals: a 404 is the queue gone, and the source is
// ([source.markGone]); a queue that has answered for [resubscribeSettle] is
// still there, which is the consumer timeout, and the source consumes again
// and goes on. The window measured 5 to 25 ms after the cancel on RabbitMQ
// 4.2.9 and 4.3.5, idle, under load and with 100,000 messages in the queue,
// and about 400 ms on a 4.3.5 whose CPU was throttled, so a deletion is
// reported about 25 ms after its cancel, and a consumer that timed out
// resumes about 3 s after its cancel. A deletion slower than the wait still
// meets the 541, and the client reconnects.
//
// A refusal of the `basic.consume` is answered as a reconnection's is
// ([source.consumeRefused]), and a failure that is not the broker's answer
// leaves the source with no channel, which Health reports, as a failed
// [source.onChannelLost] repair does. It is one attempt, for onChannelLost's
// reason, and none at all once the source or the client is closing or the
// connection has gone: the dial loop's re-attach then asks the broker
// instead. While the broker has blocked the connection nothing is learnt until
// it reads again, because the retire's `channel.close` waits for it, so a
// Fetch goes on waiting until then. The source's Close does not wait for the
// broker ([source.repairAside]).
func (s *source) resubscribe() {
	if s.isClosed() || s.b.closing() || s.b.conn() == nil {
		return
	}
	s.repairing.Store(true)
	defer s.repairing.Store(false)
	s.repairAside(s.subscribeAgain)
}

// subscribeAgain is [source.resubscribe]'s asking and subscription, which run
// on one of the backend's closers.
func (s *source) subscribeAgain() {
	// Not under attachMu: the dial loop's re-attach would wait seconds
	// behind it. It takes it before it acts on the answer, and a channel
	// installed meanwhile is the re-attach's, which has asked the broker.
	// Nor under PublishTimeout, which may be shorter than the wait: the wait
	// ends by itself, and the backend's context ends it with the client.
	gone, err := s.queueWent(s.b.ctx)
	if errors.Is(err, mq.ErrClosed) {
		// The source closed during the wait: there is nothing to decide, and
		// attachMu may be the dial loop's for as long as a broker under an
		// alarm takes over a re-attach.
		return
	}
	ctx, cancel := s.b.waitDeadline(s.b.ctx)
	defer cancel()
	s.attachMu.Lock()
	defer s.attachMu.Unlock()
	if cur, _ := s.current(); cur != nil || s.cancelled.Load() {
		return
	}
	switch {
	case gone:
		s.markGone()
		return
	case err != nil:
		s.repairCause.Store(&repairFailure{advice: errConsumerRepairFailed, cause: err})
		return
	}
	err = s.attachLocked(ctx)
	switch {
	case err == nil, errors.Is(err, mq.ErrClosed), s.cancelled.Load():
	case IsChannelException(err):
		s.consumeRefused(err)
	default:
		s.repairCause.Store(&repairFailure{advice: errConsumerRepairFailed, cause: err})
	}
}

// repairAside runs repair, the pump's subscription of its source on a new
// channel, on one of the backend's closers ([Backend.aside]), and waits for it,
// for the source's Close or for the backend's context.
//
// A subscription is round trips: `channel.open`, `basic.qos`,
// `confirm.select` and `basic.consume`, and before a resubscription the
// passive `queue.declare`s of its wait and that channel's open and close. A
// broker that has blocked the connection under a memory or disk alarm answers
// none of them until it reads again. The pump made them itself and the
// source's Close waits for the pump, so a consumer closed during one lasted as
// long as the alarm (TestAConsumerClosedWhileItWaitsToSubscribeAgainReturnsUnderAnAlarm,
// TestAConsumerClosedWhileItIsSubscribedAgainReturnsUnderAnAlarm). The repair
// sees the source closed at its next step and installs nothing then
// ([source.attachLocked]), and a round trip it is in ends when the broker
// answers or the connection closes, which the teardown does before it waits
// for the closers. Once the teardown is waiting for them there is no repair to
// make: the client is closing.
func (s *source) repairAside(repair func()) {
	done := make(chan struct{})
	if !s.b.aside(func() {
		defer close(done)
		repair()
	}) {
		return
	}
	select {
	case <-done:
	case <-s.closed:
	case <-s.b.ctx.Done():
	}
}

// queueWent asks the broker with a passive `queue.declare`, on a channel of
// its own, whether this source's queue has gone, until it answers 404 (true)
// or has answered that the queue is there for [resubscribeSettle] (false).
// See [source.resubscribe]. Once the source has closed it stops at its next
// look or the one after, because a timer that fires with the close can win the
// select.
func (s *source) queueWent(ctx context.Context) (bool, error) {
	ch, err := s.b.channelOnWithin(ctx, s.b.conn())
	if err != nil {
		return false, err
	}
	// A 404 has closed it already, and the library answers that close at
	// once.
	defer func() { _ = ch.Close() }()
	start := s.b.clock.Now()
	wait := resubscribeFirstLook
	for {
		t := s.b.clock.NewTimer(wait)
		select {
		case <-t.C():
		case <-ctx.Done():
			t.Stop()
			return false, ctx.Err()
		case <-s.closed:
			t.Stop()
			return false, mq.ErrClosed
		}
		if _, err := ch.QueueDeclarePassive(s.names.Queue, true, false, false, false, nil); err != nil {
			if code, _ := ReplyCode(err); code == amqp.NotFound {
				return true, nil
			}
			return false, s.b.errs.Map(mq.OpFetch, s.topic, s.sub, err)
		}
		elapsed := s.b.clock.Now().Sub(start)
		if elapsed >= resubscribeSettle {
			return false, nil
		}
		wait = min(2*wait, resubscribeSettle-elapsed)
	}
}

// retire closes the channel of a consumer the broker cancelled, reading its
// confirms and returns until the close has returned ([closeReading]).
//
// `channel.close` is a round trip, which the broker answers only once it
// reads the connection again after a memory or disk alarm, and the source's
// Close waits for this goroutine. A consumer the broker cancelled during an
// alarm therefore took as long as the alarm to close, and Client.Close behind
// it (TestAConsumerTheBrokerCancelledDuringAnAlarmClosesAtOnce). So the close
// runs on one of the backend's closers, and once the source is closing this
// goroutine stops waiting for it as soon as the driver reads the connection as
// blocked, as [Backend.dropChannel] does for a channel the source's Close
// closes itself. The closer reads on until the broker reads again or the
// connection closes.
func (s *source) retire(ch client.Channel, confirms <-chan amqp.Confirmation, returns <-chan amqp.Return) {
	closed := make(chan struct{})
	closeIt := func() {
		defer close(closed)
		_ = closeReading(ch, confirms, returns)
	}
	if !s.b.aside(closeIt) {
		// The teardown has closed the connection, so the close is answered at
		// once.
		closeIt()
		return
	}
	select {
	case <-closed:
		return
	case <-s.closed:
	}
	select {
	case <-closed:
	case <-s.b.haltedNow():
	}
}

// onChannelLost answers this channel going away without the whole connection
// going with it, which is what a channel exception is.
//
// The backend's supervision loop handles a lost CONNECTION; a channel
// exception is narrower and the source repairs it itself by asking the
// backend's dial loop for nothing at all: the connection is still there, so a
// new channel is one round trip away. Everything the old channel had handed
// out is invalidated first, for the reason on [source.gen].
func (s *source) onChannelLost(gen uint32, cause error) {
	if !s.claimLost(gen, cause) {
		// The backend's supervision loop got there first, and it owns the
		// repair. Two repairs would attach two consumers to one
		// subscription.
		//
		// The two reasons `claimLost` refuses are counted apart, so that the
		// counters mean the same thing on a source as on a sink: a generation
		// that has MOVED is the reordering `staleCloses` is about, and a channel somebody has already given up is a DECLINE.
		// Counting both as declines made `declinedCloses` useless to a test
		// with a publisher and a consumer in it (review round 1,
		// correctness-declinedcloses-conflated).
		if _, cur := s.current(); cur != gen {
			s.b.staleCloses.Add(1)
		} else {
			s.b.declinedCloses.Add(1)
		}
		return
	}
	s.forgetDelayExchange(cause)
	if s.isClosed() || s.b.closing() {
		return
	}
	if s.b.conn() == nil {
		// The connection has gone and the dial loop owns the repair. See
		// [sink.onChannelLost].
		return
	}
	s.b.channelRepairs.Add(1)
	s.repairing.Store(true)
	defer s.repairing.Store(false)
	// One attempt, and no loop: a channel exception that repeats is a
	// topology problem the caller has to fix, and a driver that re-attached
	// for ever would hide it behind an empty Fetch. A failure here leaves the
	// source with no channel and no consumer on the broker, which Health
	// reports -- a Fetch parks instead, because the specification makes an empty ring a wait
	// rather than an error, and the comment here used to claim otherwise.
	//
	// The failure is recorded on the SOURCE and not reported into the
	// backend's health state machine. That machine belongs to the connection
	// and nothing clears it while the connection stays up, so this line left
	// the whole client Degraded for ever after one transient channel failure
	// -- including after the caller closed the broken consumer and opened a
	// working one. It has been here since review round 1
	// found it through the publisher route that copied it
	// (correctness-health-stuck-degraded). `Backend.Health` reads the record
	// instead, and that answer clears itself.
	//
	// ErrClosed is not recorded: the source was closed between the claim and
	// the attach, and a caller who closed one consumer must not be shown a
	// Degraded backend for it. The attach's round trips are made aside, so
	// that the source's Close does not wait for them ([source.repairAside]).
	s.repairAside(func() {
		ctx, cancel := s.b.waitDeadline(s.b.ctx)
		defer cancel()
		if err := s.attach(ctx); err != nil && !errors.Is(err, mq.ErrClosed) {
			s.repairCause.Store(&repairFailure{advice: errConsumerRepairFailed, cause: err})
		}
	})
	_ = cause
}

// forgetDelayExchange tells the ledger that this subscription's
// `<exchange>.delayed.direct` has gone ([topology.gone]) when the consume
// channel was closed with 404, under the plugin arm.
//
// A park publishes to that exchange on the consume channel, so an exchange an
// operator deleted is a 404 there: the broker closes the channel and takes
// back every delivery the consumer holds. The TTL arm forgets a delay queue
// that has gone ([Backend.forgetDelay]); nothing forgot the exchange, and the
// channel's repair declared nothing, so the ledger went on vouching for it and
// EVERY later delayed nack met the same 404, until the next reconnection
// (TestADeletedDelayedExchangeIsDeclaredAgainAfterItsFirstRefusal). Marked
// here, it is declared again by the repair's attach
// ([source.restoreDelayExchange]). The first 404 still takes the consumer's
// deliveries, because the park is on the consume channel; see the driver page.
//
// The bindings whose source is the exchange go with it, as they do at the
// broker: an exchange declared again without its binding to a subscription's
// queue takes every park of that subscription and routes it nowhere, after the
// nack has acknowledged the original. Those of the client's other
// subscriptions to the topic come back too. They used to leave the ledger
// here, and only this subscription's was declared again
// (TestADeletedDelayedExchangeComesBackBoundToEverySubscription).
//
// Another 404 on the consume channel is rarer and costs one question about an
// exchange that is there, and the declaration of the bindings to it.
func (s *source) forgetDelayExchange(cause error) {
	if !pluginArm(s.b.fx) {
		return
	}
	if code, _ := ReplyCode(cause); code != amqp.NotFound {
		return
	}
	s.b.topo.gone(decl{kind: declExchange, name: s.names.DelayExchange})
}

// restoreDelayExchange declares this subscription's `<exchange>.delayed.direct` and
// the bindings to it again when it has gone, on a channel of its own, before a
// consume channel is attached (see [source.forgetDelayExchange]).
//
// It is best effort: a refusal leaves the exchange marked as gone for the next
// attach to try, and the consumer is attached either way, because a
// consumer that receives nothing over a delayed nack's topology would be a
// worse answer than one whose delayed nacks are refused. The topic's own
// exchange is left alone, whatever the ledger says: declared by a repair nobody
// asked for, it would be back without the bindings of other clients
// ([Backend.publishable]).
func (s *source) restoreDelayExchange(ctx context.Context, cn client.Conn) {
	b := s.b
	if !b.cfg.Declare || !pluginArm(b.fx) || b.topo.known(decl{kind: declExchange, name: s.names.DelayExchange}) {
		return
	}
	ch, err := b.channelOnWithin(ctx, cn)
	if err != nil {
		return
	}
	_ = b.declare(ctx, ch, s.names.DelayExchange, b.around(s.names, s.names.DelayExchange))
	_ = ch.Close()
}

// invalidate bumps the token generation, discards the deliveries the ring was
// holding and detaches the channel.
//
// The two halves are both necessary and neither is enough. Bumping the
// generation makes every settlement for a delivery handed out before now
// report ErrLeaseLost, which is the rule; draining the ring stops a
// delivery the broker has already taken back from being handed to a caller in
// the first place, which is the better of the two outcomes because the caller
// never sees a delivery it cannot settle.
func (s *source) invalidate() {
	s.claimLost(0, nil)
}

// claimLost marks the current channel gone and reports whether THIS caller
// made the transition.
//
// It is the atomic half of the repair, and both halves of "atomic" matter. The
// generation check and the bump happen under one lock, so two callers that
// notice the same broken channel cannot both decide to repair it; and the
// generation is bumped HERE rather than in `attach`, so a delivery handed out
// before now is stale from this moment rather than from whenever the
// replacement channel opens -- a window in which a settlement would otherwise
// be sent to a channel the broker has already closed.
//
// The tokens are invalidated and the ring is drained under that lock as well,
// so that no attach comes in between. Both used to follow it. A pump that
// stood still there while the dial loop attached the source again then threw
// away what the new channel had delivered. Those messages stayed
// unacknowledged on it, and when they were the whole prefetch the consumer
// received nothing more
// (TestALostChannelIsClearedAwayBeforeTheSourceHasAnother). Nothing takes `mu`
// while it holds the token table's lock or the ring's, so the order cannot
// deadlock.
//
// A gen of zero means "whatever is current", which is what the backend's
// supervision loop asks for: it knows the connection has gone and does not
// care which generation was on it.
//
// cause is why the channel closed, or nil when nobody knows. The parks it
// wakes carry it ([settler.park] reads a 404 for the plugin's exchange).
func (s *source) claimLost(gen uint32, cause error) bool {
	s.mu.Lock()
	if gen != 0 && (s.gen != gen || s.ch == nil) {
		s.mu.Unlock()
		return false
	}
	if s.pumpCancel != nil {
		// The pump's context is cancelled BEFORE the drain below, which is
		// the order that closes the window on [source.pumpCancel]: a push that
		// has already completed is removed by the drain, and one that is still
		// blocked returns rather than inserting.
		s.pumpCancel()
		s.pumpCancel = nil
	}
	var woken []*parkWait
	if s.tr != nil {
		woken = s.wakeParksLocked(s.tr.Detach())
	}
	for _, w := range woken {
		w.cause = cause
	}
	s.ch, s.chConn, s.tr, s.confirms, s.returns = nil, nil, nil, nil, nil
	// A source that had never started is not stranded by an invalidation: it
	// had no channel to lose.
	s.stranded.Store(s.started)
	s.gen++
	s.tokens.InvalidateAll()
	s.adapter.Drain(nil)
	s.mu.Unlock()
	for _, w := range woken {
		select {
		case w.done <- struct{}{}:
		default:
		}
	}
	return true
}

// Fetch blocks until at least one delivery is available, ctx is done or the
// source is closed, and fills dst(n].
//
// The FIRST call is what starts the broker sending. See [source.attach] for
// why the `basic.consume` is here rather than at open; the cost is one round
// trip on the first Fetch, and the caller was going to wait for a delivery
// anyway.
func (s *source) Fetch(ctx context.Context, dst []mq.DriverDelivery) (int, error) {
	for {
		if err := s.ensureAttached(ctx); err != nil {
			return 0, err
		}
		n, err := s.adapter.Fetch(ctx, dst)
		if err != nil {
			if s.cancelled.Load() {
				// The broker cancelled the consumer, which means the queue
				// went away. Reporting ErrClosed would tell the caller they
				// closed something they did not.
				return 0, s.b.errs.Map(mq.OpFetch, s.topic, s.sub, errQueueGone)
			}
			return 0, err
		}
		if kept := s.keepCurrent(dst[:n]); kept > 0 {
			return kept, nil
		}
		// Everything the ring held came from a channel that has since been
		// replaced, so there is nothing to return and nothing has gone
		// wrong. Waiting again is right: the broker has taken those
		// deliveries back and will send them on the new channel, and a
		// Fetch that returned (0, nil) would make its caller spin.
		if cerr := ctx.Err(); cerr != nil {
			return 0, cerr
		}
	}
}

// keepCurrent drops the deliveries whose channel has been replaced, compacts
// the survivors to the front of got and returns how many there are.
//
// It is the LAST guard before a delivery leaves this driver, and it is here
// rather than only in [source.admit] because a check at admission cannot hold.
// `admit` reads the generation, then claims a token, decodes the delivery,
// unwraps its envelope and only then pushes into the ring, and the channel can
// be replaced anywhere in between. `source.claimLost` cannot stop a push that
// is already past the check: it cancels the pump and drains the ring, and the
// insert lands in the drained ring afterwards. That is this repository's
// recurring defect class -- a record placed where a drain has already walked --
// and the established answer is to re-read the flags after the placement.
// Reading them HERE reads them after every placement at once.
//
// `driverkit.PushAdapter.Push` now refuses an insert once its context is
// cancelled, which is the same guard one layer down and does NOT make this one
// unnecessary: the pump can be descheduled between that check and the insert,
// and `Push` cannot know what a stale generation is anyway. It removes the two
// cases -- a push with room, and a push woken by the drain's own broadcast --
// that this guard would otherwise be the only answer to.
//
// A dropped delivery is not settled and not requeued, which is
// [source.admit]'s reasoning for its own stale branch: the broker has already
// taken back an unacknowledged delivery whose channel is gone, so the only
// thing to do is not hand it to a caller. The token is released so that its
// slot and its decode buffer come back, and a settlement carrying it reports
// ErrLeaseLost rather than landing on whatever takes the slot next.
// Handing one out was observable: `FuzzRabbitTagSettlement`'s seed
// `52404cfc9f059630` fetched a delivery from a dead channel, then fetched the
// broker's redelivery of the same message with nothing in between that could
// have invalidated the first.
func (s *source) keepCurrent(got []mq.DriverDelivery) int {
	s.mu.Lock()
	gen, attached := s.gen, s.ch != nil
	s.mu.Unlock()

	kept := 0
	for i := range got {
		if attached && got[i].Gen == gen {
			if kept != i {
				got[kept] = got[i]
			}
			kept++
			continue
		}
		s.stale.Add(1)
		_ = s.tokens.Release(got[i].Token)
	}
	return kept
}

// ensureAttached starts the consumer if nothing has yet, and asks the broker
// again for one whose consume it refused on a reconnection (see
// [source.refused]). A first Fetch during an outage marks the source started
// without a channel and waits, so the dial loop starts the consumer when the
// connection is back; once the loop has given up, it reports that at once.
//
// It is cheap on the steady path: one mutex and two booleans. The attach
// itself takes `attachMu`, which already serialises the two repair routes, so
// two concurrent first Fetches cannot start two consumers.
func (s *source) ensureAttached(ctx context.Context) error {
	s.mu.Lock()
	started := s.started
	s.mu.Unlock()
	if started && !s.askAgain() {
		return nil
	}
	// The second check is under `attachMu`, which is what makes two
	// concurrent first Fetches start ONE consumer: the fast path above is an
	// optimisation and this is the decision.
	s.attachMu.Lock()
	defer s.attachMu.Unlock()
	s.mu.Lock()
	started = s.started
	s.mu.Unlock()
	if started && !s.askAgain() {
		return nil
	}
	if s.cancelled.Load() {
		return s.b.errs.Map(mq.OpFetch, s.topic, s.sub, errQueueGone)
	}
	before := s.b.conn()
	err := s.attachLocked(ctx)
	if err != nil && !started && ctx.Err() == nil && !IsChannelException(err) && s.b.outage(before) {
		// The first Fetch came during an outage. It waits, as a started
		// source's does, and the dial loop starts the consumer when the
		// connection is back: the dial loop installs a connection before it
		// re-attaches, and `reattach` takes `attachMu`, which is held here,
		// so it runs after this and finds the source started. Returning the
		// refusal instead told a caller to retry what the dial loop is
		// already doing, and Run stopped on it. A channel exception is the
		// broker's answer on a connection that came back in between, a
		// `basic.consume` refused, and is reported as it is on any first
		// Fetch.
		s.mu.Lock()
		s.started = true
		s.stranded.Store(true)
		s.mu.Unlock()
		return nil
	}
	if err != nil && started && IsChannelException(err) {
		// The same refusal again, or a different one, and it gets the
		// reconnection's answer: a 404 means the queue has gone since.
		s.consumeRefused(err)
		if s.cancelled.Load() {
			return s.b.errs.Map(mq.OpFetch, s.topic, s.sub, errQueueGone)
		}
	}
	return err
}

// askAgain reports that a Fetch on this started source should try the
// `basic.consume` the broker refused on a reconnection. During an outage it
// does not: the dial loop re-attaches the source when the connection is back,
// and until then a Fetch waits, as it does on any started source with no
// channel, rather than failing because there is no connection.
func (s *source) askAgain() bool {
	return s.refused.Load() && !s.b.reconnectPending()
}

// Settler settles this source's deliveries. There is one per source
func (s *source) Settler() mq.Settler { return (*settler)(s) }

// Close releases the source, requeues what it handed out unsettled and
// unblocks a parked Fetch.
//
// The requeue is one `basic.nack{delivery-tag=0, multiple, requeue}` for everything
// the channel holds: what the ring and the handlers have, and what is still on its
// way here. It is written BEFORE the channel closes. The channel's close would give
// it all back as well, but from RabbitMQ 4.3 a quorum queue counts that towards its
// delivery limit, and a nack not. A nack for each message was not enough: of a
// hundred, two thirds had not reached the queue when the channel closed. So
// programs that each took one message and exited lost those behind it
// (TestConsumersThatCloseUseUpNoDeliveryLimitOnABroker). While the broker has
// blocked the connection it is not done, and nor is the cancel: see below.
//
// The one thing it may wait for besides its own round trips is the move of an
// undecodable message to the back of its queue ([source.awaitMoves]).
//
// `s.closed` is closed BEFORE the first `s.mu` section and `s.wg` is waited on
// after the last one, which is the interlock with [source.attachLocked]: an
// attach either completes before this close reads `s.ch` -- so the channel it
// installed is the one cancelled, drained and closed here -- or it sees the
// source closed and installs nothing. Do not rearrange
// those three points.
func (s *source) Close() error {
	var first error
	s.closeOnce.Do(func() {
		close(s.closed)
		s.mu.Lock()
		ch, cn, confirms, returns, gone := s.ch, s.chConn, s.confirms, s.returns, s.pumpDone
		s.mu.Unlock()

		// While the broker has blocked the connection the close writes no
		// frame of its own: neither the cancel nor the nack below. A
		// publication the alarm caught inside its write can wait there for the
		// socket holding the library's connection-wide write lock, so every
		// frame on the connection waits behind it, and the consumer's Close
		// lasted as long as the alarm
		// (TestAConsumerClosedBehindAFullSocketReturns). Nothing is lost by
		// it: the broker reads the channel's close, or the connection's
		// ([Backend.dropChannel]), where it would have read them, and either
		// puts back everything the channel holds.
		quiet := s.b.blocked.Load()
		if ch != nil && !quiet {
			// Cancelling the consumer first stops the broker sending more,
			// so the requeue below is a bounded amount of work rather than
			// a race with the broker's own delivery.
			//
			// noWait: the cancel is a frame and not a round trip. Waiting
			// for `basic.cancel-ok` waited for as long as a memory or disk
			// alarm lasted, because the broker stops reading the connection
			// (TestCloseReturnsUnderAResourceAlarm). A delivery the broker
			// sends before it reads the cancel is dropped by the library
			// unacknowledged, and the nack below gives it back.
			if err := ch.Cancel(s.tag, true); err != nil && !isBenignClose(err) {
				first = s.b.errs.Map(mq.OpClose, s.topic, s.sub, err)
			}
		}
		s.adapter.Drain(func(d *mq.DriverDelivery) { _ = s.tokens.Release(d.Token) })
		_ = s.adapter.Close()
		s.tokens.InvalidateAll()

		if ch != nil {
			s.awaitMoves(gone)
		}
		close(s.cut)
		if ch != nil && !quiet && !s.b.blocked.Load() {
			_ = ch.Nack(0, true, true)
		}
		if ch != nil {
			// The pump stops reading now, and the close reads on in its place.
			//
			// A settlement a handler had begun can reach the broker behind the
			// nack. The broker closes the channel for it, which is no failure of
			// the close (TestASettlementThatCrossesACloseDoesNotFailIt).
			err := s.b.dropChannel(ch, cn, confirms, returns)
			if err != nil && !isBenignClose(err) && !IsChannelException(err) && first == nil {
				first = s.b.errs.Map(mq.OpClose, s.topic, s.sub, err)
			}
		}
		s.mu.Lock()
		if s.pumpCancel != nil {
			s.pumpCancel()
			s.pumpCancel = nil
		}
		s.ch, s.chConn, s.tr, s.confirms, s.returns = nil, nil, nil, nil, nil
		s.mu.Unlock()
		s.wg.Wait()
		s.b.forget(nil, s)
	})
	return first
}

// awaitMoves waits for the moves of undecodable deliveries that are under way, and
// for those of the deliveries that have come back too often ([mustMove]), begun or
// not. The close returns every other delivery to the head of the queue, and there an
// undecodable message stayed for as long as each consumer closed before it had
// moved it, as consumers opened for short polls do. Those with a
// prefetch of one received nothing else
// (TestShortPollsGetPastAnUndecodableMessageOnABroker), and a quorum queue dropped
// the message once 21 to 35 of them had returned it
// (TestConsumersThatCloseAtOnceLoseNoMessageOnABroker).
//
// It waits for as long as the broker may take over one of the close's own round
// trips ([Backend.closeConn]), or for what is left of that since the client began to
// close ([Backend.BeginClose]). It ends at once when the broker blocks the
// connection, because no move is answered then until the alarm clears, and when the
// consume channel goes (gone), because the broker has the messages back. A move
// needs neither the supervision loop nor a handler, so a Close called inside the
// OnReconnect hook or a handler does not wait for itself.
func (s *source) awaitMoves(gone <-chan struct{}) {
	moved := make(chan struct{})
	s.wg.Go(func() {
		s.moves.Wait()
		close(moved)
	})
	wait := s.b.cfg.DialTimeout
	if by := s.b.closeBy.Load(); by != nil {
		wait = by.Sub(s.b.clock.Now())
	}
	bound := s.b.clock.NewTimer(wait)
	defer bound.Stop()
	select {
	case <-moved:
	case <-gone:
	case <-s.b.haltedNow():
	case <-bound.C():
	}
}

// detached reports whether this consumer has started and has no channel, which
// is a consumer whose Fetch will never return a delivery.
//
// A source that has never fetched has no channel ON PURPOSE (see
// [source.attach]), and one the BROKER cancelled has none either and is not
// coming back: Fetch reports that as CodeNotFound, which is a better answer
// than a Degraded backend. See [Backend.detachedHandle].
func (s *source) detached() bool {
	return !s.isClosed() && !s.cancelled.Load() && s.stranded.Load()
}

// detachedReason is what [Backend.Health] reports for this consumer, or nil
// when the consumer is fine, has never fetched, was cancelled by the broker or
// is on its way out. See [sink.detachedReason].
func (s *source) detachedReason() error {
	if !s.detached() {
		return nil
	}
	if s.repairing.Load() || s.b.reconnectPending() {
		return errHandleDetached
	}
	if f := s.repairCause.Load(); f != nil {
		return f
	}
	return errHandleDetached
}

// gone is why this source can no longer attach, or nil when it can: the caller
// closed it, or the broker cancelled its consumer.
func (s *source) gone() error {
	if s.isClosed() {
		return mq.ErrClosed
	}
	if s.cancelled.Load() {
		return s.b.errs.Map(mq.OpFetch, s.topic, s.sub, errQueueGone)
	}
	return nil
}

// isClosed reports whether Close has run.
func (s *source) isClosed() bool { return isDone(s.closed) }

// isDone reports whether c is closed.
func isDone(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// Stale is how many deliveries this source dropped rather than hand out,
// because their channel had been replaced. See [source.stale].
func (s *source) Stale() uint64 { return s.stale.Load() }

// current is the channel and generation a settlement has to match.
func (s *source) current() (client.Channel, uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ch, s.gen
}

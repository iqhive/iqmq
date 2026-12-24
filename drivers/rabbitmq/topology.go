package rabbitmq

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
	"github.com/iqhive/iqmq/internal/rabbit"
	"github.com/iqhive/iqmq/internal/rabbit/delay"
)

// declKind is which AMQP declaration a recorded entry is.
type declKind uint8

const (
	declExchange declKind = iota
	declQueue
	declBinding
)

// decl is one declaration this client made.
//
// It is recorded rather than recomputed because the specification requires the driver to
// restore the topology after a reconnection, and "recompute it from the
// configuration" is not the same thing: a client that declared a delay queue
// for a 51.2-second bucket has to declare that bucket again, and the
// configuration does not say which buckets were used. Replaying what was
// really declared, in the order it was declared, is what makes the restored
// topology the same topology.
type decl struct {
	kind declKind
	// name is the exchange or queue name, or the queue name of a binding.
	name string
	// kindName is an exchange's type.
	kindName string
	// key and source are a binding's routing key and source exchange.
	key, source string
	// args are the declaration's arguments.
	args amqp.Table
	// topic is the topic whose exchange this declares, or empty: a topic is
	// its exchange, and [admin.ListTopics] lists these. It is recorded rather
	// than read back off the name because a topic may be named like one of
	// the names the driver derives, "orders.dlq" or "events.dlx".
	topic string
}

// id is the key a declaration is remembered under, so that declaring one
// twice costs one round trip rather than two.
func (d decl) id() string {
	switch d.kind {
	case declExchange:
		return "x:" + d.name
	case declQueue:
		return "q:" + d.name
	default:
		return "b:" + d.source + "\x00" + d.key + "\x00" + d.name
	}
}

// topology is the ledger of everything this client declared.
//
// It is a ledger and not a cache: its purpose is the replay after a
// reconnection, and the de-duplication is a side effect. Both halves are
// needed — a driver that re-declared on every publication would spend a round
// trip per message, and one that did not record would come back from a
// reconnection with the exchanges present (the broker keeps durable ones) and
// the delay queues gone (they may have expired under `x-expires`).
type topology struct {
	mu    sync.Mutex
	order []decl
	// made has true for what is made, and false for an exchange or queue that
	// was found deleted since ([topology.gone]). It has neither for what the
	// broker refused in a replay, nor for a binding that was deleted with its
	// exchange or queue.
	made map[string]bool
	// binding has the exchanges that this client is putting back, or a queue
	// bound to them ([Backend.declare]).
	binding map[string]*restoration
}

// restoration counts the calls that are putting an exchange back with this
// client's bindings, and done is closed by the last of them.
type restoration struct {
	calls int
	done  chan struct{}
}

// newTopology returns an empty ledger.
func newTopology() *topology {
	return &topology{made: map[string]bool{}, binding: map[string]*restoration{}}
}

// record adds a declaration to the ledger, unless it is already there, and
// marks it made. One the broker refused (see [topology.refused]) keeps its
// place in the order.
func (t *topology) record(d decl) {
	t.mu.Lock()
	defer t.mu.Unlock()
	id := d.id()
	if t.made[id] {
		return
	}
	t.made[id] = true
	for i := range t.order {
		if t.order[i].id() == id {
			return
		}
	}
	t.order = append(t.order, d)
}

// refused marks a declaration the broker refused in a replay as not made, so
// that [topology.known] stops vouching for it and the next ensure declares it
// again. It stays in the order, so the next replay declares it again too. What
// was found deleted stays so: the broker may have refused it because somebody
// has put another in its place.
func (t *topology) refused(d decl) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.made[d.id()] {
		delete(t.made, d.id())
	}
}

// gone marks an exchange or queue that somebody has deleted at the broker as
// deleted, and the bindings the broker deleted with it as not made, so that the
// next ensure brings them back. They keep their place in the order.
func (t *topology) gone(d decl) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, e := range t.order {
		if e.id() == d.id() {
			t.made[e.id()] = false
		}
		if boundTo(e, d) {
			delete(t.made, e.id())
		}
	}
}

// unbound is the bindings to an exchange that this client declared and that are
// no longer made, in the order it declared them.
func (t *topology) unbound(exchange string) []decl {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []decl
	for _, e := range t.order {
		if !t.made[e.id()] && boundTo(e, decl{kind: declExchange, name: exchange}) {
			out = append(out, e)
		}
	}
	return out
}

// beginBinding notes that a call is about to put back exchange, or a queue bound
// to it, and endBinding that it has done so, bindings included.
func (t *topology) beginBinding(exchange string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.binding[exchange]
	if r == nil {
		r = &restoration{done: make(chan struct{})}
		t.binding[exchange] = r
	}
	r.calls++
}

func (t *topology) endBinding(exchange string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.binding[exchange]
	if r.calls--; r.calls == 0 {
		close(r.done)
		delete(t.binding, exchange)
	}
}

// bound is closed once no call is between the two for exchange, and nil if none
// is.
func (t *topology) bound(exchange string) <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	if r := t.binding[exchange]; r != nil {
		return r.done
	}
	return nil
}

// has reports whether this client has declared d, which may have gone since
// ([topology.known]). What the client itself deleted it has not.
func (t *topology) has(d decl) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.ContainsFunc(t.order, func(e decl) bool { return e.id() == d.id() })
}

// known reports whether the declaration has already been made.
func (t *topology) known(d decl) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.made[d.id()]
}

// deleted reports whether this client has found d deleted and has not had it
// back since.
func (t *topology) deleted(d decl) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.deletedLocked(d)
}

func (t *topology) deletedLocked(d decl) bool {
	made, found := t.made[d.id()]
	return found && !made
}

// all is the ledger in declaration order, which is the order a replay has to
// use: a binding cannot be declared before the queue and the exchange it
// names.
func (t *topology) all() []decl {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]decl, len(t.order))
	copy(out, t.order)
	return out
}

// toReplay is what a reconnection declares again: all of the ledger but the
// exchanges that this client has found deleted and has no binding to. Put back by
// it, they would have what is published to them confirmed and received by nobody
// ([Backend.publishable]).
func (t *topology) toReplay() []decl {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(t.order), func(d decl) bool {
		return d.kind == declExchange && t.deletedLocked(d) &&
			!slices.ContainsFunc(t.order, func(e decl) bool { return boundTo(e, d) })
	})
}

// drop removes one declaration from the ledger, for one the broker no longer
// has.
func (t *topology) drop(d decl) {
	t.mu.Lock()
	defer t.mu.Unlock()
	id := d.id()
	if !t.made[id] {
		return
	}
	delete(t.made, id)
	for i := range t.order {
		if t.order[i].id() == id {
			t.order = append(t.order[:i], t.order[i+1:]...)
			break
		}
	}
}

// dropDeleted removes an exchange or queue the broker has deleted, together with
// the bindings the broker deleted with it: those whose source is the exchange,
// or whose destination is the queue. Leaving a binding behind would make the
// next ensure trust the ledger and skip it, and the re-created queue would
// then receive nothing.
func (t *topology) dropDeleted(d decl) {
	t.mu.Lock()
	defer t.mu.Unlock()
	kept := t.order[:0]
	for _, e := range t.order {
		if e.id() == d.id() || boundTo(e, d) {
			delete(t.made, e.id())
			continue
		}
		kept = append(kept, e)
	}
	t.order = kept
}

// boundTo reports whether e is a binding that names the exchange or queue d.
func boundTo(e, d decl) bool {
	if e.kind != declBinding {
		return false
	}
	switch d.kind {
	case declExchange:
		return e.source == d.name
	case declQueue:
		return e.name == d.name
	default:
		return false
	}
}

// forget drops everything, for a client that is closing.
func (t *topology) forget() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.order, t.made = nil, map[string]bool{}
}

// apply performs one declaration on a channel.
//
// A failure here is a CHANNEL exception: RabbitMQ answers a mismatched
// re-declaration with 406 PRECONDITION_FAILED and a reserved name with 403
// ACCESS_REFUSED, and either closes the channel. The caller therefore has to
// treat an error from this function as "this channel is gone", which is why
// the delay-plugin probe uses a channel of its own.
func apply(ch client.Channel, d decl) error {
	switch d.kind {
	case declExchange:
		return ch.ExchangeDeclare(d.name, d.kindName, true, false, false, false, d.args)
	case declQueue:
		_, err := ch.QueueDeclare(d.name, true, false, false, false, d.args)
		return err
	case declBinding:
		return ch.QueueBind(d.name, d.key, d.source, false, d.args)
	default:
		return errNoTopology
	}
}

// replay declares decls again, in order, on cn: everything in the ledger after a
// reconnection, or the bindings an exchange was deleted with
// ([Backend.ensure]).
//
// It is what the specification's "topology restoration" is. The durable exchanges and
// quorum queues survive a broker restart and a re-declaration of one that
// exists with the same arguments is a no-op, so the cost of replaying them is
// one round trip each; what really needs the replay is the bindings after a
// broker's own data loss and the delay queues that may have expired.
//
// A declaration the broker REFUSES fails nothing but itself. The refusal is a
// channel exception, so the connection is sound and every later attempt would
// meet it again: a 406 for a delay queue another client declared again with a
// different Config.DelayQueueTTL after this one's expired, an exchange
// declared again with another type, or the 404 RabbitMQ answers for a durable
// classic queue whose node is down during a rolling restart. Returning it kept
// the whole client from reconnecting. So the replay goes on with the rest on a
// new channel, because the refusal closed the one it was made on.
//
// The refused declaration stays in the ledger and is marked not made
// ([topology.refused]). A refusal may not last, a permission missing for a
// moment for example, and nothing else declares a consumer's exchange, queue
// or binding again: dropping it lost them for the life of the client. So the
// next replay declares it again, and what needs it in the meantime declares it
// again itself and meets the refusal: a publisher's attach its exchange, if it
// is there ([Backend.publishable]), and a delayed nack its delay queue. A
// consumer's `basic.consume` finds what the broker has (see
// [source.consumeRefused]). A declaration a later replay makes is marked made
// again. Only a failure that is not a channel exception, which is the
// connection's, fails the dial attempt.
//
// Its channels are opened with [Backend.channelOnWithin]'s bound, as every
// other channel is. It used the library's unbounded open, so a broker slow to
// answer `channel.open` held the dial loop, and Client.Close behind it, for
// as long as it took (TestTheTopologyReplayHonoursDialTimeoutAtChannelOpen);
// bounded, the open fails the attempt and the next one dials again.
func (b *Backend) replay(ctx context.Context, cn client.Conn, decls []decl) error {
	var ch client.Channel
	for _, d := range decls {
		if err := ctx.Err(); err != nil {
			if ch != nil {
				_ = ch.Close()
			}
			return err
		}
		if ch == nil {
			c, err := b.channelOnWithin(ctx, cn)
			if err != nil {
				return err
			}
			ch = c
		}
		if err := apply(ch, d); err != nil {
			if !IsChannelException(err) {
				_ = ch.Close()
				return b.errs.Map(mq.OpOpen, d.name, "", err)
			}
			b.topo.refused(d)
			ch = nil
			continue
		}
		b.topo.record(d)
	}
	if ch == nil {
		return nil
	}
	return ch.Close()
}

// ensure declares what a topic and a subscription need, or checks that it is
// there.
//
// With [Config.Declare] off it declares NOTHING and instead asserts, through a
// passive declare, that the queue a subscription names exists. That is the specification's
// rule made checkable rather than merely obeyed: the alternative is a consumer
// that opens successfully and then blocks for ever on a queue nobody created,
// which is the symptom exists to prevent and is indistinguishable from an
// idle topic.
//
// With it on, whoever calls names a topic or a subscription and asks for it to be
// there, and nobody tells a client what others delete. Going by the ledger, a
// job that ensured its topology every minute never put any of it back, and a
// new consumer read from a queue whose dead letters the broker dropped, because
// their route was gone. So the whole route is brought back ([Backend.declare]),
// and the client's publishers and requests that wait for the topic's exchange
// are told.
//
// The exchange of [Config.DeadLetterTopic] is declared when it is new to this
// client and is not asked for after that, nor put back when a publisher has found
// it deleted. It is another topic's, and put back by a call that names this one it
// would have that topic's publications confirmed and received by nobody
// ([Backend.publishable]).
//
// A passive declare that fails closes the channel, so the caller hands this a
// channel it is prepared to lose.
func (b *Backend) ensure(ctx context.Context, ch client.Channel, n rabbit.Names, wantQueue bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var err error
	if b.cfg.Declare {
		err = b.declare(ctx, ch, n.Exchange, slices.DeleteFunc(b.needs(n, wantQueue), func(d decl) bool {
			return d.topic != "" && d.name != n.Exchange && (b.topo.known(d) || b.topo.deleted(d))
		}))
	} else {
		err = b.assert(ch, n, wantQueue)
	}
	if err != nil {
		return err
	}
	for _, s := range b.awaiting(n.Exchange) {
		s.askAgain()
	}
	b.endpoint().believe(n.Exchange)
	return nil
}

// declare brings each of decls about, on ch, and on another channel once an
// answer has closed ch.
//
// What this client has declared before it asks for, and declares only if it is
// not there: an operator who deleted a queue may have declared another in its
// place, with arguments the broker would refuse this client's for. A binding
// cannot be asked about, so it is declared each time. So is what the broker
// refused in a replay, which it compares again.
//
// decls lead from exchange. From the first of them that was deleted, or that a
// publisher waits for, until the last of them is there, no publisher of this
// client goes on with that exchange: one that waits for it is refused
// ([Backend.findExchange]), and one that attaches waits ([Backend.publishable]).
// The broker confirms what is published before the queue is bound, and the queue
// does not get it.
func (b *Backend) declare(ctx context.Context, ch client.Channel, exchange string, decls []decl) error {
	given, restoring := ch, false
	defer func() {
		if restoring {
			b.topo.endBinding(exchange)
		}
		if ch != given {
			_ = ch.Close()
		}
	}()
	for _, d := range decls {
		known, there := b.topo.known(d), false
		if d.kind != declBinding && (known || b.topo.deleted(d)) {
			err := ask(ch, d)
			if err != nil {
				if !IsChannelException(err) {
					return b.errs.Map(mq.OpOpen, d.name, "", err)
				}
				next, oerr := b.channelOnWithin(ctx, b.conn())
				if oerr != nil {
					return oerr
				}
				ch = next
			}
			// Any other refusal is about something that is there.
			code, _ := ReplyCode(err)
			if there = code != amqp.NotFound; !there {
				b.topo.gone(d)
			}
		}
		if known && there {
			continue
		}
		if !restoring && (b.topo.deleted(d) || len(b.awaiting(exchange)) > 0) {
			restoring = true
			b.topo.beginBinding(exchange)
		}
		if err := b.declareOne(ctx, ch, d, there); err != nil {
			return err
		}
	}
	return nil
}

// ask is whether the exchange or queue d is at the broker. A refusal closes ch.
func ask(ch client.Channel, d decl) error {
	if d.kind == declExchange {
		return ch.ExchangeDeclarePassive(d.name, d.kindName, true, false, false, false, nil)
	}
	_, err := ch.QueueDeclarePassive(d.name, true, false, false, false, nil)
	return err
}

// declareOne makes one declaration, unless the broker was found to have it there,
// and with an exchange this client's bindings to it: those of its other
// subscriptions went with the exchange as well, and without them the broker
// would confirm publications and route them nowhere.
//
// The bindings come before the exchange is recorded, because a request goes by
// the ledger alone ([requester.ask]).
func (b *Backend) declareOne(ctx context.Context, ch client.Channel, d decl, there bool) error {
	if !there {
		if err := apply(ch, d); err != nil {
			return b.errs.Map(mq.OpOpen, d.name, "", err)
		}
	}
	if d.kind == declExchange {
		if err := b.replay(ctx, b.conn(), b.topo.unbound(d.name)); err != nil {
			return err
		}
	}
	b.topo.record(d)
	return nil
}

// attachment is what a publisher attaches for, which decides what it does about
// its topic's exchange ([Backend.publishable]).
type attachment uint8

const (
	// opening is OpenSink.
	opening attachment = iota
	// restoring is the repair of an open publisher's channel, or its re-attach
	// after a reconnection.
	restoring
	// asking is a question about an exchange that was missing ([absence]).
	asking
)

// publishable makes sure, on a channel it may lose, that a publisher can
// attach: that its topic's exchange is there.
//
// A publisher makes an exchange only when it is opened, with [Config.Declare]
// on, for a topic that is new to this client. One this client has declared
// before and that is missing now was deleted, and its bindings with it, those
// of other clients too, whose consumers stay connected and hear nothing. A
// publisher that declared it again would have its publications confirmed and
// received by nobody, so it answers NotFound ([absence]) and leaves the
// topology to a call that asks for it. The same goes for a topic this client
// has deleted while another of its publishers waits for the exchange.
//
// An exchange the ledger has as made is taken as there, but for a publisher
// that has just been told otherwise. One that is there, and that the broker
// refused this client in a replay, is declared all the same: the broker compares
// it, as somebody may have declared it with another type. One that this client
// had found deleted is somebody else's now, and is taken as it is. Either way
// the bindings this client lost with it are made again before anything is
// published, and a publisher that attaches while another call of this client is
// putting the topic back waits for that call ([Backend.declare]).
func (b *Backend) publishable(ctx context.Context, ch client.Channel, n rabbit.Names, why attachment) error {
	if why == asking {
		return b.findExchange(ctx, ch, n)
	}
	if err := b.awaitBindings(ctx, n.Exchange); err != nil {
		return err
	}
	exchange := b.needs(n, false)[0]
	if !b.topo.known(exchange) {
		if b.cfg.Declare && (why == restoring || b.topo.has(exchange) || len(b.awaiting(n.Exchange)) > 0) {
			if err := b.assert(ch, n, false); err != nil {
				return err
			}
		}
		if err := b.ensure(ctx, ch, n, false); err != nil {
			return err
		}
	}
	// The call may have begun since, and the exchange found above may be the
	// one it has declared.
	return b.awaitBindings(ctx, n.Exchange)
}

// awaitBindings waits until no call of this client is putting exchange back.
func (b *Backend) awaitBindings(ctx context.Context, exchange string) error {
	bound := b.topo.bound(exchange)
	if bound == nil {
		return nil
	}
	select {
	case <-bound:
		return nil
	case <-ctx.Done():
		return b.errs.Map(mq.OpOpen, exchange, "", ctx.Err())
	}
}

// findExchange is the question a publisher asks about its missing exchange, and
// nil if it is there and this client's subscriptions are bound to it.
//
// The dial loop's replay and [Backend.declare] bind them after they have declared
// the exchange. A publisher let through in between would have a publication
// confirmed that the client's own subscriptions never receive. The dial loop
// attaches the publisher itself once it is done, and [Backend.ensure] has it ask
// again.
//
// An exchange that somebody else has put back is there without this client's
// bindings. No consumer of the client hears of that, so they are made here.
func (b *Backend) findExchange(ctx context.Context, ch client.Channel, n rabbit.Names) error {
	if err := b.assert(ch, n, false); err != nil {
		return err
	}
	if b.topo.bound(n.Exchange) != nil || b.reconnectPending() {
		return errExchangeUnbound
	}
	exchange := decl{kind: declExchange, name: n.Exchange}
	if !b.topo.deleted(exchange) {
		return nil
	}
	if err := b.replay(ctx, b.conn(), b.topo.unbound(n.Exchange)); err != nil {
		return err
	}
	b.topo.record(exchange)
	return nil
}

// around is what a subscription needs of one exchange: its declaration, and
// those of the subscription's bindings to it.
func (b *Backend) around(n rabbit.Names, exchange string) []decl {
	x := decl{kind: declExchange, name: exchange}
	return slices.DeleteFunc(b.needs(n, true), func(d decl) bool { return d.id() != x.id() && !boundTo(d, x) })
}

// needs is the declarations a topic, and with wantQueue a subscription, needs,
// in the order they have to be made.
//
// A subscription's queue comes before the topic's exchange, so that its binding
// can follow the exchange at once. Publishers of other clients that wait for a
// deleted exchange go on as soon as it is there. The broker confirms what they
// publish until the queue is bound, and the queue does not get it.
func (b *Backend) needs(n rabbit.Names, wantQueue bool) []decl {
	// The topic is the exchange's name without the prefix, which is how
	// [rabbit.Derive] made it.
	exchange := decl{
		kind: declExchange, name: n.Exchange, kindName: b.cfg.ExchangeType,
		topic: strings.TrimPrefix(n.Exchange, b.cfg.Prefix),
	}
	if !wantQueue || n.Queue == "" {
		return []decl{exchange}
	}
	decls := make([]decl, 0, 8)
	if b.cfg.DeadLetter && n.DeadLetterQueue != "" {
		// The dead-letter exchange and queue come FIRST, because the
		// subscription's own queue names the exchange in its arguments
		// and RabbitMQ does not require it to exist -- it would accept
		// the queue and then drop every dead-lettered message silently,
		// which is exactly the failure the dead-letter action is
		// supposed to prevent.
		decls = append(decls,
			decl{kind: declExchange, name: n.DeadLetterExchange, kindName: "direct"},
			decl{kind: declQueue, name: n.DeadLetterQueue, args: b.deadLetterQueueArgs()},
			decl{kind: declBinding, name: n.DeadLetterQueue, key: n.DeadLetterRoutingKey, source: n.DeadLetterExchange},
		)
	} else if b.cfg.DeadLetter {
		// [Config.DeadLetterTopic] names another TOPIC as the
		// destination, so the exchange is that topic's and is declared
		// with the topic exchange's own type; the queues behind it are
		// that topic's subscriptions' and are none of this
		// subscription's business. The exchange is declared all the same
		// -- RabbitMQ drops a dead-lettered message whose dead-letter
		// exchange does not exist, silently, and a destination that
		// swallows failures is worse than no destination.
		decls = append(decls,
			decl{
				kind: declExchange, name: n.DeadLetterExchange, kindName: b.cfg.ExchangeType,
				topic: b.cfg.DeadLetterTopic,
			},
		)
	}
	decls = append(decls,
		decl{kind: declQueue, name: n.Queue, args: b.queueArgs(n)},
		exchange,
		decl{kind: declBinding, name: n.Queue, key: n.RoutingKey, source: n.Exchange},
	)
	if pluginArm(b.fx) {
		// the plugin arm publishes a delayed redelivery to
		// `<exchange>.delayed.direct` with the SUBSCRIPTION'S QUEUE as
		// the routing key, so that exchange has to exist and has to be
		// bound to this queue. Without the binding the plugin routes the
		// park nowhere once its delay is over, and on the source's own
		// channel a publication to an exchange that does not exist is a
		// 404 that closes the channel -- which is how the mechanism
		// failed before this was here.
		//
		// It is declared per SUBSCRIPTION rather than at open because
		// the exchange's name is derived from the topic and there is no
		// topic at open; the probe declares one of its own under a
		// reserved probe topic, which is what detects the plugin.
		//
		// On the plugin ARM, and not wherever the plugin was found: a
		// client that chose the ttldlx arm parks nothing there, and the
		// longer name made the broker refuse a subscription whose topic
		// fitted that arm's limit (TestTheTTLArmDeclaresNoDelayedExchange).
		decls = append(decls,
			decl{
				kind: declExchange, name: n.DelayExchange, kindName: ExchangeDelayed,
				args: amqp.Table{"x-delayed-type": delayedType},
			},
			decl{kind: declBinding, name: n.Queue, key: n.Queue, source: n.DelayExchange},
		)
	}
	return decls
}

// delayedType is the `x-delayed-type` every topic's delayed exchange is
// declared with, which is how the plugin routes a park once its delay is over.
//
// A park carries the subscription's queue name as its routing key and each
// queue is bound by that name, so a direct exchange routes it to the one queue
// that nacked it, whatever the topic's own type. A fanout exchange ignores the
// key and a headers exchange matches on headers, so with the topic's type
// one subscription's delayed nack reached every subscription of a fanout topic,
// and on a headers topic the queue's name played no part in where it went. A
// topic exchange routes by the key as well, and the plugin on the pinned
// delayed image (RabbitMQ 4.2.9, plugin 4.2.0) routes nothing through a
// delayed exchange of that type, so under the default ExchangeType every
// parked copy was dropped once its delay was over.
const delayedType = amqp.ExchangeDirect

// delayedTypeSuffix follows the shared derivation's `<exchange>.delayed` in
// the name of the exchange the plugin arm parks in, `<exchange>.delayed.direct`.
//
// The name is new because the type is. An exchange that already exists keeps
// the type it was first declared with, and RabbitMQ does not compare
// `x-delayed-type` when one is declared again: the pinned delayed image
// accepts `direct` over an earlier client's `topic` without a word and goes on
// routing nothing, and the nack, which no longer reads the plugin's NO_ROUTE as
// a refusal, acknowledged the original. Under the old name every deployment
// that had used the plugin arm lost each delayed message until an operator
// deleted the exchange, and an older client still running declared it again.
// Under the new one a client declares a direct exchange of its own, an older
// client goes on with `<exchange>.delayed` as before, and nothing is lost in a
// rolling upgrade (TestAnOlderTopicTypedDelayedExchangeIsLeftAlone).
//
// It is added here and not in `internal/rabbit`, whose names the root module
// releases, so that the driver declares it whichever root it is built with. The
// probe's exchange takes it too and is declared direct: nothing earlier has
// that name, so nothing can refuse the type.
const delayedTypeSuffix = ".direct"

// assert is the no-declaration path: it checks that the topology exists
// without creating any of it.
//
// An exchange cannot be checked without declaring it passively either, and a
// passive exchange declare is `exchange.declare-passive`, which the library
// exposes; both are used, and both close the channel when they fail.
func (b *Backend) assert(ch client.Channel, n rabbit.Names, wantQueue bool) error {
	if !wantQueue || n.Queue == "" {
		// A publisher does not need the queue, and a passive exchange
		// declare is the cheapest way to answer "will my publications go
		// anywhere at all".
		if err := ch.ExchangeDeclarePassive(n.Exchange, b.cfg.ExchangeType, true, false, false, false, nil); err != nil {
			return b.errs.Map(mq.OpOpen, n.Exchange, "", err)
		}
		return nil
	}
	if _, err := ch.QueueDeclarePassive(n.Queue, true, false, false, false, nil); err != nil {
		return b.errs.Map(mq.OpOpen, n.Exchange, n.Queue, err)
	}
	if pluginArm(b.fx) {
		// A consumer on the plugin arm parks its delayed nacks in
		// `<exchange>.delayed.direct`, which with Declare off an operator
		// creates. Missing, every delayed nack's park was a 404 on the
		// consume channel: the nack reported SettlementUnknown without
		// naming the exchange, and took back every delivery the consumer
		// held. Asked here, the open fails with NotFound and the broker's
		// reason names it (TestAMissingDelayedExchangeFailsTheConsumerOpen).
		// A passive declaration checks the name and not the type, and the
		// binding cannot be checked at all.
		if err := ch.ExchangeDeclarePassive(n.DelayExchange, ExchangeDelayed, true, false, false, false, nil); err != nil {
			return b.errs.Map(mq.OpOpen, n.DelayExchange, n.Queue, err)
		}
	}
	return nil
}

// queueArgs are the arguments a subscription's queue is declared with.
//
// Every entry is a decision and is commented in [Config]. The ORDER does not
// matter to the broker, but the SET does: RabbitMQ compares the whole argument
// table on a re-declaration and answers a difference with 406
// PRECONDITION_FAILED, which closes the channel. So a change to this function
// is a change that makes an existing deployment's queues undeclarable, and
// `TestQueueArgumentsArePinned` is there to make that a deliberate act.
func (b *Backend) queueArgs(n rabbit.Names) amqp.Table {
	args := amqp.Table{"x-queue-type": b.cfg.QueueType.String()}
	if b.cfg.DeadLetter {
		args["x-dead-letter-exchange"] = n.DeadLetterExchange
		args["x-dead-letter-routing-key"] = n.DeadLetterRoutingKey
	}
	if b.cfg.QueueMaxLength > 0 {
		args["x-max-length"] = b.cfg.QueueMaxLength
	}
	if b.cfg.MaxPriority > 0 {
		// `x-max-priority` and a quorum queue are mutually exclusive: the
		// broker refuses the combination. Validate does not refuse it,
		// because the caller may have meant either, and the driver picks
		// the one they asked for EXPLICITLY -- a priority ceiling is only
		// ever set deliberately, and the queue type has a default.
		args["x-max-priority"] = int32(b.cfg.MaxPriority)
		args["x-queue-type"] = QueueClassic.String()
	}
	return args
}

// deadLetterQueueArgs are the dead-letter queue's own arguments.
//
// It gets no dead-letter route of its own, which is the one thing that must
// not be copied from the subscription's queue: a dead-letter queue that
// dead-lettered would send an unprocessable message round a cycle, and
// RabbitMQ's own cycle detection drops it after one hop. A message in the
// dead-letter queue is meant to sit there until somebody looks at it.
func (b *Backend) deadLetterQueueArgs() amqp.Table {
	args := amqp.Table{"x-queue-type": b.cfg.QueueType.String()}
	if b.cfg.MaxPriority > 0 {
		args["x-queue-type"] = QueueClassic.String()
	}
	return args
}

// ensureDelay declares what a delay plan needs, before the park.
//
// A permanent delay queue is declared at most once per name: the ladder has at
// most a few dozen buckets, so the ledger's de-duplication turns an unbounded
// number of delayed redeliveries into one declaration per bucket.
//
// A queue with `x-expires` ([Config.DelayQueueTTL]) is declared again before
// every park, and the round trip is what keeps the parked copies. RabbitMQ
// renews the lease on a consumer, a declaration or a `basic.get`, never on a
// publication, and it deletes an expired queue with the messages in it. Once
// per connection meant the queue went DelayQueueTTL after that one
// declaration, however busy it was, and took with it copies whose originals
// were already acknowledged. [delayFits] is the other half: it refuses a bucket
// the renewed lease would not outlast.
//
// The declarations are made one at a time on the backend's own channel
// ([Backend.declCh]), not on the consumer's. A declaration the broker refuses
// closes the channel it is made on, and the consumer's channel held every
// delivery the consumer had: a 406 for a delay queue another client declared
// with another DelayQueueTTL took them all back, and the nack reported
// LeaseLost (TestARefusedDelayQueueDeclarationLeavesTheConsumersOtherDeliveries).
// On a channel of its own the refusal is the nack's alone, and the next
// declaration opens another channel. One channel, and one declaration at a time
// on it, keeps the cost at one round trip per park with no goroutine of its
// own.
//
// The client library's `queue.declare` takes no context, and under a
// `connection.blocked` alarm the broker answers it only when the alarm clears.
// So nothing is declared while the driver knows the connection is blocked: a
// nack waiting for its turn gives up as soon as the driver hears the alarm,
// and the one that gets the turn looks again (the alarm's [blockedError] comes
// back). The broker's notification comes after it has stopped reading, so a
// declaration written in between still waits for the alarm, and holds the
// turn while it does, until the alarm clears or the client closes
// ([Backend.BeginClose]). The Close of that nack's consumer waits for it as
// well, because a consumer's Close waits for its settlements.
//
// Nor is anything declared for a delivery the nack can see has gone. A nack
// waiting for its turn gives up as soon as the source hears the delivery's
// channel go, with its connection or on its own, and the one that gets the
// turn looks again ([settler.gone]), in the order [settler.requeueLater]
// does. The dial loop redials at once after a lost connection, so a nack whose
// delivery went with the connection could take the turn on the replacement
// and declare its delay queue there, and its ErrLeaseLost then waited for the
// broker's answer; a nack whose channel the broker closed waited behind
// another nack's declaration
// (TestADelayedNackOfADeliveryAlreadyGoneIsNotRetryable). A loss in the few
// statements between that second look and [Backend.declChannel], with the
// redial that follows it, can still put one declaration on the replacement:
// the nack then reports ErrLeaseLost after that one round trip.
func (s *settler) ensureDelay(ctx context.Context, d *mq.DriverDelivery, p *delay.Plan) error {
	b := s.b
	if p.Declare == nil {
		return nil
	}
	if !b.cfg.Declare {
		return errDelayNeedsDeclare
	}
	q := decl{kind: declQueue, name: p.Declare.Name, args: delayQueueArgs(p.Declare)}
	if b.topo.known(q) && permanent(p.Declare) {
		return nil
	}
	lost, err := s.held(d)
	if err != nil {
		return err
	}
	if err := b.takeOrRefuse(ctx, b.declTurn, lost); err != nil {
		return err
	}
	defer b.declTurn.give()
	if b.ctx.Err() != nil {
		return mq.ErrClosed
	}
	if err := s.gone(d); err != nil {
		return err
	}
	if err := b.alarm(); err != nil {
		return err
	}
	ch, err := b.declChannel(ctx)
	if err != nil {
		return err
	}
	if err := apply(ch, q); err != nil {
		return err
	}
	b.topo.record(q)
	return nil
}

// declChannel is the channel delay queues are declared on, opened on the
// current connection when there is none open there: none has been needed yet,
// a refusal closed the last one, or it closed with a connection that has since
// been replaced. The turn is held.
//
// It is opened with [Backend.channelOnWithin]'s bound, as every channel is.
func (b *Backend) declChannel(ctx context.Context) (client.Channel, error) {
	cn := b.conn()
	if b.declCh != nil && b.declConn == cn && !b.declCh.IsClosed() {
		return b.declCh, nil
	}
	ch, err := b.channelOnWithin(ctx, cn)
	if err != nil {
		return nil, err
	}
	b.declCh, b.declConn = ch, cn
	return ch, nil
}

// closeDeclChannel closes the declaration channel as the backend closes, once
// a declaration in flight on it has its answer.
//
// It runs after the connection's close, which ends any such declaration on a
// connection of the driver's own and closes the channel with it
// ([Backend.dropChannel] leaves it to that close). The connection the caller
// lent stays open, so the channel there is closed here.
func (b *Backend) closeDeclChannel() {
	b.declTurn <- struct{}{}
	ch, cn := b.declCh, b.declConn
	b.declCh, b.declConn = nil, nil
	b.declTurn.give()
	if ch != nil {
		_ = b.dropChannel(ch, cn, nil, nil)
	}
}

// forgetDelay drops a plan's queue from the ledger, for a park the broker
// returned unroutable: the queue is not there, and [settler.ensureDelay] would
// otherwise trust the ledger and never declare it again.
func (b *Backend) forgetDelay(p *delay.Plan) {
	if p.Declare == nil {
		return
	}
	b.topo.drop(decl{kind: declQueue, name: p.Declare.Name})
}

// delayFits reports whether a delay queue's `x-expires` leaves room for the
// copy parked in it.
//
// The park declares the queue first ([settler.ensureDelay]), so the lease
// starts before the copy arrives, and the copy leaves one bucket later.
// The gap between the declaration and the copy's arrival is a round trip, and
// longer on a loaded broker, so the bucket has to leave the queue a margin: a
// minute of its lease, or half of it when the lease is under 2 minutes. A
// queue with no `x-expires` is permanent and fits every bucket.
//
// It is checked rather than worked around. Raising `x-expires` to fit the
// bucket would change the queue's arguments, and a client that declares the
// queue with the old ones, during a rolling upgrade or a rollback, would then
// meet 406 PRECONDITION_FAILED on every park and on its topology replay.
func delayFits(q *delay.QueueDecl) bool {
	if permanent(q) {
		return true
	}
	margin := min(q.ExpiresMillis/2, time.Minute.Milliseconds())
	return q.TTLMillis <= q.ExpiresMillis-margin
}

// permanent reports whether a delay queue has no `x-expires`, so that the one
// declaration the ledger records is enough to keep it.
func permanent(q *delay.QueueDecl) bool { return q.ExpiresMillis <= 0 }

// delayQueueArgs turns a plan's queue declaration into AMQP arguments.
//
// The queue is CLASSIC and not quorum, which is deliberate: nothing is ever
// consumed from a delay queue, so replication buys nothing, and a quorum queue
// refuses `x-expires` in some versions. The message's durability is the
// message's own (`delivery_mode`), and the dead-letter hop preserves it.
func delayQueueArgs(q *delay.QueueDecl) amqp.Table {
	args := amqp.Table{
		"x-queue-type":              QueueClassic.String(),
		"x-message-ttl":             q.TTLMillis,
		"x-dead-letter-exchange":    q.DeadLetterExchange,
		"x-dead-letter-routing-key": q.DeadLetterRoutingKey,
	}
	if q.ExpiresMillis > 0 {
		args["x-expires"] = q.ExpiresMillis
	}
	return args
}

// detectDelayPlugin reports whether the broker has the delayed-message
// exchange, which is the better arm.
//
// It is DETECTED and not inferred from a version, because the plugin is not
// part of any RabbitMQ release: the official image does not carry it,
// `hack/images/rabbitmq-delayed` builds one that does, and the plugin only
// supports the RabbitMQ minor it was built for. The probe is a declaration of
// an `x-delayed-message` exchange, which a broker without the plugin answers
// with 503 COMMAND_INVALID.
//
// The probe runs on a channel of its OWN and closes it afterwards, because a
// failed declaration closes the channel it was made on. A probe that used the
// control channel would take the client's own topology channel down on every
// broker that does not have the plugin, which is most of them.
func (b *Backend) detectDelayPlugin(ctx context.Context, n rabbit.Names) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	// [Backend.names] checks the name only once the plugin arm is chosen,
	// and this is what chooses it.
	if err := rabbit.CheckName(n.DelayExchange); err != nil {
		return false, b.errs.Map(mq.OpOpen, n.DelayExchange, "", err)
	}
	ch, err := b.channelOnWithin(ctx, b.conn())
	if err != nil {
		return false, err
	}
	perr := ch.ExchangeDeclare(n.DelayExchange, ExchangeDelayed, true, false, false, false,
		amqp.Table{"x-delayed-type": delayedType})
	if perr == nil {
		// The exchange now exists and the ledger has to know, or a
		// reconnection would not restore it.
		b.topo.record(decl{
			kind: declExchange, name: n.DelayExchange, kindName: ExchangeDelayed,
			args: amqp.Table{"x-delayed-type": delayedType},
		})
		_ = ch.Close()
		return true, nil
	}
	_ = ch.Close()
	if isUnknownExchangeType(perr) {
		return false, nil
	}
	// Any other failure is not "no plugin": a 403 on the name, a 406 against
	// an exchange of ANOTHER type, a connection that went away. Reporting one
	// of those as "no plugin" would silently downgrade a client whose real
	// problem is something else.
	return false, b.errs.Map(mq.OpOpen, n.DelayExchange, "", perr)
}

// isUnknownExchangeType reports whether the broker refused the declaration
// because it does not know the exchange type.
//
// The CODE is not enough, and finding that out cost a whole conformance run.
// The AMQP 0-9-1 specification makes an unknown exchange type 503
// COMMAND_INVALID, which is what this function was first written against;
// RabbitMQ 4.3.5 answers **406 PRECONDITION_FAILED - unknown exchange type
// 'x-delayed-message'**, and 406 is also what it answers a re-declaration with
// different arguments with. So the code alone cannot tell "there is no plugin"
// from "an exchange of that name exists and is something else", and the only
// thing that can is the reason text.
//
// Matching on a message is the last resort and `driverkit.MatchContains`'s own
// doc comment says so. It is the right call here for two reasons: the
// distinction is not available any other way, and getting it wrong in the
// other direction is worse — a driver that read every 406 as "no plugin" would
// silently fall back on a broker whose delayed exchange had been declared with
// the wrong routing type, which is a topology error an operator has to fix.
// Both spellings are accepted, so a broker that follows the specification and
// one that follows RabbitMQ both work.
func isUnknownExchangeType(err error) bool {
	code, ok := ReplyCode(err)
	if !ok {
		return false
	}
	switch code {
	case amqp.CommandInvalid:
		// The specification's answer. Accepted whatever the reason says: 503
		// on an `exchange.declare` has no other meaning.
		return true
	case amqp.PreconditionFailed:
		return strings.Contains(err.Error(), "unknown exchange type")
	default:
		return false
	}
}

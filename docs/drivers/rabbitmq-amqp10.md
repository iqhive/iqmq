# rabbitmq (AMQP 1.0 profile)

<!-- Fixed sections per the driver documentation. Every section must be present. -->

**Maturity:** Experimental · **Tier:** 2 · **Owner:** iqmq maintainers

This page is the AMQP 1.0 profile for RabbitMQ 4.0 and newer
(`drivers/rabbitmq/amqp10`, the second arm). The AMQP 0-9-1
driver has its own page, `rabbitmq.md`, and the two are **never silently
substituted** for one another — the specification says so, and the list under "Known
gotchas" is why.

## Client & version policy

The profile is built on `drivers/amqp10`, the shared AMQP 1.0 core, which wraps
`github.com/iqhive/go-amqp`. It has no native baseline of its own yet: the
`amqp091` baseline in `benchmarks/native-baselines/` measures the other
protocol's client against the harness's `rabbitmq` image, and a number taken
from it is not comparable with this profile's, because the confirmation
boundary is reached by a different mechanism.

| Baseline | Client | Pinned version | Confirmation boundary |
|---|---|---|---|
| (none yet) | github.com/iqhive/go-amqp | `github.com/iqhive/go-amqp@v1.9.0` | would be: the peer's `accepted` disposition on a durable quorum queue |

**The version gate is this driver's headline behaviour.** `Open` refuses a
broker that reports anything below **RabbitMQ 4.0** with `mq.ErrUnsupported`
naming both versions, and nothing falls back to AMQP 0-9-1. RabbitMQ 4.0 is the
first release that speaks AMQP 1.0 natively; on 3.13 it is a plugin whose
feature set, address syntax and settlement behaviour differ, so a driver that
accepted either would be claiming this profile's behaviour for something else.
A peer that reports **no** version satisfies the gate no more than an old one
does: the specification makes "the peer did not say" distinct from any claim, and a gate
that read an unknown version as new enough would gate nothing.

A peer whose `product` connection property names something that is not RabbitMQ
is refused **before** the version is read. That is the same rule pointed the
other way: Apache Artemis reports version 2.44, which satisfies no RabbitMQ
gate, and it also auto-creates an address from an attach — so a client pointed
at the wrong endpoint would not fail, it would create an address literally
called `/exchanges/orders/orders` and publish into it for ever. A peer that
names no product at all is accepted, because an AMQP 1.0 proxy in front of
RabbitMQ need not forward the broker's properties; it still has to satisfy the
version gate.

### Verified facts

Checked while building this profile; re-verify when a pin moves. The
**unverified** list is under "Known gotchas" and is longer than this one,
because nothing in this increment ran against a broker.

- **native AMQP 1.0 from 4.0.** RabbitMQ 4.0 is the first release with a native
  AMQP 1.0 endpoint; earlier releases need `rabbitmq_amqp1_0`, a plugin with
  different addressing and different settlement behaviour.
  _Verified against: RabbitMQ 4 release notes; `internal/rabbit/version.go`'s
  `MinBrokerAMQP10`._
- **the address form.** A publication addresses an exchange and a routing key
  together as `/exchanges/<exchange>/<routing-key>`, and a consumer addresses a
  queue as `/queues/<queue>`, because an AMQP 1.0 link carries one address and
  has no second field for a routing key. Each segment is percent-encoded.
  _Verified against: RabbitMQ AMQP 1.0 address-format (v2) documentation;
  `internal/rabbit/protocol/amqp10.go`._
- **no topology from an address.** The endpoint creates no exchange, queue or
  binding: an attach to a queue that does not exist closes the link with
  `amqp:not-found`.
  _Verified against: RabbitMQ AMQP 1.0 documentation ("queues and exchanges
  must be declared out of band"); asserted by `TestProfileShape`'s
  `AutoCreates` row._
- **quorum queues.** A quorum queue replicates to a majority and fsyncs before
  the broker answers a publication, so an `accepted` disposition from one is a
  much stronger boundary than one from a classic queue and must not be compared
  with it.
  _Verified against: RabbitMQ quorum-queue documentation; the same fact
  `docs/drivers/rabbitmq.md` records for the confirm on the other protocol._

## Topic / subscription mapping

The same topology as the AMQP 0-9-1 driver, derived by the same code
(`internal/rabbit`), so that a caller who moves between the profiles finds one
topology rather than two wearing one name. What differs is how a name becomes
an **address**.

| Portable | RabbitMQ | AMQP 1.0 address |
|---|---|---|
| topic `orders` | exchange `<prefix>orders`, routing key `orders` | sink `/exchanges/orders/orders` |
| topic `orders` + subscription `workers` | durable quorum queue `<prefix>orders.workers` | source `/queues/orders.workers` |
| a rejected or expired message | exchange `<queue>.dlx`, queue `<queue>.dlq`, fixed routing key `dlq` | (the queue's own policy; this driver publishes no copy) |
| a wildcard pattern | a binding on a topic exchange | **not expressible** — `ErrUnsupported` |

Three things about it are load-bearing.

**Every segment is percent-encoded, and that is not tidiness.** The address
format is path-shaped and a routing key is arbitrary caller-supplied text: the
topic `orders/eu` is a legal RabbitMQ name, and an unescaped `/` in it would
end a segment, so the link would attach to the exchange `orders` with the
routing key `eu` — somebody else's traffic, with the publisher none the wiser.
The escaping is `internal/rabbit/protocol`'s, shared by both arms, and
`FuzzRabbitAMQP10Address` holds it to being reversible: decoding each segment
returns the name that went in, byte for byte, which is what makes two different
names unable to reach one address.

**Nothing is declared, and nothing can be.** `Config.Declare` exists and is
**refused** with a message naming the three things that can declare topology
(`drivers/rabbitmq`, the management API, `rabbitmqctl`). The field is kept
rather than omitted so that a caller who moves from the other driver finds it
and is told why, instead of not finding it and assuming the topology appears.
`Config.Names` is how a provisioner asks for the names it has to create.

**A wildcard subscription is refused with `ErrUnsupported`,** not with an
invalid-name error. A wildcard is a binding pattern and a receiving link
addresses a queue, so the pattern is not expressible in the portable `Topic` at
all; the refusal has to be `ErrUnsupported` because that is what the specification's
negative probe for `FeatureWildcardSubscribe` reads, and a refusal carrying
`CodeInvalidArgument` would leave the claim unverified in both directions.

## Publish path & confirmation boundary

A publication is one transfer on a sending link attached to the topic's
exchange path.

| Mode | Boundary |
|---|---|
| `ConfirmNone` | the transfer is sent **pre-settled**: the frame leaves, no disposition is coming, the call costs no round trip. Local admission, which the specification says may be lossy |
| `ConfirmAccepted` | the peer's `accepted` disposition **for this transfer**. It is the AMQP 1.0 equivalent of `basic.ack` on a confirm channel, per transfer and with no mode to enable |
| `ConfirmDurable` | the same `accepted` disposition, on a durable **quorum** queue, where RabbitMQ returns it once the message has been written to a majority of the queue's replicas. A classic-queue configuration defines no durable boundary, so a publisher that asks for `ConfirmDurable` against one **fails when its sink is opened** |

Up to v1.1.6 RabbitMQ dropped a `ConfirmNone` message larger than one frame,
128 KiB by default. go-amqp marked it as settled in its last frame only, and
RabbitMQ wants the mark on the first. It detached the link over it, so some of
those publishes failed and others did not: of 50 messages of 200,000 bytes, 25
were reported as sent and none arrived (measured on 4.3.5, on a quorum and a
classic queue).

**There is no confirm mode and therefore no.** Every transfer
on an unsettled link gets its own disposition, so the per-message,
windowed and asynchronous strategies have no equivalent here: there is nothing
to select. What a caller sizes instead is the link's **credit**
(`Config.Credit`), which is also what `basic.qos` became. It is simpler and it
is not free — there is no cumulative form to amortise a batch across, which is
why this driver's conformance fidelity figure is lowered to 5,000 messages from
the 100,000.

Two publication outcomes deserve naming because a caller acts on them
differently from an ordinary failure.

- **Unroutable.** RabbitMQ **releases** a transfer that an exchange routes
  nowhere. The shared core's generic table reads `released` as the peer
  declining to act — retryable, because another node might take it — and on
  RabbitMQ that is wrong in the way that costs the most: the message is gone,
  the topology is what is wrong, and retrying throws away another copy. So this
  profile adds one rule to the table and it is the only one it adds: on
  `OpPublish`, `released` is **`CodeNotFound`, not retryable, not ambiguous**.
  That is the same answer the specification's "Mandatory + NotifyReturn = Rejected" gives on
  the other protocol, reached by a different mechanism — and it is a rule the
  core could not have written, because only the profile knows that this
  broker's `released` means unroutable rather than "try another node".
- **Ambiguous.** A transfer that has left the socket and whose disposition
  never arrived may have been accepted. The specification makes reporting that as a
  definite failure a disqualifier, so it is `CodeAmbiguous` with `Ambiguous`
  set. A peer's own `rejected` or `released` disposition stays definite, which
  is the half a driver that marked everything ambiguous would destroy.

A target address whose **exchange** does not exist is a third thing again: the
broker closes the link with `amqp:not-found`, which maps to `CodeNotFound`.

## Consume path

A source is a receiving link attached to `/queues/<topic>.<subscription>` with
a credit window. The names are `drivers/rabbitmq`'s, with the same
[naming rules](rabbitmq.md#topic-subscription-mapping), so a name those rules refuse is refused
here too. No link is attached when the source is opened: the first fetch
attaches one, so a broker that is down at that instant is a retryable fetch
failure rather than a consumer that could not be constructed.

Credit is the AMQP 1.0 answer to `basic.qos`, and it is the only window this
protocol has, because **it grants no lease of its own**. An unsettled delivery
is this receiver's for as long as the link lives. RabbitMQ still takes one back
after its consumer timeout: `consumer_timeout`, 30 minutes by default, or a
quorum queue's `consumer-timeout` policy or `x-consumer-timeout` argument. On
4.3 it also stops sending to that consumer, as described below. So the driver
reports the timeout as each delivery's lease: `DeliveryInfo.LeaseExpires` is the
delivery's `ReceivedAt` plus `Config.ConsumerTimeout`, 30 minutes when that is
zero, and no lease when it is negative, for a broker without a timeout. When several
apply, a queue's policy shorter than the global setting for example, use the
shortest: a value shorter than the broker's only gives a hold back sooner, and
a longer one lets the broker take the delivery first. RabbitMQ before 4.3
checks the timeout about once a minute (measured over AMQP 0-9-1 on 3.13.7,
4.1.8 and 4.2.9), so there it fires up to a minute late, never early. RabbitMQ
4.3 and later time out no classic queue's consumer, and this profile cannot
see the broker's version where it builds a delivery's metadata, so on those
set a negative value for a classic queue. Nothing extends the lease:
`FeatureExtendLease` is unsupported and there is no `DeadlineExtender` anywhere
in the module. `Run` reads it to give back what it holds in time (see the
delayed `Nack` row below), and `WithLeaseDeadline` ends a handler's context at
it. Up to v1.1.2 no lease was reported. `Config.Credit` (default 100) caps what
one source may hold whatever prefetch the core resolved.

The timeout runs for each of those messages while it waits for the handlers of
the ones ahead of it, so keep the number of messages held × handler time ÷
concurrency under half of the timeout, without the division if your messages have
keys, because one worker can have nearly all of them. With one worker, 100 messages
and 30 minutes that is handlers of up to 9 seconds. Past it the broker takes
messages back that the run has not come to, and their settlement fails, for as long
as the handlers stay that slow. A smaller `Prefetch` or a higher concurrency avoids that.

**A handler that runs past the consumer timeout stops its whole consumer until it
returns.** RabbitMQ 4.3 sends that consumer nothing more until every delivery it
took back is settled, while `Health` stays Ready (measured on 4.3.5). The timeout
counts from when RabbitMQ sent the message, so give a slow consumer a `Prefetch` it
can work through in that time. After a late `Ack` RabbitMQ goes on at once. After a
late `Nack` it waits for new credit as well, which the driver issues with the `Nack`.
Up to v1.1.6 the driver issued it with its next fetch only, so a handler that failed
after the timeout could leave a waiting consumer without another message.

**A program that takes a few messages and exits needs a small `Prefetch`, such as
the number it takes.** `iqmq sub --max 1` asks for one by itself. RabbitMQ
hands a consumer up to 100 messages ahead of its handler, and a consumer that
closes gives back those it has not handled. RabbitMQ 4.0 to 4.2 counts that
towards a quorum queue's delivery limit, 20 by default. A message that more than
20 such programs have given back is dropped, or dead-lettered, although no
handler has seen it. On 4.0.9 and 4.2.9, 45 consumers that each took one of 40
messages received 21 of them, and the queue dropped the other 19. With a
`Prefetch` of 5 or 1 they received all 40. RabbitMQ 4.3 does not count it.
What a stopped `Run` had fetched goes back with a `Nack`, which every version
counts on a quorum queue.

Up to v1.1.6 each such close counted twice, so 11 of the 40 arrived, and on a
classic queue of 4.3 it added one to the message's `Attempt`. A released message
came straight back on the credit the link had left, and the detach returned it
once more. The driver takes that credit back first, which adds a round trip to a
`Close` that has something to give back.

`DeliveryInfo.Attempt` is the AMQP header's `delivery-count` **plus one** — the
header counts redeliveries, so Attempt is 1 on a first delivery. That is a
**protocol field of the header section** rather than RabbitMQ's
`x-delivery-count` header extension, which means the count needs no queue
argument and no header a publisher must be careful not to overwrite. On a
**classic** queue RabbitMQ 4.3 counts redeliveries too, but 4.0 to 4.2 leave the
field at 0 (measured on 4.0.9, 4.2.9 and 4.3.5), so Attempt stays 1 there and
`mq.WithMaxAttempts` above 1 is never reached under `mq.OrderingRelaxed`. The
capability note promises no count on a classic queue.

## Ack / nack / extend mapping

Settlement is one disposition each, and the mapping is more direct than
`basic.ack`/`basic.nack`/`basic.reject`: `modified` carries `delivery-failed`
and `undeliverable-here` as separate flags, so a nack says what it means rather
than leaving it to a broker's reading of a requeue.

| action | AMQP 1.0 outcome | Notes |
|---|---|---|
| `Ack` | `accepted` | final when the frame is written under the default `receiversettle=first`; confirmed by the broker under `second`, at a round trip each |
| `Nack` (requeue) | `modified` with `delivery-failed` set | **counts the attempt**: the redelivery's `delivery-count`, and so its Attempt, is one higher. `released`, which does not count it, is the protocol's own distinction and is kept for what the driver gives back without handing it out, when a consumer closes. Up to v1.1.2 this page said a requeue was `released` and did not count the attempt; the driver did not send that |
| `Nack` (requeue, delay) | — | **`ErrUnsupported`, and settles nothing.** RabbitMQ has no AMQP 1.0 spelling for "hold this back". With iqmq v1.1.3 or later `Run` holds the delivery for the delay itself and then requeues it, for no longer than half of what is left of its lease, the consumer timeout, so the delivery goes back before the broker takes it. Measured on 4.3.5 with a 10 s timeout and a 60 s backoff or `mq.Postpone`, it came back after 5 s and the consumer went on receiving; with no lease reported the consumer received nothing more |
| `Nack` (drop) | `rejected` | AMQP 1.0 has no destroy outcome, so on a queue with a dead-letter exchange a dropped message reaches `<queue>.dlq` rather than being destroyed. The safe direction, stated rather than hidden |
| `Nack` (dead-letter) | `rejected` | needs `Config.DeadLetter`; without it the action is refused with `ErrUnsupported` and settles nothing, rather than rejecting the message into nowhere |
| `Extend` | — | there is no frame for it; `FeatureExtendLease` is unsupported. The lease each delivery reports is the broker's consumer timeout (`Config.ConsumerTimeout`), which nothing moves |
| a delivery this driver could not decode | a copy to the back of the queue, then `accepted`; with `Config.DeadLetter`, `rejected` | see below |

**A delivery the consumer cannot decode is moved to the back of its queue.**
That covers a body iqmq has no field for, such as an amqp-value holding a map
or a number from a JMS client, and, under `MetadataPortableEnvelope`, a plain
message. The driver publishes a copy to the queue's own address, waits for
the broker to accept it and then accepts the original, so nothing is destroyed
and the messages behind it keep arriving. The move runs beside the consumer's
`Receive`, not under its context, so a short poll does not leave the message
in the queue twice. With `Config.DeadLetter` the delivery is rejected instead,
and the queue's dead-letter exchange takes it. `Source.Undecodable` counts
both.

It also covers a message that go-amqp, the client library, cannot decode: a map
with a binary, a list or a map as a key, an array of lists, of chars or of
decimals, or values nested more than 64 levels deep. The copy has the part
go-amqp could not decode byte for byte, but for the annotations. Up to v1.1.6
such a message stopped the consumer, and so did one that holds a `char` or a
decimal anywhere, such as a JMS `MapMessage` with a `char` entry. go-amqp closed
the link without settling the message, RabbitMQ offered it again on the next
link, and a consumer alone on its queue got nothing from behind it. One met the
same message 2,033 times in 10 seconds on a quorum queue, whose delivery limit
did not end it, and 5,854 times on a classic one (measured on 4.3.5).

**A message whose annotations go-amqp cannot decode loses them all in the
move.** They can name more routing keys, and the copy needs them for its number
of moves, as the next paragraphs say. The consumer receives the message on its
next round, with its properties, headers and body, if go-amqp can decode those.
An AMQP 0-9-1 producer makes such a message with an `x-` header nested more than
64 levels deep. With `Config.DeadLetter` it goes to the dead-letter exchange as
it came.

The copy leaves out the `x-cc` annotation, the more routing keys the
original's producer chose: an AMQP 1.0 producer's, or the `CC` header of an
AMQP 0-9-1 one, which RabbitMQ hands this consumer as `x-cc`. RabbitMQ routes a
copy that keeps it to those keys again, on the default exchange, so one
undecodable message put about 1,600 copies a second in the queue a key names
(measured on 4.3.5, with an early build of this move that kept it).

The copy is a new queue entry, so a quorum queue's delivery limit never sees
it come round: it circulates until a dead-letter route, an operator or a
consumer that can decode it takes it, as it does through `drivers/rabbitmq`.

**A message that comes round again waits before it is moved again.** The first
move is immediate. Before the second the consumer holds the message for 100 ms,
and before each later one for twice as long, up to 5 seconds. The messages
behind it keep arriving meanwhile, under `Prefetch: 1` too: a message that waits
does not count against the prefetch, though RabbitMQ shows it as
unacknowledged. At most 256 messages of a consumer wait at a time, held whole in
its memory beside the prefetch, and any more are moved at once.

The number of moves travels with the message in the annotation
`x-iqmq-undecodable-moves`, so the pace holds across consumers and restarts.
RabbitMQ hands the annotation to an AMQP 0-9-1 consumer as a header, and back,
with its value and type unchanged (measured on 4.3.5), and no handler is given
it. `Backend.Stats().MovesRepeated` counts the deliveries that had been moved
before. A number that keeps rising is a message no consumer of the queue can
decode. Up to v1.1.6 there was no wait, and a message alone in its queue went
round it about 570 times a second on a quorum queue, with a replicated write
each time, and 3,000 times on a classic one (measured on 4.3.5).

A consumer that closes gives a waiting message back to its queue, and waits for
a move that is already on its way. RabbitMQ 4.0 to 4.2 counts such a return
towards a quorum queue's delivery limit, and 4.3 does not (measured on 4.0.9,
4.2.9 and 4.3.5). So a message that has come back 10 times, half the default
limit, is moved at once, and its copy is counted from zero. On those versions a
queue with a `delivery-limit` below 10 can still drop the message or dead-letter
it first. A client closed under a move can leave one extra copy behind.

The copy leaves out a `user-id` that is not the consumer's own user too, because
RabbitMQ refuses a transfer that names anybody but the one logged in, and names
the original producer in the `iqmq-amqp-origin-user-id` application property,
which nothing verifies (see [AMQP 1.0](amqp10.md#dead-letter-queue)). Where
go-amqp cannot decode the application properties the name is in the
`x-iqmq-amqp-origin-user-id` annotation. An early build of this move kept the
property. One message from another user was then refused as unauthorised, and the
consumer dropped it and every later message it could not decode.

**Moving it takes publish access to the queue.** A consumer whose user may
read the queue and not write to it is refused the move. That refusal is final
for the consumer: the delivery, and every later one it cannot decode, is
settled `modified{undeliverable-here}`, which RabbitMQ reads as a rejection,
so the queue's dead-letter exchange takes it or, with none, the broker drops
it. The consumer then carries on with the messages behind it, and the shared
core's `Backend.Stats().MovesAbandoned` counts each one.

A copy the broker rejects for another reason is not final, because the reason
can pass: a queue at its `max-length` with `overflow: reject-publish` rejects
the copy as `amqp:resource-limit-exceeded` until it has room. Nor is the
refusal of a copy whose properties go-amqp could not decode, because they may
name another user. The original comes back with its attempt counted,
`Undecodable` counts the round, and the move is tried again on the next round. A
move that fails for any other reason, a link that went, gives the original back
the same way.

**A delivery whose move keeps failing is given back 20 times, then dropped or
dead-lettered.** The bound is the delivery's own `delivery-count`, which
RabbitMQ 4.3 raises on classic and quorum queues alike, and 20 is a quorum
queue's default delivery limit, so the two end such a delivery at the same
count. The next failed move settles it `modified{undeliverable-here}`, so the
queue's dead-letter exchange takes it or, with none, the broker drops it, as
v1.1.4 did at once; the core's `Backend.Stats().MovesAbandoned` counts it, and
the consumer goes on
moving the others. Without the bound a classic queue at its `max-length` under
`Prefetch: 1` stalled the consumer for good: taking the delivery freed the
place a publisher filled, the copy was rejected, and the delivery came back to
the head as the only one the consumer got (about 2,700 rejected moves a
second, measured on 4.3.5). A copy the broker accepts starts at a count of 0.
On a classic queue RabbitMQ 4.0 to 4.2 counts nothing (measured on 4.0.9 and
4.2.9), so there the move is tried until it succeeds.

**A message that cannot be moved waits in its consumer.** The move needs a
session for its link, and a client with 64 sinks and sources has none left (see
[Known gotchas](#known-gotchas)). go-amqp also decodes text that is not UTF-8 and
does not encode it, so no copy of such a message can be sent. Nor can a copy of
one at the broker's size limit, 16 MiB by default, because the count of its moves
makes the copy larger. The consumer holds both kinds as it holds a message before
its next move, and the messages behind them keep arriving. Past 256 of them a
message keeps its place in the prefetch and holds the others up.

For want of a session the move is tried again every 5 seconds, and `Health` is
Degraded with `ResourceExhausted` meanwhile. The consumer gives a message back at
half of `Config.ConsumerTimeout`, before RabbitMQ 4.3 would take it and send the
consumer nothing more, and when it closes. The half counts from the end of its
time in the prefetch, so a message that lay there for over half the timeout goes
back after RabbitMQ 4.3 has taken it, and the consumer receives nothing in
between. With a `Prefetch` the consumer works through in half the timeout, that
does not happen. The consumer asks for one message more with each it gives back,
and RabbitMQ goes on sending. RabbitMQ 4.0 to 4.2 counts each return towards a
quorum queue's delivery limit, 20 by default, and drops or dead-letters the
message past it. Up to v1.1.6 a message without a copy was gone after 21 rounds at
the broker's speed. With `Config.DeadLetter` nothing is moved, and such messages
go to the dead-letter exchange with the others.

No disposition does better on RabbitMQ 4 (measured on 4.3.5, classic and
quorum queues): `modified` with `undeliverable-here` is a rejection, which
dead-letters the message or, with no dead-letter exchange, drops it, and
`released` or a plain `modified` puts it back at the head of the queue, where
this consumer gets it again at once and, under `Prefetch: 1`, nothing else.
Up to v1.1.4 the driver sent `modified{undeliverable-here}`, and this page
said the message went back to the queue.

A settlement the driver cannot perform is refused **before** the delivery's
slot moves, which is the specification's "returns `ErrUnsupported` and settles nothing": a
driver that took the slot first and then discovered it could not honour the
action would leave the delivery unsettleable for ever.

## Ordering

A queue is FIFO, so one queue's messages are delivered in the order the
exchange routed them, and `FeatureOrderedByPartition` is claimed at group
scope. Nothing above one queue is ordered, and `FeatureOrderedGlobally` is not
claimed.

**Ordering by key is not claimed on this profile, and the other one claims it
conditionally.** On AMQP 0-9-1 the routing key is a field of every
`basic.publish`, so `WithKeyAsRoutingKey` makes one key's messages reach one
queue. Here the routing key is part of the link's **address**, so it is fixed
when the link attaches and cannot vary per message. Honouring the option would
need the anonymous-terminus extension — a sender attached to a null target with
each message's `to` property naming the address — which the shared core does
not implement: a sink is bound to one address for its lifetime.
`Config.KeyAsRoutingKey` is therefore **refused** rather than accepted and
ignored.

## Delays

**None, in either direction, and neither absence is a limitation of this
module's code.**

A delayed **redelivery** has nothing to express it: a `modified` disposition
makes the message available again at once, and RabbitMQ has no annotation that
holds one back. The other profile builds one from a TTL queue that dead-letters
back or from the delayed-message plugin; the first needs
topology this profile cannot create, and the second is unverified — see below.
`NackOptions.Delay` is refused with `ErrUnsupported` before any I/O and settles
nothing.

A **scheduled publication** has nothing either. The
`rabbitmq_delayed_message_exchange` plugin reads an `x-delay` **header** on
AMQP 0-9-1, and which AMQP 1.0 section and key that becomes — a message
annotation, an application property, neither — is **not verified here**. 
forbids claiming a capability that cannot be proved, so the profile carries no
delay rule at all and `PublishOptions.Delay` and `DeliverAt` are refused before
any I/O. The alternative would be worse than a refusal: a message sent without
its delay is delivered immediately to a publisher who asked for it in an hour.

`Limits.MaxDelay` is therefore left **unknown** rather than advertised as zero,
which the specification makes a different answer.

## Dead-letter queue

`<queue>.dlx` and `<queue>.dlq`, derived from the queue's own name by
`internal/rabbit`, with a **fixed** dead-letter routing key: RabbitMQ
dead-letters a message with its original routing key unless the queue names a
replacement, so a fan-out-shaped DLX with one binding would route a message
keyed `orders.eu` nowhere at all.

The route is the **queue's own `x-dead-letter-exchange` policy** and not
something this driver publishes to. A `rejected` disposition is what reaches
it. `Config.DeadLetter` records that whoever declared the queues set the
policy, which is what makes `FeatureDeadLetter` claimable; without it the claim
is withdrawn and a dead-letter `Nack` is refused.

The profile supplies no `DeadLetterAddress` to the shared core, deliberately.
Supplying one would make the core publish a copy itself and then reject the
original — one more copy, one more window, and a second dead-letter mechanism
for a broker that already has one.

**A dead-lettered message can be dead-lettered again.** RabbitMQ annotates every
delivery with `x-exchange` and `x-routing-key`, and a message its queue
dead-lettered with `x-first-death-*` and `x-last-death-*`. The driver hands them
over as headers, so a copy that `Run` or a forwarder publishes carries them as
application properties, and the next delivery has both. The header is then the
annotation's, which is about this delivery. That holds for any application
property with one of those names: a producer's own `x-exchange` or
`x-routing-key` is replaced by RabbitMQ's on every delivery, and is not counted
in `Stats.LossyFields`, so use another name. After a second dead-lettering by
the broker the `x-first-death-*` headers are about that one. Up to v1.1.4 the delivery had each
header twice and could not be published natively, so `Run` with
`WithDeadLetter` over a dead-letter topic failed every time, and a quorum queue
dropped the message at its delivery limit.

## Headers & limits

A portable header is an **AMQP application property**, and that choice is
interoperability rather than taste. RabbitMQ converts between its two protocols
by mapping application properties to and from the AMQP 0-9-1 field table, so a
header this driver put in the **message-annotation** section would be in a
different place on the other protocol — and a message published through one
RabbitMQ driver would read back without that header through the other. The
profile's `AnnotationPrefix` is therefore **empty**, even though RabbitMQ's own
controls live under `x-` annotations: a caller who needs an annotation reaches
past the portable API.

An application-property value is typed, so a header value that is not valid
UTF-8 travels as an AMQP binary and comes back byte for byte —
`FeatureBinaryHeaders` at native level, as on the other profile, by a better
mechanism. A **repeated key** cannot travel at all, because
application-properties is a map: `MetadataPortableEnvelope` and
`MetadataAdaptive` carry one in the envelope and `MetadataNativeStrict` refuses
it.

Under `MetadataAdaptive` a message is also enveloped when its **body begins with
the envelope's own magic** (`IQMQ` and a version byte), even if the native
fields could carry everything else: the adaptive read side decides from the
body, so a native body that looks like an envelope would be claimed as one and
refused. A non-iqmq consumer therefore reads such a body wrapped.

**No limit is advertised**, and that is the rule rather than an omission:

| Limit | Advertised | Why |
|---|---|---|
| `MaxMessageBytes` | **unknown** | RabbitMQ's `max_message_size` is a server setting rather than a connection property. AMQP 1.0 carries a message-size ceiling only in a link's attach, and the shared core builds the capability table when the client opens, before any link, so it never reads one. A number here would be a guess |
| `MaxHeaderBytes` | **unknown** | see below |
| `MaxDelay`, `MaxLease` | **unknown** | there is no delay, and the lease is each delivery's own `LeaseExpires`, the consumer timeout, rather than a ceiling on an extension; advertising zero would read as "every lease expires immediately" |

The header ceiling is the one worth explaining. `MaxHeaderBytes` is the whole
header set, keys and values counted, and AMQP 1.0 sets no number for it. An AMQP
1.0 application-property key is a string with no 255-byte limit, while an AMQP
0-9-1 field-table key is a shortstr, so a key longer than 255 bytes published
through this profile **cannot be read through the other one**: RabbitMQ 4.3.5
drops that property, and keeps the others, when it hands the message to an
AMQP 0-9-1 consumer, and says nothing. So this profile does not carry such a
key natively: it is refused before any I/O with `MessageTooLarge` under
`MetadataNativeStrict`, `MetadataAdaptive` carries the message in the envelope
(whose own bound on a key is 256 bytes), and `MetadataLenientDrop` drops it and
counts the drop. That is a ceiling on one key, so it is the profile's rule
rather than an advertised limit. Up to v1.1.2 the profile advertised it as
`MaxHeaderBytes` = 255, which the shared core enforces on the whole set, so a
message with more than 255 bytes of headers, a trace context and a baggage
header for example, was refused with `MessageTooLarge`.

**`CC` and `BCC` are not carried natively either.** RabbitMQ reads them, spelt
so, on an AMQP 0-9-1 publication as more routing keys, and only as an array of
them. A header of yours under either name went out as an application property,
and RabbitMQ handed a `drivers/rabbitmq` consumer of the same queue a string
header `CC`. That consumer's delayed nack re-published it, which RabbitMQ
refused with 406: the consumer lost its channel and the nack reported
`SettlementUnknown`, on every delayed nack of the message. So this profile
treats them as the other one does: refused before any I/O with
`InvalidArgument` under `MetadataNativeStrict`, carried in the envelope under
`MetadataAdaptive` and `MetadataPortableEnvelope`, and dropped and counted
under `MetadataLenientDrop`. A delivery's own application property under either
name is left out of the message. A `cc` header is an ordinary one. Up to v1.1.4
both were carried.

**What `drivers/rabbitmq` keeps on a message for itself is treated the same
way.** A message published or parked through that driver can carry
`x-iqmq-attempt`, `x-iqmq-pub`, `x-iqmq-ttl` and `x-iqmq-due`
([RabbitMQ](rabbitmq.md#headers-limits)), which RabbitMQ hands an AMQP 1.0
consumer as message annotations. No handler here is given them, and a copy that
moves a message to the back of its queue keeps them for that driver. Up to v1.1.6
the handler had each as a header.

## Reconnect

The driver owns its dial loop, which the specification requires: go-amqp does not reconnect,
so the shared core's supervisor notices the connection's death, bumps the
connection generation **before anything else happens**, invalidates every
delivery token, and re-dials with jittered backoff (`Config.Backoff`, full
jitter by default). `Config.ReconnectAttempts` of zero means "until the client
is closed"; a positive value makes the backend go Degraded and stay there with
every operation answering `CodeUnavailable`.

There is **no topology to restore**, which is the one way a reconnection here is
simpler than on the other profile: this driver declared nothing, so a
reconnection re-attaches links and nothing else. `Config.Addrs` is a failover
set tried in order and re-tried from the first — AMQP 1.0 is one long-lived
connection, and a client that spread its links over two nodes would have half
its deliveries die with each.

## At-least-once window

From the transfer that delivered the message until the disposition the broker
acted on. A process that stops inside it — a crash, a link that detached, a
connection that died — leaves the delivery unsettled, and **detaching an AMQP
1.0 link returns everything unsettled on it to the queue**, where RabbitMQ
hands it to whichever consumer of that queue is next. So a handler may run
twice for one message and the application has to absorb the duplicate;
`DeliveryInfo.Attempt` is `delivery-count` plus one, so the second delivery
says so.

Under the default `receiversettle=first` a settlement is final when the
disposition frame is written, so an `Ack` costs no round trip and a link that
died immediately afterwards leaves the message redeliverable — at-least-once
behaving as advertised. Under `second` the peer confirms the settlement, at a
round trip each, and a failed settlement changes class with it: `first` means
the broker never got it (a lost lease, so the message is coming back), `second`
means it may have (an unknown outcome, sticky for ever).

A settlement whose link belongs to an **older connection** is refused with
`ErrLeaseLost` and never written to the wire. That is the disqualifier in
AMQP 1.0's clothing: a peer that reuses delivery ids across an attach would
otherwise apply the disposition to whatever took the delivery's place. The
guard is the shared core's; this profile adds nothing that could defeat it, and
"Driver-specific critical tests" below is what holds that.

## Config & DSN

`Config` is RabbitMQ's vocabulary; the protocol's own knobs are the shared
core's types rather than copies of them, because a translation table between
two identical enumerations is a table that can drift.
`Config.CoreConfig` and `Config.Profile` are the conversion and are this
module's real API.

| Field | What it is |
|---|---|
| `Addrs` | `amqp://host:port`, `amqps://host:port` or bare `host:port`; a failover set |
| `Username`, `Password` | SASL credentials; `Password` is a `dsn.Secret`, so no rendering can carry it |
| `Vhost` | the virtual host, which reaches RabbitMQ as the OPEN frame's `hostname` under `vhost:` |
| `HostName` | that field outright, for a deployment that needs a particular one. Refused together with `Vhost` |
| `Prefix` | prepended to every exchange and queue name; `internal/rabbit`'s, so both profiles agree |
| `ExchangeType`, `QueueType`, `DeadLetter`, `MaxPriority` | **assertions** about a topology this driver did not create. Each moves a capability claim |
| `Declare` | **refused**; see "Topic / subscription mapping" |
| `KeyAsRoutingKey` | **refused**; see "Ordering" |
| `Credit` | the link credit ceiling of one source: this protocol's `basic.qos` and its only window |
| `ConsumerTimeout` (`consumertimeout`) | the broker's consumer timeout, 30 minutes by default, reported as each delivery's lease; negative when the broker has none. It must match what the broker applies to the queue, the shortest when several do |
| `ReceiverSettle` | `first` (default) or `second`; see "At-least-once window" |
| `SenderSettle` | `mixed` (default) is the only mode under which one sink serves both `ConfirmNone` and `ConfirmAccepted` |
| `NonDurable` | publish with the AMQP `durable` flag clear. Inverted so that the zero Config publishes durable |
| `Backoff`, `Reconnect*`, `NoReconnect` | the dial loop |
| `Publisher`, `Consumer` | the AMQP 1.0 link controls — link name, properties, capabilities, source filters — which is this profile's escape hatch where the other has `ConsumeArgs` |
| `Clock`, `Hooks` | the injected clock and the callbacks |

The DSN scheme is **`rabbitmq+amqp10`**, which is neither `rabbitmq` (the AMQP
0-9-1 driver's) nor `amqp10` (the core's generic profile's). A registry in which
one scheme could open either profile would make a connection string ambiguous
about which capability table the caller gets, and the tables really differ.
Registering both RabbitMQ modules with one registry is the supported
arrangement.

    rabbitmq+amqp10://user:password@host:5672,host2:5672?vhost=acme&queuetype=quorum&deadletter=true

This profile's parameters are `vhost`, `prefix`, `exchangetype`, `queuetype`,
`deadletter`, `maxpriority` and `credit`; the shared core's — `sasl`, `tls`,
`insecureskipverify`, `insecureplainsasl`, `containerid`, `hostname`,
`sendersettle`, `receiversettle`, `idletimeout`, `maxframesize`, `maxsessions`,
`maxcredit`, `maxpending`, `nondurable`, `dialtimeout`, `operationtimeout`,
`writetimeout`, `backoff`, `reconnectbase`, `reconnectmax`, `reconnectgrowth`,
`reconnectattempts`, `noreconnect` — pass through unchanged. Anything else is a
construction error naming it, which is how a copied `declare=true` or
`confirm=windowed` is caught rather than ignored.

**A DSN has no path.** On AMQP 0-9-1 the URL's path is the virtual host;
AMQP 1.0 has no virtual-host field, so there is nothing for a path to mean and
one is refused rather than ignored.

`Config.DSN()` renders the configuration with the credential replaced by the
redaction marker and everything else intact, and the result parses back — which
is what makes it usable for the thing it exists for, a log line a person then
pastes.

## Known gotchas

**This section is the one that earns its place on this page**, because moving
between the two RabbitMQ profiles is a change of behaviour and the specification forbids
doing it silently.

### What a caller who moves from `drivers/rabbitmq` loses

1. **Native request/reply.** `amq.rabbitmq.reply-to` is an AMQP 0-9-1
   extension with no AMQP 1.0 form. A reply address still travels in the
   `reply-to` property, which is the portable emulation, not a native
   mechanism.
2. **A delayed redelivery.** It is refused with
   `ErrUnsupported` before any I/O. A delayed `Nack` settles **nothing**, so
   the message stays the broker's — it is not dropped, and it is not requeued
   without the delay either. A scheduled publication is refused the same way,
   and by `drivers/rabbitmq` too, so a caller moving between the profiles
   loses nothing there.
3. **Ordering by key.** `Config.KeyAsRoutingKey` is refused: the routing key
   lives in the link's address.
4. **A wildcard subscription.** Refused with `ErrUnsupported`: the pattern is a
   binding, and a link addresses a queue.
5. **The confirm strategy.** There is no confirm mode, so the specification's
   three strategies have no equivalent. What a caller tunes is `Config.Credit`.
6. **`mandatory` and `basic.return`.** An unroutable message is **released** by
   the broker. The outcome a caller sees is the same as the other profile's —
   `CodeNotFound`, not retryable — but the mechanism is a disposition rather
   than a returned message, so there is no returned message to inspect.
7. **Declaring topology, and `Client.Admin`.** Both are refused. The exchange,
   the quorum queue and the dead-letter route have to exist before a link
   attaches, or the attach is answered with `amqp:not-found`. RabbitMQ 4 does
   have an AMQP 1.0 management extension over a `/management` node; this
   profile does not implement it and does not claim `FeatureAdmin`.
8. **At-most-once delivery.** Not claimed: every receiving link is attached
   unsettled and every delivery is settled explicitly. (The AMQP 0-9-1 arm's
   shared protocol table claims it natively; whether that driver really offers
   a `no-ack` consume path is its own page's question.)
9. **The virtual host moves.** It is a `vhost` parameter, not the DSN's path,
   and it reaches the broker as the connection's `hostname`. A copied
   `rabbitmq://host/acme` string is refused rather than silently landing in the
   default virtual host.
10. **A header key over 255 bytes is not carried natively.** It cannot become
    an AMQP 0-9-1 field-table key, and RabbitMQ would hand an AMQP 0-9-1
    consumer of the same queue the message without it, so `MetadataNativeStrict`
    refuses it with `MessageTooLarge` (see **Headers & limits**). Up to v1.1.2 it
    was published, and lost on the other profile.
11. **More than 64 sinks and sources on one client.** RabbitMQ allows an AMQP
    1.0 connection 64 sessions (`session_max_per_connection`), where it allows
    an AMQP 0-9-1 one 2,047 channels. Each sink and source takes a session, and
    a source takes another when it first moves an undecodable message to the
    back of its queue. With none left, the next sink or source fails with
    `ResourceExhausted`, which is retryable, and works once another has closed.
    The undecodable message waits in its consumer, which tries the move again
    every 5 seconds and gives the message back at half of
    `Config.ConsumerTimeout`. `Health` is Degraded while one waits. With no
    session free nothing can be moved, and RabbitMQ 4.0 to 4.2 still counts each
    time the message is given back. Open a second client, or raise the broker's
    limit. Up to v1.1.6 one too many closed the connection for all of them, and
    could leave the client hanging for good.

The specification marks this profile itself **(verify)** and marks `x-delivery-count →
Attempt (quorum queues)` **(verify)**. Nothing in this increment ran against a
RabbitMQ broker — every test runs against a scripted AMQP 1.0 peer — so the
honest split is:

Every unverified item above is either **Unsupported** in the capability table
or a **Conditional** claim whose condition is stated. None of them is a
capability this driver advertises.

### Smaller ones

- **Stream queues are not addressed.** RabbitMQ 4 exposes streams over AMQP
  1.0, and their semantics — offsets, filters, a consumer that reads a log
  rather than competing for messages — are not this profile's. `Config.QueueType`
  has quorum and classic only.
- **SASL `none` is in the enumeration and RabbitMQ does not want it.** It is
  the shared core's value for a peer that offers no SASL layer, which is what
  this module's own scripted test peer is.
- **`Config.MaxPriority` forces a classic queue.** RabbitMQ refuses
  `x-max-priority` on a quorum queue, so a prioritised subscription gives up
  the quorum queue's durable confirmation boundary and its attempt count. The
  conformance harness makes that trade explicitly for the priority scenario.
- **What a message without a priority counts as depends on the queue.** A classic
  queue with `x-max-priority` takes it for a 0, the lowest. go-amqp leaves the
  field out at 4, so `mq.Priority(4)` is a 0 there as well. A quorum queue takes
  it for a 4: RabbitMQ 4.3 goes strictly by the number, and 4.0 to 4.2 only prefer
  what is above 4 (measured on 4.0.9, 4.2.9 and 4.3.5). Up to v1.1.6 the driver
  sent 0, so on a 4.3 quorum queue every message of a producer that names no
  priority came before its own.
- **The conformance suite needs the topology created first.** This profile
  declares nothing, so a run against an empty broker fails at the first attach.
  `ConformanceHarnessWithProvisioner` takes the step that creates each
  scenario's Need; `ConformanceHarness` is that with no provisioner, for an
  endpoint an operator has already prepared.

## Maturity & tier

See the pinned client version and the module tests when evaluating this driver.

## Driver-specific critical tests

All of them run against the scripted peer and none needs a container.

# amqp10 (shared AMQP 1.0 core)

<!-- Fixed sections per the driver documentation. Every section must be present. -->

**Maturity:** Experimental · **Tier:** 2 · **Module:** `github.com/iqhive/iqmq/drivers/amqp10`

The split is the point. AMQP 1.0 is a wire protocol with a settlement model,
and almost everything in this page is the protocol's rather than a broker's:
links, sessions, credit, dispositions, the message model, the error conditions
and the reconnection. What is *not* the protocol's — what an address means, how
a durable subscription is named, where a delay goes, which field counts
attempts, what is dead-lettered and how, and which broker versions work at all
— is a [`Profile`](#config-dsn), which is a struct of function fields a broker
module fills in. The core refuses to guess at any of it: every optional field's
zero value means "this broker cannot express that", and the answer a caller
gets is `ErrUnsupported` before any I/O rather than a guess that reaches the
wire.

## Client & version policy

| Client | Pinned version | What it gives |
|---|---|---|
| github.com/iqhive/go-amqp | see `drivers/amqp10/go.mod` | connection, session, sender and receiver links, dispositions, manual credit |

The client is iqhive's fork of github.com/Azure/go-amqp, under its own module
path. Its v1.9.0 is upstream's main at 99c560a, without Azure/go-amqp#397, plus
four fixes.

- Upstream's v1.7.0, the latest release, stores a decoded map key in a Go map
  without checking that Go can hash it, so a message whose annotations, footer
  or body map has a list, a binary, or a described type holding one as a key
  panicked in the client's receiver goroutine, which no caller can recover, and
  one such message from any producer the broker relays ended the consumer's
  process. The fork refuses such a key as a decoding error. The fix is offered
  upstream (Azure/go-amqp#390).
- Upstream closes the link over a message it cannot decode, without settling
  it. The broker offers the message again on the next link, so the consumer
  never gets past it. With `ReceiverOptions.DeliverUndecodable`, which this
  driver sets, the fork hands the message over with the error and keeps the
  sections it could not decode as they came. The driver settles it as
  [`Profile.Undecodable`](#ack-nack-extend-mapping) says. The fork also
  decodes a `char` and the three decimals, which upstream does not.
- Upstream closes the connection, with every link on it, when a client begins
  more sessions than the peer allows, and can hang for good over it. The fork
  refuses that session alone, and what needed it fails with
  `ResourceExhausted`.
- Upstream marks a pre-settled message of several frames as settled in the last
  one only. RabbitMQ
  [drops a message sent that way](rabbitmq-amqp10.md#publish-path-confirmation-boundary).
  The fork marks every frame.

The driver moves back to upstream once a release carries them all.

Azure/go-amqp#397 has the client abort a message whose publish gave up part-way
when the next one is sent. ActiveMQ Classic 6.2.0 answers nothing that comes on
the link after that and does not close it either, so the publisher stops for
good. This driver [replaces the link](#publish-path-confirmation-boundary)
instead.

Upstream's main also brings changes v1.7.0 did not have. A received frame
larger than the connection's `Config.MaxFrameSize` (64 KiB by default) is a
connection error; a conforming peer never sends one, and a large message still
arrives split across frames of that size. A value nested more than 64 levels
deep (lists, maps, arrays, described types) is a decoding error, where it used
to be decoded however deep it went. A publish whose context ends as its
connection is lost returns, where up to v1.1.6 it could hang for good (7 times
in about 5,100 lost connections, with 64 publishers). A `Config.MaxFrameSize` of
512, the smallest the protocol allows, is used and not replaced by the default.
And a receiver's own message size limit is kept when the peer advertises none,
which changes nothing here, since the driver sets none.

The native baseline for AMQP 1.0 lives with the profile that has a broker to
measure against; this module measures the protocol mapping, which is variant
the subject.

### Verified facts

- **credit is the flow control, and the driver issues it.** go-amqp issues
  credit itself unless `ReceiverOptions.Credit` is `-1`, and this core always
  sets `-1`. The reason is the sticky unknown: a delivery whose settlement
  outcome is unknown never becomes settled, and under automatic credit the
  library re-issues credit when *it* considers a delivery settled — which for an
  unknown outcome is never. The window would shrink by one for every ambiguous
  settlement, permanently, and nothing could report it. With manual credit the
  drift is a counter a deployment reads (`Source.CreditStats`).
  _Verified against: go-amqp `ReceiverOptions.Credit`; `drivers/amqp10/credit.go`; the specification._
- **a session is the flow-control scope, so each link gets one.** The incoming
  and outgoing windows belong to the session and every link on it shares them,
  so a sink and a source on one session would make a stalled consumer throttle
  an unrelated publisher. A session costs one BEGIN frame and one channel
  number. The peer says how many of those a connection may have: 65,536 on
  Artemis 2.44.0, 32,768 on Classic 6.2.0 and 64 on RabbitMQ 4.3.5.
  _Verified against: AMQP 1.0 §2.5.6; `drivers/amqp10/links.go`; the `channel-max` of each pinned broker; the specification._
- **`released` does not count a delivery attempt and `modified{delivery-failed}`
  does.** This is the difference between a driver whose `MaxAttempts` policy
  works and one whose attempt count never rises. Nack means "I tried and
  failed", so it is `modified`; a delivery the *driver* gives back — a closing
  source's unhanded-out deliveries — is `released`.
  _Verified against: AMQP 1.0 §3.4.4–3.4.5; conformance `nack/immediate-redelivery` against RabbitMQ 4.3.5; the specification._
- **a message with no body section is legal and several brokers refuse it.** So
  a nil body is an explicit `amqp-value` of null rather than an omitted section,
  and an empty non-nil body is one `data` section of zero bytes. That is how
  the nil-versus-empty distinction survives the protocol.
  _Verified against: AMQP 1.0 §3.2; `drivers/amqp10/mapping.go`; the specification._
- **`group-id` is a string, and a key is bytes.** The specification makes
  `Message.Key` bytes and AMQP 1.0's group identity a string, so a key that is
  not valid UTF-8 travels as a binary application property instead. A textual
  key stays in `group-id`, where a broker that orders a message group can see
  it.
  _Verified against: AMQP 1.0 §3.2.4; `TestABinaryKeyTravelsAsABinaryProperty`; the specification._
- **go-amqp exposes no range disposition.** A disposition frame *can* cover a
  range of delivery ids and the library offers only the per-message wrappers, so
  `FeatureBatchSettle` is unsupported rather than a loop wearing a name that
  promises a saving.
  _Verified against: go-amqp `Receiver.AcceptMessage` and friends; `drivers/amqp10/capabilities.go`._

## Topic / subscription mapping

There is none in this module, and that is deliberate. An AMQP 1.0 address is
opaque to the protocol: `/exchanges/orders/orders` and `topic://orders` and
`queue:orders` are all legal and mean whatever the broker says. So
`Profile.SinkAddress` and `Profile.SourceAddress` are functions a broker module
supplies, and the core calls them with the topic and the subscription and
attaches to what comes back.

A profile that returns an error refuses the topology, and the core turns the
refusal into `ErrUnsupported` before any frame — which is how a wildcard topic,
a partition count a broker has no lanes for, and a retained topic on a broker
with no log are all answered without a socket.

`Profile.AutoCreates` says whether attaching to an address the broker does not
have creates it. It is a fact about the broker and not a choice: RabbitMQ 4's
AMQP 1.0 endpoint creates nothing and answers `amqp:not-found`, and Artemis
creates an address by default. The rule about creating production topology
behind a caller's back therefore falls to whoever runs the broker, and the
profile's job is to *say which it is* so the capability table is honest.

## Publish path & confirmation boundary

One sending link per sink, on a session of its own. A publication is one
transfer; the boundary is the **disposition**.

| `ConfirmationMode` | Boundary | Mechanism |
|---|---|---|
| `ConfirmNone` | the socket write | a pre-settled transfer: the sender settles as it sends and the peer answers nothing |
| `ConfirmAccepted` | the peer's `accepted` disposition | an unsettled transfer, awaited |
| `ConfirmDurable` | `accepted` **plus** the profile's own statement that acceptance means durable | `Profile.Durable`; refused at construction by a profile that does not claim one |

`ConfirmDurable` is the one a profile has to earn. AMQP 1.0's `accepted` says
the peer took responsibility and says nothing about disks, so the core refuses
a durable-confirmation publisher unless the profile states the boundary —
which is the rule that a driver either states the boundary or fails at
construction, applied to a protocol that cannot state it itself.

`PublishAsync` is bounded by `Config.MaxPending` and the message is borrowed
until the callback runs. A synchronous publication's body is not
copied; an asynchronous one's is, because the library holds the message until
its disposition.

**A message without `mq.Priority` has AMQP's default priority of 4.** On a
broker that goes by priority it stands in line with those of other producers
that name none, behind `mq.Priority(5)` and higher and before `mq.Priority(3)`
and lower. Up to v1.1.6 it went out with 0, the lowest: such a producer's
messages all came before it, and so did `mq.Priority(1)` to `(3)`. go-amqp
leaves the field out at 4, and RabbitMQ
[reads that as 0](rabbitmq-amqp10.md#smaller-ones) on one type of queue.

**A publish whose context ends part-way costs its link, not the connection.**
go-amqp sends a message larger than the peer's max-frame-size (128 KiB on
RabbitMQ 4, Artemis and Classic) in several frames, and stops between two of
them when the context ends. Anything sent on the link after that is a protocol
error, so the sink detaches the link, and the next publish attaches another.
Before the detach it waits for the answers to the publications already on the
link, for `Config.OperationTimeout` at most. Without that wait they would be
ambiguous, and the broker could store a later message first. A publish that
comes meanwhile waits as well, up to its own deadline, or for
`Config.OperationTimeout` when it has none. The dead-letter copy and
`UndecodableToBack` replace their links the same way.

A message of one frame goes out whole or not at all, and a publish that timed out
waiting for the peer's credit has sent nothing. Neither costs the link.

Up to v1.1.6 the link was kept. The next publish on it then closed the
connection on Artemis and Classic, for every consumer and publisher that shared
it, and failed with `InvalidArgument`, which says not to retry, on RabbitMQ. A
publish whose deadline passed while a frame was in the socket closed the
connection by itself on all three, because go-amqp makes the deadline the
socket's, and a settlement could do the same. The driver now allows a frame of
either 2 seconds more.

**An attach goes on when the call that started it gives up.** The next call
finds the link. The attach ends after `Config.OperationTimeout`, or at the
deadline of the call that started it when that is later. That holds for a
source's link too. Up to v1.1.6 the attach ended with the call, and Artemis
closed the connection over the session left half begun ("unexpected remote
channel number 65535"): 24 publishers with deadlines under 2 ms cost one client
51 connections in eight seconds.

## Consume path

One receiving link per source, on a session of its own, attached by the **first
Fetch** and not by the open.

The lateness is deliberate and is the same decision `drivers/rabbitmq` makes for
`basic.consume`: an attach tells the peer it may send, and everything it sends
is unsettled and counts against the prefetch whether or not anybody has asked
for a delivery. The generation bump and the token invalidation after a
reconnection are *eager*, because those are the correctness half — a settlement
must be refused from the instant the connection died — and the attach is lazy
because it cannot be done well eagerly: a supervisor re-attaching thirty links
has no good answer to "the fourth attach was refused".

The observable consequence is one failed fetch per reconnection, which is what a
caller of an at-least-once driver already handles. The observable consequence
for a *test* is that `Quiesce` has to warm the links first, which is what
`WarmForTest` is for.

Credit is issued manually, exactly the prefetch, and `Source.CreditStats`
reports the window: the prefetch, the credit the peer holds, the deliveries held
unsettled, and how many of those have an outcome nobody knows. The last number
is the one to watch: it never falls while the link lives, and a source whose
whole prefetch is unknown has to be reopened. A link that goes takes its unknown
deliveries back to the node with it, so the window starts again at zero.

A source that closes releases what it holds and has not settled, then detaches.
RabbitMQ would send a released message straight back on the credit the link has
left, and count its second return as well, so there the source takes that credit
back first and waits for the answer: a round trip, for a second at most.

## Ack / nack / extend mapping

| iqmq | AMQP 1.0 disposition |
|---|---|
| `Ack` | `accepted` |
| `Nack(requeue)` | `modified{delivery-failed=true}` |
| `Nack(requeue, delay)` | `modified` with the profile's delay annotation; `delivery-failed` is the profile's choice |
| `Nack(deadletter)` | the profile's dead-letter route, or `rejected` with a condition |
| `Nack(drop)` | `rejected` with `amqp:not-allowed` |
| `ExtendLease` | **unsupported**: a delivery is this receiver's for as long as the link lives, so there is no deadline to extend |

A message that go-amqp cannot decode, or that the mapper cannot represent, never
reaches a caller, and `Profile.Undecodable` says what happens to it.
`Source.Undecodable` counts them all. The default answers it with `modified`,
the attempt counted and the link marked as one not to redeliver to, rather than
released or rejected: releasing it would have the broker hand it straight back
for ever, and rejecting it would destroy or dead-letter a message whose only
fault is a value this client cannot read. That is what Artemis does with it. A
broker can read the same outcome differently, and RabbitMQ 4 reads
`undeliverable-here` as a rejection, so a profile can choose instead:

- `UndecodableToBack` publishes a copy to the back of the source's own address
  and accepts the original once the broker has accepted the copy. The move runs
  on a goroutine the source owns, under the backend's lifetime and
  `Config.OperationTimeout` rather than the fetch's context, and the source's
  `Close` waits for it, for twice that time at most: once for the copy and once
  for the original. A move the broker refuses as unauthorised, on the link or
  the transfer, is final for that source: the delivery, and every later one it
  cannot decode, is settled as the default settles it, and
  `Stats.MovesAbandoned` counts them. A copy the broker rejects for another
  reason, such as a full queue, is not final. It and every other failure give
  the original back `modified{delivery-failed}`, so
  the broker offers it again and the move is tried again, until the broker has
  given that delivery back 20 times by the profile's attempt count: the next
  failed move settles it as the default does, `Stats.MovesAbandoned` counts
  it, and the source goes on moving the others.

  A message no consumer can decode comes round again, so each move after the
  first waits: for 100 ms, then twice as long each time, up to 5 seconds. The
  count travels in the message annotation `x-iqmq-undecodable-moves`, which no
  handler is given and no header may use. A delivery that waits has no slot in
  the credit window, so a source with a prefetch of 1 goes on receiving what is
  behind it. At most 256 of a source's deliveries wait at a time, each held
  whole in memory, and any more are moved at once. So is one the broker has
  taken back 10 times: the source's `Close` releases a delivery that waits, and
  RabbitMQ 4.0 to 4.2 counts a release towards a queue's delivery limit.
  `Stats.MovesRepeated` counts the deliveries that had been moved before. Up to
  v1.1.6 there was no wait, and such a message went round an otherwise empty
  queue at the broker's speed.

  A delivery that cannot be moved waits as well, and its move does not count as a
  failed one. Some find no session left on the connection. The source tries their
  move again every 5 seconds, and `Health` is Degraded with `ResourceExhausted`
  meanwhile, so a readiness probe that asks for `HealthReady` fails until a sink
  or source has closed. Others have no copy that can be sent: go-amqp decodes
  text that is not UTF-8 and does not encode it, and a message at the broker's
  size limit has no room for the count of its moves. Both kinds wait beside the
  credit window, among the 256. Any more keep their slots in it, and hold up what
  is behind them. At half of `Profile.DeliveryLease`, and when the source closes,
  they go back to the broker `released`, their attempt not counted. Past its lease
  a broker takes a delivery itself, and RabbitMQ 4.3 then sends the consumer
  nothing more until it is settled and new credit follows. The half counts from the
  fetch, so a delivery that lay in the prefetch for long can go back that late. The
  source issues one credit with each it gives back while it is open, and holds no
  more than its prefetch and what waited.

  A copy has the sections go-amqp could not decode byte for byte, behind the
  ones it could. Message annotations it could not decode are left out, because
  the count goes there and because a broker can act on them again. The next
  consumer receives the message without them if go-amqp can decode the rest. A
  copy of a message whose header it could not decode is durable.
- `UndecodableRejected` rejects it, for a broker whose dead-letter policy
  routes a rejection.

Whatever the rule, the disposition is the driver's own. It goes out on a
goroutine the source owns, under the backend's lifetime and
`Config.OperationTimeout`, and so does the `released` a source sends for a
delivery its credit window or its token table has no room for. The fetch does
not wait for it and returns at its own deadline; the delivery's slot in the
credit window is freed once the disposition has gone, and the source's `Close`
waits for it before it detaches the link. Up to v1.1.4 the default and
`UndecodableRejected` settled under the fetch's context: go-amqp drops a frame
whose context has ended, so a fetch whose deadline passed at that moment sent
nothing, and the broker kept the delivery acquired by the live link until the
link detached.

`NackOptions.Reason` is transported on a rejection only, in the condition's
description (and, on the core's own dead-letter route, in the copy's
`AnnotationDeadLetterReason`), because a dead-lettered message with no reason
in it is a message somebody has to guess about. Both are AMQP strings, so a
reason that is not valid UTF-8 has each invalid byte sequence replaced with
U+FFFD first. Up to v1.1.4 it went to go-amqp as it was, which fails to encode
the disposition inside the connection's writer: the connection closed, with
every delivery and link on it.

The condition's description carries at most 1,024 bytes of the reason, cut at a
character boundary and ending in `...`. A disposition is a single frame, and one
larger than the peer's max-frame-size (128 KiB by default on RabbitMQ 4 and
Artemis) closed the connection the same way up to v1.1.4. The dead-letter copy's
annotation carries the whole reason, because a message spans as many frames as
it needs.

## Ordering

A link delivers in order. Beyond that the protocol promises nothing, and this
core claims nothing: `FeatureOrderedByPartition` is the link's own order and
`FeatureOrderedGlobally` is not claimed at all.

`FeatureOrderedByKey` is a **profile's** claim, and it rests on the message
GROUP: `Message.Key` is the `group-id` property, which is what Artemis orders as
`JMSXGroupID`. A profile whose broker does not order groups must not claim it,
and a key that is not valid UTF-8 is not a group at all (it travels as a
property), so the claim's note has to say that the ordering is for a textual
key. An enveloped message (every one under `MetadataPortableEnvelope`, and
those `MetadataAdaptive` envelopes) still carries its textual key in
`group-id`, because the broker groups by that property and cannot read the
envelope.

## Delays

The protocol has none. A delayed publication and a delayed redelivery are both
**annotations a broker reads**, and the key differs per broker — Artemis reads
`x-opt-delivery-delay`, ActiveMQ Classic reads `AMQ_SCHEDULED_DELAY`, and no
verified spelling exists for RabbitMQ 4.

So `Profile.Delay` and `Profile.NackDelay` are the seam, and their **zero value
refuses**: a core that guessed a key would publish a message the broker
delivers immediately, which is the worst kind of unsupported — the publication
succeeds and the delay does not happen. A profile that names no rule gets
`ErrUnsupported` before any I/O, and the capability table says so. So does a
delayed `Nack` longer than `NackDelayRule.Max`, which settles nothing and tells
a runner to hold the delivery for the delay itself instead; it used to be
`CodeInvalidArgument`, which a runner retried and then abandoned.

A rule reads either a relative delay or an absolute delivery time
(`DelayRule.Absolute`), and a caller may name either. The core restates the
one the rule does not read against `Config.Clock`: a `DeliverAt` reaches a
relative rule as the delay left until it, and a `Delay` reaches an absolute
rule as the instant it ends. A `DeliverAt` that has already passed is due now,
so a relative rule writes no delay for it at all; an absolute rule writes the
instant as given. Naming both on one publication is refused with
`CodeInvalidArgument` before any I/O.

## Dead-letter queue

`Run` with `WithDeadLetter` publishes its copy through an ordinary publisher, as
the consumer's user. On a broker that refuses another user's `user-id`
(`Profile.ChecksUserID`, which RabbitMQ's profile sets), a copy whose `user-id`
is not the consumer's own user names that user in the
`iqmq-amqp-origin-user-id` header instead of the property. The driver knows its
own user under SASL PLAIN, as `Config.Username`, which has to be the name the
broker knows the user by. Under another mechanism, or on a connection you opened
yourself, no copy keeps the property, because a property the broker refuses
would cost the message. The same goes for a user with RabbitMQ's `impersonator`
tag, who may send any `user-id`. An `iqmq-amqp-origin-user-id` that is already
there stays as it is. A copy `UndecodableToBack` makes of a message whose
application properties go-amqp cannot decode has the name in the message
annotation `x-iqmq-amqp-origin-user-id` instead.

Treat `iqmq-amqp-origin-user-id` as a hint. Any producer can set it and nothing
verifies it, unlike a `user-id` RabbitMQ has accepted.

Up to v1.1.4 RabbitMQ refused a copy with another user's `user-id` every time,
and a quorum queue then dropped the message at its delivery limit, so it was in
neither queue. A copy whose message-id or correlation-id is not UTF-8 met the
same end. A consumer with an envelope `Metadata` mode that has to put such a
copy in the envelope still refuses it, because the envelope has only a string
for an ID.

The driver's own dead-letter route has two shapes, and a profile picks one.

- **`Profile.DeadLetterAddress` is nil.** The broker's own policy routes a
  `rejected` delivery, which is what a queue argument or an address setting
  does. Nothing is published and nothing can fail.
- **`Profile.DeadLetterAddress` is set.** The core publishes a copy to that
  address and only then settles the original — publish, await the disposition,
  *then* reject — so a crash between them duplicates rather than loses, and a
  failed or ambiguous publish settles nothing. The copy waits for its
  disposition whatever `Config.SenderSettle` says: under `settled` the
  dead-letter link attaches `mixed`, because a pre-settled link has no
  disposition to wait for. The copy carries the original's sections except its
  delivery annotations and the profile's de-duplication and delay keys
  (`Profile.Dedup`, `Profile.Delay`). The broker acts on those two again when
  the copy is published: a kept de-duplication key made a second
  subscription's copy of the same publication a duplicate at the dead-letter
  address, and a kept delay held the copy back a second time. It drops the
  names `Profile.BrokerHeader` reserves as well, which the decode already
  leaves out of what a caller sees: a broker hands a foreign producer's
  control back as it was published, and a copy that kept a
  `JMSXDeliveryCount` or an `AMQ_SCHEDULED_REPEAT` was delivered at the
  dead-letter address as a later attempt, or delivered there again and again.
  Its header is a
  fresh one that keeps the original's `durable`, `priority` and `ttl`, so its
  `delivery-count` starts at zero and its first delivery from the dead-letter
  address is attempt 1. A broker hands a header on as it was published until a
  delivery of it fails, so a copy that kept the original's count arrived
  already counted as redelivered, and a consumer there with `WithMaxAttempts`
  at or below that count treated every copy as exhausted on arrival. The
  attempt the original failed on is in `AnnotationDeadLetterAttempt`. A
  profile that reads the count from a broker annotation (`Profile.Attempt`
  with `AttemptFromAnnotation`) gets the same treatment: the copy drops that
  annotation or property, and `AnnotationDeadLetterAttempt` is read from it
  rather than from the header. A copy dead-lettered again carries only its
  own `AnnotationDeadLetterAttempt` and `AnnotationDeadLetterReason`: each is
  absent when that dead-lettering had no count or no reason, rather than the
  first copy's carried over.

The first shape is the better one wherever the broker has a policy, because the
second costs one more copy and one more ambiguity window.

## Headers & limits

`Message.Headers` become **application properties**, typed: a value that is
valid UTF-8 travels as an AMQP string and one that is not travels as binary and
comes back byte for byte. A value of another type, which only another client
sends, arrives as text: a number, a decimal or a `char` as it is written, a
timestamp in RFC 3339. A duplicate key cannot exist, because
application-properties is a map — `MetadataPortableEnvelope` and
`MetadataAdaptive` carry a repeated key in the envelope instead.

A header **key** that is not valid UTF-8 has nowhere to go in any mode, because
an AMQP property name is a string and so is an envelope's header key. Every
mode refuses it before any I/O with `CodeInvalidArgument`. Under
`MetadataAdaptive` and `MetadataPortableEnvelope` it used to be refused with
`CodeCorruptMessage`, the code for data received that cannot be read.

The same goes for the text fields. The message ID, the correlation ID, the
content type and encoding, the reply-to, the causation ID and a
de-duplication key are AMQP strings (the content type and encoding are
symbols, which are narrower), and they are strings in the envelope too. One
that is not valid UTF-8 is refused in every mode before any I/O with
`CodeInvalidArgument`, and `Representable` refuses it as well. It used to
reach go-amqp, which refuses to marshal it, and Publish failed with
`CodeUnknown` (`CodeCorruptMessage` under `MetadataPortableEnvelope`). A
delivery whose message-id or correlation-id is an AMQP binary is handed over
as those bytes, so publishing it again is refused when they are not UTF-8. A
dead-letter copy `Run` publishes natively is the exception: its message-id and
correlation-id go back to the AMQP binary they were.
The reserved headers that stand for a string property (`iqmq-amqp-to`,
`iqmq-amqp-subject`, `iqmq-amqp-reply-to-group-id` and `iqmq-causation-id`)
follow the rule natively: `MetadataNativeStrict` and `MetadataLenientDrop`
refuse such a value with `CodeInvalidArgument`, and `MetadataAdaptive` and
`MetadataPortableEnvelope` carry it in the envelope, which holds a header's
value as bytes.

Under `MetadataAdaptive` a message is also enveloped when its **body begins with
the envelope's own magic** (`IQMQ` and a version byte), even if the native
fields could carry everything else: the adaptive read side decides from the
body, so a native body that looks like an envelope would be claimed as one and
refused. A non-iqmq consumer therefore reads such a body wrapped.

The AMQP properties iqmq has no field for are reachable under the reserved
`iqmq-` prefix: `iqmq-amqp-to`, `-amqp-subject`, `-amqp-user-id`,
`-amqp-absolute-expiry-time`, `-amqp-group-sequence`, `-amqp-reply-to-group-id`
and `-amqp-first-acquirer`, plus `iqmq-causation-id` and `iqmq-key`, which
the protocol has no home for, and `iqmq-amqp-origin-user-id`, the original
producer's `user-id` on a copy another user published (see **Dead-letter
queue**). Every other name under the prefix is refused in
every metadata mode: a header the mapping does not consume would be published as
an application property whose name claims to be iqmq's.

`Profile.AnnotationPrefix` decides whether a header may become a **message
annotation** instead. It is empty for RabbitMQ, because that broker converts
between its two protocols through application properties and an annotated header
would be in a different place on the other profile.

`Profile.MaxHeaderKeyBytes` bounds a header key the broker carries natively,
and zero, the default, bounds none. AMQP 1.0 has no such bound and a broker
may: one that converts application properties to another protocol's field
table may not be able to keep a long key. A longer key is refused before any
I/O with `MessageTooLarge` under `MetadataNativeStrict`, makes
`MetadataAdaptive` carry the message in the envelope (whose own bound on a key
is 256 bytes), and is dropped and counted under `MetadataLenientDrop`.

`Profile.BrokerHeader` names the application properties and annotations the
broker itself reads or writes, and nil, the default, names none. A caller's
header under one would be acted on rather than carried, so it is refused before
any I/O with `InvalidArgument` under `MetadataNativeStrict`, makes
`MetadataAdaptive` carry the message in the envelope, and is dropped and
counted under `MetadataLenientDrop`. A delivery's own entry under one is left
out of the headers it decodes to, in every mode, so a consumer that forwards
what it received does not publish the broker's controls again, and the core's
own dead-letter copy leaves it out too (see **Dead-letter queue**). The profile's
own delay and de-duplication rules still write their keys, and a name under
the reserved `iqmq-` prefix is the driver's and is never asked about.

Limits: `Limits.MaxMessageBytes` would be the peer's `max-message-size`, but
AMQP 1.0 carries that only in a link's attach, and the capability table is
built when the client opens, before any link, so the core never reads it and
it stays unknown. `Limits.MaxDelay` is the profile's delay ceiling when it has
one. `Profile.Limits` may add what only the broker knows. Everything a profile
does not know stays *unknown* rather than zero, which is the rule.

## Reconnect

The core owns the dial loop (`driverkit.Reconnector`), with `Config.Backoff`
defaulting to **full jitter** and not to the specification's `Auto` — whose current
winner is `none`, i.e. no delay at all, which the specification forbids outright.
Since `ReconnectConfig.Policy`'s own zero value is
jittered too, so this default agrees with the helper's rather than working
around it.

1. the connection generation is bumped and every source's token table is
   invalidated, so a settlement for a delivery handed out before now is refused
   with `ErrLeaseLost` from that instant;
2. every sink's outstanding publication is resolved **ambiguous**, because the
   peer may have taken it;
3. the dial loop runs with its backoff;
4. links re-attach lazily, on the next operation.

`Config.NoReconnect` leaves supervision to a caller who brought their own
connection. A borrowed connection is never closed by the driver
(`driverkit.Ownership`). Ownership is per connection: once the one you lent
dies, the connection the driver dials in its place is the driver's own, and
`Close` closes it. Up to v1.1.4 `Close` left that one open under
`driverkit.ClientBorrowed`, with its goroutines and the broker's side of it.

## At-least-once window

A delivery is unsettled until the receiver disposes of it, and the window is the
**link's lifetime** rather than a lease: there is no deadline, so
`DeliveryInfo.LeaseExpires` is the zero time and `FeatureExtendLease` is
unsupported. A broker may still take a delivery back after a deadline of its
own, as RabbitMQ does after its consumer timeout. A profile states it as
`Profile.DeliveryLease`, zero (none) by default, and every delivery then reports
its `ReceivedAt` plus that as `LeaseExpires`, which `Run` reads to give back a
delivery it holds before the broker takes it. Nothing extends it, so
`FeatureExtendLease` stays unsupported.

What that buys is a handler that may take as long as it likes. What it costs is
that a link which dies takes every unsettled delivery back to the broker, so the
redelivery count after a reconnection is the prefetch.

A settlement is often the first call to hear that the peer detached the link,
because a Fetch whose window is full waits for a settlement and never reaches
the link. A disposition that fails because its link went is a lost lease under
`ReceiverSettleFirst` and an unknown outcome under `ReceiverSettleSecond`,
whatever condition the peer detached with: `amqp:resource-deleted`,
`amqp:not-found` and `amqp:unauthorized-access` say why the link went, not
what became of the disposition, and `Condition` still reads them from the
error. The source drops the link there and then, so every other delivery from
it is refused with `ErrLeaseLost` and the waiting Fetch attaches a new link.
A Fetch already part way through on the dead link hands out nothing more from
it, since what the link had buffered went back to the node with it, and the new
link gets the whole prefetch.

A settlement whose context ends is an unknown outcome under
`ReceiverSettleSecond`, because the disposition may have left and only its
confirmation was missed. Under `ReceiverSettleFirst` it is a definite failure:
go-amqp returns the context's error there only when its connection writer found
the context ended before it wrote the frame, so the delivery is still unsettled
on a live link and a retry settles it.

`Profile.Attempt` says
where the count comes from — `delivery-count` plus one, by default — and a
profile whose broker does not maintain it must say so in the claim's note, or
the specification's `MaxAttempts` is compared against a number that never moves.

## Config & DSN

`Config` is the transport and the protocol: addresses, SASL, TLS, the settle
modes, the idle timeout, the reconnect bounds, the pending bound and the link
options. `Profile` is the broker. `Open(ctx, profile, cfg)` needs both.

The DSN scheme is `amqp10` for the generic profile a broker module
registers its own — `rabbitmq+amqp10`, `activemq` — with
`Register(registry, scheme, profile)`, which is one line rather than a second
copy of the DSN table. One scheme opening two profiles would make a DSN
ambiguous about which capability table the caller gets, decided by registration
order.

```
amqp10://user:password@host:5672,host2:5672?sasl=plain&tls=true&sendersettle=mixed
```

`Config.DSN()` renders a configuration back, with the credentials redacted and
the host percent-escaped. The escaping is not decoration: a rendering that its
own parser refuses makes the function useless for the one thing it exists for,
which the DSN fuzzer proved in fourteen seconds.

## Known gotchas

## Maturity & tier

See the pinned client version and the module tests when evaluating this driver.

## Driver-specific critical tests

In this module (`TestCritical*`, run by `make ci` against the scripted peer):

- **`TestCriticalStaleDispositionAfterDetach`** and
  **`TestCriticalStaleDeliveryGenerationIsRefused`** — the disqualifier,
  from both sides: a disposition for a delivery taken before a detach must never
  settle whatever holds that delivery id afterwards, and a settlement carrying a
  token from before a reconnection is refused with `ErrLeaseLost` rather than
  applied. They discriminate as well as assert — an ack for a delivery that was
  never handed out is *not* reported as a lost lease — so neither check is
  vacuously true.
- **`TestCriticalAmbiguousPublishWhenDispositionNeverArrives`** and
  **`TestCriticalDefinitePublishFailureIsNotAmbiguous`** — the two halves of
  the ambiguity rule. A transfer whose disposition never comes is ambiguous, because the peer
  may have taken it; a transfer the peer REFUSED is definite, because it
  answered. Reporting either as the other is what the specification names a settlement
  disqualifier. A `rejected` disposition is an answer whatever condition it
  carries, `amqp:internal-error` included.
- **`TestCriticalDetachWithAConditionLeavesEveryWaitingPublicationAmbiguous`**
  — a link the peer detaches with a condition (a size or permission refusal)
  while transfers wait on it. The condition says why the link went and not
  which transfer it was about, so every waiting publication is ambiguous, and
  its code still names the condition.
- **`TestCriticalCloseWhileSendInFlight`** — the close against a publication
  in the socket: every outstanding transfer resolves exactly once, and the
  message a caller owned is released exactly once.
- **`TestCriticalCreditExhaustionDoesNotDeadlockFetch`** — the failure mode
  manual credit invites: a source whose every slot holds an unknown settlement
  can issue no credit, and it must say so (`ResourceExhausted`) rather than park
  a Fetch for ever.
- **`TestCriticalCloseUnblocksAParkedFetch`** — the specification's "Close unblocks a
  parked operation", with `ErrClosed` and not the link error the close caused.

The [RabbitMQ profile](rabbitmq-amqp10.md) adds three of its own. Each test
here was watched failing under a one-line mutation before it passed; the
campaign's log is in the increment's own record.

# activemq (STOMP 1.2, Artemis and Classic)

<!-- Fixed sections per the driver documentation. Every section must be present. -->

**Maturity:** Experimental · **Tier:** 3 · **Driver:** `github.com/iqhive/iqmq/drivers/activemq/stomp`

**A STOMP `NACK` frame does not return a message on either broker.** That is
this driver's headline behaviour, nothing in either product's documentation says
so, and the obvious mapping — the specification's `Nack` onto the protocol's `NACK` frame —
**silently destroys messages while reporting a requeue**. Measured against the
pinned images:

- On **Apache ActiveMQ Artemis** a `NACK` is treated exactly as an `ACK`. One
  `NACK` and one `ACK` took `getMessagesAcknowledged` from **0 to 2**, the queue
  **emptied**, the dead-letter queue **did not grow**, and a fresh subscription
  **saw nothing**. A transacted `ACK` followed by `ABORT` is acknowledged
  **anyway** — while a transacted `SEND` that is aborted **is** correctly
  discarded, so go-stomp's transactions do reach the broker and it is Artemis's
  transacted *acknowledgement* that does not roll back.
- On **ActiveMQ Classic** a `NACK` is a `POISON_ACK`: the message is not
  returned to the queue, it goes to the broker's dead-letter strategy. It cannot
  be transacted at all — *"Poison ack cannot be transacted"*, which arrives as an
  `ERROR` frame and **closes the connection**.

So this driver's requeue is a **subscription reset**: unsubscribe, re-subscribe,
and the broker redelivers every unacknowledged delivery marked `redelivered` —
the protocol's own recovery mechanism, measured working on both brokers. **Its
cost is stated rather than hidden: nacking one delivery returns them ALL, and
every other delivery the caller was holding then reports `ErrLeaseLost` when it
is settled.** A caller who nacks often with a deep prefetch wants
[the AMQP 1.0 driver](activemq.md).

This page is the Apache ActiveMQ driver over **STOMP 1.2**, for both products:
Apache ActiveMQ **Artemis** and Apache ActiveMQ **Classic**. The same two
brokers over AMQP 1.0 are a separate module with a page of its own,
[activemq.md](activemq.md) — that one is built on
[the shared AMQP 1.0 core](amqp10.md) — and the pair is variant family ** **
("ActiveMQ protocol"). The specification makes the protocol choice **explicit**: the
AMQP 1.0 arm is the default and this one is kept for ActiveMQ Classic, where a
STOMP selector is the only server-side filter either protocol offers.

The two modules share no code above `internal/activemq` and there is nothing to
share: STOMP is a text framing protocol with one flat set of headers and AMQP
1.0 is a binary one with three sections and typed values. What they *do* share is
the **decision** about which iqmq field goes where, which is exactly what
`internal/activemq/protocol` holds — and why the specification is a family rather than
two unrelated drivers.

## Client & version policy

| Client | Pinned version | Confirmation boundary |
|---|---|---|
| `github.com/go-stomp/stomp/v3` | **v3.2.1** | the `RECEIPT` frame answering a `SEND` frame's `receipt` header |

There is no native baseline for this client: `benchmarks/native-baselines/`
measures `github.com/iqhive/go-amqp` against the harness's `artemis` image, and a
number taken from it is not comparable with this arm's, because the
confirmation boundary is reached by a different mechanism. The specification's own
benchmark measures what *is* honestly comparable without a broker — the cost of
the property mapping each protocol's message model demands, which is on the hot
path of every publication and every delivery.

The images the evidence is taken against are
**`apache/activemq-artemis:2.44.0-alpine`** and
**`apache/activemq-classic:6.2.0`**.

**The version floors are per product**, and `Open` refuses a broker older than
the floor with `mq.ErrUnsupported` naming both versions:

| | Artemis | Classic |
|---|---|---|
| floor this driver enforces | **2.7** | **5.6** |
| why | a shared durable subscription is addressed by fully qualified queue name (`address::queue`), and 2.7.0 is the release whose acceptors — the STOMP one included — accept one | 5.6.0 added **STOMP 1.2**, and with it the `client-individual` acknowledgement mode and the `ack` header's message identifier that asks this driver to use |
| what the broker calls itself | the `CONNECTED` frame's `server` header: `ActiveMQ-Artemis/2.44.0` | the same header: `ActiveMQ/6.2.0` |

Unlike over AMQP 1.0, **both** products identify themselves over STOMP, so the
product check has something to read on either. The order of the two tests is
load-bearing: Classic's `server` header is a **prefix** of nothing and Artemis's
is `ActiveMQ-Artemis/…`, so a Classic test written as a prefix match on
`ActiveMQ` would match Artemis as well.

The driver connects with `accept-version: 1.2` explicitly. That matters more than
it looks: a `1.2` `ACK` frame names the delivery by its own `id` header while a
`1.0` one names it by `subscription` plus `message-id`, and in 1.0 the library's
`Nack` is refused outright.

### Verified facts

Every row below was established against one of the two pinned images, not read
from documentation. Re-verify when a pin moves.

- **`NACK` returns nothing.** The numbers are at the top of this page: on
  Artemis a `NACK` is an acknowledgement, and on Classic it is a `POISON_ACK`
  that dead-letters and cannot be transacted.
  _Verified against: both pinned images;
  `internal/activemq/protocol/stomp.go`'s `FeatureNack` row._
- **a subscription reset does return everything.** An unacknowledged
  `client-individual` delivery is redelivered when its **subscription** goes
  away, with `redelivered: true` on it. Measured on both brokers, and it is
  what this driver's requeue is.
  _Verified against: both pinned images; `drivers/activemq/stomp/source.go`'s
  `reset`._
- **there is no attempt count, and the boolean is not reliable either.** A
  STOMP delivery carries no `delivery-count`, no `JMSXDeliveryCount` and no
  `_AMQ_DELIVERY_COUNT` on **either** broker. The whole of what it says about
  its history is the boolean `redelivered` header — and measured on Artemis,
  the redelivery a **requeue** produces arrives with `redelivered: false`;
  only one after a reconnection arrives with `true`.
  _Verified against: both pinned images; `protocol.Attempt`;
  `drivers/activemq/stomp/source.go`'s `deliveryFor`._
- **a selector filters on Classic and is ignored on Artemis.** A
  `colour = 'red'` selector on the `SUBSCRIBE` frame kept a blue message out of
  the subscription on Classic; on Artemis, with the subscription named by a fully
  qualified queue name, the blue message **was delivered**.
  _Verified against: both pinned images;
  `internal/activemq/protocol/stomp.go`'s `FeatureServerFilter` row._
- **`AMQ_SCHEDULED_DELAY` works on both.** In whole milliseconds: measured at
  **2.5 s** on Artemis, which echoes it on delivery as `_AMQ_SCHED_DELIVERY` (an
  absolute epoch time), and at **2.6 s** on Classic, which echoes it as
  `scheduledJobId`. Classic's scheduler is **off** unless the broker is
  configured with `schedulerSupport="true"`.
  _Verified against: both pinned images._
- **a `receipt` works on a `SEND` frame and on a `SUBSCRIBE` frame, on both.**
  The driver asks for one on a `SEND` and not on a `SUBSCRIBE`
  ([why](#a-subscription-is-not-confirmed-by-the-broker)). go-stomp v3.1.5
  panicked on the second kind; v3.2.1, the pinned version, does not.
  _Verified against: both pinned images, through go-stomp v3.2.1._
- **`JMSXGroupID` is accepted by both brokers, and only one echoes it.** Artemis
  echoes the group on delivery as `_AMQ_GROUP_ID`; Classic echoes nothing at
  all, so a consumer there cannot confirm which group a delivery belonged to.
  _Verified against: both pinned images; `protocol.EchoedGroup`, which reads
  both spellings and promises neither._
- **an `ERROR` frame is fatal to the connection.** Artemis **closes the socket**
  after the `ERROR` frame it refuses a `SEND` with. Classic keeps it open after
  refusing a `SEND` it could read, and closes it after its codec's refusal, but
  go-stomp closes the connection itself on any `ERROR` frame, so on both brokers
  one refused frame costs every other publisher and consumer on that connection.
  _Verified against: both pinned images, raw frames; go-stomp v3.2.0's
  `processLoop`; `drivers/activemq/stomp/errors.go`._
- **an `ERROR` frame names the refused `SEND` by its receipt, if it has one.**
  Both brokers copy a refused `SEND`'s `receipt` into the `ERROR` frame's
  `receipt-id`: Classic for an authorisation refusal and a converter one
  (`Invalid transaction id`), Artemis for an authorisation refusal (`AMQ229032`)
  and a malformed `SEND` (`AMQ339031`). The refusal of a `SEND` that asked for no
  receipt carries none. The one receipted frame refused without a `receipt-id` is
  a frame Classic's codec cannot read, such as `The maximum frame size was
  exceeded` for a frame over the connector's `wireFormat.maxFrameSize`. The codec
  has read the frame's headers by then, the `receipt` among them, but the error
  it hands the converter keeps none of them, so there is no receipt to copy.
  Both brokers also send a receipt-less `ERROR` about the connection itself
  (Artemis's connection TTL, Classic's broker stopping), and Classic refuses a
  receipt-less `SEND` from an asynchronous dispatch that a later `RECEIPT` can
  overtake.
  _Verified against: both pinned images, raw frames for every case but the
  connection-level ones, which are from the sources: activemq-stomp 6.2.0's
  `ProtocolConverter.handleException` and `StompWireFormat`, activemq-broker
  6.2.0's `TransportConnection.service` and `serviceException`, and
  artemis-stomp-protocol 2.44.0's `VersionedStompFrameHandler.handleFrame` and
  `StompConnection.fail`; `drivers/activemq/stomp/sink.go`'s `answers`._
- **a refused login is a sentence with no code, on both brokers.** Classic
  answers a `CONNECT` whose credentials it refuses with
  `User name [iqmq] or password is invalid.` and Artemis with
  `Security Error occurred: User name [artemis] or password is invalid`. Both
  say `[null]` for a `CONNECT` with no login, and both then close the socket. Artemis's `AMQ229031` goes to its own
  log and never reaches a STOMP client. The driver matches the sentence, so
  `Open` reports `CodeUnauthorized` from the first attempt; before it did, both
  refusals were `CodeUnknown` and `Open` retried them until its context ended.
  _Verified against: both pinned images, raw frames and `OpenBackend` with a
  wrong passcode; artemis-stomp-protocol 2.44.0's
  `getFailedAuthenticationResponse`, activemq-broker 6.2.0's
  `SimpleAuthenticationBroker` and `JaasAuthenticationBroker`;
  `drivers/activemq/stomp/errors.go`._
- **Artemis refuses a `SUBSCRIBE` to a destination that does not exist**, with
  auto-creation disabled, as `AMQ339001 Destination does not exist <name>` in an
  `ERROR` frame — and then closes the connection.
  _Verified against: `apache/activemq-artemis:2.44.0-alpine` with
  auto-creation off._
- **a Classic delivery carries eleven protocol or broker headers of its own**,
  which the mapping reads through its own named fields and filters out of the
  caller's headers: carrying them through would put `subscription: 1` and
  `ack: 1082,1088` in a message.
  _Verified against: `apache/activemq-classic:6.2.0`;
  `protocol.ReservedFrameHeader`._

## Topic / subscription mapping

`Config.Broker` is **required and has no default**, for the reason
[the AMQP 1.0 page](activemq.md) gives and for one more of this protocol's own:
on Classic a destination's own **shape** is the only thing that says whether a
name is a queue or a topic, so a wrong guess publishes into a queue every
consumer is subscribed to and none of them receives anything from — with no
error anywhere.

| | Artemis | Classic |
|---|---|---|
| topic → `SEND` to | `<prefix><topic>` — the address name, **bare** | `/topic/VirtualTopic.<prefix><topic>` |
| subscription → `SUBSCRIBE` to | `<address>::<address>.<subscription>` — a fully qualified queue name | `/queue/Consumer.<subscription>.VirtualTopic.<prefix><topic>` |
| extra `SUBSCRIBE` headers | `subscription-type: MULTICAST`, `consumer-window-size: <bytes>` | `activemq.prefetchSize: <count>` |
| who creates the destination | `drivers/activemq`'s `Admin` over AMQP 1.0, or the broker's console | the `SUBSCRIBE` itself |

**On Artemis a STOMP destination is the address name itself.** A `SEND` names a
bare address and a `SUBSCRIBE` names an `address::queue` fully qualified queue
name; there is no `/topic/` or `/queue/` decoration, and a name set derived for
AMQP 1.0 — which carries `topic://` or `queue://` — is **refused** outright
rather than sent. On Classic the decoration is the `/topic/` and `/queue/`
**path** form, and getting it wrong there does not fail: it publishes to a
**queue** called `VirtualTopic.orders`, which every consumer queue is subscribed
to and none of them receives anything from. Refusing the other protocol's form is
the only place that defect can be caught before it becomes a topology.

**`subscription-type: MULTICAST` is required on Artemis and was measured.**
Without it a `SUBSCRIBE` to a fully qualified queue name is read as an **ANYCAST**
consumer, which is a different routing type on the same address.

**`Config.Prefix` goes INSIDE the `VirtualTopic.` prefix on Classic**
(`VirtualTopic.<prefix><topic>`), and the ordering was settled by the broker
rather than by reasoning: Classic's default virtual-destination interceptor
matches `VirtualTopic.>`, so a destination called `iqmq.VirtualTopic.orders` is
**not a virtual topic at all** — every publication to it is accepted and no
consumer queue receives anything, silently.
[activemq.md](activemq.md) carries the three-line experiment that settled it.

The name rules are `internal/activemq`'s and are shared with the other arm: 255
bytes, no `::`, no `/`, no `,`, no `:`, no whitespace, no control characters, no
wildcard (`#`, `*`, `>`) in a topic or a subscription, and no `.` in a
subscription. Two of them matter more over this protocol than over the other: a
**`:`** separates a STOMP header's name from its value, and a **control
character** terminates a frame or a header — so a name carrying either is a
malformed frame the broker answers with an `ERROR` that closes the connection,
taking every other publication in flight with it.

### Reading a JMS queue by name

The mapping above names its own queues, so it cannot reach a queue that some
other application created and named. Set `Config.Addressing` to
`stomp.AddressQueue` (or `addressing=queue` in the DSN) and the topic becomes
the queue's name, for publishing and for consuming:

| | Artemis | Classic |
|---|---|---|
| `SEND` and `SUBSCRIBE` destination | `<prefix><topic>` | `/queue/<prefix><topic>` |
| routing headers | `destination-type: ANYCAST` on a `SEND` and `subscription-type: ANYCAST` on a `SUBSCRIBE`, so that an address carrying both routing types resolves to its ANYCAST queue | none: the `/queue/` path says it |

`ConsumerConfig` still requires a subscription, and the driver ignores it.
Every consumer of the queue competes for its messages, so `FeatureFanOut` is
withdrawn from the capability table. `Prefix` goes in front of the queue's
name, so leave it empty to read a queue that another application named. Over
this protocol nothing creates the queue on Artemis: `drivers/activemq`'s
`Admin` in the same mode creates it as an ANYCAST address and queue.
`Config.Selector` is still refused on Artemis, because nobody has measured
whether Artemis honours a selector on a bare ANYCAST subscription.

### A queue name on Artemis belongs to the whole broker

Topic `orders` with subscription `billing` and a JMS queue called
`orders.billing` derive the same queue name on two addresses. The JMS queue
can be this driver's own `AddressQueue` topic of that name or any other
application's, and an Artemis queue name is unique across the broker, so only
one of the two can exist. Measured against the pinned image, Artemis attaches a
STOMP subscription by the queue's name alone: a `SUBSCRIBE` to
`orders::orders.billing` receives the JMS queue's messages, and so do the same
FQQN with either `subscription-type`, the address with a
`durable-subscription-name`, and a selector (Artemis drops one on a
multicast-only address). The reverse holds too: an `AddressQueue` consumer of
`orders.billing` receives the fan-out subscription's queue when that is the
one that exists. The source used to hand those messages to your handler and
acknowledge them, so they were gone from the application they were sent to.
The AMQP 1.0 arm is refused at the attach, by a check Artemis's STOMP protocol
does not make, and STOMP has no frame that asks which address a queue is bound
to.

What a STOMP delivery does say is where its message was published: Artemis puts
the message's address in the `MESSAGE` frame's `destination` header. A source
now checks it on every delivery. The first one from another address is not
handed out or acknowledged, the fetch returns a non-retryable `Conflict` that
names both addresses, and the source gives the subscription back with an
`UNSUBSCRIBE` and never subscribes again. Measured, the other application's
consumer then receives the message with `redelivered: false`. A `destination`
with text in front of the address (a publisher that came through an acceptor
with a multicast prefix, such as `jms.topic.orders` on the image's port 5445)
or with `::queue` after it (a publication to the FQQN) counts as the
subscription's own, unless it ends with the subscription's queue name: that is
what a JMS queue of the same name carries, and with no `Prefix` a subscription
named like its topic (`orders`/`orders`, queue `orders.orders`) puts that name
at the end of its own address.

Two limits remain. The attach itself still succeeds, unless you set
`Config.VerifyQueueAddress` (below), so a subscription over an empty queue of
another address sits there receiving nothing, including your own topic's
publications, until that queue's first message arrives. And a queue of
your subscription's name bound to an address that ends with your topic's
address but is not the queue's name (a queue `orders.billing` on `eu.orders`)
passes the check. `drivers/activemq`'s `Admin` refuses both collisions when it
creates the topology: `EnsureSubscription` and `EnsureTopic` under
`AddressQueue` now return `Conflict` when the queue name is taken on another
address, where they used to report success. A `Prefix` of your own keeps your
queue names out of other applications' way.

`Config.VerifyQueueAddress` closes the first limit for an account that is
allowed to ask. Before the first `SUBSCRIBE` on each connection a source dials,
the source asks Artemis's management address which address its queue is bound
to (`getAddress` on `queue.<name>`), over a short connection of its own. A queue
bound to another address fails `OpenSource`, or the fetch that re-dialled, with
the same non-retryable `Conflict` before anything is subscribed, and the source
never subscribes again. A queue the broker does not have yet is left to the
`SUBSCRIBE`, which reports it or creates it as the broker is configured to. A
requeue that keeps its connection does not ask again. The exchange took about
7 ms against a local broker.

It is off by default because the account needs the `manage` permission on
`activemq.management`, which most consumer accounts do not have. Measured on
the pinned image, an account without it has the request refused with
`AMQ339011 Error sending message`, a sentence that names no cause, and the
source fails to open with a non-retryable `CodeForbidden`. STOMP has no
temporary queue, so the answer comes back on a queue the source makes for it,
`activemq.management.iqmq.<random>`, on an address of the same name; the
account needs `consume` there too. Classic has no address model, and
`Validate` refuses the flag there.

The broker does not tidy that reply queue up. Measured on the pinned image, its
address is never reaped and survives a restart, and a queue that never had a
consumer is never reaped either; a queue that had one goes about a minute after
it leaves. So the driver destroys every reply queue, queue and address. A
question that ends normally does it and waits for the broker's receipt for it.
A question cut short by its context or by `ReceiptTimeout` after it made the
queue, or whose destroy gets no receipt, cannot, so the client remembers the
name, up to 16, and destroys it at the start of its next question to the same
node, or at `Close` when the client's own connection is up and reaches that
node. Neither waits for room in the connection's write queue: what does not fit
waits for the next question, and at `Close` is left behind, so that a broker
that has stopped reading costs `Close` its one `DISCONNECT` and no more.

What can still be left behind: the reply queues of a process that exits without
`Close`, or dies, before its next question; ones on a node the client's
connection does not reach at `Close`, including every node of a client opened
over a connection you gave it; ones `Close` had no room to send; and the oldest
when more than 16 questions in a row are cut short. They are named
`activemq.management.iqmq.*`, and deleting one is safe once its process has
gone.

A fetch that re-dials asks the question inside the fetch, within the fetch's
context, the way it re-dials. Closing the source does not cut the question
short: the fetch returns at `ReceiptTimeout` or at its own deadline, whichever
comes first. When `Close` can destroy the reply queues it remembers (the client
dialled its own connection and that connection is up), it first waits for a
question still running, so a question cut short beside `Close` has its reply
queue destroyed with the others. The open or fetch that asked a question on a
client that has closed reports `ErrClosed`. `Close` used to return first, and
that reply queue was left behind with nothing left to destroy it. The wait is
the question's own, so `Close` can take up to `ReceiptTimeout` longer while a
question waits for a broker that does not answer it.

## Publish path & confirmation boundary

**A STOMP `SEND` frame has no answer of its own.** What the protocol offers
instead is the `receipt` header: a client that sets one is answered with a
`RECEIPT` frame once the broker has processed the frame, and a client that does
not is answered with nothing at all. So the boundaries are exactly those two
cases:

| Mode | Boundary |
|---|---|
| `ConfirmNone` | no receipt: the frame is queued and the call returns. A full write queue makes it wait for room, until its context ends or the broker is found to have stopped reading (below). Local admission, which the specification says may be lossy |
| `ConfirmAccepted` | a `RECEIPT` frame: the broker has the message |
| `ConfirmDurable` | a `RECEIPT` frame for a `persistent: true` publication, which both brokers write to their store before they answer. **Conditional**: the durable half is the destination's own configuration, which the driver cannot read over STOMP |

**`Config.Receipts` is ON by default, and that is the opposite of a performance
default on purpose.** Without receipts a STOMP publication is fire-and-forget and
the specification's `ConfirmAccepted` — which is what a caller gets by *not* choosing — cannot
be honoured at all. A client configured `NoReceipts` therefore has its sink
**refused at open** for any mode but `ConfirmNone`, rather than publishing and
reporting a success the wire never promised, and its capability table says the
same thing up front: `FeaturePublisherConfirm` and `FeatureDurableConfirm` are
withdrawn along with `FeatureReceipts`, because both boundaries are the receipt. Both refusals happen at `OpenSink`
and not at the first publication, because validates before it starts work and
because a STOMP broker answers a frame it refuses with an `ERROR` frame and then
closes the connection.

**A receipt that never arrives is AMBIGUOUS and nothing else.** The frame left
the socket, so the broker may have the message, and a publisher told "failed"
republishes it — after which the broker holds two and nothing anywhere reports a
duplicate. The error table carries that (`CodeSettlementUnknown`, retryable,
ambiguous) rather than the call site, because go-stomp's errors are neither a
`net.Error` nor an EOF and the generic network classifier cannot see them.
`Backend.ambiguous` counts them, so a deployment can read the window as a
number.

**The caller's context ends the wait.** go-stomp's `Conn.Send` takes no
context, so a publication that waits for its receipt runs on a goroutine of its
own and returns when the caller's context ends: `CodeDeadlineExceeded` or
`CodeCanceled`, and **ambiguous**, because the frame may have left. The send
finishes in the background and does the same bookkeeping, so a receipt that
never comes is still counted in `Backend.ambiguous`, and a body the caller owns
is copied for it, so the caller may reuse its message once `Publish` returns. A
publication used to wait out the queue and then the receipt, each bounded by
`Config.ReceiptTimeout`, whatever its deadline, and report
`CodeSettlementUnknown`. The dead-letter copy publishes through the same sink
and ends with the settlement's context the same way.

The goroutine starts only once go-stomp's write queue has room for the frame:
the publication first waits for room the way a receipt-less one does (below),
holding nothing, and a context that ends during that wait is **definite**,
because no frame left. Started at once, on a broker that had stopped reading,
each goroutine parked in go-stomp waiting for a slot while it held the lock
`Disconnect` takes, one after another: measured, 1270 of them after 4 s of 32
publishers, with `Backend.Close` queued behind every one, on the order of 1270
receipt timeouts. Now the goroutines are the frames that found room, and
`Backend.Close` waits for its own `DISCONNECT` only. Measured with 16
publishers for a second against a 2 s receipt timeout: 160 publications left
160 goroutines in go-stomp before and 25 to 28 after, and `Backend.Close` took
2.0 s, where before it had not returned after 6 s.

**A receipt-less publication waits for room in the write queue, and ends with
its context.** go-stomp puts every frame on a write queue of 20 frames, and a
`ConfirmNone` publication returns as soon as its frame is on it. On a
connection whose broker had stopped reading, the library waited for a slot for
`Config.ReceiptTimeout` (its `MsgSendTimeout`) whatever the caller's deadline,
holding the lock its `Disconnect` takes: measured against a 5 s receipt
timeout, a publication with a 100 ms deadline returned after 5.0 s, and against
a 3 s one a `Backend.Close` that met such a publication took 5.8 s. The driver
now waits for room itself, holding no lock, and hands the frame to go-stomp
only while fewer than 16 frames are queued; the other four slots are left to
the frames go-stomp is handed without that look. The wait wakes on the
socket's own writes, so a burst on a broker that is reading costs it the time
the writer takes to catch up, and it ends in one of three ways, each with
nothing queued and so definite:

- the caller's context ends, and the publication returns that context's
  error;
- the wait reaches `Config.ReceiptTimeout`, the bound go-stomp's own wait had,
  so a context with no deadline cannot wait for ever: `CodeBackpressure`,
  retryable. Its message says only that the queue stayed full, because a
  queue can stay full with the broker reading: go-stomp's process loop can be
  held up delivering a `MESSAGE`;
- the socket has already taken no bytes for `Config.ReceiptTimeout`, a broker
  that has stopped reading: `CodeBackpressure`, retryable, and at once, so a
  publication that arrives after that does not wait out a receipt timeout of
  its own.

A slow link is not a stopped broker, and the stall threshold is the whole
receipt timeout for that reason. A socket write returns only once the whole
frame is in the kernel's buffer, so the driver hands the socket a frame 16 KiB
at a time and counts the stall from the last piece the socket took. Even so,
the kernel reports a slow reader's progress coarsely: Linux calls a socket
writable only once its send buffer's free space is at least half of what is
still queued, which from a full buffer is a third of it drained, and grows
that buffer to 4 MiB for a peer that reads slowly. So a broker reading at
100 KB/s can leave a write blocked for about 13 s while it reads every byte
(13.4 s measured).
Measured: a stall threshold of a quarter of the receipt timeout refused a
working publisher, timing whole writes (behind a link of about 100 KB/s, 344
of 373 one-megabyte publications at the default receipt timeout, where
go-stomp refused none) and in pieces alike (a broker reading 512 KiB a second
with an 8 s receipt timeout, refused after 2.0 s in five runs of five). The
whole receipt timeout is what go-stomp's own wait for a slot allowed, so a
link the driver calls stopped is one whose frames were already timing out.

Refusing at the queue's depth was tried first and is wrong: measured against
both pinned images, the conformance suite's consumer ran up to 70 `ACK` frames
ahead of go-stomp's writer on a broker that was working, and four scenarios
failed on refused acknowledgements. The capacity stays at go-stomp's default
of 20 because each queued frame holds its body, and a `ConfirmNone`
publication's body waits there after the caller has been told it was sent.

A frame the driver hands over can still wait inside go-stomp in one case. An
`UNSUBSCRIBE` and a `DISCONNECT` return only with their answer and a
`SUBSCRIBE` is the source's own, so none of them waits for room this way, and
a publication is handed over a moment before go-stomp queues it, so the next
look can be one frame stale. More than four such frames between the
driver's last look and the frame it lets through would fill the queue. On the
driver's own connections that cannot happen: a source sends its own frames
only when no settlement can get past its staleness check, and on the client's
connection the only other frame is `Close`'s `DISCONNECT`. On a connection
passed to `OpenWithClient` the caller's own frames count as well. That
connection is held to go-stomp's default capacity, the same 20, because the
library does not say what a connection was built with, and its socket is not
the driver's to watch: a publication on it looks for room after 1 ms, then at
intervals that double to 50 ms, ends with its context or the outer bound, and
is never refused as stalled.

Each look also asks go-stomp whether it has closed that connection, with a
`Send` whose only option refuses the frame, so nothing is queued. Once it has,
the publication hands its frame over and meets the closed connection, and the
client reacts as it does to any lost connection: a borrowed one goes Degraded
and an owned one with `Config.Addrs` dials again. A connection that dies with
frames still queued keeps them in go-stomp's queue for good, so the queue reads
full and, before this check, nothing noticed the death: every publication
waited `ReceiptTimeout` and got a retryable `CodeBackpressure`, Health stayed
Ready and an owned client never dialled again. The question is not asked while
the queue is full at its capacity of 20, which only frames you write yourself
can cause: a frame of yours waits inside go-stomp then, holding the lock the
question needs for up to the connection's `MsgSendTimeout`. So a connection
that dies while your own frames fill its queue to 20 is not noticed this way.
The driver cannot see the capacity you built the connection with. Build it with
a `ConnOpt.WriteChannelCapacity` of 16 to 19 and the queue is full below 20, so
the question can wait behind a frame of yours, and a publication waits with it
for up to `MsgSendTimeout` whatever its own deadline says (measured: 2.9 s of a
3 s `MsgSendTimeout`, for a publication with a 100 ms deadline), or for good
with a `MsgSendTimeout` of zero. Keep the default capacity, or a larger one.

`Backend.Close` no longer waits behind a publication, receipt-less or
receipted, but it still waits for its own `DISCONNECT`: on a broker that reads
nothing, that is one receipt timeout before the connection is dropped. On a
connection passed to `OpenWithClient`, frames the caller writes itself can
still hold it up.

**An `ERROR` frame is a refusal only of the publication it names.** go-stomp
hands an `ERROR` frame to every receipt it is waiting on, whatever frame the
broker refused, so the driver reads the frame's `receipt-id`. When the id is the
publication's own receipt the error is a definite refusal with the broker's
sentence. Any other `ERROR` frame, carrying another frame's id or none, ends the
publication as `CodeUnavailable`, retryable and **ambiguous**: the connection is
gone and nothing answered the publication. The broker's sentence stays reachable
with `errors.As` as an `*ErrorFrameError`. Reading it the old way was wrong in
both directions, measured on both pinned images: a refused `ConfirmNone`
publication followed by a `ConfirmAccepted` one reported the second as a
definite failure naming the first one's destination, while Classic had stored
the message and Artemis had never read it. The one exception is Classic's codec
refusal, which carries no `receipt-id` for any frame. It is the publication's
when every other frame on a connection the driver dialled has been answered, and
ambiguous while a receipt-less `SEND`, a timed-out receipt or a concurrent
publication is outstanding, or on a connection passed to `OpenWithClient`.
A refusal the publication can claim takes its code from the sentence. An
authorisation refusal is `CodeForbidden` on both brokers (Artemis's `AMQ229032`,
Classic's `User reader is not authorized to write to: queue://denied`), and
Classic's codec refusing a frame over one of its size limits, such as
`The maximum frame size was exceeded`, is `CodeMessageTooLarge`. Artemis's
`AMQ339011 Error sending message` stays `CodeUnknown`, because Artemis sends it
for unrelated reasons and names none. Measured on the pinned image, the answer is
the same for an account that may not send to an address that exists, for a full
address whose policy is `FAIL`, and for headers too large to store, so the error
lists all three.

**The `RECEIPT` frame carries the receipt id and nothing else** — no broker
message identifier, no offset, no timestamp. So the receipt this driver fills is
the *fact* of acceptance and the time it was reached, and `MessageID` is left
**empty** rather than filled with the identifier the publisher itself sent:
reporting a caller's own value back as the broker's would be inventing evidence.
The identifier is the driver's own (`iqmq-<n>`) rather than the library's, so it
is visible to a test and to a log line — a receipt nobody can name is a round
trip nobody can debug.

**A batch is a loop.** One `SEND` frame carries one message and the library has
no batched write, so `PublishBatch` is a loop over `Publish`:
`FeatureBatchPublish` is **EmulatedVolatile**, and a failure part-way through
leaves what it had already sent published. The error is an index-aligned
`*mq.BatchError` (so `errors.Is(err, mq.ErrPartial)` holds): `nil` for each
message that got through, the failure itself for the message that met it, and a
**definite** not-sent error for every message after it, because a caller told
nothing happened would republish the ones that did get through, and a caller
told the unsent ones "may be in the broker" would never send them.
`PartialBatchError` is no longer returned.

## Consume path

**STOMP pushes, so the broker's window is the backpressure.** A receiving link in
AMQP 1.0 has credit and this does not: a `SUBSCRIBE` frame tells the broker to
start sending and the broker sends. What stops it is the broker's own
flow-control window, which counts what the subscription has not acknowledged.
Classic stops at `activemq.prefetchSize` messages (the prefetch) and Artemis at
`consumer-window-size` bytes of `MESSAGE` frames (`Config.ConsumerWindow`), and an
`ACK` reopens the window by one delivery. A fetch reads from a bounded buffer
whose count and byte budget come from the prefetch.

**A full buffer does not stop the connection.** go-stomp runs each connection on
one loop, and that loop both hands a `MESSAGE` to the subscription and writes the
client's heart-beats. The driver reads the subscription with a goroutine that
never waits on your code and queues what it reads behind the buffer, so the loop
keeps writing heart-beats, receipts and acknowledgements however long you leave
the buffer unfetched. That queue is bounded by the broker's window, in the
broker's own unit: a source holds at most what the broker sends it before an
acknowledgement, the prefetch in messages on Classic and `Config.ConsumerWindow`
in frame bytes on Artemis. So `Config.PrefetchBytes` bounds the buffer a fetch
reads and not what a source holds, and on Classic a byte bound on a source comes
from the prefetch and the size of your largest message. The queue stops reading
only for a peer that sends past the window the driver asked for, which neither
pinned broker does.

Measured against both pinned images, with a consumer that held its deliveries for
eight seconds against a one-second `HeartbeatSend`: when the buffer's wait
stopped the loop, the broker dropped the connection and redelivered what was
unacknowledged. With the default configuration on Artemis that was 64 duplicates
in 120 messages, and acknowledgements written during the pause were lost with the
socket. Classic's window is the prefetch, which the buffer holds by count, so it
stalled only once a byte budget left the buffer short of the prefetch by more
than go-stomp's 16-deep channel holds (prefetch 64 with a one-byte
`PrefetchBytes`: 28 duplicates). Reading the subscription on its own goroutine,
the same runs deliver every message once, on one connection, including a full
1 MiB Artemis window of about 4,000 frames.

**`OpenSource` sends the `SUBSCRIBE` itself, and that is the opposite of what
`drivers/amqp10` does with a link.** On ActiveMQ Classic the `SUBSCRIBE` is the
only topology operation this protocol has — a consumer queue comes into existence
when a subscription attaches to it and nothing else creates one over STOMP — so a
lazy subscribe makes `OpenSource` create nothing, and a deployment that opened its
consumers and then published loses everything published before the first fetch.
The lazy version was written, made the priority and TTL probes pass, and was
reverted anyway, because it buys those two claims by making a Classic queue's
existence depend on somebody calling `Fetch`. What eagerness
costs is measured and is in the capability table: from the moment the
subscription exists the broker sends and this driver buffers, so a destination's
priority ordering and the expiry of a message whose TTL has passed — both decided
by the broker **at dispatch** — stop being observable through it.

Only the RE-subscribe is lazy: a subscription whose connection died is
re-established by the next `Fetch`, which is the [Reconnect](#reconnect) section's
"the correctness half is eager and the re-subscribe is lazy".
`TestTheOpenSendsOneSubscribeAndTheFirstFetchSendsNoMore` pins both halves — one
`SUBSCRIBE` taken by the open, and none added by the fetch that reads it.

**The prefetch asymmetry is real and it is why the count is enforced here.**
`SourceConfig.Prefetch` is a message **COUNT**; Artemis's
`consumer-window-size` is **BYTES** and Classic's `activemq.prefetchSize` is a
**count**. A driver can honour one or the other and not both, so the count is
enforced in this driver's own buffer, where it means what the specification says it means, and
**each broker is told what it understands**:

| | Artemis | Classic |
|---|---|---|
| the broker's own window | `consumer-window-size`, in bytes — `Config.ConsumerWindow`, default 1 MiB, the default of Artemis's core protocol. Its STOMP acceptor would choose 10 KiB (`stompConsumerWindowSize`) for a `SUBSCRIBE` without the header, and this driver always sends it | `activemq.prefetchSize`, in messages — the resolved prefetch |
| the count a caller asked for | enforced by the driver's bounded buffer | the same buffer, and the broker agrees |
| the byte ceiling on the buffer | `Config.PrefetchBytes`; zero leaves the buffer bounded by the count alone | the same |
| the most a source holds | `Config.ConsumerWindow` bytes of frames, plus the frame that crossed it | the prefetch, in messages |

`ack: client-individual` is the acknowledgement mode, which is the specification's own word
for this arm, and an `ACK` frame names one delivery by the `ack` header the
broker sent with it.

**There is no lease.** A delivery is this subscription's until the subscription
goes away, so `DeliveryInfo.LeaseExpires` is the zero time,
`FeatureExtendLease` is unsupported and there is no extender.

**There is no attempt count, and this is the limit a `MaxAttempts` policy runs
into.** Measured on both brokers, a STOMP delivery carries no `delivery-count`,
no `JMSXDeliveryCount` and no `_AMQ_DELIVERY_COUNT`; the whole of what it says
about its history is the boolean `redelivered` header — and that boolean is not
reliable: measured on Artemis, the redelivery a requeue produces arrives with
`redelivered: false`. So the specification's `Attempt` is **zero**, which is its documented
value for "the broker does not count attempts", `DeliveryInfo.Redelivered` is
the honest field, and **a `MaxAttempts` policy above this driver has nothing to
count with**. Reporting 1 and 2 from the boolean was this driver's first answer
and it was worse than reporting nothing: the specification's `nack/immediate-redelivery`
read "the redelivery reports attempt 1 after a first delivery at 1", and a
caller cannot tell that 1 from a first delivery's. The AMQP 1.0 arm has a real
`delivery-count`, and that asymmetry is one of the most important
measured differences.

**On Classic the consumer queue must exist BEFORE the first publication.** A
virtual topic copies a publication into the consumer queues that exist *at that
moment*, so a queue created afterwards gets nothing. `FeatureFanOut` is
therefore conditional on Classic and native on Artemis.

### Messages the consumer cannot decode

A message this driver cannot decode never reaches your handler, and the driver
does not acknowledge it where it is, because that would destroy it. What
happens to it instead depends on the broker and on `DeadLetterTopic`:

| The message | `DeadLetterTopic` set | Not set |
|---|---|---|
| any, on Artemis | copied there, then acknowledged | **stays unacknowledged, and a window of them stops the consumer** |
| one with an identifier of Classic's own, on Classic | copied there, then acknowledged | sent back with a `NACK`, which Classic poison-acks onto its own dead-letter strategy (`ActiveMQ.DLQ` by default) |
| an AMQP 1.0 publication with a message-id, on Classic | **stays unacknowledged, and a window of them stops the consumer** | the same |

So set `DeadLetterTopic` if a producer can write bodies this consumer cannot
read. It does not help with the last row, which
[you have to clear yourself](#a-classic-delivery-of-an-amqp-10-publication). A
message whose copy fails stays unacknowledged too, so a topic that takes no
copies stops the consumer like no topic at all.

**A consumer that has stopped says so.** The broker sends nothing more once
unacknowledged messages fill its flow-control window: `Prefetch` messages on
Classic, `ConsumerWindow` bytes of `MESSAGE` frames on Artemis. When messages
that nothing can settle hold all of it, `Receive` and `Run` hand out what came
before and then return `ResourceExhausted`, which is not retryable, and
`Client.Health()` is `Degraded` with the same error. The text has how many
messages hold the window and what to do about them. Both last until the
subscription ends: the source closes, a requeue resets it, or its connection
goes. The broker then has every one of those messages back, and gives them to
the next consumer, which stops as well if it cannot read them. Up to v1.1.6
such a consumer waited for good, with no error and Health `Ready`.

`Source.Undecodable()` counts every delivery the driver could not decode, and
counts one that comes back again.

The `ACK` or `NACK` here passes the same staleness guard as a caller's
settlement. A requeue that resets the subscription while a copy is on its way
has the `ACK` refused and counted in `Source.StaleSettlements()`, and the
message comes back and is copied a second time.

## Ack / nack / extend mapping

The specification has four verbs and STOMP has two frames, and **the obvious pairing is a
silent data defect on both brokers**. The measurement is at the top of this
page; this is what the driver does instead:

| action | What goes on the wire | Notes |
|---|---|---|
| `Ack` | an `ACK` frame, `ack: client-individual` | final when the frame is **written**: go-stomp's `Conn.Ack` takes no options, so a settlement frame cannot carry a `receipt` header at all, whatever `Config.Receipts` says. That is why an acknowledgement whose connection died is reported as a **lost lease** and not as an unknown outcome — the broker still holds the delivery |
| `Nack(NackRequeue())` | **`UNSUBSCRIBE` + `SUBSCRIBE`** — a subscription reset | the broker redelivers every unacknowledged delivery of that subscription, marked `redelivered`. **No `NACK` frame and no `ACK` frame is written at all** |
| `Nack(NackRequeue(), NackDelay(d))` | — | **`ErrUnsupported`, and settles nothing.** No header either broker reads on a negative settlement, and a reset is answered at once |
| `Nack(NackDrop())` | a `NACK` frame | whose *meaning* differs by broker: on Artemis it acknowledges, on Classic it poison-acks. That difference is what the capability note states |
| `Nack(NackDeadLetter())` | a publication to `Config.DeadLetterTopic`, **then** an `ACK` — or, on Classic with no topic set, the `NACK` frame, whose poison-ack reaches the broker's own dead-letter strategy | on **Artemis** with no `DeadLetterTopic` it is **refused**: measured, a `NACK` there acknowledges the delivery rather than dead-lettering it, so there is no frame that reaches a dead-letter address |
| `Reject` | as `Nack(NackDrop())` | |
| `Extend` | — | STOMP grants no lease, so there is no deadline to extend |

Both refusals happen **before** the token table is touched, so a delivery this
driver will not settle **stays settleable**: a caller told "unsupported" has to
be able to do something else with it.

### A Classic delivery of an AMQP 1.0 publication

Publishing through [the AMQP 1.0 driver](activemq.md) and consuming here, for a
selector, is a deployment this page points at, and Classic treats such a
message differently from one published over STOMP in two ways.

**Classic hands over the encoded AMQP message, and the driver reads the payload
out of it.** Classic stores an AMQP 1.0 publication as it arrived and sends a
STOMP subscriber the whole encoded message as the frame's body, marked
`JMS_AMQP_NATIVE: true`; it copies the application properties into frame
headers. The driver reads the body out of the data sections, or an amqp-value
that holds a binary, a string or a null, as the AMQP 1.0 driver would, and keeps
the headers, except an [`amq-msg-type` it would refuse](#reserved-names). A
marked body it cannot carry, an amqp-sequence or an amqp-value of another type,
is one of the
[messages the consumer cannot decode](#messages-the-consumer-cannot-decode). Up
to v1.1.4 the encoded message was the body,
measured on 6.2.0 as 33 bytes for a publication of the 9 bytes `from-amqp`, and
the marker was filtered, so nothing said so. Artemis converts such a message
itself. `Message.ID` stays empty on such a delivery, as on any delivery here
that does not carry this driver's own `x-iqmq-id`, and Classic's markers
`JMS_AMQP_HEADER` and `JMS_AMQP_PROPERTIES` reach you as headers.

**Classic cannot settle one that has a message-id at all; it can only be
requeued.** Classic stores an AMQP 1.0 publication under an identifier of its
own and keeps the producer's message-id only as text, which it hands a STOMP
subscriber as `message-id: ID:` and the id. Its `ACK` and `NACK` name the
message by that text: Classic parses it back into one of its own identifiers and
looks that up among the subscription's deliveries. An id that does not parse
makes it throw NumberFormatException and close the connection; one that does
parses to an identifier it never stored, and Classic answers ERROR "Unexpected
ACK received", on which go-stomp closes the connection. Neither applies the
frame. Measured on 6.2.0, through `drivers/activemq`, with every `Ack` answered
nil: `Message.ID` "order-17" came back 4,264 times in 10 s, and "a:1:2:3",
"ID:a:1:2:3" and "ID:host-1-2-3:1:1:1:7", the last in Classic's own form, about
3,600 times in 6 s each, with the acknowledgements of other deliveries written
after it on that connection lost too. So on Classic an `Ack`, a
`Nack(NackDrop())` and a `Nack(NackDeadLetter())` of an AMQP 1.0 publication
that carries a message-id, or of any delivery whose `message-id` Classic cannot
parse, are refused with `ErrUnsupported` before any frame, and settle nothing;
the delivery holds its prefetch slot until a requeue, which writes no `ACK` or
`NACK`, or the end of the connection gives it back. **`Prefetch` such refusals
stop the consumer**, whatever `DeadLetterTopic` says, and `Receive`, `Run` and
Health report it as they do for
[messages the consumer cannot decode](#messages-the-consumer-cannot-decode).
With `Prefetch` 1 that is one refused `Ack`, so `Run` can end before the handler
requeues the delivery, although the requeue would have freed the window. Such a
message can be consumed with the AMQP 1.0 driver. Published with no
`Message.ID`, it carries Classic's own identifier and a STOMP consumer settles
it as any other. Measured with the image's default `native` AMQP transformer.
Artemis does not parse the id.

**One that the driver cannot decode stays in the queue until you remove it.**
This affects AMQP 1.0 publications that carry a message-id: those of
`drivers/activemq` with a `Message.ID`, and those of any other AMQP client that
sets one. The driver can neither settle such a message nor remove it.
`DeadLetterTopic` does not help: the driver makes no copy there, because the
original would come back and be copied again each time. Each one holds a place in
the window for as long as the subscription lasts, so `Prefetch` of them
[stop the consumer](#messages-the-consumer-cannot-decode), and the next consumer
of the queue after it.

To clear them, close the consumer first. While it is open, Classic gives the
messages it holds to nobody else, and deleting them makes no room for more. Then
either:

- **Consume the queue over AMQP 1.0.** A consumer made with `drivers/activemq`
  hands your handler the messages it can decode, and Classic moves the others to
  its own dead-letter queue (`ActiveMQ.DLQ` by default).
- **Delete them in Classic's web console.** The console removes the first message
  in the queue with the message-id you pick, which can be another message where a
  producer uses an id twice.

Producers that send no message-id avoid the problem. All of this was measured on
6.2.0.

Classic does not move them out of the way by itself. It counts no delivery
attempts for a STOMP consumer: a message given back 12 times each by an
`UNSUBSCRIBE`, a `DISCONNECT` and a dropped socket came back every time and
never reached `ActiveMQ.DLQ`.

### What a requeue costs

`FeatureNack` is **`EmulatedDurable` at subscription scope**, and every word of
that is load-bearing. It is *emulated* because the protocol's own negative
settlement returns nothing. It is *durable* because nothing is held in this
process — the broker gives the message back from its own storage. And the scope
is the **subscription and not the delivery**:

- nacking **one** delivery returns **all** of the subscription's unacknowledged
  deliveries, so a delivery the caller is still holding, one a handler is still
  working on or one held back for a retry delay, **comes back early**, with the
  others, whenever any of them is requeued;
- a `Receive` or `Run` waiting for the next delivery when the reset happens
  goes on waiting, on the new subscription, and receives the redeliveries. Up to
  v1.1.2 the reset ended that wait with `Unavailable` ("connection closed
  unexpectedly"), so `Run` over STOMP returned at the first requeue its own
  handler made, while the client still reported itself `Ready`;
- every token issued before the reset is invalidated, so every other delivery
  the caller was holding reports **`ErrLeaseLost`** when it is settled, which is
  the honest answer for a delivery that is no longer this consumer;
- the invalidation happens **before** the `UNSUBSCRIBE`, because from the moment
  the broker is told to take the subscription back every delivery it held is its
  own again and a settlement in flight must be refused rather than written to a
  subscription that is going;
- requeues of several deliveries of one subscription at once reset it **once**:
  the first resets, and every other one, whose delivery that reset has already
  returned, reports **`ErrLeaseLost`**. Each used to run a reset of its own and
  report success, and every reset after the first retired the subscription the
  one before had just made, so a delivery handed out in between was processed
  twice;
- a requeue that has to wait while another one's reset waits for its
  `UNSUBSCRIBE` receipt (up to `ReceiptTimeout`, and a `DialTimeout` more when
  the receipt never comes) waits only as long as its own context allows. One
  whose context ends first sends nothing and returns its context's error. The
  reset it waited behind has already given its delivery back to the broker, so
  a later settlement of that delivery reports `ErrLeaseLost`; the delivery
  stays settleable only when whatever held the subscription did not move it on.
  It used to wait out the other reset whatever its deadline said. A requeue
  whose context has already ended when it starts does nothing either;
- a requeue also waits for its own `UNSUBSCRIBE` receipt only as long as its
  context allows, and for `ReceiptTimeout` at most. When either ends first the
  source drops its connection, which ends the subscription for certain and
  gives every unacknowledged delivery back, and the next fetch dials a new
  connection. It used to wait for the receipt, up to `ReceiptTimeout`, whatever
  its deadline said. The fetch after such a requeue reports nothing about the
  subscription it retired: an `UNSUBSCRIBE` that went unanswered used to make
  the next empty fetch report a retryable `Unavailable` (`unsubscribe receipt
  timeout`) about a subscription that had already been replaced, and a requeue
  whose deadline met `ReceiptTimeout` could panic inside go-stomp ("send on
  closed channel") on the goroutine that called `Nack`;
- once the `UNSUBSCRIBE` has gone out, or the connection has, the requeue has
  happened and `Nack` returns nil, even when the re-subscribe that follows
  fails (the context ended, the client is reconnecting, the replacement dial
  failed). The next fetch subscribes again and reports whatever stops it. The
  requeue used to return that failure as a definite, retryable error under op
  `open`, which said nothing had happened, and a retry was refused with
  `ErrLeaseLost`;
- `Source.Resets()` counts the resets and `Source.StaleSettlements()` counts the
  refusals, so a deployment can see what its nack rate is buying.

### The staleness guard

A settlement is refused when the delivery's **subscription** is no longer the
source, which is the rule in this protocol's terms: a STOMP 1.2 `ACK`
names a delivery by the `ack` header the broker sent, and that identifier belongs
to the subscription it came from. A reset, a reconnection or a close makes every
one of them somebody else's — so the token table's subscription generation and
connection generation are what decide, and the answer is `mq.ErrLeaseLost`. On a
broker that reuses identifiers, sending one anyway would settle whoever now holds
it.

The check is made twice: when the delivery's slot is claimed, and again as the
frame is written, under a lock a reset and a close take before they move the
subscription on. A settlement checked before a reset has its frame queued ahead
of the `UNSUBSCRIBE`, and one checked after is refused. It used to be made once,
at the claim, with only the connection compared at the write, which a reset
keeps. A requeue of another delivery in between, most often during the
dead-letter route's round trip for its copy, let the `ACK` go out after the
reset and report success while the broker redelivered the message. On the
dead-letter route that refusal comes after the copy was published, so the
redelivered message can be dead-lettered a second time.

A settlement that **fails** lands on one of three sides, and the difference
matters: a receipt that never came is an **unknown** outcome and the specification makes it
permanent (the slot is kept, so the delivery can never be settled again by
accident); a connection that died is a **lost lease** (the broker still holds the
delivery and will hand it to the next subscription, so it is not permanent); and
a definite refusal leaves the delivery **settleable** so the caller can try
again.

**A settlement waits for room in the write queue without holding the lock a
requeue needs, and the delivery stays settleable if it gives up.** go-stomp's
`Conn.Ack` and `Conn.Nack` take no context either, and a settlement holds the
lock a requeue's reset needs from its staleness check until its frame is
queued. On a connection the broker had stopped reading, an `Ack` with a 100 ms
deadline waited 5.0 s for a slot against a 5 s receipt timeout, and a requeue of
another delivery waited as long behind it. A settlement now waits for room the
way a publication does, before it takes that lock, and ends the same three ways:
its context's error, or `CodeBackpressure`, retryable, once the wait or the
socket's silence reaches `Config.ReceiptTimeout`. Each answer is definite,
because no frame was queued:
the delivery's slot is left as it was and the answer is not counted in
`Source.StaleSettlements()`, so the caller can settle it again once the broker
reads. Once there is room, the staleness check and the frame are one step under
the lock as before, so a later `ACK` cannot overtake a reset's `UNSUBSCRIBE`;
if the room has gone by then, the settlement lets the lock go and waits again.
Besides settlements, a source's connection carries only that source's own
`SUBSCRIBE`, `UNSUBSCRIBE` and `DISCONNECT`, and each goes out only when no
settlement can pass its staleness check: after a requeue, a re-subscribe or a
close has moved the subscription on under that same lock, or before a new
subscription has delivered anything. So a settlement the driver lets through
does not then wait inside go-stomp. An undecodable delivery the driver gives
back (`Source.Undecodable()`) stays unacknowledged when its frame gives up, and
the broker redelivers it after the next reset or reconnection.

## Ordering

The key travels as the **`JMSXGroupID`** frame header, which both brokers accept
as the JMS message group and dispatch exclusively to one consumer of a
subscription. `FeatureOrderedByKey` is claimed at key scope but as
**Conditional**, not Native, and the specification requires the condition to be stated — here
it is the **evidence and the feedback** rather than the mechanism:

- the exclusive assignment of a group to one consumer was measured over **AMQP
  1.0** on Artemis (two competing consumers on one queue, every `k0` message to
  the first and every `k1` to the second), not over STOMP;
- Artemis echoes the group back on delivery as `_AMQ_GROUP_ID` and **Classic
  echoes nothing**, so a consumer there cannot confirm the group it received;
- a key that is not valid UTF-8 cannot be carried as a frame header at all, so
  it cannot be a group either.

An enveloped publication carries the header too, under `MetadataPortableEnvelope`
and whenever `MetadataAdaptive` envelopes. The broker dispatches a group by the
header and cannot read the envelope, so the key goes in the envelope for the
consumer and in `JMSXGroupID` for the broker. A key that is not valid UTF-8
travels in the envelope alone and has no group.

Above that: one queue is FIFO, so `FeatureOrderedByPartition` is claimed at group
scope, and **`FeatureOrderedGlobally` is not claimed** — nothing above one queue
is ordered. A requeue is a subscription reset, so a nacked message comes back
with the rest of the subscription's unacknowledged deliveries and the core makes
no promise about the order they return in.

## Delays

**A scheduled publication works on both brokers, through one header.**

That is simpler than the AMQP 1.0 arm, where the same feature lives in a
different **section** on each product and each ignores the other's spelling. It
is also one thing weaker: **STOMP has no absolute form**, so a caller's
`PublishOptions.DeliverAt` becomes a **duration the driver resolved** against the
injected clock, and a `DeliverAt` already in the past is published **at once**:
the sink clears the instant as well as the duration, because the shared mapping
reads "`DeliverAt` set, delay zero" as "the driver did not resolve it" and would
refuse the publication. No delay header is written at all, which matters —
`AMQ_SCHEDULED_DELAY: 0` is accepted by both brokers and turns an ordinary
publication into a scheduled one.

**Classic's scheduler is off by default and its absence is silent.** With
`schedulerSupport` unset the broker accepts the header, delivers the message at
once, and passes the header through to the consumer. So `Config.Scheduler` is how
a deployment says the scheduler is on, and `FeatureScheduledPublish` is
**withdrawn** on Classic without it, with `ErrUnsupported` before any I/O rather
than a delay reported as successful and never applied. Artemis's scheduler is
always available and the field is ignored there.

`Limits.MaxDelay` is left **unknown**: neither broker documents a ceiling on a
scheduled delivery and neither refused one in testing, and the rule is that an
unknown limit is never an overloaded zero.

**A delayed redelivery does not exist**, for a simpler reason than the AMQP 1.0
arm's: there is no negative settlement over STOMP at all, so there is nothing to
attach a delay to, and both brokers' redelivery delay is a broker-side policy
rather than a per-nack value. `Nack(NackRequeue(), NackDelay(d))` is refused
before any I/O and settles nothing.

**A per-message TTL needs a clock, and that is this protocol's doing.** STOMP's
`expires` header is an **absolute** epoch-millisecond instant and the protocol
has no relative form, while TTL is a duration — so the arithmetic is the
driver's, against `Config.Clock`. The shared mapping is pure and **refuses** a
publication whose expiry was not resolved for it, rather than sending one
without its expiry.

## Dead-letter queue

There are two routes and which one a caller has depends on the **broker**, which
is unusual enough to be worth a table:

| `Config` | Artemis | Classic |
|---|---|---|
| `DeadLetterTopic: "orders.dlq"` | **EmulatedDurable**: the driver publishes the message there and acknowledges the original only once that publication's **receipt** has arrived | the same |
| neither set | **Unsupported**, and `Nack(NackDeadLetter())` is **refused**: measured, a `NACK` frame on Artemis acknowledges the delivery rather than dead-lettering it, so there is no frame that reaches a dead-letter address | **Conditional**: a `NACK` is a `POISON_ACK` and reaches the broker's own dead-letter strategy (`ActiveMQ.DLQ` by default), which the driver cannot read over STOMP |

The dead-letter publication is opened with `ConfirmDurable`, not with the
caller's mode: the specification says the original may not be acknowledged until the
dead-letter publication is durable, so the boundary is the strongest one this
protocol has. That needs receipts, so `Config.Validate` refuses a
`DeadLetterTopic` together with `NoReceipts`; before it did, every
`Nack(NackDeadLetter())` on such a client failed behind a capability table that
advertised the route.

The copy is the message the caller received, decoded: its body, key, ID,
headers and properties, published through the dead-letter sink, which encodes
it once in the configured `Metadata` mode. A consumer of the dead-letter topic
reads the same message the original consumer did, plus two headers:
`iqmq-dead-letter-reason` (the specification's `NackOptions.Reason`) and
`iqmq-dead-letter-attempt`. They replace any copies of themselves the message
already carried. They are ordinary application headers rather than names under
the reserved `x-iqmq-` prefix, because the shared mapping refuses a caller's
header under that prefix and cannot tell the driver's from a caller's.

A delivery the driver could not decode has no decoded message, so its copy is
the raw frame body with the same two headers. Under
`MetadataPortableEnvelope` the sink wraps those bytes in an envelope of their
own, so a consumer of the dead-letter topic can read the bytes that failed.
That copy is published by the source's pump, which no caller's context bounds,
so it ends when the source closes: `Close` waits for the pump, and a broker that
never answered the copy used to hold `Close` for the whole receipt timeout. A
copy cut short leaves the delivery unacknowledged, and the broker redelivers it
once the subscription goes.

Under `stomp.AddressQueue` on Artemis the dead-letter `SEND` carries
`destination-type: ANYCAST` like any other publication, so the copy reaches the
dead-letter queue on an address that carries both routing types.

The sink is opened **lazily**, on first use: a source that never rejects anything
should not pay for a handle it does not use, and opening it at the source's own
open would make a misconfigured dead-letter topic a failure of the *consumer*,
which is not where a caller would look for it.

## Headers & limits

**Everything is a frame header, and every frame header is TEXT.** That one
sentence is most of this arm's feature table:

- **`FeatureBinaryHeaders` is Unsupported.** A header value — or a **message
  key**, which travels as a header because neither protocol has a slot for a key
  — that is not valid UTF-8 **cannot be carried**. It is refused **before any
  I/O** rather than mangled, and `MetadataPortableEnvelope` (or the AMQP 1.0
  arm, whose application properties are typed) is the route that carries one.
- **`FeatureDuplicateHeaders` is Unsupported, and worse than a map.** A STOMP
  frame *can* carry a repeated header name, so the second value goes on the wire
  — and STOMP 1.2 then says the **first** occurrence wins, so the broker discards
  it and nothing reports that it did. The promise is kept by
  `MetadataPortableEnvelope` instead.
- **A header whose name collides with a frame header or with one of the brokers'
  own is refused rather than shadowed**, and the same list filters a delivery's
  own headers back out. A Classic delivery was measured carrying eleven of them,
  and carrying those through would put `subscription: 1` and `ack: 1082,1088` in
  a caller's message. The list is in [Reserved names](#reserved-names) below.
- **There is no `content-encoding` header at all**, so that property travels as
  the reserved entry `x-iqmq-content-encoding`. A caller's own header under the
  reserved `x-iqmq-` prefix is refused rather than shadowed: the alternative is a
  header that silently means something to the driver.
- **An empty header name is refused on both arms.** A STOMP frame header with an
  empty name is a malformed frame the broker answers with an `ERROR` that closes
  the connection — taking every other publication in flight with it.

**Classic reads a frame header line of at most 10241 octets**: the name and the
value as escaped on the wire, where a colon, a backslash, a carriage return or a
line feed takes two octets, and the colon between them. It answers a longer line
with an `ERROR` frame, "The maximum header length was exceeded", and closes the
connection, taking every publication in flight on it, so the driver refuses one
**before any I/O** with `MessageTooLarge`. That is `MetadataNativeStrict`. An
application header that long travels in the envelope under
`MetadataPortableEnvelope` and `MetadataAdaptive`, which envelopes the message for
it, and is dropped and counted under `MetadataLenientDrop`. The bound covers
the driver's own headers too, so on Classic a message key over 10229 bytes, which
travels as `JMSXGroupID` and `x-iqmq-key`, is refused in every mode, because an
enveloped message still carries its key in `JMSXGroupID` for the broker's
grouping; up to v1.1.2 one reached the broker and closed the connection. Measured on apache/activemq-classic:6.2.0:
a line of 10241 octets carried, 10242 refused.

**Classic also reads at most 1001 header names in one frame**, and answers more
the same way, with "The maximum number of headers was exceeded". The frame's
own lines count: `content-length`, `destination`, `persistent`, the receipt and
one for each typed field a message sets, a key taking two. A content type is
written twice and counts once. So under `MetadataNativeStrict` the driver
refuses a frame over the bound **before any I/O** with `MessageTooLarge`;
`MetadataPortableEnvelope` and `MetadataAdaptive` carry the headers in the
envelope, whose own bound is 1024 headers; and `MetadataLenientDrop` drops the
application headers past the bound, keeping the key's and the identifier's own
entries. Measured through the driver on apache/activemq-classic:6.2.0: 997
application headers carried and 998 refused, and beside a content type 996 and
997. Up to v1.1.2 a frame over it reached the broker and closed the
connection.

Artemis has no bound on a header or on their number: it carried a 1 MiB value
and 5000 headers. On both brokers a
header value over 64 KiB, a header key over 256 bytes and more than 1024 headers
are refused in every mode by the envelope's own bounds.

**Artemis's storage bounds the headers of some messages.** It stores headers at
two octets a character. It refuses a persistent message whose record is over the
journal's buffer (`journal-buffer-size`, 490 KiB unless the deployment sets it):
measured, four headers of 60000 bytes carried and five were refused. A message,
persistent or not, whose body is over the acceptor's `stompMinLargeMessageSize`
(100 KiB by default) is stored apart from its headers, which then have to fit in
that size: beside a 200 KiB body, a header of 50983 characters carried and one
of 50984 was refused. Both refusals are "AMQ339011 Error sending message", an
`ERROR` frame that closes the connection. The refused publication fails with
`Unknown`, definite and not retryable. Every other publication in flight on that
connection fails with `Unavailable` and is ambiguous, because the `ERROR` frame
does not name it: measured, 19 small publications beside the refused one, and
eight of them failed so. The sizes are the deployment's settings, so the driver
does not check them before sending; keep a persistent message's headers well
under the journal's buffer.

**No error quotes a refused message.** Artemis puts all of it in the `ERROR`
frame, the key and every header value included. The driver cuts the frame's text
where the message starts, and at 1024 octets in any case, so none of it reaches
the publication's error, the errors of the others in flight, the error of a
dead-letter copy, Health or a hook. The cut text ends in "...". Up to v1.1.6 the
error for five 60000-byte headers held all of them in 300399 bytes, so a token in
a header reached whatever logged the error. None of the pinned Classic's refusals
was found to quote a message, and the same cut applies to them. One quotes the
value of a header, an `amq-msg-type` it cannot read, and up to v1.1.6 the value
was in the error of every publication in flight on the connection. The driver
refuses such a header before any I/O (see [Reserved names](#reserved-names)).

**The limits, and why none is advertised:**

| Limit | Advertised | Why |
|---|---|---|
| `MaxHeaderBytes` | **unknown** | it is the whole header set, keys and values counted, and neither broker bounds the set at a number a client can know: measured, Artemis 2.44.0 and Classic 6.2.0 both carried 5 MB of headers in one SEND frame published non-persistent, and a persistent one meets Artemis's journal, above. Up to v1.1.2 the driver advertised 255 here, `internal/activemq`'s name ceiling, and refused any one header whose key and value together passed it, so a trace context beside a 300-byte baggage header was refused with `MessageTooLarge` |
| `MaxMessageBytes` | **unknown** | a STOMP frame's body is bounded by the broker's own configuration — Artemis's `stompMinLargeMessageSize` and its acceptor's frame limits, Classic's `wireFormat.maxFrameSize` — and not by the protocol, so a driver reads it from the deployment rather than advertising a guess |
| `MaxDelay` | **unknown** | neither broker documents a ceiling and neither refused one in testing |
| `MaxLease` | **unknown** | STOMP grants no lease; advertising zero would read as "every lease expires immediately", which the specification makes a different answer |
| the batch limits | **unknown** | a batch here is a loop with no protocol-level bound |

### Reserved names

A header under one of these names means something to the broker, so it is not
carried as one of yours:

| Names | Why | Use instead |
|---|---|---|
| STOMP's frame headers: `destination`, `destination-type`, `content-type`, `content-length`, `receipt`, `receipt-id`, `message-id`, `subscription`, `ack`, `redelivered`, `priority`, `expires`, `persistent`, `timestamp`, `reply-to`, `correlation-id`, `selector`, `transaction`, and `original-destination` | the frame's own. Measured: Artemis routed a message with `destination-type: ANYCAST` past every subscription of a fan-out topic, and `transaction: tx1` was receipted and never delivered on Artemis and closed the connection on Classic. Classic writes `original-destination`, the topic a message was published to, on a delivery from a virtual topic's consumer queue, and up to v1.1.4 it reached you as a header nobody set | the message's own fields: `Properties.ContentType`, `CorrelationID` and `ReplyTo`, `PublishOptions.Priority`, `TTL` and `Delay`, and `stomp.AddressQueue` for the routing type |
| every name that begins with `AMQ_SCHEDULED_`, and `scheduledJobId` | Classic's scheduler: `AMQ_SCHEDULED_REPEAT: 3` with `AMQ_SCHEDULED_PERIOD: 200` delivered one publication four times, and `AMQ_SCHEDULED_CRON` held one back until its schedule | `PublishOptions.Delay` or `DeliverAt` |
| `JMSExpiration` | Classic sets the message's expiry from it, and `1` expired a message on arrival | `PublishOptions.TTL` |
| `JMSXDeliveryCount`, `JMSRedelivered` | Classic sets the delivery count and the redelivered flag from them: `JMSXDeliveryCount: 5` arrived as attempt 5, redelivered, on its first delivery, and `JMSRedelivered: true` as attempt 2, so a runner counted the message exhausted at its first failure | nothing: the attempt is the broker's to count |
| `JMSXGroupID` | this driver's own header for the message key | `Message.Key` |
| every name that begins with `_AMQ_` | Artemis's own, `_AMQ_DUPL_ID` its de-duplication ID among them | `PublishOptions.DedupKey` |
| `JMS_AMQP_NATIVE` | tells Classic the body is an encoded AMQP 1.0 message: a plain body with it failed every AMQP 1.0 consumer of the subscription. On a delivery it marks an AMQP 1.0 publication, whose payload the driver reads out (see [A Classic delivery of an AMQP 1.0 publication](#a-classic-delivery-of-an-amqp-10-publication)) | nothing: it is Classic's |

**Some JMS headers are held to the values Classic can read.** Classic sets the
JMS field a SEND frame header is named after, and closes the connection on a
value it cannot parse, taking every publication in flight on it. So on Classic,
`JMSPriority`, `JMSXGroupSeq` and `JMSDeliveryMode` carry a whole number Java's
`Integer.valueOf` reads, and `JMSTimestamp` one `Long.valueOf` reads. Measured
on Classic 6.2.0: `JMSPriority` carried `0`, `9`, `10`, `-1` and `+7` and closed
the connection on `high`, ` 7`, `7.5` and `2147483648`.

`amq-msg-type` carries `text` or `bytes` on Classic, in any case. It says which
JMS message Classic makes of the frame. Classic answers any other value with an
`ERROR` frame, `Unsupported message type 'map'` for `map`, and go-stomp closes
the connection on one. Measured, an empty value, ` text`, `object` and `stream`
were refused too.

On Classic, `text` goes out only with a body that is valid UTF-8, because
Classic changes any other. It replaces each part it cannot decode with U+FFFD,
three bytes, and sends the result with the publication's `content-length`. Where
the length has changed, go-stomp cannot read the frame and ends the connection,
and so does every connection that is given the message after it. Measured on
Classic 6.2.0 with the body `a\xffz`, what was behind it came late or not at
all: in 8 seconds one consumer received 176 of 200 messages at the default
`Prefetch`, and none at a `Prefetch` of 1,000. So by default the driver refuses
such a message. Leave the header out, or set it to `bytes`, and the body arrives
as you published it. The check
is on the body the driver sends, so text that middleware has compressed or
encrypted is not text any more. Up to v1.1.6 the message went out. If a queue
already holds one, an AMQP 1.0 consumer can take it out.

`JMSReplyTo` carries a destination Classic can read. Classic strips a
`queue://`, `topic://`, `temp-queue://` or `temp-topic://` prefix and fails on
a name that is empty once trimmed, and reads a comma-separated value part by
part, an empty part skipped. Measured, an empty or blank value, `queue://`,
`topic://`, `temp-queue://`, `temp-topic://`, `queue:// `,
`queue://a,topic://` and `a,queue://` each closed the connection, and `abc`,
`/queue/`, `QUEUE://`, `a,b`, `a,,b`, `queue://,` and `temp-queue://x` were
read. A value with a `?` is refused too: Classic reads what follows it as
destination options, and `a?x=%zz` closed the connection.

`Properties.ReplyTo` is not a way around a refused `JMSReplyTo`. It goes out as
the `reply-to` frame header, which Classic reads with its STOMP destination
grammar, so the values that close the connection are different ones. Classic
trims the value and splits it on commas. If every part begins with `/queue/`,
`/topic/`, `/temp-queue/`, `/temp-topic/`, `/remote-temp-queue/` or
`/remote-temp-topic/`, Classic reads the value as a destination. It fails on a
name that is empty once trimmed and on options after a `?` that do not
URL-decode. Any other value is kept as a string property. Measured,
`/queue/`, `/topic/`, `/queue/ `, `/queue/a,/queue/`, `/remote-temp-queue/`
and `/queue/a?x=%zz` each closed the connection, and `/queue/ok`,
`/temp-queue/`, `/queue/?x`, `/queue/a,/topic/b`, `queue://` and `abc` were
read. On Classic a value it cannot read is refused **before any I/O** with
`InvalidArgument` in every mode that writes the `reply-to` header: not under
`MetadataPortableEnvelope`, nor under `MetadataAdaptive` when it envelopes the
message for another reason, since the envelope carries the field and no
`reply-to` header goes out. `MetadataAdaptive` and `MetadataLenientDrop` refuse
it rather than envelope or drop it, because such a value names no destination
Classic can build, so no consumer could reply to it. A Java URL decoder also takes a signed escape such as `%+f`,
which the driver refuses. Artemis read every value, and up to v1.1.3 the
driver sent each of them to Classic.

On a `ConfirmDurable` sink, `JMSDeliveryMode` carries only `2` (persistent),
because measured, `JMSDeliveryMode: 1` was receipted under `ConfirmDurable` and
lost when Classic restarted. On any other sink `1` goes out as it did before,
since it is the one way to publish non-persistently over STOMP. Any other value
of these headers goes out as before, and on Artemis, which carries all of them
as ordinary properties and kept the `JMSDeliveryMode: 1` message across a
restart, every value does. For the priority the portable control is
`PublishOptions.Priority`.

These headers are refused **before any I/O** with `InvalidArgument` under
`MetadataNativeStrict`, the default: one under a reserved name, one with a value
Classic cannot read, `amq-msg-type: text` on a body that is not UTF-8, and a
non-persistent `JMSDeliveryMode` on a durable sink. `MetadataPortableEnvelope`
and `MetadataAdaptive` carry them in the envelope, in the body, where no broker
reads them, and they come back as they went out; `MetadataLenientDrop` drops
them and counts them.

A delivery's own header under a reserved name is left out of the message, in
every mode, so a forwarder, or the runner's dead-letter copy, does not publish
it again. On Classic the same goes for an `amq-msg-type` that the driver would
refuse to publish with the delivery's body. An AMQP 1.0 producer can send one,
as an application property of that name. The message reaches you, and its
dead-letter topic, without the header and with the body as it was published.

Every other JMS name is carried as it was before, both ways. `JMSType`,
`JMSCorrelationID` and `JMSReplyTo` set the JMS type, correlation ID and
reply-to on both brokers (the `type` header, `Properties.CorrelationID` and
`Properties.ReplyTo` set the same fields, `Properties.ReplyTo` under its own
rule on Classic, above), and on Classic `JMSTimestamp` sets
the creation time and `JMSXGroupSeq` the group sequence. A delivery hands back
`JMSXUserID`, which Classic adds for an authenticated producer when the broker
populates it, and a JMS producer's `JMS_` properties.

Up to v1.1.3 only the frame headers but `destination-type` and `transaction`,
`JMSXGroupID`, `AMQ_SCHEDULED_DELAY`, `AMQ_SCHEDULED_TIME`, `scheduledJobId`
and the `_AMQ_` names were reserved, and `MetadataAdaptive` refused those rather
than enveloping them. Measured on apache/activemq-classic:6.2.0 with its
scheduler on and apache/activemq-artemis:2.44.0-alpine.

## Reconnect

**The socket is watched.** STOMP has no liveness frame a client may send
unprompted (a `SEND` publishes, a `SUBSCRIBE` changes the broker's state, and
`Session`, `Server`, `Version` and `Stats` are answered from memory), so the
death of a connection is observed where it actually happens: go-stomp's reader
is the only reader of the socket, and a read error in a wrapper around it *is*
the death. Relying on the library to notice is not enough, measured against
v3.1.5: when the broker drops the socket, `processLoop` answers every **pending**
receipt with a synthetic `connection closed` error on an *unbuffered* channel,
and a publisher that has already given up on its receipt — the window, which
`Config.ReceiptTimeout` bounds — is not reading it. That send parks for ever,
the library's own `MustDisconnect` never runs, the connection is never marked
closed, and every later publication waits out `MsgSendTimeout` against a write
channel nobody reads. Before the socket was watched, a sink whose broker had
dropped the connection reported `msg receipt timeout` for ever while the
client's health still said **Ready**, and an IDLE connection's death was
noticed by nothing at all.

What a death notice is allowed to do is bounded above, and both bounds were
found the hard way. It runs on go-stomp's reader goroutine, so the backend's
notice only **wakes** the dial loop and the loop does the invalidation — a
notice that invalidated for itself raced the operation that met the same
death, and the loser found the connection already re-dialled and disconnected
one that was working. And its one-shot is an atomic flag rather than a
`sync.Once`: a source's notice used to close the socket, and a `sync.Once`
holds its own mutex while it runs, so the notice re-entered the `Once` through
`Close` and parked the reader for ever.

**A close is a death too.** go-stomp closes a connection itself when a
heart-beat it was owed does not arrive and when the broker sends an `ERROR`
frame, so the watcher reports a close as well as a failed read or write. The
backend acts on it only while the closed connection is still the one installed,
which no close of the driver's own leaves it: a replaced connection, a torn-down
one and the client's own `Close` are all uninstalled first. The watcher used to
treat every close as the driver's and stay silent, so a connection the library
had timed out left the client Ready, nothing re-dialled, and the next
publication met `connection already closed`. That error is now a definite,
retryable `Unavailable` on the publish path rather than an ambiguous one,
because `Conn.Send` returns it before it builds the frame.

A source treats such a close as its socket's death (below), while the closed
connection is still the one it holds. The driver forgets a source's connection
before every close of its own, a requeue's drop included, so a requeue is still
not a lost connection that `NoReconnect` refuses to replace. A source used to
ignore every close and leave the library's to the pump that reads the
subscription's last message. A consumer that was behind had that pump parked on
its full buffer, so the source kept the closed connection as the live one, and
the next fetch handed out what it had buffered: the `Ack` of each reported a
lost lease, and the broker redelivered each after its handler had run. A
`Source.Close` in that state reported `Unknown: subscription is unsubscribed`,
and so did `Client.Close`; a subscription the library has already ended now
counts as unsubscribed. A requeue that meets one takes it as the connection's
death, so the dial after it is a reconnection, which `NoReconnect` and
`ReconnectAttempts` govern; it used to replace the connection as one the source
had let go itself. Read as nothing left to unsubscribe, as `Close` reads it,
the requeue would subscribe again on the connection the library is about to
close, whose `SUBSCRIBE` the library never sends.

**go-stomp does not reconnect**: a connection whose socket died is a `*Conn`
whose every method reports it, and nothing re-establishes one. So this driver
owns the loop, and **the order is the contract**:

1. the connection **generation is bumped first**, so that from the instant the
   connection died every delivery a source handed out is stale and a settlement
   carrying one is refused rather than applied to whatever takes its place;
2. every source's tokens are invalidated and its buffer swapped, which is what
   wakes a parked fetch — the bounded buffer has no other signal, so a driver
   that merely recorded the error would leave a consumer parked on a buffer
   nothing will ever push to;
3. only **then** is the socket re-dialled;
4. each source re-sends its **own** `SUBSCRIBE` on its next fetch, because a
   subscription belongs to a source and the backend does not know what any of
   them asked for. The correctness half is eager and the re-subscribe is lazy.

A driver that re-dialled first would have a live subscription and a pile of `ack`
identifiers belonging to a subscription the broker has forgotten, and every one
of them would settle whatever now holds it.

"Dial" here means **the client can work again**, not "a socket is open": the
`CONNECT` frame is sent and the `CONNECTED` frame read before the dial returns,
so a client whose health is Ready really can publish. The backoff policy is named
**explicitly** (full jitter) rather than left to the variant family's `Auto`,
whose zero value resolves to no delay at all — which the specification forbids. This is the
third driver in this repository to work around that default.

`Config.Addrs` is a failover set tried round-robin across attempts. Each
dialler walks it on its own: the client's dial loop for its connection, and each
source for the connection it owns, starting at the address the client's
connection reached. They used to share one counter, so with a live node and a
dead one every second `OpenSource` drew the dead node and failed. `DialTimeout`
bounds every dial, under a caller's deadline as well (the sooner of the two
ends it), and a dial it ends while the caller's deadline still has time is a
retryable `Unavailable` (it was `DeadlineExceeded`, which blamed the caller's
deadline); `ReconnectAttempts` bounds the dials made for **one outage**, which is
how the helper defines it, so the count starts again after every connection
that succeeds; `NoReconnect` makes a lost connection terminal; and a
**borrowed** connection (`OpenWithClient` with `ClientBorrowed`) is never redialled, because
dialling would replace a connection the caller still holds, so such a client
goes Degraded and stays there.

While the dial loop runs, a publication or fetch that finds no connection gets a
retryable `Unavailable` ("the connection is not established"), because the next
attempt can succeed. Once the loss is terminal (`NoReconnect`, a spent
`ReconnectAttempts` budget, a borrowed connection, or the caller's connection
with no `Config.Addrs`) nothing will dial again, so every later publication,
fetch and `Ping` gets a **non-retryable** `Unavailable` that names which of the
four it was. The retryable answer used to stay for good, and a caller retried a
client nothing would repair. The publication that meets the death itself gets
the connection's own error, also non-retryable once the loss is terminal; it
used to be told to retry. Health stays Degraded, and when `NoReconnect` or
the missing `Config.Addrs` is what stopped the client, its error is that same
refusal. It used to be `ErrClosed`, which told a caller watching Health that a
client nobody had closed was closed.

A source holds the same promises for the connection it owns. With `NoReconnect`
a source whose connection died does not dial another: the next fetch reports
what the pump read when it died (once), and every fetch after that a
non-retryable `Unavailable`. The socket's death is noticed before the pump reads
the broker's `ERROR` frame, so that fetch waits, under its own context, for the
dead subscription's pump to read it. It used to report the refusal to re-dial in
place of the broker's sentence, in 28 runs of 100 against the in-process server
and 79 under the race detector. That includes a source whose connection went with
the client's, because the client's death takes every source's connection with
it.

A source whose own socket died forgets the connection and leaves go-stomp to
close it, which the library does once it has handed out everything it read, the
broker's last frame included. The source used to drop the connection there and
then, which closes go-stomp's write channel, and the library's loop, still
handing out deliveries the consumer had not caught up with, picks between the
frames it has read and that closed channel at random. Once it took the channel
it stopped, and the broker's `ERROR` frame behind those deliveries was never
read: the fetch reported a retryable `Unavailable` (`write channel closed`) in
place of the broker's sentence, every time a consumer was behind. `Close` drops
the connection if the library has not finished with it within a second.

The fetch that re-subscribes after such a death empties the buffer first, as a
requeue does. A consumer that was behind had a full buffer, and the pump that
would have emptied it was parked pushing one more delivery into it, so the fetch
re-subscribed and then handed out what the dead connection had buffered: the
`Ack` of each reported a lost lease, and the broker redelivered each on the new
subscription after its handler had run. The dead subscription's last message
also leaves alone any connection the source has dialled since. With
`VerifyQueueAddress` the pump could read it during the question asked on the
replacement, and its repair dropped the replacement, so the fetch failed and the
next one dialled again. A subscription made on a connection the source lets go
while the `SUBSCRIBE` is going out is not taken as the live one, so the next
fetch subscribes again. A connection that drops before go-stomp has written the
`SUBSCRIBE` loses it without a word from the library, so the source waits for the
write and the call that subscribed returns a retryable `Unavailable`. It used to
wait on that subscription for good: with a proxy dropping the re-dialled
connection as it was made, 35 of 100 consumers received nothing more, on a client
whose Health said `Ready`. When a replacement dies while the library is still
finishing with the first connection, the source keeps both. The replacement's
death notice used to wait a second for the first connection on the library's
reader and then drop it, and the first connection's loop stayed blocked after
`Close`. `Close` now gives every such connection the same second, both for its
socket to close and for the subscription on it to be handed its last message.
It used to wait for the socket alone, and in a few runs in a hundred the
library's reader for that subscription was left blocked for good. A `Close` that
meets a `SUBSCRIBE` the library has lost waits up to that second as well.

A source also drops a connection that still works, when an `UNSUBSCRIBE` goes
unanswered or the context of the call waiting for it ends first: on a requeue,
when it retires its subscription after the client's connection has moved, and
when a fetch retires a subscription refused for another address's queue.
Dialling the replacement is not a reconnection,
so `NoReconnect` does not refuse it. The replacement goes back to the node the
source just left, and a replacement dial that fails is not counted against
`ReconnectAttempts`; the next fetch dials the next node, and that dial is
counted. When the caller's context cuts the replacement short, the next fetch
goes back to that node once more, as an ordinary dial, and the walk moves on if
that one is cut short too. The replacement used to take the next node of the
walk, so with a live node and a standby one slow receipt failed the requeue on
the standby and, with `ReconnectAttempts` at 1, left the source refusing every
fetch while the live node was up. Going back costs something on a node that
takes the socket and never answers `CONNECT`: with a working standby and
deadlines longer than `DialTimeout`, the requeue's `Nack` now returns after
`DialTimeout` and the next fetch reaches the standby, where it used to succeed
on the standby in 251 ms.

With `ReconnectAttempts`, a source that has failed that many dials in a row
stops and says so, also non-retryable. A source re-dials inside the fetch that
needs the connection, so a dial that the fetch's own deadline or cancellation
ends is not counted and not remembered: the next fetch dials again, and only
the fetch whose context ended reports it. A second fetch of the same source
that arrives during that dial, or during a requeue's `UNSUBSCRIBE` round trip,
waits for it only as long as its own context allows and then returns its own
`DeadlineExceeded` or `Canceled`. It used to wait until the other operation
finished, up to `DialTimeout` or `ReceiptTimeout`. A fetch that retires a
subscription itself, after the client's connection moved or after a refusal
for another address's queue, waits for its own `UNSUBSCRIBE` receipt on the
same terms and drops the connection when its context ends first, so a refused
source returns its `Conflict` at the fetch's deadline. A fetch whose context
has already ended leaves a retire after a move to the next fetch, which sends
the `UNSUBSCRIBE` instead of dropping a connection that works.

A source's subscription carries the client connection's generation, and the
source reads it when the dial of its own connection is done. It used to read it
before the dial. When the client's connection died and was replaced during that
dial, which a broker failover produces, the new subscription carried the old
generation: every delivery it handed out was refused on settlement as a lost
lease, and the next fetch retired the subscription and still handed out what it
had buffered, so the broker redelivered messages whose handlers had already run.
A fetch, or an `OpenSource`, whose dial ends while the client is still without
a connection now gets the retryable `Unavailable` a fetch during the outage
gets, and on a client that will not reconnect, that client's own non-retryable
refusal. A subscription retired because the client's connection moved
invalidates its deliveries and empties its buffer, as a requeue does.

A connection handed to `OpenWithClient` is held to the same product and version
gate as a dial. It carries the client's publications; a source dials a
connection of its own from `Config.Addrs`, so with no `Config.Addrs` a source is
**refused** at open rather than dialled at the resolved default (localhost,
which is not where the caller's connection went), and an owned connection with
no `Config.Addrs` is not redialled either.

`Close` leaves nothing behind that was being made while it ran. A dial of the
reconnect loop that had its `CONNECTED` frame before `Close` cancelled it used to
install its connection after `Close` had taken the old one, and an `OpenSource`
that was dialling the source's own connection used to register the source after
`Close` had closed every source it held. The connection is now disconnected,
and the source closed and refused with `ErrClosed`.

**Heart-beats are off when both are zero**, which is what a test wants and what a
deployment should not have: without them a connection that died silently is
discovered by the next write.

**There is no topology to restore**, because this driver creates none.

One library detail a deployment will meet in a packet capture: go-stomp tags its
own `UNSUBSCRIBE` and `DISCONNECT` frames with a `receipt` header and waits for
the answer, and it takes **four** receipt timeouts, not one.
`RcvReceiptTimeout` and `MsgSendTimeout` bound the publish path;
`UnsubscribeReceiptTimeout` and `DisconnectReceiptTimeout` are separate, are
not derived from the first two, and default to **thirty seconds**. Its requeue
*is* an `UNSUBSCRIBE`, and with the defaults left alone a `Nack(NackRequeue())`
cost half a minute and reported `SettlementUnknown`. This driver sets three of
them from `Config.ReceiptTimeout` and turns `UnsubscribeReceiptTimeout` off, and
bounds the `UNSUBSCRIBE`'s wait by `Config.ReceiptTimeout` itself, by dropping
the connection when the receipt has not come. go-stomp v3.2.1's own timer sends
its timeout into the subscription's channel while the library's reader closes
that channel when the connection ends, with nothing ordering the two, so a
connection that ended as the timer fired was a data race and could panic.

**The broker is checked at dial.** The `CONNECTED` frame's `server` header
answers two questions with one string, and both are refused before any
destination is named: the **product** decides the whole destination mapping — a
client configured for Classic and pointed at Artemis publishes to
`VirtualTopic.orders` on a broker with no such convention, which auto-creates it
and reports nothing — and the **version** decides whether the mapping exists at
all (Artemis's FQQN arrived in 2.7, STOMP 1.2 with `client-individual` in
Classic 5.6). A broker that sends no header is accepted: absence is not
disagreement. `Open` returns these refusals, and a refused credential, from the
first attempt rather than retrying them: every attempt would get the same
answer, so with a context that never ends and no attempt limit, `Open` used to
never return. Once a client is open, the dial loop does keep retrying them,
because an operator may be fixing the broker.

## At-least-once window

From the `SEND` frame until the `ACK`'s own `RECEIPT` — or until the `ACK` frame
is written, when receipts are off.

A process that stops inside it leaves the delivery unacknowledged, and **an
unacknowledged `client-individual` delivery comes back when its subscription goes
away**: measured on both brokers, marked `redelivered: true`. That is what makes
at-least-once work here and it is also what makes the requeue work; the two are
the same mechanism seen from different ends. So a handler may run twice for one
message and the application has to absorb the duplicate — and **the second
delivery can say only that it is a redelivery, not that it is the third
attempt**, because the protocol carries no count.

Three things widen or narrow the window and each is explicit:

- **Receipts.** With them on, an `Ack` is final when the broker says so and a
  failure is an *unknown* outcome; with them off, an `Ack` is final when the
  frame is written and a failure is a *lost lease*. The specification makes the first
  permanent and the second not.
- **A subscription reset.** Every unacknowledged delivery comes back, so the
  window reopens for all of them at once. That is the requeue's cost, above.
- **`Close`.** The order is the contract: the buffer is closed **first**, so a
  parked fetch wakes with `ErrClosed` rather than with whatever the unsubscribe
  did to the channel; the token table is invalidated **second**, so a pump
  waiting for a free slot wakes and can be waited for; and the
  subscription is dropped **last**, which is what makes the broker redeliver
  everything this consumer never acknowledged (a close that only dropped the
  socket would leave them in the broker's delivering set until it timed out).
  The table used to go after the unsubscribe, and a caller holding every token
  then hung `Close` for good: the parked pump read nothing, go-stomp's channel
  filled, the `UNSUBSCRIBE`'s `RECEIPT` was never read, and the library's own
  timeout blocked on that full channel. A settlement racing the close is refused
  either way, because the source is marked closed before any of it, and a
  settlement checked before that has its frame queued ahead of the
  `UNSUBSCRIBE`. Whatever the
  buffer still held was never handed to a caller and stays unacknowledged, which
  is what makes the broker redeliver it.

## Config & DSN

| Field | What it is |
|---|---|
| `Broker` | **required, no default**: `stomp.Artemis` or `stomp.Classic` |
| `Addrs` | `host[:port]`, or with a TLS scheme: `stomp+ssl://…`, `ssl://…`, `stomps://…` or `tls://…`; a failover set each dialler (the client's dial loop, each source) tries round-robin across its own reconnect attempts. Default port **61613**, TLS **61614** |
| `Login`, `Passcode` | the `CONNECT` frame's credentials; both empty connects anonymously, which Classic's pinned image allows and Artemis's does not. `Passcode` is a `dsn.Secret` |
| `Host` | the `CONNECT` frame's `host` header, which STOMP 1.1 made mandatory and a broker behind a router uses for virtual hosting. Empty sends the address's own host |
| `TLS`, `InsecureSkipVerify`, `InsecurePlainLogin` | the security surface. A passcode over a plaintext connection is **refused** unless `InsecurePlainLogin` says so deliberately — and the check reads **every** address, because a failover list that mixes a TLS node and a plaintext one sends the passcode in clear as soon as it fails over, which is the one moment nobody is watching |
| `Prefix` | prepended to every destination. **Inside** `VirtualTopic.` on Classic |
| `Addressing` | `stomp.AddressFanOut` (the default) or `stomp.AddressQueue`, which reads from and publishes to a JMS queue by its own name; see "Reading a JMS queue by name" |
| `VerifyQueueAddress` | off by default. On Artemis, asks the management address which address a subscription's queue is bound to before a source subscribes, and refuses another address's queue with `Conflict`. Needs the `manage` permission; see "A queue name on Artemis belongs to the whole broker". Refused on Classic |
| `Selector` | a JMS message selector applied to every subscription this client opens (the specification's "selectors via typed config"). **Refused on Artemis**; see "Known gotchas" |
| `Scheduler` | reports that the broker's message scheduler is enabled. Ignored on Artemis; **required** on Classic for `FeatureScheduledPublish` |
| `Prioritised` | reports that the broker's destination policy reorders by priority. Ignored on Artemis, whose queues are priority-ordered; **required** on Classic for `FeaturePriority`, for the same reason and with the same silence as `Scheduler` |
| `DeadLetterTopic` | a dead-letter route this driver publishes to; see "Dead-letter queue". Needs receipts, so it is refused with `NoReceipts` |
| `Receipts`, `NoReceipts`, `ReceiptTimeout` | the confirmation boundary. `Receipts` is **on** by default; `NoReceipts` turns it off for a publisher that has chosen `ConfirmNone` everywhere and wants the round trip back. `ReceiptTimeout` is also go-stomp's wait for a write-queue slot. A receipt-less publication, an `ACK` and a `NACK` wait for room themselves instead, ending with their context, and are refused with `CodeBackpressure` after waiting this long, or at once when the socket has already taken nothing for this long |
| `Prefetch`, `PrefetchBytes`, `ConsumerWindow` | the three halves of the prefetch asymmetry; see "Consume path" |
| `HeartbeatSend`, `HeartbeatReceive` | the `CONNECT` frame's heart-beat pair |
| `DialTimeout`, `Reconnect*`, `NoReconnect` | the dial loop |
| `Metadata` | the mode for metadata the protocol has no place for — which over this protocol is more than over most |
| `Clock` | the clock the driver reads. It is on the **publish path** and that is not incidental: `expires` is absolute and TTL is relative, so every publication with a TTL is arithmetic against this clock |
| `Hooks` | the callbacks |

The DSN scheme is **`activemq+stomp`**:

    activemq+stomp://user:pass@localhost:61613?broker=classic&selector=colour%3D%27red%27

It is **not** `activemq`, which `drivers/activemq` claims, and the reason is
the specification's "never silently substituted": a registry in which one scheme could open
either protocol would make a connection string ambiguous about which capability
table the caller gets, **and the two tables really differ** — there is no native
nack over STOMP and no selector over AMQP 1.0. The `+` is RFC 3986's own
sub-scheme separator and the shared parser accepts it, so `activemq+stomp` reads
as what it is. Registering both modules with one registry is the supported
arrangement, and it is how a deployment moves one application from one protocol
to the other by editing a connection string.

An IPv6 link-local broker takes its zone the way RFC 6874 writes it,
`activemq+stomp://[fe80::1%25eth0]:61613?broker=artemis`, and the driver dials
`[fe80::1%eth0]:61613`. A zone written with a bare `%`, as in
`[fe80::1%eth0]`, is kept as written. An empty zone, or a malformed escape in
one, is a construction error.

The parameters, all optional but `broker`: `addressing` (`fanout` or `queue`),
`host`, `prefix`, `selector`, `verifyqueueaddress`,
`scheduler`, `prioritised`, `deadlettertopic`, `receipts`, `prefetch`,
`prefetchbytes`, `consumerwindow`, `receipttimeout`, `heartbeatsend`,
`heartbeatreceive`, `dialtimeout`, `reconnectbase`, `reconnectmax`,
`reconnectgrowth`, `reconnectattempts`, `noreconnect`, `tls`,
`insecureskipverify`, `insecureplainlogin` and `metadata`. Anything else is a
construction error naming it. **A DSN with a path is refused** rather than
ignored: neither ActiveMQ has virtual hosts, and STOMP's `host` header is a
parameter here because it is not a path either. `Config.DSN()` renders the
configuration with the passcode replaced by the redaction marker and everything
else intact, and the result parses back. An address with a TLS scheme is written
bare with `tls=true`, which is what the scheme meant; a failover list that mixes
TLS and plaintext nodes has no connection-string form, and its addresses are
written as given.

## Known gotchas

### Selectors are the reason this arm exists, and they work on one broker

A `selector` header on `SUBSCRIBE` is a JMS message selector, and it is the one
thing this arm has that the AMQP 1.0 arm does not — an AMQP 1.0 subscription
filter is a filter-set on the link's **source**, which go-amqp exposes no way to
set.

| | Artemis | Classic |
|---|---|---|
| measured | **ignored**: with the subscription named by a fully qualified queue name, the blue message a `colour = 'red'` selector should have excluded **was delivered** | **filters**: the same selector kept the blue message out |
| `FeatureServerFilter` | Unsupported | Native |
| `Config.Selector` | **refused at construction** | accepted |

The refusal matters more than the absence. An FQQN subscription is the **only**
shape this driver's durable shared subscription takes on Artemis, so a caller who
set a selector there would be told nothing and would filter nothing. It is
refused with `ErrUnsupported` naming the two alternatives (`drivers/activemq`
with a queue whose filter `Admin` set, or ActiveMQ Classic) rather than accepted
and dropped. The driver's own conformance harness documents the consequence
honestly, marking `capability/ServerFilter/works` inapplicable on Artemis with
the reason _"measured: Artemis ignores a STOMP `selector` header when the
subscription is a fully qualified queue name, which is the only form this
driver's durable shared subscription takes, so Config.Validate refuses a
selector here and there is nothing to exercise"_ — and a skip is never a pass,
so the claim stays unverified rather than being taken on trust.

### A subscription is not confirmed by the broker

The driver sends its `SUBSCRIBE` without a `receipt`. go-stomp's wait for one
takes no context, so a fetch could not end it at its own deadline, and every
requeue would pay the round trip, because a requeue is a new `SUBSCRIBE`. (With
go-stomp v3.1.5 there was no choice: a receipted `SUBSCRIBE` made it panic.)

What opening a consumer does wait for is go-stomp writing the frame. The library
drops a `SUBSCRIBE` that reaches it while its connection is ending and tells
nobody, and a consumer whose connection dropped as it was made used to
receive nothing from then on, with no error and Health still `Ready`. The open,
or the fetch that re-subscribed, now returns a retryable `Unavailable`, and the
next one subscribes on a new connection.

The broker's own answer comes later, so a destination that does
not exist surfaces on the **first `Fetch`**: the broker sends an `ERROR` frame,
the pump reads it, and the fetch reports `mq.CodeNotFound` **carrying the
broker's own sentence**. On Artemis with auto-creation disabled that sentence is
`AMQ339001 Destination does not exist <name>`, and keeping it is the whole
diagnosis: an `ERROR` frame's `message` header is the only one STOMP offers, so
the alternative — `Unavailable` with the sentence dropped — leaves an operator
with nothing. `TestCriticalRefusedSubscribeReportsNotFound` pins it, and pins it
at **two different moments** (the refusal arriving as the `SUBSCRIBE` is
processed, and at a moment the test picks) because the two orderings take
different paths through the driver and a test that could not choose would be
green about whichever one it happened to get.

### There is no topology frame, in any version of the specification

STOMP can `SEND` to a destination and `SUBSCRIBE` to one. It cannot create one,
delete one, purge one or report its depth — there is no frame for any of it. Both
brokers do those things over interfaces of their own (Artemis's management
address, Classic's JMX and its web console) and **neither is reachable from a
STOMP connection**.

So this backend deliberately does **not** satisfy `mq.AdminBackend`, and
`Client.Admin()` reports `ErrUnsupported` rather than returning a surface that
refuses every call — the core asserts the interface once when the client is built
and records the answer, so a backend that satisfied it and then refused would make
`FeatureAdmin` look available to a caller who asked the client rather than the
table. A compile-time assertion in `admin.go` is what keeps it that way.

What creates topology for these brokers, in the order a deployment should prefer:

1. **`drivers/activemq`'s `Admin`, against Artemis.** It is the broker's own
   management address over AMQP 1.0, and it creates the same names this driver
   derives, because both derive them from `internal/activemq`. The
   `activemq-artemis-stomp` conformance suite provisions exactly this way, which
   is what makes it a test of the addressing rather than of a coincidence.
2. **On ActiveMQ Classic, a `SUBSCRIBE`.** A consumer queue comes into existence
   when a subscription attaches to it and the broker cannot be told not to do
   that without an authorization plugin. It has to exist **before** the first
   publication. `ConformanceHarness` does it explicitly, which is what the specification asks
   of a driver that will not do it implicitly.
3. **The broker's own configuration**, which is what a production deployment
   should be doing anyway.

On Artemis with auto-creation disabled a `SUBSCRIBE` to a destination that does
not exist is refused — which is the honest failure and is what makes the "creates
no topology" claim provable.

The specification marks the two delay mechanisms `(verify)` and says nothing else about this
arm beyond "virtual topics, `client-individual` ack, selectors via typed config".
Both delay claims were verified against containers, and this arm's answer is
simpler than the AMQP 1.0 arm's:

Every "measured" fact on this page was measured against one of the two pinned
images.

### Smaller ones

- **`FeatureRequestReply` is not claimed.** The `reply-to` header is native and a
  temporary reply destination can be created (`/temp-queue/<name>`), but the
  correlation is the core's portable emulation rather than a broker mechanism,
  and the specification forbids advertising one as the other.
- **`Config.Metadata` matters more here than elsewhere.** Over this protocol a
  binary header value, a binary key, a repeated header name and a content
  encoding all have no native place, so the mode is the difference between a
  refusal and an envelope. `MetadataPortableEnvelope` is the answer for a caller
  with any of them. Under it EVERY message is enveloped, and under `MetadataAdaptive` a
  message is also enveloped when its body begins with the envelope's own magic
  (`IQMQ` and a version byte), because this driver's source decides from the
  body. Before both went out natively and the driver's own
  source refused them.
- **Classic does not reorder by priority unless its policy says so, and the
  absence is silent — exactly like the scheduler's.** Classic carries the
  priority header and dispatches in FIFO order unless the destination's policy
  sets `prioritizedMessages="true"`, which the pinned image does not do for
  queues at all. Measured with it off, a high-priority publication arrives
  **after** a low-priority one — so `FeaturePriority` is **withdrawn** on Classic
  unless `Config.Prioritised` says the policy is there. Artemis's queues are
  priority-ordered and the field is ignored there.
- **A de-duplication key is refused on Classic** and carried on Artemis as the
  `_AMQ_DUPL_ID` header. `FeatureIdempotentPublish` is withdrawn on **both**:
  neither broker has a producer epoch or a sequence number, so a retried
  publication is a **second message**.
- **A partition is refused on both**, with `ErrUnsupported` before any I/O, as
  `drivers/activemq` refuses it: neither broker has partitions, and the message
  key travels as the `JMSXGroupID` message group. Up to v1.1.4 the SEND went out
  and the partition was dropped without a word.
- **`Backend.Native()` is the `*gostomp.Conn`**, which is the escape hatch. A
  caller that reaches for it owns what it does with it.
- **go-stomp logs nothing on a connection this driver dials.** Its default is
  Go's `log` package, where it wrote the whole text of an `ERROR` frame that
  ended a subscription, up to v1.1.6. A connection you pass to `OpenWithClient`
  keeps the logger you built it with. If you subscribe on it yourself, give it a
  `ConnOpt.Logger` that drops that text, which can quote a message this driver
  published.
- **Two scenarios must not share a topic on Artemis**, because the derived queue
  name is `<topic>.<subscription>` and an Artemis queue name is unique across the
  whole broker. The harness's topic names carry a nonce for that reason.

## Maturity & tier

See the pinned client version and the module tests when evaluating this driver.

## Driver-specific critical tests

None of these can be provoked from a container, which is why there is an
in-process STOMP 1.2 server (`internal/stompsrv`) and why its seam is the
**socket** rather than the library: go-stomp interposes almost nothing — it is a
frame codec plus one process loop — and every decision this driver has to get
right is a decision about **frames**. A seam above the codec would observe the
driver's own calls, which is the same thing as asserting that the code does what
it does. The server does not route, store, expire, schedule, filter or implement
a virtual topic: modelling the brokers' behaviour would be a second opinion about
the very facts this page records as measured, and the two would drift. One frame
it does refuse: an `ACK` or `NACK` naming a delivery of a subscription it has
unsubscribed. The driver must never send one, so the server records it as a
protocol violation that every test in the module reports, and answers with the
harshest reaction a broker could have, an `ERROR` frame and the socket. Neither
broker's real answer has been measured: Classic may drop the frame silently, and
Artemis may acknowledge the redelivered copy that now holds the identifier. The
server used to accept a settlement naming any identifier, which hid an `ACK`
written after a requeue's `UNSUBSCRIBE`.

- **`TestCriticalRequeueSendsNoNackFrame`** — this page's headline as a test, and
  the assertion is **positive** rather than an absence nobody looked for: after a
  requeue the server must have seen exactly `[UNSUBSCRIBE SUBSCRIBE]` and **no
  `NACK` frame and no `ACK` frame at all**. It would catch the obvious mapping,
  which destroys the message on Artemis while reporting a requeue. It then checks
  the other half of the mechanism — the redelivery arrives marked `redelivered`
  and reports attempt **0**, which is the specification's own value for "the broker does not
  count attempts" — and that `Source.Resets()` is 1, because a deployment that
  cannot see the number cannot see what its nack rate is buying.
- **`TestCriticalSettlementAfterAResetIsRefused`**. An `ACK` identifier
  belongs to the **subscription** that sent it, so after a reset every one of them
  is the broker's again. It holds two deliveries, requeues one and settles the
  other: it would catch a driver that wrote the second `ACK` to a subscription the
  broker has taken back, which on a broker that reuses identifiers settles whoever
  now holds it. It is also what makes the requeue's **cost** a tested property
  rather than a claim.
- **`TestCriticalCancelUnblocksAParkedFetch`**. A push-protocol driver
  buffers, and a fetch that found the buffer empty parks on it, so the **only**
  thing that can wake it is the buffer being closed. It would catch a driver that
  recorded the close and left the buffer alone, which leaves a consumer parked for
  ever and shows the caller a hang rather than an error.
- **`TestCriticalPublicationWithNoReceiptIsAmbiguous`**. A `RECEIPT` is
  the whole of `ConfirmAccepted`, so a receipt that never arrives is the one case
  the specification names ambiguous. It would catch a driver that reported it as a definite
  failure, after which a publisher republishes and the broker holds two with
  nothing reporting a duplicate. No broker will hold a receipt on request.
- **`TestCriticalFailedDeadLetterPublishDoesNotAcknowledge`**, and the
  order is the whole contract. The injected failure is the **ambiguous** half of
  "failed or ambiguous": the dead-letter publication's `RECEIPT` never arrives, so
  the driver does not know whether the dead-letter topic has the message and must
  therefore not destroy the only other copy. It would catch an `ACK` that went
  first or went anyway — which on Artemis loses the message, because a `NACK`
  there acknowledges.
- **`TestCriticalRefusedSubscribeReportsNotFound`** — where a broker's refusal of
  a `SUBSCRIBE` surfaces, at two different moments. It would catch a driver that
  reported `Unavailable` and dropped the broker's own sentence, which is the only
  diagnosis STOMP offers.
- **`TestCriticalConnectionDeathIsRecoveredAndStaleSettlementsRefused`** — the specification's
  reconnection and the staleness as one test, because the second is what makes
  the first safe. It would catch a driver that re-dialled **before** invalidating,
  which leaves a live subscription and a pile of `ack` identifiers belonging to a
  subscription the broker has forgotten.
- **`TestCriticalSinkRecoversAfterTheConnectionDies`** — the **backend's** dial
  loop, which no source exercises any more now that each one owns its socket. A
  publisher never stops reading, so there is nothing for it to deadlock against,
  and this is what holds the backend's connection to the specification's "reconnect with
  backoff". It also pins what the specification allows the publication that met the death to
  report: retryable, or ambiguous, and never a failure a caller can neither
  retry nor reconcile.
- **`TestCriticalAnIdleConnectionsDeathIsNoticed`** — the death **nobody meets**.
  A broker drops a connection nothing is using, so there is no operation to
  report it, no error for the rule table to classify and no event from go-stomp.
  It would catch — and did catch — a client that went on calling itself Ready
  with a dead socket until the next publication, which then failed for a reason
  the library could not even name.

## Choosing between the four combinations

[activemq.md](activemq.md#choosing-between-the-four-combinations) carries the
whole table and the verdict. The short version, from this side:

| Combination | Native features (of the 39) |
|---|---|
| AMQP 1.0 / Artemis | **19** |
| AMQP 1.0 / Classic | **16** |
| **STOMP / Artemis** | **15** |
| **STOMP / Classic** | **13** |

expected answer is **"feature completeness on Artemis, then perf →
AMQP 1.0 default; STOMP kept for Classic"**, and the measurements bear it out.
Four rows separate this arm from the default on **both** brokers and each of
them is on this page: no negative settlement, no attempt count, no binary header
value, and no protocol-level flow control. **One** row goes the other way, and it
goes the other way on one broker only — a working server-side **selector**, which
is measured to filter on Classic and to be ignored on Artemis, and which is the
only thing in the whole family that the default cannot do.

So choose this driver when you are on **ActiveMQ Classic and need a broker-side
filter**, or when STOMP is the only port you are allowed through. Choose
[the AMQP 1.0 driver](activemq.md) otherwise — and in particular whenever you
nack, count attempts, or carry a header that is not text.

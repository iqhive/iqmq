# nats

<!-- Fixed sections per the driver documentation. Every section must be present. -->

**Maturity:** Experimental · **Tier:** 1 · **Module:** `github.com/iqhive/iqmq/drivers/nats` · **Profile:** `core`

## Client & version policy

The native baselines for this driver live in `benchmarks/native-baselines/` and measure the clients below against the harness's `nats` image (`make bench-native CLIENTS="nats"`). A driver number is only comparable with a baseline taken from the same client version, broker version and confirmation boundary, so the pins move together; each baseline's package comment records the settlement boundary it measures as well.

| Baseline | Client | Pinned version | Confirmation boundary |
|---|---|---|---|
| `nats` | github.com/nats-io/nats.go | `github.com/nats-io/nats.go@v1.56.0` | core NATS at-most-once: server round-trip via Flush, no store |

### Verified facts

Checked while building the native baselines; re-verify when a pin moves.

- **delivery guarantee.** Core NATS is at-most-once with no store and no per-message acknowledgement: a publish is only known to have reached the server after a round trip (Conn.Flush), and a subscription that is not connected when a message is published never sees it.
  _Verified against: nats.go v1.56.0 nats.go Conn.Flush; NATS core documentation._
- **max payload.** The server advertises its max_payload in the INFO it sends on connect and the client rejects larger publishes locally with ErrMaxPayload; the default is 1 MiB, so payload limits are a server setting, not a client constant.
  _Verified against: nats.go v1.56.0 nats.go (Conn.MaxPayload, ErrMaxPayload); nats-server default._

## Topic / subscription mapping

| iqmq | NATS Core | Notes |
|---|---|---|
| `Topic` | subject | `/` becomes `.`; `Config.SubjectPrefix` is prepended as a token |
| `ConsumerConfig.Subscription` | queue group | two consumers of one subscription compete; two subscriptions each receive everything |
| `ConsumerConfig.Topic` (pattern) | subject wildcard | `*` matches one token, a trailing `>` matches the rest |
| `Message.Key` | `iqmq-key` header | base64, because a NATS header value is a text line |
| `Properties.ReplyTo` | `Msg.Reply` | the native reply subject, which is what makes request/reply work; mapped like a topic, so `SubjectPrefix` applies |

The subject alphabet this driver will build or accept is letters, digits, `_`,
`-` and `$`, with `.` as the separator. That is the image of the portable
topic grammar under the separator swap, plus the `$` that NATS system subjects
use. Anything else — a space, a control byte, a quote, a byte above ASCII — is
refused **before any I/O**, because a malformed subject does not produce a
rejected publication on this protocol: it produces a malformed frame on a
connection every other publisher and subscriber in the process is sharing.

**The mapping is not injective.** `orders/created` and `orders.created` are one
subject, and no reverse can tell which one was published, so
`DeliveryInfo.Topic` reports the subject the message really arrived on with the
prefix stripped and the separator left as `.`. A deployment
that needs the two to stay distinct uses one spelling.

A publication's topic may never be a pattern: `orders.*` and `orders.>` are
refused when the publisher is constructed. A consumer's topic may be one, and
that is what `FeatureWildcardSubscribe` means here — `ConsumerConfig.Topic`
documents that a driver supporting it accepts its pattern syntax there.

**The reply-to is a topic like any other.** Under `SubjectPrefix` the reply
subject on the wire is the prefixed one, which is where a consumer of the reply
topic listens, so a plain NATS responder that answers with `msg.Respond`
reaches it, and a delivery's `Properties.ReplyTo` is the reply topic with the
prefix stripped, ready to publish to. The wire used to carry the bare topic: a
native responder answered where nobody listened, and a reply topic whose first
token was the prefix came back without it. A reply subject outside the prefix
that is not an inbox (from a requester with no prefix, say) cannot be answered
by a prefixed client, because every topic it publishes to is prefixed.

**An inbox is outside the prefix.** A topic in nats.go's inbox namespace,
`_INBOX.` or the connection's own inbox prefix, is a subject a requester made up
and listens on bare, so no publication, request or subscription prefixes it.
A subscription used to, so a publisher and a consumer of `_INBOX.jobs` under a
prefix never met, and `Backend.Request` did after that, so a request to such a
topic went where no consumer of it listened. So a consumer of an inbox topic
listens outside the prefix: a consumer of `_INBOX.>` receives the inbox traffic
of every deployment on the account, not only its own. `SubjectPrefix` separates deployments by name and
was never a permission boundary; NATS accounts and permissions are.

There is no topology to create and none to delete. A subject exists because
somebody published to it, which is why this driver implements no
`AdminBackend` and `Client.Admin` answers `ErrUnsupported`, and why
`topology/no-hidden-creation` is reported as inapplicable rather than passed.

## Publish path & confirmation boundary

`Publish` maps the message, writes it into the connection's write buffer with
`PublishMsg`, and then applies the confirmation boundary:

| Mode | What it waits for |
|---|---|
| `ConfirmNone` | the publication is in the client's write buffer; nothing may have left the process |
| `ConfirmDefault` / `ConfirmAccepted` | `FlushWithContext`, a PING/PONG round trip, so the server has parsed every byte written before it; a permissions refusal of the subject that is still the connection's last error then is reported (below) |
| `ConfirmDurable` | **refused when the publisher is constructed** |

That is the whole of the confirmation this profile can offer: the server has
seen the message and has already forgotten it. `ConfirmDurable` fails at
construction rather than at the first message, which is the rule, because a
publisher that discovered it later would already have told the application it
was safe to forget the data.

The default therefore costs **one round trip per publication**. A caller who
wants throughput asks for `ConfirmNone`, or publishes a batch: `PublishBatch`
writes every message and confirms all of them with a single flush, so a batch of
a hundred costs one round trip instead of a hundred. That batch is the driver's
own and is not atomic — NATS has no batch verb — which is why
`FeatureBatchPublish` is advertised as `EmulatedVolatile` and not `Native`.
Its result is index-aligned with the batch.

`FlushWithContext` **requires** a deadline. When the caller's context has none,
`Config.FlushTimeout` (10s by default) supplies one; when the caller has a
deadline, the caller's is used unchanged.

A server that refuses a publication for permissions discards it and says so
with an `-ERR` it writes before the PONG of the flush. nats.go records that as
the connection's last error before it reads the PONG, and `ConfirmAccepted`,
`PublishBatch` and `Backend.Respond` then report a definite `CodeForbidden`
when that last error is a new refusal naming the publication's subject. They
used to wait for the PONG alone and return nil for a message the server had
thrown away. What this does and does not promise:

- A nil answer does not prove the server took the message. nats.go keeps only
  the last asynchronous error, so any other one that arrives between the
  refusal and the PONG hides it: a refusal of another subject, a refused
  subscription, a slow consumer, the subscription limit. With several
  publishers refused on different subjects at once, about half the refusals
  went unreported in a test. Health still reports each of them, except on a
  topic named like a JetStream look-up ([Reconnect](#reconnect)).
- A `CodeForbidden` names the subject, not the message. Where permission
  depends on more than the subject, two publications to it can be answered
  differently and the refusal is read as both: with response permissions
  (`allow_responses`) and two concurrent `Respond` calls to one reply subject, a
  delivered reply was reported `CodeForbidden` in a quarter of the rounds of a
  test. A permissions reload in the middle of a flush can do the same. A retry
  of such a reply is refused, so no duplicate follows.
- `ConfirmNone` waits for nothing and cannot see a refusal.

`Backend.Request` reports a refusal of its subject as a definite
`CodeForbidden` too. It used to wait out its context for a reply that could
never come, and was then reported an ambiguous `CodeDeadlineExceeded`, which a
retry loop retries for ever. The driver hears the refusal through its error
handler and ends the request there and then. On a borrowed connection whose
error handler you have replaced since, it hears nothing: the request waits out
its context and then reads the connection's last error, with the limits above.

**A write can wait for the socket.** `PublishMsg` writes into nats.go's 32 KiB
buffer, and once the buffer is full it writes to the socket while holding the
connection's lock. The caller's context does not reach that write;
`Config.WriteTimeout` (10s by default, nats.go's `FlusherTimeout`) bounds it,
where it used to be nats.go's own minute. A server that stays connected but
stops reading therefore holds a `Publish` in any mode, and every other caller
of the connection queued behind the lock, until the write fails after
`WriteTimeout`. What each caller gets then:

- the call whose own `PublishMsg` made the write (a message that takes the
  32 KiB buffer past its limit, in any confirmation mode, in `Publish`,
  `PublishBatch` or `Backend.Respond`): a definite, retryable
  `CodeDeadlineExceeded`, because none of its bytes reached the server as a
  whole message;
- a confirmed publication, a confirmed batch or a reply whose bytes went out
  with its confirmation's write, which is a smaller message under the default
  `ConfirmAccepted`: never the write's own error, which nats.go does not pass
  on. It is an ambiguous error from whatever ends the wait for the PONG (its
  context, `Config.FlushTimeout` or the reconnection), because a message
  ahead of the PING can still have reached the server. `Backend.Request`
  reports even its own write's failure as ambiguous, because it cannot tell
  that from its request having left;
- the callers queued behind it: whatever their own call meets next. In tests
  that was `CodeUnavailable` while the client reconnected, `CodeBackpressure`
  once the reconnect buffer was full, nil for a `ConfirmNone` publication that
  went into that buffer, and an ambiguous error for a confirmation the
  reconnection cut.

The client reconnects after a failed write. nats.go closes the socket when the
write sent part of the buffer, and the driver has it reconnect when a write by
its background flusher fails. That matters on TLS: a write that timed out
before it finished one TLS record leaves a connection that can read but can
never write again, and it used to stay in use until the ping check noticed,
minutes later by default. nats.go reconnects while it holds the same lock, so
a server that accepts the connection and never answers (a paused container
behind a port proxy, say) holds every caller for up to `Config.ConnectTimeout`
on each attempt, whatever their contexts say, for as long as it stays that way.
A connection handed to `OpenWithClient` keeps the bounds and the reconnection
behaviour it was built with.

Per-call publication controls this broker cannot honour are refused before any
I/O with `ErrUnsupported`: `Delay`, `DeliverAt`, `TTL`, `Priority`, `DedupKey`
and `Partition`. Ignoring them is the dangerous alternative — a caller who asked
for a delay and got none has no way to find out, and the message is already
delivered.

`Message` is not retained past `Publish`: header names and values are copied
into the `nats.Header` and the payload is serialised into the write buffer by
the call, so a caller may reuse its buffers the instant it returns.

## Consume path

`OpenSource` opens one `QueueSubscribe` on the mapped subject with the
subscription name as the queue group, and wires the callback into a
`driverkit.PushAdapter` whose capacity is the consumer's prefetch.

NATS delivers by calling the driver and the SPI asks the driver to be called,
so the bounded ring between them is the whole adapter. `Fetch` is one blocking
wait and then a non-blocking drain of everything the ring holds, which is what
makes `FeatureBatchReceive` true; it allocates nothing per fetch.

Blocking in the callback is the backpressure, and on this broker it has a
consequence worth stating plainly: while the callback is parked, nats.go keeps
delivering into the subscription's pending queue, and once that queue passes
`SetPendingLimits` the client **drops** what it cannot deliver and reports a
slow consumer. On an at-most-once broker that is the contract — there is nowhere
to push back to — and it is why the health transition below matters more here
than it would on a broker with flow control.

`Config.PendingMessages` (64Ki) and `Config.PendingBytes` (64Mi) are the limits
every subscription is opened with.

**A subscription the server refuses is refused when the consumer opens.** A
consumer of a topic your permissions do not let you subscribe to fails with a
definite `CodeForbidden`. The server refuses a subscription with an
asynchronous `-ERR`, and the consumer used to open with a nil error and receive
nothing while every publication to its topic went to the other subscribers.
Opening a consumer now flushes once after subscribing, which is where the
refusal shows, so it costs one round trip while the connection is up. While it
is not, the subscription is sent when the connection comes back and a refusal
then reaches health alone; a flush that fails leaves the subscription as it
was.

A consumer the server will not subscribe because the connection already holds
as many subscriptions as it allows (the server's `max_subscriptions`, or the
account's or the user's limit) fails the same way, with a retryable
`CodeResourceExhausted`. It used to open with a nil error and receive nothing,
so everything published to its topic for its queue group was lost while the
application believed its consumer was running. That refusal names no
subscription, and nats.go keeps it as the same error every time: the last
error is the same sentinel, and nothing else nats.go records when it reads the
refusal (no status, no statistic, nothing on the subscription) moves. So the
first refusal after the last error was something else is answered at once,
and after that the driver tells a new refusal from an old one by counting
what its error handler hears. nats.go runs every handler and hook one at a
time on a goroutine of its own, so the count can wait behind a slow one (on a
borrowed connection, the connection's own error handler, which runs after the
driver's, and nats.go's default writes each error to stderr; or
`Hooks.OnReconnect`), or for a CPU on a loaded machine. The driver used to
give the count one more round trip, and a consumer past the limit opened with
a nil error whenever that goroutine was late. Now, from the second refusal
on, every consumer that opens waits while that goroutine is inside one of the
driver's handlers or hooks, then pays a second round trip and 50 ms more for
the goroutine to make its call, until the connection's last error changes (a
reconnection clears it). The 50 ms is timing, not proof: a goroutine kept
from running for longer can still miss a refusal, and every consumer that
opens without being refused in that state pays it. The wait ends at the
context's deadline, or after `FlushTimeout` without one, and a goroutine
still in the driver's handlers then is read as a refusal, which a retry gets
past; if that refusal was real, its count, when it comes, can refuse the next
open once, retryably. A context you cancel ends the wait with its own error.
A consumer you open from inside a handler or hook while the last error was
already such a refusal waits out the bound and is refused, and a callback the
driver does not run (a `ConnectedCB`, or the other NATS driver's handlers on
a connection both use) can still hold the goroutine unseen. A refusal of another
subscription made on the connection at the same moment is read as this one's,
which a retry gets past. On a borrowed connection whose error handler you have
replaced, the driver sees only the first of a run of these refusals.

A consumer of a topic whose subject has more tokens than the server's
`max_sub_tokens` allows fails to open with a definite `CodeInvalidArgument`,
which no retry gets past. The server says so as a permissions violation that
names the subject and no queue group, and the consumer used to open with a nil
error and receive nothing. A refusal of another consumer of the same subject
made at the same moment is read as this one's, which the limit refuses as well.

Only `StartLatest` exists. The broker retains nothing, so `StartEarliest`,
`StartAt` and `StartAtSequence` are refused with `ErrUnsupported` when the
consumer is constructed rather than silently answered with `StartLatest`.

`Close` unsubscribes, wakes a parked `Fetch` with `ErrClosed` and drops whatever
the ring still held. There is nothing to requeue: a message this source holds is
one the server has already forgotten, so the specification's "requeue or abandon" can only be
abandon.

## Ack / nack / extend mapping

**There is none.** `Source.Settler()` returns nil, which is how AckNone
model is declared: the core answers every `Ack`, `Nack`, `Reject` and `Extend`
with `ErrNotSettleable` and never calls the driver.

| iqmq | NATS Core |
|---|---|
| `Delivery.Ack` | `ErrNotSettleable` |
| `Delivery.Nack` | `ErrNotSettleable` |
| `Delivery.Reject` | `ErrNotSettleable` |
| `Delivery.Extend` | `ErrNotSettleable` |
| `DeliveryInfo.Attempt` | `0` — the specification's "the broker does not count attempts" |
| `DeliveryInfo.LeaseExpires` | the zero time — the specification's "the broker grants no lease" |

A delivery is complete the moment the handler has it. A settler whose `Ack`
silently succeeded would be the worse lie of the two available: the caller would
believe a message was safely processed by a broker that had already forgotten
it, and nothing anywhere could tell the difference.

## Ordering

NATS Core delivers one subject's messages **to one subscriber** in the order one
publisher connection wrote them. That is the entire guarantee, and the three
ordering features are three names for it:

| Feature | Level | Condition |
|---|---|---|
| `OrderedGlobally` | conditional | one publisher connection to one subject, delivered to a single subscriber |
| `OrderedByKey` | conditional | there is no key; a key orders only in so far as its messages share a subject |
| `OrderedByPartition` | conditional | there are no partitions; a subject is the only partition there is |

Two things break it and both are ordinary: a **queue group with more than one
member** interleaves across its members, and **two publisher connections** are
not ordered against each other. A deployment that needs order keeps one
publisher connection per subject and one member per queue group — which is the
same trade every broker makes, stated here rather than implied.

## Delays

None. `Delay`, `DeliverAt` and `TTL` are refused with `ErrUnsupported` before
any I/O, and `FeatureScheduledPublish`, `FeatureMessageTTL` and
`FeatureDelayedRedelivery` are all advertised as unsupported.

Delayed redelivery would need a redelivery, and there is none. A caller who
needs any of the three uses `drivers/jetstream`.

## Dead-letter queue

None. There is no settlement, so there is no `Reject` to route and no attempt
count to exhaust; `FeatureDeadLetter` is unsupported.

The core's own dead-letter route (`WithDeadLetter` on a runner) works, and it
needs one thing said about it. It is a publish to another topic followed by a
settlement, and the settlement is a no-op here — so a dead-lettered message is
published to the destination and the original is neither redelivered nor
acknowledged, because it was never redeliverable in the first place.

What is not obvious is how the route is **reached**. `Nack` answers
`mq.ErrNotSettleable` and this broker keeps no attempt counter, so under the
default `OrderingRelaxed` the runner requeues by nack, the nack fails, and the
message is never declared exhausted: nothing is ever dead-lettered. Ask for
`mq.WithOrderingByKey(mq.OrderingStrict)`, which holds the retry in process and
makes the attempt count exact whatever the broker does.

Until the route did not work here at all: this driver's
`Representable` refused every header under `mq.ReservedHeaderPrefix`, which is
all five of the provenance headers the route stamps, and `Encode` dropped
them.

## Headers & limits

NATS headers are an HTTP-like block: `Name: value` per CRLF-terminated line.
That decides what can be carried, and the rules are about framing rather than
taste.

| Rule | Why |
|---|---|
| a name may not be empty, carry a colon, a space, a control byte or a byte above ASCII | the reader truncates at the colon and a CR or LF forges a second header |
| a value must be valid UTF-8 | the block is a text line and the reader is `net/textproto`'s |
| a value may carry no control byte | CR and LF forge a header; the rest do not survive |
| a value may not begin with a space or a tab | the reader eats those after the colon, so the value comes back shorter |

A header that breaks one of them is refused with `ErrUnsupported` under
`MetadataNativeStrict`, dropped under `MetadataLenientDrop` (and counted by
`Backend.DroppedMetadata`), and carried in the portable envelope under
`MetadataAdaptive` and `MetadataPortableEnvelope`. `FeatureBinaryHeaders` is
therefore unsupported and `FeatureNativeHeaders` and `FeatureDuplicateHeaders`
are native.

**Header order is not preserved.** `nats.Header` is a Go map, so the publisher's
ordering is gone by the time the client hands the message over; this driver
decodes the names **sorted**, which is deterministic where a bare map iteration
would give the same message a different order on every delivery.
Duplicate values of one name keep their order.

Everything the specification names that has no native field travels under the reserved
`iqmq-` prefix, which `Headers.Validate` keeps a caller out of and this driver
refuses independently:

`iqmq-key`, `iqmq-id`, `iqmq-content-type`, `iqmq-content-encoding`,
`iqmq-correlation-id`, `iqmq-causation-id`, `iqmq-created-at`,
`iqmq-empty-body`, and `iqmq-env`.

!!! warning "Upgrade producers before consumers"
    A message enveloped by a version of this driver that predates the marker
    carries none, so a `MetadataAdaptive` consumer on the NEW code delivers it
    natively — the envelope's own bytes as the payload — rather than decoding
    it. The pairing that breaks is narrow: a producer that enveloped (either
    `MetadataPortableEnvelope`, or `MetadataAdaptive` with metadata NATS cannot
    carry) read by a `MetadataAdaptive` consumer, for messages published before
    the producers are upgraded. A `MetadataPortableEnvelope` consumer is
    unaffected in either direction, and an upgraded producer is read correctly
    by an OLD consumer, because the old code sniffs the body and the extra
    header is invisible to it. So: producers first, then consumers.

The last is the driver's own: nats.go builds every payload with
`make([]byte, n)`, so a zero-length payload always arrives as an empty non-nil
slice and the nil-versus-empty distinction would be lost in one direction.
Marking the rarer half keeps both, and means a message from a non-iqmq publisher
with no payload decodes as a nil body.

**Limits.** The only limit this driver knows is the server's own `max_payload`,
taken from the INFO on connect, and it is advertised as
`Limits.MaxMessageBytes`; a publication past it is refused with
`ErrMessageTooLarge` before any I/O. Every other limit is left unadvertised —
The specification forbids reading an unadvertised limit as zero, so "we do not know" is a
`Limit` whose `Known` is false. The driver's own bounds are a 1 KiB subject, 64
subject tokens, a 256-byte header name and an 8 KiB header value.

## Reconnect

The client library owns the dial loop, and this driver owns what it means:

- a lost link makes health `Degraded` with the reason (`DisconnectErrHandler`);
- a re-established link makes it `Ready` again and fires `Hooks.OnReconnect`
  with the attempt number (`ReconnectHandler`);
- a connection the server closed for good makes it `Closed`, which is terminal
  in `driverkit.Health`, so a late callback cannot report `Ready` afterwards;
- a **slow consumer** makes it `Degraded` with the subscription's subject and
  queue group in the error (`ErrorHandler`), and increments
  `Backend.SlowConsumers`.

This holds on a connection handed to `OpenWithClient` too, owned or borrowed.
nats.go keeps one handler of each kind, so the driver puts its own in front of
the ones the connection already has, and those still run after it. Before, a
handed-over connection got none of the driver's handlers: a slow consumer, a
lost link and a closed connection never reached health, and
`Hooks.OnReconnect` never fired. A backend handed a connection that is
reconnecting starts `Degraded`, and one handed a closed connection starts
`Closed`. One handed a connection still making its first connection, which
`nats.RetryOnFailedConnect` allows, starts `Degraded` and reports `Ready` once
that connection is up. nats.go reports a first connection to `ConnectedCB`
alone, which has no getter or setter to chain onto, so `Health` reads the
connection's state for as long as nothing else has happened since the backend
opened; the backend used to stay `Degraded` on a working connection until a
later reconnection. A slow consumer on a subscription the backend did not
open, yours or another backend's on the same connection, is not the
backend's: it neither degrades its health nor counts in its `SlowConsumers`.

A refusal for permissions makes health `Degraded` until the next reconnection,
on every client of the connection, whichever caused it. A refused JetStream
look-up does not, one to a subject that ends in `.STREAM.NAMES`,
`.STREAM.INFO.<stream>` or `.CONSUMER.INFO.<stream>.<consumer>`: the JetStream
client that asked goes on without the answer or returns `CodeForbidden`, and
nothing of the Core client's fails. The subject alone decides, so a message
refused on a topic whose subject ends like one is not in health either, and its
`Publish` still returns `CodeForbidden`.

What this leaves on your connection:

- One set of the driver's handlers, in front of yours, serves every backend of
  the driver open on the connection. A backend joins it as it opens, wherever
  it sits behind the JetStream driver's set, and leaves it as it closes. A set
  whose last backend has closed is taken off once it is in front, and the
  JetStream driver's set behind it goes too if its backends have closed. So an
  event passes through at most one set of each NATS driver's handlers, and
  none once their backends have closed, however Core and JetStream backends
  come and go on the connection. Every backend ever opened used to leave four
  forwarders of its own, each calling the one before it, so an event made one
  nested call per backend, and some millions of open and close cycles on one
  connection overflowed the stack of nats.go's callback goroutine, which ends
  the process. A handler you set in front of the drivers' sets hides them from
  the next backend, which puts a new set in front of yours.
- A handler you set afterwards with `SetErrorHandler`,
  `SetDisconnectErrHandler`, `SetReconnectHandler` or `SetClosedHandler`
  replaces the driver's, and health goes blind again. One set afterwards with
  the deprecated `SetDisconnectHandler` never runs, because nats.go calls it
  only when no `DisconnectErrHandler` is set.
- Open and close backends on one connection one at a time. Reading a handler
  and setting its replacement are two calls, so two backends opened at the
  same moment can each read the caller's handler, and the one that sets last
  wins: in a test, 29 rounds in 1,000 left one backend without its handlers.
  The last backend to close puts your handlers back the same way, so a backend
  of the other driver opening at that moment, or a handler you set then, can
  be lost.

That last one is the only place a dropped message surfaces at all: a slow
consumer is invisible to the consuming path, which simply stops seeing messages.
The specification's "background failures surface via hooks and health, not only logs" is not
a formality on this driver.

`Config.ReconnectWait`, `Config.MaxReconnects`, `Config.PingInterval` and
`Config.MaxPingsOut` configure the loop. Nothing is buffered across a
reconnection beyond the client's own reconnect buffer, whose overflow is
reported as `CodeBackpressure`.

## At-least-once window

**There is none, because there is no at-least-once.** NATS Core is at-most-once:
a message is routed to whatever is subscribed at the instant it arrives and is
then gone.

The failure mode of this driver is **loss**, not duplication:

- a subscriber that is not connected when a message is published never sees it;
- a subscriber that falls behind its pending limits has messages dropped by its
  own client;
- a handler that panics loses the message it was holding;
- a publication under `ConfirmNone` that was in the write buffer when the link
  went away was never sent;
- a publication under `ConfirmNone` that the server refused for permissions is
  discarded with nothing on the publishing path to say so.

A publication under `ConfirmAccepted` whose flush fails is **ambiguous** — the
bytes had already left, so the server may have taken them — and is reported that
way (`OpError.Ambiguous`), which is the rule and is the one place this
driver can duplicate: a retry of an ambiguous publication may deliver twice.

That includes a flush the link cuts. nats.go fails every pending flush when the
link drops or the client is told to reconnect, with `ErrConnectionClosed`, even
though the connection is only reconnecting. You get an ambiguous
`CodeUnavailable` while the client reconnects, with `OpError.Retryable` set
because the link is coming back, and an ambiguous `CodeClosed` once the
connection has closed for good. `PublishBatch` reports it for every message its
one flush covered, and `Backend.Respond` reports a cut flush the same way. So
does `Backend.Request` for a request that a forced reconnection or a close cuts
off before its reply arrives, and one that `Backend.Close` ends, which it does
on a borrowed connection too. `Backend.Close` also ends a confirmation flush
still waiting for its PONG on a borrowed connection, with an ambiguous
`CodeClosed` for a publication and a definite one for a `Ping`. Only closing
the connection ended one, so on a borrowed connection whose server had stopped
answering a publication outlived `Close` by up to `Config.FlushTimeout`. A
`Request` the server answers with "no responders" is still a definite
`CodeNotFound`, and one made on a connection
that has already closed is a definite `CodeClosed`, because nothing was
written.

Anything that needs at-least-once uses `drivers/jetstream`.

## Config & DSN

```go
client, err := nats.Open(ctx, nats.Config{
        Addrs:           []string{"nats://broker-1:4222", "nats://broker-2:4222"},
        Name:            "orders-service",
        SubjectPrefix:   "acme",
        PendingMessages: 64 << 10,
        FlushTimeout:    10 * time.Second,
})
```

or from a DSN, once the driver is registered with a `dsn.Registry`:

```
nats://user:password@host-1:4222,host-2:4222/acme?creds=/etc/nats.creds&tls=true&pendingmessages=8192
```

| Parameter | Meaning |
|---|---|
| *path* | `SubjectPrefix` |
| `name` | connection name the server reports |
| `creds` | NATS credentials file |
| `token`, *userinfo* | token or user/password authentication |
| `tls`, `insecureskipverify` | TLS with the platform roots; skipping verification needs `tls=true`. `Config.InsecureSkipVerify` applies to a typed `Config.TLS` as well, on a copy |
| `pendingmessages`, `pendingbytes` | per-subscription `SetPendingLimits` |
| `connecttimeout`, `flushtimeout`, `writetimeout`, `reconnectwait`, `maxreconnects` | the dial, confirmation and socket-write bounds |
| `pinginterval`, `maxpingsout`, `draintimeout` | the connection's own liveness, and nats.go's bound on a drain you start on `Backend.Conn()`; `Close` closes rather than drains |
| `noecho` | do not deliver a connection its own publications |

An unknown parameter is a construction error naming it, and
every credential is a `dsn.Secret`: `Config.String()`, `Config.LogValue()` and
`Config.DSN()` all render the redaction. `Config.Validate()` is pure — it
performs no I/O and never dials — so a typo is an immediate refusal rather than
a five-second timeout.

Authentication that needs a signing callback (NKey, a custom JWT handler), a
custom dialler or a websocket URL is reached through `OpenWithClient`: build the
`*nats.Conn` however the deployment needs and hand it over with an explicit
`driverkit.Ownership`, which says who closes it.

## Known gotchas

1. **`Settler()` is nil.** Every `Ack` returns `ErrNotSettleable`. Code written
   against an at-least-once driver compiles and runs and silently stops
   acknowledging. Check `Capabilities().Has(FeatureExplicitAck)`, or require it:
   `Requirements: []mq.Requirement{mq.RequireAtLeast(mq.FeatureExplicitAck, mq.Native)}`
   fails at construction here, which is the point.
2. **`MaxInFlight` stalls a runner.** Nothing is ever settled, so the in-flight
   count only rises. Leave it unset on this driver until the core's accounting
   treats a non-settleable delivery as terminal.
3. **The default confirmation costs a round trip per message.** `ConfirmNone` or
   `PublishBatch` is what a throughput path wants.
4. **`a/b` and `a.b` are the same subject.** Pick one spelling per deployment.
5. **Header order is sorted, not published order**, and a binary header value is
   refused outright unless you choose an enveloping metadata mode.
6. **A slow consumer loses messages and nothing on the consuming path says so.**
   Watch `Client.Health()` and `Backend.SlowConsumers()`; size
   `PendingMessages`/`PendingBytes` and the consumer prefetch together.
7. **A publisher bound to a wildcard is refused**, and a consumer subscribed to
   `>` receives the whole prefix. Both are deliberate.
8. **The reply subject of a `Request` is the request's own inbox**, so a
   `Properties.ReplyTo` set on a request message is ignored rather than
   honoured.
9. **`Close` does not drain.** It closes every source and sink, then closes the
   connection it owns, and nats.go writes what is buffered before it closes the
   socket. `Config.DrainTimeout` is nats.go's bound on a drain you start
   yourself on `Backend.Conn()`.
10. **`Config.ConnectTimeout` is for each server, not for `Open`.** It bounds
    the dial, and then again the time the server takes to make the connection,
    its TLS and websocket handshakes included. So `Open` with three servers
    that accept the connection and never answer takes three times as long.
    What bounds the whole call is the context you give `Open`. When that ends,
    `Open` ends with the context's own error: `CodeCanceled`, which is not
    retryable, or a retryable `CodeDeadlineExceeded`. The look-up of a host
    name has the resolver's limits in place of `ConnectTimeout`, and the
    context ends it too. A reconnection has the same bounds and belongs to no
    context. A connection handed to `OpenWithClient` keeps the dialler it was
    built with. nats.go sets no deadline on the TLS handshake of a wss://
    address, so on such a connection a server that accepts a reconnection and
    never answers holds every publication and `Close` for as long as it keeps
    the socket open. Give the connection a dialler that sets a deadline on
    each new socket (`nats.SetCustomDialer`): nats.go clears it once it has
    connected.
11. **A TLS handshake the link cuts is retryable; one a certificate refuses is
    not.** nats.go reports every failed handshake as one TLS error. A
    handshake that `Open`'s deadline or `Config.ConnectTimeout` ends is a
    retryable `CodeDeadlineExceeded`, and one the server resets or closes part
    way is a retryable `CodeUnavailable`, as the same cut before TLS is. A
    certificate or a TLS alert either end refuses stays a `CodeUnavailable`
    that is not retryable, and so does a connection the server closes right
    after a handshake that completed, because that is how a proxy refuses a
    client certificate. nats.go says so only in its message, so that one rule
    rests on the message. Every handshake failure used to be the last kind, so
    a caller that retries only what is retryable gave up on a server
    restarting.
12. **With TLS, list more than one server.** A NATS server greets in plaintext,
    before the TLS handshake, and names its cluster's other servers there.
    Anybody on the network path can write that list, so a client that uses TLS
    ignores it (nats.go v1.56.0; the release before dialled what it named, and
    a stranger's server with a good certificate for its own name was sent the
    client's credentials). Such a client learns the cluster's servers from the
    list sent inside TLS: right after it connects to nats-server 2.12 or later,
    and from an older server only when the cluster next changes. So a client
    given one address has nothing to fail over to while it opens. `Open` fails
    if that server is at its `max_connections` or shows a certificate that does
    not name the address, and with an older server a reconnection can have
    nowhere else to go either. The failure at `max_connections` is retryable: a
    `CodeResourceExhausted`, or a `CodeUnavailable` if the server closed the
    connection before the client read why. Put several of the cluster's servers
    in `Config.Addrs`, by the names in their certificates. For servers listed
    by IP address, set `Config.TLS.ServerName` to a name every one of the
    certificates carries.

## Maturity & tier

See the pinned client version and the module tests when evaluating this driver.

## Driver-specific critical tests

| Test | What it holds |
|---|---|
| `TestAckNoneSettlementIsRefused` | every settlement verb reports `ErrNotSettleable`, and `Settled()` stays false |
| `TestSourceHasNoSettler` | the SPI half: the source declares it, rather than the core inferring it |
| `TestQueueGroupsCompete` / `TestFanOutAcrossSubscriptions` | one subscription competes, two subscriptions each receive |
| `TestWildcardSubscription` / `TestWildcardPublishRefused` | a pattern subscribes and reports the resolved subject; a pattern never publishes |
| `TestRequestReply` / `TestRequestWithNoResponderIsNotFound` | native correlation, and the immediate `CodeNotFound` that is its whole advantage |
| `TestRequestOverridesTheCallersReplyTo` | an answer never goes where the requester is not listening |
| `TestAConfirmationFlushTheLinkCutIsAmbiguous` / `TestARequestTheConnectionCutIsAmbiguous` | a flush or a request the link cuts after the write is ambiguous, `Unavailable` while the client reconnects and `Closed` once it has closed |
| `TestARequestOnAClosedConnectionIsDefinite` | a request nats.go refused before writing it stays a definite `Closed` |
| `TestOpenEndsTheDialAtItsContextsDeadline` / `TestCancellingOpenEndsTheDial` / `TestACancelledOpenEndsItsNameLookup` | `Open` against servers that never answer returns as its context ends, at a deadline or a cancellation, with the context's own error, and so does the look-up of a server's name |
| `TestConnectTimeoutEndsAHandshakeNobodyAnswers` / `TestConnectTimeoutEndsAHandshakeThatIsTooSlow` / `TestAReconnectionNobodyAnswersLetsGoAfterConnectTimeout` | a server that accepts a connection and never answers, or whose answers add up to more than `Config.ConnectTimeout`, holds `Open`, and at a reconnection a publication and `Close`, for no longer than that, at a wss:// address too |
| `TestOpensDeadlineDoesNotOutliveOpen` | the connection an `Open` made answers once `Open`'s context has ended and `Config.ConnectTimeout` has passed, before and after a reconnection |
| `TestTheDialerTriesEveryAddressOfAName` / `TestTheAddressesOfANameShareConnectTimeout` / `TestAConnectionHandedOverKeepsItsOwnDialer` | a host name stands for all of its addresses, which share one `ConnectTimeout`, and a connection the caller built goes on dialling through the caller's dialler |
| `TestAServerThatStopsReadingFailsTheWriteAfterWriteTimeout` | a `Publish` to a server that stays connected and stops reading fails after `Config.WriteTimeout`, as a definite `DeadlineExceeded` |
| `TestAWriteThatTimesOutOnTLSDoesNotWedgeTheConnection` | a TLS connection whose write timed out inside a record reconnects, and is usable as soon as the server reads again |
| `TestSlowConsumerDegradesHealth` | the only place a dropped message surfaces |
| `TestSourceFetchIsBoundedByPrefetch` | the ring is a bound, checked at the driver's own seam rather than through the core's |
| `TestBackendCloseUnblocksAFetchNobodyClosed` | the specification's "a backend closes what it opened" |
| `TestKeyAndBodyRoundTrip` / `TestNilVersusEmptyBody` | the observable distinctions over a protocol that has neither |
| `TestUnsupportedPublishControlsRefusedBeforeIO` | five controls refused, and nothing published |
| `TestBorrowedConnectionSurvivesClose` | explicit ownership, both ways |
| `TestAConnectionHandedToOpenWithClientReachesHealth` / `TestABorrowedConnectionReportsASlowConsumer` / `TestABorrowedConnectionOutlivesItsBackend` / `TestAConnectionHandedOverOfflineIsNotReady` | a handed-over connection drives health and the reconnect hook, the caller's own handlers still run, a closed backend hears nothing more, and health starts from the connection's state |
| `TestAClosedBackendIsNotKeptByItsConnection` / `TestAnotherSubscriptionsSlowConsumerIsNotThisBackends` | the handlers left on a borrowed connection keep no closed backend alive, and another subscription's drops are not this backend's |
| `TestBackendCloseEndsARequestOnABorrowedConnection` / `TestBackendCloseEndsAConfirmationOnABorrowedConnection` | `Close` ends a `Request` or a confirmation flush in flight on a connection it does not own, as an ambiguous `Closed` |
| `TestAConnectionHandedOverBeforeItsFirstConnectionBecomesReady` | a backend handed a connection still making its first connection is `Ready` once it connects |
| `TestClosedBackendsDoNotDeepenTheConnectionsHandlers` / `TestASlowConsumerWhileABackendOpensIsNotARace` | backends opened and closed on one connection leave an event no deeper than the backends open, and a slow consumer reported while one opens does not race with it |
| `TestAPublicationThePermissionsRefuseIsForbidden` | a publication or a request the server discards for permissions is a definite `Forbidden`, a request ends when the refusal arrives, and a stale refusal is not read as a new one |
| `TestHealthHearsNoRefusalOfAJetStreamLookUp` | health stays `Ready` after a refused look-up of a JetStream client on the connection, behind any API prefix or domain, and not after a refusal of another request or of a message |
| `TestASubscriptionThePermissionsRefuseIsForbidden` | a consumer of a topic the server will not let it subscribe to fails to open with a definite `Forbidden` |
| `TestASubscriptionTheServerRefusesForItsLimitIsResourceExhausted` | a consumer past the connection's subscription limit fails to open with a retryable `ResourceExhausted` at every attempt, dialled or handed over, and one opened once a subscription has closed receives |
| `TestASubscriptionPastTheLimitIsRefusedWhileTheCallbacksAreBusy` | the same refusal at every attempt while nats.go's callback goroutine is held by a borrowed connection's own error handler or by `Hooks.OnReconnect`, and a consumer opened once a subscription has closed opens at the first attempt and receives |
| `TestALimitRefusalWhileABackendOpensIsNotACrash` | subscription limit refusals on a borrowed connection while backends open and close on it neither race with the opening nor end the process |
| `TestASubscriptionWithMoreTokensThanTheServerAllowsIsInvalidArgument` | a consumer of a subject with more tokens than the server's `max_sub_tokens` fails to open with a definite `InvalidArgument`, and one within the limit receives |
| `TestATLSHandshakeTheLinkCutIsRetryable` | a TLS handshake a reset or `Open`'s deadline ends is retryable, and one a certificate refuses, or the server closes once it is done, is not |
| `TestATLSClientDialsNoServerNamedOnlyInThePlaintextGreeting` | a server added to the plaintext greeting of a TLS connection is never dialled and never sees the credentials, at the first `Open` and at a reconnection |
| `TestAServerAtItsConnectionLimitIsRetryable` | `Open` refused with the server's `maximum connections exceeded` is a retryable `ResourceExhausted`, with and without TLS |
| `TestAReplyToUnderTheSubjectPrefixIsAnswered` / `TestANativeResponderAnswersAPrefixedReplyTo` / `TestTheReqReplyPackageWorksUnderASubjectPrefix` / `TestAReplyToTooLongForThePrefixIsRefused` | the reply-to is a topic under the prefix, for an iqmq responder and a native one |
| `TestAnInboxNamedTopicUnderAPrefixArrives` / `TestARequestToAnInboxTopicIsNotPrefixed` | an inbox topic maps to one subject on both sides, for a request too |
| `TestTypedInsecureSkipVerifyIsHonoured` | a typed `Config` skips verification as its DSN does, without writing to the caller's `tls.Config` |
| `TestDecodeIsDeterministic` | one message decodes to one header order, every time |
| `FuzzNATSSubjectMapping` | no input produces a subject that breaks the protocol or becomes a wildcard |
| `FuzzNATSHeaders` | everything `Representable` accepts survives nats.go's own header decoder byte for byte |
| `FuzzNATSDSN` | a DSN the parser accepted is a configuration `Validate` accepts and renders without its credential |

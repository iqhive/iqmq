# jetstream

<!-- Fixed sections per the driver documentation. Every section must be present. -->

**Maturity:** Experimental · **Tier:** 1 · **Module:** `github.com/iqhive/iqmq/drivers/jetstream` · **Profile:** JetStream

## Client & version policy

The native baselines for this driver live in `benchmarks/native-baselines/` and measure the clients below against the harness's `nats` image (`make bench-native CLIENTS="jetstream"`). A driver number is only comparable with a baseline taken from the same client version, broker version and confirmation boundary, so the pins move together; each baseline's package comment records the settlement boundary it measures as well.

| Baseline | Client | Pinned version | Confirmation boundary |
|---|---|---|---|
| `jetstream` | github.com/nats-io/nats.go | `github.com/nats-io/nats.go@v1.56.0` | JetStream PubAck from a file-backed stream (R1) |

### Verified facts

Checked while building the native baselines; re-verify when a pin moves.

- **per-message TTL and schedules.** The client exposes per-message TTL as the Nats-TTL header (jetstream.MsgTTLHeader) and message schedules as a schedule header taking an @at timestamp, an @every duration or a cron expression, gated by StreamConfig.AllowMsgSchedules; TTL needs a 2.11+ server and schedules a 2.12+ server, and the harness pins nats 2.14.6.
  _Verified against: nats.go v1.56.0 jetstream/message.go:210,220-232 and jetstream/stream_config.go:219; conformance/harness/images.go._
- **deduplication and progress.** Publish deduplication uses the Nats-Msg-Id header (jetstream.MsgIDHeader) against the stream's duplicate window, and a consumer extends its ack wait with Msg.InProgress rather than a lease API.
  _Verified against: nats.go v1.56.0 jetstream/message.go:169,390._

## Topic / subscription mapping

| iqmq | JetStream | Notes |
|---|---|---|
| `Topic` | subject inside `Config.Stream` | `/` becomes `.`; `Config.SubjectPrefix` is prepended as a token |
| `ConsumerConfig.Subscription` | durable pull consumer | two consumers of one subscription compete; two subscriptions each receive everything |
| `ConsumerConfig.Topic` (pattern) | the consumer's `FilterSubjects` | `*` matches one token, a trailing `>` matches the rest |
| `ConsumerConfig.Prefetch` | `MaxAckPending` **and** the client's `PullMaxMessages` | the same number, which is what makes the prefetch a real bound |
| `ConsumerConfig.AckDeadline` | `AckWait` | `Config.AckWait` (30s) when the consumer names none |
| `Message.Key` | `iqmq-key` header | base64, because a NATS header value is a text line |
| `Properties.ReplyTo` | `iqmq-reply-to` header | not `Msg.Reply`: a JetStream publish takes that subject for its own ack, and an async publish refuses one; the header carries the reply topic under `SubjectPrefix`, except an inbox (`_INBOX.`), which stays bare as the Core driver writes it |
| `DeliveryInfo.Attempt` | `NumDelivered` | the server's own count, which starts at 1 |
| `DeliveryInfo.Sequence` | the stream sequence | always set; it is also what the stale-ack guard is keyed on |
| `DeliveryInfo.Source` | the stream name | |

The subject alphabet this driver will build or accept is letters, digits, `_`,
`-` and `$`, with `.` as the separator — the image of the portable topic
grammar under the separator swap, plus the `$` that NATS system subjects use.
Anything else is refused **before any I/O**, because a malformed subject does not
produce a rejected publication on this protocol: it produces a malformed frame
on a connection every other publisher and subscriber in the process is sharing.

**The mapping is not injective.** `orders/created` and `orders.created` are one
subject, so `DeliveryInfo.Topic` reports the subject the message really arrived
on with the prefix stripped. A deployment that needs the two to stay distinct
uses one spelling.

A publication's topic may never be a pattern. A consumer's topic may be one, and
that is what `FeatureWildcardSubscribe` means here.

### The stream, and who creates it

`Config.Stream` is the one piece of topology JetStream really has, and
**`Config.ManageStream` is off by default**: the specification forbids a driver from
provisioning topology behind the caller's back, so a client whose stream does not
exist fails at `Open` with `CodeNotFound`. A deployment that wants the driver to
own the stream says so, and then gets the stream the configuration describes
(`StreamSubjects`, `Storage`, `Replicas`, `MaxAge`, `MaxMsgs`, `MaxBytes`,
`MaxMsgSize`, `DuplicateWindow`).

A `DuplicateWindow` left at zero is two minutes, or `MaxAge` when that is
shorter, as the server itself chooses. The server refuses a window longer than
`MaxAge`, so under `ManageStream` `Validate` refuses one too, with
`CodeInvalidConfig`. The driver used to send two minutes whatever `MaxAge`
said, and a managed stream with a shorter `MaxAge` failed to open with
`CodeUnknown`. The server cannot turn a stream's `AllowMsgSchedules` off either,
so `DisableSchedules` on a managed stream that already allows schedules leaves
the flag where it is and only stops this client writing them; reopening such a
stream with it used to fail the same way. To find the flag, `Open` reads the
stream's info first in that configuration, so the user then needs permission
for `$JS.API.STREAM.INFO.<stream>` as well as for creating and updating it; a
refusal there fails `Open` with a definite `CodeForbidden`.

`ManageStream` needs either a `SubjectPrefix` or an explicit `StreamSubjects`.
The guess that suggests itself — `>`, every subject — is not merely broad:
JetStream **refuses** a stream that captures every subject unless it is also
created with `NoAck`, which would discard every acknowledgement this profile
exists for.

A publication to a subject the bound stream does not capture is refused with
`ErrTopicNotFound` when the publisher is opened. That is not fussiness: under
`ConfirmNone` the publication is a core publish with no reply subject, so the
server drops it and tells nobody. The subject list is read at
`Open`; a stream reconfigured underneath a running client is not noticed until
the next one.

**The stream's retention decides the history and fan-out claims**, read at
`Open` as the subject list is. Limits retention, the default and what
`ManageStream` creates, keeps a delivered message until a limit removes it, so
`FeatureReplay`, `FeatureSeekByTime`, `FeatureSeekBySequence` and
`FeatureFanOut` are native. Interest retention removes a message once every
consumer that had interest in it has acknowledged it, and stores none that no
consumer filters, so a subscription from the earliest message, a time or a
sequence reads only what the stream still holds, and the three history claims
are conditional, with that as the note. Work-queue retention removes a message
once it is acknowledged, lets only one consumer filter a subject, and takes
only a consumer that starts at the first message. There `FeatureReplay` is
conditional (a subscription from the earliest message reads what the queue
still holds, and nothing acknowledged is re-read), a start at a time or a
sequence is refused, so the two seek claims are withdrawn, and a second
subscription of a topic is refused, so `FeatureFanOut` is withdrawn too. The
claims used to be native on every stream. A consumer the server refuses for
work-queue retention fails to open with a definite `ErrUnsupported`, where it
was `CodeUnknown`, so on a work-queue stream a consumer opens only with
`Start: mq.StartEarliest()`, which is what `iqmq sub --start earliest` asks
for.

**A JetStream API request the server refuses for permissions fails with a
definite `CodeForbidden`.** Binding or creating the stream at `Open`, and
creating or binding a durable when a consumer opens, are requests to `$JS.API.`
subjects (or the ones `Config.Domain` or `Config.APIPrefix` name). A user who
may not publish there gets an `-ERR` and no reply, so each request used to wait
out `Config.PublishTimeout` and fail with a retryable `CodeDeadlineExceeded`,
and a retry loop retried a permissions problem for ever at that cost an
attempt. The driver ends the request when it hears the refusal. Under
`Config.Domain` the server whose domain it is maps the request to its
`$JS.API.` subject before it checks permissions, and any other server (a leaf
node connected to that domain's hub, say) checks the subject as the client
wrote it, and the driver listens for the refusal each one sends. On a server
that does not own the domain, `$JS.API.` is its own API, so a refusal there
of another request for a stream of the same name does not end this one. On a borrowed
connection whose error handler you have replaced, it hears nothing: the
request waits out its bound and then reads the connection's last error, which
a later asynchronous error can hide.

### Durable consumer names

A subscription maps to a durable named `Config.ConsumerPrefix` + the sanitised
subscription + a short hash of the filter — `iqmq-billing-1f3k9z`. The hash is
not decoration: a JetStream durable is per `(stream, filter)`, so the same
subscription name used on two topics has to be two durables, or the second would
inherit the first's ack floor and skip messages. Every byte
JetStream refuses in a name is mapped to `-`, and an over-long name is cut. When
either changes the name, the original subscription is folded into the hash too, so
`billing.v1` and `billing-v1` stay two durables; a name that needed neither keeps
the durable it always had.

An existing durable's own configuration wins, which is what a durable
subscription means. Opening a consumer creates its durable and never updates
one: when the durable is already there with any other configuration, the
server refuses the create and the open binds to the durable as it stands. So
the consumer's `AckDeadline` and `Prefetch` (the durable's `MaxAckPending`),
`Config.AckWait`, `Config.MaxDeliver` and `Config.ConsumerInactiveThreshold`
shape a durable only when this driver makes it, and a `BackOff`, a
`MaxDeliver` or any other setting an operator gave the durable stays. The open
used to create or update the durable, and the server takes an update whenever
the deliver policy is the durable's own, so every open replaced the
operator's settings with the driver's. A `MaxDeliver` poison-message guard was
gone, and two deployments of one subscription with different settings
rewrote the durable at each other's every open. To change a durable, edit it
with the subscription's consumers stopped (see
[Known gotchas](#known-gotchas), 14), or delete it, which drops its position,
and let the next open make it again. A new `Prefetch`, for example, reaches
an existing durable as `nats consumer edit <stream> <durable> --max-pending
<prefetch>`, and a new `AckDeadline` as `--wait <duration>`.

A create the server refuses for permissions becomes a lookup too, with a wait
of its own, so a user who may read a durable but not create one binds to the
durable an operator made. The refused create used to use up the whole
`Config.PublishTimeout` and leave the lookup none, so the consumer failed to
open although its durable was there. With no durable to bind to, the consumer
fails to open with the refusal. Binding reads the durable
(`$JS.API.CONSUMER.INFO`), so a user who may create a durable but not read
one cannot open a subscription whose durable is already there with other
settings: the open fails with the lookup's refusal.

The source then works to the durable it is bound to, not to what it asked for.
It reads the durable back after the create or lookup and adapts to these
settings:

| The durable's | What the source does |
|---|---|
| `AckWait` | a delivery's lease, the longest `Extend` and the stale-ack guard below use it, because that is when the server redelivers |
| `BackOff` | each delivery's lease, longest `Extend` and guard follow its own step (below) |
| `MaxAckPending` | the token table has a slot for each, because that is how many deliveries the server leaves outstanding. An unlimited one bounds nothing on the server, so the table keeps the prefetch's size (plus a small headroom) and is the bound itself: a delivery that finds it full holds up the consume callback until a settlement frees a slot, as a full ring does (see [Consume path](#consume-path)) |
| `MaxRequestBatch` | each pull asks for no more messages than it, when it is below the prefetch. The ring and the token table keep their sizes |
| `MaxRequestExpires` | each pull waits no longer than it, when it is below the client library's 30s. The library's heartbeat is half the expiry, so after a reconnection a callback held up by a full ring re-pulls more often, and each re-pull widens the window the consume path counts against the leases (see [Consume path](#consume-path)) |
| `MaxRequestMaxBytes` | nothing: a pull asks for no byte limit, which it never refuses |
| `MaxDeliver` | the delivery with that number is a message's last. The consumer hands it out even when its lease is over, unless it closes first (see [Consume path](#consume-path)). Messages the consumer cannot decode never hold its window for good, because the server gives each one up after that many deliveries (see [Dead-letter queue](#dead-letter-queue)) |
| `DeliverPolicy`, `ReplayPolicy`, `InactiveThreshold`, `Description`, `Metadata`, a pause | nothing: they are the server's to act on |

Before the pull limits were followed, a durable with a `MaxRequestBatch`
below the prefetch, or a `MaxRequestExpires` below 30s, had every pull
refused ("Exceeded MaxRequestBatch of 2"): the consumer opened and received
nothing, and a degraded health was the only sign. Each consumer's pull loop
keeps a pull waiting at the server, so a `MaxWaiting` below the number of
consumers of the subscription leaves the ones past it with nothing.

These settings no source can consume from correctly, and a durable that has
one is refused with `CodeInvalidConfig` naming it, and left as it is. Edit or
delete the durable, or name another subscription:

| The durable's | Why it is refused |
|---|---|
| `AckPolicy` other than explicit | the server cannot change it, and under `AckPolicy` all one ack settles every delivery before it as well, including the ones a handler is still working on and the ones another consumer holds, while under none the server counts a message settled when it sends it |
| `FilterSubject` or `FilterSubjects` other than the topic's one subject | the name hashes the filter, so only a durable someone made under that name by hand can have another, and bound to it the topic's handlers received and acknowledged another topic's messages |
| `HeadersOnly` | every message would reach its handler without its body and be acknowledged |
| `PriorityPolicy` with `PriorityGroups` | the server refuses a pull that names no priority group, and this driver names none |
| `MaxRequestExpires` below 1s | the client library makes no pull that short |
| a `DeliverSubject` (a push consumer) | this driver pulls. It failed with `CodeUnknown` |

A durable with a `BackOff` (one an operator made; this driver never sets one)
is timed by it instead of by `AckWait`, which the server sets to the first
step. The server redelivers delivery n of a record `BackOff[n-1]` after it was
sent, and every delivery past the end of the list gets the last step, so each
delivery's lease, its longest `Extend` and its guard follow its own step.

## Publish path & confirmation boundary

| Mode | What it waits for |
|---|---|
| `ConfirmNone` | nothing: a **core** publish to a stream-bound subject, with no reply subject asked for |
| `ConfirmDefault` / `ConfirmAccepted` | the stream's **PubAck** |
| `ConfirmDurable` | the stream's **PubAck** — the same round trip |

On this broker "accepted" and "durable" are the same boundary, because the
PubAck is sent after the message is committed to the stream's storage. That is
why `ConfirmDurable` is **not** refused here — the Core driver refuses it at
construction — and why `FeatureDurableConfirm` is a native claim.
It is withdrawn, with `FeatureDurableStorage`, when the
bound stream is **memory-backed**: a stream that loses everything on the next
restart cannot support a durability claim, and a program that requires one fails
at construction instead.

`ConfirmNone` costs no round trip and reports nothing. The message still reaches
the stream — the subject is bound to it — but a failure is invisible, which is
what the mode means.

Per-call controls:

| Control | Answer |
|---|---|
| `DedupKey` | `Nats-Msg-Id`, de-duplicated inside the stream's `Duplicates` window |
| `TTL` | `Nats-TTL` in whole seconds, rounded up. **Conditional**: a 2.11+ server and a stream created with `AllowMsgTTL`. Below one second it is `CodeInvalidArgument` before any I/O |
| `Delay` / `PublishOptions.DeliverAt` | a `Nats-Schedule` control message. **Conditional**: a 2.12+ server, `AllowMsgSchedules`, and a stream that stores the schedule (see [Delays](#delays)) |
| `Priority` | `ErrUnsupported` before any I/O |
| `Partition` | `ErrUnsupported` — a subject is the only partition there is |

The controls are written as the server's own headers rather than through the
client library's `PublishOpt` functions, so that all three publication paths
carry them identically: a `ConfirmNone` publication is a core publish and never
sees a `PublishOpt`, and a caller who asked for de-duplication has no way to tell
which path its message took.

**A TTL is how long the message stays deliverable, in whole seconds.** The
server reads `Nats-TTL` in whole seconds and truncates a fraction, so the driver
rounds up: 1.5s is written as 2s, and the message lives at least as long as you
asked. The server refuses a TTL below one second, and the driver refuses it
first with `CodeInvalidArgument`, on every path; a `ConfirmNone` publication sent
with one used to be accepted by `Publish` and never stored. With `Delay` or
`DeliverAt` the TTL counts from when the schedule fires: it travels as
`Nats-Schedule-TTL` on the schedule's control message, and the server writes it
as `Nats-TTL` on the message it generates. It used to travel as the control
message's own `Nats-TTL`, so a TTL shorter than the delay expired the schedule
before it fired and the publication was never delivered, and a longer one left
the delivered message with no TTL.

`PublishBatch` publishes every message asynchronously — bounded by
`Config.PublishAsyncMaxPending` — and waits for every PubAck, so each message of
a batch is exactly as durable as a single publication and the result is
index-aligned with the batch. It is **not atomic**: JetStream's atomic batch is a
stream flag this driver does not set, which is why `FeatureBatchPublish` is
`EmulatedDurable` rather than `Native`.

`PublishAsync` costs **no goroutine per message**, which the specification forbids outright.
The JetStream client reports every asynchronous publication through two
connection-wide callbacks that carry the `*nats.Msg` the publication was made
with, so the backend keeps a map from that pointer to the publication and
resolves each one from the client's own reply goroutine. A
publication still outstanding when the publisher closes reports
`CodeSettlementUnknown`, which is the truth: the message had left and its PubAck
had not arrived.

A PubAck gets `Config.PublishTimeout` to arrive. One that does not, with the
link still up (a reply lost across a cluster leader change, say), is reported
to the callback as an ambiguous `CodeDeadlineExceeded` and its place in
`PublishAsyncMaxPending` is given back. Without the bound the callback waited
for the publisher's close. The client library reports that timeout while it
holds its own publisher lock, and a callback that published again from there
would wait for that lock for ever. So those callbacks, and only those, run on a
goroutine of the backend's that exists only while one of them is waiting.

**A publication the server refuses for permissions is a definite
`CodeForbidden`.** Per-subject publish permissions can refuse a subject the
bound stream captures, and the server then discards the publication with an
`-ERR` and sends no PubAck. `Publish`, `PublishBatch` and `PublishAsync` used
to wait out `PublishTimeout` and report an ambiguous `CodeDeadlineExceeded`: a
message the server threw away reported as one the stream may hold, which an
outbox or a retry loop resends for ever. The driver hears the refusal through
its error handler and answers every publication waiting on that subject there
and then, an asynchronous one's callback on a goroutine of the backend's own
rather than on nats.go's callback goroutine. Only a refusal of the subject a
message went to answers it: a scheduled publication goes to a schedule
subject of its own, and a refusal of its topic's subject leaves it to its
PubAck. On a borrowed connection whose error handler you have replaced since,
it hears nothing: a synchronous publication or a batch waits out its PubAck and
then reads the connection's last error, which holds one error, so a later
asynchronous error hides the refusal, and an asynchronous publication stays an
ambiguous timeout. The refusal names the subject, not the message, so where
permission changes in the meantime (a reload) a publication can be read as
refused because another one to its subject was.

**Every asynchronous path copies the payload.** `nats.go` appends the payload to
its own write buffer inside `PublishMsg`, so the first attempt never aliases the
caller's slice — but the JetStream client *retains* the `*nats.Msg` and
republishes it on a "no responders" retry and after a reconnection, and a retry
that read the caller's slice would put whatever the caller wrote next on the
wire. `Backend.AsyncBodyCopies` counts them. A synchronous
publication retains nothing and copies nothing.

`FeatureReceipts` is native: a receipt carries the stream sequence, the
confirmation boundary (always `ConfirmDurable`, because that is what a PubAck
*is* here), the confirmation time and `<stream>:<sequence>` as the identifier.
A scheduled publication's receipt carries the boundary and the time and no
sequence or identifier. Its PubAck is the schedule's, which the server removes
when it fires, storing the message it delivers under a sequence of its own, so
the receipt used to name a message no consumer is handed.

## Consume path

`OpenSource` creates or binds the subscription's durable **pull** consumer and
starts the client library's `Consume` loop, whose callback pushes into a
`driverkit.PushAdapter` sized at the consumer's prefetch.

The prefetch is a real bound on this broker rather than a client-side buffer,
because it is three numbers at once: the ring's capacity, the client's
`PullMaxMessages`, and the consumer's `MaxAckPending`. Blocking in the callback
therefore stops the **server**, not just the client.

All consumers of one subscription share its durable, and so that one
`MaxAckPending`. A consumer that holds as many messages as it allows leaves the
others with nothing: with slow handlers until it has worked through them, and with
a handler that hangs until the server takes the messages back, which is after one
`AckWait` for the handler's own and [later for those waiting behind
it](../concepts/acks-and-leases.md#the-wait-for-a-worker-counts-too). Where several
consumers share a subscription, raise the durable's `MaxAckPending` to the sum of
their `Prefetch` ([Durable consumer names](#durable-consumer-names) has the
command).

The callback blocks only for deliveries that are still live or a message's last.
When nobody has fetched for a lease, the server sends every record again, and
each redelivery supersedes the copy waiting in the ring. A ring full of copies
that were superseded, or whose lease ran out there, is emptied of them before the
callback waits for room, so the redeliveries take their place. Last deliveries
stay in the ring, because no redelivery follows them.

The callback also waits when the token table is full, which happens on a
durable with an unlimited `MaxAckPending` once the caller holds the prefetch.
It used to nak the delivery, and the server sent it straight back, tens of
thousands of times a second. The client library counts a message off only once
the callback returns, so a waiting callback stops it pulling, unless it
reconnects or its consume loop pulls again (see the stale-ack guard below). The
wait ends when a slot is freed, when the source closes (the message is naked if
its lease still runs), or when the message's lease reaches the stale-ack guard,
unless this is its last delivery. A message given up that way is not naked,
because the server may already have sent it to another consumer, and it counts in
`Backend.SupersededDeliveries`.

`Fetch` is one blocking wait, then a non-blocking take of everything the ring
holds — which is what makes `FeatureBatchReceive` true — and then one filter.
The filter is not optional. `MaxAckPending` counts unacknowledged **messages**,
so a record whose lease keeps expiring while nobody settles it is delivered again
and again and every copy lands in the ring behind the first. Handing the caller
the oldest would be handing it a delivery the driver already knows is dead: its
settlement is refused with `ErrLeaseLost` and the handler's work is thrown away.
A delivery whose token went stale while it waited is dropped here, and
`Backend.SupersededDeliveries` counts them. So is one whose lease ran out while
it waited, because the settler would refuse it for the same reason. A deployment
that sees that counter climb raises `AckWait`.

**The last delivery of a message is handed out late instead.** After `MaxDeliver`
deliveries the server sends a message to nobody, so without this copy it would be
lost. Your handler, or your `Receive`, may then get a message whose `LeaseExpires`
is in the past. `Ack`, `Nack()` and `Extend` fail with `mq.ErrLeaseLost` then, but
`Reject` still copies it to `Config.DeadLetterTopic`, unless an `Ack` or a `Nack()`
of the same delivery has failed first. The server does not send it again, so what
your handler does with it is final. On a stream with work-queue or interest
retention the original stays in the stream. One that still waits here when the
consumer closes reaches no handler.

A handler that hangs for longer than `MaxDeliver` leases can leave many of these
behind. The server no longer counts them and sends others in their place, so about
three prefetches wait in the consumer, or about five if its connection comes back
meanwhile. What comes after them is late as well, until the backlog is gone or the
handlers have caught up. They catch up where `Prefetch` × the time a handler takes ÷
the concurrency stays below `MaxDeliver` × `AckWait`. With the default prefetch and
lease, a `MaxDeliver` of 1 and 1 worker, that is anything faster than 230ms a
message. `mq.WithLeaseExtension` avoids all this on a durable the driver made.

All four start positions exist: `StartLatest` is `DeliverNew`, `StartEarliest` is
`DeliverAll`, `StartAt` is `DeliverByStartTime` and `StartAtSequence` is
`DeliverByStartSequence`. A start sequence of zero is refused — JetStream stream
sequences begin at 1. The policy only decides where a consumer with **no
committed position** begins; a durable that already has an ack floor resumes from
it.

A consumer whose pattern also matches `Config.ScheduleSubject`'s tree is
refused. Under an empty `SubjectPrefix` that is `>` and `*.*.*.*`, for example,
and `*.*.*.1`, which matches every client's first schedule. A JetStream
consumer has no negative filter, so the alternative is handing the caller the
driver's own schedule control messages as though the application had published
them.

**A consumer whose subscription or pull the server refuses is refused when it
opens.** The consumer subscribes to an inbox of its own and asks for messages
with a pull request to `$JS.API.CONSUMER.MSG.NEXT.<stream>.<durable>`. A pull
your permissions do not let you publish, or an inbox they do not let you
subscribe to, fails the open with a definite `CodeForbidden`. A subscription
the server will not make because the connection already holds as many as it
allows (the server's `max_subscriptions`, or the account's or the user's
limit) fails it with a retryable `CodeResourceExhausted`. The server refuses
each with an asynchronous `-ERR` and keeps the connection, so the consumer used
to open with a nil error and receive nothing, with health `Degraded` as the
only sign, while the durable's messages went to its other consumers or waited.
Opening a consumer now flushes once after the subscription and the first pull,
which is where a refusal shows, as `drivers/nats` does for a subscription, with
its limits: it costs one round trip while the connection is up, and none while
it is not (a refusal then reaches health alone); a subscription limit refusal
names no subscription, so nats.go keeps it as the same error every time and
after the first one every consumer that opens pays more (below) until the
connection's last error changes; and on a borrowed connection whose error
handler you have replaced, the driver sees only the first of a run of them.
nats.go records nothing else when it reads the refusal (no status, no
statistic, nothing on the subscription), so the first refusal after the last
error was something else is answered at once, and after that the driver
counts the refusals in its error handler, which nats.go runs one at a time
with every other handler and hook on a goroutine of its own. The count can
wait behind a slow one (on a borrowed connection the connection's own error
handler, and nats.go's default writes each error to stderr; or
`Hooks.OnReconnect`), or for a CPU on a loaded machine. It used to get one
more round trip, and a consumer past the limit opened with a nil error
whenever that goroutine was late. Now the open waits while that goroutine is
inside one of the driver's handlers or hooks, then pays a second round trip
and 50 ms more, up to the context's deadline or `PublishTimeout` without one.
The 50 ms is timing, not proof: a goroutine kept from running for longer can
still miss a refusal, and a consumer that opens without being refused in that
state pays it. A goroutine still in the driver's handlers when the wait ends
is read as a refusal, which a retry gets past, and if that refusal was real,
its count can refuse the next open once, retryably. A context you cancel ends
the wait with its own error. A consumer you open from inside a handler or
hook while the last error was already such a refusal waits out the bound and
is refused, and a callback the driver does not run (a `ConnectedCB`, or the
other NATS driver's handlers on a connection both use) can still hold the
goroutine unseen.
Neither refusal names the consumer, so another consumer opened on the
connection at the same moment can be refused for it: one past the limit
(retryable, which a retry gets past), or one the same permissions refuse.

`Close` does four things in an order where each depends on the one before: it
sets the closing flag (which ends a callback's wait for a token slot), closes
the ring (which wakes a parked callback), **drains**
the client library's own buffer so that what it had already fetched reaches the
callback and is naked, and then naks every delivery the token table still calls
active — which is the ring's leftovers *and* everything the source handed the
core that was never settled. None of these naks a message whose lease has
reached the stale-ack guard, because the server may already have sent the
record to another consumer and the nak would make it deliverable again under
that consumer's handler. It comes back when the server's lease ends instead,
unless that was its last delivery. The sweep of the token table counts it in
`Backend.StaleSettlements`, and the callback counts one it drops before the ring in
`Backend.SupersededDeliveries`. Abandoning instead would lose nothing, because
the server redelivers after `AckWait`, but on a thirty-second default it is the
difference between a restart that resumes and one that appears to hang.

The drain is bounded by `Config.DrainTimeout`, and `Backend.Close` starts every
source's drain before it waits for any, so they run together under one
`DrainTimeout`. On a server that has stopped answering a drain waits for that
bound, or for nats.go's own 10s flush when it is shorter, and `Backend.Close`
used to close the sources one after another: a process shutting down through a
partition with 20 consumers waited over three minutes.

`Client.Close` closes its consumers one after another before it closes the
backend, so each consumer's close still waited out its own drain. The backend
implements `mq.ClosingBackend`, and `Backend.BeginClose`, which `Client.Close`
calls first, starts every consumer's drain and sets one deadline for them all,
`DrainTimeout` from then: the consumers' closes after it wait for the drains
together. A consumer opened while the client closes, after that call, is held
to the same deadline although its drain starts only when it closes. A consumer
whose drain has started still hands out what it had already received, then
answers `ErrClosed`, and naks every message that reaches it after, as a closing
one does, while what its handlers hold can still be settled until it closes.
nats.go still reconnects meanwhile, because those closes need the connection,
so a publication made during a reconnection still waits for its PubAck up to
`Config.PublishTimeout`, as before. `Client.Shutdown` drains its consumers
side by side, and calls `BeginClose` once every handle's own shutdown has
returned and the publishers have shut down. A shutdown can return at its bound
with the driver still closing that handle's source or sink; `Backend.Close`
then follows once those closes have ended. Behind a consumer still draining
under a longer bound another caller gave it, the publishers stay open until
that drain has ended, is stuck or has been cut short by a `Close`, and
`BeginClose` comes only then.

**One window a `Close` cannot reach.** A pull consumer's request is outstanding
for a whole batch, and `nats.go` drops what arrives after it unsubscribes, so
messages the server had already put on the wire towards the dying subscription
are never seen by the driver and cannot be naked. They wait out their lease: at
most one batch per close, stalled for at most one `AckWait`, never lost —
at-least-once is the server's. `nats-server` then advances the consumer's ack
floor over such messages once its pending set empties, so a handful can be
accounted for at the broker without this client settling them at all.
A deployment that closes consumers often and cannot afford
the stall lowers `AckWait`.

## Ack / nack / extend mapping

| iqmq | JetStream |
|---|---|
| `Delivery.Ack` | `+ACK` — a publish to the delivery's reply subject, or a request/reply round trip under `Config.DoubleAck` |
| `Delivery.Nack()` / `Nack(NackRequeue())` | `-NAK` |
| `Nack(NackDelay(d))` | `-NAK {"delay":<d>}` — the server holds the message; nothing is held in this process |
| `Nack(NackDrop())` | `+TERM` — destructive, which is why the specification makes it something a caller has to write |
| `Delivery.Reject()` / `Nack(NackDeadLetter())` | a durable publication to `Config.DeadLetterTopic`, **then** `+TERM` |
| `Delivery.Extend(by)` | `+WPI` — the server resets the redelivery timer to `AckWait` from now (to the delivery's `BackOff` step on a durable that has one). A `by` longer than that is refused with `InvalidArgument`, because `+WPI` cannot grant it and the message would come back at the end of the lease |

`Config.DoubleAck` decides the positive boundary. Without it the ack is a publish
and the call returns as soon as it is in the write buffer, so a link that dies
immediately afterwards leaves the message redeliverable — which is at-least-once
behaving as advertised. With it the ack is a request and the call returns only
once the server has recorded it, at the cost of one round trip per message.

An `Ack` under `Config.DoubleAck`, or a `Reject`, given a context that has
already ended writes nothing, because nats.go sends no request under one. It
fails with the context's error, which is definite, and the delivery stays
settleable. It used to be reported ambiguous, and the core then took the
delivery's outcome as unknown for good.

### A stale ack must not settle a redelivery

This is the part worth reading the source for, and the specification makes the unguarded
behaviour a **disqualifier**.

JetStream acknowledges by **reply subject**, and `nats-server`'s `AckExplicit`
path deletes its pending entry for the message's *stream sequence* without
looking at which delivery the reply subject came from. So the reply subject of a
delivery whose lease expired still works: acking it acknowledges the record that a
*later* delivery now owns, the holder of that later delivery never sees a
redelivery, and nothing in the client or the server reports the loss.

This driver refuses that ack. Every delivery takes a slot in a
`driverkit.TokenTable`, and the source keeps an index from stream sequence to
token: when a record is delivered again, the previous delivery's slot is released
— which bumps its generation — and a settlement carrying the old token reports
`ErrLeaseLost` before anything reaches the wire.
`Backend.StaleSettlements` counts the refusals.

The index sees a redelivery only when the server hands it back to the same
source. Two consumers of one subscription are two sources on one durable, and
the server gives a redelivery to whichever pull request is waiting, so the
consumer holding the expired delivery may never see it. Its late ack then
settles the delivery the other consumer holds, and if that one is requeued the
message is gone. So every delivery also carries a local lease: the durable's
`AckWait` (or its `BackOff` step for the delivery) from its arrival, moved by
each successful `Extend`. An ack, a nak, a
`+TERM` or the `+TERM` after a dead-letter copy is refused with `ErrLeaseLost`,
and nothing is written, once the lease is within a guard of ending. The copy that
a `Reject` makes of a message's last delivery is the exception ([Dead-letter
queue](#dead-letter-queue)). The guard is a fifth of the lease and never more than
500ms. It covers the time the delivery took to arrive and the time the settlement
will take to reach the server: refusing a little early costs a redelivery, and
accepting late costs the message. A delivery whose lease runs out in the fetch ring
is dropped there, unless it is the message's last ([Consume
path](#consume-path)).

The arrival is the earliest moment the message can have reached the client
library, which is not always when the consume callback is handed it. nats.go
hands a subscription's messages over one at a time, so a message that arrives
while the callback is blocked (on a ring full of live deliveries, or on the
PubAck of an undecodable message's dead-letter copy) waits in the library with
the server's lease already running. Its lease starts that much earlier: the
callback counts the time it spent on the messages that can have been ahead of
it, and starts counting again after a pause of 50ms, when the library was
waiting for a message rather than holding one. That is also the delivery's
`ReceivedAt`. The pause cannot tell the library waiting from the process
standing still: when a CPU quota throttles the process for 50ms or more
between two callbacks while messages wait in the library, the count starts
again too, and the message handed over next reports a lease that ends later
than the server's by as long as the callbacks before the pause took. In a test
that stopped the process for 60ms at random moments, about one stop in 25
landed there. Losing a message this way takes a long block, a throttle at that
moment, and an ack that arrives after the server's lease has ended while
another consumer holds the redelivery. A delivery whose lease ran out in the
library is dropped before it reaches the ring and counted with the superseded ones,
unless it is the message's last.

How many can have been ahead of it is nats.go's pull accounting. The library
asks for at most a prefetch more than it has counted off, and counts a message
off only once the callback returns, so at most the prefetch less one are ahead
of a message arriving. At a prefetch of one that is none: the next message is
not asked for until the callback returns, so a long wait for a token slot does
not cut the lease of the message pulled after it. The library also asks for a
whole prefetch again, without counting what it holds, at every reconnection, at
every missed heartbeat its consume loop reports (a reconnection during a block
re-arms the heartbeat check, which then fires every 30 seconds while the
callback stays blocked) and at a change of the consumer's leader, where it
sets its count to zero and so forgets what it already holds. Each of those
adds a prefetch to the count, so more than two prefetches can queue behind one
long block. The reconnections are read off the connection itself, so a
connection handed to `OpenWithClient` is counted the same way. A missed
heartbeat counts even when its re-pull never reached a consumer: during a
JetStream outage the library misses one every 30 seconds and the server answers
each re-pull with a 503, which the library reports without correcting its own
count, and the driver cannot tell those re-pulls from ones the server took.

The library never takes such a request back. When one expires it asks again for
what the request still wanted. So the count stays up for as long as the consume
loop runs, and a long callback (a wait for a token slot, a dead-letter PubAck)
can cut the lease of more messages than it held up.

On a durable that the driver made and that has no `MaxDeliver`, that is all it
costs. The `MaxAckPending` there is the prefetch, so the server sends no more
however much the library asks for. On a durable whose `MaxAckPending` is above the
consumer's prefetch (an operator made it, or the prefetch has been lowered since)
or has no limit, the extra messages queue in the library with their leases running.
Two reconnections used to stop a consumer there, with the default lease and
prefetch, a `MaxAckPending` of 1000 and a handler that takes 50ms: every message
reached its handler with its lease spent, every ack was refused, and the backlog
stood still until the source was reopened.

So on such a durable the driver starts a new consume loop once messages have
waited in the library for half a lease. After a single event it waits until a
message would spend its lease in the library and the ring, because up to there a
loop that stays loses nothing. And it goes sooner, after a quarter of a lease,
where a new loop costs next to nothing: when at least as many messages wait at
the server as the library has asked for, the `MaxAckPending` has room for them
all, and no other consumer of the durable gets any.

The new loop asks for one prefetch, and the count starts again with it. It
starts once the old one has handed over everything it held, so what the library
had already received stays in order. It has a cost of its own:

- What the old loop held can still be late: its lease ends before the consumer
  has it, and the server sends it again. In tests with those settings, that was
  about 590 of 3,000 messages sent at once after 8 or more reconnections, and
  about 900 while somebody subscribed to every inbox. With no `MaxAckPending` the
  server sends everything the library has asked for at once, and about 2,300 were
  late after 20 or more reconnections.
- What the server sends to a loop as it ends can reach nobody. Such a message
  comes out of its place and as a second attempt, up to one lease later, as it
  does at a `Close`. In a cluster more messages are on their way at any moment,
  and a server with gateways or leafnodes can send to a loop that has gone for up
  to two seconds. While somebody subscribes to every inbox (`nats sub ">"` does),
  the server goes on answering the old loop's requests until they expire, for up
  to 30 seconds.
- **With a `MaxDeliver` of 1, a message that reaches nobody is lost.** It has used
  its one attempt, so the server does not send it again. In the same tests that
  was one of the 3,000 at most, and up to about 590 while somebody subscribed to
  every inbox. What the old loop held is not lost, but it can reach your handler
  too late to be acknowledged ([Consume path](#consume-path)): up to about 580 of
  the 3,000, or about 2,300 with no `MaxAckPending`. Leave `MaxDeliver` unlimited,
  which is the default, or set it to two or more.

Reconnections while a backlog is being handled cost less. In 2,000 tests with a
backlog of 3,000, handlers that took 40ms to 60ms and a reconnection every 5 to
20 seconds, 1,890 had no late or lost message. The others had 82 on average, and at
most 363.

A `MaxAckPending` of at most twice a consumer's `Prefetch` avoids all of this for
that consumer, however many others share the durable, because `Run` and the ring
then have room for every message the server sends:
`nats consumer edit <stream> <durable> --max-pending <number>`. With a
`WithMaxInFlight` below the `Prefetch` it is one `Prefetch` plus that number. The
driver reads the limit when a consumer opens, so reopen the consumers after you
change it.

For two consumers that is the sum of their `Prefetch`. For three or more the sum
is higher, and a consumer whose connection has come back can still be sent part
of the others' share. In tests with three to eight consumers of 128, about 710 of
3,000 messages were late at worst, and about 820 while somebody subscribed to
every inbox. A smaller `Prefetch` makes that rarer.

A handler that hangs is another reason for a new loop. After a reconnection the
library asks for a prefetch every 30 seconds while the callback stays blocked, and
the server has one for it each time: the same messages again once their leases are
over or, after their last delivery, others. So the driver starts a new loop, at the
same cost, if the callback still waits with the same message as such a request runs
out. With a `MaxDeliver` it does so on its own durables too. A consumer then holds
about five prefetches at most, however long the handler hangs, and one more for
each time its connection comes back again within those 30 seconds.

Slow handlers cost deliveries with no reconnection at all, wherever the
`MaxAckPending` is above one consumer's prefetch. That includes the sum for
several consumers. The server sends a consumer more than it has fetched, and the
rest waits ahead of it in the library and the ring, where nobody extends the
leases. Every lease that ends there uses up a delivery. With a `MaxDeliver`, your
handler can then see a message for the first time when the lease of its last
delivery is over, and can no longer acknowledge it: 293 of 600 in a test with a
`MaxAckPending` of 1000, a `MaxDeliver` of 5 and 1 worker that took a second for
each.

Without a reconnection or a `Close`, every message reaches its handler in `Run`
on its first delivery while *ahead* × the time a handler takes ÷ the concurrency
stays below the lease by at least a second, and by at least the time a handler
takes. *Ahead* is the most that can wait ahead of one consumer's run:

- `MaxAckPending` minus `WithMaxInFlight`, as long as the `MaxAckPending` is no
  more than `Prefetch` and `WithMaxInFlight` together.
- 2 × `Prefetch` above that, because the driver then counts a whole prefetch in
  the library, however few messages wait there.

`WithMaxInFlight` is the `Prefetch` unless you set it lower. A concurrency above
it counts as that number. With a lease of 30 seconds, the default prefetch of 128
and no `WithMaxInFlight`:

| `MaxAckPending` | Consumers | Ahead | Fast enough |
|---|---|---|---|
| 128, as the driver makes it | 1 | 0 | any speed up to the lease, and any at all with `WithLeaseExtension` |
| 256, the sum of two prefetches | 2 | 128 | 1 worker each at 220ms a message, or 5 at a second |
| 257 or more | any | 256 | 1 worker each at 110ms a message, 3 at 300ms, or 9 at a second |

Where the handlers are slower than that, lower the `Prefetch`, raise the
concurrency or lengthen the durable's `AckWait`. Two things still use up a
delivery. A consumer that closes gives back what it holds. And each reconnection
can cost one for what was on its way to the consumer or waited in the library,
which is seldom more than a `Prefetch`.

A message on its last delivery is lost if it still waits in the consumer when that
closes, or if the connection breaks while the message is on its way. In a test
with a `MaxDeliver` of 1, a consumer that ended its run and then closed lost 128 of
600 messages, which had arrived while the run finished. With a `MaxDeliver` of 2 it
lost none.

The count costs no memory of its own. The source keeps one duration (8 bytes)
for each callback it is counting, never more than the count, and drops the
oldest of them while the ones after them still add up to the longest lease a
delivery can have (the `AckWait`, or the longest `BackOff` step): a message
behind those is past its lease whatever came before them. The ring that holds
them doubles as it fills, so it is up to twice the most callbacks it has held
at once, and it keeps that size after a pause. So the memory follows the
longest run of callbacks without a pause, not the events. It used to be the
whole count, taken at the next callback however few there had been: a prefetch
of durations for every event, which at `MaxPrefetch` and a missed heartbeat
every 30 seconds came to 90 MiB a day for each source.

`Extend` is checked against the lease itself and not the lease less the guard,
because the core's lease scheduler asks one lead before the deadline and a lead
shorter than the guard would otherwise lose every long handler's lease. The
lease it records runs from just before the `+WPI`, so it never ends after the
one the server grants. Once the lease has ended `Extend` is refused too: a
`+WPI` restarts the timer of whichever delivery owns the record now, and moving
this delivery's lease with it would let its late ack through.

`TestStaleAckWouldOtherwiseSettleTheRedelivery` reaches past iqmq through
`Delivery.Native()` and makes the ack the guard refuses, so that the guard has
something to be measured against; `FuzzNATSStaleAck` holds the invariant over
every interleaving with a model beside it; and the broker-version matrix checks
the guard on 2.10, 2.11, 2.12 and 2.14, because it is the *server's* behaviour
that makes the guard necessary.

## Ordering

JetStream stores one subject's messages in the order the stream accepted them,
and a single consumer of a subscription sees them in that order. That is the
whole guarantee, and the three ordering features are three names for it:

| Feature | Level | Condition |
|---|---|---|
| `OrderedGlobally` | conditional | one publisher, one subject, one consumer of the subscription |
| `OrderedByKey` | conditional | there is no message key; a key orders only in so far as its messages share a subject |
| `OrderedByPartition` | conditional | there are no partitions; a subject is the only partition there is |

Three things break it and all three are ordinary: **two publishers** are not
ordered against each other, a **subscription with two consumers** interleaves
across them, and a **nack** puts a message behind the messages that followed it.
A deployment that needs order keeps one publisher per subject and one consumer
per subscription — the same trade every broker makes, stated here rather than
implied.

## Delays

Two different things, and only one of them is version-gated.

**Delayed redelivery** is native and unconditional: `Nack(NackDelay(d))` is
`-NAK {"delay":<d>}`, the server makes the message deliverable again when the
delay is up, and nothing is held in this process. This is the one a retry policy
uses.

**Scheduled publication** is conditional. `Delay` and
`PublishOptions.DeliverAt` are written as a `Nats-Schedule: @at <timestamp>`
control message on `Config.ScheduleSubject`'s tree, with the topic's subject as
the `Nats-Schedule-Target`; the server generates the application's message on
that subject when the schedule fires. It needs a **2.12+** server and a stream
created with `AllowMsgSchedules`, and the claim is read off the stream this
client is bound to rather than off a version string. The timestamp keeps its
fraction of a second, which RFC 3339 allows and the server parses, so a
publication is not delivered before the time it names; in whole seconds it
fired up to a second early.

The schedule tree is a **sibling** of the topic tree and not a child of it —
`iqmqsched.<stream>.>` — so a wildcard subscription under `SubjectPrefix` cannot
receive the control messages, and the stream's name is part of the root because
JetStream refuses two streams in one account whose subjects overlap.
When the driver manages the stream it adds the tree itself;
when the caller supplies `StreamSubjects` or provisions the stream, give the
tree the entry `iqmqsched.<stream>.>`. Each client writes its schedules two
tokens under the root, `iqmqsched.<stream>.<token>.<n>`, with a random token of
its own so that two clients on one stream do not overwrite each other's
schedules, and `<n>` counting up from 1. Any entry that captures all of those
works, `iqmqsched.<stream>.*.*` too. A stream that does not capture them
withdraws the claim, because a control message the stream does not hold is a
schedule that never fires. That includes `iqmqsched.<stream>.*`, which was
enough before v1.0.7 and used to keep the claim while every schedule went to a
subject the stream does not capture, and an entry naming one value of `<n>`.

A schedule in the past is refused with `CodeInvalidArgument`: a caller who asked
for a delay and got none has been told something untrue about when its message
becomes visible.

**A pending schedule is a stored message.** The stream keeps it until it fires
only as it keeps any other message, so the stream's shape decides what happens
to it:

| The stream | What happens to a pending schedule | What the driver does |
|---|---|---|
| `AllowMsgTTL`, with or without a `MaxAge` | `MaxAge` would remove it like any other message, and a `Delay` or `DeliverAt` further away than `MaxAge` used to be acknowledged and never delivered | the control message carries `Nats-TTL: never`, which `MaxAge` passes over, so a `MaxAge` an operator adds after `Open` does not reach it either. The server takes the header off the message it fires, which keeps only the TTL you asked for and the stream's `MaxAge` from when it fires. A stream the driver manages always asks for `AllowMsgTTL` |
| `MaxAge`, no `AllowMsgTTL` | nothing can keep it past `MaxAge` | `Limits.MaxDelay` is `MaxAge` less 1s, and a schedule further away is refused with `ErrUnsupported` before any I/O, by the core and by the driver's sink. A `MaxAge` of 1s or less withdraws the claim |
| `MaxMsgs` or `MaxBytes` | it counts against the limits like any message, and a stream with schedules discards its oldest message first (the server refuses schedules with `DiscardNew`). Once the stream reaches a limit while the schedule waits, the schedule is older than what came after it and is evicted first | the claim is kept, and its note says so. The publication was acknowledged, nothing reports the eviction, and the message is never delivered. Give such a stream room for its turnover during your longest delay |
| interest retention | the server stores a message only when a consumer filters its subject, and no consumer may filter the schedule tree, so it stores no schedule at all | the claim is withdrawn, and `Delay` and `DeliverAt` are refused with `ErrUnsupported` before any I/O |

The margin under `MaxAge` is the server's. The schedule is due when `MaxAge`
removes it, and the server's scheduler runs on a timer it never sets less than
250ms ahead, then sends the fired message through the stream's own ingest, so
it can fire after the removal. On a stream with a `MaxAge` of 2s and no TTL, a
`Delay` of exactly 2s fired 1 time in 20 on nats-server 2.15.2, and 4 in 80
and 36 in 80 on 2.14.6 (bursts and a steady stream). 2s less 50ms fired every
time in most runs but only 1 time in 5 in one run on each server; 2s less 100ms
and anything shorter fired every time, 80 in 80 on 2.14.6 under load. 1s is ten times that and four times the scheduler's floor,
and it leaves `DeliverAt` some room for the clock difference between client and
server, since the server reads the time on its own clock.

A bound per subject (`MaxMsgsPerSubject`) does not reach a schedule, because
every schedule has a subject of its own. Every other fact is read when the
client opens: a stream an operator changes to interest retention, or to a
`MaxAge` without `AllowMsgTTL`, is seen at the next `Open`. A consumer whose
pattern reaches the schedule tree is still refused on a stream that withdraws
the claim, because another client, an older version among them, may still
write schedules there.

Pending schedules kept past a `MaxAge` cost the server some work. Every age
check walks the stream from its first message and steps over each one it
keeps, and the check runs as often as every 250ms while messages expire.
50,000 pending schedules on a stream with a `MaxAge` of 1s took 1.9% to 2.2% of
a core while idle (two measurements on 2.15.2), against 0.1% on a stream with
no `MaxAge`, where no age check runs and the header costs nothing. The cost
grows with the number pending.

## Dead-letter queue

`Reject()` publishes the message to `Config.DeadLetterTopic` and **then**
terminates the original. The order is the whole of it:

1. `js.PublishMsg` to the dead-letter subject — a **durable** publication that
   returns after the stream has committed the copy, not a core publish that
   returns from the write buffer;
2. only once that PubAck is in hand, `+TERM` on the original.

Once the lease of a message's last delivery is over, the server has given the
message up, and there is nothing left to terminate. A `Reject` that comes later
still makes the copy, and sends no `+TERM`.

A backend with **no** dead-letter subject configured answers `Reject` with
`ErrUnsupported` and settles nothing, which is the rule. `FeatureDeadLetter`
is therefore **conditional** on every client, and the note says which side of the
condition this one is on.

The copy carries the original's payload and caller headers unchanged, minus the
server's own `Nats-` headers, plus three reserved ones: `iqmq-dead-letter-from`
(the subject it was rejected from), `iqmq-dead-letter-attempt` (the delivery
count) and `iqmq-dead-letter-reason` (`NackOptions.Reason`). The specification makes `Reason`
local diagnostics "unless the driver documents that it transports it"; this
driver documents that it does, on this route only, because a dead-letter queue
with no reason in it is the one place the diagnosis is worth the bytes. The
three are always this hop's: a message that was a dead-letter copy already and
is rejected again with no reason carries none, where it used to carry the
earlier hop's.

**A message the consumer cannot decode is the one message the driver
dead-letters on its own.** That is a plain body arriving at a
`MetadataPortableEnvelope` consumer, or an envelope a `MetadataAdaptive`
consumer refuses, and the application never sees it. With
`Config.DeadLetterTopic` set, the driver publishes a raw copy there in
`Reject`'s order (the PubAck first, then `+TERM`), with
`iqmq-dead-letter-reason` set to `undecodable: ` and the decode error, so the
original does not come back and the messages behind it keep arriving. Health
stays as it was and `Backend.DeadLettered` counts it. The message is held to its
lease as a delivery is: one whose lease ran out before the copy, or while the
copy was being stored, is left to come back rather than terminated, because the
`+TERM` would land on whichever delivery owns the record now, and
`Backend.StaleSettlements` counts it. The consume callback waits for the copy's
PubAck, and the messages behind it in the client library wait with it, for
`Config.PublishTimeout` or until the message's lease reaches its guard,
whichever is sooner, unless the server refuses the copy (below) or
`Backend.Close` runs first. A copy not confirmed by then is reported to health and
`Backend.ConsumeErrors` as a copy that could not be stored. It may have been
stored all the same, so the original, which comes back, can be copied twice.
With no dead-letter topic, or when the copy cannot be stored, the driver
reports the failure to health and `Backend.ConsumeErrors`, and sends `-NAK`
with a delay that brings the message back a second after its lease (the
consumer's `AckDeadline`, or `Config.AckWait`). The `-NAK` keeps the same
guard: one whose lease has run out is not written, and
`Backend.StaleSettlements` counts it. `MaxDeliver` is unlimited by default, so
the message goes on coming back for ever unless you set `Config.MaxDeliver`.

That second is for the other consumers of the durable. A consumer with a
prefetch of one asks again as soon as it has given a message back, and nats.go
renews that request every 30 seconds, or every `MaxRequestExpires` of the
durable where that is shorter. The server serves the oldest request first, so a
message that came back as a request was about to end went to the consumer that
had given it back, and one that could have read it got nothing. For the same
reason a message stays away until a second after the end of a pull where its
lease and the second would bring it back in the pull's last five seconds: with
a lease of 28 or 29 seconds it comes back after 31 seconds, and with 59
after 61.

**A message's last delivery is copied however late it is**, because the original
does not come back. No `+TERM` follows a late copy, and `Backend.DeadLettered`
counts it. The callback waits for the PubAck for `Config.PublishTimeout` or for a
whole lease, whichever is shorter. So while the dead-letter stream does not answer,
each of these messages holds up the ones behind it, for 10 seconds at the defaults.
If the copy cannot be stored, the message is lost.

**Messages a consumer cannot decode add up against any prefetch.** JetStream
keeps a naked message pending while it waits, so each one holds a slot of the
durable's `MaxAckPending`, which is the prefetch on a durable this driver made.
One stops a consumer with `Prefetch: 1`, and 128 stop a consumer with the
default prefetch, however far apart they were published. Set `DeadLetterTopic`
if your producers can write messages this consumer cannot read.

When such messages hold every slot, the consumer says so. Health goes
`Degraded` with a `CodeResourceExhausted` that is not retryable and names the
remedies, and `Receive` returns that error instead of waiting, so `Run` ends
with it. Before, the consumer received nothing more and only the decode error
in health showed it. The driver drops and acknowledges nothing. To get the
consumer going again:

- set `Config.DeadLetterTopic` and open the consumer again, or
- delete the messages, or give the durable a `MaxDeliver` or a larger
  `MaxAckPending`. A consumer that is still open goes on by itself once a slot
  is free.

The driver first makes sure that no other consumer of the durable wants the
messages, in two steps:

1. It waits until each message has failed three times at this consumer, and
   asks the server whether the window is full
   (`$JS.API.CONSUMER.INFO.<stream>.<durable>`, at most once a lease). An
   account that may not ask gets the decode errors in health and no more, until
   it may and the connection has come back once.
2. The consumer stops asking. Its last requests run out in 30 seconds, or in the
   durable's `MaxRequestExpires` where that is shorter, and then it waits for one
   round, which is as long as the messages stay away and three seconds more. If
   another consumer asks in that time, the server hands it the messages, and this
   one goes on. If the first message to come after the round is one of them
   again, `Receive` returns the error.

At the default `AckWait` the error comes 126 seconds after the messages did: 62
for the three failures, 30 for the requests, and a round of 34. At any other it
takes three leases and 36 seconds, and up to 18 seconds more where the messages
stay away until a pull has ended. On a durable with a `BackOff` list the steps
of the list count and not the lease, so steps of 1, 5 and 60 seconds make it
102. Health reports the decode error for all that time. A message that gets a
slot somebody has freed meanwhile comes late: at the end of the round, or, when
the server sent it as the requests ran out, a lease later on its second
attempt.

With a dead-letter topic set, a message counts when the server refuses its copy
or no stream takes it, and the error carries that reason. A message whose lease
ran out while it waited behind refused copies counts with them. When a copy
fails in passing, for a timeout or a lost connection, the count starts again,
because the next copy may be stored. A durable with a `MaxDeliver` never
reports a full window: the server gives each message up after that many
deliveries.

When consumers share a durable, the count also starts again each time the
server has handed another of them a message. So a consumer that cannot read
what another one can stays open for as long as the other one asks for messages,
whatever the `MaxAckPending`, the prefetch and the lease. It still ends where
nobody else asks: in a rolling deployment, the last consumer of the old version
ends if no consumer that can read the new messages opens within those 126
seconds. The driver cannot tell a message that was lost with a connection from
one that another consumer got, so a reconnection can start the count again too.

If two or more consumers of a durable cannot read the messages, and no consumer
can, the full window is never reported. While one of them asks for nothing,
another gets the messages, and the first has to start its count again. `Receive`
goes on waiting there, and `Backend.ConsumeErrors` goes on rising. At least one of
these consumers is `Degraded` with the decode error at any time. With fewer slots
than consumers, one that has had none of the messages for a minute can read
`Ready`.

A durable whose `InactiveThreshold` could run out in a round reports no full
window either. That is one under 98 seconds at the default `AckWait`, and
`Config.ConsumerInactiveThreshold` sets it. nats-server 2.10 deletes a durable
that nobody has asked for that long, pending messages or not, and the
subscription's position goes with it. So the consumer goes on asking, `Receive`
waits, and health reports the decode error.

**A dead-letter copy the server refuses for permissions is a definite
`CodeForbidden`.** A deny rule on the dead-letter subject, a permissions reload
or an account export that leaves it out makes the server discard the copy with
an `-ERR` and send no PubAck. `Reject` used to wait out `Config.PublishTimeout`
and report an ambiguous `CodeDeadlineExceeded`, which left the delivery
unsettleable until its lease ran out, and an undecodable message held up every
message behind it for the same wait at every redelivery. The driver now
answers when it hears the refusal: `Reject` fails with `CodeForbidden`, nothing
is terminated and the delivery can still be acked or nacked, and an
undecodable message is reported to health as `CodeForbidden` and naked with a
delay, as any copy that could not be stored is. A copy still waiting for its
PubAck when `Backend.Close` runs is ended there with `CodeSettlementUnknown`,
because the dead-letter subject's stream may hold it, and the original is not
terminated. A refused copy has the limits of a refused publication (see
[Publish path](#publish-path-confirmation-boundary)): on a borrowed connection
whose error handler you have replaced, the copy waits out its PubAck and then
reads the connection's last error.

**On a stream with interest retention a copy needs a consumer of the
dead-letter topic first.** The server stores a message there only when a
consumer of the stream filters its subject, and sends the PubAck either way.
With no consumer of the dead-letter topic yet, which is the usual state when
one is opened only when someone looks, the copy was acknowledged and never
stored, the original was terminated, and the message was in neither place.
Before its first copy the driver finds the stream that captures the dead-letter
subject, the bound one or another. If that stream has interest retention, the
driver lists its consumers before each copy, and sends the copy only when one
of them filters the subject. When none does, `Reject` fails with a definite
`CodeNotFound`, nothing is terminated and the delivery stays settleable, and an
undecodable message is reported to health and naked with a delay, as any copy
that could not be stored is. Open a durable consumer of
`Config.DeadLetterTopic` and leave it open.

The list is a request for every 256 consumers, each answered with every
consumer's full info, and needs `$JS.API.CONSUMER.LIST.<stream>` for the
stream that captures the dead-letter subject. It stops at the first page that
holds a consumer of the subject (the server lists them by name). On
nats-server 2.15.2 a `Reject` took 100µs on a stream with limits retention,
390µs on an interest stream with one consumer, and 12ms with 300 consumers
none of which matched, so an undecodable flood on a stream with hundreds of
consumers pays that for every message. The list is not cached: a cached answer
would widen the gap between the list and the copy, in which a deleted consumer
loses the copy, from one round trip to the cache's lifetime. A consumer
deleted in that gap still loses that copy. A refused list is `CodeForbidden`,
as a refused copy is. A stream that sources the dead-letter stream counts as a
consumer of it on servers that list the one it reads through, as 2.14.6 and
2.15.2 do. An older server may leave it out, and a copy only that stream would
have taken is then refused.

The driver keeps the stream it found, and looks again when no consumer there
filters the subject, when no stream takes a copy, and when the PubAck names
another stream. So you can create the dead-letter stream while clients are
open, or give the subject to a stream of another name and leave the old one up
until you have read it. A copy on its way at that moment can end up on the new
stream twice. A stream the driver found with limits retention gets no check for
as long as it takes the copies: change its retention to interest, or put an
interest stream of the same name in its place, and copies are lost as above
until you open the client again.

A stream with a `SubjectTransform` gets no check, and neither does one that
takes the copy because the account maps the dead-letter subject to another. Both
store the copy under the subject their own consumers filter, so the driver cannot
tell whether one of them would get it. With interest retention and no such
consumer the copy is acknowledged and lost. Where a stream with interest
retention lists the dead-letter subject itself as well, for example by a
wildcard over both, the driver looks for a consumer of that subject there, and
`Reject` fails with `CodeNotFound` until there is one.

A stream of another account or JetStream domain gets no check either, because
the server does not know it by name. A client's first copies there take up to
half a second longer: the server does not know a stream of its own either for a
moment after it has begun to take messages, so the driver asks again before it
goes on without an answer.

**An account that may not look streams up gets no such check on another
stream.** The driver finds that stream with `$JS.API.STREAM.NAMES` and
`$JS.API.STREAM.INFO.<stream>`. Where the server refuses either request, or an
import leaves it out, `Reject` goes on without the answer, and a copy to an
interest stream with no consumer is still acknowledged and lost. Allow both
requests, or give the dead-letter stream limits retention. The driver takes a
refusal as its answer until the connection next comes back, so the server logs
one for each connection and not one for each copy, and a permission you grant
counts from the next reconnection. Health does not report the refusal.

The driver sends no copy while it has to ask first and cannot, because the
cluster has no leader or every server of the dead-letter stream is away.
`Reject` settles nothing then, and the next one asks again. It fails with a
retryable `CodeUnavailable` when a server answers with the outage. When nothing
answers it fails with `CodeDeadlineExceeded`, after 2s if it was looking for the
stream and after `Config.PublishTimeout` if it had asked for the stream's
consumers. `Open` asks for no stream but its own.

**A copy the stream may hold fails `Reject` ambiguously and frees the
delivery's slot.** A PubAck that times out, or a reconnection or the
connection's close that cuts the copy off once it has left, leaves nobody
knowing whether the copy exists. So does a PubAck from another stream than the
driver asked, when the server cannot say whether that one has a consumer.
`Reject` reports that as ambiguous, nothing is terminated, and the core settles
the delivery no more, so its token slot is given up at once, as an ambiguous
ack's is. The slot used to be kept until the server handed the record back to
the same consumer, which never happens once the durable's `MaxDeliver` is
reached or when another consumer of the durable takes the redelivery, so
`Prefetch`+4 such rejects filled the token table and the consumer received
nothing more until it was opened again.

## Headers & limits

NATS headers are an HTTP-like block, `Name: value` per CRLF-terminated line. That
decides what can be carried, and the rules are about framing rather than taste:

| Rule | Why |
|---|---|
| a name may not be empty, carry a colon, a space, a control byte or a byte above ASCII | the reader truncates at the colon and a CR or LF forges a second header |
| a name may not be in the **`Nats-`** namespace | the server owns it: `Nats-Msg-Id` is de-duplication, `Nats-TTL` is expiry, `Nats-Schedule` is a schedule, so a caller header there would change the broker's behaviour rather than travel with the message |
| a value must be valid UTF-8 | the block is a text line and the reader is `net/textproto`'s |
| a value may carry no control byte | CR and LF forge a header; the rest do not survive |
| a value may not begin with a space or a tab | the reader eats those after the colon, so the value comes back shorter |

The `Nats-` rule is this profile's own and the Core driver does not need it.
It runs in both directions: a caller header there is refused
under `MetadataNativeStrict` and dropped under `MetadataLenientDrop`, and a
header the **server** wrote is never decoded back as a caller header — a message
the scheduler generated carries `Nats-Scheduler` and `Nats-Schedule-Next`, and
handing those to the application would be inventing metadata it never published.

A header that breaks one of the other rules is refused with `ErrUnsupported`
under `MetadataNativeStrict`, dropped under `MetadataLenientDrop` (and counted by
`Backend.DroppedMetadata`), and carried in the portable envelope under
`MetadataAdaptive` and `MetadataPortableEnvelope`. `FeatureBinaryHeaders` is
therefore unsupported and `FeatureNativeHeaders` and `FeatureDuplicateHeaders`
are native.

**Header order is not preserved.** `nats.Header` is a Go map, so the publisher's
ordering is gone by the time the client hands the message over; this driver
decodes the names **sorted**, which is deterministic where a bare map iteration
would give one message a different order on every delivery. Duplicate values of
one name keep their order.

Everything the specification names that has no native field travels under the reserved
`iqmq-` prefix, and the names are identical to the Core driver's so that a
message published by one profile is readable by the other: `iqmq-key`,
`iqmq-id`, `iqmq-content-type`, `iqmq-content-encoding`,
`iqmq-correlation-id`, `iqmq-causation-id`, `iqmq-created-at`,
`iqmq-empty-body`, `iqmq-env`, and the three dead-letter headers above.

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

`iqmq-empty-body` is the driver's own: `nats.go` builds every payload with
`make([]byte, n)`, so a zero-length payload always arrives as an empty non-nil
slice and the nil-versus-empty distinction would be lost in one direction.

**Limits.** `Limits.MaxMessageBytes` is the **smaller** of the server's
`max_payload` and the stream's own `MaxMsgSize`, which is the only answer that
cannot lie in the dangerous direction; a publication past it is refused with
`ErrMessageTooLarge` before any I/O. `Limits.MaxDelay` is the stream's `MaxAge`
less 1s on a stream that claims schedules with a `MaxAge` and no `AllowMsgTTL`
(see [Delays](#delays)). Every other limit is left unadvertised.
The specification forbids reading an unadvertised limit as zero, so "we do not know" is a
`Limit` whose `Known` is false. The driver's own bounds are a 1 KiB subject, 64
subject tokens, a 255-byte stream or consumer name, a 256-byte header name and an
8 KiB header value.

## Reconnect

The client library owns the dial loop, and this driver owns what it means:

- a lost link makes health `Degraded` with the reason (`DisconnectErrHandler`);
- a re-established link makes it `Ready` again, unless a consumer is still
  failing (see below), and fires `Hooks.OnReconnect` with the attempt number
  (`ReconnectHandler`);
- a connection the server closed for good makes it `Closed`, which is terminal
  in `driverkit.Health`, so a late callback cannot report `Ready` afterwards;
- a **slow consumer** makes it `Degraded` and increments
  `Backend.SlowConsumers`;
- the JetStream **consume loop** has an error channel of its own — a deleted
  consumer, a leadership change, a missing heartbeat, a refused pull request —
  and every one of those reaches health and `Backend.ConsumeErrors`. Nothing on
  the fetch path reports them, and the symptom is a consumer that simply stops
  receiving.

**A failure a consumer has got over leaves health.** The driver keeps each
consumer's failures apart, and health gives the latest one that stands. A missed
heartbeat, a change of the consumer's leader or a refused pull stands until the
consumer has gone a minute without another. A consumer that hears nothing
misses a heartbeat every 30 seconds or sooner, so it stays `Degraded`. A message
the consumer cannot decode stands until it has stayed away for twice as long as
it does between deliveries, and a full window until a slot is free. Where the
consumer asks for nothing meanwhile, the decode error stays longer, at the
default `AckWait` for up to 126 seconds after the last delivery. A deleted
consumer is reported until you close it, and closing a consumer takes its
failures with it. A failure of the connection, such as a slow consumer or a
refused subject, still stands until the next reconnection. All of them used to,
so one missed heartbeat left health `Degraded` for as long as the connection
stayed up.

The first four points of the list hold on a connection handed to
`OpenWithClient` too, owned or borrowed. nats.go keeps one handler of each
kind, so the driver puts its own in front of the ones the connection already
has, and those still run after it. Before, a handed-over connection got none of
the driver's handlers, so health stayed `Ready` through a lost link and a
closed connection, and `Hooks.OnReconnect` never fired. A backend handed a
connection that is reconnecting starts `Degraded`, and one handed a closed
connection starts `Closed`. A slow consumer anywhere on the connection degrades
this backend and counts in its `SlowConsumers`, yours and another backend's
included: the consume loop's subscription belongs to nats.go's jetstream
package, so the driver cannot tell its own from another.

A refusal for permissions makes health `Degraded` until the next reconnection
too, on every client of the connection, whichever caused it. A refused look-up
does not: a request to a subject that ends in `.STREAM.NAMES`, in
`.STREAM.INFO.<stream>` for a stream other than the client's, or in
`.CONSUMER.INFO.<stream>.<consumer>`, behind any API prefix or domain. The
driver goes on without the answer, or the call that asked returns
`CodeForbidden`, and nothing else on the connection fails. The subject alone
decides, so health also leaves out a look-up of your own on a connection you
handed over, which your error handler still gets, and a message refused on a
topic whose subject ends like one, whose `Publish` still returns
`CodeForbidden`.

What this leaves on your connection:

- One set of the driver's handlers, in front of yours, serves every backend of
  the driver open on the connection. A backend joins it as it opens, wherever
  it sits behind the Core driver's set, and leaves it as it closes or fails to
  open. A set whose last backend has left is taken off once it is in front,
  and the Core driver's set behind it goes too if its backends have closed. So
  an event passes through at most one set of each NATS driver's handlers, and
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
  wins. The last backend to close puts your handlers back the same way, so a
  backend of the other driver opening at that moment, or a handler you set
  then, can be lost.

**A reconnection does not invalidate the delivery generations**, and that is a
decision rather than an omission. An acknowledgement here is a message to a
delivery's own `$JS.ACK.…` reply subject, and that subject survives a
reconnection: the consumer, its pending state and its ack floor are the server's,
not the connection's. A driver that bumped the generation on reconnect would
answer `ErrLeaseLost` to a caller whose ack would have worked. What *does* make a
token stale on this broker is a redelivery of the same record.

Nothing is buffered across a reconnection beyond the client's own reconnect
buffer, whose overflow is reported as `CodeBackpressure`. Asynchronous
publications outstanding across a reconnection are reported as **ambiguous**: the
message had left and the PubAck had not arrived. nats.go drops them at the
disconnection and reports each one at once, so every `PublishAsync` publication
it dropped gets its callback with `CodeSettlementUnknown` there and then, and
`Flush` stops waiting for it. A publication still stalled on a full
`PublishAsyncMaxPending` window when the link went is not one of them: nats.go
takes a publication into the window only once there is room, so the drop lets
it out and its PubAck resolves it. The same goes for a publication made while
the link was down, which the library buffers and keeps. A `PublishBatch`
waiting on publications the drop took reports each of them as
`CodeSettlementUnknown` there and then, and `Flush` stops waiting for them.
A synchronous `Publish` still waiting for its PubAck when the client is told
to reconnect is `CodeSettlementUnknown` too, because nats.go fails the request
there and then. One that the connection's close cuts off is an ambiguous
`CodeClosed`. A `Publish` made on a connection that has already closed is
refused before anything is written, so it stays a definite `CodeClosed`. A
dead-letter copy (`Reject`, `Nack(NackDeadLetter())`) is answered the same
three ways, and nothing is terminated in any of them. A copy the drop or the
close cut off used to be a definite `CodeUnavailable` or `CodeClosed`, which
left the delivery settleable for a second copy.

`Backend.Close` ends a `Publish` or a `PublishBatch` still waiting for its
PubAck, a dead-letter copy still waiting for its PubAck and a `Flush` still
waiting for the asynchronous ones, with `CodeSettlementUnknown`, as it
resolves an asynchronous publication still outstanding. A `Ping` it ends is a
definite `CodeClosed`, and a consumer still opening, whose JetStream API
request (the durable's create or lookup) it ends, fails with `CodeClosed`. On a borrowed
connection nothing woke a `Publish` or a `Ping`, closing an owned connection
woke neither a `PublishBatch` nor a `Flush`, and a `Flush` a borrowed
backend's close did wake returned nil for publications whose outcome nobody
knew. With a server that had stopped answering, each outlived `Close` by up to
`PublishTimeout`.

This holds on a connection passed to `OpenWithClient` as well, because the
drop is reported through the JetStream context the driver builds and not
through a connection handler.

## At-least-once window

**From the first delivery until the ack the server recorded.** Three ordinary
things widen it and each produces a redelivery the application has to absorb:

- a handler that takes longer than `AckWait` (use `Delivery.Extend`, or raise the
  deadline);
- a process that dies mid-handler;
- a link that drops after `Ack` returned but before the ack reached the server —
  which is what `Config.DoubleAck` closes, at one round trip per message.

`DeliveryInfo.Attempt` is the server's `NumDelivered`, so the second delivery of
a record says so, and `DeliveryInfo.Redelivered` is `Attempt > 1`.

Publication has an ambiguous window too: a PubAck that times out, a link that
drops or closes with a publication outstanding, or a publisher closed before
its PubAck arrived, are all reported with `OpError.Ambiguous` or
`CodeSettlementUnknown`, because the stream may hold the message. A retry may
duplicate — which is what `DedupKey` and the stream's `Duplicates` window exist
for.

What this driver does **not** have is exactly-once *delivery*. Publication
de-duplication is real and advertised; a delivery whose lease expires is still
redelivered, so a handler may run twice, and `FeatureExactlyOnceDelivery` is
unsupported.

## Config & DSN

```go
client, err := jetstream.Open(ctx, jetstream.Config{
        Addrs:           []string{"nats://broker-1:4222", "nats://broker-2:4222"},
        Stream:          "ORDERS",
        SubjectPrefix:   "acme",
        ManageStream:    true,
        AckWait:         30 * time.Second,
        DeadLetterTopic: "orders/dlq",
        DoubleAck:       true,
})
```

or from a DSN, once the driver is registered with a `dsn.Registry`:

```
natsjs://user:password@host-1:4222,host-2:4222/acme?stream=ORDERS&managestream=true&ackwait=30s&doubleack=true&deadlettertopic=orders%2Fdlq
```

| Parameter | Meaning |
|---|---|
| *path* | `SubjectPrefix` |
| `stream`, `streamsubjects`, `managestream` | the stream and whether the driver owns it (`;` separates subjects, because `,` separates the endpoints) |
| `storage`, `replicas`, `maxage`, `maxmsgs`, `maxbytes`, `maxmsgsize`, `duplicatewindow` | the stream's own settings |
| `consumerprefix`, `ackwait`, `maxdeliver`, `inactivethreshold` | the durable consumer's |
| `deadlettertopic` | where `Reject` routes before it terminates |
| `schedulesubject`, `disableschedules` | the schedule tree, or no schedules at all |
| `doubleack` | make `Ack` a request/reply round trip |
| `publishasyncmaxpending`, `publishtimeout` | the asynchronous bound and the round-trip bound |
| `apiprefix`, `domain` | a JetStream API prefix or a leaf-node domain (exclusive) |
| `name`, `creds`, `token`, *userinfo*, `tls`, `insecureskipverify` | the connection and its credential; `Config.InsecureSkipVerify` applies to a typed `Config.TLS` as well, on a copy |
| `pendingmessages`, `pendingbytes`, `connecttimeout`, `writetimeout`, `reconnectwait`, `maxreconnects`, `pinginterval`, `maxpingsout`, `draintimeout` | the client library's own bounds; `writetimeout` bounds one write to the socket; `draintimeout` bounds a closing consumer's drain and a drain you start on the connection, because `Close` closes the connection rather than draining it |

An unknown parameter is a construction error naming it, and
every credential is a `dsn.Secret`: `Config.String()`, `Config.LogValue()` and
`Config.DSN()` all render the redaction. `Config.Validate()` is pure — no I/O,
no dial — so a typo is an immediate refusal rather than a five-second timeout.

Authentication that needs a signing callback (NKey, a custom JWT handler), a
custom dialler or a websocket URL is reached through `OpenWithClient`: build the
`*nats.Conn` however the deployment needs and hand it over with an explicit
`driverkit.Ownership`.

## Known gotchas

1. **`Config.ManageStream` is off.** Without it, `Open` fails with
   `CodeNotFound` unless somebody has already created the stream. That is,
   not an oversight.
2. **A stream that captures `>` needs `NoAck`**, which would discard every
   acknowledgement, so `ManageStream` requires a `SubjectPrefix` or an explicit
   `StreamSubjects`.
3. **A short `AckWait` wastes handler work.** A record whose lease keeps expiring
   is delivered again and again; the driver drops the superseded copies rather
   than handing them out, but each one was a message the broker sent for nothing.
   Watch `Backend.SupersededDeliveries` and `Backend.StaleSettlements`.
4. **`Ack` is not a round trip unless you ask.** Set `Config.DoubleAck` when a
   redelivery after a lost link is unacceptable.
5. **`Reject` is `ErrUnsupported` without `Config.DeadLetterTopic`**, and the
   delivery stays settleable. That is deliberate: the alternative destroys the
   message. Where the stream that captures the dead-letter subject has interest
   retention, it is `CodeNotFound` until a consumer of the dead-letter topic
   exists.
6. **`Nack(NackDrop())` destroys the message.** It is `+TERM`, and nothing
   brings it back.
7. **A per-message TTL and a scheduled publication depend on the STREAM, not on
   the driver.** An older server ignores the flags, the stream comes back without
   them, and the claim is withdrawn — so check
   `Capabilities().Has(FeatureMessageTTL)` rather than the broker's version
   string, and remember that a stream created before an upgrade still lacks the
   flag. A stream with interest retention withdraws the schedule claim too,
   because it stores no pending schedule, and a stream bounded by `MaxMsgs` or
   `MaxBytes` keeps it but can evict a schedule still waiting when the stream
   fills.
8. **A consumer whose pattern reaches the schedule tree is refused.** Narrow the
   pattern, or set `Config.DisableSchedules`.
9. **`a/b` and `a.b` are the same subject.** Pick one spelling per deployment.
10. **Header order is sorted, not published order**, and a binary header value is
    refused outright unless you choose an enveloping metadata mode. A caller
    header in the `Nats-` namespace is refused too.
11. **A memory-backed stream withdraws the durability claims.** That is the
    point — but a program that did not require them will run happily on one and
    lose everything on the next restart.
12. **Durable consumers are not cleaned up** unless
    `Config.ConsumerInactiveThreshold` was set when the driver made them. A
    test suite that opens a subscription per run leaves a durable per run
    behind.
13. **A settlement close to the end of its lease is refused.** The last fifth of
    the lease, at most 500ms, is the stale-ack guard's slack, so a handler that
    finishes there gets `ErrLeaseLost` and the message comes back. Extend the
    lease, or give `mq.WithLeaseExtension` a lead longer than the guard.
14. **An open source does not see a later change to its durable.** It reads
    `AckWait`, `BackOff`, `MaxAckPending` and `MaxDeliver` when it opens. An open never
    changes a durable that is already there, so a new `AckDeadline` or
    `Config.AckWait` in a deployment reaches only the durables it makes. Once
    an edit shortens a durable's `AckWait`, the consumers opened before it
    still guard the longer lease, and a late ack from one of them can settle a
    redelivery another consumer holds. Edit the durable with the
    subscription's consumers stopped. After you set or lower a `MaxDeliver`,
    reopen the consumers too. Until then they drop a last delivery that comes late.
15. **`Config.ConnectTimeout` is for each server, not for `Open`.** It bounds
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
16. **A server that stops reading holds every write on the connection.** Once
    nats.go's 32 KiB write buffer is full it writes to the socket while holding
    the connection's lock, and no context reaches that write.
    `Config.WriteTimeout` (10s by default, nats.go's `FlusherTimeout`) bounds
    it, where it used to be nats.go's own minute. A peer that stays connected
    but stops reading holds `Publish` in every confirmation mode, `Ack` and
    every other caller of the connection until the write fails after
    `WriteTimeout`, whatever their contexts say. The call whose write timed out
    gets a definite, retryable `CodeDeadlineExceeded` from a `ConfirmNone`
    `Publish`, `PublishAsync` and `PublishBatch`. A `Publish` that waits for its
    PubAck (`ConfirmAccepted`, `ConfirmDurable`) and a settlement report it as
    an ambiguous `CodeDeadlineExceeded`, because they cannot tell their write
    failing from their request having left. The callers queued behind it get
    whatever their own call meets next: `CodeUnavailable` while the client
    reconnects, `CodeBackpressure` once the reconnect buffer is full, nil for
    a `ConfirmNone` publication that went into that buffer, or an ambiguous
    error for a PubAck the reconnection cut. The client then reconnects:
    nats.go closes the socket when the write sent part of the buffer, and the
    driver has it reconnect when a write by its background flusher fails, so a
    TLS connection, which cannot write again once a write has timed out inside
    a record, is not left in use until the ping check notices. nats.go
    reconnects while it holds the same lock, so a server that accepts the
    connection and never answers (a paused container behind a port proxy, say)
    holds every caller for up to `Config.ConnectTimeout` on each attempt. A
    connection handed to `OpenWithClient` keeps the bounds and the reconnection
    behaviour it was built with.
17. **A TLS handshake the link cuts is retryable; one a certificate refuses is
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
18. **With TLS, list more than one server.** A NATS server greets in plaintext,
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
| `TestStaleAckIsRefused` | the disqualifier: acking an expired delivery reports `ErrLeaseLost` and the redelivery is still settleable |
| `TestStaleAckWouldOtherwiseSettleTheRedelivery` | the same ack made through `Delivery.Native()` destroys the record — the hazard is the server's, not a hypothesis |
| `TestStaleAckFromAnotherSourceIsRefused` / `TestSettlementPastTheLeaseIsRefused` | the lease guard: a late ack from one consumer does not settle the redelivery another consumer of the durable holds, and nothing past the lease reaches the wire |
| `TestExtendMovesTheLease` | `+WPI` moves the local lease, a last-moment extension is still granted, and one after the lease has ended writes nothing |
| `TestDeadLetterThatOutlivesTheLeaseDoesNotTerminate` | a dead-letter copy whose publication outlived the lease leaves the original to come back rather than terminating another consumer's delivery |
| `TestOpeningAConsumerLeavesTheExistingDurableAsItIs` | opening a consumer leaves an existing durable's configuration as it is, an operator's `BackOff`, `MaxDeliver`, `AckWait`, `InactiveThreshold` and the rest, and one an earlier open made, when the server would take an update |
| `TestARefusedUpdateTakesTheDurablesOwnSettings` | a source bound to an existing durable reports and extends the durable's `AckWait` and holds its `MaxAckPending` |
| `TestADurableTheSourceCannotConsumeFromIsRefused` | an existing durable with another filter or none, `HeadersOnly`, priority groups, a `MaxRequestExpires` below 1s, or a push consumer under the name is refused as `CodeInvalidConfig` naming the setting, and left as it was |
| `TestADurableWhosePullLimitsAreBelowTheSourcesIsConsumedWithinThem` | a source bound to a durable whose `MaxRequestBatch` is below its prefetch, or whose `MaxRequestExpires` is below 30s, pulls within them and receives, and the durable is left as it was |
| `TestADurableThatDoesNotAckExplicitlyIsRefused` | an existing durable with `AckPolicy` all or none is refused as `CodeInvalidConfig` and left as it was |
| `TestADurableWithNoAckLimitHoldsUpTheCallbackInsteadOfNaking` / `TestAFullTokenTableHoldsUpTheCallbackInsteadOfNaking` | on a durable with an unlimited `MaxAckPending` a full token table holds up the consume callback instead of naking in a loop, and the wait ends with a freed slot, a Close or the message's lease |
| `TestTheLeaseOfARedeliveryFollowsTheDurablesBackOff` / `TestTheLeaseFollowsTheDurablesBackOff` | on a durable with a `BackOff` each delivery's lease, longest `Extend` and guard follow its own step, so a valid ack on a longer redelivery is taken |
| `TestARedeliveryThatWaitedInTheClientIsNotSettledLate` / `TestAMessageThatWaitedBehindABlockedCallbackKeepsTheServersLease` | a message that queued in the client library while the callback was blocked gets no fresh lease, so its late ack does not settle another consumer's copy |
| `TestMessagesQueuedBehindABlockAcrossReconnectionsKeepTheServersLease` / `TestAMessageQueuedBehindABlockAcrossAReconnectionOfABorrowedConnectionKeepsTheServersLease` / `TestMessagesTheLibraryPulledAgainDuringABlockKeepTheServersLease` | the messages the client library pulled outside its count during a block (reconnections, on a dialled or a borrowed connection, and missed heartbeats) keep the server's lease, however many queued behind it |
| `TestABacklogDrainsAfterTheLibraryPulledAgain` / `TestABacklogDrainsWhileTheConnectionComesAndGoes` | on a durable whose `MaxAckPending` is above the prefetch, at the default lease and prefetch, a backlog the handlers can keep up with drains after several reconnections or missed heartbeats, and while the connection goes on dropping |
| `TestReconnectionsCostABusyConsumerNothing` | with a `MaxDeliver` of 1, ten reconnections while a backlog drains on such a durable cost no message |
| `TestALoopIsReplacedOnlyWhenItsMessagesWaitTooLong` / `TestTheLimitsOnALoopsWait` | such an event has the consume loop replaced only on a durable whose `MaxAckPending` is above the prefetch, or unlimited, and only once a message has waited in the library for half a lease, or after a single event would spend its lease there and in the ring, or has waited for a quarter of one while the server is certain to have answered every request; one pull request waits at the server afterwards |
| `TestABacklogIsInTimeAfterHeartbeatsMissedInAnOutage` | with a `MaxDeliver` of 1, ten missed heartbeats while no server took the library's requests cost the next backlog no message |
| `TestALastDeliveryReachesItsHandlerHoweverLongItWaited` / `TestNoMessageIsDroppedThatNoHandlerHasSeen` / `TestReceiveGetsALastDeliveryLate` | with a `MaxDeliver`, a message whose last lease ends in the library or the ring still reaches the handler or `Receive`, behind slow handlers and after 8 or 20 reconnections |
| `TestAHandlerThatHangsBoundsWhatTheSourceTakes` / `TestALoopGoesOnlyWhenTheCallbackHangs` | behind a handler that hangs for many leases, a consumer holds about five prefetches at most, with a `MaxDeliver` or a larger `MaxAckPending`, after one reconnection or 60, and beside a subscriber to every inbox loses none of them; the consume loop stays while the callback gets on, and on a durable like the driver's own with no `MaxDeliver` |
| `TestAReconnectionLosesNothingToAListenerOnEveryInbox` | with a `MaxDeliver` of 1 and somebody subscribed to everything, a reconnection or a missed heartbeat costs no message on a durable like the driver's own, and nor does one reconnection where the `MaxAckPending` is above the prefetch, with slower handlers, with a limit of three prefetches or with three consumers that share the durable |
| `TestALoopIsNotReplacedUntilTheServerAnswers` / `TestALateLoopTakesWhatItAskedForLast` / `TestALoopHandsOverWhatItHoldsBeforeTheNext` | no loop is replaced before the server answers, so what it sent over a stalled link does not wait out a lease; what the library asked for last still reaches the loop; and what the library holds reaches the handler in its first delivery before the next loop starts |
| `TestCloseDuringARenewalGivesEverythingBack` / `TestCloseTakesALoopThatIsStartingDown` | a `Close` at any moment of a replacement gives every message back at once, and takes a new loop that is starting down as well |
| `TestAFreshMessageAfterASlotWaitKeepsItsWholeLease` / `TestAFreshMessageAfterAGivenUpSlotWaitIsHandedOut` / `TestOnlyTheCallbacksThatCanHaveBeenAheadOfAMessageCountAgainstItsLease` | a message the library asked for only after a callback returned is not charged for it, so its ack is taken and it is not dropped |
| `TestTheWindowKeepsTheCallbacksItHoldsWhenItWidens` | the window keeps the callbacks it holds, in order, when a re-pull widens it |
| `TestTheArrivalWindowHoldsOnlyTheCallbacksItCounts` / `TestTheArrivalWindowKeepsNoCallbacksPastTheLongestLease` | a day of missed heartbeats costs the window no memory, and a source that is never idle keeps only the callbacks that add up to its longest lease |
| `TestDeadDeliveriesInAFullRingDoNotHoldUpTheCallback` | a redelivery replaces the dead copies in a full ring instead of waiting behind them |
| `TestTheDeadLetterCopyOfAnUndecodableMessageKeepsToItsLease` | the messages behind a dead-letter copy's PubAck keep the server's lease, and a copy that outlived the message's lease writes no `+TERM` |
| `TestTheDeadLetterCopyOfAnUndecodableMessageWaitsNoLongerThanItsLease` | the callback waits for a dead-letter copy's PubAck no longer than the message's lease less its guard, then reports the copy and leaves the original to come back |
| `TestALateRejectOfALastDeliveryIsCopied` / `TestALateRejectIsCopiedWithoutASlot` / `TestALateRejectOfADeliveryThatComesAgainIsRefused` / `TestAnUndecodableLastDeliveryThatRanOutIsCopied` / `TestACopyOutlivesTheLastLease` | a message's last delivery is copied to the dead-letter subject after its lease too, whether a handler rejects it or the consumer cannot decode it, and nothing else is written for it; a `Reject` of a delivery that comes again is still refused |
| `TestSupersededDeliveriesAreNotHandedOut` | a delivery the driver knows is dead never reaches a handler |
| `TestExtendAfterTheLeaseIsLostIsRefused` | the lease guard: no handler keeps working on a delivery someone else owns |
| `TestExtendLongerThanAckWaitIsRefused` | an extension `+WPI` cannot grant is refused, and the amount the lease scheduler asks for is not |
| `TestDeadLetterPublishFailureNeverTerminates` | the ORDER: a failed dead-letter publication settles nothing and the message is still redeliverable |
| `TestADeadLetterCopyOnAnInterestStreamWaitsForItsConsumer` / `TestADeadLetterCopyListsConsumersOnlyUntilOneFiltersIt` | where the dead-letter subject is on a stream with interest retention, the bound one or another, `Reject` and an undecodable message keep the original until a consumer of the dead-letter topic exists, `Reject` failing with a definite `NotFound`, and both are copied once one does; the consumer list stops at the first page with a match |
| `TestAnAccountThatMayNotLookStreamsUpStillDeadLetters` / `TestAnAccountThatMayNotLookStreamsUpHearsThatItsOwnHasNoConsumer` | an account refused the look-up of the dead-letter stream dead-letters without the check, and its health stays `Ready`; where the stream is the bound one, the check needs no look-up and is made |
| `TestARefusedLookUpIsNotMadeAgainUntilAReconnection` / `TestHealthHearsNoRefusalOfALookUp` | three `Reject`s of an account that may not look the dead-letter stream up cost one refusal, and one more after a reconnection; health stays `Ready` after a refused look-up of anybody's on the connection, and not after a refusal about the client's own stream, of another request or of a message |
| `TestOpenDoesNotAskWhichStreamTakesDeadLetters` / `TestADeadLetterCopyIsNotSentWhileTheServerCannotSayWhereItLands` | `Open` asks nothing about the dead-letter stream; a `Reject` whose look-up gets no answer, or finds the cluster without a leader or the stream offline, fails with a retryable error and settles nothing with most of its time left, and the next one asks again |
| `TestADeadLetterCopyIsHeldToTheStreamThatTakesItNow` | a copy goes to the stream that has the dead-letter subject at that moment, one created, replaced or changed while the client is open included, and is held to that stream's consumers |
| `TestADeadLetterCopyFollowsItsSubjectToAnotherStream` / `TestNoDeadLetterCopyIsLostWhileItsSubjectMoves` | a copy that lands on another stream than the one the driver checked is held to that stream's consumers too, whatever the retention of the old one, which stays up; under load no copy is lost over such a move, whether the new stream's consumer comes with it or later |
| `TestADeadLetterCopyIsHeldToAStreamTheServerHasYetToList` / `TestTwoStreamsOfAnotherAccountAreWaitedForOnceEach` | a copy that lands on a stream the server does not know yet is held to that stream's consumers; one the server never knows, another account's, takes the copies unchecked, and the driver asks about it once for each after the first, whose wait keeps to a short lease, also where two such streams take the copies in turn |
| `TestADeadLetterCopyWhoseStreamDoesNotAnswer` | what the driver asks about the dead-letter stream and gets no answer to is a definite failure before the copy and an ambiguous one after it, and `Close` ends the wait |
| `TestADeadLetterCopyToAStreamThatTransformsSubjectsIsSent` / `TestADeadLetterCopyTheAccountMapsToAnotherSubjectIsSent` | a copy to a stream with a `SubjectTransform`, the bound one or another, is sent without the check, and so is one whose subject the account maps to another |
| `TestADeadLetterCopyCarriesOnlyItsOwnReason` | a copy rejected again with no reason does not carry the earlier hop's `iqmq-dead-letter-reason` |
| `TestRejectPublishesThenTerminates` | the successful route, its three reserved headers, and an original that does not come back |
| `TestRejectWithoutADeadLetterDestinationIsRefused` | the refusal, with the delivery still settleable |
| `TestAnUndecodableMessageIsDeadLettered` | under `Prefetch: 1` an undecodable message lands on the dead-letter subject as a raw copy with its reason, the original does not come back, the message behind it arrives and health stays `Ready` |
| `TestAnUndecodableMessageIsNotRedeliveredInAHotLoop` | with no dead-letter topic an undecodable message comes back a second after its lease instead of thousands of times a second, and the rest of the prefetch carries the messages behind it |
| `TestAnUndecodableMessageThatWaitedOutItsLeaseIsNotNaked` | the delayed nak of an undecodable message keeps the stale-ack guard |
| `TestAWindowOfUndecodableMessagesEndsFetch` / `TestRunEndsWhenUndecodableMessagesHoldTheWholeWindow` / `TestAHeldWindowIsReportedWhateverTheLease` | once messages the consumer cannot decode have filled its window and each has failed three times, at any prefetch, at a lease of one second and on a durable with a `BackOff` too, `Receive` and `Run` return a `ResourceExhausted` that is not retryable and names the remedies, and health carries it; no message is dropped, and the consumer goes on once one is deleted |
| `TestAHeldWindowIsOfferedToAnotherConsumerFirst` | of two consumers with the default prefetch on a durable with a `MaxAckPending` of 1, the one that cannot decode a message stays open, and the other gets the message, although the server hands it to the first one three times over |
| `TestAConsumerAloneStandsAsideForOneRound` / `TestAHeldWindowIsReportedWhileSomebodyListensToEveryInbox` / `TestAShortLeaseDoesNotKeepAConsumerFromItsRound` / `TestHealthOutlastsAShortLeaseInARound` | a consumer alone on its durable reports a full window after one round without a request, whatever happens to its connection, its link or its consume loop before, in and after the round, while somebody subscribes to every inbox, and at a lease of 200ms on a server with leafnodes too; health stays `Degraded` for all of it; a delivery that somebody else had, or that was lost with a connection, makes it one round more |
| `TestNothingWaitsForASourceThatStandsAside` / `TestWhatComesBeforeTheLoopDrainsIsHandled` | `Close`, `Shutdown` and a closed connection end a consumer in a round as fast as at any other time and leave no goroutine; messages that come before its loop has drained are handled once, with their leases kept |
| `TestASlotSomebodyElseFreesIsNotCounted` / `TestAMessageInAFreedSlotHasFailedOnceOnly` / `TestASourceDoesNotStandAsideWhereItsDurableWouldGo` | a slot that somebody else has freed is not counted, before a round or in it; a new message that takes such a slot in a round has to fail as often as any other, and goes to another consumer that asks and can decode it; a durable whose `InactiveThreshold` could run out in a round is asked for messages all along |
| `TestAWindowThatCanFreeItselfDoesNotEndFetch` / `TestTheAccountOfUndecodableMessages` | a consumer with a slot left, a durable with a `MaxDeliver`, or one whose `MaxAckPending` is unlimited or was raised while the consumer was open reports no held window, and a message counts from its third failure until it has stayed away for twice as long as usual or the server has handed another consumer of the durable a message |
| `TestAConsumerBesideOneThatCanDecodeDoesNotEnd` / `TestAMessageGivenBackGoesToAConsumerThatWaits` / `TestAWindowIsHeldNoLongerOnceAnotherConsumerTakesAMessage` | a consumer that cannot decode what another consumer of its durable can goes on waiting while the other has a request at the server, in a small window and beside a slow handler too; a message it gives back goes to the one that waited, also where its lease ends close to the end of a pull; and one that has reported a full window waits again once the other takes a message |
| `TestDeadLetterCopiesThatGoNowhereHoldTheWindowToo` / `TestMessagesTooLateForTheirCopyHoldTheWindowToo` / `TestDeadLetterCopiesThatFailInPassingDoNotEndFetch` / `TestACopyThatFailsInPassingStartsTheCountAgain` | undecodable messages whose dead-letter copies no stream takes are reported the same way with that reason, at the default prefetch too and when refusing them all takes longer than a lease, and the consumer goes on once a stream does; copies that only time out are tried again and reported to health alone, and one of them starts the count again |
| `TestALookUpThatFailsInPassingDoesNotEndFetch` | a consumer waits out a cluster that has no leader, or whose dead-letter stream is offline or does not answer, and its undecodable messages are dead-lettered once the cluster answers |
| `TestAnAccountThatMayNotReadItsDurableHasTheDecodeErrorInHealth` | where the server refuses to say whether the window is full, health gives the decode error and not the refusal, and is `Ready` again once the message has gone |
| `TestAFailureAConsumerGotOverLeavesHealth` / `TestHealthAfterUndecodableMessagesHaveGone` / `TestHealthStaysDegradedWhileAConsumerHearsNothing` | a missed heartbeat, a change of leader and undecodable messages leave health once they are over, and health does not report `Ready` between two missed heartbeats of a consumer that hears nothing |
| `TestOneConsumerDoesNotSpeakForAnother` / `TestHealthGivesTheLatestFailureThatStands` / `TestAFailureThatEndedTheLoopStaysInHealth` | a consumer that gets over its failure, or closes, does not hide another's; a deleted consumer, or one whose pull the server calls invalid, is reported until it is closed, across reconnections; the reason health gives is the latest failure that stands |
| `TestCloseNaksWhatItHeld` / `TestSettlementsAfterSourceCloseAreRefused` | a restart resumes instead of waiting out a lease |
| `TestCloseDoesNotNakADeliveryWhoseLeaseRanOut` / `TestCloseDoesNotNakAMessageThatWaitedOutItsLeaseInTheClient` | Close keeps the stale-ack guard: neither its sweep of the token table nor the callback it wakes and drains naks a record another consumer may hold |
| `TestCloseRacesDeliveries` | 1,500 rounds of Close against arriving deliveries under `-race`, which is the playbook's recurring defect class applied to a driver |
| `TestDoubleNakIsNotABackgroundFailure` | a clean Close does not degrade the client's health, and a nak that failed for another reason still does |
| `TestConsumerShapeIsThePlansShape` | the server's own view of the durable: pull, explicit, `MaxAckPending` = prefetch, one filter subject |
| `TestCapabilityClaimsFollowTheStream` | the version matrix from one server: the claims flip with the stream's flags, in both directions |
| `TestAManagedStreamWithAShortMaxAgeOpens` / `TestDisableSchedulesReopensAStreamTheDriverCreatedWithThem` | a managed stream whose `MaxAge` is under two minutes opens with that as its duplicate window, and `DisableSchedules` reopens a managed stream created with schedules, which keeps the flag, and refuses a scheduled publication with `ErrUnsupported` |
| `TestAScheduledPublicationsReceiptNamesNoMessage` | a scheduled publication's receipt, synchronous, asynchronous or in a batch, carries its confirmation and no sequence or identifier |
| `TestMessageTTLIsRefusedWithoutTheStreamFlag` / `TestScheduledPublicationIsRefusedWithoutTheStreamFlag` | a withdrawn claim refuses the control before any I/O |
| `TestAStreamThatCannotHoldTheSchedulesDoesNotClaimThem` | the scheduled-publication claim follows the subjects schedules are written to, two tokens under the root and every value of the counter |
| `TestScheduleSubjectIsASibling` | a pattern that can match a schedule subject, a literal counter included, is refused, and one that cannot is not |
| `TestAMessageTTLBelowASecondIsRefusedBeforeIO` / `TestAMessageTTLIsWrittenInWholeSecondsRoundedUp` / `TestAServerRefusalOfATTLIsInvalidArgument` | a TTL below one second is `CodeInvalidArgument` before any I/O on every path, a fraction is rounded up to whole seconds, and the server's own refusal is a definite `CodeInvalidArgument` |
| `TestAScheduledPublicationGivesItsTTLToTheMessage` | with `Delay` and `TTL` the TTL is the delivered message's, so a TTL shorter than the delay does not expire the schedule |
| `TestScheduledPublicationIsNotDeliveredEarly` | a schedule keeps its fraction of a second, so it does not fire early |
| `TestAScheduleOutlastsTheStreamsMaxAge` / `TestAScheduleOutlastsAMaxAgeAddedAfterOpen` | a schedule further away than the stream's `MaxAge` fires where the stream allows a TTL, carrying only the TTL the publication asked for, and so does one past a `MaxAge` an operator added after `Open` |
| `TestADelayPastMaxAgeIsRefusedWhereTheScheduleCannotOutlastIt` | where the stream allows no TTL, `MaxDelay` is `MaxAge` less 1s, a schedule past it is refused before any I/O, and a burst at exactly `MaxDelay` fires |
| `TestTheScheduleClaimFollowsWhetherTheStreamStoresSchedules` / `TestAPendingScheduleCountsAgainstTheStreamsLimits` | interest retention, and a `MaxAge` of 1s with no TTL, withdraw the schedule claim; `MaxMsgs` and `MaxBytes` keep it, with a note that a schedule waiting when the stream fills is evicted, as it is |
| `TestPublishToASubjectNoStreamCapturesIsNotFound` | under `ConfirmNone`, which is the only case that can notice |
| `TestPatternReachingTheScheduleTreeIsRefused` | a consumer never receives the driver's own control messages |
| `TestAsyncCallbackRunsExactlyOnce` | clause by clause, including the goroutine count |
| `TestAsyncPublicationCopiesTheBody` | on the one path where the library keeps the message |
| `TestEveryPublishRouteStoresTheEnvelopeItMarked` | under every metadata mode a message published by `PublishBatch`, `PublishAsync` or `Batching` reaches the consumer with the body, key, ID and header it was given, as one from `Publish` does |
| `TestCloseWaitsForAReceiptBeingFilledIn` | nothing is written into an asynchronous publication's receipt after `Close` has returned |
| `TestAsyncPublicationWhosePubAckNeverComesIsAmbiguous` | a PubAck that never comes is ambiguous after `PublishTimeout` and gives its place back, and a callback that publishes again does not deadlock |
| `TestAsyncPublicationsAReconnectionDroppedAreUnknown` | a publication a disconnection dropped is `CodeSettlementUnknown` at the drop and no longer holds `Flush` |
| `TestBatchPublicationsAReconnectionDroppedAreUnknown` | the same for a `PublishBatch` waiting on the publications the drop took |
| `TestOpenEndsTheDialAtItsContextsDeadline` / `TestCancellingOpenEndsTheDial` / `TestACancelledOpenEndsItsNameLookup` | `Open` against servers that never answer returns as its context ends, at a deadline or a cancellation, with the context's own error, and so does the look-up of a server's name |
| `TestConnectTimeoutEndsAHandshakeNobodyAnswers` / `TestConnectTimeoutEndsAHandshakeThatIsTooSlow` / `TestAReconnectionNobodyAnswersLetsGoAfterConnectTimeout` | a server that accepts a connection and never answers, or whose answers add up to more than `Config.ConnectTimeout`, holds `Open`, and at a reconnection a publication and `Close`, for no longer than that, at a wss:// address too |
| `TestOpensDeadlineDoesNotOutliveOpen` | the connection an `Open` made answers once `Open`'s context has ended and `Config.ConnectTimeout` has passed, before and after a reconnection |
| `TestTheDialerTriesEveryAddressOfAName` / `TestTheAddressesOfANameShareConnectTimeout` / `TestAConnectionHandedOverKeepsItsOwnDialer` | a host name stands for all of its addresses, which share one `ConnectTimeout`, and a connection the caller built goes on dialling through the caller's dialler |
| `TestAServerThatStopsReadingFailsTheWriteAfterWriteTimeout` | a `ConfirmNone` `Publish` to a server that stays connected and stops reading fails after `Config.WriteTimeout`, as a definite `DeadlineExceeded` |
| `TestAWriteThatTimesOutOnTLSDoesNotWedgeTheConnection` | a TLS connection whose write timed out inside a record reconnects, and is usable as soon as the server reads again |
| `TestASynchronousPublicationTheConnectionCutIsAmbiguous` / `TestASynchronousPublicationOnAClosedConnectionIsDefinite` | a `Publish` waiting for its PubAck is `CodeSettlementUnknown` when the client reconnects and an ambiguous `CodeClosed` when the connection closes, and one made on a closed connection stays a definite `CodeClosed` |
| `TestAsyncPublicationStalledAcrossAReconnectionIsLetOut` / `TestAsyncPublicationTheLibraryKeptIsLeftToItsPubAck` | only what the library dropped is `CodeSettlementUnknown`, so a publication stalled on the window, or made after the drop, keeps its own PubAck's outcome |
| `TestAsyncPublicationAReconnectionDroppedResolvesOnce` / `TestAsyncCallbackResolvedAtAReconnectionMayPublishAgain` | exactly once against the drop's callback and the sink's close, and a callback that publishes again from the drop does not deadlock |
| `TestBorrowedConnectionSurvivesClose` | explicit ownership, both ways |
| `TestAConnectionHandedToOpenWithClientReachesHealth` / `TestABorrowedConnectionOutlivesItsBackend` | a handed-over connection drives health and the reconnect hook, the caller's own handlers still run, and a closed backend hears nothing more |
| `TestAClosedBackendIsNotKeptByItsConnection` / `TestAFailedOpenIsNotKeptByItsConnection` | the handlers left on a borrowed connection keep no closed backend, and no failed open, alive |
| `TestClosedBackendsDoNotDeepenTheConnectionsHandlers` | backends opened and closed on one connection leave an event no deeper than the backends open |
| `TestBackendCloseEndsAPublicationInFlight` | `Close` ends a publication waiting for its PubAck, a `Flush`, a `Ping` and a consumer waiting for its durable's create, on a borrowed connection and an owned one |
| `TestBackendCloseEndsADeadLetterCopyInFlight` | `Close` ends a `Nack(NackDeadLetter())` whose copy waits for its PubAck, with an ambiguous `SettlementUnknown` |
| `TestADeadLetterCopyTheConnectionCutIsAmbiguous` / `TestADeadLetterCopyOnAClosedConnectionIsDefinite` | a dead-letter copy a reconnection or a close cut off after it left is ambiguous, and one on a connection already closed is a definite `Closed` |
| `TestASettlementWhoseContextHadEndedIsADefiniteFailure` | an `Ack` under `DoubleAck` or a `Reject` given a context that had ended writes nothing, fails definitely and leaves the delivery settleable |
| `TestARejectWhoseDeadLetterCopyIsAmbiguousFreesItsSlot` | a `Reject` whose dead-letter copy is ambiguous frees the delivery's token slot, so rejects past the table's size on a durable with `MaxDeliver` do not stop the consumer |
| `TestBackendCloseOnASilentServerDrainsTheSourcesTogether` | `Close` on a server that has stopped answering waits one `DrainTimeout` for all its sources' drains, not one each |
| `TestClientCloseOnASilentServerDrainsTheConsumersTogether` | `Client.Close` and `Client.Shutdown` on a server that has stopped answering start every consumer's drain as they begin and wait one `DrainTimeout` for them all |
| `TestAPublicationThePermissionsRefuseIsForbidden` / `TestARefusalOfTheTopicDoesNotFailAScheduledBatch` | a publication the server discards for permissions is a definite `Forbidden` on every path, answered when the refusal arrives and off nats.go's callback goroutine, and a refusal of another subject answers no scheduled message |
| `TestADeadLetterCopyThePermissionsRefuseIsForbidden` / `TestADeadLetterCopyWhoseConsumerListIsRefusedIsForbidden` / `TestAnUndecodableMessageWhoseCopyIsRefusedDoesNotHoldUpTheSubscription` | a dead-letter copy the server discards for permissions, or the consumer list it is checked against on a stream with interest retention, fails `Reject` with a definite `Forbidden` and leaves the delivery settleable, and holds up the messages behind an undecodable one only until the refusal arrives |
| `TestAJetStreamAPIRequestThePermissionsRefuseIsForbidden` | `Open` and a consumer whose JetStream API request the server refuses fail with a definite `Forbidden` when the refusal arrives, under a `Domain` the server owns or another one too, and a refused create still binds to a durable that exists, while a durable the user may not read fails with that refusal |
| `TestAConsumerWhosePullOrSubscriptionThePermissionsRefuseIsForbidden` / `TestAConsumerTheServerWillNotSubscribeForItsLimitIsResourceExhausted` | a consumer whose pull or inbox subscription the permissions refuse fails to open with a definite `Forbidden`, and one past the connection's subscription limit with a retryable `ResourceExhausted` at every attempt, dialled or handed over; one opened once a consumer has closed receives |
| `TestAConsumerPastTheLimitIsRefusedWhileTheCallbacksAreBusy` | the limit refusal at every attempt while nats.go's callback goroutine is held by a borrowed connection's own error handler or by `Hooks.OnReconnect`, and a consumer opened once a consumer has closed opens at the first attempt and receives |
| `TestTheHistoryClaimsFollowTheStreamsRetention` | the history and fan-out claims follow the stream's retention: native on limits, where a later subscription re-reads an acknowledged message; conditional on interest, where it reads only the message still held; on a work queue `FeatureReplay` conditional and a start at a sequence and a second subscription refused with `ErrUnsupported`; and the consumer `iqmq sub --start earliest` opens on all three |
| `TestALimitRefusalWhileABackendOpensIsNotACrash` | subscription limit refusals on a borrowed connection while backends open and close on it neither race with the opening nor end the process |
| `TestARefusalOfTheLocalAPIDoesNotEndARequestToAnotherDomain` | under a `Domain` the server does not own, its refusal of another request to its own API for a stream of the same name does not end this request |
| `TestAReplyToUnderTheSubjectPrefixIsAnswered` / `TestAReplyToTooLongForThePrefixIsRefused` / `TestAnInboxReplyToIsCarriedBare` | a reply topic is a topic under the prefix, whatever its first token, and an inbox stays bare |
| `TestTypedInsecureSkipVerifyIsHonoured` | a typed `Config` skips verification as its DSN does, without writing to the caller's `tls.Config` |
| `TestATLSHandshakeTheLinkCutIsRetryable` | a TLS handshake a reset or `Open`'s deadline ends is retryable, and one a certificate refuses, or the server closes once it is done, is not |
| `TestATLSClientDialsNoServerNamedOnlyInThePlaintextGreeting` | a server added to the plaintext greeting of a TLS connection is never dialled and never sees the credentials, at the first `Open` and at a reconnection |
| `TestAServerAtItsConnectionLimitIsRetryable` | `Open` refused with the server's `maximum connections exceeded` is a retryable `ResourceExhausted`, with and without TLS |
| `TestDecodeDropsTheServersOwnHeaders` | the scheduler's headers are not the application's metadata |
| `FuzzNATSStaleAck` | the guard's invariant over every interleaving, with a two-map model |
| `FuzzJetStreamMetadata` | everything `Representable` accepts survives nats.go's own header decoder, and nothing reaches the `Nats-` namespace |
| `FuzzJetStreamSubjectMapping` | no input produces a subject that breaks the protocol, a pattern that publishes, or a durable JetStream refuses |
| `FuzzJetStreamDSN` | a DSN the parser accepted is a configuration `Validate` accepts and renders without its credential, and its rendering parses back to the same resolved settings, field by field (a rendering past the 8 KiB bound excepted) |

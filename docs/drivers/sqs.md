# sqs

<!-- Fixed sections per the driver documentation. Every section must be present. -->

**Maturity:** Experimental · **Tier:** 1 · **Owner:** iqmq maintainers

## Client & version policy

The native baselines for this driver live in `benchmarks/native-baselines/` and measure the clients below against the harness's `elasticmq` image (`make bench-native CLIENTS="sqs"`). A driver number is only comparable with a baseline taken from the same client version, broker version and confirmation boundary, so the pins move together; each baseline's package comment records the settlement boundary it measures as well.

| Baseline | Client | Pinned version | Confirmation boundary |
|---|---|---|---|
| `sqs` | github.com/aws/aws-sdk-go-v2/service/sqs | `github.com/aws/aws-sdk-go-v2/service/sqs@v1.52.8` | SendMessage/SendMessageBatch response (ElasticMQ, not evidence for managed SQS) |

### Verified facts

Checked while building the native baselines; re-verify when a pin moves.

- **message and batch size.** The maximum SQS message size is 1 MiB (1,048,576 bytes) after the 2025 increase from 256 KiB, SendMessageBatch takes at most 10 entries, and the same 1 MiB limit applies to the sum of a batch's payloads.
  _Verified against: aws-sdk-go-v2 service/sqs v1.51.0 api_op_SendMessageBatch.go:13-25; AWS SQS quotas documentation._
- **body character set.** An SQS body may contain only XML, JSON or unformatted text (#x9, #xA, #xD, #x20-#xD7FF, #xE000-#xFFFD, #x10000-#x10FFFF), so binary payloads must be encoded — the baseline base64-encodes them and pays the 4/3 inflation against the size limits.
  _Verified against: aws-sdk-go-v2 service/sqs v1.51.0 api_op_SendMessageBatch.go:27-34._
- **timers and visibility.** A message timer (per-message delay) is at most 15 minutes and is not supported on FIFO queues, which only take a queue-level delay; the visibility timeout defaults to 30 seconds and cannot exceed 12 hours.
  _Verified against: AWS SQS quotas documentation (message timer, visibility timeout); AWS FIFO-queue documentation._
- **emulator evidence.** ElasticMQ and LocalStack are functional stand-ins, not performance evidence: baseline numbers taken against them describe the client and the container, never the managed service.
  _Verified against: conformance/harness/brokers.go ElasticMQ, LocalStack; the performance budgets layer 4._

## Topic / subscription mapping

A topic maps to a queue **name** by a pure function, and the name maps to a
**URL** by one `GetQueueUrl` whose answer is cached for the life of the
backend. The indirection is the service's: every SQS operation takes a queue
URL, and a URL carries the region and the account, which is not something an
application knows.

| Portable | SQS |
|---|---|
| topic `orders/eu` | queue `<prefix>orders-eu` (`/` → `-`), plus `.fifo` on the FIFO profile |
| topic that is already a URL (`https://…`) | used verbatim |
| topic named in `Config.QueueURLs` | that URL, with no `GetQueueUrl` at all |
| `SourceConfig.Subscription` | **ignored** |
| `DeliveryInfo.Source` | the queue URL |

Three things about it are load-bearing.

**The mapping is not injective.** `orders/eu` and `orders-eu` are one queue,
because a queue name takes alphanumerics, hyphens and underscores and nothing
else. It is stated rather than hidden, and `Config.Resolver` and
`Config.QueueURLs` are the two ways out.

**The subscription is ignored, and that is the profile's shape rather than an
omission.** A queue has exactly one set of messages, so every consumer of one
topic competes for them whatever `Subscription` says: two consumers of
`"workers"` compete, and so do one consumer of `"workers"` and one of
`"audit"`. `FeatureConsumerGroups` is claimed with that as its note and
`FeatureFanOut` is not claimed at all. Two independent subscriptions need
`drivers/snssqs`, where the topic is an SNS topic and the subscription is a
queue.

**A topic carrying a pattern metacharacter (`*`, `?`, `#`, `>`) is refused
with `ErrUnsupported`,** before the portable grammar is consulted. The service
has no pattern subscription, and the refusal has to be `ErrUnsupported`
because that is what the negative probe for `FeatureWildcardSubscribe`
reads; letting `mq.ValidateTopic` answer first (with `CodeInvalidArgument`)
left the claim unproved in both directions.

`Config.AutoCreate` is off by default: a driver that provisioned a
queue for a topic it could not resolve would turn a typo into a queue with a
monthly bill. `Backend.QueueName` answers what a topic becomes without any
I/O, which is what an operator creating queues by hand needs.

`Admin().ListTopics` reports each queue under `Config.QueuePrefix` as the
topic that addresses it, with the prefix and the `.fifo` suffix taken off. It
pages through every queue under the prefix, 1,000 at a time, and it leaves out
the other profile's queues: a `.fifo` queue on a standard backend, or any other
queue on a FIFO one, would map back to a topic that addresses a different
queue. Earlier versions stopped after the first 1,000 queues without saying
so, because the service sends a page token only to a request that sets
`MaxResults`, and they listed the other profile's queues too.

## Publish path & confirmation boundary

| Mode | Boundary |
|---|---|
| `ConfirmNone` | the `SendMessage` response. There is nothing weaker: the SDK has no fire-and-forget send, and the receipt reports what the publication actually reached |
| `ConfirmAccepted` | the `SendMessage` / `SendMessageBatch` response |
| `ConfirmDurable` | **the same response.** The service has stored the message redundantly across availability zones before it answers, so a durable boundary costs no extra round trip and is not refused |

`PublishBatch` is `SendMessageBatch`, always, at **ten entries** and at most
one mebibyte of payload per call. A caller's batch of any size becomes a
sequence of calls, and the whole difficulty is what comes back:

- **each entry's success is its own durable confirmation.** The service
  answers with a `Successful` list and a `Failed` list; an entry in `Failed`
  was not stored.
- the result is a `*BatchError` whose `Errs` are **index-aligned with the
  messages handed in** — not with the chunk, not with the failure list, not
  with the messages that survived the driver's own encoding. The entry
  identifier sent to the service is the message's index in the caller's
  slice, which is what makes the correlation exact.
- a message the encoder refuses — an unsupported option, metadata that does
  not fit under the strict mode — never reaches the service and its error is
  at **its** index.
- on a FIFO queue, once an entry of a message group fails, the driver sends
  nothing more of that group in later calls of the same batch. Those entries
  get a retryable not-attempted error, so you can retry the group in order.
  A message the encoder refuses stops its group the same way; earlier
  versions sent the rest of the group, so the refused message, once fixed and
  sent again, landed behind them.
  Other groups, and standard queues, carry on as before. The core splits a
  `PublishBatch` of more than 10 into pieces of 10, because 10 is the
  advertised `MaxBatchMessages`, and holds a failed key back across its
  pieces in the same way.

The driver implements `Sink` and `BatchSink` and neither `AsyncSink` nor
`OwnedSink`: both would be a goroutine pool in front of the same synchronous
HTTP request, and the core supplies those loops for a driver
that does not offer its own.

A transport failure on the way back from a send is **ambiguous**: the message
may be on the queue. So is a throttle and an internal error, both of which the
service answers after it has read the request. The specification makes that distinction the
driver's, and reporting it as a definite failure would make a duplicate look
like a loss.

The SDK's default retryer repeats a send after a connection reset, a throttle
or a server error, so the attempt that gives the answer is not always the one
the service stored. The driver classifies a failed send by every attempt the
SDK made: when any of them failed the way a stored send can fail, the
publication is **ambiguous**, whatever the last attempt met. The same holds
for each entry a retried `SendMessageBatch` answers in its Failed list: an
earlier attempt may have stored the whole batch. A send none of
whose attempts can have reached the service, because each one failed to
resolve the endpoint, stays definite and retryable. Earlier versions read the
last attempt alone, so when the service stored the first attempt, the
connection was reset and the retry could not resolve the endpoint or was
refused, `Publish` reported a definite failure, and a caller that repeated it
put the message on the queue twice.

A throttled KMS key on an encrypted queue (`KmsThrottled`) is the exception.
The service needs the key before it can store the message, so it is a
retryable throttle and **definite** on every call, a send included, like the
rest of the KMS errors. Earlier versions matched no rule and reported it as a
non-retryable `CodeUnknown`.

An answer the SDK cannot decode is classified by its HTTP status. A load
balancer, an API gateway or a reverse proxy in front of the service answers
502 or 504 with a page of its own, or 500 or 503 with no body, and the request
may have reached the service, and been stored, before it did; a success can
also come back cut off. The driver maps a 500, 502, 503 or 504 that no rule
recognises by its code, and a success whose body the SDK could not decode,
the way it maps an `InternalError`: `CodeUnavailable`, retryable, and
**ambiguous** on a send, a `Reject`'s dead-letter copy included. A receive, a
settlement or an administrative call that meets one is a plain retry. Since
every attempt of a send is read this way, a retry that then fails its lookup
leaves the send ambiguous too. An answer cut short by the caller's context, by
`Config.APITimeout` or by a read timeout keeps that failure's own code
(`CodeCanceled` or `CodeDeadlineExceeded`). Earlier versions reported these answers as a
definite, non-retryable `CodeUnknown`, and the lookup that failed after one as
a definite, retryable failure, so a stored send read as one that never
happened, a caller that repeated it put the message on the queue twice, and
an outage that passes read as a permanent failure.

An attempt whose dial failed wrote nothing, so it does not make a send
ambiguous. A send whose every attempt failed that way is definite, and one
whose earlier attempt may have been stored stays ambiguous. Its code is the
last dial's: a dial the endpoint refused, or a network it could not reach, is
a retryable `CodeUnavailable`, a connect that timed out is a retryable
`CodeDeadlineExceeded`, and a dial cut short because the caller's context
ended is `CodeCanceled`, which is not retryable. Earlier versions
read a refused dial as an attempt that may have been stored, so every send
during an outage, a `Reject`'s dead-letter copy included, was ambiguous and
not retryable. A settlement (`DeleteMessage`, `ChangeMessageVisibility`)
still reads a refused dial as possibly applied, because the SDK may have
written an earlier attempt of it and nothing classifies its attempts one by
one.

The service answers each send with the MD5 digest of the body it stored, and
the SDK refuses the whole call when one digest is not the digest of the body
sent. The driver turns that check off for each call it makes and checks each
message itself, unless the client was built with
`DisableMessageChecksumValidation`, in which case it checks nothing either. A
message stored under a digest that is not its body's, such as one a proxy
altered on the way, is reported as an **ambiguous** `CodeCorruptMessage`: it
is on the queue, though perhaps not as it was sent. The other entries of its
`SendMessageBatch` keep the service's answer about them, and a `Reject`'s
dead-letter copy that meets it leaves the original on the queue. Earlier
versions failed the whole `SendMessageBatch` as a definite `CodeUnknown`,
though the service had stored every entry, so a caller that repeated it put
every entry on the queue twice.

## Consume path

`Config.Pollers` goroutines, each one `ReceiveMessage(MaxNumberOfMessages=10,
WaitTimeSeconds=20, VisibilityTimeout=AckDeadline)`, feeding one bounded ring
(`driverkit.PushAdapter`) that `Fetch` drains. The ten is `Config.MaxMessages`,
and on a FIFO queue a receive asks for no more than the consumer's `Prefetch`
([Ordering](#ordering) has the reason).

`WaitTimeSeconds` is `Config.WaitTime` in whole seconds, rounded **up**. A
`WaitTime` under a second used to truncate to zero, which the service reads as
a short poll: an empty queue answered at once and each poller asked again as
fast as the round trip allowed.

Each `ReceiveMessage` is given that long poll plus `Config.APITimeout`. An
endpoint that takes the request and never answers (a stalled proxy or load
balancer, a frozen emulator) then fails the round: Health turns `Degraded`
with `CodeDeadlineExceeded`, and the poller asks again after its pause.
Earlier versions bounded the request by nothing but `Close`, and the SDK's
HTTP client sets no timeout of its own, so the poller waited for ever while
Health stayed `Ready` and the consumer received nothing. `drivers/snssqs`
consumes through this poller and has the same bound.

The bound is the backpressure. A poller asks the service for messages once the
ring has room for them, which is the only flow control a long poll has. The ring
takes one answer for each poller, so the driver holds up to `Pollers` ×
`MaxMessages` messages, 10 by default, ahead of the `Prefetch` your consumer asked
for. A poller asks again when the ring has room for a whole answer.

Two things are different for a consumer that takes several messages at once, as
`RunBatch` and `Receive` do, or that finds fewer than it has room for:

- The ring takes four times what the consumer took at once lately, up to the
  `Prefetch` and one answer. A batch is what one fetch finds in the ring, and with
  less there the batches would be smaller. What a run takes first, to fill its
  `Prefetch`, does not count.
- A poller asks again when the ring has room for as many messages as the last
  answers brought. The service often sends fewer than it was asked for. One message
  in the ring would otherwise keep the poller from asking, and your consumer would
  get that one. A full answer after short ones can take the ring over its size, by
  less than one answer.

In one case that costs `Run` some throughput: one poller, a `Prefetch` equal to the
concurrency, and handlers quicker than two round trips to the service. The run
then waits a round trip for some of the answers. With 10 ms for a round trip it
handled up to 18% fewer messages than under v1.1.6, and up to 5% fewer with two
pollers. With a `Prefetch` of twice the concurrency there was no difference. A
program with one poller that takes one message at a time with `Receive`, and does
not wait for the acknowledgement, gets about half: 526 messages a second and not
997, at one millisecond a message and 10 ms for a round trip. With two pollers there
was no difference there either.

The visibility windows run while the messages are in the ring. The driver keeps them
open for as long as the consumer goes on fetching or settling: it extends those with
less than half of a window left, in one `ChangeMessageVisibilityBatch` per 10. It
lets go of them once the consumer has done neither for a window longer than its
longest pause of late, and the messages go to the other consumers of the queue. Its
handlers hang then, or the program has stopped. A long pause counts for two windows
after it: a consumer that stops again within that time keeps its messages for as
long as the pause took, and up to two windows more. `DeliveryInfo.ReceivedAt` of
a message that was extended in the ring is when that was asked for, so that
`LeaseExpires` is still one window later. Up to v1.1.6 the ring took as many
messages as the `Prefetch` and each poller held one more answer, nothing extended
any of them, and behind a slow run their windows closed before anybody fetched
them.

A received message whose MD5 digest is not the digest of its body may not
carry the body that was stored. It is left on the queue and comes back when
its window passes, as an undecodable message does with no dead-letter queue;
the other messages of the answer are handed out. It is not dead-lettered even
with `Config.DeadLetterQueue` set, because the copy would carry the altered
body and the delete would take the stored one, so the queue's redrive policy,
which moves the stored message, is what ends its life if every receive meets
the same digest. The check follows the client's
`DisableMessageChecksumValidation`, as a send's does. Earlier versions failed
the whole receive, so every message of the answer stayed invisible until its
window passed, and the one message held up every receive that returned it. On
a FIFO queue the later messages of its group in the same answer are left on
the queue with it, as for an undecodable message (see
[Ordering](#ordering)).

`Close` makes visible again what the ring holds and what a poller was still
admitting, in one `ChangeMessageVisibilityBatch` per 10. It leaves
alone a message whose window has closed, or is within `Config.LeaseGuard` of
closing: that message is visible already and may be another consumer's, and
on the reading of the service the driver plans for, a release naming its
stale receipt handle makes that consumer's copy visible. Earlier versions
released those handles as well.

## Ack / nack / extend mapping

| Portable | SQS |
|---|---|
| `Ack` | `DeleteMessageBatch` (ten entries), coalesced by `Config.Settle` — family ** ** |
| `Nack` | `ChangeMessageVisibilityBatch` with `0` |
| `Nack(NackDelay(d))` | `ChangeMessageVisibilityBatch` with `d` |
| `Nack(NackDrop)` | `DeleteMessageBatch` — the one action that destroys the message |
| `Reject` / `NackDeadLetter` | `SendMessage` to `Config.DeadLetterQueue`, then `DeleteMessage` — in that order |
| `Extend(by)` | `ChangeMessageVisibility(remaining + by)` — the service measures its timeout from the call and the specification measures from the deadline, so the remaining window is added |

**`Config.Settle` is the flush policy** and decides when a coalesced
batch leaves. All four kinds ship and none is selected silently:

| Kind | When it sends | Cost | What it holds |
|---|---|---|---|
| `immediate` (**the default**) | every settlement | one request each | nothing |
| `count` | at `SettleMaxItems` | one per ten | up to nine, **for ever** if nothing more arrives |
| `time` | every `SettleInterval` | falls with the rate | whatever arrives in an interval — **unbounded** |
| `hybrid` | whichever comes first | one per ten at rate | up to nine, until the next tick |

- `count`'s worst case holds a caller inside `Ack` until something unrelated
  flushes the queue, which the specification forbids;
- `time` bounds neither the queue nor the cost at low rates;
- `hybrid` needs settlements that arrive TOGETHER, and cannot require them. A
  caller that settles in a loop — which is what a single-threaded consumer
  does, and what the specification's own scenarios do — never fills a batch, so every
  settlement waits a whole `SettleInterval`. Bound as the default it made
  the specification's `publish/fidelity` fail at 592 of 2,000 messages with
  `ErrLeaseLost` on both profiles, because the deliveries already fetched sat
  unsettled while their visibility windows ran out.

**`Config.Settle = flush.Hybrid` batches settlements when handlers settle
concurrently.** Measure request counts and settlement latency with your
workload before choosing it; no retained benchmark result establishes a speedup.

An `Ack` returns at the configured boundary: under `immediate` when its own
request does, and under the others when the batch's does. Under `time` and
`hybrid` a settlement waits for the next tick, which comes `SettleInterval`
(50 ms unless configured) after the previous tick's requests have finished,
so the wait can run past `SettleInterval` by those requests. Nothing is lost
by the coalescing (a settlement that has not been sent is one whose `Ack` has
not returned), and `Close` sends whatever is queued. `immediate` holds
nothing: each `Ack` or `Nack` is its own request, sent from the caller under
the caller's context, so no settlement waits behind another's and ten
handlers acknowledging at once make ten requests. Against root module
v1.1.1 it queued each settlement and sent it from a goroutine, and two that
arrived together could share one batch request. Dead-letter nacks are the
exception to batching under every policy: the driver sends each one as
`SendMessage` then `DeleteMessage`, one message at a time, so two that travel
together in a batch are two pairs of requests and the second waits for the
first.

**A partial `DeleteMessageBatch` is the case this mapping is written for.**
Some entries fail and some succeed; the ones that failed stay in the queue, get
their own error at their own index, and stay **settleable**, so a caller may
retry. An entry the service refuses with `ReceiptHandleIsInvalid` or
`MessageNotInflight` is `ErrLeaseLost` instead: the handle will never become
valid again.

A refused delete leaves a delivery settleable only while the driver still
vouches for it. When the message is received again while the delete is in
flight, the earlier delivery is `ErrLeaseLost` from then on, so a retry cannot
send its stale receipt handle and delete the copy the new receipt holds.
Earlier versions made it settleable again.

A settlement whose context is done before its request is made sends nothing,
because the SDK refuses such a request, so its failure is **definite** and the
delivery stays settleable. The same holds for an `Extend`, for a `Reject`
whose dead-letter queue URL could not be looked up, and for a `Reject` whose
context ends once the copy is sent and before the delete (the message is then
on both queues, a duplicate and not a loss). The consumer's settlement context
ends this way when a shutdown interrupts it. Earlier versions reported each of
these as ambiguous, so the delivery was stuck unknown and the message came
back after its window to be processed again.

A second settlement of a delivery whose settlement has finished keeps that
settlement's answer after the window closes: `ErrAlreadySettled` once settled,
`ErrSettlementUnknown` once ambiguous. A delete that did not land brings the
message back only once its window has closed, so this is the usual order.
Earlier versions answered `ErrLeaseLost` there and recorded the delivery as
lost, over the sticky unknown answer.

## Ordering

**Standard profile: no ordering is claimed, at any scope.** A standard queue
does not guarantee order, and this driver claims none —
`FeatureOrderedByKey`, `FeatureOrderedByPartition` and
`FeatureOrderedGlobally` are all unsupported. A standard queue with one
consumer at low volume very often *does* deliver in order, and relying on that
is how a program breaks the first time it scales out.

**FIFO profile: `FeatureOrderedByKey`, and only that.** `Key` becomes
`MessageGroupId`; a FIFO queue delivers one group in order. Nothing is ordered
**across** groups, so `FeatureOrderedGlobally` is not claimed on the FIFO
profile either.

One `ReceiveMessage` can return several messages of one group, in order, and
the service holds the group against later receives while any of them is in
flight. Earlier versions of this page, and the capability notes, said one
message per group per receive; the SQS developer guide's FIFO delivery logic
and the pinned ElasticMQ both return several. That matters when a message is
requeued: the later messages of its group from the same answer are already in
the driver, and while they are in flight the service will not hand the
requeued one back. So a requeue (`Nack`, with or without a delay, including
the ones `Run` makes under `OrderingStopOnFailure` and when an
`OrderingStrict` run gives a message back) also makes visible again the later
messages of its group from the same answer that the source holds and has not
handed out, without handing them out. The service then delivers the group
again in its own order, the requeued message first. A redelivery of the
requeued message that arrives while the requeue's own response is still on
its way back is left alone, with the rest of the answer it came in; earlier
versions gave that redelivery back too, so the rest of its answer could be
handed out ahead of it, and it counted one receive more than its requeues,
even with `Config.MaxMessages = 1`. A message left on the queue for a wrong
digest, or because it cannot be decoded and there is no dead-letter queue,
holds back the later messages of its group from the same answer the same way.
Earlier versions handed those messages out next, so after
`OrderingStopOnFailure` stopped on a failed message a second `Run` handled the
rest of its group before it (`m1 m2 m3 m1`).

This is exact for the messages the source still holds. One the source has
already handed out, to the application or to a runner, is not taken back: it
is the holder's to order, so a caller that fetches several of a group with
`Receive` and requeues one of them requeues the rest too, or settles them in
order.

A message whose window closes before it is settled takes the later ones of its
group that are still in the driver with it. They come again behind it, and each
counts one more receive.

**What giving a message back costs.** A message given back is received again,
and the service counts every receive, so its count rises once for each failure
of the message ahead of it, though it never failed itself. Nothing can undo
that: `ApproximateReceiveCount` rises on every receive that returns the
message, no call resets it, and keeping the message in flight instead would
hold the group so that the requeued message never comes back. The raised
count shows in three places:

- `Delivery.Attempt` is the count, and `Redelivered` is true, for a message
  that has not failed once.
- `Run`'s `WithMaxAttempts` (5 by default) reads `Delivery.Attempt`, so a
  message given back four times arrives at attempt 5 and is exhausted by its
  first failure: dead-lettered, or the run halted, by the failure policy.
- A redrive policy (`Config.MaxReceiveCount`) counts the same receives.

It applies whatever the ordering mode, `OrderingRelaxed` included, because the
driver cannot see the mode a run asked for: every FIFO requeue gives back the
rest of its group from the same answer that the source holds.

A receive on a FIFO queue asks for the consumer's `Prefetch` or
`Config.MaxMessages`, whichever is lower. A consumer with room for the whole
answer therefore has all of it in hand when one message fails, and gives
nothing back. Versions up to v1.1.6 asked for `Config.MaxMessages` whatever the
`Prefetch`: with a `Prefetch` of one and a `Config.MaxReceiveCount` of three, a
message that failed three times took the nine behind it to the dead-letter
queue, and no handler had seen them. The default `Prefetch` of 128 is more than
a receive can ask for, so its receives are the size they were. A `Prefetch`
below ten makes more `ReceiveMessage` requests than it did, and the service
bills each one.

A consumer that leaves part of an answer in the source still gives that part
back:

- `Receive` into a slice shorter than the `Prefetch`;
- `Run` with a `WithMaxInFlight` below the `Prefetch`;
- a run under `OrderingStopOnFailure` that is started again after each stop;
- any `Run` whose window the handlers of other groups hold. A receive asks for
  the `Prefetch` and not for the room left in it, so when other groups hold all
  but one place, one message of the answer is handed out and the rest wait.

There a message at the head of its group that fails every time can take the
later messages of its group from the same answer with it on every round, and
one left on the queue for a wrong digest or as undecodable always does. Whether
a failing one does depends on timing: on whether the others are still in the
source, not yet handed out, when it is requeued. With a redrive policy, up to
nine messages that never failed can go to the dead-letter queue beside it, and
without one the group stalls behind it until something moves it. A window that
is full costs them that much only when it stays full through every attempt of
the failing message, which takes handlers that are slow or stuck. Earlier
versions handed those messages out and so drained the group around the head,
out of order.

Give a consumer of the first three kinds the `Prefetch` it takes at a time (one,
under `OrderingStopOnFailure`). Only `Config.MaxMessages = 1`, or a `Prefetch`
of one, gives nothing back whatever else the consumer holds.

A small `Prefetch` costs time when the queue has few groups. `Run` gives each group
to one worker and fetches no more while the next message is for a worker that has
enough to do, so others stand idle. 600 messages of one second in 10 groups took 16
workers 320 seconds with a `Prefetch` of 32, and 146 with the default of 128.

`Config.MaxMessages = 1` makes every receive one message, so a group never has
two messages in flight, nothing is ever given back, and the counts stay exact;
order holds as well. Its cost, measured through `Run` against the pinned
ElasticMQ with as many concurrent handlers as groups: one group 1,305 against
1,433 messages a second (no loss), ten groups 2,032 against 1,587 (22% fewer);
with 10 ms added to every request, as a stand-in for a regional endpoint, one
group 89 against 90 and ten groups 100 against 90 (10% fewer). `Run` is bound
by its per-message settlement round trip, so the receive size matters little
there; a consumer that fetches batches with `Receive` makes up to ten times the
receive calls.

The key-to-group rendering is worth knowing. A key that is short printable
ASCII is used verbatim, so an ordinary key is readable in the console and
interoperable with a non-iqmq producer; anything else is `h-` followed by the
hex of its SHA-256. A collision can only **merge** groups, which adds an
ordering constraint and never removes one: the specification's "one key's messages are
delivered in order" still holds, and what a collision costs is FIFO
throughput, which is per group.

A keyless FIFO publication goes in one shared group, `iqmq-default`. The two
alternatives are worse: refusing would make an ordinary keyless publish fail on
the FIFO profile alone, and a unique group per message would silently turn the
profile a caller chose for its ordering into an unordered one. The cost is
throughput, because one group is serial.

### What the extensions cost

A run extends the visibility window of a message that waits for a worker [for
longer than five eighths of
it](../concepts/acks-and-leases.md#the-wait-for-a-worker-counts-too), and `Run`
under `mq.OrderingStrict` or `mq.OrderingStopOnFailure` that of every message it
still holds after three quarters of it
([ordering](../concepts/ordering.md#what-ordering-does-to-a-failure)). Each of
these extensions is a `ChangeMessageVisibility` call for one message, and AWS bills
it as a request. With 128 messages held at a 30 second timeout that is up to 6.8
calls a second on average, and 5.7 in an ordered run.

A run with a backlog and slow handlers makes them all the time, because each
message waits for longer than its timeout: one worker with handlers of one second
makes three to six calls for every message it handles. A longer `AckDeadline`
makes fewer, and so does a lower `Prefetch`, which leaves more of the backlog in
the queue. A run that gets through what it holds in half of the timeout makes
none.

They need the `sqs:ChangeMessageVisibility` permission. A consumer without it runs
much as it did up to v1.1.6: messages that wait for longer than their timeout are
handled although their windows have closed, the service hands them out again, and
each time counts towards a redrive policy's `maxReceiveCount`. In most settings
fewer of them reach the dead-letter queue than did then, and in some more of those
have never been with a handler. With 500 messages, four workers, one second for
each message and a `maxReceiveCount` of three, 270 went there instead of 305. No
handler had seen 32 of those, and under v1.1.6 it was 9. An ordered run [loses
their order](../concepts/ordering.md#what-ordering-does-to-a-failure) as well. Keep
(`Prefetch` + 10) × handler time ÷ concurrency at half of the timeout or less there.
The 10 are the messages that the driver holds with one poller. With keys, as on a
FIFO queue, leave out the division: one worker can have nearly all of the messages.
At 30 seconds and handlers of one second that leaves a `Prefetch` of five, with keys
or with one worker.

## Delays

| | Standard | FIFO |
|---|---|---|
| `Delay(d)` / `DeliverAt(t)` | `DelaySeconds`, at most **15 minutes** | **refused** with `ErrUnsupported` |
| `Nack(NackDelay(d))` | `ChangeMessageVisibility(d)`, ending at most **12 hours** after the receive | same |

A delay is rounded **up** to whole seconds. Rounding down would turn a
500 ms delay into no delay at all, which is the guarantee the caller asked for
being quietly withdrawn.

The service stops a message's visibility 12 hours after the receive, whatever
a change asks for, so a redelivery delay longer than 12 hours, or one that
would end more than 12 hours after the receive, is refused with
`ErrUnsupported`, the answer the SPI gives for a delayed requeue a driver
cannot honour. The refusal changes nothing, so an immediate `Nack` still
requeues the message, and `Run` holds the delivery for as much of the delay
as its lease allows and then makes that requeue, instead of abandoning the
delivery (see [A delay the driver cannot make](../reliability/poison-messages.md#a-delay-the-driver-cannot-make)). Earlier versions sent a delay of 12 hours, or a
shorter one ending past that point, and the service refused it as
`InvalidParameterValue`, which read as `InvalidArgument`: `Run` offered the
same delay twice more and abandoned the delivery, and the message came back
when its window closed. The driver measures from when the receive's answer
arrived, so a delay that ends within a round trip of the ceiling can still
meet the service's refusal.

A FIFO queue takes no per-message timer — only the queue-level `DelaySeconds`,
which is not a publication control — so `FeatureScheduledPublish` is claimed on
the standard profile and not on the FIFO one. The *redelivery* delay is
available on both, because it is a visibility change rather than a timer.

The redelivery delay is **native and durable**: the queue holds it, so it
survives this process dying. That is what makes `FeatureDelayedRedelivery` a
native claim here where it is an emulation on a log-shaped broker.

## Dead-letter queue

There are **two** routes, and a caller has to plan for both.

**The queue's own redrive policy** is the native one: the service moves a
message it has delivered `Config.MaxReceiveCount` times to
`Config.DeadLetterQueue`, with no settlement from the consumer at all. It is
what makes a message *nobody ever settles* — a handler that crashes the
process every time — safe. `TypedAdmin.SetRedrivePolicy` configures it and
`TypedAdmin.Attributes` reads it back.

**An explicit `Reject`** is the driver's: it sends the message to
`Config.DeadLetterQueue` with its provenance (`iqmq-dlq-origin`, and
`iqmq-dlq-reason` when the settlement named one) and deletes the original
**only once that send is confirmed**. The specification requires that order outright — "a
failed or ambiguous DLQ publish never acks the original" — and a driver that
deleted first would acknowledge a message it had written nowhere. When the
original's window closes while the send is answered, the original is not
deleted, because that delete could take the copy another consumer now holds:
`Reject` reports `ErrLeaseLost`, and the message is on the dead-letter queue
and comes back on its own queue as well, which is a duplicate and not a loss.

The send is a publication, so its failure is classified the way a failed
`Publish` is. A transport failure after the request left, a throttle, and a
server error (`InternalError`, `InternalFailure`, `ServiceUnavailable` or
`RequestTimeout`, or a 500, 502, 503 or 504 the SDK could not decode) can
each follow a send the service stored, and the SDK's
default retryer repeats the send on all of them, so an earlier attempt may have
been stored too. In each case `Reject` reports an **ambiguous** error, and a
second settlement of the delivery is refused with `ErrSettlementUnknown`
instead of sending a second copy. The original stays on the queue and comes
back when its window passes. A refusal the service answered, such as a
credential that may not send to the dead-letter queue, is definite, and the
delivery stays settleable. Earlier versions called the throttle and the server
errors definite, so a retried `Reject` could send a second copy while the
first was reported as never sent. On a FIFO queue the `dl-<id>` deduplication
id hid that copy only inside the service's five-minute window.

The send's attempts are read together, as a `Publish`'s are: a refusal, or a
retry that could not resolve the endpoint, after an earlier attempt that may
have been stored makes the `Reject` ambiguous too. Earlier versions reported
those as definite, and a retried `Reject` sent a second copy.

The service holds a String attribute to the body's character set, so every
character of the reason outside it (a control character, invalid UTF-8,
`U+FFFE` or `U+FFFF`) is sent as `U+FFFD`. Sent as it was, such a reason had
the service refuse the whole send, and the message could not be dead-lettered
at all.

The provenance never displaces what the message was published with. When the
copy would carry more than 10 attributes, or be larger than
`Config.MaxMessageBytes` (the service counts every attribute's name, data type
and value as well as the body), `iqmq-dlq-reason` is left off, and then
`iqmq-dlq-origin`. Earlier versions held only the count, so a message published
at the size limit had its copy refused, and no `Reject` of it, nor the move of
an undecodable one that size, could succeed.

The core's own route (`mq.WithDeadLetter`) follows the same rule. Its copy
adds up to five provenance headers (`iqmq-origin-topic`,
`iqmq-origin-subscription`, `iqmq-attempts`, `iqmq-failure`,
`iqmq-first-delivered-at`) and is published in `MetadataNativeStrict`, where
each is a message attribute. They travel as far as the attribute limit allows:
when they do not all fit in the 10 beside what the message was published with,
they are left off in the reverse of that order, `iqmq-first-delivered-at`
first and `iqmq-origin-topic` last, and the copy is sent with the rest. This holds
for any `MetadataNativeStrict` publication carrying those five keys. Earlier
versions refused the copy before any I/O, so a message spending six or more of
the 10 attributes (a key, an identifier and three headers is six, with the one
this driver keeps for the body's encoding) could not be dead-lettered by the
route: it stayed on its queue and failed again on every delivery. The core
also keeps its copy within the nine headers this driver advertises as
`MaxHeaderCount`: it leaves its provenance off in the same order until the
copy fits, so a message with five or more headers of its own is
dead-lettered with fewer provenance headers, or none. Only a copy whose own
headers number more than nine is refused, as the message itself would be on
this driver. Earlier versions of this page said the core refused a message
with five or more headers and sent you to the native route
(`mq.WithNativeDeadLetter` with `Config.DeadLetterQueue`) for it; that route
still works, and its provenance is the two attributes above.

A `Reject` on a client with **no** `DeadLetterQueue` configured is refused with
`ErrUnsupported` and destroys nothing; the delivery stays settleable, so the
caller may requeue it instead. Only an explicit destination authorises a route
off the queue.

**A message the driver cannot decode is moved to `Config.DeadLetterQueue` as
soon as it arrives**, by the same send-then-delete a `Reject` makes. The copy is
the raw body with the message attributes it was published with, and its
`iqmq-dlq-reason` starts `undecodable:`. It never reaches a handler, and no
later receive could decode it either. With no dead-letter queue (or one that is
the consumer's own queue), or when that send fails, the driver leaves the
message invisible for the rest of the window
its receive opened, so it comes back once per `AckDeadline` and a redrive
policy set on the queue outside the driver still counts each receive. On a
FIFO queue it holds its message group until something moves it, and the later
messages of its group that came in the same answer are left on the queue with
it, so the group comes back in order. Earlier
versions made it visible again at once, so the next poll received it again:
about 40,000 `ReceiveMessage` calls a second against the in-process fake, each
one a billed request on AWS, for as long as the message stayed on the queue.
Set a dead-letter queue if your producers can write messages this consumer
cannot read. `Health` is no signal for them: the poll that receives one reports
`Degraded` and its own success clears it straight away.

`TypedAdmin.Redrive` starts a `StartMessageMoveTask`, which drains a
dead-letter queue back to its source. It is asynchronous at the service: the
call returns a task handle and the messages move afterwards, so a caller that
wants to know the move finished watches the destination. It creates nothing,
whatever `Config.AutoCreate` says: a source or destination that names no queue
is refused with `CodeNotFound`. Earlier versions created the missing queue
under `AutoCreate`, empty and under the name as given, so a typo in the
destination moved the messages into a new queue nobody read.

## Headers & limits

A message carries **at most ten message attributes**, and this driver spends
some of them. Each reserved name is present only when the field it carries is
set:

| Attribute | Carries |
|---|---|
| `iqmq-k` | `Message.Key` (Binary) |
| `iqmq-id` | `Message.ID` |
| `iqmq-enc` | the body encoding: `b64`, `nil` or `empty` |
| `iqmq-env` | set when the body is an iqmq envelope |
| `iqmq-ct`, `iqmq-ce`, `iqmq-cid`, `iqmq-cause`, `iqmq-reply`, `iqmq-ts` | the typed properties |

The question for this driver is what happens to the **eleventh** piece of
metadata, and `MetadataMode` is the answer:

| Mode | A message that does not fit |
|---|---|
| `MetadataNativeStrict` (default) | **refused** before any I/O, with an error naming why; except that when only the attribute count does not fit, the core dead-letter route's five provenance headers travel as far as the attribute limit allows, `iqmq-first-delivered-at` given up first and `iqmq-origin-topic` last, and the message is sent |
| `MetadataAdaptive` | the whole message is encoded into the body as an iqmq envelope |
| `MetadataPortableEnvelope` | every message is enveloped, so a non-iqmq consumer reads base64 |
| `MetadataLenientDrop` | headers are dropped from the end of the list, with a metric |

Four things make a message not fit: more than ten attributes, a header key that
is not a legal attribute name, a repeated header key (an attribute set is a
map), and — in **every** mode, refused rather than enveloped — a header key
colliding with one of this driver's reserved names.

**Binary header values are native.** The service's `Binary` attribute type
carries an arbitrary byte value, so `FeatureBinaryHeaders` is a native claim.
The attribute *name* still has to be a legal attribute name. A value the
service's character set cannot hold goes into a `Binary` attribute whatever its
type — including an identifier or a property, which is why the decoder reads
every string field through the value rather than through `StringValue`.

**An empty header value is carried, not refused.** The service refuses an
attribute with an empty value of either type, so the driver sends an empty
value as a `String.iqmq-empty` attribute (a `String` with a custom type label)
holding a placeholder, and the decoder hands back an empty value for it. A
consumer that is not this driver sees the placeholder `-`.

**Header ORDER is not preserved natively.** An attribute set is a map, so the
order a publisher wrote its headers in is not on the wire at all; the driver
decodes in attribute-name order, so two consumers of one message see the same
order and a test is reproducible. A caller that needs the published order
preserved uses `MetadataPortableEnvelope` or `MetadataAdaptive`.

**The body is TEXT.** The service accepts only the XML character set, so an
arbitrary byte string has no native representation, and `Config.Body` is the
policy with all three answers shipped: `auto` (the default) passes text through
and base64-encodes what it must; `text` refuses a non-text body before any
I/O; `base64` encodes everything and costs a third of the size limit. A nil
body and an empty body are both carried and are distinguished, because the
service refuses an empty `MessageBody` outright.

The advertised limits, every one of them read out of the pinned SDK (see
"Verified facts" above):

| Limit | Value |
|---|---|
| `MaxMessageBytes` | 1 MiB, or `Config.MaxMessageBytes` when smaller |
| `MaxBatchMessages` | 10 |
| `MaxBatchBytes` | 1 MiB |
| `MaxHeaderCount` | **9** — ten attributes less the encoding marker this driver always reserves |
| `MaxDelay` | 15 minutes (standard profile only) |
| `MaxLease` | 12 hours |
| `MaxHeaderBytes` | **unknown**, deliberately: the service bounds the whole message and states no separate header ceiling, and the specification forbids reading an unadvertised limit as zero |

## Reconnect

**There is none, and that is the honest answer rather than an omission.** SQS
is request/response over HTTPS: there is no connection to lose, no dial loop,
and no generation to bump. `driverkit.Reconnector` is not used, and
`Hooks.OnReconnect` is never fired — firing it for a request that failed would
report an event that did not happen.

A per-request failure is the SDK's to retry, and it does: the default
`aws.Retryer` handles a throttle and a 5xx. What this driver adds is the
classification — which of those failures is ambiguous.
A send is classified by every attempt the retryer made, not by the last one
alone (see the publish path).

A consumer's failed poll has no call to return from, so `Client.Health()` is
the only place it shows: a deleted queue and an expired credential both leave
`Receive` waiting. `Health` reads `Degraded`, with the latest failure, while any
open consumer's polls are failing. Each consumer's failure counts on its own.
Its next good poll clears it, and so does closing that consumer, but another
consumer's good poll does not. Up to v1.1.6 the client had one state that any
good poll cleared, so with one queue deleted and another consumer receiving ten
messages a second, `Health` read `Ready` most of the time.

## At-least-once window

**From the receive to the delete.** A message is invisible for the visibility
timeout and becomes visible again if nobody deletes it, so a handler that takes
longer than the window has its message delivered to somebody else.

The sharp edge is what happens next, and it is the reason this driver has a
**local lease check**. The service will accept a `DeleteMessage` for a receipt
handle whose message another consumer now holds: the delete does not fail, and
the message is gone. There is no API that asks "do I still hold this?", so the
only place the refusal can happen is in the driver, before the call. Every
settlement compares the delivery's recorded deadline against the injected
clock and answers `ErrLeaseLost` when the window has passed or is within
`Config.LeaseGuard` of passing.

The comparison is made again immediately before each request leaves, not only
when the settlement starts. A batched settlement sends one request per ten
deliveries, and a dead-letter route per delivery, one after another, and a
settlement waits for an `Extend` of the same delivery that is still on its way,
so a delivery can see its window close behind them. Such a delivery reports
`ErrLeaseLost` and nothing is sent for it. Earlier versions sent its delete
after the window had closed and reported a success.

It is a **local** view and the driver says so. It cannot see a window another
process shortened, and it deliberately refuses on a window this process
believes has passed even when the service would still have accepted the
delete. Both directions of that trade are the safe one: the cost is a
redelivery, and the alternative is deleting somebody else's work.

`Extend` is checked against the window itself, not the window less
`LeaseGuard`. The guard is a margin for the delete; an extension is the call
that keeps the window open, and refusing it inside the guard lost deliveries
whose window had not closed — every one of them, under a lease scheduler whose
lead was shorter than the guard. The deadline an extension records is measured
from before the call, so the settlement after it is still checked, guard and
all, against a window the service granted.

A second case the clock cannot catch: the same message received **twice** by
one source, because its window passed or because somebody made it visible
again early. Both handles are valid at the service. The source marks the
earlier delivery superseded the moment the later one arrives, so a settlement
for the earlier handle reports `ErrLeaseLost` rather than deleting the message
the later delivery owns. Earlier means the earlier receive, which the window
tells apart, and not the earlier admission: with more than one poller, one that
a slow dead-letter queue holds up can admit its copy after another has received
the message again. Earlier versions let the copy admitted last win,
so that stale copy marked the fresh delivery lost: the message sat invisible
under the fresh receipt with nobody working on it, or the fresh delivery's
`Ack` was refused and the message was processed twice.

Across processes the lease check is the only defence, and a window another
consumer shortened is invisible to it. That is a property of the service and
not of the driver: a visibility timeout is advisory, and a deployment that
cannot tolerate a double delete uses the FIFO profile, whose group holds the
second delivery back until the first is settled.

`Extend` moves the local view with the service's, or the next settlement would
be refused against a deadline that is no longer the window. It also decides
WHAT to ask the service for. `Delivery.Extend` moves the deadline "at least
`by` further into the future" and `ChangeMessageVisibility` measures its
timeout from the call, so the driver sends the *remaining* window plus `by`:
sending `by` alone — which it did until the specification — set the window to
`by` from now and shortened the lease of any delivery with more than `by` left.
An extension whose sum passes the service's twelve hours is refused with
`CodeInvalidArgument` rather than clamped to the ceiling and reported as a
success, because a clamp moves the deadline by less than was promised.

A run that extends leases does not add. It asks for the window to close no sooner
than one visibility timeout from now, so the window keeps its length however long
the run holds the message. Up to v1.1.6 such a run went through `Extend`, and
what was left each time stayed on top. The window of a message held for an hour
was then 22 minutes long, and when the process died nobody received the message
until all of that had passed.

An extension and a settlement of the same delivery reach the service one after
the other. Both set the visibility window from the moment the service reads
them, so the one that lands last decides when the message is visible again,
and the runner's lease scheduler can be extending a delivery at the moment its
handler nacks it. An `Extend` whose settlement is already in flight is refused
with `ErrSettlementInProgress`, and a settlement that starts while an `Extend`
is on its way waits for the service's answer and goes after it. Earlier
versions sent the two side by side, so a requeue `Nack` with a delay could have
its delay replaced by the rest of the window plus the extension. The wait ends
when the settlement's context does, with a definite failure that leaves the
delivery settleable; earlier versions waited for the extension's whole round
trip, up to `Config.APITimeout`, and every delivery after it in the same batch
waited too.

Nothing in the portable API reports what your own `Extend` bought:
`DeliveryInfo` is the snapshot your handler was given, so `LeaseExpires` still
names the deadline from before and `Extend` returns only an error. A caller has to
assume the documented minimum, which on this driver is now true. What a run did
while the message waited for the handler is in the snapshot.

## Config & DSN

    sqs://AKIAEXAMPLE:secret@aws?region=eu-west-1&settle=hybrid
    sqs://x:x@127.0.0.1:9324/dev-?region=elasticmq&insecuretransport=true

The authority's user is the access key ID and its password the secret access
key, which makes this the first driver whose DSN carries a real credential —
and therefore the first whose `secrets/redaction` conformance scenario runs
rather than skips. `Config.String`, `Config.DSN` and `Config.LogValue` all
redact the secret and the session token and all keep the **access key ID**,
which is not a secret: a redacted DSN that did not say which principal it was
built for would be useless in a log.

The host is the endpoint. `aws` is the sentinel that means "the SDK's own
regional endpoint for `region`", and it exists because the shared parser
refuses an authority carrying credentials and no host — SQS is the first driver
whose endpoint is a *parameter* rather than part of the authority, so nothing
had hit it. An `http://` endpoint needs
`insecuretransport=true`, which is how a plaintext endpoint stays deliberate.

| Parameter | Setting |
|---|---|
| `region`, `accountid` | the region signing needs, and the account |
| `fifo`, `contentbaseddedup` | the profile, and its queue attribute |
| `autocreate` | let the driver create a queue (opt-in) |
| `pollers`, `maxmessages`, `waittime` | the consume shape; ten and twenty seconds are the service's maxima |
| `ackdeadline`, `leaseguard` | the visibility timeout, and how early a settlement is refused |
| `settle`, `settlemaxitems`, `settleinterval` | the flush policy |
| `body` | `auto`, `text` or `base64` — the binary-body policy |
| `maxmessagebytes` | override the advertised message limit for a smaller queue |
| `deadletterqueue`, `maxreceivecount` | the redrive policy |
| `retention`, `apitimeout` | a created queue's retention, and the bound on one call |
| `sessiontoken`, `insecuretransport` | a temporary credential, and plaintext |

`Config.Credentials` takes an `aws.CredentialsProvider` the caller built, which
is how a deployment reaches the SDK's default chain — environment, instance
role, SSO, web identity — without this module depending on the SDK's `config`,
`sts` and `sso` modules. `OpenWithClient` is the same escape hatch one level
up: a caller who needs a custom HTTP client, a middleware stack or that chain
builds the `*sqs.Client` and hands it over with explicit ownership.

There is **no silent fall-through to the environment**: a configuration with no
credentials and no provider signs anonymously, which an emulator accepts and a
real endpoint refuses at once. A driver that picked up a stray
`AWS_SECRET_ACCESS_KEY` would be talking to an account nobody named.

## Known gotchas

- **A stale receipt handle deletes the message anyway.** This is the one to
  read twice. The service does not refuse a delete for a superseded handle, so
  nothing but the driver's local lease check and its supersession bookkeeping
  stands between a slow handler and deleting another consumer's work. Across
  *processes* only the lease check applies, and it cannot see a window somebody
  else shortened.
- **`count` can hold a settlement for ever.** Nine settlements followed by
  silence are held until something else flushes the queue, and `Ack` does not
  return until the delete has happened. It is the cheapest arm and the reason
  `rules["A32"]` refuses it as a default.
- **`time` bounds nothing.** Between two ticks it queues whatever arrives:
  `flush.Policy.MaxHeld` reports −1 for it and for nothing else.
- **Header order is lost in native mode** (see "Headers & limits").
- **Two subscription names are one queue.** `SourceConfig.Subscription` is
  ignored, so two "independent" subscriptions compete. `drivers/snssqs` is the
  fan-out.
- **A queue has no history and no position.** `StartLatest` and
  `StartEarliest` are the same position, a consumer opened after a publication
  receives it, and a time or a sequence is refused with `ErrUnsupported`.
- **FIFO needs a deduplication identifier.** A publication with no `DedupKey`
  is given a unique one, so two identical bodies are two messages. Turning
  `contentbaseddedup` on makes the service discard the second publication of an
  identical body for five minutes, which is a message loss a caller has to ask
  for.
- **The FIFO dead-letter queue must also be a `.fifo` queue**, which
  `Config.Validate` enforces before any request.
- **A sub-second visibility timeout is rounded up to one second.** The service
  takes whole seconds and zero means "no lease at all". Every fraction is
  rounded up, `TypedAdmin.SetVisibilityTimeout`'s included; that method used
  to cut it off, so 500 ms was written as zero.
- **`Purge` is once per minute.** The service answers
  `PurgeQueueInProgress` for a second one inside sixty seconds, which maps to
  `CodeConflict` rather than to a retryable failure: a caller that retried
  immediately would be refused for the rest of the minute.
- **`DeleteSubscription` is refused.** A subscription *is* the queue, so
  deleting one would delete the topic; answering "done" would be worse than
  refusing, and `DeleteTopic` is the operation that exists.
- **Emulator numbers are not evidence.** ElasticMQ and LocalStack describe the
  client and the container (layer 4).
- **Test each emulator separately.** Queue visibility attributes and
  per-receive overrides can behave differently. Run `TestConformance_sqs` and
  `TestConformance_sqs_localstack` against the intended environments before
  assuming their behaviour is equivalent.

## Maturity & tier

See the pinned client version and the module tests when evaluating this driver.

## Driver-specific critical tests

| Test | What it holds |
|---|---|
| `TestCriticalVisibilityExpiry` | the window passes: the message comes back, and the stale holder's delete is refused with `ErrLeaseLost` **before any API call** — because the call would succeed |
| `TestCriticalPartialDeleteBatch` | three entries of ten fail: the seven that succeeded are gone and report nil, the three that failed are still in the queue, report their own error at their own index, and are still settleable |
| `TestCriticalStaleReceiptHandle` | one message, two valid handles, the clock standing still: only the supersession bookkeeping can refuse the older one, and deleting the bookkeeping fails this test while deleting the lease check does not |
| `TestCriticalFIFOGrouping` | one group is ordered and a group's later message is held while an earlier one is in flight; different groups are not ordered together, which is what makes *not* claiming `FeatureOrderedGlobally` honest |

Beside them: `TestFailedDeadLetterSendNeverAcksTheOriginal` (the order),
`TestADeadLetterSendIsClassifiedAsAPublication` (a failed dead-letter send is
ambiguous exactly when a failed `Publish` is),
`TestAPublicationTheSDKRetriedIsClassifiedByEveryAttempt` (a send the SDK
retried is ambiguous when an earlier attempt may have been stored, whatever
the last attempt met),
`TestAnUndecodableMessageWaitsOutItsWindow` and
`TestAnUndecodableMessageIsDeadLettered` (a message the driver cannot decode
costs one receive per window, or moves to the dead-letter queue raw),
`TestAFailingFIFOMessageIsDeadLetteredAlone` (a message that fails until a
redrive policy takes it leaves the rest of its group to the handler),
`TestAmbiguousSettlementIsSticky` (the sticky unknown),
`TestExtendMovesTheWindow` (the local view moves with the service's), and three
fuzz targets — `FuzzSQSAttributes`, `FuzzSQSPartialResults` and
`FuzzSQSReceiptHandling`. The first found two defects in its first minute: an
envelope that encoded what it could not decode, and a reserved-name collision
accepted under `MetadataAdaptive`.

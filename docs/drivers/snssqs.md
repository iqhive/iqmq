# snssqs

<!-- Fixed sections per the driver documentation. Every section must be present. -->

**Maturity:** Experimental · **Tier:** 1 · **Owner:** iqmq maintainers

A **topic** is an SNS topic. A **subscription** is an SQS queue subscribed to it
with `RawMessageDelivery=true`. One publication reaches every subscribed queue,
and each queue's consumers compete for their own copy. Everything from the
queue inward is `drivers/sqs` — this driver opens a whole SQS backend over the
same credentials and wraps its sources.

## Client & version policy

Two clients, pinned together, because a fan-out speaks to two services.

| Client | Pinned version | What it does here |
|---|---|---|
| `github.com/aws/aws-sdk-go-v2/service/sns` | `v1.46.0` | the publish path, the topic and the subscription |
| `github.com/aws/aws-sdk-go-v2/service/sqs` | `v1.51.0` | everything from the queue inward, through `drivers/sqs` |

`DriverInfo.ClientName`/`ClientVersion` name the SNS client, because that is
what this module wraps; `Backend.SQS().Info()` names the other one.

### Verified facts

Checked while building the driver and the native baselines; re-verify when a
pin moves.

- **fan-out shape.** SNS-to-SQS fan-out is measured through the SQS side: the publish boundary is the SNS Publish response, the delivery boundary is the subscribing queue, and a subscription filter policy is evaluated by SNS on message attributes (or on the body with FilterPolicyScope MessageBody), so a driver that maps headers to attributes changes what the filter can see.
  _Verified against: AWS SNS message-filtering documentation; conformance/harness/brokers.go LocalStack._
- **message size.** An SNS message is at most 256 KiB (262,144 bytes, not characters) — a QUARTER of the mebibyte an SQS queue takes — and `PublishBatch` takes at most 10 entries with the same 256 KiB applying to the sum of a batch's payloads.
  _Verified against: aws-sdk-go-v2 service/sns v1.46.0 api_op_Publish.go (Message constraints), api_op_PublishBatch.go._
- **body character set.** An SNS `Message` must be a UTF-8 string under the same XML character set an SQS body is (#x9, #xA, #xD, #x20-#xD7FF, #xE000-#xFFFD, #x10000-#x10FFFF), and it may not be empty; so `Config.Body` is the same three-way policy `drivers/sqs` has, and a nil or empty payload travels as a placeholder with the `iqmq-enc` marker.
  _Verified against: aws-sdk-go-v2 service/sns v1.46.0 api_op_Publish.go (Message is required, UTF-8, 256 KB)._
- **no per-message timer.** `PublishInput` has no delay or delivery-time parameter of any kind. An SQS queue has `DelaySeconds`; SNS has nothing, so `mq.Delay` and `PublishOptions.DeliverAt` are refused before any I/O.
  _Verified against: aws-sdk-go-v2 service/sns v1.46.0 api_op_Publish.go (the whole input struct)._
- **raw message delivery.** `RawMessageDelivery=true` on an SQS subscription makes the queue's message body the published body and maps the SNS message attributes onto the SQS message attributes unchanged. Without it the body is a JSON notification (`{"Type":"Notification","MessageId":…,"Message":"<the body>","MessageAttributes":{…}}`) and the SQS message carries no attributes.
  _Verified against: aws-sdk-go-v2 service/sns v1.46.0 api_op_Subscribe.go (Attributes, RawMessageDelivery); AWS SNS raw-message-delivery documentation._
- **subscription identity.** An SNS subscription has no name: `Subscribe` returns an ARN and a subscription is identified by its protocol and endpoint. There is no "get the subscription for this topic and this queue" call, so the driver lists the topic's subscriptions and matches on the endpoint ARN.
  _Verified against: aws-sdk-go-v2 service/sns v1.46.0 api_op_Subscribe.go, api_op_ListSubscriptionsByTopic.go, types.Subscription._
- **queue access policy.** A real account needs the destination queue's `Policy` to allow `sns.amazonaws.com` to `sqs:SendMessage` on it, conditioned on the topic's ARN; without it SNS cannot deliver. The driver writes that policy only on a queue that has none, when it creates the subscription or the queue, and a queue whose existing policy has no such grant is refused by `EnsureSubscription` and at open rather than subscribed to receive nothing, for a subscription that was already there as well as a new one. A policy the driver cannot parse is not refused, and the open goes ahead (`Config.NoQueuePolicy` skips both). Neither emulator enforces it, so no test in this repository proves the grant works.
  _Verified against: AWS SNS "Fanout to Amazon SQS queues" documentation; conformance/harness/brokers.go LocalStack (no IAM enforcement)._
- **emulator evidence.** LocalStack is a functional stand-in, not performance evidence, and it is the only one here: ElasticMQ implements SQS and no SNS at all. Numbers or claims taken against it describe the client and the container, never the managed service.
  _Verified against: conformance/harness/brokers.go LocalStack; the performance budgets layer 4._

## Topic / subscription mapping

A portable topic maps to an SNS topic **name** by a pure function, and the name
maps to an **ARN** by one `CreateTopic` (idempotent at the service) whose answer
is cached for the life of the backend. `EnsureTopic`, and an
`EnsureSubscription` or a consumer's open that may create the topic, do not
take the cached answer: they ask `CreateTopic` every time, which is the lookup
and the repair in one call. A `(topic, subscription)` pair maps to an
SQS queue **name**, and the queue's **ARN** — read from the queue, never built
from its URL — is what `Subscribe` takes as an endpoint.

`EnsureSubscription` and a consumer's open look the queue up, find the
subscription and check its raw delivery and its queue's access policy on every
call, and never answer from what the backend resolved before. Something other
than this backend (a second process, `iqmq topology`, the console) can remove a
subscription or its queue, turn raw delivery off or replace the policy. Earlier
versions answered from memory, so after that `EnsureSubscription` and
`EnsureTopic` said nil and recreated nothing, and a consumer opened after raw
delivery was turned off was handed SNS's JSON notification as every body. Up
to v1.1.4 the queue's URL still came from the inner `drivers/sqs` driver's
cache, so after another process deleted a subscription's queue, the backend
that had resolved it answered `EnsureSubscription` and every open under
`AutoCreate` with `NotFound` until it restarted; it now creates the queue
again, with the access policy, and the SNS subscription that was left on the
old queue's ARN delivers into it.

`Admin().ListTopics` reports each SNS topic under `Config.TopicPrefix` as the
portable topic that addresses it: the prefix comes off and the escapes below
are undone. A topic this configuration did not name, under another prefix or
none or named in a way the mapping does not produce, is left out. Earlier
versions reported the SNS name as it stands, so `DeleteTopic` of a listed name
mapped it again: under a prefix it answered `NotFound`, and with none the
listed name of `orders_` (SNS `orders_u`) was the portable name of `orders_u`,
so a cleanup that deleted what it listed deleted the other topic. With a
`Config.Resolver` the mapping is the caller's and has no inverse here, so the
names are reported as SNS holds them.

| Portable | SNS / SQS |
|---|---|
| topic `orders/eu` | SNS topic `<TopicPrefix>orders_-eu` (`/` → `_-`, `_` → `_u`) |
| topic named in `Config.TopicARNs` | that ARN, with no lookup at all |
| topic that is already an SNS ARN | used verbatim, **verified** with `GetTopicAttributes` |
| topic `orders/eu` + subscription `billing` | SQS queue `<QueuePrefix><TopicPrefix>orders_-eu__billing` |
| `SourceConfig.Subscription` | the QUEUE — the opposite of `drivers/sqs`, where it is ignored |
| `DeliveryInfo.Topic` | the SNS topic (the inner driver's queue name is replaced) |
| `DeliveryInfo.Source` | the queue URL the copy came from |
| `Config.DeadLetterQueue` | a queue NAME, per subscription |

Five things about it are load-bearing.

**The mapping is injective.** An SNS topic name and an SQS queue name take
alphanumerics, hyphens and underscores and nothing else, and a portable topic
or subscription can also hold a `/`. So the underscore is an escape: `/` is
written `_-`, an underscore of the caller's own is written `_u`, and
alphanumerics and hyphens stand for themselves. A queue name joins the topic
name and the subscription with `__`, which no escaped half contains. Read left
to right, every name decodes one way, so for given prefixes no two topics share
an SNS topic and no two `(topic, subscription)` pairs share a queue:

| Portable | SNS topic or SQS queue |
|---|---|
| `orders/eu` | `orders_-eu` |
| `orders-eu` | `orders-eu` |
| `orders_eu` | `orders_ueu` |
| `orders-eu` + `billing` | `orders-eu__billing` |
| `orders` + `eu-billing` | `orders__eu-billing` |
| `orders` + `eu/billing` | `orders__eu_-billing` |

It matters more here than on a driver without fan-out. Two subscriptions
sharing one queue are one SNS subscription, because the driver finds a
subscription by its endpoint, so their consumers split one copy of each message
between them with no error. Two topics sharing one SNS topic deliver every
publication to both topics' subscribers. The prefixes are prepended as they
stand: they are namespaces, so two deployments sharing an account choose
prefixes neither of which begins the other. `Config.Resolver`,
`Config.TopicARNs` and `Config.QueueResolver` remain for a deployment whose
topics and queues are named by something else.

`TestNameMappingIsInjective` checks this over every topic and subscription of
up to four characters drawn from `a`, `-`, `_` and `/`. The three tests in
`namecollision_test.go` check the consequence through the in-process servers:
two subscriptions of one topic each get a copy, and no subscription receives
what was published to another topic, whether the two names differ by `/`
against `-` or by where a hyphen sits.

**A composed queue name that will not fit is hashed, not refused.** An SNS
topic name may be 256 characters and a queue name may be 80, so two entirely
legal inputs compose past the queue side's budget. A composed name of 80
characters or more then keeps a readable head and ends in a hyphen and 16 hex
characters of SHA-256 over the whole identity: both prefixes, the topic and the
subscription. Truncating alone would give two different pairs one queue, and
one subscription's consumers would settle the other's messages. A hashed name
is always exactly 80 characters and a readable one at most 79, so a
subscription whose readable name spells another pair's hashed name is hashed
in turn rather than given that pair's queue. A subscription whose *characters*
a queue name cannot hold is still refused on its own, so which answer a
deployment gets does not depend on how long its topic is.

An escaped topic is longer than the portable one by one character for each
`/` and each `_`, and the SNS topic name is still refused past 256 characters.

**A topic ARN reaches this driver only through the SPI or `Config.TopicARNs`.**
`mq.ValidateTopic` refuses a name with colons in it, so `Client.Publisher` never
passes one through. The verbatim branch is for a caller composing the SPI
directly; a caller using the portable client names topics and maps them.

**A topic carrying a pattern metacharacter (`*`, `?`, `#`, `>`) is refused with
`ErrUnsupported`,** before the portable grammar is consulted. An SNS
subscription names one topic ARN and the service has no pattern subscription;
the refusal has to be `ErrUnsupported` because that is what the negative
probe for `FeatureWildcardSubscribe` reads.

**A `.fifo` topic name is refused.** SNS's FIFO topic is a different capability
table — ordering, deduplication, FIFO-queue subscribers only — and this driver
implements the standard topic, so the name is refused with `ErrUnsupported`
rather than accepted into a profile that does not exist. `DriverInfo.Profile` is
`"standard"` and says so.

`Config.AutoCreate` is off by default. A fan-out has THREE things to
create — a topic, a queue and a subscription — so a driver that provisioned by
default would turn a typo into three resources with a monthly bill.
`Admin().EnsureSubscription` is the explicit form, and on this broker it matters
more than on most: **a publication to a topic with no subscriptions is accepted
and delivered nowhere**, so a subscriber created after a publication never sees
it. It creates the queue and the SNS subscription whatever `AutoCreate` says,
as `Admin().EnsureTopic` creates the topic, and the queue it creates is the SQS
driver's, with that driver's attributes. It does not create a missing
`Config.DeadLetterQueue` with `AutoCreate` off, which is the SQS driver's own
rule: the call fails `CodeNotFound` naming that queue. Earlier versions refused
the subscription's queue with `AutoCreate` off, so the explicit form failed in
the default configuration.

A delete never provisions. `Admin().DeleteSubscription` of a subscription
that does not exist, or whose queue does not, answers `CodeNotFound` and
creates nothing. Earlier versions created the queue under `AutoCreate`, a queue
nothing then removed, and refused saying `AutoCreate` was off. The SNS
subscription is found by the queue's ARN, which is read from the queue, so
when an operator has deleted the queue by hand the subscription is not found
and stays, delivering into nothing: remove it with `DeleteTopic` or the SNS API.

`Config.AccountID` lets the driver build a topic ARN without a lookup. With
none set, a call that may not create the topic (a delete,
`TypedAdmin.Subscriptions`, or an open with `AutoCreate` off) finds the topic
by paging `ListTopics`: one call per hundred topics in the account and
region, all under one `Config.APITimeout`. A topic it finds is cached for the
backend. One it does not find is listed for again on every lookup, so a caller
that retries an open on a missing topic lists the account each time, and
`ListTopics` has a low per-account request quota. It needs `sns:ListTopics`,
and a refusal names `Config.AccountID`. Earlier versions refused instead, so a
cleanup job or a second process with no `AccountID` could not delete a topic
or a subscription it had not created itself.

## Publish path & confirmation boundary

| Mode | Boundary |
|---|---|
| `ConfirmNone` | the SNS `Publish` response — there is no weaker boundary; the SDK has no fire-and-forget publication |
| `ConfirmAccepted` | the SNS `Publish` response |
| `ConfirmDurable` | the SNS `Publish` response |

All three are the same boundary and none costs an extra round trip: the service
has stored the message redundantly across availability zones before it answers.
`Receipt.Confirmation` reports the **resolved** mode, which is what the specification asks —
the receipt says what this publication waited for, not the strongest thing that
happened to be true.

**What the response does not mean.** It does not mean a copy is in any queue.
The fan-out happens after it, so a consumer may see the message a moment later,
and a subscription created after the publication never sees it at all. A caller
that read `ConfirmDurable` as "a consumer can see it now" would be reading a
promise nobody made; the capability note says so.

`Receipt.MessageID` is SNS's `MessageId`, which identifies the **publication**.
Each subscribing queue mints its own SQS `MessageId` for its own copy, so the
identifier a publisher holds and the identifier a consumer sees are different
numbers. Correlate on `Message.ID` (which travels in the `iqmq-id` attribute),
not on the receipt.

`PublishBatch` sends at most ten entries per call and splits on both the entry
count and the 256 KiB payload sum. Each entry's outcome is its own: the service
answers with a `Successful` list and a `Failed` list, and the result is a
`*mq.BatchError` whose `Errs` are **index-aligned with the caller's slice** —
not with the chunk, not with the failures. The entry identifier sent to the
service is the message's index, which is what makes the correlation exact
rather than positional. `FeatureAtomicBatchPublish` is not claimed, because a
partial batch is exactly what happens.

**Refused before any I/O** (and the specification makes a silent drop a
disqualifier):

| Option | Why |
|---|---|
| `mq.Delay`, `PublishOptions.DeliverAt` | SNS has no per-message timer at all  |
| `mq.TTL` | no per-message expiry; the queue's `MessageRetentionPeriod` is the only one |
| `mq.Priority` | no priority |
| `PublishOptions.Partition` | no partitions |
| `mq.DedupKey` | a standard topic has no deduplication; a FIFO topic does and is refused by name |
| a body over `Config.MaxMessageBytes` | `ErrMessageTooLarge` |
| a header key colliding with `iqmq-*` | the reserved prefix, refused in every metadata mode |

The delay refusal happens **before** the shared mapping runs, and that ordering
is the point: the mapping is `drivers/sqs`'s, an SQS queue *does* have
`DelaySeconds`, and it would happily return a publication with the delay in a
field SNS's `Publish` has no parameter for.

## Consume path

`Config.Pollers` concurrent `ReceiveMessage` calls per source, each a long poll
of `Config.WaitTime` (default and maximum twenty seconds, sent in whole seconds
and rounded up, so a fraction never becomes a short poll) for at most
`Config.MaxMessages` (default and maximum ten) messages, feeding one bounded
ring (`driverkit.PushAdapter`) whose bound is what turns a slow consumer into
backpressure on the pollers. It is `drivers/sqs`'s consume path exactly, on the
subscription's own queue.

That includes how a received copy whose MD5 digest is not the digest of its
body is handled: the driver
checks each copy's digest itself, unless the SQS client was built with
`DisableMessageChecksumValidation`, and leaves a copy whose digest is wrong on
its queue until its window passes, while the other copies of the answer are
handed out.

The one thing this driver adds is putting the **portable topic back**. The inner
driver is opened with the queue NAME as its topic — on that driver a topic *is*
a queue — so every delivery arrives naming the queue, and the specification wants "the topic
the message was published to". `DeliveryInfo.Source` is left as the queue URL,
because that is the field that should say which copy this is.

`ApproximateReceiveCount` → `DeliveryInfo.Attempt`, per copy. A count the
service did not send reads as zero, which the specification makes "the broker does not count
attempts" rather than "attempt zero".

`StartLatest` and `StartEarliest` are the same position and both are accepted; a
time or a sequence is refused with `ErrUnsupported` before any I/O. A queue has
no history: a settled message is deleted and an unsettled one is at the head.

## Ack / nack / extend mapping

Every one of these acts on **one copy in one queue**.

| Portable | SNS / SQS |
|---|---|
| `Ack` | `DeleteMessage`, or `DeleteMessageBatch` through `driverkit.BatchSettler` |
| `Nack` (requeue) | `ChangeMessageVisibility` with timeout 0 — immediately visible, attempt count incremented |
| `Nack` with a delay | `ChangeMessageVisibility` with the delay, which must end within twelve hours of the receive |
| `Nack` (drop) | `DeleteMessage` — the one action that destroys the copy |
| `Reject` / `Nack` (dead-letter) | `SendMessage` to `Config.DeadLetterQueue`, then delete the original **only once the send is confirmed** |
| `Extend` | `ChangeMessageVisibility` with the new timeout, measured from the call, but never past twelve hours from the receive |
| a settlement whose window has passed | `ErrLeaseLost`, **before** the API call |
| a second settlement of one delivery | `ErrAlreadySettled`, after the window as well |
| a settlement racing another | `ErrSettlementInProgress` |
| an ambiguous settlement | `ErrSettlementUnknown`, sticky for ever |
| a settlement whose context is done before its request | a definite failure that leaves the delivery settleable |

A run extends the windows of the messages that wait long for a worker, and an
ordered run those of everything it holds, one billed call for each message, as on
[a queue of its own](sqs.md#what-the-extensions-cost).

**The local lease check is why a stale settlement is refused at all.** The
service accepts a `DeleteMessage` for a receipt handle whose message another
consumer now holds: the delete does not fail, and the message is gone. There is
no API that asks "do I still hold this?", so the refusal can only happen before
the call (inherited).

The consume and settle half is `drivers/sqs`'s, so this driver has that
driver's behaviour at the version its `go.mod` requires. The `drivers/sqs`
fixes to which receipt a source vouches for when two pollers receive one
message, to what `Close` releases, to a settlement's answer after its window,
to a settlement whose context is done or ends while it waits for an `Extend`,
to the dead-letter copy's size, and to a dead-letter send the SDK retried
reach this driver from `drivers/sqs` v1.1.2, which it requires;
`docs/drivers/sqs.md` describes each.

**Settlement is per queue.** This is the fan-out's one trap and it is worth
stating twice: one publication becomes N messages with N receipt handles, N
visibility windows and N attempt counts. A subscriber that acknowledges has
acknowledged its copy; the other N−1 are untouched. There is no operation in
this driver that settles "the publication", and `Backend.OpenSource` keeps no
per-topic cache that could make one. The specification's
`fanout/isolation` scenario checks exactly this against the container.

## Ordering

**Nothing is ordered.** A standard SNS topic delivering into standard SQS
queues orders neither a key's messages, nor a partition's, nor the topic's, and
the fan-out adds a second reason: a publication becomes N independent messages
in N queues, so there is no shared order to speak of even when each queue
happens to deliver in order.

`FeatureOrderedByKey`, `FeatureOrderedByPartition` and `FeatureOrderedGlobally`
are all absent. The guarantee "one key's messages are delivered in order"
does not hold here, and a caller that needs it wants an SNS **FIFO** topic
delivering into FIFO queues — which is a different capability table and a
profile this driver refuses by name rather than implements.

The conformance report **skips** the three negative ordering scenarios, and the
reason is the kit's rather than the driver's: the negative probe publishes
thirty-two messages under one key and fails the driver if they arrive in order.
That is the right test for a FEATURE ("the driver says it cannot do this; prove
it refuses") and the wrong one for a GUARANTEE ("the service does not promise
this"), and a single consumer against an emulator never reorders at all. The
skip reason is published in the report.

## Delays

**Publication delay: none.** SNS has no per-message timer, so `mq.Delay` and
`PublishOptions.DeliverAt` are refused with `ErrUnsupported` before any I/O and
`FeatureScheduledPublish` is absent. `Limits.MaxDelay` is left **unknown**
rather than zero: a zero with `Known` true would say "the longest delay is
nothing", which is a different claim.

This is the difference a caller porting a publisher from `drivers/sqs` meets
first — that driver claims `FeatureScheduledPublish` natively, because a queue
has `DelaySeconds`.

**Redelivery delay: native, per copy.** `Nack` with a delay is
`ChangeMessageVisibility` with it, which must end within twelve hours of the
receive, where the queue stops a message's visibility. One that would
end later is refused with
`ErrUnsupported` before anything is sent, and `Run` holds the delivery for as
much of the delay as its lease allows instead, then requeues it (see
[A delay the driver cannot make](../reliability/poison-messages.md#a-delay-the-driver-cannot-make)).
The delay
survives a process death, because it is the queue that holds it. Whole
seconds, rounded **up**, so a sub-second delay is never withdrawn.

A deployment that needs a delayed *publication* publishes to an SQS queue
directly with `drivers/sqs` and has SNS deliver into it, or uses a
`DelaySeconds` default on the queue (which is a queue attribute, not a
publication control).

## Dead-letter queue

Two routes, both **per subscription**, which is the only place a fan-out can put
one: a message N subscribers failed to handle failed N times independently, so
there is no dead-lettering "the publication".

1. **The queue's own redrive policy** (`Config.DeadLetterQueue` +
   `Config.MaxReceiveCount`, or `Backend.SQS()`'s `TypedAdmin.SetRedrivePolicy`)
   moves a copy the service has delivered `MaxReceiveCount` times, with no
   settlement from the consumer at all. It is what makes a message nobody ever
   settles safe.
2. **An explicit `Reject`** sends the copy to `Config.DeadLetterQueue` with its
   provenance (`iqmq-dlq-origin`, `iqmq-dlq-reason`) and deletes the original
   only once that send is confirmed. The reason, and then the origin, is left
   off when the copy would otherwise carry more than 10 attributes. Once this
   driver requires a `drivers/sqs` release that has the size fix, they are
   also left off when the copy would be larger than `Config.MaxMessageBytes`
   (SNS's 256 KiB unless set lower). A failed or ambiguous send never
   acknowledges the original. A `Reject` with no `DeadLetterQueue`
   configured is refused with `ErrUnsupported` rather than destroying the
   message.

The core's own route (`mq.WithDeadLetter`) publishes its copy through this
driver's sink, which encodes as `drivers/sqs` does, so its five provenance
headers give way to the 10 attributes in the order [the SQS page](sqs.md)
gives, once this driver requires a `drivers/sqs` release that has the change.

A copy the SQS driver cannot decode never reaches a handler, so neither route
sees it fail. With `Config.DeadLetterQueue` set, the driver moves it there raw
as soon as it arrives, with an `iqmq-dlq-reason` that starts `undecodable:`.
With no dead-letter queue, or when that send fails, the copy stays invisible
for the rest of its window and comes back once per `AckDeadline`, so a redrive
policy set on the queue outside the driver still counts it.

`FeatureDeadLetter` is claimed as `EmulatedDurable` with both routes in the
note, because the destination is an SQS queue and therefore durable.

**SNS's own subscription `RedrivePolicy` is not wired.** That is the
dead-letter queue for deliveries *SNS itself* could not make — a queue that has
been deleted, a permission that was revoked — and it is a different failure from
a consumer that could not process a message. It is the operator's, through the
console or Terraform; `TypedAdmin.Attributes` reads it.

## Headers & limits

| Limit | Value | Source |
|---|---|---|
| `MaxMessageBytes` | 262,144 (256 KiB) | SNS `Publish` |
| `MaxBatchMessages` | 10 | SNS `PublishBatch` |
| `MaxBatchBytes` | 262,144 | SNS `PublishBatch` |
| `MaxHeaderCount` | 9 | ten message attributes minus the body-encoding marker this driver reserves |
| `MaxHeaderBytes` | **unknown** | neither service states one separately from the message limit |
| `MaxDelay` | **unknown** | SNS has no per-message timer |
| `MaxLease` | 12 h | the subscribing queue's visibility timeout |

Headers become SNS message attributes, which raw message delivery maps onto SQS
message attributes unchanged. A value the character set cannot carry travels in
the `Binary` attribute type, which is what makes `FeatureBinaryHeaders` a native
claim; the attribute **name** still has to be a legal attribute name
(alphanumerics, hyphens, underscores, periods; no leading, trailing or doubled
period; not beginning with `AWS.` or `Amazon.`). Neither service takes an
attribute with an empty value, so an empty header value travels as a
`String.iqmq-empty` attribute holding a placeholder, as in the SQS driver, and
comes back empty.

SNS also refuses a `String` attribute value holding a character outside the
Basic Multilingual Plane (an emoji, say), which it calls a surrogate value,
although the queue service takes one. The driver sends such a value to SNS as
`Binary`, holding the same UTF-8 bytes, and it comes back unchanged. This
covers the identifier and the properties as well as the headers. Earlier
versions sent it as a `String`, and SNS refused the whole publication.

The reserved attributes are `drivers/sqs`'s, because the mapping is:
`iqmq-k` (key), `iqmq-id`, `iqmq-enc` (body encoding),
`iqmq-env` (envelope marker), `iqmq-ct`, `iqmq-ce`, `iqmq-cid`, `iqmq-cause`,
`iqmq-reply`, `iqmq-ts`. A caller's header colliding with one of them is refused
in **every** metadata mode.

The four modes, and what each does with metadata that will not fit:

| Mode | Behaviour |
|---|---|
| `MetadataNativeStrict` (default) | refuses, before any I/O |
| `MetadataAdaptive` | envelopes only the messages that need it |
| `MetadataPortableEnvelope` | always envelopes; every message on the queue has the same shape and a non-iqmq consumer reads base64 |
| `MetadataLenientDrop` | drops what will not fit, from the end of the header list, with a counter |

## Reconnect

**There is none, and there is nothing to reconnect.** Both services are
request/response over HTTPS: there is no link to lose, no session to
re-establish and no generation to invalidate. `Hooks.OnReconnect` is never
fired — firing it for a request that failed would report an event that did not
happen.

What a caller reads instead is `Client.Health()`, which is the **worse of the
two halves**. The publish half has no background work and nothing to fail in;
the consume half runs the pollers, so everything a health report can say about
this driver comes from the inner one. A poller's failed `ReceiveMessage` is
`HealthDegraded` with the failure, and it is not terminal: the next round
retries after 500 ms, and a good poll of the same subscription clears it, as
closing its consumer does. A good poll of another subscription does not. A
queue that has been deleted, or a credential that has expired, shows up there
and nowhere else. A deleted topic does not: the publish that names it returns
the error. Up to v1.1.6 any subscription's good poll cleared the failure, so
with one queue deleted and another subscription receiving ten messages a second,
`Health` read `Ready` most of the time.

`Client.Ping` reaches **both** services — SNS's `ListTopics` and the inner
driver's own `ListQueues` — because a client that can publish and not consume is
not a healthy fan-out client. Neither consumes a message nor creates topology.

## At-least-once window

Two windows, in series, and neither has an upper bound a caller can configure
away.

1. **SNS's.** The service retries a delivery it could not make, so a subscriber
   can see a duplicate of a publication SNS thought had failed.
2. **The queue's.** A copy whose visibility window passes before it is deleted
   is delivered again. `Config.AckDeadline` sets the window,
   `Config.LeaseGuard` is how long before it closes the driver stops trusting
   the delivery, and `Extend` moves it.

A publication whose `Publish` failed **after** the request left the socket is
reported as **ambiguous**: the service may have accepted it and lost the
reply, and on a fan-out an accepted message is already on its way to every
subscribed queue — so a driver that reported a definite failure would make N
duplicates look like a loss. A throttle on a publication is ambiguous for the
same reason; a throttle on an administrative call is not.

The SDK's default retryer repeats a publication after a connection reset, a
throttle or a server error, so the attempt that gives the answer is not always
the one SNS accepted. The driver classifies a failed `Publish` or
`PublishBatch` by every attempt the SDK made: when any of them failed the way
an accepted publication can fail, the failure is **ambiguous**, whatever the
last attempt met. The same holds for each entry a retried `PublishBatch`
answers in its Failed list: an earlier attempt may have been accepted whole.
A publication none of whose attempts can have reached SNS,
because each one failed to resolve the endpoint, stays definite and
retryable. Earlier versions read the last attempt alone, so when SNS accepted
the first attempt, the connection was reset and the retry could not resolve
the endpoint or was refused, the failure read as definite, and a caller that
repeated it sent every subscribed queue a second copy.

A throttled KMS key on an encrypted topic (`KMSThrottlingException`) is a
throttle that is retryable and **definite** on every call, a publication
included: SNS needs the key before it can accept the message, which is why
the rest of the KMS errors are definite too. Earlier versions reported it as a
non-retryable `CodeUnavailable`, as if the key were unusable.

An answer the SDK cannot decode is classified by its HTTP status. A load
balancer, an API gateway or a reverse proxy in front of SNS answers 502 or 504
with a page of its own, or 500 or 503 with no body, and SNS may have accepted
the publication, and fanned it out, before it did; a success can also come
back cut off. The driver maps a 500, 502, 503 or 504 that no rule recognises
by its code, and a success whose body the SDK could not decode, the way it
maps an `InternalError`: `CodeUnavailable`, retryable, and **ambiguous** on a
publication. An administrative call that meets one is a plain retry. Since
every attempt of a publication is read this way, a retry that then fails its
lookup leaves the publication ambiguous too. An answer cut short by the
caller's context, by `Config.APITimeout` or by a read timeout keeps that
failure's own code (`CodeCanceled` or `CodeDeadlineExceeded`). Earlier versions reported these
answers as a definite, non-retryable `CodeUnknown`, and the lookup that failed
after one as a definite, retryable failure, so an accepted publication read
as one that never happened, a caller that repeated it sent every subscribed
queue a second copy, and an outage that passes read as a permanent failure.

An attempt whose dial failed wrote nothing, so it does not make a
publication ambiguous. A publication whose every attempt failed that way is
definite, and one whose earlier attempt may have been accepted stays
ambiguous. Its code is the last dial's: a dial the endpoint refused, or a
network it could not reach, is a retryable `CodeUnavailable`, a connect that
timed out is a retryable `CodeDeadlineExceeded`, and a dial cut short because
the caller's context ended is `CodeCanceled`, which is not retryable. Earlier versions read a refused dial as an attempt SNS may have
accepted, so every publication during an outage was ambiguous and not
retryable.

`FeatureExactlyOnceDelivery` is absent and there is nothing that makes a
delivery exactly-once. The answer applies unchanged: handlers are
idempotent, and `x/idempotency` is where the deduplication lives.

## Config & DSN

```go
client, err := snssqs.Open(ctx, snssqs.Config{
    Region:          "eu-west-1",
    AccessKeyID:     "AKIAEXAMPLE",
    SecretAccessKey: "…",
    AccountID:       "000000000000",
    AutoCreate:      false,   // three resources, opt-in
})
```

`Config.Validate` is pure — no I/O, no call to either service — and it ends by
validating the configuration the inner SQS driver will be built with, so every
refusal `drivers/sqs` wrote is this driver's refusal too, with no second copy to
keep in step.

The secret access key and the session token are `dsn.Secret`s, so neither
`Config.String()` nor a slog record nor an error built from one can carry them.
The access key ID is **not** a secret and is rendered, which is what
makes a redacted DSN still say which principal it was built for.

```
snssqs://AKIAEXAMPLE:secret@aws?region=eu-west-1&accountid=000000000000
snssqs://test:test@127.0.0.1:4566?region=localstack&insecuretransport=true&autocreate=true
```

The host `aws` means "the services' own regional endpoints" and takes no port;
any other host is an explicit endpoint for **both** services, which is how
LocalStack's edge endpoint is reached. It exists because `dsn.Parse` refuses an
authority with credentials and no host, so a production DSN cannot be written in
the hostless form (inherited). The path is
`Config.TopicPrefix`.

Parameters: `region`, `partition`, `accountid`, `queueprefix`, `autocreate`,
`noqueuepolicy`, `filterscope`, `pollers`, `maxmessages`, `waittime`,
`ackdeadline`, `leaseguard`, `settle`, `settlemaxitems`, `settleinterval`,
`body`, `maxmessagebytes`, `deadletterqueue`, `maxreceivecount`, `retention`,
`apitimeout`, `sessiontoken`, `insecuretransport`. An unknown parameter is a
construction error naming it.

**There is deliberately no `filterpolicy` parameter.** A policy is a JSON object
with quotes, braces and commas in it, and a DSN is a place people paste into a
shell: the percent-encoded form is unreadable and the raw form does not parse.
`Config.FilterPolicies` is a typed map keyed by subscription name, and
`TypedAdmin.SetFilterPolicy` is the runtime form.

### The filter policy, which is the conditional capability

`FeatureServerFilter` is **Conditional**, and the specification requires a conditional
support to state its condition — `driverkit`'s capability builder refuses one
with an empty note, so it cannot be forgotten. The condition:

- a policy in `Config.FilterPolicies` for that subscription, applied when this
  driver **creates** the subscription, or set afterwards with
  `TypedAdmin.SetFilterPolicy`. Without an entry there is no server-side filter
  at all and every message reaches its queue.
- `Config.FilterPolicyScope` decides what the policy is evaluated against.
  `attributes` (the service's default) filters on message attributes, which on
  this driver are the message's **headers**; `body` filters on the body parsed
  as JSON.

A policy is never written over an existing subscription's by opening a client:
changing which messages a live subscriber receives is an operator's decision,
not a restart's.

SNS takes one subscription attribute per call, so `TypedAdmin.SetFilterPolicy`
cannot change the scope and the policy at once. When the scope changes it
removes the old policy, writes the scope and then writes the new policy, so
while the change is under way the subscription receives every message: more
than either configuration delivers, never less. A filter that keeps messages
away from a subscriber for compliance does so again only once the call has
returned nil, and on the real service once the change has propagated. A call
that fails after the removal puts the old scope and policy back; if that fails
too, its error says so and the subscription has no filter until the call is
repeated. A change of the policy alone has no such window. The call reads the
subscription's attributes first, so it needs `sns:GetSubscriptionAttributes`
as well as `sns:SetSubscriptionAttributes`. Earlier versions wrote the scope
first, which put the old policy under the new scope and dropped messages both
configurations deliver.

The claim's **positive** direction is unverified in the conformance report,
because the specification has no portable probe for a server-side filter — so the generated
matrix renders it as unsupported, which is the only honest answer for something
nobody checked. The driver's own
`TestCriticalFilterPolicyKeepsAMessageOutOfOneQueueOnly` proves it against the
in-process pair, in both directions: the filtered subscription receives the
matching publication and not the other, and the unfiltered one receives both.

## Known gotchas

**A publication to a topic with no subscriptions is accepted and delivered
nowhere.** Nothing fails, nothing warns, and a `Publish` that returns nil means
SNS stored the message — not that anybody will read it. Call
`Admin().EnsureSubscription` before you publish, or provision with Terraform.
`TypedAdmin.Subscriptions` lists how wide a fan-out really is.

**A subscription created after a publication never sees it.** There is no
history: SNS delivers to the subscriptions that exist at the moment of
publication. `FeatureReplay` is absent for this reason as well as for the
queue's.

**An attributes-scope filter policy cannot see an enveloped message's headers.**
Under `MetadataAdaptive` or `MetadataPortableEnvelope` the headers are inside the
body and the only attribute left is `iqmq-env`, so a policy written against
header names matches nothing and the subscription silently receives nothing. Use
`MetadataNativeStrict` on a filtered subscription, or filter on the body.

**An attributes-scope filter policy cannot match a header sent as `Binary`.**
SNS ignores `Binary` attributes when it evaluates a policy, and a header value
travels as `Binary` when it is not text or when it holds a character outside
the Basic Multilingual Plane. Keep a header that a policy filters on to text
inside that plane.

**Header order is not preserved.** Message attributes are a map, so the order a
publisher wrote its headers in is not on the wire. The decoder returns them in
NAME order so that two consumers of one message see the same order; a caller who
needs the published order uses the envelope (inherited).

**`DeleteTopic` leaves the queues, and `DeleteSubscription` leaves the queue.**
Both are deliberate: a queue may hold messages nobody has consumed, and a
portable operation that destroyed them would be the one thing that
loses data silently. `TypedAdmin.Queue` names the queue, and
`Backend.SQS()`'s admin is what deletes it.

**The queue access policy is written only for a queue that has none.** A queue
that already carries a `Policy` is a queue somebody configured, and a driver
that silently rewrote IAM would be a worse failure than a subscription that
needs one line of Terraform. Such a policy is read instead: one with no grant
for the topic is refused, with `CodeInvalidConfig`, by `EnsureSubscription`
and at open, whether the driver is creating the subscription or finds it
there. A policy the driver cannot read (a shape its reader does not know) is
not refused; a condition value written unquoted, such as
`"aws:SecureTransport": false`, is read as its text. The policy is written
when the driver creates the subscription, or creates the queue of one that
was already there (after a hand deletion), whichever call does it, a
`TypedAdmin` call under `AutoCreate` included. SQS asks a caller to wait a
second before it uses a new queue, so the driver asks for one it has just
created again for up to two seconds when SQS says it does not exist.

Once the driver has read the `CreatedTimestamp` of the queue it created, it can
tell that queue from another of the same name. If the policy write then fails,
the next call on the same backend that may create writes it, on that queue
only. Until then an open with `AutoCreate` off, which writes nothing, is
refused with `CodeInvalidConfig`: call `Admin().EnsureSubscription`.

If the call fails before that (no answer to `CreateQueue`, or none to the
read), the backend cannot tell whether the queue it finds next time is the one
it asked for or one you made. While the SNS subscription exists, it writes no
policy on that queue, and it refuses the subscription with `CodeInvalidConfig`,
at `EnsureSubscription` and at open, for as long as the queue has none. You
have three ways out: give the queue a policy, set `Config.NoQueuePolicy`, or
delete the queue, wait the 60 seconds SQS takes to release its name, and call
`Admin().EnsureSubscription`. A service that reports no `CreatedTimestamp`
leaves the backend in the same position after a failed write.

Four cases stay silent, and on a real account the subscription then receives
nothing:

- A new process remembers none of this, so repeat a call that failed before
  you restart.
- A new queue that stays invisible for longer than the two seconds is taken
  for one that was deleted.
- The AWS SDK repeats a `CreateQueue` that was not answered, and the driver
  sees only the last answer. If the first was applied and the repeat refused
  (expired credentials, say), the driver takes the queue for one it did not
  create.
- A queue with no policy that the driver did not create is left as it is, so
  an emulator set up by hand keeps working.

The driver can write a policy on a queue you made in two cases, and only if the
queue has none. Creating the SNS subscription writes one on whatever queue has
the name. For a subscription that was already there, SQS can answer the driver's
`CreateQueue` as if it had created a queue that is yours: you made it, with the
same name and attributes, after the driver's lookup, or shortly enough before
that the lookup did not show it yet.

Earlier versions looked at the policy only when they created the subscription,
so a policy replaced later was opened without a word and a recreated queue was
left with none. `Config.NoQueuePolicy` turns the whole step off. Neither
emulator enforces the policy, so **no test in this repository proves this step
works.**

**The publisher's message identifier and the consumer's are different numbers.**
SNS's `MessageId` identifies the publication; each queue mints its own for its
copy. Correlate on `Message.ID`.

**the fidelity figure is lowered to 400 messages** (from the 100,000, and
from the SQS driver's 2,000). Every message is an SNS `Publish`, a fan-out and a
receive against an emulator that is slower per call than ElasticMQ; the figure
keeps one scenario inside the suite's per-scenario timeout. The specification asks a driver
that lowers it to say so, and this is that.

**One emulator, not two.** ElasticMQ has no SNS, so the cross-check that found
two of the defects — a claim one emulator proves and the other does not — is
not available here. What covers the consume half is `drivers/sqs`'s own report
against both.

## Maturity & tier

See the pinned client version and the module tests when evaluating this driver.

## Driver-specific critical tests

Four, one per state the SERVICES decide and that no amount of correct code can
produce on demand against a real endpoint. They run against
`internal/snsfake` — an in-process SNS that fans out into `drivers/sqs/sqsfake`
by calling its `SendMessage`, which is what raw message delivery *is* — and each
was watched failing under a deliberate mutation before it was made to pass.

| Test | What it holds |
|---|---|
| `TestCriticalNonRawSubscriptionIsRefused` | a subscription without raw delivery is refused at open, in **both** wrong states (the attribute absent, which is the service's default, and present-and-false) — and the same path with raw delivery on opens, delivers and round-trips, so the refusal is not "refuse everything" |
| `TestCriticalOneSubscriberSettlementLeavesTheOtherCopyAlone` | both copies are taken before either is settled; acking one leaves the other **settleable** (nil, not `ErrAlreadySettled` or `ErrLeaseLost`), the two deliveries name different sources, and a `Reject` by one leaves the other in flight |
| `TestCriticalPublishBatchPartialResultsAlignWithTheCallersSlice` | ten entries, three failed by position: every index carries its own answer, the seven that succeeded are in **every** subscribed queue and the three that failed are in none |
| `TestCriticalFilterPolicyKeepsAMessageOutOfOneQueueOnly` | the filtered subscription receives the matching publication and not the other, **and** the unfiltered one receives both — a policy that excluded everything would pass a weaker test |

Beside them: `TestADelayedPublicationIsRefusedAtTheSink` (checked at the SPI,
because the core already refuses a delay for a driver that does not advertise
the feature — a test through the client would pass with the driver's own
refusal deleted), `TestEnableRawDeliveryRepairsASubscriptionTheDriverRefuses`
(refused, repaired, consumed), `TestHealthReportsTheWorseOfTheTwoHalves`,
`TestAdminDeleteSubscriptionLeavesTheQueue`, and
`TestTheCompositionKeepsEveryOptionalSettlementSurface` — the one thing the
composition could lose silently, since a fan-out source that wrapped the inner
settler in a facade of its own would forward `mq.Settler` and retire the specification's
batched settlement and lease extension with nothing in the portable API to say
so.

Two fuzz targets. `FuzzSNSAttributes` is the publication mapping, the two
attribute translations and the round trip raw delivery closes, with the name
and body grammars **restated** in the target rather than shared with the
encoder that produced them. `FuzzFakeTopic` holds the in-process SNS server
itself to fan-out conservation, the raw-versus-non-raw difference,
subscription identity and isolation — because four critical tests and the other
fuzz target rest on that server, so a server that lies is a test suite that
lies.

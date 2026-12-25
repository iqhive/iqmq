# kafka (franz-go)

<!-- Fixed sections per the driver documentation. Every section must be present. -->

**Maturity:** Experimental · **Tier:** 1 · **Owner:** iqmq maintainers

## Client & version policy

The native baselines for this driver live in `benchmarks/native-baselines/` and measure the clients below against the harness's `redpanda` image (`make bench-native CLIENTS="franzgo kafkago sarama"`). A driver number is only comparable with a baseline taken from the same client version, broker version and confirmation boundary, so the pins move together; each baseline's package comment records the settlement boundary it measures as well.

| Baseline | Client | Pinned version | Confirmation boundary |
|---|---|---|---|
| `franzgo` | github.com/twmb/franz-go | `github.com/twmb/franz-go@v1.22.5` | acks=all on an idempotent producer (client default), ProduceSync |
| `kafkago` | github.com/segmentio/kafka-go | `github.com/segmentio/kafka-go@v0.4.51` | RequiredAcks=RequireAll set explicitly, synchronous WriteMessages |
| `sarama` | github.com/IBM/sarama | `github.com/IBM/sarama@v1.61.1` | Producer.RequiredAcks=WaitForAll with Idempotent=true, SyncProducer |

### Verified facts

Checked while building the native baselines; re-verify when a pin moves.

- **franz-go defaults.** franz-go produces with acks=all and an idempotent producer by default; idempotency is only turned off by DisableIdempotentWrite, and its default partitioner (UniformBytesPartitioner) hashes keys with murmur2, so partition assignment matches the Java client.
  _Verified against: franz-go v1.22.5 pkg/kgo/config.go:694,703 and pkg/kgo/partitioner.go:254,278._
- **Sarama defaults.** Sarama's NewConfig defaults are weaker than franz-go's: Producer.RequiredAcks is WaitForLocal (acks=1) and Producer.MaxMessageBytes is 1 MiB; an idempotent producer additionally requires RequiredAcks=WaitForAll, Net.MaxOpenRequests=1 and Retry.Max>=1.
  _Verified against: Sarama v1.60.2 config.go:569-570,811-824._
- **Sarama partitioner compatibility.** Sarama's default hash partitioner uses FNV-1a, not Kafka's murmur2, and NewReferenceHashPartitioner only fixes the sign handling; matching the Java client exactly needs NewCustomPartitioner with a murmur2 hash function.
  _Verified against: Sarama v1.60.2 partitioner.go:170-195,250-264; franz-go pkg/kgo/partitioner.go:540-560._
- **kafka-go maintenance and acks.** segmentio/kafka-go carries no maintenance-mode or deprecation notice for the project, but kafka.NewWriter and kafka.WriterConfig are deprecated in favour of the Writer struct — and a zero-valued Writer.RequiredAcks means RequireNone, because only the deprecated constructor rewrites 0 to RequireAll.
  _Verified against: kafka-go v0.4.51 README.md and writer.go:499-511._
- **message size.** The broker's default message.max.bytes is 1 MiB, so a 100-message batch of 64 KiB payloads must be split; Sarama splits a produce set when a partition's buffer would reach Producer.MaxMessageBytes, and franz-go splits at ProducerBatchMaxBytes.
  _Verified against: Sarama v1.60.2 produce_set.go:316-336; Kafka broker default._

## Topic / subscription mapping

| iqmq | Kafka |
|---|---|
| topic | topic, prefixed with `Config.TopicPrefix` verbatim |
| subscription | consumer group |
| `Message.Key` | record key (murmur2 partitioner, Kafka-compatible) |
| `Message.Headers` | record headers, binary and duplicate-preserving, in order |
| `Message.Body` | record value (`nil` is a tombstone and stays `nil`) |
| `DeliveryInfo.Partition` / `.Offset` | partition and offset, always populated |
| ordering lane | partition |

The mapping is the **identity** plus the prefix, and a topic Kafka cannot carry
is refused rather than transformed. Kafka's grammar — `[a-zA-Z0-9._-]`, at most
249 bytes, never `.` or `..` — is a subset of what the specification allows, so:

- a name outside it is `CodeInvalidArgument` before any I/O;
- a name carrying a regular-expression metacharacter is `ErrUnsupported`, on
  the assumption that somebody is asking for a pattern subscription (see
  **Known gotchas**);
- `Config.TopicPrefix` is used **verbatim**, separator included. `acme.` gives
  `acme.orders`. The driver does not insert a separator of its own, because
  Kafka has none and inventing one would make the deployment's own tooling —
  `kafka-acls`, a Grafana query — point at a topic nobody configured.
  `Admin.ListTopics` lists only the topics under the prefix, with the prefix
  stripped: another deployment's topics on the same cluster are not this
  one's.

`Admin.ListTopics` never lists a topic the broker says does not exist, and on
a context that has already ended it yields the context's error. franz-go
answers a listing from its cached metadata for `MetadataMinAge` (5 s by
default), and the cache keeps what a request naming a topic was told, such as
an `EnsureSubscription`'s wait for a topic that does not exist. That topic was
yielded as a failure, `CodeNotFound` `UNKNOWN_TOPIC_OR_PARTITION`, and the
listing stopped there, on an ended context too.

A subscription is **required**: Kafka has no anonymous group, and a driver that
invented one would give two processes the same durable position by accident.

A consumer group spans topics, so a subscription name used on two topics is
one group with a position on each. `Admin.Stats(topic, sub)` reports the
group's backlog on that topic alone, and every figure is unknown for a topic
the group has no position on. Kafka 4 answers the describe `Stats` asks first
with `GROUP_ID_NOT_FOUND` both for a group nobody made and for a group of the
consumer protocol (KIP-848, a Java consumer with `group.protocol=consumer` or a
franz-go one with `ServerSideBalancer`), which is not a classic group. On that
answer `Stats` reads the group's committed offsets, as `Purge` does: a group
with a position on the topic has its depth and lag, one with positions on other
topics alone has every figure unknown, and one with no committed offset at all
is `CodeNotFound` naming the subscription (`IsSubscriptionNotFound`), as
`Purge` answers it. It used to answer every figure unknown and no error for
both. A live consumer-protocol group that has committed nothing yet is
therefore `CodeNotFound` too, until its first commit; the driver's own
subscriptions are classic, so one with a consumer connected never reads that
way. `Purge` and `DeleteSubscription` read the committed offsets and
not the describe, so a consumer-protocol group is purged and deleted as a
classic one is. A round trip that fails, such as an offset fetch the
coordinator answers with `COORDINATOR_LOAD_IN_PROGRESS` until the request times
out, or an end offset the broker cannot list, is an error and never unknown
figures. A group is live while a consumer of its name is connected on any
topic, and Kafka takes a position for a live group from its members alone,
which is what `EnsureSubscription` and the start positions below have to work
with.

`Admin.DeleteSubscription(topic, sub)` deletes the consumer group only when
the group's committed offsets name no other topic. A group with a position on
another topic loses this topic's offsets alone, with `OffsetDelete` (Kafka 2.4
and later), and keeps its other positions; deleting the whole group used to
restart the subscription on the other topic at its reset offset. The
coordinator refuses to delete a group that has live members. It refuses to
delete a topic's offsets while a live member consumes that topic, which is
`CodeConflict`, and allows it while the live members consume only other
topics. A broker without `OffsetDelete` refuses it as `ErrUnsupported`, a
mapping that rests on franz-go's message ("broker is too old"). The topic name
is checked as every other call's is, so a name Kafka cannot hold is
`CodeInvalidArgument` and a pattern is `ErrUnsupported`.

`Admin.Purge(topic, sub)` does not destroy records: it commits the end offsets
for the group, so the subscription resumes at the end and the backlog is
skipped, and the records stay in the log for whoever else reads it. A
subscription is the group on the topic, not on each partition, so every
partition the client's metadata holds moves to its end, a partition added
while no consumer ran among them. A group with no position on the topic, one
nobody made or one with a position on another topic alone, is no subscription
of it, and `Purge` answers `CodeNotFound` (`IsSubscriptionNotFound`) and
commits nothing, as the memory engine does. It used to commit the end of
every partition for whatever group it was named, so a `Purge` of a
subscription nobody had made made one at the end of the log, and a consumer
of it opened with `StartEarliest` skipped what the log held. A committed
offset the broker could not read is that error, not a missing position.

`Admin.EnsureTopic` returns once the broker reports the topic, whether it
created it or found it. A broker learns of a new topic a moment after
`CreateTopics` returns, and a loaded one can take seconds, so a consumer
opened straight after an `EnsureTopic` that returned at once took the topic
for one that does not exist yet, and skipped what was published before the
group assigned it the partitions. A caller whose own context is cancelled,
or passes its deadline, during the wait gets that context's error. The wait
lasts up to `Config.RequestTimeout` (30 s by default), or to the caller's
deadline when that comes first, and a topic the broker still does not report
then is `CodeUnavailable` and retryable. A caller's deadline later than that
bound no longer stretches the wait: `iqmq topology apply` under its 60 s
`--timeout` waited the whole 60 s for a topic that does not exist and was
told `DeadlineExceeded`, not the driver's own answer at 30 s.
`Admin.EnsureSubscription` waits for the
topic in the same way, and a topic that does not appear in that time is
`ErrTopicNotFound`, which `IsTopicNotFound` reports as the topic missing,
not the subscription: a Kafka subscription is a position on its topic, and
there is none to commit. So an `EnsureSubscription` on a topic that does not
exist takes the whole 30 s before it fails. It used to return nil having
committed nothing, so everything published until the subscription's first
consumer opened was skipped.

`Admin.EnsureSubscription` returns every failure to save the subscription's
position, and reports none of them to the health. A coordinator that is loading,
or a partition with no leader, is asked again until the call's bound ends, and
is `CodeUnavailable` and retryable then. A broker that does not know the topic
once the wait above has seen it is `ErrTopicNotFound` and retryable: it has yet
to learn of a new topic, which a later call finds, or the topic has been
deleted, which a call made once the brokers have dropped it reports for good. An
error does not mean that nothing was saved: each partition whose position could
be committed has it, and a second call finishes the rest. The call used to
return nil when the commit was refused or a position could not be read, and to
report that to the health instead. A deployment that makes the call once went on
without the position it had asked for, and what was published before the
subscription's first consumer opened was skipped.

The commit comes from outside the group, which Kafka refuses while a consumer of
the same name is connected, on this topic or another. That is `CodeConflict` and
not retryable, and nothing is committed. Open a consumer of the topic, which
commits its own start position; or use another subscription name for the topic;
or make the call while no consumer of the name is connected. A name that belongs
to a group of another type, such as a share group or Kafka Connect's, is
`CodeConflict` too, and needs another subscription name.

A subscription that has a position on every partition is ensured whoever is
connected. When its topic has gained partitions since, there are two cases:

- **A connected consumer consumes the topic.** The call returns nil and commits
  nothing, because the group's consumers take the new partitions up at its next
  rebalance and commit their starts. A consumer that was open before the topic
  grew starts a new partition at its beginning. One opened since starts it where
  it was asked to, and the next rebalance is often that consumer's own arrival,
  which can give it the partition: with `StartLatest` it then skips what the
  partition already held. Open it with `StartEarliest` to read that. It moves no
  partition that has a position.
- **No consumer of the name is connected.** The call commits the end of each new
  partition, as it does for a new subscription, so what a new partition already
  held is skipped, by a consumer opened with `StartEarliest` too. To read it,
  open that consumer without making the call first.

For the first case the group must have a position on at least one of the topic's
partitions. A topic that was deleted and made again has none until a consumer
commits one. With no position, or when the connected consumers consume other
topics alone, the call is the `CodeConflict` above.

The driver asks the group's coordinator what the connected consumers consume.
Kafka does not say while the group rebalances, so the driver asks again, and the
call is `CodeUnavailable` and retryable when its bound ends first. That is
common after a consumer has died without leaving its group: the next rebalance
waits for it until its session ends, 45 s by default (`Config.SessionTimeout`),
and the call's bound is 30 s. A partition with no leader can take up the bound
as well.

Some groups never say, and the call is then the `CodeConflict` above: one the
client may not describe, and one with a consumer of Kafka's newer group protocol
(`group.protocol=consumer`, KIP-848). Beside a consumer of the newer protocol,
ensuring a grown topic succeeds once that consumer has committed a position on
each new partition.

Everything the specification names that Kafka has no native field for travels as a header
under the reserved `iqmq-` prefix, and under `MetadataNativeStrict` a caller's
own header under that prefix is refused (the other modes are below): `iqmq-id`, `iqmq-content-type`, `iqmq-content-encoding`,
`iqmq-correlation-id`, `iqmq-causation-id`, `iqmq-reply-to`. `Properties.CreatedAt`
uses the record's **native timestamp**, marked by an empty `iqmq-created`
header — because Kafka stamps every record whether the publisher set a time or
not, so a decoder that read the timestamp unconditionally would invent a
creation time for every message that carried none. The creation time therefore
round-trips at **millisecond** resolution, which is Kafka's.

The record's timestamp is the **produce time** instead of `CreatedAt` in exactly
two cases, and in both the creation time travels as the `iqmq-created`
marker's value, in RFC 3339 (UTC, with nanoseconds), which this driver and the
kafka-go driver read back as `Properties.CreatedAt`:

- a copy a nack moves to a retry or dead-letter topic, always (see the
  dead-letter queue below);
- a publication whose `CreatedAt` leaves it **less than one second** of the
  producer's delivery timeout when it is published: one created more than
  `Config.DeliveryTimeout` minus one second ago, 1 min 59 s at the default
  of 2 minutes. A topic's time-based retention counts from record timestamps, so
  a message created longer ago than the retention would otherwise be deleted
  soon after it was published. One second is the shortest delivery timeout
  franz-go accepts. On a client passed to
  `OpenWithClient` the timeout is that client's `kgo.RecordDeliveryTimeout`. A
  producer with none (`DeliveryTimeout` negative) keeps every `CreatedAt`, and a
  `CreatedAt` in the future is always kept.

A consumer that is not iqmq sees, for those records, a Kafka timestamp that is
the time of the produce or the move and not the creation time, so a tool that
reads the record timestamp as event time (a Kafka Streams window, `kcat`'s
`%T`) places such a record at its produce time. The creation time is the
`iqmq-created` header's value, as text. Every other record carries an empty
marker and its `CreatedAt` as the timestamp, as before.

A consumer on a release of this driver or the kafka-go driver from before the
marker carried a value (v1.1.2 and earlier) reads the marker's presence alone,
so for a restamped or moved record it takes the record's timestamp, the produce
or move time, as `CreatedAt`. During a rolling upgrade, upgrade the consumers
first if they rely on `CreatedAt`.

Only `MetadataNativeStrict` refuses a caller's own `iqmq-created` header.
Under `MetadataLenientDrop` and `MetadataAdaptive` the header is published as
the caller set it, and a consumer of either Kafka driver reads it as the
marker: its value, when it parses as RFC 3339, becomes `CreatedAt`, and an empty
one makes the record's timestamp the creation time. A caller can set any
`CreatedAt` through `Properties` anyway, so this gives a caller nothing new.

## Publish path & confirmation boundary

`acks=all` with an **idempotent producer**, which is franz-go's own default and
is not turned off unless `Config.DisableIdempotency` says so. A record's
promise fires when every in-sync replica has the record in its log.

| mode | boundary |
|---|---|
| `ConfirmNone` | the record is in the producer's buffer. `Flush` is what waits for it. |
| `ConfirmAccepted` | every in-sync replica has the record in its log. |
| `ConfirmDurable` | **the same boundary.** Kafka's strongest ordinary acknowledgement is already a durable one, so `ConfirmDurable` costs no extra round trip and is never refused. |

All four optional publication surfaces are implemented:

- **`BatchSink`** — every record is handed to the producer and the call waits
  for all of their promises. The result is index-aligned with the input, which
  is the whole contract: franz-go's promises fire in whatever order the
  partitions resolve, so a driver that collected results in completion order
  would report message seven's failure against message two.
- **`AsyncSink`** — franz-go's produce *is* asynchronous, so the promise is the
  callback. No goroutine per message.
- **`OwnedSink`** — the release happens in the promise, which is the earliest
  moment it can, and nothing is copied.
- **`FlushSink`** — for what `ConfirmNone` left in the buffer.
  A publisher's `Flush` waits for its own records admitted before the call,
  and not for another publisher's, nor for its own admitted while it waits:
  franz-go's `Flush` waits for the whole client, which every publisher shares,
  so a publisher that called it under steady traffic from another one never
  finished. It does wait for a record whose `Publish` stopped waiting (below).

Every publication but a `PublishOwned` **copies** the key, body and header
values into a pooled buffer, because the caller can have its message back while
franz-go still holds the record. That is so at once under `ConfirmNone`, and in
every mode when the caller's context ends or the publisher closes before the
reply (below): closing a publisher runs the callback of every `PublishAsync`
still unanswered. A reply that comes after that is not written into the message's
receipt either. The pool means the steady state allocates nothing. `PublishOwned`
copies nothing: the message is the driver's until the release, which runs once
franz-go is done with the record. `PublishAsync` used to copy nothing, so a caller
that reused its buffers in such a callback could have the new bytes stored in
place of the ones it had published.

### The ambiguity, which is the part to read

Everything that goes wrong **after the record has entered the producer's
buffer** is reported as the specification's `ErrSettlementUnknown` with
`OpError.Ambiguous` set, and the native cause is still reachable through
`errors.Is`/`errors.As`:

| condition | why it is unknown |
|---|---|
| `REQUEST_TIMED_OUT` | the broker ran out of time; the append may have happened |
| `NOT_ENOUGH_REPLICAS_AFTER_APPEND` | by its own name, the record **was** appended |
| `kgo.ErrRecordTimeout`, `kgo.ErrRecordRetries` | franz-go gave up after several attempts; one may have landed |
| `OUT_OF_ORDER_SEQUENCE_NUMBER`, `UNKNOWN_PRODUCER_ID` | the idempotent sequence is broken; the client no longer knows what the broker has |
| `UNKNOWN_TOPIC_OR_PARTITION` on its own | franz-go fails a record with it only after several attempts; an earlier one may have landed |
| `UNKNOWN_TOPIC_ID` for a record placed in a partition's buffer | the topic was made again, or the broker has yet to learn of it; a broker before Kafka 4.1 may have stored the record in the new topic by its name (below) |
| an offset below the end the topic had when the client took it up anew | the broker took the record for one it has already, and did not store it (below) |
| a context cancellation or deadline after the record is placed in a partition's buffer | the client has the record and the connection is open |
| `kgo.ErrClientClosed` for a record placed in a partition's buffer | the client's `Close` fails every record it still holds, those whose produce request is at the broker among them, and the broker appends such a record once it gets to the request |
| a dial that failed, or a broker name that did not resolve, for a record placed in a partition's buffer | once no broker can be reached, franz-go fails the record with the error of the metadata or producer ID request that could not connect, which says nothing about the record's own produce request; that one may have landed before the broker went. A name that did not resolve, as a broker pod gone from a headless service gives, used to be reported as a definite, retryable failure |

Reporting any of them as a *definite* failure is how a caller retries and
publishes twice while believing it published once. The other direction matters
as much: `MESSAGE_TOO_LARGE`, `TOPIC_AUTHORIZATION_FAILED`,
`INVALID_REQUIRED_ACKS`, `INVALID_RECORD` and `INVALID_TIMESTAMP` are definite
refusals of the attempt they answer, and marking those ambiguous would make every caller
reconcile a publication that, in the common case, certainly did not happen.
`INVALID_TIMESTAMP` is a timestamp outside the topic's
`message.timestamp.before.max.ms` or `message.timestamp.after.max.ms` (an hour
by default on Kafka 4, so a `CreatedAt` more than an hour ahead meets it). It is
`CodeInvalidArgument` and not retryable, as on the kafka-go driver; it used to be
`CodeUnknown`. The broker refuses a partition's whole batch for one record's
timestamp and appends none of it, so the other messages batched with it on that
partition, in a `PublishBatch` or published at the same moment, get the same
`CodeInvalidArgument` although each of them would publish if sent again alone.

That common case is an answer to the **first** attempt, and a definite answer
after an unsure attempt is reported as **definite** too. franz-go retries a
batch whose attempt timed out (`REQUEST_TIMED_OUT`, or a lost connection), and
the timed-out attempt may be in the log. When the retry is answered with one of
these refusals, because an ACL was revoked, `max.message.bytes` was lowered or
the retry was corrupted, franz-go fails the record with that bare answer. It
keeps the earlier attempt's unsure state to itself, and no franz-go hook shows
a produce response's per-partition codes, so the driver cannot tell this answer
from one to a first attempt. A caller that must reconcile even that case can
read the retries in franz-go's debug log, on a client passed to
`OpenWithClient` with `kgo.WithLogger`. The exception is
`UNKNOWN_TOPIC_OR_PARTITION`, which franz-go itself retries until it gives up,
so it is reported as unknown (above).

A record franz-go fails **before placing it** in a partition's buffer was never
sent, and its failure is definite as well. That is a `Publish`,
`PublishBatch` or `PublishAsync` whose context ends while franz-go waits for
room in a full buffer (`Config.MaxBufferedRecords`), or while the topic's
partitions are still unknown: the caller gets `context.Canceled` or
`context.DeadlineExceeded` and may publish again without duplicating. A nack's
move to a retry or dead-letter topic follows the same rule, and its failure
names the subscription as every nack's does. A record whose topic's
partitions never load is definite too, with a code for why:

| why franz-go failed the record | code |
|---|---|
| the cluster answered that it does not know the topic | `CodeNotFound`, retryable |
| the producer aborted its buffered records (`kgo.ErrAborting`; a transaction's abort, for one) | `CodeCanceled`, not retryable |
| another producer with the same transactional id fenced this one (`INVALID_PRODUCER_EPOCH`, `PRODUCER_FENCED`) | `CodeConflict`, not retryable: only a new client can publish again |
| anything else, such as `kgo.ErrRecordTimeout` with the cluster down | `CodeUnavailable`, retryable |

A `ConfirmNone` `Publish` and a `PublishOwned` return before franz-go has
answered, and franz-go reports a record it refused before buffering it only
after `Produce` has returned. Neither call waits for that answer, because a
call made from inside a `PublishAsync` callback runs on the one goroutine
franz-go runs every answer on. So when the context ends, or the publisher
closes, before franz-go has placed the record (while `Produce` waits for
buffer room, or before the driver's partitioner places it), the call returns
a definite failure carrying the context's error, or a cancellation for the
`Close`: the record was never sent. When the client is closed, the call
returns `ErrSettlementUnknown` carrying `kgo.ErrClientClosed`, because the
record may have been buffered just before. Either call returns franz-go's own
answer instead when it came before the call finished. Any other failure of
either still goes to health. A publication on a client that is already
closed, such as one passed to `OpenWithClient` and closed by its owner, is
refused with `ErrClosed` before franz-go sees it.

One such failure is a usage error: a publication on a transactional producer
(`Config.TransactionalID`) with no transaction open. franz-go refuses every
such record before buffering it and reports the refusal only after `Produce`
has returned, and whether a transaction is open is franz-go's own state, which
the driver cannot read. A
`ConfirmAccepted` `Publish` waits for the answer and returns the refusal. A
`ConfirmNone` `Publish` and a `PublishOwned` return nil, or the refusal when
franz-go answered before the call finished, and the refusal goes to health. The
record is not in the log either way. Publish inside a transaction with
`x/kafkatx`.

The driver tells a record franz-go never placed from one it may have sent by
the record's partition, which franz-go writes when it places the record, so it
can do so only on a client that partitions with this driver's `Partitioner`.
On a client passed to `OpenWithClient` with another partitioner, these
failures are reported as unknown however early they came. One is definite on
any client: franz-go's `kgo.ErrRecordTimeout` with `UNKNOWN_TOPIC_OR_PARTITION`
as its last error, which it returns only for a record still waiting for its
topic's partitions, is `CodeNotFound`.

franz-go counts `Config.DeliveryTimeout` from when it buffered a batch's first
record. A record that runs out of it in franz-go's buffer is reported as
unknown, with every record buffered behind it on the partition: franz-go fails a
batch it never wrote with the same `kgo.ErrRecordTimeout` it gives a batch it
wrote and heard nothing back for, and no franz-go hook marks a batch as written.

Before v1.22.5 franz-go counted the timeout from the record's **timestamp**, the
message's `CreatedAt` when the publisher set one. A message created longer ago
than the timeout failed that way before anything was sent, which is why the
driver gives such a message the produce time as its timestamp (the mapping
above). A message created more recently keeps its `CreatedAt` as the timestamp
and has the whole of the timeout too.

`NOT_ENOUGH_REPLICAS` is a definite refusal *as an error* and reaches a caller
as an ambiguous one *as an outcome*, because franz-go retries it: by the time
the record is failed there have been several attempts and the client cannot
know whether one of them landed. The rule table says the first and the
behaviour says the second; both are right.

**`Config.UnboundedDelivery`** is the knob behind this. franz-go refuses by
default to let a delivery timeout or a cancellation fail an in-flight
*idempotent* record, so against a cluster answering `REQUEST_TIMED_OUT` it
holds the record **for ever**, and with it the record's room in the buffer and
every `Flush` that waits for it, which the specification forbids. The driver
therefore sets `AllowIdempotentProduceCancellation` and bounds the record with
`Config.DeliveryTimeout` (2 minutes, Kafka's own `delivery.timeout.ms`
default), reporting the outcome as unknown. Setting `UnboundedDelivery`
restores franz-go's behaviour, which is to keep retrying a record whose outcome
it does not know for ever. It has no effect on a transactional producer, where
franz-go refuses the option.

**One caller's context never reaches another's publication.** franz-go fails a
partition's whole buffer when the first record of its head batch has a context
that is done, which is how it keeps a partition's order without gaps, and with
`AllowIdempotentProduceCancellation` one record's context is also the context
of the produce request carrying it. So the driver produces every record under a
context its caller cannot end once franz-go has placed the record in a batch,
or `Produce` has returned. The
caller's context, a per-call deadline, and the publisher's `Close` end only the
call's **wait**: the call returns `ErrSettlementUnknown`, and the record stays
with franz-go, which may still write it, until `Config.DeliveryTimeout` (for
ever under `UnboundedDelivery`). The client's `Close` fails whatever it still
holds. A nack's move to a retry or dead-letter topic is produced the same way,
with its wait bounded by `Config.RequestTimeout`.

For a synchronous `Publish` or `PublishBatch`, before franz-go has admitted the
record, while it waits for room in a full buffer, the caller's context **and**
the publisher's `Close` still refuse it. The record is never placed, so the
refusal is definite, as described above, and a publisher's `Close` returns at
once rather than waiting for room. The driver's partitioner decides the moment
in between, after the record has taken its room and before it joins a batch:
a record whose call ended first is refused there, at once and definitely, and
one the partitioner placed first is out of the call's reach, so the call stops
waiting with `ErrSettlementUnknown`. The same holds for a nack's move. A record
whose call ended in that moment used to join the batch under its ended context
and, when another call had begun the batch, wait for the broker's answer, for
ever under `UnboundedDelivery`. On a client you hand to `OpenWithClient` with a
partitioner of your own, the moment is decided only when franz-go's `Produce`
returns, and that wait remains. A `PublishBatch` admits each record on its
own, so the records already buffered when its context ends or its publisher
closes stay out of reach, and the records it has not handed over yet are held
back with a definite refusal (`ErrClosed` once the publisher has closed).

A `ConfirmNone` `Publish`, a `PublishAsync` and a `PublishOwned` do not wait
for franz-go's answer (above), and the driver's partitioner decides the same
moment for them: a record whose call ended before the partitioner placed it
is refused, and one it placed first is out of the call's reach, so the call
returns nil for it. Their record used to stay within its caller's reach until
`Produce` returned, so a call that ended once franz-go had placed the record
left it at the head of its batch under an ended context, and franz-go failed
every publication batched behind it, another caller's synchronous `Publish`
among them, with a cancellation that caller never made. On a client with a
partitioner of your own the moment is still decided only when `Produce`
returns.

When they find the buffer at its bound, these calls wait for room under their
own context and their publisher's `Close` as well, so closing the publisher
ends that wait too. The record is never placed: the `ConfirmNone` `Publish` and
the `PublishOwned` return a definite cancellation, or franz-go's refusal when
it came first, and a `PublishAsync` callback gets the cancellation, or the
core's own unknown outcome for a callback its `Close` found outstanding. The
buffer is read once, as the call starts, so a call that finds room and meets a
full buffer only after that waits under its own context alone, as it did
before; give such calls a context that ends. A call whose context never ends
allocates nothing for it while the buffer has room.

A record whose caller stopped waiting is still its publisher's: `Flush`, and
so `Shutdown`, waits for it until franz-go writes it or fails it, or until the
`Flush` context ends. Under `UnboundedDelivery` such a record keeps its room in
the buffer for as long as franz-go retries it, which can be for ever. That room
is bounded by `Config.MaxBufferedRecords`, 10,000 records by default (the
driver passes it to franz-go, whose own default is 50,000). A synchronous `Publish` or
`PublishBatch` that finds the buffer full waits for room under its own context
and its publisher's `Close`, and the other three calls do when the buffer is
full as they start (above), so either one ends that wait.

`Config.Linger` is **zero** by default, which is Kafka's own `linger.ms`
default. A non-zero default looks attractive and is wrong for a synchronous
publisher: `Publish` waits for the promise, so every publication pays the
linger before its record is even sent.

### A topic made again under an open publisher

franz-go knows a topic by its ID. When you delete a topic and make it again, the
client refuses every record for it with `UNKNOWN_TOPIC_ID` from the moment it
learns of the new ID, which can be up to 5 s after the broker has refused the
first. The driver then has the client take up the new topic, and publications
work again. Until then:

- a record the client refused is `CodeNotFound`, definite and retryable, because
  it was never sent. Publish it again;
- a record the client had taken already has an unknown outcome, because a broker
  before Kafka 4.1 takes records by the name of their topic, and may have stored
  it in the new one;
- the health is `Degraded`, in every confirmation mode, from when the driver has
  made certain that the topic was made again until the publisher's next
  successful publication or its `Close`. The failure of the first record can
  reach you before that.

The driver cannot always tell the first from the second. It reports an unknown
outcome for both on a client you passed to `OpenWithClient`, and for a
`PublishAsync`, a `PublishOwned` or a `ConfirmNone` `Publish` whose context cannot
end, until it has made certain that the topic was made again.

To make certain, it hands the client a record larger than a batch may be, which
the client refuses at once and never sends: the error says whether it has given
the topic up. On a client you passed to `OpenWithClient`, your own `kgo` hooks
see that record. It has a header `iqmq-never-sent`.

A broker before Kafka 4.1 can also take a record you publish after that for one it
has stored in the new topic already. It answers with success and the older
record's offset, and stores nothing. The driver reports such a record as
`ErrSettlementUnknown`, and not as stored. It looks only at records published
through the `mq.Client` that took the topic up. Records you produce yourself on a
client you passed to `OpenWithClient`, or through a second `mq.Client` on it, are
not looked at.

Two kinds of client do not take up the new topic, and you need to open a new one:

- a transactional client, because the topic may be part of the transaction that
  is open. Its publications fail with `CodeNotFound`, not retryable, or with an
  unknown outcome where the driver cannot tell, and the health is `Degraded`
  until the publisher closes;
- a client you passed to `OpenWithClient` whose buffer holds fewer bytes than a
  batch may have (`kgo.MaxBufferedBytes` below `kgo.ProducerBatchMaxBytes`). Its
  publications have an unknown outcome.

The copy a nack moves to a retry or dead-letter topic follows the same rules. It
goes through a client of its own when the publishers' is transactional, and that
one takes up the new topic.

Every publication to such a topic used to fail for as long as the client was
open, with the health `Ready`.

## Consume path

One `*kgo.Client` per source, with a consumer group, because a franz-go client
consumes at most one group. `Fetch` is the poll:

That order is what keeps a partition's records in order — a fetch that went to
the broker first would hand out a later offset before the earlier one it is
already holding.

- **`cooperative-sticky`** balancer, so a rebalance does not stop the world for
  partitions nobody is taking away.
- **auto-commit off.** The commit is the acknowledgement; a client committing on
  a timer would acknowledge records the application has not finished.
- **`BlockRebalanceOnPoll`**, so the rebalance callbacks never run while a
  fetch is filling the driver's tables. `AllowRebalance` is deferred, because a
  member that forgot it would hold the group's rebalance until the
  coordinator's timeout and then be removed from the group.
- **A `Receive` ends with its context during a rebalance too.** franz-go holds
  every poll while a rebalance callback runs, whatever the poll's context does,
  and a revocation waits up to `Config.RevokeWait` for deliveries to settle. So
  each poll runs on a goroutine of its own, and a `Receive` whose context ends
  leaves its poll behind. The next `Receive` waits for that poll before it
  starts another, so a source never has more than one, and what the poll brings
  is kept for that next `Receive`. A `Receive` used to return up to
  `RevokeWait` late, and an application that settles on the goroutine it
  receives on could not settle the deliveries the revocation was waiting for.
- **`PollFetches`, not `PollRecords`.** franz-go buffers each fetch *response*
  separately and `PollRecords` serves one at a time; a Kafka fetch returns as
  soon as one byte is available, so the first response of a burst routinely
  holds a single record. A driver built on `PollRecords` fills one slot of a
  caller's batch and looks as though it cannot batch at all.

**Start positions.** All four work, and they are made **durable** when the
consumer opens: the resolved offset is committed for every partition the group
has no position for, so a subscription that was opened and closed without
consuming anything still remembers where it was asked to start. While another
consumer of the same subscription name is connected, the consumer commits it
once the group has assigned it the partition instead (below). Every position
is **clamped** into the log's own range — a sequence beyond the end resolves to
the end, one below the start to the start, and a time no record is at or after
to the end — because an out-of-range fetch offset is an error the caller cannot
act on, and Kafka's own `auto.offset.reset` exists for the same reason.
`StartAtSequence(n)` is the Kafka **offset** `n`, and a Kafka offset is
zero-based. The commit waits while the group coordinator answers that it is
not ready yet, and a read of the position is asked again while the broker
answers that it cannot say yet (a partition with no leader, right after the
topic is created or during a leader election, or a request lost on its way)
or that something it did not expect failed (`UNKNOWN_SERVER_ERROR`), bounded
by the caller's deadline or, with none, `Config.RequestTimeout`. A position
that cannot be read or committed in that time is reported through health and
the consumer still opens, so an open takes the whole bound when the group has
no position for a partition that stays without a leader. The positions of the
topic's other partitions are committed meanwhile. One partition without a leader
used to leave all of them without one. The start position is
read once before the group's committed positions as well, so a failed read of
those, a coordinator still loading when the bound ends among them, does not
leave it unread: the consumer keeps it, and commits it once it has been
assigned the partitions, for those that turn out to have no position. An answer
that carries an error for one partition's committed position is asked for once
more, and one that still carries it is treated the same way for that partition
alone, and reported through health. It used to be read as no position, so the
consumer opened `Ready` and the start position was committed over the group's
own. A partition whose start position could not be read has it read once more
when the group assigns it, and starts where it is then: for `StartLatest` that
is the end of the log at that moment, so a record published between the open and
the assignment is not delivered to it. If that read fails too, franz-go starts
the partition itself once the broker can answer. For `StartLatest` that is the
end of the log by then, and a sequence beyond the end of the log delivers the
whole log, because franz-go fetches from the sequence as it is, and a position
outside the log resumes at the log's earliest offset. The partition's first
record shows where it started, and that is committed before the record is handed
out. All of these are reported through health. These reads used to give up at
the first failure, and a partition the broker answered with an error was left
out without a word: the consumer opened `Ready` and skipped what was published
before its partitions were assigned.

The coordinator refuses the open's commit while another consumer of the same
subscription name is connected, on this topic or another. The consumer still
opens, reports the refusal through health and commits its start position itself
once the group has assigned it the partition, before it fetches a record of it.
A commit that fails there is made again with every later one, the last of a
revoke and of a `Close` among them. A consumer that closes before the group has
assigned it any partition leaves no position, and neither does one that dies
between its assignment and its commit. The next consumer of the name then starts
at its own start position, and with `StartLatest` skips what was published in
between. When several consumers of the name open before
the group has assigned the topic's partitions, a partition starts where the
first consumer to be assigned it was asked to start, as of that consumer's own
open: with `StartLatest`, a record published after one open and before the other
can be skipped. A subscription name of its own for each topic, or
`Admin.EnsureSubscription` before any consumer of the name connects, avoids
both. Nobody used to commit the start of such a consumer, so a record still
unsettled when its partition moved to another consumer, and everything
published while the subscription had no consumer, was skipped by the next one.

**A consumer can open before its topic exists.** It joins its group once the
topic is there, and the health is `Degraded`, naming the topic, until then. The
new topic's partitions start at their beginning whatever the start position,
`StartLatest` and a start by time or by sequence among them, because everything
in them was published after the open, and a partition the topic gains after the
open does the same. franz-go looks for a missing topic every five seconds, and
for new partitions when it refreshes its metadata, every five minutes at the
latest; `kgo.MetadataMinAge` and `kgo.MetadataMaxAge` on a client you pass to
`OpenWithClient` change both. The brokers' answer at the open is what says that a
topic or a partition does not exist yet. A broker learns of a new one a moment
after it is created, so one created moments before the open can count as newer
than the open, and what it already held is delivered. Up to three brokers are
asked before a topic is taken for missing, so that one that has yet to learn of
an old topic does not have its whole history delivered. The start position used
to be read when the group assigned the new partitions, some seconds after the
topic appeared, so with the default start everything published before that was
skipped, and the health reported the missing topic for no longer than a
`Config.CommitInterval`.

A partition the topic gained before a consumer opened is older than that open,
even if another consumer of the subscription was open by then. If the group has
no position on it yet, the consumer starts it where it was asked to: with
`StartLatest`, what was published to it before the open is skipped.
`StartEarliest` reads it all, and moves no partition that has a position.

**A topic deleted under an open consumer is reported, and one made again is not
read.** A consumer that is receiving when its topic is deleted has a `Degraded`
health from about a second later on, naming the topic. franz-go knows a topic by
its ID, so when the topic is made again the consumer receives nothing of the new
one, and the health stays `Degraded`, with `UNKNOWN_TOPIC_ID`, until you close
the consumer and open it again. Kafka drops a group's positions on a topic it
deletes, so the new consumer starts by its own start position as of that open:
only `StartEarliest` delivers what was published to the new topic in between. On
a broker without topic IDs the new topic is a log that lost records, and the open
consumer reads it (see the at-least-once window below).

A start position is for a partition the group has no position for, and only
for that: it never moves one that has a position. A position committed by
another client without a leader epoch, equal to the consumer's
`StartAtSequence`, used to be taken for none, and the partition started at the
end of the log when the sequence was beyond it. A position the log no longer
holds, because retention or `DeleteRecords` passed it while the group was down
or lagging, resumes at the log's earliest offset whatever the start position,
as on the kafka-go driver: every record left there is one the group has not
consumed. It used to resume
at the start position, which for the default start and `StartLatest` is the
end of the log, so every record still in the log was skipped, without an
error and with health `Ready`. A position beyond the end of the log, with no
leader epoch to check it against (the topic recreated, or its log truncated,
while the group was away), also resumes at the earliest offset, and that
delivers every record the partition still holds, those the group had
consumed before a truncation among them: on a topic with long retention, a
great many. That is the price of never skipping one. A sequence of 2^63 or
more, beyond the range of a Kafka offset, is beyond the end of the log; it
used to turn negative and resolve to the start, so the whole log was
delivered.

## Ack / nack / extend mapping

| iqmq | Kafka |
|---|---|
| `Ack` | the offset completes in `driverkit/offset`'s tracker; the watermark is committed on the ticker, at a revoke and at `Close` |
| `AckBatch` | the same, and the commit is one round trip whatever the batch size — the acknowledgement is cumulative |
| `Nack` | `Config.Nack`'s strategy; see below |
| `Reject` | `NackActionDeadLetter`: published to `Config.NackConfig.DeadLetterTopic`, then the offset completes |
| `Extend` | **`ErrUnsupported`.** Kafka grants no per-record lease |

An `Ack` means *this offset has completed*, not *this offset is committed*. The
tracker computes the offset after the highest record whose completion can no
longer lose work, and a failed or unresolved offset below it blocks the commit —
which is what makes the committed offset **safe** rather than merely recent.
Acknowledging therefore costs no round trip, and the price is the
at-least-once window (below).

`Backend.Commit(ctx)` commits every open source's watermark synchronously, for
a caller that wants the window closed at a point of its own choosing.

### Nack strategies 

Kafka has no per-record negative acknowledgement, so what a `Nack` does is a
**policy**, and the specification requires all four to exist and none to be selected
silently — because two of them reorder a partition and one halts a
subscription.

| `Config.Nack` | what it does | ordering | throughput |
|---|---|---|---|
| `nack.BlockPartition` (**default**) | holds the record in process, pauses the partition and hands out nothing later of it until the record is redelivered after the delay; the offset stays uncommitted | preserved, in the order records are handed out (below) | the partition stops while a record is retried |
| `nack.RetryTopic` | publishes to `<topic>.retry.<n>` with the attempt in a header, then commits the original offset | **broken** for the moved record | unaffected |
| `nack.Stop` | stops the consumer; nothing after the refused record is consumed and the record is not acknowledged | preserved | zero until somebody restarts it |
| `nack.Custom` | the caller's own function, whose plan is validated | its own | its own |

While block-partition holds a record, the topic's other partitions keep
flowing. The block ends when the record is redelivered, not when it is
acknowledged, so the records behind it can arrive in the same `Receive` as the
redelivery. A record already handed out is not called back: one that was out
before the nack, such as the rest of the same batch, can be handled before the
redelivery, and one that arrived with the redelivery can be handled before the
next attempt if the redelivery fails again. A custom plan that sets `Pause`
gets the same block. Records of one partition held at the same time are
redelivered as their delays end, but never ahead of an earlier record that is
still held with the block. They used to come back in the order they were
nacked, so a record nacked with no delay could wait out a longer delay given to
a later one.

A stop ends a `Receive` that is already waiting on the broker, at once, with
`CodePoisonMessage`, and nothing more is handed out after it: not a record a
poll brings after the stop, not one the consumer already held. Records handed
out before the stop are not called back. A stop used to leave a waiting
`Receive`, and `Run` with it, waiting until the next record arrived, and then
hand that record out.

`Auto` resolves to `BlockPartition` **by specification** and not by
measurement: the specification fixes the default independently of any number, so a
campaign that finds retry topics faster records the margin a caller pays for
ordering rather than moving the default.

When a record's attempts are exhausted (`NackConfig.MaxAttempts`) or its retry
levels run out (`NackConfig.Retries`), the configured failure policy applies: the
dead-letter topic when one is configured, and a **halt** when one is not. The
halt surfaces from `Receive` as `CodePoisonMessage`.

## Ordering

A **partition** is the ordering lane, and the core serialises a lane, so
per-key ordering holds end to end.

- `FeatureOrderedByKey` — **native**. The key is hashed with Kafka's own
  murmur2 partitioner (`(murmur2(key) & 0x7fffffff) % partitions`), so one
  key's records share a partition *with the records the rest of the fleet
  produced*. A Go producer that hashed differently would split one key's order
  across two partitions — silently, and only in a mixed-language deployment.
- `FeatureOrderedByPartition` — **native**.
- `FeatureOrderedGlobally` — **conditional**: only on a topic with a single
  partition. Kafka orders within a partition and never across partitions.

A keyless record is **sticky**: it goes to one partition until the producer
starts a new batch. Round-robin across sixteen partitions would make sixteen
batches of a sixteenth the size, which is sixteen produce requests instead of
one.

`Publish(..., mq.Partition(n))` routes explicitly. The request travels in the
record's *enrichment context* rather than in `Record.Partition`, because
franz-go writes the partition it picked into that field before buffering — so
the field cannot carry what the caller asked for.

## Delays

Kafka has none, in either direction:

- a **scheduled publication** (`mq.Delay`, `mq.PublishOptions.DeliverAt`) is
  `ErrUnsupported` before any I/O, in every metadata mode. A delay is not
  metadata an envelope could carry, it is behaviour the broker does not have.
- a **delayed redelivery** (`d.Nack(mq.NackDelay(d))`) is emulated: the
  block-partition strategy holds the record **in this process** with its offset
  uncommitted and redelivers it after the delay. The claim is therefore
  `EmulatedVolatile`: if the process dies, the delay is lost and the record is
  redelivered immediately by whoever takes the partition. Under
  `nack.Stop` there is no delayed redelivery at all and the claim is withdrawn.
  The delay runs on `Config.Clock`: a `Fetch` with nothing else to do wakes
  when that clock reaches the redelivery, not when the wall clock does. With
  `Config.Clock` set, each such wait costs one goroutine, which the poll ends
  and waits for before it returns.

`mq.TTL` is `ErrUnsupported`: Kafka has topic **retention**, not a per-message
time to live. `mq.Priority` is `ErrUnsupported`: a partition is a queue, not a
heap. `mq.DedupKey` is `ErrUnsupported`: the idempotent producer de-duplicates
a producer's own retries and nothing an application would call a key.

## Dead-letter queue

`EmulatedDurable`, advertised **unconditionally**, with the condition in its
note:

- with `Config.NackConfig.DeadLetterTopic` set, `Reject` publishes the record
  there with its provenance and commits the original offset only after that
  publication is confirmed. The destination is a durable Kafka topic, so the
  route survives a restart.
- with none set, `Reject` is **refused with `ErrUnsupported`** rather than
  destroying the message.

Both are the same behaviour described from two sides, which is why the claim is
constant: the specification makes a capability table constant for the life of a client, and
a table that answered differently depending on a field left the claim provable
in neither direction.

A moved copy carries `iqmq-first-delivered-at` only when the driver knows the
message's first delivery time: a copy from an earlier hop keeps the one it
carries, and a delivery that is a later attempt, such as a retry topic's,
adds none of its own.

A moved copy is stamped with the **time of the move**, not the original's
timestamp. It used to take the original's, and before v1.22.5 franz-go counted
`Config.DeliveryTimeout` from a record's timestamp, so the move of a record
older than that failed before anything was sent, as an unknown outcome that
left the delivery in flight for good. A destination with
`message.timestamp.before.max.ms` refused such a copy too, and the
destination's time-based retention counted from the original's time. A
creation time the publisher set is kept as the `iqmq-created` marker's value
and comes back as `Properties.CreatedAt`; a copy from an earlier hop keeps the
value it carries. The original's own timestamp is not copied into a header:
`iqmq-origin-topic`, `iqmq-origin-partition` and `iqmq-origin-offset` name the
record it is on.

The provenance is stamped on the copy's Kafka record headers. A copy of a
message published under `MetadataPortableEnvelope` is still that envelope, so
the provenance sits outside it, and a consumer that reads the envelope
(`MetadataPortableEnvelope`, or `MetadataAdaptive` for a marked record) is
handed the envelope's message with the provenance headers added, replacing
any the envelope carries under the same key except `iqmq-first-delivered-at`:
one the envelope carries is kept, as the native path keeps one the record
carries, because it is the earlier delivery's time.

The dead-letter topic is **not created** by the driver. The specification forbids a driver
provisioning behind a caller's back, and a dead-letter destination created by a
produce would have the cluster's default partition count and retention.

## Headers & limits

Kafka's record headers are ordered, duplicate-preserving and binary, so the specification's
three promises are all native and no envelope is needed. `MetadataNativeStrict`
refuses nothing here except a caller's header under the reserved prefix, which
`MetadataAdaptive` and `MetadataLenientDrop` publish as given (an `iqmq-created`
one is read back as the creation time marker, above); otherwise the three
behave identically. Only `MetadataPortableEnvelope` changes the bytes on the wire, and a caller
asks for it when a non-iqmq consumer must not have to understand the header
mapping. The record key is still the message key under it, because the broker
partitions, orders and compacts by the key without reading the value; the
envelope carries a second copy for the consumer.

!!! warning "Upgrade producers before consumers"
    A record enveloped by a version of this driver that predates the marker
    carries none, so a `MetadataAdaptive` consumer on the NEW code delivers it
    natively — the envelope's own bytes as the payload — rather than decoding
    it. The pairing that breaks is narrow: a `MetadataPortableEnvelope`
    producer read by a `MetadataAdaptive` consumer, for records already on the
    topic when the consumers are upgraded. A `MetadataPortableEnvelope`
    consumer is unaffected in either direction (the mode says every value is an
    envelope and it never consults the marker), and an upgraded producer is
    read correctly by an OLD consumer, because the old code sniffs the body and
    the extra header is invisible to it. So: producers first, then consumers,
    or drain the topic across the change.

| limit | value |
|---|---|
| `MaxMessageBytes` | the largest body a message with no key and no headers can have within both bounds on a record: the cluster's own `message.max.bytes`, read once at open with `DescribeConfigs`, and the producer's batch bound, franz-go's `ProducerBatchMaxBytes`; **unknown** when the cluster will not say |
| `MaxBatchBytes` | the cluster's `message.max.bytes`: the broker bounds a batch by it too |
| everything else | **unknown.** Kafka bounds headers and batch counts only by the message size, and it has no delay and no lease, so the specification forbids advertising a number for any of them |

The producer's batch bound is `Config.BatchMaxBytes`, or franz-go's own
default of 1,000,012 bytes when that is zero, or the bound of the client you
gave `OpenWithClient`. franz-go refuses a record that does not fit in one
batch before it sends it, and its default is below the broker's default
`message.max.bytes` of 1,048,588, so the cluster's figure alone promised
bodies in between that were refused with `CodeMessageTooLarge`.

Both bounds count the record batch, not the body. The broker counts the
batch's 61-byte header and the record's own framing, 11 bytes for a body near
1 MB (its length, attributes, timestamp and offset deltas, the key's length,
the value's length and the header count), so with the defaults it takes a
body of up to 1,048,516 bytes. franz-go counts 65 bytes of batch below produce
version 9 and 62 from it, and the driver takes the 65 that holds on every
version, so the default figure is 1,000,012 less 76: 999,936 bytes. A body of
exactly the figure, with no key and no headers, is published; on a broker
that takes produce v9, Kafka 2.4 and later, franz-go would take 3 bytes more.

The size limit is enforced by the driver **before any I/O**, which is what
makes the advertised number worth reading. It counts the body alone. A key
counts on top, its bytes and up to 4 more for its length, and so does every
header, its key and value and up to 4 bytes for each length, the driver's own
`iqmq-` headers among them when a message carries properties, and the whole
envelope under `MetadataPortableEnvelope`. A message with any of them and a
body near the figure can still be refused, by franz-go or by the broker, with
`CodeMessageTooLarge`. The figure used to be the cluster's `message.max.bytes`
itself, which with franz-go's defaults promised 48 KB the producer refused,
and with a larger batch bound left the last 72 bytes to the broker's refusal.

## Reconnect

A broker can accept a connection and answer nothing: paused, hung, or behind
a proxy whose backend is gone. franz-go sets each new connection up
(ApiVersions, then SASL) under a deadline of its own, its request timeout
overhead, which `Config.RequestTimeout` sets (30 s by default). Since franz-go
v1.22.3 a request returns when its context ends, even while its connection is
still being set up, so on such a broker `Open` returns at your deadline or
cancel with the context's error. So does a later first request on a new
connection, a `Ping`, an Admin call or a commit, and so do `OpenWithClient`'s
own reads at open (the cluster's `message.max.bytes`), after which it opens
with `MaxMessageBytes` unknown. The set-up a request leaves behind carries on
under the request timeout overhead, and closing the client ends it. With
franz-go v1.22.2 a request waited for the set-up, and `Open` closed the client
it built when its context ended to cut that wait short; a later request on an
open client could not be cut short that way and waited up to
`Config.RequestTimeout`.

- a lost connection is `HealthDegraded` with the reason: a request whose write
  or read fails, or a dial that fails;
- a re-established one clears the lost link, and fires
  `Config.Hooks.OnReconnect`, except for the first connection of the client's
  life, which is not a reconnection. The health is `HealthReady` once no
  background failure (below) is outstanding either;
- a connection franz-go closes on its own is neither: one idle for its
  `ConnIdleTimeout` (thirty seconds by default), which it reaps, and every
  connection of a consumer's group client when the consumer closes, including
  one the group client was still making. A request that ends because its own
  context did is not a lost link either, nor is a dial whose request was
  cancelled. A dial that runs out of time is one, because that is how an
  unreachable broker shows, whether the dial's timeout or its request's
  deadline ended it;
- a background failure, one no call can return, is `HealthDegraded` with the
    reason until the path it happened on works again:

    - a `ConfirmNone` or `PublishOwned` record the broker refused, until that
      publisher's next successful publication or its `Close` (a refusal that
      arrives after the `Close`, which does not flush, clears itself);
    - a publisher's topic that was deleted and made again, in every confirmation
      mode, until the same;
    - a fetch error or an undecodable record, until the consumer's next
      error-free fetch round has delivered its records with none failing and
      none left waiting: a poll that brings records, or polls that bring
      nothing and between them wait a whole `Config.FetchMaxWait` with no
      failure, so a quiet topic clears it within about that much receiving,
      however short the deadlines the application receives under. A partition
      whose fetch failed counts as failing, whatever the others deliver,
      until it brings records, or until franz-go has had time to fetch it
      again and the failure has not come back. franz-go waits longer after
      each failure in a row, so an idle partition clears it one to two
      seconds after a single failure and about seven after a row of them. A
      fetch that franz-go repeats by itself, because a leader moved for one,
      is not reported, but the third in a row that finds no such partition on
      the broker is. A partition whose committed position the group would not
      give is not consumed until the group assigns it again, and counts as
      failing until then: close the consumer and open it again;
    - a failed commit, a revoke that ran out of `RevokeWait`, or a start
      position the consumer could not read, or whose commit the group
      refused, when it opened, until the group has assigned it its partitions
      and a commit round has committed, or found nothing to commit, with no
      start position left to commit (a round comes every
      `Config.CommitInterval`, 250 ms by default, so a health poller can miss
      it; with a negative interval, `Backend.Commit` or a revoke's commit). A
      start position that could not be read at the assignment either is left
      until the partition's first record;
    - a topic that does not exist when its consumer opens, or when the group
      leaves the consumer without a partition, until the group assigns
      partitions again with the topic there;
    - the consumer's `Close` clears its own.

    The health stays `HealthDegraded` while any of them, or a lost link, is
    outstanding, with the latest reason, and nothing but its own path clears
    one, so a consumer that cannot commit is not hidden by a publisher that
    can publish, nor by a new connection. Only a new connection used to clear
    any of them, so one refused record left a client whose connections stayed
    up `Degraded` for good. `Open` clears a dial that failed during its own
    `Ping` to one broker of several, as it always did;

- `Close` is terminal, so a late callback cannot report a closed client ready.

The counters a deployment samples are `Backend.Reconnects`,
`DegradedTransitions`, `Rebalances`, `LostPartitions`, `Commits` and
`AmbiguousPublications`. The last two are the ones to alert on.

## At-least-once window

**"Everything completed since the last commit."**

A delivery is acknowledged when its offset has completed in the tracker *and*
the resulting watermark has been committed. The two are not simultaneous,
because a commit is a round trip:

- on the ticker, every `Config.CommitInterval` (250 ms by default);
- synchronously in `OnPartitionsRevoked`;
- synchronously on `Close`;
- whenever `Backend.Commit` is called.

A process that dies between a completion and the commit that would have carried
it redelivers those records. That is a configuration choice — a commit per
record would cost a round trip per record — and `Backend.Commit` narrows it to
zero at a point of the caller's choosing.

**A rebalance closes the window; a loss opens it.** `OnPartitionsRevoked` stops
dispatch for the revoked partitions, waits a bounded `Config.RevokeWait` for
their in-flight deliveries to settle, reads the safe boundary and stops
accepting their settlements in one step, commits that boundary synchronously,
and *then* invalidates the generation. A settlement arriving after the wait
therefore reports `ErrLeaseLost` instead of acknowledging a record the commit
does not carry and another member is about to process. So does a settlement
the wait accepted that completes only after the boundary was read, such as a
nack whose dead-letter copy was still being produced: the copy stays on the
dead-letter topic, and the record goes to the next owner too. A nack that
retries in place and takes effect only after the revocation is refused as
well, and holds and pauses nothing: franz-go keeps a partition's pause into its
next assignment, so a pause placed then would stop the partition being fetched
when it came back. Commits go out one at a
time, and a boundary read before a later commit overtook it is dropped rather
than sent, so the group's position never moves back. `OnPartitionsLost` does the same **without the commit**, because a
lost partition is one the coordinator has already taken away and a commit for
it would overwrite the position of the member that now owns it. A commit whose
boundary was read before the loss is dropped for the same reason rather than
sent after it. Those records
are redelivered, and `Backend.LostPartitions` is what says it happened.

The bounded wait is not optional. A callback that overran the group's rebalance
timeout would take the member out of the group, and its partitions would be
taken rather than handed over — which is the `OnPartitionsLost` path, where the
boundary cannot be committed at all. Overrunning the wait is therefore strictly
worse than giving up on it.

**A log that loses records starts the partition again.** When a log no longer
holds the consumer's position, because the topic was recreated on a broker
without topic IDs or an unclean leader election truncated it, franz-go resets
the partition below offsets the consumer has already read and reports
`ErrDataLoss`. Where the leader epochs cannot say where the log diverged, it
resumes at the log's earliest offset, as the kafka-go driver does, and no
longer at the start position. That delivers again every record the partition
still holds, those consumed before the loss among them, which on a topic with
long retention is a great many: it is the price of never skipping a record.
The driver then re-bases the partition the way a new assignment does. Where it
goes on depends on the group's position, the offset below which you have settled
every record:

- **The position is at or above the offset franz-go went back to.** The records
  from that offset on are delivered, and it is committed as the group's position
  first. A topic that is deleted takes the group's positions with it, and nothing
  used to give the group one in the new log before a record of it was settled, so
  a rebalance in between could skip the records nobody had settled yet.
- **The position is below that offset.** The log still holds a record you have yet
  to settle, or a new one in its place. The position is committed again first,
  because a topic that was made again has lost it, and the partition is read again
  from there. Every record from the position on comes again, those you settled out
  of order among them, and one that a nack held back comes without the rest of its
  delay. The consumer used to go on from the offset franz-go went back to, and the
  first record settled there moved the position past the ones it had not settled,
  so they were never delivered again.

Either way, the first record after the loss waits for that commit. When the group
coordinator does not answer, that takes up to `Config.RequestTimeout` (30 s by
default), or until the deadline of your `Receive` where that is later. A delivery
handed out before the loss reports `ErrLeaseLost` when it is settled, because its
offset may now name a different record, and it moves no position.

A rebalance can also come before any consumer has seen the new log. The partition
is then assigned without the position the group had on it. A consumer that knew
of that position, from its open, an assignment or a commit of its own, starts at
the beginning of the log, whatever start position it was opened with. It used to
start at its own start position, by default the end of the log, and skipped the
records below. The same holds for a topic that is made again after a consumer has
opened and before the group first assigns it a partition. With topic IDs, though,
a client that had learnt of the old topic by then receives nothing of the new one,
as with any topic made again under an open consumer.

A group that loses its positions while its topic stays looks the same to such a
consumer, which then reads the whole log again. Kafka deletes or expires a
group's positions on a topic only while no consumer of the topic is connected,
so that takes a consumer that was cut off for longer than its session and came
back. A broker older than Kafka 2.1 also expires a connected group's position on
a partition it has committed nothing on for `offsets.retention.minutes`.

Records of a topic made again without topic IDs are still lost in four cases:

- **Another broker leads the new log than led the old one.** Kafka chooses the
  leaders of a new topic afresh, so this is common on a cluster of several brokers.
  Reading goes on from where the new log ends at the consumer's next fetch, or from
  the group's position where that is lower, and the records below it are not
  delivered.
- **The new log has grown past the offset the consumer had read to.** Its next
  fetch goes on from there, and the records below it are not delivered. Nothing
  tells the new log from the old one then.
- **The new log has had a second leader by the consumer's next fetch.** The leader
  epochs can then say that the old log was cut where that leader's records begin.
  Reading goes on from there, or from the group's position where that is lower, and
  the records below it are not delivered.
- **The partition goes to a consumer that knew of no position.** It opened before
  the group had one, or after the topic was made again and before the group had a
  position in the new log. It starts where it was asked to: with `StartLatest`,
  where the log ended when it opened.

Close a topic's consumers before you delete it and make it again.

`Attempt` is 1 on a first delivery, rises on an in-place retry, and comes from
the `iqmq-attempts` header on a retry topic. A record redelivered because its
offset was never committed arrives looking exactly like a first delivery, which
is honest: Kafka does not count attempts.

## Config & DSN

    kafka://user:password@broker1:9092,broker2:9092/prefix?sasl=scram-sha-512&tls=true

The typed `Config` is what a production program writes; the DSN parses into
exactly it. Every credential is a `dsn.Secret`, so neither `Config.String` nor a
slog record nor an error built from one can carry it. A parameter nothing read
is a **construction error naming it**.

An IPv6 link-local broker takes its zone the way RFC 6874 writes it,
`kafka://[fe80::1%25eth0]:9092`, and the driver dials `[fe80::1%eth0]:9092`. A
zone written with a bare `%`, as in `[fe80::1%eth0]`, is kept as written. An
empty zone, or a malformed escape in one, is a construction error.

| parameter | field |
|---|---|
| `clientid` | `ClientID` |
| `sasl=plain\|scram-sha-256\|scram-sha-512` | `SASL` |
| `tls`, `insecureskipverify` | `TLS`, `InsecureSkipVerify` |
| `disableidempotency` | `DisableIdempotency` |
| `unboundeddelivery` | `UnboundedDelivery` |
| `autocreatetopics` | `AutoCreateTopics` |
| `readcommitted` | `ReadCommitted` |
| `instanceid`, `transactionalid` | static membership, transactions |
| `linger`, `batchmaxbytes`, `maxbufferedrecords` | the producer |
| `fetchmaxwait`, `fetchmaxbytes` | the consumer |
| `sessiontimeout`, `rebalancetimeout`, `heartbeatinterval` | the group |
| `commitinterval`, `revokewait` | the commit and the revoke |
| `requesttimeout`, `deliverytimeout` | the two bounds |
| `partitions`, `replicationfactor` | what the typed `Admin` creates with |
| `tracker=<kind>` | the offset tracker |
| `nack=<kind>`, `deadlettertopic`, `maxattempts`, `retries`, `nackdelay` | |

Everything a typed `Config` cannot carry — an OAUTHBEARER token source, GSSAPI,
a custom dialler, a compression codec, franz-go's own metrics hooks — is
reached through `OpenWithClient`, which takes a `*kgo.Client` the caller built
and an explicit `driverkit.Ownership`. That client is the **producer**: every
source opens a client of its own, because a franz-go client consumes at most
one group.

A consumer's client is built from your client's options that apply to a whole
client, so it reaches the cluster the way yours does: the seed brokers, the
client id, the dialler, TLS, SASL (OAUTHBEARER and GSSAPI included), the
protocol versions, the logger, the dial timeout and the retries. It takes your
client's rack (`kgo.Rack`) as well, which says where the client runs: franz-go
uses it for rack-aware assignment and to fetch from the nearest replica, and
`Config` has no field for it. `Config.RequestTimeout` sets the request
timeout overhead of every client the driver opens, so your client's
`RequestTimeoutOverhead` does not reach the consumer. Three kinds stay with
your client:

- its producer, consumer and group options, the rack apart (the
  transactional id, the partitioner, acks, linger, buffers and fetch settings
  among them): the consumer takes its own from `Config`;
- its hooks, because a hook belongs to the client it was built with: one
  `kafkatx.TrackRecords()` on two open clients makes `x/kafkatx` refuse every
  transaction, and a metrics hook such as kprom's registers its metrics once.
  A consumer's client carries the driver's own hook alone;
- `AllowAutoTopicCreation`, so that a consumer creates no topic, as on a
  client the driver opened itself.

When your client is transactional, a nack moves a record to a retry or
dead-letter topic through a producer of the driver's own, since the move
belongs to no transaction, and that producer is built the same way, with the
driver's own producer options. `Config`'s
`Brokers`, `ClientID`, `TLS`, `InsecureSkipVerify` and SASL fields are not used
on this path. They used to be: a consumer was built from `Config` alone, so
with no `Config.Brokers` it dialled `127.0.0.1:9092` and received nothing, and
a cluster that needed your client's SASL mechanism or dialler never let it in.

A transactional producer the driver opens itself carries a record ledger, a
franz-go hook that counts the producer's records and their failures. franz-go
commits a transaction one of whose records the broker refused outright, and
makes the records it accepted visible without that one; the ledger is how
`x/kafkatx` sees the refusal and declines the commit. A transactional client
you hand to `OpenWithClient` needs `kafkatx.TrackRecords()` among its options
for the same protection, called once for each client. One option shared by two
open clients cannot tell their records apart, so `x/kafkatx` refuses a
transaction on either with `CodeInvalidConfig`.

The ledger also counts the producer's EndTxn requests and the answers read to
them, and so does `kafkatx.TrackRecords()`. With that count, a commit cut short
before its EndTxn was written, or one whose only EndTxn the broker refused as
fenced or unauthorised, is a definite failure. The count records the
coordinator lookups too: franz-go looks the coordinator up again before it
writes an EndTxn again after a `COORDINATOR_NOT_AVAILABLE` answer, and a
refusal of that lookup is the lookup's, so the commit, which may have
committed, reports `ErrSettlementUnknown`. Any coordinator lookup the client
writes after the EndTxn counts, a group coordinator's on a
`GroupTransactSession` client too, because the request does not say which
kind it is; such a lookup makes a fence answered to the end read as unknown
as well, which is the safe direction. On a client you built without
`kafkatx.TrackRecords()`, both report `ErrSettlementUnknown`.

A commit whose context ends during its end reports `ErrSettlementUnknown`
whatever the count says. franz-go fails the end as soon as the context ends,
even while it is writing the EndTxn, and the request still reaches the broker,
which may commit it; the ledger counts that EndTxn only once the write is done.
So a context that ends during the coordinator lookup, the connection's set-up
or a `GroupTransactSession`'s offset commit reads as unknown too, although no
EndTxn was written. A context that has already ended when the records are
flushed is still a definite failure, because the commit then sends nothing.

A commit that no broker has answered is not an aborted one. The broker may have
committed the transaction, so `x/kafkatx` does not abort it, and running the work
again could write the batch twice. franz-go holds such a commit, whether or not it
was sent, and takes nothing else for the transaction until a broker answers. What
to do depends on what you hold:

- **`Tx.Do`: give it a context with a deadline.** `Do` asks for the commit again
  until a broker answers or the context ends. If the context ends first, `Do`
  reports `ErrSettlementUnknown`, even when the commit was never sent, and the next
  `Begin` or `Do` on the client asks for that commit once more before it starts.
  While no broker answers, that `Begin` is refused with `CodeUnavailable`, which is
  retryable. An abort that got no answer is finished in the same way. A client you
  built yourself needs `kafkatx.TrackRecords()` for this.
- **A `Tx` that you commit yourself: call `Commit` again**, with a context that has
  not ended. It asks for the same commit again, and nil means that the transaction
  committed. `CodeUnavailable` means that the commit has not been sent. Any other
  failure without an answer leaves the outcome unknown. Until a broker answers,
  `Abort` and every `Begin` on the client are refused with `CodeConflict`.
- **A `Session`: close it and build a new one**, with the same group and
  transactional id. The new session starts at the offsets the broker holds for the
  group, so it reads the input again only if the transaction did not commit. The
  old session is over: every later `Do` is refused with `CodeConflict` before your
  function runs, because it would hand out the same input again. Poll the new
  session inside its first `Do`. A session that polls before that can wait for the
  broker to time out the transaction the old one left open, which takes
  `kgo.TransactionTimeout`, 40 seconds by default.

`CodeConflict` wrapping `INVALID_TXN_STATE` means that the transaction did not
commit. The broker timed it out before the commit arrived, for one. The producer's
id has then failed for good, and every `Begin` on the client is refused: close the
client and open a new one. A fence and an authorisation refusal need a new client
too. A `Begin` that could not ask for the id, because the connection ended, is
`CodeUnavailable` and retryable: the next one on the client asks again.

franz-go sends an end again after most failures until the coordinator answers it,
so `Commit` and `Abort` on a context with no deadline wait for as long as the
coordinator is away. It gives up at once on a broker certificate that does not
verify, on a proxy that refuses the connection, on a coordinator lookup answered
`UNKNOWN_SERVER_ERROR`, and on a server that has hung up on every new connection
for a minute. A `Session` is over once a context ends inside its end, so use its
context to shut it down and not to bound one transaction.

A transactional producer refuses to open a publisher with
`PublisherConfig.Batching`, with `CodeInvalidConfig`, whether the driver opened
the producer or you handed it to `OpenWithClient`. Such a publisher holds an
asynchronous publication back from franz-go until its batch leaves, so a commit
cannot see it, and the batch would miss its transaction or join the next one.
Open the publisher without `Batching`: franz-go batches per partition itself,
and `Config.Linger` sets how long it waits.

## Known gotchas

## Maturity & tier

See the pinned client version and the module tests when evaluating this driver.

## Driver-specific critical tests

| test | what it proves |
|---|---|
| `TestCriticalRebalanceWithDeliveriesInFlight` | one member holds an unsettled delivery from each of two partitions; a second joins, so cooperative-sticky must hand one over. The delivery from the partition that **moved** is refused with `ErrLeaseLost`; the one from the partition that **stayed** is acknowledged. |
| `TestCriticalRevokedDeliveryReportsLeaseLost` | a partition **lost** rather than revoked, forced by fencing the member's heartbeat with `UNKNOWN_MEMBER_ID`. `Ack` and `Nack` both report `ErrLeaseLost`, and the record is redelivered because its boundary could not be committed. |
| `TestCriticalOutOfOrderCompletion` | twelve records settled from the top down; the committed offset does not move until the lowest completes, and then it passes all twelve. |
| `TestCriticalLeaderChange` | every partition re-elected mid-stream; nothing lost. |
| `TestCriticalRetryTopicPublicationFails` | the republication to `<topic>.retry.1` is refused; the settlement fails, the original offset is **not** committed, and exactly one copy reaches the retry topic once the fault is removed. |
| `TestCriticalDeadLetterPublicationFails` | the same on the dead-letter route, which is the one the specification names. |

And the ambiguous publication, which the conformance kit skips because the
portable API cannot reach it: `TestAmbiguousPublishAfterRetries`,
`TestAmbiguousPublishOnBrokenIdempotence`,
`TestAmbiguousPublishOnCancellationAfterBuffering`,
`TestAmbiguousBatchIsIndexAligned`, `TestAmbiguousRepublicationNeverAcks` — and
`TestDefinitePublishFailures`, which proves the other direction, because a
driver that marked everything ambiguous would pass the first six.

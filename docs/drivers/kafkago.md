# kafka (kafka-go)

<!-- Fixed sections per the driver documentation. Every section must be present. -->

**Maturity:** Experimental · **Tier:** 1 · **Owner:** iqmq maintainers

This driver uses `github.com/segmentio/kafka-go`;
[`drivers/kafka`](kafka.md) uses franz-go. Both are available. Choose according
to the capabilities and client APIs your application needs.

No generated conformance reports are tracked here. Run the suites for both
profiles on the intended source revision and broker when comparing behaviour.
The cross-driver tests in `drivers/kafka/kafkago/crossdriver_test.go` check
reserved headers, topic validation, partition hashing and portable error codes.

## Client & version policy

The scheme is separate deliberately. The two drivers have different producer
guarantees, different rebalance behaviour and different capability tables, so
one connection string must not be able to mean either — a caller reading a DSN
could not tell which client it got. A program that wants both registers both,
which is possible precisely because the schemes differ.

The native baselines for both clients live in `benchmarks/native-baselines/`
(`make bench-native CLIENTS="franzgo kafkago sarama"`) and are the denominator
for any overhead claim; the shared pin table and the verified facts
are on the [franz-go page](kafka.md#client-version-policy), which is the
`kafka` driver's page for both profiles.

### Six defaults this driver sets that kafka-go does not

Each one is a correctness requirement rather than tuning, and each is listed
because a caller building its own `kafka.Writer` for `OpenWithWriter` has to
set them too.

| Field | kafka-go's default | This driver | Why |
|---|---|---|---|
| `Writer.RequiredAcks` | `RequireNone` (acks=0, fire and forget) | `RequireAll` | every confirmation mode would otherwise be a lie |
| `Writer.BatchSize` | 100 | 1 | kafka-go has no immediate flush, so a batch above one makes a synchronous publish wait out the timer |
| `Writer.BatchTimeout` | 1 s | 10 ms | at kafka-go's default a synchronous publisher manages one message a second |
| `Transport.MetadataTTL` | 6 s | 1 s | kafka-go refreshes metadata on a timer and on nothing else, so this is the window in which a leader election fails publications |
| `Writer.WriteBackoffMin`/`Max` | 100 ms / 1 s | 250 ms / 1 s | so that `MaxAttempts` attempts SPAN the metadata TTL and the retry can find the new leader |
| `ConsumerGroupConfig.JoinGroupBackoff` | 5 s | 1 s | a transient coordinator error would otherwise be a five-second outage for the subscription |
| `ReaderConfig.MaxWait` | 10 s | 500 ms | a cancelled `Fetch` cannot return until the read in flight does |

## Topic / subscription mapping

| iqmq | Kafka |
|---|---|
| topic | topic, prefixed with `Config.TopicPrefix` verbatim |
| subscription | consumer group |
| `Message.Key` | record key (murmur2, the same formula the franz-go driver and the Java client use) |
| `Message.Headers` | record headers, binary and duplicate-preserving, in order |
| `Message.Body` | record value — **see the gotcha below: this client cannot READ BACK the difference between a null value and an empty one** |
| `Message.ID` | `iqmq-id` header |
| `Properties.CreatedAt` | record timestamp, however old, with an `iqmq-created` marker so that a record the publisher did not stamp does not acquire a creation time; on a copy a nack moved, the marker's value (see the dead-letter queue below) |
| lane | partition |
| `DeliveryInfo.Offset` | record offset (Kafka's sequence IS the offset, so `Sequence` stays unset) |

A publication keeps its `CreatedAt` as the record's timestamp however old it is.
A topic's time-based retention counts from record timestamps, so a message
created longer ago than the retention can be deleted soon after it is published.
The franz-go driver guards against that and gives a message whose `CreatedAt` is
older than its producer's delivery timeout, or nearly, the produce time as its
timestamp. This driver does not. A record the franz-go driver restamped, or a
copy either driver moved, carries the creation time as the `iqmq-created`
marker's value, and this driver reads it back as `CreatedAt`. A consumer on
v1.1.2 or earlier reads the marker's presence alone and takes such a record's
timestamp, the produce or move time, as `CreatedAt`, so upgrade consumers first
if they rely on it. A broker's `INVALID_TIMESTAMP`, a timestamp outside the
topic's `message.timestamp.before.max.ms` or `message.timestamp.after.max.ms`,
is `CodeInvalidArgument` and not retryable on both drivers.

The topic mapping is the identity plus the prefix. Kafka's grammar —
`[a-zA-Z0-9._-]`, at most 249 characters, never `.` or `..` — is a subset of
what the specification allows, so a name the broker would refuse is refused here rather
than transformed: a Kafka topic name is something operators type into
`kafka-acls` and Grafana queries, and a driver that silently renamed it would
point the deployment's own tooling at a topic nobody configured.

A consumer group name is required. kafka-go refuses an empty
`ConsumerGroupConfig.ID`, Kafka has no anonymous group, and a driver that
invented one would give two processes the same durable position by accident.

A consumer group spans topics, so a subscription name used on two topics is
one group with a position on each. `Admin.Stats(topic, sub)` reports the
group's backlog on that topic alone, and every figure is unknown for a topic
the group has no position on, as on the franz-go driver. A group the broker
answers `GROUP_ID_NOT_FOUND` for is `CodeNotFound` naming the subscription
(`IsSubscriptionNotFound`), as `Purge` answers it; it used to be
`CodeUnknown`. Kafka 4.3.1 answers this driver's offset fetch for a group
nobody made without that error, so there the figures stay unknown. This
driver reads a group through its committed offsets alone, so a group of the
consumer protocol (KIP-848) has its depth, and is purged and deleted, as a
classic one is. A partition whose committed offset the broker could not read is
that error from `Stats`; it used to count as a partition with no position.
A group is live while a consumer of its name is connected on any topic, and
Kafka takes a position for a live group from its members alone, which is what
`EnsureSubscription` and the start positions below have to work with.

`Admin.ListTopics` on a context that has already ended yields the context's
error. kafka-go's transport answers from its cached metadata without asking
the broker, and it used to list names on such a context.

`Admin.DeleteSubscription(topic, sub)` deletes the group when its only
position is on that topic, and the coordinator refuses that while the group
has a live member. A group with a position on another topic loses only this
topic's offsets (`OffsetDelete`, Kafka 2.4 and later), so the other topic's
subscription keeps its place. Deleting the whole group used to send that
subscription back to its start position, which with `StartLatest` skipped its
backlog. The coordinator refuses the deletion (`CodeConflict`) while a live
member consumes this topic, and allows it while members consume only the
other topics. A broker without `OffsetDelete` gets `ErrUnsupported` and
nothing is deleted. The driver asks the broker kafka-go reaches, not the
group's coordinator, so during an upgrade from a version before 2.4 a
coordinator still on the old version can drop the request instead, which
reads as `CodeUnavailable` and also deletes nothing. The topic name is
validated like every other admin call's.

`Admin.EnsureTopic` returns once the client's metadata holds the topic,
whether it created it or found it. A broker learns of a new topic a moment
after `CreateTopics` returns, and a loaded one can take seconds. kafka-go's
transport waits for a topic it has just created only until the call's bound
ends, and reads the metadata once for one that already exists, so a consumer
opened straight after an `EnsureTopic` on a topic another process had just
created took it for one that does not exist yet, and skipped what was
published before its readers started. The metadata is read again every
`Config.MetadataTTL`, so while the broker has not learned of such a topic,
`EnsureTopic` waits up to that long for the next read. A caller whose own
context is cancelled, or passes its deadline, during the wait gets that
context's error. The wait lasts up to `Config.RequestTimeout` (30 s by
default), or to the caller's deadline when that comes first, and a topic the
metadata still does
not hold then is `CodeUnavailable` and retryable. A caller's deadline later
than that bound no longer stretches the wait: `iqmq topology apply` under its
60 s `--timeout` waited the whole 60 s for a topic that does not exist and was
told `DeadlineExceeded`, not the driver's own answer at 30 s.
`Admin.EnsureSubscription` waits for the topic in the same way, and a topic
that does not appear in that time is `ErrTopicNotFound`, which
`IsTopicNotFound` reports as the topic missing, not the subscription: a Kafka
subscription is a position on its topic, and there is none to commit. So an
`EnsureSubscription` on a topic that does not exist takes the whole 30 s
before it fails. It used to return nil having committed nothing, so
everything published until the subscription's first consumer opened was
skipped.

`Admin.EnsureSubscription` returns every failure to save the subscription's
position, and reports none of them to the health. A coordinator that is loading,
or a partition with no leader, is asked again until the call's bound ends, and
is `CodeUnavailable` and retryable then. A broker that does not know the topic
once the wait above has seen it is `ErrTopicNotFound` and retryable: it has yet
to learn of a new topic, which a later call finds, or the topic has been
deleted, which a call made once the client's metadata has dropped it
(`Config.MetadataTTL`, 1 s by default) reports for good. An error does not mean
that nothing was saved: each partition whose position could be committed has it,
and a second call finishes the rest. The call used to return nil when the commit
was refused or a position could not be read, and to report that to the health
instead. A deployment that makes the call once went on without the position it
had asked for, and what was published before the subscription's first consumer
opened was skipped.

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
each new partition. Kafka refuses this driver's consumers in its group, so a
topic the group has no position on needs another subscription name.

## Publish path & confirmation boundary

`acks=all`. A record's reply arrives when every in-sync replica has it in the
log, so **`ConfirmAccepted` and `ConfirmDurable` are the same boundary** and
neither costs an extra round trip or is refused. `ConfirmNone` returns as soon
as the record is in the writer's batch.

Every publication but a `PublishOwned` **copies** the key, body and header
values into a pooled buffer, because the caller can have its message back while
kafka-go still holds the record. That is so at once under `ConfirmNone` and on a
borrowed writer whose `Async` is true, and in every mode when the caller's
context ends or the publisher closes before the reply: closing a publisher runs
the callback of every `PublishAsync` still unanswered. The pool means the steady
state allocates nothing. `PublishOwned` copies nothing: the message is the
driver's until the release, which runs once kafka-go is done with the record.
Only the `ConfirmNone` path used to copy, so a caller that reused its buffers
after an ambiguous `Publish`, or in such a callback, could have the new bytes
stored in place of the ones it had published.

**There is no idempotent producer.** kafka-go's writer sends no producer id and
no sequence numbers, so the broker cannot de-duplicate the writer's own
retries: a retried produce whose predecessor was written and whose response
was lost leaves TWO copies in the log, and `Config.MaxAttempts` (3 by default)
bounds how many. `FeatureIdempotentPublish` is therefore **unsupported** here
and native on the franz-go driver, and `Backend.DuplicablePublications()`
counts the publications that may have duplicated.

The driver owns **two** writers because `Async` is a field of a
`kafka.Writer` and not of a call: one with `Async` false for the publications
that wait, one with `Async` true for `PublishAsync`, `PublishOwned` and a sink
configured `ConfirmNone`. They share one transport, so the second costs no
connections. A writer passed to `OpenWithWriter` with `Async` false serves
the publications that wait, and the driver builds the asynchronous one from
its settings, transport, balancer and completion (`Backend.AsyncWriter()`).
The driver closes that one whoever owns the borrowed writer, and its traffic
is counted in its own `Stats()`, not in the borrowed writer's. A borrowed
writer used for the asynchronous paths as well waited for the broker on them:
`PublishOwned` released the message and `PublishAsync` ran its callback while
kafka-go still held the record for a retry, which then sent the owner's new
bytes, and a publication made from a callback waited until its context ended.

The receipt is filled only for a publication that succeeded. kafka-go's
completion can run after a `Publish` whose context ended has returned, so it
records the broker's answer in the driver's own storage and the publication
copies it into `Message.Receipt` on success. Once a publisher has begun to close,
no answer to a `PublishAsync` is copied, because the close gives the messages
back: a record accepted at that moment can be reported as a success with an
empty receipt. A `Publish` on a borrowed writer whose `Async` is true returns on
admission, so it fills the receipt only when the broker had already answered,
which it seldom has.

**Batching.** kafka-go produces a batch when it is FULL or when its timer
fires; there is no "the caller has stopped publishing, send what you have".
So `Config.BatchMaxRecords` defaults to **one** — a synchronous publisher pays
no linger — and a caller that publishes in batches raises it and pays
`Config.BatchTimeout` on any partially filled batch. With a
batch size of one a `PublishBatch` of a hundred costs a hundred produce
requests; raise the batch size to batch.

A message larger than `Config.BatchMaxBytes` makes kafka-go refuse the whole
`WriteMessages` call before it writes anything. In a `PublishBatch` the driver
refuses only that message, with `ErrMessageTooLarge` at its own index, and
writes the others without it, so the result is a `*BatchError` that blames the
one message.

**The asynchronous writer's buffer is bounded by the driver.** kafka-go's
writer queues every record it is given and never waits, so while the broker
did not answer, a `ConfirmNone` publisher used to fill the heap (50,000
records and 102 MiB in a second and a half). `Config.MaxBufferedRecords`
(DSN `maxbufferedrecords`, 10,000 by default, as on the franz-go driver)
bounds the records a `ConfirmNone` `Publish`, a `PublishOwned` and a
`PublishAsync` have handed to that writer and the broker has not answered,
across the client. At the bound a publication waits for room. One whose
context ends first returns the context's error, and one whose publisher
closes returns `ErrClosed`; neither was sent. The bound counts records, not
bytes, and the driver holds a copy of each but a `PublishOwned`'s. A publication
made from a callback waits for room like any other, so with the buffer full of
records queued behind the callback's own partition it waits until its context
ends.

**`Flush` is the driver's own.** `kafka.Writer` has no flush: its only flush is
`Close`, which is terminal and would end every other sink on the backend. So
each publisher counts the publications it has admitted and not yet had a reply
for, and `Flush` waits for the ones admitted before it began, which is exact
rather than a timer. It waits for no other publisher's records and for none
admitted after it began, so it returns on a publisher that keeps publishing.

**`Close` ends what the writer is still retrying.** kafka-go's writer tries a
failed batch up to `Config.MaxAttempts` times, each attempt bounded by
`Config.WriteTimeout` and each retry behind a backoff sleep that nothing
interrupts, and `Writer.Close` waits for every batch. Closing a publisher ends
the wait of a `Publish` or `PublishBatch` on it at once. The client's `Close`
then closes the transport's connections before it closes the writers: the
attempt under way fails where it is, a new connection is refused, and the
writer does not retry either failure. So `Close` returns within the backoff a
batch is already sleeping, at most `Config.WriteBackoffMax` (1 s), rather than
after every attempt. A publication ended this way is ambiguous, because an
earlier attempt may have been appended. The driver closes connections rather
than cancelling the round trips because kafka-go's connection goroutine goes
on encoding a request whose round trip has been cancelled, and the writer
would hand the record's storage back while it was still being read. `Close`
does not flush: a batch the writer has not sent yet fails with the rest, which
is the core's prompt `Close`, and `Shutdown` flushes first. A writer passed to
`OpenWithWriter` dials through its own transport, which the driver cannot
close, so the client's `Close` still waits for that writer's attempts, and for
those of the asynchronous writer the driver built beside it.

### Ambiguity

Everything that fails after the record entered the writer is **ambiguous**, not
failed: `ErrSettlementUnknown` (`CodeSettlementUnknown`) with `IsAmbiguous`
true and the native cause underneath. The window is **wider** here than on
franz-go and kafka-go says so itself: when `WriteMessages` returns early
because the caller's context is done, "there are no guarantees made on whether
messages were written to kafka, they might also still be written after this
method has already returned". The caller's context ends the WAIT, not the
WRITE.

| Outcome | Portable code | Ambiguous |
|---|---|---|
| `NOT_ENOUGH_REPLICAS_AFTER_APPEND` | `CodeSettlementUnknown` | yes — by its own name, an append that happened |
| `REQUEST_TIMED_OUT` | `CodeSettlementUnknown` | yes — the append may have happened |
| the caller's deadline or cancellation, after submission | `CodeSettlementUnknown` | yes — the write continues |
| a refusal by the asynchronous writer (`PublishAsync`, `PublishOwned`, `ConfirmNone`): the topic's metadata not found, the lookup's deadline, a record larger than a batch, a closed writer | its own code, such as `CodeDeadlineExceeded` or `CodeNotFound` | no: such a writer refuses only before it batches the record, so no produce request carried it |
| the caller's deadline or cancellation while the publication waits for room in the buffer (`Config.MaxBufferedRecords`) or for its publisher's earlier asynchronous publications (see "Ordering") | `CodeDeadlineExceeded` or `CodeCanceled` | no: nothing was handed to a writer |
| `NOT_ENOUGH_REPLICAS` | `CodeUnavailable`, retryable | no — refused before appending |
| `MESSAGE_TOO_LARGE`, `RECORD_LIST_TOO_LARGE` | `CodeMessageTooLarge` | no |
| a protocol code this driver's table does not name | `CodeUnavailable` + retryable if Kafka calls it retriable, else `CodeUnknown` | **no** |

The table classifies one attempt. kafka-go's writer tries a batch again on a
retriable answer, up to `Config.MaxAttempts` times, and returns the last
attempt's answer alone, so a `REQUEST_TIMED_OUT` that was appended and then a
`NOT_ENOUGH_REPLICAS` on the retry used to come back as the definite refusal
while the record sat in the log. So with `MaxAttempts` above one, a retriable
answer the writer gave up on is `CodeSettlementUnknown` and ambiguous whatever
its code, and the native code stays underneath. A `NOT_ENOUGH_REPLICAS` is
reported as the table says only with `MaxAttempts` 1. An answer the writer
does not retry still reads as its own row, even after attempts it did retry,
because nothing kafka-go returns tells the two cases apart. A writer handed to
`OpenWithWriter` makes its own `Writer.MaxAttempts` attempts (ten when that is
zero), so the driver counts those and ignores `Config.MaxAttempts`.

That last row is a defect this increment fixed twice, and both times the cause
was the same: `kafka.Error` is an integer type with `Error`, `Timeout` AND
`Temporary` methods, so it satisfies `net.Error`, and driverkit's transport
classification reads a `net.Error` on a send path as ambiguous. First, every
one of the 55 protocol codes the table did not name came out of a publish as
"the broker may have written it" for answers the broker gave INSTEAD of writing
anything. Then the same thing happened to the codes the
table DOES name, when `MapNet` began OR-ing the transport classification's
ambiguity into a matching rule's: the driver now routes a
protocol code through `Map`, which honours the rule table alone, and only a
cancellation, a deadline, an EOF or a genuine `net.Error` through `MapNet`.
driverkit cannot know that this client's protocol error
type is not a transport error; the driver can.

## Consume path

`kafka.ConsumerGroup` for membership and `kafka.Client.Fetch` for reading —
**neither** of kafka-go's two convenient consumer surfaces whole, and both
choices are requirements rather than preferences.

**Membership** is `ConsumerGroup` and not `Reader` because a `Reader`
owns group membership and never tells its caller that a rebalance happened, so
a driver built on it cannot refuse a settlement for a partition it no longer
owns — it would acknowledge a record another member is processing.

**Reading** is `Client.Fetch` and not a per-partition `Reader` because of
the specification: a Kafka record value is a nullable byte string, and a `Reader` reads
records through kafka-go's legacy `Conn`/`Batch` path, whose `readNewBytes`
returns nil for any length at or below zero — so it collapses an empty body
and an absent one into the same nil `Body`, and the same for an empty key. The
modern protocol path keeps them apart. This driver failed the specification's
`publish/roundtrip-bodies` until the read path moved.
Fetching directly also puts the consume path on the same `Transport` as the
producer and the administrative client, so the connection pool, the metadata
cache and the credential are one thing rather than two — and it replaces the
Reader's buffering with the source's own bounded record queue
(`Config.QueueCapacity`), its read backoff with one fetch wait, and its opaque
offset-out-of-range behaviour with an explicit re-resolve to the log's earliest
offset. When that offset is below the lost position, because the topic was
recreated or the log truncated, the partition starts again the way a new
assignment does. The new log's records are delivered from its earliest offset,
and a delivery handed out from the old log reports `ErrLeaseLost` when it is
settled, because its offset now names a record of the new log. That earliest
offset is committed as the group's position first. A topic that is deleted takes
the group's positions with it, and nothing used to give the group one in the new
log before a record of it was settled, so a rebalance in between could skip the
records nobody had settled yet.

A rebalance can also come before any reader has seen the new log. The partition
is then assigned without the position the group had on it. A consumer that knew
of that position, from its open, an assignment or a commit of its own, starts at
the beginning of the log, whatever start position it was opened with. It used to
start at the end of the log, or at an offset of the old one, and skipped the
records below.

A group that loses its positions while its topic stays looks the same to such a
consumer, which then reads the whole log again. Kafka deletes or expires a
group's positions on a topic only while no consumer of the topic is in the
group, so that takes a consumer that was out of its group and came back: one
that was cut off for longer than its session, or, for a moment, one whose
connection broke while it joined (`Config.JoinBackoff`). A broker older than
Kafka 2.1 also expires a connected group's position on a partition it has
committed nothing on for `offsets.retention.minutes`.

Records of a topic made again are still lost in two cases:

- **The new log has grown past the old position by the reader's next fetch.**
  Reading goes on from there, and the records below it are not delivered. A
  reader knows a topic made again by a log that ends before its position, and by
  nothing else, because kafka-go gives it no topic ID.
- **The partition goes to a consumer that knew of no position.** It opened
  before the group had one, or after the topic was made again and before a
  reader had fetched from it. It starts where it was asked to: with
  `StartLatest`, where the log ended when it opened.

Close a topic's consumers before you delete it and make it again.

**Start positions** are read and committed when the consumer opens, as on the
franz-go driver. The position read then is also the only way a start by time or
by sequence reaches this client: kafka-go's group start offset is `FirstOffset`
or `LastOffset` and nothing else. The reads are asked again while the broker
answers that it cannot say yet (a partition with no leader, right after the
topic is created or during a leader election, or a request lost on its way) or
that something it did not expect failed (`UNKNOWN`, -1, which is also how
kafka-go reports a request it lost to one partition leader while the others
answered), bounded by the caller's deadline or, with none,
`Config.RequestTimeout`, which also bounds the wait for a coordinator that is
not ready. A position that cannot be read or committed in that time is
reported through health and the consumer still opens, so an open takes the
whole bound when the group has no position for a partition that stays without
a leader. The start position is read once before the group's committed
positions as well, so a failed read of those, a coordinator still loading when
the bound ends among them, does not leave it unread: the consumer keeps it, and
commits it once it has been assigned the partitions, for those that turn out to
have no position. An answer that carries an error for one partition's committed
position is asked for once more, and one that still carries it is treated the
same way for that partition alone, and reported through health. It used to be
read as no position, so the consumer opened `Ready` and the start position was
committed over the group's own. A partition whose start position could not be
read starts at the group's start offset when its reader starts, which is
`LastOffset` for every start but `StartEarliest`: a record published between
the open and that moment is not delivered to it, and a start by time or by
sequence is lost for it. That is reported through health. These reads used to
give up at the first failure, and the open had no bound of its own under a
context with no deadline. A sequence of 2^63 or more, beyond the range of a
Kafka offset, is beyond the end of the log; it used to turn negative and
resolve to the start, so the whole log was delivered.

The coordinator refuses the open's commit while another consumer of the same
subscription name is connected, on this topic or another. The consumer still
opens, reports the refusal through health and commits its start position itself
once the group has assigned it the partition, before it hands out a record of
it. A commit that fails there is made again with every later one, the last of a
revoke and of a `Close` among them. A start position never moves a partition the
group has a position on. A consumer that closes before the group has assigned it
any partition leaves no position, and neither does one that dies between its
assignment and its commit. The next consumer of the name then starts at its own
start position, and with `StartLatest` skips what was published in between. The
assignment waits until the group's other consumers have sent their next
heartbeat (`Config.HeartbeatInterval`, 3 s by default) and have given their
partitions up. When several consumers of the name open before the group has
assigned the topic's partitions, a partition starts where the first consumer to
be assigned it was asked to start, as of that consumer's own open: with
`StartLatest`, a record published after one open and before the other can be
skipped. A subscription name of its own for each topic, or
`Admin.EnsureSubscription` before any consumer of the name connects, avoids
both. Nobody used to commit the start, so a record still unsettled when its
partition moved to another consumer, and everything published while the
subscription had no consumer, was skipped by the next one.

**A consumer can open before its topic exists.** The group has nothing to
assign it then, and the health is `Degraded`, naming the topic, until the group
has assigned again with the topic there. One of the group's consumers, its
leader, looks for the topic in its client's metadata, which is read again every
`Config.MetadataTTL` (1 s by default), and once it is there has the whole group
assign again, one rebalance for every consumer of the subscription name. The
new topic's partitions start at their beginning whatever the start position,
`StartLatest` and a start by time or by sequence among them, because everything
in them was published after the open, and a partition the topic gains after the
open does the same. The consumer used to receive nothing until something else
made the group rebalance, with the health `Ready`, and so did every other
consumer of the same subscription name, on topics that did exist.

The client's metadata is one broker's list of the topics the client may
describe, up to `Config.MetadataTTL` old. So the open asks up to three brokers
by name for a topic missing from it, before it takes the topic for one that does
not exist. When one of them has the topic, the open waits until the metadata
holds it, within the bound above. A broker that hangs adds 3 s to such an open.
A topic the client may not describe is reported as that, and once access is
granted its partitions start as those whose start position could not be read do.
Until then the whole group assigns again and again, about twice a second on
Kafka 4.3.1, and the health of the other consumers of the name goes back and
forth between `Degraded` and `Ready`. They still receive every record of the
topics they may read. The partitions of a topic the metadata holds are not asked
for, so one created less than `Config.MetadataTTL` before the open counts as
newer than the open, and what it already held is delivered.

A partition the topic gained before a consumer opened is older than that open,
even if another consumer of the subscription was open by then. If the group has
no position on it yet, the consumer starts it where it was asked to: with
`StartLatest`, what was published to it before the open is skipped.
`StartEarliest` reads it all, and moves no partition that has a position.

A generation is the assignment. The driver starts **one** function per
generation through `Generation.Start` — not one per partition — because
kafka-go ends a generation as soon as any started function returns and waits
for all of them before it rejoins, so one function is the only place the specification's
sequence can run. That function spawns a reader goroutine
per assigned partition, waits for the generation to end, or in the group's
leader for a topic that the group has to assign again for, and then performs
the sequence below.

`Fetch` is one blocking receive from the fetch loops' shared bounded channel
followed by a non-blocking drain, which is the specification's "one blocking wait then a
non-blocking drain". The drain is what makes a batch a batch: one fetch returns
a record batch and the loops hand its records to the channel one at a time, so
a driver that returned after its first receive would fill one slot of a
caller's batch whatever the backlog.

**Pausing.** kafka-go offers no per-partition pause on either consumer
surface. A partition whose tracking window is full is held back by the
source's own backlog and by the bounded channel the fetch loops write into,
which is back-pressure by construction rather than a client-side pause.

### The rebalance sequence 

1. **Stop dispatch.** Nothing more is handed out and the redeliveries the
   partitions were holding are dropped: they belong to whoever takes the
   partition next.
2. **Stop the readers and discard what they had read.** Every queued record
   carries the generation it was read under, so a record left over from an
   ending generation is dropped rather than re-basing the next generation's
   tracker.
3. **Wait, bounded** (`Config.RevokeWait`, 5 s), for the in-flight deliveries
   to settle. Bounded because kafka-go will not rejoin until this returns, and
   a member that overruns the group's rebalance timeout is removed from the
   group — which is strictly worse, because a removed member cannot commit.
4. **Commit the safe boundary synchronously**, through the ENDING generation.
   The safe boundary is each tracker's watermark and never the highest offset
   seen. It is read in the same step that stops accepting the wait's
   settlements, so a settlement that arrives after the wait reports
   `ErrLeaseLost` instead of completing an offset the commit does not carry.
5. **Invalidate the generations**, so a settlement that arrives afterwards
   reports `ErrLeaseLost`.

**Every rebalance is eager.** kafka-go's assignors are range and round-robin
and there is no cooperative one, so a generation revokes the WHOLE assignment
and hands it back: a member that gains one partition reports `ErrLeaseLost` for
every delivery it was holding, where the franz-go driver keeps the ones whose
partitions did not move. That is the difference
`TestCriticalRebalanceWithDeliveriesInFlight` asserts in both drivers, with
opposite expected outcomes.

**There is no revoked-versus-lost distinction.** franz-go calls
`OnPartitionsRevoked` for a cooperative handover and `OnPartitionsLost` when
the coordinator has already taken the partitions away, and commits only in the
first case. kafka-go ends a generation the same way whichever it was and does
not report why, so this driver ALWAYS attempts the safe-boundary commit and
reads the answer: a commit the coordinator refuses IS the lost case, and
`Backend.LostPartitions()` counts it. Attempting it is safe
because a refused commit changes nothing; not attempting it would turn every
cooperative handover into redelivery.

## Ack / nack / extend mapping

| Portable | Kafka |
|---|---|
| `Ack` | the offset completes in `driverkit/offset`'s tracker; the watermark is committed by the ticker, by `Backend.Commit` or when the generation ends |
| `AckBatch` | one cumulative `OffsetCommit` whatever the batch's size |
| `Nack` | `Config.Nack`'s strategy |
| `Reject` | the dead-letter route, or `ErrUnsupported` when none is configured |
| `Extend` | **not implemented**, and that is a decision: Kafka grants no per-record lease, so there is nothing an `Extend` could move |

A settlement is resolved through a token (the partition's slot, stable for the
life of the source) and a generation (the tracker's, which rises on every
rebalance). A settlement whose generation has been superseded reports
`ErrLeaseLost` — in **both** directions, positive and negative, because
neither may reach a partition somebody else owns. The generation is checked
again when the settlement takes effect, so one that began before the end of a
generation and lands after it is refused too: a nack that retries in place
holds nothing into the next generation.

Under `nack.Stop` the nack ends a `Receive` that is already waiting for a
record, at once, with `CodePoisonMessage`, and nothing more is handed out
after it: not a record the readers bring after the stop, not one the consumer
already held. Records handed out before the stop are not called back. A stop
used to leave a waiting `Receive`, and `Run` with it, waiting until the next
record arrived, and then hand that record out.

## Ordering

A partition is the unit and a key maps to a partition by **murmur2**, which is
what makes per-key order hold across a mixed-client fleet: a Go producer that
hashed differently would split one key's order across two partitions, silently
and only in a mixed-language deployment. The implementation is the specification's
`internal/hash.KafkaPartition`, the same one the franz-go driver uses, and
`TestCrossDriverPartitioning` plus `FuzzCrossDriverPartitioning` hold the two
drivers to the same answer.

**A synchronous publication waits for its publisher's asynchronous ones.**
The driver writes through two kafka-go writers (see the publish path above),
and each keeps its own batches in order but nothing orders one writer's
batches against the other's. So a key published with `PublishAsync`,
`PublishOwned` or a `ConfirmNone` publisher, and then with `Publish` or
`PublishBatch`, used to land the other way round when the first record's
batch was retried: the later publication overtook it on the other writer.
`Publish` and `PublishBatch` now first wait for the asynchronous publications
the same publisher admitted before them, as its `Flush` would, so the key
keeps its order on `Open` and on a writer passed to `OpenWithWriter`. The wait
covers that publisher alone. A synchronous publication made after a burst of
asynchronous ones waits for the whole burst, on every partition, including a
record on another partition that the writer is still retrying. On the
franz-go driver a record queues only behind its own partition's. A
publication whose context ends during the wait, or whose publisher closes,
was not sent. A caller's own `WriteMessages` calls on a borrowed writer are
not ordered against the driver's asynchronous paths.

The wait has a cost for callbacks. A `PublishAsync` callback under
`CallbackInline` (the default), and a `PublishOwned` release, run on the
kafka-go goroutine that sends the partition's batches, and the records queued
behind the callback's own are sent only once it returns. So a `Publish` or
`PublishBatch` made from a callback, while the same publisher has other
asynchronous records unanswered on the callback's partition, waits until its
context ends, and for good under a context with no deadline. Records on other
partitions are answered as usual and only delay it. A `PublishAsync` from a
callback skips this wait, but below `Config.MaxBufferedRecords` only: with the
buffer full of records queued behind the callback it waits until its context
ends as well (see the publish path above). The core already asks a callback
not to block, so the safe course is to hand the publication to a goroutine of
your own.

A **keyless** record rotates every `Config.BatchMaxRecords` records rather than
sticking to one partition per batch. franz-go's partitioner is told when a
batch ends (`TopicPartitionerOnNewBatch`) and re-rolls then; kafka-go's
`Balancer` interface has no such notification, so the run length is the only
thing stickiness can be keyed on here and the writer's own batch size is the
honest choice. At the default batch size of one this is
plain round-robin, which is kafka-go's own default.

Global order holds only for a single-partition topic, which is a topology the
deployment chooses, so `FeatureOrderedGlobally` is **conditional** with the
condition stated.

## Delays

Kafka has none. A publication cannot be delayed or scheduled and
`PublishOptions.Delay`/`DeliverAt` are refused with `ErrUnsupported` before
anything is written. A *redelivery* delay is the consumer's business and
reaches it through the nack strategy: block-partition holds the record in this
process and redelivers it after the delay, so the delay is volatile — it is
lost if the process dies, and the record is redelivered immediately by whoever
takes the partition. Records of one partition held at the same time are
redelivered as their delays end, but never ahead of an earlier record that is
still held with the block. They used to come back in the order they were
nacked, so a record nacked with no delay could wait out a longer delay given to
a later one. `FeatureDelayedRedelivery` is advertised only when
`Config.Nack` resolves to block-partition or custom.

## Dead-letter queue

`Config.NackConfig.DeadLetterTopic`, and the route is iqmq's own: the driver
publishes the record there with the provenance headers
(`iqmq-origin-topic`, `iqmq-origin-subscription`, `iqmq-origin-partition`,
`iqmq-origin-offset`, `iqmq-attempts`, `iqmq-failure`,
`iqmq-first-delivered-at`) and commits the original offset **only after that
publication is confirmed**. A failed or ambiguous move never acknowledges the
original, which is the rule and what
`TestCriticalDeadLetterPublicationFails` and
`TestAmbiguousRepublishNeverAcksTheOriginal` prove.

A `Reject` on a client with no destination configured is refused with
`ErrUnsupported` rather than destroying the message.

A moved copy carries `iqmq-first-delivered-at` only when the driver knows the
message's first delivery time: a copy from an earlier hop keeps the one it
carries, and a delivery that is a later attempt, such as a retry topic's,
adds none of its own.

A moved copy is stamped with the **time of the move**, not the original's
timestamp. It used to take the original's, so a destination with
`message.timestamp.before.max.ms` refused the move of a record older than
that, and the destination's time-based retention counted from the original's
time. A creation time the publisher set is kept as the `iqmq-created`
marker's value and comes back as `Properties.CreatedAt`; a copy from an
earlier hop keeps the value it carries. The original's own timestamp is not
copied into a header: `iqmq-origin-topic`, `iqmq-origin-partition` and
`iqmq-origin-offset` name the record it is on. The franz-go driver writes and
reads the marker the same way.

The provenance headers go on the copy's Kafka record, outside the envelope,
so a consumer reading under `MetadataPortableEnvelope` (or `MetadataAdaptive`,
for an enveloped record) is handed them with the envelope's message. They
replace any the envelope carries, except `iqmq-first-delivered-at`, where an
earlier hop's time is kept.

Note what happens after an **ambiguous** move: the core refuses a second
settlement of that delivery with `ErrSettlementUnknown`, because iqmq cannot
tell whether the record reached the destination. What the driver owes is that
the original offset was not committed, so the record returns to whoever
reopens the subscription.

## Headers & limits

Kafka's record headers are ordered, binary and duplicate-preserving, and its
key and value are nullable byte strings, so **three of the four metadata
modes behave identically**: strict refuses nothing, adaptive envelopes nothing
and lenient drops nothing. `Backend.DroppedMetadata()` is always zero and
exists to say so. Only `MetadataPortableEnvelope` changes the bytes on the
wire. The record key is still the message key under it, because the balancer
and the broker partition, order and compact by the key without reading the
value; the envelope carries a second copy for the consumer.

A caller's header under the `iqmq-` prefix is refused, not renamed.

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

| Limit | Value |
|---|---|
| `MaxMessageBytes` | the largest body a message with no key and no headers can have within both bounds on a record: the cluster's own `message.max.bytes`, read at open through `DescribeConfigs`, and the writer's `BatchBytes` |
| `MaxBatchBytes` | the cluster's `message.max.bytes`: the broker bounds a batch by it too |
| `MaxHeaderCount`, `MaxHeaderBytes`, `MaxBatchMessages`, `MaxDelay`, `MaxLease` | **unknown** — Kafka bounds none of them on its own, and the specification forbids reading an unadvertised limit as zero |

Reading `message.max.bytes` takes two round trips: kafka-go's
`DescribeConfigs` takes a resource NAME, so a broker's configuration can only
be asked for by broker id, and the id comes from the metadata. franz-go's
`kadm` can be called with no id at all — and that is exactly what made the specification's
driver advertise no limit, because the resource an absent id names is the
cluster-level one, which `apache/kafka:4.3.1` answers with the DYNAMICALLY set
broker configuration and nothing else. `message.max.bytes` has source
`DEFAULT_CONFIG`, so it is not in that answer; it is in a named broker's
effective configuration. Both drivers now name the broker.

Both bounds count more than the body. The broker counts the record batch:
its 61-byte header and the record's own framing, 11 bytes for a body near
1 MB (its length, attributes, timestamp and offset deltas, the key's length,
the value's length and the header count), so with its default
`message.max.bytes` of 1,048,588 it takes a body of up to 1,048,516 bytes.
kafka-go's writer refuses, before sending it, a message larger than its
`BatchBytes` (`Config.BatchMaxBytes`, 1 MiB when that is zero, or the bound of
the writer you gave `OpenWithWriter`), counting 23 bytes beside the value. The
figure is the smaller of the two, 1,048,516 bytes by default, and a body of
exactly that size with no key and no headers is published. It counts the body
alone, as the driver's check before any I/O does. A key counts on top, its
bytes and up to 4 more for its length, and so does every header, its key and
value and their lengths, the driver's own
`iqmq-` headers among them when a message carries properties, and the whole
envelope under `MetadataPortableEnvelope`. The figure used to be the cluster's
`message.max.bytes` itself, and a body in its last 72 bytes was refused by the
broker.

## Reconnect

`Open` on a broker that accepts the connection and answers nothing, one that
is paused or hung, returns at your deadline or cancel with the context's
error: kafka-go's requests look at their context while they wait, so this
driver needs nothing of its own for it (`TestOpenOnASilentBrokerEndsAtTheCallersDeadline`).

kafka-go offers **no connection hook of any kind**: neither `Writer` nor
`Transport` nor `Dialer` reports a dial, a dial failure or a disconnection, and
`driverkit.Reconnector` cannot be used either because the client owns its own
dial loop. So the events this driver reports are the ones it drives itself:

- a generation **established** clears its subscription's generation failure,
  and every generation after the first is counted by `Backend.Reconnects()`
  and fires `Hooks.OnReconnect`. The health is `Ready` once no other failure
  (below) is outstanding;
- a generation **ended** is `Degraded`, because the subscription is not
  consuming until the next one is established, except when it ended because
  its consumer was closed: nothing rejoins then, and nothing is reported;
- a fetch error, a commit failure, an undecodable record, a start position
    the consumer could not read or a commit could not record, a topic that
    does not exist, or a `ConfirmNone` or `PublishOwned` record the broker
    refused, is `Degraded` with the mapped reason until the path it happened on
    works again:

    - a partition's fetch error, until that partition's next error-free
      fetch, an empty one included (the reader long-polls, so a quiet topic
      clears it within `FetchMaxWait`), or the end of its reader;
    - an undecodable record, until the consumer's next record it can decode,
      or a fetch round that brings nothing and during which nothing failed to
      decode, once no record fetched before it is still waiting to be
      delivered; on a quiet topic that is within two fetch waits, and a
      stream of records that all fail to decode stays `Degraded`;
    - a failed commit, a revoke that ran out of `RevokeWait`, or a start
      position the consumer could not read, or whose commit the group
      refused, when it opened, until the group has assigned it its partitions
      and a commit round has committed, or found nothing to commit, with no
      start position left to commit, or until the group has assigned the
      partitions of those start positions to other consumers;
    - a topic that does not exist, from the open of its consumer, or from a
      generation that finds it gone, until a generation finds it there;
    - a refused record, until that publisher's next successful publication
      (a `PublishBatch` with one message accepted is one) or its `Close`; a
      refusal that arrives after the `Close`, which does not flush, clears
      itself. A publication the writer refuses before it takes the record,
      such as one larger than `Config.BatchMaxBytes`, returns the refusal to
      its caller and neither sets nor clears the health;
    - the consumer's `Close` clears its own.

    The health stays `Degraded` while any of them, or an ended generation, is
    outstanding, with the latest reason, and nothing but its own path clears
    one: one partition that cannot be fetched is not hidden by the others,
    nor a consumer by a publisher, nor one subscription by another's
    rebalance. Only a new generation used to clear any of them, so one
    refused record left a client with no consumer `Degraded` for the rest of
    its life.

`Reconnects()` is therefore **not a count of sockets**: a group rejoins for a
rebalance as well as for a broken link. A caller that needs socket-level
health polls `Ping`, which is a metadata round trip.

## At-least-once window

A delivery is acknowledged when its offset has completed in the tracker AND
the resulting watermark has been committed. The two are not simultaneous, so
the window is "everything completed since the last commit":

| Closed by | When |
|---|---|
| the commit ticker | every `Config.CommitInterval` (250 ms) |
| the end of a generation | synchronously, through the ending generation, before kafka-go rejoins |
| `Close` | by closing the consumer group, which ends the generation and runs the sequence above while the coordinator connection is still open |
| `Backend.Commit(ctx)` | at a point of the caller's own choosing, one round trip per source |

A source with **no live generation commits nothing**, and that is not a
shortcoming to work around: kafka-go's `OffsetCommit` carries the generation
and the member id, so an offset committed between generations would be refused
by the coordinator — or, worse, accepted for a generation this member no longer
holds.

The window opens **wider than `CommitInterval`** when a generation ends before
the boundary can be committed, which `Backend.LostPartitions()` counts. A
non-zero value means duplicates reached the application.

## Config & DSN

```
kafkago://user:password@broker1:9092,broker2:9092/prefix?sasl=scram-sha-512&tls=true
```

The path is `Config.TopicPrefix`, used verbatim, separator included. Every
parameter is in `ParseDSN`'s doc comment; `dsn.Params.Strict` turns a parameter
this driver does not have into a construction error naming it, rather than a
setting nobody notices was ignored.

An IPv6 link-local broker takes its zone the way RFC 6874 writes it,
`kafkago://[fe80::1%25eth0]:9092`, and the driver dials `[fe80::1%eth0]:9092`.
A zone written with a bare `%`, as in `[fe80::1%eth0]`, is kept as written. An
empty zone, or a malformed escape in one, is a construction error.

**Three of the franz-go driver's parameters are absent rather than ignored**,
and asking for one is an error naming it: `disableidempotency` (there is no
idempotent producer to disable), `transactionalid` (there is no transactional
producer) and `instanceid` (kafka-go has no static group membership).
`linger` is `batchtimeout` here and `unboundeddelivery` has no analogue.

`Config.Validate` is pure: no I/O, no dial. It refuses one thing kafka-go
would otherwise PANIC on — `FetchMinBytes` above `FetchMaxBytes`, which
`kafka.NewReader` panics on, from a goroutine this driver started, long after
the configuration was accepted.

Every credential is a `dsn.Secret`, so neither `String`, nor `LogValue`, nor an
error built from a configuration can carry it.

## Known gotchas

1. **Do not build your own reader with `kafka.NewReader` and expect an empty
   body back.** A `Reader` collapses a null record value and a zero-length one
   into the same nil `Body` (`readNewBytes` returns nil for any length at or
   below zero), and the same for the key. This driver does not use one for
   exactly that reason; a caller reaching past the driver
   through `Backend.Client()` should fetch, not read.
2. **A publication may leave two copies in the log.** There is no producer id,
   so `Config.MaxAttempts` is the number of duplicates one publication may
   produce. Set it to 1 and reconcile the ambiguous outcome yourself if you
   cannot tolerate that.
3. **Every rebalance costs the whole assignment.** Eager assignors only. A
   scale-up is a burst of `ErrLeaseLost` for every in-flight delivery, not
   just the moved partitions'.
4. **A batch size above one makes a synchronous publish wait.** There is no
   immediate-flush path, so `Publish` pays `BatchTimeout` per message when
   `BatchMaxRecords > 1`. The default is 1 for that reason.
5. **A `PublishBatch` at the default batch size is one request per message.**
   Raise `BatchMaxRecords` to the batch you publish.
6. **`Purge` does not destroy records.** It commits the end offsets for the
   group, so the subscription resumes at the end and the backlog is skipped.
   The records stay in the log for whoever else is reading it. Every
   partition moves to its end, a partition added while no consumer ran among
   them, because a subscription is the group on the topic. A group with no
   position on the topic is no subscription of it: `Purge` answers
   `CodeNotFound` (`IsSubscriptionNotFound`) and commits nothing, as the
   memory engine does. It used to commit the end of every partition for
   whatever group it was named, so a `Purge` of a subscription nobody had made
   made one at the end of the log, and a consumer of it opened with
   `StartEarliest` skipped what the log held. A committed offset the broker
   could not read is that error, not a missing position.
7. **`Reconnects()` counts generations, not sockets.**
8. **A commit's context does not bound it.** `Generation.CommitOffsets` takes
   no context: the round trip is bounded by the coordinator connection's own
   timeout, which is `Config.RequestTimeout`.
9. **`WatchPartitionChanges` is off by default.** A rebalance is eager here, so
   noticing a new partition stops every member's consumption for as long as the
   rebalance takes. Left off, a partition a topic gains is assigned at the
   group's next rebalance. Turned on, the group's leader looks at every topic
   the group consumes each `PartitionWatchInterval` (5 s by default). A topic
   that did not exist when the group assigned its partitions does not need the
   setting (see the start positions above). A topic that is deleted and made
   again with fewer partitions causes no rebalance, with the setting on or off.
   The partitions it still has are consumed from the new topic's beginning, and
   the health of a consumer that had one of the others stays `Degraded` until
   the group's next rebalance. The driver does this looking and not kafka-go,
   whose watcher ended the generation at once while a topic was missing: the
   group rebalanced more than 100 times a second on Kafka 4.3.1, and could still
   miss the topic when it appeared. Nor could that watcher have a new partition
   assigned when a consumer of another topic led the group.
10. **Every delivery copies its key, value and headers once.** A fetched
    record points into the fetch response's page buffers, which kafka-go
    documents as valid only until the record set is closed, and a delivery
    outlives the fetch it came from. `MessageFrom` is where that copy is made,
    and it is what preserves the nil-versus-empty distinction as well.
11. **A cancelled `Publish` does not cancel the produce**, and neither does
    closing its publisher: kafka-go goes on sending the record after `Publish`
    has returned, or a `PublishAsync`'s callback has run, so an ambiguous
    outcome means "still in flight" and not "done". What it sends is the
    driver's copy, so the key, body and header buffers are the caller's to reuse
    at once. The driver writes nothing into the message from then on either: its
    receipt stays zeroed.
12. **There is no pattern subscription at all**, where franz-go has one this
    repository does not wire. `CheckTopic` refuses a name carrying a
    regular-expression metacharacter with `ErrUnsupported` rather than
    "invalid topic", so the difference is visible.

## Maturity & tier

See the pinned client version and the module tests when evaluating this driver.

## Driver-specific critical tests

Every one of these needs control over the broker that the portable API does not
have, so they run against `kfake` — franz-go's in-process Kafka broker, which
is a real protocol server on a real socket and a **test-only** dependency of
this module. `GOWORK=off go build ./...` links neither kfake nor franz-go.

| Test | What it would catch |
|---|---|
| `TestCriticalRebalanceWithDeliveriesInFlight` | a settlement landing on a partition another member now owns. Its outcome is the OPPOSITE of the franz-go driver's, because the assignors are eager |
| `TestCriticalRevokedDeliveryReportsLeaseLost` | a fenced member acknowledging a record it no longer owns, and a record not coming back when its boundary could not be committed |
| `TestCriticalOutOfOrderCompletion` | a commit passing an offset that has not completed, which loses every record still in flight below it |
| `TestCriticalLeaderChange` | a leader election reported as a definite publication failure. This one FOUND the metadata-staleness defect above |
| `TestCriticalRetryTopicPublicationFails` | a record acknowledged on its source topic and written nowhere |
| `TestCriticalDeadLetterPublicationFails` | the same on the dead-letter route, which the specification names |
| `TestCloseRacesSettlement`, `TestCloseRacesPublication` | 2,000 crossings each under `-race`: a settlement or a pooled buffer landing after `Close` has drained |
| `TestCloseEndsARetryingPublish` | a client `Close` that waits out kafka-go's retries, or an attempt the broker holds unanswered, before it returns |
| `TestASettlementAfterTheRevokeWaitIsRefused` | a settlement accepted while the ending generation's commit, read without it, is on the wire |
| `TestCancelledPublishDoesNotRecycleALiveBuffer` | a pooled buffer recycled while the writer is still serialising the record it holds. This one FOUND the buffer-lifetime defect: `-race` reports a write in `Encode` against a read in kafka-go's `RecordSet.writeToVersion2` |
| `TestCrossDriverNullAndEmptyBodiesSurvive` | the nil-versus-empty body, over all four crossings between the two Kafka drivers. This one FOUND the read-surface defect: a `kafka.Reader` collapses them and `Client.Fetch` does not |
| `TestCrossDriver*`, `FuzzCrossDriver*` | the two Kafka drivers drifting apart on the reserved headers, the topic grammar, the partition formula or the portable error codes |

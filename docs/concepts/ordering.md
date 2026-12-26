# Ordering

Specification. **No global ordering is implied by anything.** Order is a
capability with a scope, and the scope is part of the claim.

## The four conditions

Order holds for a set of messages only when all four of these are true. Three
of them are yours.

1. **the profile supports the requested scope.** `FeatureOrderedByKey`,
   `FeatureOrderedByPartition` and `FeatureOrderedGlobally` are separate
   features and a driver advertises each one separately;
   the matrix has a row for each.
2. **the messages share a non-empty `Key`** — or the scope you asked for is
   partition or global.
3. **the runner is configured to order.** `mq.WithOrderingByKey()` is the
   request. The routing it implies — every delivery of one key to one lane,
   one lane at a time — is the runner's default with or without the option, so
   raising the concurrency does not by itself reorder a key.
4. **exactly one active handler per lane.** The runner guarantees this; a
   handler that starts a goroutine of its own and returns breaks it, and the
   library cannot tell.

## What ordering does to a failure

This is the part that surprises people, because it is a semantic choice rather
than an implementation detail, and the three answers have very different
throughput.

Two options, and they are different questions. `mq.WithOrdering(o)` takes an
`mq.Ordering` and decides **what shares a lane** —
`mq.OrderingByKey` (the zero value), `mq.OrderingUnordered`,
`mq.OrderingByPartition`. `mq.WithOrderingByKey(mode...)` asks for order *and*
carries the `mq.OrderingMode` that decides what a failure does to the lane:

**`mq.OrderingStrict`** — the default once ordering is enabled. A failed
delivery blocks its lane until it is settled or terminally routed. The runner
holds the message **in the process**, waits out the backoff, and calls the
handler again. Nothing behind it on that lane moves.

Two consequences, one good and one expensive. The good one: because the message
never left the process, the attempt count is exact even on a broker that keeps
none. The expensive one: a worker is parked for the length of the backoff, and
at the default `mq.WithConcurrency(1)` that is *the whole runner* stopped for up
to the configured 30-second cap. If you ask for order, raise the concurrency.

The lane is never held past the lease of a message on it, except by a consumer
that may not extend its leases, and for a message that the broker would drop (both
below). Where the driver can extend a lease (the
matrix's `ExtendLease` row), `Run` extends the lease of every delivery it has
fetched, the one it is retrying and the ones waiting behind it, a quarter of the
lease before it runs out. A backoff can then be longer than an SQS visibility
timeout and each message is still handled once. You do not need
`mq.WithLeaseExtension` for this; if you give it, its lead replaces the quarter.
`RunBatch` holds no lane, and looks after its leases as [a run without an
order](acks-and-leases.md#the-wait-for-a-worker-counts-too) does.

Where the driver cannot extend a lease, RabbitMQ's consumer timeout say, the
lane waits for at most half of what is left of it. Where the broker refuses an
extension (the [Pub/Sub
driver](../drivers/gcppubsub.md#why-extend-sends-nothing) refuses them all), or
does not answer it in half the time that is left, the lane waits until an eighth
of that lease remains. Then the runner gives the message at the head back to the
broker for an immediate redelivery, and with it, at once and in their order, the
later messages of its key. Messages of other keys on the lane stay and are
handled. From there the order is the broker's to keep: RabbitMQ puts a message
that comes back in its old place in the queue, as long as the consumer stays
open. A later message of the key that the broker had already sent goes back too
when it arrives, rather than being handled first. If the broker refuses to take a
message back, or does not answer, the runner waits until that lease is over before it
gives back the next. A broker that keeps the message longer than its lease can then
send a later one first.

**A message that waits holds up its lane first, and in the end the run.** The
other lanes go on. But the messages that arrive behind it stay with the runner:
those of its key, those of the other keys on its lane, and those without a key
that the runner has put there. Once they fill `mq.WithMaxInFlight`, which is the
consumer's `Prefetch` by default, the runner fetches nothing more until the wait
is over.

**Give your messages an ID if two of a key can have the same body.** The runner
knows a message that comes back by its ID and body. Two that are alike in both,
such as the state `on` of one device sent twice, it can only tell apart by the
broker's delivery count. Some brokers keep none (RabbitMQ's classic queues over
AMQP 0-9-1, STOMP, Pulsar's Exclusive and Failover subscriptions, Pub/Sub
without a dead-letter policy), and after a lost connection the count can mislead.
The device could then end in the wrong state.
`Message.ID` is empty unless you set it, or have the publisher do so with
`PublisherConfig.AutoID`.

**A message that goes back uses an attempt**, on a broker that counts
deliveries, whether or not a handler saw it. At the default
`mq.WithMaxAttempts(5)`, a message that has gone back four times behind an
earlier one is on its last attempt when your handler first sees it, and its
first failure exhausts it. So keep backoffs and cooldowns well below half of a
lease that cannot be extended, or raise the bound.

**A message that the broker would drop does not go back while the run goes on.**
JetStream delivers a message `MaxDeliver` times and no more. At the last delivery the
runner keeps it for your handler, past its lease if need be and, after an outage, ahead
of an earlier message of its key that has gone back. A run that stops at a failure, as
under `mq.OrderingStopOnFailure` or for an `mq.Halt`, gives back all that it holds. The
broker then drops those at their last delivery, whether or not a handler has seen them.
Each such stop uses a delivery of every message the run holds, so a consumer that you
restart into the same failure loses the messages behind it after `MaxDeliver` stops.

**The order needs a consumer that may extend its leases.** On SQS that takes the
`sqs:ChangeMessageVisibility` permission. Without it, the broker hands a message
out again as soon as that has waited for a lease, behind slow handlers or
through a backoff. The runner keeps its own copy and handles it all the same, as
it did up to v1.1.6: the order of that key is lost, some messages are handled
more than once, and their settlements fail with `mq.ErrLeaseLost`. The same
happens to a run that loses the permission for a while. Giving the messages
back would keep the order, but each return uses an attempt, and a redrive policy
would move messages to the dead-letter queue that no handler has seen. A message
that waits holds up the other keys sooner in such a run: once
`mq.WithMaxInFlight` ÷ `mq.WithConcurrency` messages are behind it on its lane,
the runner fetches nothing more. You can tell by
`ConsumerStats.LeaseExtensionFailures`, or
`iqmq_lease_extensions_total{outcome="failure"}`, going up while no extension
succeeds. `Hooks.OnSettle` gets each refusal, of the kind `SettleExtend`, with
the broker's error. `client.Health()` does not show it. You do not need to
restart the consumer once it has the permission: the runner finds out by itself,
with the next message it fetches that has to wait.

Three things this does not cover:

* **A handler that does not return.** It keeps its message, and the lane, for
  as long as the driver extends the lease, which on Redis and JetStream is
  without limit. `mq.WithHandlerTimeout` ends the handler's context, so it
  bounds a handler that returns when its context ends and does nothing about one
  that ignores it. Once `Run` has been stopped and its drain timeout has passed,
  no lease is extended any longer, and the messages go to another consumer.
* **What the run has not fetched.** With `mq.WithMaxInFlight` below the
  consumer's `Prefetch`, which it equals by default, the rest waits in the
  driver. The runner can neither extend the leases of those messages nor give
  them back, and they come again, out of their order, once their leases have run
  out. The SQS driver always holds a few messages ahead of the run, and [keeps
  those itself](../drivers/sqs.md#what-the-extensions-cost).
* **A lost connection.** On most brokers it takes the leases with it, and the
  messages that were on their way come again.

**What the extensions cost.** On Pulsar and the memory engine a lease is kept in
the process. Elsewhere each extension is a call to the broker, for one message.
A run that holds its default 128 messages through a long wait asks for each of
them every 22.5 seconds at a 30 second lease: 5.7 calls a second on SQS, Redis
or JetStream, and half that on NSQ, whose lease is a minute. Messages that were
fetched together fall due together, so the calls come in bursts, with at most 16
of them at the broker at a time. A run whose messages are settled within three
quarters of their lease asks for none. [SQS bills
each](../drivers/sqs.md#what-the-extensions-cost).

Up to v1.1.6 the wait did not read the leases. A backoff longer than the
lease, or a few shorter ones in a row, outlived it. The broker handed the
messages to another consumer, which could handle a later message of a key
first, and the runner handled its own copies again and failed to settle them
(`mq.ErrLeaseLost`).

**`mq.OrderingRelaxed`** — what a runner that was never asked for order keeps. The
failed message goes back to the broker with the delay, and the deliveries
behind it carry on. Order is lost for that key from that moment.

**`mq.OrderingStopOnFailure`** — stop the consumer and let the broker's own
redelivery decide what happens next. The right answer when your ordering
requirement is stronger than your availability requirement.

A delivery that a middleware turned away before the handler ran
(`mq.Postpone`, which a rate limit, an open circuit breaker and a duplicate
still in flight return) is not a failure. Under `mq.OrderingStrict` and
`mq.OrderingStopOnFailure` the runner holds it on its lane, inside the leases
on that lane as above, and offers it to the chain again without counting an
attempt. Under `mq.OrderingRelaxed` it does the same while the lease allows, so
the deliveries behind it on that lane wait for it, and gives a longer wait
back to the broker with the delay
([A refusal is not an attempt](../reliability/poison-messages.md#a-refusal-is-not-an-attempt)
has the rule). Either way the retry starts from the message as the broker
delivered it, not from what the chain made of it.

## The attempt bound can be unreachable

`mq.WithMaxAttempts(5)` is a bound on a count, and the count has to come from
somewhere.

`Delivery.Attempt` is **the broker's** delivery count, and it is `0` on a
broker that does not keep one. Where a broker says every time that the delivery
is the first, it stays `1`, with the same effect: Pulsar does that on Exclusive
and Failover subscriptions, and RabbitMQ 4.0 to 4.2 on classic queues over
AMQP 1.0. A message the runner gave back under relaxed
ordering carries nothing else — so on such a broker the runner can never
conclude that the attempts are exhausted, the failure policy is never reached,
and the message is retried for as long as it keeps failing.

Two things make the bound real: strict ordering, which counts in the process
while the message stays there; or a broker with a native count. The matrix
says which drivers have one, and the driver pages state it under
*Attempt counting*. It is recorded as a known limitation rather than a
surprise — the runner cannot invent a count that no layer kept.

## What else reorders

Concurrency, retries, rebalances, dead-lettering and delayed delivery all can,
and each driver page says how. Three worth naming:

* **a rebalance** moves a partition to another process, which starts from the
  last committed position. Kafka's offset tracker commits only the highest
  *contiguous* completed offset, so a gap blocks the commit rather than
  skipping it — see [rebalance](../reliability/rebalance.md).
* **dead-lettering** removes a message from the middle of a key's sequence.
  Every message behind it then proceeds, in order, without it.
* **a delayed nack** moves a message to the future. Under strict ordering it
  takes its lane with it; under relaxed it does not, and the key is reordered.

## Batches

`RunBatch` groups deliveries before it calls you, and the grouping respects the
ordering mode: under `mq.OrderingByKey` a batch holds the deliveries of one key
hash, and under an unordered mode a whole fetch is one batch. So a batch
handler under ordering sees fewer, smaller batches — the grouping is a
correctness constraint, not a tuning knob. With one worker, on a driver that can
extend a lease, a batch also has what arrives while your handler is busy with the
one before it, up to the size of the largest fetch so far.

The run settles the messages of a batch together when your handler returns, so
their leases have to last for all of it. On a driver that can extend a lease, a
batch that takes longer and loses messages makes the next ones smaller: your
handler gets as many at a time as it gets through in three quarters of a lease. Of
messages without a key, each of several workers gets no more than an even part of
`mq.WithMaxInFlight`. They grow again as they take less time. About one full batch in 40
is larger in any case, to find out whether your handler takes any longer for more
messages, and comes again if it takes too long. With `mq.WithLeaseExtension` the run
keeps the leases for as long as your handler takes, and the batches stay as large as
they come.

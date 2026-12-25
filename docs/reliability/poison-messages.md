# Poison messages

A poison message is one that will never succeed. The library's whole job here
is to stop it from also preventing the messages behind it from succeeding —
without destroying it, because a destroyed poison message is a bug report
nobody can answer.

## What happens by default

Five attempts with bounded exponential jittered backoff. Then, if a
dead-letter destination is configured, the message is dead-lettered; otherwise
the runner **halts** with a `*mq.PoisonError` carrying
`mq.CodePoisonMessage`, having first requeued the message.

The halt is the part worth defending. The three
alternatives are: skip it (silent data loss — forbidden as a default), retry it
for ever (the queue never drains and nobody is told), or auto-create a
dead-letter topic (a production topology change nobody asked for). Halting is
loud, loses nothing, and puts the decision where it belongs.

## Configuring it

```go
err := consumer.Run(ctx, handler,
    mq.WithMaxAttempts(5),
    mq.WithRetryBackoff(mq.ExponentialBackoff{
        Base:   200 * time.Millisecond,
        Max:    30 * time.Second,
        Jitter: mq.FullJitter,
    }),
    mq.WithDeadLetter("orders.dlq"),
    mq.WithFailurePolicy(mq.FailureDeadLetter))
```

| Policy | On exhaustion |
|---|---|
| `mq.FailureDeadLetter` | publish to the destination, confirm, then ack. The default **when a destination exists**. |
| `mq.FailureHalt` | `*mq.PoisonError`, requeue, stop. The default when none does. |
| `mq.FailureSkip` | ack a message nobody handled. Destructive; never a default; logged and counted. |
| `mq.FailureInfiniteRequeue` | give it back with the backoff, for ever |

There is no `FailureCustom` policy. The API exposes typed failure-policy
choices through `RunOption` rather than a custom policy closure.

## Short-circuiting the attempts

A handler that already knows the message is poison should not wait for five
attempts:

```go
if errors.Is(err, ErrSchemaUnknown) {
    return mq.DeadLetter(err)   // now, without exhausting the attempts
}
```

`mq.DeadLetter(err)` dead-letters immediately. With **no** dead-letter
destination it halts — dropping instead is the one answer the specification forbids, so the
directive cannot be used to discard by accident.

`mq.Discard(err)` is the deliberate discard: ack without success, logged and
counted, never silent. It is the handler's decision and never the runner's,
and it is the honest way to say "this message is garbage and I accept the
loss".

`mq.Halt(err)` stops the runner. It stops the **fetch first** and requeues
after — in that order, so the runner cannot hand itself the same message on its
way out.

## A delay the driver cannot make

A retry under `mq.OrderingRelaxed`, an exhausted message under
`mq.FailureInfiniteRequeue`, a dead-letter copy the topic refused and a long
postponement all go back to the broker with a delay, `mq.NackDelay` with the
backoff. Not every driver can make one. Some have no delayed redelivery at
all (`mq.FeatureDelayedRedelivery` is not advertised), and some refuse a
delay they cannot hold with `mq.ErrUnsupported` and settle nothing, as the
RabbitMQ driver does for a delay its parked copy would not come back in.

For both, on a driver whose negative settlement is native
(`mq.FeatureNack`), the runner holds the delivery itself for the delay and
then requeues it for an immediate redelivery. It used to ask for the
immediate redelivery straight away, and a handler that kept failing ran as
fast as the broker could deliver the message: on a RabbitMQ quorum queue all
five attempts in about 13 ms, and on a classic queue, which counts no
attempts, for ever (24,092 handler calls in 10 seconds in one measurement).

Kafka (both clients) and Redis Streams keep the immediate requeue. Their
negative settlement is emulated, and does more than put the message back,
which a hold in the runner breaks. Kafka's `Stop` strategy stops the
partition behind the message and `RetryTopic` moves it on, and while the
runner held it the records behind it were consumed and its offset stayed
uncommitted, so a rebalance replayed them. The Redis `stop` arm holds back
the entries behind the message, and they were delivered during the hold.
These drivers take a delay themselves where they can (Kafka's
`BlockPartition` and `Custom`, the Redis `zsetmover` arm). ActiveMQ over
STOMP keeps the immediate requeue too: its negative settlement is emulated
as well, a subscription reset that gives back every unacknowledged delivery.
NATS core settles nothing, so there is nothing to hold.

- The held delivery keeps its in-flight slot, so it counts against
  `mq.WithMaxInFlight` and in `ConsumerStats.InFlight`, but not its worker,
  which goes on to the next delivery. One goroutine per run waits for the
  held deliveries, on one timer, and only once something has been held.
- The requeue at the end of the hold is counted in `ConsumerStats.Nacked`,
  like any requeue. A driver that refused the delay also counted one
  `ConsumerStats.SettleFailures` for the refusal; one that has no delayed
  redelivery is never asked, and counts none.
- A requeue at the end of a hold that the driver refuses, a broker briefly
  unavailable say, is offered again after the backoff, twice at most, as any
  refused settlement is, and given up as lost after that. The delivery waits
  for each retry in the hold, so the other held deliveries still go back on
  time, and a stop makes the retry at once. Up to v1.1.3 the hold's one
  goroutine sat out the retry's backoff, and every other held delivery waited
  behind it, past its own delay and past the half of its lease it was cut to.
- A hold is bounded by the broker's lease or consumer timeout, not by the
  driver's `Limits.MaxDelay`. The lease is the one the driver reports on the
  delivery (`DeliveryInfo.LeaseExpires`). When nothing extends that lease the
  hold is cut to half of what is left of it, so the delivery goes back while
  the broker still holds it for this consumer. Under `mq.WithLeaseExtension`,
  or in an ordered run on a driver that can extend a lease, the runner keeps
  the lease alive and the hold lasts its whole delay, until
  the driver refuses an extension, as NSQ does past its touch cap, SQS twelve
  hours after the receive and Pub/Sub past `MaxExtension`: the hold ends then
  and the delivery is requeued. A delay longer than the lease therefore comes
  back sooner than it asked. The RabbitMQ drivers report their consumer
  timeout as the lease from v1.1.3.
- A timeout the driver does not report cannot be seen, so a longer hold
  outlives it. The broker then takes the delivery back and redelivers it, and
  the runner handles the redelivery as it would any other. When the hold
  ends, its requeue is answered `mq.ErrLeaseLost`, which is counted once in
  `ConsumerStats.SettleFailures` and not in `Nacked`, and is not retried.
  Nothing is lost, but the broker may treat the timeout as more than a lost
  lease: keep a backoff below such a timeout.
- When the run stops, by its context, a halt, a `Shutdown` of the consumer or
  of the client, the held deliveries are requeued at once, before `Run`
  returns, before the drain a `Shutdown` waits for has finished and before
  the backend closes. The stop does not wait for their delays. A prompt
  `Close` has already ended the consumer's settlements by then, as it ends a
  handler's, so the requeue fails and the source's close gives the deliveries
  back.

A handler that settles its own deliveries (`mq.SettlementManual`) and asks
for `mq.NackDelay` gets the driver's `ErrUnsupported` back. The runner holds
only what it requeues itself.

## A refusal is not an attempt

A middleware that turns a delivery away before the handler runs has not
tried the message, so it must not spend one of its attempts.
`mq.Postpone(err, d)` says so: the runner offers the message again after `d`
(or after the configured backoff when `d` is zero) and never exhausts it,
dead-letters it or skips it for that. `middleware.RateLimit`,
`middleware.CircuitBreaker`, `middleware.Dedup` (for a duplicate whose first
copy is still in the handler) and `x/idempotency` (for a key another worker
holds an open claim on) all postpone. When they used `mq.RetryAfter` or a plain
error, a backlog behind a rate limit used up `WithMaxAttempts` on messages
nobody had handled, and the runner halted with a `*mq.PoisonError`.

A postponement only means something when no handler ran. When
`middleware.Retry` sits in front of a rate limit or a breaker and a later
attempt is turned away, an earlier attempt has already run the handler and
failed, so `Retry` returns that failure, not the postponement. The runner
counts it, and a breaker outside the `Retry` sees it. Passed on, the
postponement kept a message that failed every time from ever being exhausted. `Dedup` with `KeepOnFailure` forgets the key
of a postponed delivery for the same reason, so the next offer is handled
rather than acked as a duplicate.

For the same reason a postponement is not a failure to the middleware that
reports on the handler. `middleware.Metrics` records nothing for a postponed
delivery and `middleware.Logging` does not log it, as the `x/idempotency` and
`x/inbox` counters count nothing for it; the offer that reaches the handler
is recorded, and logged if it fails. Both used to report each refusal as a
failed handler call, so a backlog behind a rate limit set off failure-rate
alerts and wrote an Error line per refusal on a consumer whose handler never
failed.

The runner holds a postponed delivery on its worker and calls the chain again
after the wait, because most brokers count every redelivery: a message given
back to the broker five times behind a rate limit would meet
`WithMaxAttempts(5)` on its first real failure. While it is held the broker
never hears of it, and the count stays exact.

Under the default `mq.OrderingRelaxed` it is held while the lease allows: when
you run with `mq.WithLeaseExtension` and the runner is still extending the
lease, when the driver reports no lease, or when the wait takes at most half
of what is left of it. An extension the driver refuses ends the runner's
extensions of that lease, and the wait is then measured against the lease the
driver granted at delivery, from the moment the refusal arrives: before the
wait begins or during it. A held delivery keeps its in-flight slot and its
worker, so the deliveries queued behind it on its lane wait too, as they would
behind a slow handler.

On a driver that can extend a lease, the runner keeps the leases of what waits for a
worker, so a message normally reaches the chain with a quarter of its lease or more.
Up to v1.1.6 it often had less, and the wait went to the broker. More waits are held
now, and that makes a run with few workers slower when the chain turns single
messages away for seconds, as a limit for each customer does. 1,000 messages of
100 ms, one in 25 of them turned away for 10 seconds, took one worker 138 seconds
and take it 378 now. With four workers it is 132 seconds, up from 102. A limit that
all messages share loses nothing, because the ones behind the held one would be
turned away as well.

Where that is too slow, raise the concurrency, or return `mq.RetryAfter` in place of
`mq.Postpone`: the message goes back to the broker for the delay, and that uses an
attempt. A wait of more than half a lease goes back in any case, as described below.

Under `mq.OrderingStrict` and `mq.OrderingStopOnFailure` it is held so that
nothing overtakes it, and the runner extends the leases of the deliveries on
its lane while it waits. Where the driver cannot extend a lease, the wait is cut
to half of what is left of it, and the delivery goes back to the broker with the
later ones of its key
([Ordering](../concepts/ordering.md#what-ordering-does-to-a-failure)). Up to
v1.1.6 such a run held the lane for the whole wait, and a breaker's cooldown
longer than the lease handed everything on the lane to another consumer.

In a relaxed run a longer wait, and every postponement from `RunBatch`, goes
back to the broker with the delay, and the deliveries behind it on its lane
may overtake it. On a driver that cannot make the delay, the runner holds the
delivery for it when the driver's negative settlement is native, and requeues
it at once when it is emulated, as described under "A delay the driver cannot
make" above. A broker that counts deliveries counts that one, so
`Delivery.Attempt`, and the bound a later failure meets, includes it. If it was the
last that the broker makes, as with JetStream's `MaxDeliver`, the message is dropped
there and no handler gets it. `mq.WithLeaseExtension` keeps the long waits of a circuit
breaker's cooldown out of the bound as well.

`middleware.Retry` holds a delivery across its own waits by the rule a relaxed
run holds a postponed delivery to, whatever the run options. Under
`mq.WithLeaseExtension`, or in an ordered run on a driver that can extend a
lease, it sleeps every wait, because the runner keeps the lease alive
(`Delivery.LeaseKept` tells a handler so, until the driver
refuses an extension and the runner stops extending it). `Retry` asks again
before and after every wait, so a refusal during an attempt or a wait puts
the waits after it back on the lease the driver granted, and a wait that ends
after that lease is not followed by another attempt. A wait the refusal
landed in was slept in full, so when it ends inside the lease the next
attempt starts with whatever is left. It used to ask once, and after a
refusal it slept past the lease. Otherwise it reads the
lease from the delivery and sleeps a wait only when it takes at most half of
what is left. A longer wait, or any wait after an attempt that overran the
lease, returns the last failure to the runner, which gives the message back to
the broker. It used to rely on the handler's context, which only
`mq.WithLeaseDeadline` ends with the lease, so under the default options a
wait ran past the lease and a second handler received the message while the
first still held it.

`Retry` reads the lease on its `Clock`, so give it the clock your client runs
on. When that clock reads a time outside the lease as the delivery reaches
`Retry`, as the wall clock does against a memory broker on its test clock,
`Retry` cannot tell a lease that is over from a clock the lease was not
granted on, and only the handler's context bounds its waits. The same goes
for a delivery whose lease ran out before it reached `Retry`, and for one that
reached it after the lease the driver granted, which the runner had extended.

`mq.SettlementManual` honours a postponement too. Your handler owns what it
is given, and a postponed delivery was never given to it, so the runner holds
it or gives it back by the same rules. It used to leave it in flight until its
lease ran out, or for ever on a driver with no lease. A delivery a middleware
given to `mq.WithMiddleware` failed before your handler was given it is not
your handler's either, so an unsettled one takes the retry and failure
policies: a payload `x/claimcheck` found gone is dead-lettered on its first
attempt, or halts the run, in both modes. So is a body that did not decode for
a handler of package `typed`, except on NATS Core. That settles nothing, and such
a message is lost there under `mq.SettlementManual`. A chain you compose into the
handler yourself is the handler to the runner, and its other failures stay yours.
A handler that panics
under `mq.SettlementManual` has left nobody to settle its delivery, so an
unsettled one takes the failure policy, as it does under `mq.SettlementAuto`.

## The bound that may never be reached

`mq.WithMaxAttempts(5)` bounds `Delivery.Attempt`, which is **the broker's**
count and is `0` on a broker that keeps none. Under the default
`mq.OrderingRelaxed` a message the runner gave back carries nothing else, so
on such a broker the exhaustion branch is never reached and the message is
retried for as long as it fails.

If your broker does not count attempts and you need the bound, use
`mq.OrderingStrict`: the runner holds a failed message in the process and
counts the handler's attempts itself. That count is exact only while the
message stays in the process, because it lives there and nowhere else. The
runner gives a strictly ordered message back to the broker, and loses its
count, when:

- the run stops while it holds the message: a shutdown, a drain, a halt on
  another lane, or a close that cut the handlers short;
- a backoff or a postponement would take more than half of what is left of its
  lease and the driver cannot extend one, RabbitMQ's consumer timeout say;
- the broker refuses to extend the lease of a message on the lane, the held one
  or one behind it, or does not answer in time.

The later messages of its key go back with it, and each uses one of the attempts
the broker counts although no handler saw it.

The redelivery starts the count again from the broker's. On a broker that
counts attempts, each redelivery can take the handler up to
`WithMaxAttempts` less the broker's count again, so the handler can run many
more times than the bound in all. On a broker that counts nothing, each
give-back resets the count to zero, and a message given back often enough is
never exhausted at all. A middleware that postpones the message each time it
fails, such as a circuit breaker its failures opened, does exactly that when
its waits are long against such a lease. Where you need the bound to hold,
keep the backoff and the cooldown well below the lease, or use a driver that
can extend one: only a stop or a refused extension gives the message back there.

The matrix says which drivers count; the driver pages state it under
*Attempt counting*.

## Consuming the dead-letter topic

It is a topic. Consume it like any other — and read the five provenance
headers, which are the reason the dead-letter topic is useful rather than a
graveyard:

`iqmq-origin-topic`, `iqmq-origin-subscription`, `iqmq-attempts`,
`iqmq-failure`, `iqmq-first-delivered-at`. The names are exported as
`mq.HeaderOriginTopic` and friends, deliberately: a name you have to copy out
of a specification is a name that goes wrong.

`iqmq-failure` is the handler's error text, made fit for every driver's
headers. Control characters become spaces and leading and trailing spaces are
trimmed, invalid UTF-8 becomes U+FFFD, and a text longer than 1,024 bytes is
cut at a character boundary and ends in `...`, the marker counted inside the
1,024. The route publishes in `MetadataNativeStrict`, and Pub/Sub refuses an
attribute value that is longer or not UTF-8, so up to v1.1.2 a handler with
such an error had its copy refused there and the message came back for ever.
Keep the identifying part of an error near its start. A text with nothing
printable in it leaves the header out.

`iqmq-first-delivered-at` is present only when the dead-lettered delivery
*was* the first one. A missing header means "not known", because a redelivery
may reach a different process and nothing in the SPI carries a first-delivery
time back.

The five replace any the message already carried, and a driver's own
provenance from the hop before as well: the copy leaves out the
`iqmq-origin-partition` and `iqmq-origin-offset` the Kafka drivers stamp on a
record they move to a retry or dead-letter topic, the `iqmq-dead-letter-*`
headers the JetStream and ActiveMQ STOMP drivers' own dead-letter routes
write, and the `iqmq-dlq-origin` and `iqmq-dlq-reason` of the SQS and SNS-SQS
drivers' route. They describe that earlier hop, and the copy's
`iqmq-origin-topic` names the topic it was consumed from this time. Kafka and
JetStream refuse those keys from a caller, and on SQS they can take the copy
past the ten message attributes the service holds, so up to v1.1.3 a `Run`
with `mq.WithDeadLetter` over a Kafka retry topic, a JetStream dead-letter
subject or an SQS dead-letter queue could have every copy refused, and the
message was requeued instead. Every other header stays, the reserved names a
driver maps to native fields among them (the AMQP 1.0 driver's `iqmq-amqp-*`).

One refusal takes more off the copy. The drivers for Kafka, NATS, JetStream,
Pulsar and AMQP 1.0 hand your handler any `iqmq-` header a message carries, and
refuse to publish one that is neither one of the five nor a name of their own.
A newer iqmq, another driver or a raw client can have written it: the JetStream
driver sends `Properties.ReplyTo` as `iqmq-reply-to`, which a NATS Core
consumer reads as an ordinary header. When the driver refuses the copy for an
invalid argument, the runner publishes it once more without any `iqmq-` header
but the five, so the names the driver maps to native fields go as well. The copy
carries no sign that headers were left out, so whoever reads the dead-letter
topic cannot tell, and no counter reports them. `Hooks.OnPublishDone` sees the
refusal and then the second publication, and a handler that needs such a header
reads it from the delivery. Up to v1.1.6 every copy of such a message was
refused: it went back to the broker and through its handler again after every
backoff, on Kafka it blocked its partition, and on NATS Core, which redelivers
nothing, it was lost.

A driver with a small header limit can leave some of the five out. When the copy
would carry more headers than the driver's `Limits.MaxHeaderCount`, the route
gives up `iqmq-first-delivered-at`, then `iqmq-failure`, `iqmq-attempts`,
`iqmq-origin-subscription` and last `iqmq-origin-topic`, until it fits. The
message's own headers are never dropped for them. The SQS and SNS-SQS drivers
advertise nine, so up to v1.1.3 the copy of a message with six or more headers
of its own was refused there before any I/O, and the message was requeued on
every delivery; one with five was dead-lettered only on a redelivery.

On `mq.WithNativeDeadLetter()` — the broker's own dead-letter route — there are
**no provenance headers at all**, because nothing on that path writes a
message. That is the trade: the native route has no publish-then-ack window and
no duplicate risk, and it also tells you nothing about why.

The copy is the message **as the broker delivered it**, plus those headers, and
not what the middleware chain made of it. A message that `x/encrypt` decrypted
for the handler is dead-lettered sealed, one that `x/compress` or
`middleware.Compress` decompressed is dead-lettered compressed, and a
claim-checked one is dead-lettered as its reference. A strictly ordered retry
starts from the same received message, so a decoder in the chain decodes it
again rather than being handed its own output, and each attempt of
`middleware.Retry` starts from the message it was given. A middleware gets this for
free as long as it **replaces** what it rewrites (`d.Body = plain`) rather than
writing into the received storage, which is borrowed and read-only.

When the dead-letter publication fails, the original is not acked: it goes
back to the broker with the retry backoff and the failure is counted in
`ConsumerStats.DeadLetterFailures`. A destination that keeps refusing the
copy therefore costs one handler call per backoff interval rather than a
tight loop, on a driver that can delay a redelivery; one that cannot hands
the message straight back.

A copy that reached some of the dead-letter topic's subscriptions and not
the others (`mq.ErrPartial`, which the memory broker answers under
`FanoutIndependent`) has not failed. It is counted in
`ConsumerStats.DeadLetterPublished` and the original is acked: requeueing it
would publish the copy again to every subscription that already has it.

## Where this is limited today

`mq.WithDeadLetter` works on all twelve drivers. It did not until six of them refused **any** header under `mq.ReservedHeaderPrefix` on
publish, which is the rule about a *caller's* headers applied to the core's
own five, so the publication failed before any I/O, the runner requeued the
message and counted a `DeadLetterFailures`, and the message was redelivered for
ever. `drivers/gcppubsub` refused the five the same way until v1.1.3, and
dropped them from what it read back.

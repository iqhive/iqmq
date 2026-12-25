# Acks and leases

What happens between "your handler received this" and "the broker will not send
it again".

![The settlement sequence, and what a failed delivery becomes](../assets/settlement-sequence.svg)

That diagram is the runner's actual control flow — `run.go`'s `settle`, `fail`,
`retry`, `exhaust` and `deadLetter` — rather than the obvious version, and four
of its details are worth reading twice.

## A lease is a deadline, not a lock

When a broker hands you a message it usually hands you a deadline with it:
visibility timeout (SQS), ack deadline (Pub/Sub, JetStream), in-flight timeout
(NSQ). Past that instant the broker considers the delivery abandoned and gives
the message to somebody else — while your handler is still running.

`Info().LeaseExpires` is when that happens, where the driver knows.
`Delivery.Extend(by)` pushes it out. `mq.WithLeaseExtension(d)` asks the runner
to do it for you while a handler is slow, and `mq.WithLeaseDeadline()` narrows
the handler's own context to the lease so that a handler cannot keep working
past the point at which its work no longer counts.

### The wait for a worker counts too

The deadline starts at the fetch and not at your handler. A run fetches up to
`Prefetch` messages at once, 128 by default, and each of them waits for the ones
ahead of it. With one worker, handlers of one second and a 30-second lease, the
last of 128 would be handled more than a minute and a half after the broker had
given it to somebody else.

So where the driver can extend a lease (the matrix's `ExtendLease` row), `Run`
and `RunBatch` keep the leases of what waits. While something waits they look
through it eight times a lease, and extend what has less than three eighths of
its lease left. If the broker fails to extend a lease, the next looks ask again for
as long as it lasts. A run that gets through what it holds in half a lease or so
sends the broker nothing.

The runner stops there. Once your handler starts, it has what is left of the
lease, which is normally a quarter of a lease more than your handlers took lately,
or all of it. A handler that needs longer than a lease needs
`mq.WithLeaseExtension`. `RunBatch` also [makes the next batches
smaller](ordering.md#batches) when one takes longer than its leases.

A handler that hangs therefore loses its message after one lease. The messages
stuck behind it are kept until they have waited one lease longer than any other
message had to lately, and then they go to your other consumers as well. One that
the broker would drop instead, as JetStream does after `MaxDeliver` deliveries, your
handler gets late: its `LeaseExpires` is in the past, and acknowledging it fails with
`mq.ErrLeaseLost`. If you run several consumers with slow handlers, a small
`Prefetch` still pays: a message waits in the run that fetched it, even when a worker
elsewhere has nothing to do.

Not every driver can do this. RabbitMQ has no way to extend its consumer timeout,
over either protocol, and Pub/Sub's client library extends what it holds on its
own, up to `Config.MaxExtension` and no further. A consumer that its broker does
not allow to extend, one without `sqs:ChangeMessageVisibility` say, is in the same
position. Keep `Prefetch` small enough there:
[capacity](../operations/capacity.md#sizing-in-the-order-the-questions-actually-arrive)
has the sum. You do not need to restart such a consumer once it has the permission:
the runner finds out by itself.

The runner looks after what it has fetched. With `mq.WithMaxInFlight` below the
consumer's `Prefetch` the rest waits in the driver, and only the SQS driver and
Pub/Sub's client library keep the leases there. Lower the `Prefetch` instead.

Up to v1.1.6 no run read the leases of what waits. One whose messages waited
longer than a lease handled copies that the broker had handed out again, failed to
settle them (`mq.ErrLeaseLost`), received them once more behind the others, and
never caught up.

### Extending while a handler works

`WithLeaseExtension` takes a *lead* — how long before the deadline to ask —
and there is one scheduler and one timer for the whole runner, never a timer
per delivery. What it asks the broker for is the lease's own length, and the
lead decides when: an extension is requested a lead before the deadline it is
renewing.

The lead also has to cover the extensions that come due together. A fetch's
deliveries usually share one lease, so they come due at the same moment, and
the runner extends them side by side, up to 16 at a time: with n due
together, the last is asked for about n/16 round trips after it was due. A
batch of 128 needs a lead of at least eight round trips to the broker, and
up to 16 extension calls are with the broker at once. Up to v1.1.1 the runner
extended them one at a time, so a batch of 128 needed 128 round trips of lead,
and a shorter one let leases run out under handlers still holding them.

Each extension call has half of what is left of its lease to be answered in,
which is half the lead for one that was asked for on time. After that it counts
as refused. Up to v1.1.6 such a call had no deadline of its own, and one that the
broker did not answer held up the extension of every lease that came due after
it.

With the option the runner keeps every lease until it is done with the message,
the ones that wait included, and no limit applies to those. A handler that hangs
keeps its message then, and what is stuck behind it, until you stop the run and
its drain timeout has passed.

`Run` under `mq.OrderingStrict` or `mq.OrderingStopOnFailure` does the same
without being asked, with a lead of a quarter of the lease. `WithLeaseExtension`
changes only the lead there. [Ordering](ordering.md#what-ordering-does-to-a-failure)
says what happens where a lease cannot be extended.

`WithLeaseDeadline` applies to every run without the option: each handler call
ends with the lease as it stands when the call begins.

A lead longer than the lease cannot be honoured, and the runner extends more
often instead of asking for more time. Nothing can buy 30 seconds of notice
out of a 10-second visibility timeout, and asking the broker for 30 seconds
would be refused outright on the three drivers that cap an extension
(`drivers/sqs`, `drivers/gcppubsub`, `drivers/nsq`) — so the runner keeps the
delivery alive on shorter notice rather than losing it altogether. The floor
is half the lease: the deadline is never less than half a lease away, and the
lead is honoured exactly whenever it is under that.

In a run without an order and without `WithLeaseExtension`,
`d.Info().LeaseExpires` is when the lease ends that your handler started with. In
any other run it stays what the driver granted on receipt, however often the runner
has extended the lease since. `d.LeaseKept()` reports that the runner is still
extending the lease of the delivery your handler holds, so code that measures a
wait against `LeaseExpires` knows the measurement no longer applies.
`middleware.Retry` asks it before and after every wait.

With the option, and in an ordered run, a refused extension is not retried. If the
lease is gone, the broker has the message, and the settlement that follows says so.
If the driver refused, asking again on the same interval would turn one broken
delivery into a busy loop. Your handler is not cancelled either. A lost lease shows
at its own settlement, and the `OnSettle` hook fires for the failed extension with
kind `SettleExtend` if you want to know sooner. The hook is called from up to 16
goroutines at once, so it has to be safe for that. `d.LeaseKept()` turns false at
the refusal, so `middleware.Retry` and any code that asks it
measure their waits against `LeaseExpires` again. It turns false as well once
the runner lets the delivery go, for a delivery your handler keeps under
`mq.SettlementManual`.

Two honest limits. A driver with no `DeadlineExtender` cannot extend at all,
and `Extend` returns `ErrUnsupported` — the matrix's `ExtendLease` row says
which. And extension is a race you can lose: the broker may have already
redelivered, in which case the settlement that follows returns `ErrLeaseLost`
rather than quietly settling somebody else's delivery.

## The generation token is why a stale handle is safe

Every delivery carries a generation. A `*Delivery` you captured in a closure
and settle after the message has been redelivered settles *nothing* and returns
`ErrLeaseLost` — it cannot reach the new delivery, even though the runner has
pooled and reused the struct underneath. This is the invariant that makes
buffer reuse safe to have at all.

## The dead-letter order is the whole point

Publish to the dead-letter destination, **confirm it**, and only then ack the
original. A publication that is refused or ambiguous leaves the original
unacked and requeues it with the retry backoff, and increments a counter of
its own.

A runner that acked first would destroy the message in exactly the case the
dead-letter topic exists for. A runner that acked after a publication it could
not *confirm* would do the same, less often and less reproducibly.

What is published is the message as the broker delivered it, plus the headers
below. A middleware that decrypted, decompressed or checked out the body for
your handler does not change the copy: it stays sealed, compressed or a
reference, as it was on the original topic.

The five provenance headers a dead-lettered message carries:

| Header | Content |
|---|---|
| `iqmq-origin-topic` | the topic it was consumed from |
| `iqmq-origin-subscription` | the subscription that consumed it |
| `iqmq-attempts` | the failed attempt, in decimal, as the runner counted it: the broker's count (1 where the broker keeps none) plus the retries the runner held in process, so it is always present unless the driver's header limit leaves no room for it (see [Consuming the dead-letter topic](../reliability/poison-messages.md#consuming-the-dead-letter-topic)) |
| `iqmq-failure` | the error the handler reported, rendered by its own `Error`, made valid UTF-8 and cut to at most 1,024 bytes (see [Consuming the dead-letter topic](../reliability/poison-messages.md#consuming-the-dead-letter-topic)) |
| `iqmq-first-delivered-at` | when it was **first** delivered — written only when this delivery *is* the first |

The last row is a deliberate absence. A redelivery may reach a different
process entirely and nothing in the SPI carries a first-delivery time back, so
a missing header says "not known" and a header holding this attempt's receive
time would say something false.

On a driver whose broker moves the message itself (`mq.WithNativeDeadLetter()`
over `d.Nack(mq.NackDeadLetter())`), there is no publication, no confirmation
window and **no provenance headers**, because nothing on that path writes a
message. What the destination receives is what the broker put there.

## Who settles

`mq.WithSettlement(mq.SettlementManual)` hands settlement to your handler
entirely: the runner dispatches and then settles nothing your handler was
given, whatever it returns. Your handler may keep the `*mq.Delivery` and
settle it after it returns, from another goroutine if you like. The pointer
is your handler's own, which costs one allocation per delivery in this mode,
and it stays valid until you settle it. The runner frees the delivery's
in-flight slot as your handler returns, so `mq.WithMaxInFlight` bounds the
deliveries in handlers, not the ones you keep. `d.HandlerSettles()` reports
that the delivery is your handler's to settle. A middleware that records a
delivery as handled decides as your handler returns and cannot see a later
settlement, so it reads that: `middleware.Dedup` forgets the key of a kept
delivery your handler returned nil for, and `x/idempotency` aborts its
claim, so a Nack after that, or a redelivery after its lease runs out
unsettled, reaches your handler again. A kept delivery is therefore not
de-duplicated. On a source with no settlement (NATS Core) no delivery is
kept: nobody can settle it and its message cannot come back, so
`d.HandlerSettles()` is false there and both middlewares de-duplicate as
they do under the default mode. `x/inbox` still records a kept delivery,
because its record shares a transaction with your handler's writes and that
transaction ends as the handler returns: a Nack after that is acked as a
duplicate. Settle a failure before returning, or keep `x/inbox` off a handler
that keeps its deliveries.

The runner still acts on what is not a settlement. A delivery a middleware
turned away before the handler ran (`mq.Postpone`) never reached your
handler, so the runner holds it or gives it back exactly as it does under
`SettlementAuto`. The same goes for a delivery a middleware given to
`mq.WithMiddleware` failed before your handler was given it, such as a body
`x/encrypt` could not open or a payload `x/claimcheck` found gone: unless the
middleware settled it, it takes the retry and failure policies as under
`SettlementAuto`, so it is retried, dead-lettered or halted on instead of
coming back each time its lease runs out. A body that did not decode for a
handler of package `typed` takes the policies too, because your function never
saw it. Only on NATS Core, which settles nothing, is such a message lost in this
mode. Any other failure your handler returned stays yours, whatever directive it
carries, and so does every other failure of a chain you composed into the handler
yourself (`mq.Chain(...)(h)`): to the runner that chain is the handler. A handler
that panics before it settles its delivery leaves nobody to settle it, so the
delivery takes the failure policy, as a panic does under `SettlementAuto`. `mq.Halt` and a failure under
`mq.OrderingStopOnFailure` (a panic included) stop the runner, whether or not
your handler settled the delivery first, and the delivery stays yours.

Under the default `mq.SettlementAuto` the handler may
still settle for itself, and is not overruled — the runner checks, and every
settlement it performs tolerates `ErrAlreadySettled`, because the handler may
settle on another goroutine and win the race with that check. Stopping the
run is not a settlement, so `mq.Halt`, or a failure under
`mq.OrderingStopOnFailure`, stops the runner after the handler settled its
delivery as well.

Middleware wrapped around your handler can see what the handler did.
`d.Settled()` is true after any successful settlement, and `d.Acked()` only
after an Ack. A handler that nacks or rejects its own delivery and returns nil
has asked for the message again, so a middleware that records the work as done
(an idempotency key, an inbox entry) checks `Acked`, not `Settled`. If you nack
or reject in your handler, return the error that call gives you. A Nack that
failed has settled nothing, and if you drop its error and return nil, the message
counts as done: the middleware keeps its record, and a redelivery is acked as a
duplicate. Under
`BufferReuse` both answer for your delivery for as long as the runner holds
it, which covers the handler, its middleware and the runner's own settlement.

## Where the specification is not met yet

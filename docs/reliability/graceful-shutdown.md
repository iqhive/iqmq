# Graceful shutdown

What happens between SIGTERM and the process exiting, and what the library
guarantees about it. The ordering is modelled in
`models/tla/Shutdown` and `internal/model/shutdown`, both checked in every
`make ci`.

## The two calls

```go
client.Shutdown(ctx)   // graceful, bounded by ctx: flush, drain, close
client.Close()         // prompt: stop now
```

`Shutdown` flushes publishers, drains consumers and then closes the backend.
It is idempotent, and closing a child handle afterwards is also idempotent —
which matters, because a `defer consumer.Close()` inside a function whose
caller already called `Shutdown` is the normal shape of Go code and must not be
an error.

`Close` is the prompt version, for when you would rather lose the in-flight
work than wait for it. It has no deadline. After a `Shutdown` that returned at
its deadline with the close unfinished, as its error then says, a `Close` waits
for the end of that close, however long the driver takes. When the process
cannot wait for that, exit, or call `Shutdown` again with a new deadline.

A `Close` after `Shutdown` returns what that shutdown came to, every time you
call it, so every caller gets the same answer. If `Shutdown` returned before
the close had finished, as its error then says, `Close` waits for the end of
it. `Shutdown` reports its bound
when the bound cut a wait short, such as a handler still running or a
settlement still with the broker. Given a context that has already ended, that
can also be one of the short waits every shutdown makes, such as a driver's
flush, a batching publisher's last batch or a runner's stop, so the error on
its own does not mean anything was lost.

The API provides a prompt `Close` **and** a
graceful `Shutdown`, rather than one method with a flag.

## The order, and why each step is where it is

1. **stop accepting.** New publications and new fetches are refused with
   `mq.ErrClosed`. Nothing new enters the system, so the set to drain is
   finite.
2. **flush publishers.** Asynchronous and batched publications that were
   admitted are sent and confirmed. A publication the publisher *accepted* is
   a publication it owes you, so this is not optional.
3. **drain consumers.** Handlers already in flight run to completion and
   settle. The wait is `mq.DefaultDrainTimeout` — 30 seconds — or
   `mq.WithDrainTimeout(d)`; past it their contexts are cancelled and
   `Shutdown` stops waiting, with an error whose code is
   `mq.CodeDeadlineExceeded`. The bound is each run's own, measured from
   when `Shutdown` began, and a client drains its consumers side by side, so
   one consumer's drain does not use up another's. A settlement already on
   its way to the broker finishes within the same bound, whether the runner
   made it or you did, on a delivery you took from `Receive` or one your
   handler kept under `mq.SettlementManual`. Past the bound it is cancelled,
   and `Shutdown` reports the bound as it does for a handler. `Close`
   cancels it at once, and so does a `Close` called while a `Shutdown` is
   waiting: it cancels the handlers and the settlements that `Shutdown`
   waits for, and returns without waiting for them. The exception is a
   `Shutdown` your handler began, which returned at once: a `Close` is how
   you wait for that one, so it waits (see below).
4. **requeue what was not settled.** Whatever the runner held and did not
   settle goes back to the broker, so it is redeliverable rather than sitting
   on a lease nobody will settle. `ConsumerStats.InFlight` returns to zero.
5. **close the backend.** The client library's connections go last, because
   steps 2 and 4 need them.

For a client, step 1 refuses `Client.Publish` and new handles at once, and
the handles it already opened stop in their own steps. Its consumers all stop
fetching together as step 3 begins. Its publishers keep accepting until the
consumers have drained, because a handler that is still draining may
publish, and they flush again before they close. They all go on accepting
through that flush, so a `PublishAsync` callback can publish on another
publisher, and `Shutdown` sends that as well. It goes round again while the
callbacks publish more, once for each publisher at most. Then they stop one after
another, in the order you opened them, each with a last flush. If goroutines of
your own still publish at that point, open a publisher before the ones its
callbacks publish on, or stop those goroutines before you call `Shutdown`.

A publisher whose own `Close` or `Shutdown` is already under way is left to it:
the client's `Shutdown` does not flush it again, waits for that close when it is
still under way as the publishers are drained, and reports its outcome then. The
other publishers do not wait for its callbacks, so what those publish on them can
be refused. The whole of a client's `Shutdown` fits inside one bound, measured
from when it began: the longest drain timeout among its consumers' runs, and 30
seconds at least.

That bound is the caller's own, even over a shutdown someone else began. A
`Shutdown` that finds one already under way, such as a consumer's from
`runner.Run` or from a handler, or a publisher's own, waits for it only until
its own context or drain timeout ends, then reports that bound and leaves the
other shutdown to finish under its own. Up to v1.1.1 it waited for the other
shutdown's whole drain, however short its own context was. The order still
holds behind it: the client's publishers stay open until that other shutdown
has finished, or a `Close` has cut its drain short, because the handlers it is
still draining may publish or dead-letter, and the backend closes last. That
can take as long as the bound the other shutdown's caller gave it. A `Close`
called in the meantime waits for it too.

The client's own bound has passed by the time that drain ends, so the
publishers then shut down side by side under one bound of their own, 30
seconds (`mq.DefaultDrainTimeout`), and flush what the draining handlers
published, asynchronous publications in a partial batch included. `Shutdown`
has already returned, but a `Close` joined behind it can take up to 30 seconds
more, however many publishers you have, and up to a second beyond that for a
publisher still stuck past the 30 seconds (below). A drain that used up the
client's own bound gets no such extra time, because its handlers were cut at
that bound.

Behind such a drain, a backend that can end a parked write, as the RabbitMQ
driver can under a resource alarm, is told only once the drain has ended and
the publishers have shut down, because told earlier it would end the drain and
that flush as well. So an acknowledgement the drain has parked under an alarm
holds the close, and a `Close` joined behind it, until the alarm clears or
that drain's own bound passes. Every publication in the publishers' last flush
then waits for a confirm the broker does not send until the alarm clears, so
the joined `Close` takes the whole 30 seconds whenever the draining handlers
published during the alarm, and those publications end ambiguous unless it
clears in time. A write parked in the full socket ends only once the publisher
reports itself stuck at that bound and the backend is told.

The bound holds even against a driver call that ignores its context, such
as an acknowledgement parked on a connection that has stopped answering, or
a batch the publisher's flusher sent into one. `Shutdown` returns at the
bound and reports it. The close goes on behind it and finishes once the call
has returned, or once closing the native client has ended it. A backend that
can end a parked write, as the RabbitMQ driver can under a resource alarm, is
told as a client's `Shutdown` reaches its bound, so the write ends and the
close can finish, except behind a drain someone else began (above). That
includes a write or an acknowledgement that a handle's own `Close` is waiting
for. On any other backend, the client does not wait for a handle stuck on
such a call: once that handle's own bound has passed, the client
closes the backend under it, which ends the call, so a `Close` after the
`Shutdown` does not wait for the broker either. That holds whether the
`Shutdown` was the client's or the handle's own, such as the one `runner.Run`
stops its consumer with. The exception is a handle whose own `Close` was
already under way when the client's `Shutdown` began: a `Close` has no bound,
so the client waits for it, and if a call like that holds it, the backend
closes only once the broker answers. `Shutdown` itself still returns at its
bound.

The bound holds against a driver that is slow to close as well. A driver's own
close of a consumer's source, a publisher's sink or the connection takes no
context, and some client libraries wait 30 seconds or a minute in theirs. A
drain that used up the bound leaves that close no time of its own, so
`Shutdown` gives it up to a second past the bound, or from when it began if
that is later. Then it returns an error that says
`the close has not finished` and wraps the bound, so `errors.Is` and
`mq.CodeOf` read it as before. The sources close first, then the sinks, then
the connection, and each of the three can take its second. The rest of the
close goes on behind it in that order. The connection waits for every source and
sink the driver is still closing, except one whose bound passed with a
publication or a settlement in flight: it closes under that one, as described
above, and the driver may still be closing it when `Close` returns. A `Close`
afterwards, or a second `Shutdown` with the time for it, waits for the end and
returns what the driver's close came to, the connection's included. If the
process exits instead, whatever the driver was still doing ends with it. Up to
v1.1.6 `Shutdown` waited for the driver however short its context was, and
returned nil at the end of it. The extra second is measured on the client's
clock too.

`Run` keeps to its drain timeout in the same way. Once its handlers have
finished, it closes the publisher it opened for `mq.WithDeadLetter`, and it
waits for a slow driver there until the timeout has passed and up to a second
more. The close goes on behind `Run`, and the client waits for it before it
closes the connection.

Once the backend has closed under a stuck handle, the client gives that
handle's close up to a second to finish, so the callbacks and settlements the
close still delivers have run when `Close` returns. A batching publisher whose
last batch the bound cut is the usual case: its close cancels the send and the
driver answers, but the publisher counts as stuck when the send is not back
within a few scheduler yields. Up to v1.1.2 `Close` could return before that
batch's callbacks ran. A handle the backend's close does not end, one held by
a write on a connection you lent the driver, finishes behind `Close`. The
second is measured on the client's clock (`mq.WithClock`), so a test clock
you never move keeps `Close` waiting for that handle until it finishes.

Step 4 is the one that is easy to get wrong and is the reason this ordering is
in a TLA+ spec rather than in a comment. A runner that closed its source
before requeueing would strand every unsettled delivery on an expiring lease:
no loss, but a redelivery storm one lease-timeout later, on a broker that has
just lost a consumer.

## What a handler sees

Its context is cancelled when the drain timeout expires — or earlier, if you
passed `Shutdown` a context with a nearer deadline. A prompt `Close` does not
drain, so it cancels the context at once, as it closes the source under the
handler. A handler that respects its context stops; a handler that does not
is abandoned, its delivery is unsettled, and the message comes back. What the
run still holds behind it goes back to the broker, and no handler is called for
it. Two kinds of message are still handed to the handler, with the context that has
ended: one that the broker would drop instead of delivering it again, as JetStream
does after `MaxDeliver` deliveries (from `RunBatch` with the rest of its batch), and any
that a run without an order holds on a driver that cannot extend a lease. One that a
middleware had postponed is not among them. It goes back as soon as the run is told to
stop.

On SQS and Redis, what goes back that way can take up to a lease to reach another
consumer. Those drivers cannot return a message once its source has closed, which
it has after a `Close` and after a `Shutdown` that ran out of time. End `Run`'s
context and wait for `Run` to return before you close anything, and the messages go
back while the source is still open.

The error a handler returns once its context has been cancelled for the
shutdown is not counted against the message. The runner gives the delivery
back rather than retrying it, dead-lettering it or halting on it, so `Run`
reports `mq.ErrClosed`, or its own context's error, and not a
`*mq.PoisonError` for a message nothing was wrong with. The runner cannot
tell that failure from a real one, so a real error returned after the
cancellation goes back uncounted too. The delay of an `mq.RetryAfter` is
dropped and the delivery goes back at once, and so is the delay of an
`mq.Postpone` the runner was holding the delivery for, because a stopping
runner holds nothing. A handler that returns `mq.Halt` or `mq.Discard` still
gets it. `mq.DeadLetter` is still tried, but the cancellation also ends the
runner's dead-letter publications, so under `mq.WithDeadLetter` the copy is
not published and the message goes back to the broker instead.

So the handler contract during shutdown is exactly the handler contract at any
other time: **return promptly when your context is done, and do not settle
after you have returned.** A handler that ignores its context turns a graceful
shutdown into a hard one.

`mq.WithLeaseDeadline()` helps here for a different reason: it ends the
handler's context with the *lease*, so a handler cannot keep working past the
point at which its work no longer counts — which during a shutdown is usually
sooner than the drain timeout.

A handler can stop its own consumer: `consumer.Shutdown`, `consumer.Drain`
and `client.Shutdown` called from inside a handler return at once instead of
waiting for the handler that called them. The drain then waits for that
handler like any other, so the delivery it holds can still be acked.
`consumer.Close` and `client.Close` called there return at once as well,
because a shutdown already under way waits for the handler. The call cannot
tell one consumer's handlers from another's, so a handler that stops a
different consumer with a runner does not wait for that one either. A
consumer you drive with `Receive` has no handlers to wait for, and its
`Shutdown` and `Close` still wait.

The handler can pass `Shutdown` its own context. The shutdown keeps that
context's values but is bounded by the drain timeout alone, because the
handler's context ends before the drain does: as the handler returns, under
`mq.WithHandlerTimeout` or `mq.WithLeaseDeadline`, and as the drain ends
otherwise. A bound that ended there would cancel the other handlers and
close the source under them.

## Ordering during a drain

Under `mq.OrderingStrict`, a delivery in a backoff wait when the shutdown
starts is **requeued rather than retried**. The runner does not sit out the
remaining backoff during a drain and it does not skip the message either: it
gives it back, and the next process gets it. That is the branch that makes a
shutdown in the middle of a retry loop lose nothing. The attempts the runner
made on it in the process do not go with it: the next process counts from the
broker's attempt, which on a broker that counts nothing is zero (see
[poison messages](poison-messages.md#the-bound-that-may-never-be-reached)).

The later messages of its key that are waiting on the lane go back with it, in
their order. Up to v1.1.6 the drain handled them, ahead of it.

The rest of the lane is drained: its messages are handled one after another. One
lane may hold everything the run has, up to `mq.WithMaxInFlight`, so give a
drain that must finish them all the time for that, or keep the bound low. When
the drain timeout passes first, what is still on the lanes goes back to the
broker unhandled.

## The recurring defect this is the fix for

The engine's most-repeated bug in this repository has been *a record put into a
lane, a store or a retained log while its subscription or the engine is
closing*: the placing goroutine checks the closed flag, `Close` drains, and the
placement lands after the drain — so the payload's release callback never runs
and the engine-wide reservation is consumed for ever, breaking the specification's
terminal-release invariant.

It has been publish-versus-close, nack-versus-close twice, and
Seek-versus-close. The established fix is to re-read the closed flags after
placing and re-drain, or to place under the same mutex the drain takes; and the
established *test* is thousands of rounds under `-race`, because the known
instances appeared at five to twenty failures per two or three thousand rounds.
A hundred rounds proves nothing, which is why this paragraph is in the
documentation and not only in the playbook.

## A caveat about goroutines

`Shutdown` returning does not always mean every goroutine is gone, and the
reason is not in this library: some client libraries hold a goroutine past a
close — up to one of their own timeouts — and there is nothing the driver can
do about it. The driver pages record the known instances with the upstream
cause, and the drivers' own tests use `goleak` so that a *new* one is a test
failure rather than a slow leak in production.

The other way round, a driver's `Close` can wait for a call into its client
library that it started and cannot cut short, rather than leave it running.
`drivers/pulsar` waits for a producer or consumer creation that an open gave
up on at its deadline: on a broker that answers nothing that is up to about
the client's `OperationTimeout` plus 30 s, so such a `Close` is not prompt.
The Pulsar driver page has the detail. `Shutdown` returns within three seconds
of its bound all the same, and says that the close has not finished (above).

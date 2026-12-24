# goredis

<!-- Fixed sections per the driver documentation. Every section must be present. -->

**Maturity:** Experimental · **Tier:** 2 · **Module:** `github.com/iqhive/iqmq/drivers/redis/goredis` · **Profile:** `goredis`

This is the **same driver** as [`redis`](redis.md) over a different client
library. The specification asks for two Redis drivers "both implement[ing] a small internal
command interface", and that interface is
`internal/streams.Commander`: one method that sends a command and returns a
reply. Everything that decides whether a message is lost or duplicated — the
key naming, the entry field layout, the commands, the reply semantics, the
reclaim accounting, the nack strategies, the capability table, the error table,
the `Config` type and the DSN parser — is shared code, and this module is the
adapter plus its entry points.

So **every section below that is not about the client library says "as
[`redis`](redis.md)" and points at it.** That is not a gap in this page: two
copies of the same prose is two copies to drift, and the half that drifted
would be the half nobody reads. What this page carries in full is what the
client library changes, and the evidence that it changes nothing else.

## Client & version policy

| | |
|---|---|
| Client library | `github.com/redis/go-redis/v9` |
| Pinned version | `v9.23.0` |
| Interface taken | `redis.UniversalClient`: `*redis.Client`, `*redis.ClusterClient` and a Sentinel failover client. A `*redis.Ring` is refused at open (see [Known gotchas](#known-gotchas)) |
| Minimum server | Redis 6.2, as [`redis`](redis.md) — the reclaim loop is `XAUTOCLAIM` |
| Protocol | RESP3 (go-redis's default); RESP2 is exercised by `internal/streams/respsrv`'s own tests |

### Verified facts

Checked while building this driver; re-verify when the pin moves.

- **go-redis retries a command it has already written.** `Options.MaxRetries`
  defaults to 3 and `shouldRetry` returns true for a write error and for a read
  timeout, both of which happen after the command may have reached the server.
  On this broker a retried `XADD` is a second copy of the message, reported to
  the caller as one successful publication. `MaxRetries: -1`, which this
  driver sets on the client it dials, is not enough on its own: a cluster
  client (what the driver dials for several addresses) re-sends a timed-out
  command through its redirect loop, up to `MaxRedirects` times, whatever
  `MaxRetries` says. And a client you pass to `OpenWithClient` keeps its own
  `MaxRetries`. So every command the driver sends, on every client, its own
  included, is marked as one go-redis must not retry (`Cmder.NoRetry`), which
  every retry loop checks: a single command and a pipeline, on a client and a
  cluster. Your own commands on a client you pass in keep the retries you
  chose.
  _Verified against: go-redis v9.22.0 `options.go` (MaxRetries default),
  `redis.go` (`_process`'s retry loop, `shouldRetry`); v9.23.0 `redis.go`
  (`processWithRetry`, `generalProcessPipelineFrom`), `command.go`
  (`cmdsContainNoRetry`), `osscluster.go`
  (`ClusterClient.process`, its `MaxRedirects` loop);
  `TestGoRedisDoesNotRetryAWrittenXAdd`._
- **go-redis reads a context only as a deadline on the socket, and only with
  `ContextTimeoutEnabled`.** Without it the socket gets a background context,
  so a `Publish` past its deadline waited up to `ReadTimeout` for its reply and
  a `Fetch` waited out its block. This driver turns it on. A cancellation
  without a deadline is not seen at all: go-redis watches no context while it
  reads, so the call returns when the server answers.
  _Verified against: go-redis v9.23.0 `redis.go:1892` (`baseClient.context`),
  `internal/pool/conn.go:1382` (`Conn.deadline`);
  `TestPublishReturnsAtItsDeadline`, `TestFetchReturnsAtItsDeadline`._
- **A Ring moves a shard's keys while the shard is down.** After three failed
  heartbeats (one every 500 ms by default) go-redis marks the shard down and
  rehashes its keys over the live shards, and routes them home again when it
  comes back. go-redis does not expose a hash over the configured shards, so
  the driver cannot keep a topic on its home shard, and it refuses a Ring.
  _Verified against: go-redis v9.23.0 `ring.go:312-335` (`IsDown`, the
  heartbeat), `rebalanceLocked`; `TestARingIsRefused`._
- **go-redis cannot find the key in a command sent through `Do`.**
  `cmdFirstKeyPos` reads the position from the server's own command table,
  which knows nothing about an arbitrary `Do`, and `cmdSlot` falls back to
  `hashtag.RandomSlot()` — a *random* node. `SetFirstKeyPos` is how a caller
  states it, and this driver states it from `streams.Cmd`'s key span.
  _Verified against: go-redis v9.22.0 `command.go` (`SetFirstKeyPos`),
  `cluster.go`/`ring.go` (`cmdSlot`); `TestKeyRoutingIsDecidedByTheCommandsKeyAndNotAtRandom`._
- **A per-command read timeout is not reachable from outside go-redis.**
  `Cmder.readTimeout()` and `baseCmd.setReadTimeout` are unexported, so the
  only lever for a blocking command is the connection's `ReadTimeout`.
  _Verified against: go-redis v9.22.0 `command.go:553`, `command.go:557`._
- **`Client.WithTimeout` shares the client's connections and drops its hooks.**
  It is how the driver bounds its commands on a client lent without a read
  timeout, so they go through a `Conn` of the lent client, which keeps the
  hooks, and a last hook there hands them to the client `WithTimeout` made. A
  `ClusterClient` has no such method.
  _Verified against: go-redis v9.23.0 `redis.go` (`WithTimeout`,
  `baseClient.clone`, `newConn`);
  `TestALentClientsHooksSeeEveryCommandOfTheDriver`._
- **go-redis's default `ReadTimeout` is five seconds, and so is this driver's
  default `Block`.** They raced: every idle fetch came back as
  `read tcp …: i/o timeout`. `ReadTimeout` is now the block plus the dial
  timeout, or `DurableTimeout` plus the dial timeout when that is longer,
  because a `ConfirmDurable` publication's `WAITAOF` waits at the server up to
  `DurableTimeout` and was cut by the read timeout. A client you pass to
  `OpenWithClient` keeps its own `ReadTimeout`: a `Block` left at its default
  is shortened to fit inside it, and a `Block` you set that does not fit is
  refused as invalid configuration. `DurableTimeout` is fitted by the same
  rule: go-redis's default `ReadTimeout` and `DefaultDurableTimeout` are both
  five seconds, so a `WAITAOF` that did not reach its target answered just as
  the read gave up, an i/o timeout and a dropped connection in place of the
  server's own answer. A default `DurableTimeout` is shortened to fit (four
  seconds under a five-second `ReadTimeout`), and one you set that does not
  fit is refused when the backend opens.
  _Verified against: go-redis v9.22.0 `options.go` (ReadTimeout default);
  `drivers/redis.DefaultBlock`; `TestABlockingReadWaitsOutTheBlockRatherThanTimingOut`._
- **A client whose options the driver cannot read is assumed to have
  go-redis's default `ReadTimeout`** of five seconds. The driver used to read
  such a client as having no read timeout, keep a five-second `Block`, and
  fail every idle fetch with an i/o timeout.
  _Verified against: go-redis v9.23.0 `options.go:735-741`;
  `TestFitBlockAssumesTheDefaultForAWrapper`,
  `TestTheAssumedReadTimeoutIsGoRedisDefault`._
- **go-redis negotiates TLS only in the dialer it installs itself**, which it
  does only when `Options.Dialer` is nil; a dialer of your own gets the plain
  address and `TLSConfig` is carried and never used. This driver sets a dialer
  (for its dial timeout and keep-alive), and that dialer did not do TLS: a
  `Config` with `TLS`, or a DSN with `tls=true`, spoke RESP in the clear, the
  `AUTH` password included. The dialer now does the handshake, taking the
  server name from the address as go-redis's and rueidis's dialers do.
  _Verified against: go-redis v9.23.0 `options.go:701-703` (`Dialer` default),
  `options.go:855-866` (`NewDialer`); `TestTheClientTheDriverDialsSpeaksTLS`._
- **`ClusterClient.MasterForKey` reads the client's cached slot map**, and only
  the client's own command paths reload it when a node answers `MOVED`, `ASK`
  or `READONLY`. A batch and a durable publication run on the master's own
  connection, so after a slot moved each one met `MOVED` there until the
  periodic reload a minute later. The driver now asks for the reload
  (`ReloadState`) on those replies, as go-redis's own paths do. After `MOVED`
  or `READONLY` the next attempt goes to the new master. During a migration
  (`ASK`) the reloaded map still names the old master until the slot is
  handed over, and go-redis's own path sends `ASKING` to the target where this
  one does not, so a publication whose keys have already been migrated keeps
  failing as retryable until the migration ends.
  _Verified against: go-redis v9.23.0 `osscluster.go:3232` (`MasterForKey`),
  `osscluster.go:1349-1360` (`clusterStateHolder.Get`), `osscluster.go:1464`
  (`ReloadState`), `osscluster.go:1556-1584` (`process`);
  `TestAPinnedPublicationFindsTheNewMasterAfterASlotMoves`._
- **go-redis refuses some commands itself, before anything is written.**
  `ErrPoolTimeout` and `ErrPoolExhausted` say no pooled connection was free,
  and `ErrClosed` that the client is closed. They carry no server reply, and
  the shared error table used to read them as `CodeUnknown`, not retryable.
  It now maps the first two to `CodeResourceExhausted`, retryable and
  definite, and `ErrClosed` to a definite `CodeClosed`. rueidis's `ErrClosing`
  is `CodeClosed` too, but an unknown outcome on a publication or a
  settlement, because rueidis also answers a command written before its close
  with it; go-redis answers such a command with its read error, which is
  ambiguous. The table matches go-redis's messages, because `drivers/redis`
  does not import go-redis.
  _Verified against: go-redis v9.23.0 `error.go:16-23`,
  `internal/pool/pool.go:58-65`; `TestGoRedisOwnRefusalsAreClassified`._
- **`redis.Nil` is a CONSTANT of a string type.** So `var x = redis.Nil` gives
  a string-typed variable that is boxed into an `error` interface on every use
  — one allocation per call, charged to whatever called it.
  _Verified against: go-redis v9.22.0 `redis.go:28`, `internal/proto/reader.go:44`._
- **go-redis reports a null reply as an ERROR (`redis.Nil`), not as a value.**
  An `XREADGROUP` that timed out and one that failed are different answers, so
  the adapter turns `redis.Nil` into `streams.Nil` and everything else into a
  failure.
  _Verified against: go-redis v9.22.0 `internal/proto/reader.go` (`ReadReply`)._
- **go-redis decodes a reply into `any`**: `string`, `int64`, `float64`,
  `bool`, `*big.Int`, `[]any` (array, set and push), `map[any]any` (RESP3 map),
  and a nested error reply as a `proto.RedisError` VALUE inside the slice.
  _Verified against: go-redis v9.22.0 `internal/proto/reader.go:338` (`ReadReply`),
  `readSlice`; `TestConvertRendersEveryReplyGoRedisCanProduce`._
- **go-redis does NOT strip the `ERR ` prefix from an error reply and rueidis
  DOES** (a kvrocks compatibility workaround in
  `RedisMessage.Error`). The shared error table therefore matches the
  distinctive phrase rather than the prefix.
  _Verified against: rueidis v1.0.77 `message.go:751`; go-redis v9.22.0
  `proto.RedisError`; `TestBothClientsMapOneServerReplyToOneCode`._
- **`Pipeline.Exec` returns the FIRST error among its commands**, and sets a
  transport failure on every command it holds while leaving a server's error
  reply on the command that got it.
  _Verified against: go-redis v9.22.0 `pipeline.go:104`, `redis.go:1607`
  (`generalProcessPipeline`, `setCmdsErr`)._

## Topic / subscription mapping

As [`redis`](redis.md#topic-subscription-mapping), including the entry field
layout (`b`, `k`, `t`, `h:<n>`, `p:<n>`), the hash-tagged `{topic}` /
`{topic}:<i>` shard keys and the `XGROUP CREATE … MKSTREAM` subscription. The
key naming is `internal/streams.Keys` and is shared character for character.

One thing is this module's own: go-redis is **told the first key's position**
in every command, from `streams.Cmd`'s key span. Without it a cluster or a ring
routes every command this driver sends to a random node — correct by accident
on a standalone server and wrong everywhere else. Only the first key's position
is stated because that is all go-redis's routing reads, and it is enough:
every key of a topic carries the topic's hash tag, so all of a command's keys
are on one slot and the first one names it.

## Publish path & confirmation boundary

As [`redis`](redis.md#publish-path-confirmation-boundary): `XADD` with
`MAXLEN ~ N` when configured, `ConfirmAccepted` at the server's reply,
`ConfirmDurable` via `WAITAOF` and conditional on Redis ≥ 7.2 with an
append-only file, and the admission bound applied before any I/O in every
metadata mode.

What differs is what a publication costs and what it may not do:

* **Batching.** A batch is `Pipeline` → `Process` per command → `Exec`, one
  write and one read, with one reply per command. `DoMulti` returns a result
  per command index-aligned with its input, and treats `Exec`'s own error as
  the batch's only when no command carries one of its own — because `Exec`
  returns the *first* command's error, and reading that as the batch's would
  report one message's outcome for another.
* **No retries.** Every command the driver sends is marked `NoRetry`, on every
  client, its own included. `MaxRetries: -1` on the client it dials was not
  enough: with several addresses that client is a cluster client, whose
  redirect loop re-sent a late `XADD` and wrote it twice. The
  retry policy is the core, applied where a caller can see it, and a
  publication whose reply never arrived is reported Ambiguous rather than
  silently sent again. The same goes for a reply that missed the context's
  deadline.
* **A slot that moved.** On a cluster that pipeline runs on the connection of
  the master the client's slot map names. When that node answers `MOVED`,
  `ASK` or `READONLY`, nothing was written, the attempt fails as retryable,
  and the client is told to reload its map. After `MOVED` or `READONLY` the
  next attempt reaches the new master; it used to keep failing until the
  periodic reload a minute later, where rueidis recovered on the next
  attempt. A slot still migrating (`ASK`) is the exception: the map names the
  old master until the migration ends, this path sends no `ASKING`, and a
  publication whose keys have already moved keeps failing as retryable until
  then.
* **Allocations.** go-redis takes a command as `...any`, so every token of
  every command is boxed: a nine-token `XADD` costs ten allocations before it
  reaches the socket. `TestAllocsAdapting` pins the adapter's own share, and
  the bake-off measures the difference.
* **The message body is not copied here, and is on [`redis`](redis.md).**
  go-redis writes and reads in the calling goroutine, so a `[]byte` argument
  is on the wire before `Publish` returns; the body therefore goes out as the
  caller's own slice. rueidis queues a command for a background writer and can
  return from a cancelled `Do` with the command still queued, so the same
  trick there would put the caller's LATER bytes on the wire, and that arm
  copies. It is a statement rather than a performance note, and it is
  part of why the batched budget reads differently on the two profiles.

  **One obligation follows for you.** A `redis.Hook` installed through
  `OpenWithClient` that STORES the `Cmder` and reads its arguments after its
  own call returns must copy what it stores: the body argument is the
  publisher's buffer, and the specification has already given it back.

## Consume path

As [`redis`](redis.md#consume-path): `XREADGROUP COUNT prefetch BLOCK`, a
delivery buffer holding at most one delivery per entry, and the generation
re-check in the drain.

`streams.Cmd.Blocking` is honoured as far as this library allows: rueidis
routes a blocking command to a connection pool of its own, and go-redis has no
per-command lever at all (`setReadTimeout` is unexported), so the connection's
bound is what carries it. go-redis takes a connection per command from a pool,
so a blocking read occupies one connection rather than stalling the others —
the head-of-line problem `Blocking` exists for on a multiplexed client does not
arise here.

A `Fetch` returns at its context's deadline, as on rueidis, and its read
ends 150ms before that deadline, so the server answers before the socket's
read deadline and go-redis keeps the connection. It used to drop it, and a
pull loop with a short deadline dialled once per idle `Fetch`. A link whose
replies take longer than about 50ms can still run into the deadline (see
[`redis`](redis.md#consume-path)). A `Fetch` whose
context is cancelled without a deadline does not return at once: it returns
when the block ends, because go-redis does not watch a context while it
reads. rueidis closes
the blocking connection and returns at once. The same bound applies to a halt
or a `Shutdown` of a `Run` on this arm, so a shorter `Block` is the lever if
that wait matters to you.

## Ack / nack / extend mapping

As [`redis`](redis.md#ack-nack-extend-mapping), including **both halves of
the guarded acknowledgement** — the per-source generation table that refuses a
superseded settlement with no command sent, and the Lua script that checks the
pending row's consumer atomically with the `XACK` — and the `XCLAIM … JUSTID`
extension behind the same ownership check. Both are re-proved over this client
(`TestAckOfAStolenDeliveryIsRefused`, `TestExtendDoesNotStealTheEntry`,
`TestSweepRedeliversAnUnsettledDelivery`), because both travel over the client
library: the generation table decides without a command and the Lua check is an
`EVALSHA` whose reply this adapter parses.

Negative settlement is the four strategies, unchanged and
shared.

## Ordering

As [`redis`](redis.md#ordering): per shard, and a topic with several shards has
no total order. The key-to-shard mapping is FNV-1a over the key bytes
(`redis.ShardOf`) and is the same function, so a key published through one
client and consumed through the other lands in the same shard.

## Delays

As [`redis`](redis.md#delays): only the `zsetmover` nack strategy honours a
redelivery delay; the other three refuse every delay rather than redelivering
at some other time. A delayed *publication* is unsupported on this
broker under either client.

## Dead-letter queue

As [`redis`](redis.md#dead-letter-queue): a destination is configuration
(`Config.DeadLetterTopic` or `Config.DeadLetterSuffix`) and is empty by
default, so a `Reject` on a subscription that has none reports
`ErrUnsupported` and settles nothing. The suffix form is one atomic Lua move
(the keys share the topic's hash tag); the topic form is two commands with a
documented duplicate window.

## Headers & limits

As [`redis`](redis.md#headers-limits): native, ordered, binary-safe and
duplicate-preserving, because a stream entry is a field-value list of
binary-safe strings; bounded by the portable envelope's decode limits in every
metadata mode.

The client library is where binary safety could be lost, so it is proved here
rather than assumed:
`TestTheFieldLayoutRoundTripsEveryMessageThisClientAccepts` round-trips a body
carrying `\r\n`, a NUL and high bytes, header values carrying the protocol's
own terminator, sixteen headers, the identifier at the limit, and a message
with nothing in it at all. The capability table's limits are identical under
both clients (`TestCapabilitiesAreTheSameUnderBothClients`).

## Reconnect

As [`redis`](redis.md#reconnect) in shape: the client library owns its
reconnection and reports nothing back, so a lost link shows as the failure of
whatever command met it and as a `Degraded` health transition, not as a
transition of its own. `driverkit.Reconnector` is not used because there is no
dial loop for it to run.

go-redis's own behaviour: a pool connection that fails is discarded and
redialled on the next command, with `DialerRetries` (5) attempts and
`DialerRetryTimeout` (100 ms) between them. Command retries are off,
so a failure reaches the driver's error mapper rather than
being absorbed — which is what lets `MapNet` classify a post-write failure as
Ambiguous.

Maintenance-notification handling (`CLIENT MAINT_NOTIFICATIONS`) is left at
go-redis's default (`auto`): on a server without it the library disables the
feature on the error, and its background worker stops with the client.

## At-least-once window

As [`redis`](redis.md#at-least-once-window). The lease is **this driver's**,
not the broker's: Redis grants none, nothing expires and nothing redelivers, so
the mandatory `XAUTOCLAIM` sweep is the only thing that hands a dead consumer's
entries to another. `Close`'s latency is bounded by `Config.Block` and not by
`Close`: go-redis does not end an in-flight blocking read when its context
ends, so the fetch loop returns `ErrClosed` when the block expires and it
looks again. The source's close waits for that read before its tidy-up, so a
consumer closed with its read parked takes up to one `Config.Block` (and no
longer than its five-second bound) and removes its row, where it used to
return at once and leave the row for good. Closing consumers one at a time
adds those waits up; `Client.Close` closes them all within one five-second
bound and a second (see [`redis`](redis.md)). rueidis ends a read whose
context has no deadline at once, and one under a deadline it does not end
either.

go-redis does not end a sweep or mover round when its context is cancelled
either, only at the round's deadline, so a close waits for its source's
round in flight. A round is bounded by five seconds as well as by its
interval, and once the client is closing by the shared bound, with none
started after it: against a server that has stopped answering the closes of
a client's consumers used to wait out a round each, one after another (32
seconds for 8 consumers at the defaults).

A `Fetch` cut short by its context's deadline closes the connection its read
was on. An entry the server handed to that read is pending in this consumer's
name and comes back through the sweep after `AckDeadline`, as on rueidis.

## Config & DSN

`goredis.Config` **is** `redis.Config` — a type alias, not a copy — and
`goredis.ParseDSN` is `redis.ParseDSN`. A program that already configures the
Redis driver changes one import and one call.

**This module registers no DSN scheme.** A DSN naming `redis` has to mean one
thing, and which client library serves it is a build-time choice a connection
string has no business making; that is `redis.Scheme`'s own documented
decision and this is the other half of it. `TestTheSchemeBelongsToTheBrokerAndNotToTheClient`
holds it.

`goredis.UniversalOptions(cfg)` is the configuration translated into go-redis's
options, exported so that a caller building its own client starts from the
driver's answer rather than guessing. Five fields in it are decisions:

| Field | Value | Why |
|---|---|---|
| `MaxRetries` | `-1` | a retried `XADD` is a duplicate the caller is told is one publication; a cluster's redirect loop ignores it, so every command is also marked `NoRetry` |
| `ReadTimeout` | `max(Block, DurableTimeout) + DialTimeout`, and never less than `Block` + 1 s | a blocking read legitimately takes the whole block, and a `ConfirmDurable` publication's `WAITAOF` up to `DurableTimeout`; with a `DurableTimeout` longer than `Block`, a call with no deadline on a connection that stopped answering waits that long too |
| `ContextTimeoutEnabled` | `true` | without it a caller's deadline never reaches the socket |
| `PoolSize` | go-redis's default | the connection model IS what the specification measures; pinning it would measure a pool this driver invented |
| `Dialer` | the driver's own, doing TLS with `TLSConfig` | go-redis does TLS only in the dialer it installs when none is given; `TLSConfig` comes from `TLS`, with `InsecureSkipVerify` applied to a copy |

The dialer reads the `TLSConfig` of the `UniversalOptions` it came with each
time it dials, so a `TLSConfig` you set on them before building the client is
used, as go-redis's own dialer would use it. It used to read only
`Config.TLS`, and a client built that way sent `HELLO` and `AUTH` in the
clear. It does not see a copy: a `TLSConfig` set on the `Options` or
`ClusterOptions` that `Simple()` or `Cluster()` return is ignored unless you
clear `Dialer` there too.

**One address of a Redis Cluster is a cluster.** `Config.Addrs` says one
address is a standalone server or a cluster entry point, and `redis` finds the
cluster from it when the user may read the cluster's slots. When the ACL keeps
them from the user, `redis` refuses the open, or, for a user it does not let
run `INFO` either, keeps a single-node client and fails each redirect as
`InvalidConfig` (see [`redis`](redis.md#config-dsn)). go-redis does not:
`NewUniversalClient` makes one address a
single-node client unless `IsClusterMode` is set, and that client cannot
follow `MOVED`. So `Open` and `OpenBackend` ask the one address `INFO cluster`
first, on the single-node client that serves it otherwise, and a node that
answers `cluster_enabled:1` gets a cluster client. The question has the dial
timeout for the dial and as long again for the answer, so an open against an
address that accepts and never answers takes up to twice the dial timeout
longer than it did. A server that does not answer it, or a user the ACL does
not let run `INFO`, keeps the single-node client, and on a cluster the
commands it cannot route then fail as below; give such a deployment several
of the cluster's addresses. Earlier versions dialled a single-node
client, and every publication to a topic on another master's slots failed with
a `MOVED` reported as `Unavailable` and retryable, for good. `UniversalOptions`
leaves `IsClusterMode` off, so a client you build from it for one cluster
address needs it set.

Anything the typed configuration cannot carry (a Sentinel topology, a pool
size, a custom dialler, a hook, instrumentation) goes through
`OpenWithClient`, with `driverkit.ClientBorrowed` or `ClientOwned` saying who
closes it.

The driver does not change a client you pass in. Three of its settings meet
the driver's own. Its `MaxRetries` does not reach the driver's commands, which
are marked `NoRetry`, and your other commands keep it. Its `ReadTimeout` bounds
the block and the durable wait: a `Block` or a `DurableTimeout` left at its
default is shortened to fit, and one you set that does not fit is refused. Its
`ContextTimeoutEnabled` decides whether a
context's deadline reaches the socket, so a client built without it makes
every `Publish` and `Fetch` wait for the server up to `ReadTimeout`, whatever
its deadline. Set it when you build the client.

A client you built without a read timeout (`ReadTimeout` -1 or -2) still has
none for your own commands. The driver's commands on it get the `ReadTimeout`
of a client the driver dials (the table above; 10 s at the defaults) for their
reads and their writes, through go-redis's `WithTimeout`, which shares your
client's connections. Versions up to v1.1.6 sent them with no timeout. When the
far side of a `Receive`'s connection was gone and something kept the near side
open, such as a proxy or a load balancer, the `Receive` never ended, `Health`
stayed `Ready`, and neither cancelling its `Run` nor `Client.Shutdown` stopped
it. That read now fails as retryable, `Health` turns `Degraded`, and the next
read dials again; a publication, a settlement and a `Close` end too. A server
that takes longer than the timeout to answer fails the command as well, so if
yours can, build the client with the `ReadTimeout` it needs.

Only the client of a single node has `WithTimeout`. On a cluster client without
a read timeout each command therefore goes to the client of its key's master,
and one that master answers with a redirect is sent again through the cluster
client, which follows it. Two things there can still wait for good on a silent
connection: a command sent again after a redirect, and go-redis's own reading
of the slot map. Give a cluster client a `ReadTimeout`. And with `ReadTimeout`
-2 on Windows, where go-redis does not clear a deadline on a connection it takes
from its pool, a command of your own can meet the deadline of a driver command
that used the connection before it.

A Sentinel client (`NewFailoverClient`) asks a Sentinel for the master's address
at each dial, under the `ReadTimeout` you built the client with and not the
driver's. Without one, a command that needs a new connection waits on a
Sentinel whose connection is silent until the command's context ends. Cancelling
a `Run` therefore stops it, and a `Publish` whose context never ends waits for
good. Give a Sentinel client a `ReadTimeout` too.

A cluster client with `ReadOnly` set, or `RouteByLatency` or `RouteRandomly`,
which set it, sends its read-only commands to replicas, and keeps doing so for
your own. The driver's reads, the calls such a client would send to a replica
(every command read-only in Redis's command table: `XPENDING`, `XRANGE`,
`XLEN`, `ZRANGEBYSCORE` and the like), go to the master of their key's slot
instead, because the driver reads state it has just written and a replica that
is behind answers from before the write. They used to follow the client: a
source's `Close` asked a replica whether its consumer still held pending
entries, a replica that had not yet seen the consumer's last deliveries said
none, and the `XGROUP DELCONSUMER` that followed on the master deleted the
entries the consumer held, which were then never delivered again. Every other
call goes through the cluster client as before, which sends it to the master
and follows `MOVED` and `ASK`, so publications and settlements carry on while
a slot moves. On the master's own connection nothing follows a redirect, so a
read that meets one fails as retryable and the client's slot map is reloaded,
as for a durable publication; for `Close`'s check that keeps the consumer row,
which is the safe side. These reads run on a node's own client, so a hook
added with the cluster client's `AddHook` does not see them.

## Known gotchas

- **A cancelled `Fetch` waits for its block.** A context cancelled without a
  deadline is not seen until the server answers, so it ends a parked `Fetch`
  up to one `Block` later than on rueidis. A deadline is seen. A settlement
  waits the same way: an `Ack` or `Nack` whose context is cancelled waits for
  the server's answer up to the client's `ReadTimeout` (on a client you built
  with `ReadTimeout` -1 or -2, up to the one the driver gives its own
  commands), and a consumer's `Close` waits for it.
- **A cancelled open can end about half a second late.** go-redis repeats a
  dial that failed, its cancelled one included, five times 100 ms apart, and
  the open waits for that. It used to wait for the open's timeouts.
- **A client you pass in without `ContextTimeoutEnabled` ignores deadlines.**
  The driver cannot turn it on for you without changing your client.
- **A go-redis hook sees the driver's commands under a type of the driver's
  own**, which carries the `NoRetry` mark around a `*redis.Cmd`. A hook that
  type-switches on `*redis.Cmd` does not match them; `Name`, `Args`, `Err` and
  the rest of `Cmder` answer as before. For the same reason a cluster command
  policy you install yourself that fans a keyless command out to every shard
  cannot hand the merged reply back, because go-redis sets it only on a
  `*redis.Cmd`. go-redis's own policies cover only the `ft.` commands, which
  this driver does not send.
- **A hook added with a cluster client's `AddHook` does not see every
  command.** A batch, a durable publication and `ListTopics`' `SCAN`s run on
  a node's own client, and so does every command over a cluster client without
  a read timeout, so only a hook added to each node (through `OnNewNode`, as
  redisotel does) sees them. A hook on a single-server client sees every command
  of the driver. If that client has no read timeout, the hook does not see the
  handshake (`HELLO`, `AUTH`) of a connection the driver opens.
- **A client of a type this driver does not know** (your own wrapper of a
  `UniversalClient`, for example) gets a plain pipeline for a durable
  publication's `XADD` and `WAITAOF`. That is correct for a wrapper around a
  `*redis.Client` and not for one around a cluster client, and a Ring inside
  a wrapper is not seen, so it is not refused. The driver cannot read the
  wrapper's `ReadTimeout` either, so it assumes go-redis's
  default of five seconds: a `Block` left at its default is shortened to four,
  and a `Block` you set is yours to fit inside the timeout. When the client
  inside has no read timeout, the driver's commands on it get none, and one
  whose connection goes silent can wait for good. Those of a `NewCommander`
  get none either, because it is given no `Config` to take one from. Build the
  client with a `ReadTimeout` in both cases.
- **A single-node client on a cluster node fails the slots it does not own.**
  A `*redis.Client` you hand to `OpenWithClient` for one node of a Redis
  Cluster, or the one `Open` keeps when the address does not answer
  `INFO cluster`, cannot follow `MOVED` or `ASK`, so every command for a topic
  whose slot another master owns fails however often it is repeated. It is
  `CodeInvalidConfig`, not retryable, and says what to do: pass a
  `*redis.ClusterClient`, or give `Config.Addrs` several of the cluster's
  addresses. It used to be the `Unavailable`, retryable answer a cluster
  client gets while a slot moves.
- **A `*redis.Ring` is refused.** `OpenWithClient`, `BackendWithClient` and
  `NewCommander` answer it with `CodeInvalidConfig` before anything is sent,
  and leave the client open. After about three failed heartbeats a Ring marks
  a shard down and hashes its keys onto the live shards, so a publication in
  that window went to a shard where the subscription's consumer group does
  not exist. With `AutoCreate` on, the `XADD` created the stream there and the
  publication was reported done, and when the shard came back the Ring routed
  the topic home again: no subscriber ever received that entry. Use a Redis
  Cluster (`*redis.ClusterClient`), which moves a slot's keys with the slot,
  or one backend per server, each over its own `*redis.Client`.

## Maturity & tier

See the pinned client version and the module tests when evaluating this driver.

## Driver-specific critical tests

Beyond the shared suite, this module holds the two clients to each other. That
is the whole reason a second implementation of one contract is worth having.

| Test | What it holds |
|---|---|
| `TestBothClientsMapOneServerReplyToOneCode` | one server reply, two clients, one `mq.ErrorCode` — the divergence that found |
| `TestBothClientsRenderOneReplyAsOneValue` | a script of every reply shape a stream command produces, rendered identically, and the two servers' own state equal afterwards |
| `FuzzRedisClientReplyEquivalence` | an arbitrary reply written on the wire by `internal/streams/respsrv` and read by both shipped adapters (1.06M executions clean) |
| `TestCapabilitiesAreTheSameUnderBothClients` | every claim and every limit, under both |
| `TestKeyRoutingIsDecidedByTheCommandsKeyAndNotAtRandom` | a `redis.Ring` over two servers, as the one client that shards by key without a cluster: one stream's commands must all land on one shard, and the read must reach the shard the writes did |
| `TestARingIsRefused` | `OpenWithClient`, `BackendWithClient` and `NewCommander` refuse a `redis.Ring` as invalid configuration, send nothing and leave it open |
| `TestOneAddressOfAClusterIsACluster` | an in-memory two-master cluster given by one address: every topic, on either master's slots, takes a publication |
| `TestARedirectASingleNodeClientCannotFollowIsInvalidConfig` | a single-node client handed in for one cluster node: a topic on the node's own slots works, and one on the other master's is a definite `CodeInvalidConfig` naming the cluster client |
| `TestTheClientTheDriverDialsSpeaksTLS`, `TestTypedInsecureSkipVerifyIsHonoured` | a TLS-only server with a certificate no system root trusts: the client the driver dials does the handshake and verifies it, and `InsecureSkipVerify` on a typed `Config` skips it |
| `TestAReadOnALentClientWithoutAReadTimeoutIsGivenUp`, `TestARunOnALentClientWithoutAReadTimeoutCanBeStopped`, `TestNothingWaitsForeverOnALentClientWithoutAReadTimeout` | clients built with `ReadTimeout` -1 and -2, for one server and for a cluster, whose connections go silent: the read ends and `Health` shows it, the `Run` can be stopped, and a publication, a settlement and a `Close` end |
| `TestAnIdleReadOnALentClientOutlastsItsBlock` | on the same clients the driver's timeout is longer than the block of a read, so a `Receive` on an idle subscription stays parked and `Health` stays `Ready` |
| `TestTheDriversBoundIsNotTheLentClients`, `TestALentClientsHooksSeeEveryCommandOfTheDriver` | on such a client the caller's own commands still have no timeout, and its hooks see the driver's commands |
| `TestAClusterClientWithoutAReadTimeoutFollowsRedirects` | over such a cluster client a publication to a slot that has just moved reaches the new master at the first attempt, and of a pipeline only the commands that met the redirect are sent again |
| `TestAPinnedPublicationFindsTheNewMasterAfterASlotMoves` | a durable publication and a batch after their slot moved to another master: one attempt fails as retryable, the next reaches the new master |
| `TestFitBlockAssumesTheDefaultForAWrapper` | a wrapper of a type the driver cannot read gets a `Block` that fits go-redis's five-second read timeout |
| `TestGoRedisOwnRefusalsAreClassified` | a pool with no free connection is `ResourceExhausted`, retryable and definite; a closed client is `CodeClosed` |
| `TestGoRedisDoesNotRetryAWrittenXAdd` | an `XADD` whose reply is late, through a client with go-redis's default retries, the cluster client the driver dials and `DoMulti`: one entry and an error, not two entries and success |
| `TestPublishReturnsAtItsDeadline`, `TestFetchReturnsAtItsDeadline` | a deadline bounds the socket on the client the driver dials |
| `TestABlockingReadWaitsOutTheBlockRatherThanTimingOut` | a 6-second `BLOCK` over go-redis's 5-second default read timeout |
| `TestPipelinedResultsAreIndexAligned` | a pipeline with a refusal in the middle: the commands behind it still ran and their results are where they belong |
| `TestTheFieldLayoutRoundTripsEveryMessageThisClientAccepts` | binary safety through this library, message by message |
| `TestAckOfAStolenDeliveryIsRefused`, `TestExtendDoesNotStealTheEntry` | the disqualifier and, over this client |
| `TestConvertRendersEveryReplyGoRedisCanProduce` | every Go type `proto.Reader.ReadReply` can return, including the ones no command in this driver produces |
| `TestAReadOnlyClusterClientDoesNotReadTheDriversStateFromAReplica` | a cluster client with `ReadOnly` and a replica that is behind: a source's `Close` asks the master whether its consumer holds anything, and deletes nothing it holds |
| `TestAReadOnlyClusterClientFollowsARedirectForAWrite` | over the same client a publication to a slot that has just moved reaches the new master at the first attempt |
| `TestTheReplicaReadsAreTheServersReadOnlyCommands` | the reads the driver moves to a master are exactly the verbs a server's command table marks readonly (needs `IQMQ_REDIS_ADDR`) |
| `TestABorrowedClientsReadTimeoutBoundsTheDurableWait` | a caller's client's `ReadTimeout` bounds `DurableTimeout` as it bounds `Block` |
| `TestAConsumerClosedWithItsReceiveParkedRemovesItsRow` | a consumer closed by `ConsumerHandle.Close`, `Shutdown` or `Client.Close` while its read is parked waits for the read, at most its block, and removes its consumer row (and with `IQMQ_REDIS_ADDR` against a server) |
| `TestClosingAClientOfManyParkedConsumersTakesOneBound` | `Client.Close` of 8 consumers with parked reads stays within the shared bound and a second and removes every row (and with `IQMQ_REDIS_ADDR` against a server) |
| `TestADurableTimeoutLongerThanTheBlockIsHonoured` | the client the driver dials reads long enough for a `WAITAOF` that takes up to `DurableTimeout` |

`internal/streams/respsrv` is what makes all of that possible with no
container: a real TCP server speaking real RESP whose command semantics are
`internal/streams/fakestreams`, with the fake's settable clock and inspectable
pending list still underneath.

## Conformance: the diff against `redis-streams.json`

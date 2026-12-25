# The `iqmq` command

`iqmq` is the command-line tool: publish, consume, watch, generate load, and
ask a broker what it can actually do.

```
go install github.com/iqhive/iqmq/cmd/iqmq@latest
```

## What it is for

The library is the product. The CLI exists for the things you cannot do from a
library:

- **`iqmq doctor`** — point it at a DSN and it tells you which driver answered,
  what that driver advertises about itself, what limits it declares, and which
  variant kinds are in force. It is the first thing to run when a deployment
  behaves unlike the documentation, and its output is what a driver bug report
  should carry.
- **`iqmq pub` / `iqmq sub`** — put a message in, take a message out, with
  settlement and confirmation stated rather than implied.
- **`iqmq tail`** — watch a topic, and be told plainly when watching it costs
  somebody else their messages.
- **`iqmq bench`** — see roughly how fast this machine talks to that broker.
- **`iqmq topology plan` / `apply`** — declare the topics and subscriptions a
  deployment needs, see what would change, and then make it so. `Open` never
  creates production topology ([concepts](../concepts/index.md)), so something has
  to, explicitly; this is it.
- **`iqmq bridge`** — move messages from one broker to another, with what the
  seam guarantees stated on every run rather than left to be assumed.

## Exit codes

A script branches on these, so they are a contract.

| Code | Meaning |
|---|---|
| 0 | success |
| 1 | the operation ran and did not succeed — the broker refused, a publication was not confirmed, a deadline passed with the work unfinished |
| 2 | the invocation could not be acted on — bad flags, a DSN that does not parse, a scheme no driver claims |
| 3 | the driver does not have a capability the command needs ([capabilities](../concepts/capabilities.md)) |

Exit 3 is separate from exit 1 on purpose: nothing a caller retries will change
it. `iqmq tail` against a work queue exits 3, and the message names the feature
and the level it read.

## Flags may follow positional arguments

```console
$ iqmq pub memory://?autocreate=true orders --header trace=abc 'hello'
```

Go's `flag` package stops parsing at the first non-flag argument, which would
make that invocation report "a DSN and a topic are required" — true of nothing
you typed. The CLI moves flags ahead of positionals before parsing, so a flag
works wherever you put it.

The one consequence: a positional that begins with `-` has to come after a `--`
terminator. In practice that is a `pub` body:

```console
$ iqmq pub memory://?autocreate=true orders -- '-starts-with-a-dash'
```

## `-o json` keeps stdout for JSON

Under `-o json` a command writes only JSON to stdout. `doctor`, `topology`,
`bridge` and `bench` write their reports there, and `sub` and `tail` write one
object per delivery. Everything else goes to stderr: `sub`'s summary, `tail`'s
capability lines, `bench`'s notes and the scrub's note below.

## Interrupting a command

The first Ctrl-C, or SIGTERM, cancels the run: the command stops, hands back
or settles what it holds as its section describes, and prints its summary. A
second Ctrl-C exits at once, with no summary. `pub --file -` reading a terminal
stops at the next Enter after the first Ctrl-C and publishes nothing, and so
does `topology --file -` at the next read.

A stopped run still completes what a broker already took: `pub` and `bridge`
flush what they published before the stop on a context of their own, for up to
10 seconds, and a `tail` removes the subscription it generated. A second Ctrl-C
cuts that short too.

`--timeout` ends a run the same way. `sub`, `tail` and `bridge` ask the run
before every fetch, so a stopped run fetches nothing more even when its source
always has a message ready, such as a queue that takes each nacked delivery
straight back. A broker may still answer the fetch that was under way, and
what it hands over then is not handled: `sub`, `tail` and a `bridge --dry-run`
settle it with `--on-stop`, and a `bridge` that publishes requeues it.

A `--timeout` is the deadline of the run, and the driver sees it on every call
the run makes on its context. A driver that sizes its own wait from the
caller's deadline waits no longer than that: the Kafka drivers wait for a
subscription's topic for their own `requesttimeout` (30 seconds by default) or
until the deadline, whichever comes first. A command whose own bound ended its run says
which bound it was, as in `stopped: the --timeout of 5s ran out` or
`iqmq sub: the --timeout of 5s ran out while opening kafka://broker:9092: …`,
where the driver's own error alone read like a Ctrl-C. The 10-second bounds on
`tail`'s read of the driver's capabilities, on the flush after a stop and on
`tail`'s removal of its subscription are named the same way when they run out.

Up to v1.1.4, on `redis://` the first Ctrl-C of a `sub`, `tail` or `bridge`
run with `--timeout` or `--idle` stopped it only when the blocking read under
way returned, up to the driver's block (`block=`, 5 seconds by default). Since
v1.1.5 it stops the run at once, unless the run's end is less than one block
and a second away; that read ends with the run anyway. A second Ctrl-C always
exits at once.

## Credentials never reach the terminal

This is a security property, not a convenience, and it is built in two layers
because neither is enough alone.

**Nothing in the CLI renders a DSN parameter or a configuration field itself.**
A target is rendered as scheme, user, endpoints and path — the password becomes
`redacted` and *every* query parameter is dropped, because the CLI cannot know
which of a driver's parameters is a credential and a list it maintained would be
wrong the moment a driver added one. A resolved configuration is rendered by the
driver's own `Config.String`, which [the security page](../security/index.md) makes the
driver's obligation and which each driver proves in its own tests.

The user, endpoints, path and parameter names are shown as they decode, except
that a control character, a byte that is not UTF-8 or a rune that does not
print is percent-encoded, as `dsn.Config.String` does. A username given as
`ops%0Aconfirmed` prints as `ops%0Aconfirmed`, so a DSN cannot start a line of
its own in a report. It used to print the newline.

**Everything the CLI prints then passes through a scrub** holding each credential
it can identify — the DSN's password, the value of every credential-named
parameter, the value of every credential-named environment variable. That layer
exists because the output also carries driver error strings, native client
messages and broker replies, none of which the CLI wrote. It matches each
credential in every spelling the output can give it: as written, percent-encoded,
and escaped the way `-o json` writes a string, so a password with `&` or `"` in
it is caught in a JSON report too. Credentials that overlap, such as a password
that is also the start of a token, are redacted together, so no part of either
is printed.

So:

```console
$ iqmq doctor 'sqs://AKIAEXAMPLE:wJalrXUtnFEMI@127.0.0.1:9324?region=elasticmq&sessiontoken=FQoGZ'
target
  dsn                   sqs://AKIAEXAMPLE:redacted@127.0.0.1:9324?<2 parameters, not shown>
  parameters            region sessiontoken=<redacted>
```

The environment is reported by **name and set/unset only**. There is nowhere in
the report for a variable's value to go.

A credential that is also an ordinary word is replaced *wherever it appears*,
which can over-redact: a broker whose password is `artemis` and whose profile is
also called `artemis` produces `profile=redacted`. That is the right trade — a
scrub that skipped short or dictionary-word secrets would be a hole with a
threshold on it — so the CLI **says** when it happened, counting the occurrences
it replaced and printing a note under the report. Under `-o json` the note goes
to stderr, with the rest of the prose.

The scrub holds back only the end of a write that could be the start of a
credential, until the next write shows whether it is. A record ends in a
newline, so a live `sub` or `tail` prints each delivery as it arrives.

Message bodies and headers are a separate question. `sub` and `tail` print the
**body** by default, because showing you the message is what you invoked them
for, and they do **not** print **headers** unless you pass `--headers` — a
bearer token in an `authorization` header is exactly what the specification is about.

## `doctor`

```console
$ iqmq doctor memory://?autocreate=true
```

`doctor` reports four different kinds of fact, and keeps them apart:

1. **The build** — this binary's version, platform, registered drivers and
   schemes, and the driver modules it *cannot* register with the reason. "The
   CLI cannot open it" and "iqmq has no such driver" are different facts.
2. **The target** — the redacted DSN, the driver that claimed the scheme, the
   configuration the driver parsed it into, and whether a connection and a ping
   succeeded.
3. **What the driver advertises** — every feature of the inventory with the
   level and scope *the driver claims*. This is **not probe evidence**. A
   conformance run verifying a claim is a separate fact, and
   the capability matrix renders six distinct states to
   keep advertised apart from verified. Nine features have no behavioural probe
   in any conformance run at all, so a driver advertising one cannot be held to
   it; `doctor` marks those rows `[never probed]` and names all nine in its own
   output rather than leaving them to be looked up.
4. **The variant kinds** — two lists, because they are two facts. The *build*
   list is every family's `Auto` binding, a generated constant chosen by a
   bake-off, with the **provisional** flag that says the campaign was not
   authoritative. The *target* list is the kind actually in force for this DSN,
   and says whether it came from the DSN or from the `Auto` binding.

`--no-connect` reports everything that needs no I/O. `-o json` is the form a
bug report should attach. `--drivers` reports the driver table alone.

## `pub`

```console
$ iqmq pub memory://?autocreate=true orders '{"id":1}'
$ iqmq pub kafka://localhost:9092 orders -H trace=abc -k customer-7 --file events.ndjson
$ iqmq pub sqs://key:secret@aws?region=eu-west-1 orders --confirm durable --receipt
```

Bodies come from positional arguments, or one per line of `--file` (`--file -`
for stdin), or as one whole message with `--no-lines`. `--batch` sends the lot
through `PublishBatch`, and a partly failed batch is reported **per message**:
index alignment ([author guide](../drivers/author-guide.md)) is what makes that possible,
and a batch result aligned with anything else is how a batch publish loses a
message silently. With `--receipt`, a partly failed batch still prints the
receipt of every message the broker accepted.

**Confirmation is explicit and the exit status honours it.** `--confirm durable`
asks for a durable boundary and fails at construction where the profile cannot
define one. A publication whose acceptance the broker never reported is **not** a
success: it is counted as `NOT CONFIRMED (acceptance unknown)` and the command
exits 1. That includes a failed `Flush`: `Publish` returning nil only means a
buffering driver admitted the message, and the failed `Flush` does not say
which admitted publication failed, so the run counts none of them confirmed.
A publication the broker took for some of the topic's subscriptions and
refused for the others (`mq.ErrPartial`, which the memory broker answers
under `FanoutIndependent`) is reported as `PARTIALLY ACCEPTED` and exits 1
too. It is not called refused, because the subscriptions that took it have it
and publishing it again duplicates it there.

A header is written `-H key=value`, with no colon or white space in the key.
Anything else, such as curl's `-H "Authorization: Bearer TOKEN"`, is refused
without being printed, because a header value can be a credential.

`--delay` requires `FeatureScheduledPublish`, `--ttl` requires
`FeatureMessageTTL`, `--priority` requires `FeaturePriority`, `--dedup-key`
requires `FeatureDeduplication` and `--receipt` requires `FeatureReceipts`.
Each is checked before the publisher is constructed, so the refusal names the
feature, exits 3 and arrives before the first message. A publication the driver
refuses as unsupported later, such as a `--delay` past the broker's longest,
exits 3 as well. The publication controls are folded and validated before a
connection is opened too, so `--priority 999` tells you about the priority and
not about the dial.

`--timeout` (30 seconds unless you say otherwise, 0 for no bound) covers the
whole run, reading the input included. A read it runs out on ends at the next
line, or at the end of the input, as an interrupt does, and nothing is
published. Give a slow producer a larger `--timeout`.

A `--timeout` or Ctrl-C that comes while `pub` works through its bodies stops
it before the next one, and `pub` says how many it did not publish; it does not
call them refused, because no broker refused them. What it had published is
still flushed, on a context detached from the stop and bounded at 10 seconds,
so a publication the broker took is counted confirmed rather than unknown. The
run exits 1.

A `--file` that does not exist, or cannot be opened, exits 2, as it does for
`topology`.

## `sub`

```console
$ iqmq sub memory://?autocreate=true orders billing --max 10
$ iqmq sub kafka://localhost:9092 orders workers --settle nack --nack-action dead-letter
$ iqmq sub nats://localhost:4222 orders workers --idle 5s --concurrency 4 -o json
```

Settlement is never implicit:

- `--settle ack|nack|reject|none` is what a handled delivery is settled with.
- `--on-stop ack|nack|reject|none` is what a delivery **still in flight when the
  run ends** is settled with, and it defaults to `nack`. `--max 1` with
  `--prefetch 10` gives you one delivery and returns nine, rather than holding
  them until their leases expire with nothing in the output saying so.
  That nack is a requeue whatever `--nack-action` says: `--nack-action` and
  `--nack-delay` apply to the deliveries `--settle nack` handled, and a drop or
  dead-letter would destroy messages the run never printed. The summary counts
  them apart, under `beyond-max:` for those past `--max` and `on-stop:` for
  those a run fetched as Ctrl-C or `--timeout` stopped it.
- Every disposition is counted and printed, and `abandoned` is not spelled the
  same as `acked`.

`--prefetch` is how many messages the driver may hold, 128 by default. What it
still holds when the run ends goes back to the broker, and that can count as a
delivery on RabbitMQ (quorum queues), SQS, Pub/Sub (with a dead-letter policy),
Redis and ActiveMQ. So on those a run with `--max` asks for no more than that
many at a time, unless you give `--prefetch`. Two brokers need a word more:

- A standard SQS queue is asked for up to ten messages whatever the prefetch.
  With a `--max` below ten the run asks for that many in each request, unless
  you give `--prefetch` or the DSN has `maxmessages`. A run with `--max 1` still
  takes about two messages more than it prints. On a queue with a
  `maxReceiveCount` of 3, several such runs can dead-letter a message that none
  of them printed, so print what you need in one run there.
- JetStream counts deliveries too, where the durable has a `MaxDeliver`. The
  default stays 128 there, because a durable the run creates keeps the run's
  prefetch for every later consumer. If the durable is already there, give
  `--prefetch` yourself.

The settlement flags are capability requirements, checked before the consumer is
opened: `--settle nack` needs `FeatureNack`, `--settle reject` needs
`FeatureDeadLetter` (it is `Nack(NackActionDeadLetter)` — the specification makes "destroy
this" explicit, so Reject is the dead-letter route and not a drop),
`--settle nack --nack-action dead-letter` is the same nack and needs both,
`--nack-delay` needs `FeatureDelayedRedelivery`, and `--start earliest` needs
`FeatureReplay`. A settlement the driver refuses as unsupported at run time
exits **3**, not 1, and says that no retry will change it.

A run that ends because `Receive` failed exits 1 and names the error, even when
the `--idle` timer ran out at the same moment. Only a `Receive` that ended
because its context did is an idle stop.

`FeatureReplay` is conditional on some drivers, and a conditional claim meets
the requirement, so the driver decides at open whether this subscription can
replay. On Pub/Sub, `--start earliest` on a subscription that does not exist
yet reads the topic's history only when the topic has message retention:
`topicretention=24h` in the DSN gives it to the topics `autocreate=true`
creates, and a topic given retention where it was provisioned works as it is.
The open then creates the subscription and seeks it back past the start of
the retention window, and for up to a minute while that seek settles the run
can receive a message twice. Without retention the open is refused and the run
exits 3, as it is over `drivers/gcppubsub/v1compat` up to v1.1.1, which cannot
read a topic's retention.
A subscription that already exists keeps its own position either way, and
`bridge --start earliest` behaves the same. The
[driver page](../drivers/gcppubsub.md) has the details.

Note that naming a dead-letter destination is not the same as having one: a
driver may refuse `reject` because the destination does not exist, and the
reference driver deliberately will not create it for you.

`--settle none` leaves everything unsettled, which makes `sub` a read-only probe
on a driver whose unsettled deliveries are redelivered. It is not free: an
unsettled delivery holds a prefetch slot, so such a run stops when it has filled
the window, and says so. `tail` stops the same way. A driver with no settlement
at all (`FeatureExplicitAck` unsupported, as on NATS Core) holds no slot, so
there the run goes on. On such a driver `--settle none` is the setting to use:
the default `ack`, or `nack` or `reject`, has nothing to settle, so each
settlement is refused with `mq.ErrNotSettleable` and the run exits 3.

## `tail`

```console
$ iqmq tail nats://localhost:4222 'orders.>'
```

`tail` starts at the latest message, takes a subscription of its own, and settles
nothing where the driver permits it.

Whether a topic can be tailed at all is **a fact about the broker**. `tail` reads
two capabilities before it opens anything:

| Capability | What it decides |
|---|---|
| `FeatureFanOut` | whether a subscription of tail's own receives a **copy**. Without it, every message tail takes is one a competing consumer does not get — so `tail` refuses with exit 3 unless `--consume` says that is wanted. |
| `FeatureAtLeastOnce` | whether an **unsettled** delivery comes back. Without it, and with explicit acknowledgement, a delivery tail does not settle is lost; `tail` says so and carries on. |

Several drivers cannot be tailed without consuming. That is a capability fact and
not a limitation of this tool, and the refusal quotes the feature and the level it
read so you can check it against the driver's page.

With no subscription given, as an argument or with `--subscription`, `tail` generates one,
`iqmq-tail-<nanoseconds>-<random hex>`, and removes it through the driver's `Admin` surface
once its consumer has closed, on a context of its own bounded at 10 seconds. A
subscription that is already gone counts as removed. On
a broker whose subscriptions outlive their consumers it would otherwise keep a
copy of every later message until somebody deleted it: an nsqd channel, a
Pulsar cursor, a Pub/Sub subscription, a RabbitMQ queue. A subscription you
name is never removed. Where the driver has no `Admin` surface (JetStream,
ActiveMQ Classic, the STOMP and RabbitMQ AMQP 1.0 drivers), where the removal
fails (Pulsar without `admin=`, nsqd without a reachable HTTP address, a
credential that may consume but not administer), or where a second Ctrl-C or a
killed process ends the run first, `tail` cannot remove it. That does not
change the exit status. A removal that fails or cannot be made is a note on
stderr naming the subscription, and the `subscription` line `tail` prints when
it starts names it in every case, so you can delete it on the broker.
On Artemis, the `activemq://` driver's consumer attaches to a subscription and
never creates one, so `tail` creates the one it generates through `Admin` before it
consumes and removes it as above; up to v1.1.4 every such `tail` failed at its
first fetch with "does not exist". Creating the subscription creates the topic's
address too when the broker has none, so a `tail` of a misspelt topic leaves
that address behind: `tail` removes subscriptions, not addresses. Its "created
the subscription" line says so whenever the topic had no subscription to show
the address was already there. A create that fails without the broker refusing
it, such as one whose reply is lost or that `--timeout` cuts off, may have
taken effect, so `tail` removes the subscription before it exits. A subscription you name there has to exist already. On
RabbitMQ, Pub/Sub and SNS/SQS a consumer creates its subscription only when
the DSN turns creation on (`declare=true` on RabbitMQ, `autocreate=true` on
the others), so without it a generated subscription is refused when the
consumer opens.
On JetStream, add `inactivethreshold=` to the DSN (`inactivethreshold=1h`, say)
and the server deletes tail's durable consumer that long after its last pull,
which covers a crash too ([driver page](../drivers/jetstream.md)). A driver with no durable subscriptions (NATS Core) keeps nothing to remove. On
SNS/SQS the removal unsubscribes the queue from the topic and leaves the queue,
which is that driver's `DeleteSubscription`.

## `bench`

```console
$ iqmq bench memory://?autocreate=true orders --messages 2000
$ iqmq bench memory://?autocreate=true orders --variants
$ iqmq bench kafka://localhost:9092 orders --trace /tmp/iqmq.trace
```

!!! warning "These figures are operational, not iqmq's budgets"

    `iqmq bench` measures *this* machine talking to *that* broker at the moment
    you ran it, alongside whatever else the host is doing. It prints that notice
    every time, and the JSON form carries `"source": "cli-operational"` and
    `"authoritative": false`.

    The [methodology](../performance/methodology.md) budgets come from the `benchmarks`
    module, under `hack/benchguard.sh` on a quiet host, with contention recorded
    and a run discarded when another benchmark touched the machine. `make gate`
    is what holds a change to them. Do not quote a `bench` number as iqmq's
    performance, and do not read two runs of it as a regression gate.

The output carries `GOMAXPROCS`, the CPU count and the host load average for
exactly that reason: a reader who cannot see the load cannot judge the number.

The publish latency percentiles are nearest-rank: p99 is the smallest latency
that at least 99% of the publications did not exceed, so the p99 of a hundred
publications is the 99th fastest and not the slowest. `--warmup N` publishes N
messages first and measures none of them. With `--subscription` they reach the
subscription too, ahead of the measured ones, so the drain takes them first and
neither counts nor times them, and it acknowledges no more than the run
published. A drain that ends before it has consumed every message the run
published (the arm's `--timeout` ran out, Ctrl-C, or `Receive` failed) is a
round trip that did not complete: it counts as a failure in the report and the
run exits 1, with a line on stderr saying how many arrived.

`--size` takes at most 1 GiB, `--batch` at most 10000 and `--concurrency` at
most 1000. Each sizes an allocation, and a larger value is refused with exit 2
before anything is opened. `--messages` sizes nothing: an arm that its
`--timeout` or Ctrl-C ends publishes nothing more, and counts what it did not
publish as failures.

**`--trace PATH`** turns on `runtime/trace`'s flight recorder for the whole run
and writes the window it still holds when the run ends. Read it with
`go tool trace`. It is the tool for "the first two hundred publications were fast
and then something stalled", which a summary line cannot show you.

**`--variants`** runs one arm per kind of every variant family the target selects
through its DSN, and prints a row per arm; **`-- `** sweeps one family
alone. `iqmq doctor` lists which families a target selects; a target that selects
none says so rather than running one arm and calling it a sweep.

A kind of a runtime-selectable family is not automatically reachable from a
connection string, and a sweep says which ones it could not measure. The
`custom` nack strategy needs a Go callback (`Config.Decide`), so
`nack=custom` is refused by both Kafka drivers: the family has four kinds and a
DSN can select three. `bench` prints the excluded kind with its reason before
the first arm runs, because three arms presented as a family comparison would be
a lie about what was measured. The memory driver is the special case: its DSN selects
kinds only *in bulk* — `engine=safe` pins every family at once to its
mutex-backed reference kind — so its sweep has two arms that each move nine
families, and it is labelled `engine` rather than a family id, because calling it
one would be a lie about what was measured.

## `topology`

```console
$ iqmq topology plan  memory://?autocreate=true --topic orders --subscription orders=billing
$ iqmq topology apply kafka://localhost:9092 -f topology.json
```

`Open` never creates production topology, which is why every other command in
this tool fails against a topic that does not exist. `topology apply` is the
explicit route for that ([concepts](../concepts/index.md)), over the portable
`Admin` surface — **Ensure operations only**. `DeleteTopic`,
`DeleteSubscription` and `Purge` are the destructive operations and no spec
this tool reads can reach them; `TestApplyNeverReachesADestructiveOperation`
counts the calls through a fake to prove it.

**`plan` performs no mutation.** It reads what exists and prints what apply
would do. `--no-connect` plans without opening anything, and then says so on
every row rather than presenting a guess as a reading.

The desired topology comes from flags, from a JSON file, or from both:

```json
{"version": 1,
 "topics": [{"name": "orders"}, {"name": "orders/dead"}],
 "subscriptions": [{"topic": "orders", "name": "billing"}]}
```

`"version"` is **required** — a format that accepts an unversioned file can
never introduce a version later without guessing which grammar an old file was
written in — and an **unknown field is refused**, applying the same strictness as
DSN parsing: a misspelled key that is silently ignored is a
deployment that quietly does not provision what its author wrote down. A file
is one JSON document, and anything after it but white space, a second document
or a stray `]` or `}`, is refused too.

`--timeout` (60 seconds unless you say otherwise, 0 for no bound) covers the
whole run, reading the spec included. A read it runs out on, or that a Ctrl-C
interrupts, ends at the next read, exits 1 and plans or applies nothing. The
default is above the 30 seconds the drivers' own request bounds mostly default
to, so with the defaults a driver's own answer arrives first: an `apply` of a
Kafka subscription on a topic that does not exist reports the driver's
`NotFound` after its `requesttimeout`, and not the `--timeout` running out.

A run the `--timeout` or a Ctrl-C ends while `plan` or `apply` reads the
broker exits 1 and says so (`the --timeout of 1m0s ran out while reading the
broker, so the plan is incomplete`), because its `unknown` rows are about the
run and not the broker; an `apply` then ensures nothing. One that ends an
Ensure or `apply`'s re-read names the object it was ensuring, or says the
re-read was cut short, and exits 1 too. A probe the driver cannot answer at
all (`ErrUnsupported`) is still `unknown` with exit 0.

A subscription on the command line is written `TOPIC=SUB`, because `=` is the
one byte a portable topic name cannot contain (the grammar is segments of
`ALPHA`/`DIGIT`/`.`/`_`/`-` joined by `/`), so the split is unambiguous for
every name this tool accepts.

### Three things it reports that nothing else does

**`apply` ensures and then RE-READS.** `EnsureTopic` returns nil whether it
created the topic or found one, so the call's own success is not evidence that
anything is there. Asking again is. An object that was ensured and is still
absent is reported as `ENSURED BUT NOT VISIBLE` and fails the run, because that
is a defect in the driver and not in the spec.

A topic is looked up in `ListTopics` by its portable name, and the drivers
list portable names: `snssqs://` and `gcppubsub://` take `Config.TopicPrefix`
(the DSN's path for `snssqs://`, `topicprefix=` for `gcppubsub://`) off and
undo their escapes. On every driver, a hierarchical
topic the listing does not name, but names with each `/` written as one other
byte, is `unknown`, not `absent`, and `ensured, not verifiable` after an
`apply`. `/` is the byte drivers write their own way, and a mapping that is not
one to one can list the topic only under another name: `sqs://` writes
`orders/eu` as the queue `orders-eu`, which `orders-eu` maps to as well, and
lists it as `orders-eu`. A hierarchical topic nothing like it is listed for is
`absent`, so a missing one still reads `create` and an invisible one still
fails the run. Earlier versions read every SNS topic under a DSN prefix or
holding `_` or `/`, every Pub/Sub topic under a prefix, and every SQS topic
holding `/` as absent, so `plan` asked to create a topic that existed and
`apply` failed with `ENSURED BUT NOT VISIBLE` on every run.

Two drivers list only part of what exists, and on them any topic the listing
does not name is `unknown` and, after an `apply`, `ensured, not verifiable`.
The report says so in its notes. `rabbitmq://` lists the exchanges the same
client declared, and every `iqmq` run is a new client. `activemq://` on
Artemis lists a topic once it has a subscription; under `addressing=queue`
every queue is a topic and its listing is whole. Up to v1.1.4 a `plan` on
RabbitMQ read every existing exchange as absent, and an `apply` on Artemis of
a topic with no subscription failed with `ENSURED BUT NOT VISIBLE` every time.

**A state nothing could read is `unknown`, not `absent`.** the specification's `Admin` has
no `ListSubscriptions`, so the only read-only question there is about a
subscription is `Stats`. A `CodeNotFound` answer is evidence of absence;
`ErrUnsupported` is evidence of nothing, and a plan that rendered the second as
the first would promise a creation it had no reason to believe was needed.

A `Stats` that answers with every figure unknown is evidence of nothing too.
`kafkago://` and Pulsar answer that, and no error, for a subscription that
does not exist, and both Kafka drivers do for a group with no position on the
topic (`kafka://` answers `NotFound` for a group nobody made). Taking it as
`present` made such a subscription `no-change` in a plan and `ensured` in the
re-read, where `ENSURED BUT NOT VISIBLE` could then never fire. It is
`unknown` now, with a detail that says why, and an `apply` of a Kafka
subscription reads `ensured` once its group has a position on the topic.
`ListTopics` does not decide a subscription's row, because some drivers list
only part of what exists: RabbitMQ lists only the exchanges the same process
declared.

**The two `Admin` facts are kept apart**, the way `doctor` keeps advertised
apart from verified: the level the driver claims for `FeatureAdmin`, and
whether `Client.Admin()` actually answered one. `doctor` can only ever report
the first; this command produces the second, so it can compare them — and a
disagreement either way round is a defect in the driver, printed as one.

An **unregistrable** target is reported with its reason rather than as absent:

```console
$ iqmq topology plan amqp10://host --topic orders
iqmq topology plan: amqp10://host: the scheme "amqp10" is claimed by
  github.com/iqhive/iqmq/drivers/amqp10, which this binary cannot register:
    the generic AMQP 1.0 core ships no Profile value, and its Register takes one; …
```

"No driver claims that scheme" and "a shipped module claims it and this binary
cannot register it" read the same to a user and mean entirely different things.
A scheme two modules claim — `nats://` and `natsjs://`, which
`drivers/natsunified` claims as well — reports which driver answered.

## `bridge`

```console
$ iqmq bridge natsjs://localhost:4222 orders bridge kafka://localhost:9092 mirror
$ iqmq bridge --dry-run memory://?autocreate=true orders bridge memory:// mirror
```

A bridge settles on two brokers that know nothing about each other, so nothing
can make the destination's acceptance and the source's acknowledgement one
atomic step. The order is fixed and it is the whole design:

    receive -> publish -> flush (CONFIRMED, not merely admitted) -> settle the source

so the guarantee is **at-least-once, with duplicates possible on the
destination**, and the command prints that sentence on every run. A crash, a
cancelled context or a broker that stops answering between the confirmation and
the source settlement leaves the source delivery unsettled: the source
redelivers a message the destination already has. The reverse order — settle,
then publish — loses messages instead, and that is the trade: a duplicate is
something a destination can be built to tolerate, a lost message is not. There
is no third order without a transaction spanning both brokers, which the specification does
not offer.

Two details of that order are easy to get wrong and both are load-bearing:

- **`Flush`, not just `Publish`.** `Publish` returning nil means the message
  was *admitted* to the driver, which for a buffering driver is not the same as
  accepted by the broker ([confirmation](../concepts/confirmation.md)). Settling the source
  against an admission is the same lost message as settling before publishing.
  A stop that lands between the two does not cut the `Flush` short: it runs on
  a context of its own, bounded at 10 seconds, so a message the destination
  took is settled on the source instead of going back to it as a duplicate.
- **Nack on every failure path.** A message the destination refused is a
  message the source still owes. `bridge` refuses to start against a source
  that cannot nack (`FeatureNack`, exit 3), because there the refusal of a
  publication would become a lost message.

The run counts what the guarantee cost, and the counters are the point:

| Counter | What it means |
|---|---|
| `moved` | confirmed on the destination **and** settled on the source: nothing outstanding |
| `publish-failed` | the destination did not take it; the source delivery was returned, so nothing is lost |
| `ambiguous` | the publication failed with the destination's acceptance **unknown** — every `Flush` failure is one, and so is a `Publish` failure the driver marked ambiguous. The destination may hold a message the source is about to redeliver |
| `partial` | the destination took the message for some of its subscriptions and refused it for the others (`mq.ErrPartial`). It counts as published and the source delivery is settled, because publishing it again would put a second copy on every subscription that took the first; the subscriptions that refused it do not have it, and the run exits 1 |
| `duplicate-risk` | the destination confirmed and the source would **not** settle. That message moved *and* will come again |
| `returned` | handed back unpublished: each delivery of a `--dry-run` with `--on-stop`; with a requeue, each one a run that publishes fetched after a failed publication or after it was stopped |
| `return-failed` | the source refused the settlement that hands a delivery back, so it stays with the run's consumer until its lease runs out; the run exits 1 |

`--max N` receives at most N deliveries. What the source driver holds beyond
them goes back unprinted, and `--prefetch` bounds it as it does for
[`sub`](#sub).

`--on-stop` is how a dry run hands each delivery back. It takes `nack` or
`none` there and refuses `ack` and `reject`, because a dry run must leave the
source as it was. With `none` each delivery keeps its prefetch slot until its
lease expires, so the dry run stops when it has filled the window and says so,
as `sub --settle none` does. A run that publishes does not use `--on-stop`:
what it fetched and did not publish, after a failed publication or because
Ctrl-C or `--timeout` stopped it, goes back with a requeue, since acking or
rejecting it would destroy a message the destination never received. It still
accepts the flag, so a script that passes one keeps working.

With `nack`, a requeue, a queue hands each returned message straight back, so
the dry run stops when the source hands out a message it has already returned:
it has then read every message it can reach without consuming one, and counts
each once. It knows a message again by the broker's offset or sequence (Kafka,
JetStream, Redis streams, the memory broker), with the message ids agreeing
where both deliveries carry one, or by its message id when the broker marks the
delivery as a redelivery, since two messages may carry one id. RabbitMQ's
sequence is its delivery tag, new on every delivery and starting again at 1 on
a new channel, so there a dry run knows a message again by its id; without ids
a reconnect, whose new channel reuses delivery tags, can end the dry run early.
A message
with no offset, no stable sequence and no id, such as one published to RabbitMQ
or SQS without a message id, is handed out again, and the dry run counts it
again until `--max`, `--timeout` or Ctrl-C ends it.

`received` is what the dry run could reach, which is not always the depth of
the subscription. A queue that puts a requeued message back ahead of the rest
hands the first window of messages out again before any behind it, so the dry
run stops after about one `--prefetch` window: the memory broker, with 300
messages waiting and `--prefetch 10`, reports `received 10`. A larger
`--prefetch` reads further.

A run that ends because the source's `Receive` failed exits 1, as `sub` does,
and its stop reason names the error.

`--start earliest` needs `FeatureReplay` on the source, as it does for `sub`,
and is refused (exit 3) without it. On a Pub/Sub source the claim is
conditional on topic message retention, so a new source subscription reads the
topic's history only when the source topic retains messages
(`topicretention=` in the source DSN for a topic the bridge creates); a source
topic without retention is refused at open rather than bridged from the
subscription's creation.

`--dedup-from id` asks the destination to suppress the duplicates by carrying
each source message's id as the publication's de-duplication key
([idempotency](../concepts/idempotency.md)). It requires `FeatureDeduplication` and refuses
without it — and it does not change the guarantee: the de-duplication *window*
belongs to the destination broker, so a redelivery that arrives after the window
has closed is a duplicate the destination accepts. A source delivery with no
message id gets no key, and those are counted as `unkeyed` rather than passed
over in silence.

The bridge is **single-flight by design**: one message is confirmed before the
next is received, so the destination sees the source's order wherever the source
delivers in order. A concurrent bridge would be faster and would reorder, and a
flag that silently reordered a stream somebody bridged *for* its order is not a
default worth offering. For the same reason a failed publication ends the run.
Its delivery, and every one fetched after it, goes back to the source with a
requeue whatever `--on-stop` says, so no later message reaches the destination
ahead of it. The run exits 1 and names the message that failed.

[`examples/bridge`](../examples/index.md) is the same pattern as a program, and
it produces the duplicate rather than describing it.

## `doctor` against a harness

`hack/doctor-harness.sh` runs `doctor` against the brokers
`conformance/suites.json` names, one container at a time, from the digests
`conformance/harness/images.lock` pins:

```console
$ hack/doctor-harness.sh list          # what can be reached, and what cannot
$ hack/doctor-harness.sh run nats      # start the broker, run doctor, remove it
```

The suite list is the single source of truth for which harnesses exist, so the
script has no list of its own. A suite entry carries a `doctor` recipe only once
somebody has run `doctor` against that broker and recorded what worked --
`make suites-check` refuses a recipe with no verification date -- and `list`
reports a suite without one as unreachable rather than guessing, so the absence
is visible instead of silent.

Seventeen of the twenty-two suites have a verified recipe and all seventeen pass.
The five that do not each have a different reason, and none of them is the CLI's:

| Suite | Why `doctor` has no recipe |
|---|---|
| `memory` | in-process. There is no container and `memory://` needs no address; `iqmq doctor memory://` works and is covered by the unit tests. |
| `natsunified` | its schemes are `nats://` and `natsjs://`, which the two profile drivers already claim, so this binary does not register it at all. `doctor --drivers` says so with the reason. |
| `goredis` | exports no `Register` by design: it is the second client library behind one capability table, and a connection string cannot choose between two client libraries. |
| `rabbitmq-delayed` | its image is **built** from `hack/images/rabbitmq-delayed/`, not pulled, so `conformance/harness/images.lock` pins no digest for it and the script will not start an image it cannot pin. |

The seventeen that pass cover **sixteen distinct driver profiles**: NATS Core,
Kafka (franz-go and kafka-go), NSQ, Pub/Sub (emulator), SQS standard, SQS FIFO,
SQS on LocalStack, SNS+SQS, Redis Streams, RabbitMQ over AMQP 0-9-1 and over
AMQP 1.0, ActiveMQ Artemis and Classic over AMQP 1.0, and both of them over
STOMP, plus Pulsar. Each one reports its own profile, its client library's
version and, where the broker tells it, the broker version.

## What the CLI could not express

The CLI is the first consumer of the DSN layer, the driver registry and the
capability model from outside the library's own tests, and a few things it
wanted are not there. They are recorded rather than worked around silently:

- **Not every shipped driver can be registered at once.**
  `drivers/natsunified` claims `nats://` and `natsjs://`, which `drivers/nats`
  and `drivers/jetstream` already claim, and `dsn.Registry.Register` treats a
  second claim as a conflict rather than a replacement — deliberately, since
  resolving it by import order is a decision nobody reading the program can see.
  The CLI registers the two profile drivers, so that `doctor` can name the
  profile that answered.
- **`drivers/amqp10`'s generic `amqp10://` scheme is not registrable from
  outside.** Its `Register` takes a `Profile`, and the module ships no generic
  `Profile` value, so a caller must author one in Go.
- **`drivers/gcppubsub/v1compat` and `drivers/redis/goredis` export no
  `Register`**, by design: each is the second client-library arm of a variant
  family behind one capability table, and one scheme cannot select between two
  client libraries.
- **`memory.Config` implements neither `String` nor `LogValue`**, the two
  renderings the specification asks a configuration for. It carries no credential, so nothing
  leaks; it does mean the CLI cannot render a memory configuration the uniform
  way it renders every other driver's, and reports the resolved engine kinds
  instead.

`doctor` reports the first three as unregistered **with the reason**, so the gap
is visible in the tool rather than only in this page.

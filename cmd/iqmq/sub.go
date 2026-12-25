package main

import (
	"cmp"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/drivers/snssqs"
	"github.com/iqhive/iqmq/drivers/sqs"
	"github.com/iqhive/iqmq/dsn"
)

const subUsage = `usage: iqmq sub [flags] <dsn> <topic> <subscription>

Consume from a subscription, print each delivery and settle it explicitly.

Settlement is never implicit. --settle says what a delivery is settled with,
--on-stop says what an in-flight delivery is settled with when the run ends,
and both counts are reported: a run that abandoned four messages says so, and
"abandoned" is not spelled the same as "acknowledged".

flags:
      --max N            stop after N deliveries (0 = until interrupted)
      --timeout DURATION stop after DURATION (0 = no bound)
      --idle DURATION    stop after DURATION with no delivery (default 0)
      --concurrency N    settle and print on N goroutines (default 1)
      --prefetch N       how many messages the driver may hold (default 128;
                         on RabbitMQ, SQS, Pub/Sub, Redis and ActiveMQ the
                         --max if it is less)
      --start POSITION   latest|earliest, for a subscription with no position
      --ack-deadline D   ask for this lease duration
      --settle ACTION    ack|nack|reject|none (default ack)
      --nack-delay D     with --settle nack, delay the redelivery
      --nack-action A    requeue|drop|dead-letter, with --settle nack
      --on-stop ACTION   ack|nack|reject|none for a delivery still in flight
                         when the run ends (default nack). Its nack is a
                         requeue whatever --nack-action says.
  -o, --output text|json output format (default text)
      --headers print the message headers (off by default)
      --no-body          do not print the message body
      --base64           print the body as base64
      --meta             print the broker metadata (partition, offset, lease)

--settle none leaves every delivery unsettled, which is what makes sub a
read-only probe on a driver whose unsettled deliveries are redelivered. It is
not free: an unsettled delivery holds a prefetch slot, so a run with --settle
none stops when it has filled the prefetch window and says why. A driver with
no settlement at all (FeatureExplicitAck unsupported) holds no slot, so there
the run goes on.
`

// settleAction is what one delivery is settled with.
type settleAction uint8

// The settlement actions.
const (
	// settleAck is a positive settlement.
	settleAck settleAction = iota
	// settleNack is a negative settlement.
	settleNack
	// settleReject discards without redelivery.
	settleReject
	// settleNone leaves the delivery unsettled.
	settleNone
)

// String returns the action's own spelling, which is what the report and the
// --settle flag both use.
func (s settleAction) String() string {
	switch s {
	case settleAck:
		return "ack"
	case settleNack:
		return "nack"
	case settleReject:
		return "reject"
	case settleNone:
		return "none"
	default:
		return "settleAction(?)"
	}
}

// parseSettle maps a flag value to an action.
func parseSettle(flagName, s string) (settleAction, error) {
	switch s {
	case "ack":
		return settleAck, nil
	case "nack":
		return settleNack, nil
	case "reject":
		return settleReject, nil
	case "none", "":
		return settleNone, nil
	default:
		return 0, errors.New(flagName + " takes ack, nack, reject or none, not " + quote(s))
	}
}

// parseNackAction maps a flag value to the nack option.
func parseNackAction(s string) ([]mq.NackOption, error) {
	switch s {
	case "", "requeue":
		return []mq.NackOption{mq.NackRequeue()}, nil
	case "drop":
		return []mq.NackOption{mq.NackDrop()}, nil
	case "dead-letter":
		return []mq.NackOption{mq.NackDeadLetter()}, nil
	default:
		return nil, errors.New("--nack-action takes requeue, drop or dead-letter, not " + quote(s))
	}
}

// parseStart maps a flag value to the start position. Only the two
// portable forms are offered: a time or a sequence needs FeatureSeekByTime or
// FeatureSeekBySequence, and a CLI flag that silently failed on most drivers
// would be worse than not having it.
func parseStart(s string) (mq.StartPosition, error) {
	switch s {
	case "", "latest":
		return mq.StartLatest(), nil
	case "earliest":
		return mq.StartEarliest(), nil
	default:
		return mq.StartPosition{}, errors.New("--start takes latest or earliest, not " + quote(s))
	}
}

// consumeOptions are one sub or tail invocation's controls.
type consumeOptions struct {
	maxN        int
	timeout     time.Duration
	idle        time.Duration
	concurrency int
	prefetch    int
	start       string
	ackDeadline time.Duration
	settle      settleAction
	nackDelay   time.Duration
	nackOpts    []mq.NackOption
	// nackDeadLetter records --nack-action dead-letter, which needs
	// FeatureDeadLetter as --settle reject does.
	nackDeadLetter bool
	onStop         settleAction
	render         renderOptions
	// removeSubscription says the subscription is one tail generated, which
	// the run removes once its consumer has closed.
	removeSubscription bool
	// ensureSubscription says the run creates that subscription through
	// Admin before it consumes, because the driver's consumer only attaches
	// (driverEntry.tailEnsures).
	ensureSubscription bool
}

// consumeResult is what a run did, which is what its last line reports.
type consumeResult struct {
	received int
	settled  map[string]int
	failures int
	// unsupported records that a settlement was refused because the driver
	// does not have the capability, which is exit 3 and not exit 1: nothing
	// the caller retries will change it. It is tracked separately from
	// failures because "the broker said no" and "this broker cannot do that
	// at all" are different answers.
	unsupported bool
	stopReason  string
}

// cmdSub is the sub subcommand.
func cmdSub(e *cliEnv, args []string) int {
	fs := newFlagSet("sub", e)
	var (
		o          consumeOptions
		settleStr  = fs.String("settle", "ack", "ack, nack, reject or none")
		onStopStr  = fs.String("on-stop", "nack", "ack, nack, reject or none for an in-flight delivery")
		nackAction = fs.String("nack-action", "requeue", "requeue, drop or dead-letter")
		output     = fs.String("o", "text", "output format: text or json")
		outputL    = fs.String("output", "", "output format: text or json")
		noBody     = fs.Bool("no-body", false, "do not print the message body")
	)
	fs.IntVar(&o.maxN, "max", 0, "stop after N deliveries")
	fs.DurationVar(&o.timeout, "timeout", 0, "stop after DURATION")
	fs.DurationVar(&o.idle, "idle", 0, "stop after DURATION with no delivery")
	fs.IntVar(&o.concurrency, "concurrency", 1, "settle and print on N goroutines")
	fs.IntVar(&o.prefetch, "prefetch", 0, "how many messages the driver may hold")
	fs.StringVar(&o.start, "start", "latest", "latest or earliest")
	fs.DurationVar(&o.ackDeadline, "ack-deadline", 0, "ask for this lease duration")
	fs.DurationVar(&o.nackDelay, "nack-delay", 0, "delay the redelivery")
	fs.BoolVar(&o.render.headers, "headers", false, "print the message headers")
	fs.BoolVar(&o.render.base64, "base64", false, "print the body as base64")
	fs.BoolVar(&o.render.meta, "meta", false, "print the broker metadata")
	if code := parseFlags(fs, e, args, subUsage); code >= 0 {
		return code
	}
	if fs.NArg() != 3 {
		_, _ = io.WriteString(e.stderr, "iqmq sub: a DSN, a topic and a subscription are required\n"+subUsage)
		return exitUsage
	}
	if code := o.finish(e, *settleStr, *onStopStr, *nackAction, *output, *outputL, *noBody); code >= 0 {
		return code
	}
	e, flush := e.scrubbed(o.render.json, fs.Arg(0))
	defer flush()
	return e.consume(&o, "sub", fs.Arg(0), fs.Arg(1), fs.Arg(2))
}

// finish validates the string-valued flags and fills in the derived fields.
func (o *consumeOptions) finish(e *cliEnv, settleStr, onStopStr, nackAction, output, outputL string, noBody bool) int {
	bad := func(err error) int {
		_, _ = io.WriteString(e.stderr, "iqmq: "+err.Error()+"\n")
		return exitUsage
	}
	var err error
	if o.settle, err = parseSettle("--settle", settleStr); err != nil {
		return bad(err)
	}
	if o.onStop, err = parseSettle("--on-stop", onStopStr); err != nil {
		return bad(err)
	}
	if o.nackOpts, err = parseNackAction(nackAction); err != nil {
		return bad(err)
	}
	o.nackDeadLetter = nackAction == "dead-letter"
	if o.nackDelay > 0 {
		o.nackOpts = append(o.nackOpts, mq.NackDelay(o.nackDelay))
	}
	if _, err = parseStart(o.start); err != nil {
		return bad(err)
	}
	format := output
	if outputL != "" {
		format = outputL
	}
	switch format {
	case "text":
	case "json":
		o.render.json = true
	default:
		return bad(errors.New("--output takes text or json, not " + quote(format)))
	}
	o.render.body = !noBody
	if o.concurrency < 1 {
		return bad(errors.New("--concurrency takes at least 1"))
	}
	if o.maxN < 0 {
		return bad(errors.New("--max takes a non-negative count"))
	}
	return -1
}

// requirements are the capabilities this invocation's flags need.
//
// They are checked before the source is opened, so an invocation that cannot
// work fails at construction with the feature NAMED, rather than at the first
// delivery with a bare "unsupported". Every one of these was found by running
// the command: `--settle reject` is Nack(DeadLetter) and needs a dead-letter
// destination, `--start earliest` needs a retained log, and neither said so
// until the settlement or the open refused. `--settle nack --nack-action
// dead-letter` is the same Nack(DeadLetter) as reject, and asked only for
// FeatureNack, so it took a delivery its first settlement then refused.
func (o *consumeOptions) requirements() []mq.Requirement {
	var reqs []mq.Requirement
	switch o.settle {
	case settleNack:
		reqs = append(reqs, mq.RequireAtLeast(mq.FeatureNack, mq.Conditional))
		if o.nackDeadLetter {
			reqs = append(reqs, mq.RequireAtLeast(mq.FeatureDeadLetter, mq.Conditional))
		}
	case settleReject:
		// Reject is Nack(NackActionDeadLetter): the specification makes "destroy this"
		// explicit, so Reject is the dead-letter route and not a drop.
		reqs = append(reqs, mq.RequireAtLeast(mq.FeatureDeadLetter, mq.Conditional))
	case settleAck, settleNone:
	}
	if o.nackDelay > 0 {
		reqs = append(reqs, mq.RequireAtLeast(mq.FeatureDelayedRedelivery, mq.Conditional))
	}
	if o.start == "earliest" {
		reqs = append(reqs, mq.RequireAtLeast(mq.FeatureReplay, mq.Conditional))
	}
	return reqs
}

// consume is the body of both `sub` and `tail`. e's streams are already
// scrubbed: each command scrubs once, before anything can name the target, and
// tail writes its own lines before it gets here. A second scrub inside the
// first printed a second note, and the outer one redacted the inner note's
// example.
func (e *cliEnv) consume(o *consumeOptions, cmd, target, topic, sub string) int {
	out := e.stdout
	// prose is where everything that is not a delivery goes. Under -o json
	// that is stderr, so a reader parsing stdout gets the rows alone.
	prose := out
	if o.render.json {
		prose = e.stderr
	}
	if isEphemeral(target) {
		_, _ = io.WriteString(prose, ephemeralNote)
	}

	ctx, cancel, _ := e.expiring(e.ctx, o.timeout, timeoutBound(o.timeout))
	defer cancel()
	client, code := e.open(ctx, cmd, receiveSizeFor(target, o.prefetch, o.maxN))
	if code >= 0 {
		return code
	}
	defer func() { _ = client.Close() }()

	start, err := parseStart(o.start)
	if err != nil {
		return fail(e, cmd, err)
	}
	o.prefetch = prefetchFor(target, o.prefetch, o.maxN)
	cfg := mq.ConsumerConfig{
		Topic: topic, Subscription: sub, Start: start,
		Prefetch: o.prefetch, AckDeadline: o.ackDeadline,
		Requirements: o.requirements(),
	}
	if o.ensureSubscription {
		if code := e.ensureOwnSubscription(ctx, prose, client, cmd, topic, sub); code >= 0 {
			return code
		}
	}
	con, err := client.Consumer(ctx, cfg)
	if err != nil {
		if o.ensureSubscription {
			e.removeOwnSubscription(prose, client, cmd, topic, sub, true)
		}
		return fail(e, cmd, ranOutWhile(ctx, "opening the consumer", err))
	}
	defer func() { _ = con.Close() }()

	// A delivery left unsettled keeps its prefetch slot until its lease
	// expires, so a run that settles nothing can hold only one window of
	// them. A driver with no settlement holds nothing, and has no window.
	window := 0
	if o.settle == settleNone && client.Capabilities().Support(mq.FeatureExplicitAck).Level != mq.Unsupported {
		window = cmp.Or(o.prefetch, mq.DefaultPrefetch)
	}
	res := e.receiveLoop(ctx, out, con, o, window)

	// the graceful close: the consumer drains what it has admitted and
	// the client closes its children. It is bounded by the same context, so
	// an interrupted run does not hang on a broker that stopped answering.
	if err := con.Shutdown(ctx); err != nil && !errors.Is(err, context.Canceled) {
		_, _ = io.WriteString(e.stderr, "iqmq "+cmd+": shutdown: "+err.Error()+"\n")
	}
	writeConsumeResult(prose, &res)
	if o.removeSubscription {
		_ = con.Close()
		e.removeOwnSubscription(prose, client, cmd, topic, sub, true)
	}
	switch {
	case res.unsupported:
		return exitUnsupported
	case res.failures > 0:
		return exitFailure
	}
	return exitOK
}

// ensureOwnSubscription creates the subscription a run generated, on a
// driver whose consumer attaches to a subscription and never creates one
// (driverEntry.tailEnsures). Without it every tail there failed at its first
// fetch with "does not exist", and then said it had removed a subscription
// nothing created. It returns an exit code when the run cannot go on, and -1
// when it can.
//
// A create that fails without the broker having refused it (its reply was
// lost, or --timeout or Ctrl-C ended the wait for it) may have happened, so
// the subscription is removed before the run ends (see mayHaveCreated). The
// name is this run's own, so there is nothing else the removal could reach.
//
// Ensuring a subscription ensures its topic too, so a tail of a misspelt
// topic creates that topic and leaves it: tail removes the subscription, not
// the topic. Admin cannot say whether the Ensure created the topic, and the
// listing of the one driver here names a topic only once it has a
// subscription, so the line says so unless the listing showed the topic first.
func (e *cliEnv) ensureOwnSubscription(
	ctx context.Context, prose io.Writer, client *mq.Client, cmd, topic, sub string,
) int {
	admin, err := client.Admin()
	listed := false
	if err == nil {
		for name, lerr := range admin.ListTopics(ctx) {
			if lerr != nil || name == topic {
				listed = lerr == nil
				break
			}
		}
		err = admin.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: topic, Name: sub})
	}
	if err != nil {
		code := fail(e, cmd, ranOutWhile(ctx, "creating the subscription "+sub, err))
		if admin != nil && mayHaveCreated(ctx, err) {
			//nolint:contextcheck // the run may be over, so the removal takes a bounded context of its own
			e.removeOwnSubscription(prose, client, cmd, topic, sub, false)
		}
		return code
	}
	line := "created the subscription " + sub
	if !listed {
		line += ", and the topic " + topic + " if the broker had none (tail does not remove a topic)"
	}
	_, _ = io.WriteString(prose, line+"\n")
	return -1
}

// mayHaveCreated reports whether a failed create may have taken effect on the
// broker all the same: the failure is ambiguous, the run ended while the
// create was waiting, or the failure is of the connection or of no known kind
// rather than the broker's refusal. A driver need not mark an administrative
// failure ambiguous, so the flag alone does not decide it.
func mayHaveCreated(ctx context.Context, err error) bool {
	if ctx.Err() != nil || mq.IsAmbiguous(err) {
		return true
	}
	switch mq.CodeOf(err) {
	case mq.CodeUnknown, mq.CodeUnavailable, mq.CodeDeadlineExceeded, mq.CodeCanceled, mq.CodeClosed:
		return true
	default:
		return false
	}
}

// removeBound bounds the removal of the subscription tail generated.
const removeBound = 10 * time.Second

// removeOwnSubscription removes the subscription a run generated, once its
// consumer has closed and before its client does.
//
// The name is never used again, and on a broker whose subscriptions outlive
// their consumers (FeatureDurableSubscriptions) the subscription would keep a
// copy of every later message for good: an nsqd channel, a Pulsar cursor, a
// Pub/Sub subscription, a RabbitMQ queue. A driver without fan-out has no
// subscription of tail's own to remove, and one without durable subscriptions
// keeps nothing once the consumer has gone.
//
// It runs on a context detached from the run, because a tail usually ends with
// Ctrl-C or --timeout, and bounded by removeBound; a second Ctrl-C ends the
// process at once (see run). A removal that cannot happen is said, with the
// subscription's name, and does not fail the run: the watch itself worked.
//
// created is false when the run does not know that the subscription exists,
// because the create that would have made it failed with its outcome unknown.
// The lines then claim no more than that.
func (e *cliEnv) removeOwnSubscription(
	prose io.Writer, client *mq.Client, cmd, topic, sub string, created bool,
) {
	caps := client.Capabilities()
	if caps.Support(mq.FeatureFanOut).Level == mq.Unsupported ||
		caps.Support(mq.FeatureDurableSubscriptions).Level == mq.Unsupported {
		return
	}
	admin, err := client.Admin()
	if err == nil {
		ctx, cancel := e.deadline(context.WithoutCancel(e.ctx), removeBound,
			"the "+removeBound.String()+" bound on the removal")
		err = ranOutWhile(ctx, "", admin.DeleteSubscription(ctx, topic, sub))
		cancel()
		// Already gone is removed: a broker that drops a subscription when
		// its last consumer leaves (an nsqd ephemeral channel) answers the
		// delete with not found, as nsqd does with 404 CHANNEL_NOT_FOUND,
		// and the NOTE then said a subscription nobody had was left behind.
		if mq.CodeOf(err) == mq.CodeNotFound {
			line := "the subscription " + sub + " was already gone\n"
			if !created {
				line = "the subscription " + sub + " was not created\n"
			}
			_, _ = io.WriteString(prose, line)
			return
		}
	}
	if err != nil {
		made := " this run created: "
		if !created {
			made = " this run may have created: "
		}
		_, _ = io.WriteString(e.stderr, "iqmq "+cmd+": NOTE: could not remove the subscription "+sub+
			made+err.Error()+"\n  a subscription that outlives its consumers keeps a copy "+
			"of every later message until it is deleted on the broker\n")
		return
	}
	line := "removed the subscription " + sub + "\n"
	if !created {
		// A delete of a subscription that is not there succeeds on some
		// brokers (Artemis), so this does not say there was one.
		line = "removed the subscription " + sub + " in case the broker had created it\n"
	}
	_, _ = io.WriteString(prose, line)
}

// prefetchFor is the prefetch a run opens its consumer with: --prefetch when it
// is given, and otherwise --max, when that is less than the default and target's
// broker may count a message given back (driverEntry.countsReturns).
//
// The default is 128, so `sub --max 1` took 128 messages, handled one and gave 127
// back, and after some twenty such runs a RabbitMQ quorum queue dropped messages
// nobody had seen. On SQS the prefetch is not enough ([receiveSizeFor]).
func prefetchFor(target string, prefetch, maxN int) int {
	if prefetch != 0 || maxN == 0 {
		return prefetch
	}
	scheme, err := dsn.Scheme(target)
	if err != nil {
		return prefetch
	}
	if d, ok := entryForScheme(scheme); !ok || !d.countsReturns {
		return prefetch
	}
	return min(maxN, mq.DefaultPrefetch)
}

// receiveSizeFor is the DSN a run opens its source with: target, and for SQS with
// a --max below ten maxmessages=--max as well. A request to a standard queue asks
// for ten messages whatever the prefetch, and each message in the answer counts
// towards the queue's maxReceiveCount, handled or not. A DSN that has maxmessages
// keeps its own, and a run with --prefetch keeps the driver's default.
func receiveSizeFor(target string, prefetch, maxN int) string {
	cfg, err := dsn.Parse(target)
	if err != nil || (cfg.Scheme != sqs.Scheme && cfg.Scheme != snssqs.Scheme) ||
		prefetch != 0 || maxN == 0 || maxN >= sqs.MaxBatchEntries || cfg.Params.Has("maxmessages") {
		return target
	}
	sep := "?"
	if strings.Contains(target, "?") {
		sep = "&"
	}
	return target + sep + "maxmessages=" + itoa(maxN)
}

// receiveLoop is the fetch-print-settle loop.
//
// The deterministic part of shutdown lives here: when the run stops -- because
// --max was reached part-way through a fetched batch, or because the context
// was cancelled -- every delivery that was fetched and not yet handled is
// settled with --on-stop and counted separately, under "beyond-max:" or
// "on-stop:". The context is asked before every fetch and every delivery, so a
// stopped run fetches nothing more, and a delivery a fetch on the done
// context still returned is one of those. A delivery fetched and then
// dropped on the floor is a message held until its lease expires and nothing
// in the output that says so, which is the shape of bug exists to make
// impossible to write by accident.
//
// window is how many deliveries the run may leave unsettled, or 0 for no
// bound. The run fetches no more than the window has left and stops once it is
// full, rather than waiting on a driver that delivers nothing more until a
// lease expires.
func (e *cliEnv) receiveLoop(
	ctx context.Context, out io.Writer, con *mq.ConsumerHandle, o *consumeOptions, window int,
) consumeResult {
	res := consumeResult{settled: map[string]int{}}
	// The fetch is bounded by --prefetch and NOT by --max, which are two
	// different things: one Receive is one round trip, and asking for one
	// message at a time because --max is 1 would make N round trips for N
	// messages. --max bounds what is HANDLED. The surplus of a batch that
	// crosses it is settled with --on-stop and counted, which is the whole
	// reason that flag exists.
	//
	// Capping the slice at --max would also not reduce what is taken from the
	// broker: prefetch is the DRIVER's buffer, so the messages are already in
	// flight either way. Capping would only hide them from this loop and
	// leave them to Close, which reports nothing. What does reduce it is a
	// smaller prefetch, and prefetchFor asks for one where it matters.
	batch := o.prefetch
	if batch <= 0 {
		batch = mq.DefaultPrefetch
	}
	dst := make([]mq.Delivery, batch)

	var mu sync.Mutex
	// settleAndPrint captures the delivery, settles it, then prints it with
	// what it was settled as. The capture is what makes that order legal: the specification
	// borrows the body until settlement, so the line cannot be built from a
	// delivery that has already been settled.
	//
	// bucket prefixes the counter name, which is how a delivery settled because
	// the run ended is counted apart from one settled because it was handled.
	settleAndPrint := func(n int, d *mq.Delivery, action settleAction, nackOpts []mq.NackOption, bucket string) {
		c := capture(d)
		what, err := settleDelivery(d, action, nackOpts)
		mu.Lock()
		defer mu.Unlock()
		if err != nil {
			res.failures++
			note := ""
			// A source with no settlement at all (NATS Core) answers
			// CodeNotSettleable, which codeFor and bridge read as the
			// capability it is.
			if code := mq.CodeOf(err); code == mq.CodeUnsupported || code == mq.CodeNotSettleable {
				res.unsupported = true
				note = "\n  this driver does not have the capability that settlement needs; " +
					"it is a fact about the broker and no retry changes it.\n" +
					"  \"iqmq doctor <dsn>\" reports what it does advertise."
			}
			_, _ = io.WriteString(e.stderr, "iqmq: settling delivery "+itoa(n)+" with "+
				action.String()+": "+err.Error()+note+"\n")
			what = action.String() + "-failed"
		}
		res.settled[bucket+what]++
		if n > 0 {
			renderCaptured(out, n, &c, what, &o.render)
		}
	}

	limit := newInFlight(o.concurrency)

	for {
		if o.maxN > 0 && res.received >= o.maxN {
			res.stopReason = "the --max count was reached"
			break
		}
		// The run's own context is asked before every fetch, and not only
		// through Receive's error: a Receive on a done context may still
		// return what is ready, and a source that always has a delivery
		// ready (a queue handing each nacked one straight back, a backlog)
		// never failed, so --timeout and the first Ctrl-C were never heard.
		if ctx.Err() != nil {
			res.stopReason = whatEnded(ctx, stoppedReason)
			break
		}
		fetch := dst
		if window > 0 {
			fetch = dst[:min(len(dst), window-res.received)]
		}
		rctx, rcancel, idleExpired := e.expiring(ctx, o.idle, "the --idle of "+o.idle.String())
		n, err := con.Receive(rctx, fetch)
		e.awaitDueBound(rctx, err)
		rcancel()
		if n > 0 {
			// Everything fetched is accounted for, including the tail of a
			// batch that crosses --max: those deliveries were taken from the
			// broker and have to be given back with the --on-stop disposition
			// rather than held until their leases expire.
			take := n
			if o.maxN > 0 && res.received+take > o.maxN {
				take = o.maxN - res.received
			}
			var wg sync.WaitGroup
			handled := 0
			for i := range take {
				// A run stopped part-way through a batch handles no more of
				// it: the rest is settled with --on-stop below.
				if ctx.Err() != nil {
					break
				}
				handled++
				res.received++
				seq := res.received
				d := &dst[i]
				wg.Add(1)
				limit.enter()
				go func() {
					defer wg.Done()
					defer limit.leave()
					settleAndPrint(seq, d, o.settle, o.nackOpts, "")
				}()
			}
			// The batch is finished before the next fetch: Receive refills
			// dst, so a worker still holding &dst[i] would be settling the
			// delivery that replaced its own. Concurrency is therefore within
			// a batch, which is where the settlement round trips are.
			wg.Wait()
			// --nack-action and --nack-delay say how a handled delivery is
			// nacked. The rest was never printed, so an --on-stop nack
			// requeues it as bridge does: dropping or dead-lettering it would
			// destroy messages nobody saw.
			bucket := "on-stop:"
			if handled == take {
				bucket = "beyond-max:"
			}
			for i := handled; i < n; i++ {
				settleAndPrint(0, &dst[i], o.onStop, []mq.NackOption{mq.NackRequeue()}, bucket)
			}
		}
		if err != nil {
			var failed bool
			res.stopReason, failed = receiveStop(ctx, err, idleExpired(), o.idle)
			if failed {
				res.failures++
			}
			break
		}
		if o.maxN > 0 && res.received >= o.maxN {
			res.stopReason = "the --max count was reached"
			break
		}
		if ctx.Err() != nil {
			res.stopReason = whatEnded(ctx, stoppedReason)
			break
		}
		if window > 0 && res.received >= window {
			res.stopReason = "the prefetch window is full: " + itoa(window) + " unsettled " +
				"deliveries hold every slot until their leases expire (a larger --prefetch takes more)"
			break
		}
	}
	return res
}

// stoppedReason is the stop reason of a run its context ended without one of
// its own bounds: the first Ctrl-C.
const stoppedReason = "the run was stopped"

// stoppedBy reports whether err is a Receive ending because its context did,
// which is a stop and not a failure. A driver that reports it under a code of
// its own (CodeCanceled or CodeDeadlineExceeded) without wrapping the context's
// error is read the same way.
func stoppedBy(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	code := mq.CodeOf(err)
	return code == mq.CodeCanceled || code == mq.CodeDeadlineExceeded
}

// receiveStop is the stop reason for a Receive that failed with err, and
// whether the run failed. run is the run's context and idleExpired whether
// the --idle timer ended the Receive.
//
// What Receive answered is read before the idle timer is asked. A Receive that
// failed for a reason of its own as the timer fired was otherwise reported as
// an idle stop with exit 0, and the failure was lost. A stop needs both a
// Receive that ended because its context did and a context that did end: a
// driver's own deadline, CodeDeadlineExceeded with neither context done, is a
// failure.
func receiveStop(run context.Context, err error, idleExpired bool, idle time.Duration) (string, bool) {
	switch {
	case !stoppedBy(err) || run.Err() == nil && !idleExpired:
		return "Receive failed: " + err.Error(), true
	case idleExpired:
		return "no delivery for " + idle.String(), false
	default:
		return whatEnded(run, stoppedReason), false
	}
}

// settleDelivery settles one delivery and returns the word the report counts
// it under.
//
// "abandoned" is the word for a delivery left unsettled on purpose. It is not
// a synonym for acknowledged and it is not a synonym for failed: the broker
// will redeliver it when the lease expires, and a reader of the output has to
// be able to see that this run did not consume it.
func settleDelivery(d *mq.Delivery, action settleAction, nackOpts []mq.NackOption) (string, error) {
	switch action {
	case settleAck:
		return "acked", d.Ack()
	case settleNack:
		return "nacked", d.Nack(nackOpts...)
	case settleReject:
		return "rejected", d.Reject()
	case settleNone:
		return "abandoned", nil
	default:
		return "abandoned", nil
	}
}

// writeConsumeResult prints the run's summary.
func writeConsumeResult(w io.Writer, res *consumeResult) {
	var b []byte
	b = append(b, "received "...)
	b = append(b, itoa(res.received)...)
	for _, k := range sortedStrings(keysOf(res.settled)) {
		if res.settled[k] == 0 {
			continue
		}
		b = append(b, ' ')
		b = append(b, k...)
		b = append(b, ' ')
		b = append(b, itoa(res.settled[k])...)
	}
	if res.stopReason != "" {
		b = append(b, "\nstopped: "...)
		b = append(b, res.stopReason...)
	}
	b = append(b, '\n')
	_, _ = w.Write(b)
}

// keysOf returns a map's keys.
func keysOf(m map[string]int) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

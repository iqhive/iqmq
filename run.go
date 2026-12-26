package iqmq

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/iqhive/iqmq/internal/clock"
	"github.com/iqhive/iqmq/internal/dispatch"
	"github.com/iqhive/iqmq/internal/errcode"
	"github.com/iqhive/iqmq/internal/leasectx"
	"github.com/iqhive/iqmq/internal/lifecycle"
	"github.com/iqhive/iqmq/internal/settlement"
)

// DefaultDrainTimeout is how long a shutting-down runner waits for the
// handlers already in flight before it cancels their context.
const DefaultDrainTimeout = 30 * time.Second

// FailurePolicy is what becomes of a message whose attempts are exhausted
//
// The zero value is FailureDefault, which is the provisional safe
// default: dead-letter when an explicit dead-letter topic was configured, and
// otherwise halt. Neither branch drops a message, and FailureSkip — the one
// that does — is never reached without a caller asking for it by name.
type FailurePolicy uint8

// The failure policies.
const (
	// FailureDefault dead-letters when WithDeadLetter named a topic and
	// halts otherwise. It is the zero value and the default.
	FailureDefault FailurePolicy = iota
	// FailureDeadLetter publishes the message to the dead-letter topic with
	// provenance headers and acks the original only after that publication
	// is confirmed. It requires WithDeadLetter.
	FailureDeadLetter
	// FailureHalt requeues the message and stops the runner, which reports
	// a *PoisonError carrying CodePoisonMessage.
	FailureHalt
	// FailureSkip acks the message without success. It destroys data and is
	// never a default: the specification makes it a thing a caller asks for by name.
	FailureSkip
	// FailureInfiniteRequeue keeps requeueing the message with the
	// configured backoff and never gives up on it.
	FailureInfiniteRequeue

	failurePolicyCount
)

var failurePolicyNames = [failurePolicyCount]string{
	"default", "deadletter", "halt", "skip", "infiniterequeue",
}

// String returns the policy's lower-case name.
func (p FailurePolicy) String() string {
	if p < failurePolicyCount {
		return failurePolicyNames[p]
	}
	return "FailurePolicy(?)"
}

// Valid reports whether p names a failure policy.
func (p FailurePolicy) Valid() bool { return p < failurePolicyCount }

// SettlementMode is who settles a delivery the runner dispatched.
type SettlementMode uint8

// The settlement modes.
const (
	// SettlementAuto acks a delivery whose handler returned nil and settles
	// a failed one by the retry and failure policies. It is the zero value.
	// A delivery the handler settled itself is left alone.
	SettlementAuto SettlementMode = iota
	// SettlementManual settles nothing: the handler owns every delivery it
	// is given, and one it does not settle stays in flight until its lease
	// expires or the consumer closes. The handler may keep the *Delivery and
	// settle it after it returns: it is the handler's own and not the
	// runner's storage, at one allocation per delivery (two per batch under
	// RunBatch). The admission slot frees as the handler returns, so
	// WithMaxInFlight bounds the deliveries in handlers and not the ones
	// kept to settle later.
	//
	// The runner still reads what is not a settlement. A delivery a
	// middleware postponed (Postpone) never reached the handler, so the
	// runner holds it or gives it back, as it does under SettlementAuto. A
	// delivery a middleware given to WithMiddleware failed before the
	// handler was given it (a body it could not decrypt, decompress or check
	// out) is not the handler's either, so an unsettled one takes the retry
	// and failure policies, as it does under SettlementAuto; a failure the
	// handler returned stays the handler's, whatever directive it carries. A
	// chain the caller composed into the handler itself is the handler to
	// the runner, and its failures are the handler's. A body that did not
	// decode for a handler of package typed is not: that handler never saw
	// it, so it takes the policies as well. A
	// handler that panics before it settles its delivery leaves no one to
	// settle it, so the delivery takes the failure policy, as a recovered
	// panic does under SettlementAuto. Halt, and a failure (a panic
	// included) under OrderingStopOnFailure, stop the runner whether or not
	// the handler settled the delivery, in both modes, and in this one leave
	// the delivery to the handler.
	SettlementManual

	settlementModeCount
)

var settlementModeNames = [settlementModeCount]string{"auto", "manual"}

// String returns the mode's lower-case name.
func (m SettlementMode) String() string {
	if m < settlementModeCount {
		return settlementModeNames[m]
	}
	return "SettlementMode(?)"
}

// Valid reports whether m names a settlement mode.
func (m SettlementMode) Valid() bool { return m < settlementModeCount }

// runField names the setting a RunOption carries. The zero value names none,
// so a stray RunOption{} is refused rather than silently doing nothing.
type runField uint8

const (
	runFieldNone runField = iota
	runFieldConcurrency
	runFieldMaxInFlight
	runFieldMaxAttempts
	runFieldBackoff
	runFieldDeadLetter
	runFieldFailurePolicy
	runFieldSettlement
	runFieldMiddleware
	runFieldRecovery
	runFieldOrdering
	runFieldOrderingMode
	runFieldHandlerTimeout
	runFieldLeaseExtension
	runFieldDrainTimeout
	runFieldDeadLetterConfirmation
	runFieldNativeDeadLetter
	runFieldLeaseDeadline

	runFieldCount
)

// RunOption is one setting of a Run.
//
// It is a value type and not a closure, which is the winner:
// the option carries no captured environment, so a Run's option list
// is built on the stack. WithMiddleware is the exception and says so — a list
// of middleware is a slice however it is spelled.
//
// The zero RunOption names no setting and is reported as CodeInvalidConfig
// rather than applied.
type RunOption struct {
	field   runField
	num     int64
	str     string
	backoff Backoff
	mw      []Middleware
}

// WithConcurrency sets how many handler goroutines run over the consumer.
//
// The default is 1, which is the rule "one serial worker per
// assigned partition/lane, and 1 for unpartitioned sources". Deliveries that
// share a key are routed to one lane whatever the concurrency, so raising it
// does not reorder one key's messages (lanes.go).
//
// n must be between 1 and MaxConcurrency.
func WithConcurrency(n int) RunOption {
	return RunOption{field: runFieldConcurrency, num: int64(n)}
}

// WithMaxInFlight bounds how many deliveries the runner holds unsettled
// Zero means ConsumerConfig.MaxInFlight, which itself follows the
// prefetch.
//
// It is an exact bound and not a target: the runner takes an admission slot
// before it fetches and returns it when the delivery is settled, so it never
// holds more than n deliveries at once. Under SettlementManual it returns the
// slot when the handler returns, settled or not.
//
// Below the consumer's prefetch it leaves deliveries waiting in the driver, and
// their leases run down there. An ordered run can neither extend those nor give
// them back in order, as it does with the ones it holds (OrderingStrict).
func WithMaxInFlight(n int) RunOption {
	return RunOption{field: runFieldMaxInFlight, num: int64(n)}
}

// WithMaxAttempts sets how many times a message may be delivered before the
// failure policy decides what becomes of it. The default is
// DefaultMaxAttempts.
//
// It counts the broker's own attempt, which is what Delivery.Attempt reports.
// A broker that does not count attempts reports zero, and this runner then
// cannot bound them: such a message is retried until it succeeds or the
// handler names a directive.
//
// Under OrderingStrict the runner adds the attempts it makes on a message it
// holds in the process, and the bound is exact only while it holds it. The
// runner's count is lost when it gives the message back to the broker: when
// the run stops while holding it, and when a wait would outlive a lease that
// cannot be extended (OrderingStrict). The redelivery is counted from the
// broker's attempt again, so on a broker that counts nothing a message given
// back often enough is never exhausted.
func WithMaxAttempts(n int) RunOption {
	return RunOption{field: runFieldMaxAttempts, num: int64(n)}
}

// WithRetryBackoff sets how long a failed message waits before it is
// delivered again. The default is a bounded exponential
// backoff with full jitter.
//
// A retry that goes back to the broker asks the driver to delay the
// redelivery (NackDelay). Where the driver cannot, because it has no delayed
// redelivery or refuses this delay with ErrUnsupported, and its negative
// settlement is native (FeatureNack), the runner holds the delivery itself
// for the delay and then requeues it for an immediate redelivery. The held
// delivery keeps its in-flight slot, but not its worker, which goes on to the
// next delivery. When the run stops it is requeued at once. A driver whose
// negative settlement is emulated, Kafka's, Redis Streams' or ActiveMQ's over
// STOMP, keeps the immediate requeue: a hold breaks what its requeue does
// besides. NATS core settles nothing, so it has nothing to hold.
//
// A hold is bounded by the broker's lease or consumer timeout, the lease the
// driver reports on the delivery (DeliveryInfo.LeaseExpires): it is cut to
// half of what is left of it, or, when the runner is extending that lease
// (WithLeaseExtension), it ends when the driver refuses an extension. A
// timeout the driver does not report can end first: the broker redelivers the
// message, and the requeue at the end of the hold answers ErrLeaseLost,
// counted once in ConsumerStats.SettleFailures and not retried.
//
// Under OrderingStrict a retry waits out the backoff on its worker instead.
// The runner extends the leases of the waiting delivery and of the ones queued
// behind it on its lane meanwhile. Where the driver cannot, the wait is cut to
// half of what is left of the lease. The message then goes back to the broker
// with the later ones of its key, in their order, so a longer backoff comes back
// sooner than it asked (OrderingStrict). The wait did not read the leases
// before: past them the broker redelivered the messages, and the copies the
// runner held were handled again and failed to settle.
//
// A nil Backoff is refused rather than treated as "no backoff", which is
// ConstantBackoff(0).
func WithRetryBackoff(b Backoff) RunOption {
	return RunOption{field: runFieldBackoff, backoff: b}
}

// WithDeadLetter names the topic a message is published to when its attempts
// are exhausted, and makes FailureDeadLetter the default policy.
//
// The topic is explicit and is never created by the runner: the rule "never
// auto-create a production DLQ". The publisher is opened when Run starts, so
// a topic that does not exist fails the Run rather than the first poison
// message.
//
// The copy carries the five provenance headers (HeaderOriginTopic and the
// rest). HeaderFailure is the handler's error text made fit for every driver:
// control characters become spaces, invalid UTF-8 becomes U+FFFD, and a text
// longer than 1,024 bytes is cut at a character boundary and ends in "...",
// so that the publication is not refused on a broker with a short header
// value, as Pub/Sub's is.
//
// The copy keeps the message's own headers. A header under
// ReservedHeaderPrefix that is not one of the five, such as one a newer iqmq
// or another driver wrote, can be one the dead-letter topic's driver refuses
// to publish. When the driver refuses the copy for an invalid argument, the
// runner publishes it once more without every such header. No counter
// reports what it left out: Hooks.OnPublishDone sees the refusal and then the
// second publication. A handler that needs such a header reads it from the
// delivery.
func WithDeadLetter(topic string) RunOption {
	return RunOption{field: runFieldDeadLetter, str: topic}
}

// WithFailurePolicy sets what becomes of a message whose attempts are
// exhausted. FailureDeadLetter requires WithDeadLetter.
func WithFailurePolicy(p FailurePolicy) RunOption {
	return RunOption{field: runFieldFailurePolicy, num: int64(p)}
}

// WithSettlement chooses who settles a delivery.
func WithSettlement(m SettlementMode) RunOption {
	return RunOption{field: runFieldSettlement, num: int64(m)}
}

// WithMiddleware wraps the handler, outermost first.
//
// The chain is composed once, when Run starts, and never per message (
// rule 6). A nil middleware in the list is skipped.
//
// A middleware may rewrite the delivery for the rest of the chain, as a
// decrypting or decompressing one does, by replacing its fields (d.Body =
// plain, d.Headers = a new set). The runner keeps the message it received and
// puts it back before it dead-letters the delivery or retries it in place, so
// the dead-letter copy is never what the chain made of the message and a
// retry starts from the message the broker delivered. Writing into the
// received storage instead (the bytes of Body, or Set and Delete on the
// received Headers) is not undone: that storage is borrowed and read-only.
//
// A middleware passes the handler the *Delivery it was given, rewritten or
// not, and never a copy of it, and one that returns a failure returns only
// after the handler it called has returned. Under SettlementManual the runner
// reads that delivery, when the chain failed it, to tell a failure the
// handler returned, which is the handler's to settle, from one a middleware
// returned before the handler ran, which takes the failure policy. Through a
// copy, the handler's own failure would read as the middleware's; returned
// while the handler still runs on another goroutine, it would be read with
// nothing ordering it after the handler was given the delivery. A middleware
// that hands the delivery to a goroutine of its own and returns nil is fine.
//
// It is the one RunOption that allocates at the call site: a list of
// middleware is a slice however it is spelled, and composing it is what
// happens once instead of per message.
func WithMiddleware(mw ...Middleware) RunOption {
	return RunOption{field: runFieldMiddleware, mw: mw}
}

// WithoutRecovery turns off the runner's panic recovery.
//
// With recovery on — the default — a handler that panics has its panic turned
// into a *PanicError, the delivery takes the configured failure policy, and
// the runner keeps going. With it off the panic propagates out of the worker
// goroutine, which nothing above it can recover: it terminates the program.
// That is what opting out of recovery means, and it is the only behaviour a
// caller who wants a panic to be fatal can rely on.
func WithoutRecovery() RunOption {
	return RunOption{field: runFieldRecovery, num: 0}
}

// WithHandlerTimeout bounds how long one handler may run.
//
// It OVERRIDES the lease-derived deadline rather than narrowing it further,
// which is the word: a caller who says "a handler gets two seconds" has
// said what the handler gets, and a lease that happens to be shorter would
// otherwise make the option mean something else on every driver.
//
// A handler whose context is done is not interrupted — nothing in Go can
// interrupt a goroutine — so the deadline is a thing a handler has to read.
// One that ignores it runs to completion and its settlement is refused if the
// broker took the delivery back in the meantime. A run that extends the lease,
// as Run does under OrderingStrict and any run under WithLeaseExtension, goes on
// extending it past this deadline, so there the broker does not take it back:
// the message stays with the handler until it returns.
//
// d must be positive. The default is no bound of its own: the handler's
// context ends with the delivery's lease, and with Run's own context.
func WithHandlerTimeout(d time.Duration) RunOption {
	return RunOption{field: runFieldHandlerTimeout, num: int64(d)}
}

// WithLeaseDeadline ends the handler's context with the delivery's lease
// (the specification's "handler ctx derives from Run's ctx plus the lease deadline minus
// margin"), so that a handler which overruns is cancelled rather than working
// on a message the broker has given to somebody else.
//
// It is OFF by default, and the reason is a measurement rather than a
// preference. Deriving a context per delivery is what the specification decided the
// mechanism for, and its bound kind costs one context object plus the
// parent's cancellation watch — five allocations and about 1.2 µs a message
// on the run stored with this increment. The specification budgets the core at two
// allocations per message and none under BufferReuse, so a runner that
// narrowed by default would breach that ceiling on every driver that grants a
// lease, which is every real one. What a caller gets by default is Run's own
// context, which costs nothing.
//
// A delivery whose driver reports no lease expiry has no deadline to take, so
// this option costs it nothing either. WithHandlerTimeout overrides it, and a
// runner under WithLeaseExtension ignores it: there is nothing to be cancelled
// at a deadline the scheduler has just moved.
//
// A run that extends leases without that option still honours this one: each
// handler call ends with the lease as it stands when the call begins, normally
// at least a quarter of its length away. A batch ends with the first of its
// leases to run out.
func WithLeaseDeadline() RunOption {
	return RunOption{field: runFieldLeaseDeadline, num: 1}
}

// WithLeaseExtension has the runner keep the lease of every delivery it holds
// until it is done with it: while the delivery waits for a worker, and for as
// long as its handler takes. It extends each lead before it would expire. A
// handler that may need longer than a lease needs this option.
//
// Without it, on a driver that can extend a lease, a run still keeps the leases
// of the deliveries that wait for a worker, because each waits for the handlers
// of the ones ahead of it. It leaves a lease alone from the start of the handler,
// which has what is left of it: normally a quarter of a lease more than the
// handlers before it took, or all of it. So a delivery whose handler hangs goes
// to another consumer after one lease, and so do the ones stuck behind it, once
// they have waited for a lease longer than any other had to lately. With this
// option the runner keeps all of them until the handler returns, or until the run
// has been stopped and its drain timeout has passed.
//
// Run under OrderingStrict or OrderingStopOnFailure keeps every lease as this
// option does (OrderingStrict), with a lead of a quarter of the lease, and this
// option sets another.
//
// There is ONE scheduler and ONE timer for the whole runner, never a timer
// per delivery (rule 3). A delivery whose driver reports no lease
// expiry is not tracked at all, because there is no deadline to race, and
// neither is one whose driver does not claim FeatureExtendLease, because the
// runner cannot keep its lease alive.
//
// It is off by default, and it is refused on a driver whose settler is not a
// DeadlineExtender: a scheduler that silently extended nothing would be
// the forbidden silent emulation, and the runner would look as though it
// were keeping leases alive when it was not.
//
// lead must be positive and is subtracted from the lease deadline, so it must
// cover the round trips the deliveries that come due at once take. The
// scheduler extends them side by side, up to 16 at a time: with n deliveries
// due together, such as one fetch's batch of up to MaxInFlight, the last is
// asked for about n/16 round trips (rounded up) after it was due, so 128 due
// together need a lead of eight round trips, and a lead shorter than that
// loses leases. Up to 16 extension calls are then with the broker at once. Each
// has half of what is left of its lease to be answered in, which is half the
// lead for one asked for on time, and counts as refused after that.
//
// The lease itself may be shorter than lead — a visibility timeout is a
// property of the queue and a driver may report none at all — and lead then
// cannot be honoured: no extension can buy more notice than the lease it
// renews. The runner extends more OFTEN instead of asking for more time, with
// a floor of half the lease between two extensions, so the deadline is never
// less than half a lease away. Asking for more than the lease is what the
// three drivers with a visibility ceiling refuse outright, and scheduling the
// next extension at a lead that the lease cannot cover is what made the
// scheduler fire the same delivery for ever.
func WithLeaseExtension(lead time.Duration) RunOption {
	return RunOption{field: runFieldLeaseExtension, num: int64(lead)}
}

// WithDrainTimeout bounds how long a shutting-down runner waits for the
// handlers already in flight. The default is
// DefaultDrainTimeout. The wait starts when the runner stops fetching, and
// the deliveries it holds for a retry the driver cannot delay go back
// meanwhile, without holding it up.
//
// When it expires the handlers' contexts are cancelled — which is the only
// lever anything has over a running goroutine — and the runner then still
// waits for them, because an abandoned handler is an unsettled delivery the
// caller was told nothing about. A handler that ignores its context therefore
// still delays Run's return; one that reads it stops. From then on the runner
// extends no lease, so a message whose handler does not return goes to another
// consumer. What its lanes still hold goes back to the broker, unhandled, in a
// run under OrderingStrict or OrderingStopOnFailure and in any whose driver can
// extend a lease.
//
// A run with WithDeadLetter closes its dead-letter publisher once the handlers
// have returned. It waits for a driver that is slow to do that until d has
// passed, and up to a second more. The close then goes on behind Run, and the
// client's Close and Shutdown wait for it.
//
// It is also the bound of a graceful Shutdown of the consumer, measured from
// when the Shutdown began, or from when Run began draining if that was
// earlier. A client's Shutdown is bounded by the longest drain timeout among
// its consumers' runs, and by DefaultDrainTimeout at least. Shutdown does
// not wait past its bound: it reports an error whose code is
// CodeDeadlineExceeded, and the source closes under any handler still
// running, so that handler's delivery comes back. A prompt Close of the
// consumer or its client does not wait at all: it cancels the handlers'
// contexts as it closes the source.
//
// d must be positive.
func WithDrainTimeout(d time.Duration) RunOption {
	return RunOption{field: runFieldDrainTimeout, num: int64(d)}
}

// WithDeadLetterConfirmation sets how strong a confirmation the dead-letter
// publication waits for before the original is acked.
func WithDeadLetterConfirmation(m ConfirmationMode) RunOption {
	return RunOption{field: runFieldDeadLetterConfirmation, num: int64(m)}
}

// WithNativeDeadLetter routes a dead-lettered message through the DRIVER's
// own dead-letter destination rather than through a publication.
//
// The failure policy keys dead-lettering on an explicit topic, and that is still the
// default: a dead-letter destination the caller did not name is a place
// messages go that the caller has not seen, so the runner does not use one
// unless asked. This is the asking. A driver that advertises FeatureDeadLetter
// knows where its dead letters go — a Kafka DLQ topic, an SQS redrive policy,
// a RabbitMQ dead-letter exchange — and settling with Nack(NackDeadLetter())
// gets the message there in one native settlement, with no publish to
// confirm and no window in which the message exists in both places.
//
// It cannot be combined with WithDeadLetter: two dead-letter destinations is
// a question with one answer. It is refused on a driver that advertises no
// dead-letter route, because emulating one is exactly what the specification forbids
// doing in silence.
func WithNativeDeadLetter() RunOption {
	return RunOption{field: runFieldNativeDeadLetter, num: 1}
}

// runConfig is a resolved option set: every default filled in, so that
// nothing below this point asks what a zero means.
type runConfig struct {
	concurrency int
	maxInFlight int
	maxAttempts int
	backoff     Backoff
	deadLetter  string
	policy      FailurePolicy
	settlement  SettlementMode
	mw          []Middleware
	recover     bool

	ordering       Ordering
	orderMode      OrderingMode
	handlerTimeout time.Duration
	leaseLead      time.Duration
	drainTimeout   time.Duration
	dlqConfirm     ConfirmationMode
	nativeDLQ      bool
	leaseDeadline  bool
}

// resolveRun folds the options over the consumer's own configuration and
// validates the result.
func resolveRun(cc ConsumerConfig, opts []RunOption) (runConfig, error) {
	cfg := runConfig{
		concurrency: 1,
		maxInFlight: cc.MaxInFlight,
		maxAttempts: DefaultMaxAttempts,
		backoff:     defaultBackoff,
		policy:      FailureDefault,
		settlement:  SettlementAuto,
		recover:     true,
		// the routing and the retry: by key, and by nack. The specification makes
		// OrderingStrict the default "when ordering is enabled", and
		// WithOrderingByKey is how a caller enables it.
		ordering:     OrderingByKey,
		orderMode:    OrderingRelaxed,
		drainTimeout: DefaultDrainTimeout,
	}
	for _, o := range opts {
		switch o.field {
		case runFieldConcurrency:
			cfg.concurrency = int(o.num)
		case runFieldMaxInFlight:
			// Zero is the option's documented fallback to
			// ConsumerConfig.MaxInFlight, which resolveRun started from.
			if o.num != 0 {
				cfg.maxInFlight = int(o.num)
			}
		case runFieldMaxAttempts:
			cfg.maxAttempts = int(o.num)
		case runFieldBackoff:
			if o.backoff == nil {
				return cfg, errRunNilBackoff
			}
			cfg.backoff = compileBackoff(o.backoff)
		case runFieldDeadLetter:
			// An option that names no topic is a mistake and not a way to
			// spell "no dead-letter destination", which is the option not
			// being there at all.
			if o.str == "" {
				return cfg, errRunNoDeadLetterTopic
			}
			cfg.deadLetter = o.str
		case runFieldFailurePolicy:
			cfg.policy = FailurePolicy(o.num)
		case runFieldSettlement:
			cfg.settlement = SettlementMode(o.num)
		case runFieldMiddleware:
			cfg.mw = o.mw
		case runFieldRecovery:
			cfg.recover = o.num != 0
		case runFieldOrdering:
			cfg.ordering = Ordering(o.num)
		case runFieldOrderingMode:
			if o.num < 0 {
				return cfg, errRunOrderingModes
			}
			cfg.ordering, cfg.orderMode = OrderingByKey, OrderingMode(o.num)
		case runFieldHandlerTimeout:
			// Zero is how the option is spelled absent, so naming it is a
			// mistake rather than a way to say "no bound".
			if o.num <= 0 {
				return cfg, errRunHandlerTimeout
			}
			cfg.handlerTimeout = time.Duration(o.num)
		case runFieldLeaseExtension:
			if o.num <= 0 {
				return cfg, errRunLeaseExtension
			}
			cfg.leaseLead = time.Duration(o.num)
		case runFieldDrainTimeout:
			if o.num <= 0 {
				return cfg, errRunDrainTimeout
			}
			cfg.drainTimeout = time.Duration(o.num)
		case runFieldDeadLetterConfirmation:
			cfg.dlqConfirm = ConfirmationMode(o.num)
		case runFieldNativeDeadLetter:
			cfg.nativeDLQ = true
		case runFieldLeaseDeadline:
			cfg.leaseDeadline = true
		case runFieldNone, runFieldCount:
			return cfg, errNoRunOption
		default:
			return cfg, errNoRunOption
		}
	}
	switch {
	case cfg.concurrency < 1 || cfg.concurrency > MaxConcurrency:
		return cfg, errRunConcurrency
	case cfg.maxInFlight < 1 || cfg.maxInFlight > MaxPrefetch:
		return cfg, errRunMaxInFlight
	case cfg.maxAttempts < 1:
		return cfg, errRunMaxAttempts
	case !cfg.policy.Valid():
		return cfg, errRunFailurePolicy
	case !cfg.settlement.Valid():
		return cfg, errRunSettlement
	case !cfg.ordering.Valid():
		return cfg, errRunOrdering
	case !cfg.orderMode.Valid():
		return cfg, errRunOrderingMode
	case !cfg.dlqConfirm.Valid():
		return cfg, errRunDeadLetterConfirmation
	}
	if cfg.deadLetter != "" {
		if cfg.nativeDLQ {
			return cfg, errRunTwoDeadLetters
		}
		if err := ValidateTopic(cfg.deadLetter); err != nil {
			return cfg, err
		}
	}
	if cfg.dlqConfirm != ConfirmDefault && cfg.deadLetter == "" {
		// A confirmation boundary for a publication the runner will not make.
		return cfg, errRunDeadLetterConfirmationUnused
	}
	if cfg.policy == FailureDefault {
		// The failure policy: "if an explicit DLQ is configured the message is
		// dead-lettered, otherwise the consumer halts". Never skip. A
		// caller who asked for the driver's own route has configured one
		// just as explicitly as a topic.
		cfg.policy = FailureHalt
		if cfg.deadLetter != "" || cfg.nativeDLQ {
			cfg.policy = FailureDeadLetter
		}
	}
	if cfg.policy == FailureDeadLetter && cfg.deadLetter == "" && !cfg.nativeDLQ {
		// A policy that names a destination the caller did not configure is
		// a configuration error and not a silent downgrade to halt: the
		// downgrade would look like dead-lettering until the first poison
		// message.
		return cfg, errRunNoDeadLetter
	}
	return cfg, nil
}

// compileBackoff turns one of this package's own backoff values into its
// compiled form, so that a delay costs no allocation on the delivery's path.
// A caller's own Backoff is used as it is.
func compileBackoff(b Backoff) Backoff {
	if e, ok := b.(ExponentialBackoff); ok {
		return e.compile()
	}
	return b
}

// PanicError is a handler panic, recovered by the runner.
//
// The delivery then takes the configured failure policy exactly as a returned
// error would, which is the specification's "treated as retryable failure", and the
// runner keeps running. No panic may silently ack, so a *PanicError is never
// the nil the auto settlement acks on. Under SettlementManual, where a returned
// error settles nothing, a delivery the panicking handler left unsettled takes
// the failure policy all the same: nothing else is left to settle it.
type PanicError struct {
	// Value is what the handler panicked with.
	Value any
	// Stack is the stack of the panicking goroutine, captured where the
	// panic was recovered.
	Stack []byte
}

// Error renders the panic value. The stack is deliberately not part of it: an
// error string goes into logs and metrics labels, and a stack is what the
// field is for.
func (e *PanicError) Error() string {
	switch v := e.Value.(type) {
	case string:
		return "iqmq: handler panic: " + v
	case error:
		return "iqmq: handler panic: " + v.Error()
	case nil:
		return "iqmq: handler panic: nil"
	default:
		return "iqmq: handler panic: " + fmt.Sprint(v)
	}
}

// Unwrap returns the panic value when it is an error, so that errors.Is and
// errors.As reach a handler that panicked with one.
func (e *PanicError) Unwrap() error {
	if err, ok := e.Value.(error); ok {
		return err
	}
	return nil
}

// PoisonError is the delivery that stopped the runner.
//
// A handler error whose attempts are exhausted and which has no usable
// dead-letter destination halts the consumer rather than dropping the message:
// "never skip by default". Halting has to be observable, so Run returns this,
// and it names the delivery as well as the failure.
//
// errors.Is(err, ErrPoisonMessage) is true, CodeOf reports CodePoisonMessage,
// and the handler's own error is reachable through errors.Is and errors.As —
// all three because Unwrap returns both.
type PoisonError struct {
	// Topic is the delivery's resolved topic.
	Topic string
	// Subscription is the subscription it came from.
	Subscription string
	// MessageID is the message's application identifier, empty when it has
	// none. The body and the headers are deliberately not here: the specification keeps
	// payloads out of errors.
	MessageID string
	// Attempt is the delivery attempt that failed. For a delivery the runner
	// retried in process under OrderingStrict it is the broker's count (1
	// where the broker keeps none) plus the attempts the runner made without
	// giving the message back; otherwise it is the broker's count, and zero
	// for a broker that keeps none.
	Attempt int
	// Err is what the handler returned or panicked with.
	Err error
}

// Error renders the failure without the payload.
func (e *PoisonError) Error() string {
	msg := "iqmq: poison message"
	if e.Topic != "" {
		msg += " topic=" + e.Topic
	}
	if e.Subscription != "" {
		msg += " subscription=" + e.Subscription
	}
	if e.MessageID != "" {
		msg += " id=" + e.MessageID
	}
	msg += " attempt=" + strconv.Itoa(e.Attempt)
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns ErrPoisonMessage and the handler's own error, so that
// errors.Is finds both and CodeOf reports CodePoisonMessage.
func (e *PoisonError) Unwrap() []error {
	if e.Err == nil {
		return []error{ErrPoisonMessage}
	}
	return []error{ErrPoisonMessage, e.Err}
}

// runItem is one delivery in flight through the runner: the delivery itself
// and the admission slot it occupies.
//
// The runner allocates exactly MaxInFlight of them when Run starts and
// recycles them for ever, so a steady-state run allocates nothing per
// message. An ordered run that gives a lane back replaces those it cannot
// recycle yet (laneGuard.takeOff). The slot is what bounds the in-flight set:
// an item is taken from the free list before the fetch that fills it and
// returned after the delivery is settled, or under SettlementManual once its
// handler has returned.
type runItem struct {
	d Delivery
	// received is d's message as the broker delivered it. A middleware may
	// replace the body, the headers or any other field of d for the rest of
	// the chain (a decrypting, decompressing or claim-checking one does), and
	// the dead-letter copy and a strict retry both have to start from the
	// message the broker holds, not from what the chain made of it: the copy
	// of a decrypted message would be its plaintext, and a retry would give a
	// decoder its own output. It is a copy of the Message value only, so it
	// costs no allocation, and it shares the received storage, which is
	// read-only.
	received Message
	// attempts is how many times THIS runner has re-invoked the handler on
	// this delivery without giving it back to the broker, which is what a
	// strictly ordered retry does. It is zero for every delivery the runner
	// retried by nack, and it is what lets WithMaxAttempts bound a broker
	// that counts no attempts of its own ('s first half).
	attempts int
	// parkFor is how long the park is to hold this slot's delivery before
	// giving it back, set when the driver could not delay its redelivery
	// (requeueAfter) and read as the worker leaves the slot (leave).
	parkFor time.Duration
	// group is the deliveries a RunBatch dispatch handed to one worker
	// together, and belongs to the group's LEADER — the first item of the
	// group, which is what the lane pool carries — until the worker comes to
	// it (handleGroup). ds is the batch that the slot is the first item of, as
	// the slice the BatchHandler is given. Both are grown by
	// append rather than preallocated, because preallocating a fetch buffer
	// per admission slot is megabytes for a runner that may never batch.
	group []*runItem
	// watch is what the run's lane guard notes of d's lease. A worker reads
	// the first of it for every delivery, and clears the handle under the
	// lock every worker needs. It stands between group and ds because it
	// starts a cache line of the slot there, as Go lays that out on a 64-bit
	// machine. In front of group, a run with four workers and nothing else to
	// do took a sixth longer for each message.
	watch laneWatch
	ds    []*Delivery
	// hold is the timer a strictly ordered retry waits on. It is created the
	// first time this slot holds a failed delivery and reset afterwards, so
	// a runner arms at most one timer per admission slot and none at all
	// until something fails (rule 3).
	hold clock.Timer
	// lease is the scheduler entry for this delivery. It lives here, in a
	// slot allocated once per Run, so that extending a delivery's lease costs
	// no allocation (the specification's "never one timer per delivery").
	//
	// It is last, because a run seldom needs it (laneGuard).
	lease leaseTicket
}

// runner is one Run: the fetch loop, the lanes, the retry and failure
// policies and the dead-letter publisher.
type runner struct {
	// cutEnds is whether a run whose handlers have been cut starts no other
	// (stopped).
	cutEnds bool
	c       *ConsumerHandle
	h       Handler
	bh      BatchHandler
	cfg     runConfig

	runCtx context.Context
	// stopHandlers cancels runCtx. It is what WithDrainTimeout spends when
	// the drain runs out of patience: the specification drains in-flight handlers rather
	// than interrupting them, and cancelling their context is the only lever
	// anything has once the patience is gone.
	stopHandlers context.CancelFunc
	// fetchCtx is Run's context plus the halt: cancelling it is what
	// unblocks a fetch parked in a driver when a lane decides the runner
	// must stop. A handler keeps runCtx, which Run's context does not
	// cancel, because the specification drains in-flight handlers rather
	// than cancelling them.
	fetchCtx  context.Context
	stopFetch context.CancelFunc

	lanes *lanes
	dlq   *keptPublisher
	// deadlines derives the handler's context from the lease deadline and
	// from WithHandlerTimeout. It is nil when neither
	// narrows anything, which is what keeps a delivery from paying for a
	// deadline nobody asked for.
	deadlines leasectx.Source
	// guard keeps the leases of what the run holds, and the lanes of an
	// ordered run inside them, and leases is the shared lease-extension
	// scheduler it does so with. Both are nil when the driver cannot extend a
	// lease and the run is not ordered, and for a source whose deliveries
	// cannot be settled.
	guard  *laneGuard
	leases *leaseScheduler
	// extends reports that the driver can extend a lease, read once at Run
	// (rule 4). A driver that does not claim the feature has no lease the
	// runner can keep alive, whatever its settler offers: a hold is cut to
	// half of the lease it reports (parkUntil, laneGuard.spare) and no
	// extension is counted.
	extends bool
	// dlqCtx bounds every dead-letter publication. It is the runner's own
	// and NOT Run's, for the reason ConsumerHandle.settleCtx is not the
	// caller's: a handler draining after Run's context is done may still
	// have to dead-letter its delivery, and the specification makes that publication the
	// thing that decides whether the message survives. It is cancelled when
	// the lanes have drained, which is the last moment a publication can be
	// made, or earlier when the drain timeout passes.
	dlqCtx  context.Context
	stopDLQ context.CancelFunc
	// delayed reports that the driver can requeue a message with a delay,
	// read once at Run (rule 4).
	delayed bool
	// holds reports that a delivery whose delay the driver cannot make is
	// held for it (requeueAfter): the driver's negative settlement is native
	// (FeatureNack), read once at Run.
	holds bool
	// parked holds the deliveries whose delayed redelivery the driver could
	// not make, until their delay has passed (park).
	parked park

	// buf is the fetch buffer and held the admission slots that back it,
	// both allocated once. Only the fetch goroutine touches either.
	buf  []Delivery
	held []*runItem
	free *runFree

	haltOnce sync.Once
	haltErr  error
	halted   chan struct{}
	// fetchEnded is closed once the fetch loop has returned, when no fetch
	// of this runner is in flight any more. A halted runner's requeue waits
	// for it.
	fetchEnded chan struct{}
	// drained is closed once the fetch loop has ended and every handler has
	// finished. It is what Draining phase waits on.
	drained chan struct{}
	// expired is closed when the drain timeout passes with handlers still in
	// flight, once their contexts have been cancelled. A consumer's Shutdown
	// stops waiting for drained there. It matters when Run began draining
	// before Shutdown did: the run's timeout then ends before the bound the
	// Shutdown measured from its own start.
	expired chan struct{}
}

// Run consumes deliveries and dispatches them to h until ctx is done, the
// consumer closes, or the runner halts.
//
// This is the loop one bounded receive loop, an admission slot per
// in-flight delivery, lane routing by key, a fixed worker pool, the
// middleware chain composed once, the handler, and then the settlement the
// handler's result asks for. There is no goroutine and no timer per delivery.
//
// The handler's result decides the delivery. Nil acks it; an error
// nacks it for redelivery after the configured backoff, until the attempts
// are exhausted and the failure policy decides; the control errors
// (RetryAfter, DeadLetter, Discard, Halt and Postpone) override that. A
// handler that settled the delivery itself is not overruled, and its result
// still stops the run when it asks to: Halt, or a failure under
// OrderingStopOnFailure.
//
// Exactly one Run may be active on a consumer. A second concurrent call is
// refused with an error carrying CodeConflict rather than being allowed to
// race the first one's fetches and share its in-flight bound; a call after
// the first has returned is a fresh runner and is allowed, which is how a
// caller restarts after a halt.
//
// Run returns:
//
//   - the halt: a *PoisonError when a message exhausted its attempts with no
//     usable dead-letter destination, or the handler's own error when the
//     handler returned Halt(err). Either way the message is requeued first,
//     so halting loses nothing; under SettlementManual it stays the
//     handler's to settle.
//   - ctx.Err() when ctx is done, after the in-flight handlers have drained
//   - ErrClosed when the consumer closed.
//   - otherwise, the error the driver's fetch failed with, which carries the
//     driver's code: CodeUnavailable when a STOMP connection dies under a
//     waiting fetch, say.
//
// In every case the lanes are drained before Run returns: an accepted
// delivery is always handled and settled, never abandoned.
func (c *ConsumerHandle) Run(ctx context.Context, h Handler, opts ...RunOption) error {
	if noHandler(h) {
		return errRunNoHandler
	}
	cfg, err := resolveRun(c.cfg, opts)
	if err != nil {
		return err
	}
	// The refusal lives here, on the handle, and not in Receive: two runners
	// on one consumer is a configuration mistake the API can name, where a
	// second fetch loop discovered at run time is a fairness bug a caller
	// would have to infer from throughput. Receive itself stays serialised
	// rather than refused, because the specification allows a caller to drive it from one
	// goroutine at a time.
	if !c.running.CompareAndSwap(false, true) {
		return errRunAlreadyRunning
	}
	defer c.running.Store(false)
	if c.closed() {
		return ErrClosed
	}
	r, err := newRunner(ctx, c, h, nil, cfg)
	if err != nil {
		return err
	}
	c.run.Store(r)
	defer c.run.Store(nil)
	return r.run(ctx)
}

// newRunner builds the runner and everything it needs for the whole Run: the
// admission slots, the fetch buffer, the composed handler, the lanes and the
// dead-letter publisher.
func newRunner(ctx context.Context, c *ConsumerHandle, h Handler, bh BatchHandler, cfg runConfig) (*runner, error) {
	if len(cfg.mw) > 0 && h != nil {
		if cfg.settlement == SettlementManual {
			// Innermost, so it marks the delivery only once every
			// middleware has passed it on (handlerGiven).
			h = &reaching{h}
		}
		// The specification rule 6: composed once, here, and never per message.
		h = Chain(cfg.mw...)(h)
	}
	if cfg.nativeDLQ && !c.client.caps.Has(FeatureDeadLetter) {
		// The specification: no silent emulation. A runner told to use the driver's own
		// route on a driver that has none would halt on the first poison
		// message instead of dead-lettering it, which the caller would
		// discover at the worst possible moment.
		return nil, errRunNoNativeDeadLetter
	}
	if cfg.leaseLead > 0 && c.extender == nil {
		// The specification: a capability the driver does not have is refused, never
		// emulated in silence. A scheduler that extended nothing would leave
		// the runner looking as though it were keeping leases alive.
		return nil, errRunNoLeaseExtension
	}
	r := &runner{
		c:          c,
		h:          h,
		bh:         bh,
		cfg:        cfg,
		delayed:    c.client.caps.Has(FeatureDelayedRedelivery),
		holds:      c.client.caps.Support(FeatureNack).Level == Native,
		extends:    c.extender != nil && c.client.caps.Has(FeatureExtendLease),
		halted:     make(chan struct{}),
		fetchEnded: make(chan struct{}),
		drained:    make(chan struct{}),
		expired:    make(chan struct{}),
	}
	// The cancel is stopHandlers; shutdown calls it on every path out of run,
	// and newRunner calls shutdown itself on the one path that fails here.
	// Run's context ending stops the fetch and not the handlers: they keep
	// its values and drain until WithDrainTimeout runs out.
	r.runCtx, r.stopHandlers = context.WithCancel(context.WithoutCancel(ctx))
	ordered := bh == nil && cfg.orderMode != OrderingRelaxed
	guarded := c.settler != nil && (ordered || r.extends)
	if guarded {
		fallback := c.cfg.AckDeadline
		if fallback <= 0 {
			fallback = DefaultLeaseExtension
		}
		//nolint:contextcheck // an extension is bounded by the consumer's own context, as every settlement is, and not by the caller's
		leases, err := newLeaseScheduler(c.settleCtx, c.clock, r.extends, cfg.leaseLead, fallback)
		if err != nil {
			//nolint:contextcheck // shutdown takes no context on purpose: nothing is admitted yet
			r.shutdown()
			return nil, err
		}
		r.leases = leases
	}
	if cfg.handlerTimeout > 0 || r.narrowsToLease() {
		deadlines, err := leasectx.New(leasectx.Auto, leasectx.Config{Clock: c.clock})
		if err != nil {
			//nolint:contextcheck // shutdown takes no context on purpose: nothing is admitted yet
			r.shutdown()
			return nil, fmt.Errorf("iqmq: handler deadlines: %w", err)
		}
		r.deadlines = deadlines
	}
	if cfg.deadLetter != "" {
		// Opened now rather than at the first failure: a dead-letter topic
		// that does not exist is a configuration error, and discovering it
		// while holding a poison message is the worst moment to discover it.
		p, err := c.client.keepPublisher(ctx, PublisherConfig{
			Topic:        cfg.deadLetter,
			Confirmation: cfg.dlqConfirm,
		})
		if err != nil {
			//nolint:contextcheck // shutdown takes no context on purpose: nothing is admitted yet, and the context that opened the publisher is the one that just failed
			r.shutdown()
			return nil, err
		}
		r.dlq = p
		// The specification: the dead-letter publication outlives Run's context on
		// purpose; stopDLQ is called by shutdown once
		// the lanes have drained.
		r.dlqCtx, r.stopDLQ = context.WithCancel(context.Background())
	}
	n := cfg.maxInFlight
	r.free = newRunFree(n)
	batch := min(n, c.cfg.Prefetch)
	r.buf = make([]Delivery, batch)
	r.held = make([]*runItem, batch)
	r.fetchCtx, r.stopFetch = context.WithCancel(ctx)
	lane := r.handle
	if bh != nil {
		lane = r.handleGroup
	}
	room := 0
	switch {
	case ordered:
		room = 2 * n
	case guarded && !c.withdraws:
		// A fetch loop that never waits for a lane fetches one message for each
		// that is done, and leaves the others in the source. A requeue that
		// takes those back costs each of them an attempt, and a message that
		// kept failing brought good ones that no handler had seen to the
		// dead-letter queue. With narrow lanes the run mostly holds them by
		// then. (An ordered run gives them back itself, for the order's sake.)
		room = n
	}
	r.cutEnds = ordered || guarded
	lanes, err := newLanes(cfg.concurrency, laneCapacity(cfg.concurrency, n, room), cfg.ordering, lane)
	if err != nil {
		//nolint:contextcheck // shutdown takes no context on purpose: nothing is admitted yet
		r.shutdown()
		return nil, err
	}
	r.lanes = lanes
	if guarded {
		r.guard = newLaneGuard(r.leases, lanes, r.free, guardMode{
			ordered: ordered,
			whole:   ordered || cfg.leaseLead > 0,
			extends: r.extends,
			manual:  cfg.settlement == SettlementManual,
			dropsAt: settlement.DropsAfter(c.src),
		})
	}
	return r, nil
}

// narrowsToLease reports whether the handler's context ends with the
// delivery's lease.
//
// It does when the caller asked for it (WithLeaseDeadline, which is off by
// default because the derivation breaches the allocation budget) and did not
// ask for that lease to be kept alive as well: a runner under
// WithLeaseExtension has told the broker it still wants the delivery, so
// cancelling the handler at the deadline the scheduler has just moved would be
// a bound on nothing. An ordered run keeps the leases of its lanes alive
// without being asked (laneGuard), and that does not undo the option: each
// handler call ends with the lease as it stands when the call begins.
func (r *runner) narrowsToLease() bool {
	return r.cfg.leaseDeadline && (r.cfg.leaseLead <= 0 || !r.extends)
}

// run is the fetch loop plus the drain. The loop's error is what the fetch
// reported; result decides what Run answers with once everything has drained,
// because a handler draining after the loop may still halt.
func (r *runner) run(ctx context.Context) error {
	defer close(r.drained)
	err := r.loop()
	close(r.fetchEnded)
	//nolint:contextcheck // shutdown takes no context on purpose: the drain is the lane pool, and the handles it closes have nothing admitted left to flush (see shutdown)
	r.shutdown()
	return r.result(ctx, err)
}

// loop is the one bounded receive loop.
func (r *runner) loop() error {
	for {
		select {
		case <-r.fetchCtx.Done():
			return r.fetchCtx.Err()
		default:
		}
		n, err := r.acquire()
		if err != nil {
			return err
		}
		got, ferr := r.c.Receive(r.fetchCtx, r.buf[:n])
		r.recycleRange(got, n)
		for i := range got {
			r.fill(i)
		}
		if r.guard != nil {
			r.guard.admit(r.held[:got])
		}
		var serr error
		if r.bh != nil {
			serr = r.dispatchGroups(got, got < n)
		} else {
			serr = r.dispatch(got)
		}
		if serr != nil {
			return serr
		}
		if ferr != nil {
			return ferr
		}
	}
}

// acquire takes admission slots for the next fetch: one, blocking, and then
// as many more as are free without blocking, up to the fetch buffer. The
// blocking half is the in-flight bound — a runner holding MaxInFlight
// unsettled deliveries does not fetch again until one is settled.
func (r *runner) acquire() (int, error) {
	return r.free.take(r.fetchCtx, r.held)
}

// dispatch submits the first got deliveries to their lanes. An item the
// submission could not place goes back to the broker with every one fetched
// after it, before its slot is recycled: the consumer outlives a stopped
// fetch (ConsumerHandle.Drain, a cancelled Run, a halt), so nothing else would
// ever settle them, and they would hold InFlight and the broker's credit
// until a lease expired — or for ever, on a broker with none.
func (r *runner) dispatch(got int) error {
	var err error
	for i := range got {
		it := r.take(i)
		if err == nil {
			route := it.watch.route // as the guard of an ordered run placed it
			if !r.ordered() || it.watch.h == nil {
				route = r.lanes.route(&it.d)
			}
			err = r.submit(it, route)
		}
		if err != nil {
			r.giveBack(it)
		}
	}
	return err
}

// submit queues the delivery in slot it, or the batch that one leads, on the
// lane that route leads to. It blocks until the lane has room, the fetch is
// stopped or the pool closes. An item it accepts is always handled.
func (r *runner) submit(it *runItem, route dispatch.Route) error {
	if r.guard != nil {
		var err error
		if route, err = r.guard.takeRoom(r.fetchCtx, it, route); err != nil {
			return err
		}
	}
	return r.lanes.pool.Submit(r.fetchCtx, route, it)
}

// take hands on the admission slot of the fetched delivery at i.
func (r *runner) take(i int) *runItem {
	it := r.held[i]
	r.held[i] = nil
	return it
}

// fill moves the fetched delivery at i into its admission slot. The whole fetch
// is moved before any of it is submitted, for the lane guard to note
// (laneGuard.admit).
//
// The fetch buffer must not keep a settlement handle the runner has handed
// on: under ConsumerConfig.BufferReuse a stale copy would name a record a
// later fetch has recycled, and in every mode it would pin a settled message's
// body until the next fetch overwrote it.
func (r *runner) fill(i int) {
	it := r.held[i]
	it.d = r.buf[i]
	it.received = it.d.Message
	r.buf[i] = Delivery{}
}

// giveBack requeues a delivery no handler was given and recycles its slot. It
// requeues under SettlementManual too, because the caller who owns the
// settlement in that mode never received the delivery.
//
// Only the fetch loop gives back, so it requeues with requeueNow: the loop
// cannot wait for its own return. One that an ordered run's worker is giving
// back already, behind an earlier one of its key, is left to that worker, and
// so is its slot (sendBack).
func (r *runner) giveBack(it *runItem) {
	if !r.endLease(it) {
		return
	}
	r.requeueNow(&it.d)
	r.recycle(it)
}

// passOver is giveBack on a worker's goroutine, for a delivery that reached
// its lane and is not to be handled.
func (r *runner) passOver(it *runItem) {
	r.endLease(it)
	r.requeue(&it.d)
	r.recycle(it)
}

// endLease has the run stop extending the lease of the delivery in slot it,
// and returns once no extension of it is in flight. It comes before the
// delivery goes back to the broker, which would refuse one that met it. It may
// be called more than once. It reports false for a delivery that is not the
// caller's to give back (laneGuard.drop).
func (r *runner) endLease(it *runItem) bool {
	return r.guard == nil || r.guard.drop(it)
}

// recycleRange returns the slots a short fetch did not fill.
func (r *runner) recycleRange(from, to int) {
	for i := from; i < to; i++ {
		r.recycle(r.held[i])
		r.held[i] = nil
	}
}

// recycle returns an admission slot to the free list, clearing the delivery
// it held: the slot outlives the delivery and must not keep the message's
// storage, or its settlement handle, alive with it.
func (r *runner) recycle(it *runItem) {
	if it == nil {
		return
	}
	it.clear()
	for !r.free.put(it) {
		r.endLease(it)
	}
}

// clear empties a slot for its next delivery.
func (it *runItem) clear() {
	it.d = Delivery{}
	it.received = Message{}
	it.attempts = 0
	it.parkFor = 0
}

// handle runs one delivery on a worker goroutine: the handler, then the
// settlement its result asks for, then the slot back.
//
// The loop is StrictOrdering: a failed delivery that is to be retried
// in order is held here — on the lane's own worker, so that the deliveries
// behind it on that lane wait — and the handler is called again. Every other
// mode settles once and leaves.
func (r *runner) handle(it *runItem) {
	d := &it.d
	if r.guard != nil {
		r.guard.cameTo(it)
		if r.guard.gone(it) {
			return
		}
	}
	if r.stopped(it) {
		r.passOver(it)
		return
	}
	switch g := r.guard; {
	case g == nil:
	case g.ordered:
		if g.asks(it) && r.turnedAway(it) {
			return
		}
	case !g.fresh(it) && !g.begin(it):
		r.passOver(it)
		return
	}
	r.hold(d)
	// The slot is released, or handed to the park with its delivery, once
	// the worker is done with it (leave).
	defer r.leave(it)
	for r.dispatchOne(it, r.given(it)) {
	}
	if r.ordered() {
		r.guard.keepPlace(it)
	}
}

// given is the delivery one handler call is given: the slot's own, or under
// SettlementManual a copy the handler owns (owned), a fresh one for each call
// a strict retry makes.
func (r *runner) given(it *runItem) *Delivery {
	if r.cfg.settlement == SettlementManual {
		return owned(&it.d, r.c.settler != nil)
	}
	return &it.d
}

// owned is a copy of d for a handler under SettlementManual to keep.
//
// The handler owns every delivery it is given in that mode and may settle it
// after it returns, and the runner recycles the admission slot behind d as
// soon as it does: the next fetch writes the next delivery into the same
// storage. Handed d itself, a handler that kept it to settle later was
// holding the next message, and its Ack settled that one. The copy settles
// the same record d does. It costs one allocation per delivery, which
// SettlementAuto does not pay: it settles before the slot is recycled.
//
// The runner never writes a copy once it has handed it over: the handler may
// have passed it to another goroutine. What the runner does with the delivery
// afterwards (settleManual) it does through the slot. It reads one field of
// the copy, handlerReached, and only when the chain failed the delivery: a
// middleware that fails a delivery returns after the handler it called has
// returned (WithMiddleware), so reaching's write comes before that read.
// The copy is marked as the handler's to settle (HandlerSettles) before it is
// handed over, when the source can settle it at all: settleable is false for
// a source with no settler (the AckNone model, NATS Core), whose delivery
// nobody settles and whose message cannot come back.
func owned(d *Delivery, settleable bool) *Delivery {
	c := new(Delivery)
	*c = *d
	c.handlerSettles = settleable
	return c
}

// stopped reports that the runner has halted, and that what its worker has come
// to since, a delivery or a batch, goes back unhandled (passOver).
//
// A halted runner does not start handling another delivery: the halt is the
// runner saying it has stopped, and a message it has not looked at is the
// broker's to redeliver — to this consumer when it is restarted, or to
// another one. Handling it anyway is what made a halt take one more attempt
// per lane than it asked for, and under OrderingStopOnFailure a whole second
// pass over the message that stopped it.
//
// It goes back under SettlementManual as well: the caller owns the settlement
// of what its handler is given, and this delivery never reached the handler.
//
// So it is in a run that keeps an order, or the leases of what waits, once its
// handlers have been cut (cutHandlers). One lane may hold everything the run
// has, and each of those would be given a context that has ended, one after
// another, by a handler that may not look at it. That is still better for a last
// delivery than to have the broker drop the message (drops).
func (r *runner) stopped(items ...*runItem) bool {
	select {
	case <-r.halted:
		return true
	default:
		return r.cutEnds && r.cut() && !slices.ContainsFunc(items, r.drops)
	}
}

// drops reports whether the broker drops the message if the delivery in slot it goes
// back, which its worker has come to and no handler has been given (laneGuard.drops).
func (r *runner) drops(it *runItem) bool { return r.guard != nil && r.guard.drops(&it.d) }

// ordered reports that the run keeps an order on its lanes, for deliveries that
// can be given back.
func (r *runner) ordered() bool { return r.guard != nil && r.guard.ordered }

// turnedAway gives back a delivery that its lane's worker has come to and that
// an ordered run must not handle. It reports whether it did, and then the slot
// is given up as well.
//
// One is a delivery that would overtake an earlier one of its key which the
// lane gave back (laneGuard.early). The other is one whose own lease ran out on
// the lane: the broker has handed the message on, so the later ones of its key
// go back with it, unless the run may not extend a lease (laneGuard.overdue). A
// run whose driver grants no lease gives a lane back only as it stops, and then
// the later ones of the key go back too, where the lane used to handle them as
// it drained, ahead of the one that had gone back.
func (r *runner) turnedAway(it *runItem) bool {
	if it.watch.h == nil {
		if r.fetchCtx.Err() == nil {
			return false
		}
		r.guard.adopt(it)
		if !it.watch.ordered {
			// The pool put it on any lane and does not say which, and the
			// records are for each lane's own worker.
			return false
		}
	}
	switch {
	case r.guard.early(it):
		r.giveLaneBack(it, false)
	case r.guard.overdue(it):
		r.giveLaneBack(it, true)
	default:
		return false
	}
	r.recycle(it)
	return true
}

// dispatchOne calls the handler once and settles the result. It reports
// whether the delivery is to be handled again.
func (r *runner) dispatchOne(it *runItem, d *Delivery) bool {
	ctx, release := r.handlerCtx(it)
	err := r.invoke(ctx, d)
	release()
	return r.settle(it, d, err)
}

// handlerCtx is the context one handler is given: Run's own context,
// narrowed by WithHandlerTimeout, or by the delivery's lease deadline when
// nothing else bounds it. For a batch that is the first of its deliveries'.
//
// A runner that narrows nothing hands over Run's context itself, which costs
// no allocation and no scheduler work — the case every driver without a lease
// takes, and the one the dispatch budget is measured on.
func (r *runner) handlerCtx(items ...*runItem) (context.Context, func()) {
	if r.deadlines == nil {
		return r.runCtx, noRelease
	}
	if r.cfg.handlerTimeout > 0 {
		// The specification: WithHandlerTimeout OVERRIDES the lease deadline rather than
		// narrowing it further, so the option means the same thing on every
		// driver.
		ctx, rel := r.deadlines.Derive(r.runCtx, r.c.clock.Now().Add(r.cfg.handlerTimeout))
		return ctx, rel
	}
	var expires time.Time
	for _, it := range items {
		if end := r.leaseEnd(it); expires.IsZero() || !end.IsZero() && end.Before(expires) {
			expires = end
		}
	}
	if expires.IsZero() {
		return r.runCtx, noRelease
	}
	ctx, rel := r.deadlines.Derive(r.runCtx, expires)
	return ctx, rel
}

// leaseEnd is when the lease of the delivery in slot it runs out: the end the
// delivery reports, or the later one a run that goes on extending it has had it
// moved to. It is the zero time when the driver reports none.
func (r *runner) leaseEnd(it *runItem) time.Time {
	expires := it.d.Info().LeaseExpires
	if r.guard == nil || !r.guard.whole {
		return expires
	}
	return r.guard.leaseEnd(it, expires)
}

// noRelease is the release of a handler context that was never derived.
func noRelease() {}

// invoke calls the handler, turning a panic into a *PanicError when recovery
// is on.
//
// The recovery is here, inside the item, and not around the worker loop: a
// panic that reached the worker would take the worker goroutine and with it
// every lane that worker owns, so the sibling lanes would stop handling
// deliveries that had nothing to do with the panic. Recovering per delivery
// is what makes a panicking lane the panicking delivery's problem alone.
func (r *runner) invoke(ctx context.Context, d *Delivery) (err error) {
	if r.cfg.recover {
		defer func() {
			if v := recover(); v != nil {
				err = &PanicError{Value: v, Stack: stack()}
			}
		}()
	}
	return r.h.Handle(ctx, d)
}

// stack captures the panicking goroutine's stack. It is called from a
// deferred function while the panic is still unwinding, so the frames that
// panicked are still on it.
func stack() []byte {
	buf := make([]byte, 8192)
	return buf[:runtime.Stack(buf, false)]
}

// settle applies to one handled delivery. It reports whether the
// delivery is to be handled again, which only a strictly ordered retry asks
// for.
func (r *runner) settle(it *runItem, d *Delivery, err error) bool {
	if r.cfg.settlement == SettlementManual {
		return r.settleManual(it, d, err)
	}
	if d.Settled() {
		// The handler settled it itself and is not overruled. This
		// is a fast path and not the guard: the guard is that every
		// settlement below tolerates ErrAlreadySettled, because a handler
		// may settle on another goroutine and win the race with this check.
		//
		// Under BufferReuse the answer is the handler's delivery's only
		// because handle holds the record (hold): released by the
		// handler's own settlement and reused by the next fetch, it used to
		// answer for that fetch's delivery, and this check read "not
		// settled" for a delivery its handler had acked.
		//
		// What stops the run is still read: see stopOn.
		directive, _ := DirectiveOf(err)
		r.stopOn(it, err, directive)
		return false
	}
	if err == nil {
		r.ack(d)
		return false
	}
	return r.fail(it, d, err)
}

// settleManual is settle under SettlementManual, which settles nothing the
// handler was given. What it reads is what is not the handler's to settle:
//
//   - a postponed delivery never reached the handler, so it is held or given
//     back as under SettlementAuto, for the reason stopped gives: returning
//     without reading the directive left it in flight until its lease ran
//     out, or for ever on a driver with no lease;
//   - a failure a middleware returned before the handler was given the
//     delivery (handlerGiven) is not the handler's either, so one left
//     unsettled takes the retry and failure policies as under
//     SettlementAuto. Read as the handler's, a body the middleware could not
//     decrypt, decompress or check out stayed in flight until its lease ran
//     out, came back and failed again, for ever: no attempt bound, no
//     dead-letter route and no halt ever reached it. A body that did not
//     decode for a typed handler is the same;
//   - a recovered panic ended the handler that owned the delivery, so one it
//     left unsettled takes the failure policy, as a panic does under
//     SettlementAuto, rather than staying in flight with nobody to settle it;
//   - Halt, and a failure under OrderingStopOnFailure, stop the run and
//     settle nothing (stopOn). Dropped, they left the runner handing the
//     handler the same redelivered message for as long as it failed.
//
// It works on the slot's delivery and never on the copy the handler was
// given (owned): the handler may have passed that copy to another goroutine,
// and putting the received message back into it raced that goroutine. The
// slot settles the same record, so its Settled answers for the copy as well.
// The copy, given, is only read, for the mark the chain left on it, and only
// for a failure: a middleware may hand the delivery to a goroutine of its own
// and return nil, and that goroutine writes the mark as the handler is given
// the delivery. A nil result has nothing else to read either: the handler
// owns the delivery and stopOn stops nothing for it.
func (r *runner) settleManual(it *runItem, given *Delivery, err error) bool {
	if err == nil {
		return false
	}
	handled := r.handlerGiven(given, err)
	err = errcode.Unmarked(err)
	directive, delay := DirectiveOf(err)
	return r.settleManualAs(it, err, directive, delay, handled)
}

// settleManualAs is settleManual with the directive already read from err,
// and handled reporting whether the handler was given the delivery.
//
// A postponed, refused or panicked delivery the handler did settle is not
// the runner's either, so it falls through to stopOn: a handler that settled
// and then panicked under OrderingStopOnFailure still stops the run.
func (r *runner) settleManualAs(it *runItem, err error, directive Directive, delay time.Duration, handled bool) bool {
	d := &it.d
	if err != nil && (!handled || directive == DirectivePostpone || panicked(err)) && !d.Settled() {
		return r.failAs(it, d, err, directive, delay)
	}
	r.stopOn(it, err, directive)
	return false
}

// handlerGiven reports whether the chain gave the handler the delivery
// given: always with no middleware, and otherwise when reaching marked it. A
// typed handler gives the application's nothing that does not decode, and says
// so in err, which the chain failed the delivery with (errcode.Unhandled).
func (r *runner) handlerGiven(given *Delivery, err error) bool {
	return (len(r.cfg.mw) == 0 || given.handlerReached) && !errcode.IsUnhandled(err)
}

// reaching is the handler under SettlementManual with middleware: it marks
// the delivery it is given before the handler sees it, which is how the
// runner tells a middleware's failure from the handler's (handlerGiven). It
// is composed once, innermost, and costs one call per delivery. The pointer
// receiver spares that call the copy a value receiver's wrapper makes.
type reaching struct{ h Handler }

// Handle marks d and calls the handler.
func (r *reaching) Handle(ctx context.Context, d *Delivery) error {
	d.handlerReached = true
	return r.h.Handle(ctx, d)
}

// stopOn stops the run for a delivery the runner does not settle, because
// its handler did or because the handler owns it (SettlementManual): Halt
// halts, and so does a failure under OrderingStopOnFailure, with a
// *PoisonError naming the delivery. Neither settles anything, so it does not
// matter who settles the delivery. The runner used to read the result only
// when it settled the delivery itself, and a handler that nacked its delivery
// and asked to stop was handed the same message again for as long as the
// broker redelivered it.
//
// A failure once the handlers have been cut does not stop the run: see retry.
func (r *runner) stopOn(it *runItem, err error, directive Directive) {
	switch {
	case err == nil:
	case directive == DirectiveHalt:
		r.halt(err)
	case r.stopsOnFailure(directive) && !r.cut():
		r.halt(poisonOf(it, err))
	}
}

// panicked reports whether err is a handler panic the runner recovered.
func panicked(err error) bool {
	var pe *PanicError
	return errors.As(err, &pe)
}

// stopsOnFailure reports whether a failure under directive stops the run:
// the run is under OrderingStopOnFailure and the failure is one
// SettlementAuto would retry, not one whose directive names the message's
// fate.
func (r *runner) stopsOnFailure(directive Directive) bool {
	if r.cfg.orderMode != OrderingStopOnFailure {
		return false
	}
	switch directive {
	case DirectiveDiscard, DirectiveDeadLetter, DirectiveHalt, DirectivePostpone:
		return false
	default:
		return true
	}
}

// fail decides what a failed delivery becomes.
func (r *runner) fail(it *runItem, d *Delivery, err error) bool {
	directive, delay := DirectiveOf(err)
	return r.failAs(it, d, err, directive, delay)
}

// failAs is fail with the directive already read from err.
//
// The delivery gets back the message it was received with before anything
// below reads it: the dead-letter route copies it and a strict retry hands it
// to the chain again, and both mean the message the broker delivered.
func (r *runner) failAs(it *runItem, d *Delivery, err error, directive Directive, delay time.Duration) bool {
	d.Message = it.received
	switch directive {
	case DirectiveDiscard:
		// The specification: ack without success, logged and counted, never silent. The
		// count is the consumer's acked counter and the record is this
		// branch: a discard is the handler's decision and is never the
		// runner's.
		r.ack(d)
	case DirectiveHalt:
		// The runner stops FIRST and the message goes back after it: the
		// requeue is synchronous, so halting still loses nothing, and it
		// waits for the stopped fetch loop to return (see requeue), which is
		// what keeps this runner from handing itself the same message again
		// on its way out.
		r.halt(err)
		r.requeue(d)
	case DirectiveDeadLetter:
		// "dead-letter the message now, without exhausting its attempts". A
		// runner with no dead-letter destination cannot, and dropping the
		// message instead is the one answer the specification forbids, so it halts.
		if !r.canDeadLetter() {
			r.poison(it, d, err)
			return false
		}
		r.deadLetter(it, d, err)
	case DirectiveRetryAfter:
		// The directive replaces the backoff, not the attempt bound.
		return r.retry(it, d, err, delay)
	case DirectivePostpone:
		// The handler never ran, so this is not an attempt: neither the
		// bound nor the failure policy is consulted.
		return r.postpone(it, d, delay)
	default:
		// DirectiveNone, and any directive a later version of this package
		// adds that this runner does not know about: the configured
		// backoff and bound, which is the answer that neither drops the
		// message nor invents a disposition for it.
		return r.retry(it, d, err, r.cfg.backoff.Delay(attemptOf(it, d)+1))
	}
	return false
}

// retry gives a failed message another attempt, or hands it to the failure
// policy when its attempts are gone. It reports whether the delivery is to be
// handled again on this worker.
//
// the retry interaction decides HOW the message gets its next attempt.
//
// Once the handlers have been cut (cut), a failed message only goes back to
// the broker. The cut cancelled the handler's context, so its failure is most
// likely that cancellation and says nothing about the message: counted, it
// halted the run with a *PoisonError for a message nothing was wrong with
// whenever it was the last attempt or the run stopped on failure, and a
// strict retry with no backoff called the handler again, once for every
// attempt left, on a message a prompt Close had already given back.
func (r *runner) retry(it *runItem, d *Delivery, err error, delay time.Duration) bool {
	if r.cut() {
		r.sendBack(it)
		return false
	}
	if r.exhausted(it, d) {
		r.exhaust(it, d, err)
		return false
	}
	switch r.cfg.orderMode {
	case OrderingStopOnFailure:
		r.poison(it, d, err)
		return false
	case OrderingStrict:
		if !r.holdLane(it, delay) {
			return false
		}
		it.attempts++
		return true
	default:
		r.requeueAfter(it, delay)
		return false
	}
}

// postpone offers a message whose handler never ran again after delay, or
// after the configured backoff when delay is not positive. It reports whether
// the delivery is to be handled again on this worker.
//
// The runner holds the delivery and calls the chain again wherever it can,
// because a message that goes back to the broker comes back counted: most
// brokers count every redelivery, so a message postponed a few times behind
// a rate limit met WithMaxAttempts on its first real failure and halted the
// runner, or was dead-lettered or skipped after one handler call. it.attempts
// is not moved while it is held, which is what keeps the bound exact.
func (r *runner) postpone(it *runItem, d *Delivery, delay time.Duration) bool {
	if delay <= 0 {
		delay = r.cfg.backoff.Delay(attemptOf(it, d) + 1)
	}
	if delay <= 0 {
		// A run configured with no backoff still does not offer a refused
		// delivery again at once. Nothing about an immediate second offer is
		// different, and a duplicate refused until its first copy was
		// handled spun its worker for the whole of that handler.
		delay = minPostpone
	}
	if r.bh == nil && r.cfg.orderMode != OrderingRelaxed {
		// An ordered run holds its lane, as a strict retry does, so that
		// nothing overtakes the message.
		return r.holdLane(it, delay)
	}
	var refused <-chan struct{}
	if r.guard != nil {
		refused = r.guard.holdOn(it)
	}
	for {
		if !r.holdsPostponed(it, d, delay) {
			r.requeueAfter(it, delay)
			return false
		}
		// The wait also ends when the driver refuses an extension of the
		// delivery's lease, which a relaxed run may be holding it on the
		// strength of, and the hold is decided again for what is left of
		// it. Read once, as the hold began, the refusal was missed, and
		// the delivery was held past the lease the broker then took back.
		left, ok := r.waitOr(it, delay, refused)
		if !ok {
			// The runner is stopping, and the message goes back rather than
			// waiting for a runner that will not call the chain again.
			r.requeue(d)
			return false
		}
		if left <= 0 {
			return true
		}
		delay = left
	}
}

// minPostpone is the shortest wait a postponement gets, for a refusal that
// names no delay on a run whose backoff is zero.
const minPostpone = time.Millisecond

// holdsPostponed reports whether a delivery postponed for delay waits on its
// worker rather than going back to the broker.
//
// A batch runner never holds one: it cannot call its handler again for one
// delivery of a batch. An ordered run holds its lane instead (holdLane).
//
// A relaxed run holds it while the lease allows: when the runner extends the
// lease, when the driver reports none, or when the wait takes at most half of
// what is left of it, so the handler that runs afterwards still has the other
// half. A longer wait goes back to the broker, because a delivery held past
// its lease is redelivered underneath the worker holding it.
//
// The runner extends the lease only while its scheduler does: an extension
// the driver refused stops the scheduler extending it (leaseScheduler.extend),
// and the delivery is then held only within the lease the driver granted at
// delivery, the one expiry the runner can be sure of. A refusal that arrives
// during the hold ends the wait, and postpone asks again for what is left of
// it. Held because the run had a scheduler, a postponement outlived the
// lease.
func (r *runner) holdsPostponed(it *runItem, d *Delivery, delay time.Duration) bool {
	switch {
	case r.bh != nil:
		return false
	case r.leases != nil && it.lease.keeps():
		return true
	}
	expires := d.Info().LeaseExpires
	return expires.IsZero() || delay <= expires.Sub(r.c.clock.Now())/2
}

// holdLane holds the lane of an ordered run for delay, with the delivery in
// slot it at the head of it, so that nothing behind it overtakes it. It
// reports whether the delay has passed and the delivery is to be handled
// again. When it has not, the delivery has gone back to the broker, and with it
// the later messages of its key (sendBack).
//
// The lane is held for the whole delay while the leases on it allow that, and
// in a run that may not extend them, and otherwise for as long as they do
// (laneGuard.spare). It used to be held for the whole delay whatever the leases
// on it were, and past them the broker handed the lane's messages to another
// consumer, the later ones first if it did not keep the order itself. What time
// there is is waited out before the lane goes back, so that a message that
// cannot be handled yet does not come back at once.
//
// A stopping runner gives the delivery back rather than have it handled again,
// so a shutdown in the middle of a backoff loses nothing.
func (r *runner) holdLane(it *runItem, delay time.Duration) bool {
	for {
		limit := time.Duration(math.MaxInt64)
		if r.guard != nil {
			limit = r.guard.spare(it)
		}
		wait := min(delay, limit)
		if _, ok := r.waitOr(it, wait, nil); !ok || limit <= 0 {
			break
		}
		if delay -= wait; delay <= 0 {
			return true
		}
		if !r.extends {
			break
		}
		// By now the driver has moved the lease that set the limit, or it is
		// one to give the lane back for.
	}
	r.sendBack(it)
	return false
}

// sendBack requeues a delivery its handler was given, for an immediate
// redelivery. In an ordered run the later messages of its key go back behind
// it, unhandled (giveLaneBack).
//
// Only the delivery held at the head of the lane used to go back, when the
// run was stopped, and the rest of the lane was handled as it drained, ahead
// of it.
func (r *runner) sendBack(it *runItem) {
	if !r.ordered() {
		r.requeue(&it.d)
		return
	}
	if it.watch.h == nil {
		r.guard.adopt(it)
	}
	r.giveLaneBack(it, true)
}

// giveLaneBack requeues the delivery in slot it, which its lane's worker has
// come to, and, with later, the later ones of its key that the run has, at once
// and in their order (laneGuard.takeOff). Later ones that still come up on the
// lane are given back then (turnedAway).
//
// They used to go back one at a time, as the worker reached them, with messages
// of other keys handled in between. Each of those acknowledgements let the
// broker send one more message of the key, ahead of the ones still on the lane.
//
// When the driver refuses to give one back, or cannot say whether it did, the
// broker hands that message on once its lease has run out. The worker waits for
// that before it gives back the next, which would overtake it otherwise. The broker
// may count the lease from a little later than the driver does, so it waits for as
// long after that as a message may be on its way (onItsWay). A run that is stopping
// does not wait.
func (r *runner) giveLaneBack(it *runItem, later bool) {
	g := r.guard
	for i, off := range g.takeOff(it, later) {
		o := off.it
		went, ends := sentBack{msg: g.identify(o), try: o.d.Info().Attempt}, g.until(o)
		g.letGo(o, o.watch.h)
		back := r.requeue(&o.d)
		at := g.now()
		if sure := ends + int64(onItsWay); !back && ends < math.MaxInt64 && sure > at {
			_, _ = r.waitOr(it, time.Duration(sure-at), nil)
			at = max(at, ends)
		}
		went.at, went.over = at, min(ends, at)
		g.remember(o, went, later && i == 0)
		if off.instead != nil {
			// The old slot must not keep the message's storage until the
			// worker comes to it on the lane.
			o.d, o.received = Delivery{}, Message{}
			r.free.put(off.instead)
		}
	}
}

// waitOr waits for delay, until wake is signalled or until the runner stops.
// It reports how much of delay was left when wake was signalled, zero once the
// wait has completed, and false when the runner is stopping. A nil wake is
// never signalled. The clock is read only for a wait that can be woken.
//
// The timer belongs to the admission slot and is reset rather than recreated,
// so a runner arms at most one timer per slot however many times a delivery
// is retried, and none at all until something fails (rule 3).
func (r *runner) waitOr(it *runItem, delay time.Duration, wake <-chan struct{}) (time.Duration, bool) {
	if delay <= 0 {
		return 0, true
	}
	var start time.Time
	if wake != nil {
		start = r.c.clock.Now()
	}
	r.armHold(it, delay)
	defer it.hold.Stop()
	select {
	case <-it.hold.C():
		return 0, true
	case <-r.fetchCtx.Done():
		return 0, false
	case <-r.halted:
		return 0, false
	case <-wake:
		return delay - r.c.clock.Now().Sub(start), true
	}
}

// armHold sets the slot's hold timer for delay, creating it the first time.
func (r *runner) armHold(it *runItem, delay time.Duration) {
	if it.hold == nil {
		it.hold = r.c.clock.NewTimer(delay)
		return
	}
	it.hold.Reset(delay)
}

// exhaust applies the failure policy to a message that has run out of
// attempts.
func (r *runner) exhaust(it *runItem, d *Delivery, err error) {
	switch r.cfg.policy {
	case FailureDeadLetter:
		r.deadLetter(it, d, err)
	case FailureSkip:
		// the one destructive policy. It is never reached without
		// WithFailurePolicy(FailureSkip).
		r.ack(d)
	case FailureInfiniteRequeue:
		r.requeueAfter(it, r.cfg.backoff.Delay(attemptFloor(d)+1))
	default:
		// FailureHalt, and FailureDefault, which resolveRun has already
		// resolved into one of the others. The rule "otherwise halt" is
		// also the answer for a policy value this runner does not know:
		// halting is the disposition that cannot lose the message.
		r.poison(it, d, err)
	}
}

// exhausted reports whether this delivery has used up its attempts.
//
// Delivery.Attempt is the broker's count and is zero for a broker that does
// not keep one, so a message this runner gave back can never be reported
// exhausted for such a broker — recorded rather than
// guessed at.
//
// A delivery this runner HELD is different: it never left the process, so the
// count is exact whatever the broker does, and it is what bounds a strictly
// ordered retry loop.
func (r *runner) exhausted(it *runItem, d *Delivery) bool {
	if it.attempts > 0 {
		return attemptOf(it, d) >= r.cfg.maxAttempts
	}
	return d.Attempt > 0 && d.Attempt >= r.cfg.maxAttempts
}

// attemptOf is the attempt the handler has just finished: the broker's count,
// floored at 1 so that a broker which does not count attempts still gets the
// first interval of the backoff rather than an immediate redelivery, plus the
// attempts this runner made without giving the message back.
func attemptOf(it *runItem, d *Delivery) int { return attemptFloor(d) + it.attempts }

// attemptFloor is the broker's attempt count, floored at 1.
func attemptFloor(d *Delivery) int {
	if d.Attempt < 1 {
		return 1
	}
	return d.Attempt
}

// poison requeues the message and halts the runner with a *PoisonError, which
// is the rule "otherwise halt with CodePoisonMessage".
func (r *runner) poison(it *runItem, d *Delivery, err error) {
	r.halt(poisonOf(it, err))
	r.requeue(d)
}

// poisonOf is the *PoisonError that names the delivery in it and the failure
// err. It reads the slot's metadata and the message as received: a
// middleware may have rewritten the delivery the handler was given, and
// failAs puts the received message back only into a delivery the runner
// settles, never into one it leaves to the handler (stopOn).
func poisonOf(it *runItem, err error) *PoisonError {
	info := it.d.Info()
	return &PoisonError{
		Topic:        info.Topic,
		Subscription: info.Subscription,
		MessageID:    it.received.ID,
		Attempt:      poisonAttempt(it, &it.d),
		Err:          err,
	}
}

// poisonAttempt is the attempt a *PoisonError names: the count exhausted
// bounded the delivery by. A delivery this runner held under OrderingStrict
// never went back to the broker, so the broker's count stayed at the first
// attempt however many the handler had, and the runner's own is the exact
// one. Otherwise it is the broker's count, zero where the broker keeps none.
func poisonAttempt(it *runItem, d *Delivery) int {
	if it.attempts > 0 {
		return attemptOf(it, d)
	}
	return d.Attempt
}

// settleRetries is how many more times the runner offers a settlement the
// driver definitely refused (retriable). A definite refusal leaves the delivery
// settleable (Settler), and the refusals worth retrying are the transient ones
// — a connection being re-established, a broker briefly unavailable — which
// two more attempts on the configured backoff cover without holding a lane
// for long.
const settleRetries = 2

// ack settles the delivery positively, tolerating the handler having done it
// first.
func (r *runner) ack(d *Delivery) {
	err := d.Ack()
	for i := 1; i <= settleRetries && retriable(d, err); i++ {
		r.pause(i + 1)
		err = d.Ack()
	}
	r.settleFailed(d, err)
}

// requeue nacks the delivery for an immediate redelivery. A redelivery after
// a delay is requeueAfter's. It reports what requeueNow does.
//
// A stopping runner requeues only once its fetch loop has returned (see
// awaitStoppedFetch).
func (r *runner) requeue(d *Delivery) bool {
	r.awaitStoppedFetch()
	return r.requeueNow(d)
}

// awaitStoppedFetch waits for the fetch loop to return once the fetch has
// been stopped: by a halt, by Run's context or by ConsumerHandle.Drain.
//
// Stopping the fetch does not call back one already inside the driver, and a
// driver's Fetch may answer a cancelled context with whatever is ready: the
// SPI promises that it returns, not that it returns nothing. A message given
// back while that fetch was in flight came straight back to this runner,
// which gave it back again without handling it (stopped, giveBack) and so
// charged it one more of the broker's attempts for nothing; under
// OrderingStopOnFailure, the very message a halt was about. The wait used to
// be taken only after a halt, so a cancelled Run, and the park ending a hold
// after either, still gave messages back into the fetch.
//
// The wait is short and cannot deadlock. It is never taken on the fetch
// loop's goroutine, which gives back with requeueNow, and everything the loop
// blocks on (a free slot, the fetch gate, the driver's Fetch, room in a lane)
// gives up when the fetch context ends.
func (r *runner) awaitStoppedFetch() {
	if r.fetchCtx.Err() != nil {
		<-r.fetchEnded
	}
}

// requeueNow is requeue without the wait. It is the fetch loop's own, for what
// it fetched and could not dispatch: the loop cannot wait for its own return,
// and a delivery it gives back reaches the broker after the fetch it came from.
//
// It reports false when the broker may hand the message on only once its lease
// has run out: the driver refused every attempt, or cannot say what became of
// the last.
func (r *runner) requeueNow(d *Delivery) bool {
	err := d.Nack()
	for i := 1; i <= settleRetries && retriable(d, err); i++ {
		r.pause(i + 1)
		err = d.Nack()
	}
	back := !refused(d, err) && !isAmbiguousSettlement(err)
	r.settleFailed(d, err)
	return back
}

// refused reports that a settlement failed definitely and left the delivery
// settleable: not settled by anyone, not ambiguous, and its lease not gone.
// It is the cell that answers, rather than the error's code, because a
// handler settling on another goroutine, an unknown outcome and a released
// record all leave the cell somewhere other than Active.
//
// The one exception is ErrClosed: a closed consumer refuses before the cell
// is reached, so the cell is still Active, but no retry can succeed and the
// close has already zeroed InFlight, so releasing the record as well would
// count it out twice and hand it to a dead consumer's free list.
func refused(d *Delivery, err error) bool {
	return err != nil && !errors.Is(err, ErrClosed) && d.handle != nil && d.handle.active(d.gen)
}

// retriable reports that a refused settlement is worth offering again. A
// source with no settlement at all (NATS Core) refuses every one with
// ErrNotSettleable before the cell is reached, so the cell is still Active,
// but no retry can succeed: offered again, each message cost two more
// SettleFailures and two backoff pauses on its lane. Such a delivery is still
// given up as lost (settleFailed), which is what counts it out of InFlight.
//
// A settlement that succeeded returns at the first test, so the path every
// delivery takes makes the one call it made when it asked refused.
func retriable(d *Delivery, err error) bool {
	return err != nil && refused(d, err) && !errors.Is(err, ErrNotSettleable)
}

// pause waits out the configured backoff before a settlement is offered
// again. attempt counts the settlement's attempts from 1, as Backoff.Delay
// does, so the first retry is attempt 2 and waits the first interval. A
// stopping runner does not wait: the attempt is still made, because
// a settlement is the one thing a drain must not skip.
func (r *runner) pause(attempt int) {
	delay := r.cfg.backoff.Delay(attempt)
	if delay <= 0 {
		return
	}
	t := r.c.clock.NewTimer(delay)
	defer t.Stop()
	select {
	case <-t.C():
	case <-r.fetchCtx.Done():
	case <-r.halted:
	}
}

// settleFailed gives up a delivery whose settlement was still refused after
// its retries. Leaving it live is what stranded it: the runner recycles the
// slot, nothing holds the Delivery any more, and the record kept InFlight
// raised and, under BufferReuse, out of the free list for ever. Released as
// lost, it is the broker's to redeliver when the lease or the connection
// ends. It counts nothing: the settlement already counted its own failure in
// ConsumerStats.SettleFailures.
func (r *runner) settleFailed(d *Delivery, err error) {
	if refused(d, err) {
		d.handle.abandon(d.gen)
	}
}

// canDeadLetter reports whether this runner has a dead-letter destination at
// all: a topic it publishes to, or the driver's own route.
func (r *runner) canDeadLetter() bool { return r.dlq != nil || r.cfg.nativeDLQ }

// halt records the first reason the runner stopped and unblocks the fetch.
//
// Cancelling the fetch context is what makes a halt prompt: a fetch parked in
// a driver would otherwise keep the runner alive until the next message
// arrived. The handler's context is NOT cancelled — the specification drains in-flight
// handlers rather than interrupting them.
func (r *runner) halt(err error) {
	r.haltOnce.Do(func() {
		r.haltErr = err
		close(r.halted)
		r.stopFetch()
	})
}

// shutdown is the order for a runner: stop fetching, wait for the
// handlers already in flight within the drain timeout, then close the
// dead-letter publisher and the machinery the handlers were using.
//
// The dead-letter publisher goes AFTER the drain because a handler still
// draining may need to dead-letter its delivery, and the lease scheduler and
// the deadline source go after it for the same reason: a dead-letter
// publication is made while the delivery it is about is still unsettled.
func (r *runner) shutdown() {
	until := r.c.clock.Now().Add(r.cfg.drainTimeout)
	if r.stopFetch != nil {
		r.stopFetch()
	}
	// The held deliveries go back now rather than at the end of their
	// delays: nothing will handle them here again. The park's goroutine
	// gives them back while the lanes drain, and the drain's patience runs
	// from the stop: it used to start once every held delivery had gone
	// back, a requeue round trip each, so a handler still running was cut
	// that much later than WithDrainTimeout says. A worker that parks one
	// during the drain finds the park closed and gives it back itself.
	parked := r.closePark()
	if r.lanes != nil {
		r.drain()
		_ = r.lanes.close()
	}
	if parked != nil {
		<-parked
	}
	if r.dlq != nil {
		// Every lane has drained, so no handler can still be about to
		// dead-letter anything; the publications that were in flight have
		// returned, and the context that bounded them ends here.
		r.stopDLQ()
		r.closeDLQ(until)
	}
	if r.leases != nil {
		r.leases.close()
	}
	if r.deadlines != nil {
		_ = r.deadlines.Close()
	}
	// Last: the handlers are gone, so nothing is using the context any more,
	// and vet's lostcancel is satisfied on every path out of newRunner too.
	r.stopHandlers()
}

// closeDLQ closes the dead-letter publisher. It waits for a driver that is slow
// to close the sink until the drain's patience ends, at until or when it is cut
// short (cutHandlers), and then for a second more, as a Shutdown does
// (lifecycle.CloseGrace). After that the close goes on behind Run, and the
// client, which lists the publisher until it has closed, waits for it before it
// closes the backend. The driver's close takes no context, and one of a minute
// used to hold Run for all of it.
//
// It begins the prompt close and not a graceful one, deliberately: every
// dead-letter publication this runner makes is synchronous and has returned
// before the lane that made it finished draining, so there is nothing admitted
// left to flush.
func (r *runner) closeDLQ(until time.Time) {
	p := r.dlq.live.Load()
	if p == nil {
		// The last one has finished, and no publication opened another.
		return
	}
	p.beginClose()
	patience := r.c.clock.NewTimer(until.Sub(r.c.clock.Now()))
	defer patience.Stop()
	select {
	case <-p.finished():
		return
	case <-patience.C():
	case <-r.runCtx.Done():
	}
	grace := r.c.clock.NewTimer(lifecycle.CloseGrace)
	defer grace.Stop()
	select {
	case <-p.finished():
	case <-grace.C():
	}
}

// drain waits for the handlers already in flight, bounded by the drain
// timeout (the specification's "wait for in-flight handlers within DrainTimeout").
//
// When the patience runs out the handlers' context is cancelled — the only
// lever there is over a running goroutine — and lanes.close then still waits
// for them, because an item abandoned in a lane is an unsettled delivery
// nobody was told about. A handler that reads its context stops; one that
// does not still delays the shutdown, and says so by delaying it.
func (r *runner) drain() {
	t := r.c.clock.NewTimer(r.cfg.drainTimeout)
	defer t.Stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.lanes.pool.Drain(r.runCtx)
	}()
	select {
	case <-done:
	case <-t.C():
		// The handlers are told before a Shutdown waiting on expired goes
		// on to close the source under them.
		r.cutHandlers()
		close(r.expired)
	}
}

// cutHandlers is what a drain spends when it runs out of patience: the
// handlers' contexts are cancelled, and so is every dead-letter publication.
// It is the runner's own drain timeout that spends it, a consumer's
// Shutdown whose context ended first, or a prompt Close, which has no
// patience to spend: it closes the source under the handlers at once. It is
// idempotent and safe from any goroutine.
//
// A dead-letter publication outlives Run's context on purpose, but not the
// drain's patience: lanes.close waits for the worker making it, and stopDLQ
// would otherwise run only after that wait. The publication fails and its
// delivery is requeued, which loses nothing.
//
// No lease is extended any longer either. A handler that does not end with its
// context would otherwise keep its message, and in an ordered run the lane, for
// as long as it runs in a process that has given up on it.
func (r *runner) cutHandlers() {
	r.stopHandlers()
	if r.stopDLQ != nil {
		r.stopDLQ()
	}
	if r.leases != nil {
		r.leases.halt()
	}
}

// cut reports whether cutHandlers has run. The handlers' context is runCtx,
// which nothing else cancels until shutdown, once every handler has finished;
// WithHandlerTimeout and the lease deadline narrow a context derived from it
// and leave runCtx itself alone.
func (r *runner) cut() bool { return r.runCtx.Err() != nil }

// result decides what Run answers with, once everything has drained.
//
// The halt wins over the context: a runner that halted stopped for a reason
// the caller has no other way to learn, while a cancelled context is
// something the caller did. The specification's "Run returns ctx.Err() after drain" is
// the second branch and is what an uneventful shutdown takes.
func (r *runner) result(ctx context.Context, err error) error {
	select {
	case <-r.halted:
		if r.haltErr != nil {
			return r.haltErr
		}
	default:
	}
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	if r.c.closed() {
		// the specification's "Run returns ErrClosed when the consumer closed", which is
		// also what a consumer SHUTDOWN looks like from here: the Draining
		// phase cancels the fetch, so the loop's own error is the
		// cancellation rather than the reason for it.
		return ErrClosed
	}
	return err
}

// noHandler reports whether h is nil or a nil HandlerFunc. A nil func
// converted to Handler is a non-nil interface, so h == nil alone let it
// through, and every delivery then panicked inside the runner until the
// first message halted the run as poison.
func noHandler(h Handler) bool {
	f, isFunc := h.(HandlerFunc)
	return h == nil || isFunc && f == nil
}

// The runner's configuration failures. The specification names no sentinel for an invalid
// configuration and errors.Is matches by code, so a caller compares
// CodeOf(err) against CodeInvalidConfig — or, for the second runner, against
// CodeConflict.
var (
	errRunNoHandler         = errcode.New(errcode.InvalidConfig, "iqmq: Run needs a handler")
	errNoRunOption          = errcode.New(errcode.InvalidConfig, "iqmq: run option names no setting")
	errRunConcurrency       = errcode.New(errcode.InvalidConfig, "iqmq: concurrency is below 1 or above MaxConcurrency")
	errRunMaxInFlight       = errcode.New(errcode.InvalidConfig, "iqmq: max in flight is below 1 or above MaxPrefetch")
	errRunMaxAttempts       = errcode.New(errcode.InvalidConfig, "iqmq: max attempts is below 1")
	errRunNilBackoff        = errcode.New(errcode.InvalidConfig, "iqmq: retry backoff is nil")
	errRunFailurePolicy     = errcode.New(errcode.InvalidConfig, "iqmq: failure policy is not a policy")
	errRunSettlement        = errcode.New(errcode.InvalidConfig, "iqmq: settlement mode is not a mode")
	errRunNoDeadLetter      = errcode.New(errcode.InvalidConfig, "iqmq: FailureDeadLetter needs WithDeadLetter")
	errRunNoDeadLetterTopic = errcode.New(errcode.InvalidConfig, "iqmq: WithDeadLetter names no topic")
	errRunAlreadyRunning    = errcode.New(errcode.Conflict, "iqmq: the consumer already has a runner")

	errRunOrdering               = errcode.New(errcode.InvalidConfig, "iqmq: ordering is not an ordering")
	errRunOrderingMode           = errcode.New(errcode.InvalidConfig, "iqmq: ordering mode is not a retry interaction")
	errRunOrderingModes          = errcode.New(errcode.InvalidConfig, "iqmq: WithOrderingByKey takes at most one mode")
	errRunHandlerTimeout         = errcode.New(errcode.InvalidConfig, "iqmq: handler timeout is not positive")
	errRunLeaseExtension         = errcode.New(errcode.InvalidConfig, "iqmq: lease extension lead is not positive")
	errRunDrainTimeout           = errcode.New(errcode.InvalidConfig, "iqmq: drain timeout is not positive")
	errRunDeadLetterConfirmation = errcode.New(errcode.InvalidConfig, "iqmq: dead-letter confirmation is not a confirmation mode")
	errRunNoLeaseExtension       = errcode.New(errcode.Unsupported, "iqmq: the driver cannot extend a delivery's lease")
	errRunTwoDeadLetters         = errcode.New(errcode.InvalidConfig, "iqmq: WithDeadLetter and WithNativeDeadLetter name two destinations")
	errRunNoNativeDeadLetter     = errcode.New(errcode.Unsupported, "iqmq: the driver has no dead-letter route of its own")

	errRunDeadLetterConfirmationUnused = errcode.New(errcode.InvalidConfig, "iqmq: WithDeadLetterConfirmation needs WithDeadLetter")
)

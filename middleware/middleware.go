// Package middleware ships the API's middleware set: small,
// off by default, each one composable with mq.Chain and each one measured.
//
// # Two directions, one package
//
// The specification declares two types and this package uses both. Most of the set wraps
// a handler and is an mq.Middleware:
//
//	Recover · Timeout · Retry · Logging · CorrelationID · RateLimit ·
//	CircuitBreaker · Filter · Dedup · Validate · Compress · Encrypt · Metrics
//
// Four wrap a publication instead and are mq.PublishMiddleware, because
// stamping an identifier or a timestamp, compressing a body or sealing one is
// something done to a message on its way out:
//
//	ID · Timestamp · PublishCompress · PublishEncrypt
//
// Compress and Encrypt appear on both sides for that reason: Compress
// decompresses an inbound body under a hard limit and PublishCompress
// produces one, Encrypt opens an inbound body and PublishEncrypt seals one.
// WrapPublisher is what makes a publish chain usable, since the core has no
// publisher option that takes one.
//
// # Composition happens once
//
// A chain is composed when the runner starts and never per message (
// rule 6). Nothing in this package composes anything per delivery, and
// BenchmarkMiddleware holds the composed chain of five no-ops to the specification's
// 30 ns budget — a figure only reachable if the composition is hoisted. A
// middleware that is not configured returns the handler it was given
// unchanged, so an unused middleware costs nothing at all: not a branch a
// message, not a frame.
//
// # Settling is the middleware's job when it short-circuits
//
// A middleware that refuses a delivery before the handler has taken the
// handler's place, and the handler is what settles under
// mq.SettlementManual. Filter, Validate and Dedup therefore settle the
// delivery themselves — Filter and Dedup ack, Validate dead-letters — and
// return nil, so the runner's own settlement is a no-op under the automatic
// modes and nothing stalls under the manual one. A middleware that returned
// without settling would hold the lease until it expired and the message
// would be redelivered for ever.
//
// # Clocks and observers
//
// Every middleware that measures or schedules takes an mq.Clock, and the
// default is the wall clock. Nothing reads a clock unless the middleware that
// needs it is installed ("nil hooks ⇒ no event allocation, no
// time.Now").
package middleware

import (
	"errors"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/internal/errcode"
)

// Errors this package's middlewares return. Each carries a portable code, so
// errors.Is against the root package's sentinels holds.
//
// the matching rule is by CODE, not by identity: errors.Is(err, X) is
// true for any error carrying X's code. So these sentinels tell a caller what
// KIND of failure happened -- a rate limit is CodeThrottled, an open circuit
// is CodeUnavailable -- and two of them that share a code (ErrNotSealed and
// ErrNotAuthentic, both CodeCorruptMessage) are told apart by their message
// rather than by errors.Is. That is the repository's rule and not this
// package's; a caller who needs to distinguish two failures with one code
// compares the messages or branches earlier.
var (
	// ErrRateLimited (CodeThrottled) reports a delivery the rate limiter gave
	// back to the broker.
	ErrRateLimited error = errcode.New(errcode.Throttled, "iqmq/middleware: rate limit exceeded")
	// ErrCircuitOpen (CodeUnavailable) reports a delivery the circuit breaker
	// refused without calling the handler.
	ErrCircuitOpen error = errcode.New(errcode.Unavailable, "iqmq/middleware: circuit is open")
	// ErrFiltered (CodeInvalidArgument) names a delivery the Filter predicate
	// rejected, for a caller that records one from FilterWith's observer.
	// Nothing in this package returns or reports it: Filter acks such a
	// delivery and returns nil, and the observer is given no error.
	ErrFiltered error = errcode.New(errcode.InvalidArgument, "iqmq/middleware: delivery filtered out")
	// ErrDuplicate (CodeConflict) names a delivery whose key Dedup's store had
	// already seen, for a caller that records one from DedupConfig.OnDuplicate.
	// Nothing in this package returns or reports it: Dedup acks such a
	// delivery and returns nil, and OnDuplicate is given the key, not an
	// error.
	ErrDuplicate error = errcode.New(errcode.Conflict, "iqmq/middleware: duplicate delivery")
	// ErrTooLarge (CodeMessageTooLarge) reports a body whose decompressed
	// size would exceed the configured limit. Nothing that large is ever
	// allocated: the limit is applied while decompressing, not after.
	ErrTooLarge error = errcode.New(errcode.MessageTooLarge, "iqmq/middleware: decompressed body exceeds the limit")
	// ErrNotSealed (CodeCorruptMessage) reports a body the encryption
	// middleware cannot open: too short to hold a nonce, or not sealed at
	// all.
	ErrNotSealed error = errcode.New(errcode.CorruptMessage, "iqmq/middleware: body is not sealed")
	// ErrNotAuthentic (CodeCorruptMessage) reports a sealed body whose
	// authentication tag does not verify: it was tampered with, truncated, or
	// sealed under another key.
	ErrNotAuthentic error = errcode.New(errcode.CorruptMessage, "iqmq/middleware: sealed body does not authenticate")
	// ErrNoKey (CodeInvalidConfig) reports a key the provider does not have.
	ErrNoKey error = errcode.New(errcode.InvalidConfig, "iqmq/middleware: no key for this message")
	// ErrInvalidConfig (CodeInvalidConfig) reports a middleware configuration
	// a constructor refuses. Constructors return it: a configuration
	// error is discovered once, at construction, and must not become a
	// per-delivery failure.
	ErrInvalidConfig error = errcode.New(errcode.InvalidConfig, "iqmq/middleware: invalid configuration")
)

// IDFunc produces an identifier. It must be safe for concurrent use.
type IDFunc func() string

// wallClock is the default mq.Clock: package time. It is here and not in the
// root because the root exports no clock — WithClock's default is internal —
// and every middleware that measures or schedules needs one it can be given
// instead.
type wallClock struct{}

// Now returns the current time.
func (wallClock) Now() time.Time { return time.Now() }

// NewTimer returns a single-shot timer.
func (wallClock) NewTimer(d time.Duration) mq.Timer { return wallTimer{time.NewTimer(d)} }

// wallTimer adapts *time.Timer to mq.Timer.
type wallTimer struct{ t *time.Timer }

// C returns the expiry channel.
func (w wallTimer) C() <-chan time.Time { return w.t.C }

// Stop prevents the timer from firing.
func (w wallTimer) Stop() bool { return w.t.Stop() }

// Reset re-arms the timer.
func (w wallTimer) Reset(d time.Duration) bool { return w.t.Reset(d) }

// clockOr returns c, or the wall clock when c is nil.
func clockOr(c mq.Clock) mq.Clock {
	if c == nil {
		return wallClock{}
	}
	return c
}

// ackAndStop settles d positively for a middleware that decided the handler
// must not see it, and returns what the middleware should return.
//
// The ack is the point. A middleware that short-circuits the handler has
// taken the handler's place, and under mq.SettlementManual the handler is
// what settles — so a middleware that simply returned nil would leave the
// lease held until it expired and the message would be redelivered for ever.
// Under the automatic modes the runner sees a delivery that is already
// settled and does not overrule it.
//
// ErrAlreadySettled is not a failure here: another goroutine, or an inner
// middleware, may have settled it first, and the delivery is settled either
// way. Nor is ErrNotSettleable: a delivery from a source with no settlement
// (NATS Core) has nothing to settle, and the runner treats a handler that
// returned nil on it as complete. Returned, it made the middleware's
// deliberate drop a failed handler, which the runner retried, dead-lettered
// or halted on. Any other failure is returned, so that a delivery which
// could not be settled reaches the runner's failure path instead of being
// forgotten.
func ackAndStop(d *mq.Delivery) error {
	err := d.Ack()
	switch {
	case err == nil, errors.Is(err, mq.ErrAlreadySettled), errors.Is(err, mq.ErrNotSettleable):
		return nil
	default:
		return err
	}
}

// rejectAndStop settles d terminally for a middleware that refused it, and
// returns what the middleware should return.
//
// Reject is Nack(NackDeadLetter): a message the application refuses is not a
// message to drop ("never skip"). A backend with no dead-letter
// destination answers ErrUnsupported and settles nothing, which leaves the
// delivery settleable, and a source with no settlement at all (NATS Core)
// answers ErrNotSettleable. Either way nothing has dead-lettered the message,
// so the decision is handed to the runner as mq.DeadLetter(cause), and the
// runner's own dead-letter route, or its halt when there is none, decides.
func rejectAndStop(d *mq.Delivery, cause error) error {
	err := d.Reject()
	switch {
	case err == nil, errors.Is(err, mq.ErrAlreadySettled):
		return nil
	case errors.Is(err, mq.ErrUnsupported), errors.Is(err, mq.ErrNotSettleable):
		return mq.DeadLetter(cause)
	default:
		return err
	}
}

// contextKey is this package's context key type. It is unexported so that no
// other package can collide with it.
type contextKey uint8

const (
	// keyCorrelation carries the delivery's correlation id.
	keyCorrelation contextKey = iota
	// keyTrace carries the parsed W3C trace context.
	keyTrace
)

// Compile-time proof that every constructor in this package produces the type
// the specification declares, so a rename of either type is caught here rather than at a
// caller.
var (
	_ mq.Middleware                                      = Recover(nil)
	_ func(time.Duration) (mq.Middleware, error)         = Timeout
	_ func(RetryConfig) (mq.Middleware, error)           = Retry
	_ mq.Middleware                                      = Logging(nil)
	_ mq.Middleware                                      = CorrelationID(CorrelationConfig{})
	_ func(RateLimitConfig) (mq.Middleware, error)       = RateLimit
	_ func(BreakerConfig) (mq.Middleware, error)         = CircuitBreaker
	_ mq.Middleware                                      = Filter(nil)
	_ mq.Middleware                                      = Dedup(DedupConfig{})
	_ mq.Middleware                                      = Validate(nil)
	_ func(CompressConfig) (mq.Middleware, error)        = Compress
	_ mq.Middleware                                      = Encrypt(EncryptConfig{})
	_ mq.Middleware                                      = Metrics(nil, nil)
	_ mq.PublishMiddleware                               = ID(nil)
	_ mq.PublishMiddleware                               = Timestamp(nil)
	_ func(CompressConfig) (mq.PublishMiddleware, error) = PublishCompress
	_ mq.PublishMiddleware                               = PublishEncrypt(EncryptConfig{})
)

// headersWithout returns h less every pair under key, as a header set of its
// own, or h itself when key is absent.
//
// It builds a new set rather than deleting from h because a received header
// set is borrowed: on the memory driver it is the broker's own record, which
// every redelivery and every other subscription reads, and the runner
// dead-letters and retries the message as it was received. Deleting in place
// took the key out of all of them and left a pair with no key where it had
// been, so a dead-lettered or redelivered message lost the header that said
// how to read its body.
func headersWithout(h *mq.Headers, key string) mq.Headers {
	if _, ok := h.Get(key); !ok {
		return *h
	}
	var out mq.Headers
	for k, v := range h.All() {
		if k != key {
			out.Add(k, v)
		}
	}
	return out
}

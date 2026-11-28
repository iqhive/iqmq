package claimcheck

import (
	"context"
	"crypto/sha256"
	"errors"

	mq "github.com/iqhive/iqmq"
)

// Defaults.
const (
	// DefaultThreshold is the body size at or above which a publication is
	// checked into the store.
	//
	// 64 KiB is below every shipped driver's limit with room to spare, which
	// is the property that matters: a threshold above a broker's own maximum
	// would let a message be refused by the driver before this middleware
	// had a chance to park it, which is the one configuration that makes the
	// package useless.
	DefaultThreshold = 64 << 10
	// DefaultMaxPayload bounds what a consumer will fetch for one message.
	// the cap, applied to a body that arrives from a store rather than
	// from a broker.
	DefaultMaxPayload = 64 << 20
)

// Config configures the two middlewares.
type Config struct {
	// Store holds the payloads. Required.
	Store Store
	// Threshold is the smallest body that gets checked in. Zero takes
	// [DefaultThreshold]; negative is refused.
	//
	// A body under it is published as it is, so a topic carries a mixture of
	// checked and unchecked messages and the consumer tells them apart by
	// the reference's magic. That is deliberate: checking in a 200-byte
	// message costs two round trips to save nothing.
	Threshold int
	// MaxPayload bounds a fetched payload. Zero takes
	// [DefaultMaxPayload]; negative is refused. There is no unlimited.
	MaxPayload int64
	// Digest is the algorithm recorded in each reference. The zero value is
	// [DigestSHA256]; [DigestNone] must be named explicitly.
	Digest Digest
	// RequireDigest refuses an inbound reference that carries no digest.
	//
	// Off by default only so that a deployment which deliberately chose
	// [DigestNone] can read its own messages. Anything else should set it:
	// without a digest the payload is an unauthenticated body from an
	// external system, and a consumer that accepts one accepts whatever is
	// at that key now.
	RequireDigest bool
	// AllowForeignStore accepts a reference naming a store other than
	// [Store.Name].
	//
	// Off by default, which refuses with [ErrWrongStore]. On is for the
	// migration between two buckets, where the consumer reads the new one
	// and must still fetch from references written against the old -- and it
	// is honest about what it then does: it asks its own store for the key
	// regardless of which store the reference named, so it is only correct
	// while both names address the same objects. It does not widen which
	// keys the store reads: s3store reads only its own prefix and answers a
	// key under another with ErrWrongStore, so a change of prefix needs a
	// Store that sends each key to the store whose prefix it has.
	AllowForeignStore bool

	// digestNamed distinguishes "the caller did not set Digest" from "the
	// caller asked for DigestNone", so that the zero value of an exported
	// field can mean the SAFE default rather than the absent one. It is
	// unexported and set only by [WithoutDigest], which is what makes
	// DigestNone unreachable by forgetting a field. The alternative -- a
	// *Digest, or a second exported bool -- moves the awkwardness into every
	// caller's code, and this package's default has to be the safe one.
	digestNamed bool
}

func (c Config) resolve() (Config, error) {
	if c.Store == nil || c.Threshold < 0 || c.MaxPayload < 0 {
		return Config{}, ErrInvalidConfig
	}
	if c.Threshold == 0 {
		c.Threshold = DefaultThreshold
	}
	if c.MaxPayload == 0 {
		c.MaxPayload = DefaultMaxPayload
	}
	if c.Digest == DigestNone && !c.digestNamed {
		c.Digest = DigestSHA256
	}
	if c.Digest != DigestNone && c.Digest != DigestSHA256 {
		return Config{}, ErrUnknownDigest
	}
	if c.Store.Name() == "" || len(c.Store.Name()) > MaxStoreLen {
		return Config{}, ErrInvalidConfig
	}
	return c, nil
}

// WithoutDigest returns cfg with [DigestNone] selected deliberately.
//
// It exists so that DigestNone cannot be reached by forgetting to set a
// field. A caller who writes it has said, in the source, that the payload
// store is trusted to return the bytes that were put there.
func WithoutDigest(cfg Config) Config {
	cfg.Digest = DigestNone
	cfg.digestNamed = true
	return cfg
}

// PublishCheckIn parks a large outbound body in the store and replaces it
// with a reference.
//
// A body under [Config.Threshold] is left alone. A body that is already a
// reference ([ParseRef] reads it) is left alone: it has been checked in by
// something else, and checking it in again would park a reference and leave
// the payload unreachable.
//
// A body of any size that begins with [Magic], is at least [HeaderLen] bytes
// long and is not a reference is checked in. [CheckOut] tells a reference from
// a body by the magic, so it would refuse that body as a corrupt reference,
// and over the threshold it would go to the broker whole. No version writes a
// reference under Magic that ParseRef refuses (a later layout takes a new
// magic, see Magic), so such a body is always a payload.
// middleware.PublishEncrypt writes a random nonce first, so about one sealed
// body in 2^32 begins that way; a payload format that begins with the magic
// pays a store round trip per message, and its publication fails while the
// store is down. A body published without this middleware, or before this
// version, that begins with the magic is still refused by CheckOut.
//
// A store that cannot be reached FAILS THE PUBLICATION. Nothing is published,
// which is the asymmetry the package documentation explains: a reference to
// an object that was never uploaded is a message that can never be handled.
//
// A publication that DEFINITELY failed gives its messages their bodies back
// and, on a [MemoryStore] or [FileStore], discards the payloads it parked, so
// a retry checks them in again and a failed attempt does not hold the store's
// bound until the TTL. An ambiguous failure keeps them: the message may be in
// the broker, and its payload is then the only copy. So does a partial
// fan-out ([mq.ErrPartial] for one message, or in its *[mq.BatchError] entry),
// which the subscriptions that took it will deliver.
func PublishCheckIn(cfg Config) (mq.PublishMiddleware, error) {
	c, err := cfg.resolve()
	if err != nil {
		return nil, err
	}
	return func(next mq.PublishFunc) mq.PublishFunc {
		return func(ctx context.Context, topic string, ms []*mq.Message, opts []mq.PublishOption) error {
			var parked []parkedBody
			for i, m := range ms {
				if m == nil || !checkInNeeded(m.Body, c.Threshold) {
					continue
				}
				ref, key, err := checkIn(ctx, c, m.Body)
				if key != "" {
					parked = append(parked, parkedBody{index: i, key: key, body: m.Body})
				}
				if err != nil {
					unpark(ctx, c.Store, ms, parked, nil)
					return err
				}
				m.Body = ref
			}
			err := next(ctx, topic, ms, opts)
			if err == nil || len(parked) == 0 || !definitelyRefused(err) {
				return err
			}
			var be *mq.BatchError
			if errors.As(err, &be) && len(be.Errs) != len(ms) {
				// Some of the batch was accepted and there is no telling
				// which, so every payload stays.
				return err
			}
			unpark(ctx, c.Store, ms, parked, be)
			return err
		}
	}, nil
}

// checkInNeeded reports whether PublishCheckIn parks body: one at or over the
// threshold that is not a reference, and one of any size that CheckOut would
// read as a reference and refuse.
func checkInNeeded(body []byte, threshold int) bool {
	if IsRef(body) {
		_, err := ParseRef(body)
		return err != nil
	}
	return len(body) >= threshold
}

// parkedBody is a message PublishCheckIn checked in: where it is in the batch,
// the key its payload went to, and the body it had before.
type parkedBody struct {
	index int
	key   string
	body  []byte
}

// discarder is a store this package can ask to drop a payload no published
// message references. It is unexported on purpose: [Store] has no Delete for
// the reasons it gives, and only PublishCheckIn, about a payload whose
// publication definitely failed, may call this.
type discarder interface {
	discard(ctx context.Context, key string) error
}

// unpark restores the parked messages' bodies and discards their payloads.
// With be, only the items be reports definitely refused are touched: the
// others were accepted, or may have been.
func unpark(ctx context.Context, s Store, ms []*mq.Message, parked []parkedBody, be *mq.BatchError) {
	d, _ := s.(discarder)
	for _, p := range parked {
		if be != nil && (be.Errs[p.index] == nil || !definitelyRefused(be.Errs[p.index])) {
			continue
		}
		ms[p.index].Body = p.body
		if d != nil {
			// A payload that could not be discarded is left to the TTL,
			// which is where it would have gone without this.
			_ = d.discard(ctx, p.key)
		}
	}
}

// definitelyRefused reports whether a failed publication is known not to
// have reached the broker. A cancelled or expired context is not: a driver
// that returns it bare may have sent the message first. Nor is a partial
// fan-out, which did reach it.
func definitelyRefused(err error) bool {
	return !mq.IsAmbiguous(err) && !partlyAccepted(err) &&
		!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

// partlyAccepted reports whether err is mq.ErrPartial for one publication: a
// fan-out the broker took for some of the topic's subscriptions and not the
// others, which the memory engine's FanoutIndependent answers. The message
// is in the broker, on the subscriptions that took it, so its reference is
// delivered and its payload must stay. A *mq.BatchError carries CodePartial
// too, for a batch whose messages' outcomes differ, and says nothing about
// any one message: its entries do, one by one.
func partlyAccepted(err error) bool {
	var be *mq.BatchError
	return mq.CodeOf(err) == mq.CodePartial && !errors.As(err, &be)
}

func checkIn(ctx context.Context, c Config, body []byte) (ref []byte, key string, err error) {
	var sum []byte
	if c.Digest == DigestSHA256 {
		h := sha256.Sum256(body)
		sum = h[:]
	}
	key, err = c.Store.Put(ctx, body)
	if err != nil {
		return nil, "", err
	}
	// The key is returned even when the reference cannot be written, so the
	// caller can discard the payload it names.
	ref, err = AppendRef(nil, c.Store.Name(), key, uint64(len(body)), c.Digest, sum)
	return ref, key, err
}

// CheckOut fetches a checked-in payload and puts it back in the delivery
//
// A body that is not a reference is passed through: a topic carries both, by
// construction, because a body under the threshold is published as it is.
// The two are told apart by [Magic], so a body that begins with it and does
// not parse is refused as a corrupt reference ([ErrNotRef], [ErrBadFlags] or
// [ErrUnknownDigest]). [PublishCheckIn] checks such a body in rather than
// publish it.
//
// The payload replaces the delivery's body for the rest of the chain, and the
// runner keeps the reference it received: a message the handler fails is
// dead-lettered with the reference as its body, never the payload, which on
// the size-limited broker that sent the payload to a store would be refused
// there too.
//
// The order of the checks is the contract:
//
//  1. parse the reference, which allocates nothing;
//  2. refuse a reference whose store is not this consumer's
//     ([ErrWrongStore]) or which carries no digest when one is required
//     ([ErrDigestRequired]) — both before any I/O;
//  3. compare the RECORDED size with the limit and refuse
//     [ErrTooLarge] — before the fetch, so an oversized payload costs no
//     transfer;
//  4. fetch, bounded again by the limit, because the recorded size is a
//     claim;
//  5. verify the fetched payload's length and digest against the reference.
//
// Step 5 is what makes the payload something other than unauthenticated
// remote input, and step 3 is the cap applied where it is cheapest.
//
// A payload the store reports GONE is returned as [mq.DeadLetter] of
// [ErrPayloadGone]: the handler does not run, and the runner applies its
// failure policy on the first attempt -- the message is dead-lettered with the
// reference as its body when a dead-letter topic is configured, and the runner
// halts with a *[mq.PoisonError] when none is -- instead of spending its
// retries and their backoff on an answer that cannot change. errors.Is still
// finds ErrPayloadGone and [mq.CodeOf] still reports CodePoisonMessage.
// Every other failure is returned as it is, so the
// runner's configured backoff and bound decide.
func CheckOut(cfg Config) (mq.Middleware, error) {
	c, err := cfg.resolve()
	if err != nil {
		return nil, err
	}
	return func(next mq.Handler) mq.Handler {
		return mq.HandlerFunc(func(ctx context.Context, d *mq.Delivery) error {
			if !IsRef(d.Body) {
				return next.Handle(ctx, d)
			}
			body, err := checkOut(ctx, c, d.Body)
			if err != nil {
				if errors.Is(err, ErrPayloadGone) {
					// The store answered and the object does not exist.
					// No retry can change that, so the runner is told to
					// apply its failure policy NOW -- dead-letter when a
					// topic is configured, halt otherwise -- rather than
					// after MaxAttempts backoffs that hold the lane for
					// nothing.
					return mq.DeadLetter(err)
				}
				return err
			}
			d.Body = body
			return next.Handle(ctx, d)
		})
	}, nil
}

func checkOut(ctx context.Context, c Config, b []byte) ([]byte, error) {
	ref, err := ParseRef(b)
	if err != nil {
		return nil, err
	}
	if !c.AllowForeignStore && string(ref.Store) != c.Store.Name() {
		return nil, ErrWrongStore
	}
	if c.RequireDigest && ref.Digest == DigestNone {
		return nil, ErrDigestRequired
	}
	if ref.Size > uint64(c.MaxPayload) {
		return nil, ErrTooLarge
	}
	payload, err := c.Store.Get(ctx, ref.KeyString(), c.MaxPayload)
	if err != nil {
		return nil, err
	}
	if err := ref.verify(payload); err != nil {
		return nil, err
	}
	return payload, nil
}

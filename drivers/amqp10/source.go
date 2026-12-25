package amqp10

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
	"github.com/iqhive/iqmq/internal/errcode"
)

// The compile-time proof of the source's surfaces. It hands out a settler and
// nothing else: there is no seek, because AMQP 1.0 has no position to seek to.
var _ mq.Source = (*Source)(nil)

// tokenHeadroom is how much bigger the token table is than the prefetch.
//
// The credit window bounds the deliveries this source HOLDS at the prefetch, so
// a table of exactly that size is nearly right. What makes it not quite right is the sticky unknown: a delivery whose settlement was ambiguous keeps its slot
// for ever, because a slot reused under a token whose fate nobody knows is how an
// unknown settlement becomes a successful one by accident. The headroom is what
// keeps a handful of those from making the table itself the bound, so that the
// condition is reported by the credit window — which has a name for it and a
// counter — rather than by a table that is simply full.
const tokenHeadroom = 4

// Source is one open subscription: the receiving link, the credit window that
// makes the prefetch real, the token table a settlement resolves through, and
// the per-slot storage that makes a fetch allocate nothing.
//
// It is exported for the reason [Sink] is: a broker-specific module has to be
// able to name it, and the critical tests live in another package.
type Source struct {
	linkHolder
	b            *Backend
	topic        string
	subscription string
	address      string
	mapper       *Mapper
	table        *driverkit.TokenTable
	window       *creditWindow
	set          *settler

	link      *receiverLink
	attaching *attach

	// msgs is one iqmq message per token slot.
	//
	// A fetch fills dst with pointers into this array, which is what makes
	// Fetch allocate nothing per call: the core copies the Message VALUE out
	// before it reuses dst, and the Body and the header storage the value
	// points at belong to the delivery and stay valid until it is settled
	// The slot is not reused until its delivery is released, which is
	// exactly the token table's own lifetime — so the two share one index and
	// cannot disagree.
	msgs []mq.Message

	// hdrGen is, per slot, the value of invalidations its header storage was
	// last used under, and it is only touched by the fetch that decodes into
	// the slot. An invalidation frees every slot while handlers may still be
	// reading the deliveries that held them -- unsettled, because their
	// settlement is now refused -- and their header slices share the slot's
	// backing array. A slot freed that way is given new header storage on
	// its next decode rather than having the old array overwritten under
	// them. Only an invalidation costs that allocation, so a fetch in the
	// steady state still allocates nothing.
	hdrGen        []uint64
	invalidations atomic.Uint64

	// live is the held delivery currently occupying each token slot, and it
	// is what makes a close able to hand back what the source is holding.
	//
	// [github.com/iqhive/iqmq/driverkit.TokenTable] offers no iterator over
	// its live slots and no accessor for a slot's generation, so a token
	// cannot be reconstructed from a slot index alone — and a close that
	// guessed would settle the wrong delivery or none. Keeping the tokens
	// here is the same shape drivers/jetstream needed for its stream-sequence
	// index; an iterator or a Sweep on the table would retire both, and that
	// is recorded as this increment's finding about the kit.
	hmu  sync.Mutex
	live []*held

	// dead is the sending link of the dead-letter route, and back the one of a
	// move to the back ([UndecodableToBack]). Each is attached on the first
	// copy that needs it: a source that attached one at open would hold a link
	// on every subscription for a path most of them never take. They are two
	// so that neither waits for a copy the other is sending.
	dead, back sendSlot

	// moves counts the attaches and the give-backs a fetch has started and
	// that have not finished, moves to the back among them
	// ([Source.offFetch]). One is added under mu while the source is not
	// closing, and Close waits for them before it detaches the links they use.
	moves sync.WaitGroup
	// movesEnded is closed once Close has waited for moves. Until then back
	// attaches a link, because a move outlives the close of its source.
	movesEnded chan struct{}
	// unmovable is set once the broker refused a move to the back: a later
	// undecodable delivery on this source is settled as UndecodableNotHere
	// settles it, without another attach ([Source.giveBackUndecodable]).
	unmovable atomic.Bool
	// paused holds a place for each delivery that waits to be moved to the
	// back, or for a session to move it with ([Source.aside]).
	paused chan struct{}

	// fetchMu makes one Fetch at a time, which is the specification's "one active Receive
	// per consumer unless the driver documents otherwise". Settlement is NOT
	// under it: the specification requires a settler to be callable concurrently with a
	// fetch, and a settlement is what frees the room a parked fetch is
	// waiting for.
	fetchMu sync.Mutex
	// fetching is set while a Fetch that has room tops the window up and waits on the
	// link, for [Source.creditFetch]: before that top-up, so that a give-back which
	// does not see it yet has freed its slot in time. A Fetch that waits for room tops
	// up after its wait.
	fetching atomic.Bool

	// The per-source diagnostics. Each counts something the portable API
	// cannot see.
	stale       atomic.Uint64
	undecodable atomic.Uint64

	// The hot-path errors the specification asks to be preallocated per handle.
	errClosed *mq.OpError
}

// held is what a delivery needs in order to be settled later.
//
// It is the [github.com/iqhive/iqmq.DriverDelivery.Ref] of every delivery this
// source hands out, and it is allocated once per delivery — which is what the
// SPI's boxed Ref exists for and is unavoidable here, because an AMQP
// disposition needs the library's own *amqp.Message and the receiver it arrived
// on.
type held struct {
	msg *amqp.Message
	rcv client.Receiver
	// gen is the connection generation the delivery's link belonged to. It is
	// what makes a disposition for a detached or reconnected link detectable
	gen   uint32
	token uint64
	// epoch is the credit window's epoch the delivery was taken in, which is
	// the only window its settlement may be counted against (credit.go).
	epoch uint64
}

// newSource creates the source for one subscription.
//
// The link is NOT attached here. An attach needs the caller's context and a
// source that attached at open would have to decide what to do about a broker
// that is down at that instant — where the answer the specification wants is that the first
// Fetch reports it, retryably, and the next one succeeds.
func (b *Backend) newSource(cfg mq.SourceConfig) (*Source, error) {
	if cfg.Prefetch <= 0 {
		return nil, errUnresolvedPrefetch
	}
	switch cfg.Start.Resolve().Kind() {
	case mq.StartKindLatest, mq.StartKindEarliest:
		// A receiving link attaches to an address and reads what is there. A
		// queue has no history and no position, so "latest" and "earliest"
		// are the same place — which is honest rather than a silent
		// approximation, because the alternative would be to refuse the
		// default position every consumer gets by not choosing.
	case mq.StartKindTime, mq.StartKindSequence:
		return nil, errNoSeek
	default:
		return nil, errBadStartPosition
	}
	address, err := b.profile.SourceAddress(cfg.Topic, cfg.Subscription)
	if err != nil {
		return nil, err
	}
	mapper, err := NewMapper(b.profile, cfg.Metadata, b.caps, !b.cfg.NonDurable)
	if err != nil {
		return nil, err
	}
	credit := cfg.Prefetch
	if b.cfg.MaxCredit > 0 && credit > b.cfg.MaxCredit {
		credit = b.cfg.MaxCredit
	}
	window, err := newCreditWindow(credit)
	if err != nil {
		return nil, err
	}
	table, err := driverkit.NewTokenTable(credit + tokenHeadroom)
	if err != nil {
		return nil, err
	}
	s := &Source{
		b:            b,
		topic:        cfg.Topic,
		subscription: cfg.Subscription,
		address:      address,
		mapper:       mapper,
		table:        table,
		window:       window,
		msgs:         make([]mq.Message, table.Cap()),
		hdrGen:       make([]uint64, table.Cap()),
		live:         make([]*held, table.Cap()),
		errClosed: &mq.OpError{
			Driver: b.profile.Driver, Operation: mq.OpFetch,
			Topic: cfg.Topic, Subscription: cfg.Subscription,
			Code: mq.CodeClosed, Err: mq.ErrClosed,
		},
	}
	s.set = &settler{src: s}
	s.closing, s.movesEnded = make(chan struct{}), make(chan struct{})
	s.paused = make(chan struct{}, maxPausedMoves)
	s.dead = sendSlot{b: b, opts: s.copyOptions, closing: s.closing, errClosed: s.errClosed}
	s.back = sendSlot{b: b, opts: s.copyOptions, closing: s.movesEnded, errClosed: s.errClosed}
	return s, nil
}

// Address is the AMQP address this source's link attaches its source to, which
// is what the profile's naming produced — and on most brokers the one place the
// subscription's name appears.
func (s *Source) Address() string { return s.address }

// CreditStats is this source's credit accounting.
func (s *Source) CreditStats() CreditStats { return s.window.stats() }

// StaleSettlements is how many settlements this source's guard refused with
// ErrLeaseLost.
func (s *Source) StaleSettlements() uint64 { return s.stale.Load() }

// Undecodable is how many deliveries this source gave back to the broker, as
// [Profile.Undecodable] says, because it could not represent them as an iqmq
// message.
func (s *Source) Undecodable() uint64 { return s.undecodable.Load() }

// Fetch blocks until at least one delivery is available, ctx is done or the
// source is closed, and fills dst(n].
//
// It is one blocking wait and a non-blocking drain: the first delivery comes
// from the link's own Receive and the rest from whatever the library has already
// buffered, so a fetch of a batch of a hundred costs one wait rather than a
// hundred. It allocates nothing per fetch — the messages come from per-slot
// storage and the deliveries go into the caller's dst.
//
// # Three things it will not do
//
// It will not hand out more deliveries than the credit window allows, because
// the credit it issues is the room it has; a window with no room WAITS for a
// settlement rather than blocking on a link that has been given no credit,
// which is what keeps a full window from being a deadlock (credit.go).
//
// It will not hand out a delivery it could not decode. Such a delivery is given
// back to the broker as [Profile.Undecodable] says, and the fetch carries on,
// because a message iqmq cannot represent is one a caller can neither read nor
// settle, and handing it over would make it unsettleable.
//
// It will not report a lost connection as a closed source. A link that died
// returns its own error, mapped to CodeUnavailable and retryable, and the next
// Fetch attaches a new link under the new generation.
func (s *Source) Fetch(ctx context.Context, dst []mq.DriverDelivery) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	s.fetchMu.Lock()
	defer s.fetchMu.Unlock()
	defer s.fetching.Store(false)
	for {
		if err := s.checkFetch(ctx); err != nil {
			return 0, err
		}
		s.fetching.Store(false)
		if err := s.window.waitForRoom(ctx, s.closing); err != nil {
			return 0, s.fetchErr(err)
		}
		s.fetching.Store(true)
		link, epoch, err := s.receiver(ctx)
		if err != nil {
			return 0, s.fetchErr(err)
		}
		current, err := s.window.topUp(link.rcv, epoch)
		if err != nil {
			if isLinkGone(err) {
				s.linkLost(ctx, link)
			}
			return 0, s.fetchErr(err)
		}
		if !current {
			// The link went after receiver handed it out: a settlement that
			// heard of its detach dropped it, or the connection went. The
			// next pass attaches its replacement.
			continue
		}
		m, err := link.rcv.Receive(ctx, nil)
		if bad, ok := errors.AsType[*amqp.DecodeError](err); ok {
			// go-amqp could not decode the message, and the link goes on.
			s.takeUnread(link, epoch, bad.Message) //nolint:contextcheck // as for take below
			continue
		}
		if err != nil {
			if s.isClosing() {
				// The specification: a Close unblocks a parked operation, and what it
				// unblocks it with is ErrClosed rather than the link error the
				// close itself caused.
				return 0, s.errClosed
			}
			// A link the peer detached is dropped here and re-attached by
			// the next fetch. Without this the generation check in
			// [Source.receiver] hands back the dead link for ever, because a
			// link detach does not bump the connection generation.
			if isLinkGone(err) {
				s.linkLost(ctx, link)
			}
			return 0, s.fetchErr(err)
		}
		n := 0
		// What take gives back it settles off the fetch under the backend's
		// lifetime, never under ctx ([Source.offFetch]).
		if d, ok := s.take(link, epoch, m); ok { //nolint:contextcheck // see above
			dst[0] = d
			n = 1
		}
		for n < len(dst) {
			// A full window ends the drain, and so does a link that went
			// since the fetch found it: what it buffered went back to the
			// node with it.
			if !s.window.admits(epoch) {
				break
			}
			m := link.rcv.Prefetched()
			if m == nil {
				break
			}
			if d, ok := s.take(link, epoch, m); ok { //nolint:contextcheck // as above
				dst[n] = d
				n++
			}
		}
		if n > 0 {
			return n, nil
		}
		// Everything this wait produced was undecodable and has been released,
		// or came from a link that has gone and that the next pass replaces.
		// The loop is bounded by the peer's credit, and the next iteration
		// blocks, so it cannot spin.
	}
}

// warm attaches the receiving link and issues its credit without fetching.
//
// It takes `fetchMu` like Fetch does, so it cannot race a fetch, and it does
// the first two of Fetch's four steps and neither of the last two: the peer is
// told how much it may send and nothing is read. See [WarmForTest] for the one
// caller and why it exists.
func (s *Source) warm(ctx context.Context) error {
	s.fetchMu.Lock()
	defer s.fetchMu.Unlock()
	for {
		if err := s.checkFetch(ctx); err != nil {
			return err
		}
		link, epoch, err := s.receiver(ctx)
		if err != nil {
			return s.fetchErr(err)
		}
		current, err := s.window.topUp(link.rcv, epoch)
		if err != nil {
			if isLinkGone(err) {
				s.linkLost(ctx, link)
			}
			return s.fetchErr(err)
		}
		if current {
			return nil
		}
		// As in Fetch: the link went after receiver handed it out, so the
		// next pass warms its replacement.
	}
}

// take claims a slot for one native message from a link handed out in epoch
// and builds the delivery.
//
// It reports false for a message this source will not hand over, having already
// released it: the token table was full, the credit window was full (a peer that
// sent more than its credit), the link has gone since the fetch found it, or the
// message could not be decoded.
//
// The token is claimed BEFORE the window counts the delivery, and the order is
// what keeps a dead link's delivery from being handed out with a live token. A
// link loss resets the window before it invalidates the table
// ([Source.invalidateHeld]), so a claim that got a slot the invalidation had
// freed is always followed by a window that refuses it, and a claim made before
// the invalidation is made stale by it. Counting first left a gap: a reset
// between the count and the claim gave a delivery the node already had back a
// token nothing would invalidate, and under `second` its failed settlement kept
// that slot for good.
//
// What it gives back it settles off the fetch ([Source.offFetch]), never under
// the fetch's ctx: the disposition is the driver's own, and go-amqp drops a
// frame whose ctx has ended, so a fetch whose deadline passed at that moment
// left the delivery acquired by a live link that had already forgotten it,
// offered to nobody until the link detached.
func (s *Source) take(link *receiverLink, epoch uint64, m *amqp.Message) (mq.DriverDelivery, bool) {
	rcv := link.rcv
	h := &held{msg: m, rcv: rcv, gen: link.gen, epoch: epoch}
	token, ok := s.table.Claim(h)
	if !ok {
		s.offFetch(func() { s.release(s.b.superCtx, rcv, m, false) })
		return mq.DriverDelivery{}, false
	}
	if !s.window.took(epoch) {
		// The peer exceeded its credit, or the link went and the node has
		// the delivery back (credit.go). Either way the window has no slot
		// to count it in, so the claim is undone and the delivery goes
		// straight back.
		_ = s.table.Release(token)
		s.offFetch(func() { s.release(s.b.superCtx, rcv, m, false) })
		return mq.DriverDelivery{}, false
	}
	h.token = token
	slot := uint32(token)
	s.remember(h, slot)
	msg := &s.msgs[slot]
	// Read AFTER the claim: an invalidation bumps the count before it frees
	// the slots, so a slot this claim got from one is always seen as such.
	if inv := s.invalidations.Load(); s.hdrGen[slot] != inv {
		msg.Headers = mq.Headers{}
		s.hdrGen[slot] = inv
	}
	msg.Topic = s.topic
	lossy, err := s.mapper.Decode(msg, m)
	if err != nil {
		// A message this driver cannot represent is given back the way the
		// profile's rule says ([Source.giveBackUndecodable]). Releasing it plainly
		// would have the broker hand it straight back, and this source would
		// spin on it for ever; rejecting it, where nothing routes a
		// rejection, would destroy a message whose only fault is a body
		// shape iqmq has no field for.
		_ = s.table.Release(token)
		s.forget(h)
		s.giveBackUndecodable(undecoded{msg: m, rcv: link.rcv, epoch: epoch})
		return mq.DriverDelivery{}, false
	}
	if lossy > 0 {
		s.b.lossyFields.Add(uint64(lossy))
	}
	return mq.DriverDelivery{
		Message: msg,
		Info:    s.deliveryInfo(m),
		Token:   token,
		Ref:     h,
		Native:  m,
		// The CONNECTION generation and not the slot's: the slot's is already
		// in the token, and what a settlement has to be checked against is the
		// link the delivery came from (links.go).
		Gen: link.gen,
	}, true
}

// takeUnread is [Source.take] for a message that go-amqp could not decode,
// which is given back like one the mapper cannot represent. No caller settles
// it, so it needs no token.
func (s *Source) takeUnread(link *receiverLink, epoch uint64, m *amqp.Message) {
	if !s.window.took(epoch) {
		// The link has gone, and the broker has the message back.
		return
	}
	s.giveBackUndecodable(undecoded{msg: m, rcv: link.rcv, epoch: epoch, partial: true})
}

// deliveryInfo is the delivery metadata.
//
// LeaseExpires is the zero time, which the specification makes "the broker
// grants no lease", unless the profile names a [Profile.DeliveryLease]: AMQP
// 1.0 does not grant one -- an unsettled delivery is this receiver's for as
// long as the link lives -- so a driver that reported a deadline of its own
// would be inventing one. A broker that takes a delivery back after a while
// all the same, as RabbitMQ's consumer timeout does, is what the profile's
// lease reports.
func (s *Source) deliveryInfo(m *amqp.Message) mq.DeliveryInfo {
	attempt := s.attemptOf(m)
	info := mq.DeliveryInfo{
		Topic:        s.topic,
		Source:       s.address,
		Subscription: s.subscription,
		ReceivedAt:   s.b.now(),
		Attempt:      attempt,
		Redelivered:  attempt > 1,
	}
	if lease := s.b.profile.DeliveryLease; lease > 0 {
		info.LeaseExpires = info.ReceivedAt.Add(lease)
	}
	return info
}

// attemptOf is the delivery attempt, from wherever the profile says the
// broker keeps it.
//
// The AMQP header's `delivery-count` counts REDELIVERIES and is zero on the
// first transfer, where Attempt is 1 on the first delivery — so the
// header's value plus one is the answer, and a driver that reported the header
// raw would say "attempt 0" for every first delivery, which the specification makes "the
// broker does not count attempts".
func (s *Source) attemptOf(m *amqp.Message) uint32 {
	switch s.b.profile.Attempt.Source {
	case AttemptNone:
		return 0
	case AttemptFromAnnotation:
		return annotatedAttempt(m, s.b.profile.Attempt)
	case AttemptFromHeader, attemptSourceCount:
	}
	if m.Header == nil {
		// No header section at all means no redelivery count, which for a
		// first delivery is what the protocol's defaults say.
		return 1
	}
	return clampAttempt(uint64(m.Header.DeliveryCount) + 1)
}

// annotatedAttempt is the attempt a broker that keeps its own count puts where
// r names, or zero when m carries no count there.
func annotatedAttempt(m *amqp.Message, r AttemptRule) uint32 {
	v, ok := annotationValue(m, r.Slot, r.Key)
	if !ok {
		return 0
	}
	n, ok := uintOf(v)
	if !ok {
		return 0
	}
	if !r.FirstIsOne {
		n++
	}
	return clampAttempt(n)
}

// clampAttempt keeps an attempt count inside the uint32 without wrapping a
// peer's absurd value round to a small one.
func clampAttempt(n uint64) uint32 {
	if n > 1<<31 {
		return 1 << 31
	}
	return uint32(n)
}

// annotationValue reads one value out of the section a profile rule names.
func annotationValue(m *amqp.Message, slot Slot, key string) (any, bool) {
	switch slot {
	case SlotMessageAnnotation:
		v, ok := m.Annotations[key]
		if !ok {
			v, ok = m.Annotations[amqp.Symbol(key)]
		}
		return v, ok
	case SlotDeliveryAnnotation:
		v, ok := m.DeliveryAnnotations[key]
		if !ok {
			v, ok = m.DeliveryAnnotations[amqp.Symbol(key)]
		}
		return v, ok
	case SlotApplicationProperty:
		v, ok := m.ApplicationProperties[key]
		return v, ok
	case SlotNone, slotCount:
	}
	return nil, false
}

// uintOf reads an AMQP integer value as an unsigned count.
func uintOf(v any) (uint64, bool) {
	switch x := v.(type) {
	case uint8:
		return uint64(x), true
	case uint16:
		return uint64(x), true
	case uint32:
		return uint64(x), true
	case uint64:
		return x, true
	case int8:
		return nonNegative(int64(x))
	case int16:
		return nonNegative(int64(x))
	case int32:
		return nonNegative(int64(x))
	case int64:
		return nonNegative(x)
	case int:
		return nonNegative(int64(x))
	default:
		return 0, false
	}
}

// nonNegative rejects a negative count rather than wrapping it.
func nonNegative(n int64) (uint64, bool) {
	if n < 0 {
		return 0, false
	}
	return uint64(n), true
}

// undecoded is a delivery this source gives back because it has no iqmq message
// for it.
type undecoded struct {
	msg   *amqp.Message
	rcv   client.Receiver
	epoch uint64
	// since is when the source took it ([Source.waited]).
	since time.Time
	// partial is set when go-amqp could not decode the message either. msg then
	// has the sections in front of the first one it could not decode, and the
	// rest goes out behind them as it came when a copy is sent.
	partial bool
}

// hides reports whether the part of the message that go-amqp could not decode
// can have a section of its own that msg lacks: has says whether msg has it.
func (u undecoded) hides(has bool) bool { return u.partial && !has }

// movable is u as a copy of it is made: without a header or annotations that
// go-amqp cannot decode.
//
// The rest that it cannot decode goes out with the copy as it came. Annotations
// among that left the copy without a count of its moves, and with the original's
// [annotationCC], which RabbitMQ routes a copy to again: one message became more
// of them with every move.
func (u undecoded) movable() (undecoded, error) {
	if !u.partial {
		return u, nil
	}
	b, err := u.msg.MarshalBinary()
	if err != nil {
		return u, errNoCopy
	}
	var (
		front, rest []byte
		header      *amqp.MessageHeader
	)
	for len(b) > 0 {
		code, s := firstSection(b)
		b = b[len(s):]
		switch {
		case code < sectionHeader || code > sectionAnnotations:
			rest = append(rest, s...)
		case new(amqp.Message).UnmarshalBinary(s) == nil:
			front = append(front, s...)
		case code == sectionHeader:
			// It says whether the message is durable, so the copy is. Without a
			// priority to go by the copy has the default.
			header = &amqp.MessageHeader{Durable: true, Priority: defaultPriority}
		}
	}
	m := &amqp.Message{Format: u.msg.Format}
	u.partial = m.UnmarshalBinary(append(front, rest...)) != nil
	if m.Header == nil {
		m.Header = header
	}
	u.msg = m
	return u, nil
}

// The codes of the first and the last of the sections in front of a message's
// properties. The delivery annotations are between them.
const (
	sectionHeader      = 0x70
	sectionAnnotations = 0x72
)

// firstSection is the first section of b, a message in its encoding, and the code
// of its kind. One it cannot measure is the whole of b, with code 0: a section
// that is malformed, or a body whose value is of a fixed width, which can have
// only the footer behind it.
func firstSection(b []byte) (code byte, s []byte) {
	at := 0
	switch {
	case bytes.HasPrefix(b, []byte("\x00\x53")):
		at = 3
	case bytes.HasPrefix(b, []byte("\x00\x80\x00\x00\x00\x00\x00\x00\x00")):
		at = 10
	}
	if at == 0 || len(b) <= at {
		return 0, b
	}
	width := 0
	switch b[at] >> 4 {
	case 0x4: // an empty list, or null
	case 0xa, 0xc, 0xe:
		width = 1
	case 0xb, 0xd, 0xf:
		width = 4
	default:
		return 0, b
	}
	value := b[at+1:]
	if len(value) < width {
		return 0, b
	}
	var size uint64
	for _, c := range value[:width] {
		size = size<<8 | uint64(c)
	}
	if size > uint64(len(value)-width) {
		return 0, b
	}
	return b[at-1], b[:at+1+width+int(size)]
}

// annotateOrigin moves the name of the producer that out, a copy of u, has in its
// application properties to [annotationOriginUserID] when go-amqp could not
// decode those of u. The copy has them as they came, and a message has one such
// section.
func (u undecoded) annotateOrigin(out *amqp.Message) {
	from, ok := out.ApplicationProperties[HeaderOriginUserID]
	if !ok || !u.hides(u.msg.ApplicationProperties != nil) {
		return
	}
	out.ApplicationProperties = nil
	if _, ok := out.Annotations[annotationOriginUserID]; !ok {
		out.Annotations[annotationOriginUserID] = from
	}
}

// giveBackUndecodable settles a delivery this source could not decode as the
// profile's [Profile.Undecodable] says, counts it, and frees its slot in the
// credit window. Like [Source.release] it is best effort: a disposition that
// fails is a delivery the broker holds unsettled, and detaching the link returns
// it.
//
// Every rule settles off the fetch ([Source.offFetch]) and frees the slot
// when its disposition has gone, so the give-backs under way are bounded by
// the window. The zero rule and UndecodableRejected used to settle under the
// fetch's ctx, and a fetch whose deadline passed between Receive and the
// disposition sent nothing. Once the broker has refused a move to the back on
// this source, the delivery is settled as the zero rule settles it instead,
// and counted in Stats.MovesAbandoned.
func (s *Source) giveBackUndecodable(u undecoded) {
	u.since = s.b.clock.Now()
	s.undecodable.Add(1)
	s.b.undecodable.Add(1)
	rule := s.b.profile.Undecodable
	if rule == UndecodableToBack && s.unmovable.Load() {
		rule = UndecodableNotHere
		s.b.movesAbandoned.Add(1)
	}
	if rule == UndecodableToBack {
		pause := movePause(movesBefore(u.msg))
		if pause > 0 {
			s.b.movesRepeated.Add(1)
		}
		// A source that closes during the pause releases the delivery, which
		// RabbitMQ 4.0 to 4.2 counts towards a quorum queue's delivery limit.
		// Consumers that all close early would use the limit up, so one that
		// has come back often does not pause. Its copy is counted from zero.
		if pause > 0 && returnsOf(u.msg) < returnsBeforeMove && s.aside(func() {
			if s.waited(u, pause) {
				s.toBack(u)
			}
		}) {
			s.window.freed(u.epoch)
			return
		}
	}
	if s.offFetch(func() {
		defer s.gaveBack(u.rcv, u.epoch)
		switch rule {
		case UndecodableToBack:
			s.toBack(u)
		case UndecodableRejected:
			ctx, cancel := s.b.bound(s.b.superCtx)
			defer cancel()
			_ = u.rcv.Dispose(ctx, u.msg, client.Disposition{
				Outcome: client.OutcomeRejected,
				Error:   &amqp.Error{Condition: deadLetterCondition, Description: undecodableDescription},
			})
		default:
			s.release(s.b.superCtx, u.rcv, u.msg, true)
		}
	}) {
		return
	}
	// The source is closing, and its close's detach gives the delivery back.
	s.window.freed(u.epoch)
}

// gaveBack frees the slot of a delivery that has gone back to its queue. When the
// broker has a lease ([Profile.DeliveryLease]) and a fetch is under way, it issues
// the credit for the slot at once.
//
// RabbitMQ 4.3 takes back what a consumer holds past the consumer timeout, and
// sends that consumer nothing more until each such delivery is settled. When the
// last of them is given back rather than accepted or rejected, it waits for new
// credit as well (measured on 4.3.5), and a fetch that waits on the link issues
// none. When no fetch is under way the next one does: a consumer that stops would
// only be sent more to give back, which a quorum queue of RabbitMQ 4.0 to 4.2
// counts towards its delivery limit.
//
// The slot counts as freed and not as given back ([creditWindow.gaveBack]). A
// delivery whose move failed is owed its credit already ([Source.settleMoved]).
// One whose move found no session leaves its slot here too, but waits beside the
// window, and brings its credit later ([creditWindow.renew]).
func (s *Source) gaveBack(rcv client.Receiver, epoch uint64) {
	s.window.freed(epoch)
	s.creditFetch(rcv, epoch)
}

// creditFetch tops the window up when a fetch is under way, which does not do so
// itself while it waits on the link ([Source.gaveBack]).
func (s *Source) creditFetch(rcv client.Receiver, epoch uint64) {
	if s.b.profile.DeliveryLease > 0 && s.fetching.Load() {
		// One that fails has lost its link, which the fetch hears of too.
		_, _ = s.window.topUp(rcv, epoch)
	}
}

// aside runs give, which waits with a delivery that is to be moved to the back,
// off the fetch ([Source.offFetch]). It reports false when the source is closing,
// and while [maxPausedMoves] others wait. The caller frees the delivery's slot in
// the credit window, so that a source with a prefetch of 1 goes on receiving the
// messages behind it.
func (s *Source) aside(give func()) bool {
	select {
	case s.paused <- struct{}{}:
	default:
		return false
	}
	if s.offFetch(func() {
		defer func() { <-s.paused }()
		give()
	}) {
		return true
	}
	<-s.paused
	return false
}

// waited waits for pause and reports whether u is still there to be moved. The
// source's close gives it back instead, and the broker has it back when its link
// has gone.
//
// Half of the profile's [Profile.DeliveryLease] ends the wait early, and the next
// one gives u back at once. The half counts from the fetch, and the broker's lease
// from the delivery, so one that lay in the prefetch for longer than the other half
// goes back too late. RabbitMQ 4.3 has taken it back by then, and sends the
// consumer nothing more until it is settled and new credit follows
// ([Source.gaveBack]). So each brings one credit, but for a source that closes.
func (s *Source) waited(u undecoded, pause time.Duration) bool {
	if half := s.b.profile.DeliveryLease / 2; half > 0 {
		pause = min(pause, half-s.b.clock.Now().Sub(u.since))
	}
	if pause > 0 {
		t := s.b.clock.NewTimer(pause)
		defer t.Stop()
		select {
		case <-t.C():
			return s.window.current() == u.epoch
		case <-s.closing:
		}
	}
	s.release(s.b.superCtx, u.rcv, u.msg, false)
	if !s.isClosing() {
		s.window.renew(u.rcv, u.epoch)
	}
	return false
}

// The pace of the moves to the back of one message.
//
// A message that no consumer of a queue can decode is back as soon as it has
// been moved, and one that was alone in its queue went round at the broker's
// round-trip speed: about 570 times a second on a quorum queue and 3,000 on a
// classic one (measured on RabbitMQ 4.3.5).
const (
	// firstMovePause is the wait before its second move, and each later one
	// waits twice as long as the one before, up to maxMovePause.
	firstMovePause = 100 * time.Millisecond
	maxMovePause   = 5 * time.Second
	// maxPausedMoves is how many deliveries of one source wait at a time. They
	// are held in memory beside the prefetch, so the number is bounded, and
	// what comes on top of it is moved without a wait: holding it instead
	// would hold up the messages behind it. One that cannot be moved does so,
	// in its slot of the credit window.
	maxPausedMoves = 256
	// returnsBeforeMove is half a quorum queue's default delivery limit, so
	// that a delivery whose move fails can still come back as often again.
	// drivers/rabbitmq has the same bound.
	returnsBeforeMove = moveAttempts / 2
)

// movePause is how long a delivery that has been moved to the back so many
// times waits before it is moved again.
func movePause(moves uint64) time.Duration {
	if moves == 0 {
		return 0
	}
	return min(firstMovePause<<min(moves-1, 6), maxMovePause)
}

// movesBefore is how many times m has been moved to the back, by the count its
// copies carry ([annotationUndecodableMoves]).
func movesBefore(m *amqp.Message) uint64 {
	v, _ := annotationValue(m, SlotMessageAnnotation, annotationUndecodableMoves)
	n, _ := uintOf(v)
	return n
}

// returnsOf is how many times the broker has taken m back from a consumer: the
// header's delivery-count, or [annotationDeliveryCount] when that is more.
func returnsOf(m *amqp.Message) uint64 {
	v, _ := annotationValue(m, SlotMessageAnnotation, annotationDeliveryCount)
	n, _ := uintOf(v)
	if m.Header != nil {
		n = max(n, uint64(m.Header.DeliveryCount))
	}
	return n
}

// undecodableDescription is the description a rejected undecodable delivery
// carries, for whoever reads the dead-letter queue. Like [rejectionError]'s
// it names no part of the message.
const undecodableDescription = "iqmq: the consumer could not decode the delivery"

// offFetch runs give, a settlement of the driver's own that a fetch makes
// (a delivery it gives back, or moves to the back), on a goroutine the source
// owns, and reports false when the source is closing and nothing was started:
// the close's detach then returns the delivery to the node.
//
// give settles under the backend's lifetime and the driver's bound, never
// under the fetch's ctx, and not on the fetch's goroutine either. Under the
// fetch's ctx a fetch whose deadline passed between Receive and the
// disposition sent nothing, since go-amqp drops a frame whose ctx has ended;
// on the fetch's goroutine a broker slow to confirm the disposition under
// ReceiverSettleSecond held the fetch for OperationTimeout past its deadline.
// A move to the back that ran under the fetch's ctx left the original
// unsettled beside its accepted copy, and a consumer polling with short
// timeouts multiplied the message. Close waits for every give before it
// detaches the links they use.
func (s *Source) offFetch(give func()) bool {
	s.mu.Lock()
	if s.isClosing() {
		s.mu.Unlock()
		return false
	}
	s.moves.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.moves.Done()
		give()
	}()
	return true
}

// toBack moves a delivery this source could not decode to the back of its own
// address, under the backend's lifetime and the driver's bound. The copy goes
// first and waits for the broker's `accepted`, and only then is the original
// accepted, which is [Source.deadLetter]'s order for its reason: a failure in
// between leaves the message where it was, or in the queue twice, and never
// nowhere.
//
// A move the broker refused as unauthorised ([moveForbidden]) is final for
// this source: the original is settled as UndecodableNotHere settles it, which
// does not hand it straight back, and later undecodable deliveries go the same
// way. Otherwise a consumer the broker does not let publish to its queue was
// handed the delivery back at once, for ever, and attached a refused link for
// each round. A copy the broker rejected for another reason, a full queue's
// `amqp:resource-limit-exceeded` among them, is not final: that
// can pass, and latching on it turned a moment's full queue into a drop of
// every later undecodable delivery on the source. It and every other failure,
// a link that went among them, give the original back counted, so the broker
// offers it again and the move is tried again, up to [moveAttempts] times for
// one delivery: a failed move of a delivery the broker has given back that
// often settles it as UndecodableNotHere settles it, without latching the
// source. A classic queue at its length under Prefetch 1 never ends the
// failures on its own: taking the delivery frees the place a publisher fills,
// and the delivery given back is the only one the consumer gets.
//
// Nor is the refusal of an unauthorised copy final when go-amqp could not decode
// its properties. They may name another user, which says nothing about the next
// message.
//
// A move that found no session for its link ([noSession]), or whose copy cannot
// be sent at all ([errNoCopy]), is no failed move. The source holds the delivery
// ([Source.hold]), beside the prefetch if it can.
func (s *Source) toBack(u undecoded) {
	from, err := u.movable()
	if err == nil {
		err = s.moved(from)
	}
	if !noSession(err) && !errors.Is(err, errNoCopy) {
		s.settleMoved(u, from, err)
		return
	}
	hold := func() { s.hold(u, from, err) }
	if !s.aside(hold) {
		hold()
	}
}

// hold keeps a delivery whose move ended with err until there is a session for
// the move, or until [Source.waited] gives it back.
//
// Without a copy that can be sent nothing but the second ends it. That delivery
// is held all the same, because it is back at once when it is given back.
func (s *Source) hold(u, from undecoded, err error) {
	if noSession(err) {
		var held bool
		if held, err = s.awaitSession(u, from); !held {
			return
		}
	}
	if errors.Is(err, errNoCopy) {
		for s.waited(u, maxMovePause) {
		}
		return
	}
	s.settleMoved(u, from, err)
}

// awaitSession tries the move of u again until there is a session for its link,
// and returns how it ended. It reports false once u has been given back.
// [Backend.Health] says that a delivery waits here.
func (s *Source) awaitSession(u, from undecoded) (held bool, err error) {
	s.window.awaitsSession(u.epoch, 1)
	defer s.window.awaitsSession(u.epoch, -1)
	for {
		if !s.waited(u, maxMovePause) {
			return false, nil
		}
		if err := s.moved(from); !noSession(err) {
			return true, err
		}
	}
}

// settleMoved settles u once a move of it has ended with err. from is what was
// copied.
func (s *Source) settleMoved(u, from undecoded, err error) {
	d := client.Disposition{Outcome: client.OutcomeModified, DeliveryFailed: true}
	switch {
	case err == nil:
		d = client.Disposition{Outcome: client.OutcomeAccepted}
	case moveForbidden(err) && !from.hides(from.msg.Properties != nil):
		s.unmovable.Store(true)
		s.b.movesAbandoned.Add(1)
		d.UndeliverableHere = true
	default:
		if s.givenBackTooOften(u.msg) {
			s.b.movesAbandoned.Add(1)
			d.UndeliverableHere = true
		}
	}
	// Under a bound of its own: a move the operation timeout ended has used
	// its own up, and go-amqp drops a disposition whose context has ended, which
	// left the broker with a delivery nobody held.
	ctx, cancel := s.b.bound(s.b.superCtx)
	defer cancel()
	_ = u.rcv.Dispose(ctx, u.msg, d)
	if err != nil && !d.UndeliverableHere && s.b.profile.DeliveryLease > 0 && !s.isClosing() {
		// It can go back past the lease too, so new credit follows it, as it follows
		// what a caller gives back ([Source.gaveBack]). One that does not go back needs
		// none: RabbitMQ 4.3 goes on without it.
		s.window.owe(u.epoch)
		s.creditFetch(u.rcv, u.epoch)
	}
}

// moveAttempts is how many times a delivery whose move failed is given back
// to be tried again before the next failure settles it as UndecodableNotHere
// does. It is a quorum queue's default delivery limit, so a RabbitMQ quorum
// queue's own limit and this bound end such a delivery at the same count.
const moveAttempts = 20

// givenBackTooOften reports whether the broker has given m back
// [moveAttempts] times or more, by the profile's attempt count. A broker that
// does not count gives no bound.
func (s *Source) givenBackTooOften(m *amqp.Message) bool {
	n, ok := failedAttempt(m, s.b.profile.Attempt)
	return ok && n > moveAttempts
}

// moved publishes a copy of u to the back of this source's own address and
// returns nil once the broker has accepted it.
//
// The copy names another user's `user-id` in [HeaderOriginUserID]
// ([restateUserID]). RabbitMQ refuses one as unauthorised, which
// [moveForbidden] reads as a user that may not publish to the queue: one such
// message made the source drop it and every later undecodable delivery. The
// property is kept when it is the user this client logs in as, and a broker may
// know that user by another name, so a copy refused with it is sent again
// without it. After that nothing a message carries is left for a broker to
// refuse that way, and the refusal is about the address.
func (s *Source) moved(u undecoded) error {
	ctx, cancel := s.b.bound(s.b.superCtx)
	defer cancel()
	user := s.b.ownUser()
	err := s.sendToBack(ctx, u, user)
	if moveForbidden(err) && u.msg.Properties != nil && isUser(u.msg.Properties.UserID, user) {
		return s.sendToBack(ctx, u, "")
	}
	return err
}

// sendToBack is one try at [Source.moved], with user as the one name the copy
// may keep in its user-id.
func (s *Source) sendToBack(ctx context.Context, u undecoded, user string) error {
	out := backCopy(u.msg, s.b.profile.Dedup, s.b.profile.Delay, s.b.profile.Attempt)
	out.Annotations[annotationUndecodableMoves] = int64(clampAttempt(movesBefore(u.msg))) + 1
	restateUserID(out, user)
	u.annotateOrigin(out)
	link, err := s.back.take(ctx, s.address)
	if err != nil {
		return err
	}
	rec, err := link.snd.SendWithReceipt(ctx, out, nil)
	s.back.sent(ctx, link, err)
	if err != nil {
		if unsendable(out, err) {
			return errNoCopy
		}
		return err
	}
	state, err := rec.Wait(ctx)
	s.back.answered(ctx, link, err)
	if err != nil {
		return err
	}
	return outcomeError(state)
}

// errNoCopy is a move that fails however often it is tried, because no copy of
// the message can be sent. No caller sees it.
var errNoCopy = errors.New("iqmq/amqp10: no copy of the message can be sent")

// unsendable reports whether the refusal err of a send of m is one that every
// other try meets as well: go-amqp decodes text that is not UTF-8 and does not
// encode it, and a copy is larger than its original by the count of its moves,
// which one at the peer's size limit has no room for.
func unsendable(m *amqp.Message, err error) bool {
	if c, ok := condOf(err); ok && c == amqp.ErrCondMessageSizeExceeded {
		return true
	}
	_, err = m.MarshalBinary()
	return err != nil
}

// noSession reports a move whose link could not be attached because the
// connection has as many sessions as the peer allows. A copy that the peer
// rejects over a limit of its own, a full queue's, is an [OutcomeError].
func noSession(err error) bool {
	if _, answered := errors.AsType[*OutcomeError](err); answered || isLinkGone(err) {
		return false
	}
	c, ok := condOf(err)
	return ok && c == amqp.ErrCondResourceLimitExceeded
}

// moveForbidden reports a move the broker refused as unauthorised, on the link
// or on the transfer: the consumer's user may not publish to its address,
// which does not change on the next delivery.
func moveForbidden(err error) bool {
	c, ok := condOf(err)
	return ok && c == amqp.ErrCondUnauthorizedAccess
}

// release hands a delivery back to the broker without a caller ever having seen
// it.
//
// modified says "count the attempt and do not give it to me again", which is
// what an undecodable message needs; released says "I did not act on this",
// which is what everything else needs. Both are best effort: a disposition that
// fails is a delivery the broker holds unsettled, and detaching the link returns
// it anyway.
func (s *Source) release(ctx context.Context, rcv client.Receiver, m *amqp.Message, undeliverable bool) {
	d := client.Disposition{Outcome: client.OutcomeReleased}
	if undeliverable {
		d = client.Disposition{
			Outcome:           client.OutcomeModified,
			DeliveryFailed:    true,
			UndeliverableHere: true,
		}
	}
	dctx, cancel := s.b.bound(ctx)
	defer cancel()
	_ = rcv.Dispose(dctx, m, d)
}

// Settler settles this source's deliveries.
func (s *Source) Settler() mq.Settler { return s.set }

// Close releases the source, hands back everything it was holding, unblocks a
// parked Fetch and detaches the link. It is idempotent.
//
// The order is deliberate and each step depends on the one before it:
//
//  1. the closing flag and the credit window's close, so that a parked Fetch
//     and a parked wait for room both wake;
//  2. a `released` for every delivery the token table still calls outstanding,
//     on the LIVE link — this is the specification's "requeues or abandons everything it has
//     handed out", and it is what turns "when the link goes away" into "now";
//  3. whatever the library still holds prefetched, released too, because those
//     are deliveries the peer has spent credit on and nobody has seen. On RabbitMQ
//     the link's credit goes back before both ([Source.releaseAll]);
//  4. the detach, which wakes the Fetch parked in Receive and, in AMQP 1.0,
//     returns every remaining unsettled delivery to the node — so the sweep
//     above is a promptness measure and the detach is the correctness backstop;
//  5. [github.com/iqhive/iqmq/driverkit.TokenTable.InvalidateAll], so that a
//     settlement arriving after all this reports ErrLeaseLost rather than being
//     applied to nothing.
//
// The sweep goes through [github.com/iqhive/iqmq/driverkit.TokenTable.Settle]
// and not through the table's contents alone, because that is the one call that
// can tell an unsettled delivery from one whose settlement is in flight: a
// release racing a caller's Ack would send the peer both and let the timing
// decide. A slot the call refuses is a slot somebody else owns, and it is left
// alone (the shape drivers/jetstream recorded as).
func (s *Source) Close() error {
	if !s.closeHolder() {
		return nil
	}
	s.window.close()

	ctx, cancel := s.b.bound(context.Background())
	defer cancel()

	// None starts after closeHolder: every attach and every give-back off a
	// fetch looks at closing, or closed, under mu.
	s.mu.Lock()
	at := s.attaching
	s.mu.Unlock()
	at.end(ctx)
	s.mu.Lock()
	link := s.link
	s.link = nil
	s.mu.Unlock()
	// A give-back off a fetch settles its delivery on this link, and a move
	// to the back attaches the back link and sends on it as well, so each ends
	// before either is detached.
	s.moves.Wait()
	close(s.movesEnded)

	if link != nil {
		s.releaseAll(ctx, link.rcv)
	}
	err := detachReceiver(ctx, link)
	if derr := s.dead.close(ctx); derr != nil && err == nil {
		err = derr
	}
	if derr := s.back.close(ctx); derr != nil && err == nil {
		err = derr
	}
	s.table.InvalidateAll()
	s.b.forget(s, nil)
	if err != nil && !isTransportGone(err) {
		return s.b.errs.Map(mq.OpClose, s.topic, s.subscription, err)
	}
	return nil
}

// remember records which delivery occupies a slot.
func (s *Source) remember(h *held, slot uint32) {
	s.hmu.Lock()
	s.live[slot] = h
	s.hmu.Unlock()
}

// forget drops a delivery's slot record, for one that has been settled or
// handed back.
func (s *Source) forget(h *held) {
	if h == nil {
		return
	}
	slot := uint32(h.token)
	s.hmu.Lock()
	if int64(slot) < int64(len(s.live)) && s.live[slot] == h { // int(slot) is negative from 1<<31 on 32 bits
		s.live[slot] = nil
	}
	s.hmu.Unlock()
}

// outstanding is every delivery this source has handed out and nobody settled.
func (s *Source) outstanding() []*held {
	s.hmu.Lock()
	defer s.hmu.Unlock()
	out := make([]*held, 0, len(s.live))
	for i, h := range s.live {
		if h != nil {
			out = append(out, h)
			s.live[i] = nil
		}
	}
	return out
}

// releaseAll hands back what this source has handed out and nobody settled, and
// what the library holds and no fetch has taken.
//
// RabbitMQ sends a released delivery out again on whatever credit the link has
// left, and takes it back a second time with the detach. A quorum queue of RabbitMQ
// 4.0 to 4.2 counted both towards its delivery limit, and a classic queue of 4.3
// counted the second as a failed attempt. So the credit goes back first. That costs
// a round trip, and is left out when there is no credit or nothing to give back.
// Artemis and Classic count neither, and do not answer go-amqp's drain.
func (s *Source) releaseAll(ctx context.Context, rcv client.Receiver) {
	unseen := prefetched(ctx, nil, rcv)
	w := s.window.stats()
	if w.Held+len(unseen) > 0 && w.Issued > len(unseen) && strings.EqualFold(s.b.facts.Product, "RabbitMQ") {
		// go-amqp sends nothing under a context that has ended, so an answer
		// that does not come has to leave the releases time.
		dctx, cancel := context.WithTimeout(ctx, min(time.Second, s.b.cfg.OperationTimeout/2))
		_ = rcv.DrainCredit(dctx, nil)
		cancel()
		unseen = prefetched(ctx, unseen, rcv)
	}
	s.releaseOutstanding(ctx, rcv)
	for _, m := range unseen {
		s.release(ctx, rcv, m, false)
	}
}

// prefetched appends the messages the library holds and no fetch has taken.
// Receive returns them under a context that has ended too, and those go-amqp could
// not decode with them, which Prefetched stops in front of.
func prefetched(ctx context.Context, to []*amqp.Message, rcv client.Receiver) []*amqp.Message {
	ended, cancel := context.WithCancel(ctx)
	cancel()
	for {
		m, err := rcv.Receive(ended, nil)
		if bad, ok := errors.AsType[*amqp.DecodeError](err); ok {
			m = bad.Message
		}
		if m == nil {
			return to
		}
		to = append(to, m)
	}
}

// releaseOutstanding hands back every delivery this source has handed out and
// nobody settled.
//
// The sweep goes through [github.com/iqhive/iqmq/driverkit.TokenTable.Settle]
// rather than releasing what it finds, because that is the one call that can
// tell an unsettled delivery from one whose settlement is in flight: a release
// racing a caller's Ack would send the peer both and let the timing decide. A
// slot the call refuses is a slot somebody else owns, and it is left alone.
func (s *Source) releaseOutstanding(ctx context.Context, rcv client.Receiver) {
	for _, h := range s.outstanding() {
		ref, err := s.table.Settle(h.token)
		if err != nil {
			continue
		}
		if got, ok := ref.(*held); ok && got == h {
			s.release(ctx, rcv, h.msg, false)
		}
		_ = s.table.Complete(h.token, nil)
		s.window.freed(h.epoch)
	}
}

// connectionLost invalidates everything this source was holding.
//
// It is step 2 of the sequence in reconnect.go and the ONLY step that has to
// happen before anything else: from the instant the connection died, every
// delivery this source handed out is stale, and a settlement carrying one must
// be refused rather than applied to whatever takes its place. The
// invalidation is what makes that true, and it is why the generation is bumped
// first.
func (s *Source) connectionLost(cause error) {
	// The invalidation takes no lock of this source's: a guard that waited for
	// one would leave a window in which a settlement for a dead link could
	// still be written.
	s.invalidateHeld()
	s.mu.Lock()
	s.link = nil
	s.mu.Unlock()
	s.dead.connectionLost()
	s.back.connectionLost()
	// The cause is the supervisor's own record, and the generation is the
	// backend's: a source reads the current one when it settles rather than
	// keeping a copy that could go stale.
	_ = cause
}

// invalidateHeld makes every delivery this source handed out stale.
//
// The credit window is reset with the table, because credit belongs to a link
// and the link is gone: keeping the old numbers would make the new link's
// window smaller by however much the old one was holding. The reset comes
// first, so that a fetch's claim on a slot the invalidation freed is always
// refused by the window it counts in ([Source.take]).
func (s *Source) invalidateHeld() {
	s.invalidations.Add(1)
	s.window.reset()
	n := s.table.InvalidateAll()
	s.clearLive()
	if n > 0 {
		s.stale.Add(uint64(n))
		s.b.stale.Add(uint64(n))
	}
}

// linkLost is [Source.connectionLost] for a link that died on a connection
// that did not.
//
// Every delivery this source handed out came from the link that is gone, so
// every one of them is stale and its settlement must be refused, and the credit
// window belongs to the link and has to start again. What makes the refusal
// work without a generation bump -- the generation is the connection's, and
// bumping it would invalidate every other link's deliveries as well -- is that
// a held delivery carries its own receiver, so a disposition for a dead link's
// delivery is written to the dead link and refused there rather than landing
// on whatever delivery the reattached link now holds.
//
// It acts only while link is still the current one. A failure reported for a
// link that has already been replaced must not invalidate the deliveries of
// its healthy successor or drop it, which would orphan the successor and its
// session. And unlike a dead connection, a detached link leaves its session
// begun on a connection this client keeps, so the session is ended here; the
// dead-letter sender is on a session of its own that the detach did not
// touch, so it is kept.
//
// The invalidation happens under s.mu, with the drop, because a settlement does
// not hold fetchMu. The reset wakes a fetch parked on the credit window, and so
// does another settlement freeing its slot, and a woken fetch attaches a new
// link as soon as this one is gone. Invalidating after letting s.mu go would
// let that fetch attach and take a delivery first, and the late invalidation
// would make the new link's live delivery stale and zero a window that holds
// it. Under s.mu, the fetch waits in [Source.current] until the invalidation is
// done. Nothing takes s.mu while holding the table's, the window's or the slot
// records' lock, so the order cannot deadlock.
//
// The detach is bounded afresh rather than by ctx, which is the failed fetch's:
// a caller whose deadline has passed must not leave the dead link's session
// begun.
func (s *Source) linkLost(ctx context.Context, link *receiverLink) {
	s.mu.Lock()
	if link == nil || s.link != link {
		s.mu.Unlock()
		return
	}
	s.link = nil
	s.invalidateHeld()
	s.mu.Unlock()
	ctx, cancel := s.b.bound(context.WithoutCancel(ctx))
	defer cancel()
	_ = detachReceiver(ctx, link)
}

// receiverLost is [Source.linkLost] for a disposition that failed because the
// delivery's link, or its session, has gone. It reports whether that link was
// still this source's. When it was, this call has dropped the link and
// invalidated every delivery it carried, this one included, before any fetch
// could attach a new one. When it was not, something else dropped the link
// first and the caller does a lost lease's bookkeeping. A fetch or another
// settlement that dropped it invalidated the same deliveries in the same step,
// so that bookkeeping meets a stale token and an old epoch and cannot touch a
// delivery a new link holds.
//
// A Fetch with a full credit window waits for a settlement to free a slot and
// never reaches the link, so when the peer detaches the link while every slot
// is held, the settlements are the only calls that hear of it. Without this the
// parked fetch waited for ever on a link nothing would replace. A held delivery
// carries its receiver rather than its link, so the link is found by it.
func (s *Source) receiverLost(ctx context.Context, rcv client.Receiver) bool {
	s.mu.Lock()
	link := s.link
	s.mu.Unlock()
	if link == nil || link.rcv != rcv {
		return false
	}
	s.linkLost(ctx, link)
	return true
}

// clearLive drops every slot record, for a connection whose deliveries have all
// gone back to the node.
func (s *Source) clearLive() {
	s.hmu.Lock()
	for i := range s.live {
		s.live[i] = nil
	}
	s.hmu.Unlock()
}

// receiver returns this source's link once there is one of the current
// connection, with the credit window's epoch it was found in.
func (s *Source) receiver(ctx context.Context) (*receiverLink, uint64, error) {
	link, epoch, at, err := s.current(ctx)
	if at == nil {
		return link, epoch, err
	}
	ctx, cancel := s.b.bound(ctx)
	defer cancel()
	for at != nil {
		if err := at.wait(ctx, s.closing, s.errClosed); err != nil {
			return nil, 0, err
		}
		link, epoch, at, err = s.current(ctx)
	}
	return link, epoch, err
}

// current returns this source's link, or the attach that is to bring one, which
// it starts when there is none under way.
//
// The look at the generation and the start of the attach happen under ONE lock,
// for the reason links.go gives: two callers racing on a reconnected backend
// would each attach a link and orphan one, and an orphaned RECEIVING link is
// worse than an orphaned sending one — the peer fills it with deliveries nobody
// will ever settle.
//
// It returns the credit window's epoch with the link, read under the same lock
// and BEFORE the generation. A link loss drops the link and resets the window
// in one step under that lock ([Source.linkLost]). A lost connection resets the
// window without it, but only after moving the generation, and the link handed
// out belongs to a generation that was still current after the epoch was read.
// So the reset its connection's loss brings comes after that read and moves the
// epoch on: a fetch whose epoch has moved on holds a link that has gone, and the
// window counts nothing for it (credit.go). Reading the generation first let a
// loss between the two reads pair the dead link with the epoch of its own
// reset: the top-up booked a whole window of credit the dead link never spends,
// and the link attached after the reconnect was granted none of the prefetch.
func (s *Source) current(ctx context.Context) (*receiverLink, uint64, *attach, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, 0, nil, s.errClosed
	}
	epoch := s.window.current()
	_, gen, err := s.b.connection()
	if err != nil {
		return nil, 0, nil, err
	}
	if s.link != nil && s.link.gen == gen {
		return s.link, epoch, nil, nil
	}
	if s.attaching == nil {
		s.attach(ctx)
	}
	return nil, 0, s.attaching, nil
}

// attach starts the attach of a new receiving link in place of the one there
// is, if any. The caller holds mu, and the source is not closed.
func (s *Source) attach(ctx context.Context) {
	old := s.link
	s.link = nil
	s.moves.Add(1)
	s.attaching = s.b.apart(ctx, func(ctx context.Context) error {
		defer s.moves.Done()
		if old != nil {
			_ = detachReceiver(ctx, old)
		}
		link, err := s.b.attachReceiver(ctx, s.address, s.receiverOptions())
		s.mu.Lock()
		s.link, s.attaching = link, nil
		s.mu.Unlock()
		return err
	})
}

// receiverOptions are the attach's own.
//
// Credit is -1, which is go-amqp's MANUAL credit: the library issues nothing
// and this driver's credit window issues exactly the prefetch. credit.go says
// why that is not a preference.
//
// Filters come from the driver's own [ConsumerOptions], which is the only way a
// selector can reach the attach: the portable API's ConsumerConfig has no field
// for one, and a filter is the broker's own syntax.
//
// What it does NOT pass is [Config.SenderSettle]. That field is about the mode
// this driver's own SENDING links offer, and using it here to request a mode of
// the BROKER's sending link conflates two different things — a receiving link
// asks the peer how it will settle, and the answer this driver needs is always
// the same one.
//
// `unsettled` is that answer, and requesting nothing else is what makes the
// attach work at all. The explicit settlement requires every transfer to
// arrive unsettled: a PRE-SETTLED transfer cannot be acknowledged, because the
// sender has already forgotten it, so a `mixed` request lets the broker hand
// over deliveries this driver cannot settle. RabbitMQ 4 makes the point
// bluntly by refusing the negotiation outright — go-amqp reports
//
//	amqp: sender settlement mode "mixed" requested, received "unsettled" from server
//
// and the attach fails, which failed 39 of 156 conformance scenarios for this
// one cause. Requesting the mode the driver actually needs fixes the
// negotiation and the semantics together.
func (s *Source) receiverOptions() *amqp.ReceiverOptions {
	opts := &amqp.ReceiverOptions{
		Credit:                    -1,
		SettlementMode:            s.b.cfg.ReceiverSettle.amqpMode(),
		RequestedSenderSettleMode: SenderSettleUnsettled.amqpMode(),
		DeliverUndecodable:        true,
	}
	s.b.cfg.Consumer.apply(opts)
	return opts
}

// settleBound bounds a disposition's round trip, and only when there is one.
//
// Under the default [ReceiverSettleFirst] a disposition is a single frame: it is
// settled the moment it is written and the peer answers nothing, so there is no
// round trip for a deadline to bound. Wrapping the caller's context anyway would
// be a per-message context.WithTimeout, which rule 4 forbids outright —
// and it is not free: it was three of the thirteen allocations
// TestSourceFetchAllocatesNothing measured before this function existed, on the
// settlement path of every delivery.
//
// Under [ReceiverSettleSecond] the peer confirms the settlement, so there IS a
// round trip and it needs a bound of its own when the caller gave none: a
// settlement that waited for ever on a link that is up and silent is a handler
// that never returns. A caller who has a deadline keeps it either way.
func (s *Source) settleBound(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.b.cfg.ReceiverSettle.Resolve() != ReceiverSettleSecond {
		return ctx, func() {}
	}
	return s.b.bound(ctx)
}

// checkFetch is the guard every fetch starts with.
func (s *Source) checkFetch(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.isClosing() {
		return s.errClosed
	}
	return nil
}

// fetchErr maps a fetch failure.
//
// sentAlready is false throughout: a fetch sends a flow frame and reads, so
// nothing a fetch does can have been accepted by the broker in a way a retry
// would duplicate. That is the other half of the distinction, and reporting
// a fetch as ambiguous would make a caller reconcile a read.
func (s *Source) fetchErr(err error) error {
	if mq.CodeOf(err) == mq.CodeClosed {
		return s.errClosed
	}
	return s.b.errs.MapNet(mq.OpFetch, s.topic, s.subscription, err, false)
}

// isClosing reports whether Close has begun.
func (s *Source) isClosing() bool {
	select {
	case <-s.closing:
		return true
	default:
		return false
	}
}

// The source's refusals.
var (
	errNoSeek = errcode.New(errcode.Unsupported,
		"iqmq/amqp10: AMQP 1.0 has no position to seek to; a receiving link attaches to an address and reads what is there, so a start position of a time or a sequence cannot be honoured")
	errBadStartPosition = errcode.New(errcode.InvalidArgument,
		"iqmq/amqp10: the start position is not one of the four")
)

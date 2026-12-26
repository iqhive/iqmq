package sqs

import (
	"context"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/internal/errcode"
)

// The source implements the mandatory consumption surface; its settler
// implements the optional batched settlement and the optional lease extension.
var (
	_ mq.Source = (*source)(nil)
	// The root module's name for this, internal/settlement.Withdrawer, is there
	// from v1.1.7.
	_ interface{ RequeueWithdraws() bool } = (*source)(nil)
)

// source is one open subscription: N long-polling receivers feeding one
// bounded ring, and the bookkeeping that makes a stale settlement detectable.
//
// The shape is the specification: "N pollers with long poll 20 s × 10 messages". Each
// poller is one ReceiveMessage call in flight, so N pollers is N concurrent
// requests and up to N×MaxMessages messages held; the ring in between is
// [driverkit.PushAdapter], and its bound is what turns a slow consumer into
// backpressure on the pollers rather than into unbounded memory. A poller asks
// the service for messages once the ring has room for them (awaitRoom), which is
// the only flow control a long poll has.
type source struct {
	b    *Backend
	cfg  mq.SourceConfig
	enc  *encoder
	url  string
	ring *driverkit.PushAdapter
	set  *settler

	// deadline is the visibility timeout every ReceiveMessage asks for and
	// every delivery's lease is measured against.
	deadline time.Duration

	// gen is the delivery generation, one per delivery and redelivery
	// It is what makes a settlement carrying a delivery the driver
	// no longer vouches for detectable.
	gen atomic.Uint32

	// mu guards inflight, which maps a message identifier to the delivery
	// this source currently vouches for.
	//
	// It is the other half of the stale-receipt defence, and it is the half
	// the visibility window cannot provide. A message this source receives
	// TWICE — because its window expired, or because somebody made it
	// visible again early — has two receipt handles, and the service will
	// accept a delete for either of them. So the older delivery is marked
	// superseded the moment the newer one arrives, and a settlement for it
	// reports ErrLeaseLost rather than deleting a message this process is
	// processing under a different delivery.
	//
	// A delivery leaves the map when it is settled, superseded or dropped,
	// and otherwise once its window has closed ([source.sweep]).
	mu       sync.Mutex
	inflight map[string]*delivery

	// asks is how many messages one ReceiveMessage asks for, answers how many
	// one of every poller does, and capacity how many deliveries the ring takes
	// at the most. asked is how many the requests that are out may still bring,
	// and brought how many an answer brought lately. room is signalled when there
	// may be room for more (awaitRoom).
	asks, answers, capacity int
	asked                   int
	brought                 lately
	room                    chan struct{}

	// takes is how much a Fetch took out of the ring lately. unfilled reports that
	// the last one found less than it had room for, or that there has been none
	// yet. taken is how much all of them took, until that came to the consumer's
	// Prefetch.
	takes    lately
	unfilled bool
	taken    int
	// active is when the consumer last fetched or settled something. waited is the
	// longest it has gone without either lately, and waitedAt when that was
	// (atWork). mu guards these, the three before them, asked and brought.
	active, waitedAt time.Time
	waited           time.Duration

	// stale counts the superseded deliveries Fetch has dropped.
	stale atomic.Uint64

	// failure is the latest failed poll, nil once a poll has succeeded since.
	// [Backend.Health] reads it.
	failure atomic.Pointer[pollFailure]

	// dropped is what Fetch has dropped for the order of its FIFO group and nobody
	// has given back yet, and drops is signalled when there is some (giveBackSoon).
	// mu guards dropped. giving is what gives them back (keepGivingBack).
	dropped []*delivery
	drops   chan struct{}
	giving  sync.WaitGroup

	wg     sync.WaitGroup
	stop   chan struct{}
	once   sync.Once
	closed atomic.Bool
}

// newSource builds the source and its settler, without starting the pollers.
func (b *Backend) newSource(cfg mq.SourceConfig, enc *encoder, url string) (*source, error) {
	resolved := b.cfg.resolve()
	deadline := cfg.AckDeadline
	if deadline <= 0 {
		deadline = resolved.AckDeadline
	}
	if deadline > MaxVisibility {
		return nil, errSourceDeadline
	}
	// The service's visibility timeout is a whole number of SECONDS, so the
	// deadline is rounded UP to what the service will actually grant and the
	// source then measures its local lease against that rather than against
	// what was asked for.
	//
	// Rounding is not a detail here. A half-second deadline truncated to zero
	// is a visibility timeout of zero, which means "immediately visible" --
	// every consumer of the queue sees every message at once and nothing has
	// a lease at all. The lease scenarios ask for 500 ms, and against the
	// pinned container they got exactly that: the driver granted no lease and
	// then refused every settlement, because its local view said the window
	// had closed the instant it opened.
	deadline = grantedDeadline(deadline)
	if b.cfg.LeaseGuard >= deadline {
		// Config.Validate holds the backend's deadline to this; a source's
		// own deadline can be shorter than the guard, and then every
		// delivery would be expired on admission.
		return nil, errSourceLeaseGuard
	}
	src := &source{
		b:        b,
		cfg:      cfg,
		enc:      enc,
		url:      url,
		deadline: deadline,
		unfilled: true,
		active:   b.now(),
		room:     make(chan struct{}, 1),
		drops:    make(chan struct{}, 1),
		stop:     make(chan struct{}),
	}
	src.asks = src.receiveSize(resolved.MaxMessages)
	src.answers = resolved.Pollers * src.asks
	src.capacity = max(src.answers, cfg.Prefetch+src.asks)
	ring, err := driverkit.NewPushAdapter(driverkit.PushConfig{Capacity: src.capacity})
	if err != nil {
		return nil, err
	}
	src.ring = ring
	src.inflight = make(map[string]*delivery, src.capacity+cfg.Prefetch)
	src.gen.Store(1)
	set, err := newSettler(src)
	if err != nil {
		return nil, err
	}
	src.set = set
	return src, nil
}

// start launches the pollers, what keeps the windows of the deliveries in the ring
// open, and on a FIFO queue what gives back the messages that Fetch drops.
//
// They deliberately do NOT take the opening context. They outlive the call
// that started them — a source lives until Close — so a poller bound to the
// open's context would stop the moment a caller who used a bounded context for
// construction let it expire, and a subscription whose pollers have stopped is
// one that has silently stopped consuming.
func (s *source) start() {
	n := s.b.cfg.resolve().Pollers
	s.wg.Add(n + 1)
	for range n {
		go s.poll()
	}
	go s.keepLooking()
	if s.b.cfg.FIFO {
		s.giving.Go(s.keepGivingBack)
	}
}

// poll is one receiver: wait for room, long-poll, push, repeat.
func (s *source) poll() {
	defer s.wg.Done()
	for {
		select {
		case <-s.stop:
			return
		default:
		}
		if !s.awaitRoom() {
			return
		}
		err := s.round()
		s.endAnswer()
		if err != nil {
			select {
			case <-s.stop:
				return
			default:
			}
			// A failed poll is a background failure with nowhere to surface
			// but Health. It is not fatal: the next round retries,
			// which is what a request/response broker's transient failure
			// needs.
			s.failed(err)
			if !s.wait(pollBackoff) {
				return
			}
			continue
		}
		s.polled()
	}
}

// pollBackoff is how long a poller waits after a failed round.
//
// It exists so that a queue that has been deleted, or a credential that has
// expired, costs one request per interval rather than a spin. The long poll
// itself is the pacing for the successful path, so there is nothing to back
// off from there.
const pollBackoff = 500 * time.Millisecond

// wait sleeps for d unless the source is closing, and reports whether the
// poller should continue.
func (s *source) wait(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-s.stop:
		return false
	}
}

// receiveSize is how many messages one ReceiveMessage asks for: maxMessages,
// and on a FIFO queue no more than the consumer's Prefetch.
//
// The service counts a receive against every message it returns, and a FIFO
// requeue gives back the later messages of its group that Fetch has not reached
// ([source.withdraw]). A consumer that takes one message at a time was sent ten,
// so each failure of the first cost the other nine a receive too, and a redrive
// policy moved all ten to the dead-letter queue, nine of them unread. A consumer
// with room for an answer this size has taken all of it when the first of it
// fails. One whose Prefetch the messages of other groups fill has not, and the
// rest is given back still: a size that followed the room left would be one
// message a request under a backlog, and Config.MaxMessages = 1 is there for a
// consumer that needs it.
func (s *source) receiveSize(maxMessages int) int {
	if s.b.cfg.FIFO {
		return min(maxMessages, s.cfg.Prefetch)
	}
	return maxMessages
}

// untilClosed is a context that ends when the source closes, so that a request
// under it does not outlive the source.
func (s *source) untilClosed() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-s.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// round is one ReceiveMessage and the pushes it produces.
func (s *source) round() error {
	cfg := s.b.cfg.resolve()
	// Every round sweeps, so an idle queue still does once a long poll, and
	// what a sweep costs is small beside the round trip that follows it.
	s.sweep(s.b.now())
	ctx, cancel := s.untilClosed()
	defer cancel()
	// The service ends a long poll after WaitTimeSeconds, but only a service
	// that answers does. An endpoint that takes the request and never answers
	// (a stalled proxy or load balancer, a frozen emulator) held the poller
	// for ever behind a Ready health, because the SDK's HTTP client sets no
	// timeout. So the request gets the long poll and Config.APITimeout, and
	// running out of that is a failed round like any other. Only the request:
	// admit's pushes wait on ctx for as long as the ring stays full.
	pollCtx, pollCancel := context.WithTimeout(ctx, time.Duration(waitSeconds(cfg.WaitTime))*time.Second+cfg.APITimeout)
	defer pollCancel()
	check := &digests{}
	out, err := s.b.api.ReceiveMessage(pollCtx, &sqs.ReceiveMessageInput{
		QueueUrl:              aws.String(s.url),
		MaxNumberOfMessages:   int32(s.asks),
		WaitTimeSeconds:       waitSeconds(cfg.WaitTime),
		VisibilityTimeout:     visibilitySeconds(s.deadline),
		MessageAttributeNames: []string{"All"},
		MessageSystemAttributeNames: []types.MessageSystemAttributeName{
			types.MessageSystemAttributeNameApproximateReceiveCount,
			types.MessageSystemAttributeNameSentTimestamp,
			types.MessageSystemAttributeNameMessageGroupId,
			types.MessageSystemAttributeNameSequenceNumber,
		},
	}, check.option)
	if err != nil {
		if s.closed.Load() || ctx.Err() != nil {
			return nil
		}
		return s.b.errs.Map(mq.OpFetch, s.cfg.Topic, s.cfg.Subscription, err)
	}
	// Cleared before any message is handed out: a caller that has its message
	// may read Health at once.
	s.polled()
	// answered is read ONCE, as the answer arrives, and every message of the
	// answer is leased from it. The service starts each returned message's
	// visibility window when it answers, so this reading is late by the
	// network's latency and no more. A reading per message is late by whatever
	// is done with the ones ahead of it as well -- moving one that cannot be
	// decoded to the dead-letter queue takes two requests -- and a lease that
	// outlives the service's window lets a settlement inside the surplus delete
	// a receipt the service may already have handed to another consumer. The
	// reading is not taken before the request either: a long poll can park for
	// up to WaitTime before the service answers, and none of that is lease.
	answered := s.b.now()
	s.mu.Lock()
	s.brought.note(len(out.Messages))
	s.mu.Unlock()
	// undecodable collects the messages of this answer that cannot be
	// handed out at all and are still on the queue. They are released only
	// when Close interrupts the answer, with the rest of it in one call, so
	// however many there are they cost Close one APITimeout. An answer that
	// completes leaves them invisible for the window the receive gave them
	// (see deadLetterUndecodable).
	//
	// held is, on a FIFO queue, the groups of the messages left that way. One
	// answer can carry several messages of a group, and the later ones are left
	// on the queue with the earlier: handed out, they would overtake it. They
	// come back with it, in order, when the window passes.
	var undecodable, held []string
	// ans is the answer a FIFO requeue can withdraw a group from while it is
	// being admitted ([source.withdraw]); a standard queue has no groups.
	var ans *answer
	if s.b.cfg.FIFO {
		ans = &answer{}
	}
	for i := range out.Messages {
		m := &out.Messages[i]
		if s.b.cfg.FIFO && slices.Contains(held, groupOf(m.Attributes)) {
			undecodable = append(undecodable, aws.ToString(m.ReceiptHandle))
			continue
		}
		if check.altered(m.Body, m.MD5OfBody) {
			// The body is not the one the service's digest is of, so it may
			// not be what was stored. It is left on the queue, as an
			// undecodable message is with no dead-letter queue, and not
			// dead-lettered: a copy would carry the altered body, and the
			// delete would take the stored one with it.
			s.failed(errBodyDigest)
			undecodable = append(undecodable, aws.ToString(m.ReceiptHandle))
			held = append(held, groupOf(m.Attributes))
			continue
		}
		ok, err := s.admit(ctx, m, answered, ans)
		if err != nil {
			// The source is closing: admit fails only when the ring refuses
			// a push. The message it was pushing and the rest of this answer
			// were received -- the service started their visibility windows
			// when it answered -- and none of them will ever reach the ring
			// or Close's drain, so they are made visible again here, before
			// the poller returns and Close's wg.Wait lets Close return.
			// The messages BEFORE i are in the ring and
			// are the drain's, except the undecodable ones, which are this
			// answer's when they are still on the queue and nobody's when
			// they were dead-lettered; releasing the ring's here too would
			// release them twice.
			//
			// Returning without this is how a consumer closed while its
			// poller was part-way through an answer left the rest of that
			// answer invisible for the whole AckDeadline:
			// TestCloseReleasesUnfetchedDeliveries on GitHub, "took 2 of 4"
			// with a one-hour deadline. It is one batched call, not one per
			// message: an answer is at most MaxBatchEntries messages.
			//
			// Only while the answer's window is open, though: every message
			// of it shares answered, and a dead-letter queue that is slow to
			// answer can hold the poller up for as long as Config.APITimeout
			// allows. Once the window has closed the messages are visible
			// already and may be another consumer's, and a release naming their
			// stale handles can make that consumer's copies visible, which is
			// why every settlement checks the lease first.
			//
			// The message admit was pushing is left out when a FIFO requeue
			// withdrew it before the push was refused: the withdrawal has
			// released it, and another consumer may hold it again under a new
			// handle.
			rest := out.Messages[i:]
			if ok {
				rest = rest[1:]
			}
			if s.answerOpen(answered) {
				s.release(ctx, append(undecodable, receiptHandles(rest)...)...)
			}
			return err
		}
		if !ok {
			undecodable = append(undecodable, aws.ToString(m.ReceiptHandle))
			held = append(held, groupOf(m.Attributes))
		}
	}
	return nil
}

// answerOpen reports whether the messages of an answer that came back at
// answered are still this source's: their window has not closed and is not
// within Config.LeaseGuard of closing. It is the local lease check of
// [delivery.expired], for the messages of an answer that never became
// deliveries.
func (s *source) answerOpen(answered time.Time) bool {
	return s.b.now().Add(s.b.cfg.LeaseGuard).Before(answered.Add(s.deadline))
}

// receiptHandles is the receipt handles of ms, in order.
func receiptHandles(ms []types.Message) []string {
	out := make([]string, len(ms))
	for i := range ms {
		out[i] = aws.ToString(ms[i].ReceiptHandle)
	}
	return out
}

// admit turns one received message into a delivery and pushes it into the
// ring, which has room for it (awaitRoom). It reports false for a message it
// cannot decode and has left on the queue, which round releases only if Close
// interrupts the answer, true for one it pushed or moved to the dead-letter
// queue, and an error when the ring refuses the push because the source is
// closing. With the error it reports whether the message is not round's to
// release with the rest of the answer, because a FIFO requeue withdrew it
// before the push was refused ([source.withdraw]).
//
// The lease runs from answered, when the ReceiveMessage that returned m came
// back, and not from now: a message ahead of m may have been moved to the
// dead-letter queue since, and the time that took is time m's visibility window
// has already spent at the service.
//
// A message this source is already holding supersedes its earlier delivery,
// which is the stale-receipt defence: the earlier handle is still valid at the
// service, so nothing but this bookkeeping stops a settlement for it deleting
// a message the newer delivery owns.
//
// ans is the answer m came in. A message whose group a requeue has withdrawn
// from it is made visible again rather than pushed ([source.withdraw]).
func (s *source) admit(ctx context.Context, m *types.Message, answered time.Time, ans *answer) (bool, error) {
	ref := &delivery{
		handle: aws.ToString(m.ReceiptHandle),
		id:     aws.ToString(m.MessageId),
		url:    s.url,
		group:  groupOf(m.Attributes),
		native: m,
		gen:    s.gen.Add(1),
		src:    s,
		answer: ans,

		received: answered,
	}
	ref.extend(answered.Add(s.deadline))
	msg := &mq.Message{}
	if err := s.enc.decode(m, s.cfg.Topic, msg); err != nil {
		return s.deadLetterUndecodable(ctx, ref, err), nil
	}
	seq, hasSeq := sequenceOf(m.Attributes)
	d := mq.DriverDelivery{
		Message: msg,
		Info: mq.DeliveryInfo{
			Topic:        s.cfg.Topic,
			Source:       s.url,
			Subscription: s.cfg.Subscription,
			ReceivedAt:   answered,
			LeaseExpires: ref.expiresAt(),
			Attempt:      attemptOf(m.Attributes),
			Sequence:     seq,
			HasSequence:  hasSeq,
		},
		Ref:    ref,
		Native: m,
		Gen:    ref.gen,
	}
	d.Info.Redelivered = d.Info.Attempt > 1
	if s.supersede(ref) {
		// Released here only, and only while the window is open: a withdrawal
		// that reaches the delivery after it entered the map releases it
		// itself, and a poller held up for long enough admits a message whose
		// window has closed, whose handle may name another consumer's copy, as
		// Close's drain and the withdrawal both refuse.
		if !ref.expired(s.b.now(), s.b.cfg.LeaseGuard) {
			s.release(ctx, ref.handle)
		}
		return true, nil
	}
	if err := s.ring.Push(ctx, d); err != nil {
		// The ring is closed, so the source is closing. The message is NOT
		// released here: round releases it together with the rest of its
		// answer, in one call, because a delivery nobody will ever fetch is
		// one whose visibility window expires for no reason.
		//
		// Unless a FIFO requeue withdrew it before the push was refused: it was
		// in the in-flight map from supersede on, and the withdrawal
		// released it (or left it alone, its window closing). Once forget has
		// taken it out of the map no withdrawal can reach it, so after forget
		// the handover says which it was. Released again by round, its handle
		// may by then be superseded by another consumer's receive, and a
		// release naming it can make that consumer's copy visible.
		s.forget(ref)
		return ref.handover.Load() == handoverWithdrawn, err
	}
	return true, nil
}

// deadLetterUndecodable answers a message this driver cannot decode, and
// reports whether the message has left the queue.
//
// The decode is deterministic, so no later receive can succeed where this one
// failed, and the message is not this driver's to delete. With
// Config.DeadLetterQueue set it goes where the settler's own
// Nack(NackDeadLetter()) sends a delivery: the raw body and the message
// attributes it was published with, plus the provenance, with a reason saying
// it could not be decoded, and the original is deleted only once the send is
// confirmed. Health is left alone then: the message is where an operator
// looks for messages that failed, and nothing else is wrong.
//
// Otherwise the message keeps the visibility the receive gave it, and round
// does not release it. Releasing it was this driver's first answer, so that
// the queue's redrive policy could count the receives towards
// MaxReceiveCount, and the release made it visible at once: the next round
// received it again, about 40,000 ReceiveMessage calls a second against the
// in-process fake, each one a billed request on AWS, for as long as the
// message stayed on the queue, which with no redrive policy is for ever. Left
// alone it comes back once per AckDeadline, and a redrive policy configured
// outside the driver still counts it, at that rate. The failure is reported
// through Health, because there is no delivery to attach it to; the round's
// success clears the report, as it clears any other.
func (s *source) deadLetterUndecodable(ctx context.Context, ref *delivery, cause error) bool {
	if !s.canDeadLetter(ref) {
		s.failed(cause)
		return false
	}
	o := mq.NackOptions{Action: mq.NackActionDeadLetter, Reason: "undecodable: " + cause.Error()}
	if err := s.set.deadLetter(ctx, ref, o); err != nil {
		// The move failed. deadLetter deletes the original only after a
		// confirmed send, so the message is still on the queue (and on the
		// dead-letter queue too when it was the delete that failed, which
		// is a duplicate and not a loss), and it is left as if there were
		// no dead-letter queue. The move's failure is the one reported:
		// it is what stops the route working, for this message and for
		// every Reject.
		s.failed(err)
		return false
	}
	return true
}

// canDeadLetter reports whether an undecodable message may be moved to the
// dead-letter queue: one is configured, it is not this source's own queue,
// where the copy would be received straight back and moved again on every
// round, and the message's window is still open. The move of a message ahead of
// it in the answer can take long, and a delete for an expired handle succeeds at
// the service and takes the message from whoever holds it now.
func (s *source) canDeadLetter(ref *delivery) bool {
	dlq := s.b.cfg.DeadLetterQueue
	return dlq != "" && dlq != QueueNameOfURL(s.url) && !ref.expired(s.b.now(), s.b.cfg.LeaseGuard)
}

// supersede records this delivery as the one the source vouches for, marking
// any earlier delivery of the same message lost.
//
// Earlier means received earlier, which is not always admitted earlier. With
// more than one poller, a poller that is held up, moving a message to a
// dead-letter queue that is slow to answer, holds the rest of its answer while
// those messages' windows run; once one closes, another poller receives the
// message again and admits it first. The receive that came later is the one with
// the later window, because the service hands a message out again only once the
// window of the receive before it has closed, so the window decides. A delivery
// whose window ends before the one already held is the stale one, and it is the
// one marked lost: letting it supersede the fresh one left the message invisible
// under the fresh receipt with nobody working on it, or had the fresh delivery's
// Ack refused with ErrLeaseLost after it was handed out.
//
// The service sends a message of a FIFO group again only when it has the whole
// group back. So what the ring still holds of that group from the earlier answer is
// lost with it. The new answer is admitted one message at a time, and a Fetch in
// between used to hand out the earlier delivery of a message that this one is ahead
// of.
//
// A delivery whose group a requeue withdrew from its answer before it was
// admitted ([source.withdraw]) is withdrawn here instead, never enters the
// map, and is reported as withdrawn, so that its admission, and nothing else,
// makes its message visible again.
func (s *source) supersede(ref *delivery) (withdrawn bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ref.answer != nil && slices.Contains(ref.answer.withdrawn, ref.group) {
		ref.handover.Store(handoverWithdrawn)
		ref.lose()
		return true
	}
	if ref.answer != nil {
		ref.answer.came = append(ref.answer.came, ref)
	}
	prev, ok := s.inflight[ref.id]
	switch {
	case !ok || prev == ref:
	case prev.expiresAt().After(ref.expiresAt()):
		ref.lose()
		return false
	default:
		prev.lose()
		if prev.answer != nil {
			for _, old := range prev.answer.came {
				if old.cameWith(prev) && old.handover.Load() == handoverQueued {
					old.claimLost()
				}
			}
		}
	}
	s.inflight[ref.id] = ref
	return false
}

// forget drops a delivery from the in-flight map, if it is still the current
// one.
func (s *source) forget(ref *delivery) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.inflight[ref.id]; ok && cur == ref {
		delete(s.inflight, ref.id)
	}
}

// sweep forgets every delivery whose visibility window had closed by now and
// that no settlement or extension holds. It is how a delivery nobody will
// settle leaves the in-flight map. Run abandons a delivery whose settlement
// was refused definitely three times without telling the driver, and a
// definite refusal leaves the delivery active, so only a redelivery of its
// message to this source, or Close, removed it, with its whole message. On a
// queue several hosts consume, another host can receive the redelivery and
// delete it, and this host kept the entry for the life of the source.
//
// Forgetting a closed window changes no answer. Every settlement and every
// extension refuses such a delivery by its window, Fetch drops it, Close does
// not release it, and no extension reopens a window that has closed, because
// it reads the window before it sends anything. Marking an earlier delivery
// lost when its message is received again is the one thing the map adds, and
// the window already does that for a closed one. A delivery being settled is
// left to its settlement, and one being extended to its extension, which can
// move its window: the next sweep reads it again.
func (s *source) sweep(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, ref := range s.inflight {
		if ref.state.Load() == stateActive && ref.extending.Load() == nil && ref.expired(now, 0) {
			delete(s.inflight, id)
		}
	}
}

// release makes messages visible again without settling them, which is what a
// source does with deliveries it cannot hand over.
//
// It is ChangeMessageVisibilityBatch, MaxBatchEntries handles a call, and every
// call of one release shares ONE deadline: the caller's, when its context has
// one, and Config.APITimeout from now otherwise. The caller's CANCELLATION is
// not inherited, because the callers that matter are closing -- a poller whose
// context Close has just cancelled -- and a release that gave up the moment it
// started would strand exactly what it exists to hand back. The deadline is
// kept, because it is what makes Close's bound true: this used to strip it
// along with the cancellation (context.WithoutCancel removes both) and give
// every handle a fresh APITimeout, so Close's drain, which asked for one
// APITimeout, took one per delivery against a service that had stopped
// answering. A failed release is not reported: the message
// is still in flight at the service and its visibility window is the backstop.
func (s *source) release(ctx context.Context, handles ...string) {
	if len(handles) == 0 {
		return
	}
	callCtx, cancel := s.releaseContext(ctx)
	defer cancel()
	s.makeVisible(callCtx, handles)
}

// makeVisible is release, whose calls all end with ctx.
func (s *source) makeVisible(ctx context.Context, handles []string) {
	entries := make([]types.ChangeMessageVisibilityBatchRequestEntry, 0, min(len(handles), MaxBatchEntries))
	flush := func() {
		if len(entries) == 0 {
			return
		}
		_, _ = s.b.api.ChangeMessageVisibilityBatch(ctx, &sqs.ChangeMessageVisibilityBatchInput{
			QueueUrl: aws.String(s.url),
			Entries:  entries,
		})
		entries = entries[:0]
	}
	for _, h := range handles {
		if h == "" {
			continue
		}
		entries = append(entries, types.ChangeMessageVisibilityBatchRequestEntry{
			Id:                aws.String(entryID(len(entries))),
			ReceiptHandle:     aws.String(h),
			VisibilityTimeout: 0,
		})
		if len(entries) == MaxBatchEntries {
			flush()
		}
	}
	flush()
}

// withdraw takes back from the ring, without handing them out, the messages of
// each requeued delivery's group that came in the same answer and that the
// ring still holds, and makes them visible again. It is how a FIFO requeue
// keeps its group in order.
//
// One ReceiveMessage may return several messages of one group, in order, and
// the service holds the group against later receives while any of them is in
// flight. So once the first of them is requeued, the later ones this source
// still holds keep the group held: the requeued message cannot come back
// until they are settled, and Fetch handed them out ahead of it, which is the
// overtaking a requeue under an ordering mode exists to prevent. Withdrawn,
// they are visible again behind it, and the service hands the group out again
// in its own order. A delivery Fetch has already handed out is the
// application's and is left alone ([delivery.handover]). One whose window
// has closed, or is within Config.LeaseGuard of closing, is withdrawn without
// a release, as Close does, because its message may be another consumer's.
//
// Only the requeued delivery's own answer is withdrawn from. While it is in
// flight the service hands out nothing else of its group, so the other
// messages of the group this source holds with an open window all came in
// that answer. The requeue's visibility change frees the group before this
// runs, though, and a poller long polling can receive the requeued message
// again, with the next messages of its group, and admit them while the
// change's answer is on its way back. Withdrawing every queued delivery of
// the group took that redelivery back too: the rest of its answer was handed
// out ahead of it, and the message counted a receive more than its requeues.
//
// The requeued deliveries' poller can still be admitting the rest of their
// answer, so the groups are recorded on the answer as well, under the lock
// admission takes ([source.supersede]): a later message of the group is
// either in the in-flight map when this scans it, or finds the record when it
// is admitted.
func (s *source) withdraw(ctx context.Context, requeued []*delivery) {
	now := s.b.now()
	var back []*delivery
	s.mu.Lock()
	for _, r := range requeued {
		if r != nil && r.answer != nil && !slices.Contains(r.answer.withdrawn, r.group) {
			r.answer.withdrawn = append(r.answer.withdrawn, r.group)
		}
	}
	for id, ref := range s.inflight {
		if !slices.ContainsFunc(requeued, ref.cameWith) || !ref.handover.CompareAndSwap(handoverQueued, handoverWithdrawn) {
			continue
		}
		delete(s.inflight, id)
		if ref.claimLost() && !ref.expired(now, s.b.cfg.LeaseGuard) {
			back = append(back, ref)
		}
	}
	s.mu.Unlock()
	if len(back) == 0 {
		return
	}
	callCtx, cancel := s.releaseContext(ctx)
	defer cancel()
	s.giveBack(callCtx, back)
}

// giveBack makes the messages of deliveries that have left the ring, and that
// nobody was handed, visible again. Its calls end with ctx, and a message that
// they do not reach has the window it had.
func (s *source) giveBack(ctx context.Context, back []*delivery) {
	handles := make([]string, 0, len(back))
	for _, ref := range back {
		// Its window may be on its way to being extended (keepQueued), and that
		// must not reach the service after the release.
		if ref.awaitExtension(ctx) == nil {
			handles = append(handles, ref.handle)
		}
	}
	s.makeVisible(ctx, handles)
}

// giveBackSoon has keepGivingBack give back what a Fetch has dropped for the order of
// its FIFO group. The Fetch does not wait for the service: it may have messages of
// other groups to hand out, and other callers wait for it. Only once the source is
// closing does it give them back itself, because nobody may look for them any more.
func (s *source) giveBackSoon(back []*delivery) {
	s.mu.Lock()
	closing := s.closed.Load()
	if !closing {
		s.dropped = append(s.dropped, back...)
	}
	s.mu.Unlock()
	if closing {
		s.giveBackInTime(back)
		return
	}
	select {
	case s.drops <- struct{}{}:
	default:
	}
}

// keepGivingBack gives back what Fetch drops, and once the source is closing all that
// is left. It has a goroutine of its own, so that a service that does not answer keeps
// nobody else waiting, and least of all what extends the windows of the other messages.
//
// Close does not cut a release short and waits for it. The request might not have
// reached the service, and to ask again might take the message from who has it by then.
func (s *source) keepGivingBack() {
	for closing := false; !closing; {
		select {
		case <-s.drops:
		case <-s.stop:
			closing = true
		}
		s.mu.Lock()
		back := s.dropped
		s.dropped = nil
		s.mu.Unlock()
		s.giveBackInTime(back)
	}
}

// giveBackInTime is giveBack with the time limits of an extension, for the same reason
// (keep): once a window has closed another consumer may have the message, and a request
// with the old receipt can make that one's copy visible. A message whose window closes
// first needs no release.
func (s *source) giveBackInTime(back []*delivery) {
	for _, ref := range back {
		// This takes a quarter of a window at the most, and does not count: the
		// release would have no time left.
		_ = ref.awaitExtension(context.Background())
	}
	now := s.b.now()
	limit := min(s.deadline/4, s.b.cfg.resolve().APITimeout)
	open := make([]string, 0, len(back))
	for _, ref := range back {
		if left := ref.expiresAt().Sub(now) - s.b.cfg.LeaseGuard; left > 0 {
			open, limit = append(open, ref.handle), min(limit, left)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	s.makeVisible(ctx, open)
}

// releaseContext is the context one release runs under: ctx's deadline if it
// has one, otherwise Config.APITimeout, and never ctx's cancellation.
func (s *source) releaseContext(ctx context.Context) (context.Context, context.CancelFunc) {
	base := context.WithoutCancel(ctx)
	if dl, ok := ctx.Deadline(); ok {
		return context.WithDeadline(base, dl)
	}
	return context.WithTimeout(base, s.b.cfg.resolve().APITimeout)
}

// Fetch blocks until at least one delivery is available, ctx is done or the
// source is closed, and fills dst(n].
//
// The route here is the visibility window. The windows of what waits in the ring
// are kept open only for as long as the application goes on fetching or settling
// (keepQueued). Once one has passed, another poller of this source may have
// received the message AGAIN and pushed it into the ring behind the delivery
// nobody has fetched yet. A Fetch that handed out the older one would hand out a
// delivery whose settlement is refused with ErrLeaseLost — while the message
// sits in the ring one slot along, perfectly settleable. The specification's
// lease/expiry-redelivery scenario is exactly that shape: it holds a delivery,
// waits three seconds past a one-second deadline, and then acknowledges the
// redelivery it is handed.
//
// Nothing is released for a delivery dropped for a newer one: the message is
// already in flight under that one, which is in the ring behind it. One dropped
// because an earlier message of its FIFO group is on its way back is released
// (giveBackSoon). The service hands out neither until the window of this one has
// closed.
func (s *source) Fetch(ctx context.Context, dst []mq.DriverDelivery) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	for {
		if s.closed.Load() {
			return 0, mq.ErrClosed
		}
		n, err := s.ring.Fetch(ctx, dst)
		if n == 0 {
			return 0, err
		}
		live, now := 0, s.b.now()
		var back []*delivery
		if oldest, ok := dst[0].Ref.(*delivery); ok {
			s.fetched(now, oldest.received, n, len(dst))
		}
		s.tellRoom()
		for i := range n {
			ref, ok := dst[i].Ref.(*delivery)
			if ok && !ref.handover.CompareAndSwap(handoverQueued, handoverOut) {
				// Withdrawn by a requeue of an earlier message of its
				// group: the message is back at the service, behind it.
				continue
			}
			if ok && s.dead(ref, now) {
				s.stale.Add(1)
				s.forget(ref)
				if ref.claimLost() && !ref.expired(now, s.b.cfg.LeaseGuard) {
					back = append(back, ref)
				}
				continue
			}
			if live != i {
				dst[live] = dst[i]
			}
			if ok {
				ref.stamp(&dst[live].Info)
			}
			live++
		}
		if len(back) > 0 {
			//nolint:contextcheck // the release goes on after this Fetch, for as long as the windows of its messages are open
			s.giveBackSoon(back)
		}
		if live > 0 || err != nil {
			return live, err
		}
	}
}

// dead reports whether a delivery in the ring is one nobody could settle: one
// a later delivery has superseded, or one whose visibility window has closed
// while it waited to be fetched.
//
// The second half is for an application that has stopped for a while. The
// windows of what waits in the ring are not kept open then (keepQueued), so
// it can hold a delivery whose window has passed by the time a Fetch reaches it,
// and handing that out gives the caller a delivery whose settlement is refused
// through no fault of its own. Dropping it costs nothing: the message is
// visible again at the service, so the next poll brings it back with a full
// window.
//
// On a FIFO queue a delivery is dead too when an earlier one of its group is
// ([delivery.overtakes]).
func (s *source) dead(ref *delivery, now time.Time) bool {
	if ref.state.Load() == stateLost || ref.expired(now, s.b.cfg.LeaseGuard) {
		return true
	}
	if ref.answer == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return ref.overtakes(now, s.b.cfg.LeaseGuard)
}

// Stale is how many superseded deliveries Fetch has dropped, which is the
// number a test asserts on: a source that never drops one under a lease that
// keeps expiring is a source handing out deliveries nobody can settle.
func (s *source) Stale() uint64 { return s.stale.Load() }

// Settler settles this source's deliveries. There is one per source.
func (s *source) Settler() mq.Settler { return s.set.settler() }

// RequeueWithdraws reports whether a requeue takes back other messages that wait
// for a Fetch, which costs each of them a receive. It does on a FIFO queue
// (withdraw).
func (s *source) RequeueWithdraws() bool { return s.b.cfg.FIFO }

// Close releases the source, makes visible again what its ring still holds,
// which nobody was handed and whose window is still open, and unblocks a
// parked Fetch. It promises nothing
// more for a delivery it handed out and nobody settled: the specification lets
// Close requeue or abandon it, and an abandoned one is visible again when its
// window closes. What Fetch has dropped has gone back by the time it returns
// (keepGivingBack), but for a message that a Fetch drops at that very moment, which
// it gives back itself. A release the service does not answer is not reported, and
// the window is the backstop for that too. It is idempotent.
func (s *source) Close() error {
	var err error
	s.once.Do(func() {
		s.closed.Store(true)
		close(s.stop)
		// The ring is closed BEFORE the pollers are waited for, so a poller
		// parked in Push is woken rather than waited on for the length of a
		// long poll.
		_ = s.ring.Close()
		s.wg.Wait()
		// Everything the ring still held is made visible again: a delivery
		// the application never saw must not wait out its visibility window
		// (the specification's "Close requeues or abandons everything it has handed out").
		// It is one release, batched, under one APITimeout for the lot. A
		// delivery whose window has closed, or is within Config.LeaseGuard of
		// closing, is not released: its message is visible already and may be
		// another consumer's, and a release naming the stale handle can make
		// that consumer's copy visible. Every settlement refuses such a handle
		// for the same reason.
		ctx, cancel := context.WithTimeout(context.Background(), s.b.cfg.resolve().APITimeout)
		defer cancel()
		var held []string
		now := s.b.now()
		s.ring.Drain(func(d *mq.DriverDelivery) {
			if ref, ok := d.Ref.(*delivery); ok && ref.claimLost() && !ref.expired(now, s.b.cfg.LeaseGuard) {
				held = append(held, ref.handle)
			}
		})
		s.release(ctx, held...)
		// What Fetch has dropped goes back beside that, with limits of its own.
		s.giving.Wait()
		err = s.set.close()
		s.b.forget(s, nil)
	})
	return err
}

// The delivery settlement states, which are the as one source sees them.
const (
	// stateActive is a delivery that has been handed out and not settled.
	stateActive uint32 = iota
	// stateSettling is a settlement in flight at the service.
	stateSettling
	// stateSettled is a delivery whose delete the service took.
	stateSettled
	// stateUnknown is a delivery whose settlement was ambiguous. It is
	// sticky: nothing later turns it into a success.
	stateUnknown
	// stateLost is a delivery this source no longer vouches for, because
	// the message has been received again or the source is closing.
	stateLost
)

// answer is one ReceiveMessage answer while its poller admits it, one message
// after another.
type answer struct {
	// withdrawn is the FIFO groups a requeue has withdrawn from this answer
	// ([source.withdraw]). A requeue can come while the answer's later
	// messages are still being admitted, so admission reads it as well as the
	// withdrawal reads the in-flight map. It is guarded by source.mu.
	withdrawn []string
	// came is the answer's deliveries in the service's order. It is guarded by
	// source.mu.
	came []*delivery
}

// Where a delivery stands between the ring and the application
// ([delivery.handover]).
const (
	// handoverQueued is a delivery in the ring that Fetch has not reached.
	handoverQueued uint32 = iota
	// handoverOut is a delivery Fetch has handed out.
	handoverOut
	// handoverWithdrawn is a delivery taken back from the ring, whose
	// message is visible at the service again.
	handoverWithdrawn
)

// delivery is everything a settlement needs, and the only thing this driver
// boxes per delivery.
//
// The receipt handle is why. It is a string the service mints per RECEIVE, it
// is the only thing a delete can name, and no integer can carry it — which is
// the case [github.com/iqhive/iqmq.DriverDelivery.Ref] exists for.
type delivery struct {
	handle string
	id     string
	url    string
	group  string
	native *types.Message
	gen    uint32
	src    *source
	// answer is the ReceiveMessage answer the delivery came in, and received
	// when that arrived. The service counts its twelve hours from there, and
	// DeliveryInfo.ReceivedAt may be later (stamp).
	answer   *answer
	received time.Time

	// expires is the local view of the visibility window, as Unix
	// nanoseconds. It is atomic because the local lease check reads it from
	// whichever goroutine is settling while an Extend writes it from
	// another, and because a time.Time is two words and cannot be read
	// atomically at all.
	expires atomic.Int64
	state   atomic.Uint32
	// handover is where the delivery stands between the ring and the
	// application: queued in the ring, handed out by Fetch, or withdrawn from
	// the ring by a FIFO requeue of an earlier message of its group
	// ([source.withdraw]). Fetch and the withdrawal each move it with one
	// compare-and-swap from queued, so a delivery is handed out or withdrawn,
	// never both.
	handover atomic.Uint32
	// extending is the extension in flight, if any: an Extend, or the source's
	// own while the delivery is in the ring (keepQueued). An extension sets it
	// before its checks and clears it after the answer, and a settlement's
	// claim waits for it, so the two reach the service one after the other.
	// Each sets the visibility window from the moment the service reads it,
	// so the last one to land decides when the message is visible again, and
	// that has to be the settlement. It holds a channel and not a mutex so
	// that a wait can end with the waiter's context, and it is made per
	// extension, so a delivery nobody extends costs nothing for it.
	extending atomic.Pointer[extension]
}

// extension is one extension in flight, of one delivery or of several that wait
// in the ring.
type extension struct {
	// answered is closed once the service has answered the extension.
	answered chan struct{}
}

// awaitExtension waits until no extension of d is in flight, or ctx is done.
func (d *delivery) awaitExtension(ctx context.Context) error {
	for {
		ext := d.extending.Load()
		if ext == nil {
			return nil
		}
		select {
		case <-ext.answered:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// beginExtension marks an extension of d in flight, once any other extension
// of it has been answered, or fails when ctx ends first. The mark is set
// before the extension reads the delivery's state, and a claim changes the
// state before it reads the mark, so of an extension and a claim racing at
// least one sees the other: the extension is refused, or the claim waits.
func (d *delivery) beginExtension(ctx context.Context) (*extension, error) {
	ext := &extension{answered: make(chan struct{})}
	for !d.extending.CompareAndSwap(nil, ext) {
		if err := d.awaitExtension(ctx); err != nil {
			return nil, err
		}
	}
	return ext, nil
}

// endExtension marks ext, which beginExtension returned, as answered.
func (d *delivery) endExtension(ext *extension) {
	d.extending.Store(nil)
	close(ext.answered)
}

// expiresAt is the local view of the visibility window.
func (d *delivery) expiresAt() time.Time { return time.Unix(0, d.expires.Load()) }

// extend moves the local view of the visibility window, which an Extend has
// to do or the next settlement would be refused against a deadline that is no
// longer the service's.
func (d *delivery) extend(at time.Time) { d.expires.Store(at.UnixNano()) }

// lose marks the delivery one this source no longer vouches for.
func (d *delivery) lose() { d.state.Store(stateLost) }

// claimLost takes an active delivery out of circulation, reporting whether it
// was still active. It is what Close uses so that a delivery being settled
// concurrently is not released underneath its own settlement.
func (d *delivery) claimLost() bool {
	return d.state.CompareAndSwap(stateActive, stateLost)
}

// overtakes reports whether an earlier message of d's FIFO group, which came in the
// same answer, has lost its window before it was settled. The windows of an answer
// used to close together. Now the service may have extended d's and not the
// earlier one's, which it hands out again only once d's has closed or d is
// settled. A consumer that was given d would handle it ahead of the earlier one.
// The caller holds source.mu.
func (d *delivery) overtakes(now time.Time, guard time.Duration) bool {
	if d.answer == nil {
		return false
	}
	for _, e := range d.answer.came {
		if e == d {
			return false
		}
		state := e.state.Load()
		if e.group == d.group && state != stateSettled && (state == stateLost || e.expired(now, guard)) {
			return true
		}
	}
	return false
}

// cameWith reports whether d came in the same answer as r, in r's group: a
// delivery a FIFO requeue of r withdraws ([source.withdraw]). A redelivery of
// r, and the rest of the answer it came in, did not.
func (d *delivery) cameWith(r *delivery) bool {
	return r != nil && d.answer == r.answer && d.group == r.group
}

// expired reports whether the visibility window has closed, or is within
// guard of closing.
//
// This is the local lease check, and it is the reason it exists: the service
// will accept a DeleteMessage for a receipt handle whose message another
// consumer now holds, so a delete sent after the window closed does not fail —
// it deletes somebody else's work. There is no API that asks "do I still hold
// this?", so the only place the refusal can happen is here, before the call.
func (d *delivery) expired(now time.Time, guard time.Duration) bool {
	return !now.Add(guard).Before(d.expiresAt())
}

// stateError maps a delivery's current state to the answer the specification gives a second
// settlement.
func stateError(state uint32) error {
	switch state {
	case stateSettling:
		return mq.ErrSettlementInProgress
	case stateSettled:
		return mq.ErrAlreadySettled
	case stateUnknown:
		return mq.ErrSettlementUnknown
	case stateLost:
		return mq.ErrLeaseLost
	case stateActive:
		return nil
	default:
		return mq.ErrLeaseLost
	}
}

// nextNonce is a random number, used for the generated deduplication
// identifiers a FIFO publication needs. Sixty-four random bits keep two sinks
// apart without a counter shared by every backend in the process, and keep
// two processes publishing to one queue apart as well.
func nextNonce() uint64 { return rand.Uint64() } //nolint:gosec // uniqueness, not secrecy

// visibilitySeconds converts a duration to the whole seconds the service
// takes, rounding UP and clamping to the service's twelve hours.
//
// Rounding up is the safe direction for a lease: a half-second extension that
// rounded to zero would make the message immediately visible, which is the
// opposite of what an extension asks for.
func visibilitySeconds(d time.Duration) int32 {
	switch {
	case d <= 0:
		return 0
	case d > MaxVisibility:
		return int32(MaxVisibility / time.Second)
	default:
		return int32((d + time.Second - 1) / time.Second)
	}
}

// waitSeconds converts a long poll to the whole seconds the service takes,
// rounding UP.
//
// Truncating was the defect: a WaitTime under a second became a
// WaitTimeSeconds of zero, which the service reads as a SHORT poll, so an
// empty queue answered at once and the poller asked again as fast as the round
// trip allowed, over a million times a second against the in-process server.
// Validate already keeps WaitTime to MaxWaitTime, a whole number of seconds,
// so rounding up never asks for more than the service allows.
func waitSeconds(d time.Duration) int32 {
	return int32((d + time.Second - 1) / time.Second)
}

// grantedDeadline is the visibility window the service grants for a requested
// deadline: whole seconds, rounded up.
func grantedDeadline(d time.Duration) time.Duration {
	return time.Duration(visibilitySeconds(d)) * time.Second
}

// entryID is the batch entry identifier for the item at index i.
func entryID(i int) string { return strconv.Itoa(i) }

// The source's refusals.
var (
	errNackAction = errcode.New(errcode.InvalidArgument,
		"iqmq/sqs: the negative settlement names no action of the message contract")
	errDelayTooLongForLease = errcode.New(errcode.Unsupported,
		"iqmq/sqs: the redelivery delay is longer than the service's twelve-hour visibility timeout; nothing was settled, and an immediate Nack still requeues the message")
	errDelayPastReceiveCeiling = errcode.New(errcode.Unsupported,
		"iqmq/sqs: the redelivery delay would end more than twelve hours after the receive, where the service stops a message's visibility whatever a change asks for; nothing was settled, and an immediate Nack still requeues the message")
	errExtendZero = errcode.New(errcode.InvalidArgument,
		"iqmq/sqs: an extension of zero or less would make the message immediately visible, which is what a Nack means")
	errExtendTooLong = errcode.New(errcode.InvalidArgument,
		"iqmq/sqs: the extension is longer than the service's twelve-hour visibility timeout")
	errExtendPastCeiling = errcode.New(errcode.InvalidArgument,
		"iqmq/sqs: the extension plus the remaining visibility window is longer than the service's twelve-hour visibility timeout, and no timeout grants that deadline")
	errSourceDeadline = errcode.New(errcode.InvalidConfig,
		"iqmq/sqs: the source's acknowledgement deadline is longer than the service's twelve-hour visibility timeout")
	errSourceLeaseGuard = errcode.New(errcode.InvalidConfig,
		"iqmq/sqs: the source's acknowledgement deadline, rounded up to the whole seconds the service grants, is no longer than LeaseGuard, so every delivery would be expired on arrival")
	errNoSeek = errcode.New(errcode.Unsupported,
		"iqmq/sqs: a queue has no history to seek in; a settled message is deleted, so StartLatest and StartEarliest are the same position and a time or a sequence is refused")
	errNoEntryResult = errcode.New(errcode.Unknown,
		"iqmq/sqs: the service named this batch entry in neither its successful nor its failed list")
	errBodyDigest = errcode.New(errcode.CorruptMessage,
		"iqmq/sqs: a received message's MD5 digest is not the digest of its body, so the body may not be what was stored; it is left on the queue and comes back when its visibility window passes")
)

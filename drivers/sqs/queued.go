package sqs

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	mq "github.com/iqhive/iqmq"
)

// This file is how a source treats the deliveries that wait in its ring for a
// Fetch. Their visibility windows run there, and nobody who holds a delivery can
// see that.
//
// A poller asks for messages only when the ring has room for them, and the source
// keeps the windows of what is in the ring open for as long as the consumer goes
// on fetching or settling. Most messages then reach a run with three eighths of a
// window left or more, however slow its handlers are. Up to v1.1.6 the ring took as
// many as the consumer's Prefetch, and each poller had one more answer in its
// hands. Behind a run with slow handlers, which holds as many again, their windows
// closed before they were fetched. The service counted a receive for each of them
// each time, and a redrive policy moved messages to the dead-letter queue that
// nobody had read.
//
// How many the ring takes is a compromise (claimRoom), and each part of it was
// measured, on the fake service with windows of 30s and three receives:
//
//   - One answer for each poller. With as many as the Prefetch, a message waited
//     5m13s on average behind a consumer whose handlers take 5s, while another
//     consumer had nothing to do. It is 1m39s this way. No other consumer sees
//     what is in the ring, and an open window keeps it there.
//   - More for a consumer that takes several at once. A batch handler may take as
//     long for one message as for ten, and a batch is what one Fetch finds. With
//     one answer in the ring they were batches of one or two messages, and a run
//     took up to four times as long.
//   - Four times what the consumer takes at once (takesHeld). It may have taken
//     less than it had room for: a Fetch that waits wakes with the first message
//     of an answer. With what it took and one answer more, a small batch made for
//     a smaller ring, and that for the next small batch. 5,000 messages, one
//     poller and four workers took 25s to 29s at 50ms a batch, and 96s to 121s at
//     500ms. With four times it is 20s, and 66s to 88s. A ring of the Prefetch
//     gives 19s, and 76s to 81s. Twice is nearly as bad as one answer, and eight
//     times hardly better than four.
//   - The first Prefetch messages do not count, once the consumer has them all. A
//     run fetches those to fill its places, as many at once as there are, and one
//     message at a time after that, as a handler returns. With the first ones
//     counted a ring of forty was left behind a run with one worker, and a message
//     waited 31s on average at 1s a handler, not 21s.
//   - Room for a whole answer before a poller asks again. A consumer that has
//     enough to do would have up to nine messages more waiting for it otherwise,
//     and the others waited a tenth longer.
//   - Room for as many as the last answers brought, if the consumer takes several
//     at once or found less than it had room for. The service often sends fewer
//     messages than it was asked for. When a whole answer had to fit, one message
//     in the ring kept the poller from asking, and a Receive with room for ten got
//     that one. 2,000 messages that came three to an answer took 687s, with 1s of
//     work for what each Receive got. They take 221s this way, as up to v1.1.6. If
//     a full answer follows short ones, the ring holds more than it is meant to, by
//     less than one answer, and never more than its capacity.
//   - No less where the consumer may not extend a window, though nothing keeps what
//     is in the ring open then. With one answer there, one slow batch made for small
//     ones, those for a longer wait, and that for the next refusal: a batch run of
//     2,000 messages at 500ms, with one batch of 16s, lost 1,080 of them to the
//     dead-letter queue, where v1.1.6 lost none.

// takesHeld is how many times what the consumer takes at once the ring holds for
// it. The comment above says why it is no less.
const takesHeld = 4

// awaitRoom claims room in the ring for the answer to one request, waiting until
// there is some. It reports false once the source is closing.
func (s *source) awaitRoom() bool {
	for !s.claimRoom() {
		select {
		case <-s.room:
		case <-s.stop:
			return false
		}
	}
	return true
}

// claimRoom claims room in the ring for the answer to one request, and reports
// false when there is not enough. What was claimed counts until the poller has
// pushed all it was sent (endAnswer). It is room for a whole answer, however few
// messages the last ones brought, so the ring never keeps a poller waiting with an
// answer in its hands.
func (s *source) claimRoom() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	// limit is how many the ring is meant to hold, and need how many there has to be
	// room for.
	limit, need := s.answers, s.asks
	if takes := s.takes.most(); takes > 1 || s.unfilled {
		need = max(s.brought.most(), 1)
		limit = max(limit, takesHeld*takes)
	}
	held := s.ring.Len() + s.asked
	if held+need > limit || held+s.asks > s.capacity {
		return false
	}
	s.asked += s.asks
	if s.asked < limit {
		// There may be room for another poller's as well, and one signal wakes
		// one of them.
		s.tellRoom()
	}
	return true
}

// endAnswer gives up what claimRoom claimed, once the answer is in the ring or
// is not going to be.
func (s *source) endAnswer() {
	s.mu.Lock()
	s.asked -= s.asks
	s.mu.Unlock()
	s.tellRoom()
}

// tellRoom wakes a poller that waits for room.
func (s *source) tellRoom() {
	select {
	case s.room <- struct{}{}:
	default:
	}
}

// lately is the largest of the numbers noted lately, which is the last four of
// them at the least and the last seven at the most.
type lately struct{ noted, now, before int }

// note notes v.
func (l *lately) note(v int) {
	l.now = max(l.now, v)
	if l.noted++; l.noted == 4 {
		l.noted, l.now, l.before = 0, 0, l.now
	}
}

// most is the largest number noted lately, and zero when none was.
func (l *lately) most() int { return max(l.now, l.before) }

// looksPerWindow is how many times in a visibility window the source looks at the
// windows of what is in the ring.
const looksPerWindow = 8

// keepsAtOnce is how many requests to extend windows the source has out at a
// time. One after another they took longer than the windows had left where the
// ring held some thousand messages.
const keepsAtOnce = 4

// keepLooking looks at the windows of what is in the ring (keepQueued) until the
// source closes. The pollers cannot: they may all be out asking.
func (s *source) keepLooking() {
	defer s.wg.Done()
	look := s.b.newTimer(s.deadline / looksPerWindow)
	defer look.Stop()
	for {
		select {
		case <-look.C():
			if s.ring.Len() > 0 {
				s.keepQueued()
			}
			look.Reset(s.deadline / looksPerWindow)
		case <-s.stop:
			return
		}
	}
}

// keepQueued has the service end the windows of the deliveries in the ring a
// whole one from now, if less than half of theirs is left.
//
// It lets them close once the consumer has fetched and settled nothing for a
// window longer than it went without either lately. It has stopped then, because
// its handlers hang or it is shutting down, and the messages are for the others
// on the queue. A settlement counts, because a run fetches nothing for as long as
// the next message it has is for a worker with enough to do.
//
// A failure is not reported. A consumer without the permission to change a
// message's visibility has the window the receive gave it, as it always had, and
// Fetch drops what has run out.
func (s *source) keepQueued() {
	now := s.b.now()
	first := now
	var due []*delivery
	s.mu.Lock()
	for _, ref := range s.inflight {
		if ref.handover.Load() != handoverQueued {
			continue
		}
		if ref.received.Before(first) {
			first = ref.received
		}
		if ref.expiresAt().Sub(now) < s.deadline/2 && !ref.expired(now, s.b.cfg.LeaseGuard) &&
			!pastReceiveCeiling(ref.received, now.Add(s.deadline)) && !ref.overtakes(now, s.b.cfg.LeaseGuard) {
			due = append(due, ref)
		}
	}
	stopped := s.idle(now, first) > s.waited+s.deadline
	s.mu.Unlock()
	if stopped {
		return
	}
	ctx, cancel := s.untilClosed()
	defer cancel()
	var wg sync.WaitGroup
	calls := make(chan struct{}, keepsAtOnce)
	for batch := range slices.Chunk(due, MaxBatchEntries) {
		calls <- struct{}{}
		wg.Go(func() {
			s.keep(ctx, batch, s.b.now())
			<-calls
		})
	}
	wg.Wait()
}

// keep has the service end the windows of refs, MaxBatchEntries at the most, a
// whole one from now.
//
// Each is marked as being extended, as an Extend marks one, so that its
// settlement or its withdrawal reaches the service after this does. One that is
// being extended or settled already, that a Fetch has taken since, or whose window
// has closed since, is left out: the calls before this one may have taken a while,
// and a request for a closed window may extend another consumer's. For the same
// reason the call ends no later than the first of the windows, or after a quarter
// of one.
func (s *source) keep(ctx context.Context, refs []*delivery, now time.Time) {
	limit := min(s.deadline/4, s.b.cfg.resolve().APITimeout)
	ext := &extension{answered: make(chan struct{})}
	marked := make([]*delivery, 0, len(refs))
	defer func() {
		for _, ref := range marked {
			ref.extending.Store(nil)
		}
		close(ext.answered)
	}()
	in := &sqs.ChangeMessageVisibilityBatchInput{QueueUrl: aws.String(s.url)}
	asked := make([]*delivery, 0, len(refs))
	for _, ref := range refs {
		if ref.handover.Load() != handoverQueued || ref.expired(now, s.b.cfg.LeaseGuard) || !ref.extending.CompareAndSwap(nil, ext) {
			continue
		}
		marked = append(marked, ref)
		if ref.state.Load() != stateActive || ref.handover.Load() != handoverQueued {
			continue
		}
		in.Entries = append(in.Entries, types.ChangeMessageVisibilityBatchRequestEntry{
			Id:                aws.String(entryID(len(asked))),
			ReceiptHandle:     aws.String(ref.handle),
			VisibilityTimeout: visibilitySeconds(s.deadline),
		})
		asked = append(asked, ref)
		limit = min(limit, ref.expiresAt().Sub(now)-s.b.cfg.LeaseGuard)
	}
	if len(asked) == 0 {
		return
	}
	callCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	out, err := s.b.api.ChangeMessageVisibilityBatch(callCtx, in)
	if err != nil {
		return
	}
	for _, done := range out.Successful {
		if i, err := strconv.Atoi(aws.ToString(done.Id)); err == nil && i >= 0 && i < len(asked) {
			asked[i].extend(now.Add(s.deadline))
		}
	}
}

// fetched notes that a Fetch at now has taken n deliveries out of the ring, the
// oldest of which was received at first, and had room for that many. It is told of
// those whose windows have closed as well: a consumer that comes back only once
// they all have would otherwise never be waited for long enough, and would get
// none at all.
func (s *source) fetched(now, first time.Time, n, room int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.unfilled = n < room
	s.takes.note(n)
	if s.taken < s.cfg.Prefetch {
		if s.taken += n; s.taken >= s.cfg.Prefetch {
			// It has filled its places.
			s.takes = lately{}
		}
	}
	s.atWork(now, first)
}

// settles notes that the consumer settles something.
func (s *source) settles() {
	now := s.b.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.atWork(now, s.active)
}

// atWork notes that the consumer fetches or settles something at now, after it
// has been idle since first or later. That counts for two windows, however long
// it was: a consumer that has worked since and stops again keeps the messages
// from the others for about a window, and not for as long as it once stood still.
// The caller holds mu.
func (s *source) atWork(now, first time.Time) {
	if d := s.idle(now, first); d >= s.waited || now.Sub(s.waitedAt) > 2*min(s.waited, s.deadline) {
		s.waited, s.waitedAt = d, now
	}
	s.active = now
}

// idle is how long the consumer has fetched and settled nothing: since it last
// did, or since the ring got something when it was empty then, whose oldest
// delivery was received at first. The caller holds mu.
func (s *source) idle(now, first time.Time) time.Duration {
	if first.Before(s.active) {
		first = s.active
	}
	return now.Sub(first)
}

// stamp writes the delivery's window as it stands into what the consumer is told
// of it. One that was extended in the ring counts as received when that was
// asked for, as if the service had handed it out then, so that what lies between
// the two times is still the length of the window.
func (d *delivery) stamp(info *mq.DeliveryInfo) {
	if expires := d.expiresAt(); !expires.Equal(info.LeaseExpires) {
		info.ReceivedAt = expires.Add(info.ReceivedAt.Sub(info.LeaseExpires))
		info.LeaseExpires = expires
	}
}

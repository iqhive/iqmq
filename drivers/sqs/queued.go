package sqs

import (
	"context"
	"strconv"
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
// The ring takes one answer for each poller, and a poller asks for no more
// before there is room for all of it. It used to take as many as the consumer's
// Prefetch, with one more answer in each poller's hands. Behind a run with slow
// handlers, which holds as many again, their windows closed before they were
// fetched. The service counted a receive for each of them each time, and a
// redrive policy moved messages to the dead-letter queue that nobody had read.
//
// The source keeps the windows of what is in the ring open for as long as the
// consumer goes on fetching. Most messages then reach a run with three eighths of
// a window left or more, however slow its handlers are.

// looksPerWindow is how many times in a visibility window a poller that waits
// for room looks at the windows of what is in the ring.
const looksPerWindow = 8

// awaitRoom claims room in the ring for the answer to one request, waiting until
// there is some. It reports false once the source is closing.
//
// While it waits it keeps the windows of what is in the ring open (keepQueued).
// That needs no goroutine of its own: the ring has room for one answer for each
// poller, so for as long as it holds anything they cannot all be out asking, and
// one of them waits here.
func (s *source) awaitRoom() bool {
	if s.claimRoom() {
		return true
	}
	look := s.b.newTimer(s.deadline / looksPerWindow)
	defer look.Stop()
	for {
		select {
		case <-s.room:
		case <-look.C():
			s.keepQueued()
			look.Reset(s.deadline / looksPerWindow)
		case <-s.stop:
			return false
		}
		if s.claimRoom() {
			return true
		}
	}
}

// claimRoom claims room in the ring for the answer to one request, and reports
// false when there is not enough. What was claimed counts until the poller has
// pushed all it was sent (endAnswer), so the ring never keeps a poller waiting
// with an answer in its hands.
func (s *source) claimRoom() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ring.Len()+s.asked+s.asks > s.capacity {
		return false
	}
	s.asked += s.asks
	if s.asked < s.capacity {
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

// keepQueued has the service end the windows of the deliveries in the ring a
// whole one from now, if less than half of theirs is left.
//
// It lets them close once the ring has gone unfetched for a window longer than
// it did lately. The consumer has stopped fetching then, because its handlers
// hang or it is shutting down, and the messages are for the others on the queue.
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
	idle := s.unfetched(now, first) > s.waited+s.deadline
	s.mu.Unlock()
	if idle {
		return
	}
	ctx, cancel := s.untilClosed()
	defer cancel()
	for len(due) > 0 {
		n := min(len(due), MaxBatchEntries)
		s.keep(ctx, due[:n], s.b.now())
		due = due[n:]
	}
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

// fetched notes that a Fetch at now has taken deliveries out of the ring, the
// oldest of which was received at first. It is told of one whose window has
// closed as well: a consumer that comes back only once they all have would
// otherwise never be waited for long enough, and would get none at all.
//
// How long the ring had waited counts for two windows, however long it was. A
// consumer that has fetched since and stops again keeps the messages from the
// others for about a window, and not for as long as it once stood still.
func (s *source) fetched(now, first time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d := s.unfetched(now, first); d >= s.waited || now.Sub(s.waitedAt) > 2*min(s.waited, s.deadline) {
		s.waited, s.waitedAt = d, now
	}
	s.took = now
}

// unfetched is how long the ring, whose oldest delivery was received at first,
// has been waiting for a Fetch: since the last one, or since it got something
// when it was empty then. The caller holds mu.
func (s *source) unfetched(now, first time.Time) time.Duration {
	if first.Before(s.took) {
		first = s.took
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

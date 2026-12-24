package amqp10

import (
	"context"
	"errors"
	"sync"

	amqp "github.com/iqhive/go-amqp"

	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
)

// sendSlot is the place of one sending link: a sink's, or one of the two a
// source sends its copies on, the dead-letter route's and the move to the
// back's. It attaches the link when a transfer needs one, lets one transfer at
// a time go out on it, and retires it when it can carry no more.
//
// # A transfer that is cut
//
// go-amqp sends a message larger than a frame in several frames, and stops
// between two of them when the context ends. The peer then holds a part of a
// delivery, and anything else sent on the link is a protocol error: Artemis
// 2.44.0 and Classic 6.2.0 close the connection, and every consumer on it loses
// its deliveries, while RabbitMQ 4.3.5 detaches the link. So a link whose
// transfer was cut ([client.CutError]) is retired.
//
// go-amqp lets one message at a time out on a link too, but it lets the next
// one go before the cut one's caller has heard of the failure. That is why a
// transfer waits here for its turn instead: the link is out of the slot before
// the turn passes on. The wait also ends with the caller's context, which
// go-amqp's does not.
type sendSlot struct {
	b    *Backend
	opts func() *amqp.SenderOptions
	// closing is the owner's: closed before [sendSlot.close] runs, after which
	// no link is attached, and errClosed is what a transfer then ends with.
	closing   <-chan struct{}
	errClosed error
	// queued waits for the answers to the publications the owner has queued on
	// a link ([Sink.awaitQueued]). It is nil for an owner that queues none.
	queued func(ctx context.Context, link *senderLink)

	mu sync.Mutex
	// link is there, or attaching is, or neither: the next link is not begun
	// before the last one has been detached.
	link      *senderLink
	attaching *attach
}

// take returns the slot's link, attached to addr, with the turn to send one
// message on it. [sendSlot.sent] gives the turn back.
//
// Nothing has been written when it fails, so its failures are definite.
func (s *sendSlot) take(ctx context.Context, addr string) (*senderLink, error) {
	for {
		link, err := s.attached(ctx, addr)
		if err != nil {
			return nil, err
		}
		select {
		case link.turn <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.closing:
			return nil, s.errClosed
		}
		// The select picks at random between a turn and a context that ended,
		// and a large message begun under such a context would be cut.
		if err := ctx.Err(); err != nil {
			<-link.turn
			return nil, err
		}
		if s.use(link) {
			return link, nil
		}
		// The link was retired while this call waited for its turn.
		<-link.turn
	}
}

// attached returns the slot's link once there is one of the current
// connection.
func (s *sendSlot) attached(ctx context.Context, addr string) (*senderLink, error) {
	link, at, err := s.current(ctx, addr)
	if at == nil {
		return link, err
	}
	ctx, cancel := s.b.bound(ctx)
	defer cancel()
	for at != nil {
		if err := at.wait(ctx, s.closing, s.errClosed); err != nil {
			return nil, err
		}
		link, at, err = s.current(ctx, addr)
	}
	return link, err
}

// current returns the slot's link, or what is under way to bring one: the
// attach, which it starts when nothing is, or the retirement of the last link.
//
// The look at the generation and the start of the attach happen under one
// lock, for the reason links.go gives ([linkHolder]).
func (s *sendSlot) current(ctx context.Context, addr string) (*senderLink, *attach, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if closed(s.closing) {
		return nil, nil, s.errClosed
	}
	_, gen, err := s.b.connection()
	if err != nil {
		return nil, nil, err
	}
	if s.link != nil && s.link.gen == gen {
		return s.link, nil, nil
	}
	if s.attaching == nil {
		s.link = nil
		s.attaching = s.b.apart(ctx, func(ctx context.Context) error {
			link, err := s.b.attachSender(ctx, addr, s.opts())
			s.mu.Lock()
			s.link, s.attaching = link, nil
			s.mu.Unlock()
			return err
		})
	}
	return nil, s.attaching, nil
}

// retire takes link, which can carry no more, out of the slot and detaches it,
// unless something else has already: a publication can hear of a dead link after
// another has attached the next one.
//
// The transfers that went out whole before a cut are still answered, and a
// detach would make each of them Ambiguous for a neighbour's context. So the
// detach waits until they have been answered, for OperationTimeout at most.
//
// The next link waits for the detach. On a second session a broker could store
// a later message before one that still waits for its answer on the first, and
// a slot with two of them would take two of the sessions a peer allows a
// connection, which are 64 on RabbitMQ by default.
func (s *sendSlot) retire(ctx context.Context, link *senderLink) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.link != link || closed(s.closing) {
		return
	}
	s.link = nil
	idle := make(chan struct{})
	link.idle = idle
	if link.uses == 0 {
		close(idle)
	}
	s.attaching = s.b.apart(context.WithoutCancel(ctx), func(ctx context.Context) error {
		if s.queued != nil {
			// A transfer that has gone out keeps its turn until it is queued.
			select {
			case link.turn <- struct{}{}:
				<-link.turn
			case <-ctx.Done():
			case <-s.closing:
			}
			s.queued(ctx, link)
		}
		select {
		case <-idle:
		case <-ctx.Done():
		case <-s.closing:
		}
		dctx, cancel := s.b.bound(context.WithoutCancel(ctx))
		defer cancel()
		_ = detachSender(dctx, link)
		s.mu.Lock()
		s.attaching = nil
		s.mu.Unlock()
		return nil
	})
}

// use counts one more publication on link, or reports false when link has been
// retired.
func (s *sendSlot) use(link *senderLink) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.link != link {
		return false
	}
	link.uses++
	return true
}

// unuse ends what use counted.
func (s *sendSlot) unuse(link *senderLink) {
	s.mu.Lock()
	defer s.mu.Unlock()
	link.uses--
	if link.uses == 0 && link.idle != nil {
		close(link.idle)
	}
}

// sent gives back the turn of a transfer that ended with err. After a nil err
// the publication is still on the link, and [sendSlot.answered] ends it.
func (s *sendSlot) sent(ctx context.Context, link *senderLink, err error) {
	if err != nil {
		s.unuse(link)
		if _, cut := errors.AsType[*client.CutError](err); cut || isLinkGone(err) {
			s.retire(ctx, link)
		}
	}
	<-link.turn
}

// answered ends a publication whose transfer went out: err is nil once the
// peer has answered it, and why the wait ended when it has not.
//
// A wait that its context ended leaves the link as it was, because the peer has
// the whole of the transfer.
func (s *sendSlot) answered(ctx context.Context, link *senderLink, err error) {
	s.unuse(link)
	if isLinkGone(err) {
		s.retire(ctx, link)
	}
}

// connectionLost forgets the link of a connection that has died, so that the
// next transfer attaches one to the connection that replaces it.
func (s *sendSlot) connectionLost() {
	s.mu.Lock()
	s.link = nil
	s.mu.Unlock()
}

// close detaches the slot's link and waits for what it has under way, once the
// owner has closed closing. ctx bounds the wait for an attach the peer has not
// answered, and the detach.
func (s *sendSlot) close(ctx context.Context) error {
	s.mu.Lock()
	at := s.attaching
	s.mu.Unlock()
	at.end(ctx)
	s.mu.Lock()
	link := s.link
	s.link = nil
	s.mu.Unlock()
	return detachSender(ctx, link)
}

// closed reports whether ch is.
func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

package rabbitmq

import (
	"context"
	"errors"
	"slices"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
)

const (
	// askWait is how long after the broker's first answer a publication may
	// raise another question about a missing exchange. It doubles with each
	// answer, up to askWaitMax.
	askWait    = 100 * time.Millisecond
	askWaitMax = time.Second
	// askAlone is how long a publisher nobody publishes on waits for its next
	// question. A service that sends nothing while [Backend.Health] is Degraded
	// has no other way to hear that the exchange is back.
	askAlone = 30 * time.Second
)

// absence is a publisher whose topic's exchange is missing at the broker. It
// has no channel, refuses each publication as NotFound, and attaches as soon as
// it finds the exchange there again.
//
// It asks for the exchange and never declares it. The broker deletes every
// binding with an exchange, and the queues and consumers of other clients stay
// connected and hear nothing of it. An exchange a publisher declared again
// would have the broker confirm publications that no subscription receives.
//
// raised, over and done are made once, and `sink.mu` guards the rest.
type absence struct {
	// answered is closed by the answer to the question on its way, and nil when
	// there is none.
	answered chan struct{}
	// again is set when this client finds the exchange there, or declares it,
	// while a question is on its way: the broker may have answered before that,
	// so the question is asked again.
	again bool
	// next is when a publication may raise a question, and wait how long the
	// next answer puts that off.
	next time.Time
	wait time.Duration
	// raised has one slot, for a publication's question to
	// [sink.askForExchange].
	raised chan struct{}
	// over is closed when the publisher attaches, or finishes.
	over chan struct{}
	// done is closed when [sink.askForExchange] returns, and nobody answers a
	// question any more.
	done chan struct{}
}

// raise puts a question on its way. `sink.mu` is held, and there is none on its
// way, which leaves the slot empty.
func (a *absence) raise() {
	a.answered = make(chan struct{})
	a.raised <- struct{}{}
}

// missing reports whether err, which closed this publisher's channel or refused
// its attach, is the broker's 404 for its topic's exchange: neither names
// anything else that can be missing. A reply publisher has no topic.
func (s *sink) missing(err error) bool {
	code, _ := ReplyCode(err)
	return code == amqp.NotFound && !s.replyTo
}

// missingLocked records that this publisher is without its exchange, and why it
// still is: err, the broker's 404, or what kept a question from an answer. The
// first call begins the absence, and with now the broker is asked again at once.
// `mu` is held. A publisher that has been given a channel since is left alone.
func (s *sink) missingLocked(err error, now bool) {
	if s.ch != nil || s.isClosed() {
		return
	}
	s.repairCause.Store(s.b.missingReason(err))
	if s.missing(err) {
		s.b.topo.gone(decl{kind: declExchange, name: s.names.Exchange})
	}
	if s.absent.Load() != nil {
		return
	}
	a := &absence{
		next:   s.b.clock.Now().Add(askWait),
		wait:   2 * askWait,
		raised: make(chan struct{}, 1),
		over:   make(chan struct{}),
		done:   make(chan struct{}),
	}
	if now {
		a.answered = make(chan struct{})
		a.wait = askWait
	}
	s.absent.Store(a)
	s.b.absences.Add(1)
	s.stranded.Store(true)
	s.repairing.Store(false)
	// Counted under the lock the closed check above was made under, for
	// [sink.attach]'s reason.
	s.wg.Add(1)
	go s.askForExchange(a, now)
}

// missingReason is err, the broker's 404 for a topic's exchange that was there,
// with what to do about it.
func (b *Backend) missingReason(err error) *repairFailure {
	if b.cfg.Declare {
		return &repairFailure{advice: errExchangeDeleted, cause: err}
	}
	return &repairFailure{advice: errExchangeUnprovisioned, cause: err}
}

// endAbsenceLocked ends the absence, if there is one. `mu` is held.
func (s *sink) endAbsenceLocked() {
	if a := s.absent.Swap(nil); a != nil {
		close(a.over)
	}
}

// notAttached records an attach of an open publisher that the broker refused
// with err. Without its exchange the publisher goes on asking for it. Any other
// refusal finishes it.
func (s *sink) notAttached(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.missing(err) {
		s.missingLocked(err, false)
		return
	}
	s.repairCause.Store(&repairFailure{advice: errRepairFailed, cause: err})
	s.endAbsenceLocked()
}

// disowned reports whether this publisher waits for a topic that its own client
// has deleted, with [Config.Declare] on, and has not declared again since. That
// publisher is nobody's outage, so [Backend.Health] passes over it, and it asks
// for its exchange only when it is published to.
func (s *sink) disowned() bool {
	return s.absent.Load() != nil && s.b.cfg.Declare &&
		!s.b.topo.has(decl{kind: declExchange, name: s.names.Exchange})
}

// awaiting is this client's open publishers that wait for exchange to be there
// again.
func (b *Backend) awaiting(exchange string) []*sink {
	if b.absences.Load() == 0 {
		return nil
	}
	sinks, _ := b.children()
	return slices.DeleteFunc(sinks, func(s *sink) bool { return s.names.Exchange != exchange || s.absent.Load() == nil })
}

// askAgain has this publisher ask for its exchange at once, if it waits for it,
// because this client has found the exchange there or declared it. Whoever did
// what the publisher's error says would otherwise be refused with the same
// error until the next question was due.
func (s *sink) askAgain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.absent.Load()
	if a == nil {
		return
	}
	a.next = time.Time{}
	if a.answered != nil {
		a.again = true
		return
	}
	a.raise()
}

// askForExchange asks the broker for this publisher's exchange until the
// absence is over: first at once, with now, and then each time [sink.toAsk]
// says so.
func (s *sink) askForExchange(a *absence, now bool) {
	defer s.wg.Done()
	defer s.b.absences.Add(-1)
	defer close(a.done)
	for now || s.toAsk(a) {
		now = false
		s.ask(a)
	}
}

// toAsk waits until the next question is raised, or for [askAlone] when nobody
// raises one, and reports false when there is none to ask any more.
func (s *sink) toAsk(a *absence) bool {
	alone := s.b.clock.NewTimer(askAlone)
	defer alone.Stop()
	for {
		select {
		case <-a.raised:
			return true
		case <-alone.C():
			if !s.disowned() {
				return true
			}
			alone.Reset(askAlone)
		case <-a.over:
			return false
		case <-s.closed:
			return false
		case <-s.b.loops.Done():
			return false
		}
	}
}

// ask is one question: an attach that finds the exchange missing, or gives the
// publisher a channel.
//
// None is asked while the broker has blocked the connection. It would wait for
// the alarm to clear, on a goroutine and a channel of its own, and an alarm can
// outlast any number of them.
func (s *sink) ask(a *absence) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a.answered == nil {
		a.answered = make(chan struct{})
	}
	select {
	case <-a.raised:
	default:
	}
	defer func() {
		close(a.answered)
		a.answered = nil
	}()
	for !s.b.blocked.Load() {
		a.again = false
		s.mu.Unlock()
		err := s.attachAside(asking)
		s.mu.Lock()
		if err != nil && a.again {
			continue
		}
		a.next = s.b.clock.Now().Add(a.wait)
		a.wait = min(2*a.wait, askWaitMax)
		if err != nil && !errors.Is(err, mq.ErrClosed) && s.absent.Load() == a {
			s.missingLocked(err, false)
		}
		return
	}
}

// awaitExchange is a publication meeting the absence a. It returns nil once the
// absence is over, and otherwise what to refuse the publication with.
//
// A publication waits for one answer and no longer, under its own context: that
// to the question on its way, or to the one it raises when the last answer is
// old enough. So a publisher costs the broker one channel for each of the
// waits [askWait] begins, however often it is called, and one that nobody had
// used since the exchange came back refuses nothing. A publication that cannot
// wait, or has nothing to wait for, is refused on the last answer.
func (s *sink) awaitExchange(ctx context.Context, a *absence) error {
	s.mu.Lock()
	if a.answered == nil && s.absent.Load() == a && !s.b.blocked.Load() && !s.b.reconnectPending() &&
		!s.b.clock.Now().Before(a.next) {
		a.raise()
	}
	answered := a.answered
	s.mu.Unlock()
	if answered != nil {
		ctx, cancel := s.b.waitDeadline(ctx)
		defer cancel()
		select {
		case <-answered:
		case <-ctx.Done():
		case <-s.b.haltedNow():
		case <-a.done:
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.absent.Load() != a {
		return nil
	}
	return s.detachedErrorLocked()
}

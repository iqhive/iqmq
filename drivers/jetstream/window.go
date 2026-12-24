package jetstream

import (
	"cmp"
	"context"
	"fmt"
	"time"

	js "github.com/nats-io/nats.go/jetstream"

	mq "github.com/iqhive/iqmq"
)

// undecoded is a source's account of the messages it could neither decode nor
// settle, which can come to hold the durable's whole window.
//
// JetStream keeps a naked message pending, with or without a delay, so each
// one holds a MaxAckPending slot for as long as nobody settles it. Once they
// hold every slot the server sends nothing else, and the source used to wait
// for ever with one decode error in health to show for it.
//
// It must not count while another consumer of the durable can decode the
// messages, as when a deployment that changes the metadata mode is under way,
// because Fetch ends with what it finds. So a message counts from its
// [lastingFailures]th failure here, a little over two leases after the first
// ([source.awayFor]), and the account starts again whenever the durable has
// handed another consumer a message in between ([undecoded.follow]). One that
// has not come back for keep is forgotten: another consumer has it, or it is
// gone.
//
// The server can still hand one consumer the same message time after time
// while another waits, because it serves the oldest request. So before the
// account says that the window is held, the source asks for nothing for one
// round ([source.standAside]). A message that comes here after that is one
// nobody else asked for.
//
// Only the consume callback uses it, one message at a time, and [source.sitOut]
// while there is no consume loop.
type undecoded struct {
	// window is the durable's MaxAckPending, and zero when nothing can hold
	// it for good ([source.windowOf]).
	window int
	// keep is twice how long the messages stay away ([source.awayFor]).
	keep time.Duration

	// next is the durable's own number of the delivery after the last one
	// that came here, and zero before the first.
	next uint64

	// seen is each message's last failure, by stream sequence, and order is
	// every failure, oldest first. lasting is how many in seen have failed
	// lastingFailures times or more.
	seen    map[uint64]failure
	order   []failure
	lasting int

	// refusal is why the messages stay: the last one's decode error where
	// there is no dead-letter topic, or else the last error that turned a
	// copy away. refusedAt is when that was.
	refusal   error
	refusedAt time.Time

	// asked is when the server was last asked whether the window is full,
	// and full is what it said ([source.windowFull]).
	asked time.Time
	full  bool

	// aside is when the source began to stand aside, and zero when it does
	// not. The account's time stands still from then on. stood is whether
	// the source has stood aside for a round since the messages first held
	// the window.
	aside time.Time
	stood bool
}

// lastingFailures is how many times a message has to fail here before it can
// count towards a window held for good.
const lastingFailures = 3

// failure is a message that came and could be neither decoded nor settled:
// when it last did, and how many times it has.
type failure struct {
	seq   uint64
	at    time.Time
	times int
}

// windowOf is how many messages can hold a durable's window for good: its
// MaxAckPending, or zero when it has no such limit or has a MaxDeliver, after
// which the server gives a message up and frees its slot.
//
// It is zero as well for a durable whose InactiveThreshold can run out while
// the source stands aside, after a pull that runs out and a round without a
// request, and with a lease to spare. nats-server 2.10 deletes such a
// durable, whatever is pending, and the subscription's position goes with it.
// Later servers count the threshold from the last pending message's return.
func (s *source) windowOf(c js.ConsumerConfig) int {
	idle := cmp.Or(s.expiry, js.DefaultExpires) + 2*(s.awayFor(s.arrivals.longest)+quiet)
	if c.MaxDeliver > 0 || c.InactiveThreshold > 0 && c.InactiveThreshold < idle {
		return 0
	}
	return max(c.MaxAckPending, 0)
}

// follow notes that delivery number seq of the durable came here, and reports
// whether the one before it did not. That one went to another consumer, or was
// lost on its way, so what failed here before it no longer says that the
// window is held, and the account starts again.
func (u *undecoded) follow(seq uint64) (missed bool) {
	missed = u.next != 0 && seq != u.next
	u.next = seq + 1
	if missed {
		u.forget()
	}
	return missed
}

// forget starts the account again.
func (u *undecoded) forget() {
	clear(u.seen)
	u.order, u.lasting = nil, 0
	u.open()
}

// open notes that the window is not held. A round the source stood aside for no
// longer says that nobody else asks for the messages, one it is about to stand
// aside for is not needed, and what the server said last is out of date.
func (u *undecoded) open() { u.aside, u.stood, u.full = time.Time{}, false, false }

// resume ends the time the source stood aside, in which nothing could come
// back: the failures move on by it, as if it had not been.
func (u *undecoded) resume(now time.Time) {
	away := now.Sub(u.aside)
	for seq, f := range u.seen {
		f.at = f.at.Add(away)
		u.seen[seq] = f
	}
	for i := range u.order {
		u.order[i].at = u.order[i].at.Add(away)
	}
	u.aside, u.stood = time.Time{}, true
}

// add counts a failure of message seq, and reports until when the messages
// that keep failing are enough to hold the window. The zero time means that
// they are not.
func (u *undecoded) add(seq uint64, now time.Time) time.Time {
	if u.window == 0 {
		return time.Time{}
	}
	if !u.aside.IsZero() {
		now = u.aside
	}
	u.expire(now)
	f := failure{seq: seq, at: now, times: u.seen[seq].times + 1}
	if f.times == lastingFailures {
		u.lasting++
	}
	u.seen[seq] = f
	u.order = append(u.order, f)
	// The oldest may have been this message's own earlier failure.
	u.expire(now)
	if u.lasting < u.window {
		u.open()
		return time.Time{}
	}
	return u.order[0].at.Add(u.keep)
}

// remove forgets a message that has been settled.
func (u *undecoded) remove(seq uint64) {
	if u.seen[seq].times >= lastingFailures {
		u.lasting--
	}
	delete(u.seen, seq)
}

// expire forgets the messages that have stayed away for keep, and leaves the
// oldest failure that is still a message's last at the front of order.
func (u *undecoded) expire(now time.Time) {
	for len(u.order) > 0 {
		oldest := u.order[0]
		if last, ok := u.seen[oldest.seq]; ok && last.at.Equal(oldest.at) {
			if now.Sub(oldest.at) < u.keep {
				return
			}
			u.remove(oldest.seq)
		}
		u.order = u.order[1:]
	}
}

// stays counts a message that could be neither decoded nor settled and goes on
// holding its slot. Once such messages hold the whole window, the source stands
// aside for a round, and when they still come here after it, every Fetch
// returns errWindowUndecodable and health reports it, until a message comes
// that can be decoded, one of the others is dead-lettered, the durable hands
// another consumer a message, or they stop coming back.
//
// Nothing is dropped or acknowledged. Only an operator can say whether the
// messages may go, and the error names the ways.
func (s *source) stays(seq uint64) {
	now := s.b.now()
	until := s.undecoded.add(seq, now)
	if until.IsZero() || s.holding() || !s.windowFull(now) {
		s.stuck.Store(nil)
		return
	}
	if !s.undecoded.stood {
		s.standAside(now)
		return
	}
	err := fmt.Errorf("%w: %s", errWindowUndecodable, s.undecoded.refusal.Error())
	s.stuck.Store(&sourceFailure{
		err:   s.b.errs.Map(mq.OpFetch, s.topic, s.subscription, err),
		seq:   s.b.failures.Add(1),
		until: until,
	})
	if s.push.Len() == 0 {
		// It wakes a Fetch that is waiting already, and names no delivery
		// ([wakes]). The ring has room for it, and a closed one has woken
		// the Fetch itself.
		_, _ = s.push.TryPush(mq.DriverDelivery{})
	}
}

// wakes reports whether d is what [source.stays] puts in the ring to wake a
// Fetch, and not a delivery.
func wakes(d *mq.DriverDelivery) bool { return d.Ref == nil }

// unstick notes that the window is not held after all, or not any longer.
func (s *source) unstick() {
	u := &s.undecoded
	u.open()
	if u.lasting > 0 {
		// A message that can be used holds a slot until it is settled or its
		// lease is over, and for so long the server's answer would count it.
		u.asked = s.b.now()
	}
	if s.stuck.Load() != nil {
		s.stuck.Store(nil)
	}
}

// stuckErr is the error of a Fetch that would wait for what the server will
// not send, and nil when the wait can end.
func (s *source) stuckErr(ctx context.Context) error {
	w := s.stuck.Load()
	if w == nil || s.push.Len() > 0 || !w.stands(s.b.now()) {
		return nil
	}
	if ctx.Err() != nil || s.isClosing() {
		// The ring answers for these.
		return nil
	}
	return w.err
}

// holding reports whether a delivery of this source has one of the window's
// slots.
func (s *source) holding() bool {
	s.smu.Lock()
	defer s.smu.Unlock()
	return len(s.seqs) > 0
}

// windowFull asks the server whether every slot of the window is taken, once a
// lease at most.
//
// The count alone cannot say so. An operator may have raised the durable's
// MaxAckPending or given it a MaxDeliver since the source opened, and another
// consumer may have settled a message this one failed on. The window's size is
// taken from the answer. Without one the window is not called full, and the
// next lease asks again, unless the server refuses the request
// ([Backend.lookUp]).
//
// A message can go from the stream as well, by its MaxAge or an operator, and
// one that has only just come then has its slot. So after a round only the
// messages the server has sent more than once hold the window.
func (s *source) windowFull(now time.Time) bool {
	u := &s.undecoded
	if now.Sub(u.asked) < s.arrivals.longest {
		return u.full
	}
	ctx, cancel := s.b.bound(s.closing)
	defer cancel()
	var info *js.ConsumerInfo
	err := s.b.lookUp(ctx, "CONSUMER.INFO."+s.b.cfg.Stream+"."+s.durable, func(ctx context.Context) (err error) {
		info, err = s.consumer.Info(ctx)
		return err
	})
	u.asked, u.full = now, false
	if err != nil {
		return false
	}
	u.window = s.windowOf(info.Config)
	held := info.NumAckPending
	if u.stood {
		held = min(held, info.NumRedelivered)
	}
	if u.window == 0 || u.lasting < u.window || held < u.window {
		u.open()
		return false
	}
	u.full = true
	return true
}

// leadsNowhere reports whether a dead-letter copy failed for a reason that
// waits for an operator: the server refused it, or no stream takes it. A copy
// that failed in passing is tried again when the message comes back.
func leadsNowhere(err error) bool {
	if mq.IsAmbiguous(err) {
		return false
	}
	return !mq.IsRetryable(err) || mq.CodeOf(err) == mq.CodeNotFound
}

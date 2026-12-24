package stomp

import (
	"fmt"

	gostomp "github.com/go-stomp/stomp/v3"

	mq "github.com/iqhive/iqmq"
)

// kept is the part of one subscription's flow-control window that is held for
// good.
//
// Both brokers stop sending once a subscription holds a window of deliveries
// it has not acknowledged (overflow.go), and no frame says so. A delivery that
// can be settled frees its part in time. Two kinds cannot: one this source
// could neither decode nor give back ([Source.giveBack]), and one it handed out
// whose settlement Classic will not apply ([settler.refuseUnsettleable]). Each
// keeps its part until the subscription goes, so a window of them ended the
// consumer, with Health ready and nothing to say why.
type kept struct {
	// gen is the subscription they came from. A tally of an earlier one counts
	// for nothing: the broker has those deliveries back.
	gen uint64
	// undecodable and refused are how many there are of each kind, and
	// immovable how many more could not be decoded and are ones Classic will
	// not settle either, so that no dead-letter topic helps with them.
	undecodable, immovable, refused int
	// bytes is what Artemis charges the window for them ([windowCharge]).
	bytes int64
	// failed is why the last one that a dead-letter route should have taken is
	// still here.
	failed error
	// spent is the error for a window with nothing left, once it is so.
	spent error
}

// keep counts h, and what one says of it, as held for as long as its
// subscription lasts.
//
// Once that leaves the window nothing, the broker sends no more, and nothing
// here can free it. So the buffer is closed, which wakes a parked fetch once
// what the buffer holds has been fetched, and the fetch reports spent
// ([Source.windowSpent]), as Health does until the subscription goes.
func (s *Source) keep(h *held, one kept) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if h.kept || s.closed || s.subGen != h.subGen || s.conn != h.conn {
		return
	}
	h.kept = true
	if s.kept.gen != h.subGen {
		s.kept = kept{gen: h.subGen}
	}
	k := &s.kept
	k.undecodable += one.undecodable
	k.immovable += one.immovable
	k.refused += one.refused
	k.bytes += windowCharge(h.msg)
	if one.failed != nil {
		k.failed = one.failed
	}
	most, mostBytes := s.overflowBounds()
	if (most == 0 || k.undecodable+k.immovable+k.refused < most) && (mostBytes == 0 || k.bytes < mostBytes) {
		return
	}
	k.spent = s.b.errs.Map(mq.OpFetch, s.topic, s.sub, k.why())
	_ = s.pending.Close()
}

// why is the error for a window with nothing left: what holds it, how many of
// them there are, and what frees it.
func (k *kept) why() error {
	err := error(errWindowHeld)
	switch {
	case k.failed != nil:
		// The failure's text alone. An ambiguous copy would make the fetch
		// ambiguous too.
		err = fmt.Errorf("%w; %d could not be decoded, and dead-lettering one of them failed: %s",
			err, k.undecodable, k.failed.Error())
	case k.undecodable > 0:
		err = fmt.Errorf("%w; %d could not be decoded: set Config.DeadLetterTopic to have such messages moved there",
			err, k.undecodable)
	}
	if k.immovable > 0 {
		err = fmt.Errorf("%w; %d could not be decoded, and ActiveMQ Classic applies no ACK or NACK of them, as with any "+
			"AMQP 1.0 publication that carries a message-id: this driver can neither settle nor remove them, and "+
			"Config.DeadLetterTopic does not help; close this source and remove them with an AMQP 1.0 consumer of the "+
			"queue, such as drivers/activemq, or in the broker's web console", err, k.immovable)
	}
	if k.refused > 0 {
		err = fmt.Errorf("%w; %d were handed out and are AMQP 1.0 publications that ActiveMQ Classic lets no STOMP "+
			"consumer acknowledge: consume them with drivers/activemq, or publish them with no Message.ID", err, k.refused)
	}
	return err
}

// windowSpent is why the broker sends the live subscription nothing more, or
// nil while it may. The end of that subscription frees the window, whichever
// way it ends.
func (s *Source) windowSpent() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sub2 == nil || s.kept.gen != s.subGen {
		return nil
	}
	return s.kept.spent
}

// windowCharge is what Artemis charges a consumer's window for m: the MESSAGE
// frame's bytes on the wire. [frameSize] is a lower bound on them, which is no
// use here, where one byte short of the window is a consumer that waits for
// good. What it leaves out is the line feed Artemis writes after the NUL and
// the second octet of every escape in a header.
//
// Measured on the pinned image, over frames of several sizes, with escapes and
// repeated headers among them: Artemis sends while the sum is below
// `consumer-window-size` and stops once it is not, to the byte.
func windowCharge(m *gostomp.Message) int64 {
	n := frameSize(m) + 1
	if m.Header == nil {
		return n
	}
	for i := range m.Header.Len() {
		k, v := m.Header.GetAt(i)
		n += int64(escapedLen(k) - len(k) + escapedLen(v) - len(v))
	}
	return n
}

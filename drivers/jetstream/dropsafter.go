package jetstream

import (
	"time"

	js "github.com/nats-io/nats.go/jetstream"
)

// The root module's name for this, internal/settlement.Dropper, is there from
// v1.1.7.
var _ interface{ DropsAfter() int } = (*source)(nil)

// DropsAfter is the durable's MaxDeliver, after which the server delivers a message
// no more, and zero for a durable without one. The server sends an advisory then, and
// the message is in no dead-letter queue. So a run hands the last delivery to its
// handler, whatever has become of the lease, and this source hands it to the run
// ([source.last]).
//
// It is what the server said of the durable as this source opened, whoever made it. A
// limit that is changed later counts for the next consumer that opens.
func (s *source) DropsAfter() int { return s.dropsAt }

// dropsAfter is [source.DropsAfter] for a durable the server reports as info.
func dropsAfter(info *js.ConsumerInfo) int {
	if info == nil {
		return 0
	}
	return max(info.Config.MaxDeliver, 0)
}

// last reports whether h is the last delivery the server makes of its record.
//
// Such a record belongs to nobody else once the lease is over, and nobody gets it
// again. So a last delivery whose lease ran out while it waited here is handed out all
// the same. It was dropped with the others, and no handler ever saw the message. It is
// neither acked nor naked then, as no late delivery is, but it can still be copied to the
// dead-letter subject ([settler.begin]).
//
// If the record does come again, because somebody has raised MaxDeliver meanwhile, the
// newer delivery takes its place as any other does ([source.claim]).
func (s *source) last(h *held) bool { return s.dropsAt > 0 && h.delivered >= uint64(s.dropsAt) }

// freeSpent frees the slots of the deliveries that Fetch has handed out and whose lease
// is over. Nobody can settle those any more, except that a last delivery can still be
// copied to the dead-letter subject, which needs no slot ([settler.begin]).
//
// It is for a last delivery that waits for a slot ([source.claimSlot]), which waits for
// longer than its lease if it has to. The slot of a delivery that its caller never settles
// is freed only when the record comes again, and the redeliveries queue behind the message
// that waits. So that one would wait for ever, and the consumer would get nothing more.
func (s *source) freeSpent(now time.Time) {
	s.smu.Lock()
	defer s.smu.Unlock()
	for seq, token := range s.seqs {
		ref, _ := s.table.Resolve(token)
		if h, ok := ref.(*held); ok && h.out.Load() && pastLease(h, now) {
			h.spent.Store(s.last(h))
			delete(s.seqs, seq)
			_ = s.table.Release(token)
		}
	}
}

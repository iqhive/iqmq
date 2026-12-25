package amqp10

import (
	"context"
	"sync"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
	"github.com/iqhive/iqmq/internal/errcode"
)

// Link credit: the source's prefetch, accounted by the driver.
//
// # Automatic and manual credit, and which this driver uses
//
// go-amqp offers two modes. With AUTOMATIC credit
// ([github.com/iqhive/go-amqp.ReceiverOptions.Credit] set to a positive number)
// the library issues that much on attach and re-issues as messages are SETTLED,
// counting settlement itself; the driver never writes a flow frame. With MANUAL
// credit (Credit set to -1) the library issues nothing and
// [github.com/iqhive/go-amqp.Receiver.IssueCredit] and DrainCredit are the
// driver's.
//
// This driver uses MANUAL credit, and the reason is the sticky unknown
// rather than a preference for control.
//
// A delivery whose settlement outcome was ambiguous never becomes settled.
// Nothing later turns it into a success — that is the rule, and
// [github.com/iqhive/iqmq/driverkit.TokenTable.Complete] enforces it by keeping
// the slot for ever. Under automatic credit the library's counter and the
// driver's would then disagree permanently and in opposite directions: the
// library re-issues credit when IT considers a delivery settled, which for an
// unknown outcome is never, so the window silently shrinks by one for every
// ambiguous settlement and NOTHING can report it. The prefetch would drift
// downwards over a long-lived consumer's life, the symptom would be a consumer
// that gets slower, and the cause would be invisible from both sides.
//
// With manual credit the driver owns the one number the prefetch means, so the
// drift is a value this file holds and a counter a deployment can read
// ([Source.CreditStats]). It also makes the bound the specification asks for real: a source
// never holds more unsettled deliveries than its prefetch, because the credit it
// issues is exactly the room it has.
//
// # The invariant
//
//	issued + held <= max
//
// where `max` is the prefetch, `issued` is credit the peer holds and has not
// spent, and `held` is deliveries this source has taken and not released. A
// delivery arriving moves one from issued to held; a terminal settlement, a
// release or a close moves one out of held and frees room; and a top-up issues
// whatever the invariant allows.
//
// A delivery that waits beside the window ([Source.aside]) has moved out of held.
// When it goes back it brings one credit ([creditWindow.renew]), or shares one with
// others whose moves failed ([creditWindow.owe]), which can take the sum past max.
// While it is, each delivery that a caller gives back still brings one
// ([creditWindow.gaveBack]), which leaves the sum as it was. The
// peer's credit and everything the source has not settled are together never more
// than max and the most deliveries that have waited at one time.
//
// # Why a Fetch with a full window does not deadlock
//
// A Fetch that finds the window full cannot produce a delivery: the peer has no
// credit and will send nothing. Blocking on the receiver would then be a
// deadlock, so [creditWindow.waitForRoom] blocks on a SETTLEMENT instead — the
// caller's own settlements are what free room, and one of them wakes the parked
// fetch. That is the fourth critical scenario, and it is the reason this is a
// condition and not a channel of deliveries.
//
// The one state that cannot be waited out is a window every one of whose slots
// holds a delivery whose outcome is UNKNOWN. Nothing will ever free those, so a
// Fetch that waited would wait for ever; it reports CodeResourceExhausted naming
// the condition instead, which is a diagnosis rather than a hang. It is not a
// spin: the state is terminal for that source, and a source in it is one whose
// deployment has a settlement problem to look at.

// creditWindow is one source's credit accounting.
type creditWindow struct {
	mu      sync.Mutex
	max     int
	issued  int
	held    int
	unknown int
	// owed is the least that the next top-up issues: one for each delivery that a
	// caller has given back since the last ([creditWindow.gaveBack]), and at least
	// one when a move has failed ([creditWindow.owe]).
	owed int
	// epoch counts resets. A delivery records the epoch it was taken in and
	// its settlement is accounted only against that epoch: a settlement in
	// flight when the link died finishes after the reset, and counting it
	// then would free or stick a slot of the NEW link's window -- a held
	// count below what the source really holds, which issues credit beyond
	// the prefetch, or an unknown outcome the new link never had.
	//
	// A fetch carries the epoch its link was handed out in for the same
	// reason, and a top-up or a take for an older epoch counts nothing: the
	// link it names has gone, and so has everything it was owed or held.
	epoch uint64
	// sessionWaits is how many deliveries taken in this epoch wait for a
	// session ([Source.awaitSession]), for [Backend.Health].
	sessionWaits int
	// room is signalled, non-blockingly, whenever a slot frees. It is
	// buffered so that a settlement never waits for a fetch to be listening.
	room   chan struct{}
	closed bool
}

// newCreditWindow returns the window for a source with the given prefetch.
func newCreditWindow(prefetch int) (*creditWindow, error) {
	if prefetch <= 0 {
		return nil, errUnresolvedPrefetch
	}
	return &creditWindow{max: prefetch, room: make(chan struct{}, 1)}, nil
}

// Max is the prefetch this window bounds.
func (w *creditWindow) Max() int { return w.max }

// current is the window's epoch, which [Source.receiver] reads with the link
// it hands out.
func (w *creditWindow) current() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.epoch
}

// topUp issues whatever credit the invariant allows, and no less than what is owed, on
// the receiver given. It reports whether epoch, the one [Source.receiver] handed rcv
// out in, is still the window's.
//
// When it is not, the top-up books and issues nothing. A settlement that hears
// of a detach does not wait for a fetch, so it can drop the link and reset the
// window between a fetch finding the link and topping it up, and go-amqp's
// IssueCredit reports nil on a detached link and sends nothing. Credit booked
// then is credit the dead link never spends, counted against the next link's
// window, and that link is issued none of the prefetch: a stall nothing ends.
// The fetch goes back for the current link instead.
//
// The credit is computed under the lock and issued OUTSIDE it, which is not a
// micro-optimisation: IssueCredit reaches into the library's link mux, and a
// library that called back into this window — which a future release could, for
// a credit callback — would deadlock on a mutex its own caller holds. That is
// the shape [github.com/iqhive/iqmq/driverkit.BaseBackend.Close] exists for, one
// level down.
func (w *creditWindow) topUp(rcv client.Receiver, epoch uint64) (bool, error) {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return false, mq.ErrClosed
	}
	if epoch != w.epoch {
		w.mu.Unlock()
		return false, nil
	}
	want := max(w.max-w.issued-w.held, w.owed)
	w.owed = 0
	if want <= 0 {
		w.mu.Unlock()
		return true, nil
	}
	w.issued += want
	w.mu.Unlock()
	if err := rcv.IssueCredit(uint32(want)); err != nil {
		// The flow frame did not go out, so the peer does not hold the
		// credit: giving it back is what keeps the invariant true, and a
		// window that counted credit the peer never got would shrink by that
		// much for ever. A reset while the call was out gave it back with
		// everything else, and giving it back again would take the next
		// link's count below zero and issue that much beyond the prefetch.
		w.mu.Lock()
		current := epoch == w.epoch
		if current {
			w.issued -= want
		}
		w.mu.Unlock()
		return current, err
	}
	return true, nil
}

// took records that a delivery arrived on a link handed out in epoch: one
// credit becomes one held delivery, which its release or its settlement hands
// back to [creditWindow.freed] or [creditWindow.stuck] with the same epoch.
//
// It reports false when the window is already full, which means the peer sent
// more than its credit — a protocol violation this driver does not trust away:
// the delivery is released rather than handed out, because handing out a
// delivery the token table has no slot for is how a settlement comes to name
// somebody else's.
//
// It reports false too when the window has been reset since epoch. go-amqp
// hands over what a link had buffered even after the link detached, and the
// reset that came with the drop sent those deliveries back to the node.
// Counting one would hold a slot of the next link's window that only its
// settlement could free, and that settlement can only fail: under `second` as
// an unknown outcome, which holds the slot for good.
func (w *creditWindow) took(epoch uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if epoch != w.epoch || w.held >= w.max {
		return false
	}
	if w.issued > 0 {
		w.issued--
	}
	w.held++
	return true
}

// freed records that a delivery left this source's hands: a terminal
// settlement, an explicit release, or a close. A delivery taken before the
// last reset was already forgotten by it, so it frees nothing.
func (w *creditWindow) freed(epoch uint64) { w.free(epoch, 0) }

// gaveBack is freed for a delivery that a caller has given back. The next top-up
// issues a credit for it even while a wait ([creditWindow.renew]) has the window
// past the prefetch, because RabbitMQ 4.3 may wait for one ([Source.gaveBack]). The
// sum is then what it was before.
func (w *creditWindow) gaveBack(epoch uint64) { w.free(epoch, 1) }

// free is both, with the credit that the next top-up owes for the delivery.
func (w *creditWindow) free(epoch uint64, owes int) {
	w.mu.Lock()
	if w.held > 0 && epoch == w.epoch {
		w.held--
		w.owed += owes
	}
	w.mu.Unlock()
	w.signal()
}

// owe has the next top-up issue a credit even when the window has no room, for an
// undecodable delivery whose move failed ([Source.settleMoved]). One does for any
// number of them, because RabbitMQ 4.3 goes on with the credit it has once it gets
// more. A credit for each would come while a caller works on a message, and bring
// others that wait behind that work.
func (w *creditWindow) owe(epoch uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if epoch == w.epoch {
		w.owed = max(w.owed, 1)
	}
}

// stuck records a delivery whose settlement outcome is unknown.
//
// It does NOT free the slot, and that is the stickiness reaching the credit
// accounting: nobody knows whether the broker took the settlement, so nobody
// may reuse the room. The count is kept separately so that the condition has a
// name and a number rather than being an unexplained loss of throughput. A
// delivery taken before the last reset went back to the node with its link, so
// its outcome is not unknown to this window.
func (w *creditWindow) stuck(epoch uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if epoch == w.epoch {
		w.unknown++
	}
}

// renew issues one credit more, for an undecodable delivery that waited beside the
// window and has gone back to its queue ([Source.waited]). It takes the window past
// the prefetch by no more than the deliveries that waited at one time, and until that
// credit has been spent a top-up issues only what it owes.
func (w *creditWindow) renew(rcv client.Receiver, epoch uint64) {
	w.mu.Lock()
	ok := !w.closed && epoch == w.epoch
	if ok {
		w.issued++
	}
	w.mu.Unlock()
	if !ok || rcv.IssueCredit(1) == nil {
		return
	}
	w.mu.Lock()
	if epoch == w.epoch {
		w.issued--
	}
	w.mu.Unlock()
}

// awaitsSession records that n more deliveries wait for a session, or -n fewer.
// One taken before the last reset waits for nothing any more: the node has it
// back.
func (w *creditWindow) awaitsSession(epoch uint64, n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if epoch == w.epoch {
		w.sessionWaits += n
	}
}

// sessionAwaited reports whether a delivery waits for a session.
func (w *creditWindow) sessionAwaited() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.sessionWaits > 0
}

// signal wakes a parked fetch, without ever blocking a settlement.
func (w *creditWindow) signal() {
	select {
	case w.room <- struct{}{}:
	default:
	}
}

// full reports whether the window has no room for another delivery.
func (w *creditWindow) full() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.held >= w.max
}

// admits reports whether [creditWindow.took] would count a delivery from a
// link handed out in epoch: the window has room and has not been reset since.
func (w *creditWindow) admits(epoch uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return epoch == w.epoch && w.held < w.max
}

// exhausted reports whether every slot in the window holds a delivery whose
// outcome is unknown, which is the one state waiting cannot resolve.
func (w *creditWindow) exhausted() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.unknown >= w.max
}

// stats is the window's own numbers, for a diagnosis and for a test.
func (w *creditWindow) stats() CreditStats {
	w.mu.Lock()
	defer w.mu.Unlock()
	return CreditStats{Prefetch: w.max, Issued: w.issued, Held: w.held, Unknown: w.unknown}
}

// waitForRoom blocks until a settlement frees a slot, the context is done or
// the source closes.
func (w *creditWindow) waitForRoom(ctx context.Context, closing <-chan struct{}) error {
	for {
		if !w.full() {
			return nil
		}
		if w.exhausted() {
			return errWindowUnknown
		}
		select {
		case <-w.room:
		case <-closing:
			return mq.ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// reset forgets everything the window was holding, for a connection whose
// deliveries have all gone back to the node.
//
// It is called when the connection dies, and it has to reset every number and
// not merely `held`: the credit the peer was holding died with the link too, so
// a window that kept `issued` would issue less than the prefetch on the new link
// and would go on doing so for the client's whole life. The unknown count goes
// with it, which is the one place the stickiness ends — a delivery whose
// settlement was ambiguous on a link that no longer exists has been returned to
// the node by the detach, so its outcome is no longer unknown: it is a
// redelivery.
func (w *creditWindow) reset() {
	w.mu.Lock()
	w.issued, w.held, w.unknown, w.owed, w.sessionWaits = 0, 0, 0, 0, 0
	w.epoch++
	w.mu.Unlock()
	w.signal()
}

// close stops the window and wakes anything parked on it.
func (w *creditWindow) close() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	w.signal()
}

// CreditStats is a source's credit accounting, as [Source.CreditStats] reports
// it.
//
// It is exported because the property it describes is invisible from the
// portable API and matters: a consumer whose Unknown count is rising is one
// whose settlements are timing out, and the throughput it loses to that is
// otherwise unexplained.
type CreditStats struct {
	// Prefetch is the window's size: the most unsettled deliveries this
	// source may hold.
	Prefetch int
	// Issued is link credit the peer holds and has not spent.
	Issued int
	// Held is deliveries this source has taken and not released.
	Held int
	// Unknown is how many of Held have a settlement outcome nobody knows.
	// They never free their slot, so a rising number is a shrinking
	// effective prefetch.
	Unknown int
}

// The credit window's refusals.
var (
	errUnresolvedPrefetch = errcode.New(errcode.InvalidConfig,
		"iqmq/amqp10: SourceConfig.Prefetch is not positive; the core resolves it before opening a source")
	errWindowUnknown = errcode.New(errcode.ResourceExhausted,
		"iqmq/amqp10: every delivery this source holds has a settlement outcome nobody knows, so no link credit can ever be returned; an ambiguous settlement is sticky and this source has to be reopened")
)

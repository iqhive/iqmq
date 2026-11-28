package stomp

import (
	"errors"
	"io"
	"testing"

	gostomp "github.com/go-stomp/stomp/v3"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// TestClassicSettleable holds [classicSettleable] to Classic's parse:
// MessageId(String) reads the part after the last `:` with Long.parseLong, and
// ProducerId(String) the producer and session numbers before it, each only
// when there is a `:` before it. Non-ASCII digits, which Java reads, are
// refused here. A parse is necessary and not sufficient: an AMQP 1.0
// producer's id that parses still names no message Classic stored
// (TestASettlementClassicWouldNotApplyIsRefused).
func TestClassicSettleable(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		id   string
		want bool
	}{
		{"ID:host-1-2-3:1:1:1:7", true},
		{"ID:x:1:2:3", true},
		{"x:1:2:3", true},
		{"ID:a:b:c:1:2:3", true},
		{"1:2", true},
		{"x:5", true},
		{"x:+5", true},
		{"x:-5", true},
		{"x:9223372036854775807", true},
		{"x:9223372036854775808", false},
		{"7", false},
		{"", false},
		{"x:", false},
		{"x:5 ", false},
		{"x:1_0", false},
		{"ID:x:5", false},
		{"ID:order-17", false},
		{"ID:a:1:x:5", false},
		{"x:\u0661\u0662", false},
	} {
		if got := classicSettleable(tc.id); got != tc.want {
			t.Errorf("classicSettleable(%q) = %v, want %v", tc.id, got, tc.want)
		}
	}
}

// TestASettlementGoesOutOnTheDeliverysOwnConnection is [settler.conn]. It used
// to ask the source for its connection, which re-dialled when the delivery's
// had died after [settler.begin], and the ACK then went out on a socket that
// had no such subscription.
func TestASettlementGoesOutOnTheDeliverysOwnConnection(t *testing.T) {
	t.Parallel()
	dead, live := &gostomp.Conn{}, &gostomp.Conn{}
	s := &settler{src: &Source{b: &Backend{BaseBackend: &driverkit.BaseBackend{}}}}

	if _, err := s.conn(&held{conn: dead}); !errors.Is(err, mq.ErrLeaseLost) {
		t.Errorf("a delivery whose connection the source no longer holds got %v, want ErrLeaseLost", err)
	}
	s.src.conn = live
	if _, err := s.conn(&held{conn: dead}); !errors.Is(err, mq.ErrLeaseLost) {
		t.Errorf("a delivery from a connection the source has replaced got %v, want ErrLeaseLost", err)
	}
	got, err := s.conn(&held{conn: live})
	if err != nil || got != live {
		t.Errorf("a delivery on the live connection got %p, %v, want its own connection", got, err)
	}
	// A reset keeps the connection and replaces the subscription, so the
	// connection alone says nothing about whose `ack` identifier this is.
	if _, err := s.conn(&held{conn: live, subGen: s.src.subGen + 1}); !errors.Is(err, mq.ErrLeaseLost) {
		t.Errorf("a delivery from a subscription a reset replaced on the same connection got %v, want ErrLeaseLost", err)
	}
	s.src.closed = true
	if _, err := s.conn(&held{conn: live}); !errors.Is(err, mq.ErrLeaseLost) {
		t.Errorf("a delivery of a closed source got %v, want ErrLeaseLost", err)
	}
}

// TestAFailedDeadLetterCopyLeavesTheDeliverySettleable is
// [settler.deadLetterFailed]. Mapped under OpNack, a dead backend connection
// read as LeaseLost, which made the core forget a delivery still unacknowledged
// on the source's own connection, and a receipt timeout as SettlementUnknown,
// which parked its slot for ever. Neither copy settled the original, so both
// must be definite, retryable refusals that leave the slot active.
func TestAFailedDeadLetterCopyLeavesTheDeliverySettleable(t *testing.T) {
	t.Parallel()
	for _, code := range []mq.ErrorCode{mq.CodeLeaseLost, mq.CodeSettlementUnknown} {
		table, err := driverkit.NewTokenTable(1)
		if err != nil {
			t.Fatalf("NewTokenTable: %v", err)
		}
		s := &settler{src: &Source{table: table}}
		token, ok := table.Claim(&held{})
		if !ok {
			t.Fatal("Claim found no free slot in an empty table")
		}
		if _, err := table.Settle(token); err != nil {
			t.Fatalf("Settle: %v", err)
		}
		err = s.deadLetterFailed(&mq.DriverDelivery{Token: token},
			&mq.OpError{Operation: mq.OpNack, Code: code, Ambiguous: true})
		var oe *mq.OpError
		if !errors.As(err, &oe) {
			t.Fatalf("%v: deadLetterFailed returned %v, want an *mq.OpError", code, err)
		}
		if oe.Code != mq.CodeUnavailable || !oe.Retryable || oe.Ambiguous {
			t.Errorf("%v became code %v retryable=%v ambiguous=%v, want Unavailable, retryable, not ambiguous",
				code, oe.Code, oe.Retryable, oe.Ambiguous)
		}
		if st, err := table.State(token); err != nil || st != driverkit.StateActive {
			t.Errorf("%v left the slot %v (%v), want it active so the delivery can be settled again", code, st, err)
		}
	}
}

// TestAnAmbiguousSettlementKeepsItsSlotWhateverItsCode is [settler.finish]'s
// first arm.
//
// MapNet keeps the code of the rule that matched and ORs in the transport's
// ambiguity, so a settlement whose frame may have left when its connection went
// -- an EOF with `sentAlready` -- is coded LeaseLost by `lost(gone)` and flagged
// ambiguous. finish switched on the code alone, took the lost-lease arm and
// RELEASED the slot: a delivery whose ACK the broker may have applied became
// one the next delivery could take the slot of. The token table reads the flag
// (`mq.IsAmbiguous`), and the driver has to read what the table reads.
func TestAnAmbiguousSettlementKeepsItsSlotWhateverItsCode(t *testing.T) {
	t.Parallel()
	table, err := driverkit.NewTokenTable(1)
	if err != nil {
		t.Fatalf("NewTokenTable: %v", err)
	}
	s := &settler{src: &Source{b: &Backend{errs: newErrorMapper()}, table: table}}
	token, ok := table.Claim(&held{})
	if !ok {
		t.Fatal("Claim found no free slot in an empty table")
	}
	if _, err := table.Settle(token); err != nil {
		t.Fatalf("Settle: %v", err)
	}

	// A connection the source does not hold, so finish's own repair is a
	// no-op and the only thing under test is the arm it takes.
	got := s.finish(&mq.DriverDelivery{Token: token}, &gostomp.Conn{}, io.ErrUnexpectedEOF, mq.OpAck)
	if !mq.IsAmbiguous(got) {
		t.Fatalf("finish mapped an EOF after the frame was handed over to %v, which is not ambiguous; the fixture "+
			"no longer reaches the case under test", got)
	}
	if st, err := table.State(token); err != nil || st == driverkit.StateFree {
		t.Errorf("an ambiguous settlement left the slot %v (%v): it was released, so a delivery whose ACK the "+
			"broker may have applied can be replaced in its slot and the outcome is lost", st, err)
	}
	if n := s.src.stale.Load(); n != 0 {
		t.Errorf("an ambiguous settlement was counted as %d stale refusal(s); it was not refused, its outcome is "+
			"unknown", n)
	}
}

package amqp10

import "testing"

// TestALostLinkOwesTheNextOneNothing loses a link while more deliveries than the
// prefetch have been given back since the last top-up. That takes a Nack and a fetch
// that run into each other, so the test drives the window by itself.
func TestALostLinkOwesTheNextOneNothing(t *testing.T) {
	w, err := newCreditWindow(1)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if !w.took(w.current()) {
			t.Fatal("the window has no room for a delivery")
		}
		w.gaveBack(w.current())
	}
	w.reset()
	var issued uint32
	rcv := issueOverride{issue: func(n uint32) error { issued += n; return nil }}
	if _, err := w.topUp(rcv, w.current()); err != nil || issued != 1 {
		t.Errorf("the next link is issued %d credit, and the top-up returned %v; want the prefetch of 1", issued, err)
	}
	w.owe(w.current() - 1) // a move that fails once its link has gone
	if _, err := w.topUp(rcv, w.current()); err != nil || issued != 1 {
		t.Errorf("a failed move of the last link brings this one to %d credit, and the top-up returned %v; want 1", issued, err)
	}
}

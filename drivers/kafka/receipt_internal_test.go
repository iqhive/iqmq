package kafka

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	mq "github.com/iqhive/iqmq"
)

// TestCloseWaitsForAReceiptBeingWritten: once a sink's Close has returned, the
// core gives the messages of its unanswered publications back to their callers.
// So Close waits for an answer that is being written into a receipt, and none is
// written afterwards. The race detector is what sees a write Close did not wait
// for.
func TestCloseWaitsForAReceiptBeingWritten(t *testing.T) {
	const late, next = 1, 2
	for range 200 {
		life, end := context.WithCancel(context.Background())
		s := &sink{b: &Backend{errs: newErrorMapper()}, receipts: true, closed: make(chan struct{}), life: life, end: end}
		m := &mq.Message{Receipt: &mq.PublishReceipt{}}
		answering, answered := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(answered)
			close(answering)
			for range 100 {
				s.fillOpen(m, &kgo.Record{Offset: late})
			}
		}()
		<-answering
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		m.Receipt.Offset = next // the caller's own again
		<-answered
		if m.Receipt.Offset != next {
			t.Fatalf("the receipt's offset is %d after Close returned, want %d: an answer was written into a message the caller had back", m.Receipt.Offset, next)
		}
	}
}

package kafkago

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	kgo "github.com/segmentio/kafka-go"
)

// lateContext is a context whose deadline can have passed before it ends.
type lateContext struct {
	context.Context
	deadline time.Time
}

func (c lateContext) Deadline() (time.Time, bool) { return c.deadline, true }

// TestARequestCutAtTheBoundKeepsTheLastAnswer: the transport gives its
// connection the deadline of the request's context, and the connection's timer
// can be the first to fire. The request failed then with its context not ended
// yet, and its i/o timeout took the place of what the coordinator had said until
// then.
func TestARequestCutAtTheBoundKeepsTheLastAnswer(t *testing.T) {
	t.Parallel()
	ctx := lateContext{t.Context(), time.Now().Add(50 * time.Millisecond)}
	answers := []error{kgo.GroupLoadInProgress, os.ErrDeadlineExceeded}
	_, err := retryCoordinator(ctx, func() (struct{}, error) {
		err := answers[0]
		answers = answers[1:]
		return struct{}{}, err
	})
	if !errors.Is(err, kgo.GroupLoadInProgress) {
		t.Errorf("a coordinator that was loading until the bound ended is reported as %v, want its own answer", err)
	}
}

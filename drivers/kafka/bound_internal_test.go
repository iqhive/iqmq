package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// TestARequestCutAtTheBoundKeepsTheLastAnswer: a coordinator that is loading is
// asked again until the driver's bound ends, which can be while a request is on
// its way. That request's own failure says only that the time was up, and it
// took the place of what the coordinator had said until then.
func TestARequestCutAtTheBoundKeepsTheLastAnswer(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	asked := 0
	_, err := (&Backend{}).retryCoordinator(ctx, func() (kadm.OffsetResponses, error) {
		if asked++; asked == 1 {
			return nil, kerr.CoordinatorLoadInProgress
		}
		cancel()
		return nil, ctx.Err()
	})
	if !errors.Is(err, kerr.CoordinatorLoadInProgress) {
		t.Errorf("a coordinator that was loading until the bound ended is reported as %v, want its own answer", err)
	}
}

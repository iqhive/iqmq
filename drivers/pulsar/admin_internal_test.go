package pulsar

import (
	"context"
	"errors"
	"testing"
)

// TestEachPartitionReportsAContextThatHasEnded is a call whose context ends
// after its question and before its first request. It has done nothing, and nil
// would say that it was done.
func TestEachPartitionReportsAContextThatHasEnded(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := eachPartition(ctx, []string{PartitionSuffix + "0"}, func(ctx context.Context, _ string) error { return ctx.Err() })
	if !errors.Is(err, context.Canceled) {
		t.Errorf("eachPartition with a context that has ended = %v, want %v", err, context.Canceled)
	}
}

package sqs

import (
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	mq "github.com/iqhive/iqmq"
)

// TestTwoFailuresAreMappedAtOnce is two consumers whose queues are gone, each
// mapping its own failure. The rule table is one for the whole backend, and it
// held the destinations errors.As stored a match in, so the two raced: run this
// with -race.
func TestTwoFailuresAreMappedAtOnce(t *testing.T) {
	t.Parallel()
	errs := newErrorMapper()
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			err := errs.Map(mq.OpFetch, "orders", "s", &types.QueueDoesNotExist{})
			if got := mq.CodeOf(err); got != mq.CodeNotFound {
				t.Errorf("a deleted queue maps to %v, want NotFound", got)
			}
		})
	}
	wg.Wait()
}

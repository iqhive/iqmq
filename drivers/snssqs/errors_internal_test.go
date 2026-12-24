package snssqs

import (
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/sns/types"

	mq "github.com/iqhive/iqmq"
)

// TestTwoFailuresAreMappedAtOnce is two publications to topics that are gone,
// each mapping its own failure. The rule table is one for the whole backend,
// and it held the destinations errors.As stored a match in, so the two raced:
// run this with -race.
func TestTwoFailuresAreMappedAtOnce(t *testing.T) {
	t.Parallel()
	errs := newErrorMapper()
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			err := errs.Map(mq.OpPublish, "orders", "", &types.NotFoundException{})
			if got := mq.CodeOf(err); got != mq.CodeNotFound {
				t.Errorf("a deleted topic maps to %v, want NotFound", got)
			}
		})
	}
	wg.Wait()
}

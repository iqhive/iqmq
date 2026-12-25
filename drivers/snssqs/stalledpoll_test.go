package snssqs_test

import (
	"context"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	sns "github.com/iqhive/iqmq/drivers/snssqs"
	"github.com/iqhive/iqmq/drivers/snssqs/internal/snsfake"
	"github.com/iqhive/iqmq/drivers/sqs/sqsfake"
)

// stalledQueues is the queue service with its first stall ReceiveMessage
// calls taken and never answered: each is held until its context ends, as
// an endpoint behind a stalled proxy holds one.
type stalledQueues struct {
	*sqsfake.Server
	stall atomic.Int32
}

func (q *stalledQueues) ReceiveMessage(ctx context.Context, in *awssqs.ReceiveMessageInput, opts ...func(*awssqs.Options)) (*awssqs.ReceiveMessageOutput, error) {
	if q.stall.Add(-1) >= 0 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return q.Server.ReceiveMessage(ctx, in, opts...)
}

// TestAPollTheServiceNeverAnswersIsGivenUp: this driver consumes through
// drivers/sqs's poller, so a ReceiveMessage the endpoint never answers held
// the subscription's consumer for ever behind a Ready health. The poller now
// gives the request the long poll and Config.APITimeout, reports Degraded,
// and asks again, and the message waiting on the queue is delivered.
func TestAPollTheServiceNeverAnswersIsGivenUp(t *testing.T) {
	if have, before := sqsDriverBefore(t, "v1.1.5"); before {
		t.Skipf("drivers/sqs %s waits for a ReceiveMessage without a bound; the bound is in the tree and ships "+
			"with v1.1.5", have)
	}
	queues := &stalledQueues{Server: sqsfake.New(sqsfake.Options{StaleHandleDeletes: true})}
	queues.stall.Store(1)
	server := snsfake.New(snsfake.Options{Queues: queues.Server, Region: "fake-region-1", AccountID: "000000000000"})
	cfg := sns.Config{
		Region:          "fake-region-1",
		AccountID:       "000000000000",
		AccessKeyID:     "AKIAFAKE",
		SecretAccessKey: "not-a-real-secret",
		AutoCreate:      true,
		WaitTime:        time.Second,
		APITimeout:      500 * time.Millisecond,
		AckDeadline:     30 * time.Second,
		Clock:           clock{s: queues.Server},
	}
	back, err := sns.BackendWithAPI(t.Context(), server, queues, queues, server, driverkit.ClientBorrowed, cfg)
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	h := &harness{t: t, queues: queues.Server, sns: server, back: back, cfg: cfg}
	h.client = mq.NewClient(back, mq.WithClock(cfg.Clock))
	t.Cleanup(func() {
		if err := h.client.Close(); err != nil {
			t.Errorf("closing the client: %v", err)
		}
	})
	tp := topic(t, "stalled-poll")
	h.provision(tp, "s")
	h.publish(tp, &mq.Message{Body: []byte("after the stall")})
	cons := h.consumer(tp, "s", 1)

	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var buf [1]mq.Delivery
	n, err := cons.Receive(ctx, buf[:])
	if n != 1 {
		hs := h.client.Health()
		t.Fatalf("after a ReceiveMessage the endpoint never answered, the consumer received nothing in 8 s (%v); "+
			"Health is %v (%v)", err, hs.State, hs.Err)
	}
	if string(buf[0].Body) != "after the stall" {
		t.Errorf("delivered %q", buf[0].Body)
	}
	_ = buf[0].Ack()
}

// sqsDriverBefore reports the version of drivers/sqs this test binary linked,
// and whether it is a release older than want.
//
// CI also builds this module with GOWORK=off against the drivers/sqs release
// its go.mod requires, so a test of behaviour the inner driver gained after
// that release skips there until the release train moves the requirement on.
// A workspace build links the module in the tree, which the build information
// reports as (devel), and that is older than nothing.
func sqsDriverBefore(t *testing.T, want string) (string, bool) {
	t.Helper()
	return moduleBefore(t, "github.com/iqhive/iqmq/drivers/sqs", want)
}

// moduleBefore is sqsDriverBefore for any module this one requires.
func moduleBefore(t *testing.T, path, want string) (string, bool) {
	t.Helper()
	info, ok := debug.ReadBuildInfo()
	if !ok {
		t.Fatal("this test binary carries no build information")
	}
	for _, dep := range info.Deps {
		if dep.Path != path {
			continue
		}
		if dep.Replace != nil {
			dep = dep.Replace
		}
		have, okHave := releaseNumbers(dep.Version)
		limit, okLimit := releaseNumbers(want)
		return dep.Version, okHave && okLimit && slices.Compare(have, limit) < 0
	}
	t.Fatalf("this test binary's build information does not list %s", path)
	return "", false
}

// releaseNumbers is the major, minor and patch numbers of a module version
// such as v1.1.4 or v1.1.5-0.20261128010203-0123456789ab, and false for
// anything else, (devel) and the empty version of a directory among them.
func releaseNumbers(version string) ([]int, bool) {
	digits, ok := strings.CutPrefix(version, "v")
	if !ok {
		return nil, false
	}
	if i := strings.IndexAny(digits, "-+"); i >= 0 {
		digits = digits[:i]
	}
	parts := strings.Split(digits, ".")
	if len(parts) != 3 {
		return nil, false
	}
	out := make([]int, 3)
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil {
			return nil, false
		}
		out[i] = n
	}
	return out, true
}

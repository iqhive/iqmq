package pulsar_test

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	pd "github.com/iqhive/iqmq/drivers/pulsar"
	"github.com/iqhive/iqmq/drivers/pulsar/pulsarfake"
)

// TestTheCoreDeadLetterRouteTakesAnUnknownReservedHeader: Decode hands the
// consumer a property under the reserved prefix that this driver does not
// know, one a newer iqmq or a raw client wrote, and Representable refuses the
// same key from a publisher. The core's dead-letter copy kept it, so every
// copy was refused before any I/O, and the message was redelivered to its
// handler for ever. The core publishes such a copy once more without the
// header.
func TestTheCoreDeadLetterRouteTakesAnUnknownReservedHeader(t *testing.T) {
	if v, old := routeKeepsReservedHeaders(t); old {
		t.Skipf("built with root module %s: a dead-letter copy goes without the reserved headers its driver refuses from v1.1.7", v)
	}
	const topic, dlqTopic, unknown = "dl-unknown", "dl-unknown-dlq", mq.ReservedHeaderPrefix + "shard"
	server := pulsarfake.New()
	client, err := pd.OpenWithClient(t.Context(), server.Client(), driverkit.ClientOwned, rigConfig(server))
	if err != nil {
		t.Fatalf("OpenWithClient: %v", err)
	}
	defer func() { _ = client.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dlqCons, err := client.Consumer(ctx, mq.ConsumerConfig{Topic: dlqTopic, Subscription: "audit"})
	if err != nil {
		t.Fatalf("dead-letter consumer: %v", err)
	}
	defer func() { _ = dlqCons.Close() }()
	cons, err := client.Consumer(ctx, mq.ConsumerConfig{Topic: topic, Subscription: "billing"})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	defer func() { _ = cons.Close() }()
	raw, err := server.Client().CreateProducer(pulsar.ProducerOptions{Topic: "persistent://public/default/" + topic})
	if err != nil {
		t.Fatalf("a raw producer: %v", err)
	}
	defer raw.Close()
	if _, err := raw.Send(ctx, &pulsar.ProducerMessage{
		Payload: []byte("poison"), Properties: map[string]string{"content-kind": "order", unknown: "7"},
	}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	carried := make(chan bool, 1)
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		done <- cons.Run(runCtx, mq.HandlerFunc(func(_ context.Context, d *mq.Delivery) error {
			_, ok := d.Headers.Get(unknown)
			select {
			case carried <- ok:
			default:
			}
			return errors.New("still poison")
		}), mq.WithDeadLetter(dlqTopic), mq.WithMaxAttempts(1))
	}()
	waitFor(t, "the route to deal with the message", func() bool {
		st := cons.Stats()
		return st.DeadLetterPublished > 0 || st.DeadLetterFailures > 0
	})
	stop()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("Run: %v", err)
	}
	if st := cons.Stats(); st.DeadLetterPublished != 1 || st.DeadLetterFailures != 0 {
		t.Fatalf("DeadLetterPublished = %d and DeadLetterFailures = %d, want 1 and 0", st.DeadLetterPublished, st.DeadLetterFailures)
	}
	if !<-carried {
		t.Errorf("the message reached the handler without %s: nothing here tests the copy", unknown)
	}
	dst := make([]mq.Delivery, 1)
	if n, err := dlqCons.Receive(ctx, dst); n != 1 {
		t.Fatalf("Receive on the dead-letter topic = %d, %v", n, err)
	}
	got := &dst[0]
	if v, ok := got.Headers.Get(unknown); ok {
		t.Errorf("the dead-letter copy carries %s=%q, which Representable refuses", unknown, v)
	}
	if v, _ := got.Headers.Get("content-kind"); string(v) != "order" || string(got.Body) != "poison" {
		t.Errorf("the dead-letter copy has body %q and content-kind %q, want the message's own", got.Body, v)
	}
	for _, k := range provenance {
		if _, ok := got.Headers.Get(k); !ok {
			t.Errorf("the dead-letter copy carries no %s", k)
		}
	}
	if err := got.Ack(); err != nil {
		t.Errorf("acking the dead-letter copy: %v", err)
	}
}

// routeKeepsReservedHeaders reports the release of the root module this test
// binary was built with, and whether it is one before v1.1.7, whose
// dead-letter route keeps a reserved header the driver refuses. CI also builds
// this module with GOWORK=off against the root release its go.mod requires; a
// workspace build uses the root module in the tree, which is (devel).
func routeKeepsReservedHeaders(t testing.TB) (string, bool) {
	t.Helper()
	info, ok := debug.ReadBuildInfo()
	if !ok {
		t.Fatal("this test binary carries no build information")
	}
	for _, dep := range info.Deps {
		if dep.Path != "github.com/iqhive/iqmq" {
			continue
		}
		if dep.Replace != nil {
			dep = dep.Replace
		}
		var major, minor, patch int
		if _, err := fmt.Sscanf(dep.Version, "v%d.%d.%d", &major, &minor, &patch); err != nil {
			return dep.Version, false
		}
		return dep.Version, slices.Compare([]int{major, minor, patch}, []int{1, 1, 7}) < 0
	}
	t.Fatal("this test binary's build information does not list the root module")
	return "", false
}

package main

import (
	"context"
	"slices"
	"testing"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/dsn"
	"github.com/iqhive/iqmq/memory"
)

// prefetchBackend records the prefetch each consumer is opened with.
type prefetchBackend struct {
	*memory.Broker
	opened *[]int
}

func (b prefetchBackend) OpenSource(ctx context.Context, cfg mq.SourceConfig) (mq.Source, error) {
	*b.opened = append(*b.opened, cfg.Prefetch)
	return b.Broker.OpenSource(ctx, cfg)
}

// Close leaves the broker to the test.
func (prefetchBackend) Close() error { return nil }

// maxHarness answers scheme and dst:// with one memory broker each. The source
// has the topic "orders" and its subscription "billing", and dead-letters a
// message at its third delivery, as an SQS queue with a maxReceiveCount of 3.
func maxHarness(t *testing.T, scheme string) (h *harness, source *memory.Broker, opened *[]int) {
	t.Helper()
	open := func(cfg memory.Config) *memory.Broker {
		b, err := memory.NewBroker(cfg)
		if err != nil {
			t.Fatalf("memory.NewBroker: %v", err)
		}
		t.Cleanup(func() { _ = b.Close() })
		return b
	}
	source = open(memory.Config{DefaultTopology: memory.TopologyConfig{MaxAttempts: 3, DeadLetterTopic: "dead"}})
	dest := open(memory.Config{})
	ensure(t, source, "dead", "reader")
	ensure(t, source, "orders", "billing")
	ensure(t, dest, "mirror", "reader")
	opened = new([]int)
	reg := dsn.NewRegistry()
	for s, b := range map[string]*memory.Broker{scheme: source, "dst": dest} {
		if err := reg.Register(s, func(context.Context, string) (*mq.Client, error) {
			return mq.NewClient(prefetchBackend{b, opened}), nil
		}); err != nil {
			t.Fatalf("registering %q: %v", s, err)
		}
	}
	return harnessWith(t, reg, nil), source, opened
}

// TestMaxDoesNotUseUpTheAttemptsOfTheOthers runs with --max 1 three times over a
// queue of six.
//
// Each run opened its consumer with the library's prefetch of 128, so it took all
// six, handled one and gave the others back, and the broker counted a delivery for
// each. The third run dead-lettered the three that no run had printed.
func TestMaxDoesNotUseUpTheAttemptsOfTheOthers(t *testing.T) {
	h, source, _ := maxHarness(t, "rabbitmq")
	for _, body := range []string{"a", "b", "c", "d", "e", "f"} {
		publish(t, source, "orders", &mq.Message{Body: []byte(body)})
	}
	for range 3 {
		if code := h.run("sub", "--max", "1", "rabbitmq://", "orders", "billing"); code != exitOK {
			t.Fatalf("sub = %d\nstdout:\n%s\nstderr:\n%s", code, h.stdout(), h.stderr())
		}
	}
	if d := depth(t, source, "dead", "reader"); d != 0 {
		t.Errorf("three runs of sub --max 1 dead-lettered %d message(s) that none of them handled", d)
	}
	if d := depth(t, source, "orders", "billing"); d != 3 {
		t.Errorf("the subscription holds %d message(s) after three of six were handled, want 3", d)
	}
}

// TestMaxNarrowsThePrefetchWhereReturnsAreCounted is the prefetch each command
// opens its consumer with. --prefetch wins over --max, and a driver whose broker
// counts no returns, or keeps the prefetch with the subscription, gets the default.
func TestMaxNarrowsThePrefetchWhereReturnsAreCounted(t *testing.T) {
	for _, tc := range []struct {
		name, scheme string
		args         []string
		want         int
	}{
		{"sub", "rabbitmq", []string{"sub", "--max", "3"}, 3},
		{"sub on SQS", "sqs", []string{"sub", "--max", "3"}, 3},
		{"sub with a prefetch", "rabbitmq", []string{"sub", "--max", "3", "--prefetch", "8"}, 8},
		{"sub with a large max", "rabbitmq", []string{"sub", "--max", "1000"}, mq.DefaultPrefetch},
		{"sub without a max", "rabbitmq", []string{"sub"}, mq.DefaultPrefetch},
		{"tail", "rabbitmq", []string{"tail", "--max", "3"}, 3},
		{"bridge", "rabbitmq", []string{"bridge", "--max", "3"}, 3},
		{"bridge with a prefetch", "rabbitmq", []string{"bridge", "--max", "3", "--prefetch", "8"}, 8},
		{"a dry run", "rabbitmq", []string{"bridge", "--dry-run", "--max", "3"}, 3},
		{"JetStream keeps the prefetch with the durable", "natsjs", []string{"sub", "--max", "3"}, mq.DefaultPrefetch},
		{"NATS drops what its buffer has no room for", "nats", []string{"sub", "--max", "3"}, mq.DefaultPrefetch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, source, opened := maxHarness(t, tc.scheme)
			for range 3 {
				publish(t, source, "orders", &mq.Message{Body: []byte("x")})
			}
			args := slices.Concat(tc.args, []string{"--idle", "50ms", tc.scheme + "://", "orders", "billing"})
			if tc.args[0] == "bridge" {
				args = append(args, "dst://", "mirror")
			}
			if code := h.run(args...); code != exitOK {
				t.Fatalf("iqmq %v = %d\nstdout:\n%s\nstderr:\n%s", args, code, h.stdout(), h.stderr())
			}
			if len(*opened) != 1 || (*opened)[0] != tc.want {
				t.Errorf("iqmq %v opened its consumer with a prefetch of %v, want %d", tc.args, *opened, tc.want)
			}
		})
	}
}

// TestMaxNarrowsForTheseDriversAlone holds the list: the drivers whose --max is
// also the prefetch, under every scheme each has, and no other driver.
func TestMaxNarrowsForTheseDriversAlone(t *testing.T) {
	narrows := []string{
		"activemq", "activemq+stomp", "gcppubsub", "rabbitmq", "rabbitmq+amqp10", "redis", "snssqs", "sqs",
	}
	for _, d := range drivers() {
		want := 0
		if slices.Contains(narrows, d.name) {
			want = 3
		}
		for _, s := range d.schemes {
			if got := prefetchFor(s+"://", 0, 3); got != want {
				t.Errorf("prefetchFor(%q, 0, 3) = %d, want %d", s+"://", got, want)
			}
		}
	}
}

// TestMaxNarrowsAnSQSRequest is the DSN a run opens its source with.
func TestMaxNarrowsAnSQSRequest(t *testing.T) {
	for _, tc := range []struct {
		target         string
		prefetch, maxN int
		want           string
	}{
		{"sqs://", 0, 1, "sqs://?maxmessages=1"},
		{"snssqs://?region=r", 0, 3, "snssqs://?region=r&maxmessages=3"},
		{"sqs://?maxmessages=5", 0, 1, "sqs://?maxmessages=5"},
		{"sqs://", 8, 1, "sqs://"},
		{"sqs://", 0, 10, "sqs://"},
		{"sqs://", 0, 0, "sqs://"},
		{"rabbitmq://", 0, 1, "rabbitmq://"},
	} {
		if got := receiveSizeFor(tc.target, tc.prefetch, tc.maxN); got != tc.want {
			t.Errorf("receiveSizeFor(%q, %d, %d) = %q, want %q", tc.target, tc.prefetch, tc.maxN, got, tc.want)
		}
	}
}

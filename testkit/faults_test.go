package testkit_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/internal/settlement"
	"github.com/iqhive/iqmq/memory"
	"github.com/iqhive/iqmq/testkit"
)

// closingBroker is the memory broker with the ClosingBackend step, recording
// the order of BeginClose and Close.
type closingBroker struct {
	*memory.Broker
	mu  *sync.Mutex
	log *[]string
}

func (b closingBroker) BeginClose() { b.event("begin-close") }

func (b closingBroker) Close() error {
	b.event("backend-close")
	return b.Broker.Close()
}

func (b closingBroker) event(name string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	*b.log = append(*b.log, name)
}

// TestWrapForwardsBeginClose: Wrap with zero Faults changes nothing, so a
// ClosingBackend behind it still hears BeginClose, once and before its Close.
// The wrapper forwarded Admin and Health and not BeginClose, so a driver
// tested through a harness that wraps it was back to a Client.Close that
// waits behind a write parked in its connection.
func TestWrapForwardsBeginClose(t *testing.T) {
	for _, wrapped := range []bool{false, true} {
		br, err := memory.NewBroker(memory.Config{})
		if err != nil {
			t.Fatal(err)
		}
		var mu sync.Mutex
		var log []string
		var b mq.Backend = closingBroker{Broker: br, mu: &mu, log: &log}
		if wrapped {
			b = testkit.Wrap(b, testkit.Faults{})
		}
		if err := mq.NewClient(b).Close(); err != nil {
			t.Fatalf("wrapped=%v: Client.Close = %v, want nil", wrapped, err)
		}
		mu.Lock()
		got := slices.Clone(log)
		mu.Unlock()
		if want := []string{"begin-close", "backend-close"}; !slices.Equal(got, want) {
			t.Fatalf("wrapped=%v: events = %v, want %v", wrapped, got, want)
		}
	}
}

// keepingSettler is a settler with both ways to move a lease, and counts them.
type keepingSettler struct {
	mq.Settler
	extended, kept *int
}

func (s keepingSettler) Extend(context.Context, *mq.DriverDelivery, time.Duration) error {
	*s.extended++
	return nil
}

func (s keepingSettler) Keep(context.Context, *mq.DriverDelivery, time.Duration) error {
	*s.kept++
	return nil
}

// TestWrapForwardsKeep: a driver whose settler has a Keep keeps it behind Wrap,
// and the two faults of an extension reach it as they reach Extend. The core's
// lease scheduler calls Keep where there is one, so a harness that wraps such a
// driver would otherwise test a path its users never take.
func TestWrapForwardsKeep(t *testing.T) {
	errRefused := errors.New("the broker will not move it")
	for _, tc := range []struct {
		name         string
		faults       testkit.Faults
		hidden       bool
		want         error
		keeps, calls int
	}{
		{name: "no fault", keeps: 1, calls: 1},
		{name: "HideExtender", faults: testkit.Faults{HideExtender: true}, hidden: true},
		{name: "FailExtend", faults: testkit.Faults{FailExtend: func() error { return errRefused }}, want: errRefused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			br, err := memory.NewBroker(memory.Config{AutoCreate: true})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = br.Close() }()
			var extended, kept int
			b := testkit.Wrap(&rewired{Backend: br, settler: func(s mq.Settler) mq.Settler {
				return keepingSettler{s, &extended, &kept}
			}}, tc.faults)
			src, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: "orders", Subscription: "billing", Prefetch: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = src.Close() }()
			st := src.Settler()
			ex, extends := st.(mq.DeadlineExtender)
			keeper, keeps := st.(settlement.Keeper[mq.DriverDelivery])
			if extends == tc.hidden || keeps == tc.hidden {
				t.Fatalf("the settler extends %v and keeps %v, want both %v", extends, keeps, !tc.hidden)
			}
			if tc.hidden {
				return
			}
			if err := ex.Extend(t.Context(), &mq.DriverDelivery{}, time.Second); !errors.Is(err, tc.want) || extended != tc.calls {
				t.Errorf("Extend = %v and reached the driver %d times, want %v and %d", err, extended, tc.want, tc.calls)
			}
			if err := keeper.Keep(t.Context(), &mq.DriverDelivery{}, time.Second); !errors.Is(err, tc.want) || kept != tc.keeps {
				t.Errorf("Keep = %v and reached the driver %d times, want %v and %d", err, kept, tc.want, tc.keeps)
			}
		})
	}
}

// withdrawing is a source whose requeue takes back others that wait in it.
type withdrawing struct{ mq.Source }

func (withdrawing) RequeueWithdraws() bool { return true }

// TestWrapForwardsRequeueWithdraws: what a source says of its requeues reaches
// the core through Wrap, and one that says nothing is not made to. A harness
// would otherwise run such a driver with lanes its users never have.
func TestWrapForwardsRequeueWithdraws(t *testing.T) {
	for _, want := range []bool{false, true} {
		t.Run(strconv.FormatBool(want), func(t *testing.T) {
			br, err := memory.NewBroker(memory.Config{AutoCreate: true})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = br.Close() }()
			inner := &rewired{Backend: br}
			if want {
				inner.source = func(s mq.Source) mq.Source { return withdrawing{s} }
			}
			src, err := testkit.Wrap(inner, testkit.Faults{}).OpenSource(t.Context(),
				mq.SourceConfig{Topic: "orders", Subscription: "billing", Prefetch: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = src.Close() }()
			if got := settlement.Withdraws(src); got != want {
				t.Errorf("a requeue withdraws others by the wrapped source's word: %v, want %v", got, want)
			}
		})
	}
}

// TestWrapForwardsDropsAfter: so does after how many deliveries it says that the
// broker drops a message. The run of a harness would give the last one back, and no
// handler would see the message.
func TestWrapForwardsDropsAfter(t *testing.T) {
	for _, limit := range []uint32{0, 3} {
		t.Run(strconv.FormatUint(uint64(limit), 10), func(t *testing.T) {
			br, err := memory.NewBroker(memory.Config{AutoCreate: true, DefaultTopology: memory.TopologyConfig{MaxAttempts: limit}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = br.Close() }()
			src, err := testkit.Wrap(&rewired{Backend: br}, testkit.Faults{}).OpenSource(t.Context(),
				mq.SourceConfig{Topic: "orders", Subscription: "billing", Prefetch: 1})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = src.Close() }()
			if got := settlement.DropsAfter(src); got != int(limit) {
				t.Errorf("the broker drops a message after %d deliveries by the wrapped source's word, want %d", got, limit)
			}
		})
	}
}

// TestWrapOverABackendWithoutBeginClose: the forwarding step is a no-op for a
// backend that has none, so wrapping one changes nothing about its close.
func TestWrapOverABackendWithoutBeginClose(t *testing.T) {
	br, err := memory.NewBroker(memory.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := mq.Backend(br).(mq.ClosingBackend); ok {
		t.Fatal("the memory broker has a BeginClose of its own; this test needs one without")
	}
	if err := mq.NewClient(testkit.Wrap(br, testkit.Faults{})).Close(); err != nil {
		t.Fatalf("Client.Close = %v, want nil", err)
	}
}

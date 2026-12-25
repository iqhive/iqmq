package pulsar_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	pd "github.com/iqhive/iqmq/drivers/pulsar"
	"github.com/iqhive/iqmq/drivers/pulsar/internal/pulsarapi"
	"github.com/iqhive/iqmq/drivers/pulsar/pulsarfake"
)

// stalledClient is the in-process model behind a broker that accepted the
// connection and answers nothing. The step stall names (CreateProducer,
// Subscribe, TopicPartitions, or the consumer's SeekByTime or AckID, none of
// which takes a context) waits until release is closed and then does what it
// was asked. It counts the calls that got there, the producers and consumers it
// created and the ones closed since, the seeks its consumers made, and the
// acknowledgements that returned.
type stalledClient struct {
	pulsarapi.Client
	stall   string
	release chan struct{}
	stalled atomic.Int32
	created atomic.Int32
	closed  atomic.Int32
	seeks   atomic.Int32
	acked   atomic.Int32
}

// at is where step waits for the broker, if it is the one that stalls.
func (c *stalledClient) at(step string) {
	if c.stall == step {
		c.stalled.Add(1)
		<-c.release
	}
}

func (c *stalledClient) TopicPartitions(topic string) ([]string, error) {
	c.at("TopicPartitions")
	return c.Client.TopicPartitions(topic)
}

func (c *stalledClient) CreateProducer(o pulsar.ProducerOptions) (pulsar.Producer, error) {
	c.at("CreateProducer")
	p, err := c.Client.CreateProducer(o)
	if err != nil {
		return nil, err
	}
	c.created.Add(1)
	return &stalledProducer{Producer: p, c: c}, nil
}

func (c *stalledClient) Subscribe(o pulsar.ConsumerOptions) (pulsar.Consumer, error) {
	c.at("Subscribe")
	cons, err := c.Client.Subscribe(o)
	if err != nil {
		return nil, err
	}
	c.created.Add(1)
	return &stalledConsumer{Consumer: cons, c: c}, nil
}

type stalledProducer struct {
	pulsar.Producer
	c *stalledClient
}

func (p *stalledProducer) Close() {
	p.c.closed.Add(1)
	p.Producer.Close()
}

type stalledConsumer struct {
	pulsar.Consumer
	c *stalledClient
}

func (s *stalledConsumer) SeekByTime(at time.Time) error {
	s.c.seeks.Add(1)
	s.c.at("SeekByTime")
	return s.Consumer.SeekByTime(at)
}

func (s *stalledConsumer) AckID(id pulsar.MessageID) error {
	s.c.at("AckID")
	defer s.c.acked.Add(1)
	return s.Consumer.AckID(id)
}

func (s *stalledConsumer) Close() {
	s.c.closed.Add(1)
	s.Consumer.Close()
}

// TestAnOpenOnABrokerThatAnswersNothingEndsAtItsDeadline: pulsar-client-go's
// CreateProducer, Subscribe and SeekByTime take no context, and a topic's
// first producer and every consumer were created on the caller's goroutine,
// so an open on a broker that accepted the connection and answers nothing
// outlived its deadline by several OperationTimeouts. The open returns the
// context's error at the deadline, definite because nothing was published or
// acknowledged, and the backend closes every handle the late creation makes
// once it arrives, before its own Close returns. An open from a time that is
// given up before it has made its subscription makes none and seeks nothing.
func TestAnOpenOnABrokerThatAnswersNothingEndsAtItsDeadline(t *testing.T) {
	fromATime := func(ctx context.Context, b *pd.Backend) (func() error, error) {
		s, err := b.OpenSource(ctx, mq.SourceConfig{
			Topic: "stalled", Subscription: "workers", Prefetch: 4, Metadata: mq.MetadataNativeStrict,
			Start: mq.StartAt(time.Unix(0, 0)),
		})
		if err != nil {
			return nil, err
		}
		return s.Close, nil
	}
	for _, tc := range []struct {
		name  string
		stall string
		open  func(context.Context, *pd.Backend) (func() error, error)
		seeks int32
	}{
		{"OpenSink", "CreateProducer", func(ctx context.Context, b *pd.Backend) (func() error, error) {
			s, err := b.OpenSink(ctx, mq.SinkConfig{Topic: "stalled", Metadata: mq.MetadataNativeStrict})
			if err != nil {
				return nil, err
			}
			return s.Close, nil
		}, 0},
		{"OpenSource", "Subscribe", func(ctx context.Context, b *pd.Backend) (func() error, error) {
			s, err := b.OpenSource(ctx, mq.SourceConfig{
				Topic: "stalled", Subscription: "workers", Prefetch: 4, Metadata: mq.MetadataNativeStrict,
			})
			if err != nil {
				return nil, err
			}
			return s.Close, nil
		}, 0},
		{"OpenSource from a time, the seek stalled", "SeekByTime", fromATime, 1},
		{"OpenSource from a time, the subscription stalled", "Subscribe", fromATime, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := pulsarfake.New()
			cl := &stalledClient{Client: server.Client(), stall: tc.stall, release: make(chan struct{})}
			b, err := pd.BackendWithClient(context.Background(), cl, driverkit.ClientOwned, rigConfig(server))
			if err != nil {
				t.Fatalf("BackendWithClient: %v", err)
			}
			// The broker answers 3 s later, as pulsar-client-go's
			// OperationTimeout would end the creation.
			release := time.AfterFunc(3*time.Second, func() { close(cl.release) })
			defer release.Stop()
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			began := time.Now()
			closeFn, err := tc.open(ctx, b)
			took := time.Since(began)
			if closeFn != nil {
				_ = closeFn()
			}
			if took > time.Second {
				t.Errorf("%s under a 100 ms deadline on a broker that answers nothing returned after %v = %v, want at its deadline",
					tc.name, took.Round(time.Millisecond), err)
			}
			if !errors.Is(err, context.DeadlineExceeded) || mq.CodeOf(err) != mq.CodeDeadlineExceeded || mq.IsAmbiguous(err) {
				t.Errorf("%s whose deadline passed during %s = %v (code %v, ambiguous %v), want a definite DeadlineExceeded",
					tc.name, tc.stall, err, mq.CodeOf(err), mq.IsAmbiguous(err))
			}
			if err := b.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if created, closed := cl.created.Load(), cl.closed.Load(); created == 0 || closed != created {
				t.Fatalf("after Close, %d handle(s) created and %d closed: the late creation was not closed", created, closed)
			}
			if seeks := cl.seeks.Load(); seeks != tc.seeks {
				t.Fatalf("the late subscription made %d seek(s), want %d: its caller had given up", seeks, tc.seeks)
			}
		})
	}
}

// TestPingAndAnAckOnABrokerThatAnswersNothingEndAtTheirDeadline: Ping without
// an AdminURL is pulsar-client-go's TopicPartitions lookup, and an Ack or a
// dropping Nack under Config.AckWithResponse is an AckID that waits for the
// broker's answer. Neither takes a context, and both ran on the caller's
// goroutine, so on a broker that answers nothing each outlived its deadline
// by the client's OperationTimeout (5 s against Pulsar 4.2.4 under a 1 s
// deadline, 30 s by default), and an AckBatch by one per delivery. Each now
// returns at its deadline: Ping with the definite DeadlineExceeded of a lookup
// that changes nothing, a settlement with ErrSettlementUnknown, because the
// acknowledgement may yet reach the broker, and a second settlement of the same
// delivery is refused the same way. The goroutine left waiting for the client
// is the backend's or the source's, and Close waits for it.
func TestPingAndAnAckOnABrokerThatAnswersNothingEndAtTheirDeadline(t *testing.T) {
	for _, tc := range []struct {
		name, stall string
		settle      func(ctx context.Context, src mq.Source, d *mq.DriverDelivery) error
	}{
		{"Ping", "TopicPartitions", nil},
		{"Ack", "AckID", func(ctx context.Context, src mq.Source, d *mq.DriverDelivery) error {
			return src.Settler().Ack(ctx, d)
		}},
		{"Nack(drop)", "AckID", func(ctx context.Context, src mq.Source, d *mq.DriverDelivery) error {
			return src.Settler().Nack(ctx, d, mq.NackOptions{Action: mq.NackActionDrop})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := pulsarfake.New()
			cl := &stalledClient{Client: server.Client(), stall: tc.stall, release: make(chan struct{})}
			cfg := rigConfig(server)
			cfg.PingTopic = "pinged"
			cfg.AckWithResponse = true
			b, err := pd.BackendWithClient(context.Background(), cl, driverkit.ClientOwned, cfg)
			if err != nil {
				t.Fatalf("BackendWithClient: %v", err)
			}
			t.Cleanup(func() { _ = b.Close() })
			var once sync.Once
			release := func() { once.Do(func() { close(cl.release) }) }
			defer release()
			// The broker answers 3 s later at the latest, as pulsar-client-go's
			// OperationTimeout would end the wait.
			defer time.AfterFunc(3*time.Second, release).Stop()
			op := b.Ping
			var src mq.Source
			var d mq.DriverDelivery
			if tc.settle != nil {
				snk := sinkOf(t, b, "acked", mq.MetadataNativeStrict)
				src = sourceOf(t, b, "acked", "workers", mq.MetadataNativeStrict, 4)
				publish(t, snk, &mq.Message{Body: []byte("x")})
				d = fetchOne(t, src)
				op = func(ctx context.Context) error { return tc.settle(ctx, src, &d) }
			}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			began := time.Now()
			err = op(ctx)
			took := time.Since(began)
			if took > time.Second {
				release()
				t.Fatalf("%s under a 100 ms deadline on a broker that answers nothing returned after %v = %v (code %v), want at its deadline",
					tc.name, took.Round(time.Millisecond), err, mq.CodeOf(err))
			}
			if tc.settle == nil {
				if !errors.Is(err, context.DeadlineExceeded) || mq.CodeOf(err) != mq.CodeDeadlineExceeded || mq.IsAmbiguous(err) {
					t.Errorf("Ping whose deadline passed during the lookup = %v (code %v, ambiguous %v), want a definite DeadlineExceeded",
						err, mq.CodeOf(err), mq.IsAmbiguous(err))
				}
			} else {
				if !errors.Is(err, mq.ErrSettlementUnknown) || !mq.IsAmbiguous(err) {
					t.Errorf("%s whose deadline passed while the broker's answer was awaited = %v (code %v, ambiguous %v), want ErrSettlementUnknown",
						tc.name, err, mq.CodeOf(err), mq.IsAmbiguous(err))
				}
				if again := src.Settler().Ack(context.Background(), &d); !errors.Is(again, mq.ErrSettlementUnknown) {
					t.Errorf("a second settlement after the unknown one = %v, want ErrSettlementUnknown", again)
				}
			}
			closed := make(chan error, 1)
			go func() { closed <- b.Close() }()
			select {
			case err := <-closed:
				release()
				t.Fatalf("Close returned (%v) while the client was still inside %s", err, tc.stall)
			case <-time.After(100 * time.Millisecond):
			}
			release()
			select {
			case err := <-closed:
				if err != nil {
					t.Fatalf("Close: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("Close did not return once the client answered")
			}
			if tc.settle != nil && cl.acked.Load() != 1 {
				t.Errorf("%d acknowledgement(s) returned before Close did, want the late one", cl.acked.Load())
			}
		})
	}
}

// TestCloseWaitsForAnAbandonedAckNoLongerThanOperationTimeout: the source's
// Close waits for an acknowledgement whose answer a caller gave up on, and
// pulsar-client-go never answers one it queues after its consumer has closed.
// A wait without a bound turned that race, which the client opens itself when
// it gives up a reconnection, into a Close that never returned. Close waits
// OperationTimeout at most once the consumer has closed.
func TestCloseWaitsForAnAbandonedAckNoLongerThanOperationTimeout(t *testing.T) {
	server := pulsarfake.New()
	cl := &stalledClient{Client: server.Client(), stall: "AckID", release: make(chan struct{})}
	cfg := rigConfig(server)
	cfg.AckWithResponse = true
	cfg.OperationTimeout = 300 * time.Millisecond
	b, err := pd.BackendWithClient(context.Background(), cl, driverkit.ClientOwned, cfg)
	if err != nil {
		t.Fatalf("BackendWithClient: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	defer close(cl.release)
	snk := sinkOf(t, b, "abandoned", mq.MetadataNativeStrict)
	src := sourceOf(t, b, "abandoned", "workers", mq.MetadataNativeStrict, 4)
	publish(t, snk, &mq.Message{Body: []byte("x")})
	d := fetchOne(t, src)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := src.Settler().Ack(ctx, &d); !errors.Is(err, mq.ErrSettlementUnknown) {
		t.Fatalf("an Ack the client never answers, under a 50 ms deadline = %v, want ErrSettlementUnknown", err)
	}
	began := time.Now()
	closed := make(chan error, 1)
	go func() { closed <- src.Close() }()
	select {
	case err := <-closed:
		if took := time.Since(began); err != nil || took < 250*time.Millisecond {
			t.Errorf("Close = %v after %v, want it to wait about OperationTimeout (300 ms) for the acknowledgement",
				err, took.Round(time.Millisecond))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close is still waiting for an acknowledgement the client never answers, past OperationTimeout")
	}
	if n := cl.acked.Load(); n != 0 {
		t.Fatalf("%d acknowledgement(s) returned; the client was to answer none before Close", n)
	}
}

// TestCloseLeavesACallThatNeverReturnsBehind: pulsar-client-go v0.21 has a
// Subscribe that never returns ([TestCloseReturnsWhenASubscribeNeverDoes]), and
// nothing the driver can do ends a call into the client. The backend's Close
// waited for it without a bound, and so did an open whose caller set no
// deadline. Such an open ends with ErrClosed when the backend closes, Close
// waits OperationTimeout at most, and what the call still makes is closed when
// it arrives, which matters most on a borrowed client, as here: nothing else
// would close it. What the call holds on the broker meanwhile stays there until
// the caller closes that client, so Close says which open it left behind.
func TestCloseLeavesACallThatNeverReturnsBehind(t *testing.T) {
	source := func(b *pd.Backend, start mq.StartPosition) error {
		_, err := b.OpenSource(context.Background(), mq.SourceConfig{
			Topic: "stalled", Subscription: "workers", Prefetch: 4, Metadata: mq.MetadataNativeStrict, Start: start,
		})
		return err
	}
	for _, tc := range []struct {
		name, stall string
		call        func(*pd.Backend) error
		// left is how Close names the open, or "" when nothing is left.
		left string
	}{
		{"OpenSink", "CreateProducer", func(b *pd.Backend) error {
			_, err := b.OpenSink(context.Background(), mq.SinkConfig{Topic: "stalled", Metadata: mq.MetadataNativeStrict})
			return err
		}, "topic=stalled:"},
		{"OpenSource", "Subscribe", func(b *pd.Backend) error { return source(b, mq.StartLatest()) }, "topic=stalled subscription=workers:"},
		{"OpenSource from a time", "SeekByTime", func(b *pd.Backend) error { return source(b, mq.StartAt(time.Unix(0, 0))) }, "topic=stalled subscription=workers:"},
		{"Ping", "TopicPartitions", func(b *pd.Backend) error { return b.Ping(context.Background()) }, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := pulsarfake.New()
			cl := &stalledClient{Client: server.Client(), stall: tc.stall, release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(cl.release) })
			defer release()
			cfg := rigConfig(server)
			cfg.PingTopic = "stalled"
			cfg.OperationTimeout = 300 * time.Millisecond
			defer cl.Close()
			b, err := pd.BackendWithClient(context.Background(), cl, driverkit.ClientBorrowed, cfg)
			if err != nil {
				t.Fatalf("BackendWithClient: %v", err)
			}
			called := make(chan error, 1)
			go func() { called <- tc.call(b) }()
			waitFor(t, "the call to reach the client", func() bool { return cl.stalled.Load() == 1 })

			began := time.Now()
			closed := make(chan error, 1)
			go func() { closed <- b.Close() }()
			select {
			case err := <-closed:
				if took := time.Since(began); took < 250*time.Millisecond {
					t.Errorf("Close = %v after %v, want it to wait about OperationTimeout (300 ms) for %s", err, took, tc.stall)
				}
				switch {
				case tc.left == "":
					if err != nil {
						t.Errorf("Close = %v, want nil: %s leaves nothing on the broker", err, tc.name)
					}
				case mq.CodeOf(err) != mq.CodeDeadlineExceeded || !strings.Contains(err.Error(), tc.left) || !strings.Contains(err.Error(), "close it"):
					t.Errorf("Close = %v (code %v), want a DeadlineExceeded with %q that says to close the client", err, mq.CodeOf(err), tc.left)
				}
			case <-time.After(5 * time.Second):
				t.Errorf("Close is still waiting for a %s that never returns, past OperationTimeout", tc.stall)
			}
			select {
			case err := <-called:
				if !errors.Is(err, mq.ErrClosed) {
					t.Errorf("%s without a deadline = %v once the backend had closed, want ErrClosed", tc.name, err)
				}
			case <-time.After(time.Second):
				t.Errorf("%s without a deadline has not returned though the backend has closed", tc.name)
			}

			release()
			waitFor(t, "what the call made to be closed", func() bool {
				made := cl.created.Load()
				return made == cl.closed.Load() && (made > 0 || tc.name == "Ping")
			})
		})
	}
}

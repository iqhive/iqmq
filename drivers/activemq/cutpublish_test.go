package activemq_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	amq "github.com/iqhive/iqmq/drivers/activemq"
	"github.com/iqhive/iqmq/testkit"
)

// holdingProxy passes a client's connections on to a broker. After hold it reads
// a number of bytes more from the client and then no further, which leaves a
// message larger than the sockets' buffers part-way, until it is let go.
type holdingProxy struct {
	addr string
	wg   sync.WaitGroup

	mu    sync.Mutex
	left  int
	held  chan struct{}
	letGo chan struct{}
}

// newHoldingProxy starts a proxy in front of the broker at target, for the
// length of the test.
func newHoldingProxy(t *testing.T, target string) *holdingProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &holdingProxy{addr: ln.Addr().String()}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			broker, err := net.Dial("tcp", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			p.wg.Add(2)
			go p.pass(client, broker, func(int) {})
			go p.pass(broker, client, p.read)
		}
	}()
	t.Cleanup(func() { _ = ln.Close(); p.wg.Wait() })
	return p
}

// pass copies from src to dst until either ends, and closes both.
func (p *holdingProxy) pass(dst, src net.Conn, read func(n int)) {
	defer p.wg.Done()
	defer func() { _, _ = dst.Close(), src.Close() }()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if _, werr := dst.Write(buf[:n]); err != nil || werr != nil {
			return
		}
		read(n)
	}
}

// read counts n bytes from a client, and waits when they are the last before the
// hold.
func (p *holdingProxy) read(n int) {
	p.mu.Lock()
	reached := p.left > 0 && p.left <= n
	p.left = max(p.left-n, 0)
	held, letGo := p.held, p.letGo
	p.mu.Unlock()
	if reached {
		close(held)
		<-letGo
	}
}

// hold stops the proxy after n more bytes from the client. held is closed when
// it has stopped, and letGo, harmless to call twice, starts it again.
func (p *holdingProxy) hold(n int) (held <-chan struct{}, letGo func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	stopped, resume := make(chan struct{}), make(chan struct{})
	p.left, p.held, p.letGo = n, stopped, resume
	return stopped, sync.OnceFunc(func() { close(resume) })
}

// TestACutPublishLeavesTheConnectionOnABroker ends a large publication part-way,
// by a cancel and by its deadline, on the broker IQMQ_ARTEMIS_ADDR or
// IQMQ_ACTIVEMQ_CLASSIC_ADDR names, and publishes again on the same sink. A
// consumer on the same connection holds a delivery all the while.
//
// The next publication used to go out on the link that held a part of the first
// one, and the broker closed the connection over it: Artemis with "Illegal
// multiplex of deliveries on same link", Classic with "Could not decode AMQP
// frame". A deadline closed it by itself, because go-amqp had made it the
// socket's. The consumer's Ack then failed with a lost lease.
func TestACutPublishLeavesTheConnectionOnABroker(t *testing.T) {
	large := bytes.Repeat([]byte("x"), 24<<20)
	for _, end := range []struct {
		name    string
		timeout time.Duration
	}{{"cancelled", time.Minute}, {"timed out", 500 * time.Millisecond}} {
		t.Run(end.name, func(t *testing.T) {
			cfg := brokerAt(t, "iqmq.cut.")
			if v, old := coreBefore(t, "v1.2.0"); old {
				t.Skipf("drivers/amqp10 %s keeps a link whose transfer was cut", v)
			}
			ctx, stop := context.WithTimeout(t.Context(), time.Minute)
			defer stop()
			if err := amq.Provision(ctx, cfg, testkit.Need{Topic: "orders", Subscriptions: []string{"workers"}}); err != nil {
				t.Fatalf("Provision: %v", err)
			}
			proxy := newHoldingProxy(t, cfg.Addrs[0])
			cfg.Addrs = []string{proxy.addr}
			b, err := amq.OpenBackend(ctx, cfg)
			if err != nil {
				t.Fatalf("OpenBackend: %v", err)
			}
			defer func() { _ = b.Close() }()
			src := openSource(t, b, "orders", "workers", 1)
			snk := openSink(t, b, "orders", mq.ConfirmAccepted)
			if err := snk.Publish(ctx, &mq.Message{Body: []byte("held")}, nil); err != nil {
				t.Fatalf("the publication before the large one: %v", err)
			}
			d := fetchOne(t, src, 10*time.Second)

			held, letGo := proxy.hold(1 << 20)
			defer letGo()
			pctx, cancel := context.WithTimeout(ctx, end.timeout)
			defer cancel()
			failed := make(chan error, 1)
			go func() { failed <- snk.Publish(pctx, &mq.Message{Body: large}, nil) }()
			<-held
			if end.timeout < time.Minute {
				<-pctx.Done()
				// Long enough for a socket that has the publication's deadline to fail.
				time.Sleep(50 * time.Millisecond)
			}
			cancel()
			letGo()
			if err := <-failed; err == nil {
				t.Fatal("the large publication succeeded although it was ended part-way")
			}

			if err := snk.Publish(ctx, &mq.Message{Body: []byte("next")}, nil); err != nil {
				t.Errorf("the publication after the large one: %v", err)
			}
			if err := src.Settler().Ack(ctx, &d); err != nil {
				t.Errorf("Ack of a delivery from before: %v", err)
			}
			if got := b.Stats().Losses; got != 0 {
				t.Fatalf("the client lost its connection %d time(s)", got)
			}
			next := fetchOne(t, src, 10*time.Second)
			if got := string(next.Message.Body[:min(len(next.Message.Body), 16)]); got != "next" {
				t.Errorf("the consumer received %q (%d bytes), want the publication after the one that was cut",
					got, len(next.Message.Body))
			}
			if err := src.Settler().Ack(ctx, &next); err != nil {
				t.Errorf("Ack: %v", err)
			}
		})
	}
}

// TestACutPublishKeepsTheOrderOfItsKeyOnABroker publishes numbered messages of
// one key without waiting for their answers, on the broker that
// [TestACutPublishLeavesTheConnectionOnABroker] uses. One in 40 is large, and
// its context ends at about the time it is part-way.
//
// The sink takes a new link after a cut, on a session of its own. When it did not
// wait for the answers on the old one, Artemis stored about 100 of 18,000
// messages after a later one, and all of them had been reported stored. The
// broker has to be behind for that, so the race detector, which slows the
// publisher, hides it.
func TestACutPublishKeepsTheOrderOfItsKeyOnABroker(t *testing.T) {
	cfg := brokerAt(t, "iqmq.order.")
	if v, old := coreBefore(t, "v1.2.0"); old {
		t.Skipf("drivers/amqp10 %s keeps a link whose transfer was cut", v)
	}
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	if err := amq.Provision(ctx, cfg, testkit.Need{Topic: "orders", Subscriptions: []string{"workers"}}); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	b, err := amq.OpenBackend(ctx, cfg)
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	defer func() { _ = b.Close() }()
	src := openSource(t, b, "orders", "workers", 500)
	snk, ok := openSink(t, b, "orders", mq.ConfirmAccepted).(mq.AsyncSink)
	if !ok {
		t.Fatal("the sink has no PublishAsync")
	}

	var mu sync.Mutex
	stored := map[uint32]bool{} // what the broker said it has
	cut := 0
	published := make(chan struct{})
	go func() {
		defer close(published)
		var waiting sync.WaitGroup
		defer waiting.Wait()
		publish := func(ctx context.Context, n uint32, size int) error {
			body := binary.BigEndian.AppendUint32(make([]byte, 0, size), n)
			waiting.Add(1)
			err := snk.PublishAsync(ctx, &mq.Message{Key: []byte("key"), Body: body[:size]}, nil, func(err error) {
				defer waiting.Done()
				mu.Lock()
				defer mu.Unlock()
				stored[n] = err == nil
			})
			if err != nil {
				waiting.Done()
			}
			return err
		}
		within := time.Millisecond
		until := time.Now().Add(3 * time.Second)
		for n := uint32(1); time.Now().Before(until); n++ {
			if n%40 != 0 {
				if publish(ctx, n, 8) != nil {
					time.Sleep(time.Millisecond) // too many without an answer
				}
				continue
			}
			ctx, cancel := context.WithTimeout(ctx, within)
			// The deadline moves to where it falls between two frames.
			switch err := publish(ctx, n, 1<<20); mq.CodeOf(err) {
			case mq.CodeResourceExhausted:
				cut++
			case mq.CodeDeadlineExceeded:
				within += within / 8
			default:
				within -= within / 8
			}
			cancel()
		}
	}()

	var arrived []uint32
	out := make([]mq.DriverDelivery, 200)
	fetch := func() {
		ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		n, _ := src.Fetch(ctx, out)
		for i := range out[:n] {
			arrived = append(arrived, binary.BigEndian.Uint32(out[i].Message.Body))
			if err := src.Settler().Ack(t.Context(), &out[i]); err != nil {
				t.Errorf("Ack: %v", err)
			}
		}
	}
	for publishing := true; publishing; {
		select {
		case <-published:
			publishing = false
		default:
			fetch()
		}
	}
	want := 0
	for _, ok := range stored {
		if ok {
			want++
		}
	}
	for len(arrived) < want && ctx.Err() == nil {
		fetch()
	}
	if len(arrived) < want {
		t.Errorf("%d messages arrived of the %d the broker said it has", len(arrived), want)
	}
	late, last := 0, uint32(0)
	for _, n := range arrived {
		if stored[n] && n < last {
			late++
		}
		last = max(last, n)
	}
	if late > 0 {
		t.Errorf("%d of %d messages of one key were stored after a later one", late, len(arrived))
	}
	if cut == 0 {
		t.Error("no large publication was ended part-way")
	}
	if got := b.Stats().Losses; got != 0 {
		t.Errorf("the client lost its connection %d time(s)", got)
	}
}

// TestCallersThatGiveUpLeaveTheConnectionOnABroker runs publishers and fetches
// whose deadlines are shorter than the broker's answers, on the broker that
// [TestACutPublishLeavesTheConnectionOnABroker] uses.
//
// A call that gave up while its link was being attached used to abandon the
// session, and Artemis closed the connection over it: 24 publishers cost one
// client 51 connections in eight seconds.
func TestCallersThatGiveUpLeaveTheConnectionOnABroker(t *testing.T) {
	cfg := brokerAt(t, "iqmq.giveup.")
	if v, old := coreBefore(t, "v1.2.0"); old {
		t.Skipf("drivers/amqp10 %s attaches a link under the context of the call that needs it", v)
	}
	if err := amq.Provision(t.Context(), cfg, testkit.Need{Topic: "orders", Subscriptions: []string{"workers"}}); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	b, err := amq.OpenBackend(t.Context(), cfg)
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	defer func() { _ = b.Close() }()
	const callers = 12
	until := time.Now().Add(3 * time.Second)
	var wg sync.WaitGroup
	// hurry calls do under one short deadline after another.
	hurry := func(do func(ctx context.Context)) {
		wg.Go(func() {
			for time.Now().Before(until) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Duration(rand.Int64N(int64(2*time.Millisecond))))
				do(ctx)
				cancel()
			}
		})
	}
	for range callers {
		snk := openSink(t, b, "orders", mq.ConfirmAccepted)
		hurry(func(ctx context.Context) { _ = snk.Publish(ctx, &mq.Message{Body: []byte("x")}, nil) })
		hurry(func(ctx context.Context) {
			src, err := b.OpenSource(ctx, mq.SourceConfig{Topic: "orders", Subscription: "workers", Prefetch: 1})
			if err != nil {
				return
			}
			_, _ = src.Fetch(ctx, make([]mq.DriverDelivery, 1))
			_ = src.Close()
		})
	}
	wg.Wait()
	if got := b.Stats().Losses; got != 0 {
		t.Errorf("the client lost its connection %d time(s)", got)
	}
	snk := openSink(t, b, "orders", mq.ConfirmAccepted)
	if err := snk.Publish(t.Context(), &mq.Message{Body: []byte("after")}, nil); err != nil {
		t.Errorf("a publication afterwards: %v", err)
	}
}

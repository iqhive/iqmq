package amqp10_test

import (
	"bytes"
	"context"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	rmq10 "github.com/iqhive/iqmq/drivers/rabbitmq/amqp10"
	"github.com/iqhive/iqmq/dsn"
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
// by a cancel and by its deadline, and publishes again on the same sink. A
// consumer on the same connection holds a delivery all the while.
//
// The next publication used to go out on the link that held a part of the first
// one: RabbitMQ detached the link, and the answer was an InvalidArgument that
// says not to retry. A deadline closed the connection, because go-amqp had made
// it the socket's, and the consumer's Ack failed with a lost lease.
func TestACutPublishLeavesTheConnectionOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	if v, old := driversAMQP10Before(t, "v1.2.0"); old {
		t.Skipf("drivers/amqp10 %s keeps a link whose transfer was cut", v)
	}
	// Under RabbitMQ's max_message_size of 16 MiB, and over what the sockets
	// between here and the broker can hold.
	large := bytes.Repeat([]byte("x"), 15<<20)
	for _, end := range []struct {
		name    string
		timeout time.Duration
	}{{"cancelled", time.Minute}, {"timed out", 500 * time.Millisecond}} {
		t.Run(end.name, func(t *testing.T) {
			prefix := "iqmq-test-cut-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
			undecodableQueue(t, container, prefix, "quorum")
			ctx, stop := context.WithTimeout(t.Context(), time.Minute)
			defer stop()
			proxy := newHoldingProxy(t, addr)
			b, err := rmq10.OpenBackend(ctx, rmq10.Config{
				Addrs: []string{proxy.addr}, Username: "guest", Password: dsn.Secret("guest"),
				InsecurePlainSASL: true, Prefix: prefix,
			})
			if err != nil {
				t.Fatalf("OpenBackend: %v", err)
			}
			cl := mq.NewClient(b)
			defer func() { _ = cl.Close() }()
			cons, err := cl.Consumer(ctx, mq.ConsumerConfig{Topic: "orders", Subscription: "workers", Prefetch: 1})
			if err != nil {
				t.Fatalf("Consumer: %v", err)
			}
			pub, err := cl.Publisher(ctx, mq.PublisherConfig{Topic: "orders"})
			if err != nil {
				t.Fatalf("Publisher: %v", err)
			}
			if err := pub.Publish(ctx, &mq.Message{Body: []byte("held")}); err != nil {
				t.Fatalf("the publication before the large one: %v", err)
			}
			d := receiveWithin(t, cons)

			held, letGo := proxy.hold(1 << 20)
			defer letGo()
			pctx, cancel := context.WithTimeout(ctx, end.timeout)
			defer cancel()
			failed := make(chan error, 1)
			go func() { failed <- pub.Publish(pctx, &mq.Message{Body: large}) }()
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

			if err := pub.Publish(ctx, &mq.Message{Body: []byte("next")}); err != nil {
				t.Errorf("the publication after the large one: %v", err)
			}
			if err := d.Ack(); err != nil {
				t.Errorf("Ack of a delivery from before: %v", err)
			}
			if got := b.Stats().Losses; got != 0 {
				t.Fatalf("the client lost its connection %d time(s)", got)
			}
			next := receiveWithin(t, cons)
			if got := string(next.Body[:min(len(next.Body), 16)]); got != "next" {
				t.Errorf("the consumer received %q (%d bytes), want the publication after the one that was cut", got, len(next.Body))
			}
			if err := next.Ack(); err != nil {
				t.Errorf("Ack: %v", err)
			}
		})
	}
}

// TestAWaitForCreditLeavesTheOthersTheirAnswersOnABroker publishes to a queue
// that stands still, with a deadline of a minute and with short ones.
//
// RabbitMQ grants a sending link 170 credits, and no more until it has confirmed
// some of what they carried. A publication whose deadline passes there has sent
// nothing. The sink took it for one that was cut and replaced the link, and the
// second such publication detached the first link before its answers came: none
// of the 100 patient ones heard that RabbitMQ has their message.
func TestAWaitForCreditLeavesTheOthersTheirAnswersOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	for _, kind := range []string{"quorum", "classic"} {
		t.Run(kind, func(t *testing.T) {
			prefix := "iqmq-test-credit-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
			queue := undecodableQueue(t, container, prefix, kind)
			b, err := rmq10.OpenBackend(t.Context(), rmq10.Config{
				Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
				InsecurePlainSASL: true, Prefix: prefix,
			})
			if err != nil {
				t.Fatalf("OpenBackend: %v", err)
			}
			cl := mq.NewClient(b)
			defer func() { _ = cl.Close() }()
			pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: "orders"})
			if err != nil {
				t.Fatalf("Publisher: %v", err)
			}
			publish := func(within time.Duration) error {
				ctx, cancel := context.WithTimeout(t.Context(), within)
				defer cancel()
				return pub.Publish(ctx, &mq.Message{Body: []byte("x")})
			}
			if err := publish(10 * time.Second); err != nil {
				t.Fatalf("the first publication: %v", err)
			}

			process := func(do string) {
				docker(t, container, "rabbitmqctl", "eval", `{ok, Q} = rabbit_amqqueue:lookup(rabbit_misc:r(<<"/">>, queue, <<"`+queue+`">>)),
					ok = sys:`+do+`(case amqqueue:get_pid(Q) of {Name, _} -> whereis(Name); Pid -> Pid end).`)
			}
			process("suspend")
			resume := sync.OnceFunc(func() { process("resume") })
			defer resume()
			const callers = 100
			patient := make(chan error, callers)
			for range callers {
				go func() { patient <- publish(time.Minute) }()
			}
			var noCredit atomic.Int64
			for range 6 {
				var hurried sync.WaitGroup
				for range callers {
					hurried.Go(func() {
						if mq.CodeOf(publish(300*time.Millisecond)) == mq.CodeResourceExhausted {
							noCredit.Add(1)
						}
					})
				}
				hurried.Wait()
			}
			resume()
			failed, last := 0, error(nil)
			for range callers {
				if err := <-patient; err != nil {
					failed, last = failed+1, err
				}
			}
			if failed > 0 {
				t.Errorf("%d of %d publications with a deadline of a minute failed after a stall of 2 s, the last with: %v",
					failed, callers, last)
			}
			if noCredit.Load() == 0 {
				t.Error("no publication with a short deadline waited for credit")
			}
			if n := b.Stats().Losses; n > 0 {
				t.Errorf("the client lost its connection %d time(s)", n)
			}
		})
	}
}

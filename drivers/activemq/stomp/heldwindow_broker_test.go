package stomp_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gostomp "github.com/go-stomp/stomp/v3"

	mq "github.com/iqhive/iqmq"
	stomp "github.com/iqhive/iqmq/drivers/activemq/stomp"
	"github.com/iqhive/iqmq/testkit"
)

// TestAWindowOfUndecodableDeliveriesOnABroker publishes more undecodable
// messages than a consumer's window holds, and then a good one, to a real
// Artemis, for windows of several sizes.
//
// With a dead-letter topic the consumer reaches the good one. With none it
// cannot, and the question is whether the driver's sum meets the broker's: a
// fetch that ends says it is no higher, and a broker that has sent nothing
// more half a second later that it is no lower. Every message is still there
// for the next consumer.
func TestAWindowOfUndecodableDeliveriesOnABroker(t *testing.T) {
	base, ok := brokersAt(t)["artemis"]
	if !ok {
		t.Skip("set IQMQ_ARTEMIS_ADDR and IQMQ_ARTEMIS_AUTOCREATE=1 to run this against Artemis, whose window is the question")
	}
	for _, tc := range []struct {
		name         string
		window, body int
		messages     int
		deadLetter   string
	}{
		{"small bodies", 4 << 10, 9, 40, ""},
		{"64 KiB", 64 << 10, 1000, 100, ""},
		{"bodies over 100 KiB", 300_000, 150_000, 6, ""},
		{"one message over the window", 1, 9, 3, ""},
		{"a dead-letter topic", 4 << 10, 9, 40, "poison"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			cfg := base
			cfg.Prefix += strings.ReplaceAll(tc.name, " ", "-") + "."
			cfg.ConsumerWindow = 1 << 20
			cfg.Metadata = mq.MetadataNativeStrict
			need := testkit.Need{Topic: "orders", Subscriptions: []string{"workers"}, DeadLetterTopic: "poison"}
			if err := stomp.Provision(ctx, cfg, need); err != nil {
				t.Fatalf("Provision: %v", err)
			}
			plain := collisionBackend(ctx, t, cfg)
			poison := string(poisonBody) + strings.Repeat("x", tc.body-len(poisonBody))
			for range tc.messages {
				publishTo(ctx, t, plain, "orders", poison)
			}
			cfg.Metadata, cfg.ConsumerWindow = mq.MetadataPortableEnvelope, tc.window
			cfg.DeadLetterTopic = tc.deadLetter
			b := collisionBackend(ctx, t, cfg)
			publishTo(ctx, t, b, "orders", "fine")

			src := sourceOn(ctx, t, b, "orders", 200)
			if tc.deadLetter != "" {
				if d := fetchAll(ctx, t, src, 1); len(d) != 1 || string(d[0].Message.Body) != "fine" {
					t.Fatalf("the source handed out %v, want the good message", d)
				}
				if got := len(fetchAll(ctx, t, sourceOn(ctx, t, plain, "poison", 200), tc.messages)); got != tc.messages {
					t.Errorf("%d copies are at the dead-letter topic, want %d", got, tc.messages)
				}
				return
			}
			_, err := src.Fetch(ctx, make([]mq.DriverDelivery, 1))
			saysTheWindowIsHeld(t, "the fetch", err, "Config.DeadLetterTopic")
			if h := b.Health(); h.State != mq.HealthDegraded {
				t.Errorf("health is %v, want degraded", h.State)
			}
			held := src.Undecodable()
			time.Sleep(500 * time.Millisecond)
			if n := src.Undecodable(); n != held {
				t.Errorf("the broker sent %d more after the driver said it would send none", n-held)
			}
			t.Logf("a window of %d octets held %d messages", tc.window, held)
			if err := src.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
			if h := b.Health(); h.State != mq.HealthReady {
				t.Errorf("health is %v (%v) after the source closed, want ready", h.State, h.Err)
			}
			if got := len(fetchAll(ctx, t, sourceOn(ctx, t, plain, "orders", 200), tc.messages+1)); got != tc.messages+1 {
				t.Errorf("the next consumer received %d messages, want all %d", got, tc.messages+1)
			}
		})
	}
}

// TestUndecodableAMQPPublicationsOnABroker publishes AMQP 1.0 messages with
// message-ids of their producer's own to a real Classic, which lets no STOMP
// consumer acknowledge or reject one.
//
// Once they hold the consumer's whole window the fetch says why nothing more
// comes, with a dead-letter topic or without. Nothing is copied there, nothing
// is lost, and the remedy the error names is one: an AMQP 1.0 consumer of the
// queue receives them all and settles them.
func TestUndecodableAMQPPublicationsOnABroker(t *testing.T) {
	const prefetch, messages = 8, 20
	for _, tc := range []struct {
		name       string
		deadLetter string
		decodable  bool
		remedy     string
	}{
		{"no dead-letter topic", "", false, "Config.DeadLetterTopic does not help"},
		{"a dead-letter topic", "poison", false, "Config.DeadLetterTopic does not help"},
		{"decodable", "poison", true, "drivers/activemq"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			cfg, amqp := classicWithAMQP(ctx, t, tc.name)
			cfg.DeadLetterTopic = tc.deadLetter
			b := collisionBackend(ctx, t, cfg)
			src := sourceOn(ctx, t, b, "orders", prefetch)
			sent := make([]string, messages)
			for i := range sent {
				sent[i] = amqpMessage(strconv.Itoa(i), fmt.Sprintf("n=%d;", i), tc.decodable)
			}
			amqpPublish(t, amqp, cfg, sent)
			if tc.decodable {
				for _, d := range fetchAll(ctx, t, src, prefetch) {
					if err := src.Settler().Ack(ctx, &d); !errors.Is(err, mq.ErrUnsupported) {
						t.Fatalf("Ack of a message Classic will not settle: %v, want ErrUnsupported", err)
					}
				}
			}
			_, err := src.Fetch(ctx, make([]mq.DriverDelivery, 1))
			saysTheWindowIsHeld(t, "the fetch", err, tc.remedy)
			saysTheWindowIsHeld(t, "health", b.Health().Err, fmt.Sprintf("%d ", prefetch))
			if err := src.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
			requireAllInTheQueue(t, amqp, cfg, messages)
		})
	}
}

// TestMessagesThatShareAnIDStayInTheQueueOnABroker gives a real Classic batches
// of AMQP 1.0 messages, each batch under one message-id and one creation-time,
// with some of each undecodable. Two consumers with a dead-letter topic share
// the queue, and each starts again whenever its window is held.
//
// Neither can settle any of them, so all are in the queue afterwards. A STOMP
// client can take the undecodable ones out by message-id and time, with an
// `ack:auto` subscription and a selector, and this is why the driver does not:
// others of the batch went with them, to the dead-letter topic and to no
// consumer.
func TestMessagesThatShareAnIDStayInTheQueueOnABroker(t *testing.T) {
	const batches, batch, restarts, prefetch = 6, 10, 4, 8
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cfg, amqp := classicWithAMQP(ctx, t, "shared")
	sent := make([]string, batches*batch)
	for i := range sent {
		id := fmt.Sprintf("batch-%d", i/batch)
		sent[i] = amqpMessage(id, fmt.Sprintf("n=%d;", i), i%5 != 0)
	}
	amqpPublish(t, amqp, cfg, sent)
	var consumers sync.WaitGroup
	for range 2 {
		b := collisionBackend(ctx, t, cfg)
		consumers.Go(func() {
			for range restarts {
				src, err := b.OpenSource(ctx, mq.SourceConfig{Topic: "orders", Subscription: "workers", Prefetch: prefetch})
				if err != nil {
					t.Errorf("OpenSource: %v", err)
					return
				}
				for err == nil {
					got := make([]mq.DriverDelivery, prefetch)
					var n int
					n, err = src.Fetch(ctx, got)
					for i := range got[:n] {
						if err := src.Settler().Ack(ctx, &got[i]); !errors.Is(err, mq.ErrUnsupported) {
							t.Errorf("Ack of a message Classic will not settle: %v, want ErrUnsupported", err)
						}
					}
				}
				if mq.CodeOf(err) != mq.CodeResourceExhausted {
					t.Errorf("the fetch returned %v, want ResourceExhausted", err)
				}
				if err := src.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}
		})
	}
	consumers.Wait()
	requireAllInTheQueue(t, amqp, cfg, len(sent))
}

// TestNoMessageIsLostWhenAConnectionDropsOnABroker has a handler ask again for
// an AMQP 1.0 message that shares the message-id and creation-time of an
// undecodable one, on a real Classic, and drops a connection as the broker
// writes that message for the second time: the source's, or the client's own,
// which dead-letter copies go over.
//
// The handler gets it again, and every message is in the queue afterwards. With
// the undecodable one taken out by message-id and time (see the test above) at
// that requeue, the handler's message was taken too. Classic acknowledges a
// message as it sends it to such a subscription, so with either connection gone
// it was nowhere.
func TestNoMessageIsLostWhenAConnectionDropsOnABroker(t *testing.T) {
	for _, tc := range []struct {
		name string
		// itsOwn says whether to drop the connection the message is on, rather
		// than every other.
		itsOwn bool
	}{{"the source's connection", true}, {"the client's connection", false}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			cfg, amqp := classicWithAMQP(ctx, t, tc.name)
			sent := []string{
				amqpMessage("order-17", "undecodable", false),
				amqpMessage("order-17", "asked for again", true),
				amqpMessage("order-18", "last", true),
			}
			amqpPublish(t, amqp, cfg, sent)
			proxied := cfg
			proxied.Addrs = []string{droppingProxy(t, cfg.Addrs[0], "asked for again", 2, tc.itsOwn)}
			src := sourceOn(ctx, t, collisionBackend(ctx, t, proxied), "orders", len(sent))
			// fetch is the message, past the last one and past an error that
			// says to try again.
			fetch := func() mq.DriverDelivery {
				for {
					got := make([]mq.DriverDelivery, 1)
					n, err := src.Fetch(ctx, got)
					if err != nil && !mq.IsRetryable(err) {
						t.Fatalf("Fetch: %v", err)
					}
					if n == 1 && string(got[0].Message.Body) == "asked for again" {
						return got[0]
					}
				}
			}
			d := fetch()
			if err := src.Settler().Nack(ctx, &d, mq.NackOptions{Action: mq.NackActionRequeue}); err != nil {
				t.Errorf("the requeue: %v", err)
			}
			fetch()
			if err := src.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
			requireAllInTheQueue(t, amqp, cfg, len(sent))
		})
	}
}

// droppingProxy is the address of a TCP proxy for target. The nth time target
// writes text, the proxy drops the connection it is on, and text with it, or
// else every other connection, and then takes no new one for half a second.
func droppingProxy(t *testing.T, target, text string, nth int32, itsOwn bool) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	var (
		mu     sync.Mutex
		conns  = map[net.Conn]bool{}
		writes atomic.Int32
		closed atomic.Bool
	)
	dropAll := func(but net.Conn) {
		mu.Lock()
		defer mu.Unlock()
		for c := range conns {
			if c != but {
				_ = c.Close()
			}
		}
	}
	t.Cleanup(func() { _ = ln.Close(); dropAll(nil) })
	serve := func(client net.Conn) {
		defer func() { _ = client.Close() }()
		broker, err := net.Dial("tcp", target)
		if err != nil || closed.Load() {
			return
		}
		defer func() { _ = broker.Close() }()
		mu.Lock()
		conns[client] = true
		mu.Unlock()
		go func() { _, _ = io.Copy(broker, client); _ = broker.Close() }()
		chunk := make([]byte, 64<<10)
		for {
			n, err := broker.Read(chunk)
			if bytes.Contains(chunk[:n], []byte(text)) && writes.Add(1) == nth {
				if itsOwn {
					return
				}
				closed.Store(true)
				time.AfterFunc(500*time.Millisecond, func() { closed.Store(false) })
				dropAll(client)
			}
			if _, werr := client.Write(chunk[:n]); err != nil || werr != nil {
				return
			}
		}
	}
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			go serve(client)
		}
	}()
	return ln.Addr().String()
}

// classicWithAMQP provisions the topics "orders" and "poison" for one test on a
// real Classic, and returns a configuration that dead-letters to the second,
// with the broker's AMQP 1.0 endpoint. It skips a test that has neither.
func classicWithAMQP(ctx context.Context, t *testing.T, name string) (cfg stomp.Config, amqp string) {
	t.Helper()
	cfg, ok := brokersAt(t)["classic"]
	amqp = os.Getenv("IQMQ_ACTIVEMQ_CLASSIC_AMQP_ADDR")
	if !ok || amqp == "" {
		t.Skip("set IQMQ_ACTIVEMQ_CLASSIC_ADDR and IQMQ_ACTIVEMQ_CLASSIC_AMQP_ADDR, its AMQP 1.0 endpoint, to run this " +
			"against ActiveMQ Classic; what becomes of an AMQP publication is the question")
	}
	cfg.Prefix += strings.NewReplacer(" ", "-", "'", "").Replace(name) + "."
	cfg.DeadLetterTopic = "poison"
	need := testkit.Need{Topic: "orders", Subscriptions: []string{"workers"}, DeadLetterTopic: "poison"}
	if err := stomp.Provision(ctx, cfg, need); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	return cfg, amqp
}

// requireAllInTheQueue has an AMQP 1.0 consumer take what is in the queue of
// "orders", and requires want messages that each have a text of their own. The
// dead-letter topic must have no copy of any, and the queue nothing left.
func requireAllInTheQueue(t *testing.T, amqp string, cfg stomp.Config, want int) {
	t.Helper()
	texts := map[string]bool{}
	got := amqpConsume(t, amqp, cfg)
	for _, m := range got {
		texts[m] = true
	}
	if len(got) != want || len(texts) != want {
		t.Errorf("an AMQP 1.0 consumer received %d messages, %d of them different, want all %d", len(got), len(texts), want)
	}
	if left := emptied(t, cfg, "orders", 1); len(left) != 0 {
		t.Errorf("the queue holds %q after an AMQP 1.0 consumer accepted what it was sent", left)
	}
	if copies := emptied(t, cfg, "poison", 1); len(copies) != 0 {
		t.Errorf("the dead-letter topic has %q, want no copy of a message that is still in the queue", copies)
	}
}

// sourceOn opens a source on topic for the subscription "workers".
func sourceOn(ctx context.Context, t *testing.T, b *stomp.Backend, topic string, prefetch int) *stomp.Source {
	t.Helper()
	src, err := b.OpenSource(ctx, mq.SourceConfig{Topic: topic, Subscription: "workers", Prefetch: prefetch})
	if err != nil {
		t.Fatalf("OpenSource(%s): %v", topic, err)
	}
	t.Cleanup(func() { _ = src.Close() })
	return src.(*stomp.Source)
}

// emptied takes up to n messages out of topic's queue with no driver between,
// and returns their bodies, or fewer once none has come for half a second.
func emptied(t *testing.T, cfg stomp.Config, topic string, n int) []string {
	t.Helper()
	conn, err := gostomp.Dial("tcp", cfg.Addrs[0], gostomp.ConnOpt.Login(cfg.Login, string(cfg.Passcode)))
	if err != nil {
		t.Fatalf("dialling the broker: %v", err)
	}
	defer func() { _ = conn.Disconnect() }()
	_, consume := destinations(t, cfg, topic, "workers")
	sub, err := conn.Subscribe(consume, gostomp.AckAuto)
	if err != nil {
		t.Fatalf("subscribing to %s: %v", consume, err)
	}
	var out []string
	for len(out) < n {
		select {
		case m := <-sub.C:
			if m == nil || m.Err != nil {
				t.Fatalf("reading %s: %v", consume, m)
			}
			out = append(out, string(m.Body))
		case <-time.After(500 * time.Millisecond):
			return out
		}
	}
	return out
}

// amqpPublish has an AMQP 1.0 producer send messages, as [amqpMessage] encodes
// them, to the topic "orders" of cfg, each once the broker has taken the last.
func amqpPublish(t *testing.T, endpoint string, cfg stomp.Config, messages []string) {
	t.Helper()
	topic, _ := destinations(t, cfg, "orders", "workers")
	c := amqpDial(t, endpoint)
	c.attach(false, "topic://"+strings.TrimPrefix(topic, "/topic/"))
	c.until(amqpFlow)
	for i, m := range messages {
		id := amqpUint(i)
		c.send(0, amqpDescribed(amqpTransfer, amqpList(amqpZero, id, "\xa0\x04"+id[1:], amqpZero, amqpNo, amqpNo))+
			amqpDescribed(0x70, amqpList(amqpYes))+m)
		c.until(amqpDisposition)
	}
	c.close()
}

// amqpConsume has an AMQP 1.0 consumer take what the queue of "orders" holds
// until nothing has come for half a second. It accepts every message and
// returns what follows each one's properties section, which is its body.
func amqpConsume(t *testing.T, endpoint string, cfg stomp.Config) []string {
	t.Helper()
	_, queue := destinations(t, cfg, "orders", "workers")
	c := amqpDial(t, endpoint)
	c.attach(true, "queue://"+strings.TrimPrefix(queue, "/queue/"))
	c.until(amqpAttach)
	window := amqpUint(2048)
	c.send(0, amqpDescribed(amqpFlow, amqpList(amqpZero, window, amqpZero, window, amqpZero, amqpZero, amqpUint(1000))))
	var got []string
	for frame := c.next(500 * time.Millisecond); frame != nil; frame = c.next(500 * time.Millisecond) {
		if len(frame) > 2 && frame[2] == amqpTransfer {
			body := regexp.MustCompile(`(?s)\x00\x53[\x75\x77].*$`).Find(frame)
			got = append(got, string(body))
		}
	}
	if len(got) > 0 {
		c.send(0, amqpDescribed(amqpDisposition,
			amqpList(amqpYes, amqpZero, amqpUint(len(got)-1), amqpYes, amqpDescribed(0x24, amqpList()))))
	}
	c.close()
	return got
}

// amqpPeer is a session on a bare AMQP 1.0 connection, for what this module's
// driver cannot do: publish as an AMQP producer does, and settle what Classic
// lets no STOMP consumer settle.
type amqpPeer struct {
	t    *testing.T
	conn net.Conn
}

// amqpDial opens a session at endpoint.
func amqpDial(t *testing.T, endpoint string) amqpPeer {
	t.Helper()
	conn, err := net.DialTimeout("tcp", endpoint, amqpPatience)
	if err != nil {
		t.Fatalf("dialling the AMQP endpoint: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	c := amqpPeer{t, conn}
	c.write("AMQP\x03\x01\x00\x00")
	c.read(8)
	c.until(0x40)
	c.send(1, amqpDescribed(0x41, amqpList("\xa3\x09ANONYMOUS")))
	c.until(0x44)
	c.write("AMQP\x00\x01\x00\x00")
	c.read(8)
	// Classic takes one connection of a container's name at a time.
	c.send(0, amqpDescribed(0x10, amqpList(amqpString(conn.LocalAddr().String()), amqpString("localhost"))))
	c.send(0, amqpDescribed(0x11, amqpList(amqpNull, amqpZero, amqpUint(2048), amqpUint(2048))))
	return c
}

// attach asks for a link that receives from address, or sends to it.
func (c amqpPeer) attach(receiver bool, address string) {
	c.t.Helper()
	role, source, target := amqpNo, "test", address
	if receiver {
		role, source, target = amqpYes, address, "test"
	}
	c.send(0, amqpDescribed(amqpAttach, amqpList(amqpString("link"), amqpZero, role, amqpNull, amqpNull,
		amqpDescribed(0x28, amqpList(amqpString(source))), amqpDescribed(0x29, amqpList(amqpString(target))),
		amqpNull, amqpNull, amqpZero)))
}

// close ends the connection, and returns once the broker has.
func (c amqpPeer) close() {
	c.t.Helper()
	c.send(0, amqpDescribed(amqpClose, amqpList()))
	c.until(amqpClose)
	_ = c.conn.Close()
}

func (c amqpPeer) write(b string) {
	c.t.Helper()
	_ = c.conn.SetWriteDeadline(time.Now().Add(amqpPatience))
	if _, err := io.WriteString(c.conn, b); err != nil {
		c.t.Fatalf("writing to the AMQP endpoint: %v", err)
	}
}

func (c amqpPeer) read(n int) []byte {
	c.t.Helper()
	b := make([]byte, n)
	_ = c.conn.SetReadDeadline(time.Now().Add(amqpPatience))
	if _, err := io.ReadFull(c.conn, b); err != nil {
		c.t.Fatalf("reading from the AMQP endpoint: %v", err)
	}
	return b
}

// send writes one frame of kind 0, AMQP, or 1, SASL.
func (c amqpPeer) send(kind byte, body string) {
	c.t.Helper()
	head := binary.BigEndian.AppendUint32(nil, uint32(len(body)+8))
	c.write(string(append(head, 2, kind, 0, 0)) + body)
}

// next is the body of the next frame, empty for one that keeps the connection
// alive, or nil when none starts within d.
func (c amqpPeer) next(d time.Duration) []byte {
	c.t.Helper()
	head := make([]byte, 8)
	_ = c.conn.SetReadDeadline(time.Now().Add(d))
	switch _, err := io.ReadFull(c.conn, head[:1]); {
	case errors.Is(err, os.ErrDeadlineExceeded):
		return nil
	case err != nil:
		c.t.Fatalf("reading from the AMQP endpoint: %v", err)
	}
	copy(head[1:], c.read(len(head)-1))
	return c.read(int(binary.BigEndian.Uint32(head)) - len(head))
}

// until reads frames up to the first that carries performative want.
func (c amqpPeer) until(want byte) {
	c.t.Helper()
	for {
		body := c.next(amqpPatience)
		switch {
		case body == nil:
			c.t.Fatalf("the AMQP endpoint sent no performative %#x in %v", want, amqpPatience)
		case len(body) < 3:
		case body[2] == want:
			return
		case body[2] >= amqpDetach:
			c.t.Fatalf("the broker ended the AMQP conversation: %q", bytes.ToValidUTF8(body, []byte("?")))
		}
	}
}

// amqpPatience is how long the AMQP endpoint has for one answer.
const amqpPatience = 30 * time.Second

// The AMQP 1.0 performatives these tests name, and values with a code of their
// own.
const (
	amqpAttach, amqpFlow, amqpTransfer, amqpDisposition = 0x12, 0x13, 0x14, 0x15
	amqpDetach, amqpClose                               = 0x16, 0x18
	amqpNull, amqpYes, amqpNo, amqpZero                 = "\x40", "\x41", "\x42", "\x43"
)

// amqpMessage is a message with message-id id, a creation-time that is the same
// for all of them, and text for a body: bytes, or a list, which iqmq has no
// field for and cannot decode.
func amqpMessage(id, text string, decodable bool) string {
	created := "\x83" + string(binary.BigEndian.AppendUint64(nil, 1798145798036))
	properties := amqpDescribed(0x73, amqpList(amqpString(id), amqpNull, amqpNull, amqpNull, amqpNull, amqpNull, amqpNull,
		amqpNull, amqpNull, created))
	if decodable {
		return properties + amqpData(text)
	}
	return properties + amqpDescribed(0x77, amqpList(amqpString(text)))
}

// amqpData is body, up to 255 octets of it, as an AMQP 1.0 data section.
func amqpData(body string) string {
	return amqpDescribed(0x75, "\xa0"+string([]byte{byte(len(body))})+body)
}

// amqpDescribed is value as an AMQP 1.0 described type.
func amqpDescribed(code byte, value string) string { return "\x00\x53" + string([]byte{code}) + value }

// amqpString is s, up to 255 octets of it, as an AMQP 1.0 string.
func amqpString(s string) string { return "\xa1" + string([]byte{byte(len(s))}) + s }

// amqpUint is n as an AMQP 1.0 uint of four octets.
func amqpUint(n int) string {
	return "\x70" + string(binary.BigEndian.AppendUint32(nil, uint32(n)))
}

// amqpList is an AMQP 1.0 list of values already encoded.
func amqpList(values ...string) string {
	body := strings.Join(values, "")
	head := binary.BigEndian.AppendUint32([]byte{0xd0}, uint32(len(body)+4))
	return string(binary.BigEndian.AppendUint32(head, uint32(len(values)))) + body
}

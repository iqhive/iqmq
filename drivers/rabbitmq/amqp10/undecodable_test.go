package amqp10_test

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	rmq10 "github.com/iqhive/iqmq/drivers/rabbitmq/amqp10"
	"github.com/iqhive/iqmq/dsn"
)

// TestAnUndecodableDeliveryStaysInTheQueueOnABroker is a delivery the
// consumer cannot decode, on RabbitMQ 4.3: an amqp-value holding an integer
// from a non-iqmq publisher (a body iqmq has no field for), and, under
// MetadataPortableEnvelope, a plain message from a NativeStrict publisher. The
// consumer hands over the message behind it, and the undecodable one is still
// in the queue for a plain AMQP 1.0 receiver to find, on a classic and on a
// quorum queue with no dead-letter exchange. With Config.DeadLetter it is in
// the queue's dead-letter queue instead.
//
// The core used to settle it `modified{undeliverable-here}`, which RabbitMQ 4
// reads as a rejection, and on a queue with no dead-letter exchange the
// message was dropped (hunt 10, kp10-2). A delivery given back any other way
// goes to the head of the queue, and this consumer gets it again at once.
//
// IQMQ_RABBITMQ_ADDR is the broker and IQMQ_RABBITMQ_CONTAINER its container,
// for `rabbitmqadmin` and `rabbitmqctl`.
func TestAnUndecodableDeliveryStaysInTheQueueOnABroker(t *testing.T) {
	addr, container := os.Getenv("IQMQ_RABBITMQ_ADDR"), os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if addr == "" || container == "" {
		t.Skip("set IQMQ_RABBITMQ_ADDR and IQMQ_RABBITMQ_CONTAINER to run this against RabbitMQ 4.3")
	}
	for i, tc := range []struct {
		name       string
		qtype      string
		envelope   bool
		deadLetter bool
	}{
		{name: "a foreign body on a classic queue", qtype: "classic"},
		{name: "a foreign body on a quorum queue", qtype: "quorum"},
		{name: "a plain message to an envelope consumer", qtype: "quorum", envelope: true},
		{name: "a foreign body with a dead-letter exchange", qtype: "quorum", deadLetter: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := "iqmq-test-undecodable-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + strconv.Itoa(i) + "."
			exchange, queue := prefix+"orders", prefix+"orders.workers"
			dlx, dlq := prefix+"dlx", prefix+"dlq"
			docker(t, container, "rabbitmqadmin", "declare", "exchange", "--name", exchange, "--type", "topic", "--durable", "true")
			docker(t, container, "rabbitmqadmin", "declare", "queue", "--name", queue, "--type", tc.qtype, "--durable", "true")
			docker(t, container, "rabbitmqadmin", "declare", "binding", "--source", exchange,
				"--destination-type", "queue", "--destination", queue, "--routing-key", "orders")
			policy := prefix + "dead-letter"
			if tc.deadLetter {
				docker(t, container, "rabbitmqadmin", "declare", "exchange", "--name", dlx, "--type", "fanout", "--durable", "true")
				docker(t, container, "rabbitmqadmin", "declare", "queue", "--name", dlq, "--type", "quorum", "--durable", "true")
				docker(t, container, "rabbitmqadmin", "declare", "binding", "--source", dlx,
					"--destination-type", "queue", "--destination", dlq, "--routing-key", "")
				docker(t, container, "rabbitmqctl", "set_policy", policy, "^"+queue+"$",
					`{"dead-letter-exchange":"`+dlx+`"}`, "--apply-to", "queues")
			}
			t.Cleanup(func() {
				if tc.deadLetter {
					docker(t, container, "rabbitmqctl", "clear_policy", policy)
					docker(t, container, "rabbitmqadmin", "delete", "queue", "--name", dlq)
					docker(t, container, "rabbitmqadmin", "delete", "exchange", "--name", dlx)
				}
				docker(t, container, "rabbitmqadmin", "delete", "queue", "--name", queue)
				docker(t, container, "rabbitmqadmin", "delete", "exchange", "--name", exchange)
			})
			ctx := t.Context()
			conn, err := amqp.Dial(ctx, "amqp://"+addr, &amqp.ConnOptions{SASLType: amqp.SASLTypePlain("guest", "guest")})
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer func() { _ = conn.Close() }()
			sess, err := conn.NewSession(ctx, nil)
			if err != nil {
				t.Fatalf("session: %v", err)
			}
			cl, err := rmq10.Open(ctx, rmq10.Config{
				Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
				InsecurePlainSASL: true, Prefix: prefix, DeadLetter: tc.deadLetter,
			})
			if err != nil {
				t.Fatalf("opening a client: %v", err)
			}
			defer func() { _ = cl.Close() }()
			meta := mq.MetadataNativeStrict
			if tc.envelope {
				meta = mq.MetadataPortableEnvelope
				pub, err := cl.Publisher(ctx, mq.PublisherConfig{Topic: "orders", Metadata: mq.MetadataNativeStrict})
				if err != nil {
					t.Fatal(err)
				}
				if err := pub.Publish(ctx, &mq.Message{Body: []byte("plain")}); err != nil {
					t.Fatalf("Publish: %v", err)
				}
				_ = pub.Close()
				env, err := cl.Publisher(ctx, mq.PublisherConfig{Topic: "orders", Metadata: mq.MetadataPortableEnvelope})
				if err != nil {
					t.Fatal(err)
				}
				if err := env.Publish(ctx, &mq.Message{Body: []byte("good")}); err != nil {
					t.Fatalf("Publish: %v", err)
				}
				_ = env.Close()
			} else {
				snd, err := sess.NewSender(ctx, "/queues/"+queue, nil)
				if err != nil {
					t.Fatalf("sender: %v", err)
				}
				if err := snd.Send(ctx, &amqp.Message{Value: int64(42)}, nil); err != nil {
					t.Fatalf("sending the amqp-value message: %v", err)
				}
				if err := snd.Send(ctx, &amqp.Message{Data: [][]byte{[]byte("good")}}, nil); err != nil {
					t.Fatalf("sending the data message: %v", err)
				}
			}
			cons, err := cl.Consumer(ctx, mq.ConsumerConfig{Topic: "orders", Subscription: "workers", Metadata: meta, Prefetch: 1})
			if err != nil {
				t.Fatal(err)
			}
			rctx, rcancel := context.WithTimeout(ctx, 10*time.Second)
			ds := make([]mq.Delivery, 1)
			_, err = cons.Receive(rctx, ds)
			rcancel()
			if err != nil {
				t.Fatalf("Receive: %v; the undecodable message is ahead of the good one, so a consumer that gets it back at once receives nothing else", err)
			}
			if string(ds[0].Body) != "good" {
				t.Fatalf("received %q, want the message behind the undecodable one", ds[0].Body)
			}
			if err := ds[0].Ack(); err != nil {
				t.Fatalf("Ack: %v", err)
			}
			_ = cons.Close()

			from := queue
			if tc.deadLetter {
				from = dlq
			}
			rcv, err := sess.NewReceiver(ctx, "/queues/"+from, &amqp.ReceiverOptions{Credit: 10})
			if err != nil {
				t.Fatalf("receiver: %v", err)
			}
			wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
			m, err := rcv.Receive(wctx, nil)
			wcancel()
			if err != nil {
				t.Fatalf("the undecodable message is not in %s after the consumer gave it back (%v): RabbitMQ dropped it", from, err)
			}
			_ = rcv.AcceptMessage(ctx, m)
			switch {
			case tc.envelope && string(m.GetData()) != "plain":
				t.Fatalf("%s holds %q, want the plain message", from, m.GetData())
			case !tc.envelope && m.Value != int64(42):
				t.Fatalf("%s holds %v, want the amqp-value message", from, m.Value)
			}
		})
	}
}

// TestShortReceivesDoNotMultiplyAnUndecodableMessageOnABroker is one
// undecodable message in an otherwise idle queue and a consumer that polls with
// short timeouts, on RabbitMQ 4.3: 30 Receives of 100 ms, or 100 of 30 ms, then
// the consumer's Close. One message is left in the queue. The move to the back
// used to run under the Receive's ctx, and a Receive that ended between the
// copy and the original's settlement left both behind: the review counted 3
// and 5 messages on a quorum queue.
func TestShortReceivesDoNotMultiplyAnUndecodableMessageOnABroker(t *testing.T) {
	addr, container := os.Getenv("IQMQ_RABBITMQ_ADDR"), os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if addr == "" || container == "" {
		t.Skip("set IQMQ_RABBITMQ_ADDR and IQMQ_RABBITMQ_CONTAINER to run this against RabbitMQ 4.3")
	}
	i := 0
	for _, qtype := range []string{"quorum", "classic"} {
		for _, cycles := range []int{30, 100} {
			i++
			t.Run(qtype+"/"+strconv.Itoa(cycles), func(t *testing.T) {
				prefix := "iqmq-test-shortrecv-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + strconv.Itoa(i) + "."
				queue := undecodableQueue(t, container, prefix, qtype)
				sess := plainSession(t, addr, "guest")
				send(t, sess, queue, &amqp.Message{Value: int64(42)})
				cl, err := rmq10.Open(t.Context(), rmq10.Config{
					Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
					InsecurePlainSASL: true, Prefix: prefix,
				})
				if err != nil {
					t.Fatalf("opening a client: %v", err)
				}
				defer func() { _ = cl.Close() }()
				cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers"})
				if err != nil {
					t.Fatal(err)
				}
				per := 3 * time.Second / time.Duration(cycles)
				for range cycles {
					rctx, rcancel := context.WithTimeout(t.Context(), per)
					n, _ := cons.Receive(rctx, make([]mq.Delivery, 1))
					rcancel()
					if n != 0 {
						t.Fatal("the consumer received the undecodable message")
					}
				}
				if err := cons.Close(); err != nil {
					t.Fatalf("consumer Close: %v", err)
				}
				if left := drain(t, sess, queue); left != 1 {
					t.Fatalf("%d Receives of %v over one undecodable message left %d messages in the %s queue, want 1",
						cycles, per, left, qtype)
				}
			})
		}
	}
}

// TestAConsumerThatMayNotPublishGetsPastAnUndecodableDeliveryOnABroker is a
// consumer whose user may read its queue and not write to it, on RabbitMQ 4.3,
// classic and quorum, under Prefetch 1: an undecodable message, then a good
// one. The broker refuses the move to the back, which is final for the source:
// the delivery is settled as the core's zero rule settles it, which RabbitMQ
// reads as a rejection, so with no dead-letter exchange it is dropped, and the
// good message arrives. The fallback used to give it back to the head of the
// queue: the review's classic queue made 7,427 attempts in 5 s and never
// handed over the good message, and its quorum queue dropped the message at
// its delivery limit after 21.
func TestAConsumerThatMayNotPublishGetsPastAnUndecodableDeliveryOnABroker(t *testing.T) {
	addr, container := os.Getenv("IQMQ_RABBITMQ_ADDR"), os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if addr == "" || container == "" {
		t.Skip("set IQMQ_RABBITMQ_ADDR and IQMQ_RABBITMQ_CONTAINER to run this against RabbitMQ 4.3")
	}
	// The user may already exist from an earlier run.
	_ = exec.Command("docker", "exec", container, "rabbitmqctl", "add_user", "iqmq-reader", "iqmq-reader").Run()
	docker(t, container, "rabbitmqctl", "set_permissions", "-p", "/", "iqmq-reader", "", "", ".*")
	for i, qtype := range []string{"classic", "quorum"} {
		t.Run(qtype, func(t *testing.T) {
			prefix := "iqmq-test-readonly-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + strconv.Itoa(i) + "."
			queue := undecodableQueue(t, container, prefix, qtype)
			sess := plainSession(t, addr, "guest")
			send(t, sess, queue, &amqp.Message{Value: int64(42)})
			send(t, sess, queue, &amqp.Message{Data: [][]byte{[]byte("good")}})
			b, err := rmq10.OpenBackend(t.Context(), rmq10.Config{
				Addrs: []string{addr}, Username: "iqmq-reader", Password: dsn.Secret("iqmq-reader"),
				InsecurePlainSASL: true, Prefix: prefix,
			})
			if err != nil {
				t.Fatalf("OpenBackend: %v", err)
			}
			cl := mq.NewClient(b)
			defer func() { _ = cl.Close() }()
			cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers", Prefetch: 1})
			if err != nil {
				t.Fatal(err)
			}
			rctx, rcancel := context.WithTimeout(t.Context(), 10*time.Second)
			ds := make([]mq.Delivery, 1)
			n, err := cons.Receive(rctx, ds)
			rcancel()
			st := b.Stats()
			if n != 1 || string(ds[0].Body) != "good" {
				t.Fatalf("a consumer that may not publish received %d, %v (Undecodable %d, MovesAbandoned %d), want the good message",
					n, err, st.Undecodable, st.MovesAbandoned)
			}
			_ = ds[0].Ack()
			if st.Undecodable != 1 || st.MovesAbandoned != 1 {
				t.Fatalf("Undecodable %d, MovesAbandoned %d, want 1 and 1: one refusal is final for the source", st.Undecodable, st.MovesAbandoned)
			}
			_ = cons.Close()
			if left := drain(t, sess, queue); left != 0 {
				t.Fatalf("%d messages left in the %s queue, want 0: RabbitMQ drops the rejected delivery with no dead-letter exchange", left, qtype)
			}
		})
	}
}

// TestACopyAFullQueueRejectsIsTriedAgainOnABroker is the review's probe of a
// passing refusal, on RabbitMQ 4.3, classic queue, Prefetch 1: an undecodable
// message U1 in a queue with a `max-length` 3 `reject-publish` policy, which a
// second publisher keeps full, so RabbitMQ rejects U1's copy with
// amqp:resource-limit-exceeded. U1 is given back and tried again, and once the
// broker has given it back 20 times its next failed move drops it (the
// queue has no dead-letter exchange); if the policy is cleared first it is
// moved. Either way the good messages arrive, and a second undecodable
// message U2, after the policy is cleared, is moved and left in the queue. A
// rejected copy used to latch the source as unable to move, which dropped U1
// and every later one, U2 among them, without a try.
func TestACopyAFullQueueRejectsIsTriedAgainOnABroker(t *testing.T) {
	addr, container := os.Getenv("IQMQ_RABBITMQ_ADDR"), os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if addr == "" || container == "" {
		t.Skip("set IQMQ_RABBITMQ_ADDR and IQMQ_RABBITMQ_CONTAINER to run this against RabbitMQ 4.3")
	}
	prefix := "iqmq-test-fullqueue-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
	queue := undecodableQueue(t, container, prefix, "classic")
	policy := prefix + "full"
	t.Cleanup(func() { _ = exec.Command("docker", "exec", container, "rabbitmqctl", "clear_policy", policy).Run() })
	sess := plainSession(t, addr, "guest")
	send(t, sess, queue, &amqp.Message{Value: int64(1)})
	// The policy goes on with one message in the queue: one applied to a
	// queue over its length drops from the head.
	docker(t, container, "rabbitmqctl", "set_policy", policy, "^"+queue+"$",
		`{"max-length":3,"overflow":"reject-publish"}`, "--apply-to", "queues")
	time.Sleep(time.Second)
	flood, err := sess.NewSender(t.Context(), "/queues/"+queue, nil)
	if err != nil {
		t.Fatalf("sender: %v", err)
	}
	fctx, stopFlood := context.WithCancel(t.Context())
	flooded := make(chan struct{})
	go func() {
		defer close(flooded)
		for fctx.Err() == nil {
			_ = flood.Send(fctx, &amqp.Message{Data: [][]byte{[]byte("good")}}, nil)
		}
	}()
	defer func() {
		stopFlood()
		<-flooded
	}()
	b, err := rmq10.OpenBackend(t.Context(), rmq10.Config{
		Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
		InsecurePlainSASL: true, Prefix: prefix,
	})
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	cl := mq.NewClient(b)
	defer func() { _ = cl.Close() }()
	cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers", Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	receive := func(within time.Duration) int {
		rctx, rcancel := context.WithTimeout(t.Context(), within)
		defer rcancel()
		ds := make([]mq.Delivery, 1)
		n, _ := cons.Receive(rctx, ds)
		if n == 1 {
			_ = ds[0].Ack()
		}
		return n
	}
	// A rejected copy hands U1 back, so a second Undecodable is the sign.
	for until := time.Now().Add(10 * time.Second); b.Stats().Undecodable < 2 && time.Now().Before(until); {
		receive(100 * time.Millisecond)
	}
	stopFlood()
	<-flooded
	if st := b.Stats(); st.Undecodable < 2 {
		t.Fatalf("no copy was rejected in 10 s on a full reject-publish queue (Undecodable %d), so the test proves nothing", st.Undecodable)
	}
	docker(t, container, "rabbitmqctl", "clear_policy", policy)
	time.Sleep(time.Second)
	goods := 0
	for receive(2*time.Second) == 1 {
		goods++
	}
	if goods == 0 {
		t.Fatal("no good message arrived once the policy was cleared: the undecodable one is still at the head")
	}
	send(t, sess, queue, &amqp.Message{Value: int64(2)})
	if receive(time.Second) != 0 {
		t.Fatal("the consumer received a good message after the queue was drained")
	}
	st := b.Stats()
	if err := cons.Close(); err != nil {
		t.Fatalf("consumer Close: %v", err)
	}
	left := map[any]int{}
	rcv, err := sess.NewReceiver(t.Context(), "/queues/"+queue, &amqp.ReceiverOptions{Credit: 100})
	if err != nil {
		t.Fatalf("receiver: %v", err)
	}
	for {
		wctx, wcancel := context.WithTimeout(t.Context(), 2*time.Second)
		m, err := rcv.Receive(wctx, nil)
		wcancel()
		if err != nil {
			break
		}
		if m.Value != nil {
			left[m.Value]++
		}
		_ = rcv.AcceptMessage(t.Context(), m)
	}
	if left[int64(2)] != 1 || uint64(left[int64(1)])+st.MovesAbandoned != 1 || len(left) > 2 {
		t.Fatalf("undecodable messages left in the queue: %v (Stats %+v), want U2 once, and U1 once unless the bound "+
			"gave up on it: a copy a full queue rejected is tried again, and does not stop the source moving", left, st)
	}
}

// TestAQueueThatStaysFullDoesNotStallTheConsumerOnABroker is the review's
// probe of a full queue that does not empty on its own, on RabbitMQ 4.3: an
// undecodable message U1 heads a classic queue with a `max-length` 3
// `reject-publish` policy, a publisher floods it for 2 s and stops, and a
// Prefetch 1 consumer receives. Taking U1 frees the place the publisher fills,
// so U1's copy is rejected and U1 comes back to the head as the only delivery
// this consumer gets. The review measured 16,275 rejected moves and no good
// message in 6 s. After 20 such rounds, counted by U1's delivery count, U1 is
// settled as the core's default settles it (dropped: the queue has no
// dead-letter exchange), and every good message the publisher got into the
// queue arrives.
func TestAQueueThatStaysFullDoesNotStallTheConsumerOnABroker(t *testing.T) {
	addr, container := os.Getenv("IQMQ_RABBITMQ_ADDR"), os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if addr == "" || container == "" {
		t.Skip("set IQMQ_RABBITMQ_ADDR and IQMQ_RABBITMQ_CONTAINER to run this against RabbitMQ 4.3")
	}
	prefix := "iqmq-test-staysfull-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
	queue := undecodableQueue(t, container, prefix, "classic")
	policy := prefix + "full"
	t.Cleanup(func() { _ = exec.Command("docker", "exec", container, "rabbitmqctl", "clear_policy", policy).Run() })
	sess := plainSession(t, addr, "guest")
	send(t, sess, queue, &amqp.Message{Value: int64(1)})
	// The policy goes on with one message in the queue: one applied to a
	// queue over its length drops from the head.
	docker(t, container, "rabbitmqctl", "set_policy", policy, "^"+queue+"$",
		`{"max-length":3,"overflow":"reject-publish"}`, "--apply-to", "queues")
	time.Sleep(time.Second)
	b, err := rmq10.OpenBackend(t.Context(), rmq10.Config{
		Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
		InsecurePlainSASL: true, Prefix: prefix,
	})
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	cl := mq.NewClient(b)
	defer func() { _ = cl.Close() }()
	cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{Topic: "orders", Subscription: "workers", Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	flood, err := sess.NewSender(t.Context(), "/queues/"+queue, nil)
	if err != nil {
		t.Fatalf("sender: %v", err)
	}
	fctx, stopFlood := context.WithTimeout(t.Context(), 2*time.Second)
	defer stopFlood()
	published := make(chan int, 1)
	go func() {
		n := 0
		for fctx.Err() == nil {
			if flood.Send(fctx, &amqp.Message{Data: [][]byte{[]byte("good")}}, nil) == nil {
				n++
			}
		}
		published <- n
	}()
	goods := 0
	until := time.Now().Add(10 * time.Second)
	pub := -1
	for time.Now().Before(until) && (pub < 0 || goods < pub) {
		select {
		case pub = <-published:
		default:
		}
		rctx, rcancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		ds := make([]mq.Delivery, 1)
		if n, _ := cons.Receive(rctx, ds); n == 1 {
			if string(ds[0].Body) != "good" {
				t.Fatalf("received %q", ds[0].Body)
			}
			goods++
			_ = ds[0].Ack()
		}
		rcancel()
	}
	if pub < 0 {
		pub = <-published
	}
	// Whatever else got in arrives once the queue is quiet.
	for {
		rctx, rcancel := context.WithTimeout(t.Context(), time.Second)
		ds := make([]mq.Delivery, 1)
		n, _ := cons.Receive(rctx, ds)
		rcancel()
		if n == 0 {
			break
		}
		goods++
		_ = ds[0].Ack()
	}
	st := b.Stats()
	// A Send the flood's own deadline cut can still have been accepted, so
	// the count of what got in is a floor.
	if goods < pub || pub == 0 {
		t.Fatalf("%d good messages published, %d received in 10 s (Undecodable %d, MovesAbandoned %d): "+
			"the consumer stalled behind the undecodable message", pub, goods, st.Undecodable, st.MovesAbandoned)
	}
	if st.MovesAbandoned != 1 || st.Undecodable < 2 || st.Undecodable > 25 {
		t.Fatalf("Undecodable %d, MovesAbandoned %d, want about 21 rounds and one delivery given up on",
			st.Undecodable, st.MovesAbandoned)
	}
	if err := cons.Close(); err != nil {
		t.Fatalf("consumer Close: %v", err)
	}
	if left := drain(t, sess, queue); left != 0 {
		t.Fatalf("%d messages left in the queue, want 0: the undecodable one is dropped with no dead-letter exchange", left)
	}
}

// TestAnUndecodableMoveDoesNotRouteByTheCCOnABroker is a delivery the consumer
// cannot decode that its producer sent with sender-selected distribution, a
// list of more routing keys: RabbitMQ's `x-cc` annotation over AMQP 1.0, and
// the `CC` header over AMQP 0-9-1 (here through the management API). RabbitMQ
// keeps it on the delivery. The move to the back of the queue copied every
// annotation but a few, and RabbitMQ routed each copy to the CC key as well, on
// the default exchange: one publication put about 1,600 copies a second in the
// queue the key names, at broker round-trip speed and without end (hunt 11,
// ra11-2, measured on 4.3.5).
//
// The move is the shared core's, so a GOWORK=off build against a drivers/amqp10
// release from before the fix skips this.
func TestAnUndecodableMoveDoesNotRouteByTheCCOnABroker(t *testing.T) {
	addr, container := os.Getenv("IQMQ_RABBITMQ_ADDR"), os.Getenv("IQMQ_RABBITMQ_CONTAINER")
	if addr == "" || container == "" {
		t.Skip("set IQMQ_RABBITMQ_ADDR and IQMQ_RABBITMQ_CONTAINER to run this against RabbitMQ 4.3")
	}
	if v, old := driversAMQP10Before(t, "v1.1.5"); old {
		t.Skipf("drivers/amqp10 %s moves a delivery with its x-cc annotation; the fix is in v1.1.5", v)
	}
	for i, tc := range []struct {
		name    string
		publish func(t *testing.T, exchange, audit string)
	}{
		{"an x-cc annotation over AMQP 1.0", func(t *testing.T, exchange, audit string) {
			snd, err := plainSession(t, addr, "guest").NewSender(t.Context(), "/exchanges/"+exchange+"/orders", nil)
			if err != nil {
				t.Fatalf("sender: %v", err)
			}
			defer func() { _ = snd.Close(t.Context()) }()
			if err := snd.Send(t.Context(), &amqp.Message{
				Annotations: amqp.Annotations{"x-cc": []any{audit}},
				Data:        [][]byte{[]byte("plain, not an envelope")},
			}, nil); err != nil {
				t.Fatalf("send: %v", err)
			}
		}},
		{"a CC header over AMQP 0-9-1", func(t *testing.T, exchange, audit string) {
			docker(t, container, "rabbitmqadmin", "publish", "message", "--exchange", exchange,
				"--routing-key", "orders", "--payload", "plain, not an envelope",
				"--properties", `{"headers":{"CC":["`+audit+`"]}}`)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := "iqmq-test-undecodable-cc-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + strconv.Itoa(i) + "."
			undecodableQueue(t, container, prefix, "classic")
			audit := prefix + "audit"
			docker(t, container, "rabbitmqadmin", "declare", "queue", "--name", audit, "--type", "classic", "--durable", "true")
			t.Cleanup(func() { docker(t, container, "rabbitmqadmin", "delete", "queue", "--name", audit) })
			tc.publish(t, prefix+"orders", audit)
			cl, err := rmq10.Open(t.Context(), rmq10.Config{
				Addrs: []string{addr}, Username: "guest", Password: dsn.Secret("guest"),
				InsecurePlainSASL: true, Prefix: prefix,
			})
			if err != nil {
				t.Fatalf("opening a client: %v", err)
			}
			t.Cleanup(func() { _ = cl.Close() })
			cons, err := cl.Consumer(t.Context(), mq.ConsumerConfig{
				Topic: "orders", Subscription: "workers", Metadata: mq.MetadataPortableEnvelope, Prefetch: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			n, _ := cons.Receive(ctx, make([]mq.Delivery, 1))
			cancel()
			_ = cons.Close()
			if n != 0 {
				t.Fatalf("Receive handed over %d deliveries, want none: the consumer cannot decode the message", n)
			}
			sess := plainSession(t, addr, "guest")
			if copies := drain(t, sess, audit); copies != 0 {
				t.Errorf("one undecodable message put %d copies in the queue its CC names within 2 s, want 0", copies)
			}
			if left := drain(t, sess, prefix+"orders.workers"); left != 1 {
				t.Errorf("%d messages left in the queue, want the undecodable one", left)
			}
		})
	}
}

// undecodableQueue declares the exchange, queue and binding a test's prefix
// names and removes them when the test ends, and returns the queue.
func undecodableQueue(t *testing.T, container, prefix, qtype string) string {
	t.Helper()
	exchange, queue := prefix+"orders", prefix+"orders.workers"
	docker(t, container, "rabbitmqadmin", "declare", "exchange", "--name", exchange, "--type", "topic", "--durable", "true")
	docker(t, container, "rabbitmqadmin", "declare", "queue", "--name", queue, "--type", qtype, "--durable", "true")
	docker(t, container, "rabbitmqadmin", "declare", "binding", "--source", exchange,
		"--destination-type", "queue", "--destination", queue, "--routing-key", "orders")
	t.Cleanup(func() {
		docker(t, container, "rabbitmqadmin", "delete", "queue", "--name", queue)
		docker(t, container, "rabbitmqadmin", "delete", "exchange", "--name", exchange)
	})
	return queue
}

// plainSession is a go-amqp session on the broker as user, whose password is
// its name, closed when the test ends.
func plainSession(t *testing.T, addr, user string) *amqp.Session {
	t.Helper()
	conn, err := amqp.Dial(t.Context(), "amqp://"+addr, &amqp.ConnOptions{SASLType: amqp.SASLTypePlain(user, user)})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	sess, err := conn.NewSession(t.Context(), nil)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	return sess
}

// send publishes m straight to queue.
func send(t *testing.T, sess *amqp.Session, queue string, m *amqp.Message) {
	t.Helper()
	snd, err := sess.NewSender(t.Context(), "/queues/"+queue, nil)
	if err != nil {
		t.Fatalf("sender: %v", err)
	}
	defer func() { _ = snd.Close(t.Context()) }()
	if err := snd.Send(t.Context(), m, nil); err != nil {
		t.Fatalf("send: %v", err)
	}
}

// drain accepts every message left in queue and returns how many there were.
func drain(t *testing.T, sess *amqp.Session, queue string) int {
	t.Helper()
	rcv, err := sess.NewReceiver(t.Context(), "/queues/"+queue, &amqp.ReceiverOptions{Credit: 100})
	if err != nil {
		t.Fatalf("receiver: %v", err)
	}
	defer func() { _ = rcv.Close(t.Context()) }()
	n := 0
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		m, err := rcv.Receive(ctx, nil)
		cancel()
		if err != nil {
			return n
		}
		n++
		_ = rcv.AcceptMessage(t.Context(), m)
	}
}

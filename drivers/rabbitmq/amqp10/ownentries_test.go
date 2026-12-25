package amqp10_test

import (
	"context"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	core "github.com/iqhive/iqmq/drivers/amqp10"
)

// otherDriversEntries are what drivers/rabbitmq keeps on a message for itself:
// the attempt count of a delivery it parked, the confirm token of a mandatory
// publication, and the TTL of a parked copy and the time that runs from.
var otherDriversEntries = map[string]int64{
	"x-iqmq-attempt": 3,
	"x-iqmq-pub":     17,
	"x-iqmq-ttl":     60000,
	"x-iqmq-due":     1766600000000,
}

// TestEntriesOfTheOtherDriverAreNotHeadersHere: RabbitMQ hands an AMQP 1.0
// consumer the entries as message annotations, and a handler was given each as
// a header that nobody had set. A forwarder has them as application properties.
func TestEntriesOfTheOtherDriverAreNotHeadersHere(t *testing.T) {
	profile, err := goldenConfig().Profile()
	if err != nil {
		t.Fatalf("building the profile: %v", err)
	}
	caps, err := core.CapabilitiesForTest(profile, core.Facts{})
	if err != nil {
		t.Fatalf("building the capability table: %v", err)
	}
	mapper, err := core.MapperForTest(profile, mq.MetadataNativeStrict, caps, true)
	if err != nil {
		t.Fatalf("building the mapping: %v", err)
	}
	for key, value := range otherDriversEntries {
		for part, src := range map[string]*amqp.Message{
			"annotation":           {Annotations: amqp.Annotations{key: value, "x-order": "1"}},
			"application property": {ApplicationProperties: map[string]any{key: value, "x-order": "1"}},
		} {
			var got mq.Message
			lossy, err := mapper.Decode(&got, src)
			if _, there := got.Headers.Get(key); err != nil || lossy != 0 || there || got.Headers.Len() != 1 {
				t.Errorf("a delivery with the %s %s decoded to %d headers, that one among them: %v (lossy %d, %v), want the other alone",
					part, key, got.Headers.Len(), there, lossy, err)
			}
		}
		own := &mq.Message{Body: []byte("x")}
		own.Headers.Add(key, []byte("1"))
		if err := core.Representable(profile, own); mq.CodeOf(err) != mq.CodeInvalidArgument {
			t.Errorf("a caller's %s header is representable (%v), want CodeInvalidArgument, as through drivers/rabbitmq", key, err)
		}
	}
}

// TestEntriesOfTheOtherDriverStayOutOfHandlersOnABroker publishes a message
// with the entries over AMQP 0-9-1. A consumer that cannot decode it moves it to
// the back of its queue with them, because drivers/rabbitmq reads them there. A
// consumer that can decode it is given the producer's own header without them.
func TestEntriesOfTheOtherDriverStayOutOfHandlersOnABroker(t *testing.T) {
	addr, container := brokerOrSkip(t)
	prefix := "iqmq-test-entries-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
	queue := undecodableQueue(t, container, prefix, "quorum")
	entries := make([]string, 0, len(otherDriversEntries))
	for key, value := range otherDriversEntries {
		entries = append(entries, `"`+key+`":`+strconv.FormatInt(value, 10))
	}
	docker(t, container, "rabbitmqadmin", "publish", "message", "--routing-key", queue, "--payload", "plain",
		"--properties", `{"headers":{"tenant":"acme",`+strings.Join(entries, ",")+`}}`)

	b, blind := pacedConsumer(t, addr, prefix, mq.MetadataPortableEnvelope)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	_, _ = blind.Receive(ctx, make([]mq.Delivery, 1))
	cancel()
	if err := blind.Close(); err != nil {
		t.Fatalf("closing the consumer that cannot decode it: %v", err)
	}
	if b.Stats().Undecodable == 0 {
		t.Fatal("the consumer did not meet the plain message")
	}
	out, err := exec.Command("docker", "exec", container, "rabbitmqadmin", "--non-interactive",
		"get", "messages", "--queue", queue, "--ack-mode", "ack_requeue_true").CombinedOutput()
	for _, entry := range entries {
		if err != nil || !strings.Contains(string(out), entry) {
			t.Errorf("the message that was moved is %q over AMQP 0-9-1 (%v), want it with %s", out, err, entry)
		}
	}

	_, cons := pacedConsumer(t, addr, prefix, mq.MetadataNativeStrict)
	d := receiveWithin(t, cons)
	if err := d.Ack(); err != nil {
		t.Errorf("Ack: %v", err)
	}
	for key := range d.Headers.All() {
		if strings.HasPrefix(key, "x-iqmq-") {
			t.Errorf("the handler is given the header %s", key)
		}
	}
	if got, _ := d.Headers.Get("tenant"); string(got) != "acme" || string(d.Body) != "plain" {
		t.Errorf("the handler is given %q with the tenant %q, want plain and acme", d.Body, got)
	}
}

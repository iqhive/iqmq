package kafka_test

import (
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	kq "github.com/iqhive/iqmq/drivers/kafka"
)

// TestAReusedAsyncMessageIsStoredAsPublished: closing a publisher runs the
// callback of every PublishAsync still unanswered, and the message is the
// caller's again. franz-go goes on sending the record, because its client is
// shared with the other publishers. The record pointed at the caller's buffers,
// so a caller that reused them after such a callback had the new bytes stored
// in place of the ones it had published.
//
// The broker holds the first request until the caller has overwritten its
// buffers, and its connection then drops, so franz-go writes the record again.
func TestAReusedAsyncMessageIsStoredAsPublished(t *testing.T) {
	for _, meta := range []mq.MetadataMode{mq.MetadataNativeStrict, mq.MetadataAdaptive, mq.MetadataPortableEnvelope} {
		t.Run(meta.String(), func(t *testing.T) {
			topic := newTopic("async-reused")
			cl := cluster(t, 1, []string{topic})
			c := openOn(t, cl, func(cfg *kq.Config) { cfg.DeliveryTimeout = 30 * time.Second })
			cons, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: topic, Subscription: "g-async-reused", Start: mq.StartEarliest(), Metadata: meta})
			if err != nil {
				t.Fatalf("Consumer: %v", err)
			}
			defer func() { _ = cons.Close() }()
			p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Metadata: meta})
			if err != nil {
				t.Fatalf("Publisher: %v", err)
			}
			held, release := holdFirstProduceThen(t, cl, true)
			key, body, head := []byte("the key"), []byte("the body"), []byte("the header")
			m := &mq.Message{ID: "the id", Key: key, Body: body}
			m.Headers.Add("h", head)
			done := make(chan error, 1)
			if err := p.PublishAsync(t.Context(), m, func(res mq.PublishResult) { done <- res.Err }); err != nil {
				t.Fatalf("PublishAsync: %v", err)
			}
			<-held
			if err := p.Close(); err != nil {
				t.Fatalf("closing the publisher: %v", err)
			}
			assertUnknown(t, <-done)
			for _, buf := range [][]byte{key, body, head} {
				for i := range buf {
					buf[i] = 'X' // the caller's next publication
				}
			}
			release()
			d := receiveOne(t, cons, 15*time.Second)
			h, _ := d.Headers.Get("h")
			if d.ID != "the id" || string(d.Key) != "the key" || string(d.Body) != "the body" || string(h) != "the header" {
				t.Errorf("stored id %q, key %q, body %q, header %q: want the ones that were published, not what the caller wrote into its buffers since",
					d.ID, d.Key, d.Body, h)
			}
			if err := d.Ack(); err != nil {
				t.Fatalf("Ack: %v", err)
			}
		})
	}
}

// TestAnAnswerAfterTheCloseLeavesTheReceiptAlone: the broker's answer to a
// PublishAsync comes once its publisher has closed and given the message back.
// The driver wrote it into the message's receipt, which the caller had taken for
// its next publication by then.
func TestAnAnswerAfterTheCloseLeavesTheReceiptAlone(t *testing.T) {
	topic := newTopic("async-receipt")
	cl := cluster(t, 1, []string{topic})
	c := openOn(t, cl, func(cfg *kq.Config) { cfg.DeliveryTimeout = 30 * time.Second })
	p, err := c.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Receipts: true})
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	held, release := holdFirstProduce(t, cl)
	m := &mq.Message{Body: []byte("late"), Receipt: &mq.PublishReceipt{}}
	done := make(chan error, 1)
	if err := p.PublishAsync(t.Context(), m, func(res mq.PublishResult) { done <- res.Err }); err != nil {
		t.Fatalf("PublishAsync: %v", err)
	}
	<-held
	if err := p.Close(); err != nil {
		t.Fatalf("closing the publisher: %v", err)
	}
	assertUnknown(t, <-done)
	next := mq.PublishReceipt{MessageID: "the next publication's", Partition: 7, Offset: 7}
	*m.Receipt = next
	release()
	// franz-go runs its promises in the order of the records, one at a time, so
	// the answer to this record comes after the late one's promise has run.
	publish(t, c, topic, &mq.Message{Body: []byte("after")})
	if *m.Receipt != next {
		t.Errorf("the receipt is %+v, want %+v: the late answer was written into a receipt the caller had taken back", *m.Receipt, next)
	}
}

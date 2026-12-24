package sqs_test

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"

	mq "github.com/iqhive/iqmq"
	sq "github.com/iqhive/iqmq/drivers/sqs"
)

// TestABusyConsumerDoesNotHideAFailingOne is two consumers of one client, one
// of whose queues is deleted under it. Its polls fail from then on, its Receive
// stays parked, and Health is the only place that says so. Health was one state
// for the whole client and any good poll cleared it, so with the other consumer
// receiving ten messages a second it read Ready four times in five. A good poll
// clears its own consumer's failure now: here the deleted queue's consumer
// clears it once the queue is back.
func TestABusyConsumerDoesNotHideAFailingOne(t *testing.T) {
	h := open(t)
	gone, busy := topic(t, "gone"), topic(t, "busy")
	h.consumer(gone, 1)
	cons := h.consumer(busy, 1)
	h.deleteQueue(gone)
	h.waitForFailure(gone)
	for i := range 20 {
		body := "m" + strconv.Itoa(i)
		h.publish(busy, &mq.Message{Body: []byte(body)})
		ackBodies(t, h.receive(cons, 1, 5*time.Second), body)
		if got := h.client.Health(); got.State != mq.HealthDegraded || failedTopic(got) != gone {
			t.Fatalf("Health is %v (%v) after %d good polls of %s, want Degraded with the failure of %s, whose queue is gone",
				got.State, got.Err, i+1, busy, gone)
		}
	}
	in := &awssqs.CreateQueueInput{QueueName: aws.String(h.queue(gone))}
	if _, err := h.server.CreateQueue(t.Context(), in); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
	waitFor(t, 5*time.Second, "Health to be Ready once the queue is back", func() bool {
		return h.client.Health().State == mq.HealthReady
	})
}

// TestHealthNamesAConsumerThatIsStillFailing is two consumers failing at once.
// Closing one of them takes its failure away and leaves the other's, and Health
// is Ready only when neither is left, although no poll has succeeded since.
func TestHealthNamesAConsumerThatIsStillFailing(t *testing.T) {
	h := open(t)
	first, second := topic(t, "first"), topic(t, "second")
	one := h.consumer(first, 1)
	h.deleteQueue(first)
	h.waitForFailure(first)
	// The second fails as soon as it opens, early in the first one's wait for
	// its next poll, so the two take turns at being the latest.
	f := fault("ReceiveMessage", h.queue(second))
	f.Count = -1
	h.server.Fault(f)
	two := h.consumer(second, 1)
	h.waitForFailure(second)
	if err := two.Close(); err != nil {
		t.Fatalf("closing the second consumer: %v", err)
	}
	if got := h.client.Health(); got.State != mq.HealthDegraded || failedTopic(got) != first {
		t.Fatalf("Health is %v (%v) with the consumer of %s still failing, want Degraded with its failure", got.State, got.Err, first)
	}
	if err := one.Close(); err != nil {
		t.Fatalf("closing the first consumer: %v", err)
	}
	if got := h.client.Health(); got.State != mq.HealthReady {
		t.Fatalf("Health is %v (%v) after both failing consumers closed, want Ready: nothing is polling their queues", got.State, got.Err)
	}
}

// TestAGoodPollClearsHealthBeforeItsMessagesAreTaken is a consumer whose polls
// work again while it has no room for what they bring. The failure was cleared
// once the whole answer had been handed out, which waits for as long as nobody
// fetches, so a slow consumer read as Degraded while it was receiving, and a
// quick one could still read the failure after settling its message.
func TestAGoodPollClearsHealthBeforeItsMessagesAreTaken(t *testing.T) {
	h := open(t)
	name := topic(t, "slow")
	publish := func() {
		for i := range sq.MaxBatchEntries {
			h.publish(name, &mq.Message{Body: []byte("m" + strconv.Itoa(i))})
		}
	}
	publish()
	h.consumer(name, 1)
	waitFor(t, 5*time.Second, "the consumer to hold as many messages as it has room for", func() bool {
		return h.invisible(name) == sq.MaxBatchEntries
	})
	f := fault("ReceiveMessage", h.queue(name))
	f.Count = -1 // until it is removed
	installed := h.server.Fault(f)
	h.waitForFailure(name)
	publish()
	h.server.Remove(installed)
	waitFor(t, 5*time.Second, "Health to be Ready with the messages of a good poll waiting for room", func() bool {
		return h.client.Health().State == mq.HealthReady
	})
}

// deleteQueue deletes the queue a topic maps to.
func (h *harness) deleteQueue(topic string) {
	h.t.Helper()
	in := &awssqs.DeleteQueueInput{QueueUrl: aws.String(h.server.QueueURL(h.queue(topic)))}
	if _, err := h.server.DeleteQueue(h.t.Context(), in); err != nil {
		h.t.Fatalf("DeleteQueue(%s): %v", topic, err)
	}
}

// waitForFailure waits until Health is Degraded with a failed poll of topic.
func (h *harness) waitForFailure(topic string) {
	h.t.Helper()
	waitFor(h.t, 10*time.Second, "Health to report the failed polls of "+topic, func() bool {
		got := h.client.Health()
		return got.State == mq.HealthDegraded && failedTopic(got) == topic
	})
}

// failedTopic is the topic the failure in a health snapshot names.
func failedTopic(s mq.HealthSnapshot) string {
	oe, ok := errors.AsType[*mq.OpError](s.Err)
	if !ok {
		return ""
	}
	return oe.Topic
}

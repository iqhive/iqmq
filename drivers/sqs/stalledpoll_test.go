package sqs_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	sq "github.com/iqhive/iqmq/drivers/sqs"
)

// TestAPollTheServiceNeverAnswersIsGivenUp: a ReceiveMessage the endpoint
// accepts and never answers (a stalled proxy or load balancer, a frozen
// emulator) ends once the long poll and Config.APITimeout have passed, the
// backend reports Degraded, and the poller asks again. The request ran under a
// context only Close cancelled, and the SDK's HTTP client sets no timeout of
// its own, so the poller waited for ever: the consumer received nothing,
// nothing failed, and Health stayed Ready.
func TestAPollTheServiceNeverAnswersIsGivenUp(t *testing.T) {
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		if r.Header.Get("X-Amz-Target") == "AmazonSQS.ReceiveMessage" {
			polls.Add(1)
		}
		// Never answer: the request is held until the client gives up on it.
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	c, err := sq.Open(t.Context(), sq.Config{
		Region:            "fake-region-1",
		Endpoint:          srv.URL,
		InsecureTransport: true,
		AccessKeyID:       "AKIAFAKE",
		SecretAccessKey:   "not-a-real-secret",
		QueueURLs:         map[string]string{"stalled": srv.URL + "/000000000000/stalled"},
		WaitTime:          time.Second,
		APITimeout:        500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	cons, err := c.Consumer(t.Context(), mq.ConsumerConfig{Topic: "stalled", Subscription: "stalled", Prefetch: 1})
	if err != nil {
		t.Fatalf("Consumer: %v", err)
	}
	t.Cleanup(func() { _ = cons.Close() })

	// One round is bounded at 1.5 s, the long poll and APITimeout, so the
	// second request is due well inside this.
	deadline := time.Now().Add(10 * time.Second)
	for polls.Load() < 2 || c.Health().State != mq.HealthDegraded {
		if time.Now().After(deadline) {
			h := c.Health()
			t.Fatalf("after 10 s the poller has sent %d ReceiveMessage request(s) to an endpoint that never answers "+
				"(WaitTime 1 s, APITimeout 500 ms) and Health is %v (%v): the consumer has stopped without a word",
				polls.Load(), h.State, h.Err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if h := c.Health(); mq.CodeOf(h.Err) != mq.CodeDeadlineExceeded {
		t.Errorf("Health reports %v (code %v), want the poll's DeadlineExceeded", h.Err, mq.CodeOf(h.Err))
	}
}

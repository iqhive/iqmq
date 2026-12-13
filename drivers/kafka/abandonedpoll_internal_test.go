package kafka

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"

	mq "github.com/iqhive/iqmq"
)

// TestAnAbandonedPollsRecordsGoToTheNextFetch: a Fetch that stops waiting
// leaves its poll behind, and what the poll brings afterwards is nobody else's
// to keep. Every record goes to the Fetches that follow, once and in order
// with the records after it, and the commit ends where they do. No second poll
// starts beside the abandoned one.
func TestAnAbandonedPollsRecordsGoToTheNextFetch(t *testing.T) {
	const topic = "abandoned-poll"
	cl, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatalf("kfake cluster: %v", err)
	}
	t.Cleanup(cl.Close)
	b, err := OpenBackend(t.Context(), Config{Brokers: cl.ListenAddrs(), FetchMaxWait: 50 * time.Millisecond, Linger: -1})
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	opened, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: topic, Subscription: "g", Prefetch: 4, Start: mq.StartEarliest()})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	s := opened.(*source)
	t.Cleanup(func() { _ = s.Close() })

	c := mq.NewClient(b)
	published, next := 0, 0
	publish := func(n int) {
		t.Helper()
		for range n {
			if err := c.Publish(t.Context(), topic, &mq.Message{Body: []byte(strconv.Itoa(published))}); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			published++
		}
	}
	// receive takes every record published so far, batch at a time.
	receive := func(batch int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		dst := make([]mq.DriverDelivery, batch)
		for next < published {
			n, err := s.Fetch(ctx, dst)
			if err != nil {
				t.Fatalf("record %d never came: %v", next, err)
			}
			for i := range n {
				if got := string(dst[i].Message.Body); got != strconv.Itoa(next) {
					t.Fatalf("received record %s, want %d", got, next)
				}
				next++
				if err := s.Settler().Ack(t.Context(), &dst[i]); err != nil {
					t.Fatalf("Ack: %v", err)
				}
			}
		}
	}
	// Once this is received, the group has assigned the partition.
	publish(1)
	receive(1)

	for round := range 20 {
		// The first poll given up on may have ended already, or be the last
		// round's whose records are all received: the round needs one that
		// is still under way.
		var p *poll
		for abandoned := false; !abandoned; {
			var err error
			if p, err = s.startPoll(t.Context()); err != nil {
				t.Fatalf("startPoll: %v", err)
			}
			if n, err := s.endPoll(p, nil); n != 0 || err != nil {
				t.Fatalf("giving up on a poll = (%d, %v), want (0, nil)", n, err)
			}
			s.mu.Lock()
			abandoned = s.polling == p
			s.mu.Unlock()
		}
		if again, err := s.startPoll(t.Context()); again != p || err != nil {
			t.Fatalf("a second poll started beside the abandoned one (%v)", err)
		}
		publish(3 + round%7)
		select {
		case <-p.done:
		case <-time.After(10 * time.Second):
			t.Fatal("the abandoned poll did not end when records arrived")
		}
		if p.fetches.NumRecords() == 0 {
			t.Fatal("the abandoned poll brought nothing, so the test proves nothing")
		}
		receive(1 + round%4)
	}
	if err := b.Commit(t.Context()); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if got := s.order[0].committed; got != int64(published) {
		t.Errorf("committed %d, want %d", got, published)
	}
}

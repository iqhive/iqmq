package kafka

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	mq "github.com/iqhive/iqmq"
)

// lossReport is franz-go's report that partition 0 of topic lost records: the
// client had consumed it up to consumed, and went back to reset.
type lossReport struct{ consumed, reset int64 }

// lossPoll is a poll that brings the records at offsets of partition 0 of topic,
// fetched since the losses, and the reports of those last.
func lossPoll(topic string, offsets []int64, losses []lossReport) *poll {
	fetch := func(p kgo.FetchPartition) kgo.Fetch {
		return kgo.Fetch{Topics: []kgo.FetchTopic{{Topic: topic, Partitions: []kgo.FetchPartition{p}}}}
	}
	records := make([]*kgo.Record, len(offsets))
	for i, off := range offsets {
		records[i] = &kgo.Record{Topic: topic, Offset: off}
	}
	p := &poll{fetches: kgo.Fetches{fetch(kgo.FetchPartition{Records: records})}}
	for _, l := range losses {
		err := &kgo.ErrDataLoss{Topic: topic, ConsumedTo: l.consumed, ResetTo: l.reset}
		p.fetches = append(p.fetches, fetch(kgo.FetchPartition{Err: err}))
	}
	return p
}

// TestWhereAPartitionGoesOnAfterTheLossesAPollReports: one poll can bring the
// report of a loss together with the records fetched since, from where franz-go
// went back to, and the report of a second loss. The consumer holds records 4 to 9
// of the partition's 10 here, and has settled those before. The broker's own log
// is as it was throughout, and shows where the client goes on from.
func TestWhereAPartitionGoesOnAfterTheLossesAPollReports(t *testing.T) {
	t.Parallel()
	const topic, group = "loss-poll", "g"
	for _, tc := range []struct {
		name string
		// polls are what the client brings, one after the other.
		polls []*poll
		// want are the offsets handed out from then on, and position is the
		// group's position with none of them settled.
		want     []int64
		position int64
	}{
		{
			name:  "the log was cut",
			polls: []*poll{lossPoll(topic, []int64{8, 9}, []lossReport{{10, 8}})},
			want:  []int64{4, 5, 6, 7, 8, 9}, position: 4,
		},
		{
			name:  "it was cut twice",
			polls: []*poll{lossPoll(topic, []int64{6, 7}, []lossReport{{10, 8}, {8, 6}})},
			want:  []int64{4, 5, 6, 7, 8, 9}, position: 4,
		},
		{
			name:  "it was cut, and then the topic was made again",
			polls: []*poll{lossPoll(topic, []int64{0, 1}, []lossReport{{10, 8}, {8, 0}})},
			want:  []int64{0, 1}, position: 0,
		},
		{
			name:  "the topic was made again, and then its log was cut",
			polls: []*poll{lossPoll(topic, []int64{2}, []lossReport{{10, 0}, {3, 2}})},
			want:  []int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, position: 0,
		},
		{
			// franz-go has consumed nothing since it went back, and does not
			// report the second loss.
			name:  "the log was cut, and the topic made again before a record came",
			polls: []*poll{lossPoll(topic, nil, []lossReport{{10, 8}}), lossPoll(topic, []int64{0, 1}, nil)},
			want:  []int64{0, 1, 4, 5, 6, 7, 8, 9}, position: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
			if err != nil {
				t.Fatalf("kfake cluster: %v", err)
			}
			t.Cleanup(c.Close)
			b, err := OpenBackend(t.Context(), Config{Brokers: c.ListenAddrs(), FetchMaxWait: 50 * time.Millisecond, Linger: -1})
			if err != nil {
				t.Fatalf("OpenBackend: %v", err)
			}
			t.Cleanup(func() { _ = b.Close() })
			opened, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: topic, Subscription: group, Prefetch: 16, Start: mq.StartEarliest()})
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			s := opened.(*source)
			t.Cleanup(func() { _ = s.Close() })
			pub := mq.NewClient(b)
			for range 10 {
				if err := pub.Publish(t.Context(), topic, &mq.Message{Body: []byte("r")}); err != nil {
					t.Fatalf("Publish: %v", err)
				}
			}
			// fetch is up to n records of the client's own polls, as many as come
			// within budget.
			fetch := func(n int, budget time.Duration) []mq.DriverDelivery {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), budget)
				defer cancel()
				got := make([]mq.DriverDelivery, n)
				have := 0
				for have < n {
					m, err := s.Fetch(ctx, got[have:])
					have += m
					if err != nil {
						break
					}
				}
				return got[:have]
			}
			held := fetch(10, 10*time.Second)
			if len(held) != 10 {
				t.Fatalf("received %d of the partition's 10 records", len(held))
			}
			for i := range 4 {
				if err := s.Settler().Ack(t.Context(), &held[i]); err != nil {
					t.Fatalf("Ack: %v", err)
				}
			}
			if err := s.commitNow(t.Context()); err != nil {
				t.Fatalf("the commit before the loss: %v", err)
			}

			var got []int64
			offsets := func(ds []mq.DriverDelivery) {
				for i := range ds {
					got = append(got, ds[i].Info.Offset)
				}
			}
			for _, p := range tc.polls {
				dst := make([]mq.DriverDelivery, 16)
				n, err := s.absorbPoll(p, dst)
				if err != nil {
					t.Fatalf("absorbing the poll: %v", err)
				}
				offsets(dst[:n])
			}
			offsets(fetch(max(0, len(tc.want)-len(got)), 10*time.Second))
			offsets(fetch(1, 200*time.Millisecond))
			if !slices.Equal(got, tc.want) {
				t.Errorf("handed out records %d after the loss, want %d", got, tc.want)
			}
			s.mu.Lock()
			out := s.inflightLocked(map[tp]bool{{topic, 0}: true})
			s.mu.Unlock()
			if out != len(tc.want) {
				t.Errorf("a revocation would wait for %d deliveries, want the %d handed out since the loss", out, len(tc.want))
			}
			if err := s.commitNow(t.Context()); err != nil {
				t.Fatalf("the commit after the loss: %v", err)
			}
			if at := committedOffset(t, c, group, topic); at != tc.position {
				t.Errorf("the group's position with none of them settled = %d, want %d", at, tc.position)
			}
		})
	}
}

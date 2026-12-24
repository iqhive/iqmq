package amqp10_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	aq "github.com/iqhive/iqmq/drivers/amqp10"
	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
)

// TestAPublishedMessageIsTheCallersAgain writes to every part of a message as
// soon as its callback has run or its call has returned, on each route a
// publication takes, wherever its transfer stands and however it ends. The peer
// answers late what it still holds.
//
// The race detector reports a driver that goes on using a message it has given
// back. A receipt that a late answer fills in is found by its value too.
func TestAPublishedMessageIsTheCallersAgain(t *testing.T) {
	const n = 6
	// Each route calls back with the index of every message it is given.
	type route func(ctx context.Context, pub *mq.PublisherHandle, ms []*mq.Message, back func(i int))
	each := func(publish func(ctx context.Context, pub *mq.PublisherHandle, m *mq.Message, back func())) route {
		return func(ctx context.Context, pub *mq.PublisherHandle, ms []*mq.Message, back func(int)) {
			var wg sync.WaitGroup
			for i, m := range ms {
				wg.Go(func() { publish(ctx, pub, m, func() { back(i) }) })
			}
			wg.Wait()
		}
	}
	async := each(func(ctx context.Context, pub *mq.PublisherHandle, m *mq.Message, back func()) {
		if err := pub.PublishAsync(ctx, m, func(mq.PublishResult) { back() }); err != nil {
			back()
		}
	})
	single := each(func(ctx context.Context, pub *mq.PublisherHandle, m *mq.Message, back func()) {
		_ = pub.Publish(ctx, m)
		back()
	})
	batch := func(ctx context.Context, pub *mq.PublisherHandle, ms []*mq.Message, back func(int)) {
		_ = pub.PublishBatch(ctx, ms)
		for i := range ms {
			back(i)
		}
	}
	routes := []struct {
		name string
		cfg  mq.PublisherConfig
		send route
		// atOnce is how many transfers go out before the first is answered.
		atOnce int
	}{
		{"PublishAsync", mq.PublisherConfig{}, async, n},
		{"PublishAsync, deferred callbacks", mq.PublisherConfig{Callbacks: mq.CallbackDeferred}, async, n},
		{"PublishAsync, batching", mq.PublisherConfig{Batching: mq.BatchingConfig{MaxMessages: 3, Linger: time.Millisecond}}, async, 1},
		{"PublishAsync, ConfirmNone", mq.PublisherConfig{Confirmation: mq.ConfirmNone}, async, n},
		{"Publish", mq.PublisherConfig{}, single, n},
		{"Publish, ConfirmNone", mq.PublisherConfig{Confirmation: mq.ConfirmNone}, single, n},
		{"PublishBatch", mq.PublisherConfig{}, batch, 1},
	}
	const unanswered, cut, unattached = "unanswered", "cut part-way", "waiting for the link"
	ends := []struct {
		name string
		end  func(f *fixture, pub *mq.PublisherHandle, cancel context.CancelFunc)
	}{
		{"context", func(_ *fixture, _ *mq.PublisherHandle, cancel context.CancelFunc) { cancel() }},
		{"close", func(_ *fixture, pub *mq.PublisherHandle, _ context.CancelFunc) { _ = pub.Close() }},
		{"shutdown past its bound", func(_ *fixture, pub *mq.PublisherHandle, _ context.CancelFunc) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
			defer cancel()
			_ = pub.Shutdown(ctx)
		}},
		{"connection lost", func(f *fixture, _ *mq.PublisherHandle, _ context.CancelFunc) {
			f.peer.LastConn().Kill(&amqp.ConnError{RemoteErr: &amqp.Error{Condition: amqp.ErrCondInternalError}})
		}},
	}
	for _, r := range routes {
		for _, stands := range []string{unanswered, cut, unattached} {
			for _, e := range ends {
				t.Run(r.name+"/"+stands+"/"+e.name, func(t *testing.T) {
					t.Parallel()
					peer := newPeer()
					f := openWith(t, testProfile(), aq.Config{OperationTimeout: 200 * time.Millisecond}, peer)
					c := mq.NewClient(f.b)
					cfg := r.cfg
					cfg.Topic, cfg.Receipts = "topic", true
					pub, err := c.Publisher(t.Context(), cfg)
					if err != nil {
						t.Fatalf("Publisher: %v", err)
					}
					letGo := func() {}
					if stands == unattached {
						letGo = peer.HoldSessions()
						defer letGo()
					} else {
						peer.PlanSends(client.SendPlan{})
						if err := pub.Publish(t.Context(), &mq.Message{Body: []byte("attaches the link")}); err != nil {
							t.Fatalf("Publish: %v", err)
						}
					}
					plans := make([]client.SendPlan, 4*n)
					for i := range plans {
						plans[i] = clientHold()
					}
					if stands == cut {
						plans[min(1, r.atOnce-1)] = client.SendPlan{Cut: true}
					}
					peer.PlanSends(plans...)

					ms := make([]*mq.Message, n)
					for i := range ms {
						ms[i] = &mq.Message{Key: []byte("key"), Body: fmt.Appendf(nil, "body-%d", i), Receipt: &mq.PublishReceipt{}}
						ms[i].Headers.Add("h", fmt.Appendf(nil, "value-%d", i))
					}
					var given [n]atomic.Int64
					var back sync.WaitGroup
					back.Add(n)
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					go r.send(ctx, pub, ms, func(i int) {
						if given[i].Add(1) != 1 {
							t.Errorf("message %d was given back twice", i)
							return
						}
						m := ms[i]
						clear(m.Body)
						clear(m.Key)
						for _, v := range m.Headers.All() {
							clear(v)
						}
						m.Headers.Reset()
						*m.Receipt = mq.PublishReceipt{MessageID: "the caller's"}
						m.ID = "the caller's"
						back.Done()
					})
					waitFor(t, budget, "the publications to be on their way", func() bool {
						switch conn := peer.LastConn(); stands {
						case unattached:
							return conn.ParkedSessions() == 1
						case cut:
							return conn.Senders()[0].Part()
						default:
							return conn.Senders()[0].Held() == r.atOnce
						}
					})

					e.end(f, pub, cancel)
					letGo()
					for _, conn := range peer.Conns() {
						for _, link := range conn.Senders() {
							for link.ResolveHeld(0, &amqp.StateAccepted{}) {
							}
						}
					}
					_ = pub.Close()
					back.Wait()
					// Nothing of the driver is running after this.
					_ = c.Close()
					for i, m := range ms {
						if m.Receipt.MessageID != "the caller's" || !m.Receipt.ConfirmedAt.IsZero() {
							t.Errorf("the receipt of message %d was written after the message was given back: %+v", i, *m.Receipt)
						}
					}
				})
			}
		}
	}
}

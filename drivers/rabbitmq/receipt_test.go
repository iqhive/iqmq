package rabbitmq_test

import (
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	mq "github.com/iqhive/iqmq"
	rq "github.com/iqhive/iqmq/drivers/rabbitmq"
	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/rabbitfake"
	"github.com/iqhive/iqmq/internal/rabbit/confirm"
)

// TestAClosedPublisherWritesNoReceipt closes a publisher while the driver is
// answering the publications a lost connection has left it with, whose confirms
// had come. It is held in the callback of one, so the close answers the next,
// and that hands the caller the message and its receipt back.
//
// The driver filled each receipt as it came to its callback, so it wrote into
// this one after the close, when the caller may have been using it for another
// publication.
func TestAClosedPublisherWritesNoReceipt(t *testing.T) {
	for _, tc := range []struct{ name, others, mine string }{
		{"a publisher", "orders", "orders"},
		{"a reply publisher", rq.ReplyAddress + ".others", rq.ReplyAddress + ".mine"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker, cl := openFakeWith(t, rabbitfake.Config{Confirms: rabbitfake.ConfirmScript{Style: rabbitfake.ConfirmManual}},
				func(c *rq.Config) { c.Declare, c.ConfirmKind, c.ConfirmWindow = true, confirm.Windowed, 8 })
			open := func(topic string) *mq.PublisherHandle {
				pub, err := cl.Publisher(t.Context(), mq.PublisherConfig{Topic: topic, Receipts: true})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = pub.Close() })
				return pub
			}
			others := open(tc.others)
			mine := others
			if tc.mine != tc.others {
				mine = open(tc.mine)
			}
			ch, conn := publisherChannel(t, broker), broker.LastConnection()

			entered, leave := [2]chan struct{}{}, [2]chan struct{}{}
			for i := range entered {
				entered[i], leave[i] = make(chan struct{}), make(chan struct{})
				if err := others.PublishAsync(t.Context(), &mq.Message{Body: []byte("held")}, func(mq.PublishResult) {
					close(entered[i])
					<-leave[i]
				}); err != nil {
					t.Fatal(err)
				}
			}
			release := sync.OnceFunc(func() { close(leave[1]) })
			defer release()
			next := mq.PublishReceipt{MessageID: "the next publication's"}
			m := &mq.Message{ID: "mine", Body: []byte("next"), Receipt: &mq.PublishReceipt{}}
			handedBack := make(chan struct{})
			if err := mine.PublishAsync(t.Context(), m, func(mq.PublishResult) {
				*m.Receipt = next
				close(handedBack)
			}); err != nil {
				t.Fatal(err)
			}
			waitFor(t, 5*time.Second, func() bool { return len(ch.PendingConfirms()) == 3 })

			ch.AckPublication(1)
			<-entered[0] // The channel's own goroutine is held.
			ch.AckPublication(2)
			ch.AckPublication(3)
			broker.Sync()
			broker.SetDown(true)
			conn.CloseWith(&amqp.Error{Code: amqp.ConnectionForced, Reason: "the node is restarting", Server: true})
			<-entered[1] // So is the reconnection's, which has the last to answer.

			closed := make(chan error, 1)
			go func() { closed <- mine.Close() }()
			close(leave[0])
			select {
			case <-handedBack:
			case <-time.After(5 * time.Second):
				t.Fatal("the close did not answer the publication that was next")
			}
			release()
			if err := receiveWithinBound(t, closed); err != nil {
				t.Errorf("Close: %v", err)
			}
			// It dials once it has answered them all.
			broker.SetDown(false)
			waitFor(t, 10*time.Second, func() bool { return len(broker.Connections()) == 2 })
			if *m.Receipt != next {
				t.Errorf("the driver wrote %+v into the receipt after the close", *m.Receipt)
			}
		})
	}
}

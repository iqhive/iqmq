package amqp10_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	aq "github.com/iqhive/iqmq/drivers/amqp10"
	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
)

// The peer of these tests keeps a part of a delivery whose transfer was cut
// and closes the connection on the next transfer the link carries, as Artemis
// 2.44.0 and Classic 6.2.0 do ([client.SendPlan.Cut]). A connection that is
// lost shows in Stats().Losses.

// awaitPart waits until the peer holds a part of a delivery on the link that was
// attached last, and returns that link.
func awaitPart(t *testing.T, f *fixture) *client.FakeSender {
	t.Helper()
	var cut *client.FakeSender
	waitFor(t, budget, "a transfer to stop part-way", func() bool {
		links := f.peer.LastConn().Senders()
		if len(links) == 0 {
			return false
		}
		cut = links[len(links)-1]
		return cut.Part()
	})
	return cut
}

// checkNoLoss fails when the backend has lost its connection.
func checkNoLoss(t *testing.T, f *fixture) {
	t.Helper()
	if got := f.b.Stats().Losses; got != 0 {
		t.Errorf("the client lost its connection %d time(s), want none", got)
	}
}

// TestACutPublishLeavesTheNextOneAFreshLink cuts a publication part-way, by a
// cancel and by a deadline, and publishes again.
//
// The sink used to keep the link, and the next publication on it failed
// whatever its message: Artemis and Classic closed the connection, with the
// leases of every other consumer on it, and RabbitMQ detached the link and
// answered with a code that says not to retry.
func TestACutPublishLeavesTheNextOneAFreshLink(t *testing.T) {
	type publish func(ctx context.Context, snk *aq.Sink, body string) error
	direct := func(ctx context.Context, snk *aq.Sink, body string) error {
		return snk.Publish(ctx, &mq.Message{Body: []byte(body)}, nil)
	}
	async := func(ctx context.Context, snk *aq.Sink, body string) error {
		done := make(chan error, 1)
		if err := snk.PublishAsync(ctx, &mq.Message{Body: []byte(body)}, nil, func(err error) { done <- err }); err != nil {
			return err
		}
		return <-done
	}
	for _, how := range []struct {
		name    string
		confirm mq.ConfirmationMode
		publish publish
	}{
		{"Publish", mq.ConfirmAccepted, direct},
		{"PublishAsync", mq.ConfirmAccepted, async},
		{"ConfirmNone", mq.ConfirmNone, direct},
	} {
		for _, end := range []struct {
			name      string
			err       error
			deadline  bool
			code      mq.ErrorCode
			ambiguous bool
		}{
			{name: "cancelled", code: mq.CodeResourceExhausted},
			{name: "timed out", deadline: true, code: mq.CodeResourceExhausted},
			// go-amqp's writer took a frame up long after the deadline.
			{name: "timed out in the writer", err: context.DeadlineExceeded, deadline: true, code: mq.CodeDeadlineExceeded, ambiguous: true},
		} {
			t.Run(how.name+"/"+end.name, func(t *testing.T) {
				peer := newPeer()
				peer.PlanSends(client.SendPlan{}, client.SendPlan{Cut: true, Err: end.err})
				f := openWith(t, testProfile(), aq.Config{}, peer)
				snk := f.sink(mq.SinkConfig{Topic: "topic", Confirmation: how.confirm})
				if err := how.publish(context.Background(), snk, "first"); err != nil {
					t.Fatalf("the first publication: %v", err)
				}

				ctx, cancel := context.WithCancel(context.Background())
				if end.deadline {
					ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
				}
				defer cancel()
				failed := make(chan error, 1)
				go func() { failed <- how.publish(ctx, snk, "large") }()
				cut := awaitPart(t, f)
				if !end.deadline {
					cancel()
				}
				err := <-failed
				assertCode(t, err, end.code, "the publication that was cut")
				// ConfirmNone answers for the write alone, so its failure is definite.
				if want := end.ambiguous && how.confirm != mq.ConfirmNone; mq.IsAmbiguous(err) != want {
					t.Errorf("the publication that was cut: %v, ambiguous %v, want %v", err, mq.IsAmbiguous(err), want)
				}

				for _, body := range []string{"second", "third"} {
					if err := how.publish(context.Background(), snk, body); err != nil {
						t.Fatalf("the %s publication, after the one that was cut: %v", body, err)
					}
				}
				checkNoLoss(t, f)
				conn := f.peer.LastConn()
				if n := len(conn.Senders()); n != 2 {
					t.Errorf("the sink attached %d links, want the first and its one replacement", n)
				}
				waitFor(t, budget, "the cut link's session to end", func() bool { return senderSession(conn, cut).Ended() })
			})
		}
	}
}

// TestPublishersBehindACutTransferUseTheNextLink has other publishers waiting
// to send on the link when a transfer on it is cut.
//
// go-amqp takes one transfer at a time and lets the next one go the moment the
// cut one returns, before its publisher can drop the link, so a publisher that
// waited inside go-amqp still sent on it.
func TestPublishersBehindACutTransferUseTheNextLink(t *testing.T) {
	peer := newPeer()
	peer.PlanSends(client.SendPlan{Cut: true})
	f := openWith(t, testProfile(), aq.Config{}, peer)
	snk := f.sink(mq.SinkConfig{Topic: "topic"})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cut := make(chan error, 1)
	go func() { cut <- snk.Publish(ctx, &mq.Message{Body: []byte("large")}, nil) }()
	awaitPart(t, f)

	const waiting = 16
	behind := make(chan error, waiting)
	for i := range waiting {
		go func() {
			behind <- snk.Publish(context.Background(), &mq.Message{Body: []byte("small " + itoa(i))}, nil)
		}()
	}
	// One of them gives up while it waits. It has written nothing, so the
	// answer is definite and comes at once.
	short, stop := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer stop()
	impatient := make(chan error, 1)
	go func() { impatient <- snk.Publish(short, &mq.Message{Body: []byte("impatient")}, nil) }()
	select {
	case err := <-impatient:
		assertCode(t, err, mq.CodeDeadlineExceeded, "a publication that gave up while it waited")
		if mq.IsAmbiguous(err) {
			t.Errorf("a publication that gave up before its transfer is ambiguous: %v", err)
		}
	case <-time.After(budget):
		t.Error("a publication that waits for its turn did not end with its context")
	}

	cancel()
	assertCode(t, <-cut, mq.CodeResourceExhausted, "the publication that was cut")
	for range waiting {
		if err := <-behind; err != nil {
			t.Errorf("a publication that waited behind the cut one: %v", err)
		}
	}
	checkNoLoss(t, f)
	if n := len(f.peer.LastConn().Senders()); n != 2 {
		t.Errorf("the sink attached %d links, want the cut one and its one replacement", n)
	}
}

// cutOne cancels one publication part-way on the sink's link, which carries
// others already, and returns the link.
func cutOne(t *testing.T, f *fixture, snk *aq.Sink) *client.FakeSender {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	failed := make(chan error, 1)
	go func() { failed <- snk.Publish(ctx, &mq.Message{Body: []byte("large")}, nil) }()
	link := awaitPart(t, f)
	cancel()
	assertCode(t, <-failed, mq.CodeResourceExhausted, "the publication that was cut")
	return link
}

// wholeSends is how many publications [publishWhole] sends.
const wholeSends = 3

// unansweredSends plans a peer that answers none of them, and cuts the transfer
// behind them.
func unansweredSends() *client.Fake {
	peer := newPeer()
	peer.PlanSends(clientHold(), clientHold(), clientHold(), client.SendPlan{Cut: true})
	return peer
}

// publishWhole sends two publications with PublishAsync, of which the sink's
// worker waits for the first, and one with Publish. It returns where their
// outcomes go once the peer has all three.
func publishWhole(t *testing.T, f *fixture, snk *aq.Sink) <-chan error {
	t.Helper()
	outcomes := make(chan error, wholeSends)
	for range wholeSends - 1 {
		if err := snk.PublishAsync(context.Background(), &mq.Message{Body: []byte("async")}, nil,
			func(err error) { outcomes <- err }); err != nil {
			t.Fatalf("PublishAsync: %v", err)
		}
	}
	go func() { outcomes <- snk.Publish(context.Background(), &mq.Message{Body: []byte("sync")}, nil) }()
	waitFor(t, budget, "the publications to go out", func() bool { return f.sender(budget).Held() == wholeSends })
	return outcomes
}

// TestACutLinkIsReplacedOnceItsTransfersAreAnswered cuts a publication while
// others on the link wait for their dispositions, and publishes again.
//
// The others went out whole and the peer still answers them, so a detach at once
// would make every one of them ambiguous for a neighbour's context. The next
// one waits for those answers. On a second session the peer could store it
// first, although a broker that orders a key promises otherwise, and it would
// be one more of the sessions a peer allows a connection: 33 sinks with two
// each were over RabbitMQ's 64, and go-amqp v1.8.0 hung.
func TestACutLinkIsReplacedOnceItsTransfersAreAnswered(t *testing.T) {
	f := openWith(t, testProfile(), aq.Config{}, unansweredSends())
	snk := f.sink(mq.SinkConfig{Topic: "topic"})
	outcomes := publishWhole(t, f, snk)
	letGo := f.peer.HoldSessions()
	defer letGo()
	link := cutOne(t, f, snk)

	next := make(chan error, 1)
	go func() { next <- snk.Publish(context.Background(), &mq.Message{Body: []byte("small")}, nil) }()
	conn := f.peer.LastConn()
	for i := range wholeSends {
		// Time for a link that does not wait.
		time.Sleep(10 * time.Millisecond)
		if n := conn.ParkedSessions(); n != 0 || link.Detached() {
			t.Fatalf("%d transfers are without their answer, and the peer has %d new session(s) to begin; the cut link is detached: %v",
				wholeSends-i, n, link.Detached())
		}
		if !link.ResolveHeld(0, &amqp.StateAccepted{}) {
			t.Fatalf("the peer does not hold transfer %d any more", i)
		}
		if err := <-outcomes; err != nil {
			t.Errorf("a publication the peer accepted after its neighbour was cut: %v, ambiguous %v", err, mq.IsAmbiguous(err))
		}
	}
	waitFor(t, budget, "the next link's session", func() bool { return conn.ParkedSessions() == 1 })
	if !senderSession(conn, link).Ended() {
		t.Error("the sink began a second session before it had ended the cut link's")
	}
	letGo()
	if err := <-next; err != nil {
		t.Fatalf("the publication after the one that was cut: %v", err)
	}
	checkNoLoss(t, f)
}

// TestACutLinkIsReplacedWithoutTheAnswersOfASilentPeer has a peer that never
// answers the transfers of a link that was cut.
func TestACutLinkIsReplacedWithoutTheAnswersOfASilentPeer(t *testing.T) {
	assertUnanswered := func(t *testing.T, outcomes <-chan error) {
		t.Helper()
		for range wholeSends {
			if err := <-outcomes; !mq.IsAmbiguous(err) {
				t.Errorf("a publication the peer never answered: %v, ambiguous %v, want an ambiguous failure", err, mq.IsAmbiguous(err))
			}
		}
	}

	t.Run("after the operation timeout", func(t *testing.T) {
		f := openWith(t, testProfile(), aq.Config{OperationTimeout: 200 * time.Millisecond}, unansweredSends())
		snk := f.sink(mq.SinkConfig{Topic: "topic"})
		outcomes := publishWhole(t, f, snk)
		link := cutOne(t, f, snk)
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		if err := snk.Publish(ctx, &mq.Message{Body: []byte("small")}, nil); err != nil {
			t.Errorf("the publication after the one that was cut: %v", err)
		}
		if !link.Detached() {
			t.Error("the sink replaced the cut link without detaching it")
		}
		assertUnanswered(t, outcomes)
		checkNoLoss(t, f)
	})

	t.Run("when the sink closes", func(t *testing.T) {
		f := openWith(t, testProfile(), aq.Config{}, unansweredSends())
		snk := f.sink(mq.SinkConfig{Topic: "topic"})
		outcomes := publishWhole(t, f, snk)
		link := cutOne(t, f, snk)
		waiting := make(chan error, 1)
		go func() { waiting <- snk.Publish(context.Background(), &mq.Message{Body: []byte("small")}, nil) }()
		start := time.Now()
		if err := snk.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if took := time.Since(start); took > budget {
			t.Errorf("Close took %v, waiting for an answer that never came", took)
		}
		if !link.Detached() {
			t.Error("Close returned with the cut link still attached")
		}
		assertCode(t, <-waiting, mq.CodeClosed, "a publication that waited for the next link")
		assertUnanswered(t, outcomes)
		if n := len(f.peer.LastConn().Sessions()); n != 1 {
			t.Errorf("the sink began %d sessions, want none for a link it closed without", n)
		}
	})
}

// TestACallbackCanPublishAfterACut publishes again from the callback of a
// publication while others behind it wait for their answers on a link that was
// cut.
//
// The callback runs on the goroutine that hears of those answers. A next link
// that only that goroutine could let through would leave the callback waiting
// for itself.
func TestACallbackCanPublishAfterACut(t *testing.T) {
	peer := newPeer()
	peer.PlanSends(clientHold(), clientHold(), client.SendPlan{Cut: true})
	f := openWith(t, testProfile(), aq.Config{}, peer)
	snk := f.sink(mq.SinkConfig{Topic: "topic"})
	cut := make(chan struct{})
	fromCallback, behind := make(chan error, 1), make(chan error, 1)
	if err := snk.PublishAsync(context.Background(), &mq.Message{Body: []byte("first")}, nil, func(error) {
		<-cut
		fromCallback <- snk.Publish(context.Background(), &mq.Message{Body: []byte("again")}, nil)
	}); err != nil {
		t.Fatalf("PublishAsync: %v", err)
	}
	if err := snk.PublishAsync(context.Background(), &mq.Message{Body: []byte("behind")}, nil,
		func(err error) { behind <- err }); err != nil {
		t.Fatalf("PublishAsync: %v", err)
	}
	link := cutOne(t, f, snk)
	for range 2 {
		link.ResolveHeld(0, &amqp.StateAccepted{})
	}
	close(cut)
	select {
	case err := <-fromCallback:
		if err != nil {
			t.Errorf("the publication from the callback: %v", err)
		}
	case <-time.After(budget):
		t.Fatal("a publication from a callback still waits for a link although every transfer has its answer")
	}
	if err := <-behind; err != nil {
		t.Errorf("a publication the peer accepted before the cut link was detached: %v, ambiguous %v", err, mq.IsAmbiguous(err))
	}
	checkNoLoss(t, f)
}

// TestACallbackCanPublishAfterADetach is the same for a link the peer detaches
// while the last transfer on it has still to join the sink's queue.
//
// The next link waited for that one's answer, and only the callback's own
// goroutine could hear it, so the callback was held for OperationTimeout.
func TestACallbackCanPublishAfterADetach(t *testing.T) {
	late := make(chan struct{})
	peer := newPeer()
	peer.PlanSends(clientHold(), client.SendPlan{Hold: true, Late: late})
	f := openWith(t, testProfile(), aq.Config{}, peer)
	snk := f.sink(mq.SinkConfig{Topic: "topic"})
	called, again := make(chan struct{}), make(chan struct{})
	fromCallback, behind := make(chan error, 1), make(chan error, 1)
	if err := snk.PublishAsync(context.Background(), &mq.Message{Body: []byte("first")}, nil, func(error) {
		close(called)
		<-again
		fromCallback <- snk.Publish(context.Background(), &mq.Message{Body: []byte("again")}, nil)
	}); err != nil {
		t.Fatalf("PublishAsync: %v", err)
	}
	go func() {
		if err := snk.PublishAsync(context.Background(), &mq.Message{Body: []byte("late")}, nil,
			func(err error) { behind <- err }); err != nil {
			behind <- err
		}
	}()
	link := f.sender(budget)
	waitFor(t, budget, "both transfers to go out", func() bool { return link.Held() == 2 })
	link.Detach(nil)
	<-called
	// Time for a retirement that does not wait for the late one.
	time.Sleep(20 * time.Millisecond)
	close(late)
	close(again)
	select {
	case err := <-fromCallback:
		if err != nil {
			t.Errorf("the publication from the callback: %v", err)
		}
	case <-time.After(budget):
		t.Fatal("a publication from a callback waits for a link that waits for the callback's own goroutine")
	}
	if err := <-behind; !mq.IsAmbiguous(err) {
		t.Errorf("a publication whose link went before its answer: %v, want an ambiguous failure", err)
	}
}

// TestAPublicationIsQueuedBeforeTheNextOneGoesOut keeps a publication whose
// transfer has gone out from joining the sink's queue, and publishes again.
//
// The next transfer can be cut, and the retirement of its link hears the
// answers to what is in the queue. It would miss one that joined later.
func TestAPublicationIsQueuedBeforeTheNextOneGoesOut(t *testing.T) {
	f := open(t, testProfile(), aq.Config{})
	snk := f.sink(mq.SinkConfig{Topic: "topic"})
	letGo := sync.OnceFunc(aq.HoldQueueForTest(snk))
	defer letGo()
	outcomes := make(chan error, 2)
	go func() {
		if err := snk.PublishAsync(context.Background(), &mq.Message{Body: []byte("first")}, nil,
			func(err error) { outcomes <- err }); err != nil {
			outcomes <- err
		}
	}()
	link := f.sender(budget)
	waitFor(t, budget, "the first transfer to go out", func() bool { return len(link.Sent()) == 1 })
	go func() { outcomes <- snk.Publish(context.Background(), &mq.Message{Body: []byte("second")}, nil) }()
	// Time for a transfer that does not wait.
	time.Sleep(20 * time.Millisecond)
	if n := len(link.Sent()); n != 1 {
		t.Errorf("%d transfers have gone out although the first has not joined the queue", n)
	}
	letGo()
	for range 2 {
		if err := <-outcomes; err != nil {
			t.Errorf("a publication the peer accepted: %v", err)
		}
	}
}

// TestACloseEndsAPublicationFromACallback closes a sink, or its backend, while a
// callback publishes again behind a link that was cut and the peer answers no
// transfer of that link any more.
//
// The close waits for the sink's worker, and the worker for what the retirement
// of the link hears, so the close has to end that as well.
func TestACloseEndsAPublicationFromACallback(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(f *fixture, snk *aq.Sink) error
	}{
		{name: "the sink", close: func(_ *fixture, snk *aq.Sink) error { return snk.Close() }},
		{name: "the backend", close: func(f *fixture, _ *aq.Sink) error { return f.b.Close() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := openWith(t, testProfile(), aq.Config{}, unansweredSends())
			snk := f.sink(mq.SinkConfig{Topic: "topic"})
			cut, inside := make(chan struct{}), make(chan struct{})
			fromCallback, others := make(chan error, 1), make(chan error, wholeSends)
			if err := snk.PublishAsync(context.Background(), &mq.Message{Body: []byte("first")}, nil, func(error) {
				<-cut
				close(inside)
				fromCallback <- snk.Publish(context.Background(), &mq.Message{Body: []byte("again")}, nil)
			}); err != nil {
				t.Fatalf("PublishAsync: %v", err)
			}
			for range wholeSends - 1 {
				if err := snk.PublishAsync(context.Background(), &mq.Message{Body: []byte("unanswered")}, nil,
					func(err error) { others <- err }); err != nil {
					t.Fatalf("PublishAsync: %v", err)
				}
			}
			cutOne(t, f, snk).ResolveHeld(0, &amqp.StateAccepted{})
			close(cut)
			<-inside
			// Time for the callback's publication to wait for its link.
			time.Sleep(20 * time.Millisecond)
			start := time.Now()
			if err := tc.close(f, snk); err != nil {
				t.Errorf("Close: %v", err)
			}
			if took := time.Since(start); took > budget {
				t.Errorf("Close took %v, waiting for answers that never came", took)
			}
			err := <-fromCallback
			assertCode(t, err, mq.CodeClosed, "the publication from the callback")
			if mq.IsAmbiguous(err) {
				t.Errorf("the publication from the callback sent nothing and is ambiguous: %v", err)
			}
			for range wholeSends - 1 {
				if err := <-others; !mq.IsAmbiguous(err) {
					t.Errorf("a publication the peer never answered: %v, want an ambiguous failure", err)
				}
			}
		})
	}
}

// TestAWaitForCreditLeavesItsLink ends publications that the peer grants no
// credit, while others on the link wait for their dispositions.
//
// They have sent nothing, so the link is as good as it was. The sink used to
// take one for a cut and replace the link, and the second of them detached the
// first link before its answers came: on RabbitMQ, which grants 170 credits
// until it has confirmed some, a queue that stood still for six seconds made
// 100 of 100 patient publications ambiguous.
func TestAWaitForCreditLeavesItsLink(t *testing.T) {
	peer := newPeer()
	peer.PlanSends(clientHold(), clientHold(), clientHold(),
		client.SendPlan{NoCredit: true}, client.SendPlan{NoCredit: true}, client.SendPlan{NoCredit: true})
	f := openWith(t, testProfile(), aq.Config{}, peer)
	snk := f.sink(mq.SinkConfig{Topic: "topic"})
	outcomes := publishWhole(t, f, snk)
	for range 3 {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		err := snk.Publish(ctx, &mq.Message{Body: []byte("hurried")}, nil)
		cancel()
		assertCode(t, err, mq.CodeResourceExhausted, "a publication the peer granted no credit")
		if mq.IsAmbiguous(err) {
			t.Errorf("a publication that sent nothing is ambiguous: %v", err)
		}
	}
	link := f.sender(budget)
	for range wholeSends {
		if !link.ResolveHeld(0, &amqp.StateAccepted{}) {
			t.Fatal("the peer does not hold the others' transfers any more")
		}
		if err := <-outcomes; err != nil {
			t.Errorf("a publication the peer accepted: %v, ambiguous %v", err, mq.IsAmbiguous(err))
		}
	}
	if err := snk.Publish(context.Background(), &mq.Message{Body: []byte("next")}, nil); err != nil {
		t.Errorf("the next publication: %v", err)
	}
	if n := len(f.peer.LastConn().Senders()); n != 1 {
		t.Errorf("the sink attached %d links, want the one it had", n)
	}
	checkNoLoss(t, f)
}

// TestAWaitThatEndsLeavesItsLink is the other side: a publication that gives
// up waiting for its disposition has sent the whole of its transfer, so the
// link is as good as it was.
func TestAWaitThatEndsLeavesItsLink(t *testing.T) {
	peer := newPeer()
	peer.PlanSends(clientHold())
	f := openWith(t, testProfile(), aq.Config{}, peer)
	snk := f.sink(mq.SinkConfig{Topic: "topic"})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := snk.Publish(ctx, &mq.Message{Body: []byte("unanswered")}, nil)
	assertCode(t, err, mq.CodeDeadlineExceeded, "a publication whose disposition did not come in time")
	if !mq.IsAmbiguous(err) {
		t.Errorf("a publication whose disposition did not come in time is not ambiguous: %v", err)
	}
	if err := snk.Publish(context.Background(), &mq.Message{Body: []byte("next")}, nil); err != nil {
		t.Fatalf("the next publication: %v", err)
	}
	if n := len(f.peer.LastConn().Senders()); n != 1 {
		t.Errorf("the sink attached %d links, want the one it had", n)
	}
}

// TestACutCopyLeavesTheNextOneAFreshLink is [TestACutPublishLeavesTheNextOneAFreshLink]
// for the two links a source sends on: a dead-letter copy cut by its caller's
// context, and a move to the back cut by the operation timeout.
func TestACutCopyLeavesTheNextOneAFreshLink(t *testing.T) {
	t.Run("dead letter", func(t *testing.T) {
		p := testProfile()
		p.DeadLetterAddress = func(topic, _ string) (string, error) { return "DLQ." + topic, nil }
		peer := newPeer()
		peer.PlanSends(client.SendPlan{Cut: true})
		f := openWith(t, p, aq.Config{}, peer)
		src := f.source(mq.SourceConfig{Prefetch: 2})
		dead := mq.NackOptions{Action: mq.NackActionDeadLetter}
		rcv, d1 := deliverAndFetch(t, f, src, "tag-1", "large")

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		failed := make(chan error, 1)
		go func() { failed <- src.Settler().Nack(ctx, &d1, dead) }()
		awaitPart(t, f)
		cancel()
		if err := <-failed; err == nil {
			t.Fatal("the rejection succeeded although its copy was cut")
		}
		if n := len(rcv.Dispositions()); n != 0 {
			t.Fatalf("the original was settled %d time(s) although its copy was cut", n)
		}

		if err := src.Settler().Nack(context.Background(), &d1, dead); err != nil {
			t.Fatalf("rejecting it again: %v", err)
		}
		if got := rcv.Dispositions(); len(got) != 1 || got[0].Disposition.Outcome != client.OutcomeRejected {
			t.Fatalf("the original was settled with %+v, want one `rejected`", got)
		}
		checkNoLoss(t, f)
	})

	t.Run("move to the back", func(t *testing.T) {
		p := testProfile()
		p.Undecodable = aq.UndecodableToBack
		peer := newPeer()
		peer.PlanSends(client.SendPlan{Cut: true})
		f := openWith(t, p, aq.Config{OperationTimeout: 50 * time.Millisecond}, peer)
		src := f.source(mq.SourceConfig{Prefetch: 2})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		fetched := make(chan struct{})
		go func() {
			defer close(fetched)
			_, _ = src.Fetch(ctx, make([]mq.DriverDelivery, 1))
		}()
		defer func() { cancel(); <-fetched }()

		rcv := f.receiver(budget)
		rcv.Deliver(&amqp.Message{DeliveryTag: []byte("cut"), Sequence: [][]any{{int64(1)}}})
		waitDispositions(t, rcv, 1)
		rcv.Deliver(&amqp.Message{DeliveryTag: []byte("next"), Sequence: [][]any{{int64(1)}}})
		if got := waitDispositions(t, rcv, 2)[1]; got.Disposition.Outcome != client.OutcomeAccepted {
			t.Errorf("the next delivery was settled with %+v, want `accepted` after its move", got)
		}
		checkNoLoss(t, f)
	})
}

// TestAnAttachOutlivesTheCallThatStartedIt ends a call while the peer is still
// to answer the session its link needs.
//
// go-amqp abandons a session whose context ends, and ends it when the next one
// begins. Artemis closes the connection when that comes before its own answer,
// so 24 publishers that gave up early cost one client 51 connections in eight
// seconds. The attach therefore goes on, and the next call finds its link.
func TestAnAttachOutlivesTheCallThatStartedIt(t *testing.T) {
	deadLetters := testProfile()
	deadLetters.DeadLetterAddress = func(topic, _ string) (string, error) { return "DLQ." + topic, nil }
	for _, tc := range []struct {
		name string
		// setup returns the call that needs a link.
		setup func(t *testing.T, f *fixture) (call func(ctx context.Context) error)
		// attached runs once the link is there, or is nil.
		attached func(f *fixture)
	}{
		{name: "Publish", setup: func(_ *testing.T, f *fixture) func(ctx context.Context) error {
			snk := f.sink(mq.SinkConfig{Topic: "topic"})
			return func(ctx context.Context) error {
				return snk.Publish(ctx, &mq.Message{Body: []byte("x")}, nil)
			}
		}},
		{name: "Nack to a dead-letter address", setup: func(t *testing.T, f *fixture) func(ctx context.Context) error {
			src := f.source(mq.SourceConfig{Prefetch: 2})
			_, d := deliverAndFetch(t, f, src, "tag-1", "x")
			return func(ctx context.Context) error {
				return src.Settler().Nack(ctx, &d, mq.NackOptions{Action: mq.NackActionDeadLetter})
			}
		}},
		{name: "Fetch", setup: func(_ *testing.T, f *fixture) func(ctx context.Context) error {
			src := f.source(mq.SourceConfig{})
			return func(ctx context.Context) error {
				_, err := src.Fetch(ctx, make([]mq.DriverDelivery, 1))
				return err
			}
		}, attached: func(f *fixture) { f.receiver(budget).Deliver(message("tag-1", "x")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := open(t, deadLetters, aq.Config{})
			call := tc.setup(t, f)
			conn := f.peer.LastConn()
			begun := len(conn.Sessions())
			letGo := f.peer.HoldSessions()
			defer letGo()

			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			if err := call(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("a call that ended before its link attached: %v, want its deadline", err)
			}
			if n := conn.ParkedSessions(); n != 1 {
				t.Fatalf("%d sessions wait for the peer after the call ended, want the one it began", n)
			}
			letGo()
			waitFor(t, budget, "the link to attach", func() bool { return len(conn.Sessions()) == begun+1 })
			if tc.attached != nil {
				tc.attached(f)
			}
			if err := call(context.Background()); err != nil {
				t.Fatalf("the next call: %v", err)
			}
			if n := len(conn.Sessions()); n != begun+1 {
				t.Errorf("%d sessions were begun, want the one whose attach went on", n-begun)
			}
			checkNoLoss(t, f)
		})
	}
}

// TestCallersShareOneAttach has many publishers in need of a link the peer is
// slow to attach. Each leaves at its own deadline, and one attach serves those
// that wait.
func TestCallersShareOneAttach(t *testing.T) {
	f := open(t, testProfile(), aq.Config{})
	snk := f.sink(mq.SinkConfig{Topic: "topic"})
	letGo := f.peer.HoldSessions()
	defer letGo()
	const patient = 8
	outcomes := make(chan error, patient)
	for range patient {
		go func() { outcomes <- snk.Publish(context.Background(), &mq.Message{Body: []byte("patient")}, nil) }()
	}
	conn := f.peer.LastConn()
	waitFor(t, budget, "the attach to begin", func() bool { return conn.ParkedSessions() == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	assertCode(t, snk.Publish(ctx, &mq.Message{Body: []byte("impatient")}, nil), mq.CodeDeadlineExceeded,
		"a publication whose deadline came before the link")
	letGo()
	for range patient {
		if err := <-outcomes; err != nil {
			t.Errorf("a publication that waited for the link: %v", err)
		}
	}
	if n := len(conn.Sessions()); n != 1 {
		t.Errorf("%d sessions were begun for one sink, want 1", n)
	}
}

// TestCloseEndsAnAttachWithItsLink closes a sink and a source whose attach the
// peer has still to answer: the link that comes of it is detached, not left on
// a connection the client keeps.
func TestCloseEndsAnAttachWithItsLink(t *testing.T) {
	f := open(t, testProfile(), aq.Config{})
	snk := f.sink(mq.SinkConfig{Topic: "topic"})
	src := f.source(mq.SourceConfig{})
	letGo := f.peer.HoldSessions()
	defer letGo()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := snk.Publish(ctx, &mq.Message{Body: []byte("x")}, nil); err == nil {
		t.Fatal("a publication succeeded without a link")
	}
	if _, err := src.Fetch(ctx, make([]mq.DriverDelivery, 1)); err == nil {
		t.Fatal("a fetch succeeded without a link")
	}
	// The source's own first fetch may have ended before it began a session.
	fctx, fcancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer fcancel()
	if _, err := src.Fetch(fctx, make([]mq.DriverDelivery, 1)); err == nil {
		t.Fatal("a fetch succeeded without a link")
	}
	closed := make(chan error, 2)
	go func() { closed <- snk.Close() }()
	go func() { closed <- src.Close() }()
	letGo()
	for range 2 {
		if err := <-closed; err != nil {
			t.Errorf("Close: %v", err)
		}
	}
	for i, sess := range f.peer.LastConn().Sessions() {
		if !sess.Ended() {
			t.Errorf("session %d is still begun after its owner closed", i)
		}
	}
	checkNoLoss(t, f)
}

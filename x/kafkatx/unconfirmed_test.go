package kafkatx_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/x/kafkatx"
)

// The tests in this file are about a commit whose outcome the client never
// learns. The broker ends the transaction, through a copy of the EndTxn that
// another client sends, and the client is answered with something else, as it
// is when a coordinator fails over or a caller gives up at the wrong moment.

// lostAnswers are the ways a client fails to learn what its commit did.
var lostAnswers = []struct {
	name string
	// cutsCtx is whether the commit's own ctx ends before the answer;
	// otherwise the broker answers UNKNOWN_SERVER_ERROR.
	cutsCtx bool
}{
	{name: "the broker answers UNKNOWN_SERVER_ERROR"},
	{name: "ctx ends before the answer", cutsCtx: true},
}

// endLog counts the EndTxn requests a cluster was sent by the client under
// test.
type endLog struct {
	commits, aborts atomic.Int32
}

// loseTheAnswer makes the cluster end the transaction of the first commit it
// is sent, as a commit or, when undone is set, as an abort, and keep that from
// the client: it runs cut and drops the request when cut is not nil, and
// answers UNKNOWN_SERVER_ERROR otherwise. Every later EndTxn is the cluster's
// own to answer.
func loseTheAnswer(tb testing.TB, c *kfake.Cluster, undone bool, cut func()) *endLog {
	tb.Helper()
	side, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.ClientID("side"))
	if err != nil {
		tb.Fatalf("the client that ends the transaction: %v", err)
	}
	tb.Cleanup(side.Close)
	log := new(endLog)
	var copied atomic.Bool
	c.ControlKey(kmsg.EndTxn.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		r := req.(*kmsg.EndTxnRequest)
		if copied.CompareAndSwap(true, false) {
			return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false): the copy, which the cluster answers
		}
		if !r.Commit {
			log.aborts.Add(1)
			return nil, nil, false //nolint:nilnil // as above, the cluster answers
		}
		if log.commits.Add(1) != 1 {
			return nil, nil, false //nolint:nilnil // as above, the cluster answers
		}
		cp := *r
		cp.Commit = !undone
		copied.Store(true)
		c.SleepControl(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := side.Request(ctx, &cp)
			if err == nil {
				err = kerr.ErrorForCode(resp.(*kmsg.EndTxnResponse).ErrorCode)
			}
			if err != nil {
				tb.Errorf("ending the transaction with a copy of the EndTxn: %v", err)
			}
			if cut != nil {
				cut()
			}
		})
		if cut != nil {
			return nil, errors.New("the connection dropped"), true
		}
		resp := r.ResponseKind().(*kmsg.EndTxnResponse)
		resp.Version = r.Version
		resp.ErrorCode = kerr.UnknownServerError.Code
		return resp, nil, true
	})
	return log
}

// produceAll puts values on topic with a client of its own, built with opts.
func produceAll(tb testing.TB, c *kfake.Cluster, topic string, values []string, opts ...kgo.Opt) {
	tb.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(c.ListenAddrs()...)}, opts...)...)
	if err != nil {
		tb.Fatalf("kgo.NewClient: %v", err)
	}
	defer cl.Close()
	for _, v := range values {
		if err := cl.ProduceSync(tb.Context(), &kgo.Record{Topic: topic, Value: []byte(v)}).FirstErr(); err != nil {
			tb.Fatalf("producing %q to %s: %v", v, topic, err)
		}
	}
}

// committedUntil is every record a read-committed reader of topic, built with
// opts, sees up to and including the first one whose value is last.
func committedUntil(tb testing.TB, c *kfake.Cluster, topic, last string, opts ...kgo.Opt) []string {
	tb.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	}, opts...)...)
	if err != nil {
		tb.Fatalf("kgo.NewClient: %v", err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(tb.Context(), 15*time.Second)
	defer cancel()
	var got []string
	for {
		for _, r := range cl.PollFetches(ctx).Records() {
			got = append(got, string(r.Value))
		}
		if slices.Contains(got, last) {
			return got
		}
		if ctx.Err() != nil {
			tb.Fatalf("a read-committed reader of %s saw %q and never %q", topic, got, last)
		}
	}
}

// TestASessionWhoseCommitIsUnknownHandsOutNoInputAgain: the broker commits a
// session's transaction and the session never learns it. The next Do went back
// to the offsets the client knew of, handed out the same input, and committed
// its output a second time. Now every later Do is refused before its function
// runs, and a session built in place of that one starts at the offsets the
// broker committed.
func TestASessionWhoseCommitIsUnknownHandsOutNoInputAgain(t *testing.T) {
	for _, tc := range lostAnswers {
		t.Run(tc.name, func(t *testing.T) {
			in, out := "tx-unknown-in", "tx-unknown-out"
			c := cluster(t, in, out)
			produceAll(t, c, in, []string{"a", "b", "c"})
			// derive is an application's read-process-write: one poll that
			// has records, and a derived record for each.
			var handed []string
			derive := func(sess *kgo.GroupTransactSession) func(context.Context) error {
				return func(ctx context.Context) error {
					for {
						fs := sess.PollFetches(ctx)
						if err := fs.Err0(); err != nil {
							return err
						}
						for _, r := range fs.Records() {
							handed = append(handed, string(r.Value))
							if err := sess.ProduceSync(ctx, &kgo.Record{Topic: out, Value: r.Value}).FirstErr(); err != nil {
								return err
							}
						}
						if fs.NumRecords() > 0 {
							return nil
						}
					}
				}
			}
			start := func() (*kgo.GroupTransactSession, *kafkatx.Session) {
				sess := session(t, c, "tx-unknown", "g-unknown", in,
					kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kafkatx.TrackRecords())
				s, err := kafkatx.WrapSession(sess)
				if err != nil {
					t.Fatalf("WrapSession: %v", err)
				}
				return sess, s
			}

			sess, s := start()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var cut func()
			if tc.cutsCtx {
				cut = cancel
			}
			loseTheAnswer(t, c, false, cut)
			committed, err := s.Do(ctx, derive(sess))
			if committed || !mq.IsAmbiguous(err) || !errors.Is(err, mq.ErrSettlementUnknown) {
				t.Fatalf("Do = committed %v, %v (ambiguous %v), want ErrSettlementUnknown for a commit whose answer was lost",
					committed, err, mq.IsAmbiguous(err))
			}
			for i := range 2 {
				next, cancelNext := context.WithTimeout(t.Context(), 2*time.Second)
				committed, err := s.Do(next, derive(sess))
				cancelNext()
				if committed || mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || mq.IsAmbiguous(err) {
					t.Errorf("Do %d after a commit nobody confirmed = committed %v, %v (code %v, retryable %v, ambiguous %v), want CodeConflict, definite and not retryable: only a new session can go on",
						i+2, committed, err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
				}
			}
			if want := []string{"a", "b", "c"}; !slices.Equal(handed, want) {
				t.Errorf("the session handed out %q, want %q: it went on after a commit it could not confirm", handed, want)
			}

			// The way on: a new session, which starts at the group's offsets.
			sess.CloseAllowingRebalance()
			produceAll(t, c, in, []string{"d"})
			sess, s = start()
			next, cancelNext := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancelNext()
			if committed, err := s.Do(next, derive(sess)); err != nil || !committed {
				t.Fatalf("Do on a session built in its place = committed %v, %v", committed, err)
			}
			if got, want := committedUntil(t, c, out, "d"), []string{"a", "b", "c", "d"}; !slices.Equal(got, want) {
				t.Errorf("a read-committed reader of the output sees %q, want %q: one derived record for each input", got, want)
			}
		})
	}
}

// TestACommitWhoseOutcomeIsUnknownIsLearntByCommittingAgain: the broker
// commits a producer's transaction and the producer never learns it. An abort in
// the commit's place told the caller the transaction had ended without its
// records, when a reader already saw them. Nothing aborts it now, an Abort is
// refused, and the same Commit asked for again sends the same EndTxn and learns
// the answer.
func TestACommitWhoseOutcomeIsUnknownIsLearntByCommittingAgain(t *testing.T) {
	for _, tc := range lostAnswers {
		t.Run(tc.name, func(t *testing.T) {
			out := "tx-learnt"
			c := cluster(t, out)
			cl := trackedClient(t, c, "tx-learnt")
			produce := func(value string) func(context.Context) error {
				return func(ctx context.Context) error {
					return cl.ProduceSync(ctx, &kgo.Record{Topic: out, Value: []byte(value)}).FirstErr()
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var cut func()
			if tc.cutsCtx {
				cut = cancel
			}
			ends := loseTheAnswer(t, c, false, cut)
			tx, err := kafkatx.NewWithClient(cl)
			if err != nil {
				t.Fatalf("NewWithClient: %v", err)
			}
			if err := tx.Begin(); err != nil {
				t.Fatalf("Begin: %v", err)
			}
			if err := produce("once")(ctx); err != nil {
				t.Fatalf("producing inside the transaction: %v", err)
			}
			if err := tx.Commit(ctx); !mq.IsAmbiguous(err) || !errors.Is(err, mq.ErrSettlementUnknown) {
				t.Fatalf("Commit = %v (ambiguous %v), want ErrSettlementUnknown for a commit whose answer was lost", err, mq.IsAmbiguous(err))
			}
			if tx.Ended() {
				t.Fatal("Commit ended a transaction it got no answer for, so nothing can learn that it committed")
			}
			if err := tx.Abort(t.Context()); mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || mq.IsAmbiguous(err) || !strings.Contains(err.Error(), "call Commit again to learn it") {
				t.Fatalf("Abort after a commit nobody confirmed = %v (code %v, retryable %v, ambiguous %v), want CodeConflict, definite and not retryable, that says to call Commit again to learn it: an abort cannot tell whether the commit happened",
					err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
			}
			next, err := kafkatx.NewWithClient(cl)
			if err != nil {
				t.Fatalf("NewWithClient: %v", err)
			}
			if err := next.Begin(); mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) {
				t.Fatalf("a Begin while an earlier commit is unconfirmed = %v (code %v, retryable %v), want CodeConflict, not retryable",
					err, mq.CodeOf(err), mq.IsRetryable(err))
			}

			if err := tx.Commit(t.Context()); err != nil {
				t.Fatalf("Commit asked for again = %v, want nil: the broker committed the transaction", err)
			}
			if !tx.Ended() {
				t.Fatal("the confirmed commit did not end the transaction")
			}
			if n := ends.aborts.Load(); n != 0 {
				t.Fatalf("the client sent %d aborts of a transaction the broker had committed", n)
			}
			if err := next.Do(t.Context(), produce("next")); err != nil {
				t.Fatalf("the next transaction = %v", err)
			}
			if got, want := committedUntil(t, c, out, "next"), []string{"once", "next"}; !slices.Equal(got, want) {
				t.Fatalf("a read-committed reader sees %q, want %q", got, want)
			}
		})
	}
}

// TestACommitThatDidNotHappenIsLearntByCommittingAgain: the broker aborts a
// transaction while the producer cannot tell what its commit did, as it aborts
// one that timed out. The commit asked for again is answered
// INVALID_TXN_STATE, which is a definite answer: nothing was committed, and the
// work can be done again. franz-go drops the transaction at that answer, and
// returns nil for the end of a transaction it does not hold, so a Commit after
// it would have reported success. It is refused.
func TestACommitThatDidNotHappenIsLearntByCommittingAgain(t *testing.T) {
	for _, tc := range lostAnswers {
		t.Run(tc.name, func(t *testing.T) {
			out := "tx-undone"
			c := cluster(t, out)
			cl := trackedClient(t, c, "tx-undone")
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var cut func()
			if tc.cutsCtx {
				cut = cancel
			}
			loseTheAnswer(t, c, true, cut)
			tx, err := kafkatx.NewWithClient(cl)
			if err != nil {
				t.Fatalf("NewWithClient: %v", err)
			}
			if err := tx.Begin(); err != nil {
				t.Fatalf("Begin: %v", err)
			}
			if err := cl.ProduceSync(ctx, &kgo.Record{Topic: out, Value: []byte("undone")}).FirstErr(); err != nil {
				t.Fatalf("producing inside the transaction: %v", err)
			}
			if err := tx.Commit(ctx); !mq.IsAmbiguous(err) || !errors.Is(err, mq.ErrSettlementUnknown) {
				t.Fatalf("Commit = %v (ambiguous %v), want ErrSettlementUnknown for a commit whose answer was lost", err, mq.IsAmbiguous(err))
			}
			err = tx.Commit(t.Context())
			if !errors.Is(err, kerr.InvalidTxnState) || mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || mq.IsAmbiguous(err) {
				t.Fatalf("Commit asked for again = %v (code %v, retryable %v, ambiguous %v), want a definite CodeConflict wrapping INVALID_TXN_STATE: the broker aborted the transaction",
					err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
			}
			for i := range 2 {
				if err := tx.Commit(t.Context()); mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || mq.IsAmbiguous(err) {
					t.Fatalf("Commit %d after the broker said that nothing was committed = %v (code %v, retryable %v, ambiguous %v), want CodeConflict, definite and not retryable",
						i+3, err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
				}
			}
			if tx.Ended() {
				t.Fatal("a commit that did not happen marked the transaction ended")
			}
			produceAll(t, c, out, []string{"after"})
			if got, want := committedUntil(t, c, out, "after"), []string{"after"}; !slices.Equal(got, want) {
				t.Fatalf("a read-committed reader sees %q, want %q: the broker aborted the transaction", got, want)
			}
		})
	}
}

// TestASecondCommitWhileOneIsAskingIsUnknown: two calls ask at once for a
// commit nobody has confirmed. The second one cannot know the outcome before the
// first has learnt it. ErrAlreadyEnded would say that there is nothing left to
// learn, and the caller would go on without knowing whether to publish again.
func TestASecondCommitWhileOneIsAskingIsUnknown(t *testing.T) {
	out := "tx-both"
	c := cluster(t, out)
	cl := trackedClient(t, c, "tx-both")
	loseTheAnswer(t, c, false, nil)
	tx, err := kafkatx.NewWithClient(cl)
	if err != nil {
		t.Fatalf("NewWithClient: %v", err)
	}
	if err := tx.Begin(); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := cl.ProduceSync(t.Context(), &kgo.Record{Topic: out, Value: []byte("once")}).FirstErr(); err != nil {
		t.Fatalf("producing inside the transaction: %v", err)
	}
	if err := tx.Commit(t.Context()); !mq.IsAmbiguous(err) {
		t.Fatalf("Commit = %v (ambiguous %v), want an unknown outcome for a commit whose answer was lost", err, mq.IsAmbiguous(err))
	}

	asking, answered := make(chan struct{}), make(chan struct{})
	ask, answer := sync.OnceFunc(func() { close(asking) }), sync.OnceFunc(func() { close(answered) })
	defer answer()
	c.ControlKey(kmsg.EndTxn.Int16(), func(kmsg.Request) (kmsg.Response, error, bool) {
		ask()
		c.SleepControl(func() { <-answered })
		return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false): the cluster answers
	})
	first := make(chan error, 1)
	go func() { first <- tx.Commit(t.Context()) }()
	select {
	case <-asking:
	case err := <-first:
		t.Fatalf("Commit asked for again = %v before the broker was asked", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Commit asked for again did not ask the broker")
	}
	err = tx.Commit(t.Context())
	answer()
	if !mq.IsAmbiguous(err) || errors.Is(err, kafkatx.ErrAlreadyEnded) || !strings.Contains(err.Error(), "call Commit again to learn it") {
		t.Errorf("Commit while another call asks = %v (ambiguous %v), want an unknown outcome that says to call Commit again to learn it", err, mq.IsAmbiguous(err))
	}
	if err := <-first; err != nil {
		t.Fatalf("the Commit that asked = %v, want nil: the broker committed the transaction", err)
	}
}

// TestDoLearnsACommitWhoseAnswerWasLost: the broker commits or aborts the
// transaction of a Do that never learns it. The caller of Do may have no handle
// to ask again on, and every later Do on the client was refused until somebody
// did. Do now asks for the same commit again while ctx lives. Once ctx has ended
// it reports ErrSettlementUnknown, and the next Begin on the client asks.
func TestDoLearnsACommitWhoseAnswerWasLost(t *testing.T) {
	for _, tc := range lostAnswers {
		for _, undone := range []bool{false, true} {
			what := "committed"
			if undone {
				what = "aborted"
			}
			t.Run(tc.name+"/"+what, func(t *testing.T) {
				out := "tx-doagain"
				c := cluster(t, out)
				cl := trackedClient(t, c, "tx-doagain")
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				var cut func()
				if tc.cutsCtx {
					cut = cancel
				}
				ends := loseTheAnswer(t, c, undone, cut)
				tx, next := newTx(t, cl), newTx(t, cl)
				err := tx.Do(ctx, produceOne(cl, out, "once"))
				switch {
				case tc.cutsCtx:
					if !mq.IsAmbiguous(err) || !errors.Is(err, mq.ErrSettlementUnknown) || !errors.Is(err, context.Canceled) || tx.Ended() {
						t.Fatalf("Do whose ctx ended before the answer = %v (ambiguous %v, ended %v), want ErrSettlementUnknown wrapping ctx's error, on an open transaction",
							err, mq.IsAmbiguous(err), tx.Ended())
					}
				case undone:
					saysNewClient(t, "Do", err)
				case err != nil:
					t.Fatalf("Do = %v, want nil: the broker committed the transaction", err)
				}
				if undone {
					saysNewClient(t, "the next Begin", next.Begin())
					saysNewClient(t, "Commit on the first handle", tx.Commit(t.Context()))
					produceAll(t, c, out, []string{"after"})
					if got, want := committedUntil(t, c, out, "after"), []string{"after"}; !slices.Equal(got, want) {
						t.Fatalf("a read-committed reader sees %q, want %q: the broker aborted the transaction", got, want)
					}
					return
				}
				if err := next.Do(t.Context(), produceOne(cl, out, "next")); err != nil {
					t.Fatalf("the next transaction = %v", err)
				}
				if err := tx.Commit(t.Context()); tc.cutsCtx && err != nil {
					t.Fatalf("Commit on the first handle = %v, want nil: the next Begin learnt that it committed", err)
				}
				if n := ends.aborts.Load(); n != 0 {
					t.Fatalf("the client sent %d aborts of a transaction the broker had committed", n)
				}
				if got, want := committedUntil(t, c, out, "next"), []string{"once", "next"}; !slices.Equal(got, want) {
					t.Fatalf("a read-committed reader sees %q, want %q", got, want)
				}
			})
		}
	}
}

// TestTheNextBeginOnTheDriversProducerEndsWhatDoCouldNot is the same on a
// producer the Kafka driver opened, whose own ledger remembers the transaction.
//
// The driver's ledger has had a place for one since v1.1.7, so the test skips
// against an older release, as [TestTheDriversProducerTracksItsRecords] does.
func TestTheNextBeginOnTheDriversProducerEndsWhatDoCouldNot(t *testing.T) {
	if v, old := kafkaDriverForgetsTx(t); old {
		t.Skipf("built against Kafka driver %s, whose ledger has no place for a transaction Do could not end; the version bump of the next release runs this test", v)
	}
	out := "tx-driver-left"
	c := cluster(t, out)
	producer, _ := open(t, c, out, "tx-driver-left")
	cl, _ := producer.Native().(*kgo.Client)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	loseTheAnswer(t, c, false, cancel)
	tx, next := newTx(t, cl), newTx(t, cl)
	if err := tx.Do(ctx, produceOne(cl, out, "once")); !mq.IsAmbiguous(err) {
		t.Fatalf("Do whose ctx ended before the answer = %v, want ErrSettlementUnknown", err)
	}
	if err := next.Do(t.Context(), produceOne(cl, out, "next")); err != nil {
		t.Fatalf("the next transaction = %v", err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatalf("Commit on the first handle = %v, want nil: the next Begin learnt that it committed", err)
	}
	if got, want := committedUntil(t, c, out, "next"), []string{"once", "next"}; !slices.Equal(got, want) {
		t.Fatalf("a read-committed reader sees %q, want %q", got, want)
	}
}

// TestWithoutTrackRecordsOnlyTheHandleEndsWhatDoCouldNot: a client whose hooks
// remember no transaction cannot tell the next Begin of one Do could not end.
// That Begin is refused, and Do's error names the way on that there is.
func TestWithoutTrackRecordsOnlyTheHandleEndsWhatDoCouldNot(t *testing.T) {
	out := "tx-untracked-left"
	c := cluster(t, out)
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...), kgo.TransactionalID("tx-untracked-left"))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	t.Cleanup(cl.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	loseTheAnswer(t, c, false, cancel)
	tx, next := newTx(t, cl), newTx(t, cl)
	if err := tx.Do(ctx, produceOne(cl, out, "once")); !mq.IsAmbiguous(err) || !strings.Contains(err.Error(), "only Commit on this handle") {
		t.Fatalf("Do whose ctx ended before the answer = %v, want ErrSettlementUnknown that names Commit on this handle", err)
	}
	if err := next.Begin(); mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || !strings.Contains(err.Error(), "end it on the handle that began it") {
		t.Fatalf("the next Begin = %v (code %v, retryable %v), want a CodeConflict that says how the other transaction ends", err, mq.CodeOf(err), mq.IsRetryable(err))
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatalf("Commit asked for again = %v, want nil: the broker committed the transaction", err)
	}
	if err := next.Do(t.Context(), produceOne(cl, out, "next")); err != nil {
		t.Fatalf("the next transaction = %v", err)
	}
}

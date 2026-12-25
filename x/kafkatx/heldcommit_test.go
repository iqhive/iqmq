package kafkatx_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/x/kafkatx"
)

// The tests in this file are about a commit that franz-go gives up before it
// writes the EndTxn, on a failure it does not send an end again for. franz-go
// still holds that commit, and takes nothing else for the transaction until a
// broker has answered it. The tests run in synctest bubbles, on kfake's virtual
// network, so that a fault can last for minutes.

// network is a virtual network whose dials a test can fail.
type network struct {
	kfake.VirtualNetwork

	mu sync.Mutex
	// fault answers a dial in the network's place while it is set.
	fault func() (net.Conn, error)
}

// setFault makes fault answer every dial from now on, and nil ends that.
func (n *network) setFault(fault func() (net.Conn, error)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.fault = fault
}

// dial is a client's dialler.
func (n *network) dial(ctx context.Context, name, addr string) (net.Conn, error) {
	n.mu.Lock()
	fault := n.fault
	n.mu.Unlock()
	if fault != nil {
		return fault()
	}
	return n.DialContext(ctx, name, addr)
}

// virtualCluster starts a cluster on a virtual network of its own. Only a test
// in a synctest bubble may use it.
func virtualCluster(tb testing.TB, brokers int, topics ...string) (*network, *kfake.Cluster) {
	tb.Helper()
	n := &network{}
	ports := make([]int, brokers)
	for i := range ports {
		ports[i] = 19242 + i
	}
	c, err := kfake.NewCluster(kfake.NumBrokers(brokers), kfake.Ports(ports...), kfake.ListenFn(n.Listen), kfake.SeedTopics(1, topics...))
	if err != nil {
		tb.Fatalf("kfake cluster: %v", err)
	}
	tb.Cleanup(c.Close)
	return n, c
}

// virtualClient is a transactional client on n that closes a connection as
// soon as it is idle, so that an end after [idle] has to dial.
func virtualClient(tb testing.TB, n *network, c *kfake.Cluster, txnID string, opts ...kgo.Opt) *kgo.Client {
	tb.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.Dialer(n.dial),
		kgo.TransactionalID(txnID),
		kgo.ConnIdleTimeout(200 * time.Millisecond),
	}, opts...)...)
	if err != nil {
		tb.Fatalf("kgo.NewClient: %v", err)
	}
	tb.Cleanup(cl.Close)
	return cl
}

// idle waits until franz-go has closed the idle connections of a
// [virtualClient].
func idle() { time.Sleep(1500 * time.Millisecond) }

// giveUps are the failures franz-go does not send an end again for. start
// begins one, and the function it returns ends it.
var giveUps = []struct {
	name  string
	start func(n *network, c *kfake.Cluster) (end func())
	// after is how long the failure has to last before franz-go gives up.
	after time.Duration
}{
	{
		// One broker of a rolling certificate change, for one.
		name: "the coordinator's certificate does not verify",
		start: func(n *network, _ *kfake.Cluster) func() {
			return failDials(n, &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}})
		},
	},
	{
		// What golang.org/x/net/proxy returns for a broker the proxy cannot
		// reach.
		name: "the SOCKS5 proxy refuses the connection",
		start: func(n *network, _ *kfake.Cluster) func() {
			return failDials(n, &net.OpError{Op: "socks connect", Net: "tcp", Err: errors.New("unknown error general SOCKS server failure")})
		},
	},
	{
		name:  "the coordinator's lookup is answered UNKNOWN_SERVER_ERROR",
		start: failLookups,
	},
	{
		name:  "a load balancer accepts the connection and hangs up",
		start: func(n *network, _ *kfake.Cluster) func() { return hangUp(n) },
		after: time.Minute,
	},
}

// failDials fails every dial on n with err.
func failDials(n *network, err error) (end func()) {
	n.setFault(func() (net.Conn, error) { return nil, err })
	return func() { n.setFault(nil) }
}

// failLookups refuses one connection, after which franz-go looks the
// coordinator up again, and answers that lookup and every later one
// UNKNOWN_SERVER_ERROR.
func failLookups(n *network, c *kfake.Cluster) (end func()) {
	var ended atomic.Bool
	c.ControlKey(kmsg.FindCoordinator.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
		if ended.Load() {
			return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
		}
		c.KeepControl()
		r, _ := req.(*kmsg.FindCoordinatorRequest)
		resp, _ := r.ResponseKind().(*kmsg.FindCoordinatorResponse)
		resp.ErrorCode = kerr.UnknownServerError.Code
		for _, key := range r.CoordinatorKeys {
			one := kmsg.NewFindCoordinatorResponseCoordinator()
			one.Key, one.NodeID, one.ErrorCode = key, -1, kerr.UnknownServerError.Code
			resp.Coordinators = append(resp.Coordinators, one)
		}
		return resp, nil, true
	})
	n.setFault(func() (net.Conn, error) {
		n.setFault(nil)
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	})
	return func() {
		ended.Store(true)
		n.setFault(nil)
	}
}

// hangUp accepts every connection on n and closes it at its first request.
func hangUp(n *network) (end func()) {
	n.setFault(func() (net.Conn, error) {
		near, far := net.Pipe()
		go func() {
			_, _ = far.Read(make([]byte, 512))
			_ = far.Close()
		}()
		return near, nil
	})
	return func() { n.setFault(nil) }
}

// txTimeout is a transaction timeout no fault of these tests outlasts, within
// the 15 minutes a broker allows.
const txTimeout = 10 * time.Minute

// newTx is a new handle on cl.
func newTx(tb testing.TB, cl *kgo.Client) *kafkatx.Tx {
	tb.Helper()
	tx, err := kafkatx.NewWithClient(cl)
	if err != nil {
		tb.Fatalf("NewWithClient: %v", err)
	}
	return tx
}

// produceOne is a transaction's work: one record with value on topic.
func produceOne(cl *kgo.Client, topic, value string) func(context.Context) error {
	return func(ctx context.Context) error {
		return cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(value)}).FirstErr()
	}
}

// saysNewClient checks that err is a definite refusal that no retry gets past,
// and that it tells the caller what does.
func saysNewClient(tb testing.TB, what string, err error) {
	tb.Helper()
	if mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || mq.IsAmbiguous(err) {
		tb.Fatalf("%s = %v (code %v, retryable %v, ambiguous %v), want CodeConflict, definite and not retryable",
			what, err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
	}
	if !strings.Contains(err.Error(), "close it and open a new one") {
		tb.Fatalf("%s = %q, which does not say that only a new client can go on", what, err)
	}
}

// TestACommitFranzGoGaveUpUnsentIsSentByCommittingAgain: franz-go gives up on
// a commit whose EndTxn it never wrote, and still holds it. The handle read
// that definite failure as an end franz-go had dropped, so it refused the only
// call franz-go still took, the same commit, and franz-go refused the abort the
// handle asked for in its place. No transaction could begin on the client
// again, with the broker back and healthy.
func TestACommitFranzGoGaveUpUnsentIsSentByCommittingAgain(t *testing.T) {
	for _, tc := range giveUps {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				out := "tx-gaveup"
				n, c := virtualCluster(t, 1, out)
				cl := virtualClient(t, n, c, "tx-gaveup", kafkatx.TrackRecords(), kgo.TransactionTimeout(txTimeout))
				tx, next := newTx(t, cl), newTx(t, cl)
				if err := tx.Begin(); err != nil {
					t.Fatalf("Begin: %v", err)
				}
				if err := produceOne(cl, out, "once")(t.Context()); err != nil {
					t.Fatalf("producing inside the transaction: %v", err)
				}
				idle()
				end := tc.start(n, c)
				err := tx.Commit(t.Context())
				end()
				if mq.CodeOf(err) != mq.CodeUnavailable || !mq.IsRetryable(err) || mq.IsAmbiguous(err) || tx.Ended() {
					t.Fatalf("a commit whose end was never written = %v (code %v, retryable %v, ambiguous %v, ended %v), want CodeUnavailable, definite and retryable, on an open transaction",
						err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err), tx.Ended())
				}
				if !strings.Contains(err.Error(), "was not sent") || !strings.Contains(err.Error(), "call Commit again") {
					t.Fatalf("a commit whose end was never written = %q, which does not say so, or that the way on is to call Commit again", err)
				}
				if err := tx.Abort(t.Context()); mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || mq.IsAmbiguous(err) || !strings.Contains(err.Error(), "was not sent") || !strings.Contains(err.Error(), "call Commit again") {
					t.Fatalf("Abort while franz-go holds the commit = %v (code %v, retryable %v, ambiguous %v), want a definite CodeConflict that says the commit was not sent, and to call Commit again",
						err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
				}
				if err := next.Begin(); mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) {
					t.Fatalf("a Begin while another handle's commit is held = %v (code %v, retryable %v), want CodeConflict, not retryable",
						err, mq.CodeOf(err), mq.IsRetryable(err))
				}
				if err := tx.Commit(t.Context()); err != nil {
					t.Fatalf("Commit asked for again once the broker answers = %v, want nil", err)
				}
				if err := next.Do(t.Context(), produceOne(cl, out, "next")); err != nil {
					t.Fatalf("the next transaction = %v", err)
				}
				if got, want := committedUntil(t, c, out, "next", kgo.Dialer(n.dial)), []string{"once", "next"}; !slices.Equal(got, want) {
					t.Fatalf("a read-committed reader sees %q, want %q", got, want)
				}
			})
		})
	}
}

// TestDoAsksForItsCommitUntilABrokerAnswersIt: the caller of Do may have no
// handle to ask again on, so Do asks for a commit franz-go gave up again by
// itself. It returned the definite failure, and every later Do on the client
// was refused.
func TestDoAsksForItsCommitUntilABrokerAnswersIt(t *testing.T) {
	for _, tc := range giveUps {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				out := "tx-doasks"
				n, c := virtualCluster(t, 1, out)
				cl := virtualClient(t, n, c, "tx-doasks", kafkatx.TrackRecords(), kgo.TransactionTimeout(txTimeout))
				work := produceOne(cl, out, "once")
				err := newTx(t, cl).Do(t.Context(), func(ctx context.Context) error {
					if err := work(ctx); err != nil {
						return err
					}
					idle()
					time.AfterFunc(tc.after+10*time.Second, tc.start(n, c))
					return nil
				})
				if err != nil {
					t.Fatalf("Do = %v, want nil: the broker was back while ctx lived", err)
				}
				if err := newTx(t, cl).Do(t.Context(), produceOne(cl, out, "next")); err != nil {
					t.Fatalf("the next transaction = %v", err)
				}
				if got, want := committedUntil(t, c, out, "next", kgo.Dialer(n.dial)), []string{"once", "next"}; !slices.Equal(got, want) {
					t.Fatalf("a read-committed reader sees %q, want %q", got, want)
				}
			})
		})
	}
}

// TestACommitNoBrokerAnsweredIsAskedForByTheNextBegin: ctx ends before a
// broker has answered Do's commit. Its outcome is unknown even when no EndTxn
// was written, because the next Begin on the client asks for it again before it
// starts, and learns it. While that gets no answer the Begin is refused as
// something a retry can get past, within its bound.
func TestACommitNoBrokerAnsweredIsAskedForByTheNextBegin(t *testing.T) {
	for _, tc := range giveUps {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				out := "tx-nextasks"
				n, c := virtualCluster(t, 1, out)
				cl := virtualClient(t, n, c, "tx-nextasks", kafkatx.TrackRecords(), kgo.TransactionTimeout(txTimeout))
				var end func()
				ctx, cancel := context.WithTimeout(t.Context(), tc.after+20*time.Second)
				defer cancel()
				tx, work := newTx(t, cl), produceOne(cl, out, "once")
				err := tx.Do(ctx, func(ctx context.Context) error {
					if err := work(ctx); err != nil {
						return err
					}
					idle()
					end = tc.start(n, c)
					return nil
				})
				if !mq.IsAmbiguous(err) || !errors.Is(err, mq.ErrSettlementUnknown) || !errors.Is(err, context.DeadlineExceeded) || tx.Ended() {
					t.Fatalf("Do whose ctx ended before a broker answered its commit = %v (code %v, ambiguous %v, ended %v), want ErrSettlementUnknown wrapping ctx's error, on an open transaction",
						err, mq.CodeOf(err), mq.IsAmbiguous(err), tx.Ended())
				}
				began := time.Now()
				err = newTx(t, cl).Begin()
				if mq.CodeOf(err) != mq.CodeUnavailable || !mq.IsRetryable(err) || mq.IsAmbiguous(err) {
					t.Fatalf("a Begin that got no answer for the earlier commit = %v (code %v, retryable %v, ambiguous %v), want CodeUnavailable, definite and retryable",
						err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
				}
				if took := time.Since(began); took > 6*time.Second {
					t.Fatalf("Begin asked for the earlier commit for %v, and its bound is 5 seconds", took)
				}
				end()
				if err := newTx(t, cl).Do(t.Context(), produceOne(cl, out, "next")); err != nil {
					t.Fatalf("the next transaction once a broker answers = %v", err)
				}
				if err := tx.Commit(t.Context()); err != nil || !tx.Ended() {
					t.Fatalf("Commit on the first handle = %v (ended %v), want nil: the next Begin learnt that it committed", err, tx.Ended())
				}
				if err := tx.Abort(t.Context()); !errors.Is(err, kafkatx.ErrAlreadyEnded) {
					t.Fatalf("Abort on the first handle = %v, want ErrAlreadyEnded", err)
				}
				if got, want := committedUntil(t, c, out, "next", kgo.Dialer(n.dial)), []string{"once", "next"}; !slices.Equal(got, want) {
					t.Fatalf("a read-committed reader sees %q, want %q", got, want)
				}
			})
		})
	}
}

// TestACommitTheBrokerTimedOutNeedsANewClient: the brokers are away for longer
// than the transaction's timeout, so they abort it before the commit reaches
// them. The answer to the commit asked for again is then definite, and the
// producer's id has failed for good. The error says that nothing was committed
// and that only a new client can go on, and one can.
func TestACommitTheBrokerTimedOutNeedsANewClient(t *testing.T) {
	const away = 2 * time.Minute // twice what franz-go gives up after, and longer than its 40 s timeout
	start := func(t *testing.T, id string) (*network, *kfake.Cluster, *kgo.Client, func(context.Context) error) {
		n, c := virtualCluster(t, 1, "tx-timedout")
		cl := virtualClient(t, n, c, id, kafkatx.TrackRecords())
		work := produceOne(cl, "tx-timedout", "lost")
		return n, c, cl, func(ctx context.Context) error {
			if err := work(ctx); err != nil {
				return err
			}
			idle()
			time.AfterFunc(away, hangUp(n))
			return nil
		}
	}
	// goesOn checks that no transaction can begin on cl, and that a new client
	// with its transactional id can commit one.
	goesOn := func(t *testing.T, n *network, c *kfake.Cluster, cl *kgo.Client, id string) {
		t.Helper()
		saysNewClient(t, "a Begin on the same client", newTx(t, cl).Begin())
		again := virtualClient(t, n, c, id, kafkatx.TrackRecords())
		if err := newTx(t, again).Do(t.Context(), produceOne(again, "tx-timedout", "again")); err != nil {
			t.Fatalf("a transaction on a new client = %v", err)
		}
		if got, want := committedUntil(t, c, "tx-timedout", "again", kgo.Dialer(n.dial)), []string{"again"}; !slices.Equal(got, want) {
			t.Fatalf("a read-committed reader sees %q, want %q", got, want)
		}
	}

	t.Run("Tx", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n, c, cl, work := start(t, "tx-timedout-tx")
			tx := newTx(t, cl)
			if err := tx.Begin(); err != nil {
				t.Fatalf("Begin: %v", err)
			}
			if err := work(t.Context()); err != nil {
				t.Fatalf("producing inside the transaction: %v", err)
			}
			if err := tx.Commit(t.Context()); mq.CodeOf(err) != mq.CodeUnavailable || mq.IsAmbiguous(err) {
				t.Fatalf("a commit whose end was never written = %v (code %v, ambiguous %v), want a definite CodeUnavailable", err, mq.CodeOf(err), mq.IsAmbiguous(err))
			}
			time.Sleep(away)
			saysNewClient(t, "Commit asked for again", tx.Commit(t.Context()))
			saysNewClient(t, "a Commit after the broker's answer", tx.Commit(t.Context()))
			if tx.Ended() {
				t.Fatal("a commit that did not happen marked the transaction ended")
			}
			goesOn(t, n, c, cl, "tx-timedout-tx")
		})
	})

	t.Run("Do learns it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n, c, cl, work := start(t, "tx-timedout-do")
			saysNewClient(t, "Do", newTx(t, cl).Do(t.Context(), work))
			goesOn(t, n, c, cl, "tx-timedout-do")
		})
	})

	t.Run("the next Begin learns it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n, c, cl, work := start(t, "tx-timedout-next")
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			tx := newTx(t, cl)
			if err := tx.Do(ctx, work); !mq.IsAmbiguous(err) {
				t.Fatalf("Do whose ctx ended before a broker answered its commit = %v, want ErrSettlementUnknown", err)
			}
			time.Sleep(away)
			// Do's caller may have no handle, and this is where it is told.
			err := newTx(t, cl).Begin()
			saysNewClient(t, "the next Begin", err)
			if !strings.Contains(err.Error(), "earlier transaction did not happen") {
				t.Fatalf("the next Begin = %q, which does not say what came of the earlier commit", err)
			}
			goesOn(t, n, c, cl, "tx-timedout-next")
			saysNewClient(t, "Commit on the first handle", tx.Commit(t.Context()))
		})
	})
}

// TestAClientBuiltFromTheSameOptionsBegins: a program closes a client whose
// commit nobody answered and opens another one with the same slice of options, so
// both have the same record ledger. What the first one left is not in the way of
// the second: only the client it began on can end it, and that one is closed. The
// broker aborts it when the second one takes the transactional id.
func TestAClientBuiltFromTheSameOptionsBegins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		out := "tx-sameopts"
		n, c := virtualCluster(t, 1, out)
		opts := []kgo.Opt{kafkatx.TrackRecords(), kgo.TransactionTimeout(txTimeout)}
		cl := virtualClient(t, n, c, out, opts...)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		end := func() {}
		err := newTx(t, cl).Do(ctx, func(ctx context.Context) error {
			if err := produceOne(cl, out, "first")(ctx); err != nil {
				return err
			}
			idle()
			end = failDials(n, &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}})
			return nil
		})
		if !mq.IsAmbiguous(err) {
			t.Fatalf("Do whose ctx ended before a broker answered its commit = %v, want ErrSettlementUnknown", err)
		}
		cl.Close()
		end()
		again := virtualClient(t, n, c, out, opts...)
		if err := newTx(t, again).Do(t.Context(), produceOne(again, out, "next")); err != nil {
			t.Fatalf("a transaction on a new client built from the same options = %v", err)
		}
		if got, want := committedUntil(t, c, out, "next", kgo.Dialer(n.dial)), []string{"next"}; !slices.Equal(got, want) {
			t.Fatalf("a read-committed reader sees %q, want %q", got, want)
		}
	})
}

// TestAnAbortNoBrokerAnsweredIsAskedForByTheNextBegin is the same for a
// transaction whose function failed. The caller of Do may have no handle to
// abort it on, and every later Begin on the client was refused.
func TestAnAbortNoBrokerAnsweredIsAskedForByTheNextBegin(t *testing.T) {
	for _, tc := range giveUps {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				out := "tx-nextaborts"
				n, c := virtualCluster(t, 1, out)
				cl := virtualClient(t, n, c, "tx-nextaborts", kafkatx.TrackRecords(), kgo.TransactionTimeout(txTimeout))
				var end func()
				tx, work, workFailed := newTx(t, cl), produceOne(cl, out, "aborted"), errors.New("work failed")
				if err := tx.Do(t.Context(), func(ctx context.Context) error {
					if err := work(ctx); err != nil {
						return err
					}
					idle()
					end = tc.start(n, c)
					return workFailed
				}); !errors.Is(err, workFailed) || tx.Ended() {
					t.Fatalf("Do = %v (ended %v), want its function's failure, on an open transaction", err, tx.Ended())
				}
				if err := newTx(t, cl).Begin(); mq.CodeOf(err) != mq.CodeUnavailable || !mq.IsRetryable(err) {
					t.Fatalf("a Begin that got no answer for the earlier abort = %v (code %v, retryable %v), want CodeUnavailable, retryable",
						err, mq.CodeOf(err), mq.IsRetryable(err))
				}
				end()
				if err := newTx(t, cl).Do(t.Context(), produceOne(cl, out, "next")); err != nil {
					t.Fatalf("the next transaction once a broker answers = %v", err)
				}
				if err := tx.Commit(t.Context()); !errors.Is(err, kafkatx.ErrAlreadyEnded) || !tx.Ended() {
					t.Fatalf("Commit on the first handle = %v (ended %v), want ErrAlreadyEnded: the next Begin aborted it", err, tx.Ended())
				}
				if got, want := committedUntil(t, c, out, "next", kgo.Dialer(n.dial)), []string{"next"}; !slices.Equal(got, want) {
					t.Fatalf("a read-committed reader sees %q, want %q", got, want)
				}
			})
		})
	}
}

// TestASessionWhoseCommitFranzGoGaveUpIsOver: franz-go sends no end of a
// session twice, so a session whose commit it gave up can end nothing more.
// The commit is a definite failure, because its EndTxn was never written, and
// Do went on as if the session could be used: every later one failed at its
// Begin, with nothing that said why. A new session is handed the same input
// again, and commits it once.
//
// The coordinators of the group and of the transaction are different brokers.
// The offsets' commit takes so long that the connection to the transaction's
// coordinator is closed as idle, and the end has to dial.
func TestASessionWhoseCommitFranzGoGaveUpIsOver(t *testing.T) {
	for _, tc := range giveUps {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				in, out, txnID, group := "tx-over-in", "tx-over-out", "tx-over", ""
				n, c := virtualCluster(t, 3, in, out)
				for i := 0; group == "" || c.CoordinatorFor(group) == c.CoordinatorFor(txnID); i++ {
					group = "g-over-" + strconv.Itoa(i)
				}
				produceAll(t, c, in, []string{"a"}, kgo.Dialer(n.dial))
				var end func()
				c.ControlKey(kmsg.TxnOffsetCommit.Int16(), func(kmsg.Request) (kmsg.Response, error, bool) {
					if end == nil {
						c.SleepControl(idle)
						end = tc.start(n, c)
					}
					return nil, nil, false //nolint:nilnil // kfake's "not handled" is (nil, nil, false), then the cluster answers
				})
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
					sess := session(t, c, txnID, group, in, kgo.Dialer(n.dial), kafkatx.TrackRecords(),
						kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.TransactionTimeout(txTimeout),
						kgo.HeartbeatInterval(100*time.Millisecond), kgo.FetchMaxWait(100*time.Millisecond),
						kgo.ConnIdleTimeout(300*time.Millisecond))
					s, err := kafkatx.WrapSession(sess)
					if err != nil {
						t.Fatalf("WrapSession: %v", err)
					}
					return sess, s
				}
				sess, s := start()
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
				defer cancel()
				committed, err := s.Do(ctx, derive(sess))
				if end == nil {
					t.Fatal("the transaction committed no offsets, so its end met no fault")
				}
				end()
				if committed || err == nil || mq.IsRetryable(err) || mq.IsAmbiguous(err) || !strings.Contains(err.Error(), overText) {
					t.Fatalf("Do whose end was never written = committed %v, %v (code %v, retryable %v, ambiguous %v), want a definite failure that no retry gets past and that says %q",
						committed, err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err), overText)
				}
				refusedSession(t, s)
				if want := []string{"a"}; !slices.Equal(handed, want) {
					t.Fatalf("the session handed out %q, want %q: it went on after an end it could not finish", handed, want)
				}
				sess.CloseAllowingRebalance()
				sess, s = start()
				if committed, err := s.Do(ctx, derive(sess)); err != nil || !committed {
					t.Fatalf("Do on a session built in its place = committed %v, %v", committed, err)
				}
				if got, want := committedUntil(t, c, out, "a", kgo.Dialer(n.dial)), []string{"a"}; !slices.Equal(got, want) {
					t.Fatalf("a read-committed reader of the output sees %q, want %q: one derived record for each input", got, want)
				}
			})
		})
	}
}

// remake deletes topic and makes it again, with a client of its own built with
// opts.
func remake(tb testing.TB, c *kfake.Cluster, topic string, opts ...kgo.Opt) {
	tb.Helper()
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(c.ListenAddrs()...)}, opts...)...)
	if err != nil {
		tb.Fatalf("kgo.NewClient: %v", err)
	}
	defer cl.Close()
	gone := kmsg.NewDeleteTopicsRequestTopic()
	gone.Topic = kmsg.StringPtr(topic)
	del := kmsg.NewPtrDeleteTopicsRequest()
	del.TopicNames, del.Topics = []string{topic}, append(del.Topics, gone)
	deleted, err := del.RequestWith(tb.Context(), cl)
	if err == nil {
		err = kerr.ErrorForCode(deleted.Topics[0].ErrorCode)
	}
	if err != nil {
		tb.Fatalf("deleting %s: %v", topic, err)
	}
	made := kmsg.NewCreateTopicsRequestTopic()
	made.Topic, made.NumPartitions, made.ReplicationFactor = topic, 1, 1
	create := kmsg.NewPtrCreateTopicsRequest()
	create.Topics = append(create.Topics, made)
	created, err := create.RequestWith(tb.Context(), cl)
	if err == nil {
		err = kerr.ErrorForCode(created.Topics[0].ErrorCode)
	}
	if err != nil {
		tb.Fatalf("making %s again: %v", topic, err)
	}
}

// TestACommitWhoseTopicWasMadeAgainNeedsANewClient: a topic of the transaction
// is deleted and made again while franz-go holds its commit. franz-go then sends
// neither that commit nor an abort, and says so in words alone. The handle stops
// asking, with a definite failure when the commit was never sent and an unknown
// outcome when it was.
func TestACommitWhoseTopicWasMadeAgainNeedsANewClient(t *testing.T) {
	// held is a transaction whose commit franz-go holds, on a topic that has
	// been made again since. fail makes the commit fail, and mends it.
	held := func(t *testing.T, fail func(n *network, c *kfake.Cluster) (mend func())) (tx, next *kafkatx.Tx) {
		out := "tx-remade"
		n, c := virtualCluster(t, 1, out)
		cl := virtualClient(t, n, c, "tx-remade", kafkatx.TrackRecords(), kgo.TransactionTimeout(txTimeout),
			kgo.MetadataMaxAge(5*time.Second))
		tx, next = newTx(t, cl), newTx(t, cl)
		if err := tx.Begin(); err != nil {
			t.Fatalf("Begin: %v", err)
		}
		if err := produceOne(cl, out, "once")(t.Context()); err != nil {
			t.Fatalf("producing inside the transaction: %v", err)
		}
		idle()
		mend := fail(n, c)
		if err := tx.Commit(t.Context()); err == nil {
			t.Fatal("the commit met no fault")
		}
		mend()
		remake(t, c, out, kgo.Dialer(n.dial))
		time.Sleep(20 * time.Second) // franz-go sees the new topic in its next metadata
		return tx, next
	}
	refused := func(t *testing.T, next *kafkatx.Tx) {
		t.Helper()
		if err := next.Begin(); mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || !strings.Contains(err.Error(), "close the client and open a new one") {
			t.Fatalf("the next Begin = %v (code %v, retryable %v), want a CodeConflict that says to open a new client", err, mq.CodeOf(err), mq.IsRetryable(err))
		}
	}

	t.Run("never sent", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tx, next := held(t, giveUps[0].start)
			saysNewClient(t, "Commit asked for again", tx.Commit(t.Context()))
			saysNewClient(t, "a Commit after that", tx.Commit(t.Context()))
			saysNewClient(t, "Abort", tx.Abort(t.Context()))
			refused(t, next)
		})
	})

	t.Run("sent", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			tx, next := held(t, func(_ *network, c *kfake.Cluster) func() {
				failEndTxn(c, 1, kerr.UnknownServerError)
				return func() {}
			})
			for i := range 2 {
				if err := tx.Commit(t.Context()); !mq.IsAmbiguous(err) {
					t.Fatalf("Commit %d asked for again = %v, want ErrSettlementUnknown", i+1, err)
				}
			}
			if err := tx.Abort(t.Context()); mq.CodeOf(err) != mq.CodeConflict || mq.IsRetryable(err) || !strings.Contains(err.Error(), "nothing on this client can learn it") {
				t.Fatalf("Abort = %v (code %v, retryable %v), want a CodeConflict that says nothing can learn the outcome", err, mq.CodeOf(err), mq.IsRetryable(err))
			}
			refused(t, next)
		})
	})
}

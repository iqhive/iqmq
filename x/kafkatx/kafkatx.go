// Package kafkatx adds Kafka transactions alongside the portable API.
//
// # Why it is not in the driver
//
// The portable API has no transaction verb, and it is not going to get one.
// the confirmation modes describe how strong an acknowledgement ONE
// publication waits for; a transaction is a different thing — a set of
// publications and a set of consumed offsets that become visible together or
// not at all — and only three of iqmq's brokers have anything like it. A
// portable `Begin`/`Commit` would therefore be a method that worked on three
// drivers and returned ErrUnsupported on the rest, in a package whose whole
// premise is that a caller can tell what a driver does from its capability
// table.
//
// So a transaction is reached the way every broker-specific thing is reached:
// through a small helper module that takes the driver's own client, is
// imported deliberately, and is not in the import graph of a program that does
// not use it (the specification's "no conditional compilation, no build tags: an optional
// integration is a module").
//
// # What a Kafka transaction is
//
// Two things at once, and the second is the one people forget:
//
//   - records produced inside the transaction become visible to a
//     read-committed consumer only when the transaction commits;
//   - the OFFSETS a consumer group consumed inside the transaction are
//     committed as part of it.
//
// Together they are Kafka's read-process-write: a consumer reads records,
// produces derived records, and commits its own position atomically with them.
// Without the second half the derived records and the consumer's position can
// disagree after a crash, which is the duplicate a transaction was supposed to
// prevent.
//
// # What this helper does and does not do
//
// It drives the transaction and nothing else. Producing goes through the iqmq
// publisher, so the mapping, the partitioner, the headers and the error model
// are the driver's; [Tx.Commit] and [Tx.Abort] are the two verbs franz-go has
// and this package's job is to make their CONTRACT hard to get wrong:
//
//   - a transaction is begun once and ended once ([ErrNotBegun],
//     [ErrAlreadyBegun]);
//   - [Tx.Do] ends it exactly once on every path, including a panic, which is
//     the form a caller should reach for;
//   - an END whose outcome is unknown reports ErrSettlementUnknown
//     rather than a failure, because a commit whose reply was lost may have
//     committed. That is the same rule the driver applies to a publication and
//     it matters more here: doing the work again after an unknown commit is
//     how a read-process-write pipeline duplicates a whole batch;
//   - a commit that no broker has answered is never aborted. An abort's success
//     would say that it did not commit, and franz-go takes nothing but the same
//     commit until a broker answers it. A [Tx] learns the answer from
//     [Tx.Commit] called again. [Tx.Do] calls it again by itself, and the next
//     [Tx.Begin] on the client does for a Do that ran out of time. A [Session]
//     is over: close it and build a new one, which starts at the offsets the
//     broker holds for the group;
//   - a commit that was refused before franz-go was asked for it is a definite
//     failure and leaves the transaction open for the abort, and a commit on a
//     client that was already closed is a definite CodeClosed. One that the
//     client closing cut off may have committed, so it is unknown;
//   - an end the broker refused outright, as fenced by another producer with
//     the same transactional id or as unauthorised, did not commit, and
//     reports the CodeConflict or CodeForbidden that [Tx.Begin] gives the
//     same answer. Telling it, or an end that was never written, from one
//     whose outcome is unknown takes a count of the client's EndTxn
//     requests, which the record-counting hook below keeps;
//   - a transaction one of whose records failed does not commit. franz-go
//     would commit it: a broker that refuses a record outright
//     (INVALID_RECORD, MESSAGE_TOO_LARGE) leaves the producer id valid, and
//     the records it accepted become visible without the refused one. The
//     failure reaches only the record's promise, and an asynchronous
//     publication's promise runs during the commit's own flush, after the
//     code that published it has returned. So the commit counts the
//     transaction's records through a hook on the client, and refuses when
//     one of them failed.
//
// # Requirements
//
// The client must have been opened with [github.com/iqhive/iqmq/drivers/kafka.Config.TransactionalID]
// set, and its consumers with ReadCommitted when they read a transactional
// topic. A transactional producer cannot use the driver's bounded-delivery
// default (franz-go refuses the cancellation option together with a
// transactional id), so a publication inside a transaction is unbounded, and
// the caller's own context is what ends it.
//
// The driver puts a hook on a transactional producer it opens that counts
// the producer's records and its EndTxn requests. A client the caller built
// needs a [TrackRecords] of its own among its options, whether it reaches
// this package through [NewWithClient], through the driver's OpenWithClient,
// or as a [kgo.GroupTransactSession]. Without it a commit cannot see a record
// of its transaction fail, an end the broker refused, or one cut short
// before it was written, reports ErrSettlementUnknown, and a transaction that a
// Do could not end refuses every later Begin on the client.
//
// The driver refuses to open a publisher with PublisherConfig.Batching on a
// transactional producer, with CodeInvalidConfig. Such a publisher holds an
// asynchronous publication in its own buffer until its batch leaves, where
// neither the client nor the commit can see it, so a batch that left after
// the commit would miss its transaction, or join the next one and be lost if
// that one aborted. A publisher without Batching hands each publication to
// the client during the call, so the commit counts it. franz-go batches per
// partition itself (Config.Linger), so the core's batching adds little here.
package kafkatx

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	kq "github.com/iqhive/iqmq/drivers/kafka"
	"github.com/iqhive/iqmq/internal/errcode"
)

// Tx is one Kafka transaction in progress.
//
// It is not safe for concurrent use by two goroutines that both end it: the
// state transitions are guarded, so the loser is refused rather than
// corrupting the producer, but a transaction is a unit of one goroutine's work
// and two goroutines sharing one is a design mistake this type reports rather
// than accommodates.
type Tx struct {
	cl *kgo.Client
	// records is the client's record ledger, nil when it carries none.
	records ledger

	mu    sync.Mutex
	state txState
	// ending is set while a call ends the transaction.
	ending bool
	// unknown is set while a commit of the transaction may have reached a
	// broker and no answer has said what came of it.
	unknown bool
	// learnt is set once a later Begin on the client has got the answer to a
	// commit that [Tx.Do] did not ([Tx.endAgain]).
	learnt bool
	// outcome is what a later end of the transaction returns when franz-go
	// cannot be asked any more: the refusal that made franz-go drop it, or what
	// came of a learnt commit, which is nil once it committed.
	outcome error
	// mark is the ledger's failure count when the transaction began, so a
	// failure counted after it is one of the transaction's records.
	mark uint64
}

// txState is what can still be done with a transaction. franz-go decides it, and
// has no exported way to ask, so it is read from the errors franz-go returns
// ([afterCommit]).
type txState uint8

const (
	// txNew has not begun.
	txNew txState = iota
	// txOpen can commit or abort.
	txOpen
	// txHeld has a commit that no broker has answered, whether or not its
	// EndTxn was sent. franz-go holds that commit and takes nothing but the
	// same one until a broker answers it.
	txHeld
	// txAbortOnly can only abort: the broker or franz-go refused its commit and
	// left it open, or an abort of it failed.
	txAbortOnly
	// txLost can neither commit nor abort on this client: the broker's answer to
	// its commit made franz-go drop it. franz-go returns nil for the commit of
	// a transaction it does not hold, so a commit asked for now would report
	// success with nothing committed.
	txLost
	// txEnded has committed or aborted.
	txEnded
)

// New returns a transaction handle for a client the Kafka driver opened.
//
// c must be a client of github.com/iqhive/iqmq/drivers/kafka whose
// configuration named a transactional id. It is checked here rather than at
// the first Commit, because a producer that is not transactional fails EVERY
// publication once a transaction is begun and the failure names the producer
// rather than the configuration.
func New(c *mq.Client) (*Tx, error) {
	if c == nil {
		return nil, ErrNotKafka
	}
	cl, ok := c.Native().(*kgo.Client)
	if !ok {
		return nil, ErrNotKafka
	}
	if !transactional(cl) {
		return nil, ErrNotTransactional
	}
	return &Tx{cl: cl, records: ledgerOf(cl)}, nil
}

// NewWithClient is [New] for a caller that already holds the native client,
// which is what a program composing franz-go and iqmq has. That client needs
// [TrackRecords] among its options for a commit to see a record fail.
func NewWithClient(cl *kgo.Client) (*Tx, error) {
	if cl == nil {
		return nil, ErrNotKafka
	}
	if !transactional(cl) {
		return nil, ErrNotTransactional
	}
	return &Tx{cl: cl, records: ledgerOf(cl)}, nil
}

// transactional reports whether the client was built with a transactional id.
//
// kgo.Client.OptValue is the only route: the option is not readable as a
// field, and asking the broker would be a round trip to learn something the
// configuration already knows.
func transactional(cl *kgo.Client) bool {
	id, ok := cl.OptValue(kgo.TransactionalID).(string)
	return ok && id != ""
}

// Begin starts the transaction.
//
// Every publication this client makes afterwards belongs to it, which is
// franz-go's model and Kafka's: a transactional producer has one transaction
// at a time and it is the producer's, not a handle's. That is why Begin is
// refused when one is already in progress — the second caller would be adding
// records to the first caller's transaction.
// A handle is spent once its transaction has ended, and Begin says so with
// ErrAlreadyEnded rather than ErrAlreadyBegun: the two are different
// conditions and a caller retrying on the second would wait for a transaction
// that finished.
//
// Begin first ends a transaction that an earlier [Tx.Do] on the client could
// not: it asks once more for the commit, or the abort, that no broker has
// answered. While none does, Begin is refused with CodeUnavailable, which is
// retryable. It then waits for the records the client took before it to finish,
// so that a commit is refused only for a record of its own transaction. Both
// together take at most 5 seconds.
//
// A producer still in a transaction of another handle's refuses Begin with
// CodeConflict, which is not retryable: only that handle, or closing the client,
// ends it. A producer whose id has failed for good, because another one with the
// same transactional id fenced it or the broker timed its transaction out,
// refuses it with CodeConflict too: close the client and open a new one. An id
// that could not be asked for, because the connection failed, refuses it with
// CodeUnavailable, which is retryable: the next Begin asks for it. A client
// whose [TrackRecords] option is on another open client too refuses it with
// CodeInvalidConfig.
func (t *Tx) Begin() error { return t.begin(context.Background()) }

// begin is [Tx.Begin], with ctx ending its waits.
func (t *Tx) begin(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case t.state == txEnded:
		return ErrAlreadyEnded
	case t.state != txNew:
		return ErrAlreadyBegun
	case shared(t.records, t.cl):
		return errSharedLedger
	}
	wctx, cancel := context.WithTimeout(ctx, beginWait)
	defer cancel()
	if err := endLeft(wctx, t.cl, t.records); err != nil {
		if cerr := ctx.Err(); cerr != nil && mq.IsRetryable(err) {
			return wrap(cerr, false)
		}
		return err
	}
	mark := markBefore(wctx, t.cl, t.records)
	if err := t.cl.BeginTransaction(); err != nil {
		return beginRefused(err)
	}
	t.state, t.mark = txOpen, mark
	return nil
}

// Commit ends the transaction and makes its records and offsets visible
// together.
//
// franz-go sends the end again after most failures until the transaction's
// coordinator answers it, ctx ends or the client closes, so give Commit a ctx
// with a deadline. It gives up at once on a few: a broker certificate that does
// not verify, a proxy that refuses the connection, a coordinator lookup answered
// UNKNOWN_SERVER_ERROR, and a server that has hung up on every new connection
// for a minute.
//
// An outcome nobody knows is reported as ErrSettlementUnknown with
// Ambiguous set, not as a failure. A commit whose reply was lost may have
// committed, and a caller that did the work again would duplicate the whole
// read-process-write batch, which is what the transaction existed to prevent.
//
// franz-go holds a commit that no broker has answered, whether it was sent or
// not, and takes nothing else for the transaction. Ended reports false,
// [Tx.Abort] and every Begin on the client are refused with CodeConflict, and a
// record published now fails. There are two ways on:
//
//   - call Commit again, with a ctx that has not ended. It asks for the same end
//     again, and returns nil if the transaction committed, whether this end
//     or an earlier one did it. INVALID_TXN_STATE says that no end did, because
//     the broker timed the transaction out, for one. It is a definite
//     CodeConflict, and only a new client can begin another transaction. After
//     a commit that was sent, any other failure leaves the outcome unknown;
//   - close the client. A new one with the same transactional id waits for
//     the transaction to finish, or aborts it, and cannot tell you which.
//
// A commit that was not sent is a definite failure. Which call comes next
// depends on how far it got. Commit refuses before it asks franz-go for the end
// when a record of the transaction failed, or when ctx has ended by the time the
// records are flushed, and franz-go declines one whose producer id has failed.
// The transaction is then open for [Tx.Abort], which [Tx.Do] calls. A commit
// that franz-go gave up before it wrote the EndTxn is CodeUnavailable, and
// retryable, and franz-go holds it: call Commit again. A commit on a client that
// is already closed is a definite CodeClosed. One whose end was out when the
// client closed may still commit at the broker, so it reports
// ErrSettlementUnknown, wrapping kgo.ErrClientClosed.
//
// A transactional producer the Kafka driver opens counts the EndTxn requests
// it writes, and so does a client with [TrackRecords]. The count makes two
// more failures definite: a commit cut short before its EndTxn was written,
// and one whose only EndTxn the broker answered as fenced (PRODUCER_FENCED,
// or INVALID_PRODUCER_EPOCH, which franz-go reports as PRODUCER_FENCED) or as
// unauthorised (TRANSACTIONAL_ID_AUTHORIZATION_FAILED). Those take the
// CodeConflict or CodeForbidden that [Tx.Begin] gives the same answer, and
// are not retryable. On a client without the count both stay unknown.
//
// A commit whose ctx ends during its end is unknown on any client, with the
// ctx's error wrapped. franz-go fails the end at once, and an EndTxn it is
// writing at that moment still reaches the broker, uncounted until the write
// is done, so the count cannot tell it from an end cut short before its
// EndTxn.
//
// The same answer to an EndTxn franz-go wrote a second time stays unknown,
// because this package cannot see the answer to the first. franz-go writes
// the end again after an answer it never read, when the first may have
// committed, and after a CONCURRENT_TRANSACTIONS answer, which a broker gives
// while the producer that fenced this one is still finishing its commit. So
// a fence that reaches a commit while the fencing producer is still finishing
// its own commit reports ErrSettlementUnknown. So does a refusal of the
// coordinator lookup franz-go makes before it writes the end again after a
// COORDINATOR_NOT_AVAILABLE answer, which can follow a first end that still
// commits: the count records the lookup, and the refusal is the lookup's, not
// the end's. franz-go drops a transaction whose end was refused, so a Commit
// called again after such an answer reports ErrSettlementUnknown again without
// trying.
//
// Commit after an end that failed for certain is refused with CodeConflict, not
// retryable, because franz-go would report success with nothing committed. Abort
// is the way out when that end was an abort that got no answer, or was answered
// TRANSACTION_ABORTABLE. After any other refusal nothing was committed and only a
// new client can go on, which the error says.
func (t *Tx) Commit(ctx context.Context) error {
	err := t.end(ctx, kgo.TryCommit)
	if err == nil || mq.IsAmbiguous(err) || t.cl.Context().Err() != nil || !t.in(txHeld) {
		return err
	}
	return heldUnsent(err)
}

// Abort ends the transaction and discards its records.
//
// It is what a handler does when the work failed: the records produced inside
// the transaction are never visible to a read-committed consumer, and the
// offsets are not committed, so the input is consumed again.
//
// franz-go sends the abort again as it does a commit, and an abort that still
// got no answer is asked for once more at once. One that fails then leaves the
// transaction open: Ended reports false, every Begin on the client is refused,
// and Abort on this handle is the way out. When the broker refused the abort
// itself, the producer's id has failed for good, and a new client is.
//
// Abort is refused with CodeConflict, not retryable, while no broker has
// answered a commit of the transaction. The broker may have committed it, and an
// abort that succeeded would say that it had not. A commit that was never sent
// is no different: franz-go holds it and takes nothing else. [Tx.Commit] called
// again is how to learn what happened, or to make it happen.
func (t *Tx) Abort(ctx context.Context) error { return t.end(ctx, kgo.TryAbort) }

// end performs the one ending this transaction gets.
//
// The transaction is only marked ended once franz-go has confirmed it. One
// that is not stays open to the call franz-go still takes for it, which its
// state names.
func (t *Tx) end(ctx context.Context, how kgo.TransactionEndTry) error {
	t.mu.Lock()
	if done, err := t.answer(how); done {
		t.mu.Unlock()
		return err
	}
	t.ending = true
	held, unknown := t.state == txHeld, t.unknown
	t.mu.Unlock()
	var next txState
	var err error
	if how == kgo.TryCommit {
		next, err = t.commit(ctx, held, unknown)
	} else {
		next, err = t.abort(ctx)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ending, t.state = false, next
	t.unknown = how == kgo.TryCommit && mq.IsAmbiguous(err)
	if next == txLost {
		t.outcome = err
	}
	return err
}

// answer is what an end asked for as how gets without asking franz-go. done is
// false when franz-go has to be asked. t.mu is held.
func (t *Tx) answer(how kgo.TransactionEndTry) (done bool, err error) {
	commit := how == kgo.TryCommit
	switch {
	case t.state == txNew:
		return true, ErrNotBegun
	case commit && t.learnt:
		return true, t.outcome
	case !commit && t.state == txHeld && t.unknown:
		return true, conflict(errAbortUnknown)
	case !commit && t.state == txHeld:
		return true, conflict(errAbortHeld)
	case t.state == txHeld && t.ending:
		return true, wrap(errCommitAsked, true)
	case t.state == txEnded, t.ending:
		return true, ErrAlreadyEnded
	case commit && t.state == txAbortOnly:
		return true, conflict(errOnlyAbort)
	case commit && t.state == txLost && t.unknown:
		return true, wrap(errNotLearnt, true)
	case t.state == txLost && t.unknown:
		return true, conflict(errAbortNotLearnt)
	case commit && t.state == txLost:
		return true, conflict(causeOf(t.outcome))
	case t.state == txLost:
		return true, t.outcome
	}
	return false, nil
}

// errAbortUnknown is an abort asked for while a commit that may have reached a
// broker has no answer.
var errAbortUnknown = errors.New("iqmq/kafkatx: the commit of this transaction has an unknown outcome, so an abort cannot tell whether it happened; call Commit again to learn it, or close the client")

// errAbortHeld is an abort asked for while franz-go holds a commit it has not
// sent.
var errAbortHeld = errors.New("iqmq/kafkatx: the commit of this transaction was not sent, and franz-go takes nothing but the same commit until a broker has answered it; call Commit again, or close the client")

// errCommitAsked is a commit asked for while another call is asking for it
// again.
var errCommitAsked = errors.New("iqmq/kafkatx: another call is asking for the commit of this transaction again, so its outcome is not known yet; call Commit again to learn it")

// errOnlyAbort is a commit asked for after an end that left the transaction
// open for an abort alone.
var errOnlyAbort = errors.New("iqmq/kafkatx: an earlier end of this transaction failed, and franz-go can only abort it now; abort the transaction")

// errNotLearnt is a commit asked for again when its outcome is unknown and
// franz-go no longer holds the transaction, and errAbortNotLearnt an abort.
var (
	errNotLearnt      = errors.New("iqmq/kafkatx: an earlier commit of this transaction has an unknown outcome, and franz-go no longer holds the transaction, so nothing on this client can learn it")
	errAbortNotLearnt = errors.New("iqmq/kafkatx: the commit of this transaction has an unknown outcome, so an abort cannot tell whether it happened, and franz-go no longer holds the transaction, so nothing on this client can learn it")
)

// heldUnsent is a commit franz-go gave up before it wrote the EndTxn, for the
// caller of [Tx.Commit]. Its code says that a retry can work, and the retry that
// can is of this call: every Begin is refused until it does.
func heldUnsent(err error) error {
	return &mq.OpError{
		Driver:    "kafka",
		Operation: mq.OpPublish,
		Code:      mq.CodeOf(err),
		Retryable: mq.IsRetryable(err),
		Err:       fmt.Errorf("iqmq/kafkatx: the commit was not sent, and nothing else can end the transaction; call Commit again, or close the client: %w", causeOf(err)),
	}
}

// causeOf is the failure inside one this package has mapped, for an error that
// gives it another code.
func causeOf(err error) error {
	if oe, ok := errors.AsType[*mq.OpError](err); ok && oe.Err != nil {
		return oe.Err
	}
	return err
}

// in reports whether the transaction is in one of states.
func (t *Tx) in(states ...txState) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Contains(states, t.state)
}

// commit settles the buffered records and asks franz-go for the commit. It
// returns the state that leaves the transaction in. held and unknown are the
// transaction's own.
//
// EndTransaction does not flush, so an unflushed record is missing from the
// commit. A commit franz-go holds settles nothing: the records were flushed
// before it was first asked for, and one published since failed outside the
// transaction, so refusing the commit for it would make an outcome that is
// unknown look definite.
func (t *Tx) commit(ctx context.Context, held, unknown bool) (txState, error) {
	if !held {
		if err := settle(ctx, t.cl, t.records, t.mark); err != nil {
			return txOpen, err
		}
	}
	mark := markEnd(t.cl, t.records)
	err := t.cl.EndTransaction(ctx, kgo.TryCommit)
	switch {
	case err == nil:
		return txEnded, nil
	case unknown:
		return afterCommit(err), resentEnd(err)
	}
	return afterCommit(err), failedEnd(ctx, t.cl, t.records, mark, err)
}

// abort discards the buffered records, one of which would join the next
// transaction, and asks franz-go for the abort. It returns the state that leaves
// the transaction in.
//
// An abort that failed is asked for once more. franz-go sends an end again by
// itself after most failures, so what is left is one it gives up on, such as an
// UNKNOWN_SERVER_ERROR answer. It holds that abort, and asking for it again
// sends the same EndTxn. Without the retry the producer stayed in the
// transaction, and every later Begin on the client was refused.
func (t *Tx) abort(ctx context.Context) (txState, error) {
	if err := t.cl.AbortBufferedRecords(ctx); err != nil {
		// Nothing has been sent to end the transaction, so it is still open
		// and not ambiguous. Some of its records may have been failed, so only
		// an abort can end it now.
		return txAbortOnly, wrap(err, false)
	}
	mark := markEnd(t.cl, t.records)
	err := t.cl.EndTransaction(ctx, kgo.TryAbort)
	if err == nil {
		return txEnded, nil
	}
	// Read before the retry, which writes ends of its own.
	failure := failedEnd(ctx, t.cl, t.records, mark, err)
	err = t.cl.EndTransaction(ctx, kgo.TryAbort)
	switch {
	case err == nil:
		return txEnded, nil
	case resendable(err), errors.Is(err, kerr.TransactionAbortable):
		return txAbortOnly, failure
	}
	return txLost, failure
}

// afterCommit is the state of a transaction whose commit failed with err, which
// is franz-go's own.
//
// franz-go leaves the transaction open for the abort when it declined the commit
// before sending it, and after a TRANSACTION_ABORTABLE answer. It holds a commit
// that no answer settled ([resendable]), and drops the transaction on any other
// answer.
func afterCommit(err error) txState {
	switch {
	case errors.Is(err, kerr.OperationNotAttempted), errors.Is(err, kerr.TransactionAbortable):
		return txAbortOnly
	case resendable(err):
		return txHeld
	}
	return txLost
}

// resendable reports a failed end that franz-go still holds, so that asking
// for the same end again sends it again.
//
// franz-go holds an end until a broker's answer settles it, and drops the
// transaction on any other answer. It has no exported way to ask, so this is
// its own test of an answer that settles nothing: no broker answer at all, a
// retriable one, UNKNOWN_SERVER_ERROR, and CONCURRENT_TRANSACTIONS. It holds one
// commit that it will not send again either ([deadEnd]).
func resendable(err error) bool {
	if deadEnd(err) {
		return false
	}
	ke, ok := errors.AsType[*kerr.Error](err)
	return !ok || ke.Retriable || errors.Is(ke, kerr.UnknownServerError) || errors.Is(ke, kerr.ConcurrentTransactions)
}

// deadEnd reports franz-go's refusal of a commit it holds and will not send
// again, because a topic of the transaction was deleted and made again since.
// franz-go has no sentinel for it, so it is matched by its wording; a wording
// franz-go changes reads as a commit that can be asked for again, which gets the
// same refusal.
func deadEnd(err error) bool {
	return strings.Contains(err.Error(), "neither TryCommit nor TryAbort is safe")
}

// settle readies a transaction for its commit: it flushes the records and
// refuses the commit when one of them failed or ctx has ended. Nothing has
// been sent to end the transaction when it refuses, so the refusal is
// definite and the transaction is still open for the abort.
func settle(ctx context.Context, cl *kgo.Client, records ledger, mark uint64) error {
	if err := cl.Flush(ctx); err != nil {
		return wrap(err, false)
	}
	if err := recordFailure(ctx, cl, records, mark); err != nil {
		return err
	}
	// EndTransaction given a done ctx may have written the request before
	// it noticed, and that would make a commit that never happened
	// unknowable.
	if err := ctx.Err(); err != nil {
		return wrap(err, false)
	}
	return nil
}

// Ended reports whether this transaction has been committed or aborted.
func (t *Tx) Ended() bool { return t.in(txEnded) }

// Do runs fn inside a transaction and ends it exactly once, unless the
// outcome of its commit is unknown.
//
// It is the form a caller should reach for, and the reason is the path nobody
// tests: fn returning early, fn panicking, ctx being cancelled midway. Each of
// them leaves a transactional producer with an open transaction, and the next
// Begin then fails — so a pipeline that panicked once stops producing
// altogether until the process restarts. Do aborts on every one of those and
// commits on none of them.
//
// A panic is re-raised after the abort, so it reaches the caller's own
// recovery rather than being turned into an error.
//
// A commit that was refused before franz-go was asked for it is aborted too: its
// flush ran out of ctx, or a record of the transaction failed. The commit's own
// error is the one returned.
//
// A commit that no broker has answered is not aborted, because franz-go takes
// nothing else for the transaction and the broker may have committed it. Do asks
// for it again until a broker answers or ctx ends, so give ctx a deadline. When
// ctx ends first Do returns ErrSettlementUnknown, even if the commit was never
// sent: the next Begin or Do on the client asks for it once more before it
// starts, and may still commit it. Ended reports false until then. Do not run fn
// again for the same input meanwhile, because that would duplicate a batch that
// committed. [Tx.Commit] on this handle asks for the commit too, and once a
// later Begin has the answer it returns that: nil when the transaction
// committed.
//
// A CodeConflict that says to close the client is definite. Nothing was
// committed, and no transaction can begin on this client again. A broker that
// timed the transaction out answers a late commit so.
//
// An abort that fails even after [Tx.Abort]'s retry leaves the producer in
// the transaction. Do still returns the reason for the abort, Ended reports
// false, and the next Begin or Do on the client asks for the abort again, as
// Abort on this handle does.
//
// A client the caller built needs [TrackRecords] for a later Begin to know of
// the transaction. Without it, Commit or Abort on this handle, or closing the
// client, is the only way on.
func (t *Tx) Do(ctx context.Context, fn func(context.Context) error) (err error) {
	if err := t.begin(ctx); err != nil {
		return err
	}
	defer func() {
		// An abort failure must not hide the reason for the abort, so it
		// is only reported when there is nothing else to report.
		if aerr := t.abortOnTheWayOut(ctx); aerr != nil && err == nil {
			err = aerr
		}
	}()
	// Assigned rather than declared: err is the NAMED return, and the
	// deferred abort reads it to decide whether to report its own failure
	// on top of the reason for the abort.
	err = fn(ctx)
	if err != nil {
		return err
	}
	err = t.commitUntilAnswered(ctx)
	return err
}

// commitUntilAnswered commits the transaction for [Tx.Do], whose caller may have
// no handle to ask again on. It asks for a commit franz-go holds again, after
// the client's own back-off, until a broker answers it. A commit ctx ended
// before that is left to the client's next Begin.
func (t *Tx) commitUntilAnswered(ctx context.Context) error {
	for tries := 1; ; tries++ {
		err := t.end(ctx, kgo.TryCommit)
		if err == nil || !t.in(txHeld) || t.cl.Context().Err() != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return t.unanswered(ctx, err)
		case <-t.cl.Context().Done():
		case <-time.After(retryAfter(t.cl, tries)):
		}
	}
}

// retryAfter is how long the client waits before it tries something for the
// tries-th time again.
func retryAfter(cl *kgo.Client, tries int) time.Duration {
	if backoff, ok := cl.OptValue(kgo.RetryBackoffFn).(func(int) time.Duration); ok {
		return backoff(tries)
	}
	return time.Second
}

// unanswered leaves a commit that ctx ended before a broker answered to the
// client's next Begin, and reports its outcome as unknown.
//
// It is unknown even when no EndTxn was written, because that Begin, or Commit
// on this handle, may still commit the transaction.
func (t *Tx) unanswered(ctx context.Context, err error) error {
	next := "the next Begin on this client asks for it again"
	if !t.leave() {
		next = "only Commit on this handle, or closing the client, ends the transaction"
	}
	cause := causeOf(err)
	if cerr := ctx.Err(); !errors.Is(cause, cerr) {
		cause = fmt.Errorf("%w: %w", cerr, cause)
	}
	return wrap(fmt.Errorf("iqmq/kafkatx: no broker answered the commit in time, and %s: %w", next, cause), true)
}

// abortOnTheWayOut aborts a transaction that franz-go can still abort as [Tx.Do]
// returns, and leaves one whose abort failed to the client's next Begin.
func (t *Tx) abortOnTheWayOut(ctx context.Context) error {
	if !t.in(txOpen, txAbortOnly) {
		return nil
	}
	err := t.abortDetached(ctx)
	if t.in(txAbortOnly) {
		t.leave()
	}
	return err
}

// unendedLedger is a [ledger] with a place for a transaction that [Tx.Do] could
// not end. The producer is refused every Begin until that transaction has ended,
// and Do's caller may have no handle to end it on, so the next [Tx.Begin] on the
// client looks here first.
//
// [TrackRecords]' ledger has one, and so does the Kafka driver's. It is matched
// by this method, as [ledger] is by its own: on a client without one, only the
// handle Do ran on can end the transaction.
type unendedLedger interface {
	// UnendedTx is that place. It holds a *Tx, or nothing.
	UnendedTx() *atomic.Value
}

// leave keeps the transaction for the client's next Begin to end, and reports
// whether the client has a place for it.
func (t *Tx) leave() bool {
	l, ok := t.records.(unendedLedger)
	if ok {
		l.UnendedTx().Store(t)
	}
	return ok
}

// endLeft ends the transaction an earlier [Tx.Do] on cl could not, by asking
// once more for the end that no broker has answered. It returns why no
// transaction can begin on cl, or nil when there is none in the way that it
// knows of.
func endLeft(ctx context.Context, cl *kgo.Client, records ledger) error {
	l, ok := records.(unendedLedger)
	if !ok {
		return nil
	}
	left, _ := l.UnendedTx().Load().(*Tx)
	if left == nil {
		return nil
	}
	var err error
	// A ledger outlives its client when another one is built from the same
	// options, and so can a transaction of the first.
	if left.cl == cl {
		err = left.endAgain(ctx)
	}
	if err != nil && left.in(txHeld, txAbortOnly) {
		return stillLeft(cl, err)
	}
	l.UnendedTx().CompareAndSwap(left, (*Tx)(nil))
	return err
}

// endAgain ends a transaction [Tx.Do] left, by asking for the end no broker has
// answered. A commit the broker refused with the transaction left open is
// aborted. What came of a commit is kept for the handle, whose owner is another
// caller.
//
// It returns nil when the transaction is out of the way, and when it is not known
// to be in it: franz-go says why no other can begin if one still cannot.
func (t *Tx) endAgain(ctx context.Context) error {
	if t.in(txHeld) {
		err := t.end(ctx, kgo.TryCommit)
		if t.in(txHeld) {
			return err
		}
		if !mq.IsAmbiguous(err) {
			t.mu.Lock()
			t.learnt, t.outcome = true, err
			t.mu.Unlock()
		}
		if err != nil && t.in(txLost) && !mq.IsAmbiguous(err) {
			return conflict(fmt.Errorf("iqmq/kafkatx: the commit of this client's earlier transaction did not happen, and no other can begin on the client; close it and open a new one: %w", causeOf(err)))
		}
	}
	if !t.in(txAbortOnly) {
		return nil
	}
	if err := t.end(ctx, kgo.TryAbort); t.in(txAbortOnly) {
		return err
	}
	return nil
}

// stillLeft refuses a transaction on cl while an earlier one of the client's has
// an end that no broker has answered. It names that failure in its text and does
// not wrap it, because this refusal is a definite one: nothing began.
func stillLeft(cl *kgo.Client, cause error) error {
	if cl.Context().Err() != nil {
		return wrap(kgo.ErrClientClosed, false)
	}
	return wrap(errors.New("iqmq/kafkatx: no broker has answered the end of this client's earlier transaction, which has to end before another begins: "+causeOf(cause).Error()), false)
}

// abortTimeout bounds the abort [Tx.Do] runs on its way out.
const abortTimeout = 30 * time.Second

// abortDetached aborts under a context the caller's cancellation does not
// reach. The usual reason Do is aborting is that ctx ended, and an abort run
// on that ctx fails its flush before it sends anything, which leaves the
// producer in the transaction Do exists to close.
func (t *Tx) abortDetached(ctx context.Context) error {
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abortTimeout)
	defer cancel()
	return t.Abort(actx)
}

// Session is Kafka's read-process-write, which is the half of a transaction
// [Tx] cannot reach.
//
// A transaction commits produced records AND the consumer offsets that were
// consumed to make them, together — and franz-go can only do that from ONE
// client that is both the group consumer and the transactional producer
// (kgo.GroupTransactSession). This driver's clients are deliberately split:
// the backend owns the producer and every source owns a group client of its
// own, because a franz-go client consumes at most one group and a backend that
// shared one could offer only one subscription. So there is no iqmq client
// whose native handle is a transact session, and `Tx.CommitOffsets` does not
// exist — a method that always returned ErrUnsupported would be worse than its
// absence (recorded in the maintenance notes).
//
// What this type is, therefore, is the escape hatch made safe: the caller
// builds the session with franz-go — which is the one thing only franz-go can
// build — and Session adds the contract that is easy to get wrong. Publication
// and consumption inside it are the native client's, not iqmq's, which the
// package documentation says plainly rather than pretending otherwise.
type Session struct {
	s *kgo.GroupTransactSession
	// records is the session client's record ledger, nil when it carries
	// none.
	records ledger

	mu    sync.Mutex
	begun bool
	// over is the failure of an end that no later transaction of the session
	// may follow. franz-go still holds that end and does not send a session's
	// end again, so no other transaction can begin, or its outcome is unknown.
	// franz-go's session has gone back to the offsets it knew of, so the next
	// transaction would be handed the same input, and the broker may have
	// committed its output already.
	over error
}

// WrapSession returns the helper for a session the caller built with
// [github.com/twmb/franz-go/pkg/kgo.NewGroupTransactSession]. The session
// needs [TrackRecords] among its options for a commit to see a record fail.
func WrapSession(s *kgo.GroupTransactSession) (*Session, error) {
	if s == nil {
		return nil, ErrNotKafka
	}
	return &Session{s: s, records: ledgerOf(s.Client())}, nil
}

// Client returns the session's native client, for the fetching and producing
// the caller does inside a transaction.
func (s *Session) Client() *kgo.Client { return s.s.Client() }

// Do runs fn inside one transaction and ends it exactly once, reporting
// whether it committed.
//
// The committed flag is not a formality. franz-go's End aborts rather than
// commits when the group rebalanced while the transaction was open, and it
// reports that by returning committed=false with a NIL error — because
// nothing failed: the records were discarded and the offsets were not
// committed, which is the correct outcome and means the input will be
// processed again. A caller that only checked the error would treat a
// deliberate abort as a successful commit and skip the input it never
// produced from, which is silent data loss.
//
// fn returning an error aborts. A panic aborts and is re-raised.
//
// An abort for a function that failed, a panic or a refused commit runs on a
// context the caller's cancellation does not reach, as [Tx.Do]'s does.
// franz-go's End returns a done ctx before it sends anything, so an abort on
// the ctx that ended left the transaction open, and every later Do failed at
// Begin for the life of the process.
//
// A session is over once no broker has answered one of its ends, because
// franz-go does not send a session's end again. Do reports
// ErrSettlementUnknown for a commit that may have reached the broker. One that
// certainly was not sent is a definite failure, and is not retryable, because
// this session cannot send it. Every later Do is refused with CodeConflict, not
// retryable, before fn runs. franz-go goes back to the offsets its client knows
// of after such an end, so going on would hand the same input out again and
// duplicate what the broker may have committed. Do not poll the session either:
// close it and build a new one, which starts at the offsets the broker holds for
// the group. An abort that got no answer ends the session too.
//
// Poll the new session inside its first Do. That Do makes the broker end the
// transaction the old session left open. A session that polls before its first
// Do can wait for the broker to time that transaction out, which takes
// kgo.TransactionTimeout, 40 seconds by default.
//
// A ctx that ends inside End is one of those cases, so end ctx to shut the
// session down and not to bound one transaction. It includes a ctx that ends
// while End commits the offsets or waits for its heartbeat, which makes End
// give up the commit and abort with that ctx, writing no commit EndTxn
// (franz-go may still write the abort's): franz-go fails an EndTxn it is
// writing at its ctx's end with the same error, before the hook counts it.
//
// A commit refused before it was sent (ctx ended during the flush, or a record
// of the transaction failed) is a definite failure, is aborted, and leaves the
// session usable. So does an End that could not commit the transaction's
// offsets, or that found a topic it produced to deleted and recreated: End
// aborts then, and the failure takes the code the driver gives it
// (CodeForbidden for GROUP_AUTHORIZATION_FAILED). As [Tx.Begin] does, Do first
// waits up to 5 seconds for the records the client took before the transaction
// to finish, so only a record of its own refuses its commit, and Do refuses to
// begin with CodeConflict or CodeInvalidConfig where Begin does.
//
// With [TrackRecords] on the session's client, Do sees which EndTxn requests
// End wrote, so an EndTxn the broker answers as fenced or as unauthorised is
// definite, as [Tx.Commit] reports it. Without the hook it reads as unknown.
func (s *Session) Do(ctx context.Context, fn func(context.Context) error) (committed bool, err error) {
	s.mu.Lock()
	switch {
	case s.begun:
		s.mu.Unlock()
		return false, ErrAlreadyBegun
	case s.over != nil:
		defer s.mu.Unlock()
		return false, sessionOver(s.over)
	}
	s.begun = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.begun = false
		s.mu.Unlock()
	}()
	if shared(s.records, s.s.Client()) {
		return false, errSharedLedger
	}
	mark := markBefore(ctx, s.s.Client(), s.records)
	if berr := s.s.Begin(); berr != nil {
		return false, beginRefused(berr)
	}
	ending := false
	defer func() {
		if ending {
			return
		}
		// A panic, an early return or a refused commit: abort, and let
		// the panic through. An abort failure must not hide the reason
		// for the abort.
		actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abortTimeout)
		defer cancel()
		if _, aerr := s.end(actx, kgo.TryAbort); aerr != nil && err == nil {
			err = aerr
		}
	}()
	err = fn(ctx)
	if err != nil {
		return false, err
	}
	// End flushes as well, but it reports a flush that ran out of ctx the
	// same way as an end that did, and it commits a transaction whose
	// record failed.
	if serr := settle(ctx, s.s.Client(), s.records, mark); serr != nil {
		return false, serr
	}
	// Whatever this End returns, no abort follows it: it has ended the
	// transaction, or lost it, or cannot tell whether it committed.
	ending = true
	return s.end(ctx, kgo.TryCommit)
}

// end ends the session's transaction, and the session with it when franz-go
// still holds that end or its outcome is unknown.
func (s *Session) end(ctx context.Context, how kgo.TransactionEndTry) (committed bool, err error) {
	since := markEnd(s.s.Client(), s.records)
	committed, err = s.s.End(ctx, how)
	if err == nil {
		return committed, nil
	}
	if offsetsNotCommitted(err) {
		return false, abortedByEnd(err)
	}
	failure := failedEnd(ctx, s.s.Client(), s.records, since, err)
	if !mq.IsAmbiguous(failure) && !resendable(err) {
		return false, failure
	}
	s.mu.Lock()
	s.over = failure
	s.mu.Unlock()
	return false, lastEnd(failure)
}

// lastEnd is the failure of the end that finished a session, for the caller of
// the Do it ended. It keeps its code and says what to do next. It is not
// retryable, because nothing more can be done on this session.
func lastEnd(failure error) error {
	return &mq.OpError{
		Driver:    "kafka",
		Operation: mq.OpPublish,
		Code:      mq.CodeOf(failure),
		Ambiguous: mq.IsAmbiguous(failure),
		Err:       fmt.Errorf("iqmq/kafkatx: the session could not finish its transaction's end, and franz-go does not send a session's end again; %s: %w", newSession, causeOf(failure)),
	}
}

// newSession is what the caller of a [Session] that is over does next.
const newSession = "close it and build a new one, which starts at the offsets the broker holds for the group"

// sessionOver refuses a transaction on a session an earlier end finished. It
// names that end in its text and does not wrap it, because this refusal is a
// definite one: nothing ran.
func sessionOver(cause error) error {
	return conflict(errors.New("iqmq/kafkatx: this session could not finish the end of an earlier transaction, so no other can follow it; " + newSession + ": " + causeOf(cause).Error()))
}

// offsetsNotCommitted reports the failure franz-go's End returns when it
// could not commit the transaction's offsets.
//
// End then aborts rather than commits, and it returns this failure only once
// that abort has succeeded: an abort that failed is reported in its place. So
// the transaction certainly did not commit. franz-go has no sentinel for it,
// and an answer to an EndTxn can carry the same codes, so it is matched by
// its wording. A wording franz-go changes reads as an unknown outcome again,
// which is the safe side.
func offsetsNotCommitted(err error) bool {
	return strings.HasPrefix(err.Error(), "unable to commit transaction offsets")
}

// abortedByEnd is a session commit that End turned into a confirmed abort. It
// is definite, and its code and retryability are the ones the driver gives
// the offsets' failure.
func abortedByEnd(cause error) error {
	code, retryable := definiteCode(cause)
	return &mq.OpError{
		Driver:    "kafka",
		Operation: mq.OpPublish,
		Code:      code,
		Retryable: retryable,
		Err:       fmt.Errorf("iqmq/kafkatx: the session aborted the transaction: %w", cause),
	}
}

// OffsetsOf is a committable offset map built from the deliveries a handler
// processed, for a caller driving offsets itself — inside a [Session], or
// through the native client.
//
// It records the offset AFTER each delivery, which is what Kafka means by a
// committed offset ("the offset of the next record to consume"), and it keeps
// the highest per partition — so a caller may hand it a whole batch in any
// order. Getting that plus-one wrong is the classic Kafka off-by-one: the
// record is reprocessed on every restart, for ever.
func OffsetsOf(ds ...mq.DeliveryInfo) map[string]map[int32]int64 {
	if len(ds) == 0 {
		return nil
	}
	out := make(map[string]map[int32]int64, 1)
	// Indexed rather than ranged by value: mq.DeliveryInfo is 144 bytes and
	// a caller hands this a whole batch.
	for i := range ds {
		d := &ds[i]
		if !d.HasOffset || !d.HasPartition {
			continue
		}
		topic := d.Source
		if topic == "" {
			topic = d.Topic
		}
		if topic == "" {
			continue
		}
		parts := out[topic]
		if parts == nil {
			parts = make(map[int32]int64, 1)
			out[topic] = parts
		}
		if next := d.Offset + 1; next > parts[d.Partition] {
			parts[d.Partition] = next
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// TrackRecords is the franz-go option that lets a commit see a record of its
// transaction fail. It puts a hook on the client that counts the records the
// client produces and the ones that failed, and [Tx.Commit] and [Session.Do]
// refuse the commit when one of the transaction's records failed. The same
// hook counts the client's EndTxn requests and the answers read to them, which
// is how a commit tells an end that was never written, or one the broker
// refused, from one whose outcome is unknown. It also remembers a transaction
// that [Tx.Do] could not end, which the next [Tx.Begin] on the client ends
// first.
//
// The Kafka driver puts a hook of its own on a transactional producer it
// opens, which counts the records and the EndTxn requests as this one does,
// so a client from [github.com/iqhive/iqmq/drivers/kafka.Open] does not need
// this one. A client the caller built needs TrackRecords: one given to
// [NewWithClient] or to the driver's OpenWithClient, and the client of a
// [kgo.GroupTransactSession].
//
// Each client needs a TrackRecords of its own. The option holds one hook, so
// every client built from one option slice shares it, and the hook cannot
// tell their records apart: another client's failure would refuse this
// client's commit, and its unfinished records would hold the commit up. A
// transaction on a client whose option is on another open client is refused
// at Begin and at its commit with CodeInvalidConfig. A client built from the
// same options after the other one closed has the hook to itself.
func TrackRecords() kgo.Opt { return kgo.WithHooks(&recordLedger{}) }

// errSharedLedger refuses a transaction on a client whose [TrackRecords]
// option is on another open client too.
var errSharedLedger = errcode.New(errcode.InvalidConfig,
	"iqmq/kafkatx: one TrackRecords option is on more than one open client, so a commit cannot tell their records apart; give each client a TrackRecords() of its own")

// shared reports a [TrackRecords] ledger that is on an open client other than
// cl, and so counts that client's records with cl's. The driver's own ledger
// is never shared: it puts a new one on each producer it opens.
func shared(records ledger, cl *kgo.Client) bool {
	l, ok := records.(*recordLedger)
	return ok && l.sharedWith(cl)
}

// ledger is a hook on the client that counts its records and their failures.
//
// [TrackRecords] installs one, and the Kafka driver puts its own on a
// transactional producer. They are matched by this method rather than by
// type, because this module is built against published releases of the
// driver, and one older than the ledger has no type to name.
type ledger interface {
	// RecordLedger reports how many records the client has taken, how many
	// of them have finished, how many of those failed, and the latest
	// failure. finished is read before taken, so finished >= taken means
	// every record taken by the time of the call has finished and its
	// failure is counted.
	RecordLedger() (taken, finished, failed uint64, last error)
}

// endLedger is a [ledger] that also counts the client's EndTxn requests and
// the answers read to them, and says whether it looked a coordinator up after
// the latest EndTxn, which is how [failedEnd] tells an end that never reached
// the broker, or one the broker refused, from one whose outcome is unknown.
//
// [TrackRecords]' ledger counts them, and so does the Kafka driver's. It is
// matched by this method, as [ledger] is by its own: a driver release that
// predates the count has a ledger without it, and on that driver's producer
// those ends read as unknown, as they did before.
type endLedger interface {
	// EndTxnLedger reports how many EndTxn requests the client has
	// written and how many answers to them it has read in full, and
	// whether it has written a coordinator lookup (FindCoordinator) since
	// the latest EndTxn.
	EndTxnLedger() (written, answered uint64, lookedUp bool)
}

// ledgerOf returns the record ledger among the client's hooks, or nil when it
// carries none.
func ledgerOf(cl *kgo.Client) ledger {
	for _, v := range cl.OptValues(kgo.WithHooks) {
		// franz-go keeps its hooks in a slice of an unexported type, so
		// only reflection can walk it.
		hooks := reflect.ValueOf(v)
		if hooks.Kind() != reflect.Slice {
			continue
		}
		for i := range hooks.Len() {
			if l, ok := hooks.Index(i).Interface().(ledger); ok {
				return l
			}
		}
	}
	return nil
}

// beginWait bounds how long a transaction waits, as it begins, for the
// records the client took before it.
const beginWait = 5 * time.Second

// markBefore is the ledger's failure count for a transaction about to begin,
// taken once the records the client took before it have finished.
//
// franz-go fails a record it refuses before buffering (one with no topic, one
// produced outside a transaction, one whose ctx ended while Produce waited for
// room) on its promise goroutine, after Produce has returned, and an abort
// does not wait for that: AbortBufferedRecords returns at once when nothing is
// buffered, and EndTransaction sends nothing for a transaction that added no
// partition. A mark taken before such a failure was counted blamed it on the
// next transaction, whose good commit was refused.
//
// The mark is taken before BeginTransaction. A record that fails in between
// was produced outside the transaction and counts against it, which can only
// refuse a good commit; a mark taken after would miss a record of the
// transaction that failed in between, and commit without it.
//
// Records still buffered are not waited for: they belong to a transaction in
// progress, which BeginTransaction refuses, and they finish only when the
// broker answers. The wait is bounded too, because [Tx.Begin] has no ctx and a
// caller's promise that blocks holds up every promise behind it. Giving up
// risks only a refused commit.
func markBefore(ctx context.Context, cl *kgo.Client, records ledger) uint64 {
	if records == nil {
		return 0
	}
	ctx, cancel := context.WithTimeout(ctx, beginWait)
	defer cancel()
	for {
		taken, finished, failed, _ := records.RecordLedger()
		if finished >= taken || cl.BufferedProduceRecords() > 0 {
			return failed
		}
		select {
		case <-ctx.Done():
			_, _, failed, _ = records.RecordLedger()
			return failed
		case <-time.After(time.Millisecond):
		}
	}
}

// recordFailure reports a record that failed since mark, once every record
// the client has taken has finished.
//
// Flush waits for the records franz-go buffered. One it refused before
// buffering, such as a record whose context ended while Produce waited for
// room, has its promise run on a goroutine of its own afterwards, so its
// failure can land after Flush has returned.
//
// A ledger that another open client has too refuses the commit, checked on
// every pass: a record that client holds back would otherwise hold the wait
// until ctx ended.
func recordFailure(ctx context.Context, cl *kgo.Client, records ledger, mark uint64) error {
	if records == nil {
		return nil
	}
	for {
		if shared(records, cl) {
			return errSharedLedger
		}
		taken, finished, failed, last := records.RecordLedger()
		if finished >= taken {
			if failed == mark {
				return nil
			}
			return refused(last)
		}
		select {
		case <-ctx.Done():
			return wrap(ctx.Err(), false)
		case <-time.After(time.Millisecond):
		}
	}
}

// refused is a commit turned down because a record of the transaction failed.
//
// It is definite even when the record's own outcome was not: the transaction
// has not ended, and the abort that follows discards the record whether or
// not the broker appended it. Its code and retryability are the ones the
// driver gives the record's failure, so the caller reads the same answer the
// publication itself reported. A failure the driver has no code for is
// unavailable and retryable, as [wrap] makes one.
func refused(cause error) error {
	code, retryable := definiteCode(cause)
	return &mq.OpError{
		Driver:    "kafka",
		Operation: mq.OpPublish,
		Code:      code,
		Retryable: retryable,
		Err:       fmt.Errorf("iqmq/kafkatx: a record of the transaction failed, so the commit was refused: %w", cause),
	}
}

// definiteCode is the code and retryability the driver gives err, for a
// failure whose outcome is definite. A code [unmapped] names is unavailable
// and retryable instead, as [wrap] makes a failure the driver cannot name.
//
// A producer that another one with the same transactional id fenced is a
// conflict, and not a retryable one, as [beginRefused] makes it: the driver
// gives the fence an unknown outcome as a publication's answer, and a
// retryable CodeUnavailable sent the caller round a transaction that only a
// new client can complete, to have Begin refuse it. INVALID_TXN_STATE fails
// the producer's id for good as well.
func definiteCode(err error) (mq.ErrorCode, bool) {
	var oe *mq.OpError
	if errors.As(kq.BatchOutcome([]error{err})[0], &oe) && !unmapped(oe.Code) {
		return oe.Code, oe.Retryable
	}
	if fenced(err) || errors.Is(err, kerr.InvalidTxnState) {
		return mq.CodeConflict, false
	}
	return mq.CodeUnavailable, true
}

// fenced reports a failure that says another producer with the same
// transactional id has fenced this one: the broker's answer, or franz-go's
// refusal once the producer id has failed for good ([producerIDFailed]).
func fenced(err error) bool {
	return errors.Is(err, kerr.InvalidProducerEpoch) || errors.Is(err, kerr.ProducerFenced) || producerIDFailed(err)
}

// unmapped reports a driver code a definite failure does not take: one that
// says a publication's outcome is unknown, which a refused or aborted
// commit's outcome is not, and CodeUnknown, which says the driver had no code
// for the failure.
func unmapped(code mq.ErrorCode) bool {
	return code == mq.CodeSettlementUnknown || code == mq.CodeAmbiguous || code == mq.CodeUnknown
}

// recordLedger is the hook [TrackRecords] installs. The Kafka driver's own
// answers RecordLedger, EndTxnLedger and UnendedTx alike; only this one knows
// the clients it is on.
type recordLedger struct {
	taken    atomic.Uint64
	finished atomic.Uint64
	failed   atomic.Uint64

	mu   sync.Mutex
	last error
	// clients is every open client the ledger is on. It is more than one
	// when one TrackRecords option went to several clients.
	clients []*kgo.Client

	// writes counts the EndTxn and FindCoordinator requests the client
	// wrote, and endAt and lookupAt are the count at the latest of each: the
	// order [failedEnd] reads.
	writes   atomic.Uint64
	endAt    atomic.Uint64
	lookupAt atomic.Uint64
	// ends counts the EndTxn requests alone, and answers the EndTxn
	// answers read in full: how [failedEnd] tells an end that never
	// reached the broker, and the broker's answer to the only end written,
	// from the rest.
	ends    atomic.Uint64
	answers atomic.Uint64

	// unended is [unendedLedger]'s place.
	unended atomic.Value
}

// compile-time proof of which of franz-go's hooks the ledger takes.
var (
	_ kgo.HookNewClient               = (*recordLedger)(nil)
	_ kgo.HookClientClosed            = (*recordLedger)(nil)
	_ kgo.HookProduceRecordBuffered   = (*recordLedger)(nil)
	_ kgo.HookProduceRecordUnbuffered = (*recordLedger)(nil)
	_ kgo.HookBrokerWrite             = (*recordLedger)(nil)
	_ kgo.HookBrokerRead              = (*recordLedger)(nil)
	_ ledger                          = (*recordLedger)(nil)
	_ endLedger                       = (*recordLedger)(nil)
	_ unendedLedger                   = (*recordLedger)(nil)
)

// OnBrokerWrite numbers the EndTxn and FindCoordinator requests the client
// writes, and counts the EndTxn ones. franz-go calls it
// once a request is written, before it reads the answer, so a request written
// for an End whose ctx did not end is numbered before End returns. It calls it
// for a write that failed too, and never for a request it gave up before
// writing, so such an end it counts none for certainly did not reach the
// broker. An end whose ctx ended can return while franz-go is still writing
// its EndTxn, before this runs ([cutByCtx]). A lookup franz-go makes for the
// coordinator of an EndTxn it writes again is written after the first
// EndTxn's answer is read, so it is numbered after that EndTxn.
func (l *recordLedger) OnBrokerWrite(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, _ error) {
	switch key {
	case kmsg.EndTxn.Int16():
		l.ends.Add(1)
		l.endAt.Store(l.writes.Add(1))
	case kmsg.FindCoordinator.Int16():
		l.lookupAt.Store(l.writes.Add(1))
	}
}

// OnBrokerRead counts the EndTxn answers the client read in full. franz-go
// calls it before it hands the answer on, so an answer End read is counted
// before End returns. An end whose only answer was lost has none counted.
func (l *recordLedger) OnBrokerRead(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
	if key == kmsg.EndTxn.Int16() && err == nil {
		l.answers.Add(1)
	}
}

// OnNewClient records a client the ledger is on. franz-go calls it for every
// client built with the option, before the client can produce.
func (l *recordLedger) OnNewClient(cl *kgo.Client) {
	l.mu.Lock()
	l.clients = append(l.clients, cl)
	l.mu.Unlock()
}

// OnClientClosed forgets a client that can take no more records, so a client
// built again from the same options has the ledger to itself.
func (l *recordLedger) OnClientClosed(cl *kgo.Client) {
	l.mu.Lock()
	l.clients = slices.DeleteFunc(l.clients, func(c *kgo.Client) bool { return c == cl })
	l.mu.Unlock()
}

// sharedWith reports whether the ledger is on an open client other than cl.
func (l *recordLedger) sharedWith(cl *kgo.Client) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(l.clients, func(c *kgo.Client) bool { return c != cl })
}

// OnProduceRecordBuffered counts a record the client has taken. franz-go
// calls it for every record, including one it then refuses before buffering.
func (l *recordLedger) OnProduceRecordBuffered(*kgo.Record) { l.taken.Add(1) }

// OnProduceRecordUnbuffered counts a record whose promise is about to run.
// The failure is recorded before the record is counted finished, so a reader
// that sees it finished also sees its failure.
func (l *recordLedger) OnProduceRecordUnbuffered(_ *kgo.Record, err error) {
	if err != nil {
		l.mu.Lock()
		l.last = err
		l.mu.Unlock()
		l.failed.Add(1)
	}
	l.finished.Add(1)
}

// RecordLedger implements the ledger.
func (l *recordLedger) RecordLedger() (taken, finished, failed uint64, last error) {
	finished = l.finished.Load()
	taken = l.taken.Load()
	failed = l.failed.Load()
	l.mu.Lock()
	last = l.last
	l.mu.Unlock()
	return taken, finished, failed, last
}

// EndTxnLedger implements [endLedger].
func (l *recordLedger) EndTxnLedger() (written, answered uint64, lookedUp bool) {
	return l.ends.Load(), l.answers.Load(), l.lookupAt.Load() > l.endAt.Load()
}

// UnendedTx implements [unendedLedger].
func (l *recordLedger) UnendedTx() *atomic.Value { return &l.unended }

// endSent reports whether a failed EndTransaction may have reached the
// broker, which is what makes its outcome unknown.
//
// franz-go refuses two commits before it sends anything, and both leave the
// transaction open: one whose producer id has failed, which it reports as
// OPERATION_NOT_ATTEMPTED, and one that produced to a topic deleted and
// recreated since, which it reports as TRANSACTION_ABORTABLE and
// UNKNOWN_TOPIC_ID together. No broker answer carries both of those.
func endSent(err error) bool {
	if errors.Is(err, kerr.OperationNotAttempted) {
		return false
	}
	return !errors.Is(err, kerr.TransactionAbortable) || !errors.Is(err, kerr.UnknownTopicID)
}

// endMark is where an end began: whether the client was closed by then, and
// how many EndTxn requests, and answers to them, its [endLedger] had counted.
type endMark struct {
	closed  bool
	ends    uint64
	answers uint64
}

// markEnd is the [endMark] of an end about to begin on cl.
func markEnd(cl *kgo.Client, records ledger) endMark {
	m := endMark{closed: cl.Context().Err() != nil}
	if l, ok := records.(endLedger); ok {
		m.ends, m.answers, _ = l.EndTxnLedger()
	}
	return m
}

// endsSince is how many EndTxn requests the client wrote since mark and how
// many answers to them it read, whether it looked a coordinator up after the
// latest of them, and false when the client carries no [endLedger] to count
// them.
func endsSince(records ledger, mark endMark) (written, answered uint64, lookedUp, counted bool) {
	l, ok := records.(endLedger)
	if !ok {
		return 0, 0, false, false
	}
	ends, answers, lookedUp := l.EndTxnLedger()
	return ends - mark.ends, answers - mark.answers, lookedUp, true
}

// failedEnd maps an end that failed onto the model; mark is where it began.
//
// An end that never reached the broker is a definite failure: one franz-go
// refused before sending it ([endSent]), one begun on a client that was
// already closed, since franz-go writes nothing once its client is closed,
// and one the client's [endLedger] counted no EndTxn for. Such a failure
// on a client closed by now is CodeClosed, whatever error franz-go returned
// for it; a broker's answer to a request before the end, such as the
// coordinator lookup, takes the code the driver gives it.
//
// The broker's answer to the only EndTxn written for the end is definite too
// when it is a fence or an authorisation failure: the broker refused that
// end, so the transaction did not commit, and the code is the one [Tx.Begin]
// gives the same answer. It has to be the answer to that EndTxn, read in
// full: the same code from a coordinator lookup franz-go made after the
// EndTxn's answer was lost says nothing of the end, and neither does one
// from the lookup franz-go makes, after an answer it retries, before it
// writes the EndTxn again. That lookup's refusal comes back with one EndTxn
// written and one answer read, so an end the client looked a coordinator up
// for after its EndTxn is unknown too. The same answer to an
// EndTxn franz-go wrote again, after one whose answer it never read, may
// follow a first attempt that committed. So may one written again after a
// retriable answer this package cannot see: CONCURRENT_TRANSACTIONS left
// nothing behind, but COORDINATOR_NOT_AVAILABLE can follow a log append that
// timed out and still completes. Only one EndTxn written and answered is
// definite. Two answers are definite however many were written ([notEnded]).
//
// A failure that is the end's own ctx ending is unknown whatever the count
// ([cutByCtx]); ctx is the one the end ran under.
//
// A commit that was never written and that franz-go will not write any more
// ([deadEnd]) is a conflict that only a new client gets past.
//
// Every other failure may follow an end that reached the broker, so its
// outcome is unknown. A client without an endLedger cannot count its EndTxn
// requests, so on one only the first two kinds of definite failure show.
func failedEnd(ctx context.Context, cl *kgo.Client, records ledger, mark endMark, err error) error {
	written, answered, lookedUp, counted := endsSince(records, mark)
	switch {
	case endSent(err) && !mark.closed && cutByCtx(ctx, err):
		return wrap(err, true)
	case !endSent(err) || mark.closed || counted && written == 0:
		if cl.Context().Err() != nil {
			return closedEnd(err)
		}
		if deadEnd(err) {
			return conflict(fmt.Errorf("iqmq/kafkatx: the commit was not sent, so nothing was committed, and no transaction can begin on this client again; close it and open a new one: %w", err))
		}
		return unsentEnd(err)
	case notEnded(err), counted && written == 1 && answered == 1 && !lookedUp && endRefusedByBroker(err):
		return endRefused(err)
	}
	return wrap(err, true)
}

// resentEnd maps the failure of a commit asked for again after one whose
// outcome was unknown. The end sent before may have committed, so a refusal is
// definite only when it says that no end did ([notEnded]).
func resentEnd(err error) error {
	if notEnded(err) {
		return endRefused(err)
	}
	return wrap(err, true)
}

// notEnded reports a broker's answer to an EndTxn that says the end did not
// happen, whether franz-go wrote it once or again.
//
// The coordinator answers an EndTxn it has already carried out with success,
// so INVALID_TXN_STATE is its answer when there is no open transaction to end
// and it did not end one this way: the transaction timed out, for one.
// TRANSACTION_ABORTABLE says that the transaction is still open and that only
// an abort can end it.
func notEnded(err error) bool {
	return errors.Is(err, kerr.InvalidTxnState) || errors.Is(err, kerr.TransactionAbortable)
}

// cutByCtx reports an end that failed because its own ctx ended, which may
// have reached the broker whatever the [endLedger] counted.
//
// franz-go fails a request the moment its ctx ends, even while it is writing
// the request on a connection whose writes do not watch the ctx, and it still
// writes the request in full. The write hook that counts an EndTxn runs only
// once the write is done, so the end returns before its EndTxn is counted.
// Nothing tells that end from one whose ctx ended before franz-go took up its
// request, during the coordinator lookup or the connection's set-up, so both
// are unknown. A client that closes with the ctx turns the failure into
// kgo.ErrClientClosed.
func cutByCtx(ctx context.Context, err error) bool {
	if ctx.Err() == nil {
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, kgo.ErrClientClosed)
}

// unsentEnd is an end that never reached the broker, on a client still open.
// A broker's answer takes the code and retryability the driver gives it, as
// [endRefused] gives them; any other failure, a context's error among them,
// takes the code [wrap] gives it.
func unsentEnd(err error) error {
	var ke *kerr.Error
	if !errors.As(err, &ke) {
		return wrap(err, false)
	}
	code, retryable := definiteCode(err)
	return &mq.OpError{
		Driver:    "kafka",
		Operation: mq.OpPublish,
		Code:      code,
		Retryable: retryable,
		Err:       err,
	}
}

// closedEnd is an end that never reached the broker, on a client that is
// closed. franz-go fails a request its Close cut short with ErrClientClosed,
// a context error or a dead broker connection, and the cause of all three is
// the closed client.
func closedEnd(err error) error {
	if errors.Is(err, kgo.ErrClientClosed) {
		return wrap(err, false)
	}
	return wrap(fmt.Errorf("%w: %w", kgo.ErrClientClosed, err), false)
}

// endRefusedByBroker reports a broker answer to an EndTxn that refuses the
// end outright: a fence, or an authorisation failure for the transactional
// id.
func endRefusedByBroker(err error) bool {
	return fenced(err) || errors.Is(err, kerr.TransactionalIDAuthorizationFailed)
}

// endRefused is an end the broker refused. It is definite, and its code and
// retryability are the ones the driver gives the answer, as [refused] makes
// them for a record's failure.
//
// TRANSACTION_ABORTABLE leaves the transaction open for the abort. Every other
// refusal fails the producer's id for good, and franz-go then refuses every
// later transaction on the client.
func endRefused(cause error) error {
	code, retryable := definiteCode(cause)
	next := "nothing was committed, and no transaction can begin on this client again; close it and open a new one"
	if errors.Is(cause, kerr.TransactionAbortable) {
		next = "only an abort can end it"
	}
	return &mq.OpError{
		Driver:    "kafka",
		Operation: mq.OpPublish,
		Code:      code,
		Retryable: retryable,
		Err:       fmt.Errorf("iqmq/kafkatx: the broker refused the transaction's end, so %s: %w", next, cause),
	}
}

// wrap maps a franz-go transaction failure onto the model.
//
// Every failure it sees is a PUBLICATION's, which is why there is no operation
// to pass: a transaction's Begin, Commit and Abort are all about the records
// it carries, and the offsets a Session commits are committed as part of the
// same produce. Operation is what a caller reads to know which of its
// own calls failed, and "publish" is the honest answer for all of them.
//
// sentAlready is what decides ambiguity, and it is true for an ending that
// may have reached the broker: the records have been produced and the end
// request may have been written, so a failure to hear the answer is not a
// failure to end the transaction. [failedEnd] decides it for an ending. It
// decides it for a client that closed as well: an end at the broker when its
// client closed may still commit, so kgo.ErrClientClosed is CodeClosed only
// for one that was not sent.
func wrap(err error, sentAlready bool) error {
	if err == nil {
		return nil
	}
	code := mq.CodeOf(err)
	ambiguous := false
	switch {
	case sentAlready:
		code, ambiguous = mq.CodeSettlementUnknown, true
	case errors.Is(err, kgo.ErrClientClosed):
		code = mq.CodeClosed
	case code == mq.CodeUnknown:
		code = mq.CodeUnavailable
	}
	return &mq.OpError{
		Driver:    "kafka",
		Operation: mq.OpPublish,
		Code:      code,
		Ambiguous: ambiguous,
		Retryable: !ambiguous && code == mq.CodeUnavailable,
		Err:       err,
	}
}

// conflict is a definite refusal that no retry gets past: something else has
// to happen first, which err names.
func conflict(err error) error {
	return &mq.OpError{Driver: "kafka", Operation: mq.OpPublish, Code: mq.CodeConflict, Err: err}
}

// beginRefused maps a refused BeginTransaction onto the model.
//
// A producer still in another transaction is a conflict, and not a retryable
// one: retrying Begin does not end that transaction. One left open by an abort
// that failed was reported as unavailable and retryable, so a caller retried
// the Begin for ever.
//
// A producer whose id failed for good is not retryable either, and it was
// reported as unavailable and retryable too. franz-go refuses every Begin on
// it, so only a new client can begin a transaction. A producer that another
// one with the same transactional id fenced is a conflict with that producer;
// a failure the driver has a definite code for, such as an authorization
// failure, keeps that code.
//
// An id that could not be loaded says nothing against the client. franz-go
// refuses that Begin in the same words, keeps none of the failure and asks for
// an id again at the next one.
func beginRefused(err error) error {
	switch {
	case inTransaction(err):
		return conflict(fmt.Errorf("iqmq/kafkatx: the producer is still in another transaction, which has to end before this one begins; end it on the handle that began it, or close the client and open a new one: %w", err))
	case producerIDNotLoaded(err):
		code, retryable := definiteCode(err)
		return &mq.OpError{
			Driver:    "kafka",
			Operation: mq.OpPublish,
			Code:      code,
			Retryable: retryable,
			Err:       fmt.Errorf("iqmq/kafkatx: no transaction could begin, because the producer's id could not be loaded; the next Begin on this client asks for it again: %w", err),
		}
	case producerIDFailed(err):
		code := mq.CodeConflict
		var oe *mq.OpError
		if errors.As(kq.BatchOutcome([]error{err})[0], &oe) && !unmapped(oe.Code) {
			code = oe.Code
		}
		return &mq.OpError{
			Driver:    "kafka",
			Operation: mq.OpPublish,
			Code:      code,
			Err:       fmt.Errorf("iqmq/kafkatx: the producer's id failed for good, as it does once another producer with the same transactional id fences it or the broker times its transaction out, so no transaction can begin on this client; close it and open a new one: %w", err),
		}
	}
	return wrap(err, false)
}

// inTransaction reports franz-go's refusal of a Begin on a producer that is
// already in a transaction. franz-go has no sentinel for it, so it is matched
// by its wording; a wording franz-go changes reads as unavailable and
// retryable again.
func inTransaction(err error) bool {
	return strings.Contains(err.Error(), "while already in a transaction")
}

// producerIDFailed reports franz-go's refusal of a Begin on a producer whose
// id has a fatal error it cannot recover from. It is matched by its wording,
// as [inTransaction] is.
func producerIDFailed(err error) bool {
	return strings.Contains(err.Error(), "producer ID has a fatal, unrecoverable error") && !producerIDNotLoaded(err)
}

// producerIDNotLoaded reports franz-go's refusal of a Begin that could not load
// the producer's id, because the request for one failed. It is matched by its
// wording too; a wording franz-go changes reads as an id that failed for good.
func producerIDNotLoaded(err error) bool {
	return strings.Contains(err.Error(), "unable to initialize a producer ID due to request failures")
}

// The helper's own refusals. The specification names no sentinel for them and errors.Is
// matches by code, so a caller compares mq.CodeOf(err).
var (
	// ErrNotKafka reports a client that is not this repository's Kafka
	// driver.
	ErrNotKafka = errcode.New(errcode.InvalidArgument,
		"iqmq/kafkatx: the client is not a github.com/iqhive/iqmq/drivers/kafka client")
	// ErrNotTransactional reports a client opened without a transactional
	// id, which cannot produce transactionally at all.
	ErrNotTransactional = errcode.New(errcode.InvalidConfig,
		"iqmq/kafkatx: the client was opened without Config.TransactionalID, so its producer is not transactional")
	// ErrAlreadyBegun reports a second Begin on a producer that already has
	// a transaction in progress.
	ErrAlreadyBegun = errcode.New(errcode.Conflict,
		"iqmq/kafkatx: a transaction is already in progress; a Kafka producer has one at a time")
	// ErrNotBegun reports a Commit, Abort or CommitOffsets before Begin.
	ErrNotBegun = errcode.New(errcode.InvalidArgument,
		"iqmq/kafkatx: no transaction has been begun")
	// ErrAlreadyEnded reports a second ending of one transaction.
	ErrAlreadyEnded = errcode.New(errcode.AlreadySettled,
		"iqmq/kafkatx: this transaction has already been committed or aborted")
)

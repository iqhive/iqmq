package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
)

// admin is the typed topology surface.
var _ mq.Admin = (*admin)(nil)

type admin struct{ b *Backend }

// EnsureTopic creates the topic if it does not exist.
//
// It is idempotent, which is what "ensure" means: TOPIC_ALREADY_EXISTS is a
// success and not a failure. The partition count and replication factor come
// from [Config.Partitions] and [Config.ReplicationFactor], because
// [github.com/iqhive/iqmq.TopicSpec] carries only the portable intersection —
// the name — and everything else a broker wants is the driver's own typed
// administration.
//
// It returns once the broker reports the topic ([Backend.awaitTopic]), so
// that a consumer opened next, or an EnsureSubscription, finds it. A broker
// learns of a topic a moment after CreateTopics returns, and a loaded one can
// take seconds; a consumer opened in that moment took the topic for one that
// does not exist yet and started at the end of the log as of its assignment,
// after what the caller had published since. A caller whose own context ends
// during the wait, cancelled or past its deadline, gets that context's error.
// A topic the broker still does not report when the driver's own bound
// ([Config.RequestTimeout], under a caller's deadline that is later too, see
// [Backend.topicWait]) ends is an Unavailable error a retry can cure.
func (a *admin) EnsureTopic(ctx context.Context, spec mq.TopicSpec) error {
	name, err := Topic(a.b.cfg.TopicPrefix, spec.Name)
	if err != nil {
		return err
	}
	rctx, cancel := a.b.bound(ctx)
	defer cancel()
	wctx, wcancel := a.b.topicWait(rctx)
	defer wcancel()
	// kadm's CreateTopic returns the per-topic error as the function's own
	// error as well, so the idempotence has to be applied to both: a
	// TOPIC_ALREADY_EXISTS reaching the caller is the difference between
	// "ensure" and "create".
	resp, err := a.b.adm.CreateTopic(rctx, a.b.cfg.Partitions, a.b.cfg.ReplicationFactor, nil, name)
	if err == nil {
		err = resp.Err
	}
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return a.fail(spec.Name, err)
	}
	if err := a.b.awaitTopic(wctx, name); err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return a.fail(spec.Name, cerr)
		}
		// The topic was created, or found: the driver's bound that ended
		// while the broker did not report it is that.
		if unknownTopic(err) || errors.Is(err, context.DeadlineExceeded) {
			err = errTopicNotVisible
		}
		return a.fail(spec.Name, err)
	}
	return nil
}

// DeleteTopic removes a topic and everything in it.
func (a *admin) DeleteTopic(ctx context.Context, topic string) error {
	name, err := Topic(a.b.cfg.TopicPrefix, topic)
	if err != nil {
		return err
	}
	rctx, cancel := a.b.bound(ctx)
	defer cancel()
	resps, err := a.b.adm.DeleteTopics(rctx, name)
	if err != nil {
		return a.fail(topic, err)
	}
	for _, r := range resps {
		if r.Err != nil && !errors.Is(r.Err, kerr.UnknownTopicOrPartition) {
			return a.fail(topic, r.Err)
		}
	}
	return nil
}

// ListTopics iterates the topics the cluster reports.
//
// Internal topics — __consumer_offsets and the transaction state log — are
// left out: they are the broker's own bookkeeping and a caller listing "the
// topics" does not mean them. So, under [Config.TopicPrefix], is every topic
// outside the prefix, and so is a failure reported for one: the prefix is how
// two deployments share a cluster, and the other deployment's topics are not
// this one's. Stripping the prefix alone left such a name as it was, and the
// listing reported it as this deployment's own topic.
//
// So is a topic the answer says does not exist. kadm answers from franz-go's
// cached metadata for MetadataMinAge, and the cache keeps what a request that
// named a topic was told, such as the wait for a topic that does not exist
// ([Backend.awaitTopic]); that topic was yielded as a failure, NotFound
// UNKNOWN_TOPIC_OR_PARTITION, and the listing stopped there. A context that
// has already ended is the context's error: the cache answered it too.
func (a *admin) ListTopics(ctx context.Context) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := ctx.Err(); err != nil {
			yield("", a.fail("", err))
			return
		}
		rctx, cancel := a.b.bound(ctx)
		defer cancel()
		details, err := a.b.adm.ListTopics(rctx)
		if err != nil {
			yield("", a.fail("", err))
			return
		}
		prefix := a.b.cfg.TopicPrefix
		for name, d := range details {
			if d.IsInternal {
				continue
			}
			if prefix != "" && (len(name) <= len(prefix) || !strings.HasPrefix(name, prefix)) {
				continue
			}
			if errors.Is(d.Err, kerr.UnknownTopicOrPartition) {
				continue
			}
			if d.Err != nil {
				if !yield("", a.fail(TopicOf(prefix, name), d.Err)) {
					return
				}
				continue
			}
			if !yield(TopicOf(prefix, name), nil) {
				return
			}
		}
	}
}

// EnsureSubscription creates the subscription if it does not exist.
//
// A Kafka consumer group is not a thing that is created: it exists because it
// has a committed position. So "ensure" here means exactly what
// [Backend.ensureGroupPosition] does — commit the default start position for
// every partition that has none — and that is what makes a group that has
// never consumed anything still remember where it was asked to start.
//
// The position is on the topic, so it waits for the broker to report the
// topic, as [admin.EnsureTopic] does, and a caller whose own context ends
// during the wait gets that context's error. A topic the broker does not
// report within the driver's own bound, [Config.RequestTimeout] under a
// caller's deadline that is later too ([Backend.topicWait]), is
// ErrTopicNotFound, naming the topic and not the subscription
// ([github.com/iqhive/iqmq.IsTopicNotFound]): there is no position to commit,
// and the subscription does not exist. A run that met a topic not reported
// yet used to return nil having committed nothing, so everything published
// until the subscription's first consumer opened was skipped.
//
// Every other failure to save the start is returned as well. It used to be
// reported to the health and answered nil, and the caller went on without the
// position it had asked for. An error does not mean that nothing was saved:
// each partition whose start could be resolved and committed has its position,
// and a second call finishes the job.
//
// A broker that does not know the topic once the wait has seen it is
// ErrTopicNotFound too, but retryable. It says the same of a topic it has yet to
// learn of, which a later call finds, as of one deleted meanwhile, which a later
// call does not see within its wait.
//
// A live group takes a position from its members alone, and one consumer of the
// same name on another topic makes the group live. That is CodeConflict and not
// retryable ([errLiveGroup] says what to do). A subscription that exists is
// ensured all the same: one with a position on every partition, whoever is
// connected, and one whose topic has gained partitions since, while a consumer
// of the topic is connected. The group's consumers take the new partitions up at
// its next rebalance, and commit their starts. A group does not say what its
// consumers consume while it rebalances, and a rebalance waits for a consumer
// that has died until that one's session ends, which can take longer than the
// driver's bound. A call whose time is up before the group has said is
// CodeUnavailable and retryable ([errGroupBusy]).
//
// That rebalance is often the one the caller's own consumer causes when it
// opens next, and the group can give it the new partition. It starts the
// partition where it was asked to: under StartLatest it skips what the partition
// already held, and under StartEarliest it reads it all. The same nil needs a
// position on another partition of the topic: with none, the subscription does
// not exist yet.
func (a *admin) EnsureSubscription(ctx context.Context, spec mq.SubscriptionSpec) error {
	name, err := Topic(a.b.cfg.TopicPrefix, spec.Topic)
	if err != nil {
		return err
	}
	if err := CheckGroup(spec.Name); err != nil {
		return err
	}
	rctx, cancel := a.b.bound(ctx)
	defer cancel()
	wctx, wcancel := a.b.topicWait(rctx)
	defer wcancel()
	if err := a.b.awaitTopic(wctx, name); err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return a.fail(spec.Topic, cerr)
		}
		return a.fail(spec.Topic, err)
	}
	start, err := a.b.ensureGroupPosition(rctx, name, spec.Name, mq.StartLatest())
	if errors.Is(start.refused, kerr.UnknownMemberID) {
		consumed, foreign := a.b.consumed(rctx, spec.Name, name)
		unsaid := rctx.Err() != nil
		if !unsaid {
			// Looked at again: a consumer that opened meanwhile, in another
			// process that is starting as well, has given the group its
			// positions, or the group's last member has left.
			start, err = a.b.ensureGroupPosition(rctx, name, spec.Name, mq.StartLatest())
		}
		if errors.Is(start.refused, kerr.UnknownMemberID) {
			switch exists := len(start.positions) > 0; {
			case foreign:
				start.refused = fmt.Errorf("%w: %w", errOtherGroup, start.refused)
			case exists && consumed:
				start.refused = nil
			case exists && unsaid:
				start.refused = fmt.Errorf("%w: %w", errGroupBusy, cmp.Or(start.unread, start.unresolved, start.refused))
			default:
				start.refused = fmt.Errorf("%w: %w", errLiveGroup, start.refused)
			}
		}
	}
	err = cmp.Or(err, start.failure())
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		// Whatever it was waiting for, the caller's own context ended first.
		err = ctx.Err()
	case errors.Is(err, kerr.GroupIDNotFound):
		err = fmt.Errorf("%w: %w", errOtherGroup, err)
	case unknownTopic(err):
		err = fmt.Errorf("%w: %w", errTopicUnknownToBroker, err)
	}
	return a.b.startFailed(mq.OpAdmin, spec.Topic, spec.Name, err)
}

// DeleteSubscription removes a subscription.
//
// It deletes the consumer group, which is the only thing a Kafka subscription
// is. The group has to be empty: a coordinator refuses to delete a group with
// live members, and that refusal is surfaced rather than worked around —
// deleting the position of a running consumer would make it re-read the whole
// topic.
//
// A group spans topics, so a subscription name used on two topics is one
// group with a position on each, and deleting the group deleted the other
// topic's position too: that subscription restarted at its reset offset. So
// the group is deleted only when its committed offsets name no topic but this
// one. A group with a position on another topic loses this topic's offsets
// alone (OffsetDelete, Kafka 2.4 and later). The coordinator refuses that, as
// a conflict, while a live member consumes this topic, and allows it while
// the live members consume only other topics; a broker without OffsetDelete
// refuses it as unsupported. The topic is validated as every other call's is,
// because it now names what is deleted.
//
// The offsets are read and then deleted in two round trips. A consumer on
// another topic that joins the group in between makes it non-empty, and the
// coordinator then refuses to delete it.
func (a *admin) DeleteSubscription(ctx context.Context, topic, sub string) error {
	name, err := Topic(a.b.cfg.TopicPrefix, topic)
	if err != nil {
		return err
	}
	if err := CheckGroup(sub); err != nil {
		return err
	}
	rctx, cancel := a.b.bound(ctx)
	defer cancel()
	offs, err := a.b.adm.FetchOffsets(rctx, sub)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return a.failSub(topic, sub, err)
	}
	if elsewhere(offs, name) {
		return a.deleteTopicOffsets(rctx, topic, sub, name, offs)
	}
	resps, err := a.b.adm.DeleteGroups(rctx, sub)
	if err != nil {
		return a.failSub(topic, sub, err)
	}
	for _, r := range resps {
		if r.Err != nil && !errors.Is(r.Err, kerr.GroupIDNotFound) {
			return a.failSub(topic, sub, r.Err)
		}
	}
	return nil
}

// elsewhere reports whether the group's offsets name a topic other than name.
func elsewhere(offs kadm.OffsetResponses, name string) bool {
	for t := range offs {
		if t != name {
			return true
		}
	}
	return false
}

// deleteTopicOffsets deletes the group's committed offsets on name alone.
func (a *admin) deleteTopicOffsets(ctx context.Context, topic, sub, name string, offs kadm.OffsetResponses) error {
	parts := offs[name]
	if len(parts) == 0 {
		return nil
	}
	set := make(kadm.TopicsSet)
	for p := range parts {
		set.Add(name, p)
	}
	resps, err := a.b.adm.DeleteOffsets(ctx, sub, set)
	if err != nil {
		if errors.Is(err, kerr.GroupIDNotFound) {
			return nil
		}
		return a.failSub(topic, sub, err)
	}
	if err := resps.Error(); err != nil {
		return a.failSub(topic, sub, err)
	}
	return nil
}

// Purge discards everything a subscription has not consumed.
//
// On Kafka that is not a deletion: the records stay in the log for whoever
// else is reading it, and what moves is this group's position. Purge commits
// the end offsets for the group, so the subscription resumes at the end and
// the backlog is skipped. The driver page says so, because a caller coming
// from a queue broker expects Purge to destroy messages.
//
// A group with no position on this topic is no subscription of it: Purge
// answers it NotFound naming the subscription, as the memory engine does, and
// commits nothing. It committed the end of every partition for whatever group
// it was named, which made a subscription nobody had made, at the end of the
// log, and a consumer of it opened with StartEarliest skipped what the log
// held. A subscription is the group on the topic, not on each partition, so
// a group with a position on the topic has every partition moved to its end,
// a partition added while no consumer ran among them. A partition whose
// committed offset could not be read is that failure, not a missing position.
func (a *admin) Purge(ctx context.Context, topic, sub string) error {
	name, err := Topic(a.b.cfg.TopicPrefix, topic)
	if err != nil {
		return err
	}
	if err := CheckGroup(sub); err != nil {
		return err
	}
	rctx, cancel := a.b.bound(ctx)
	defer cancel()
	ends, err := a.b.adm.ListEndOffsets(rctx, name)
	if err != nil {
		return a.failSub(topic, sub, err)
	}
	committed, err := a.b.retryCoordinator(rctx, func() (kadm.OffsetResponses, error) {
		return a.b.adm.FetchOffsets(rctx, sub)
	})
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return a.failSub(topic, sub, err)
	}
	held := false
	for _, o := range committed[name] {
		if o.Err != nil {
			return a.failSub(topic, sub, o.Err)
		}
		held = held || o.At >= 0
	}
	if !held {
		return a.failSub(topic, sub, errNoPosition)
	}
	offsets := make(kadm.Offsets)
	for _, o := range ends[name] {
		if o.Err != nil {
			return a.failSub(topic, sub, o.Err)
		}
		offsets.Add(kadm.Offset{
			Topic: name, Partition: o.Partition,
			At: o.Offset, LeaderEpoch: o.LeaderEpoch,
		})
	}
	if len(offsets) == 0 {
		return nil
	}
	resp, err := a.b.adm.CommitOffsets(rctx, sub, offsets)
	if err != nil {
		return a.failSub(topic, sub, err)
	}
	if err := resp.Error(); err != nil {
		return a.failSub(topic, sub, err)
	}
	return nil
}

// Stats reports a subscription's depth, in-flight count and lag.
//
// Two of the three are the same number on Kafka and the third does not exist,
// which is why each is a Limit: the lag IS the depth — how many records the
// group has not consumed — and there is no in-flight count at the broker,
// because Kafka does not know which delivered records a consumer is still
// working on. Saying "unknown" is what the specification requires instead of a zero.
//
// The figures are the group's on this topic alone, and all three are unknown
// for a topic the group has no position on. A group with no committed offset
// at all, that the broker does not describe either, is CodeNotFound naming
// the subscription ([github.com/iqhive/iqmq.IsSubscriptionNotFound]), as
// Purge answers it ([admin.committedLag]); it used to be unknown figures and
// no error, which a caller could not tell from a subscription with no
// position. A round trip that failed is an error and never unknown figures:
// kadm's Lag reports a failed describe or offset fetch in the group's own
// entry and a failed offset listing in the partition's, and returns no error
// of its own, so a Stats that read neither answered (unknown, nil) for a
// coordinator that could not answer, or left a partition out of a total it
// still reported as known.
func (a *admin) Stats(ctx context.Context, topic, sub string) (mq.QueueStats, error) {
	name, err := Topic(a.b.cfg.TopicPrefix, topic)
	if err != nil {
		return mq.QueueStats{}, err
	}
	if err := CheckGroup(sub); err != nil {
		return mq.QueueStats{}, err
	}
	rctx, cancel := a.b.bound(ctx)
	defer cancel()
	lags, err := a.b.adm.Lag(rctx, sub)
	if err != nil {
		return mq.QueueStats{}, a.failSub(topic, sub, err)
	}
	gl, ok := lags[sub]
	if !ok {
		return mq.QueueStats{}, a.failSub(topic, sub, kerr.GroupIDNotFound)
	}
	lag := gl.Lag
	if err := gl.Error(); err != nil {
		if !errors.Is(gl.DescribeErr, kerr.GroupIDNotFound) {
			return mq.QueueStats{}, a.failSub(topic, sub, err)
		}
		if lag, err = a.committedLag(rctx, topic, name, sub); err != nil {
			return mq.QueueStats{}, err
		}
	}
	var total int64
	seen := false
	// The lag map is keyed by topic and then by partition, and holds every
	// topic the group has a position on: a group spans topics, and a
	// subscription name used on two of them is one group. Only this
	// topic's partitions are its backlog. Each value is a large struct;
	// iterating by key and reading only the two fields this needs keeps the
	// loop from copying 256 bytes per partition.
	parts := lag[name]
	for p := range parts {
		lag, lerr := parts[p].Lag, parts[p].Err
		if lerr != nil {
			return mq.QueueStats{}, a.failSub(topic, sub, lerr)
		}
		if lag > 0 {
			total += lag
		}
		seen = true
	}
	if !seen {
		return mq.QueueStats{}, nil
	}
	return mq.QueueStats{
		Depth: mq.Limit[int64]{Value: total, Known: true},
		Lag:   mq.Limit[int64]{Value: total, Known: true},
		// InFlight stays unknown: the broker does not know how many
		// delivered records a consumer has not settled.
	}, nil
}

// committedLag is a group's lag on name from its committed offsets alone, for
// a group DescribeGroups answered GROUP_ID_NOT_FOUND for. Kafka 4 answers that
// for a group nobody made and for a group of the consumer protocol (KIP-848),
// which is not a classic group, alike, and kadm's Lag reads only the describe,
// so Stats answered NotFound for a consumer-protocol group with a position.
// The committed offsets tell the two apart, as Purge reads them: none at all
// is NotFound, none on this topic is unknown figures, and the lag of the ones
// here is kadm's for an empty group.
func (a *admin) committedLag(ctx context.Context, topic, name, sub string) (kadm.GroupLag, error) {
	committed, err := a.b.retryCoordinator(ctx, func() (kadm.OffsetResponses, error) {
		return a.b.adm.FetchOffsets(ctx, sub)
	})
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return nil, a.failSub(topic, sub, err)
	}
	if len(committed) == 0 {
		return nil, a.failSub(topic, sub, kerr.GroupIDNotFound)
	}
	if len(committed[name]) == 0 {
		return kadm.GroupLag{}, nil
	}
	starts, err := a.b.adm.ListStartOffsets(ctx, name)
	if err != nil {
		return nil, a.failSub(topic, sub, err)
	}
	ends, err := a.b.adm.ListEndOffsets(ctx, name)
	if err != nil {
		return nil, a.failSub(topic, sub, err)
	}
	return kadm.CalculateGroupLagWithStartOffsets(kadm.DescribedGroup{Group: sub},
		kadm.OffsetResponses{name: committed[name]}, starts, ends), nil
}

// fail maps an administrative failure.
func (a *admin) fail(topic string, err error) error {
	return a.b.errs.Map(mq.OpAdmin, topic, "", err)
}

// failSub maps an administrative failure that names a subscription.
func (a *admin) failSub(topic, sub string, err error) error {
	return a.b.errs.Map(mq.OpAdmin, topic, sub, err)
}

// startFailed maps why the start position of a subscription was not saved. A
// topic that does not exist is named without the subscription, which is not
// what is missing ([github.com/iqhive/iqmq.IsTopicNotFound]).
func (b *Backend) startFailed(op, topic, sub string, err error) error {
	if unknownTopic(err) {
		sub = ""
	}
	return b.errs.Map(op, topic, sub, err)
}

// consumed reports whether a connected member of the group consumes the topic,
// or whether the group is foreign: one of another type, such as Kafka
// Connect's, which no consumer can join.
//
// The coordinator always tells the group's type, and what the members consume
// only while the group is stable: during a rebalance it lists them without
// their topics. So a group of consumers that is neither stable nor gone is asked
// about again, until ctx ends, as franz-go does by itself for a coordinator that
// is not ready. It reports neither when nobody can say: ctx ended first, the
// coordinator refuses the question, or the group is one of the newer consumer
// protocol (KIP-848), of which this question tells nothing.
func (b *Backend) consumed(ctx context.Context, group, topic string) (consumed, foreign bool) {
	const backoff = 100 * time.Millisecond
	for {
		groups, err := b.adm.DescribeGroups(ctx, group)
		g := groups[group]
		switch {
		case err != nil, g.Err != nil, g.State == "Empty", g.State == "Dead":
			return false, false
		case g.ProtocolType != "consumer":
			return false, true
		case g.State == "Stable":
			return slices.ContainsFunc(g.Members, func(m kadm.DescribedGroupMember) bool {
				joined, ok := m.Join.AsConsumer()
				return ok && slices.Contains(joined.Topics, topic)
			}), false
		}
		select {
		case <-ctx.Done():
			return false, false
		case <-time.After(backoff):
		}
	}
}

// groupStart is what [Backend.ensureGroupPosition] found of a subscription's
// start position, and what kept it from being saved.
type groupStart struct {
	// held is how many partitions the topic had, and -1 when the broker did
	// not say.
	held int32
	// positions are the partitions the group has a position on: those it was
	// found to have, and those whose start was committed.
	positions []int32
	// offsets is the position resolved for each partition the group was not
	// found to have one on, whether or not it has been committed.
	offsets []kadm.Offset
	// refused is why the group's coordinator did not take the commit of a
	// start, unread is why a position the group may have could not be read, and
	// unresolved is why a start could not be, or why the broker did not say
	// what partitions the topic has. Each is the first failure of its kind,
	// unmapped, and nil when there was none.
	refused, unread, unresolved error
}

// failure is why not every partition of the topic has a position, and nil when
// each has one.
func (s groupStart) failure() error { return cmp.Or(s.refused, s.unread, s.unresolved) }

// ensureGroupPosition commits the resolved start position for every partition
// of the topic that the group has no committed offset for.
//
// It is what makes a Kafka subscription durable from the moment it exists
// rather than from the moment it first consumes something. Without it, a
// consumer that was opened, published to and closed without consuming
// anything would resume at the END of the topic and skip everything published
// while it was gone — which is what FeatureDurableSubscriptions promises does
// not happen.
//
// What kept a position from being saved is handed back with the positions, and
// is the caller's to judge: EnsureSubscription returns it, and a consumer opens
// all the same, with the failure in health. Committing on behalf of a group is
// only possible while the group has no live member, so EnsureSubscription, which
// has none to commit with, is refused, and a consumer that opens commits its
// start itself once it is a member ([source.owed]).
//
// Each start is committed as soon as it is resolved. A partition with no leader
// takes up all the time there is, and the commit of the others used to come
// after it, on a context that had ended, so none of them was saved.
//
// The positions it returns are those it RESOLVED for the partitions the group
// had no committed offset for, whether or not the commit landed, and the
// source starts there when the commit did not (see [source.adjustStart]). That
// half used to be missing because a refused commit was taken to mean "the
// group is live, so it already has a position". It does not follow: a Kafka
// group spans topics and a portable subscription does not, so the SAME
// subscription name on a second topic joins a live group that has never
// committed anything for that topic. The group then started at the end of the
// log as of its ASSIGNMENT, and everything published between Consumer
// returning and the rebalance completing was skipped -- the loss the
// specification fixed for a coordinator that was not ready, reached again
// through a live group. It is the conformance(kafka) failure of nightly run
// 35678720257, where every scenario's subscription is called "conformance".
//
// A position it could not read is the same loss by another road, so a read
// that fails is not taken for an answer. The group's committed positions
// that could not be read leave the start position to be read for every
// partition, and kept but not committed: a commit could move a position the
// group already has, and the source applies a kept position only to a
// partition that turns out to have none. An answer with an error for one
// partition says the same of that partition alone. A partition whose start
// could not be read has it read once more when the group assigns it (see
// [Backend.startOffsets] for what is asked again first).
//
// A topic that does not exist has no position to resolve and none to commit,
// and that is the error it returns, unmapped as every other. It does not ask
// again, so that a consumer of a topic that does not exist yet opens at once;
// [admin.EnsureTopic] is what waits for a topic it created to be reported.
func (b *Backend) ensureGroupPosition(ctx context.Context, topic, group string, start mq.StartPosition) (groupStart, error) {
	details, err := b.adm.ListTopics(ctx, topic)
	if err != nil {
		return groupStart{}, err
	}
	td, ok := details[topic]
	if !ok || errors.Is(td.Err, kerr.UnknownTopicOrPartition) || (td.Err == nil && len(td.Partitions) == 0) {
		return groupStart{}, kerr.UnknownTopicOrPartition
	}
	if td.Err != nil {
		// There is nothing to resolve a start position against, and the
		// start is read when the topic is assigned.
		return groupStart{held: -1, unresolved: td.Err}, nil
	}
	// One read of every partition's start comes first, asked once and
	// reported nowhere. The group's read can wait out the whole bound for a
	// coordinator that is still loading, and a start read made after it ran
	// on an ended context and kept nothing. It is not asked again here, so
	// that a group with a position for every partition opens at once even
	// while a partition cannot be read.
	//
	// It has half the time, because franz-go waits as long as it may for a
	// partition leader that does not answer or has moved, and what the others
	// answered is still to be committed.
	all := slices.Sorted(maps.Keys(td.Partitions))
	found := groupStart{held: all[len(all)-1] + 1}
	early := make(kadm.Offsets)
	hctx, cancel := halfOf(ctx)
	_, _ = b.readStartOffsets(hctx, topic, all, start, early)
	cancel()
	positions := func() (kadm.OffsetResponses, error) {
		return b.retryCoordinator(ctx, func() (kadm.OffsetResponses, error) {
			return b.adm.FetchOffsets(ctx, group)
		})
	}
	committed, err := positions()
	if anyUnread(committed[topic]) {
		// Asked once more, because a partition left unread that has no
		// position keeps its start only until this source closes.
		if again, aerr := positions(); aerr == nil {
			committed = again
		}
	}
	answered := err == nil || errors.Is(err, kerr.GroupIDNotFound)
	if !answered {
		found.unread, committed = err, nil
	}
	// none are the partitions the group was found to have no position on, and
	// left are those of them, and of the ones whose position could not be read,
	// whose start is still to be read.
	none := make(map[int32]bool, len(all))
	left := make([]int32, 0, len(all))
	known := make(kadm.Offsets)
	for _, p := range all {
		o, has := committed.Lookup(topic, p)
		switch {
		case has && o.Err != nil:
			found.unread = cmp.Or(found.unread, o.Err)
		case has && o.At >= 0:
			found.positions = append(found.positions, p)
			continue
		case answered:
			none[p] = true
		}
		if at, ok := early.Lookup(topic, p); ok {
			known.Add(at)
			continue
		}
		left = append(left, p)
	}
	save := func(starts kadm.Offsets) {
		found.offsets = append(found.offsets, starts.Sorted()...)
		commits := make(kadm.Offsets)
		starts.Each(func(o kadm.Offset) {
			if none[o.Partition] {
				commits.Add(o)
			}
		})
		if len(commits) == 0 {
			return
		}
		saved, err := b.retryCoordinator(ctx, func() (kadm.OffsetResponses, error) {
			resp, err := b.adm.CommitOffsets(ctx, group, commits)
			if err == nil {
				err = resp.Error()
			}
			return resp, err
		})
		found.refused = cmp.Or(found.refused, err)
		saved.Each(func(o kadm.OffsetResponse) {
			if o.Err == nil {
				found.positions = append(found.positions, o.Partition)
			}
		})
	}
	save(known)
	found.unresolved = b.startOffsets(ctx, topic, left, start, save)
	return found, nil
}

// halfOf is ctx with half the time it has left.
func halfOf(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, time.Until(deadline)/2)
}

// anyUnread reports whether the broker answered an error for the committed
// position of any of one topic's partitions.
func anyUnread(parts map[int32]kadm.OffsetResponse) bool {
	for p := range parts {
		if parts[p].Err != nil {
			return true
		}
	}
	return false
}

// retryCoordinator runs a group-coordinator round trip, retrying while the
// coordinator is not ready yet.
//
// A brand-new group's first OffsetFetch or OffsetCommit routinely arrives
// before the coordinator has loaded its partition of __consumer_offsets, and a
// real broker answers COORDINATOR_LOAD_IN_PROGRESS or COORDINATOR_NOT_AVAILABLE
// rather than doing the work. Treating that as a failure meant that the
// resolved start position was never committed, and the group then resolved
// "latest" at ASSIGNMENT time and skipped anything published while the member
// was joining. That is a message the subscription was asked to receive and did
// not, and it is what made the envelope scenario flake under a full suite's
// load while passing on its own.
//
// The bound is the context's, so a caller's own deadline ends it, and every
// caller hands it a context with the driver's own bound ([Backend.bound]):
// under a context with no deadline it would wait for ever for a coordinator
// that never finishes loading. What the coordinator last answered is returned
// then, and not that the time was up.
func (b *Backend) retryCoordinator(ctx context.Context, fn func() (kadm.OffsetResponses, error)) (kadm.OffsetResponses, error) {
	const backoff = 100 * time.Millisecond
	var last error
	for {
		resp, err := fn()
		switch {
		case err == nil:
			return resp, nil
		case ctx.Err() != nil:
			return resp, cmp.Or(last, err)
		case !coordinatorNotReady(err):
			return resp, err
		}
		last = err
		select {
		case <-ctx.Done():
			return resp, err
		case <-time.After(backoff):
		}
	}
}

// coordinatorNotReady reports whether err is the group coordinator saying "not
// yet", which is a condition to wait through rather than a failure.
func coordinatorNotReady(err error) bool {
	return errors.Is(err, kerr.CoordinatorLoadInProgress) ||
		errors.Is(err, kerr.CoordinatorNotAvailable) ||
		errors.Is(err, kerr.NotCoordinator) ||
		errors.Is(err, kerr.RebalanceInProgress)
}

// startOffsets resolves the start position into one offset per partition.
//
// Every answer is CLAMPED into the log's own range, which is not a
// convenience: an offset outside the range is a fetch error the broker answers
// with OFFSET_OUT_OF_RANGE, and Kafka's own auto.offset.reset exists precisely
// because an out-of-range position has to resolve to something. A sequence
// beyond the end resolves to the end, one below the start resolves to the
// start, and a time no record is at or after resolves to the end — which is
// what makes StartAtSequence and StartAt mean something on a topic that is
// empty or has been compacted.
//
// It hands resolved the partitions it resolves, those of each read as soon as
// they are read, and returns the failure that left the rest unresolved. A
// partition the broker answered with an error is not resolved: it used to be
// left out without a word, which read as a start that needed nothing, and for a
// start by time a failed lookup resolved to the end of the log. A read that
// failed in a way asking again can cure ([readAgain]) is asked again for the
// partitions still unresolved, every 100 ms until ctx ends: right after a topic
// is created, or while a partition elects a new leader, the broker answers
// LEADER_NOT_AVAILABLE or OFFSET_NOT_AVAILABLE for a moment, and a consumer
// opened then started at its assignment instead. What a broker last answered is
// returned once ctx has ended, and not that the time was up.
func (b *Backend) startOffsets(ctx context.Context, topic string, parts []int32, start mq.StartPosition, resolved func(kadm.Offsets)) error {
	const backoff = 100 * time.Millisecond
	var last error
	for len(parts) > 0 {
		read := make(kadm.Offsets)
		left, err := b.readStartOffsets(ctx, topic, parts, start, read)
		resolved(read)
		switch {
		case err == nil:
			return nil
		case ctx.Err() != nil:
			return cmp.Or(last, err)
		case !readAgain(err):
			return err
		}
		last, parts = err, left
		select {
		case <-ctx.Done():
			return err
		case <-time.After(backoff):
		}
	}
	return nil
}

// readStartOffsets is one read of the start position of parts. It adds each
// partition it resolves to out, and returns the partitions it did not resolve
// and why: the first failure asking again can cure, or else the first
// failure, so that one partition refused for good does not stop another being
// asked again.
//
// A listing is a request to every partition leader, and it fails when one of
// them does not answer, or a partition has none. What the others answered
// counts all the same: it used to be dropped, so one partition without a leader
// left every other one without a start. The listings are made side by side,
// because one that waits for a leader until ctx ends leaves no time for another
// after it, and a start takes both ends of the log.
func (b *Backend) readStartOffsets(ctx context.Context, topic string, parts []int32, start mq.StartPosition, out kadm.Offsets) ([]int32, error) {
	var (
		starts, ends, timed kadm.ListedOffsets
		serr, eerr, terr    error
		listings            sync.WaitGroup
	)
	listings.Go(func() { starts, serr = b.adm.ListStartOffsets(ctx, topic) })
	listings.Go(func() { ends, eerr = b.adm.ListEndOffsets(ctx, topic) })
	if start.Kind() == mq.StartKindTime {
		listings.Go(func() { timed, terr = b.adm.ListOffsetsAfterMilli(ctx, start.Time().UnixMilli(), topic) })
	}
	listings.Wait()
	var (
		left        []int32
		first, cure error
	)
	for _, p := range parts {
		lo, hi := listed(starts, serr, topic, p), listed(ends, eerr, topic, p)
		var t kadm.ListedOffset
		if start.Kind() == mq.StartKindTime {
			t = listed(timed, terr, topic, p)
		}
		if perr := cmp.Or(lo.Err, hi.Err, t.Err); perr != nil {
			left = append(left, p)
			first = cmp.Or(first, perr)
			if readAgain(perr) {
				cure = cmp.Or(cure, perr)
			}
			continue
		}
		at := hi.Offset
		epoch := hi.LeaderEpoch
		switch start.Kind() {
		case mq.StartKindEarliest:
			at, epoch = lo.Offset, lo.LeaderEpoch
		case mq.StartKindSequence:
			at = sequenceOffset(start.Sequence())
		case mq.StartKindTime:
			if t.Offset >= 0 {
				at, epoch = t.Offset, t.LeaderEpoch
			}
		case mq.StartKindLatest, mq.StartKindUnset:
		default:
		}
		at = clamp(at, lo.Offset, hi.Offset)
		out.Add(kadm.Offset{Topic: topic, Partition: p, At: at, LeaderEpoch: epoch})
	}
	return left, cmp.Or(cure, first)
}

// listed is one partition's answer in an offset listing. A partition the
// listing does not hold has the reason for it: the topic's own error, which
// kadm lists as partition -1, or err, the listing's, or errNotListed when it
// gave none.
func listed(l kadm.ListedOffsets, err error, topic string, p int32) kadm.ListedOffset {
	o, ok := l.Lookup(topic, p)
	if !ok {
		whole, _ := l.Lookup(topic, -1)
		o.Err = cmp.Or(whole.Err, err, error(errNotListed))
	}
	return o
}

// readAgain reports whether a read of the start position that failed may
// succeed if it is asked again: the broker answered with an error Kafka marks
// retriable, such as a partition with no leader yet, it listed nothing for a
// partition yet, or the request failed on its way.
//
// UNKNOWN_SERVER_ERROR is asked again as well, within the open's bound: it is
// the broker's answer for any failure it did not expect, often one that
// passes, and a read can be asked again at no cost but the wait. What the
// caller is told if it lasts the whole bound is unchanged, CodeUnknown and
// not retryable.
func readAgain(err error) bool {
	if kerr.IsRetriable(err) || errors.Is(err, errNotListed) || errors.Is(err, kerr.UnknownServerError) {
		return true
	}
	_, retryable, _ := driverkit.ClassifyNet(err, false)
	return retryable
}

// sequenceOffset is the Kafka offset a sequence start names. A sequence beyond
// the range of a Kafka offset is beyond the end of any log; converted as it
// was, it turned negative and the clamp put it at the START of the log.
func sequenceOffset(n uint64) int64 {
	if n > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(n)
}

// awaitTopic waits, until ctx ends, for the broker to report topic with its
// partitions, and returns why it did not: the last answer it got, or the
// failure of a request no retry can cure.
//
// A broker learns of a topic a moment after CreateTopics returns, and a
// loaded one can take seconds, answering UNKNOWN_TOPIC_OR_PARTITION until
// then. The request goes to the broker, not to the client's cached metadata,
// which keeps such an answer for MetadataMinAge (5 seconds by default);
// what it answers is cached for the opens and the Admin calls that follow.
func (b *Backend) awaitTopic(ctx context.Context, topic string) error {
	const backoff = 100 * time.Millisecond
	req := topicRequest(topic)
	var last error
	for {
		resp, err := req.RequestWith(ctx, b.cl)
		switch {
		case err == nil:
			if err = topicReported(resp, topic); err == nil {
				return nil
			}
		case ctx.Err() != nil:
			return cmp.Or(last, err)
		}
		last = err
		if !readAgain(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(backoff):
		}
	}
}

// lookForTopic asks the brokers for topic as they know it now, and is nil once
// one reports it. The client's own metadata can be as old as MetadataMinAge (5
// seconds by default), and a listing that follows this answers with what this
// found.
//
// A missing topic is taken for one that holds nothing yet
// ([source.startLocked]), so one broker is not believed: it may not have
// learned of the topic, and then a topic with a history would be delivered from
// its beginning. franz-go puts each request to another broker.
func (b *Backend) lookForTopic(ctx context.Context, topic string) error {
	const brokers = 3
	req := topicRequest(topic)
	var missing error
	for range brokers {
		resp, err := req.RequestWith(ctx, b.cl)
		if err != nil {
			return err
		}
		missing = topicReported(resp, topic)
		if !errors.Is(missing, kerr.UnknownTopicOrPartition) {
			return missing
		}
	}
	return missing
}

// topicRequest asks a broker for topic's metadata, and to create nothing.
func topicRequest(topic string) *kmsg.MetadataRequest {
	req := kmsg.NewPtrMetadataRequest()
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = kmsg.StringPtr(topic)
	req.Topics = append(req.Topics, rt)
	req.AllowAutoTopicCreation = false
	return req
}

// topicReported returns why resp does not report topic with its partitions,
// or nil when it does.
func topicReported(resp *kmsg.MetadataResponse, topic string) error {
	for i := range resp.Topics {
		t := &resp.Topics[i]
		if t.Topic == nil || *t.Topic != topic {
			continue
		}
		if err := kerr.ErrorForCode(t.ErrorCode); err != nil {
			return err
		}
		if len(t.Partitions) == 0 {
			return kerr.UnknownTopicOrPartition
		}
		return nil
	}
	return kerr.UnknownTopicOrPartition
}

// clamp holds an offset inside the log's own range.
func clamp(at, lo, hi int64) int64 {
	switch {
	case at < lo:
		return lo
	case at > hi:
		return hi
	default:
		return at
	}
}

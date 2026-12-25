package kafkago

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	kgo "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/protocol"
	"github.com/segmentio/kafka-go/protocol/describegroups"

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
// It returns once the client's metadata holds the topic ([Backend.awaitTopic]),
// so that a consumer opened next, or an EnsureSubscription, finds it. A broker
// learns of a topic a moment after CreateTopics returns, and a loaded one can
// take seconds; a consumer opened in that moment took the topic for one that
// does not exist yet and started at the end of the log when its reader
// started, after what the caller had published since. A caller whose own
// context ends during the wait, cancelled or past its deadline, gets that
// context's error. A topic the metadata still does not hold when the driver's
// own bound ([Config.RequestTimeout], under a caller's deadline that is later
// too, see [Backend.topicWait]) ends is an Unavailable error a retry can cure.
// The transport's own wait inside CreateTopics is bounded by the client's
// Timeout, which is Config.RequestTimeout too.
func (a *admin) EnsureTopic(ctx context.Context, spec mq.TopicSpec) error {
	name, err := Topic(a.b.cfg.TopicPrefix, spec.Name)
	if err != nil {
		return err
	}
	rctx, cancel := a.b.bound(ctx)
	defer cancel()
	wctx, wcancel := a.b.topicWait(rctx)
	defer wcancel()
	resp, err := a.b.cl.CreateTopics(rctx, &kgo.CreateTopicsRequest{
		Topics: []kgo.TopicConfig{{
			Topic:             name,
			NumPartitions:     int(a.b.cfg.Partitions),
			ReplicationFactor: int(a.b.cfg.ReplicationFactor),
		}},
	})
	if err != nil {
		return a.fail(spec.Name, err)
	}
	if terr := resp.Errors[name]; terr != nil && !errors.Is(terr, kgo.TopicAlreadyExists) {
		return a.fail(spec.Name, terr)
	}
	if _, err := a.b.awaitTopic(wctx, name); err != nil {
		// The transport's own wait inside CreateTopics ends silently with
		// the context, so a caller's context that ended there is found here.
		if cerr := ctx.Err(); cerr != nil {
			return a.fail(spec.Name, cerr)
		}
		// The topic was created, or found: the driver's bound that ended
		// while the metadata did not hold it, here or in that wait, is that.
		if errors.Is(err, kgo.UnknownTopicOrPartition) || errors.Is(err, context.DeadlineExceeded) {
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
	resp, err := a.b.cl.DeleteTopics(rctx, &kgo.DeleteTopicsRequest{Topics: []string{name}})
	if err != nil {
		return a.fail(topic, err)
	}
	if terr := resp.Errors[name]; terr != nil && !errors.Is(terr, kgo.UnknownTopicOrPartition) {
		return a.fail(topic, terr)
	}
	return nil
}

// ListTopics iterates the topics the cluster reports.
//
// Internal topics — __consumer_offsets and the transaction state log — are
// left out: they are the broker's own bookkeeping and a caller listing "the
// topics" does not mean them. So, under [Config.TopicPrefix], is every topic
// outside the prefix, the topic named the prefix itself, and a failure the
// metadata reports for either, as on the franz-go driver: the prefix is how
// two deployments share a cluster, and the other deployment's topics are not
// this one's. The failure was yielded before the prefix was checked, so
// another deployment's leader election ended this one's listing with an
// error, and the topic named the prefix was listed as "".
//
// A context that has already ended is the context's error. kafka-go's
// transport answers from its cached metadata without asking the broker, and
// it listed names on such a context.
func (a *admin) ListTopics(ctx context.Context) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		if err := ctx.Err(); err != nil {
			yield("", a.fail("", err))
			return
		}
		rctx, cancel := a.b.bound(ctx)
		defer cancel()
		resp, err := a.b.cl.Metadata(rctx, &kgo.MetadataRequest{})
		if err != nil {
			yield("", a.fail("", err))
			return
		}
		prefix := a.b.cfg.TopicPrefix
		for _, t := range resp.Topics {
			if t.Internal {
				continue
			}
			if prefix != "" && (len(t.Name) <= len(prefix) || !strings.HasPrefix(t.Name, prefix)) {
				continue
			}
			if t.Error != nil {
				if !yield("", a.fail(TopicOf(prefix, t.Name), t.Error)) {
					return
				}
				continue
			}
			if !yield(TopicOf(prefix, t.Name), nil) {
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
// The position is on the topic, so it waits for the client's metadata to
// hold the topic, as [admin.EnsureTopic] does, and a caller whose own context
// ends during the wait gets that context's error. A topic the metadata does
// not hold within the driver's own bound, [Config.RequestTimeout] under a
// caller's deadline that is later too ([Backend.topicWait]), is
// ErrTopicNotFound, naming the topic and not the subscription
// ([github.com/iqhive/iqmq.IsTopicNotFound]): there is no position to commit,
// and the subscription does not exist. A run that did not see the topic used
// to return nil having committed nothing, so everything published until the
// subscription's first consumer opened was skipped.
//
// Every other failure to save the start is returned as well. It used to be
// reported to the health and answered nil, and the caller went on without the
// position it had asked for. An error does not mean that nothing was saved:
// each partition whose start could be resolved and committed has its position,
// and a second call finishes the job.
//
// A broker that does not know the topic once the wait has seen it is
// ErrTopicNotFound too, but retryable. It says the same of a topic it has yet to
// learn of, which a later call finds, as of one deleted meanwhile, which a call
// made once the client's metadata has dropped it does not see within its wait.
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
// Unavailable and retryable ([errGroupBusy]).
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
	if _, err := a.b.awaitTopic(wctx, name); err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return a.fail(spec.Topic, cerr)
		}
		return a.fail(spec.Topic, err)
	}
	start, err := a.b.ensureGroupPosition(rctx, name, spec.Name, mq.StartLatest())
	if errors.Is(start.refused, kgo.UnknownMemberId) {
		consumed, foreign := a.b.consumed(rctx, spec.Name, name)
		unsaid := ended(rctx)
		if !unsaid {
			// Looked at again: a consumer that opened meanwhile, in another
			// process that is starting as well, has given the group its
			// positions, or the group's last member has left.
			start, err = a.b.ensureGroupPosition(rctx, name, spec.Name, mq.StartLatest())
		}
		if errors.Is(start.refused, kgo.UnknownMemberId) {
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
	if err == nil && start.held == 0 {
		err = kgo.UnknownTopicOrPartition // the metadata has dropped the topic since the wait
	}
	switch {
	case err == nil:
		return nil
	case ended(ctx):
		// Whatever it was waiting for, the caller's own context ended first.
		err = cmp.Or(ctx.Err(), context.DeadlineExceeded)
	case errors.Is(err, kgo.GroupIdNotFound):
		err = fmt.Errorf("%w: %w", errOtherGroup, err)
	case errors.Is(err, kgo.UnknownTopicOrPartition):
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
// topic's position too: that subscription restarted at its reset offset. A
// group with a position on another topic loses only this topic's offsets
// (OffsetDelete, Kafka 2.4 and later). The coordinator refuses that while a
// live member consumes this topic, and allows it while members consume only
// the others. A broker without OffsetDelete is refused as unsupported.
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
	positions, err := a.b.groupPositions(rctx, sub)
	if err != nil {
		return a.failSub(topic, sub, err)
	}
	if positionedElsewhere(positions, name) {
		return a.deleteTopicOffsets(rctx, topic, sub, name, positions[name])
	}
	resp, err := a.b.cl.DeleteGroups(rctx, &kgo.DeleteGroupsRequest{GroupIDs: []string{sub}})
	if err != nil {
		return a.failSub(topic, sub, err)
	}
	if gerr := resp.Errors[sub]; gerr != nil && !errors.Is(gerr, kgo.GroupIdNotFound) {
		return a.failSub(topic, sub, gerr)
	}
	return nil
}

// positionedElsewhere reports whether the group has a position on a topic
// other than name.
func positionedElsewhere(positions map[string][]int, name string) bool {
	for t := range positions {
		if t != name {
			return true
		}
	}
	return false
}

// deleteTopicOffsets deletes the group's committed offsets on the partitions
// of name it has them for, and nothing else of the group.
func (a *admin) deleteTopicOffsets(ctx context.Context, topic, sub, name string, parts []int) error {
	if len(parts) == 0 {
		// The group has no position on this topic, so the subscription is
		// already gone.
		return nil
	}
	supported, err := a.b.hasOffsetDelete(ctx)
	switch {
	case err != nil:
		return a.failSub(topic, sub, err)
	case !supported:
		return errNoOffsetDelete
	}
	_, err = retryCoordinator(ctx, func() (*kgo.OffsetDeleteResponse, error) {
		resp, err := a.b.cl.OffsetDelete(ctx, &kgo.OffsetDeleteRequest{
			GroupID: sub,
			Topics:  map[string][]int{name: parts},
		})
		if err != nil {
			return resp, err
		}
		if resp.Error != nil {
			return resp, resp.Error
		}
		for _, p := range resp.Topics[name] {
			if p.Error != nil {
				return resp, p.Error
			}
		}
		return resp, nil
	})
	if err != nil && !errors.Is(err, kgo.GroupIdNotFound) {
		return a.failSub(topic, sub, err)
	}
	return nil
}

// hasOffsetDelete reports whether the cluster's broker lists OffsetDelete,
// which Kafka added in 2.4.
//
// It is asked because kafka-go does not check a request against the versions
// a broker advertised: it sends version zero of a key the broker does not
// know, and such a broker closes the connection, which reads as a link
// failure worth retrying rather than as a feature the cluster lacks.
//
// It asks whichever broker kafka-go sends ApiVersions to, not the group's
// coordinator, so in a cluster part-way through an upgrade from a version
// before 2.4 the answer can be yes while the coordinator lacks OffsetDelete.
// The deletion then fails as that dropped connection, CodeUnavailable and
// retryable, and still deletes nothing.
func (b *Backend) hasOffsetDelete(ctx context.Context) (bool, error) {
	resp, err := b.cl.ApiVersions(ctx, &kgo.ApiVersionsRequest{})
	if err != nil {
		return false, err
	}
	if resp.Error != nil {
		return false, resp.Error
	}
	for _, k := range resp.ApiKeys {
		if k.ApiKey == int(protocol.OffsetDelete) {
			return true, nil
		}
	}
	return false, nil
}

// groupPositions lists, by topic, the partitions a group has a committed
// offset for. A group that does not exist has none. A partition whose
// committed offset the answer carries an error for is that error: it was read
// as no position, so a Purge answered NotFound for a read that failed, and a
// DeleteSubscription could take a position on another topic for none.
func (b *Backend) groupPositions(ctx context.Context, group string) (map[string][]int, error) {
	// No topics asks for every topic the group has committed to.
	resp, err := retryCoordinator(ctx, func() (*kgo.OffsetFetchResponse, error) {
		r, err := b.cl.OffsetFetch(ctx, &kgo.OffsetFetchRequest{GroupID: group})
		if err == nil && r != nil && r.Error != nil {
			err = r.Error
		}
		return r, err
	})
	switch {
	case errors.Is(err, kgo.GroupIdNotFound):
		return map[string][]int{}, nil
	case err != nil:
		return nil, err
	}
	out := make(map[string][]int, len(resp.Topics))
	for t, parts := range resp.Topics {
		for _, p := range parts {
			if p.Error != nil {
				return nil, p.Error
			}
			if p.CommittedOffset >= 0 {
				out[t] = append(out[t], p.Partition)
			}
		}
	}
	return out, nil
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
// a partition added while no consumer ran among them.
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
	parts, err := a.b.partitionsOf(rctx, name)
	if err != nil {
		return a.failSub(topic, sub, err)
	}
	if len(parts) == 0 {
		return nil
	}
	positions, err := a.b.groupPositions(rctx, sub)
	if err != nil {
		return a.failSub(topic, sub, err)
	}
	if len(positions[name]) == 0 {
		return a.failSub(topic, sub, errNoPosition)
	}
	bounds, err := a.b.logBounds(rctx, name, parts)
	if err != nil {
		return a.failSub(topic, sub, err)
	}
	commits := make([]kgo.OffsetCommit, 0, len(bounds))
	for _, p := range parts {
		lb, ok := bounds[p]
		if !ok {
			continue
		}
		commits = append(commits, kgo.OffsetCommit{Partition: p, Offset: lb.last})
	}
	if len(commits) == 0 {
		return nil
	}
	if err := a.b.commitForGroup(rctx, sub, name, commits); err != nil {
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
// A consumer group spans topics, so a subscription name can have a position
// on one topic and none on another, and for a topic it has no position on
// every figure is unknown. A group the broker answers GROUP_ID_NOT_FOUND for
// is CodeNotFound naming the subscription
// ([github.com/iqhive/iqmq.IsSubscriptionNotFound]), as Purge answers it; it
// used to be CodeUnknown.
//
// It is two round trips where franz-go's kadm offers one `Lag` call: kafka-go
// has no lag helper, so the end offsets and the committed offsets are fetched
// and subtracted here.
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
	parts, err := a.b.partitionsOf(rctx, name)
	if err != nil {
		return mq.QueueStats{}, a.failSub(topic, sub, err)
	}
	if len(parts) == 0 {
		return mq.QueueStats{}, nil
	}
	bounds, err := a.b.logBounds(rctx, name, parts)
	if err != nil {
		return mq.QueueStats{}, a.failSub(topic, sub, err)
	}
	committed, err := a.b.committedOffsets(rctx, sub, name, parts)
	if err != nil {
		return mq.QueueStats{}, a.failSub(topic, sub, err)
	}
	var total int64
	seen, positioned := false, false
	for _, p := range parts {
		lb, ok := bounds[p]
		if !ok {
			continue
		}
		pos, has := committed[p]
		at := pos.at
		switch {
		case pos.err != nil:
			return mq.QueueStats{}, a.failSub(topic, sub, pos.err)
		case !has || at < 0:
			// The group has no position for this partition, so it has
			// consumed nothing of it: the whole log is its backlog.
			at = lb.first
		default:
			positioned = true
		}
		seen = true
		if lag := lb.last - at; lag > 0 {
			total += lag
		}
	}
	if !seen || !positioned {
		// A group with no position on any partition of the topic has never
		// consumed it, and the log is not what it would consume either: one
		// opened at the default start begins at the end. Every figure is
		// unknown, as on the franz-go driver.
		return mq.QueueStats{}, nil
	}
	return mq.QueueStats{
		Depth: mq.Limit[int64]{Value: total, Known: true},
		Lag:   mq.Limit[int64]{Value: total, Known: true},
		// InFlight stays unknown: the broker does not know how many delivered
		// records a consumer has not settled.
	}, nil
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
	if errors.Is(err, kgo.UnknownTopicOrPartition) {
		sub = ""
	}
	return b.errs.Map(op, topic, sub, err)
}

// logBound is one partition's log range, or err, why the broker would not
// give it.
type logBound struct {
	first, last int64
	err         error
}

// timeOffset is one partition's first offset at or after a time, -1 when no
// record is, or err, why the broker would not give it.
type timeOffset struct {
	at  int64
	err error
}

// awaitTopic waits, until ctx ends, for the client's metadata to hold topic,
// and lists its partitions, or returns why it did not:
// UNKNOWN_TOPIC_OR_PARTITION while it does not, or the failure of a request no
// retry can cure.
//
// The metadata is kafka-go's transport's, read again every
// [Config.MetadataTTL] and once after every CreateTopics. A broker learns of
// a topic a moment after CreateTopics returns, and a loaded one can take
// seconds: the transport waits for a topic it created only until ctx ends,
// and not at all for one CreateTopics answers already exists. The opens and
// the Admin calls that follow read the same metadata.
func (b *Backend) awaitTopic(ctx context.Context, name string) ([]int, error) {
	const backoff = 100 * time.Millisecond
	var last error
	for {
		parts, err := b.partitionsOf(ctx, name)
		switch {
		case err == nil && len(parts) > 0:
			return parts, nil
		case err == nil:
			err = kgo.UnknownTopicOrPartition
		case ctx.Err() != nil:
			return nil, cmp.Or(last, err)
		}
		last = err
		if !readAgain(err) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(backoff):
		}
	}
}

// findTopic lists the partitions of a topic the client's metadata does not
// hold, once it does. It is UNKNOWN_TOPIC_OR_PARTITION at once for a topic that
// does not exist, and any other error is why nobody could say whether it does,
// or why the topic cannot be used yet.
func (b *Backend) findTopic(ctx context.Context, name string) ([]int, error) {
	if err := b.askForTopic(ctx, name); err != nil {
		return nil, err
	}
	wctx, cancel := b.topicWait(ctx)
	defer cancel()
	parts, err := b.awaitTopic(wctx, name)
	if errors.Is(err, kgo.UnknownTopicOrPartition) {
		err = errTopicNotVisible
	}
	return parts, err
}

// askForTopic asks up to three brokers for topic by name, and is nil once one
// of them has it. Otherwise it is UNKNOWN_TOPIC_OR_PARTITION when one of them
// says so, and what the last of them answered, or why it could not be asked,
// when none does.
//
// The client's metadata cannot tell. It is one broker's list of the topics the
// client may describe, up to a [Config.MetadataTTL] old, so a topic created
// since, one that broker has not learned of and one the client may not describe
// are missing from it too. A topic that does not exist holds nothing, and is
// read from its beginning once it appears ([source.startLocked]). Each of the
// others can have a history, which would be delivered.
func (b *Backend) askForTopic(ctx context.Context, name string) error {
	const most = 3
	known, err := b.cl.Metadata(ctx, &kgo.MetadataRequest{Topics: []string{name}})
	if err != nil {
		return err
	}
	brokers := known.Brokers[:min(most, len(known.Brokers))]
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan error, len(brokers))
	for _, at := range brokers {
		go func() { answers <- b.askBroker(ctx, at, name) }()
	}
	var missing error
	other := error(kgo.BrokerNotAvailable)
	for range brokers {
		switch err := <-answers; {
		case err == nil:
			return nil
		case errors.Is(err, kgo.UnknownTopicOrPartition):
			missing = err
		default:
			other = err
		}
	}
	return cmp.Or(missing, other)
}

// askBroker is what one broker answers when it is asked for topic by name, and
// nil when it has it.
//
// It asks through a transport of its own, because the client's answers from the
// metadata it read last, and kafka-go's other way to ask by name,
// [kgo.Conn.ReadPartitions], has the broker create the topic. A broker that
// hangs is given up after dialPerAddress for the connection and as long again
// for the answer.
func (b *Backend) askBroker(ctx context.Context, at kgo.Broker, name string) error {
	tr := transportFor(b.cfg, b.dialer.SASLMechanism, b.links)
	defer tr.CloseIdleConnections()
	tr.MetadataTopics = []string{name}
	tr.DialTimeout, tr.MetadataTTL = dialPerAddress, dialPerAddress
	cl := kgo.Client{Addr: kgo.TCP(net.JoinHostPort(at.Host, strconv.Itoa(at.Port))), Transport: tr}
	resp, err := cl.Metadata(ctx, &kgo.MetadataRequest{Topics: []string{name}})
	if err != nil {
		return err
	}
	return resp.Topics[0].Error // the one topic asked for
}

// partitionsOf lists the ids of the partitions the client's metadata holds of
// a topic, and none when it does not hold the topic ([Backend.askForTopic]).
func (b *Backend) partitionsOf(ctx context.Context, name string) ([]int, error) {
	resp, err := b.cl.Metadata(ctx, &kgo.MetadataRequest{Topics: []string{name}})
	if err != nil {
		return nil, err
	}
	for _, t := range resp.Topics {
		if t.Name != name {
			continue
		}
		if t.Error != nil {
			if errors.Is(t.Error, kgo.UnknownTopicOrPartition) {
				return nil, nil
			}
			return nil, t.Error
		}
		parts := make([]int, 0, len(t.Partitions))
		// Indexed rather than ranged by value: a kafka-go Partition carries
		// its leader, its replicas and its isr, which is 160 bytes a
		// partition and nothing this loop reads.
		for i := range t.Partitions {
			parts = append(parts, t.Partitions[i].ID)
		}
		return parts, nil
	}
	return nil, nil
}

// logBounds reads the first and last offset of every named partition.
//
// The two are asked for in ONE call and the timestamp lookup in another, which
// is not fussiness: kafka-go merges a ListOffsets response by matching the
// RESPONSE's timestamp against the FirstOffset and LastOffset sentinels, and a
// timestamp query that matches no record answers timestamp -1 — which is the
// LastOffset sentinel. Asking for both in one request therefore lets a missing
// timestamp overwrite the partition's real end offset with -1.
//
// A partition whose bounds the broker would not give is a failure and not an
// absence: dropping it quietly hands the caller a partial answer it cannot
// tell from a whole one. The error is the first such partition's, and the map
// holds every partition's answer, its failure included, for the one caller
// that can use part of an answer ([Backend.readStartOffsets]).
func (b *Backend) logBounds(ctx context.Context, name string, parts []int) (map[int]logBound, error) {
	reqs := make([]kgo.OffsetRequest, 0, 2*len(parts))
	for _, p := range parts {
		reqs = append(reqs, kgo.FirstOffsetOf(p), kgo.LastOffsetOf(p))
	}
	resp, err := b.cl.ListOffsets(ctx, &kgo.ListOffsetsRequest{
		Topics: map[string][]kgo.OffsetRequest{name: reqs},
	})
	if err != nil {
		return nil, err
	}
	out := make(map[int]logBound, len(parts))
	var first error
	for _, po := range resp.Topics[name] {
		if po.Error != nil {
			first = cmp.Or(first, po.Error)
			out[po.Partition] = logBound{err: po.Error}
			continue
		}
		out[po.Partition] = logBound{first: po.FirstOffset, last: po.LastOffset}
	}
	return out, first
}

// offsetsAt reads the first offset at or after t for every named partition.
// Like [Backend.logBounds], it returns the first partition's failure with
// every partition's answer.
func (b *Backend) offsetsAt(ctx context.Context, name string, parts []int, t time.Time) (map[int]timeOffset, error) {
	reqs := make([]kgo.OffsetRequest, 0, len(parts))
	for _, p := range parts {
		reqs = append(reqs, kgo.TimeOffsetOf(p, t))
	}
	resp, err := b.cl.ListOffsets(ctx, &kgo.ListOffsetsRequest{
		Topics: map[string][]kgo.OffsetRequest{name: reqs},
	})
	if err != nil {
		return nil, err
	}
	out := make(map[int]timeOffset, len(parts))
	var first error
	for _, po := range resp.Topics[name] {
		if po.Error != nil {
			first = cmp.Or(first, po.Error)
			out[po.Partition] = timeOffset{err: po.Error}
			continue
		}
		// kafka-go keys the answer by offset, so the offset is the map's key
		// and there is at most one: a ListOffsets by timestamp returns the
		// first record at or after it.
		best := int64(-1)
		for off := range po.Offsets {
			if off >= 0 && (best < 0 || off < best) {
				best = off
			}
		}
		out[po.Partition] = timeOffset{at: best}
	}
	return out, first
}

// groupOffset is a group's committed position on one partition, negative when
// it has none, or err, why the broker would not give it.
type groupOffset struct {
	at  int64
	err error
}

// anyUnread reports whether the broker answered an error for any of these
// positions.
func anyUnread(positions map[int]groupOffset) bool {
	for _, pos := range positions {
		if pos.err != nil {
			return true
		}
	}
	return false
}

// committedOffsets reads a group's committed position for every named
// partition. A partition whose committed offset the answer carries an error
// for keeps that error: it used to be left out, which reads as no position.
func (b *Backend) committedOffsets(ctx context.Context, group, name string, parts []int) (map[int]groupOffset, error) {
	resp, err := retryCoordinator(ctx, func() (*kgo.OffsetFetchResponse, error) {
		r, err := b.cl.OffsetFetch(ctx, &kgo.OffsetFetchRequest{
			GroupID: group,
			Topics:  map[string][]int{name: parts},
		})
		if err == nil && r != nil && r.Error != nil {
			err = r.Error
		}
		return r, err
	})
	if err != nil {
		return nil, err
	}
	out := make(map[int]groupOffset, len(parts))
	for _, p := range resp.Topics[name] {
		out[p.Partition] = groupOffset{at: p.CommittedOffset, err: p.Error}
	}
	return out, nil
}

// commitForGroup commits offsets on behalf of a group with no live member.
//
// GenerationID -1 with an empty member id is the protocol's "simple consumer"
// commit, which is how `kafka-consumer-groups --reset-offsets` moves a group's
// position and the only way to give a group a position before it has ever had
// a member. A coordinator refuses it for a group that DOES have live members,
// which is the correct answer and the caller's to see.
func (b *Backend) commitForGroup(ctx context.Context, group, name string, commits []kgo.OffsetCommit) error {
	_, err := retryCoordinator(ctx, func() (*kgo.OffsetCommitResponse, error) {
		resp, err := b.cl.OffsetCommit(ctx, &kgo.OffsetCommitRequest{
			GroupID:      group,
			GenerationID: -1,
			MemberID:     "",
			Topics:       map[string][]kgo.OffsetCommit{name: commits},
		})
		if err != nil {
			return resp, err
		}
		for _, p := range resp.Topics[name] {
			if p.Error != nil {
				return resp, p.Error
			}
		}
		return resp, nil
	})
	return err
}

// consumed reports whether a connected member of the group consumes the topic,
// or whether the group is foreign: one of another type, such as Kafka
// Connect's, which no consumer can join.
//
// The coordinator always tells the group's type, and what the members consume
// only while the group is stable: during a rebalance it lists them without
// their topics. So a group of consumers that is neither stable nor gone is asked
// about again, until ctx ends, and so is a group whose coordinator could not
// answer yet. It reports neither when nobody can say: ctx ended first, the
// coordinator refuses the question, or the group is one of the newer consumer
// protocol (KIP-848), which it describes to this client as a dead one.
func (b *Backend) consumed(ctx context.Context, group, name string) (consumed, foreign bool) {
	const backoff = 100 * time.Millisecond
	for {
		g, err := retryCoordinator(ctx, func() (describegroups.ResponseGroup, error) { return b.describeGroup(ctx, group) })
		switch {
		case err != nil:
			if !readAgain(err) {
				return false, false
			}
		case g.GroupState == "Empty", g.GroupState == "Dead":
			return false, false
		case g.ProtocolType != "consumer":
			return false, true
		case g.GroupState == "Stable":
			return slices.ContainsFunc(g.Members, func(m describegroups.ResponseGroupMember) bool {
				return subscribes(m.MemberMetadata, name)
			}), false
		}
		select {
		case <-ctx.Done():
			return false, false
		case <-time.After(backoff):
		}
	}
}

// subscribes reports whether the consumer that joined its group with this
// metadata consumes the topic, and is false when the metadata cannot be read.
//
// Every version of the metadata begins with version 0's: the version (int16),
// how many topics there are (int32), and for each its length (int16) and its
// name, all big endian.
//
// The metadata is whatever bytes the member sent, and the coordinator checks
// none of them. So it is read here by hand, with every length checked against
// the bytes that are left. kafka-go's own decoder makes room for as many topics
// as the bytes say there are before it reads the first: JSON text asked it for
// 28 GB, and the process that had called EnsureSubscription died.
func subscribes(metadata []byte, topic string) bool {
	if len(metadata) < 6 {
		return false
	}
	left, rest := int32(binary.BigEndian.Uint32(metadata[2:])), metadata[6:]
	found := false
	for ; left > 0; left-- {
		if len(rest) < 2 {
			return false
		}
		size := int(int16(binary.BigEndian.Uint16(rest)))
		rest = rest[2:]
		if size < 0 || size > len(rest) {
			return false
		}
		found = found || string(rest[:size]) == topic
		rest = rest[size:]
	}
	return found
}

// describeGroup is the coordinator's description of one group.
//
// [kgo.Client.DescribeGroups] cannot give it: it reads each member's metadata
// as version 0 or 1, and fails on the versions 2 and 3 that the Java client and
// franz-go send, so one such member hid the whole group.
func (b *Backend) describeGroup(ctx context.Context, group string) (describegroups.ResponseGroup, error) {
	m, err := b.roundTrip(ctx, &describegroups.Request{Groups: []string{group}})
	if err != nil {
		return describegroups.ResponseGroup{}, err
	}
	resp, ok := m.(*describegroups.Response)
	if !ok || len(resp.Groups) == 0 {
		return describegroups.ResponseGroup{}, kgo.Unknown
	}
	g := resp.Groups[0] // the one group asked for
	if g.ErrorCode != 0 {
		return g, kgo.Error(g.ErrorCode)
	}
	return g, nil
}

// groupStart is what [Backend.ensureGroupPosition] found of a subscription's
// start position, and what kept it from being saved.
type groupStart struct {
	// held is how many partitions the topic has: none when it does not exist,
	// and -1 when nobody could say whether it does.
	held int
	// positions are those the group has on them: the ones it was found to have
	// and the starts that were committed.
	positions []kgo.OffsetCommit
	// offsets are the starts resolved for the other partitions: those whose
	// position could not be read, and those of a commit that failed, if only
	// for one of them.
	offsets []kgo.OffsetCommit
	// refused is why the group's coordinator did not take the commit of a
	// start, unread is why a position the group may have could not be read, and
	// unresolved is why a start could not be, or why nobody could say whether
	// the topic exists. Each is the first failure of its kind, unmapped, and
	// nil when there was none.
	refused, unread, unresolved error
}

// failure is why not every partition of the topic has a position, and nil when
// each has one or the topic does not exist.
func (s groupStart) failure() error { return cmp.Or(s.refused, s.unread, s.unresolved) }

// ensureGroupPosition commits the resolved start position for every partition
// of the topic that the group has no committed offset for.
//
// It is what makes a Kafka subscription durable from the moment it exists
// rather than from the moment it first consumes something. Without it, a
// consumer that was opened, published to and closed without consuming anything
// would resume at the END of the topic and skip everything published while it
// was gone — which is what FeatureDurableSubscriptions promises does not
// happen.
//
// On THIS client it does a second job the franz-go driver does not need it
// for: kafka-go's group start offset is FirstOffset or LastOffset and nothing
// else, so a start position by TIME or by SEQUENCE has no expression in the
// group configuration at all and this commit is the only place it can be
// honoured.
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
// The offsets it returns are those it RESOLVED and did not commit, and the
// source starts there if the group has no position on the partition once it has
// assigned it (see [source.startLocked]). A refused commit used to be taken
// to mean "the group is live, so it already has a position", which does not
// follow: a Kafka group spans topics and a portable subscription does not, so
// the same subscription name on a second topic joins a live group that has
// never committed anything for that topic. The partition then started at
// LastOffset resolved at ASSIGNMENT, skipping everything published while the
// member joined -- and a start by time or by sequence, which this commit is the
// only expression of, was lost outright.
//
// A position it could not read is the same loss by another road, so a read
// that fails is not taken for an answer. The group's committed positions that
// could not be read leave the start position to be read for every partition,
// and kept but not committed: a commit could move a position the group
// already has, and the source applies a kept position only to a partition
// that turns out to have none. An answer with an error for one partition says
// the same of that partition alone. A partition whose start could not be read
// starts at the group's StartOffset when its reader starts (see
// [Backend.startOffsets] for what is asked again first).
//
// A topic that does not exist has nothing to resolve a start against. It is not
// waited for, so that its consumer opens at once. One that a broker has and the
// client's metadata does not hold yet is ([Backend.findTopic]).
func (b *Backend) ensureGroupPosition(ctx context.Context, name, group string, start mq.StartPosition) (groupStart, error) {
	parts, err := b.partitionsOf(ctx, name)
	if err != nil {
		return groupStart{}, err
	}
	if len(parts) == 0 {
		parts, err = b.findTopic(ctx, name)
		switch {
		case errors.Is(err, kgo.UnknownTopicOrPartition):
			return groupStart{}, nil
		case err != nil:
			return groupStart{held: -1, unresolved: err}, nil
		}
	}
	// One read of every partition's start comes first, asked once and
	// reported nowhere. The group's read can wait out the whole bound for a
	// coordinator that is still loading, and a start read made after it ran
	// on an ended context and kept nothing. It is not asked again here, so
	// that a group with a position for every partition opens at once even
	// while a partition cannot be read.
	early, _, _ := b.readStartOffsets(ctx, name, parts, start)
	committed, err := b.committedOffsets(ctx, group, name, parts)
	if anyUnread(committed) {
		// Asked once more, because a partition left unread that has no
		// position keeps its start only until this source closes.
		if again, aerr := b.committedOffsets(ctx, group, name, parts); aerr == nil {
			committed = again
		}
	}
	found := groupStart{held: len(parts)}
	answered := err == nil || errors.Is(err, kgo.GroupIdNotFound)
	if !answered {
		found.unread, committed = err, nil
	}
	// none are the partitions the group was found to have no position on, and
	// want are those and the ones whose position could not be read.
	want := make([]int, 0, len(parts))
	none := make(map[int]bool, len(parts))
	for _, p := range parts {
		pos, has := committed[p]
		switch {
		case pos.err != nil:
			found.unread = cmp.Or(found.unread, pos.err)
		case has && pos.at >= 0:
			found.positions = append(found.positions, kgo.OffsetCommit{Partition: p, Offset: pos.at})
			continue
		case answered:
			none[p] = true
		}
		want = append(want, p)
	}
	found.unresolved = b.startOffsets(ctx, name, want, start, early, func(starts []kgo.OffsetCommit) {
		var commits []kgo.OffsetCommit
		for _, c := range starts {
			if none[c.Partition] {
				commits = append(commits, c)
			} else {
				found.offsets = append(found.offsets, c)
			}
		}
		if len(commits) == 0 {
			return
		}
		if err := b.commitForGroup(ctx, group, name, commits); err != nil {
			found.refused = cmp.Or(found.refused, err)
			found.offsets = append(found.offsets, commits...)
			return
		}
		found.positions = append(found.positions, commits...)
	})
	return found, nil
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
// they are read, and returns the failure that left the rest unresolved: one
// partition the broker would not give bounds for used to leave every partition
// unresolved, and for a start by time a failed lookup resolved to the end of
// the log. A partition early already holds is taken from it, and the rest are
// read. A read that failed in a way asking again can cure ([readAgain]) is
// asked again for the partitions still unresolved, every 100 ms until ctx ends:
// right after a topic is created, or while a partition elects a new leader, the
// broker answers LEADER_NOT_AVAILABLE or OFFSET_NOT_AVAILABLE for a moment, and
// a consumer opened then started at its assignment instead.
func (b *Backend) startOffsets(ctx context.Context, name string, parts []int, start mq.StartPosition, early []kgo.OffsetCommit, resolved func([]kgo.OffsetCommit)) error {
	const backoff = 100 * time.Millisecond
	got := make([]kgo.OffsetCommit, 0, len(parts))
	left := make([]int, 0, len(parts))
	for _, p := range parts {
		if i := slices.IndexFunc(early, func(c kgo.OffsetCommit) bool { return c.Partition == p }); i >= 0 {
			got = append(got, early[i])
			continue
		}
		left = append(left, p)
	}
	if len(got) > 0 {
		resolved(got)
	}
	var last error
	for len(left) > 0 {
		var err error
		if got, left, err = b.readStartOffsets(ctx, name, left, start); len(got) > 0 {
			resolved(got)
		}
		switch {
		case err == nil:
			return nil
		case ended(ctx):
			return cmp.Or(last, err)
		case !readAgain(err):
			return err
		}
		last = err
		select {
		case <-ctx.Done():
			return err
		case <-time.After(backoff):
		}
	}
	return nil
}

// readStartOffsets is one read of the start position of parts. It returns the
// partitions it resolved, the partitions it did not, and why: the first
// failure asking again can cure, or else the first failure, so that one
// partition refused for good does not stop another being asked again.
func (b *Backend) readStartOffsets(ctx context.Context, name string, parts []int, start mq.StartPosition) ([]kgo.OffsetCommit, []int, error) {
	bounds, err := b.logBounds(ctx, name, parts)
	if bounds == nil {
		return nil, parts, err
	}
	var timed map[int]timeOffset
	if start.Kind() == mq.StartKindTime {
		var terr error
		if timed, terr = b.offsetsAt(ctx, name, parts, start.Time()); timed == nil {
			return nil, parts, terr
		}
	}
	out := make([]kgo.OffsetCommit, 0, len(parts))
	var (
		left        []int
		first, cure error
	)
	for _, p := range parts {
		lb, ok := bounds[p]
		t, timeOK := timed[p]
		perr := lb.err
		switch {
		case perr != nil:
		case start.Kind() == mq.StartKindTime && timeOK && t.err != nil:
			perr = t.err
		case !ok || lb.first < 0 || lb.last < 0 || (start.Kind() == mq.StartKindTime && !timeOK):
			perr = errNoLogBounds
		}
		if perr != nil {
			left = append(left, p)
			first = cmp.Or(first, perr)
			if readAgain(perr) {
				cure = cmp.Or(cure, perr)
			}
			continue
		}
		at := lb.last
		switch start.Kind() {
		case mq.StartKindEarliest:
			at = lb.first
		case mq.StartKindSequence:
			// The specification bounds a sequence to the log, and clamp below enforces it.
			at = sequenceOffset(start.Sequence())
		case mq.StartKindTime:
			if t.at >= 0 {
				at = t.at
			}
		case mq.StartKindLatest, mq.StartKindUnset:
		default:
		}
		out = append(out, kgo.OffsetCommit{Partition: p, Offset: clamp(at, lb.first, lb.last)})
	}
	return out, left, cmp.Or(cure, first)
}

// readAgain reports whether a read of the start position that failed may
// succeed if it is asked again: the broker answered with an error Kafka marks
// retriable, such as a partition with no leader yet, it gave no bounds for a
// partition yet, or the request failed on its way. A protocol error is judged
// by its code alone, because [kgo.Error] is also a net.Error, which
// [driverkit.ClassifyNet] reads as a transport failure.
//
// UNKNOWN (-1) is asked again as well, within the open's bound. It is the
// broker's answer for any failure it did not expect, often one that passes,
// and it is also how kafka-go reports a request it lost on its way to one
// partition leader when the requests to the others got through: its
// ListOffsets merge gives that leader's partitions -1. What the caller is
// told if it lasts the whole bound is unchanged, CodeUnknown and not
// retryable.
func readAgain(err error) bool {
	if errors.Is(err, errNoLogBounds) {
		return true
	}
	if e, ok := errors.AsType[kgo.Error](err); ok {
		return e.Temporary() || e == kgo.Unknown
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

// retryCoordinator runs a group-coordinator round trip, retrying while the
// coordinator is not ready yet.
//
// A brand-new group's first OffsetFetch or OffsetCommit routinely arrives
// before the coordinator has loaded its partition of __consumer_offsets, and a
// real broker answers COORDINATOR_LOAD_IN_PROGRESS or
// COORDINATOR_NOT_AVAILABLE rather than doing the work. Treating that as a
// failure means the resolved start position is never committed, and the group
// then falls back to its StartOffset — which resolves "latest" at ASSIGNMENT
// time and therefore skips anything published while the member was joining.
// That is a message the subscription was asked to receive and did not, and it
// is what made the franz-go driver envelope scenario flake under a
// full suite's load while passing on its own.
//
// The bound is the context's, so a caller's own deadline ends it. What the
// coordinator last answered is returned then, and not that the time was up.
func retryCoordinator[T any](ctx context.Context, fn func() (T, error)) (T, error) {
	const backoff = 100 * time.Millisecond
	var last error
	for {
		resp, err := fn()
		switch {
		case err == nil:
			return resp, nil
		case ended(ctx):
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

// ended reports whether ctx is over: it has ended, or its deadline has passed
// and it is about to. The transport gives its connections ctx's deadline as
// well, and a request can be told of it first.
func ended(ctx context.Context) bool {
	deadline, bounded := ctx.Deadline()
	return ctx.Err() != nil || bounded && !time.Now().Before(deadline)
}

// coordinatorNotReady reports whether err is the group coordinator saying "not
// yet", which is a condition to wait through rather than a failure.
func coordinatorNotReady(err error) bool {
	return errors.Is(err, kgo.GroupLoadInProgress) ||
		errors.Is(err, kgo.GroupCoordinatorNotAvailable) ||
		errors.Is(err, kgo.NotCoordinatorForGroup) ||
		errors.Is(err, kgo.RebalanceInProgress)
}

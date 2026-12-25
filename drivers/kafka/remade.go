package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	mq "github.com/iqhive/iqmq"
)

// producer is a client the backend produces through, and what it knows of the
// topics that were deleted and made again under it.
//
// franz-go knows a topic by its ID. Once its metadata shows another ID it has
// given the topic up: it fails the records it holds for the topic, and refuses
// every later one with UNKNOWN_TOPIC_ID until the topic is purged from the
// client. The driver never purged it, so a publisher whose topic was deleted and
// made again failed every publication for as long as its client was open, with
// the health Ready.
//
// The driver purges it now ([producer.renew]), and the publication after that
// works. A purge can do harm in two ways, which most of this file is about:
//
//   - It fails every record the client holds for the topic, whichever publisher
//     or nack it is from. The client holds none for a topic it has given up, so
//     the driver makes certain of that first ([producer.hasGivenUp]).
//   - It numbers the records of every partition from zero again, under the same
//     producer ID and epoch. A broker that takes records by the name of their
//     topic, as every one before Kafka 4.1 does, may have stored some in the new
//     topic before franz-go learned of it. It takes a batch with the numbers of
//     one of those for the same batch sent twice, and answers it with that one's
//     offset and success, without storing it. So an offset from below where the
//     partition ended before the purge is no success ([producer.stored]).
//     franz-go moves to another epoch itself when a batch it wrote had no answer
//     yet, so every record that this can happen with was acknowledged, and lies
//     below that end.
type producer struct {
	b  *Backend
	cl *kgo.Client
	// hooked is whether franz-go tells the driver which records it takes into a
	// batch ([clientHooks.OnProduceRecordPartitioned]). It does on a client the
	// driver built, and not on one the caller built.
	hooked bool
	// numbered is whether the client numbers its records, which is what a broker
	// tells a batch sent twice by.
	numbered bool

	// any is whether remade holds a topic, so that a publication pays one load
	// for all of this while none does.
	any atomic.Bool

	// mu guards the rest.
	mu     sync.Mutex
	remade map[string]*remadeTopic

	// renewals are the goroutines at work on the topics. life ends when the
	// backend closes, and stopped keeps another from starting.
	renewals sync.WaitGroup
	stopped  bool
	life     context.Context
	end      context.CancelFunc
}

// remadeTopic is a topic that has failed a record with UNKNOWN_TOPIC_ID.
type remadeTopic struct {
	// like is a copy of that record, which [producer.hasGivenUp] asks with.
	like *kgo.Record
	// renewing is whether a goroutine is at work on the topic.
	renewing bool
	// givenUp is whether franz-go is known to refuse every record of the topic.
	givenUp bool
	// unsure are the publishers that had a record failed before that was known.
	unsure []*sink
	// ends is where a partition ended before the purge, for each that held
	// records then and has had none stored since.
	ends map[int32]int64
}

// newProducer returns cl as the backend produces through it.
func (b *Backend) newProducer(cl *kgo.Client) *producer {
	hooks, _ := cl.OptValue(kgo.WithHooks).([]kgo.Hook)
	unnumbered, _ := cl.OptValue(kgo.DisableIdempotentWrite).(bool)
	p := &producer{b: b, cl: cl, numbered: !unnumbered, remade: map[string]*remadeTopic{}}
	p.hooked = slices.ContainsFunc(hooks, func(h kgo.Hook) bool {
		_, ours := h.(*clientHooks)
		return ours
	})
	p.life, p.end = context.WithCancel(context.Background())
	return p
}

// answer is what a record's promise makes of franz-go's answer for it. s is the
// publisher it came through, and nil for a nack's move.
func (p *producer) answer(s *sink, rec *kgo.Record, err error) error {
	switch {
	case errors.Is(err, kerr.UnknownTopicID):
		return p.failed(s, rec, err)
	case err == nil && p.any.Load():
		err = p.stored(rec)
	}
	if err == nil && s != nil {
		p.b.recovered(&s.path)
	}
	return err
}

// refuse answers a publication to topic without handing it to franz-go, when
// franz-go is known to refuse it, and is nil otherwise. It has another go at
// the topic when the last one did not get as far as the purge.
func (p *producer) refuse(s *sink, topic string) error {
	if !p.any.Load() {
		return nil
	}
	p.mu.Lock()
	t := p.remade[topic]
	refused := t != nil && t.givenUp
	if refused {
		p.renewLocked(topic, t)
	}
	p.mu.Unlock()
	if !refused {
		return nil
	}
	p.report(s)
	return p.madeAgain()
}

// madeAgain is the answer for a record that franz-go refused, because its topic
// was made again, or that it would refuse.
func (p *producer) madeAgain() error {
	if transactional(p.cl) {
		return fmt.Errorf("%w: %w", errTopicMadeAgainTx, kerr.UnknownTopicID)
	}
	return fmt.Errorf("%w: %w", errTopicMadeAgain, kerr.UnknownTopicID)
}

// failed takes note of a record that franz-go failed with UNKNOWN_TOPIC_ID.
//
// franz-go does that to a record of a topic it has given up, whether it held the
// record or refused it. It also does it to one whose broker gave that answer too
// many times, as a broker does that has yet to learn of a new topic, or whose
// topic was deleted and not made again. Only a record it is known to have refused
// was certainly not stored, and only that says at once that the topic was made
// again.
func (p *producer) failed(s *sink, rec *kgo.Record, err error) error {
	refused := neverBatched(rec)
	if transactional(p.cl) {
		// A purge would take the topic from under the transaction that is
		// open, and nothing here can tell when one is.
		if refused {
			p.report(s)
			return p.madeAgain()
		}
		return err
	}
	p.mu.Lock()
	t := p.remade[rec.Topic]
	if t == nil {
		t = &remadeTopic{like: likeOf(rec)}
		p.remade[rec.Topic] = t
		p.any.Store(true)
	}
	t.givenUp = t.givenUp || refused
	known := t.givenUp
	if !known && s != nil && !slices.Contains(t.unsure, s) {
		t.unsure = append(t.unsure, s)
	}
	p.renewLocked(rec.Topic, t)
	p.mu.Unlock()
	if known {
		p.report(s)
	}
	if refused {
		return p.madeAgain()
	}
	return err
}

// stored is nil for a record the broker answered with success and has in its
// log, and an error for one it may have taken for an older record.
//
// Such a topic may also have been made again once more, or its log cut short,
// and the record is then in a log that ends below the one the driver looked at.
// So the outcome is unknown, and the driver looks where the log ends now.
func (p *producer) stored(rec *kgo.Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	t := p.remade[rec.Topic]
	if t == nil {
		return nil
	}
	if rec.Offset < t.ends[rec.Partition] {
		p.renewLocked(rec.Topic, t)
		return errOlderOffset
	}
	delete(t.ends, rec.Partition)
	p.settleLocked(rec.Topic, t)
	return nil
}

// report has the health say that s has nowhere to publish to, until one of its
// publications works or it closes ([paths]).
func (p *producer) report(s *sink) {
	if s == nil {
		return
	}
	p.b.failed(&s.path, p.b.errs.Map(mq.OpPublish, s.topic, "", p.madeAgain()))
	s.closedSinkFailed()
}

// renewLocked starts work on a topic unless some is under way, or the backend is
// closing.
func (p *producer) renewLocked(topic string, t *remadeTopic) {
	if t.renewing || p.stopped {
		return
	}
	t.renewing = true
	p.renewals.Go(func() { p.renew(p.life, topic, t) })
}

// settleLocked forgets a topic there is nothing left to know about.
func (p *producer) settleLocked(topic string, t *remadeTopic) {
	if t.renewing || t.givenUp || len(t.ends) > 0 {
		return
	}
	delete(p.remade, topic)
	p.any.Store(len(p.remade) > 0)
}

// renew purges a topic that franz-go has given up, so that the client takes the
// new one up. It has the time of one driver round trip, and the next publication
// starts it again when that was not enough.
//
// For a topic that is not given up it looks again at where the partitions end
// that [producer.stored] is watching.
func (p *producer) renew(ctx context.Context, topic string, t *remadeTopic) {
	ctx, cancel := p.b.bound(ctx)
	defer cancel()
	givenUp := p.hasGivenUp(ctx, t.like)
	p.mu.Lock()
	unsure, watched := t.unsure, len(t.ends) > 0
	t.givenUp, t.unsure = givenUp, nil
	p.mu.Unlock()
	if givenUp {
		for _, s := range unsure {
			p.report(s)
		}
	}
	if givenUp || watched {
		ends, err := p.endsOf(ctx, topic)
		switch {
		case err != nil:
		case !givenUp:
			p.lower(t, ends)
		case p.hasGivenUp(ctx, t.like):
			// Asked again, because the caller can have purged the topic from a
			// client of its own meanwhile, or another backend that shares the
			// client, and the client then holds records for it.
			p.mu.Lock()
			t.ends = ends
			p.mu.Unlock()
			p.cl.PurgeTopicsFromProducing(topic)
			givenUp = false
		default:
			givenUp = false
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	t.givenUp, t.renewing = givenUp, false
	if len(t.unsure) > 0 {
		// Another record has failed since franz-go was asked.
		p.renewLocked(topic, t)
		return
	}
	p.settleLocked(topic, t)
}

// hasGivenUp reports whether franz-go refuses every record of like's topic.
//
// franz-go tells nobody that it has given a topic up, so it is asked with a
// record as large as the bound on a batch, which fits in none. It refuses that
// one whatever the topic, and never sends it: with UNKNOWN_TOPIC_ID when it has
// given the topic up, which it looks at first, and with MESSAGE_TOO_LARGE
// otherwise. In everything but its size the record is like, for a partitioner of
// the caller's.
//
// A caller's client whose buffer holds fewer bytes than a batch may have refuses
// such a record before it looks at the topic. So the topic is never purged
// there, and only a new client publishes to it.
func (p *producer) hasGivenUp(ctx context.Context, like *kgo.Record) bool {
	const filler = mq.ReservedHeaderPrefix + "never-sent"
	size := len(filler) + len(like.Key) + len(like.Value)
	for _, h := range like.Headers {
		size += len(h.Key) + len(h.Value)
	}
	limit, _ := p.cl.OptValue(kgo.ProducerBatchMaxBytesFn).(func(string) int32)
	if limit == nil {
		return false
	}
	rec := *like
	rec.Headers = append(slices.Clip(like.Headers), kgo.RecordHeader{Key: filler, Value: make([]byte, max(int(limit(like.Topic))-size, 0))})
	answered := make(chan error, 1)
	p.cl.TryProduce(ctx, &rec, func(_ *kgo.Record, err error) { answered <- err })
	select {
	case err := <-answered:
		return errors.Is(err, kerr.UnknownTopicID)
	case <-ctx.Done():
		return false
	}
}

// likeOf copies rec for [producer.hasGivenUp], because the record itself goes
// back to its owner once its promise has run.
func likeOf(rec *kgo.Record) *kgo.Record {
	like := &kgo.Record{
		Topic: rec.Topic, Partition: rec.Partition, Timestamp: rec.Timestamp,
		Key: bytes.Clone(rec.Key), Value: bytes.Clone(rec.Value),
		Context: context.WithoutCancel(rec.Context),
	}
	for _, h := range rec.Headers {
		like.Headers = append(like.Headers, kgo.RecordHeader{Key: h.Key, Value: bytes.Clone(h.Value)})
	}
	return like
}

// endsOf is where each partition of the topic ends, for those that hold records.
// One whose end cannot be read counts as endless, so that nothing is taken for
// stored there until the driver has looked again. No partition of a client that
// does not number its records needs watching.
func (p *producer) endsOf(ctx context.Context, topic string) (map[int32]int64, error) {
	if !p.numbered {
		return nil, nil //nolint:nilnil // nothing to watch, and no failure
	}
	details, err := p.b.adm.ListTopics(ctx, topic)
	if err == nil {
		err = details[topic].Err
	}
	if err != nil {
		return nil, err
	}
	ends := make(map[int32]int64, len(details[topic].Partitions))
	for n := range details[topic].Partitions {
		ends[n] = math.MaxInt64
	}
	hctx, cancel := halfOf(ctx)
	defer cancel()
	_ = p.b.startOffsets(hctx, topic, slices.Collect(maps.Keys(ends)), mq.StartLatest(), func(read kadm.Offsets) {
		read.Each(func(o kadm.Offset) { ends[o.Partition] = o.At })
	})
	maps.DeleteFunc(ends, func(_ int32, end int64) bool { return end == 0 })
	return ends, nil
}

// lower takes the ends that are watched down to where the partitions end now. A
// record stored from here on has an offset above that, whatever log it is in.
func (p *producer) lower(t *remadeTopic, now map[int32]int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for n, end := range t.ends {
		if t.ends[n] = min(end, now[n]); t.ends[n] == 0 {
			delete(t.ends, n)
		}
	}
}

// stop keeps the producer from starting work on a topic, and ends what is under
// way. [producer.wait] waits for that.
func (p *producer) stop() {
	p.mu.Lock()
	p.stopped = true
	p.mu.Unlock()
	p.end()
}

// wait returns once no goroutine is at work on a topic. A purge waits for a
// metadata request that is on its way, unless the client is closed.
func (p *producer) wait() { p.renewals.Wait() }

// neverBatched reports whether franz-go is known to have refused rec before it
// took it into a batch, so that no produce request can hold it.
func neverBatched(rec *kgo.Record) bool {
	place, ok := rec.Context.(*placement)
	return ok && place.hooked && !place.batched.Load()
}

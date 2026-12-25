package pulsar

import (
	"context"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/internal/errcode"
)

const (
	// startClaimSuffix ends the name of the subscription an open holds while
	// it sets the position of a new one ([Backend.claimStart]). It follows
	// the subscription's own name because a namespace can require every
	// subscription name to begin with the client's role.
	startClaimSuffix = "-iqmq-start"

	// subscribeTries bounds the consumers an open closes again because
	// nothing confirmed their subscription ([source.subscribe]).
	subscribeTries = 5

	// askPause is the shortest wait before the broker is asked again for what
	// another open was in the way of. Up to four times as much is added at
	// random, so that opens refused together do not come back together.
	askPause = 10 * time.Millisecond

	// askedPause is how long an open that has asked the broker waits before it
	// makes the subscription. Pulsar 4.2.4 deletes the cursor of the
	// question's name a moment after the question has closed. That can be one
	// another client's refused subscribe has left, and a consumer that comes
	// before it is gone is put on it. The broker then gives the subscription's
	// consumers nothing until it unloads the topic.
	askedPause = 20 * time.Millisecond
)

// The broker's refusals that say what holds a subscription's name
// (PersistentTopic.java), that a consumer has just left it
// (PersistentSubscription.java), and that the topic's policies leave no room
// for the consumer (the last three). pulsar-client-go hands each over as text.
const (
	refusedDurable       = "NotAllowedError: Durable subscription with the same name already exists"
	refusedNonDurable    = "NotAllowedError: NonDurable subscription with the same name already exists"
	refusedFenced        = "Subscription is fenced"
	refusedExclusive     = "doesn't support Exclusive sub type"
	refusedSubscriptions = "Exceed the maximum number of subscriptions"
	refusedConsumers     = "Topic reached max"
)

// errUnconfirmed refuses an open that would act on an answer nothing bears out
// ([Backend.confirmed]).
var errUnconfirmed = errcode.New(errcode.Unsupported,
	"iqmq/pulsar: nothing can say whether the subscription already existed, and StartAt would move one that did; set Config.AdminURL to the administrative API of the cluster Config.ServiceURL names")

// errNoTurn is an open that waited for the claim in vain ([Backend.claimStart]).
// The broker's refusal would say that the subscription has an Exclusive
// consumer, which is final.
var errNoTurn = errcode.New(errcode.Unavailable,
	"iqmq/pulsar: other StartAt opens of the subscription held this claim for all of Config.OperationTimeout; try again")

// open opens the source's consumer.
func (s *source) open(ctx context.Context, opts pulsar.ConsumerOptions, start mq.StartPosition) error {
	// The broker keeps no position on a non-persistent topic.
	if start.Kind() == mq.StartKindTime && !s.volatile {
		return s.subscribeAt(ctx, opts, start.Time())
	}
	return s.subscribe(ctx, opts, false)
}

// subscribeAt opens a consumer whose subscription begins at a time, and seeks
// the subscription there only when this open is the one that makes it.
//
// Pulsar reaches a time with a seek, and a seek moves the subscription for
// every consumer on it: one to a later time discards what is unread, and one
// to an earlier time delivers acknowledged messages again. The answer to a
// subscribe does not say whether it made the subscription, so the open finds
// out first.
//
// The subscription is made at the beginning of the topic and moved from
// there, so an open that dies in between leaves too much to read rather than
// too little. No later open would move it, which is why the end of ctx does not
// end the open once the subscription is there, and why the backend's close
// waits for it, though no longer than OperationTimeout
// ([Backend.awaitCreations]).
func (s *source) subscribeAt(ctx context.Context, opts pulsar.ConsumerOptions, at time.Time) error {
	claim, err := s.b.claimNew(ctx, opts)
	if err != nil {
		return err
	}
	if claim == nil {
		return s.subscribe(ctx, opts, false)
	}
	defer claim.Close()
	if s.b.cfg.AdminURL == "" {
		if err := pause(ctx, nil, askedPause); err != nil {
			return err
		}
	}
	err = s.subscribe(ctx, opts, true)
	if noRoom(err) {
		return cannotMake(opts.SubscriptionName, err)
	}
	if err != nil {
		return err
	}
	if err := s.cons.SeekByTime(at); err != nil {
		s.cons.Close()
		return err
	}
	return nil
}

// claimNew returns the claim to a subscription that does not exist, for the
// open to make and position it under, and nil when the subscription is there.
//
// Two opens that both found none would both seek, so the question that counts
// is asked under the claim: the first open to have it makes the subscription,
// and the others then find it. The administrative API may be asked before that
// too, which spares an open of an existing subscription the claim. The broker
// may not. Its question is a subscription of the same name, and a moment after
// one closes Pulsar 4.2.4 deletes the cursor of that name, which can be the
// one another open has just made. The broker then gives that subscription's
// consumers nothing until it unloads the topic.
//
// A topic's policies can leave the claim no room, and a broker can deny the
// client's role its name. No open like this one makes a subscription there, so
// the question is safe without the claim, and a subscription that exists is
// opened as it always was.
func (b *Backend) claimNew(ctx context.Context, opts pulsar.ConsumerOptions) (pulsar.Consumer, error) {
	if b.cfg.AdminURL != "" {
		// Not its list alone, though a no is asked again: a broker with
		// lazyCursorRecovery=true leaves the subscription out of the list
		// after a topic load, and a fleet that restarts then would take
		// turns at the claim.
		if found, err := b.exists(ctx, opts); found || err != nil {
			return nil, err
		}
	}
	claim, refused := b.claimStart(ctx, opts)
	if refused == nil {
		found, err := b.exists(ctx, opts)
		if !found && err == nil {
			return claim, nil
		}
		// Before the consumer opens, which can need the claim's place.
		claim.Close()
		refused = err
	}
	if !noRoom(refused) && !matchResult(pulsar.AuthorizationError)(refused) {
		return nil, refused
	}
	if found, err := b.exists(ctx, opts); found || err != nil {
		return nil, err
	}
	return nil, cannotMake(opts.SubscriptionName, refused)
}

// subscribe opens the source's consumer on the durable subscription, waiting
// while another open's question holds its name. made says that this open found
// no such subscription, so it is the one that makes it.
func (s *source) subscribe(ctx context.Context, opts pulsar.ConsumerOptions, made bool) error {
	raced := made && s.b.cfg.AdminURL == ""
	tries := subscribeTries
	return s.b.insist(ctx, func() (done bool, err error) {
		c, err := s.b.cl.Subscribe(opts)
		if refusedWith(err, refusedNonDurable) || refusedWith(err, refusedFenced) {
			raced = true
			return false, err
		}
		if err != nil {
			return true, err
		}
		ok, err := s.b.confirmed(context.WithoutCancel(ctx), opts, made, raced)
		if ok {
			s.cons, s.ch = c, opts.MessageChannel
			return true, nil
		}
		c.Close()
		// A consumer that has closed can still put a message into the
		// channel it was given.
		opts.MessageChannel = make(chan pulsar.ConsumerMessage, cap(opts.MessageChannel))
		tries--
		if err == nil {
			err = errUnconfirmed
		}
		return tries == 0, err
	})
}

// confirmed reports whether the subscription a consumer has just been opened
// on is the durable one it asked for, and whether an answer that said there
// was none can be believed.
//
// raced says that a question was closing as the consumer arrived. Pulsar 4.2.4
// can then put the consumer on the question's own subscription, which goes
// away with it (5 times in 5,000), so the broker is asked again: only a durable
// one refuses the question.
//
// made says that this open found no subscription and is about to seek the one
// it made. Whoever answered has to report it now, because a broker that lets
// a non-durable consumer into a durable subscription, and an AdminURL that
// names another cluster, both say that a subscription in use does not exist.
func (b *Backend) confirmed(ctx context.Context, opts pulsar.ConsumerOptions, made, raced bool) (bool, error) {
	// A pattern subscribes to many topics and names none to ask about.
	if raced && opts.Topic != "" {
		question, ok, err := b.ask(opts)
		if question != nil {
			question.Close()
		}
		if inTheWay(err) {
			// Only this open's own consumer can be: a durable
			// subscription refuses the question before it counts
			// consumers.
			return false, nil
		}
		if !ok {
			return false, err
		}
	}
	if made && b.cfg.AdminURL != "" {
		return (&admin{b: b}).hasSubscription(ctx, opts.Topic, opts.SubscriptionName)
	}
	return true, nil
}

// exists reports whether the topic, or any partition of it, has the
// subscription.
func (b *Backend) exists(ctx context.Context, opts pulsar.ConsumerOptions) (found bool, err error) {
	if b.cfg.AdminURL != "" {
		return (&admin{b: b}).findSubscription(ctx, opts.Topic, opts.SubscriptionName)
	}
	err = b.insist(ctx, func() (bool, error) {
		found, err = b.askTwice(opts)
		return !inTheWay(err), err
	})
	return found, err
}

// askTwice asks the broker itself whether a durable subscription of the name
// exists, and believes a no only when a second question is told the same. A
// broker with lazyCursorRecovery=true loads a cursor when somebody asks for
// it, so the first question about a subscription that is there can be let in.
//
// The first question stays open meanwhile, so that the broker deletes the
// cursor of that name once, when both have closed, and not a second time under
// another client's first subscribe. No test holds that, because it takes a
// broker and many rounds. It was measured: beside 1,000 such subscribes on
// Pulsar 4.2.4, 39 subscriptions gave nobody a message with one question after
// the other, and 4 this way.
func (b *Backend) askTwice(opts pulsar.ConsumerOptions) (found bool, err error) {
	first, found, err := b.ask(opts)
	if first == nil {
		return found, err
	}
	defer first.Close()
	second, found, err := b.ask(opts)
	if second != nil {
		second.Close()
	}
	if inTheWay(err) {
		// The first question is the one consumer that an Exclusive
		// subscription takes.
		return false, nil
	}
	return found, err
}

// ask opens a non-durable subscription of the name, which the broker refuses
// where a durable one exists. One it lets in is a subscription of its own
// until it closes, and a durable subscribe under the name is refused
// meanwhile, which [source.subscribe] waits out.
func (b *Backend) ask(opts pulsar.ConsumerOptions) (question pulsar.Consumer, found bool, err error) {
	question, err = b.cl.Subscribe(b.nonDurable(opts.Topic, opts.SubscriptionName, opts.Type))
	if refusedWith(err, refusedDurable) {
		return nil, true, nil
	}
	return question, false, err
}

// claimStart takes the right to make and position a new subscription, which
// one open at a time has: it holds the one consumer an Exclusive subscription
// takes, beside the new one on the topic's first partition. It is
// non-durable, so it goes away when the claim closes and when its process
// dies.
func (b *Backend) claimStart(ctx context.Context, opts pulsar.ConsumerOptions) (claim pulsar.Consumer, err error) {
	partitions, err := b.cl.TopicPartitions(opts.Topic)
	if err != nil {
		return nil, err
	}
	own := b.nonDurable(partitions[0], opts.SubscriptionName+startClaimSuffix, pulsar.Exclusive)
	err = b.insist(ctx, func() (bool, error) {
		claim, err = b.cl.Subscribe(own)
		// The places a full topic has given out can be another open's
		// questions.
		return !inTheWay(err) && !refusedWith(err, refusedConsumers), err
	})
	if inTheWay(err) {
		return nil, &mq.OpError{
			Driver: DriverName, Operation: mq.OpOpen, Topic: own.Topic, Subscription: own.SubscriptionName,
			Code: mq.CodeUnavailable, Retryable: true, Err: errNoTurn,
		}
	}
	return claim, err
}

// nonDurable is a subscription the broker keeps only while it has a consumer.
// It begins at the end of the topic and is held for its name alone.
func (b *Backend) nonDurable(topic, sub string, typ pulsar.SubscriptionType) pulsar.ConsumerOptions {
	return pulsar.ConsumerOptions{
		Topic: topic, SubscriptionName: sub, Type: typ,
		SubscriptionMode: pulsar.NonDurable, ReceiverQueueSize: 1,
		BackOffPolicyFunc: b.life.backOff,
	}
}

// insist runs try until it is done, for [Config.OperationTimeout] at most, and
// returns its last error. A try that is not done was refused because of
// another open's question or claim, which takes milliseconds.
func (b *Backend) insist(ctx context.Context, try func() (done bool, err error)) error {
	end := time.Now().Add(b.cfg.OperationTimeout)
	for {
		if err := b.CheckOpen(ctx); err != nil {
			return err
		}
		done, err := try()
		if done || time.Now().After(end) {
			return err
		}
		wait := askPause + rand.N(4*askPause) //nolint:gosec // spreads retries, not a security decision
		if err := pause(ctx, nil, wait); err != nil {
			return err
		}
	}
}

// inTheWay reports whether a non-durable subscribe was refused because of
// another open's: its consumer is the one an Exclusive subscription takes, or
// has just left the subscription.
func inTheWay(err error) bool {
	return matchResult(pulsar.ConsumerBusy)(err) && !noRoom(err) || refusedWith(err, refusedFenced)
}

// noRoom reports whether a subscribe was refused because the topic's policies
// do not allow the claim's Exclusive type, one more subscription, or one more
// consumer.
func noRoom(err error) bool {
	return refusedWith(err, refusedExclusive) || refusedWith(err, refusedSubscriptions) || refusedWith(err, refusedConsumers)
}

// cannotMake refuses to make the subscription sub from a time, because the
// broker refused the claim, or the subscription beside it, for the reason given.
func cannotMake(sub string, reason error) error {
	return errcode.New(errcode.Unsupported, "iqmq/pulsar: the broker knows no such subscription, and StartAt cannot make it on this topic ("+reason.Error()+
		"): beside the new one it needs, for a moment, an Exclusive subscription named "+sub+startClaimSuffix+
		" and a consumer on it. Allow that, or create the subscription first, for example with EnsureSubscription, which needs Config.AdminURL")
}

// refusedWith reports whether err is the refusal the broker words so.
func refusedWith(err error, text string) bool {
	return err != nil && strings.Contains(err.Error(), text)
}

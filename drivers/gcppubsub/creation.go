package gcppubsub

import (
	"context"
	"fmt"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/drivers/gcppubsub/internal/psapi"
)

// creationGrace is how long Close lets the creations under way go on before it
// cuts them short. A consumer stopped while it starts is closed a moment after
// its open was cancelled, and a create the service answers in that time still
// gets its seek. A Client.Shutdown closes the backend last, so it can take this
// much longer than its bound.
const creationGrace = 5 * time.Second

// creation is one open's work on a subscription it found missing and has to
// seek: the create, the seek that follows it, and the clean-up when that fails.
// A subscription created and never sought reads from its creation, and an open
// that finds it takes it for an existing one, whose position a start leaves
// alone. So when the seek fails, a subscription this open is known to have made
// is deleted. Where that is not known, or the deletion fails, the backend
// remembers the subscription, and its next open at a start position is told
// ([doubt]). A new process has no such memory.
//
// The work runs on a context of its own and not the open's. A service does not
// stop when its client gives up: a create cut short can land after anything the
// open could still do about it, unsought. So the work goes on without the open,
// each call for up to Config.APITimeout, and a create answered in that time gets
// its seek. A backend does this once at a time for a subscription, and its other
// opens of it wait ([Backend.attach]).
type creation struct {
	b          *Backend
	cfg        mq.SourceConfig
	topic, sub string
	// doubted is an earlier create of this subscription having ended in doubt,
	// so that it can still land and answer this one with AlreadyExists.
	doubted bool

	cancel context.CancelFunc
	// done is closed when the work has ended. err, what the open is told, is
	// written before that.
	done chan struct{}
	err  error
	// doubt is what the backend is to remember of the subscription, nil unless
	// one may be there without its seek.
	doubt *doubt
	// madeNothing is whether the work changed nothing, because its create was
	// refused or never sent. What the other opens saw meanwhile then still holds.
	madeNothing bool
}

// doubt is a subscription that a creation may have left there without its seek.
// Each creation that ends so makes a doubt of its own ([Backend.settle]).
type doubt struct {
	// conflict is what an open at a start position is told when it finds the
	// subscription there.
	conflict error
}

// settle forgets the doubt about a subscription that has been deleted, or opened
// as it is. known is the doubt there was when that began: one that has come up
// since may be about a subscription made later, and stays. The caller holds mu.
func (b *Backend) settle(subID string, known *doubt) {
	if b.unsought[subID] == known {
		delete(b.unsought, subID)
	}
}

// opening is an open on its way to its subscription, and what it has found
// ([Backend.attach]).
type opening struct {
	sub string
	// info is the subscription as the open read it, and empty when it read none.
	info psapi.SubscriptionInfo
	// seek is whether there was none to read, and the start position needs a new
	// one sought. A creation sees to that. With AutoCreate off there is none, and
	// the open itself seeks one that has appeared since.
	seek bool
	// known is the doubt that an open without a start position settles, because
	// it takes the subscription as it is.
	known *doubt
	// overtaken is whether another open's creation of the subscription has ended
	// since this one looked, so that what it saw may no longer be so. A creation
	// that made nothing does not count. The backend's mu guards it.
	overtaken bool
}

// attach finds the subscription an open consumes, creating it when
// Config.AutoCreate says so.
//
// An open never uses a subscription this backend is still making. It waits for
// the work to end, under its own context, and looks again. It also looks again
// when such work has ended since its look: a subscription that was missing may
// have been made and sought by now, and one that was there deleted. Work that
// made nothing sends no open back. Opens whose creates are refused one after
// another would otherwise keep a slower one looking for as long as they go on.
func (b *Backend) attach(ctx context.Context, cfg mq.SourceConfig, topic, subID string) (*opening, error) {
	o := &opening{sub: subID}
	defer func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		delete(b.opening, o)
	}()
	for {
		b.mu.Lock()
		underWay := b.creating[subID]
		b.mu.Unlock()
		if err := underWay.wait(ctx, cfg); err != nil {
			return nil, err
		}
		if err := b.CheckOpen(ctx); err != nil {
			return nil, err
		}
		b.mu.Lock()
		b.opening[o], o.overtaken = struct{}{}, false
		b.mu.Unlock()
		var err error
		if o.seek, o.info, err = b.checkNew(ctx, cfg, topic, subID); err != nil || !b.cfg.AutoCreate {
			return o, err
		}
		if !o.seek && !o.info.Exists {
			// There is no start position to keep, so nothing has to follow the
			// create and it runs on the caller's context.
			got, err := b.ensureSubscription(ctx, topic, subID, cfg.AckDeadline)
			if err != nil {
				return nil, err
			}
			o.info = got.info
		}
		c, again, err := b.claim(ctx, cfg, topic, o)
		if err != nil {
			return nil, err
		}
		if again {
			continue
		}
		if c == nil {
			return o, nil
		}
		if err := c.wait(ctx, cfg); err != nil {
			return nil, err
		}
		o.seek = false
		return o, c.err
	}
}

// claim is an open's turn on the subscription it has just looked at. again
// sends the open back to look once more, because another open is making the
// subscription now, or may have made or deleted it since that look. If not,
// claim starts a creation when there is a new one to make and seek. With
// neither, the open may have what it found, unless an earlier creation may have
// left that without its seek and the open asks for a start position: then it is
// told so ([doubt]).
func (b *Backend) claim(ctx context.Context, cfg mq.SourceConfig, topic string, o *opening) (c *creation, again bool, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, false, mq.ErrClosed
	}
	if o.overtaken || b.creating[o.sub] != nil {
		return nil, true, nil
	}
	known := b.unsought[o.sub]
	if !o.seek {
		switch cfg.Start.Resolve().Kind() {
		case mq.StartKindEarliest, mq.StartKindTime:
			if known != nil {
				return nil, false, known.conflict
			}
		default:
			o.known = known
		}
		return nil, false, nil
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	c = &creation{
		b: b, cfg: cfg, topic: topic, sub: o.sub, doubted: known != nil,
		cancel: cancel, done: make(chan struct{}),
	}
	b.creating[o.sub] = c
	go c.run(ctx)
	return c, false, nil
}

// wait returns once the creation has ended, or with the error of the caller's
// context when that ends first. The work goes on either way. A nil creation has
// ended.
func (c *creation) wait(ctx context.Context, cfg mq.SourceConfig) error {
	if c == nil {
		return nil
	}
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return c.b.errs.Map(mq.OpOpen, cfg.Topic, cfg.Subscription,
			fmt.Errorf("the subscription is still being created and sought, which goes on without this open: %w", ctx.Err()))
	}
}

// run does the work, records how it ended, and tells the opens that looked
// before it did ([opening]).
func (c *creation) run(ctx context.Context) {
	defer c.cancel()
	c.err = c.createAndSeek(ctx)
	c.b.mu.Lock()
	defer c.b.mu.Unlock()
	delete(c.b.creating, c.sub)
	if !c.madeNothing {
		for other := range c.b.opening {
			if other.sub == c.sub {
				other.overtaken = true
			}
		}
	}
	switch {
	case c.err == nil:
		delete(c.b.unsought, c.sub)
	case c.doubt != nil:
		c.b.unsought[c.sub] = c.doubt
	}
	close(c.done)
}

// createAndSeek is the work, and returns what the open is told.
//
// The seek comes straight after the create, before anything else can fail. When
// it fails, a subscription this create made is deleted again, and a retry starts
// from nothing. Only the create's success says that it made one. After any other
// end what is there may be another consumer's, which is never deleted.
func (c *creation) createAndSeek(ctx context.Context) error {
	got, err := c.b.ensureSubscription(ctx, c.topic, c.sub, c.cfg.AckDeadline)
	atTime := c.cfg.Start.Resolve().Kind() == mq.StartKindTime
	switch {
	case got.created:
	case got.existed && atTime && got.requests == 1 && !c.doubted:
		// Another process made it after this open found it missing, and gives
		// it a position of its own. A seek to this open's time could acknowledge
		// what nobody has read yet, so it is left alone.
		return err
	case got.existed && atTime:
		// It may be this backend's own instead, made by an earlier request of the
		// client library's or by an earlier create, and still reading from its
		// creation. Nothing tells the two apart, so the open says so rather than
		// guess.
		return c.leave(err, nil)
	case got.existed:
		if err != nil {
			return c.leave(err, nil)
		}
		// StartEarliest seeks it whoever made it, because the open saw it
		// missing a moment before: that can repeat messages and loses none.
		if err := c.b.checkAttached(got.info, c.topic); err != nil {
			return c.b.errs.Map(mq.OpOpen, c.cfg.Topic, c.cfg.Subscription, err)
		}
	case madeNothing(got, err):
		c.madeNothing = true
		return err
	default:
		return c.look(ctx, err)
	}
	err = c.b.seek(ctx, c.cfg, c.sub)
	switch {
	case err == nil:
		return nil
	case !got.created:
		return c.leave(err, nil)
	}
	if derr := c.b.deleteCreated(ctx, c.sub); derr != nil {
		return c.leave(err, derr)
	}
	return c.b.errs.Map(mq.OpOpen, c.cfg.Topic, c.cfg.Subscription, err)
}

// madeNothing reports whether a create that failed is known to have made no
// subscription. A refusal says that of its own request alone, and the client
// library may have sent one before it that landed and lost its answer. An arm
// that cannot say how many it sent is taken to have sent one. If its refusals
// were doubted instead, the client would go on refusing a subscription that
// somebody makes after a refusal.
func madeNothing(got ensuredSub, err error) bool {
	if !got.sent {
		return true
	}
	return got.requests <= 1 && !mayHaveLanded(err)
}

// look is what follows a create whose outcome is unknown. It may have landed, or
// land later, and another process may have made the subscription in the
// meantime, so what is there is not deleted. A subscription that is missing now
// leaves the create's own failure; either way the next open that finds one there
// is told ([doubt]).
func (c *creation) look(ctx context.Context, createErr error) error {
	info, err := c.b.subscriptionInfo(ctx, c.sub)
	conflict := c.leave(createErr, err)
	if err == nil && !info.Exists {
		return createErr
	}
	return conflict
}

// leave records that the subscription may be there without its seek, and
// returns the conflict that says so.
func (c *creation) leave(failure, other error) error {
	c.doubt = &doubt{conflict: leftBehind(c.cfg, failure, other)}
	return c.doubt.conflict
}

package iqmq

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// The wait between two attempts to open a publisher in place of one that has
// finished (keptPublisher). It doubles from the first to the longest.
const (
	reopenWait    = 100 * time.Millisecond
	reopenWaitMax = time.Second
)

// keptPublisher is a publisher the client keeps for a caller that holds none:
// the one Client.Publish has for a topic, and a run's for its dead-letter
// topic. When it has finished, no caller can close it and open another, so
// keptPublisher does. It refused every message for as long as the client lived,
// or the run, whatever was put right at the broker.
type keptPublisher struct {
	client *Client
	cfg    PublisherConfig
	// maxHeaders is PublisherHandle.maxHeaders, the client's limit.
	maxHeaders int

	// live is the publisher in use, and nil from when it has finished until
	// the next is open. A publication reads it without a lock (rule 5).
	live atomic.Pointer[PublisherHandle]

	// mu guards the writes of live and the fields below, which say when the
	// next publisher may be opened.
	mu sync.Mutex
	// err is what the last publisher failed with, or the last attempt to open
	// another. A publication that may not open one reports it.
	err error
	// wait is the wait the last failed attempt began, and next is its end.
	wait time.Duration
	next time.Time
	// cut says that next is the end of a wait begun by an attempt that ended
	// with its caller's context. That says nothing about the topic, so the
	// publications that come before next wait for it instead of reporting err.
	cut bool
	// opening is closed when the attempt under way ends, and nil when there
	// is none.
	opening chan struct{}
}

// keepPublisher opens a publisher for the client to keep.
func (c *Client) keepPublisher(ctx context.Context, cfg PublisherConfig) (*keptPublisher, error) {
	p, err := c.Publisher(ctx, cfg)
	if err != nil {
		return nil, err
	}
	k := &keptPublisher{client: c, cfg: cfg, maxHeaders: p.maxHeaders}
	k.live.Store(p)
	return k, nil
}

// Publish is PublisherHandle.Publish on the publisher in use.
func (k *keptPublisher) Publish(ctx context.Context, m *Message, opts ...PublishOption) error {
	for {
		p, err := k.publisher(ctx)
		if err != nil {
			k.client.publishFailedBeforeTheDriver(ctx, k.cfg.Topic, m, err)
			return err
		}
		if err = p.Publish(ctx, m, opts...); err == nil || !k.publishAgain(p, err) {
			return err
		}
	}
}

// Close closes the publisher in use, as PublisherHandle.Close does. Nobody may
// be publishing by then.
func (k *keptPublisher) Close() error {
	if p := k.live.Load(); p != nil {
		return p.Close()
	}
	return nil
}

// publisher returns the publisher in use, opening one when the last has
// finished.
//
// A topic nothing can be published to would otherwise cost an open per message
// from then on, where the publisher had refused each at once. So one
// publication at a time opens the next publisher while the others wait for it
// under their own contexts, and after an attempt that fails, each publication
// is told why until the wait is over. After one that its caller's context
// ended, the others wait and try again.
func (k *keptPublisher) publisher(ctx context.Context) (*PublisherHandle, error) {
	for {
		if p := k.live.Load(); p != nil {
			return p, nil
		}
		k.mu.Lock()
		if opening := k.opening; opening != nil {
			k.mu.Unlock()
			select {
			case <-opening:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if k.live.Load() != nil {
			// Opened since the look above.
			k.mu.Unlock()
			continue
		}
		if left := k.next.Sub(k.client.clock.Now()); left > 0 {
			err, cut := k.err, k.cut
			k.mu.Unlock()
			if !cut {
				return nil, err
			}
			t := k.client.clock.NewTimer(left)
			select {
			case <-t.C():
				continue
			case <-ctx.Done():
				t.Stop()
				return nil, ctx.Err()
			}
		}
		if err := ctx.Err(); err != nil {
			k.mu.Unlock()
			return nil, err
		}
		k.opening = make(chan struct{})
		k.mu.Unlock()
		return k.reopen(ctx)
	}
}

// reopen is the attempt k.opening stands for.
func (k *keptPublisher) reopen(ctx context.Context) (p *PublisherHandle, err error) {
	defer func() {
		k.mu.Lock()
		close(k.opening)
		k.opening = nil
		switch {
		case err == nil:
			k.live.Store(p)
		case ctx.Err() != nil:
			// The wait does not grow for a caller that ran out of time, and
			// there is one, or publications with a deadline shorter than an
			// open would open a publisher each.
			k.next, k.cut = k.client.clock.Now().Add(reopenWait), true
		default:
			k.failedLocked(err)
		}
		k.mu.Unlock()
	}()
	return k.client.Publisher(ctx, k.cfg)
}

// failedLocked records an attempt that ended with err, and puts the next one
// off. mu is held.
func (k *keptPublisher) failedLocked(err error) {
	k.err = err
	k.wait = min(max(2*k.wait, reopenWait), reopenWaitMax)
	k.next, k.cut = k.client.clock.Now().Add(k.wait), false
}

// publishAgain takes the failure of a publication on p, a publisher that was in
// use, and reports whether the publication is still to be made, because p was
// dropped before it was admitted.
//
// A publisher that has finished is dropped. The driver says so by refusing the
// publication as CodeUnavailable and not retryable: nothing that publisher is
// given will be sent. An ambiguous failure says only that this message may have
// been, and an error the driver passed no judgement on says neither.
func (k *keptPublisher) publishAgain(p *PublisherHandle, err error) bool {
	if IsAmbiguous(err) {
		return false
	}
	switch CodeOf(err) {
	case CodeUnavailable:
		if retryable, judged := retryableIn(err); judged && !retryable {
			k.drop(p, err)
		}
		return false
	case CodeClosed:
		return k.live.Load() != p
	default:
		return false
	}
}

// drop takes p, which failed with err, out of use and closes it.
//
// The next publication opens another at once if p had published anything, so a
// topic that was put right long ago costs its publishers one failure. If p was
// itself a replacement and had published nothing, the attempt to replace the
// one before it has failed.
//
// The close is graceful, for the publications other goroutines still have on
// p, for as long as the client is open (Client.dropCtx). It runs on p's own
// goroutine, and the client lists p until it is over, so that Client.Close
// waits for it.
func (k *keptPublisher) drop(p *PublisherHandle, err error) {
	k.mu.Lock()
	if k.live.Load() != p {
		k.mu.Unlock()
		return
	}
	k.live.Store(nil)
	if k.err == nil || p.counters.published.Load() > 0 {
		k.err, k.wait, k.next = err, 0, time.Time{}
	} else {
		k.failedLocked(err)
	}
	k.mu.Unlock()
	p.startShutdown(k.client.dropCtx)
}

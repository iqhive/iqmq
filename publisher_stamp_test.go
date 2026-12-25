package iqmq_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	mq "github.com/iqhive/iqmq"
)

// TestAutoIDWritesIntoTheCallersMessage pins AutoID and
// Timestamp mutate the message the caller still owns, and only the field the
// caller left empty.
//
// The alternative — publishing a copy — costs the allocation per message
// the specification forbids, so the mutation is the shape, and what makes it not a
// surprise is that it happens only when the caller configured it and only
// where the caller wrote nothing. Both halves are pinned here, because a
// publisher that overwrote a caller's own identifier would break
// de-duplication and a publisher that stamped nothing would break ordering.
func TestAutoIDWritesIntoTheCallersMessage(t *testing.T) {
	t.Parallel()
	t.Run("off-by-default", func(t *testing.T) {
		t.Parallel()
		b, p := advClient(t, openPlain, mq.PublisherConfig{})
		m := &mq.Message{Body: []byte("x")}
		if err := p.Publish(context.Background(), m); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if m.ID != "" || !m.Properties.CreatedAt.IsZero() {
			t.Fatalf("an unconfigured publisher stamped (%q, %v), want nothing: the specification generates neither unless configured",
				m.ID, m.Properties.CreatedAt)
		}
		if got := b.records()[0]; got.id != "" || !got.made.IsZero() {
			t.Fatalf("the driver saw (%q, %v), want nothing", got.id, got.made)
		}
	})

	t.Run("stamped-in-place", func(t *testing.T) {
		t.Parallel()
		clk := newFixedClock()
		b := newAdvBroker(openPlain)
		gen := &countingID{}
		p := advPublisher(t, b, mq.PublisherConfig{AutoID: gen, Timestamp: true}, mq.WithClock(clk))
		m := &mq.Message{Body: []byte("x")}
		if err := p.Publish(context.Background(), m); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if m.ID != "gen-a" {
			t.Fatalf("the caller's message carries ID %q, want gen-a: the stamp is in place ", m.ID)
		}
		if !m.Properties.CreatedAt.Equal(clk.Now()) {
			t.Fatalf("the caller's message carries CreatedAt %v, want %v", m.Properties.CreatedAt, clk.Now())
		}
		if got := b.records()[0]; got.id != "gen-a" || !got.made.Equal(clk.Now()) {
			t.Fatalf("the driver saw (%q, %v), want (gen-a, %v)", got.id, got.made, clk.Now())
		}
	})

	t.Run("never-overwrites", func(t *testing.T) {
		t.Parallel()
		clk := newFixedClock()
		b := newAdvBroker(openPlain)
		made := clk.Now().Add(-time.Hour)
		p := advPublisher(t, b, mq.PublisherConfig{AutoID: &countingID{}, Timestamp: true}, mq.WithClock(clk))
		m := &mq.Message{Body: []byte("x"), ID: "caller-chose-this"}
		m.Properties.CreatedAt = made
		if err := p.Publish(context.Background(), m); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if m.ID != "caller-chose-this" {
			t.Fatalf("the publisher rewrote the caller's ID to %q: a rewritten identifier breaks de-duplication", m.ID)
		}
		if !m.Properties.CreatedAt.Equal(made) {
			t.Fatalf("the publisher rewrote CreatedAt to %v, want %v", m.Properties.CreatedAt, made)
		}
	})

	t.Run("every-path", func(t *testing.T) {
		t.Parallel()
		// A stamp applied on one publication path and not another is the
		// failure nobody notices until a consumer sees half its messages
		// without identifiers.
		paths := []struct {
			name string
			call func(t *testing.T, p *mq.PublisherHandle, m *mq.Message)
		}{
			{"Publish", func(t *testing.T, p *mq.PublisherHandle, m *mq.Message) {
				if err := p.Publish(context.Background(), m); err != nil {
					t.Fatalf("Publish: %v", err)
				}
			}},
			{"PublishBatch", func(t *testing.T, p *mq.PublisherHandle, m *mq.Message) {
				if err := p.PublishBatch(context.Background(), []*mq.Message{m}); err != nil {
					t.Fatalf("PublishBatch: %v", err)
				}
			}},
			{"PublishItems", func(t *testing.T, p *mq.PublisherHandle, m *mq.Message) {
				if err := p.PublishItems(context.Background(), []mq.PublishItem{{Message: m}}); err != nil {
					t.Fatalf("PublishItems: %v", err)
				}
			}},
			{"PublishCompiled", func(t *testing.T, p *mq.PublisherHandle, m *mq.Message) {
				set, err := p.CompileOptions(p.Defaults())
				if err != nil {
					t.Fatalf("CompileOptions: %v", err)
				}
				if err := p.PublishCompiled(context.Background(), m, set); err != nil {
					t.Fatalf("PublishCompiled: %v", err)
				}
			}},
			{"PublishAsync", func(t *testing.T, p *mq.PublisherHandle, m *mq.Message) {
				if err := p.PublishAsync(context.Background(), m, nil); err != nil {
					t.Fatalf("PublishAsync: %v", err)
				}
			}},
			{"PublishOwned", func(t *testing.T, p *mq.PublisherHandle, m *mq.Message) {
				if err := p.PublishOwned(context.Background(), mq.OwnedMessage{Message: m}); err != nil {
					t.Fatalf("PublishOwned: %v", err)
				}
			}},
			{"PublishBatchOwned", func(t *testing.T, p *mq.PublisherHandle, m *mq.Message) {
				if err := p.PublishBatchOwned(context.Background(), []mq.OwnedMessage{{Message: m}}); err != nil {
					t.Fatalf("PublishBatchOwned: %v", err)
				}
			}},
		}
		for _, path := range paths {
			t.Run(path.name, func(t *testing.T) {
				t.Parallel()
				clk := newFixedClock()
				b := newAdvBroker(openPlain)
				p := advPublisher(t, b, mq.PublisherConfig{AutoID: staticID{"stamped"}, Timestamp: true}, mq.WithClock(clk))
				m := &mq.Message{Body: []byte("x")}
				path.call(t, p, m)
				if m.ID != "stamped" {
					t.Fatalf("%s left the message's ID %q, want stamped", path.name, m.ID)
				}
				if m.Properties.CreatedAt.IsZero() {
					t.Fatalf("%s left CreatedAt at the zero time", path.name)
				}
			})
		}
	})
}

// TestReceiptsFilledInPlace pins the receipt protocol: the storage is the
// caller's, the publisher zeroes it before the driver is told anything, and
// the driver fills it on success.
func TestReceiptsFilledInPlace(t *testing.T) {
	t.Parallel()
	t.Run("needs-the-feature", func(t *testing.T) {
		t.Parallel()
		b := newAdvBroker(openPlain, mq.FeatureReceipts)
		cl := mq.NewClient(b)
		t.Cleanup(func() { _ = cl.Close() })
		_, err := cl.Publisher(context.Background(), mq.PublisherConfig{Topic: "orders", Receipts: true})
		if !errors.Is(err, mq.ErrUnsupported) {
			t.Fatalf("opening a receipt publisher over a driver without FeatureReceipts = %v, want ErrUnsupported", err)
		}
	})

	t.Run("told-the-driver", func(t *testing.T) {
		t.Parallel()
		b, _ := advClient(t, openPlain, mq.PublisherConfig{Receipts: true})
		b.mu.Lock()
		cfg := b.sinkCfg
		b.mu.Unlock()
		if !cfg.Receipts {
			t.Fatal("SinkConfig.Receipts is false: a driver has to be told at open, not per message")
		}
	})

	t.Run("filled", func(t *testing.T) {
		t.Parallel()
		_, p := advClient(t, openPlain, mq.PublisherConfig{Receipts: true})
		var r mq.PublishReceipt
		m := &mq.Message{Body: []byte("x"), Receipt: &r}
		if err := p.Publish(context.Background(), m); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if r.MessageID != "srv-x" || r.Partition != 7 || r.Offset != 1 {
			t.Fatalf("the receipt is %+v, want the broker's answer filled in place", r)
		}
		if m.Receipt != &r {
			t.Fatal("the publisher replaced the caller's receipt slot")
		}
	})

	t.Run("zeroed-before-each-publication", func(t *testing.T) {
		t.Parallel()
		b, p := advClient(t, openPlain, mq.PublisherConfig{Receipts: true})
		var r mq.PublishReceipt
		m := &mq.Message{Body: []byte("x"), Receipt: &r}
		if err := p.Publish(context.Background(), m); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		// The second publication fails, so the slot must not still hold the
		// first one's answer: a stale receipt read as this publication's is
		// worse than none.
		refused := errors.New("refused")
		b.setFail(func(int, *mq.Message) error { return refused })
		if err := p.Publish(context.Background(), m); !errors.Is(err, refused) {
			t.Fatalf("Publish = %v, want the driver's refusal", err)
		}
		if r != (mq.PublishReceipt{}) {
			t.Fatalf("the receipt of a failed publication is %+v, want the zero receipt", r)
		}
	})

	t.Run("zeroed-when-refused-before-io", func(t *testing.T) {
		t.Parallel()
		// A publication the publisher refuses before the driver is told
		// anything (here a body past the advertised MaxMessageBytes) fails
		// too, so its slot must not keep the previous publication's answer.
		// The slot used to be emptied only after the check, on every
		// publishing path. A batch empties every message's slot, the ones
		// after the refused message included.
		large := make([]byte, 2<<20)
		stale := mq.PublishReceipt{MessageID: "srv-earlier", Partition: 7, Offset: 1}
		slot := func() *mq.PublishReceipt { r := stale; return &r }
		release := func(*mq.Message) {}
		paths := []struct {
			name    string
			publish func(p *mq.PublisherHandle, ms []*mq.Message) error
		}{
			{"Publish", func(p *mq.PublisherHandle, ms []*mq.Message) error {
				return p.Publish(context.Background(), ms[1])
			}},
			{"PublishAsync", func(p *mq.PublisherHandle, ms []*mq.Message) error {
				return p.PublishAsync(context.Background(), ms[1], func(mq.PublishResult) {})
			}},
			{"PublishCompiled", func(p *mq.PublisherHandle, ms []*mq.Message) error {
				c, err := p.CompileOptions(p.Defaults())
				if err != nil {
					return err
				}
				return p.PublishCompiled(context.Background(), ms[1], c)
			}},
			{"PublishOwned", func(p *mq.PublisherHandle, ms []*mq.Message) error {
				return p.PublishOwned(context.Background(), mq.OwnedMessage{Message: ms[1], Release: release})
			}},
			{"PublishBatch", func(p *mq.PublisherHandle, ms []*mq.Message) error {
				return p.PublishBatch(context.Background(), ms)
			}},
			{"PublishItems", func(p *mq.PublisherHandle, ms []*mq.Message) error {
				items := make([]mq.PublishItem, len(ms))
				for i, m := range ms {
					items[i].Message = m
				}
				return p.PublishItems(context.Background(), items)
			}},
			{"PublishBatchOwned", func(p *mq.PublisherHandle, ms []*mq.Message) error {
				oms := make([]mq.OwnedMessage, len(ms))
				for i, m := range ms {
					oms[i] = mq.OwnedMessage{Message: m, Release: release}
				}
				return p.PublishBatchOwned(context.Background(), oms)
			}},
		}
		for _, path := range paths {
			t.Run(path.name, func(t *testing.T) {
				t.Parallel()
				_, p := advClient(t, openPlain, mq.PublisherConfig{Receipts: true})
				ms := []*mq.Message{
					{Body: []byte("before"), Receipt: slot()},
					{Body: large, Receipt: slot()},
					{Body: []byte("after"), Receipt: slot()},
				}
				if err := path.publish(p, ms); !errors.Is(err, mq.ErrMessageTooLarge) {
					t.Fatalf("%s = %v, want ErrMessageTooLarge", path.name, err)
				}
				for i, m := range ms {
					if path.name != "PublishBatch" && path.name != "PublishItems" && path.name != "PublishBatchOwned" && i != 1 {
						continue
					}
					if *m.Receipt != (mq.PublishReceipt{}) {
						t.Errorf("message %d of a publication refused before any I/O kept the receipt %+v, want the zero receipt", i, *m.Receipt)
					}
				}
			})
		}
	})

	t.Run("zeroed-when-refused-by-an-option-or-a-compiled-set", func(t *testing.T) {
		t.Parallel()
		// The refusals that come before the publisher's own checks: an
		// option that fails to apply, and a compiled set that is nil or
		// another publisher's. Publish, PublishBatch and PublishCompiled
		// emptied the slot only after them.
		stale := mq.PublishReceipt{MessageID: "srv-earlier", Partition: 7, Offset: 1}
		bad := mq.Priority(-1)
		release := func(*mq.Message) {}
		_, other := advClient(t, openPlain, mq.PublisherConfig{Receipts: true})
		foreign, err := other.CompileOptions(other.Defaults())
		if err != nil {
			t.Fatalf("CompileOptions: %v", err)
		}
		paths := []struct {
			name    string
			publish func(p *mq.PublisherHandle, m *mq.Message) error
		}{
			{"Publish", func(p *mq.PublisherHandle, m *mq.Message) error { return p.Publish(context.Background(), m, bad) }},
			{"PublishAsync", func(p *mq.PublisherHandle, m *mq.Message) error {
				return p.PublishAsync(context.Background(), m, func(mq.PublishResult) {}, bad)
			}},
			{"PublishBatch", func(p *mq.PublisherHandle, m *mq.Message) error {
				return p.PublishBatch(context.Background(), []*mq.Message{m}, bad)
			}},
			{"PublishOwned", func(p *mq.PublisherHandle, m *mq.Message) error {
				return p.PublishOwned(context.Background(), mq.OwnedMessage{Message: m, Release: release}, bad)
			}},
			{"PublishBatchOwned", func(p *mq.PublisherHandle, m *mq.Message) error {
				return p.PublishBatchOwned(context.Background(), []mq.OwnedMessage{{Message: m, Release: release}}, bad)
			}},
			{"PublishCompiled/nil", func(p *mq.PublisherHandle, m *mq.Message) error {
				return p.PublishCompiled(context.Background(), m, nil)
			}},
			{"PublishCompiled/foreign", func(p *mq.PublisherHandle, m *mq.Message) error {
				return p.PublishCompiled(context.Background(), m, foreign)
			}},
		}
		for _, path := range paths {
			t.Run(path.name, func(t *testing.T) {
				t.Parallel()
				_, p := advClient(t, openPlain, mq.PublisherConfig{Receipts: true})
				r := stale
				m := &mq.Message{Body: []byte("x"), Receipt: &r}
				err := path.publish(p, m)
				if err == nil {
					t.Fatalf("%s accepted the publication", path.name)
				}
				if r != (mq.PublishReceipt{}) {
					t.Errorf("%s refused (%v) and kept the stale receipt %+v, want the zero receipt", path.name, err, r)
				}
			})
		}
	})

	t.Run("zeroed-when-a-close-abandons-it", func(t *testing.T) {
		t.Parallel()
		// The driver has filled the receipt and the publisher closes before
		// the driver's done arrives, so the outcome reported is an unknown
		// one, which used to come with the receipt of a success. The driver
		// fills it just before its sink closes, and its done comes too late,
		// or from inside the sink's Close, with no done at all. The message
		// is the driver's until that Close has returned, also behind a
		// Shutdown that has returned at its bound.
		for name, tc := range map[string]struct {
			before bool
			takes  time.Duration
		}{
			"filled-before-the-sink-closes":              {before: true},
			"filled-as-the-sink-closes":                  {},
			"filled-behind-a-shutdown-that-has-returned": {takes: time.Minute},
		} {
			for _, mode := range []mq.CallbackMode{mq.CallbackInline, mq.CallbackDeferred} {
				t.Run(name+"/"+mode.String(), func(t *testing.T) {
					t.Parallel()
					synctest.Test(t, func(t *testing.T) {
						b, p := advClient(t, openCloseAnswering(nil), mq.PublisherConfig{Receipts: true, Callbacks: mode})
						sink := advSinkOf[*closeAnsweringSink](t, b)
						sink.takes = tc.takes
						var r mq.PublishReceipt
						seen := make(chan mq.PublishReceipt, 2)
						if err := p.PublishAsync(t.Context(), &mq.Message{Body: []byte("x"), Receipt: &r}, func(res mq.PublishResult) {
							if !mq.IsAmbiguous(res.Err) {
								t.Errorf("the callback reported %v, want an unknown outcome", res.Err)
							}
							seen <- r
						}); err != nil {
							t.Fatalf("PublishAsync: %v", err)
						}
						late := func(error) {}
						if tc.before {
							call := sink.takeHeld(1)[0]
							if err := b.accept(call.m, call.o, true); err != nil {
								t.Fatalf("the broker refused the publication: %v", err)
							}
							late = call.done
						}
						var cut error
						if tc.takes > 0 {
							ctx, cancel := context.WithTimeout(t.Context(), time.Second)
							defer cancel()
							if err := p.Shutdown(ctx); !saysUnfinished(err) {
								t.Fatalf("Shutdown = %v, want it to return while the sink still closes", err)
							}
							if len(seen) != 0 {
								t.Error("the callback ran while the driver still had the message")
							}
							cut = ctx.Err() // it cut the flush short, which the run reports
						}
						if err := p.Close(); !errors.Is(err, cut) {
							t.Fatalf("Close = %v, want %v", err, cut)
						}
						late(nil)
						if got := b.bodies(); len(got) != 1 {
							t.Fatalf("the broker accepted %v, want the one publication: nothing filled its receipt", got)
						}
						if got := len(seen); got != 1 {
							t.Fatalf("%d callbacks ran, want 1", got)
						}
						if got := <-seen; got != (mq.PublishReceipt{}) {
							t.Errorf("the callback of an unknown outcome saw the receipt %+v, want the zero receipt", got)
						}
						if r != (mq.PublishReceipt{}) {
							t.Errorf("the receipt of an unknown outcome is %+v once the publisher has closed, want the zero receipt", r)
						}
					})
				})
			}
		}
	})

	t.Run("zeroed-when-the-driver-cannot-say-which-it-took", func(t *testing.T) {
		t.Parallel()
		// The driver takes a message of a batch and fills its receipt, and
		// then answers in a way that leaves the message's outcome unknown.
		// The core gives that outcome in the driver's place, and used to
		// leave the receipt of a success beside it. The second piece of the
		// first batch goes the way a client that keeps order per key sends
		// what comes after a failure. In the other batch the pieces before and
		// after the one with that answer succeed, and keep their receipts.
		type batch struct {
			bodies []string // published in pieces of two
			want   []string // the message ID each one's receipt is left with
		}
		batches := []batch{
			{[]string{"refused", "first", "refused", "second"}, []string{"", "", "", ""}},
			{[]string{"first", "second", "refused", "third", "fourth", "fifth"}, []string{"srv-first", "srv-second", "", "", "srv-fourth", "srv-fifth"}},
		}
		for name, answer := range map[string]func(errs []error) error{
			"an-ambiguous-error-around-the-answer": func(errs []error) error {
				return &mq.OpError{
					Driver: "adv", Operation: mq.OpPublish, Code: mq.CodeUnavailable, Ambiguous: true,
					Err: &mq.BatchError{Errs: errs},
				}
			},
			"an-answer-not-aligned-with-the-batch": func(errs []error) error { return &mq.BatchError{Errs: errs[:1]} },
		} {
			for _, tc := range batches {
				t.Run(name+"/"+strings.Join(tc.bodies, "-"), func(t *testing.T) {
					t.Parallel()
					b := newAdvBroker(func(b *advBroker, cfg mq.SinkConfig) mq.Sink {
						return &recastBatchSink{advSink: advSink{b: b, receipts: cfg.Receipts}, answer: answer}
					})
					b.caps = advCapsWithBatchLimit(2)
					refused := func(body string) bool { return body == "refused" }
					b.setFail(func(_ int, m *mq.Message) error {
						if refused(string(m.Body)) {
							return errors.New("refused")
						}
						return nil
					})
					p := advPublisher(t, b, mq.PublisherConfig{Receipts: true})
					ms := surfaceMessages(tc.bodies)
					for _, m := range ms {
						m.Receipt = &mq.PublishReceipt{}
					}
					if err := p.PublishBatch(context.Background(), ms); !mq.IsAmbiguous(err) {
						t.Fatalf("PublishBatch = %v, want an unknown outcome", err)
					}
					if got, want := b.bodies(), slices.DeleteFunc(slices.Clone(tc.bodies), refused); !slices.Equal(got, want) {
						t.Fatalf("the broker accepted %v, want %v: nothing filled their receipts", got, want)
					}
					for i, m := range ms {
						if m.Receipt.MessageID != tc.want[i] || tc.want[i] == "" && *m.Receipt != (mq.PublishReceipt{}) {
							t.Errorf("message %d (%s) has the receipt %+v, want the message ID %q", i, m.Body, *m.Receipt, tc.want[i])
						}
					}
				})
			}
		}
	})

	t.Run("no-slot", func(t *testing.T) {
		t.Parallel()
		b, p := advClient(t, openPlain, mq.PublisherConfig{Receipts: true})
		if err := p.Publish(context.Background(), &mq.Message{Body: []byte("x")}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if got := len(b.records()); got != 1 {
			t.Fatalf("the driver saw %d publications, want 1: a message with no receipt slot publishes normally", got)
		}
	})

	t.Run("ignored-when-off", func(t *testing.T) {
		t.Parallel()
		_, p := advClient(t, openPlain, mq.PublisherConfig{})
		var r mq.PublishReceipt
		if err := p.Publish(context.Background(), &mq.Message{Body: []byte("x"), Receipt: &r}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		if r != (mq.PublishReceipt{}) {
			t.Fatalf("a publisher without Receipts filled %+v, want nothing", r)
		}
	})

	t.Run("async", func(t *testing.T) {
		t.Parallel()
		b, p := advClient(t, openAsync, mq.PublisherConfig{Receipts: true})
		sink := advSinkOf[*advAsyncSink](t, b)
		var r mq.PublishReceipt
		got := make(chan mq.PublishResult, 1)
		m := &mq.Message{Body: []byte("x"), Receipt: &r}
		if err := p.PublishAsync(context.Background(), m, func(res mq.PublishResult) { got <- res }); err != nil {
			t.Fatalf("PublishAsync: %v", err)
		}
		sink.complete(1, nil)
		select {
		case res := <-got:
			if res.Err != nil {
				t.Fatalf("the callback reported %v", res.Err)
			}
			if res.Receipt.MessageID != "srv-x" {
				t.Fatalf("the result's receipt is %+v, want the broker's answer", res.Receipt)
			}
			if res.Message != m {
				t.Fatal("the result names a different message than the one published")
			}
		default:
			t.Fatal("the callback did not run")
		}
	})

	t.Run("clone-copies-the-slot", func(t *testing.T) {
		t.Parallel()
		m := &mq.Message{Body: []byte("x"), Receipt: &mq.PublishReceipt{MessageID: "a"}}
		c := m.Clone()
		if c.Receipt == m.Receipt {
			t.Fatal("Clone shared the receipt slot: neither message may be observed through the other")
		}
		c.Receipt.MessageID = "b"
		if m.Receipt.MessageID != "a" {
			t.Fatalf("writing the clone's receipt changed the original to %q", m.Receipt.MessageID)
		}
		m.Reset()
		if m.Receipt != nil {
			t.Fatal("Reset left the receipt slot in place: a pooled message would leak the previous one's receipt")
		}
	})
}

// recastBatchSink is advBatchSink with the per-message answer of a batch that
// has a failure handed on in another shape.
type recastBatchSink struct {
	advSink
	answer func(errs []error) error
}

func (s *recastBatchSink) PublishBatch(_ context.Context, ms []*mq.Message, o *mq.PublishOptions) error {
	errs := make([]error, len(ms))
	for i, m := range ms {
		errs[i] = s.b.accept(m, o, s.receipts)
	}
	if errors.Join(errs...) == nil {
		return nil
	}
	return s.answer(errs)
}

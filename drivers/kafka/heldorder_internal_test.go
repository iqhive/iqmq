package kafka

import (
	"context"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/driverkit/nack"
	"github.com/iqhive/iqmq/driverkit/offset"
	"github.com/iqhive/iqmq/internal/clock"
)

// heldClock is the internal fake clock as an mq.Clock.
type heldClock struct{ *clock.Fake }

func (c heldClock) NewTimer(d time.Duration) mq.Timer { return c.Fake.NewTimer(d) }

// heldSource is a source owning one partition, with records 0 to n-1 in its
// backlog and nothing handed out.
func heldSource(t *testing.T, fake *clock.Fake, n int) (*source, *partState) {
	t.Helper()
	tr, err := offset.New(offset.MapScan, offset.Config{Window: 64})
	if err != nil {
		t.Fatal(err)
	}
	p := &partState{tp: tp{"t", 0}, tr: tr, firstAt: map[int64]time.Time{}}
	for i := range n {
		p.backlog = append(p.backlog, &kgo.Record{Topic: "t", Offset: int64(i)})
	}
	b := &Backend{errs: newErrorMapper(), clock: heldClock{fake}}
	b.health = driverkit.NewHealth(b.onHealth)
	// A client of no cluster: the source pauses and resumes its partitions.
	cl, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	s := &source{
		b: b, cl: cl, topic: "t", meta: metaStrict, parts: map[tp]*partState{{"t", 0}: p}, order: []*partState{p},
		released: make(chan struct{}, 1),
	}
	return s, p
}

// heldModel is what a partition should hand out, worked out the long way.
type heldModel struct {
	held map[int64]heldRecord
	next int64 // the first record never handed out
	end  int64
}

// allowed lists the held records with no earlier one that pauses the
// partition, the one to go out first in front.
func (m *heldModel) allowed() []int64 {
	var out []int64
	for off := range m.held {
		blocked := false
		for other, h := range m.held {
			blocked = blocked || h.pause && other < off
		}
		if !blocked {
			out = append(out, off)
		}
	}
	slices.SortFunc(out, func(a, b int64) int {
		if c := m.held[a].due.Compare(m.held[b].due); c != 0 {
			return c
		}
		return int(a - b)
	})
	return out
}

// take is the next record to hand out at now, or -1.
func (m *heldModel) take(now time.Time) int64 {
	if a := m.allowed(); len(a) > 0 && !m.held[a[0]].due.After(now) {
		delete(m.held, a[0])
		return a[0]
	}
	for _, h := range m.held {
		if h.pause {
			return -1
		}
	}
	if m.next == m.end {
		return -1
	}
	m.next++
	return m.next - 1
}

// TestHeldRecordsFollowTheModel drives one partition with random nacks, with
// and without the pause, settlements, and time, and checks every record the
// source hands out, and the time it says the next one is due, against
// [heldModel].
func TestHeldRecordsFollowTheModel(t *testing.T) {
	for seed := range uint64(300) {
		rnd := rand.New(rand.NewPCG(seed, 0))
		fake := clock.NewFake(time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC))
		const records = 40
		s, p := heldSource(t, fake, records)
		m := &heldModel{held: map[int64]heldRecord{}, end: records}
		var out, nacked []mq.DriverDelivery
		for step := range 200 {
			switch op := rnd.IntN(8); {
			case op < 3: // fetch
				dst := make([]mq.DriverDelivery, 1+rnd.IntN(3))
				var got, want []int64
				n := s.takeLocal(dst)
				for _, d := range dst[:n] {
					got = append(got, d.Info.Offset)
				}
				for len(want) < len(dst) {
					off := m.take(fake.Now())
					if off < 0 {
						break
					}
					want = append(want, off)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("seed %d step %d: handed out %v, want %v", seed, step, got, want)
				}
				out = append(out, dst[:n]...)
				nacked = slices.DeleteFunc(nacked, func(d mq.DriverDelivery) bool { return slices.Contains(got, d.Info.Offset) })
			case op < 6 && len(out) > 0: // nack
				i := rnd.IntN(len(out))
				d := out[i]
				out = slices.Delete(out, i, i+1)
				plan := nack.Plan{Op: nack.OpRetryInPlace, Attempt: 2, Delay: time.Duration(rnd.IntN(4)) * time.Second, Pause: rnd.IntN(3) > 0}
				if err := s.apply(t.Context(), p, &d, plan); err != nil {
					t.Fatalf("seed %d step %d: nack: %v", seed, step, err)
				}
				m.held[d.Info.Offset] = heldRecord{due: fake.Now().Add(plan.Delay), pause: plan.Pause}
				nacked = append(nacked, d)
			case op == 6: // settle: one handed out, or one a nack holds
				from := &out
				if rnd.IntN(3) == 0 {
					from = &nacked
				}
				if len(*from) == 0 {
					continue
				}
				i := rnd.IntN(len(*from))
				d := (*from)[i]
				*from = slices.Delete(*from, i, i+1)
				if err := s.complete(p, &d); err != nil {
					t.Fatalf("seed %d step %d: settle: %v", seed, step, err)
				}
				delete(m.held, d.Info.Offset)
			default:
				fake.Advance(time.Duration(rnd.IntN(3)) * time.Second)
			}
			var want time.Time
			if a := m.allowed(); len(a) > 0 {
				want = m.held[a[0]].due
			}
			if due, ok := s.nextDue(); ok == want.IsZero() || !due.Equal(want) {
				t.Fatalf("seed %d step %d: next due %v (%v), want %v", seed, step, due, ok, want)
			}
		}
	}
}

// TestSettlingABlockingRecordFreesTheOnesBehindIt: a record held for a minute
// keeps back a later one that is due. Settling the first leaves nothing to
// keep it back, so a Fetch that is waiting for the minute has to look again.
// Losing the partition drops both.
func TestSettlingABlockingRecordFreesTheOnesBehindIt(t *testing.T) {
	fake := clock.NewFake(time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC))
	hold := func() (*source, *partState, []mq.DriverDelivery) {
		s, p := heldSource(t, fake, 2)
		dst := make([]mq.DriverDelivery, 2)
		if n := s.takeLocal(dst); n != 2 {
			t.Fatalf("handed out %d records, want 2", n)
		}
		for i, delay := range []time.Duration{time.Minute, 0} {
			if err := s.apply(t.Context(), p, &dst[i], nack.Plan{Op: nack.OpRetryInPlace, Delay: delay, Pause: true}); err != nil {
				t.Fatalf("nack: %v", err)
			}
		}
		if n := s.takeLocal(make([]mq.DriverDelivery, 2)); n != 0 {
			t.Fatalf("handed out %d records behind the one held, want none", n)
		}
		return s, p, dst
	}

	s, p, dst := hold()
	settle := func() {
		if err := s.complete(p, &dst[0]); err != nil {
			t.Fatalf("settle: %v", err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.woken = false // the nacks' own
	if !s.armWake(cancel) {
		t.Fatal("the fixture's poll could not be armed")
	}
	settle()
	if ctx.Err() == nil {
		t.Fatal("settling the record that blocked another left a waiting Fetch waiting")
	}
	got := make([]mq.DriverDelivery, 2)
	if n := s.takeLocal(got); n != 1 || got[0].Info.Offset != 1 {
		t.Fatalf("handed out %d records, offset %d first, want the one that was behind", n, got[0].Info.Offset)
	}

	s, _, _ = hold()
	s.onLost(t.Context(), s.cl, map[string][]int32{"t": {0}})
	if due, ok := s.nextDue(); ok {
		t.Errorf("a partition that was lost still waits until %v", due)
	}
	fake.Advance(time.Hour)
	if n := s.takeLocal(got); n != 0 {
		t.Errorf("a partition that was lost handed out %d held records", n)
	}
}

package sqs

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/drivers/sqs/internal/sqsapi"
)

// refusesOne is a service that changes the window of every message but one, and
// notes the receipt handles it was given.
type refusesOne struct {
	sqsapi.API
	refused string
	asked   []string
}

func (r *refusesOne) ChangeMessageVisibilityBatch(_ context.Context, in *sqs.ChangeMessageVisibilityBatchInput, _ ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityBatchOutput, error) {
	out := &sqs.ChangeMessageVisibilityBatchOutput{}
	for _, e := range in.Entries {
		handle := aws.ToString(e.ReceiptHandle)
		r.asked = append(r.asked, handle)
		if handle == r.refused {
			out.Failed = append(out.Failed, types.BatchResultErrorEntry{Id: e.Id})
			continue
		}
		out.Successful = append(out.Successful, types.ChangeMessageVisibilityBatchResultEntry{Id: e.Id})
	}
	return out, nil
}

// TestTheDriverExtendsOnlyWhatIsDueInItsRing: the source extends the window of
// what waits in its ring once less than half of it is left. It leaves alone a
// message whose window has closed, which another consumer may have by then, one
// that the service's twelve hours have no room for, and one that a Fetch or a
// settlement has taken. A message whose extension the service refused has the
// window it had.
func TestTheDriverExtendsOnlyWhatIsDueInItsRing(t *testing.T) {
	const window = 30 * time.Second
	now := time.Unix(1_700_000_000, 0)
	api := &refusesOne{refused: "refused"}
	src := &source{
		b:        &Backend{api: api, clock: &stepClock{at: now}},
		inflight: map[string]*delivery{},
		url:      queueURL("q"),
		deadline: window,
		took:     now,
	}
	put := func(name string, left, age time.Duration) *delivery {
		ref := &delivery{id: name, handle: name, src: src, url: src.url, received: now.Add(-age)}
		ref.extend(now.Add(left))
		src.supersede(ref)
		return ref
	}
	due, refused := put("due", window/3, window*2/3), put("refused", window/3, window*2/3)
	put("fresh", window*2/3, window/3)
	put("closed", -time.Second, window+time.Second)
	put("at the ceiling", window/3, MaxVisibility-window/2)
	fetched, settling := put("fetched", window/3, window*2/3), put("settling", window/3, window*2/3)
	fetched.handover.Store(handoverOut)
	settling.state.Store(stateSettling)

	src.keepQueued()
	// The same for one that is taken after the source has chosen it.
	src.keep(t.Context(), []*delivery{fetched, settling}, now)

	slices.Sort(api.asked)
	if want := []string{"due", "refused"}; !slices.Equal(api.asked, want) {
		t.Errorf("the service was asked to extend %q, want %q", api.asked, want)
	}
	if got, want := due.expiresAt(), now.Add(window); !got.Equal(want) {
		t.Errorf("the window that was extended closes in %v, want %v", got.Sub(now), window)
	}
	if got, want := refused.expiresAt(), now.Add(window/3); !got.Equal(want) {
		t.Errorf("the window that the service left as it was closes in %v, want %v", got.Sub(now), window/3)
	}
}

// TestTheTwelveHoursCountFromTheReceive: the service lets no window end more than
// twelve hours after it handed the message out. A delivery whose window was
// extended in the ring says that it was received when that was asked for (stamp),
// and what is counted from there is refused only by the service.
func TestTheTwelveHoursCountFromTheReceive(t *testing.T) {
	const window, over = 30 * time.Second, 15 * time.Minute
	for _, tc := range []struct {
		name   string
		settle func(context.Context, *settler, *mq.DriverDelivery) error
	}{
		{"Extend", func(ctx context.Context, s *settler, d *mq.DriverDelivery) error { return s.Extend(ctx, d, over) }},
		{"a requeue with a delay", func(ctx context.Context, s *settler, d *mq.DriverDelivery) error {
			return s.Nack(ctx, d, mq.NackOptions{Action: mq.NackActionRequeue, Delay: over})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &recordingService{}
			set, d := settleable(api)
			now := time.Now()
			ref := d.Ref.(*delivery)
			ref.received = now.Add(over/2 - MaxVisibility)
			d.Info = mq.DeliveryInfo{ReceivedAt: ref.received, LeaseExpires: ref.received.Add(window)}
			ref.extend(now.Add(window))
			ref.stamp(&d.Info)
			if since := now.Sub(d.Info.ReceivedAt); since != 0 {
				t.Fatalf("the delivery says that it was received %v before its window was last extended, want no difference", since)
			}
			if err := tc.settle(t.Context(), set, d); err == nil || api.sent.Load() != 0 {
				t.Errorf("%v more, with %v left of the twelve hours: %v and %d requests sent, want it refused without any", over, over/2, err, api.sent.Load())
			}
		})
	}
}

// TestASettledDeliveryLetsGoOfItsMessage: the deliveries of one answer of a FIFO
// queue keep each other for as long as any of them is held (answer.came), and
// what is settled does not keep its message with it.
func TestASettledDeliveryLetsGoOfItsMessage(t *testing.T) {
	for _, tc := range []struct {
		name   string
		settle func(context.Context, *settler, *mq.DriverDelivery) error
	}{
		{"Ack", func(ctx context.Context, s *settler, d *mq.DriverDelivery) error { return s.Ack(ctx, d) }},
		{"requeue", func(ctx context.Context, s *settler, d *mq.DriverDelivery) error {
			return s.Nack(ctx, d, mq.NackOptions{Action: mq.NackActionRequeue})
		}},
		{"dead-letter", func(ctx context.Context, s *settler, d *mq.DriverDelivery) error {
			return s.Nack(ctx, d, mq.NackOptions{Action: mq.NackActionDeadLetter})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set, d := settleable(&recordingService{})
			if err := tc.settle(t.Context(), set, d); err != nil {
				t.Fatal(err)
			}
			if ref := d.Ref.(*delivery); ref.native != nil {
				t.Error("the delivery still has its message")
			}
		})
	}
}

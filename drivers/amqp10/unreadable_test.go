package amqp10_test

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	aq "github.com/iqhive/iqmq/drivers/amqp10"
	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
	"github.com/iqhive/iqmq/testkit"
)

// Sections go-amqp cannot decode. Most hold an array of lists, for which it has
// no Go type. The header has a boolean priority, the properties name a user and
// have an integer for an address, and the footer has a list as a key, which is
// not a Go map key.
//
// The annotations have an `x-cc` that names the queue audit, and the delivery
// annotations are in the wider of the two encodings.
var (
	unreadableHeader       = []byte("\x00\x53\x70\xc0\x03\x02\x41\x41")
	unreadableDeliveryAnns = []byte("\x00\x80\x00\x00\x00\x00\x00\x00\x00\x71\xd1\x00\x00\x00\x0d\x00\x00\x00\x02\xa3\x03x-a\xe0\x02\x01\x45")
	unreadableAnnotations  = []byte("\x00\x53\x72\xc1\x1a\x04\xa3\x03x-a\xe0\x02\x01\x45\xa3\x04x-cc\xc0\x08\x01\xa1\x05audit")
	unreadableProperties   = []byte("\x00\x53\x73\xc0\x0e\x03\x40\xa0\x08producer\x54\x01")
	unreadableAppProps     = []byte("\x00\x53\x74\xc1\x08\x02\xa1\x01k\xe0\x02\x01\x45")
	unreadableValue        = []byte("\x00\x53\x77\xe0\x02\x01\x45")
	unreadableFooter       = []byte("\x00\x53\x78\xc1\x03\x02\x45\x40")
)

// encoded is front as a peer sends it, with rest behind it.
func encoded(t *testing.T, front *amqp.Message, rest ...[]byte) []byte {
	t.Helper()
	b, err := front.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return append(b, bytes.Join(rest, nil)...)
}

// TestAMessageGoAMQPCannotDecodeTakesTheProfilesRoute: one such message stopped
// the source. go-amqp closed the link without settling it, the broker offered
// it again on the next link, and nothing behind it arrived.
func TestAMessageGoAMQPCannotDecodeTakesTheProfilesRoute(t *testing.T) {
	for _, tc := range []struct {
		name string
		rule aq.UndecodableRule
		want client.Disposition
	}{
		{
			"not here", aq.UndecodableNotHere,
			client.Disposition{Outcome: client.OutcomeModified, DeliveryFailed: true, UndeliverableHere: true},
		},
		{"to the back", aq.UndecodableToBack, client.Disposition{Outcome: client.OutcomeAccepted}},
		{"rejected", aq.UndecodableRejected, client.Disposition{Outcome: client.OutcomeRejected}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testProfile()
			p.Undecodable = tc.rule
			f := open(t, p, aq.Config{})
			src := f.source(mq.SourceConfig{Prefetch: 1})
			bad := encoded(t, movedBefore("", nil), unreadableValue)
			go func() {
				rcv := f.receiver(budget)
				rcv.DeliverEncoded("bad-1", bad)
				rcv.DeliverEncoded("bad-2", bad)
				rcv.Deliver(message("good", "readable"))
			}()
			d := fetchOne(t, src, budget)
			if string(d.Message.Body) != "readable" {
				t.Fatalf("the fetch handed over %q", d.Message.Body)
			}
			for _, got := range waitDispositions(t, f.receiver(budget), 2) {
				got.Disposition.Error = nil
				if !reflect.DeepEqual(got.Disposition, tc.want) {
					t.Errorf("%s was settled %+v, want %+v", got.Tag, got.Disposition, tc.want)
				}
			}
			if got, all := src.Undecodable(), f.b.Stats().Undecodable; got != 2 || all != 2 {
				t.Errorf("Undecodable is %d on the source and %d on the backend, want 2", got, all)
			}
			if err := src.Settler().Ack(context.Background(), &d); err != nil {
				t.Fatalf("Ack: %v", err)
			}
		})
	}
}

// TestAFetchStopsInFrontOfAMessageGoAMQPCannotDecode: what a fetch has already
// taken is handed over, and the next fetch goes on behind the message.
func TestAFetchStopsInFrontOfAMessageGoAMQPCannotDecode(t *testing.T) {
	f := open(t, testProfile(), aq.Config{})
	src := f.source(mq.SourceConfig{Prefetch: 3})
	if err := aq.WarmForTest(context.Background(), f.b); err != nil {
		t.Fatal(err)
	}
	rcv := f.receiver(budget)
	rcv.Deliver(message("one", "first"))
	rcv.DeliverEncoded("bad", unreadableValue)
	rcv.Deliver(message("two", "second"))
	for _, want := range []string{"first", "second"} {
		dst := make([]mq.DriverDelivery, 3)
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		n, err := src.Fetch(ctx, dst)
		cancel()
		if err != nil || n != 1 || string(dst[0].Message.Body) != want {
			t.Fatalf("Fetch = %d deliveries, %v, want one with the body %q", n, err, want)
		}
	}
}

// TestCloseGivesBackAMessageGoAMQPCannotDecode: the close hands back at once
// what the library holds and no fetch has taken, and used to stop in front of
// such a message.
func TestCloseGivesBackAMessageGoAMQPCannotDecode(t *testing.T) {
	f := open(t, testProfile(), aq.Config{})
	src := f.source(mq.SourceConfig{Prefetch: 3})
	if err := aq.WarmForTest(context.Background(), f.b); err != nil {
		t.Fatal(err)
	}
	rcv := f.receiver(budget)
	rcv.Deliver(message("one", "first"))
	rcv.DeliverEncoded("bad", unreadableValue)
	rcv.Deliver(message("two", "second"))
	if err := src.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	given := rcv.Dispositions()
	got := make([]string, 0, len(given))
	for _, d := range given {
		if d.Disposition.Outcome != client.OutcomeReleased {
			t.Errorf("%s was settled %+v, want released", d.Tag, d.Disposition)
		}
		got = append(got, d.Tag)
	}
	if len(got) != 3 {
		t.Errorf("the close gave back %v, want all three", got)
	}
}

// TestACopyCarriesWhatGoAMQPCouldNotDecode: the copy that goes to the back of
// the queue has the sections go-amqp could not decode, byte for byte, behind
// the ones it could.
//
// Annotations it could not decode are the exception, with a header it could not
// decode. The copy leaves them out, because it needs the count of its moves
// where the next consumer reads it, and must not have the `x-cc` that can be
// among them: RabbitMQ sends a copy that has one to every queue it names, and
// each consumer of those did the same with what it got.
func TestACopyCarriesWhatGoAMQPCouldNotDecode(t *testing.T) {
	header := func(count uint32) *amqp.MessageHeader {
		return &amqp.MessageHeader{Durable: true, DeliveryCount: count}
	}
	annotations := func(moves any) amqp.Annotations {
		a := amqp.Annotations{"x-opt-origin": "elsewhere"}
		if moves != nil {
			a[movesKey] = moves
		}
		return a
	}
	counted := amqp.Annotations{movesKey: int64(1)}
	producer := &amqp.MessageProperties{MessageID: "m-1", UserID: []byte("producer")}
	nobody := &amqp.MessageProperties{MessageID: "m-1"}
	app := map[string]any{"k": "v"}
	named := map[string]any{"k": "v", aq.HeaderOriginUserID: "producer"}
	text := [][]byte{[]byte("text")}
	for _, tc := range []struct {
		name string
		sent []byte
		// kept is what ends the copy, byte for byte, and want the copy without
		// it.
		want  *amqp.Message
		kept  []byte
		pause time.Duration
	}{
		{
			name: "a value",
			sent: encoded(t, &amqp.Message{
				Header: header(3), DeliveryAnnotations: amqp.Annotations{"x-opt-hop": "one"},
				Annotations: annotations(nil), Properties: nobody, ApplicationProperties: app,
			}, unreadableValue),
			want: &amqp.Message{Header: header(0), Annotations: annotations(int64(1)), Properties: nobody, ApplicationProperties: app},
			kept: unreadableValue,
		},
		{
			name:  "a value, on its third round",
			sent:  encoded(t, &amqp.Message{Header: header(0), Annotations: annotations(int64(2)), Properties: nobody}, unreadableValue),
			want:  &amqp.Message{Header: header(0), Annotations: annotations(int64(3)), Properties: nobody},
			kept:  unreadableValue,
			pause: 200 * time.Millisecond,
		},
		{
			name: "a footer, and another user",
			sent: encoded(t, &amqp.Message{Annotations: annotations(nil), Properties: producer, ApplicationProperties: app, Data: text}, unreadableFooter),
			want: &amqp.Message{Annotations: annotations(int64(1)), Properties: nobody, ApplicationProperties: named, Data: text},
			kept: unreadableFooter,
		},
		{
			name: "the application properties, and another user",
			sent: encoded(t, &amqp.Message{Annotations: annotations(nil), Properties: producer}, unreadableAppProps, encoded(t, &amqp.Message{Data: text})),
			want: &amqp.Message{Annotations: amqp.Annotations{
				"x-opt-origin": "elsewhere", movesKey: int64(1),
				"x-" + aq.HeaderOriginUserID: "producer",
			}, Properties: nobody},
			kept: encoded(t, &amqp.Message{}, unreadableAppProps, encoded(t, &amqp.Message{Data: text})),
		},
		{
			name: "the annotations, and another user",
			sent: encoded(t, &amqp.Message{Header: header(2)}, unreadableAnnotations,
				encoded(t, &amqp.Message{Properties: producer, ApplicationProperties: app, Data: text})),
			want: &amqp.Message{Header: header(0), Annotations: counted, Properties: nobody, ApplicationProperties: named, Data: text},
		},
		{
			name: "the annotations and a value",
			sent: encoded(t, &amqp.Message{Header: header(2)}, unreadableAnnotations, encoded(t, &amqp.Message{Properties: nobody}), unreadableValue),
			want: &amqp.Message{Header: header(0), Annotations: counted, Properties: nobody},
			kept: unreadableValue,
		},
		{
			// The count is behind what go-amqp stopped at, so this delivery does
			// not wait. The next one does.
			name: "the delivery annotations and a value",
			sent: encoded(t, &amqp.Message{Header: header(0)}, unreadableDeliveryAnns,
				encoded(t, &amqp.Message{Annotations: annotations(int64(2)), Properties: nobody}), unreadableValue),
			want: &amqp.Message{Header: header(0), Annotations: annotations(int64(3)), Properties: nobody},
			kept: unreadableValue,
		},
		{
			name: "a second section of annotations",
			sent: encoded(t, &amqp.Message{Annotations: annotations(nil)}, unreadableAnnotations, encoded(t, &amqp.Message{Properties: nobody, Data: text})),
			want: &amqp.Message{Annotations: annotations(int64(1)), Properties: nobody, Data: text},
		},
		{
			name: "the application properties, with the annotations behind them",
			sent: encoded(t, &amqp.Message{Properties: nobody}, unreadableAppProps,
				encoded(t, &amqp.Message{Annotations: amqp.Annotations{"x-opt-origin": "elsewhere", "x-cc": []any{"audit"}}, Data: text})),
			want: &amqp.Message{Annotations: annotations(int64(1)), Properties: nobody},
			kept: encoded(t, &amqp.Message{}, unreadableAppProps, encoded(t, &amqp.Message{Data: text})),
		},
		{
			// The copy is durable, because the original can be, and has the
			// default priority.
			name: "the header",
			sent: encoded(t, &amqp.Message{}, unreadableHeader,
				encoded(t, &amqp.Message{Annotations: amqp.Annotations{"x-opt-origin": "elsewhere", "x-cc": []any{"audit"}}, Data: text})),
			want: &amqp.Message{
				Header: &amqp.MessageHeader{Durable: true, Priority: 4}, Annotations: annotations(int64(1)), Data: text,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testProfile()
			p.ChecksUserID, p.Undecodable = true, aq.UndecodableToBack
			clock := testkit.NewClock(time.Time{})
			f := openWith(t, p, aq.Config{Clock: clock}, newPeer())
			src := f.source(mq.SourceConfig{Prefetch: 1})
			if new(amqp.Message).UnmarshalBinary(tc.sent) == nil {
				t.Fatal("go-amqp can decode the message")
			}
			go func() {
				rcv := f.receiver(budget)
				rcv.DeliverEncoded("bad", tc.sent)
				rcv.Deliver(message("good", "readable"))
			}()
			fetchOne(t, src, budget)
			if tc.pause > 0 {
				awaitPaused(t, clock, 1)
				clock.Advance(tc.pause - 1)
				awaitPaused(t, clock, 1)
				clock.Advance(1)
			}
			if d := waitDispositions(t, f.receiver(budget), 1)[0]; d.Disposition.Outcome != client.OutcomeAccepted {
				t.Fatalf("the original was settled %+v, want accepted once its copy was", d.Disposition)
			}
			moved := movedToTheBack(f)
			if len(moved) != 1 {
				t.Fatalf("%d copies went to the back, want one", len(moved))
			}
			got := encoded(t, moved[0])
			if bytes.Contains(got, []byte("x-cc")) {
				t.Errorf("the copy has the original's x-cc: %q", got)
			}
			front, whole := bytes.CutSuffix(got, tc.kept)
			if !whole {
				t.Fatalf("the copy is %q, want it to end with %q", got, tc.kept)
			}
			// Both are decoded, because the order of a map's entries is not fixed.
			var sent, want amqp.Message
			if err := errors.Join(sent.UnmarshalBinary(front), want.UnmarshalBinary(encoded(t, tc.want))); err != nil {
				t.Fatalf("what is in front of that is %q: %v", front, err)
			}
			for _, section := range []struct {
				name      string
				got, want any
			}{
				{"header", sent.Header, want.Header},
				{"delivery annotations", sent.DeliveryAnnotations, want.DeliveryAnnotations},
				{"annotations", sent.Annotations, want.Annotations},
				{"properties", sent.Properties, want.Properties},
				{"application properties", sent.ApplicationProperties, want.ApplicationProperties},
				{"data", sent.Data, want.Data},
				{"value", sent.Value, want.Value},
				{"sequence", sent.Sequence, want.Sequence},
				{"footer", sent.Footer, want.Footer},
			} {
				if !reflect.DeepEqual(section.got, section.want) {
					t.Errorf("the copy's %s: %+v, want %+v", section.name, section.got, section.want)
				}
			}
		})
	}
}

// TestAMessageCutShortIsMovedFromTheSectionItIsCutIn moves every beginning of a
// message whose annotations go-amqp cannot decode. The copy has all of the
// sections it is cut in or behind, but for those that go-amqp cannot decode in
// front of the properties.
func TestAMessageCutShortIsMovedFromTheSectionItIsCutIn(t *testing.T) {
	whole := encoded(t, &amqp.Message{}, unreadableDeliveryAnns, unreadableAnnotations,
		encoded(t, &amqp.Message{Properties: &amqp.MessageProperties{MessageID: "m-1"}}), unreadableValue)
	counted := encoded(t, &amqp.Message{Annotations: amqp.Annotations{movesKey: int64(1)}})
	f, _ := openPaced(t)
	src := f.source(mq.SourceConfig{Prefetch: 1})
	fetching, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _, _ = src.Fetch(fetching, make([]mq.DriverDelivery, 1)) }()
	rcv := f.receiver(budget)
	for n := 1; n < len(whole); n++ {
		rcv.DeliverEncoded("bad", whole[:n])
	}
	waitDispositions(t, rcv, len(whole)-1)
	moved := movedToTheBack(f)
	if len(moved) != len(whole)-1 {
		t.Fatalf("%d copies went to the back, want %d", len(moved), len(whole)-1)
	}
	for i, m := range moved {
		rest := whole[:i+1]
		for _, section := range [][]byte{unreadableDeliveryAnns, unreadableAnnotations} {
			rest = bytes.TrimPrefix(rest, section)
		}
		if got, want := encoded(t, m), slices.Concat(counted, rest); !bytes.Equal(got, want) {
			t.Errorf("the copy of the first %d bytes is\n%q, want\n%q", i+1, got, want)
		}
	}
}

// TestAMessageThatCannotBeEncodedAgainIsNotMoved: go-amqp decodes text that is
// not UTF-8 and does not encode it, so nothing can be cut out of a message with
// some in front of its annotations, and no copy of one can be sent. Nor can one
// that the count of its moves makes larger than the peer takes.
//
// Giving it back as a failed move changes nothing about that, and took 21 round
// trips to have RabbitMQ drop the message. The source holds it, receives what is
// behind it, and gives it back uncounted at half its lease or when it closes.
func TestAMessageThatCannotBeEncodedAgainIsNotMoved(t *testing.T) {
	inProperties := &amqp.Message{ApplicationProperties: map[string]any{"k": "\xff"}, Sequence: [][]any{{int64(1)}}}
	for _, tc := range []struct {
		name    string
		payload []byte
		msg     *amqp.Message
		refusal error
	}{
		{
			name:    "text in front of annotations it could not decode",
			payload: append([]byte("\x00\x53\x71\xc1\x09\x02\xa3\x03x-a\xa1\x01\xff"), unreadableAnnotations...),
		},
		{name: "text in the properties", msg: inProperties, refusal: errors.New("not a valid UTF-8 string")},
		{name: "the peer's size limit", msg: movedBefore("", nil), refusal: &amqp.Error{Condition: amqp.ErrCondMessageSizeExceeded}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testProfile()
			p.Undecodable, p.DeliveryLease = aq.UndecodableToBack, 20*time.Second
			clock, peer := testkit.NewClock(time.Time{}), newPeer()
			if tc.refusal != nil {
				peer.PlanSends(client.SendPlan{Err: tc.refusal}, client.SendPlan{Err: tc.refusal})
			}
			f := openWith(t, p, aq.Config{Clock: clock}, peer)
			src := f.source(mq.SourceConfig{Prefetch: 1})
			deliver := func(tag string) {
				rcv := f.receiver(budget)
				if tc.msg == nil {
					rcv.DeliverEncoded("bad-"+tag, tc.payload)
				} else {
					m := *tc.msg
					m.DeliveryTag = []byte("bad-" + tag)
					rcv.Deliver(&m)
				}
				rcv.Deliver(message("good-"+tag, "readable"))
			}
			want := client.Disposition{Outcome: client.OutcomeReleased}
			for i, end := range []struct {
				tag  string
				give func()
			}{
				{"1", func() {
					clock.Advance(5 * time.Second)
					awaitPaused(t, clock, 1)
					clock.Advance(5 * time.Second)
				}},
				{"2", func() {
					if err := src.Close(); err != nil {
						t.Errorf("Close: %v", err)
					}
				}},
			} {
				go deliver(end.tag)
				d := fetchOne(t, src, budget)
				if err := src.Settler().Ack(context.Background(), &d); err != nil {
					t.Fatalf("Ack: %v", err)
				}
				rcv := f.receiver(budget)
				awaitPaused(t, clock, 1)
				if disps := rcv.Dispositions(); len(disps) != 2*i+1 {
					t.Fatalf("the source has settled %+v, want nothing of bad-%s yet", disps, end.tag)
				}
				end.give()
				if got := waitDispositions(t, rcv, 2*i+2)[2*i+1]; got.Tag != "bad-"+end.tag || !reflect.DeepEqual(got.Disposition, want) {
					t.Errorf("%s was settled %+v, want bad-%s %+v", got.Tag, got.Disposition, end.tag, want)
				}
			}
			if got := len(movedToTheBack(f)); got != 0 {
				t.Errorf("%d copies went to the back, want none", got)
			}
			if got := f.b.Stats().MovesAbandoned; got != 0 {
				t.Errorf("%d moves were abandoned, want none: nothing was dropped", got)
			}
		})
	}
}

// TestARefusedCopyIsFinalUnlessItMayNameAnotherUser: a broker that refuses a
// copy because of the user it names does not refuse the next one, so the source
// goes on moving what it cannot decode. It cannot see such a name where go-amqp
// could not decode the message's properties. Behind annotations that go-amqp
// could not decode it can, and the copy does not name that user, so the refusal
// is about the address.
func TestARefusedCopyIsFinalUnlessItMayNameAnotherUser(t *testing.T) {
	named := encoded(t, &amqp.Message{Properties: &amqp.MessageProperties{UserID: []byte("producer")}})
	for _, tc := range []struct {
		name  string
		first []byte
		final bool
	}{
		{"behind annotations it could not decode", append(bytes.Clone(unreadableAnnotations), named...), true},
		{"among properties it could not decode", unreadableProperties, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testProfile()
			p.ChecksUserID, p.Undecodable = true, aq.UndecodableToBack
			peer := newPeer()
			peer.PlanSends(client.SendPlan{Err: &amqp.LinkError{RemoteErr: &amqp.Error{Condition: amqp.ErrCondUnauthorizedAccess}}})
			f := openWith(t, p, aq.Config{}, peer)
			src := f.source(mq.SourceConfig{Prefetch: 1})
			fetching, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() { _, _ = src.Fetch(fetching, make([]mq.DriverDelivery, 1)) }()
			rcv := f.receiver(budget)
			rcv.DeliverEncoded("first", encoded(t, &amqp.Message{}, tc.first, unreadableValue))
			refused := client.Disposition{Outcome: client.OutcomeModified, DeliveryFailed: true, UndeliverableHere: tc.final}
			if got := waitDispositions(t, rcv, 1)[0]; !reflect.DeepEqual(got.Disposition, refused) {
				t.Errorf("the refused delivery was settled %+v, want %+v", got.Disposition, refused)
			}
			rcv.DeliverEncoded("next", encoded(t, movedBefore("", nil), unreadableValue))
			want, abandoned := client.Disposition{Outcome: client.OutcomeAccepted}, uint64(0)
			if tc.final {
				want, abandoned = refused, 2
			}
			if got := waitDispositions(t, rcv, 2)[1]; got.Tag != "next" || !reflect.DeepEqual(got.Disposition, want) {
				t.Errorf("%s was settled %+v, want next %+v", got.Tag, got.Disposition, want)
			}
			if n := f.b.Stats().MovesAbandoned; n != abandoned {
				t.Errorf("%d move(s) abandoned, want %d", n, abandoned)
			}
		})
	}
}

// TestAMessageFromALinkThatWentIsNotMoved is a Fetch holding a message go-amqp
// could not decode when a settlement drops the link. The broker has the message
// back, so a copy at the back of its queue would be a second one.
func TestAMessageFromALinkThatWentIsNotMoved(t *testing.T) {
	p := testProfile()
	p.Undecodable = aq.UndecodableToBack
	peer := newPeer()
	dialer := &pausingDialer{inner: peer}
	b, err := aq.BackendWithDialer(context.Background(), p, aq.Config{}, dialer)
	if err != nil {
		t.Fatalf("opening the backend: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	f := &fixture{tb: t, peer: peer, b: b}
	src := f.source(mq.SourceConfig{Prefetch: 2})
	rcv, d := deliverAndFetch(t, f, src, "tag-1", "x")

	paused, resume := dialer.pauseNextReceive()
	defer resume()
	fetching, cancel := context.WithCancel(t.Context())
	defer cancel()
	fetched := make(chan struct{})
	go func() {
		defer close(fetched)
		_, _ = src.Fetch(fetching, make([]mq.DriverDelivery, 1))
	}()
	rcv.DeliverEncoded("bad", encoded(t, movedBefore("", nil), unreadableValue))
	select {
	case <-paused:
	case <-time.After(budget):
		t.Fatal("the Fetch never received the message")
	}
	rcv.Detach(&amqp.LinkError{RemoteErr: &amqp.Error{Condition: amqp.ErrCondResourceDeleted}})
	assertCode(t, src.Settler().Ack(context.Background(), &d), mq.CodeLeaseLost, "the settlement that dropped the link")
	resume()
	waitFor(t, budget, "the resumed Fetch to attach a new link", func() bool { return len(peer.LastConn().Receivers()) == 2 })
	cancel()
	<-fetched
	if err := src.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := len(movedToTheBack(f)); got != 0 || src.Undecodable() != 0 {
		t.Errorf("%d copies of the message went to the back, and Undecodable is %d, want 0 and 0", got, src.Undecodable())
	}
}

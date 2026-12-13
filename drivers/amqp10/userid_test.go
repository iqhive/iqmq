package amqp10_test

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	amqp "github.com/iqhive/go-amqp"

	mq "github.com/iqhive/iqmq"
	aq "github.com/iqhive/iqmq/drivers/amqp10"
	"github.com/iqhive/iqmq/drivers/amqp10/internal/client"
)

// The user-id property on a copy of another user's message. RabbitMQ refuses a
// transfer whose user-id is not the user the connection logged in as, so a copy
// the consumer publishes cannot carry the original producer's. It names the
// producer in HeaderOriginUserID instead.

// TestAnotherUsersUserIDDoesNotStopAMoveToTheBack: the copy of an undecodable
// delivery kept the producer's user-id. The broker refused it as unauthorised,
// the source read that as a user that may not publish to the queue, and it
// dropped that delivery and the next undecodable one, which had no user-id.
func TestAnotherUsersUserIDDoesNotStopAMoveToTheBack(t *testing.T) {
	p := testProfile()
	p.Undecodable = aq.UndecodableToBack
	peer := newPeer()
	peer.CheckUserID("consumer")
	f := openWith(t, p, aq.Config{}, peer)
	src := f.source(mq.SourceConfig{Prefetch: 4})
	body := [][]any{{int64(1)}}
	first := &amqp.Message{
		DeliveryTag: []byte("bad-1"), Sequence: body,
		Properties:            &amqp.MessageProperties{UserID: []byte("producer"), MessageID: "m-1"},
		ApplicationProperties: map[string]any{"tenant": "acme"},
	}
	go func() {
		rcv := f.receiver(budget)
		rcv.Deliver(first, &amqp.Message{DeliveryTag: []byte("bad-2"), Sequence: body}, message("good", "readable"))
	}()
	d := fetchOne(t, src, budget)
	if string(d.Message.Body) != "readable" {
		t.Fatalf("the fetch handed over %q, want the decodable message", d.Message.Body)
	}
	for _, got := range waitDispositions(t, f.receiver(budget), 2) {
		if got.Disposition.Outcome != client.OutcomeAccepted {
			t.Errorf("%s was settled %+v, want accepted once its copy was", got.Tag, got.Disposition)
		}
	}
	if n := f.b.Stats().MovesAbandoned; n != 0 {
		t.Errorf("%d move(s) abandoned, want none: the consumer's user may publish to the queue", n)
	}
	var moved *amqp.Message
	for _, snd := range f.peer.LastConn().Senders() {
		for _, m := range snd.Sent() {
			if m.Properties != nil {
				moved = m
			}
		}
	}
	if moved == nil {
		t.Fatal("no copy of the message with a user-id was sent")
	}
	if len(moved.Properties.UserID) != 0 || moved.Properties.MessageID != "m-1" {
		t.Errorf("the copy's properties are %+v, want the original's without the user-id", moved.Properties)
	}
	if moved.ApplicationProperties[aq.HeaderOriginUserID] != "producer" || moved.ApplicationProperties["tenant"] != "acme" {
		t.Errorf("the copy's application properties are %v, want the original's and the producer's user-id",
			moved.ApplicationProperties)
	}
	if string(first.Properties.UserID) != "producer" || len(first.ApplicationProperties) != 1 {
		t.Errorf("building the copy changed the delivery: %+v %v", first.Properties, first.ApplicationProperties)
	}
}

// TestRunDeadLettersAnotherUsersMessage: the broker refused every dead-letter
// copy that carried the producer's user-id, so Run never dead-lettered the
// message and gave it back each time.
func TestRunDeadLettersAnotherUsersMessage(t *testing.T) {
	p := testProfile()
	p.ChecksUserID = true
	peer := newPeer()
	peer.CheckUserID("consumer")
	f := openWith(t, p, aq.Config{}, peer)
	cons, err := aq.ClientForBackend(f.b, aq.Config{}).Consumer(t.Context(), mq.ConsumerConfig{Topic: "topic", Subscription: "sub", Prefetch: 1})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), budget)
	defer cancel()
	ran := make(chan struct{})
	go func() {
		defer close(ran)
		_ = cons.Run(ctx, mq.HandlerFunc(func(context.Context, *mq.Delivery) error {
			return errors.New("cannot handle it")
		}), mq.WithMaxAttempts(1), mq.WithDeadLetter("failed"), mq.WithRetryBackoff(mq.ExponentialBackoff{Base: time.Millisecond, Max: time.Millisecond}))
	}()
	m := message("poison", "order")
	m.Properties = &amqp.MessageProperties{UserID: []byte("producer")}
	rcv := f.receiver(budget)
	rcv.Deliver(m)
	disp := waitDispositions(t, rcv, 1)[0]
	cancel()
	<-ran
	st := cons.Stats()
	if disp.Disposition.Outcome != client.OutcomeAccepted || st.DeadLetterFailures != 0 || st.DeadLetterPublished != 1 {
		t.Fatalf("the delivery was settled %+v with %d dead-letter failures and %d copies, want accepted after one copy",
			disp.Disposition, st.DeadLetterFailures, st.DeadLetterPublished)
	}
}

// TestADeadLetterCopyKeepsWhatItsBrokerWouldRefuse is the mapping of Run's
// dead-letter copy: what becomes of the user-id and of an ID that was an AMQP
// binary, on a broker that checks the user-id and on one that does not.
func TestADeadLetterCopyKeepsWhatItsBrokerWouldRefuse(t *testing.T) {
	binary := []byte{0xff, 0xfe, 1}
	for _, mode := range []mq.MetadataMode{mq.MetadataNativeStrict, mq.MetadataLenientDrop, mq.MetadataAdaptive} {
		for _, checks := range []bool{false, true} {
			p := testProfile()
			p.ChecksUserID = checks
			caps, err := aq.CapabilitiesForTest(p, aq.Facts{})
			if err != nil {
				t.Fatal(err)
			}
			m, err := aq.MapperForTest(p, mode, caps, true)
			if err != nil {
				t.Fatal(err)
			}
			var got mq.Message
			if _, err := m.Decode(&got, &amqp.Message{
				Data:       [][]byte{[]byte("order")},
				Properties: &amqp.MessageProperties{UserID: []byte("producer"), MessageID: binary, CorrelationID: binary},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := m.Encode(aq.NewBuf(), &got, nil); mq.CodeOf(err) != mq.CodeInvalidArgument {
				t.Errorf("%v: forwarding the message itself = %v, want CodeInvalidArgument", mode, err)
			}
			got.Headers.Set(mq.HeaderOriginTopic, []byte("orders"))
			if err := aq.Representable(p, &got); err != nil {
				t.Errorf("%v: Representable(the copy) = %v", mode, err)
			}
			out, err := m.Encode(aq.NewBuf(), &got, nil)
			if err != nil {
				t.Errorf("%v, checks %v: Encode(the copy) = %v", mode, checks, err)
				continue
			}
			mid, _ := out.Properties.MessageID.([]byte)
			cid, _ := out.Properties.CorrelationID.([]byte)
			if !bytes.Equal(mid, binary) || !bytes.Equal(cid, binary) {
				t.Errorf("%v: the copy's IDs are %v and %v, want the binary %v", mode, out.Properties.MessageID,
					out.Properties.CorrelationID, binary)
			}
			user, origin := string(out.Properties.UserID), out.ApplicationProperties[aq.HeaderOriginUserID]
			if checks && (user != "" || origin != "producer") {
				t.Errorf("%v: the copy has user-id %q and origin %v, want none and the producer's", mode, user, origin)
			}
			if !checks && (user != "producer" || origin != nil) {
				t.Errorf("%v: the copy has user-id %q and origin %v, want the property kept", mode, user, origin)
			}
			if _, err := out.MarshalBinary(); err != nil {
				t.Errorf("%v: go-amqp cannot marshal the copy: %v", mode, err)
			}
			if !checks {
				continue
			}
			// The producer is still named after another hop and after an
			// operator sends the copy back to its topic.
			var again mq.Message
			if _, err := m.Decode(&again, out); err != nil {
				t.Fatal(err)
			}
			again.ID, again.Properties.CorrelationID = "", ""
			again.Headers.Delete(mq.HeaderOriginTopic)
			out, err = m.Encode(aq.NewBuf(), &again, nil)
			if err != nil || out.ApplicationProperties[aq.HeaderOriginUserID] != "producer" {
				t.Errorf("%v: publishing the copy again = %v, want the producer's user-id kept", mode, err)
			}
		}
	}
	// The envelope has only a string for an ID, so a copy that needs it is
	// still the caller's to see refused, and not one its reader cannot decode.
	enveloped := &mq.Message{Body: []byte("x"), ID: string(binary)}
	enveloped.Headers.Set(mq.HeaderOriginTopic, []byte("orders"))
	if _, err := mapperFor(t, mq.MetadataPortableEnvelope).Encode(aq.NewBuf(), enveloped, nil); mq.CodeOf(err) != mq.CodeInvalidArgument {
		t.Errorf("an enveloped copy with a binary ID = %v, want CodeInvalidArgument", err)
	}
}

// TestACopyNamesTheUserItMay is which name a copy keeps, for Run's dead-letter
// copy, natively and in the envelope, and for a move to the back of the queue:
// the connection's own user stays in the user-id, which the broker checked when
// the message was published, anybody else goes to HeaderOriginUserID, and a name
// already there is not replaced. A client that does not know its own user keeps
// no user-id, because the broker would refuse a wrong one.
func TestACopyNamesTheUserItMay(t *testing.T) {
	plain := aq.Config{Username: "consumer", Password: "pw", InsecurePlainSASL: true}
	external := aq.Config{Username: "consumer", SASL: aq.SASLExternal}
	for _, tc := range []struct {
		name               string
		cfg                aq.Config
		borrowed           bool
		user, origin       string
		wantUser, wantFrom string
	}{
		{"its own user", plain, false, "consumer", "", "consumer", ""},
		{"its own user, on a message from somebody else", plain, false, "consumer", "first", "consumer", "first"},
		{"another user", plain, false, "producer", "", "", "producer"},
		{"another user, on a message from a third", plain, false, "producer", "first", "", "first"},
		{"no user", plain, false, "", "first", "", "first"},
		{"EXTERNAL does not say who it is", external, false, "consumer", "", "", "consumer"},
		{"a lent connection does not say who it is", plain, true, "consumer", "", "", "consumer"},
	} {
		p := testProfile()
		p.ChecksUserID, p.Undecodable = true, aq.UndecodableToBack
		opened := func(t *testing.T) *fixture {
			peer := newPeer()
			if !tc.borrowed {
				return openWith(t, p, tc.cfg, peer)
			}
			lent, err := peer.Dial(t.Context(), "", nil)
			if err != nil {
				t.Fatal(err)
			}
			b, err := aq.BorrowForTest(t.Context(), p, tc.cfg, peer, lent)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = b.Close() })
			return &fixture{tb: t, peer: peer, b: b}
		}
		check := func(t *testing.T, user string, origin any) {
			t.Helper()
			if origin == nil {
				origin = ""
			}
			if user != tc.wantUser || origin != tc.wantFrom {
				t.Errorf("the copy has user-id %q and origin %q, want %q and %q", user, origin, tc.wantUser, tc.wantFrom)
			}
		}
		for _, enveloped := range []bool{false, true} {
			t.Run(tc.name+"/dead-letter copy, enveloped "+strconv.FormatBool(enveloped), func(t *testing.T) {
				f := opened(t)
				m := &mq.Message{Body: []byte("order")}
				m.Headers.Set(mq.HeaderOriginTopic, []byte("orders"))
				if tc.user != "" {
					m.Headers.Set(aq.HeaderUserID, []byte(tc.user))
				}
				if tc.origin != "" {
					m.Headers.Set(aq.HeaderOriginUserID, []byte(tc.origin))
				}
				mode := mq.MetadataNativeStrict
				if enveloped {
					// A repeated key is what AMQP cannot hold.
					mode = mq.MetadataAdaptive
					m.Headers.Add("k", []byte("1"))
					m.Headers.Add("k", []byte("2"))
				}
				before := m.Headers.Len()
				if err := f.sink(mq.SinkConfig{Metadata: mode}).Publish(t.Context(), m, nil); err != nil {
					t.Fatal(err)
				}
				if m.Headers.Len() != before {
					t.Error("publishing changed the caller's headers")
				}
				sent := f.peer.LastConn().Senders()[0].Sent()[0]
				if !enveloped {
					check(t, string(sent.Properties.UserID), sent.ApplicationProperties[aq.HeaderOriginUserID])
					return
				}
				var got mq.Message
				if _, err := mapperFor(t, mode).Decode(&got, sent); err != nil {
					t.Fatal(err)
				}
				user, _ := got.Headers.Get(aq.HeaderUserID)
				origin, _ := got.Headers.Get(aq.HeaderOriginUserID)
				check(t, string(user), string(origin))
			})
		}
		t.Run(tc.name+"/move to the back", func(t *testing.T) {
			f := opened(t)
			src := f.source(mq.SourceConfig{Prefetch: 4})
			bad := &amqp.Message{DeliveryTag: []byte("bad"), Sequence: [][]any{{int64(1)}}, Properties: &amqp.MessageProperties{}}
			if tc.user != "" {
				bad.Properties.UserID = []byte(tc.user)
			}
			if tc.origin != "" {
				bad.ApplicationProperties = map[string]any{aq.HeaderOriginUserID: tc.origin}
			}
			go func() { f.receiver(budget).Deliver(bad, message("good", "readable")) }()
			fetchOne(t, src, budget)
			waitDispositions(t, f.receiver(budget), 1)
			sent := f.peer.LastConn().Senders()[0].Sent()[0]
			check(t, string(sent.Properties.UserID), sent.ApplicationProperties[aq.HeaderOriginUserID])
		})
	}
}

// TestAMoveSurvivesABrokerThatKnowsTheUserByAnotherName: the copy keeps the
// user-id that equals Config.Username, and the broker knows that login by
// another name and refuses it. The copy goes again without the property, rather
// than the source reading the refusal as a user that may not publish.
func TestAMoveSurvivesABrokerThatKnowsTheUserByAnotherName(t *testing.T) {
	p := testProfile()
	p.ChecksUserID, p.Undecodable = true, aq.UndecodableToBack
	peer := newPeer()
	peer.CheckUserID("sub-1234")
	f := openWith(t, p, aq.Config{Username: "consumer", Password: "pw", InsecurePlainSASL: true}, peer)
	src := f.source(mq.SourceConfig{Prefetch: 4})
	go func() {
		f.receiver(budget).Deliver(&amqp.Message{
			DeliveryTag: []byte("bad"), Sequence: [][]any{{int64(1)}},
			Properties: &amqp.MessageProperties{UserID: []byte("consumer")},
		}, message("good", "readable"))
	}()
	fetchOne(t, src, budget)
	disp := waitDispositions(t, f.receiver(budget), 1)[0]
	if n := f.b.Stats().MovesAbandoned; disp.Disposition.Outcome != client.OutcomeAccepted || n != 0 {
		t.Fatalf("the original was settled %+v with %d move(s) abandoned, want accepted and none", disp.Disposition, n)
	}
}

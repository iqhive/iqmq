package stomp_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"testing"

	gostomp "github.com/go-stomp/stomp/v3"
	"github.com/go-stomp/stomp/v3/frame"

	mq "github.com/iqhive/iqmq"
	stomp "github.com/iqhive/iqmq/drivers/activemq/stomp"
	"github.com/iqhive/iqmq/drivers/activemq/stomp/internal/stompsrv"
	"github.com/iqhive/iqmq/internal/activemq"
)

// What an error says of a message the broker refused.
//
// Artemis answers a SEND it cannot store, or will not take from the account,
// with one sentence and then the message: its key, and the name and value of
// every header. go-stomp's error is that text, and so was this driver's, so a
// token in a header reached whatever logged the error. An iqmq error carries no
// header value and no key.

// token is what the refusals below quote, as a header's value and as the key.
const token = "t0ken-4242"

// quotedMessage is Artemis's refusal of a SEND, as captured from the pinned
// image but for the value.
func quotedMessage(value string) string {
	return "AMQ339011 Error sending message CoreMessage[messageID=26025, durable=true, userID=null, priority=4, " +
		"timestamp=Thu Dec 24 213345 GMT 2026, expiration=0, durable=true, address=orders, size=600403, " +
		"properties=TypedProperties[destination=orders, _AMQ_ROUTING_TYPE=0, receipt=1, _AMQ_GROUP_ID=" + value +
		", authorization=" + value + ", destination-type=MULTICAST]]@1570128651"
}

// quotes reports whether an error, or a broker's frame that it still holds, has
// the token or anything else of the message in it.
func quotes(err error) bool {
	text := fmt.Sprintf("%v %+v", err, err)
	held := func(f *frame.Frame) {
		if f == nil {
			return
		}
		for i := range f.Header.Len() {
			k, v := f.Header.GetAt(i)
			text += k + v
		}
		text += string(f.Body)
	}
	if e, ok := errors.AsType[gostomp.Error](err); ok {
		held(e.Frame)
	}
	if e, ok := errors.AsType[*gostomp.Error](err); ok {
		held(e.Frame)
	}
	if e, ok := errors.AsType[*stomp.ErrorFrameError](err); ok {
		text += e.Message + e.Body
	}
	return strings.Contains(text, token) || strings.Contains(text, "CoreMessage[")
}

// TestNoErrorQuotesARefusedMessage has the broker refuse a SEND in the words
// that quote the message, wherever they can reach a caller. Every error keeps
// the broker's own sentence and its code, and none has the rest.
func TestNoErrorQuotesARefusedMessage(t *testing.T) {
	t.Parallel()
	refusal := quotedMessage(token)
	for name, provoke := range map[string]func(*testing.T, *stompsrv.Server, stomp.Config) (*stomp.Backend, error){
		"the refused publication": func(t *testing.T, srv *stompsrv.Server, cfg stomp.Config) (*stomp.Backend, error) {
			b := openBackend(t, cfg)
			snk := openSink(t, b, "orders", mq.ConfirmAccepted)
			publish, _ := destinations(t, cfg, "orders", "workers")
			srv.FailSend(publish, refusal)
			err := snk.Publish(t.Context(), &mq.Message{Body: []byte("x")}, nil)
			if mq.CodeOf(err) != mq.CodeUnknown || mq.IsAmbiguous(err) || !strings.Contains(err.Error(), "names no cause") {
				t.Errorf("the publication reports %v (code %v, ambiguous=%v), want a definite Unknown that says Artemis "+
					"names no cause", err, mq.CodeOf(err), mq.IsAmbiguous(err))
			}
			return b, err
		},
		"another publication in flight": func(t *testing.T, srv *stompsrv.Server, cfg stomp.Config) (*stomp.Backend, error) {
			b := openBackend(t, cfg)
			publish, _ := destinations(t, cfg, "orders", "workers")
			answer := publishInFlight(t, srv, openSink(t, b, "orders", mq.ConfirmAccepted), publish, 1)
			if err := srv.ErrorFrame(refusal); err != nil {
				t.Fatalf("ErrorFrame: %v", err)
			}
			err := answer()
			if !mq.IsAmbiguous(err) {
				t.Errorf("the publication reports %v, want an ambiguous outcome: the refusal is not of it", err)
			}
			return b, err
		},
		"a dead-letter copy": func(t *testing.T, srv *stompsrv.Server, cfg stomp.Config) (*stomp.Backend, error) {
			cfg.DeadLetterTopic = "poison"
			b := openBackend(t, cfg)
			src, consume := openSource(t, b, cfg, srv, "orders", "workers", 4)
			copies, _ := destinations(t, cfg, "poison", "workers")
			srv.FailSend(copies, refusal)
			deliver(t, srv, consume, body("x"))
			d := fetchN(t, src, 1)
			return b, src.Settler().Nack(t.Context(), &d[0], nackOptions(t, mq.NackDeadLetter()))
		},
		"a subscription on the connection": func(t *testing.T, srv *stompsrv.Server, cfg stomp.Config) (*stomp.Backend, error) {
			b := openBackend(t, cfg)
			src, _ := openSource(t, b, cfg, srv, "orders", "workers", 4)
			if err := srv.ErrorFrame(refusal); err != nil {
				t.Fatalf("ErrorFrame: %v", err)
			}
			return b, fetchError(t, src, budget)
		},
		"a management request": func(t *testing.T, srv *stompsrv.Server, cfg stomp.Config) (*stomp.Backend, error) {
			cfg.VerifyQueueAddress = true
			b := openBackend(t, cfg)
			srv.FailSend(managementAddress, refusal)
			_, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: "orders", Subscription: "workers", Prefetch: 4})
			return b, err
		},
		"the answer to a management request": func(t *testing.T, srv *stompsrv.Server, cfg stomp.Config) (*stomp.Backend, error) {
			cfg.VerifyQueueAddress = true
			b := openBackend(t, cfg)
			opened := make(chan error, 1)
			go func() {
				_, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: "orders", Subscription: "workers", Prefetch: 4})
				opened <- err
			}()
			_, err := awaitQuestion(srv, 1)
			if err == nil {
				err = srv.ErrorFrame(refusal)
			}
			if err != nil {
				t.Errorf("refusing the question: %v", err)
			}
			return b, <-opened
		},
		"a dial": func(t *testing.T, srv *stompsrv.Server, cfg stomp.Config) (*stomp.Backend, error) {
			b := openBackend(t, cfg)
			srv.RefuseConnects(refusal)
			_, err := b.OpenSource(t.Context(), mq.SourceConfig{Topic: "orders", Subscription: "workers", Prefetch: 4})
			return b, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := artemisServer(t)
			b, err := provoke(t, srv, errorFrameConfig(srv, activemq.Artemis))
			if err == nil || !strings.Contains(err.Error(), "AMQ339011 Error sending message") {
				t.Errorf("the error is %v, want the broker's own sentence", err)
			}
			if quotes(err) {
				t.Errorf("the error quotes the message: %v", err)
			}
			if h := b.Health(); quotes(h.Err) {
				t.Errorf("health quotes the message: %v", h.Err)
			}
		})
	}
}

// TestAHeaderValueDoesNotDecideWhatARefusalMeans refuses messages whose
// headers hold the phrases that this driver knows a failure by. The refusal is
// the same for each. Its text was read whole, so a header that said "EOF" made it
// a lost connection, ambiguous and retryable, and put the message in Health.
func TestAHeaderValueDoesNotDecideWhatARefusalMeans(t *testing.T) {
	t.Parallel()
	for _, value := range []string{
		"EOF", "connection closed", "connection reset by peer", "read timeout", "msg receipt timeout",
		"does not have permission", "Destination does not exist", "not authorized", "or password is invalid",
		"The maximum frame size was exceeded",
	} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()
			srv := artemisServer(t)
			cfg := errorFrameConfig(srv, activemq.Artemis)
			b := openBackend(t, cfg)
			snk := openSink(t, b, "orders", mq.ConfirmAccepted)
			publish, _ := destinations(t, cfg, "orders", "workers")
			srv.FailSend(publish, quotedMessage(value))
			err := snk.Publish(t.Context(), &mq.Message{Body: []byte("x")}, nil)
			if mq.CodeOf(err) != mq.CodeUnknown || mq.IsAmbiguous(err) || mq.IsRetryable(err) {
				t.Errorf("the refusal is %v, ambiguous=%v, retryable=%v, want a definite Unknown: %v",
					mq.CodeOf(err), mq.IsAmbiguous(err), mq.IsRetryable(err), err)
			}
			if h := b.Health(); quotes(h.Err) {
				t.Errorf("health quotes the message: %v", h.Err)
			}
		})
	}
}

// logged is what has been written to the log package.
type logged struct {
	mu  sync.Mutex
	out bytes.Buffer
}

// Write implements [io.Writer].
func (l *logged) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.out.Write(p)
}

// TestARefusedMessageIsNotLogged ends a subscription with an ERROR frame that
// quotes a message. go-stomp logs the whole of one, by default through the log
// package.
//
// It is not parallel: the log package has one output for the process.
func TestARefusedMessageIsNotLogged(t *testing.T) {
	var l logged
	was := log.Writer()
	log.SetOutput(&l)
	defer log.SetOutput(was)
	srv := artemisServer(t)
	cfg := errorFrameConfig(srv, activemq.Artemis)
	src, _ := openSource(t, openBackend(t, cfg), cfg, srv, "orders", "workers", 4)
	if err := srv.ErrorFrame(quotedMessage(token)); err != nil {
		t.Fatalf("ErrorFrame: %v", err)
	}
	if err := fetchError(t, src, budget); err == nil {
		t.Fatal("the fetch reported nothing after its subscription's ERROR frame")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if strings.Contains(l.out.String(), token) {
		t.Errorf("the message was logged: %s", l.out.String())
	}
}

// TestARefusedMessageIsNotQuotedOnABroker publishes a message with more headers
// than a real Artemis stores for one message, 300,000 octets of them, which is
// a refusal that any account meets with the pinned image's settings.
func TestARefusedMessageIsNotQuotedOnABroker(t *testing.T) {
	cfg, ok := brokersAt(t)["artemis"]
	if !ok {
		t.Skip("set IQMQ_ARTEMIS_ADDR and IQMQ_ARTEMIS_AUTOCREATE=1 to run this against Artemis, whose refusal is the question")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*budget)
	defer cancel()
	b := collisionBackend(ctx, t, cfg)
	sourceOn(ctx, t, b, "orders", 1)
	snk, err := b.OpenSink(ctx, mq.SinkConfig{Topic: "orders", Confirmation: mq.ConfirmAccepted})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	m := &mq.Message{Key: []byte(token), Body: []byte("x")}
	for i := range 5 {
		m.Headers.Set(fmt.Sprintf("h%d", i), []byte(strings.Repeat(token, 6000)))
	}
	err = snk.Publish(ctx, m, nil)
	if err == nil {
		t.Fatal("Artemis took the message, so this shows nothing about its refusal")
	}
	t.Logf("the refusal: %.600v", err)
	if quotes(err) || len(err.Error()) > 2000 {
		t.Errorf("the refusal quotes the message, in %d octets", len(err.Error()))
	}
	if !strings.Contains(err.Error(), "AMQ339011") || mq.CodeOf(err) != mq.CodeUnknown || mq.IsAmbiguous(err) {
		t.Errorf("the refusal is %v (ambiguous=%v), want a definite Unknown with Artemis's code", mq.CodeOf(err), mq.IsAmbiguous(err))
	}
	if h := b.Health(); quotes(h.Err) {
		t.Errorf("health quotes the message, in %d octets", len(h.Err.Error()))
	}
}

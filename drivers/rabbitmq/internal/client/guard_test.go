package client_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
)

// slowChannel records its writes in the order they begin and end, and parks a
// publish and a close until the test lets them go.
type slowChannel struct {
	client.Channel
	mu              sync.Mutex
	wrote           []string
	publish, closed chan struct{}
	// gone is whether the broker has closed the channel.
	gone bool
}

func (c *slowChannel) record(s string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wrote = append(c.wrote, s)
}

func (c *slowChannel) writes() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.wrote)
}

func (c *slowChannel) PublishWithContext(context.Context, string, string, bool, bool, amqp.Publishing) error {
	c.record("method")
	<-c.publish
	c.record("body")
	return nil
}

func (c *slowChannel) Close() error {
	if c.gone {
		return nil
	}
	c.record("close")
	<-c.closed
	return nil
}

func (c *slowChannel) Cancel(string, bool) error     { c.record("cancel"); return nil }
func (c *slowChannel) Ack(uint64, bool) error        { c.record("ack"); return nil }
func (c *slowChannel) Nack(uint64, bool, bool) error { c.record("nack"); return nil }
func (c *slowChannel) Reject(uint64, bool) error     { c.record("reject"); return nil }
func (c *slowChannel) IsClosed() bool                { return c.gone }

type slowConn struct {
	client.Conn
	ch client.Channel
}

func (c slowConn) Channel() (client.Channel, error) { return c.ch, nil }

// TestAGuardedChannelWritesWhole: a cancel and a close wait for the publish under
// way, and nothing follows the close, which RabbitMQ would answer with a 504.
// The writes refused say so at once and do not wait for the broker's answer to
// the close, and a second close writes no second frame.
func TestAGuardedChannelWritesWhole(t *testing.T) {
	raw := &slowChannel{publish: make(chan struct{}), closed: make(chan struct{})}
	ch, err := client.Guard(slowConn{ch: raw}).Channel()
	if err != nil {
		t.Fatal(err)
	}
	until := func(n int) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); len(raw.writes()) < n; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("the channel wrote %v, want %d writes", raw.writes(), n)
			}
		}
	}
	var wg sync.WaitGroup
	wg.Go(func() { _ = ch.PublishWithContext(t.Context(), "", "q", false, false, amqp.Publishing{}) })
	until(1)
	wg.Go(func() { _ = ch.Cancel("tag", true) })
	time.Sleep(20 * time.Millisecond)
	if got := raw.writes(); len(got) != 1 {
		t.Fatalf("a cancel during a publish wrote %v", got)
	}
	close(raw.publish)
	until(3)
	wg.Go(func() { _ = ch.Close() })
	wg.Go(func() { _ = ch.Close() })
	until(4)
	if !ch.IsClosed() {
		t.Error("a channel whose close has begun does not read as closed")
	}
	for name, write := range map[string]func() error{
		"publish": func() error { return ch.PublishWithContext(t.Context(), "", "q", false, false, amqp.Publishing{}) },
		"ack":     func() error { return ch.Ack(1, false) },
		"nack":    func() error { return ch.Nack(1, false, true) },
		"reject":  func() error { return ch.Reject(1, true) },
		"cancel":  func() error { return ch.Cancel("tag", true) },
	} {
		if err := write(); !errors.Is(err, amqp.ErrClosed) {
			t.Errorf("a %s after the close = %v, want amqp.ErrClosed", name, err)
		}
	}
	close(raw.closed)
	wg.Wait()
	if got, want := raw.writes(), []string{"method", "body", "cancel", "close"}; !slices.Equal(got, want) {
		t.Errorf("the channel wrote %v, want %v", got, want)
	}
}

// TestACloseOfAClosedChannelWaitsForNothing: amqp091 answers the close of a
// channel the broker has closed at once. A publish parked in a socket the broker
// has stopped reading must not hold that up until the alarm clears.
func TestACloseOfAClosedChannelWaitsForNothing(t *testing.T) {
	raw := &slowChannel{publish: make(chan struct{}), gone: true}
	ch, err := client.Guard(slowConn{ch: raw}).Channel()
	if err != nil {
		t.Fatal(err)
	}
	published := make(chan struct{})
	go func() {
		defer close(published)
		_ = ch.PublishWithContext(t.Context(), "", "q", false, false, amqp.Publishing{})
	}()
	for len(raw.writes()) == 0 {
		time.Sleep(time.Millisecond)
	}
	closed := make(chan error, 1)
	go func() { closed <- ch.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Errorf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("the close waited for the parked publish")
	}
	close(raw.publish)
	<-published
}

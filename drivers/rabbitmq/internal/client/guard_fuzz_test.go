package client_test

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/iqhive/iqmq/drivers/rabbitmq/internal/client"
)

// frameChannel records what reaches the wire as amqp091 would write it: a
// publish in three frames, everything else in one.
type frameChannel struct {
	client.Channel
	mu     sync.Mutex
	frames []string
	closed bool
}

func (c *frameChannel) frame(s string) {
	c.mu.Lock()
	c.frames = append(c.frames, s)
	c.mu.Unlock()
	runtime.Gosched() // where another goroutine's frame would get in between
}

func (c *frameChannel) PublishWithContext(context.Context, string, string, bool, bool, amqp.Publishing) error {
	c.frame("method")
	c.frame("header")
	c.frame("body")
	return nil
}

func (c *frameChannel) Ack(uint64, bool) error        { c.frame("ack"); return nil }
func (c *frameChannel) Nack(uint64, bool, bool) error { c.frame("nack"); return nil }
func (c *frameChannel) Reject(uint64, bool) error     { c.frame("reject"); return nil }
func (c *frameChannel) Cancel(string, bool) error     { c.frame("cancel"); return nil }

// Close writes nothing for a channel that is closed already, as amqp091's.
func (c *frameChannel) Close() error {
	if c.IsClosed() {
		return nil
	}
	c.frame("close")
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return nil
}

func (c *frameChannel) IsClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

type frameConn struct {
	client.Conn
	ch *frameChannel
}

func (c frameConn) Channel() (client.Channel, error) { return c.ch, nil }

// FuzzGuardedChannel runs two scripts of channel operations beside each other.
// Whatever they hold, every publish is whole on the wire, the close is written
// once and last, and an operation is written exactly when it reports no error.
func FuzzGuardedChannel(f *testing.F) {
	f.Add([]byte{0, 0, 0, 5}, []byte{4, 0, 1})
	f.Add([]byte{0, 1, 2, 3}, []byte{5, 5, 0})
	f.Add([]byte{5}, []byte{0, 0, 0, 0})
	f.Add([]byte{4, 0}, []byte{0, 4})
	f.Fuzz(func(t *testing.T, one, two []byte) {
		const most = 64
		raw := &frameChannel{}
		ch, err := client.Guard(frameConn{ch: raw}).Channel()
		if err != nil {
			t.Fatal(err)
		}
		var (
			wg    sync.WaitGroup
			mu    sync.Mutex
			wrote int // the frames of the operations that reported no error
		)
		run := func(script []byte) {
			defer wg.Done()
			for _, b := range script[:min(len(script), most)] {
				var err error
				frames := 1
				switch b % 6 {
				case 0:
					err, frames = ch.PublishWithContext(t.Context(), "", "q", false, false, amqp.Publishing{}), 3
				case 1:
					err = ch.Ack(1, false)
				case 2:
					err = ch.Nack(1, false, true)
				case 3:
					err = ch.Reject(1, true)
				case 4:
					err = ch.Cancel("c", true)
				case 5:
					err, frames = ch.Close(), 0
					if err != nil {
						t.Errorf("Close: %v", err)
					}
				}
				switch {
				case err == nil:
					mu.Lock()
					wrote += frames
					mu.Unlock()
				case !errors.Is(err, amqp.ErrClosed):
					t.Errorf("operation %d = %v, want nil or ErrClosed", b%6, err)
				}
			}
		}
		wg.Add(2)
		go run(one)
		go run(two)
		wg.Wait()
		if err := ch.Close(); err != nil {
			t.Errorf("the last Close: %v", err)
		}

		next := map[string]string{"method": "header", "header": "body"}
		for i, fr := range raw.frames {
			if want := next[fr]; want != "" && (i+1 == len(raw.frames) || raw.frames[i+1] != want) {
				t.Fatalf("a publish was cut at frame %d: %v", i, raw.frames)
			}
			if fr == "close" && i != len(raw.frames)-1 {
				t.Fatalf("frames follow the close: %v", raw.frames)
			}
		}
		if got := len(raw.frames); got != wrote+1 {
			t.Errorf("%d frames were written, want the %d of the operations that succeeded and one close: %v", got, wrote, raw.frames)
		}
	})
}

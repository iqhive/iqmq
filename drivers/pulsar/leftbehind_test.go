package pulsar_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	pd "github.com/iqhive/iqmq/drivers/pulsar"
)

// neverReturnsEnv, set to anything, makes this process the child of
// [TestCloseReturnsWhenASubscribeNeverDoes].
const neverReturnsEnv = "IQMQ_PULSAR_SUBSCRIBE_NEVER_RETURNS"

// TestCloseReturnsWhenASubscribeNeverDoes runs [TestSubscribeThatNeverReturns]
// in a child process, because the goroutines of the call it is about stay for
// as long as the process does.
func TestCloseReturnsWhenASubscribeNeverDoes(t *testing.T) {
	if os.Getenv(neverReturnsEnv) != "" {
		t.Skip("this process is the child; TestSubscribeThatNeverReturns is the subject")
	}
	t.Parallel()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSubscribeThatNeverReturns$", "-test.v", "-test.count=1")
	cmd.Env = append(os.Environ(), neverReturnsEnv+"=1")
	raw, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(raw), "--- PASS: TestSubscribeThatNeverReturns") {
		t.Fatalf("the child process did not pass (%v):\n%s", err, raw)
	}
}

// TestSubscribeThatNeverReturns is the child half of
// [TestCloseReturnsWhenASubscribeNeverDoes], and skips unless that test started
// it.
//
// It runs pulsar-client-go itself against a [movingBroker]. The backend's Close
// waited for such a Subscribe for ever. Once Close has left the call behind and
// closed the client, the consumer of the partition that had stayed connected
// dials the broker again through the closed client. Nothing would close that
// connection, so it has to be refused, and the consumer has to give up.
func TestSubscribeThatNeverReturns(t *testing.T) {
	if os.Getenv(neverReturnsEnv) == "" {
		t.Skip("run in a child process by TestCloseReturnsWhenASubscribeNeverDoes")
	}
	w := newMovingBroker(t)
	b, err := pd.OpenBackend(t.Context(), pd.Config{
		ServiceURL: "pulsar://" + w.ln.Addr().String(), OperationTimeout: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	opened := make(chan error, 1)
	go func() {
		_, err := b.OpenSource(context.Background(), mq.SourceConfig{
			Topic: "orders", Subscription: "workers", Prefetch: 4, Metadata: mq.MetadataNativeStrict,
		})
		opened <- err
	}()
	select {
	case <-w.refused:
	case err := <-opened:
		t.Fatalf("OpenSource = %v before the broker had refused a partition", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the client never asked for every partition")
	}
	select {
	case err := <-opened:
		t.Fatalf("OpenSource = %v: this pulsar-client-go returns from the Subscribe, so the test shows nothing", err)
	case <-time.After(200 * time.Millisecond):
	}

	closed := make(chan error, 1)
	go func() { closed <- b.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Errorf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close is still waiting for the Subscribe that never returns")
	}
	select {
	case err := <-opened:
		if !errors.Is(err, mq.ErrClosed) {
			t.Errorf("OpenSource without a deadline = %v once the backend had closed, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Error("OpenSource without a deadline has not returned though the backend has closed")
	}

	waitFor(t, "the partition that had stayed connected to dial again", func() bool { return w.dialled() > 1 })
	waitFor(t, "the closed client to have no connection open", func() bool { return w.connected() == 0 })
	// One try to connect again lasts OperationTimeout and dials a few times.
	time.Sleep(time.Second)
	n := w.dialled()
	time.Sleep(time.Second)
	if again := w.dialled() - n; again != 0 {
		t.Errorf("the closed client was still dialling the broker a second after Close, %d time(s) in the next one", again)
	}
}

// movingBroker speaks as much of Pulsar's binary protocol as a subscribe on a
// topic of three partitions takes. It moves the first partition to another
// broker as soon as it has a consumer, and refuses the second one's consumer
// once the first has begun to follow and the third is connected.
//
// pulsar-client-go v0.21 then closes the consumers it has made, one after the
// other. The first never answers: it is waiting for its dispatcher to empty
// its queue, and the dispatchers start once every partition is open.
type movingBroker struct {
	ln net.Listener
	wg sync.WaitGroup
	// refused is closed once the second partition's consumer is refused.
	refused chan struct{}

	// mu guards the rest: the connections open and how many there have been,
	// how often the first partition was looked up, and the subscribe of the
	// second that waits for its answer.
	mu      sync.Mutex
	conns   map[net.Conn]struct{}
	dials   int
	moved   int
	third   bool
	pending func()
}

func newMovingBroker(t *testing.T) *movingBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	w := &movingBroker{ln: ln, refused: make(chan struct{}), conns: map[net.Conn]struct{}{}}
	w.wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			w.mu.Lock()
			w.conns[c] = struct{}{}
			w.dials++
			w.mu.Unlock()
			w.wg.Go(func() {
				w.serve(c)
				_ = c.Close()
				w.mu.Lock()
				delete(w.conns, c)
				w.mu.Unlock()
			})
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		w.mu.Lock()
		for c := range w.conns {
			_ = c.Close()
		}
		w.mu.Unlock()
		w.wg.Wait()
	})
	return w
}

// dialled is how many connections there have been.
func (w *movingBroker) dialled() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.dials
}

// connected is how many of them are open.
func (w *movingBroker) connected() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.conns)
}

// The commands, by their type, which is also the number of the field a
// BaseCommand carries each in (PulsarApi.proto).
const (
	cmdConnect       = 2
	cmdConnected     = 3
	cmdSubscribe     = 4
	cmdSuccess       = 13
	cmdError         = 14
	cmdCloseConsumer = 16
	cmdPing          = 18
	cmdPong          = 19
	cmdPartitions    = 21
	cmdPartitionsAre = 22
	cmdLookup        = 23
	cmdLookupIs      = 24
)

// serve answers one connection's commands until it closes.
func (w *movingBroker) serve(c net.Conn) {
	r := bufio.NewReader(c)
	for {
		var size [8]byte
		if _, err := io.ReadFull(r, size[:]); err != nil {
			return
		}
		frame := make([]byte, binary.BigEndian.Uint32(size[:4])-4)
		if _, err := io.ReadFull(r, frame); err != nil {
			return
		}
		nums, strs := protoFields(frame[:binary.BigEndian.Uint32(size[4:])])
		cmd := nums[1]
		nums, strs = protoFields(strs[cmd])
		w.answer(c, cmd, nums, strs)
	}
}

func (w *movingBroker) answer(c net.Conn, cmd uint64, nums map[uint64]uint64, strs map[uint64][]byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	send := func(cmd uint64, fields ...any) { _, _ = c.Write(protoCommand(cmd, fields...)) }
	switch cmd {
	case cmdConnect:
		send(cmdConnected, 1, "model")
	case cmdPing:
		send(cmdPong)
	case cmdPartitions:
		send(cmdPartitionsAre, 1, 3, 2, nums[2], 3, 0)
	case cmdLookup:
		if strings.HasSuffix(string(strs[1]), "-partition-0") {
			w.moved++
		}
		send(cmdLookupIs, 1, "pulsar://"+w.ln.Addr().String(), 3, 1, 4, nums[2], 5, 1)
	case cmdCloseConsumer:
		send(cmdSuccess, 1, nums[2])
	case cmdSubscribe:
		consumer, request := nums[4], nums[5]
		switch topic := string(strs[1]); topic[strings.LastIndexByte(topic, '-')+1:] {
		case "0":
			send(cmdSuccess, 1, request)
			send(cmdCloseConsumer, 1, consumer, 2, 0)
		case "1":
			w.pending = func() { send(cmdError, 1, request, 2, 6, 3, "Namespace bundle is being unloaded") }
		case "2":
			send(cmdSuccess, 1, request)
			w.third = true
		}
	}
	if w.pending != nil && w.moved > 1 && w.third {
		w.pending()
		w.pending = nil
		close(w.refused)
	}
}

// protoCommand is a BaseCommand of the type cmd in its frame. fields are the
// command's own, each a number and its value.
func protoCommand(cmd uint64, fields ...any) []byte {
	var sub []byte
	for i := 0; i < len(fields); i += 2 {
		n := uint64(fields[i].(int))
		switch v := fields[i+1].(type) {
		case int:
			sub = binary.AppendUvarint(binary.AppendUvarint(sub, n<<3), uint64(v))
		case uint64:
			sub = binary.AppendUvarint(binary.AppendUvarint(sub, n<<3), v)
		case string:
			sub = append(binary.AppendUvarint(binary.AppendUvarint(sub, n<<3|2), uint64(len(v))), v...)
		}
	}
	body := binary.AppendUvarint(binary.AppendUvarint(nil, 1<<3), cmd)
	body = append(binary.AppendUvarint(binary.AppendUvarint(body, cmd<<3|2), uint64(len(sub))), sub...)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(body)+4))
	return append(binary.BigEndian.AppendUint32(frame, uint32(len(body))), body...)
}

// protoFields are a protobuf message's numbers and its strings, by field. No
// command the model reads holds anything else.
func protoFields(b []byte) (nums map[uint64]uint64, strs map[uint64][]byte) {
	nums, strs = map[uint64]uint64{}, map[uint64][]byte{}
	for len(b) > 0 {
		key, n := binary.Uvarint(b)
		b = b[n:]
		v, n := binary.Uvarint(b)
		b = b[n:]
		if key&7 == 2 {
			strs[key>>3], b = b[:v], b[v:]
			continue
		}
		nums[key>>3] = v
	}
	return nums, strs
}

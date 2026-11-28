package jetstream

import (
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"

	mq "github.com/iqhive/iqmq"
)

// TestARefusalBetweenTheSnapshotReadsHidesNoLaterRefusal holds the order of
// a confirmation's two snapshot reads. A refusal of another subscription is
// made and counted between them, on a connection whose last error was not a
// refusal before; the consumer then fits. Read last error first, the refusal
// was in the count snapshot while the last error looked new, the
// confirmation owed a count already heard, and a consumer opened past the
// limit afterwards had its count swallowed by that debt and opened with a nil
// error. Read the other way round, the fitting consumer can at worst be
// refused once, retryably, and the one past the limit is refused.
func TestARefusalBetweenTheSnapshotReadsHidesNoLaterRefusal(t *testing.T) {
	// The reply subscription, one consumer's inbox, and one free.
	srv, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		JetStream: true, StoreDir: t.TempDir(), MaxSubs: 3,
	})
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("the server did not become ready")
	}
	t.Cleanup(func() { srv.Shutdown(); srv.WaitForShutdown() })
	b, err := OpenBackend(t.Context(), Config{
		Addrs: []string{srv.ClientURL()}, Stream: "LIMIT", SubjectPrefix: "limit", ManageStream: true, AckWait: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	open := func(topic string) (mq.Source, error) {
		return b.OpenSource(t.Context(), mq.SourceConfig{Topic: topic, Subscription: "s-" + topic, Prefetch: 1})
	}
	held, err := open("held")
	if err != nil {
		t.Fatalf("the consumer within the limit: %v", err)
	}
	t.Cleanup(func() { _ = held.Close() })

	// Between the reads: fill the free slot, have one more subscription
	// refused and counted, then free the slot again.
	b.betweenReads = func() {
		b.betweenReads = nil
		fill, err := b.nc.Subscribe("noise.fill", func(*natsgo.Msg) {})
		if err != nil {
			t.Errorf("filling the free slot: %v", err)
			return
		}
		heard := b.mark().heard
		if _, err := b.nc.Subscribe("noise.refused", func(*natsgo.Msg) {}); err != nil {
			t.Errorf("subscribing past the limit: %v", err)
		}
		_ = b.nc.Flush()
		for deadline := time.Now().Add(5 * time.Second); b.mark().heard == heard; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Error("the refusal between the reads was never counted")
				break
			}
		}
		_ = fill.Unsubscribe()
		_ = b.nc.Flush()
	}
	fits, err := open("fits")
	if mq.CodeOf(err) == mq.CodeResourceExhausted {
		fits, err = open("fits")
	}
	if err != nil {
		t.Fatalf("a consumer within the limit: %v (code %v)", err, mq.CodeOf(err))
	}
	t.Cleanup(func() { _ = fits.Close() })
	past, err := open("past")
	if err == nil {
		_ = past.Close()
		t.Fatal("a consumer past the limit opened with a nil error after a refusal had landed between the snapshot reads")
	}
	if mq.CodeOf(err) != mq.CodeResourceExhausted {
		t.Fatalf("a consumer past the limit = %v (code %v), want ResourceExhausted", err, mq.CodeOf(err))
	}
}

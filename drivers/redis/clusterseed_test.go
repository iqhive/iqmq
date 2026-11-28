package redis_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/rueidis"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	rd "github.com/iqhive/iqmq/drivers/redis"
	"github.com/iqhive/iqmq/internal/streams"
	"github.com/iqhive/iqmq/internal/streams/fakestreams"
	"github.com/iqhive/iqmq/internal/streams/respsrv"
)

// clusterMaster is one of the two masters of an in-memory Redis Cluster whose
// masters share one data set. It owns the slots lo to hi, answers MOVED to
// the other master for a key on any other slot, and answers INFO cluster and
// CLUSTER SLOTS as a cluster node does. It answers the CLUSTER subcommand
// refuse names ("*" for every one) as Redis 7.4 answers a user the ACL refuses
// it. mu guards the addresses, which are known only once both masters listen.
type clusterMaster struct {
	*fakestreams.Server
	lo, hi int
	refuse string

	mu    sync.Mutex
	other string
	slots streams.Value
}

func (m *clusterMaster) Do(ctx context.Context, c streams.Cmd) (streams.Value, error) {
	m.mu.Lock()
	other, slots := m.other, m.slots
	m.mu.Unlock()
	switch verb := strings.ToUpper(c.Tokens[0]); {
	case verb == "INFO" && len(c.Tokens) > 1 && strings.EqualFold(c.Tokens[1], "cluster"):
		return streams.Str("# Cluster\r\ncluster_enabled:1\r\n"), nil
	case verb == "CLUSTER" && len(c.Tokens) > 1:
		if sub := strings.ToLower(c.Tokens[1]); m.refuse == "*" || m.refuse == sub {
			return streams.Nil(), errors.New("NOPERM User iqmq has no permissions to run the 'cluster|" + sub + "' command")
		}
		if strings.EqualFold(c.Tokens[1], "slots") {
			return slots, nil
		}
	}
	if key := firstKeyOf(c.Tokens); key != "" {
		if slot := slotOf(key); slot < m.lo || slot > m.hi {
			return streams.Nil(), errors.New("MOVED " + strconv.Itoa(slot) + " " + other)
		}
	}
	return m.Server.Do(ctx, c)
}

// firstKeyOf is the key a command the driver sends names first, or "" for a
// command that names none.
func firstKeyOf(tokens []string) string {
	switch strings.ToUpper(tokens[0]) {
	case "XADD", "XAUTOCLAIM", "XACK", "XPENDING", "XCLAIM", "XLEN", "XRANGE", "EXISTS", "DEL", "ZCARD":
		if len(tokens) > 1 {
			return tokens[1]
		}
	case "XGROUP", "XINFO":
		if len(tokens) > 2 {
			return tokens[2]
		}
	case "EVALSHA", "EVAL":
		if len(tokens) > 3 && tokens[2] != "0" {
			return tokens[3]
		}
	case "XREADGROUP":
		for i, tok := range tokens {
			if strings.EqualFold(tok, "STREAMS") && i+1 < len(tokens) {
				return tokens[i+1]
			}
		}
	}
	return ""
}

// slotOf is Redis Cluster's hash slot of key: CRC16 (XMODEM) of its hash tag,
// or of the whole key when it has none, modulo 16384.
func slotOf(key string) int {
	if open := strings.IndexByte(key, '{'); open >= 0 {
		if n := strings.IndexByte(key[open+1:], '}'); n > 0 {
			key = key[open+1 : open+1+n]
		}
	}
	var crc uint16
	for i := range len(key) {
		crc ^= uint16(key[i]) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return int(crc) % 16384
}

// serveCluster starts the two masters of a server reporting version, the
// CLUSTER subcommand refuse names refused (see clusterMaster), and returns the
// address of the one that owns the driver's XAUTOCLAIM probe key, the shared
// data set, and a report of whether a topic's slot is on that master.
func serveCluster(t *testing.T, refuse, version string) (seed string, fake *fakestreams.Server, onSeed func(topic string) bool) {
	t.Helper()
	fake = fakestreams.New(fakestreams.Options{AOF: true, Version: version})
	a := &clusterMaster{Server: fake, lo: 0, hi: 8191, refuse: refuse}
	b := &clusterMaster{Server: fake, lo: 8192, hi: 16383, refuse: refuse}
	if slotOf("{iqmq-xautoclaim-probe}") > 8191 {
		a, b = b, a
	}
	serve := func(m *clusterMaster) (string, int) {
		srv, err := respsrv.Serve(m, respsrv.Options{Version: version})
		if err != nil {
			t.Fatalf("respsrv.Serve: %v", err)
		}
		t.Cleanup(func() { _ = srv.Close() })
		host, port, _ := strings.Cut(srv.Addr(), ":")
		p, _ := strconv.Atoi(port)
		return host, p
	}
	aHost, aPort := serve(a)
	bHost, bPort := serve(b)
	node := func(m *clusterMaster, host string, port int) streams.Value {
		return streams.Arr(streams.Int(int64(m.lo)), streams.Int(int64(m.hi)),
			streams.Arr(streams.Str(host), streams.Int(int64(port)), streams.Str("node-"+strconv.Itoa(port))))
	}
	slots := streams.Arr(node(a, aHost, aPort), node(b, bHost, bPort))
	a.mu.Lock()
	a.other, a.slots = bHost+":"+strconv.Itoa(bPort), slots
	a.mu.Unlock()
	b.mu.Lock()
	b.other, b.slots = aHost+":"+strconv.Itoa(aPort), slots
	b.mu.Unlock()
	return aHost + ":" + strconv.Itoa(aPort), fake, func(topic string) bool {
		s := slotOf("{" + topic + "}")
		return s >= a.lo && s <= a.hi
	}
}

// clusterConfig is the configuration the cluster tests open with.
func clusterConfig(fake *fakestreams.Server) rd.Config {
	return rd.Config{
		AckDeadline:   testLease,
		ClaimInterval: time.Hour,
		Block:         time.Millisecond,
		AutoCreate:    true,
		Clock:         fakeClock{fake},
	}
}

// topicsAround is one topic on the seed's slots and one on the other
// master's.
func topicsAround(onSeed func(string) bool) (here, there string) {
	for i := 0; here == "" || there == ""; i++ {
		topic := "cluster.topic." + strconv.Itoa(i)
		if onSeed(topic) {
			here = topic
		} else {
			there = topic
		}
	}
	return here, there
}

// TestARedirectASingleNodeClientCannotFollowIsInvalidConfig: a rueidis
// client built with ForceSingleClient for one node of a cluster cannot follow
// a MOVED, so the redirect fails every command for that slot whatever is
// retried. It was reported as the MOVED a cluster client meets while a slot
// moves, Unavailable and retryable, and a caller retried it for good. It is
// a definite CodeInvalidConfig on every path a command takes (one command, a
// pipeline, a pinned connection), and a topic on the node's own slots still
// works.
func TestARedirectASingleNodeClientCannotFollowIsInvalidConfig(t *testing.T) {
	seed, fake, onSeed := serveCluster(t, "", "7.4.2")
	client, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{seed}, DisableCache: true, ForceSingleClient: true})
	if err != nil {
		t.Fatalf("rueidis.NewClient: %v", err)
	}
	b, err := rd.BackendWithClient(t.Context(), client, driverkit.ClientOwned, clusterConfig(fake))
	if err != nil {
		client.Close()
		t.Fatalf("BackendWithClient: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	here, there := topicsAround(onSeed)
	paths := []struct {
		name    string
		confirm mq.ConfirmationMode
		publish func(sink mq.Sink, topic string) error
	}{
		{"Publish", mq.ConfirmDefault, func(sink mq.Sink, topic string) error {
			return sink.Publish(t.Context(), &mq.Message{Topic: topic, Body: []byte("x")}, nil)
		}},
		{"PublishBatch", mq.ConfirmDefault, func(sink mq.Sink, topic string) error {
			msgs := []*mq.Message{{Topic: topic, Body: []byte("x")}, {Topic: topic, Body: []byte("y")}}
			err := sink.(mq.BatchSink).PublishBatch(t.Context(), msgs, nil)
			if be, ok := errors.AsType[*mq.BatchError](err); ok {
				return errors.Join(be.Errs...)
			}
			return err
		}},
		{"a durable Publish", mq.ConfirmDurable, func(sink mq.Sink, topic string) error {
			return sink.Publish(t.Context(), &mq.Message{Topic: topic, Body: []byte("x")}, nil)
		}},
	}
	for _, p := range paths {
		t.Run(p.name, func(t *testing.T) {
			publish := func(topic string) error {
				sink, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic, Confirmation: p.confirm})
				if err != nil {
					return err
				}
				defer func() { _ = sink.Close() }()
				return p.publish(sink, topic)
			}
			if err := publish(here); err != nil {
				t.Fatalf("a topic on the node's own slots: %v", err)
			}
			err := publish(there)
			if mq.CodeOf(err) != mq.CodeInvalidConfig || mq.IsRetryable(err) || mq.IsAmbiguous(err) ||
				!strings.Contains(err.Error(), "CLUSTER SLOTS") {
				t.Errorf("a topic on another master's slot over a single-node client: %v (code %v, retryable %v, "+
					"ambiguous %v), want a definite CodeInvalidConfig that says what to change",
					err, mq.CodeOf(err), mq.IsRetryable(err), mq.IsAmbiguous(err))
			}
		})
	}
}

// TestOneSeedOfAClusterWhoseSlotsTheACLHidesIsRefusedAtOpen: Open with one
// address of a cluster, as a user the ACL refuses CLUSTER. rueidis then
// builds a single-node client without a word (it does so whenever the
// topology read fails with "cluster" in its text, which the ACL's refusal
// has), so the open succeeded and every topic on another master's slots failed
// with a MOVED reported as retryable, for good. The open is refused instead,
// definite, with what to change: Forbidden with the ACL's refusal, as goredis
// refuses the same user, and invalid configuration when the refusal was of
// CLUSTER SHARDS, which rueidis asks on Redis 8, and CLUSTER SLOTS answers.
func TestOneSeedOfAClusterWhoseSlotsTheACLHidesIsRefusedAtOpen(t *testing.T) {
	for _, tc := range []struct {
		name, refuse, version string
		code                  mq.ErrorCode
	}{
		{"CLUSTER refused, Redis 7.4", "*", "7.4.2", mq.CodeForbidden},
		{"CLUSTER SHARDS refused, Redis 8.2", "shards", "8.2.1", mq.CodeInvalidConfig},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seed, fake, _ := serveCluster(t, tc.refuse, tc.version)
			cfg := clusterConfig(fake)
			cfg.Addrs = []string{seed}
			b, err := rd.OpenBackend(t.Context(), cfg)
			if err == nil {
				_ = b.Close()
				t.Fatal("Open with one seed of a cluster whose slots this user may not read opened a single-node client")
			}
			if mq.CodeOf(err) != tc.code || mq.IsRetryable(err) || !strings.Contains(err.Error(), "CLUSTER SLOTS") {
				t.Errorf("Open: %v (code %v, retryable %v), want a definite %v that names CLUSTER SLOTS",
					err, mq.CodeOf(err), mq.IsRetryable(err), tc.code)
			}
			if oe, ok := errors.AsType[*mq.OpError](err); !ok || oe.Operation != mq.OpOpen || oe.Driver != rd.DriverName {
				t.Errorf("Open: %v is not the driver's open error, as its other refusals at open are", err)
			}
		})
	}
}

// routingProxy is the in-memory server as a proxy in front of a cluster may
// present it: INFO cluster says cluster_enabled:1, no CLUSTER command is
// served, and every command is routed for the client, so none is redirected.
type routingProxy struct{ *fakestreams.Server }

func (p routingProxy) Do(ctx context.Context, c streams.Cmd) (streams.Value, error) {
	switch verb := strings.ToUpper(c.Tokens[0]); {
	case verb == "INFO" && len(c.Tokens) > 1 && strings.EqualFold(c.Tokens[1], "cluster"):
		return streams.Str("# Cluster\r\ncluster_enabled:1\r\n"), nil
	case verb == "CLUSTER":
		return streams.Nil(), errors.New("ERR unknown command 'CLUSTER', with args beginning with: '" + c.Text(1) + "'")
	}
	return p.Server.Do(ctx, c)
}

// TestOneAddressOfAProxyThatRoutesForTheClientOpens: a node that says it is a
// cluster node but shows its slots to no client is not one whose slots this
// user is kept from, and a single-node client works there. The open asks
// CLUSTER SLOTS itself, and only a refusal by the ACL, or an answer, refuses it.
func TestOneAddressOfAProxyThatRoutesForTheClientOpens(t *testing.T) {
	fake := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
	srv, err := respsrv.Serve(routingProxy{fake}, respsrv.Options{Version: "7.4.2"})
	if err != nil {
		t.Fatalf("respsrv.Serve: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	cfg := clusterConfig(fake)
	cfg.Addrs = []string{srv.Addr()}
	b, err := rd.OpenBackend(t.Context(), cfg)
	if err != nil {
		t.Fatalf("Open with one address of a proxy that routes every command: %v (code %v)", err, mq.CodeOf(err))
	}
	t.Cleanup(func() { _ = b.Close() })
	for i := range 4 {
		topic := "proxy.topic." + strconv.Itoa(i)
		sink, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: topic})
		if err != nil {
			t.Fatalf("OpenSink: %v", err)
		}
		if err := sink.Publish(t.Context(), &mq.Message{Topic: topic, Body: []byte("x")}, nil); err != nil {
			t.Errorf("a publication through the proxy: %v", err)
		}
		_ = sink.Close()
	}
}

// TestOneSeedOfAClusterIsACluster: Open with one address of a cluster whose
// slots the user may read. rueidis finds the cluster from it and routes every
// topic, and the backend says it is on a cluster: the profile's Cluster was
// len(Config.Addrs) > 1, so it said standalone.
func TestOneSeedOfAClusterIsACluster(t *testing.T) {
	seed, fake, onSeed := serveCluster(t, "", "7.4.2")
	cfg := clusterConfig(fake)
	cfg.Addrs = []string{seed}
	b, err := rd.OpenBackend(t.Context(), cfg)
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if _, _, _, cluster := b.Profile(); !cluster || !strings.HasSuffix(b.Info().Profile, "-cluster") {
		t.Errorf("one seed of a cluster: Profile cluster=%v, Info().Profile=%q, want a cluster", cluster, b.Info().Profile)
	}
	_, there := topicsAround(onSeed)
	sink, err := b.OpenSink(t.Context(), mq.SinkConfig{Topic: there})
	if err != nil {
		t.Fatalf("OpenSink: %v", err)
	}
	defer func() { _ = sink.Close() }()
	if err := sink.Publish(t.Context(), &mq.Message{Topic: there, Body: []byte("x")}, nil); err != nil {
		t.Errorf("a topic on the other master's slots: %v", err)
	}
}

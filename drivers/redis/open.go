package redis

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/redis/rueidis"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	"github.com/iqhive/iqmq/internal/streams"
)

// Open dials Redis and returns a client.
//
// It performs three pieces of I/O and creates no topology unless
// [Config.AutoCreate] says it may: the connection (with an INFO cluster, and
// on a cluster node a CLUSTER SLOTS, when rueidis built a single-node client;
// see clusterUnread), the version probe
// (which decides three capability claims) and one SCRIPT LOAD per script. The
// configuration is validated before the dial, so a typo is an immediate
// refusal rather than a five-second timeout. ctx bounds all of it, and has no
// effect on the client once Open has returned.
func Open(ctx context.Context, cfg Config) (*mq.Client, error) {
	b, err := OpenBackend(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return clientFor(b, cfg), nil
}

// OpenWithClient wraps a rueidis.Client the caller already has.
//
// own says who closes it, and there is no default: a driver that always closed
// would tear down a client the application still uses, and one that never
// closed would leak the client it dialled itself. It is also the way in for
// anything a typed Config cannot carry — a Sentinel configuration, a custom
// dialler, client-side caching, an authentication callback: build the
// rueidis.Client however the deployment needs and hand it over.
//
// Leave ClientOption.ConnLifetime at zero on a client handed to this driver.
// When a connection's lifetime ends while a command it wrote is still waiting
// for its reply, more than the second rueidis's close waits, rueidis sends the
// command again on a new connection, whatever the command is (rueidis
// v1.0.79). A publication is then stored twice under one success, a guarded
// acknowledgement sent again finds its own row gone and answers
// ErrLeaseLost, and a redial the server refuses is read as a command that
// never left, a definite failure, although the first copy is in the stream.
// rueidis offers no way to turn this off for one command, and the driver
// cannot see the setting on a client it is handed. The client the driver
// dials itself sets no lifetime.
//
// A client built with ForceSingleClient for a node of a Redis Cluster cannot
// follow a redirect, so a command for a slot another master owns fails as a
// definite CodeInvalidConfig.
func OpenWithClient(ctx context.Context, client rueidis.Client, own driverkit.Ownership, cfg Config) (*mq.Client, error) {
	b, err := BackendWithClient(ctx, client, own, cfg)
	if err != nil {
		return nil, err
	}
	return clientFor(b, cfg), nil
}

// clientFor builds the client around a backend, carrying the configuration's
// clock and hooks.
func clientFor(b *Backend, cfg Config) *mq.Client {
	opts := make([]mq.ClientOption, 0, 2)
	if cfg.Clock != nil {
		opts = append(opts, mq.WithClock(cfg.Clock))
	}
	if hooksSet(cfg.Hooks) {
		opts = append(opts, mq.WithHooks(cfg.Hooks))
	}
	return mq.NewClient(b, opts...)
}

// hooksSet reports whether any observation point is wired. mq.Hooks holds
// function fields, so it is not comparable and the question has to be asked
// field by field.
func hooksSet(h mq.Hooks) bool {
	return h.OnPublishStart != nil || h.OnPublishDone != nil || h.OnReceive != nil ||
		h.OnSettle != nil || h.OnReconnect != nil
}

// OpenBackend dials Redis and returns the
// [github.com/iqhive/iqmq.Backend] itself, for a caller composing the SPI
// directly.
func OpenBackend(ctx context.Context, cfg Config) (*Backend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	resolved := cfg.resolve()
	b := &Backend{cfg: resolved, errs: newErrorMapper()}
	b.health = driverkit.NewHealth(b.onHealth)
	b.health.Connecting()
	client, err := newClient(ctx, clientOptions(resolved))
	if err != nil {
		b.health.Degraded(err)
		b.health.Close()
		return nil, b.errs.Map(mq.OpOpen, "", "", err)
	}
	cmder := &commander{client: client}
	if err = clusterUnread(ctx, cmder); err != nil {
		err = b.errs.Map(mq.OpOpen, "", "", err)
	} else {
		err = b.init(ctx, cmder, client, driverkit.ClientOwned)
	}
	if err != nil {
		client.Close()
		b.health.Degraded(err)
		b.health.Close()
		return nil, err
	}
	return b, nil
}

// newClient is rueidis.NewClient ended by ctx.
//
// NewClient takes no context. It dials and shakes hands with the server before
// it returns, each bounded by the dial timeout alone and for each address in
// turn, so against a server that accepted and did not answer an open outlived
// its context by as much. The connections made until it returns are closed as
// ctx ends, which ends whatever it is waiting for. The ones the client makes
// later have nothing to do with ctx.
func newClient(ctx context.Context, opt rueidis.ClientOption) (rueidis.Client, error) {
	d := &openDialer{ctx: ctx}
	opt.DialCtxFn = d.dial
	client, err := rueidis.NewClient(opt)
	if failed := d.opened(err); failed != nil {
		if err == nil {
			client.Close()
		}
		return nil, failed
	}
	return client, nil
}

// openDialer dials as rueidis does itself, and ties the connections it makes
// to ctx until the client has opened.
type openDialer struct {
	mu sync.Mutex
	// ctx is the open's context, nil once the client has opened.
	ctx context.Context //nolint:containedctx // rueidis hands a dial its own context and not the open's
	// release unties each connection made so far.
	release []func() bool
	// failed is why the client did not open. rueidis can try the address of a
	// client it has given up on once more, up to a second later, and nothing
	// would close that connection, so a dial after it is refused.
	failed error
}

// dial is rueidis.ClientOption.DialCtxFn.
func (d *openDialer) dial(ctx context.Context, addr string, dialer *net.Dialer, cfg *tls.Config) (net.Conn, error) {
	d.mu.Lock()
	opening, failed := d.ctx, d.failed
	d.mu.Unlock()
	if failed != nil {
		return nil, failed
	}
	if opening != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		defer context.AfterFunc(opening, cancel)() //nolint:contextcheck // the open's context ends the dial as well as the dial's own
	}
	var (
		conn net.Conn
		err  error
	)
	if cfg != nil {
		conn, err = (&tls.Dialer{NetDialer: dialer, Config: cfg}).DialContext(ctx, "tcp", addr)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil || opening == nil {
		return conn, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.failed != nil {
		_ = conn.Close()
		return nil, d.failed
	}
	if d.ctx != nil {
		d.release = append(d.release, context.AfterFunc(opening, func() { _ = conn.Close() })) //nolint:contextcheck // as above
	}
	return conn, nil
}

// opened ends the open, unties the connections from its context and answers
// why it failed: the context's error if that ended first, or err. A context
// that ends beside this one either finds every connection untied or has closed
// one, which its untying reports, so a client is never handed out with a
// connection the context closed.
func (d *openDialer) opened(err error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	ended := d.ctx.Err() != nil
	for _, untie := range d.release {
		ended = !untie() || ended
	}
	if ended {
		err = d.ctx.Err()
	}
	d.ctx, d.release, d.failed = nil, nil, err
	return err
}

// clusterUnread is the open's refusal of a single-node client rueidis built
// for a Redis Cluster node, or nil.
//
// rueidis builds a cluster client from one address when the node answers its
// read of the cluster's slots (CLUSTER SLOTS, or CLUSTER SHARDS on Redis 8),
// and a single-node client, without a word, when that read fails with an
// error naming the cluster, as an ACL's refusal of CLUSTER does (rueidis
// v1.0.79). That client cannot follow a MOVED, so the open succeeded and every
// topic on another master's slots failed. So a single-node client asks its
// address INFO cluster, as drivers/redis/goredis asks it, and when the node
// answers cluster_enabled:1 it asks CLUSTER SLOTS itself:
//
//   - the ACL refusing it is the reason, and the open is refused with that
//     refusal, Forbidden, as goredis refuses the same user;
//   - an answer means rueidis could not read the slots for a reason the
//     driver does not see (the ACL refusing CLUSTER SHARDS, which rueidis
//     asks on Redis 8), and the open is refused as invalid configuration;
//   - any other failure (an unknown command, "command is not allowed") is a
//     node that shows its slots to no client, such as a proxy that routes
//     every command itself, and the client stays.
//
// A server that does not answer INFO, or a user the ACL does not let run it,
// keeps the client too. A redirect a kept client meets fails as invalid
// configuration ([commander.unfollowed]).
func clusterUnread(ctx context.Context, c *commander) error {
	if c.client.Mode() == rueidis.ClientModeCluster {
		return nil
	}
	v, err := c.Do(ctx, streams.Cmd{Tokens: []string{"INFO", "cluster"}})
	if err != nil {
		return nil
	}
	if text, _ := v.Str(); !strings.Contains(text, "cluster_enabled:1") {
		return nil
	}
	_, err = c.Do(ctx, streams.Cmd{Tokens: []string{"CLUSTER", "SLOTS"}})
	switch {
	case err == nil:
		return errClusterUnread
	case code("NOPERM")(err):
		return fmt.Errorf("%w: %w", errClusterUnread, err)
	}
	return nil
}

// BackendWithClient is [OpenWithClient] without the client wrapper. What
// OpenWithClient says about ClientOption.ConnLifetime holds here too.
func BackendWithClient(ctx context.Context, client rueidis.Client, own driverkit.Ownership, cfg Config) (*Backend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errNilClient
	}
	if err := driverkit.CheckOwnership(own); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	b := &Backend{cfg: cfg.resolve(), errs: newErrorMapper()}
	b.health = driverkit.NewHealth(b.onHealth)
	cmder := &commander{client: client}
	if err := b.init(ctx, cmder, client, own); err != nil {
		b.health.Degraded(err)
		b.health.Close()
		return nil, err
	}
	return b, nil
}

// BackendWithCommander is the seam a second client library plugs into, and the
// seam the driver's own tests use.
func BackendWithCommander(ctx context.Context, cmder streams.Commander, own driverkit.Ownership, cfg Config) (*Backend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cmder == nil {
		return nil, errNilClient
	}
	if err := driverkit.CheckOwnership(own); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	b := &Backend{cfg: cfg.resolve(), errs: newErrorMapper()}
	b.health = driverkit.NewHealth(b.onHealth)
	if err := b.init(ctx, cmder, cmder, own); err != nil {
		b.health.Degraded(err)
		b.health.Close()
		return nil, err
	}
	return b, nil
}

// OpenWithCommander is [BackendWithCommander] wrapped in a client.
func OpenWithCommander(ctx context.Context, cmder streams.Commander, own driverkit.Ownership, cfg Config) (*mq.Client, error) {
	b, err := BackendWithCommander(ctx, cmder, own, cfg)
	if err != nil {
		return nil, err
	}
	return clientFor(b, cfg), nil
}

// ClientOptions turns the configuration into rueidis's options.
//
// It is exported for two callers and neither is a hack. The specification compares this client library against go-redis
// and has to measure it with the options this driver ships — client-side
// caching off, the dial timeout the configuration names — because an arm
// measured with different options measures a client nobody ships; and a caller
// building a rueidis client for [OpenWithClient] gets the driver's own
// starting point rather than guessing at it. `drivers/redis/goredis`'s
// `UniversalOptions` is the same door for the other library.
func ClientOptions(cfg Config) rueidis.ClientOption {
	return clientOptions(cfg.resolve())
}

// clientOptions turns the configuration into rueidis's options.
func clientOptions(cfg Config) rueidis.ClientOption {
	opt := rueidis.ClientOption{
		InitAddress:  cfg.Addrs,
		Username:     cfg.Username,
		Password:     cfg.Password.Reveal(),
		SelectDB:     cfg.DB,
		Dialer:       net.Dialer{Timeout: cfg.DialTimeout, KeepAlive: rueidis.DefaultTCPKeepAlive},
		DisableCache: true,
		// Client-side caching is off deliberately. It caches key VALUES, and
		// a stream is not read by value: every command this driver sends is
		// XADD, XREADGROUP, XACK or a script, none of which is cacheable.
		// Leaving it on would allocate a cache per connection for nothing.
	}
	if cfg.TLS != nil {
		opt.TLSConfig = tlsOf(cfg)
	}
	return opt
}

// tlsOf is cfg.TLS with [Config.InsecureSkipVerify] applied, to a copy so the
// caller's own *tls.Config is never written to.
//
// Only ParseDSN used to apply the field, when it built the tls.Config itself,
// so a typed Config that set it still verified the certificate while its
// String() and DSN() said it did not.
func tlsOf(cfg Config) *tls.Config {
	if !cfg.InsecureSkipVerify || cfg.TLS.InsecureSkipVerify {
		return cfg.TLS
	}
	t := cfg.TLS.Clone()
	t.InsecureSkipVerify = true
	return t
}

// onHealth forwards a health transition to the configured hook.
//
// A driver has no access to the client library's own hooks, so this is the
// one place a caller learns that the link went away and came back — which is
// the same gap `drivers/nats` recorded: the SPI gives a
// backend no hook surface, so the reconnection event a driver produces has
// nowhere to go but the health state machine and a hook the CONFIG carried in.
//
// The Ready the open ends in is not a reconnection, nor is the one after the
// Degraded a refused SCRIPT LOAD reports during it (loadScripts), so neither
// calls the hook. Both did, and a caller counting reconnections counted one
// for every backend it opened.
func (b *Backend) onHealth(snap mq.HealthSnapshot) {
	if b.cfg.Hooks.OnReconnect == nil || !b.opened.Load() {
		return
	}
	if snap.State == mq.HealthReady {
		b.cfg.Hooks.OnReconnect(context.Background(), mq.ReconnectEvent{Driver: DriverName})
	}
}

// defaultConsumerPrefix is the first part of a consumer name when the
// configuration names none: the host name and this process's identifier.
//
// Both halves are there so that two processes on one host and two hosts in one
// deployment produce different names — which matters because the guarded
// acknowledgement compares consumer names, and two sources that shared one
// would each be able to acknowledge the other's deliveries.
func defaultConsumerPrefix() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "iqmq"
	}
	return host + "-" + strconv.Itoa(os.Getpid())
}

// BackendWithClientFromAddr dials one address and returns the backend.
//
// It exists for the broker-version matrix, which needs the capability table
// and the server profile and nothing else: it starts a container, opens a
// backend, reads what the driver claims, and closes it. Going through
// [OpenBackend] would work and would make the matrix build a Config for every
// row; this is the one line it actually wants.
func BackendWithClientFromAddr(ctx context.Context, addr string, cfg Config) (*Backend, error) {
	cfg.Addrs = []string{addr}
	return OpenBackend(ctx, cfg)
}

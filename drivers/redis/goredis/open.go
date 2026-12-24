package goredis

import (
	"context"
	"crypto/tls"
	"net"
	"strings"
	"sync"
	"time"

	redis "github.com/redis/go-redis/v9"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	rd "github.com/iqhive/iqmq/drivers/redis"
)

// Config is the driver's configuration, and it is the RUEIDIS driver's
// configuration: the same type, not a copy of it.
//
// Everything in it is a statement about Redis Streams or about iqmq -- how
// many shards a topic has, how long a lease is, which nack strategy is bound,
// where a rejection is routed -- and none of it is a statement about a client
// library. An alias is therefore not a shortcut: it is what makes
// [ParseDSN]'s answer, a `Validate()` refusal and a redacted `String()`
// literally the same behaviour under both clients, so that a deployment can
// change which library serves it without re-reading its configuration.
//
// The few settings that ARE about the library -- go-redis's pool size, its
// read and write timeouts, its dialler -- are reached by building a
// [github.com/redis/go-redis/v9.UniversalClient] yourself and calling
// [OpenWithClient], which is the same door `drivers/redis` opens for rueidis.
// Its retry policy is not one of them: the driver's commands are never
// retried by go-redis, whatever the client's MaxRetries says.
type Config = rd.Config

// ParseDSN turns a Redis DSN into a [Config].
//
// It is `drivers/redis`'s parser, and this driver registers NO scheme of its
// own: a DSN naming "redis" has to mean one thing, and which client library
// serves it is a build-time choice a connection string has no business making.
// That is `drivers/redis`'s [github.com/iqhive/iqmq/drivers/redis.Scheme]
// documenting its own decision, and this is the other half of it.
func ParseDSN(s string) (Config, error) { return rd.ParseDSN(s) }

// Open dials Redis over go-redis and returns a client.
func Open(ctx context.Context, cfg Config) (*mq.Client, error) {
	b, err := OpenBackend(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return clientFor(b, cfg), nil
}

// OpenBackend dials Redis over go-redis and returns the
// [github.com/iqhive/iqmq.Backend] itself, for a caller composing the SPI
// directly.
func OpenBackend(ctx context.Context, cfg Config) (*rd.Backend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Validated before the dial, so a typo is an immediate refusal rather
	// than a five-second timeout. It is validated again inside
	// `drivers/redis`; doing it here too is what keeps a bad configuration
	// from opening a connection at all.
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	opt := UniversalOptions(cfg)
	d := &openDialer{ctx: ctx, next: opt.Dialer}
	opt.Dialer = d.dial
	client := dial(ctx, opt)
	b, err := rd.BackendWithCommander(ctx, &commander{client: client, own: true}, driverkit.ClientOwned, cfg)
	if ended := d.opened(); ended != nil {
		if err == nil {
			_ = b.Close()
		}
		// As drivers/redis reports the same open.
		err = (&driverkit.ErrorMapper{Driver: rd.DriverName}).Map(mq.OpOpen, "", "", ended)
	}
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	return b, nil
}

// openDialer ties the connections next makes to ctx until the backend has
// opened, and closes them as ctx ends.
//
// go-redis reads a context as a deadline on the socket and never watches it
// for a cancellation, so an open whose context was cancelled waited out its
// timeouts, twice the dial timeout and more, against a server that accepted
// and did not answer. It is drivers/redis's, copied, because this module
// builds against released versions of that one.
type openDialer struct {
	next func(ctx context.Context, network, addr string) (net.Conn, error)
	mu   sync.Mutex
	// ctx is the open's context, nil once the backend has opened.
	ctx context.Context //nolint:containedctx // go-redis hands a dial its own context and not the open's
	// release unties each connection made so far.
	release []func() bool
}

// dial is redis.UniversalOptions.Dialer.
func (d *openDialer) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	d.mu.Lock()
	opening := d.ctx
	d.mu.Unlock()
	if opening == nil {
		return d.next(ctx, network, addr)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(opening, cancel)() //nolint:contextcheck // the open's context ends the dial as well as the dial's own
	conn, err := d.next(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ctx != nil {
		d.release = append(d.release, context.AfterFunc(opening, func() { _ = conn.Close() })) //nolint:contextcheck // as above
	}
	return conn, nil
}

// opened ends the open, unties the connections from its context, and answers
// the context's error if that ended first. A context that ends beside this one
// either finds every connection untied or has closed one, which its untying
// reports, so a backend is never handed out with a connection the context
// closed.
func (d *openDialer) opened() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	ended := d.ctx.Err() != nil
	for _, untie := range d.release {
		ended = !untie() || ended
	}
	var err error
	if ended {
		err = d.ctx.Err()
	}
	d.ctx, d.release = nil, nil
	return err
}

// dial builds the client for opt: a cluster client for several addresses or
// for one address of a node that says it is in cluster mode, and a
// single-node client for one address of anything else.
//
// One address is a standalone server or a cluster entry point
// ([Config].Addrs), and drivers/redis finds a cluster from one address
// itself. go-redis does not: NewUniversalClient makes one address a
// single-node client unless IsClusterMode is set, and that client cannot
// follow a MOVED, so every command for a topic on another master's slots
// failed, for good. So the one address is asked, with INFO cluster on the
// single-node client that serves it otherwise, and a node that answers
// cluster_enabled:1 gets a cluster client instead. The question gets the dial
// timeout for the dial and as long again for the answer. A server that does
// not answer it keeps the single-node client, and the open goes on as it did
// before; on a cluster, a command that client cannot follow then fails as
// invalid configuration (see [commander.unfollowed]).
func dial(ctx context.Context, opt *redis.UniversalOptions) redis.UniversalClient {
	if len(opt.Addrs) != 1 {
		return redis.NewUniversalClient(opt)
	}
	single := redis.NewClient(opt.Simple())
	if !clusterEnabled(ctx, single, 2*opt.DialTimeout) {
		return single
	}
	_ = single.Close()
	opt.IsClusterMode = true
	return redis.NewUniversalClient(opt)
}

// clusterEnabled reports whether the server behind client says, in INFO
// cluster, that it is a cluster node. Every failure, the bound included, is
// false.
func clusterEnabled(ctx context.Context, client *redis.Client, bound time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	info, err := client.Info(ctx, "cluster").Result()
	return err == nil && strings.Contains(info, "cluster_enabled:1")
}

// OpenWithClient wraps a go-redis client the caller already has.
//
// own says who closes it, and there is no default: a driver that always closed
// would tear down a client the application still uses, and one that never
// closed would leak the client it dialled itself. It is also the way in for
// anything a typed Config cannot carry (a Sentinel configuration, a custom
// dialler, a pool size, an authentication callback, a hook): build the
// UniversalClient however the deployment needs and hand it over.
//
// The client stays as you built it, and three of its settings meet the
// driver's own:
//
//   - MaxRetries does not reach the driver's commands. Each one is marked as
//     a command go-redis must not retry, because a retried XADD is a second
//     copy of the message reported as one publication. Your other commands
//     keep the retries you chose.
//   - ReadTimeout bounds the XREADGROUP block and a ConfirmDurable
//     publication's WAITAOF. A Block or a DurableTimeout left at its default
//     is shortened to fit inside it, and one you set that does not fit is
//     refused as invalid configuration. On a *redis.Client or a
//     *redis.ClusterClient without a read timeout (ReadTimeout -1 or -2) the
//     driver's commands get the read timeout of a client it dials (see
//     [UniversalOptions]; ten seconds by default) for their reads and writes,
//     and your own commands still have none.
//   - ContextTimeoutEnabled decides whether a context's deadline reaches the
//     socket. Without it a Publish or a Fetch waits for the server's answer up
//     to ReadTimeout, whatever its deadline; [UniversalOptions] turns it on.
//     A cancellation without a deadline is not seen either way, so a
//     cancelled Ack or Nack waits for the server up to ReadTimeout too, and a
//     consumer's Close waits for it.
//
// A *redis.Ring is refused with CodeInvalidConfig before anything is sent, and
// the refusal does not close it, as no refusal here does. A Ring that marks a
// shard down hashes that shard's topics onto the live ones until it comes
// back, and a publication in that window goes to a shard where the
// subscription has no consumer group: it would be reported done and no
// subscriber would receive it. Use a Redis Cluster (*redis.ClusterClient),
// which moves a slot's keys with the slot, or one backend per server, each
// over its own *redis.Client. A batch, a durable publication and
// Admin.ListTopics' SCANs on a cluster run on a node's own client, and so do
// the driver's reads over a cluster client with ReadOnly set (they go to the
// master, not a replica) and all its commands over one without a read timeout,
// so a hook added with the cluster client's AddHook does not see them, and one
// added to each node (through OnNewNode) does.
func OpenWithClient(ctx context.Context, client redis.UniversalClient, own driverkit.Ownership, cfg Config) (*mq.Client, error) {
	b, err := BackendWithClient(ctx, client, own, cfg)
	if err != nil {
		return nil, err
	}
	return clientFor(b, cfg), nil
}

// BackendWithClient is [OpenWithClient] without the client wrapper.
func BackendWithClient(ctx context.Context, client redis.UniversalClient, own driverkit.Ownership, cfg Config) (*rd.Backend, error) {
	if client == nil {
		return nil, errNilClient
	}
	if err := refuseRing(client); err != nil {
		return nil, err
	}
	if err := driverkit.CheckOwnership(own); err != nil {
		return nil, err
	}
	cfg, err := fitBlock(client, cfg)
	if err != nil {
		return nil, err
	}
	if cfg, err = fitDurable(client, cfg); err != nil {
		return nil, err
	}
	// The commander never closes a borrowed client, and `drivers/redis` is
	// told the same ownership so that its own Close does not either. Both
	// halves are needed: the backend closes the commander, and the commander
	// is what holds the client.
	c := &commander{client: client, own: own == driverkit.ClientOwned}
	if read, known := readTimeout(client); known && read <= 0 {
		c.bound = readBound(cfg)
	}
	return rd.BackendWithCommander(ctx, c, own, cfg)
}

// fitBlock keeps the XREADGROUP block inside a borrowed client's read
// timeout.
//
// [UniversalOptions] makes the two agree for a client this driver dials, and
// a borrowed client was never checked: go-redis's default read timeout is
// five seconds and so is [rd.DefaultBlock], so every idle fetch through such
// a client came back as an i/o timeout instead of as "nothing available"
// (see [UniversalOptions] for how that was first found). The client is the
// caller's and is not reconfigured. A block the caller left at its default is
// shortened to fit instead, with a second, or half the timeout if that is
// shorter, left for the reply; a block the caller set explicitly that does
// not fit is refused, because shortening a value somebody chose would hide the
// conflict from them. A client with no read timeout has nothing to fit: the
// driver's commands on it get one made for the block (see [readBound]).
//
// A client of a type whose options this driver cannot read (a caller's own
// wrapper) is assumed to have go-redis's default read timeout, and since that
// is a guess, only a default block is shortened for it: an explicit one is
// left to the caller.
func fitBlock(client redis.UniversalClient, cfg Config) (Config, error) {
	read, known := readTimeout(client)
	if !known {
		if cfg.Block > 0 {
			return cfg, nil
		}
		read = goRedisReadTimeout
	}
	if read <= 0 {
		return cfg, nil
	}
	if cfg.Block > 0 {
		if cfg.Block >= read {
			return cfg, errBlockBeyondReadTimeout
		}
		return cfg, nil
	}
	if rd.DefaultBlock < read {
		return cfg, nil
	}
	cfg.Block = read - min(time.Second, read/2)
	return cfg, nil
}

// fitDurable keeps a ConfirmDurable publication's WAITAOF inside a borrowed
// client's read timeout, by fitBlock's rules: a DurableTimeout left at its
// default is shortened to fit, with a second, or half the timeout if that is
// shorter, left for the reply; one the caller set that does not fit is
// refused; a client with no read timeout has nothing to fit, and one whose
// options this driver cannot read is assumed to have go-redis's default and
// only a default DurableTimeout is changed for it.
//
// WAITAOF parks at the server for up to DurableTimeout, and go-redis reads
// its reply under the client's ReadTimeout. go-redis's default is five
// seconds and so is [rd.DefaultDurableTimeout], so through a default client a
// WAITAOF that did not reach its target answered just as the read gave up: an
// i/o timeout, reported ambiguous, and a dropped connection, in place of the
// server's own answer that the write was not durable in time. A
// DurableTimeout the caller set says it publishes with ConfirmDurable, so the
// refusal reaches only a caller whose durable publications would otherwise
// time out that way. [UniversalOptions] gives a client this driver dials a
// read timeout that fits.
func fitDurable(client redis.UniversalClient, cfg Config) (Config, error) {
	read, known := readTimeout(client)
	if !known {
		if cfg.DurableTimeout != 0 {
			return cfg, nil
		}
		read = goRedisReadTimeout
	}
	if read <= 0 {
		return cfg, nil
	}
	switch {
	case cfg.DurableTimeout > 0:
		if cfg.DurableTimeout >= read {
			return cfg, errDurableBeyondReadTimeout
		}
		return cfg, nil
	case cfg.DurableTimeout < 0:
		return cfg, nil // invalid, and Validate says so
	case rd.DefaultDurableTimeout < read:
		return cfg, nil
	}
	cfg.DurableTimeout = read - min(time.Second, read/2)
	return cfg, nil
}

// readTimeout is a client's read timeout, and false for a client of a type
// whose options this driver cannot read.
func readTimeout(client redis.UniversalClient) (time.Duration, bool) {
	switch cl := client.(type) {
	case *redis.Client:
		return cl.Options().ReadTimeout, true
	case *redis.ClusterClient:
		return cl.Options().ReadTimeout, true
	}
	return 0, false
}

// readBound is how long the driver waits for the answer to a command, where
// that is the driver's to say: the read timeout of a client it dials, and of
// its commands on a client lent without one. See [UniversalOptions].
func readBound(cfg Config) time.Duration {
	dial := cfg.DialTimeout
	if dial <= 0 {
		dial = rd.DefaultDialTimeout
	}
	block := cfg.Block
	if block <= 0 {
		block = rd.DefaultBlock
	}
	durable := cfg.DurableTimeout
	if durable <= 0 {
		durable = rd.DefaultDurableTimeout
	}
	// A second at least past the block: Redis ends it at its next timer
	// tick, up to 100ms late, and a short DialTimeout gave an idle read
	// no time to be answered.
	return max(block+max(dial, time.Second), durable+dial)
}

// goRedisReadTimeout is the read timeout go-redis gives a client whose
// ReadTimeout is zero (options.go, Options.init, in the release this module
// requires).
const goRedisReadTimeout = 5 * time.Second

// clientFor builds the client around a backend, carrying the configuration's
// clock and hooks.
func clientFor(b *rd.Backend, cfg Config) *mq.Client {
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

// UniversalOptions turns the configuration into go-redis's options.
//
// Five of the fields are decisions rather than translations.
//
// MaxRetries is -1, which is go-redis's spelling of "do not retry". go-redis
// retries a command by default, and `shouldRetry` returns true for a write
// error and for a read timeout -- both of which happen AFTER the command may
// have reached the server. On this broker a retried XADD is a second copy of
// the message, presented to the caller as one successful publication, which is the duplicate-reported-as-success and the disqualifier. The driver
// reports the ambiguity instead: `ErrorMapper.MapNet` classifies a transport
// failure after a write as Ambiguous, and the retry policy is the CORE,
// applied where a caller can see it. rueidis behaves this way already, which
// is the other reason: the two clients must not differ in whether a
// publication can silently duplicate.
//
// MaxRetries alone is not enough, though. With several addresses these options
// build a cluster client, and its redirect loop re-sends a timed-out command
// up to MaxRedirects times whatever MaxRetries says. So every command the
// driver sends is also marked as one go-redis must not retry (see noRetry in
// commander.go), on this client and on any client passed to [OpenWithClient].
//
// PoolSize is left to go-redis. It is the family- difference itself --
// rueidis multiplexes on one connection and go-redis takes one per command --
// and pinning it would measure a pool this driver invented rather than the
// library's own answer.
//
// ReadTimeout has to clear the BLOCK, and this is the one setting whose
// default is WRONG for this driver rather than merely different.
//
// `XREADGROUP … BLOCK n` parks at the SERVER for up to n, so the socket read
// that waits for its reply legitimately takes that long. go-redis's default
// read timeout is five seconds and [github.com/iqhive/iqmq/drivers/redis.DefaultBlock]
// is five seconds, so the two raced: every idle fetch came back as
// `DeadlineExceeded: read tcp …: i/o timeout` instead of as "nothing
// available", and the scenarios that wait for a redelivery
// (nack/immediate-redelivery, capability/AtLeastOnce, capability/DelayedRedelivery)
// failed against a real container while every unit test passed, because the
// in-process server answers instantly.
//
// [github.com/iqhive/iqmq/internal/streams.Cmd] carries a `Blocking` flag for
// exactly this, and rueidis honours it by routing the command to a connection
// pool of its own. go-redis's per-command read timeout is not reachable from
// outside the package — `setReadTimeout` is unexported and `Cmder`'s
// `readTimeout()` with it — so the only lever is the connection's, and the
// bound it is given is the longest legitimate block plus the dial timeout as
// slack. The cost is that a non-blocking command's safety net is that long
// too; the alternative, `ReadTimeout: -1`, removes the net altogether and a
// dead connection would then hang a fetch for ever.
//
// The longest legitimate block is the longer of Block and DurableTimeout,
// because a ConfirmDurable publication's WAITAOF parks at the server for up
// to DurableTimeout too. The bound was Block plus the dial timeout, so with a
// Block shorter than DurableTimeout a WAITAOF answered in time was cut by the
// read timeout: an i/o timeout, reported ambiguous, and a dropped connection.
// At the defaults the two are equal and the bound is unchanged. With a
// DurableTimeout longer than Block, a call with no deadline on a connection
// that has stopped answering now waits up to DurableTimeout plus the dial
// timeout before it fails; a call with a deadline is bounded by it, and the
// driver's own loops and closes carry deadlines. A client handed to
// [OpenWithClient] keeps its own ReadTimeout, and the DurableTimeout is
// fitted to it instead, as the block is; one without a read timeout keeps
// having none for the caller's commands, and the driver's get this one.
//
// ContextTimeoutEnabled is true, because without it go-redis gives the socket
// a background context and a caller's deadline means nothing: a Publish whose
// deadline had passed waited up to ReadTimeout for its reply and then reported
// success, and a Fetch waited out its whole block. With it a deadline bounds
// the write and the read, and a publication whose reply missed it is reported
// as ambiguous. A cancellation without a deadline is still not seen until the
// server answers, because go-redis watches no context while it reads.
//
// Protocol is left to go-redis too, which is RESP3. Both clients default to
// RESP3 and both are exercised against a RESP2 server by
// `internal/streams/respsrv`'s own tests.
//
// Dialer is the driver's own, so it negotiates TLS itself. go-redis does TLS
// only in the dialer it installs when Options.Dialer is nil, and this one
// used to dial plain TCP whatever TLSConfig said: a Config with TLS, or a DSN
// with tls=true, spoke RESP in the clear, AUTH included. The handshake takes
// the server name from the address when the configuration names none, as
// go-redis's own dialer and rueidis do, and [Config.InsecureSkipVerify] is
// applied to a copy of [Config.TLS].
//
// The dialer reads these options' TLSConfig each time it dials, so a caller
// who starts from them and sets TLSConfig itself, the go-redis way, gets TLS
// too: the dialer used to read only [Config.TLS], and that caller's client
// sent HELLO and AUTH in the clear. It reads these options and no copy of
// them, so a TLSConfig set on the Options or ClusterOptions built from them
// (Simple, Cluster) is not seen unless Dialer is cleared there as well.
func UniversalOptions(cfg Config) *redis.UniversalOptions {
	resolved := cfg
	if len(resolved.Addrs) == 0 {
		resolved.Addrs = []string{rd.DefaultAddr}
	}
	dial := resolved.DialTimeout
	if dial <= 0 {
		dial = rd.DefaultDialTimeout
	}
	var opt *redis.UniversalOptions
	opt = &redis.UniversalOptions{
		Addrs:        resolved.Addrs,
		Username:     resolved.Username,
		Password:     resolved.Password.Reveal(),
		DB:           resolved.DB,
		DialTimeout:  dial,
		ReadTimeout:  readBound(resolved),
		WriteTimeout: dial,
		MaxRetries:   -1,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			d := &net.Dialer{Timeout: dial, KeepAlive: 30 * time.Second}
			// Read when dialling, not when the options were built, so a
			// TLSConfig the caller sets on these options is used too.
			tlsConfig := opt.TLSConfig
			if tlsConfig == nil {
				return d.DialContext(ctx, network, addr)
			}
			td := tls.Dialer{NetDialer: d, Config: tlsConfig}
			return td.DialContext(ctx, network, addr)
		},
	}
	opt.ContextTimeoutEnabled = true
	opt.TLSConfig = tlsOf(resolved)
	return opt
}

// tlsOf is cfg.TLS with [Config.InsecureSkipVerify] applied, to a copy so the
// caller's own *tls.Config is never written to, and nil without TLS.
//
// It is `drivers/redis`'s own rule, written out again here because this
// module builds against released versions of that one.
func tlsOf(cfg Config) *tls.Config {
	if cfg.TLS == nil || !cfg.InsecureSkipVerify || cfg.TLS.InsecureSkipVerify {
		return cfg.TLS
	}
	t := cfg.TLS.Clone()
	t.InsecureSkipVerify = true
	return t
}

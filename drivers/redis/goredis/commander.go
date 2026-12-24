package goredis

import (
	"context"
	"errors"
	"math"
	"math/big"
	"strconv"
	"strings"
	"sync"
	"time"

	redis "github.com/redis/go-redis/v9"

	"github.com/iqhive/iqmq/internal/errcode"
	"github.com/iqhive/iqmq/internal/streams"
)

// ClientModule is the client library this driver wraps, and ClientVersion its
// version. They are constants rather than a build-info lookup because the specification's
// `DriverInfo` is answered without I/O and because a vendored build reports no
// module version at all.
const (
	ClientModule  = "github.com/redis/go-redis/v9"
	ClientVersion = "v9.23.0"
)

// commander is [streams.Commander] over go-redis.
//
// It is the whole of what this module adds. Two functions in it are worth
// reading before anything else, because they are the only places a client
// library can silently mean something different from its sibling: [build],
// which turns a [streams.Cmd] into a go-redis command, and [convert], which
// turns go-redis's reply into a [streams.Value].
type commander struct {
	client redis.UniversalClient
	// own says whether Close closes the client, and it is the CALLER's
	// statement rather than an inference: [OpenBackend] dialled the client
	// and owns it, [BackendWithClient] is told which it is, and
	// [NewCommander] owns because its sibling in `drivers/redis` does.
	// Guessing from how the commander was built is what the specification forbids -- a
	// driver that always closed would tear down a client the application
	// still uses, and one that never closed would leak the one it dialled.
	own bool
	// bound is the read and the write timeout of the driver's commands on a
	// client lent without a read timeout, and zero on any other client, whose
	// own timeouts they have (see [bounded]).
	bound time.Duration
}

var (
	_ streams.Commander     = (*commander)(nil)
	_ streams.Pinger        = (*commander)(nil)
	_ streams.ServerInfo    = (*commander)(nil)
	_ streams.ClientLibrary = (*commander)(nil)
	_ streams.ArgAliaser    = (*commander)(nil)
)

// NewCommander returns a [streams.Commander] over a go-redis client, for a
// caller composing `internal/streams` directly rather than going through the
// driver.
//
// The returned commander OWNS the client: Close closes it. That is
// `drivers/redis.NewCommander`'s contract too, and the two have to agree --
// two sibling modules whose same-named constructor took opposite ownership
// would be a trap, and the wrapper the caller writes to paper over the
// difference is the smell that says so. A caller that must keep the client
// goes through [BackendWithClient] with [driverkit.ClientBorrowed], which is
// where the specification puts the question.
//
// A *redis.Ring is refused here as [BackendWithClient] refuses it, so that a
// commander handed to `drivers/redis.BackendWithCommander` is not a way round
// that refusal.
//
// A client without a read timeout (ReadTimeout -1 or -2) is used as it is, and
// a command whose connection goes silent then waits for good: this constructor
// is given no Config to take a timeout from. [BackendWithClient] is, and gives
// the driver's commands one.
func NewCommander(client redis.UniversalClient) (streams.Commander, error) {
	if client == nil {
		return nil, errNilClient
	}
	if err := refuseRing(client); err != nil {
		return nil, err
	}
	return &commander{client: client, own: true}, nil
}

// refuseRing refuses a *redis.Ring.
//
// A Ring is a cache-sharding client. After about three failed heartbeats it
// marks a shard down and hashes that shard's keys onto the live ones until it
// comes back, and a topic's stream and consumer groups do not move with them:
// a publication in that window lands on a shard where the subscription has no
// consumer group, is reported done, and no subscriber receives it. The driver
// cannot keep a topic on its home shard, because go-redis does not expose the
// hash over the configured shards, so it refuses the Ring rather than accept a
// publication it cannot deliver. A Redis Cluster moves a slot's keys with
// the slot, and one backend per server keeps each topic where it was written.
func refuseRing(client redis.UniversalClient) error {
	if _, ok := client.(*redis.Ring); ok {
		return errRing
	}
	return nil
}

// ClientLibrary names the library behind this commander.
func (c *commander) ClientLibrary() (module, version string) {
	return ClientModule, ClientVersion
}

// AliasArgs accepts a command whose body token is the caller's own []byte.
//
// The claim [streams.ArgAliaser] asks for is "every byte of every token is
// read before Do or DoMulti returns, and none afterwards", and go-redis meets
// it by writing in the CALLING goroutine. `baseClient._process` takes a
// connection, writes the command inside `cn.WithWriter` and reads the reply
// inside `cn.WithReader`, both synchronously; `Pipeline.Exec` does the same
// for the whole batch. The library owns no writer goroutine and keeps no queue
// of commands to write later, so there is no path on which a token is read
// after the call that supplied it has returned.
//
// The three ways a retained argument usually escapes are all closed here:
//
//   - a RETRY would re-write the command inside the same call, so the caller
//     would not have its buffer back yet; [noRetry] stops go-redis making one
//     in any case;
//   - a RECONNECTION dials inside the same call for the same reason;
//   - a CONTEXT never makes the call return with bytes still to write.
//     go-redis reads a context only as a deadline on the socket (with
//     ContextTimeoutEnabled, which [UniversalOptions] sets), and a deadline
//     that passes fails the write or the read in the calling goroutine,
//     removes the connection and leaves nothing queued. A cancellation
//     without a deadline is not seen at all,
//     and the call returns when the server answers. rueidis returns from a
//     cancelled `Do` with the command still queued for its writer, which is
//     why `drivers/redis` answers this question by not implementing the
//     interface at all.
//
// What is NOT covered is a go-redis hook (`redis.Hook`) that retains the
// `Cmder` past its own call and reads its arguments later. That is outside
// anything this driver can see: a caller who installs one through
// [OpenWithClient] and stores commands for later must copy what it stores,
// which is the same obligation any `Cmder` argument carries. It is stated in
// this module's README, under "the message body"; `docs/drivers/goredis.md`
// does not carry it yet and that is recorded as a follow-up.
func (c *commander) AliasArgs() bool { return true }

// Nodes is one commander per master when the client is a cluster's, and nil
// otherwise. Each one borrows the client's own per-node client, so it never
// closes it. A Ring had an arm here as well, until the driver refused it (see
// refuseRing).
func (c *commander) Nodes(ctx context.Context) ([]streams.Commander, error) {
	cl, ok := c.client.(*redis.ClusterClient)
	if !ok {
		return nil, nil
	}
	var (
		mu  sync.Mutex
		out []streams.Commander
	)
	// ForEachMaster calls fn on every master concurrently.
	err := cl.ForEachMaster(ctx, func(_ context.Context, node *redis.Client) error {
		mu.Lock()
		out = append(out, &commander{client: node, bound: c.bound})
		mu.Unlock()
		return nil
	})
	return out, err
}

// build turns a Cmd into a go-redis command.
//
// The key span is why [streams.Cmd] carries one, and go-redis needs it for the
// same reason rueidis does and asks for it differently. A cluster client has
// to hash a key to pick a node, and go-redis finds the key by POSITION: it
// looks the position up in the server's own command table, which a managed
// Redis may not serve and which knows nothing about a command sent through
// `Do`. `SetFirstKeyPos` is how a caller states it, and a command sent without
// it is routed by `hashtag.RandomSlot()` -- a RANDOM node, which on a
// standalone server is correct by accident and on a cluster is the wrong node
// for every command this driver sends.
//
// Only the first key's position is stated because that is all go-redis's
// routing reads, and it is enough: every key of every command this driver
// builds carries the topic's hash tag, so all of a command's keys are on one
// slot and the first one names it (see [streams.Keys]).
func build(ctx context.Context, cmd streams.Cmd) (*redis.Cmd, error) {
	args := make([]any, len(cmd.Tokens))
	for i, tok := range cmd.Tokens {
		args[i] = tok
	}
	if len(cmd.Blobs) != 0 {
		aliasArgs(args, cmd.Blobs)
	}
	out := redis.NewCmd(ctx, args...)
	if cmd.KeyCount > 0 {
		if cmd.KeyStart > math.MaxInt8 {
			// go-redis carries the position in an int8. No command this
			// driver builds comes close -- the furthest is EVALSHA's key at
			// token 3 and XREADGROUP's at token 10 -- and the alternative to
			// refusing is a command routed to a random node, so the bound is
			// a refusal rather than a clamp.
			return nil, errKeyPositionTooFar
		}
		out.SetFirstKeyPos(int8(cmd.KeyStart))
	}
	return out, nil
}

// aliasArgs replaces the placeholder tokens of a blob-carrying command with
// the caller's own bytes.
//
// It is a second pass over the arguments rather than a branch inside the
// loop, and the shape is deliberate twice over. The loop above stays exactly
// what it was, so every command that carries no blob -- every settlement,
// every fetch, every topology command, and every publication on a client that
// cannot be trusted with the caller's bytes -- costs one length check more
// than before and nothing else. And a blob's placeholder is the EMPTY string,
// which `runtime.convTstring` answers from a static without allocating, so
// boxing it and then overwriting it is free.
//
// go-redis writes a []byte argument with `proto.Writer.bytes`, straight into
// the connection's write buffer with no string conversion anywhere. That is
// the per-message body copy the batched budget was paying for; see
// [commander.AliasArgs] for why this client may be trusted with it.
func aliasArgs(args []any, blobs []streams.Blob) {
	for _, b := range blobs {
		args[b.At] = b.Bytes
	}
}

// noRetry is a command go-redis must not send a second time.
//
// go-redis retries a command whose reply did not arrive, and by then the
// server may already have run it: a retried XADD is a second copy of the
// message, reported to the caller as one publication. No client setting stops
// that everywhere. MaxRetries -1, which [UniversalOptions] sets, does not
// reach a cluster client's redirect loop, which re-sends a timed-out command
// up to MaxRedirects times whatever MaxRetries says, so the cluster client
// this driver dials for several addresses duplicated a late XADD too. And a
// client handed to [BackendWithClient] keeps its own MaxRetries (three by
// default), which also serves the caller's other commands and is not the
// driver's to change. The refusal travels with each command instead, on every
// client the driver uses, its own included: every go-redis retry loop, for a
// single command and for a pipeline, on a client, a cluster or a ring, asks
// NoRetry before it sends again. The driver's commands then behave the same
// on any client, and as they do on rueidis, which retries none of the
// commands this driver builds unless its client was built with ConnLifetime
// (see drivers/redis's OpenWithClient).
type noRetry struct{ *redis.Cmd }

// NoRetry is the answer every go-redis retry loop asks for.
func (noRetry) NoRetry() bool { return true }

// sender is what the driver sends its commands through: a go-redis client, or
// a connection of one.
type sender interface {
	Process(ctx context.Context, cmd redis.Cmder) error
	Pipeline() redis.Pipeliner
}

// sender is the commander's client as the driver's commands go through it.
func (c *commander) sender() sender {
	if cl, ok := c.client.(*redis.Client); ok {
		return c.on(cl)
	}
	return c.client
}

// on is client, which is the commander's own or a node's of its cluster, as
// the driver's commands go through it.
func (c *commander) on(client *redis.Client) sender {
	if c.bound <= 0 {
		return client
	}
	return bounded(client, c.bound)
}

// bounded is client with bound for its read and its write timeout, over its
// own connections and with its own hooks. It is for the driver's commands on a
// client lent without a read timeout (ReadTimeout -1 or -2).
//
// go-redis puts a client's timeouts on each of its commands, one the driver
// builds cannot carry its own (see [UniversalOptions]), and go-redis does not
// watch a context while it reads. So nothing ended a read whose connection had
// gone silent: its Fetch was parked for good with Health Ready, and neither a
// cancelled Run nor a Close could end it.
//
// WithTimeout makes a second client over the pools of the first and leaves the
// first as it was, but without the first one's hooks, which are a caller's
// tracing, say. A Conn has them, so the commands go through one whose last
// hook hands them to the second client. That Conn is never asked for a
// connection, so there is nothing of it to close. Both are made for each
// command, so that a hook added to client later sees the commands sent after
// it. That costs a command one to two microseconds and 2 KB.
//
// A cluster client has no WithTimeout, so its commands go to the client of the
// key's master (see [commander.byNode]). One that meets a redirect there is
// sent again through the cluster client, which follows it, and that attempt
// has no bound: go-redis names no node to a caller but by the slot map, which
// does not show one a slot is still moving to.
func bounded(client *redis.Client, bound time.Duration) sender {
	conn := client.Conn()
	conn.AddHook(handOver{to: client.WithTimeout(bound)})
	return conn
}

// handOver is a go-redis hook that ends the chain it is last in by sending the
// command through another client.
type handOver struct{ to *redis.Client }

// DialHook leaves dialling as it is: to's pool does it.
func (handOver) DialHook(next redis.DialHook) redis.DialHook { return next }

// ProcessHook sends one command.
func (h handOver) ProcessHook(redis.ProcessHook) redis.ProcessHook { return h.to.Process }

// ProcessPipelineHook sends a pipeline.
func (h handOver) ProcessPipelineHook(redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		pipe := h.to.Pipeline()
		if err := pipe.BatchProcess(ctx, cmds...); err != nil {
			return err
		}
		_, err := pipe.Exec(ctx)
		return err
	}
}

// Do sends one command.
func (c *commander) Do(ctx context.Context, cmd streams.Cmd) (streams.Value, error) {
	if !cmd.Valid() {
		return streams.Nil(), errBadCommand
	}
	read := replicaReads(c.client) != nil && replicaRead(cmd)
	if cl := c.byNode(read); cl != nil {
		node, err := cl.MasterForKey(ctx, cmdKey(cmd))
		if err != nil {
			return streams.Nil(), err
		}
		v, err := process(ctx, c.on(node), cmd)
		if !isRedirect(err) {
			return v, err
		}
		if read {
			cl.ReloadState(ctx) // as DoPinned does
			return v, err
		}
		// The node did not run it. The cluster client follows the redirect.
	}
	v, err := process(ctx, c.sender(), cmd)
	return v, c.unfollowed(err)
}

// process sends cmd through to.
func process(ctx context.Context, to sender, cmd streams.Cmd) (streams.Value, error) {
	built, err := build(ctx, cmd)
	if err != nil {
		return streams.Nil(), err
	}
	// Process rather than Do, because Do builds its own command and there is
	// no way to tell that one a key position. Process's error is discarded
	// because it is the COMMAND's error: go-redis sets it on the command it
	// was given and returns the same value, and reading it from the command
	// is what keeps the null reply ([redis.Nil]) on the one path that turns
	// it into a value.
	_ = to.Process(ctx, noRetry{built})
	return convert(built.Result())
}

// unfollowed is err as the driver reports it, with a redirect a single-node
// client met made a definite invalid-configuration failure.
//
// A cluster client follows MOVED and ASK itself, so one that reaches the
// driver is a slot still moving, which the error table makes Unavailable and
// retryable. A single-node *redis.Client follows neither: the server is a
// Redis Cluster node, and every command for a slot it does not own fails the
// same way however often it is repeated. It was reported as retryable, and a
// caller retried it for good.
func (c *commander) unfollowed(err error) error {
	if _, single := c.client.(*redis.Client); !single || err == nil {
		return err
	}
	to, moved := redis.IsMovedError(err)
	if !moved {
		if to, moved = redis.IsAskError(err); !moved {
			return err
		}
	}
	return &redirectError{to: to, err: err}
}

// unfollowedAll is [commander.unfollowed] over a pipeline's results.
func (c *commander) unfollowedAll(out []streams.Result, err error) ([]streams.Result, error) {
	for i := range out {
		out[i].Err = c.unfollowed(out[i].Err)
	}
	return out, c.unfollowed(err)
}

// redirectError is a redirect a single-node client cannot follow.
//
// Its text does not repeat the reply's first word, because the error table
// matches MOVED and ASK and would make it retryable again. The reply is what
// it wraps.
type redirectError struct {
	to  string
	err error
}

func (e *redirectError) Error() string {
	return "iqmq/redis/goredis: the server is a Redis Cluster node and redirected the command to " + e.to +
		", which this single-node go-redis client cannot follow, so no repeat can succeed: pass OpenWithClient a " +
		"*redis.ClusterClient, or give Config.Addrs several of the cluster's addresses (with one address, Open " +
		"dials a cluster client only when the server lets this user run INFO cluster)"
}

// Code is CodeInvalidConfig: the client is the wrong kind for the server.
func (e *redirectError) Code() errcode.Code { return errcode.InvalidConfig }

// Unwrap is the server's reply.
func (e *redirectError) Unwrap() error { return e.err }

// DoMulti pipelines cmds and returns one result per command, in order.
//
// A pipeline is not a transaction: Redis executes each command independently
// and reports each outcome, which is exactly the per-item result the batch
// contract needs. A driver that collapsed the slice to the first error would
// report one delivery's outcome for another.
func (c *commander) DoMulti(ctx context.Context, cmds []streams.Cmd) ([]streams.Result, error) {
	if len(cmds) == 0 {
		return nil, nil
	}
	if cl := c.byNode(replicaReads(c.client) != nil && allReplicaReads(cmds)); cl != nil {
		node, err := cl.MasterForKey(ctx, firstKey(cmds))
		if err != nil {
			return nil, err
		}
		out, err := execPipeline(ctx, c.on(node).Pipeline(), cmds)
		if redirected(out, err) {
			follow(ctx, cl, cmds, out)
		}
		return out, err
	}
	return c.unfollowedAll(execPipeline(ctx, c.sender().Pipeline(), cmds))
}

// follow sends the commands of a pipeline that a node answered with a redirect
// again, through the cluster client, which follows one, and puts their results
// in out. The node ran none of them, and no other command is sent twice. Those
// the cluster client would send to a replica fail as retryable instead, and
// the slot map is reloaded, as DoPinned does.
func follow(ctx context.Context, cl *redis.ClusterClient, cmds []streams.Cmd, out []streams.Result) {
	var (
		again []streams.Cmd
		at    []int
	)
	for i, res := range out {
		if isRedirect(res.Err) {
			again = append(again, cmds[i])
			at = append(at, i)
		}
	}
	if replicaReads(cl) != nil && allReplicaReads(again) {
		cl.ReloadState(ctx)
		return
	}
	res, err := execPipeline(ctx, cl.Pipeline(), again)
	for i, n := range at {
		if err != nil {
			out[n] = streams.Result{Err: err}
			continue
		}
		out[n] = res[i]
	}
}

// byNode is the cluster client whose key's master a call goes to directly, or
// nil when the call goes through the commander's client. It goes to the master
// when it reads what a replica may not have yet (read, see [replicaReads]) and
// when the cluster client has no read timeout (see [bounded]).
func (c *commander) byNode(read bool) *redis.ClusterClient {
	if cl, ok := c.client.(*redis.ClusterClient); ok && (read || c.bound > 0) {
		return cl
	}
	return nil
}

// replicaReads is client as a cluster client that sends read-only commands
// to replicas (ClusterOptions.ReadOnly, which RouteByLatency and RouteRandomly
// set too), or nil.
//
// A call of the driver's that such a client would send to a replica, a
// command or a pipeline every command of which is read-only ([replicaRead]),
// goes to the master of its key's slot instead, as DoPinned's do. The
// driver's reads are of state it has just written, and a replica behind its
// master answers from before the write. The one that cost messages was a
// source's Close: its check that the consumer owns nothing pending is an
// XPENDING-only pipeline, a replica that had not yet seen the consumer's last
// deliveries answered that it owned nothing, and the XGROUP DELCONSUMER that
// followed, on the master, deleted the entries the consumer still held, which
// were then never delivered again. Every pipeline the driver sends names the
// keys of one topic, which share a hash tag and so a slot.
//
// Every other call stays with the cluster client, which sends it to the
// master already and follows MOVED and ASK: the first version of this sent
// those to the master's own client too, and on a cluster resharding a topic's
// slot every publication and settlement for it failed with ASK, and with MOVED
// after, until the client reloaded its map. (Over a cluster client without a
// read timeout they do go to the master's own client, and one that meets a
// redirect there goes through the cluster client next: see [bounded].) On the
// master's own connection nothing follows a redirect, so a read that meets one
// fails as retryable and the client's slot map is reloaded, as for DoPinned;
// for Close's check that means the consumer row is kept, which is the safe
// side.
func replicaReads(client redis.UniversalClient) *redis.ClusterClient {
	if cl, ok := client.(*redis.ClusterClient); ok && cl.Options().ReadOnly {
		return cl
	}
	return nil
}

// replicaRead reports whether go-redis may send cmd to a replica: whether
// Redis's command table marks its verb readonly, which is what go-redis routes
// on. Among the verbs the driver sends those are EXISTS, GET, SCAN, XLEN,
// XPENDING, XRANGE, ZCARD and ZRANGEBYSCORE on 7.4 and 8.2, and XINFO as well
// on 6.2, whose table has no subcommands (from 7.0 XINFO is a container whose
// own entry has no flags, so go-redis keeps it on the master, and sending it
// to the master here is the same). No write is in the list.
// TestTheReplicaReadsAreTheServersReadOnlyCommands holds it to a server's
// table.
func replicaRead(cmd streams.Cmd) bool {
	switch strings.ToUpper(cmd.Name()) {
	case "EXISTS", "GET", "SCAN", "XINFO", "XLEN", "XPENDING", "XRANGE", "ZCARD", "ZRANGEBYSCORE":
		return true
	}
	return false
}

// allReplicaReads reports whether every command of cmds is a [replicaRead]:
// go-redis sends a pipeline to a replica only then.
func allReplicaReads(cmds []streams.Cmd) bool {
	for _, cmd := range cmds {
		if !replicaRead(cmd) {
			return false
		}
	}
	return true
}

// DoPinned is DoMulti on one connection.
//
// A pipeline of a plain client already runs on one pooled connection, but
// nothing promises that of a cluster client, which routes a keyless command
// such as WAITAOF to any node. So the connection is taken explicitly: the
// client's own, or that of the master that owns the first key the commands
// name, and a client of another shape gets the pipeline it already has. On a
// cluster that connection's node may have lost the slot since the client last
// read its map, and a redirect there tells the client to reload it.
func (c *commander) DoPinned(ctx context.Context, cmds []streams.Cmd) ([]streams.Result, error) {
	if len(cmds) == 0 {
		return nil, nil
	}
	switch cl := c.client.(type) {
	case *redis.Client:
		return c.unfollowedAll(c.pinnedPipeline(ctx, cl, cmds))
	case *redis.ClusterClient:
		node, err := cl.MasterForKey(ctx, firstKey(cmds))
		if err != nil {
			return nil, err
		}
		out, err := c.pinnedPipeline(ctx, node, cmds)
		if redirected(out, err) {
			// MasterForKey reads the client's cached slot map, and only the
			// client's own command paths refresh it when a node answers
			// MOVED. So the map is reloaded here, as those paths do, or every
			// attempt would go back to the old master until the periodic
			// reload (a minute by default). The reload runs in the
			// background; the attempt that met the redirect wrote nothing and
			// fails as retryable, and the next one goes to the new master.
			cl.ReloadState(ctx)
		}
		return out, err
	default:
		return c.DoMulti(ctx, cmds)
	}
}

// pinnedPipeline sends cmds as one pipeline on one of client's connections.
func (c *commander) pinnedPipeline(ctx context.Context, client *redis.Client, cmds []streams.Cmd) ([]streams.Result, error) {
	if c.bound > 0 {
		// A single-node client runs a pipeline on one connection.
		return execPipeline(ctx, bounded(client, c.bound).Pipeline(), cmds)
	}
	conn := client.Conn()
	defer func() { _ = conn.Close() }()
	return execPipeline(ctx, conn.Pipeline(), cmds)
}

// redirected reports whether a pinned pipeline met a node that no longer owns
// the slot: MOVED (the slot has moved), ASK (it is moving), or READONLY (the
// master has become a replica). These are the replies on which go-redis's
// own cluster paths reload the slot map.
func redirected(out []streams.Result, err error) bool {
	if isRedirect(err) {
		return true
	}
	for _, res := range out {
		if isRedirect(res.Err) {
			return true
		}
	}
	return false
}

// isRedirect reports whether err is one of the replies redirected names.
func isRedirect(err error) bool {
	if err == nil {
		return false
	}
	if _, moved := redis.IsMovedError(err); moved {
		return true
	}
	if _, ask := redis.IsAskError(err); ask {
		return true
	}
	return redis.IsReadOnlyError(err)
}

// firstKey is the first key any of cmds names, or "" when none does.
func firstKey(cmds []streams.Cmd) string {
	for _, cmd := range cmds {
		if key := cmdKey(cmd); key != "" {
			return key
		}
	}
	return ""
}

// cmdKey is the first key cmd names, or "" when it names none.
func cmdKey(cmd streams.Cmd) string {
	if cmd.KeyCount > 0 && cmd.KeyStart < len(cmd.Tokens) {
		return cmd.Tokens[cmd.KeyStart]
	}
	return ""
}

// execPipeline sends cmds through pipe and returns one result per command.
func execPipeline(ctx context.Context, pipe redis.Pipeliner, cmds []streams.Cmd) ([]streams.Result, error) {
	built := make([]*redis.Cmd, len(cmds))
	for i, cmd := range cmds {
		if !cmd.Valid() {
			return nil, errBadCommand
		}
		b, err := build(ctx, cmd)
		if err != nil {
			return nil, err
		}
		built[i] = b
		if perr := pipe.Process(ctx, noRetry{b}); perr != nil {
			return nil, perr
		}
	}
	// Exec's own error is the FIRST failure among the commands, so it must
	// not be attributed to the others: a pipeline of ten XACKs where the
	// first one met NOGROUP still acknowledged nine deliveries, and reporting
	// all ten as failed would make the core retry nine settlements that
	// already happened.
	//
	// The one case where Exec's error belongs to every command is the one
	// where no command has an error of its own: go-redis sets a transport
	// failure on every command it holds and leaves a server's error reply on
	// the command that got it, so "Exec failed and nothing carries an error"
	// means the pipeline never ran -- which is [streams.Commander.DoMulti]'s
	// "no command's outcome is known".
	_, execErr := pipe.Exec(ctx)
	out := make([]streams.Result, len(cmds))
	anyErr := false
	for i, b := range built {
		v, err := convert(b.Result())
		if err != nil {
			anyErr = true
		}
		out[i] = streams.Result{Value: v, Err: err}
	}
	if execErr != nil && !anyErr && !errors.Is(execErr, redis.Nil) {
		return nil, execErr
	}
	return out, nil
}

// Close releases the client when this commander owns it.
func (c *commander) Close() error {
	if !c.own {
		return nil
	}
	return c.client.Close()
}

// Ping is the liveness check one round trip that consumes no message
// and creates no topology.
func (c *commander) Ping(ctx context.Context) error {
	if c.bound > 0 {
		_, err := c.Do(ctx, streams.Ping())
		return err
	}
	return c.client.Ping(ctx).Err()
}

// ServerVersion reads the version out of INFO server.
//
// The capability table branches on it -- WAITAOF needs 7.2, XAUTOCLAIM 6.2 --
// so a driver that could not ask would either claim what it may not have or
// claim nothing. The parsing is [streams.ParseServerInfo], shared with the
// rueidis driver, because telling a Valkey from the Redis version it reports
// for compatibility is a decision and not a detail.
func (c *commander) ServerVersion(ctx context.Context) (version, software string, err error) {
	v, err := c.Do(ctx, streams.InfoServer())
	if err != nil {
		return "", "", err
	}
	text, ok := v.Str()
	if !ok {
		return "", "", nil
	}
	version, software = streams.ParseServerInfo(text)
	return version, software, nil
}

// convert turns a go-redis reply into a [streams.Value].
//
// go-redis decodes a reply into `any` -- int64, string, bool, float64,
// *big.Int, []any, map[any]any -- so this is a type switch rather than a
// walk over a library-specific message type, and the two things it has to get
// right are the two the whole command layer depends on.
//
// A NULL reply arrives as an ERROR ([redis.Nil]) rather than as a value, which
// is go-redis's convention and not Redis's: an XREADGROUP that timed out and
// one that failed are different answers, and a layer that passed Nil through
// as a failure would turn every idle fetch into an error. It becomes
// [streams.Nil].
//
// A RESP3 MAP becomes a FLAT array of alternating key and value, which is
// RESP2's shape and the one that preserves the order an entry's fields were
// written in. Only XINFO's reply reaches this driver as a map and it is read
// by name; nothing whose order matters is ever a map, because an entry's
// fields are an array in every RESP version.
func convert(v any, err error) (streams.Value, error) {
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return streams.Nil(), nil
		}
		return streams.Nil(), err
	}
	return convertValue(v)
}

// convertValue is convert's recursive half.
func convertValue(v any) (streams.Value, error) {
	switch t := v.(type) {
	case nil:
		return streams.Nil(), nil
	case int64:
		return streams.Int(t), nil
	case bool:
		return streams.Bool(t), nil
	case string:
		return streams.Str(t), nil
	case []byte:
		return streams.Str(string(t)), nil
	case float64:
		// A float reply is rendered as its string form: nothing this driver
		// sends returns one, and reading it as an integer would round.
		return streams.Str(strconv.FormatFloat(t, 'f', -1, 64)), nil
	case *big.Int:
		// RESP3's big number, likewise as text: it does not fit an int64 by
		// definition, so converting would be lossy.
		if t == nil {
			return streams.Nil(), nil
		}
		return streams.Str(t.String()), nil
	case error:
		// A nested error reply. go-redis puts one in the slice as a value
		// where rueidis fails the whole reply, and the whole reply is the
		// answer that matches: a reply with an error inside it is not data
		// this driver can read, and the two clients must not disagree about
		// which it is.
		return streams.Nil(), t
	case []any:
		out := make([]streams.Value, 0, len(t))
		for _, item := range t {
			child, cerr := convertValue(item)
			if cerr != nil {
				return streams.Nil(), cerr
			}
			out = append(out, child)
		}
		return streams.ArrOf(out), nil
	case map[any]any:
		// Flattened in the key order the map iteration gives, which is not
		// stable -- and that is acceptable for the ONE place a map reply
		// reaches this driver (XINFO's field/value pairs, read by name).
		out := make([]streams.Value, 0, 2*len(t))
		for k, val := range t {
			key, kerr := convertValue(k)
			if kerr != nil {
				return streams.Nil(), kerr
			}
			child, cerr := convertValue(val)
			if cerr != nil {
				return streams.Nil(), cerr
			}
			out = append(out, key, child)
		}
		return streams.ArrOf(out), nil
	}
	return streams.Nil(), errUnknownReply
}

// The commander's own refusals.
var (
	errBadCommand = errcode.New(errcode.InvalidArgument,
		"iqmq/redis/goredis: the command is empty or its key span is outside its tokens")
	errKeyPositionTooFar = errcode.New(errcode.InvalidArgument,
		"iqmq/redis/goredis: the command's first key is beyond the position go-redis can be told about, so a cluster would route it at random")
	errUnknownReply = errcode.New(errcode.CorruptMessage,
		"iqmq/redis/goredis: the client returned a reply of a Go type this driver does not recognise")
	errNilClient = errcode.New(errcode.InvalidConfig,
		"iqmq/redis/goredis: the client is nil")
	errRing = errcode.New(errcode.InvalidConfig,
		"iqmq/redis/goredis: a *redis.Ring is not accepted: while a shard is down the Ring hashes its topics onto "+
			"the live shards, where the subscriptions have no consumer group, so a publication in that window is "+
			"reported done and no subscriber receives it; use a Redis Cluster (*redis.ClusterClient), or one "+
			"backend per server")
	errBlockBeyondReadTimeout = errcode.New(errcode.InvalidConfig,
		"iqmq/redis/goredis: Config.Block is not shorter than the client's ReadTimeout, so every fetch that waits that long fails with an i/o timeout")
	errDurableBeyondReadTimeout = errcode.New(errcode.InvalidConfig,
		"iqmq/redis/goredis: Config.DurableTimeout is not shorter than the client's ReadTimeout, so a ConfirmDurable publication whose WAITAOF waits that long fails with an i/o timeout")
)

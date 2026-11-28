package redis_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	rd "github.com/iqhive/iqmq/drivers/redis"
	"github.com/iqhive/iqmq/internal/streams"
	"github.com/iqhive/iqmq/internal/streams/fakestreams"
	"github.com/iqhive/iqmq/internal/streams/respsrv"
)

// aclRefused is the in-memory server as a user the ACL refuses the commands
// verbs meets it, every time, in Redis 7's words.
type aclRefused struct {
	*fakestreams.Server
	verbs []string
}

func (s aclRefused) Do(ctx context.Context, c streams.Cmd) (streams.Value, error) {
	for _, verb := range s.verbs {
		if strings.EqualFold(c.Tokens[0], verb) {
			return streams.Nil(), errors.New("NOPERM User iqmq has no permissions to run the '" +
				strings.ToLower(verb) + "' command")
		}
	}
	return s.Server.Do(ctx, c)
}

// serveRefusing serves the in-memory server behind respsrv with verbs refused,
// and opens a backend on it over rueidis.
func serveRefusing(t *testing.T, verbs ...string) (*rd.Backend, error) {
	t.Helper()
	fake := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
	srv, err := respsrv.Serve(aclRefused{fake, verbs}, respsrv.Options{Version: "7.4.2"})
	if err != nil {
		t.Fatalf("respsrv.Serve: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })
	return rd.OpenBackend(t.Context(), rd.Config{
		Addrs: []string{srv.Addr()}, AckDeadline: testLease, ClaimInterval: time.Hour, Block: time.Millisecond,
		AutoCreate: true, Clock: fakeClock{fake},
	})
}

// versionHidden is a commander without [streams.ServerInfo], as a server
// whose INFO gives no version is to the driver: it then asks XAUTOCLAIM.
type versionHidden struct{ streams.Commander }

// TestAServerWhoseACLRefusesINFOStillOpens: the driver page says that when the
// server will not report a version (a managed Redis with INFO behind an ACL)
// the driver asks it directly whether XAUTOCLAIM exists rather than refusing
// a server it can use. The open returned the ACL's refusal of INFO instead,
// so such a user could not open at all. It goes through the shipped rueidis
// commander, whose ServerVersion sends INFO server, over Open.
func TestAServerWhoseACLRefusesINFOStillOpens(t *testing.T) {
	b, err := serveRefusing(t, "INFO")
	if err != nil {
		t.Fatalf("a server whose ACL refuses INFO, with XAUTOCLAIM: open = %v (code %v, retryable %v)",
			err, mq.CodeOf(err), mq.IsRetryable(err))
	}
	defer func() { _ = b.Close() }()
	if version, _, _, _ := b.Profile(); version != "" {
		t.Errorf("Profile version %q from a server that gave none", version)
	}
}

// TestAUserTheACLRefusesXAUTOCLAIMCannotOpen: a user the ACL refuses INFO and
// XAUTOCLAIM. The server has the command, but this user cannot run the
// reclaim loop, so nothing would redeliver what its consumers fetch and do
// not settle. The probe read the refusal as a server that has XAUTOCLAIM, and
// the backend opened Ready on a server it could give only at-most-once. It
// is refused as Forbidden, naming the command.
func TestAUserTheACLRefusesXAUTOCLAIMCannotOpen(t *testing.T) {
	b, err := serveRefusing(t, "INFO", "XAUTOCLAIM")
	if err == nil {
		_ = b.Close()
		t.Fatal("a user the ACL refuses XAUTOCLAIM opened a backend nothing redelivers on")
	}
	if mq.CodeOf(err) != mq.CodeForbidden || mq.IsRetryable(err) || !strings.Contains(err.Error(), "'xautoclaim'") {
		t.Errorf("open = %v (code %v, retryable %v), want a definite CodeForbidden naming xautoclaim",
			err, mq.CodeOf(err), mq.IsRetryable(err))
	}
}

// versionFailing is the in-memory server whose version read fails with err.
type versionFailing struct {
	*fakestreams.Server
	err error
}

func (v versionFailing) ServerVersion(context.Context) (string, string, error) { return "", "", v.err }

// TestOnlyARefusalOfINFOIsAWithheldVersion: a server that refuses INFO, or
// has it renamed away, is one that will not say its version, and the open
// goes on to ask XAUTOCLAIM. Any other failure of the version read fails the
// open with its own code: a go-redis cluster client that may not read the
// cluster's slots answers INFO with that refusal, and opening on it would
// leave every command failing.
func TestOnlyARefusalOfINFOIsAWithheldVersion(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		opens     bool
		code      mq.ErrorCode
		retryable bool
	}{
		{name: "INFO refused by the ACL (7.x)", err: errors.New("NOPERM User iqmq has no permissions to run the 'info' command"), opens: true},
		{name: "INFO refused by the ACL (6.2)", err: errors.New("NOPERM this user has no permissions to run the 'info' command or its subcommand"), opens: true},
		{name: "INFO renamed away", err: errors.New("ERR unknown command 'INFO', with args beginning with: 'server'"), opens: true},
		{name: "CLUSTER SLOTS refused by the ACL", err: errors.New("NOPERM User iqmq has no permissions to run the 'cluster|slots' command"), code: mq.CodeForbidden},
		{name: "a user called 'info'", err: errors.New("NOPERM User to run the 'info' command has no permissions to run the 'cluster|slots' command"), code: mq.CodeForbidden},
		{name: "LOADING", err: errors.New("LOADING Redis is loading the dataset in memory"), code: mq.CodeUnavailable, retryable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
			b, err := rd.BackendWithCommander(t.Context(), versionFailing{fake, tc.err}, driverkit.ClientOwned, rd.Config{
				AckDeadline: testLease, ClaimInterval: time.Hour, Block: time.Millisecond, AutoCreate: true, Clock: fakeClock{fake},
			})
			if tc.opens {
				if err != nil {
					t.Fatalf("the version read answered %q: open = %v (code %v); the server withheld its version", tc.err, err, mq.CodeOf(err))
				}
				_ = b.Close()
				return
			}
			if err == nil {
				_ = b.Close()
				t.Fatalf("the version read answered %q and the backend opened", tc.err)
			}
			if mq.CodeOf(err) != tc.code || mq.IsRetryable(err) != tc.retryable {
				t.Errorf("the version read answered %q: open = %v (code %v, retryable %v), want code %v, retryable %v",
					tc.err, err, mq.CodeOf(err), mq.IsRetryable(err), tc.code, tc.retryable)
			}
		})
	}
}

// TestOnlyAMissingXAUTOCLAIMIsAnOldServer: with no version to go on, the
// driver asks XAUTOCLAIM, and it read every answer but success and NOGROUP as
// "this server has no XAUTOCLAIM": a LOADING server, a probe key outside the
// user's key patterns, a timeout. The open was refused as a server older than
// 6.2, CodeUnsupported and never retryable, though the server had the command.
// Only "unknown command" says the command is missing. A refusal of the probe's
// key says the user may run it (Redis checks the command before the keys), and
// any other failure is the open's, with its own code, the ACL's refusal of
// XAUTOCLAIM itself included (Forbidden: nothing would redeliver).
func TestOnlyAMissingXAUTOCLAIMIsAnOldServer(t *testing.T) {
	for _, tc := range []struct {
		name      string
		reply     error
		opens     bool
		code      mq.ErrorCode
		retryable bool
	}{
		{name: "NOGROUP", reply: errors.New("NOGROUP No such key '{iqmq-xautoclaim-probe}' or consumer group 'iqmq-probe'"), opens: true},
		{name: "NOPERM on the probe key", reply: errors.New("NOPERM No permissions to access a key"), opens: true},
		{name: "NOPERM on the command", reply: errors.New("NOPERM User iqmq has no permissions to run the 'xautoclaim' command"), code: mq.CodeForbidden},
		{name: "NOPERM on the probe key (6.2)", reply: errors.New("NOPERM this user has no permissions to access one of the keys used as arguments"), opens: true},
		{name: "NOPERM on CLUSTER SLOTS", reply: errors.New("NOPERM User iqmq has no permissions to run the 'cluster|slots' command"), code: mq.CodeForbidden},
		{name: "unknown command, in backticks", reply: errors.New("ERR unknown command `XAUTOCLAIM`, with args beginning with: `{iqmq-xautoclaim-probe}`"), code: mq.CodeUnsupported},
		{name: "LOADING", reply: errors.New("LOADING Redis is loading the dataset in memory"), code: mq.CodeUnavailable, retryable: true},
		{name: "a deadline", reply: context.DeadlineExceeded, code: mq.CodeDeadlineExceeded, retryable: true},
		{name: "unknown command", reply: errors.New("ERR unknown command 'XAUTOCLAIM', with args beginning with: '{iqmq-xautoclaim-probe}'"), code: mq.CodeUnsupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
			fake.Fail("XAUTOCLAIM", tc.reply)
			b, err := rd.BackendWithCommander(t.Context(), versionHidden{fake}, driverkit.ClientOwned, rd.Config{
				AckDeadline: testLease, ClaimInterval: time.Hour, Block: time.Millisecond, AutoCreate: true, Clock: fakeClock{fake},
			})
			if tc.opens {
				if err != nil {
					t.Fatalf("XAUTOCLAIM probe answered %q: open = %v (code %v); the answer shows the command exists",
						tc.reply, err, mq.CodeOf(err))
				}
				_ = b.Close()
				return
			}
			if err == nil {
				_ = b.Close()
				t.Fatalf("XAUTOCLAIM probe answered %q and the backend opened", tc.reply)
			}
			if mq.CodeOf(err) != tc.code || mq.IsRetryable(err) != tc.retryable {
				t.Errorf("XAUTOCLAIM probe answered %q: open = %v (code %v, retryable %v), want code %v, retryable %v",
					tc.reply, err, mq.CodeOf(err), mq.IsRetryable(err), tc.code, tc.retryable)
			}
			if tooOld := strings.Contains(err.Error(), "XAUTOCLAIM (Redis 6.2)"); tooOld != (tc.code == mq.CodeUnsupported) {
				t.Errorf("XAUTOCLAIM probe answered %q: open = %v; only a missing command is a server too old", tc.reply, err)
			}
		})
	}
}

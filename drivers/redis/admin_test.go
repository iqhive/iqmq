package redis_test

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	rd "github.com/iqhive/iqmq/drivers/redis"
	"github.com/iqhive/iqmq/internal/streams"
	"github.com/iqhive/iqmq/internal/streams/fakestreams"
)

// The Admin surface's destroying and inspecting halves.
//
// The creating half is already driven by every test that provisions a topic.
// DeleteSubscription had no test at all, and Stats and Purge were covered
// only as far as their happy paths -- which for Stats is the least
// interesting part, because the whole point of it is what it does when Redis
// answers something other than a number.

// adminOf is the admin surface over a rig.
func adminOf(t *testing.T, r *rig) mq.Admin {
	t.Helper()
	adm, err := r.b.Admin()
	if err != nil {
		t.Fatalf("Admin(): %v", err)
	}
	return adm
}

// provisioned is a rig with one topic and one subscription on it.
func provisioned(t *testing.T, sub string) (*rig, mq.Admin) {
	t.Helper()
	r := newRig(t)
	adm := adminOf(t, r)
	if err := adm.EnsureTopic(r.ctx, mq.TopicSpec{Name: testTopic}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	if err := adm.EnsureSubscription(r.ctx, mq.SubscriptionSpec{Topic: testTopic, Name: sub}); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	return r, adm
}

// TestPurgeSkipsTheUndeliveredAndKeepsSomebodysInFlightWork.
//
// A purge here is XGROUP SETID to the end of the stream, which moves the
// group past everything it has not delivered. It deliberately does NOT touch
// the pending-entries list: an entry in the pending list HAS been delivered
// and is somebody's in-flight work, so deleting it would be a purge that
// threw away a message a handler is running.
//
// Both halves are asserted here, because a purge that emptied the pending
// list too would still pass a test that only checked the depth.
func TestPurgeSkipsTheUndeliveredAndKeepsSomebodysInFlightWork(t *testing.T) {
	r, adm := provisioned(t, "workers")
	sink, src := r.openPair(t)

	for range 3 {
		if err := sink.Publish(r.ctx, &mq.Message{Topic: testTopic, Body: []byte("x")}, nil); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	// One delivered and unsettled: this is what must survive the purge.
	dst := make([]mq.DriverDelivery, 1)
	fctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
	defer cancel()
	if n, err := src.Fetch(fctx, dst); err != nil || n != 1 {
		t.Fatalf("Fetch returned %d, %v; want one delivery to hold unsettled", n, err)
	}

	before, err := adm.Stats(r.ctx, testTopic, "workers")
	if err != nil {
		t.Fatalf("Stats before the purge: %v", err)
	}
	// However many the source PREFETCHED is how many are pending: a fetch of
	// one reads a batch, and every entry in that batch has been delivered.
	// The count is whatever it is; what matters is that the purge does not
	// change it.
	if before.InFlight.Value == 0 {
		t.Fatal("nothing is in flight before the purge, so the purge would prove nothing about pending work")
	}

	if err := adm.Purge(r.ctx, testTopic, "workers"); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	after, err := adm.Stats(r.ctx, testTopic, "workers")
	if err != nil {
		t.Fatalf("Stats after the purge: %v", err)
	}
	if after.Depth.Value != 0 {
		t.Errorf("the subscription is still %d entries behind after Purge, want 0", after.Depth.Value)
	}
	if after.InFlight.Value != before.InFlight.Value {
		t.Errorf("Purge changed the in-flight count from %d to %d; a purge is about what has NOT been "+
			"delivered, and a pending entry is a message somebody's handler is running",
			before.InFlight.Value, after.InFlight.Value)
	}
}

// TestDeleteSubscriptionRemovesTheGroupAndIsIdempotent.
//
// Every shard's group is destroyed, and a shard that has no group is not a
// failure: NOGROUP is what a second delete sees, and a teardown that failed
// on it would need a pre-check with the window a pre-check always has.
func TestDeleteSubscriptionRemovesTheGroupAndIsIdempotent(t *testing.T) {
	r, adm := provisioned(t, "workers")

	if _, err := adm.Stats(r.ctx, testTopic, "workers"); err != nil {
		t.Fatalf("Stats on the provisioned subscription: %v", err)
	}
	if err := adm.DeleteSubscription(r.ctx, testTopic, "workers"); err != nil {
		t.Fatalf("DeleteSubscription: %v", err)
	}
	if _, err := adm.Stats(r.ctx, testTopic, "workers"); err == nil {
		t.Error("Stats still answers for a subscription that was deleted; the group is still there")
	}
	if err := adm.DeleteSubscription(r.ctx, testTopic, "workers"); err != nil {
		t.Errorf("DeleteSubscription a second time is %v, want nil: NOGROUP is what a second delete sees "+
			"and the caller asked for the group to be gone, which it is", err)
	}
}

// TestStatsForASubscriptionNobodyCreatedIsNotAnEmptyQueue.
//
// A group that exists nowhere sums to zero on every shard, exactly as an
// empty one does. Answering QueueStats{} would tell a caller their
// subscription is drained and up to date when in fact nothing is reading.
func TestStatsForASubscriptionNobodyCreatedIsNotAnEmptyQueue(t *testing.T) {
	r, adm := provisioned(t, "workers")

	_, err := adm.Stats(r.ctx, testTopic, "nobody-created-this")
	if err == nil {
		t.Fatal("Stats for a group that exists nowhere returned figures; it sums to the same zero an empty " +
			"subscription does, and the two are very different facts")
	}
}

// TestStatsReportsRedisOwnLagAndSaysWhenItCannot.
//
// Redis reports a group's `lag` as NIL once an XDEL or an XTRIM has made the
// count unreliable, and Limit is how "the server did not say" is
// reported rather than as a zero. The pending count is never unknown, so the
// two fields have to move independently: a driver that took one Known for
// both would either lose the pending count or claim a lag nobody computed.
func TestStatsReportsRedisOwnLagAndSaysWhenItCannot(t *testing.T) {
	r, adm := provisioned(t, "workers")
	sink, _ := r.openPair(t)
	for range 2 {
		if err := sink.Publish(r.ctx, &mq.Message{Topic: testTopic, Body: []byte("x")}, nil); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}

	stats, err := adm.Stats(r.ctx, testTopic, "workers")
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if !stats.Lag.Known {
		t.Error("Stats reports the lag as unknown on an untrimmed stream, where Redis does report it")
	}
	if stats.Depth.Value != stats.Lag.Value {
		t.Errorf("Stats reports depth %d and lag %d; on a consumer group they are the same figure -- the "+
			"entries the group has not been delivered", stats.Depth.Value, stats.Lag.Value)
	}
	if !stats.InFlight.Known {
		t.Error("Stats reports the in-flight count as unknown; the pending count is always a number")
	}
}

// redis62Groups is the in-memory Redis answering XINFO GROUPS as Redis 6.2
// does: name, consumers, pending and last-delivered-id, without the "lag"
// and "entries-read" fields 7.0 added.
type redis62Groups struct{ *fakestreams.Server }

func (s redis62Groups) DoMulti(ctx context.Context, cs []streams.Cmd) ([]streams.Result, error) {
	out, err := s.Server.DoMulti(ctx, cs)
	if err != nil {
		return out, err
	}
	for i, c := range cs {
		if len(c.Tokens) < 2 || c.Tokens[0] != "XINFO" || c.Tokens[1] != "GROUPS" {
			continue
		}
		rows, _ := out[i].Value.Arr()
		trimmed := make([]streams.Value, 0, len(rows))
		for _, row := range rows {
			fields, _ := row.Arr()
			kept := make([]streams.Value, 0, len(fields))
			for j := 0; j+1 < len(fields); j += 2 {
				if name, _ := fields[j].Str(); name == "lag" || name == "entries-read" {
					continue
				}
				kept = append(kept, fields[j], fields[j+1])
			}
			trimmed = append(trimmed, streams.ArrOf(kept))
		}
		out[i].Value = streams.ArrOf(trimmed)
	}
	return out, nil
}

// TestStatsOnRedis62SaysItDoesNotKnowTheDepth is Admin.Stats on the oldest
// server the driver opens against.
//
// Depth and Lag are XINFO GROUPS' "lag", which Redis 6.2 does not report.
// The row was read as a known lag of zero unless the field was present and
// nil, so on 6.2 every subscription reported a known Depth of zero however
// much it had not consumed.
func TestStatsOnRedis62SaysItDoesNotKnowTheDepth(t *testing.T) {
	srv := fakestreams.New(fakestreams.Options{AOF: true, Version: "6.2.14"})
	b, err := rd.BackendWithCommander(context.Background(), redis62Groups{srv}, driverkit.ClientOwned,
		rd.Config{AutoCreate: true, ClaimInterval: time.Hour, Clock: fakeClock{srv}})
	if err != nil {
		t.Fatalf("BackendWithCommander: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	r := &rig{srv: srv, b: b, ctx: context.Background()}
	adm := adminOf(t, r)
	if err := adm.EnsureSubscription(r.ctx, mq.SubscriptionSpec{Topic: testTopic, Name: "workers"}); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	sink, _ := r.openPair(t)
	for range 3 {
		if err := sink.Publish(r.ctx, &mq.Message{Topic: testTopic, Body: []byte("x")}, nil); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	stats, err := adm.Stats(r.ctx, testTopic, "workers")
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.Depth.Known || stats.Lag.Known {
		t.Errorf("Stats on Redis 6.2 with 3 messages nobody consumed reports Depth %+v and Lag %+v; "+
			"6.2 does not report a lag, so neither is known", stats.Depth, stats.Lag)
	}
	if !stats.InFlight.Known {
		t.Error("Stats on Redis 6.2 reports the in-flight count as unknown; the pending count is always a number")
	}
}

// TestAnAdministrativeFailureIsReportedAndNotSwallowed.
//
// Every one of these goes through DoMulti, and every one of them has a
// per-result error to check as well as the call's own -- DoMulti itself
// returns nil and puts the failure in the result. A driver that checked only
// the call would report success for a command the server refused.
//
// The fake's fault table is one-shot and keyed by verb and subcommand, so
// each of these fails exactly ONE shard's command and the rest succeed: the
// per-result check is the only thing that can notice.
func TestAnAdministrativeFailureIsReportedAndNotSwallowed(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail string
		call func(mq.Admin, *rig) error
	}{
		{"EnsureTopic", "XGROUP CREATE", func(a mq.Admin, r *rig) error {
			return a.EnsureTopic(r.ctx, mq.TopicSpec{Name: "another.topic"})
		}},
		{"EnsureSubscription", "XGROUP CREATE", func(a mq.Admin, r *rig) error {
			return a.EnsureSubscription(r.ctx, mq.SubscriptionSpec{Topic: testTopic, Name: "second"})
		}},
		{"DeleteSubscription", "XGROUP DESTROY", func(a mq.Admin, r *rig) error {
			return a.DeleteSubscription(r.ctx, testTopic, "workers")
		}},
		{"Purge", "XGROUP SETID", func(a mq.Admin, r *rig) error {
			return a.Purge(r.ctx, testTopic, "workers")
		}},
		{"Stats", "XINFO", func(a mq.Admin, r *rig) error {
			_, err := a.Stats(r.ctx, testTopic, "workers")
			return err
		}},
		{"DeleteTopic", "DEL", func(a mq.Admin, r *rig) error {
			return a.DeleteTopic(r.ctx, testTopic)
		}},
		{"ListTopics", "SCAN", func(a mq.Admin, r *rig) error {
			for _, err := range a.ListTopics(r.ctx) {
				if err != nil {
					return err
				}
			}
			return nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, adm := provisioned(t, "workers")
			r.srv.Fail(tc.fail, errors.New("ERR the server refused it"))
			if err := tc.call(adm, r); err == nil {
				t.Errorf("%s returned nil while %s was failing; the per-result error has to be checked as "+
					"well as the call's own, or a refused command reads as success", tc.name, tc.fail)
			}
		})
	}
}

// TestATopicNameTheKeyLayoutRefusesIsRefusedByEveryCall.
//
// The key layout puts a topic in a hash tag, so a topic containing a brace
// cannot be addressed at all. The refusal belongs on every call that takes a
// name -- one that forgot would build a key that collides with another
// topic's.
func TestATopicNameTheKeyLayoutRefusesIsRefusedByEveryCall(t *testing.T) {
	r, adm := provisioned(t, "workers")
	const bad = "orders{shard}"

	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"EnsureTopic", func() error { return adm.EnsureTopic(r.ctx, mq.TopicSpec{Name: bad}) }},
		{"DeleteTopic", func() error { return adm.DeleteTopic(r.ctx, bad) }},
		{"EnsureSubscription", func() error {
			return adm.EnsureSubscription(r.ctx, mq.SubscriptionSpec{Topic: bad, Name: "workers"})
		}},
		{"DeleteSubscription", func() error { return adm.DeleteSubscription(r.ctx, bad, "workers") }},
		{"Purge", func() error { return adm.Purge(r.ctx, bad, "workers") }},
		{"Stats", func() error { _, err := adm.Stats(r.ctx, bad, "workers"); return err }},
	} {
		if err := tc.call(); err == nil {
			t.Errorf("%s accepted the topic %q, which the key layout cannot address", tc.name, bad)
		}
	}
}

// TestAdminIsRefusedOnAClosedBackend.
func TestAdminIsRefusedOnAClosedBackend(t *testing.T) {
	r := newRig(t)
	if err := r.b.Close(); err != nil {
		t.Fatalf("closing the backend: %v", err)
	}
	if _, err := r.b.Admin(); err == nil {
		t.Error("Admin() on a closed backend returned a surface; there is no connection left to administer over")
	}
	_ = rd.DriverName
}

// TestAnUnknownLagIsReportedAsUnknownAndNotAsZero.
//
// Redis answers a group's `lag` with NIL once an XDEL or an XTRIM has made
// the count unreliable. The specification forbids reporting that as zero: a caller
// watching the depth would see a backlog turn into "drained" the moment
// somebody trimmed the stream.
//
// The pending count is never unknown, so the two fields have to move
// independently -- a driver that took one Known for both would either lose
// the in-flight count or claim a lag nobody computed.
func TestAnUnknownLagIsReportedAsUnknownAndNotAsZero(t *testing.T) {
	r, adm := provisioned(t, "workers")
	sink, src := r.openPair(t)
	for range 2 {
		if err := sink.Publish(r.ctx, &mq.Message{Topic: testTopic, Body: []byte("x")}, nil); err != nil {
			t.Fatalf("Publish: %v", err)
		}
	}
	dst := make([]mq.DriverDelivery, 1)
	fctx, cancel := context.WithTimeout(r.ctx, 2*time.Second)
	defer cancel()
	if _, err := src.Fetch(fctx, dst); err != nil {
		t.Fatalf("Fetch: %v", err)
	}

	r.srv.ReportUnknownLag()
	stats, err := adm.Stats(r.ctx, testTopic, "workers")
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.Lag.Known {
		t.Errorf("Stats reports the lag as known (%d) while the server answered nil; a caller watching the "+
			"depth would see a backlog turn into \"drained\" the moment somebody trimmed the stream",
			stats.Lag.Value)
	}
	if stats.Depth.Known {
		t.Errorf("Stats reports the depth as known (%d) while the lag it comes from is not", stats.Depth.Value)
	}
	if !stats.InFlight.Known {
		t.Error("Stats lost the in-flight count along with the lag; the pending count is always a number")
	}
}

// zcardRefused is the in-memory Redis with ZCARD refused, as an ACL that
// does not list it refuses it.
type zcardRefused struct{ *fakestreams.Server }

func (s zcardRefused) DoMulti(ctx context.Context, cs []streams.Cmd) ([]streams.Result, error) {
	out, err := s.Server.DoMulti(ctx, cs)
	for i, c := range cs {
		if i < len(out) && strings.EqualFold(c.Tokens[0], "ZCARD") {
			out[i] = streams.Result{Value: streams.Nil(), Err: errors.New("NOPERM User iqmq has no permissions to run the 'zcard' command")}
		}
	}
	return out, err
}

// TestStatsDoesNotCallParkedRedeliveriesAKnownZero: a nack with a delay under
// the zsetmover strategy acknowledges the entry and parks it in the topic's
// sorted set until it is due. The message is waiting, and Stats, which reads
// only XINFO GROUPS, reported Depth 0, Lag 0 and InFlight 0 as known figures
// for a subscription whose messages were all parked. The sets belong to the
// topic, not to one subscription, so while they hold anything Depth and Lag
// are unknown, and so they are when the server will not say whether they do.
func TestStatsDoesNotCallParkedRedeliveriesAKnownZero(t *testing.T) {
	open := func(t *testing.T, cmder streams.Commander, srv *fakestreams.Server) (*rig, mq.Admin, mq.Sink, mq.Source) {
		t.Helper()
		b, err := rd.BackendWithCommander(t.Context(), cmder, driverkit.ClientOwned, rd.Config{
			AutoCreate: true, Clock: fakeClock{srv}, ClaimInterval: time.Hour,
			Nack: streams.ZSetMover, MoverInterval: time.Hour,
		})
		if err != nil {
			t.Fatalf("BackendWithCommander: %v", err)
		}
		t.Cleanup(func() { _ = b.Close() })
		r := &rig{srv: srv, b: b, ctx: t.Context()}
		sink, src := r.openPair(t)
		return r, adminOf(t, r), sink, src
	}
	t.Run("parked messages", func(t *testing.T) {
		srv := fakestreams.New(fakestreams.Options{Version: "7.4.2", AOF: true})
		r, adm, sink, src := open(t, srv, srv)
		stats, err := adm.Stats(r.ctx, testTopic, testSub)
		if err != nil {
			t.Fatalf("Stats: %v", err)
		}
		if !stats.Depth.Known || stats.Depth.Value != 0 || !stats.Lag.Known {
			t.Fatalf("Stats of an empty subscription with nothing parked: Depth %+v, Lag %+v, want a known 0",
				stats.Depth, stats.Lag)
		}
		const n = 3
		for range n {
			if err := sink.Publish(r.ctx, &mq.Message{Topic: testTopic, Body: []byte("retry me later")}, nil); err != nil {
				t.Fatalf("Publish: %v", err)
			}
		}
		for range n {
			d := fetchOne(t, r.ctx, src)
			if err := src.Settler().Nack(r.ctx, &d, mq.NackOptions{Action: mq.NackActionRequeue, Delay: time.Hour}); err != nil {
				t.Fatalf("Nack with a delay: %v", err)
			}
		}
		stats, err = adm.Stats(r.ctx, testTopic, testSub)
		if err != nil {
			t.Fatalf("Stats: %v", err)
		}
		if stats.Depth.Known || stats.Lag.Known {
			t.Errorf("%d messages parked for a delayed redelivery: Depth %+v, Lag %+v, want both unknown",
				n, stats.Depth, stats.Lag)
		}
		if !stats.InFlight.Known || stats.InFlight.Value != 0 {
			t.Errorf("InFlight %+v, want a known 0: a parked message has been settled", stats.InFlight)
		}
	})
	t.Run("ZCARD refused by the ACL", func(t *testing.T) {
		srv := fakestreams.New(fakestreams.Options{Version: "7.4.2", AOF: true})
		r, adm, _, _ := open(t, zcardRefused{srv}, srv)
		stats, err := adm.Stats(r.ctx, testTopic, testSub)
		if err != nil {
			t.Fatalf("Stats: %v", err)
		}
		if stats.Depth.Known || stats.Lag.Known || !stats.InFlight.Known {
			t.Errorf("a server that will not say whether anything is parked: Depth %+v, Lag %+v, InFlight %+v, "+
				"want Depth and Lag unknown and InFlight known", stats.Depth, stats.Lag, stats.InFlight)
		}
	})
}

// TestDeletingASubscriptionOnATopicThatIsNotThereIsSuccess.
//
// XGROUP DESTROY answers 0 destroyed groups for a group missing from a
// stream that exists, and "The XGROUP subcommand requires the key to exist"
// for a key that does not, which the driver reads as the group being gone
// (noStream). The fake answered 0 for the missing key too, so this test
// needed no tolerance from the driver and the real server's answer failed the
// call.
func TestDeletingASubscriptionOnATopicThatIsNotThereIsSuccess(t *testing.T) {
	r := newRig(t)
	adm := adminOf(t, r)

	if err := adm.DeleteSubscription(r.ctx, "topic.nobody.created", "workers"); err != nil {
		t.Errorf("DeleteSubscription on a topic that does not exist is %v, want nil: the caller asked for the "+
			"group to be gone, which it is", err)
	}
}

// TestDeleteSubscriptionToleratesNOGROUPFromTheServer.
//
// A server that answers NOGROUP instead of a count is saying the group is not
// there, which is what a delete wants. The tolerance is reached by INJECTING
// the reply rather than by provoking it: the fake models XGROUP DESTROY as
// the integer reply Redis documents, so nothing it does on its own produces a
// NOGROUP, and the branch would otherwise be unreachable without a container.
func TestDeleteSubscriptionToleratesNOGROUPFromTheServer(t *testing.T) {
	r, adm := provisioned(t, "workers")
	r.srv.Fail("XGROUP DESTROY", errors.New("NOGROUP No such key or consumer group"))

	if err := adm.DeleteSubscription(r.ctx, testTopic, "workers"); err != nil {
		t.Errorf("DeleteSubscription is %v when the server answered NOGROUP, want nil: the server is saying "+
			"the group is not there, which is what the caller asked for", err)
	}
}

// TestListTopicsUnderAKeyPrefixWithAGlobCharacter is a KeyPrefix holding a
// character SCAN's MATCH reads as a pattern operator, which Validate accepts.
// The pattern was the prefix as it stood, so "env[a]:" matched the character
// "a" rather than the text "[a]", and a backslash escaped the character after
// it: ListTopics listed nothing, and said nothing. The pattern now ends at the
// first such character, and the prefix check every key already went through
// leaves out the keys of a prefix that only shares the text before it.
func TestListTopicsUnderAKeyPrefixWithAGlobCharacter(t *testing.T) {
	for _, tc := range []struct{ prefix, sibling string }{
		{"env[a]:", "env:"},
		{`a\b:`, "ab:"},
		{"a*b:", "axb:"},
		{"a?b:", "axb:"},
	} {
		t.Run(tc.prefix, func(t *testing.T) {
			srv := fakestreams.New(fakestreams.Options{AOF: true})
			rec := &recorder{srv: srv}
			open := func(cmder streams.Commander, prefix string) mq.Admin {
				b, err := rd.BackendWithCommander(context.Background(), cmder, driverkit.ClientBorrowed, rd.Config{
					KeyPrefix: prefix, AutoCreate: true, Clock: fakeClock{srv},
				})
				if err != nil {
					t.Fatalf("BackendWithCommander(KeyPrefix %q): %v", prefix, err)
				}
				t.Cleanup(func() { _ = b.Close() })
				adm, err := b.Admin()
				if err != nil {
					t.Fatalf("Admin: %v", err)
				}
				if err := adm.EnsureTopic(context.Background(), mq.TopicSpec{Name: testTopic}); err != nil {
					t.Fatalf("EnsureTopic under KeyPrefix %q: %v", prefix, err)
				}
				return adm
			}
			adm := open(rec, tc.prefix)
			open(srv, tc.sibling)
			var names []string
			for topic, err := range adm.ListTopics(context.Background()) {
				if err != nil {
					t.Fatalf("ListTopics: %v", err)
				}
				names = append(names, topic)
			}
			if len(names) != 1 || names[0] != testTopic {
				t.Errorf("ListTopics under KeyPrefix %q = %q, want [%q]", tc.prefix, names, testTopic)
			}
			for _, c := range rec.sent {
				if c.Name() != "SCAN" {
					continue
				}
				for i, tok := range c.Tokens {
					if tok != "MATCH" || i+1 == len(c.Tokens) {
						continue
					}
					if p := c.Tokens[i+1]; strings.ContainsAny(strings.TrimSuffix(p, "*"), `*?[]\`) {
						t.Errorf("SCAN MATCH %q under KeyPrefix %q reads part of the prefix as a pattern", p, tc.prefix)
					}
				}
			}
		})
	}
}

// TestATopicWhoseStreamIsMissing is what the driver answers for a topic whose
// stream does not exist: a source opened with AutoCreate off is refused with
// errNoAutoCreate, which names the setting, DeleteSubscription succeeds
// because the group is gone, and Purge and Stats are CodeNotFound.
//
// Redis does not answer NOGROUP for a missing key from XGROUP or XINFO. Every
// XGROUP subcommand answers "The XGROUP subcommand requires the key to
// exist" and XINFO "no such key", and the driver branched on NOGROUP alone,
// which its in-memory server answered (TestFakeAnswersAMissingStreamAsRedisDoes
// holds the server to Redis now). Against a real server the open was
// CodeUnknown with Redis's text, DeleteSubscription failed, and Purge and
// Stats were CodeUnknown. With IQMQ_REDIS_ADDR set, it also runs against
// that server.
func TestATopicWhoseStreamIsMissing(t *testing.T) {
	check := func(t *testing.T, b *rd.Backend) {
		t.Helper()
		ctx := t.Context()
		topic := "missing." + strconv.FormatInt(time.Now().UnixNano(), 36)
		src, err := b.OpenSource(ctx, mq.SourceConfig{Topic: topic, Subscription: testSub, Prefetch: 1})
		if err == nil {
			_ = src.Close()
		}
		if mq.CodeOf(err) != mq.CodeNotFound || !strings.Contains(err.Error(), "AutoCreate") {
			t.Errorf("OpenSource with AutoCreate off on a missing stream = %v (code %v), want CodeNotFound naming AutoCreate",
				err, mq.CodeOf(err))
		}
		adm, err := b.Admin()
		if err != nil {
			t.Fatalf("Admin: %v", err)
		}
		if err := adm.DeleteSubscription(ctx, topic, testSub); err != nil {
			t.Errorf("DeleteSubscription on a missing stream = %v (code %v), want nil: the group is gone", err, mq.CodeOf(err))
		}
		if err := adm.Purge(ctx, topic, testSub); mq.CodeOf(err) != mq.CodeNotFound {
			t.Errorf("Purge on a missing stream = %v (code %v), want CodeNotFound", err, mq.CodeOf(err))
		}
		if _, err := adm.Stats(ctx, topic, testSub); mq.CodeOf(err) != mq.CodeNotFound {
			t.Errorf("Stats on a missing stream = %v (code %v), want CodeNotFound", err, mq.CodeOf(err))
		}
	}
	t.Run("the in-memory server", func(t *testing.T) {
		srv := fakestreams.New(fakestreams.Options{AOF: true, Version: "7.4.2"})
		b, err := rd.BackendWithCommander(t.Context(), srv, driverkit.ClientOwned, rd.Config{Clock: fakeClock{srv}})
		if err != nil {
			t.Fatalf("BackendWithCommander: %v", err)
		}
		t.Cleanup(func() { _ = b.Close() })
		check(t, b)
	})
	t.Run("IQMQ_REDIS_ADDR", func(t *testing.T) {
		addr := os.Getenv("IQMQ_REDIS_ADDR")
		if addr == "" {
			t.Skip("set IQMQ_REDIS_ADDR to run this against a server")
		}
		b, err := rd.OpenBackend(t.Context(), rd.Config{Addrs: []string{addr}})
		if err != nil {
			t.Fatalf("OpenBackend: %v", err)
		}
		t.Cleanup(func() { _ = b.Close() })
		check(t, b)
	})
}

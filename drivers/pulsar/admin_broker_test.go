package pulsar_test

import (
	"context"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	pd "github.com/iqhive/iqmq/drivers/pulsar"
	"github.com/iqhive/iqmq/drivers/pulsar/pulsarfake"
)

// The administrative surface against a real broker's web service, named by
// IQMQ_PULSAR_ADMIN_URL (http://127.0.0.1:8080 of the pinned
// apachepulsar/pulsar standalone). The binary protocol is the in-process
// model: these are about what the HTTP API answers, which the fake in
// admin_test.go copies and a real broker is the authority on.

// brokerAdmin opens a backend whose administrative surface is the real
// broker's, with mutate applied to its configuration.
func brokerAdmin(t *testing.T, mutate func(*pd.Config)) (*pd.Backend, mq.Admin) {
	t.Helper()
	url := os.Getenv("IQMQ_PULSAR_ADMIN_URL")
	if url == "" {
		t.Skip("IQMQ_PULSAR_ADMIN_URL is not set; these tests ask a real broker's administrative API")
	}
	server := pulsarfake.New()
	cfg := rigConfig(server)
	cfg.AdminURL = url
	if mutate != nil {
		mutate(&cfg)
	}
	b, err := pd.BackendWithClient(context.Background(), server.Client(), driverkit.ClientOwned, cfg)
	if err != nil {
		t.Fatalf("BackendWithClient: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	adm, err := b.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	return b, adm
}

// uniqueName is a topic name no earlier run left behind.
func uniqueName(prefix string) string {
	return prefix + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// TestBrokerStatsOfAPartitionedTopic is Stats of the partitioned topic
// EnsureTopic creates with Config.Partitions set, and of the subscription
// EnsureSubscription creates on it.
func TestBrokerStatsOfAPartitionedTopic(t *testing.T) {
	_, adm := brokerAdmin(t, func(c *pd.Config) { c.Partitions = 2 })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	topic := uniqueName("stats")
	if err := adm.EnsureTopic(ctx, mq.TopicSpec{Name: topic}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	t.Cleanup(func() { _ = adm.DeleteTopic(context.Background(), topic) })
	if err := adm.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: topic, Name: "workers"}); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	st, err := adm.Stats(ctx, topic, "workers")
	if err != nil {
		t.Fatalf("Stats of the partitioned topic EnsureTopic created = %v (code %v)", err, mq.CodeOf(err))
	}
	if !st.Depth.Known || st.Depth.Value != 0 {
		t.Fatalf("Stats of a new subscription = %+v, want a known depth of zero", st)
	}
}

// TestBrokerListTopicsNamesAPartitionedTopicOnce is ListTopics after
// EnsureTopic created one partitioned topic.
func TestBrokerListTopicsNamesAPartitionedTopicOnce(t *testing.T) {
	prefix := uniqueName("list") + "-"
	_, adm := brokerAdmin(t, func(c *pd.Config) {
		c.Partitions = 2
		c.TopicPrefix = prefix
	})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := adm.EnsureTopic(ctx, mq.TopicSpec{Name: "orders"}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	t.Cleanup(func() { _ = adm.DeleteTopic(context.Background(), "orders") })
	var mine []string
	for name, err := range adm.ListTopics(ctx) {
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		if name == "orders" || strings.Contains(name, prefix) {
			mine = append(mine, name)
		}
	}
	if len(mine) != 1 || mine[0] != "orders" {
		t.Fatalf("ListTopics yielded %q for the one partitioned topic \"orders\"", mine)
	}
}

// TestBrokerDeleteTopicRemovesEitherForm is DeleteTopic of the partitioned
// and the non-partitioned topic EnsureTopic creates, and of one that does not
// exist. It goes to the partitioned endpoint first and falls through only on
// the answers that say the topic has no partitioned metadata, which on 4.2.4
// are a 409 for a non-partitioned topic and a 404 for a missing one. The
// non-partitioned endpoint answers a partitioned topic with 409 there, not
// 404, so a fall-through that reached it could not report the partitions gone.
func TestBrokerDeleteTopicRemovesEitherForm(t *testing.T) {
	for _, partitions := range []int{2, 0} {
		t.Run("Partitions="+strconv.Itoa(partitions), func(t *testing.T) {
			prefix := uniqueName("delete") + "-"
			_, adm := brokerAdmin(t, func(c *pd.Config) {
				c.Partitions = partitions
				c.TopicPrefix = prefix
			})
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := adm.EnsureTopic(ctx, mq.TopicSpec{Name: "orders"}); err != nil {
				t.Fatalf("EnsureTopic: %v", err)
			}
			if err := adm.DeleteTopic(ctx, "orders"); err != nil {
				t.Fatalf("DeleteTopic of the topic EnsureTopic created = %v (code %v)", err, mq.CodeOf(err))
			}
			for name, err := range adm.ListTopics(ctx) {
				if err != nil {
					t.Fatalf("ListTopics: %v", err)
				}
				if strings.Contains(name, "orders") {
					t.Fatalf("ListTopics still yields %q after DeleteTopic returned nil", name)
				}
			}
			if err := adm.DeleteTopic(ctx, "orders"); err != nil {
				t.Fatalf("DeleteTopic of a topic already gone = %v (code %v), want nil", err, mq.CodeOf(err))
			}
		})
	}
}

// TestBrokerEnsureSubscriptionStartsAtTheEndOfTheTopic is a subscription
// provisioned on a topic that holds messages, which another subscription keeps
// there. Its first consumer is given what is published from then on.
func TestBrokerEnsureSubscriptionStartsAtTheEndOfTheTopic(t *testing.T) {
	for _, partitions := range []int{0, 3} {
		t.Run("Partitions="+strconv.Itoa(partitions), func(t *testing.T) {
			d := deploy(t, liveBroker(t), pd.SubscriptionShared, partitions)
			d.cfg.AdminURL = d.admin
			b := d.replica(t, d.client(t))
			if _, err := b.OpenSource(t.Context(), mq.SourceConfig{
				Topic: d.topic, Subscription: "audit", Prefetch: 16, Metadata: mq.MetadataNativeStrict,
			}); err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			d.publish(t, "old-1", "old-2")
			adm, err := b.Admin()
			if err != nil {
				t.Fatalf("Admin: %v", err)
			}
			if err := adm.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: d.topic, Name: startSub}); err != nil {
				t.Fatalf("EnsureSubscription: %v", err)
			}
			src, err := d.open(t.Context(), b, mq.StartLatest())
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			d.expect(t, "the subscription's first consumer", src, d.publish(t, "new"))
		})
	}
}

// TestBrokerEnsureSubscriptionLeavesUnreadMessages is a service that ensures
// its topology each time it starts, on a broker that has loaded the topic
// again since the messages came. With lazyCursorRecovery=true the broker does
// not know the subscription then, and moved it to the end of the topic. A
// partition that never had the subscription is given one at the end.
func TestBrokerEnsureSubscriptionLeavesUnreadMessages(t *testing.T) {
	for _, tc := range []struct {
		name       string
		partitions int
		// lacks is the partition without the subscription, or -1.
		lacks int
	}{{"a topic", 0, -1}, {"three partitions", 3, -1}, {"one of three partitions without it", 3, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := deploy(t, liveBroker(t), pd.SubscriptionShared, tc.partitions)
			d.cfg.AdminURL = d.admin
			b := d.replica(t, d.client(t))
			adm, err := b.Admin()
			if err != nil {
				t.Fatalf("Admin: %v", err)
			}
			ensure := func() {
				t.Helper()
				if err := adm.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: d.topic, Name: startSub}); err != nil {
					t.Fatalf("EnsureSubscription: %v", err)
				}
			}
			ensure()
			if tc.lacks >= 0 {
				d.operate(t, http.MethodDelete, pd.PartitionSuffix+strconv.Itoa(tc.lacks)+"/subscription/"+startSub, "")
			}
			unread := d.publish(t, "unread")
			if tc.lacks >= 0 {
				unread = slices.Delete(unread, tc.lacks, tc.lacks+1)
			}
			d.operate(t, http.MethodPut, "/unload", "")
			ensure()
			unread = append(unread, d.publish(t, "new")...)
			src, err := d.open(t.Context(), b, mq.StartLatest())
			if err != nil {
				t.Fatalf("OpenSource: %v", err)
			}
			d.expect(t, "the subscription's first consumer", src, unread)
		})
	}
}

// TestBrokerVersionFromTheBroker is DriverInfo.BrokerVersion with an
// administrative endpoint.
func TestBrokerVersionFromTheBroker(t *testing.T) {
	b, _ := brokerAdmin(t, nil)
	v := b.Info().BrokerVersion
	if v == "" || strings.ContainsAny(v, "\"\n ") {
		t.Fatalf("DriverInfo.BrokerVersion is %q although the administrative API was asked", v)
	}
	if want := os.Getenv("IQMQ_PULSAR_VERSION"); want != "" && v != want {
		t.Fatalf("DriverInfo.BrokerVersion is %q, want %q", v, want)
	}
}

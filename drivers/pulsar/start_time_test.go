package pulsar_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	plog "github.com/apache/pulsar-client-go/pulsar/log"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	pd "github.com/iqhive/iqmq/drivers/pulsar"
	"github.com/iqhive/iqmq/drivers/pulsar/internal/pulsarapi"
	"github.com/iqhive/iqmq/drivers/pulsar/pulsarfake"
)

// A service whose consumers start at a time, deployed, restarted and scaled:
// on the in-process model, and on the real broker named by IQMQ_PULSAR_ADDR
// (127.0.0.1:6650) and IQMQ_PULSAR_ADMIN_URL (http://127.0.0.1:8080) when they
// are set.

const (
	startSub = "billing"
	// startWindow is how far back the service starts, and less than it is
	// ever down for.
	startWindow = 200 * time.Millisecond
)

// startBroker is a broker the service is deployed on.
type startBroker struct {
	connect func() (pulsarapi.Client, error)
	config  pd.Config
	// admin is the URL of its administrative API.
	admin string
	// pass lets d go by on the clock that stamps a publication, and now
	// reads it.
	pass func(d time.Duration)
	now  func() time.Time
	// split makes a topic of n partitions.
	split func(t *testing.T, topic string, n int)
	// patience is how long a message that is due may take, and quiet how
	// long nothing has to arrive for nothing to be on its way.
	patience, quiet time.Duration
	// model is nil on a real broker.
	model *startModel
}

// startModel is what an open meets on a real broker that pulsarfake leaves
// out: the topics' policies, a cursor that is not loaded, and the
// administrative API.
type startModel struct {
	mu     sync.Mutex
	topics map[string]*startTopic
}

type startTopic struct {
	// partitions is how many the topic has, or 0.
	partitions int
	// durable is the durable subscriptions, and asleep the ones whose
	// cursor a broker with lazyCursorRecovery=true has not loaded since the
	// topic was unloaded.
	durable, asleep []string
	// consumers counts the open consumers of each subscription.
	consumers map[string]int
	// policies are the topic's, by their names in the administrative API.
	policies map[string]string
	// deleted is the partitions that are not there.
	deleted []string
}

// topic is what the model has of the topic or of the one that a partition is
// of. The caller holds mu.
func (m *startModel) topic(name string) *startTopic {
	name, _, _ = strings.Cut(name, pd.PartitionSuffix)
	st := m.topics[name]
	if st == nil {
		st = &startTopic{consumers: map[string]int{}, policies: map[string]string{}}
		m.topics[name] = st
	}
	return st
}

// The topic policies that can leave a claim no room, and what Pulsar 4.2.4
// answers a subscribe that one of them refuses. The last one is not a policy of
// Pulsar's: it stands for a broker that checks permissions, and is the one
// subscription the client's role may use.
const (
	subscriptionTypes = "subscriptionTypesEnabled"
	maxSubscriptions  = "maxSubscriptionsPerTopic"
	maxConsumers      = "maxConsumers"
	permitted         = "permitted"

	refusedRole          = "server error: AuthorizationError: Client is not authorized to subscribe"
	refusedType          = "server error: NotAllowedError: Topic[{persistent://public/default/%s}] doesn't support Exclusive sub type!"
	refusedSubscriptions = "server error: NotAllowedError: Exceed the maximum number of subscriptions of the topic: persistent://public/default/%s"
	refusedConsumers     = "server error: ConsumerBusy: Topic reached max consumers limit"
)

// refusal is what the topic's policies refuse a subscribe with, or "".
func (st *startTopic) refusal(o pulsar.ConsumerOptions) string {
	if only := st.policies[permitted]; only != "" && o.SubscriptionName != only {
		return refusedRole
	}
	local := o.Topic[strings.LastIndex(o.Topic, "/")+1:]
	local, _, _ = strings.Cut(local, pd.PartitionSuffix)
	open, names := 0, slices.Clone(st.durable)
	for name, n := range st.consumers {
		open += n
		if n > 0 && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	if limit, err := strconv.Atoi(st.policies[maxConsumers]); err == nil && open >= limit {
		return refusedConsumers
	}
	if allowed := st.policies[subscriptionTypes]; allowed != "" && o.Type == pulsar.Exclusive {
		return fmt.Sprintf(refusedType, local)
	}
	limit, err := strconv.Atoi(st.policies[maxSubscriptions])
	if err == nil && len(names) >= limit && !slices.Contains(names, o.SubscriptionName) {
		return fmt.Sprintf(refusedSubscriptions, local)
	}
	return ""
}

// ServeHTTP answers an administrative request as Pulsar 4.2.4 does. The list
// of subscriptions has the ones whose cursors are loaded, and internal-info
// the cursors in the metadata store, by the names Java's URLEncoder gives
// them. A partition that is not there is a 404 in the one and a 500 in the
// other, and the topic's own internal-info, which has every partition's
// cursors, is a 500 then too.
func (m *startModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.Replace(strings.TrimPrefix(r.URL.Path, "/admin/v2/"), "/", "://", 1)
	cut := strings.LastIndex(path, "/")
	name, what := path[:cut], path[cut+1:]
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.topic(name)
	gone, whole := slices.Contains(st.deleted, name), !strings.Contains(name, pd.PartitionSuffix)
	switch {
	case r.Method == http.MethodDelete:
		m.topic(path).deleted = append(m.topic(path).deleted, path)
		w.WriteHeader(http.StatusNoContent)
	case what == "unload":
		st.asleep = slices.Clone(st.durable)
		w.WriteHeader(http.StatusNoContent)
	case what == subscriptionTypes || what == maxSubscriptions || what == maxConsumers || what == permitted:
		if r.Method == http.MethodPost {
			value, _ := io.ReadAll(r.Body)
			st.policies[what] = string(value)
		}
		_, _ = io.WriteString(w, st.policies[what])
	case what == "subscriptions" && gone:
		http.Error(w, `{"reason":"Topic not found"}`, http.StatusNotFound)
	case what == "subscriptions":
		_ = json.NewEncoder(w).Encode(slices.DeleteFunc(append([]string{}, st.durable...), func(sub string) bool {
			return slices.Contains(st.asleep, sub)
		}))
	case what == "partitions":
		_ = json.NewEncoder(w).Encode(map[string]any{"partitions": st.partitions, "deleted": false})
	case what == "internal-info" && (gone || whole && len(st.deleted) > 0):
		http.Error(w, "<html>Internal Server Error</html>", http.StatusInternalServerError)
	case what == "internal-info":
		cursors := map[string]any{}
		for _, sub := range st.durable {
			cursors[url.QueryEscape(sub)] = map[string]any{"cursorsLedgerId": 7}
		}
		info := map[string]any{"version": 1, "cursors": cursors}
		if whole && st.partitions > 0 {
			partitions := map[string]any{}
			for p := range st.partitions {
				partitions[name+pd.PartitionSuffix+strconv.Itoa(p)] = info
			}
			info = map[string]any{"version": 0, "partitions": partitions}
		}
		_ = json.NewEncoder(w).Encode(info)
	default:
		w.WriteHeader(http.StatusNoContent)
	}
}

// subscribe is the broker's side of a subscribe that pulsarfake answers.
func (m *startModel) subscribe(cl pulsarapi.Client, o pulsar.ConsumerOptions) (pulsar.Consumer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, sub := m.topic(o.Topic), o.SubscriptionName
	if refusal := st.refusal(o); refusal != "" {
		return nil, errors.New(refusal)
	}
	if i := slices.Index(st.asleep, sub); i >= 0 {
		// Whoever asks for the cursor wakes it. A non-durable consumer
		// is let in meanwhile, on a subscription of its own.
		st.asleep = slices.Delete(st.asleep, i, i+1)
		if o.SubscriptionMode == pulsar.NonDurable {
			o.SubscriptionName += "-asleep"
		}
	}
	cons, err := cl.Subscribe(o)
	if err != nil {
		return nil, err
	}
	if o.SubscriptionMode == pulsar.Durable && !slices.Contains(st.durable, sub) {
		st.durable = append(st.durable, sub)
	}
	st.consumers[sub]++
	return &modelConsumer{Consumer: cons, left: sync.OnceFunc(func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		st.consumers[sub]--
	})}, nil
}

type modelConsumer struct {
	pulsar.Consumer
	left func()
}

func (c *modelConsumer) Close() {
	c.Consumer.Close()
	c.left()
}

// modelBroker is the in-process model.
func modelBroker(t *testing.T) *startBroker {
	t.Helper()
	server := pulsarfake.New()
	model := &startModel{topics: map[string]*startTopic{}}
	srv := httptest.NewServer(model)
	t.Cleanup(srv.Close)
	return &startBroker{
		connect: func() (pulsarapi.Client, error) { return server.Client(), nil },
		config:  rigConfig(server),
		admin:   srv.URL,
		pass:    server.Advance,
		now:     server.Now,
		split: func(_ *testing.T, topic string, n int) {
			topic = "persistent://public/default/" + topic
			server.AddPartitions(topic, n)
			model.mu.Lock()
			defer model.mu.Unlock()
			model.topic(topic).partitions = n
		},
		patience: 5 * time.Second,
		quiet:    50 * time.Millisecond,
		model:    model,
	}
}

// liveBroker is the real broker the environment names.
func liveBroker(t *testing.T) *startBroker {
	t.Helper()
	addr, admin := os.Getenv("IQMQ_PULSAR_ADDR"), os.Getenv("IQMQ_PULSAR_ADMIN_URL")
	if addr == "" || admin == "" {
		t.Skip("IQMQ_PULSAR_ADDR and IQMQ_PULSAR_ADMIN_URL are not set; this deploys the service on a real broker")
	}
	return &startBroker{
		connect: func() (pulsarapi.Client, error) {
			return pulsar.NewClient(pulsar.ClientOptions{URL: "pulsar://" + addr, Logger: plog.DefaultNopLogger()})
		},
		config: pd.Config{ServiceURL: "pulsar://" + addr},
		admin:  admin,
		pass:   time.Sleep,
		now:    time.Now,
		split: func(t *testing.T, topic string, n int) {
			t.Helper()
			_, adm := brokerAdmin(t, func(c *pd.Config) { c.Partitions = n })
			if err := adm.EnsureTopic(context.Background(), mq.TopicSpec{Name: topic}); err != nil {
				t.Fatalf("EnsureTopic: %v", err)
			}
		},
		patience: 30 * time.Second,
		// A Failover subscription waits a second before it hands a new
		// consumer anything (activeConsumerFailoverDelayTimeMillis).
		quiet: 1500 * time.Millisecond,
	}
}

// startClient is one replica's connection, with the broker's side of a
// subscribe and of a seek in the test's hands.
type startClient struct {
	pulsarapi.Client
	d *deployment
	// subscribe, when set, answers a subscribe in place of the broker.
	subscribe func(pulsar.ConsumerOptions) (pulsar.Consumer, error)
	// seek, when set, runs before a seek and fails it with its error.
	seek func() error
	// answers counts the broker's answers to a subscribe.
	answers atomic.Int32
}

func (c *startClient) Subscribe(o pulsar.ConsumerOptions) (pulsar.Consumer, error) {
	subscribe := c.broker
	if c.subscribe != nil {
		subscribe = c.subscribe
	}
	cons, err := subscribe(o)
	if err != nil {
		return nil, err
	}
	return &startConsumer{Consumer: cons, c: c}, nil
}

// broker is the broker's own answer to a subscribe.
func (c *startClient) broker(o pulsar.ConsumerOptions) (pulsar.Consumer, error) {
	defer c.answers.Add(1)
	if c.d.model != nil {
		return c.d.model.subscribe(c.Client, o)
	}
	return c.Client.Subscribe(o)
}

type startConsumer struct {
	pulsar.Consumer
	c *startClient
}

func (s *startConsumer) SeekByTime(at time.Time) error {
	s.c.d.seeks.Add(1)
	if s.c.seek != nil {
		if err := s.c.seek(); err != nil {
			return err
		}
	}
	return s.Consumer.SeekByTime(at)
}

// deployment is the service on one broker: the topic it reads, and what every
// replica of it is configured with.
type deployment struct {
	*startBroker
	cfg   pd.Config
	topic string
	// keys names one key per partition of the topic.
	keys []string
	// seeks counts the seeks of every replica.
	seeks atomic.Int32
}

// deploy makes the topic, of n partitions or none, for a service that reads it
// through a subscription of this kind.
func deploy(t *testing.T, b *startBroker, kind pd.SubscriptionKind, partitions int) *deployment {
	t.Helper()
	d := &deployment{startBroker: b, cfg: b.config, topic: uniqueName("start"), keys: []string{"key"}}
	d.cfg.SubscriptionType = kind
	if partitions > 0 {
		b.split(t, d.topic, partitions)
		d.keys = make([]string, partitions)
		for p := range partitions {
			for i := 0; d.keys[p] == ""; i++ {
				if key := "key-" + strconv.Itoa(i); pulsarfake.PartitionOf(key, partitions) == p {
					d.keys[p] = key
				}
			}
		}
	}
	return d
}

// eachDeployment runs the test for every subscription type, on a topic with
// and without partitions, and with and without an administrative API to ask.
func eachDeployment(t *testing.T, run func(t *testing.T, d *deployment)) {
	t.Helper()
	for name, broker := range map[string]func(*testing.T) *startBroker{"model": modelBroker, "broker": liveBroker} {
		t.Run(name, func(t *testing.T) {
			// Skips the group when there is no such broker.
			broker(t)
			for _, kind := range pd.SubscriptionKinds() {
				for topic, partitions := range map[string]int{"topic": 0, "partitions": 3} {
					for _, admin := range []string{"no AdminURL", "AdminURL"} {
						t.Run(kind.String()+"/"+topic+"/"+admin, func(t *testing.T) {
							t.Parallel()
							d := deploy(t, broker(t), kind, partitions)
							if admin == "AdminURL" {
								d.cfg.AdminURL = d.admin
							}
							run(t, d)
						})
					}
				}
			}
		})
	}
}

// client is a replica's connection.
func (d *deployment) client(t *testing.T) *startClient {
	t.Helper()
	cl, err := d.connect()
	if err != nil {
		t.Fatalf("connecting to the broker: %v", err)
	}
	return &startClient{Client: cl, d: d}
}

// replica starts one replica of the service over a connection of its own.
func (d *deployment) replica(t *testing.T, cl *startClient) *pd.Backend {
	t.Helper()
	b, err := pd.BackendWithClient(t.Context(), cl, driverkit.ClientOwned, d.cfg)
	if err != nil {
		t.Fatalf("BackendWithClient: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// open opens the service's consumer.
func (d *deployment) open(ctx context.Context, b *pd.Backend, start mq.StartPosition) (mq.Source, error) {
	return b.OpenSource(ctx, mq.SourceConfig{
		Topic: d.topic, Subscription: startSub, Prefetch: 16, Metadata: mq.MetadataNativeStrict, Start: start,
	})
}

// run starts a replica whose consumer starts at a time, and stop shuts it down.
func (d *deployment) run(t *testing.T, at time.Time) (src mq.Source, stop func()) {
	t.Helper()
	b := d.replica(t, d.client(t))
	src, err := d.open(t.Context(), b, mq.StartAt(at))
	if err != nil {
		t.Fatalf("a consumer that starts at a time: %v (code %v)", err, mq.CodeOf(err))
	}
	return src, func() {
		if err := b.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}
}

// publish publishes each of names on every partition, and returns what the
// messages say.
func (d *deployment) publish(t *testing.T, names ...string) []string {
	t.Helper()
	b := d.replica(t, d.client(t))
	defer func() { _ = b.Close() }()
	snk := sinkOf(t, b, d.topic, mq.MetadataNativeStrict)
	bodies := make([]string, 0, len(names)*len(d.keys))
	for _, name := range names {
		for p, key := range d.keys {
			body := name + "/" + strconv.Itoa(p)
			publish(t, snk, &mq.Message{Key: []byte(key), Body: []byte(body)})
			bodies = append(bodies, body)
		}
	}
	return bodies
}

// receive handles messages until every one of want has come and nothing more
// does, and returns what came.
func (d *deployment) receive(t *testing.T, src mq.Source, want []string) []string {
	t.Helper()
	missing := map[string]bool{}
	for _, body := range want {
		missing[body] = true
	}
	got := []string{}
	dst := make([]mq.DriverDelivery, 16)
	for {
		wait := d.quiet
		if len(missing) > 0 {
			wait = d.patience
		}
		ctx, cancel := context.WithTimeout(t.Context(), wait)
		n, err := src.Fetch(ctx, dst)
		cancel()
		if n == 0 {
			if !isTimeout(err) {
				t.Fatalf("Fetch: %v", err)
			}
			slices.Sort(got)
			return got
		}
		for i := range n {
			body := string(dst[i].Message.Body)
			got = append(got, body)
			delete(missing, body)
			if err := src.Settler().Ack(context.Background(), &dst[i]); err != nil {
				t.Fatalf("Ack(%s): %v", body, err)
			}
		}
	}
}

// operate sends the administrative API a request about the topic, as an
// operator's tools do, and returns the answer.
func (d *deployment) operate(t *testing.T, method, path, body string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method,
		d.admin+"/admin/v2/persistent/public/default/"+d.topic+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	answer, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode >= 300 {
		t.Fatalf("%s %s: HTTP %d %s %v", method, path, resp.StatusCode, answer, err)
	}
	return string(answer)
}

// limit sets a policy of the topic and returns once the broker has it.
func (d *deployment) limit(t *testing.T, policy, value string) {
	t.Helper()
	d.operate(t, http.MethodPost, "/"+policy, value)
	waitFor(t, policy+" "+value, func() bool { return d.operate(t, http.MethodGet, "/"+policy, "") == value })
}

// expect fails the test unless src is given want, each once, and nothing else.
func (d *deployment) expect(t *testing.T, what string, src mq.Source, want []string) {
	t.Helper()
	want = slices.Sorted(slices.Values(want))
	if got := d.receive(t, src, want); !slices.Equal(got, want) {
		t.Fatalf("%s was given %q, want %q", what, got, want)
	}
}

// TestAStartTimeLeavesAnExistingSubscriptionWhereItIs is a service that starts
// its consumers at a time a little before now, deployed and then down for
// longer than that while messages arrive. The open sought the subscription
// whether or not it existed, so the second deployment discarded everything
// published before its start time: nobody was given those messages, and no
// error said so.
func TestAStartTimeLeavesAnExistingSubscriptionWhereItIs(t *testing.T) {
	eachDeployment(t, func(t *testing.T, d *deployment) {
		d.publish(t, "before")
		d.pass(startWindow)
		src, stop := d.run(t, d.now())
		d.expect(t, "the first deployment", src, d.publish(t, "order-1"))
		stop()

		unread := d.publish(t, "order-2", "order-3")
		d.pass(2 * startWindow)
		unread = append(unread, d.publish(t, "order-4")...)
		src, stop = d.run(t, d.now().Add(-startWindow))
		d.expect(t, "the second deployment", src, unread)
		stop()
	})
}

// TestAStartTimeLeavesASubscriptionTheBrokerHasNotLoaded is the second
// deployment on a broker that has unloaded the topic meanwhile. With
// lazyCursorRecovery=true the broker then knows the subscription only once
// somebody has asked for it: the list the administrative API gives is without
// it, and a first question is let in. A second question is refused, unless the
// cursor of one of several partitions is slower, which the page says.
//
// With AdminURL the open subscribes once, for its consumer. A claim beside that
// would make a fleet that restarts take turns.
func TestAStartTimeLeavesASubscriptionTheBrokerHasNotLoaded(t *testing.T) {
	eachDeployment(t, func(t *testing.T, d *deployment) {
		if d.model == nil && d.cfg.AdminURL == "" {
			t.Skip("without AdminURL a real broker can answer before it has loaded every partition's cursor")
		}
		d.publish(t, "before")
		d.pass(startWindow)
		src, stop := d.run(t, d.now())
		d.expect(t, "the first deployment", src, d.publish(t, "order-1"))
		stop()

		unread := d.publish(t, "order-2")
		d.pass(startWindow)
		d.operate(t, http.MethodPut, "/unload", "")
		d.seeks.Store(0)
		cl := d.client(t)
		src, err := d.open(t.Context(), d.replica(t, cl), mq.StartAt(d.now()))
		if err != nil {
			t.Fatalf("the second deployment: %v (code %v)", err, mq.CodeOf(err))
		}
		if n := d.seeks.Load(); n != 0 {
			t.Errorf("the second deployment sought the subscription %d times", n)
		}
		if n := cl.answers.Load(); d.cfg.AdminURL != "" && n != 1 {
			t.Errorf("the second deployment subscribed %d times, want once", n)
		}
		d.expect(t, "the second deployment", src, unread)
	})
}

// TestAnExistingSubscriptionOpensWhereTheTopicLeavesNoRoomForAClaim is a topic
// whose policies refuse the consumer an open claims a new subscription with:
// the topic does not allow the Exclusive type, or has no room for another
// subscription or consumer. A broker that checks permissions can refuse it for
// its name. An open of a subscription that exists needs no claim. One that
// finds none cannot make it safely, and says why.
func TestAnExistingSubscriptionOpensWhereTheTopicLeavesNoRoomForAClaim(t *testing.T) {
	for name, broker := range map[string]func(*testing.T) *startBroker{"model": modelBroker, "broker": liveBroker} {
		for _, admin := range []string{"no AdminURL", "AdminURL"} {
			for _, tc := range []struct {
				name, policy string
				// existing leaves an open of a subscription that is
				// there as little room as it needs, and fresh one of
				// a new subscription less than that.
				existing, fresh string
				reason          string
			}{
				{"type", subscriptionTypes, `["Shared"]`, `["Shared"]`, refusedType},
				{"subscriptions", maxSubscriptions, "1", "1", refusedSubscriptions},
				{"consumers", maxConsumers, "1", map[string]string{"no AdminURL": "2", "AdminURL": "1"}[admin], refusedConsumers},
				{"permission", permitted, startSub, startSub, refusedRole},
			} {
				run := func(what string, test func(t *testing.T, d *deployment)) {
					t.Run(name+"/"+admin+"/"+tc.name+"/"+what, func(t *testing.T) {
						t.Parallel()
						d := deploy(t, broker(t), pd.SubscriptionShared, 0)
						if d.model == nil && tc.policy == permitted {
							t.Skip("the standalone broker checks no permissions")
						}
						if admin == "AdminURL" {
							d.cfg.AdminURL = d.admin
						}
						d.publish(t, "before")
						d.pass(startWindow)
						test(t, d)
					})
				}
				run("existing", func(t *testing.T, d *deployment) {
					src, stop := d.run(t, d.now())
					d.expect(t, "the first deployment", src, d.publish(t, "order-1"))
					stop()
					unread := d.publish(t, "order-2")
					d.pass(startWindow)
					d.limit(t, tc.policy, tc.existing)
					src, _ = d.run(t, d.now())
					d.expect(t, "the second deployment", src, unread)
				})
				run("new", func(t *testing.T, d *deployment) {
					d.limit(t, tc.policy, tc.fresh)
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					defer cancel()
					_, err := d.open(ctx, d.replica(t, d.client(t)), mq.StartAt(d.now()))
					reason := strings.ReplaceAll(tc.reason, "%s", d.topic)
					if mq.CodeOf(err) != mq.CodeUnsupported || !strings.Contains(err.Error(), reason) || !strings.Contains(err.Error(), "AdminURL") {
						t.Errorf("a new subscription = %v (code %v), want Unsupported and a text with %q and AdminURL", err, mq.CodeOf(err), reason)
					}
					waitFor(t, "a topic without subscriptions", func() bool {
						return strings.TrimSpace(d.operate(t, http.MethodGet, "/subscriptions", "")) == "[]"
					})
				})
			}
		}
	}
}

// TestANewSubscriptionOnATopicWithoutOneOfItsPartitions is a topic one of whose
// partitions the broker has deleted, as it does with one that nobody uses.
// There is no cursor of it to look for, and the open makes it again.
func TestANewSubscriptionOnATopicWithoutOneOfItsPartitions(t *testing.T) {
	for name, broker := range map[string]func(*testing.T) *startBroker{"model": modelBroker, "broker": liveBroker} {
		t.Run(name, func(t *testing.T) {
			d := deploy(t, broker(t), pd.SubscriptionShared, 3)
			d.cfg.AdminURL = d.admin
			d.publish(t, "before")
			d.operate(t, http.MethodDelete, pd.PartitionSuffix+"1?force=true", "")
			d.pass(startWindow)
			src, _ := d.run(t, d.now())
			d.expect(t, "a consumer that starts at a time", src, d.publish(t, "order-1"))
		})
	}
}

// TestAnOpenAsksAboutEveryPartitionAtOnce is the first open of a subscription
// on a topic of many partitions, away from the administrative API and under a
// deadline. It asked about each partition in turn, before its claim and again
// under it, and kept nothing for the next try, so an open with a deadline
// shorter than that was given up every time. One request has the answer for
// all of them, unless a partition is not there.
func TestAnOpenAsksAboutEveryPartitionAtOnce(t *testing.T) {
	const (
		partitions = 100
		away       = 20 * time.Millisecond
		deadline   = 2 * time.Second
		// atOnce is as many requests as one open may have under way.
		atOnce = 32
	)
	for _, tc := range []struct {
		name string
		// gone is a partition the broker has deleted.
		gone string
		// requests is how many an open needs.
		requests int32
	}{
		{"every partition is there", "", 5},
		{"one is not", "57", 5 + 2*(1+partitions+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := deploy(t, modelBroker(t), pd.SubscriptionShared, partitions)
			if tc.gone != "" {
				d.operate(t, http.MethodDelete, pd.PartitionSuffix+tc.gone+"?force=true", "")
			}
			var requests atomic.Int32
			underWay := make(chan struct{}, atOnce)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, d.topic) {
					requests.Add(1)
				}
				select {
				case underWay <- struct{}{}:
					defer func() { <-underWay }()
				default:
					t.Errorf("the open had more than %d requests under way", atOnce)
				}
				time.Sleep(away)
				d.model.ServeHTTP(w, r)
			}))
			defer srv.Close()
			d.cfg.AdminURL = srv.URL
			b := d.replica(t, d.client(t))

			ctx, cancel := context.WithTimeout(t.Context(), deadline)
			defer cancel()
			if _, err := d.open(ctx, b, mq.StartAt(d.now())); err != nil {
				t.Errorf("a first open under a %v deadline: %v", deadline, err)
			}
			if n := requests.Load(); n > tc.requests {
				t.Errorf("the open made %d requests about %d partitions, want %d at most", n, partitions, tc.requests)
			}
		})
	}
}

// TestAReplicaThatStartsAtATimeLeavesTheOthersTheirBacklog is a second replica
// started while the first one works through messages older than the second
// one's start time. Its open discarded them under the first.
func TestAReplicaThatStartsAtATimeLeavesTheOthersTheirBacklog(t *testing.T) {
	eachDeployment(t, func(t *testing.T, d *deployment) {
		if d.cfg.SubscriptionType == pd.SubscriptionExclusive {
			t.Skip("an Exclusive subscription takes one consumer")
		}
		_, stop := d.run(t, d.now())
		backlog := d.publish(t, "order-1", "order-2")
		d.pass(2 * startWindow)
		src, _ := d.run(t, d.now().Add(-startWindow))
		// What the first replica was holding goes back to the second.
		stop()
		d.expect(t, "the replica that was left", src, backlog)
	})
}

// TestAFixedStartTimeIsNotReplayedAtEveryOpen is a start time written in the
// service's configuration. Every deployment sought back to it and handled
// every message since again.
func TestAFixedStartTimeIsNotReplayedAtEveryOpen(t *testing.T) {
	eachDeployment(t, func(t *testing.T, d *deployment) {
		at := d.now()
		orders := d.publish(t, "order-1", "order-2")
		for _, deployed := range []string{"the first deployment", "the second deployment"} {
			src, stop := d.run(t, at)
			d.expect(t, deployed, src, orders)
			stop()
			orders = nil
		}
	})
}

// making stops the first open of the subscription as its durable subscribe
// goes out, and counts what other opens ask about the subscription meanwhile.
type making struct {
	// begun is closed when the first open is there, and carryOn lets it go
	// on.
	begun, carryOn chan struct{}
	once           sync.Once
	questions      atomic.Int32
}

func newMaking() *making {
	return &making{begun: make(chan struct{}), carryOn: make(chan struct{})}
}

// watch puts m between the client and the broker.
func (m *making) watch(cl *startClient) *startClient {
	cl.subscribe = func(o pulsar.ConsumerOptions) (pulsar.Consumer, error) {
		if o.SubscriptionMode == pulsar.Durable {
			m.once.Do(func() {
				close(m.begun)
				<-m.carryOn
			})
			return cl.broker(o)
		}
		select {
		case <-m.carryOn:
		case <-m.begun:
			if o.SubscriptionName == startSub {
				m.questions.Add(1)
			}
		default:
		}
		return cl.broker(o)
	}
	return cl
}

// finish lets the first open go on once the broker has answered the others,
// and fails the test if they asked about the subscription.
func (m *making) finish(t *testing.T, answered func() bool) {
	t.Helper()
	defer close(m.carryOn)
	waitFor(t, "the broker's answers to the other opens", answered)
	if n := m.questions.Load(); n > 0 {
		t.Errorf("other opens held the subscription's name %d times while the first one made the subscription", n)
	}
}

// TestReplicasOpeningANewSubscriptionTogetherSeekItOnce is every replica of a
// new service opening its consumer at once. If each one that found no
// subscription sought, the later seeks would move what the first one's
// consumer is reading, and a broker fails a seek that meets another. If one
// asked the broker about the subscription while another made it, the broker
// could delete the new cursor with the question, and give no replica
// anything.
func TestReplicasOpeningANewSubscriptionTogetherSeekItOnce(t *testing.T) {
	eachDeployment(t, func(t *testing.T, d *deployment) {
		if d.cfg.SubscriptionType == pd.SubscriptionExclusive {
			t.Skip("an Exclusive subscription takes one consumer")
		}
		d.publish(t, "before")
		d.pass(startWindow)
		at := d.now()
		orders := d.publish(t, "order-1", "order-2")

		const replicas = 6
		first := newMaking()
		clients, backends := make([]*startClient, replicas), make([]*pd.Backend, replicas)
		for i := range backends {
			clients[i] = first.watch(d.client(t))
			backends[i] = d.replica(t, clients[i])
		}
		var wg sync.WaitGroup
		srcs, errs := make([]mq.Source, replicas), make([]error, replicas)
		open := func(i int) {
			wg.Go(func() { srcs[i], errs[i] = d.open(t.Context(), backends[i], mq.StartAt(at)) })
		}
		open(0)
		<-first.begun
		for i := range replicas - 1 {
			open(i + 1)
		}
		first.finish(t, func() bool {
			return !slices.ContainsFunc(clients[1:], func(cl *startClient) bool { return cl.answers.Load() == 0 })
		})
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Errorf("replica %d: %v (code %v)", i, err, mq.CodeOf(err))
			}
		}
		if n := d.seeks.Load(); n != 1 {
			t.Errorf("%d replicas sought the subscription %d times, want once", replicas, n)
		}
		if t.Failed() {
			return
		}
		for _, b := range backends[1:] {
			_ = b.Close()
		}
		got := d.receive(t, srcs[0], orders)
		for _, order := range orders {
			if !slices.Contains(got, order) {
				t.Errorf("the replica that was left was given %q, without %s", got, order)
			}
		}
	})
}

// TestAnOpenTriedAgainLeavesTheOneItGaveUpOnToFinish is a service that gives
// up on its first open and tries again at once. The open it gave up on goes on
// making the subscription, so a question from the second one could have the
// broker delete it.
func TestAnOpenTriedAgainLeavesTheOneItGaveUpOnToFinish(t *testing.T) {
	eachDeployment(t, func(t *testing.T, d *deployment) {
		if d.cfg.SubscriptionType == pd.SubscriptionExclusive {
			t.Skip("an Exclusive subscription takes one consumer")
		}
		d.publish(t, "before")
		d.pass(startWindow)
		at := d.now()
		orders := d.publish(t, "order-1")

		first := newMaking()
		cl := first.watch(d.client(t))
		b := d.replica(t, cl)
		ctx, giveUp := context.WithCancel(t.Context())
		defer giveUp()
		var wg sync.WaitGroup
		defer wg.Wait()
		wg.Go(func() {
			if _, err := d.open(ctx, b, mq.StartAt(at)); !errors.Is(err, context.Canceled) {
				t.Errorf("an open its caller gave up on = %v, want context.Canceled", err)
			}
		})
		<-first.begun
		before := cl.answers.Load()
		giveUp()
		wg.Wait()
		var src mq.Source
		var err error
		wg.Go(func() { src, err = d.open(t.Context(), b, mq.StartAt(at)) })
		first.finish(t, func() bool { return cl.answers.Load() >= before+3 })
		wg.Wait()
		if err != nil {
			t.Fatalf("the open that was tried again: %v (code %v)", err, mq.CodeOf(err))
		}
		if n := d.seeks.Load(); n != 1 {
			t.Errorf("the subscription was sought %d times, want once", n)
		}
		d.expect(t, "the open that was tried again", src, orders)
	})
}

// TestAnOpenThatFailsBeforeItsSeekLeavesTooMuchToRead is an open that made the
// subscription and could not seek it, as one that crashed in between. The
// next open leaves the subscription where it is, so what is there to read
// starts at the beginning of the topic, and nothing since the start time is
// lost.
func TestAnOpenThatFailsBeforeItsSeekLeavesTooMuchToRead(t *testing.T) {
	t.Parallel()
	d := deploy(t, modelBroker(t), pd.SubscriptionShared, 0)
	orders := d.publish(t, "before")
	d.pass(startWindow)
	at := d.now()
	orders = append(orders, d.publish(t, "order-1")...)

	cl := d.client(t)
	broken := errors.New("connection closed")
	cl.seek = func() error { return broken }
	if _, err := d.open(t.Context(), d.replica(t, cl), mq.StartAt(at)); !errors.Is(err, broken) {
		t.Fatalf("an open whose seek failed = %v, want the seek's error", err)
	}
	src, _ := d.run(t, at)
	d.expect(t, "the next open", src, orders)
}

// TestAnOpenGivenUpOnceItsSubscriptionExistsStillSeeksIt is a caller whose
// deadline passes, or which shuts the service down, while the broker makes the
// subscription. No later open seeks a subscription that exists, so this one
// finishes the seek, and a close waits for it.
func TestAnOpenGivenUpOnceItsSubscriptionExistsStillSeeksIt(t *testing.T) {
	for _, admin := range []string{"no AdminURL", "AdminURL"} {
		for _, shutdown := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/shutdown=%v", admin, shutdown), func(t *testing.T) {
				t.Parallel()
				d := deploy(t, modelBroker(t), pd.SubscriptionShared, 0)
				if admin == "AdminURL" {
					d.cfg.AdminURL = d.admin
				}
				d.publish(t, "before")
				d.pass(startWindow)
				at := d.now()
				orders := d.publish(t, "order-1")

				ctx, giveUp := context.WithCancel(t.Context())
				defer giveUp()
				carryOn := make(chan struct{})
				cl := d.client(t)
				cl.subscribe = func(o pulsar.ConsumerOptions) (pulsar.Consumer, error) {
					if o.SubscriptionMode == pulsar.Durable {
						giveUp()
						<-carryOn
					}
					return cl.broker(o)
				}
				b := d.replica(t, cl)
				if _, err := d.open(ctx, b, mq.StartAt(at)); !errors.Is(err, context.Canceled) {
					t.Errorf("an open its caller gave up on = %v, want context.Canceled", err)
				}
				closed := make(chan error, 1)
				if shutdown {
					go func() { closed <- b.Close() }()
					waitFor(t, "the close to begin", b.Closed)
				}
				close(carryOn)
				if !shutdown {
					waitFor(t, "the seek", func() bool { return d.seeks.Load() > 0 })
					go func() { closed <- b.Close() }()
				}
				if err := <-closed; err != nil {
					t.Fatalf("Close: %v", err)
				}
				if n := d.seeks.Load(); n != 1 {
					t.Errorf("the open that made the subscription sought it %d times, want once", n)
				}
				src, _ := d.run(t, d.now())
				d.expect(t, "the next open", src, orders)
			})
		}
	}
}

// nonDurable turns the first durable subscribe under a name into a
// non-durable one, as Pulsar 4.2.4 now and then does to a subscribe that
// arrives while a non-durable subscription of that name is closing.
func nonDurable(cl *startClient) func(pulsar.ConsumerOptions) (pulsar.Consumer, error) {
	var hit atomic.Bool
	return func(o pulsar.ConsumerOptions) (pulsar.Consumer, error) {
		if o.SubscriptionMode == pulsar.Durable && hit.CompareAndSwap(false, true) {
			o.SubscriptionMode = pulsar.NonDurable
		}
		return cl.broker(o)
	}
}

// TestAnOpenIsNotLeftOnAQuestionsSubscription is a consumer that asked for a
// durable subscription and was given the non-durable one a question had left
// behind: what it had not acknowledged went away with it.
func TestAnOpenIsNotLeftOnAQuestionsSubscription(t *testing.T) {
	for _, kind := range pd.SubscriptionKinds() {
		t.Run(kind.String(), func(t *testing.T) {
			t.Parallel()
			d := deploy(t, modelBroker(t), kind, 0)
			cl := d.client(t)
			cl.subscribe = nonDurable(cl)
			b := d.replica(t, cl)
			if _, err := d.open(t.Context(), b, mq.StartAt(d.now())); err != nil {
				t.Fatalf("a consumer that starts at a time: %v", err)
			}
			orders := d.publish(t, "order-1")
			if err := b.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			d.pass(startWindow)
			src, _ := d.run(t, d.now())
			d.expect(t, "the next open", src, orders)
		})
	}
}

// TestAnOpenWaitsForAnotherOpensQuestion is a consumer that is opened while
// another replica asks the broker about the same subscription. The broker
// refuses it for as long as the question is open, which is milliseconds,
// whatever its own start, and may then hand it the question's subscription.
func TestAnOpenWaitsForAnotherOpensQuestion(t *testing.T) {
	for name, start := range map[string]mq.StartPosition{
		"StartLatest": mq.StartLatest(), "StartEarliest": mq.StartEarliest(), "StartAt": mq.StartAt(time.Unix(0, 0)),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			d := deploy(t, modelBroker(t), pd.SubscriptionShared, 0)
			topic := "persistent://public/default/" + d.topic
			question, err := d.client(t).Client.Subscribe(pulsar.ConsumerOptions{
				Topic: topic, SubscriptionName: startSub, Type: pulsar.Shared, SubscriptionMode: pulsar.NonDurable,
			})
			if err != nil {
				t.Fatalf("a question: %v", err)
			}
			cl := d.client(t)
			afterwards := nonDurable(cl)
			var refused atomic.Bool
			cl.subscribe = func(o pulsar.ConsumerOptions) (pulsar.Consumer, error) {
				if refused.Load() {
					return afterwards(o)
				}
				c, err := cl.broker(o)
				if err != nil && o.SubscriptionMode == pulsar.Durable {
					refused.Store(true)
					question.Close()
				}
				return c, err
			}
			b := d.replica(t, cl)
			if _, err := d.open(t.Context(), b, start); err != nil {
				t.Fatalf("a consumer opened beside another one's question: %v", err)
			}
			if !refused.Load() {
				t.Fatal("the question was not in the way")
			}
			orders := d.publish(t, "order-1")
			if err := b.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			d.pass(startWindow)
			src, _ := d.run(t, d.now())
			d.expect(t, "the next open", src, orders)
		})
	}
}

// TestAnOpenDoesNotTakeTheCursorItsQuestionDeletes is another client's first
// subscribe that arrives while an open asks the broker about the same
// subscription. The broker refuses it, keeps the cursor it has made, and
// deletes that a moment after the question has closed. Pulsar 4.2.4 put a
// consumer that came in between on the cursor it was deleting: the open's seek
// failed, and nobody on the subscription was given a message until the topic
// was unloaded.
func TestAnOpenDoesNotTakeTheCursorItsQuestionDeletes(t *testing.T) {
	t.Parallel()
	const deletion = 5 * time.Millisecond
	d := deploy(t, modelBroker(t), pd.SubscriptionShared, 0)
	d.publish(t, "before")
	d.pass(startWindow)
	at := d.now()
	orders := d.publish(t, "order-1")

	cl := d.client(t)
	var deleted time.Time
	cl.subscribe = func(o pulsar.ConsumerOptions) (pulsar.Consumer, error) {
		if o.SubscriptionMode == pulsar.Durable && time.Now().Before(deleted) {
			cl.seek = func() error {
				return errors.New("server error: UnknownError: Reset subscription to publish time error: unable to persist readPosition for cursor reset 7:0")
			}
		}
		cons, err := cl.broker(o)
		if err != nil || o.SubscriptionName != startSub || o.SubscriptionMode == pulsar.Durable {
			return cons, err
		}
		return &modelConsumer{Consumer: cons, left: func() { deleted = time.Now().Add(deletion) }}, nil
	}
	src, err := d.open(t.Context(), d.replica(t, cl), mq.StartAt(at))
	if err != nil {
		t.Fatalf("an open beside another client's first subscribe: %v", err)
	}
	d.expect(t, "the open", src, orders)
}

// TestAnOpenGivesUpOnANameHeldByANonDurableSubscription is a subscription name
// another client keeps in use. The wait for it ends at the open's deadline, or
// at Config.OperationTimeout when it has none.
func TestAnOpenGivesUpOnANameHeldByANonDurableSubscription(t *testing.T) {
	for name, start := range map[string]mq.StartPosition{
		"StartLatest": mq.StartLatest(), "StartAt": mq.StartAt(time.Unix(0, 0)),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			d := deploy(t, modelBroker(t), pd.SubscriptionExclusive, 0)
			d.cfg.OperationTimeout = 300 * time.Millisecond
			held, err := d.client(t).Client.Subscribe(pulsar.ConsumerOptions{
				Topic: "persistent://public/default/" + d.topic, SubscriptionName: startSub,
				Type: pulsar.Exclusive, SubscriptionMode: pulsar.NonDurable,
			})
			if err != nil {
				t.Fatalf("the other client: %v", err)
			}
			defer held.Close()
			b := d.replica(t, d.client(t))

			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Millisecond)
			defer cancel()
			if _, err := d.open(ctx, b, start); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("an open under a 60 ms deadline = %v, want its deadline", err)
			}
			began := time.Now()
			_, err = d.open(t.Context(), b, start)
			if took := time.Since(began); err == nil || took < d.cfg.OperationTimeout || took > 5*time.Second {
				t.Errorf("an open with no deadline = %v after %v, want the broker's refusal after about %v",
					err, took.Round(time.Millisecond), d.cfg.OperationTimeout)
			}
		})
	}
}

// TestAnOpenWhoseTurnDoesNotComeCanBeTriedAgain is a first open while another
// one holds the claim to the subscription for longer than
// Config.OperationTimeout. The broker's refusal of the claim says that an
// Exclusive consumer is connected, which on a subscription's own name means
// that it is in use, and which no retry cures.
func TestAnOpenWhoseTurnDoesNotComeCanBeTriedAgain(t *testing.T) {
	const claim = startSub + "-iqmq-start"
	for name, broker := range map[string]func(*testing.T) *startBroker{"model": modelBroker, "broker": liveBroker} {
		for _, admin := range []string{"no AdminURL", "AdminURL"} {
			t.Run(name+"/"+admin, func(t *testing.T) {
				t.Parallel()
				d := deploy(t, broker(t), pd.SubscriptionShared, 0)
				if admin == "AdminURL" {
					d.cfg.AdminURL = d.admin
				}
				d.cfg.OperationTimeout = 2 * time.Second
				other := d.client(t)
				defer other.Close()
				held, err := other.Client.Subscribe(pulsar.ConsumerOptions{
					Topic: "persistent://public/default/" + d.topic, SubscriptionName: claim,
					Type: pulsar.Exclusive, SubscriptionMode: pulsar.NonDurable,
				})
				if err != nil {
					t.Fatalf("the other open's claim: %v", err)
				}
				b := d.replica(t, d.client(t))
				_, err = d.open(t.Context(), b, mq.StartAt(d.now()))
				if mq.CodeOf(err) != mq.CodeUnavailable || !mq.IsRetryable(err) || !strings.Contains(err.Error(), claim) {
					t.Errorf("an open whose turn did not come = %v (code %v, retryable %v), want a retryable Unavailable that names %s",
						err, mq.CodeOf(err), mq.IsRetryable(err), claim)
				}
				held.Close()
				if _, err := d.open(t.Context(), b, mq.StartAt(d.now())); err != nil {
					t.Errorf("the next try: %v", err)
				}
			})
		}
	}
}

// TestStartAtIsRefusedWhenNobodyCanSayWhetherTheSubscriptionExists is a broker
// that lets a non-durable consumer into a durable subscription, so that its
// answer to the question is always the same, and an AdminURL that names
// another cluster's API, which has never heard of the topic. Neither may be
// taken for a no: the seek would discard the backlog of a subscription that
// is there.
func TestStartAtIsRefusedWhenNobodyCanSayWhetherTheSubscriptionExists(t *testing.T) {
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"reason":"Topic not found"}`, http.StatusNotFound)
	}))
	defer elsewhere.Close()
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"reason":"overloaded"}`, http.StatusServiceUnavailable)
	}))
	defer failing.Close()
	for _, tc := range []struct {
		name, admin string
		code        mq.ErrorCode
		names       string
	}{
		{"a broker that takes both", "", mq.CodeUnsupported, "AdminURL"},
		{"another cluster's AdminURL", elsewhere.URL, mq.CodeUnsupported, "AdminURL"},
		{"an administrative API that fails", failing.URL, mq.CodeUnavailable, "503"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := deploy(t, modelBroker(t), pd.SubscriptionShared, 0)
			_, stop := d.run(t, d.now())
			stop()
			backlog := d.publish(t, "order-1", "order-2")
			d.pass(startWindow)
			d.seeks.Store(0)

			d.cfg.AdminURL = tc.admin
			cl := d.client(t)
			cl.subscribe = func(o pulsar.ConsumerOptions) (pulsar.Consumer, error) {
				if o.SubscriptionMode == pulsar.NonDurable {
					o.SubscriptionName += "-let-in"
				}
				return cl.broker(o)
			}
			b := d.replica(t, cl)
			_, err := d.open(t.Context(), b, mq.StartAt(d.now()))
			if mq.CodeOf(err) != tc.code || !strings.Contains(err.Error(), tc.names) {
				t.Errorf("StartAt = %v (code %v), want %v and a text that names %s", err, mq.CodeOf(err), tc.code, tc.names)
			}
			if n := d.seeks.Load(); n != 0 {
				t.Errorf("the subscription was sought %d times without knowing whether it was new", n)
			}
			src, err := d.open(t.Context(), b, mq.StartLatest())
			if err != nil {
				t.Fatalf("a consumer that names no start time: %v", err)
			}
			d.expect(t, "a consumer that names no start time", src, backlog)
		})
	}
}

// TestANonPersistentTopicIsNotAsked is a start time on a topic that keeps
// nothing: there is no position to set, and nothing is asked about it.
func TestANonPersistentTopicIsNotAsked(t *testing.T) {
	t.Parallel()
	d := deploy(t, modelBroker(t), pd.SubscriptionShared, 0)
	d.cfg.Domain = pd.DomainNonPersistent
	cl := d.client(t)
	var modes []pulsar.SubscriptionMode
	cl.subscribe = func(o pulsar.ConsumerOptions) (pulsar.Consumer, error) {
		modes = append(modes, o.SubscriptionMode)
		return cl.broker(o)
	}
	if _, err := d.open(t.Context(), d.replica(t, cl), mq.StartAt(d.now())); err != nil {
		t.Fatalf("a consumer of a non-persistent topic that starts at a time: %v", err)
	}
	if n := d.seeks.Load(); n != 0 || !slices.Equal(modes, []pulsar.SubscriptionMode{pulsar.Durable}) {
		t.Errorf("the open made subscriptions %v and %d seeks, want one durable subscription and no seek", modes, n)
	}
}

// TestANameIsHeldByOneSortOfSubscription is what the driver reads the answer
// from, on the model and on the broker the model copies.
func TestANameIsHeldByOneSortOfSubscription(t *testing.T) {
	for name, broker := range map[string]func(*testing.T) *startBroker{"model": modelBroker, "broker": liveBroker} {
		t.Run(name, func(t *testing.T) {
			b := broker(t)
			cl, err := b.connect()
			if err != nil {
				t.Fatalf("connecting to the broker: %v", err)
			}
			defer cl.Close()
			for _, kind := range pd.SubscriptionKinds() {
				o := pulsar.ConsumerOptions{
					Topic: "persistent://public/default/" + uniqueName("sort"), SubscriptionName: startSub, Type: kind.Native(),
				}
				subscribe := func(mode pulsar.SubscriptionMode) (pulsar.Consumer, string) {
					o.SubscriptionMode = mode
					c, err := cl.Subscribe(o)
					if err != nil {
						return nil, err.Error()
					}
					return c, ""
				}
				first, refused := subscribe(pulsar.NonDurable)
				if refused != "" {
					t.Fatalf("%v: a non-durable subscription: %s", kind, refused)
				}
				if _, refused = subscribe(pulsar.Durable); refused != "server error: NotAllowedError: NonDurable subscription with the same name already exists." {
					t.Errorf("%v: a durable subscribe beside it was answered %q", kind, refused)
				}
				first.Close()
				var second pulsar.Consumer
				waitFor(t, "the non-durable subscription to go", func() bool {
					second, refused = subscribe(pulsar.Durable)
					return second != nil
				})
				for _, when := range []string{"with a consumer", "without one"} {
					if _, refused = subscribe(pulsar.NonDurable); refused != "server error: NotAllowedError: Durable subscription with the same name already exists." {
						t.Errorf("%v: a non-durable subscribe beside a durable subscription %s was answered %q", kind, when, refused)
					}
					second.Close()
				}
			}
		})
	}
}

package pulsar

import (
	"context"
	"encoding/json"
	"io"
	"iter"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/internal/errcode"
)

// The compile-time proof of what this administrative surface is.
var _ mq.Admin = (*admin)(nil)

// admin is Pulsar's HTTP administrative API behind Admin interface.
//
// It is HTTP and not the binary protocol because that is where Pulsar puts
// topology: pulsar-client-go's `pulsaradmin` package wraps the same endpoints,
// and this driver calls them directly rather than taking a second module for
// eight requests. Every call is idempotent where the specification says it must be — a 409
// from Pulsar means "it is already like that", which is success for an Ensure
// and nothing else.
type admin struct{ b *Backend }

// newAdminClient is the HTTP client the administrative surface talks through,
// over a transport this backend alone owns.
//
// A client with no Transport shares [http.DefaultTransport] with everything
// else in the process, and anything that calls CloseIdleConnections on that
// transport can fail a request of ours that is in flight: net/http puts a
// connection back in the idle pool BEFORE it hands the caller a response with
// no body -- every 204 the writing endpoints answer -- so a close landing in
// between closes a connection the caller is still waiting on, with
// "HTTP/1.x transport connection broken: http: CloseIdleConnections called".
// httptest.Server.Close makes that call, which is how drivers/nsq's identical
// client failed a GitHub run from a parallel test's cleanup; any library in an
// application that tidies the default pool can do the same.
//
// Owning the transport is also what lets [Backend.Close] -- and an Open that
// is refused after it has asked the broker for its facts -- release the
// connections it pooled. It starts as a CLONE of
// DefaultTransport, so what an application set there before Open still
// applies: until the admin surface carries Config.TLS,
// DefaultTransport's TLSClientConfig is the in-process way to trust a private
// CA on an https AdminURL, and a transport built from defaults would drop it.
func newAdminClient(timeout time.Duration) *http.Client {
	return &http.Client{Timeout: timeout, Transport: ownedTransport()}
}

// ownedTransport is a transport with a pool of its own, configured as
// http.DefaultTransport is: a clone of it when it is an *http.Transport, and
// its documented settings when an application has replaced it with some other
// RoundTripper, which cannot be cloned and whose pool would be shared again.
func ownedTransport() *http.Transport {
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		return dt.Clone()
	}
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
}

// EnsureTopic creates the topic if it does not exist. It is idempotent.
//
// Whether the topic is partitioned is [Config.Partitions]: zero creates a
// non-partitioned topic, which is the only kind on which pulsar-client-go
// honours a Seek, and a positive value creates a partitioned one. A topic that
// already exists is left as it is, partition count included: raising a
// partition count is a rehash of every key and the specification's "idempotent" does not
// stretch to it.
func (a *admin) EnsureTopic(ctx context.Context, spec mq.TopicSpec) error {
	topic, err := TopicOf(a.b.cfg, spec.Name)
	if err != nil {
		return err
	}
	if a.b.cfg.Partitions > 0 {
		return a.put(ctx, a.path(topic)+"/partitions", strconv.Itoa(a.b.cfg.Partitions), spec.Name)
	}
	return a.put(ctx, a.path(topic), "", spec.Name)
}

// DeleteTopic removes the topic and everything on it. It is destructive
// and explicit.
func (a *admin) DeleteTopic(ctx context.Context, topic string) error {
	t, err := TopicOf(a.b.cfg, topic)
	if err != nil {
		return err
	}
	// The partitioned form first, because deleting a partitioned topic
	// through the non-partitioned endpoint answers 409 and leaves the
	// partitions behind.
	//
	// A 404 or a 409 from THAT endpoint is not success and must not be
	// accepted here. Both mean the topic has no partitioned metadata: 4.2.4
	// answers 409 for an ordinary non-partitioned topic, the kind
	// Partitions=0 creates and the only kind pulsar-client-go honours a Seek
	// on, and 404 for a topic that does not exist. Accepting them returned
	// nil with the topic still on the broker, and made the fallback below
	// unreachable in exactly the case it was written for. Falling through
	// instead costs one extra request on a topic that was already gone, and
	// the fallback accepts a 404 of its own, so a delete of something that
	// does not exist is still success.
	//
	// Any other failure is the answer. It used to fall through too, and the
	// fallback answers a partitioned topic with 409, so a 503 the caller
	// could have retried came back as a Conflict no retry cures.
	err = a.do(ctx, http.MethodDelete, a.path(t)+"/partitions?force=true", "", topic)
	if !unpartitioned(err) {
		return err
	}
	return a.do(ctx, http.MethodDelete, a.path(t)+"?force=true", "", topic, http.StatusNotFound)
}

// unpartitioned reports whether the partitioned delete answered that the topic
// has no partitioned metadata: a 409 or a 404.
func unpartitioned(err error) bool {
	code := mq.CodeOf(err)
	return err != nil && (code == mq.CodeNotFound || code == mq.CodeConflict)
}

// ListTopics yields every topic in the configured namespace, a partitioned
// one once.
//
// Pulsar's plain listing holds each partition of a partitioned topic
// (`orders-partition-0`) and its /partitioned listing holds the topic, so the
// partitioned listing is read first and the plain one skips the partitions of
// the topics it names. They used to come back as well, as fully qualified
// names nothing here accepts.
//
// Under [Config.TopicPrefix] it yields this deployment's topics alone: a name
// whose last segment does not start with the prefix, or is the prefix itself,
// is another deployment's and is left out, as the Kafka drivers leave it out.
// Such a topic used to be yielded under its own name, which every other call
// of this client addresses as the prefix and the name, a different topic.
func (a *admin) ListTopics(ctx context.Context) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		base := "/admin/v2/" + a.domain() + "/" + a.namespace()
		var partitioned []string
		if err := a.get(ctx, base+"/partitioned", &partitioned, ""); err != nil {
			yield("", err)
			return
		}
		var plain []string
		if err := a.get(ctx, base, &plain, ""); err != nil {
			yield("", err)
			return
		}
		plain = slices.DeleteFunc(plain, func(n string) bool { return partitionOfAny(n, partitioned) })
		for _, names := range [...][]string{plain, partitioned} {
			for _, n := range names {
				if !a.ours(n) {
					continue
				}
				t, err := ParseTopic(n)
				if err != nil {
					// A topic the broker holds and this driver's
					// grammar refuses. It is reported rather
					// than hidden: a name nothing here can
					// address is worth knowing about.
					if !yield(n, nil) {
						return
					}
					continue
				}
				if !yield(a.strip(t.Local), nil) {
					return
				}
			}
		}
	}
}

// partitionOfAny reports whether name, as a listing gives it, is a partition
// (`<topic>-partition-<n>`) of one of the topics a partitioned listing named.
// A partition with no such topic over it is not one, and is listed.
func partitionOfAny(name string, topics []string) bool {
	i := strings.LastIndex(name, PartitionSuffix)
	if i < 0 {
		return false
	}
	n := name[i+len(PartitionSuffix):]
	if _, err := strconv.ParseUint(n, 10, 32); err != nil {
		return false
	}
	return slices.Contains(topics, name[:i])
}

// EnsureSubscription creates the subscription if it does not exist. It is
// idempotent.
//
// The position it is created at is the END of the topic, which is the default
// and the same answer [mq.StartPosition]'s zero value resolves to: a
// subscription created by provisioning must not replay a topic's history by
// omission. A consumer that wants the beginning opens with StartEarliest, which
// creates the subscription itself when this one did not.
//
// The cursors in the metadata store are asked for first, and only a partition
// that has none is sent a create request. A broker with
// lazyCursorRecovery=true does not know a subscription that nobody has asked
// for since it loaded the topic, and a create request moves the stored cursor
// there, past every unread message, and is answered with a success. So nothing
// is created either while that question has no answer.
func (a *admin) EnsureSubscription(ctx context.Context, spec mq.SubscriptionSpec) error {
	topic, err := TopicOf(a.b.cfg, spec.Topic)
	if err != nil {
		return err
	}
	sub, err := SubscriptionOf(spec.Name)
	if err != nil {
		return err
	}
	stored, err := a.storedCursors(ctx, topic, sub)
	if err != nil {
		return err
	}
	lacking := make([]string, 0, len(stored))
	for partition, found := range stored {
		if !found {
			lacking = append(lacking, partition)
		}
	}
	if len(lacking) == len(stored) {
		// The topic's own request makes it on every partition, and makes a
		// topic that is not there.
		lacking = []string{""}
	}
	return eachPartition(ctx, lacking, func(ctx context.Context, partition string) error {
		return a.put(ctx, a.path(topic)+partition+"/subscription/"+url.PathEscape(sub), latestPosition, spec.Topic)
	})
}

// latestPosition is the end of a topic as the administrative API takes a
// position (MessageId.latest). (-1, -1) is its beginning.
const latestPosition = `{"ledgerId":9223372036854775807,"entryId":9223372036854775807}`

// hasSubscription reports whether the topic, which is fully qualified, or any
// partition of it has the subscription, as far as the broker has loaded them.
// A topic the broker does not know has none. It is asked by an open, which has
// to be answered on a backend that has begun to close as well
// ([source.subscribeAt]).
func (a *admin) hasSubscription(ctx context.Context, topic, sub string) (bool, error) {
	t, err := ParseTopic(topic)
	if err != nil {
		return false, err
	}
	var names []string
	err = a.read(ctx, a.path(t)+"/subscriptions", &names, topic)
	if mq.CodeOf(err) == mq.CodeNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return slices.Contains(names, sub), nil
}

// findSubscription is hasSubscription for an open that acts on a no. A broker
// with lazyCursorRecovery=true loads a subscription's cursor when a consumer
// first asks for it, and leaves the subscription out of its list until then.
// So a name that is not in the list is looked for among the cursors that the
// metadata store has.
func (a *admin) findSubscription(ctx context.Context, topic, sub string) (bool, error) {
	found, err := a.hasSubscription(ctx, topic, sub)
	if found || err != nil {
		return found, err
	}
	t, err := ParseTopic(topic)
	if err != nil {
		return false, err
	}
	stored, err := a.storedCursors(ctx, t, sub)
	for _, found := range stored {
		if found {
			return true, nil
		}
	}
	return false, err
}

// storedCursors reports whether the metadata store has a cursor of the
// subscription for each partition of the topic, by the rest of the
// partition's name (`-partition-0`). A topic that has no partitions, or is not
// there, has one entry, under "".
//
// One request has the answer for every partition, which spares an open of a
// topic with many of them a round trip each. The broker fails it when one is
// not there, and it deletes a partition that nobody has used for a while, so
// each is then asked about by itself.
func (a *admin) storedCursors(ctx context.Context, t TopicName, sub string) (map[string]bool, error) {
	if t.Domain == DomainNonPersistent {
		// It has no cursors, and the broker fails the question.
		return map[string]bool{"": false}, nil
	}
	var info struct {
		cursorInfo
		Partitions map[string]cursorInfo `json:"partitions"`
	}
	err := a.get(ctx, a.path(t)+"/internal-info", &info, t.Local)
	switch code := mq.CodeOf(err); {
	case err == nil:
	case code == mq.CodeUnknown, code == mq.CodeNotFound:
		// Pulsar 4.2.4 answers 500.
		return a.cursorsOfEach(ctx, t, sub)
	default:
		return nil, err
	}
	if len(info.Partitions) == 0 {
		return map[string]bool{"": hasCursor(info.cursorInfo, sub)}, nil
	}
	stored := make(map[string]bool, len(info.Partitions))
	for name, partition := range info.Partitions {
		stored[strings.TrimPrefix(name, t.String())] = hasCursor(partition, sub)
	}
	return stored, nil
}

// cursorsOfEach is storedCursors with a request for each partition.
func (a *admin) cursorsOfEach(ctx context.Context, t TopicName, sub string) (map[string]bool, error) {
	var topic struct {
		Partitions int `json:"partitions"`
	}
	err := a.get(ctx, a.path(t)+"/partitions", &topic, t.Local)
	if mq.CodeOf(err) == mq.CodeNotFound {
		return map[string]bool{"": false}, nil
	}
	if err != nil {
		return nil, err
	}
	partitions := []string{""}
	if topic.Partitions > 0 {
		partitions = make([]string, topic.Partitions)
		for i := range partitions {
			partitions[i] = PartitionSuffix + strconv.Itoa(i)
		}
	}
	var mu sync.Mutex
	stored := make(map[string]bool, len(partitions))
	err = eachPartition(ctx, partitions, func(ctx context.Context, partition string) error {
		found, err := a.cursorOf(ctx, t, partition, sub)
		mu.Lock()
		defer mu.Unlock()
		stored[partition] = found
		return err
	})
	return stored, err
}

// cursorOf is storedCursors for one partition.
func (a *admin) cursorOf(ctx context.Context, t TopicName, partition, sub string) (bool, error) {
	path := a.path(t) + partition
	var info cursorInfo
	err := a.get(ctx, path+"/internal-info", &info, t.Local)
	if err == nil {
		return hasCursor(info, sub), nil
	}
	// A partition that is not there is an error 500 here and a 404 in the
	// list.
	var names []string
	if missing := a.get(ctx, path+"/subscriptions", &names, t.Local); mq.CodeOf(missing) == mq.CodeNotFound {
		return false, nil
	}
	return false, err
}

// partitionsAtOnce is how many partitions of a topic the administrative API is
// sent requests about side by side.
const partitionsAtOnce = 16

// eachPartition calls do for every one of the partitions, and returns the
// first error. It begins nothing more after one, and waits for what it has
// begun: the broker carries out a request it has received, also when the
// client hangs up.
func eachPartition(ctx context.Context, partitions []string, do func(ctx context.Context, partition string) error) error {
	g, failed := errgroup.WithContext(ctx)
	g.SetLimit(partitionsAtOnce)
	for _, partition := range partitions {
		g.Go(func() error {
			if failed.Err() != nil && ctx.Err() == nil {
				return nil // The group has the error.
			}
			return do(ctx, partition)
		})
	}
	return g.Wait()
}

// cursorInfo is what internal-info says of the cursors of a topic without
// partitions, or of one partition. Java's URLEncoder has written their names.
type cursorInfo struct {
	Cursors map[string]struct{} `json:"cursors"`
}

// hasCursor reports whether info has a cursor of the subscription.
func hasCursor(info cursorInfo, sub string) bool {
	for name := range info.Cursors {
		if name, err := url.QueryUnescape(name); err == nil && name == sub {
			return true
		}
	}
	return false
}

// DeleteSubscription removes the subscription.
func (a *admin) DeleteSubscription(ctx context.Context, topic, sub string) error {
	return a.onSubscription(ctx, topic, sub, http.MethodDelete, "?force=true")
}

// Purge discards the subscription's backlog.
func (a *admin) Purge(ctx context.Context, topic, sub string) error {
	return a.onSubscription(ctx, topic, sub, http.MethodPost, "/skip_all")
}

// onSubscription sends the broker a request about a subscription. Where there
// is none, there is nothing to do.
//
// A 404 does not say that there is none. A broker with lazyCursorRecovery=true
// answers it for a subscription that nobody has asked for since it loaded the
// topic, and a topic of several partitions answers it when one of them does. So
// the cursors in the metadata store are asked for then. Where there is one, a
// create request makes the broker load it, at the end of the topic, which is
// where a purge leaves it, and the request is sent again.
//
// The create request is refused where a consumer has loaded the subscription
// meanwhile, and one that comes later finds it at the end. Between the question
// and the create request the subscription can also be deleted by somebody else.
// A purge then makes a new one, which is empty. Where the broker creates topics
// automatically, the request brings back a topic that was deleted too.
func (a *admin) onSubscription(ctx context.Context, topic, sub, method, request string) error {
	t, err := TopicOf(a.b.cfg, topic)
	if err != nil {
		return err
	}
	name, err := SubscriptionOf(sub)
	if err != nil {
		return err
	}
	path := func(partition string) string {
		return a.path(t) + partition + "/subscription/" + url.PathEscape(name)
	}
	err = a.do(ctx, method, path("")+request, "", topic)
	if mq.CodeOf(err) != mq.CodeNotFound {
		return err
	}
	stored, err := a.storedCursors(ctx, t, name)
	if err != nil {
		return err
	}
	maps.DeleteFunc(stored, func(_ string, found bool) bool { return !found })
	return eachPartition(ctx, slices.Collect(maps.Keys(stored)), func(ctx context.Context, partition string) error {
		err := a.put(ctx, path(partition), latestPosition, topic)
		if err == nil {
			err = a.do(ctx, method, path(partition)+request, "", topic)
		}
		// The broker has unloaded the topic again (404), is unloading it, or
		// lets another client's request move the cursor just now (412).
		if code := mq.CodeOf(err); code == mq.CodeNotFound || code == mq.CodeInvalidArgument {
			return &mq.OpError{
				Driver: DriverName, Operation: mq.OpAdmin, Topic: topic, Subscription: sub,
				Code: mq.CodeUnavailable, Retryable: true, Err: errNotLoaded,
			}
		}
		return err
	})
}

// Stats reports the subscription's depth and in-flight count.
//
// Every figure is an mq.Limit, so "Pulsar did not report this" is a different
// answer from "it is zero" — which matters here, because a topic with no
// subscription of that name reports nothing at all rather than an empty one.
// A partitioned topic's figures are its subscription's summed over the
// partitions.
func (a *admin) Stats(ctx context.Context, topic, sub string) (mq.QueueStats, error) {
	t, err := TopicOf(a.b.cfg, topic)
	if err != nil {
		return mq.QueueStats{}, err
	}
	name, err := SubscriptionOf(sub)
	if err != nil {
		return mq.QueueStats{}, err
	}
	var body struct {
		Subscriptions map[string]struct {
			MsgBacklog       int64 `json:"msgBacklog"`
			UnackedMessages  int64 `json:"unackedMessages"`
			MsgDelayed       int64 `json:"msgDelayed"`
			BacklogSizeBytes int64 `json:"backlogSize"`
		} `json:"subscriptions"`
	}
	// Pulsar answers 404 for the statistics of a partitioned topic at
	// /stats, and keeps them, summed over the partitions, at
	// /partitioned-stats, where a non-partitioned topic answers 404 in turn.
	// The form Config.Partitions creates is asked first and the other one
	// after a 404, because a topic something else created may be either.
	first, second := "/stats", "/partitioned-stats?perPartition=false"
	if a.b.cfg.Partitions > 0 {
		first, second = second, first
	}
	err = a.get(ctx, a.path(t)+first, &body, topic)
	if mq.CodeOf(err) == mq.CodeNotFound {
		err = a.get(ctx, a.path(t)+second, &body, topic)
	}
	if err != nil {
		return mq.QueueStats{}, err
	}
	s, ok := body.Subscriptions[name]
	if !ok {
		return mq.QueueStats{}, nil
	}
	return mq.QueueStats{
		Depth:    mq.Limit[int64]{Value: s.MsgBacklog, Known: true},
		InFlight: mq.Limit[int64]{Value: s.UnackedMessages, Known: true},
		Lag:      mq.Limit[int64]{Value: s.MsgBacklog, Known: true},
	}, nil
}

// SetNamespaceRetention sets the configured namespace's retention policy.
//
// It is a TYPED administrative extension rather than part of the portable
// Admin, for the reason drivers/sqs's redrive configuration is one: retention
// is what decides whether this driver's FeatureReplay claim holds, and the
// portable interface has no word for it. Pulsar's default retention is zero,
// under which an entry every subscription has acknowledged may be deleted at
// once — so a deployment that wants to replay a topic sets a policy, and a
// conformance run that means to VERIFY the replay claim has to set one too.
//
// Minutes or megabytes of -1 mean "unbounded" in Pulsar's own vocabulary.
func (a *admin) SetNamespaceRetention(ctx context.Context, minutes, megabytes int) error {
	body := `{"retentionTimeInMinutes":` + strconv.Itoa(minutes) +
		`,"retentionSizeInMB":` + strconv.Itoa(megabytes) + `}`
	return a.do(ctx, http.MethodPost, "/admin/v2/namespaces/"+a.namespace()+"/retention", body, "")
}

// SetNamespaceRetention is [admin.SetNamespaceRetention] reached from the
// backend, for a caller that has the backend rather than the mq.Admin.
func (b *Backend) SetNamespaceRetention(ctx context.Context, minutes, megabytes int) error {
	if b.cfg.AdminURL == "" {
		return errNoAdminURL
	}
	return (&admin{b: b}).SetNamespaceRetention(ctx, minutes, megabytes)
}

// domain is the administrative path segment for the configured topic domain.
func (a *admin) domain() string {
	if a.b.cfg.Domain == DomainNonPersistent {
		return DomainNonPersistent
	}
	return DomainPersistent
}

// namespace is `<tenant>/<namespace>`.
func (a *admin) namespace() string { return a.b.cfg.Tenant + "/" + a.b.cfg.Namespace }

// path is the administrative path of one topic.
func (a *admin) path(t TopicName) string {
	return "/admin/v2/" + t.Domain + "/" + t.Tenant + "/" + t.Namespace + "/" + url.PathEscape(t.Local)
}

// ours reports whether a name a listing gave is this deployment's: with no
// [Config.TopicPrefix] every name is, and with one a name whose last segment
// starts with the prefix and is longer than it.
func (a *admin) ours(name string) bool {
	prefix := a.b.cfg.TopicPrefix
	local := name[strings.LastIndex(name, "/")+1:]
	return prefix == "" || len(local) > len(prefix) && strings.HasPrefix(local, prefix)
}

// strip removes the configured prefix from a topic's local name, which is the
// portable topic a caller named.
func (a *admin) strip(local string) string {
	if a.b.cfg.TopicPrefix == "" {
		return local
	}
	return strings.TrimPrefix(local, a.b.cfg.TopicPrefix)
}

// put is an idempotent creation: a 409 means it already exists, which is
// success.
func (a *admin) put(ctx context.Context, path, body, topic string) error {
	return a.do(ctx, http.MethodPut, path, body, topic, http.StatusConflict)
}

// get performs a GET and decodes the JSON body into dst.
func (a *admin) get(ctx context.Context, path string, dst any, topic string) error {
	if a.b.isClosed() {
		return mq.ErrClosed
	}
	return a.read(ctx, path, dst, topic)
}

// read is get for a caller the backend's close waits for, which it answers
// after the close has begun too.
func (a *admin) read(ctx context.Context, path string, dst any, topic string) error {
	// Deferred first, so it runs after the body is closed and the
	// connection is back in the pool (see do).
	defer a.b.releaseIfClosed()
	resp, err := a.request(ctx, http.MethodGet, path, "")
	if err != nil {
		return a.b.errs.Map(mq.OpAdmin, topic, "", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return errcode.New(errcode.NotFound, "iqmq/pulsar: the broker has no such topic or namespace")
	}
	if resp.StatusCode >= 300 {
		return a.status(resp, topic)
	}
	if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
		return a.b.errs.Map(mq.OpAdmin, topic, "", err)
	}
	return nil
}

// getText performs a GET whose answer is a short line of text rather than a
// JSON document.
//
// Pulsar 4.2.4 answers /brokers/version with the bare version under a JSON
// content type, which is not a JSON value, so it is read as text. Quotes
// around it are dropped too, for a broker that answers a JSON string.
func (a *admin) getText(ctx context.Context, path string) (string, error) {
	if a.b.isClosed() {
		return "", mq.ErrClosed
	}
	defer a.b.releaseIfClosed()
	resp, err := a.request(ctx, http.MethodGet, path, "")
	if err != nil {
		return "", a.b.errs.Map(mq.OpAdmin, "", "", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return "", a.status(resp, "")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxTextAnswer))
	if err != nil {
		return "", a.b.errs.Map(mq.OpAdmin, "", "", err)
	}
	return strings.Trim(strings.TrimSpace(string(body)), `"`), nil
}

// maxTextAnswer bounds what getText reads: a version is a few bytes, and an
// answer that is not one should not be read whole.
const maxTextAnswer = 256

// do performs a request and accepts the given extra status codes beside the
// 2xx range.
//
// It refuses once the backend is closed, and a request that was IN FLIGHT when
// Close ran -- past the check, but asking the transport for a connection only
// after teardown emptied the pool -- puts that connection back when it
// finishes, so such a request empties the pool again on its way out. Without
// both, an admin surface held past Close repopulates a pool nothing will ever
// release.
func (a *admin) do(ctx context.Context, method, path, body, topic string, accept ...int) error {
	if a.b.isClosed() {
		return mq.ErrClosed
	}
	// Deferred first, so it runs after the body is closed and the
	// connection is back in the pool.
	defer a.b.releaseIfClosed()
	resp, err := a.request(ctx, method, path, body)
	if err != nil {
		return a.b.errs.Map(mq.OpAdmin, topic, "", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 300 {
		return nil
	}
	for _, code := range accept {
		if resp.StatusCode == code {
			return nil
		}
	}
	return a.status(resp, topic)
}

// request performs one administrative request.
func (a *admin) request(ctx context.Context, method, path, body string) (*http.Response, error) {
	var rdr *strings.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	var req *http.Request
	var err error
	if rdr != nil {
		req, err = http.NewRequestWithContext(ctx, method, strings.TrimSuffix(a.b.cfg.AdminURL, "/")+path, rdr)
	} else {
		req, err = http.NewRequestWithContext(ctx, method, strings.TrimSuffix(a.b.cfg.AdminURL, "/")+path, nil)
	}
	if err != nil {
		return nil, err
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if tok := a.b.cfg.Token.Reveal(); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	return a.b.http.Do(req)
}

// isClosed reports whether the backend has closed. The broker-facts lookup
// runs inside newBackend, before there is a base to ask, and a backend that
// does not exist yet has not closed.
func (b *Backend) isClosed() bool { return b.BaseBackend != nil && b.Closed() }

// releaseIfClosed empties the admin pool when the backend has closed.
//
// Close sets the closed flag before teardown empties the pool, so a request
// that checks the flag after putting its connection back either sees it set,
// and empties the pool itself, or ran before teardown, which empties it.
func (b *Backend) releaseIfClosed() {
	if b.isClosed() {
		b.http.CloseIdleConnections()
	}
}

// status turns an administrative HTTP status into the model.
//
// The response BODY is deliberately not read into the error. Pulsar echoes the
// request in some failures, and a request this driver made carries an
// Authorization header's topic and namespace but could in principle carry
// more; forbid a credential or an address in an error string, and
// the status code is what a caller acts on.
func (a *admin) status(resp *http.Response, topic string) error {
	code := errcode.Unknown
	switch resp.StatusCode {
	case http.StatusUnauthorized:
		code = errcode.Unauthorized
	case http.StatusForbidden:
		code = errcode.Forbidden
	case http.StatusNotFound:
		code = errcode.NotFound
	case http.StatusConflict:
		code = errcode.Conflict
	case http.StatusPreconditionFailed, http.StatusBadRequest:
		code = errcode.InvalidArgument
	case http.StatusTooManyRequests:
		code = errcode.Throttled
	case http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusGatewayTimeout:
		code = errcode.Unavailable
	case http.StatusNotImplemented:
		code = errcode.Unsupported
	}
	return &mq.OpError{
		Driver: DriverName, Operation: mq.OpAdmin, Topic: topic,
		Code:      mq.ErrorCode(code),
		Retryable: code == errcode.Unavailable || code == errcode.Throttled,
		Err:       errcode.New(code, "iqmq/pulsar: the administrative API answered HTTP "+strconv.Itoa(resp.StatusCode)),
	}
}

// ensureTopic creates a topic before a handle is opened, for
// [Config.EnsureTopology].
func (b *Backend) ensureTopic(ctx context.Context, t TopicName) error {
	if b.cfg.AdminURL == "" {
		return errNoAdminURL
	}
	a := &admin{b: b}
	if b.cfg.Partitions > 0 {
		return a.put(ctx, a.path(t)+"/partitions", strconv.Itoa(b.cfg.Partitions), t.Local)
	}
	return a.put(ctx, a.path(t), "", t.Local)
}

// brokerHealth is Ping's probe when there is an administrative endpoint: the
// broker's own health check, which touches no topic.
func (b *Backend) brokerHealth(ctx context.Context) error {
	a := &admin{b: b}
	return a.do(ctx, http.MethodGet, "/admin/v2/brokers/health", "", "")
}

// brokerFacts is what the broker's own runtime configuration says, read once at
// open.
type brokerFacts struct {
	// version is the broker's version, for DriverInfo. An empty
	// string is "the driver did not say", which is the truth when there is
	// no administrative endpoint.
	version string
	// maxMessageSize is the broker's own maxMessageSize. It is the one
	// limit this driver can LEARN rather than assume: the figure is
	// negotiated per connection in Pulsar's binary protocol and
	// pulsar-client-go surfaces the negotiated value nowhere, so the
	// administrative API is the only route.
	maxMessageSize int64
	// batchIndexAck is the broker's acknowledgmentAtBatchIndexLevelEnabled,
	// which decides whether an acknowledgement set is honoured or ignored —
	// and a broker that ignores one settles the whole batched entry. It is
	// FALSE by default in Apache Pulsar, and false here when nothing asked.
	batchIndexAck bool
}

// brokerVersion is the broker's version, for DriverInfo, or an empty
// string when nothing asked.
func (b *Backend) brokerVersion() string { return b.broker.version }

// lookupBrokerFacts reads the broker's runtime configuration, and its version
// from /admin/v2/brokers/version.
//
// It is best effort for the limit and load-bearing for the batch-index flag: a
// broker that does not answer leaves the documented default message size in
// place, and leaves batchIndexAck false — which makes Open refuse
// Config.EnableBatchIndexAck rather than risk the sibling settlement.
func (b *Backend) lookupBrokerFacts(ctx context.Context) (brokerFacts, bool) {
	if b.cfg.AdminURL == "" {
		return brokerFacts{}, false
	}
	ctx, cancel := context.WithTimeout(ctx, b.cfg.OperationTimeout)
	defer cancel()
	a := &admin{b: b}
	var runtime map[string]string
	if err := a.get(ctx, "/admin/v2/brokers/configuration/runtime", &runtime, ""); err != nil {
		return brokerFacts{}, false
	}
	facts := brokerFacts{
		batchIndexAck: runtime["acknowledgmentAtBatchIndexLevelEnabled"] == "true",
	}
	// The runtime configuration does not carry the version: Pulsar answers
	// it on an endpoint of its own. It is a fact for DriverInfo alone, so a
	// broker that does not answer it leaves it empty and nothing else.
	if v, err := a.getText(ctx, "/admin/v2/brokers/version"); err == nil {
		facts.version = v
	}
	if v, ok := runtime["maxMessageSize"]; ok {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			facts.maxMessageSize = n
		}
	}
	return facts, true
}

// The administrative refusals.
var (
	errNotLoaded    = errcode.New(errcode.Unavailable, "iqmq/pulsar: the metadata store has the subscription, but the broker has not loaded it; try again")
	errNoAdminURL   = errcode.New(errcode.Unsupported, "iqmq/pulsar: Config.AdminURL is not set, so this client has no administrative surface; Pulsar's topology API is HTTP on a different port from the binary protocol and this driver does not guess it")
	errNoPingTarget = errcode.New(errcode.Unsupported, "iqmq/pulsar: Ping has nothing to probe: there is no Config.AdminURL and this backend has opened no handle, and a metadata lookup for a topic nobody created would be the hidden topology creation the specification forbids. Set Config.AdminURL or Config.PingTopic")
)

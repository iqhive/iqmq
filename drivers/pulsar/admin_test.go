package pulsar_test

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	pd "github.com/iqhive/iqmq/drivers/pulsar"
	"github.com/iqhive/iqmq/drivers/pulsar/pulsarfake"
)

// The Admin surface, driven against a fake Pulsar administrative endpoint.
//
// Pulsar's topology API is REST over the web service port, so all of it is
// reachable from `httptest` and only the binary protocol is not. It was 21.9 %
// covered before these, and the first thing a test of it found was a
// DeleteTopic that deleted nothing -- see
// TestDeleteTopicRemovesANonPartitionedTopic.

// pulsarAdmin is a fake Pulsar web service. It records every request and
// answers each path from a table the test fills in.
type pulsarAdmin struct {
	srv *httptest.Server

	mu       sync.Mutex
	requests []string
	bodies   []string
	headers  []http.Header
	// answer maps a path SUFFIX to the status and body to answer with. The
	// first matching suffix wins, so a test can override one endpoint and
	// leave the rest at the default.
	answer []rule
}

type rule struct {
	suffix string
	method string // empty matches any
	status int
	body   string
	// once is a rule for one request alone.
	once bool
}

func newPulsarAdmin(t *testing.T) *pulsarAdmin {
	t.Helper()
	p := &pulsarAdmin{}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body []byte
		if r.Body != nil {
			body, _ = io.ReadAll(r.Body)
		}
		p.mu.Lock()
		p.requests = append(p.requests, r.Method+" "+r.URL.RequestURI())
		p.bodies = append(p.bodies, string(body))
		p.headers = append(p.headers, r.Header.Clone())
		status, out := http.StatusNoContent, ""
		for i, rl := range p.answer {
			if rl.method != "" && rl.method != r.Method {
				continue
			}
			if strings.Contains(r.URL.Path, rl.suffix) {
				status, out = rl.status, rl.body
				if rl.once {
					p.answer = slices.Delete(p.answer, i, i+1)
				}
				break
			}
		}
		p.mu.Unlock()
		if out != "" {
			w.Header().Set("Content-Type", "application/json")
		}
		w.WriteHeader(status)
		if out != "" {
			_, _ = w.Write([]byte(out))
		}
	}))
	t.Cleanup(p.srv.Close)
	return p
}

// on makes a path suffix answer a status and body.
func (p *pulsarAdmin) on(method, suffix string, status int, body string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.answer = append(p.answer, rule{suffix: suffix, method: method, status: status, body: body})
}

// seen is every request, as "METHOD path?query".
func (p *pulsarAdmin) seen() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.requests...)
}

// adminSeen is `seen` without the broker's own runtime-configuration and
// version probes, which every backend makes at open time and no test here is
// about.
func (p *pulsarAdmin) adminSeen() []string {
	out := make([]string, 0, len(p.seen()))
	for _, r := range p.seen() {
		if strings.Contains(r, "/brokers/configuration") || strings.Contains(r, "/brokers/version") {
			continue
		}
		out = append(out, r)
	}
	return out
}

// newAdmin opens an admin surface against the fake web service.
func newAdmin(t *testing.T, mutate func(*pd.Config)) (*pulsarAdmin, mq.Admin) {
	t.Helper()
	p := newPulsarAdmin(t)
	b, _ := newRig(t, func(c *pd.Config) {
		c.AdminURL = p.srv.URL
		if mutate != nil {
			mutate(c)
		}
	})
	admin, err := b.Admin()
	if err != nil {
		t.Fatalf("Admin(): %v", err)
	}
	return p, admin
}

// TestDeleteTopicRemovesANonPartitionedTopic is the regression for a
// DeleteTopic that reported success and deleted nothing.
//
// The delete goes to the partitioned endpoint first, because deleting a
// partitioned topic through the other one answers 409 and leaves the
// partitions behind. That call used to ACCEPT a 404 and a 409 -- and a 404 is
// exactly what Pulsar answers for an ordinary non-partitioned topic, the kind
// Partitions=0 creates and the only kind pulsar-client-go honours a Seek on.
// So the common case took the accept, returned nil, and never issued the
// delete that would have removed anything; the fallback below it was
// unreachable in precisely the case it was written for.
//
// `make integration` did not catch it because a DeleteTopic followed by an
// idempotent EnsureTopic leaves no trace of having done nothing.
func TestDeleteTopicRemovesANonPartitionedTopic(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, nil)
	// Pulsar's answer for a topic that has no partitioned metadata.
	p.on(http.MethodDelete, "/partitions", http.StatusNotFound, "")

	if err := admin.DeleteTopic(t.Context(), "orders"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}

	seen := p.adminSeen()
	var deletedTheTopic bool
	for _, r := range seen {
		if strings.HasPrefix(r, "DELETE ") && !strings.Contains(r, "/partitions") {
			deletedTheTopic = true
		}
	}
	if !deletedTheTopic {
		t.Errorf("DeleteTopic returned nil having sent only %v; a 404 from the partitioned endpoint means the "+
			"topic has no partitioned metadata, not that it is gone, so the non-partitioned delete still has "+
			"to be issued or the topic stays on the broker", seen)
	}
}

// TestDeleteTopicOnAPartitionedTopicStopsAtTheFirstCall is the other side of
// the same decision: when the partitioned delete SUCCEEDS there is nothing
// left to delete, and issuing the second call would answer 404 on a topic
// this driver just removed.
func TestDeleteTopicOnAPartitionedTopicStopsAtTheFirstCall(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, nil) // every path answers 204.

	if err := admin.DeleteTopic(t.Context(), "orders"); err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}
	if got := p.adminSeen(); len(got) != 1 || !strings.Contains(got[0], "/partitions") {
		t.Errorf("DeleteTopic on a partitioned topic sent %v, want the partitioned delete alone", got)
	}
}

// TestDeleteTopicIsStillIdempotent: a topic that is not there at all answers
// 404 from both endpoints, and a delete of something already gone is success.
func TestDeleteTopicIsStillIdempotent(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, nil)
	p.on(http.MethodDelete, "/admin/v2/", http.StatusNotFound, "")

	if err := admin.DeleteTopic(t.Context(), "orders"); err != nil {
		t.Errorf("DeleteTopic for a topic the broker does not have is %v, want nil: the specification makes a delete "+
			"idempotent and the topic is, either way, gone", err)
	}
}

// TestDeleteTopicKeepsAFailureOfThePartitionedDelete: DeleteTopic falls
// through to the non-partitioned delete when the partitioned one answers that
// the topic has no partitioned metadata, a 409 for a non-partitioned topic
// and a 404 for one that does not exist (Pulsar 4.2.4's answers). It fell
// through on any failure, and on a partitioned topic the non-partitioned
// delete answers 409, so a 503 the caller could have retried was reported as
// that 409, a Conflict no retry cures, and the topic stayed.
func TestDeleteTopicKeepsAFailureOfThePartitionedDelete(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status    int
		want      mq.ErrorCode
		retryable bool
	}{
		{http.StatusServiceUnavailable, mq.CodeUnavailable, true},
		{http.StatusBadGateway, mq.CodeUnavailable, true},
		{http.StatusGatewayTimeout, mq.CodeUnavailable, true},
		{http.StatusTooManyRequests, mq.CodeThrottled, true},
		{http.StatusInternalServerError, mq.CodeUnknown, false},
		{http.StatusUnauthorized, mq.CodeUnauthorized, false},
		{http.StatusForbidden, mq.CodeForbidden, false},
	} {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			t.Parallel()
			p, admin := newAdmin(t, nil)
			p.on(http.MethodDelete, "/partitions", tc.status, "")
			p.on(http.MethodDelete, "/admin/v2/", http.StatusConflict, "")

			err := admin.DeleteTopic(t.Context(), "orders")
			if mq.CodeOf(err) != tc.want || mq.IsRetryable(err) != tc.retryable {
				t.Errorf("DeleteTopic whose partitioned delete answered %d = %v (code %v, retryable %t), want code %v, "+
					"retryable %t: the partitioned delete's own answer", tc.status, err, mq.CodeOf(err), mq.IsRetryable(err),
					tc.want, tc.retryable)
			}
			if got := p.adminSeen(); len(got) != 1 {
				t.Errorf("DeleteTopic sent %v, want the partitioned delete alone: only a 404 or a 409 says the topic "+
					"has no partitioned metadata", got)
			}
		})
	}
	t.Run("409 falls through", func(t *testing.T) {
		t.Parallel()
		p, admin := newAdmin(t, nil)
		// Pulsar's answer to a partitioned delete of a non-partitioned topic.
		p.on(http.MethodDelete, "/partitions", http.StatusConflict,
			`{"reason":"persistent://public/default/orders is a non-partitioned topic. Instead of calling delete-partitioned-topic please call delete."}`)
		if err := admin.DeleteTopic(t.Context(), "orders"); err != nil {
			t.Fatalf("DeleteTopic of a non-partitioned topic: %v", err)
		}
		if got := p.adminSeen(); len(got) != 2 || strings.Contains(got[1], "/partitions") {
			t.Errorf("DeleteTopic sent %v, want the partitioned delete and then the non-partitioned one", got)
		}
	})
}

// TestEnsureTopicCreatesThePartitionedFormOnlyWhenAskedTo.
//
// Partitions=0 creates a non-partitioned topic, and it is the default because
// it is the only kind pulsar-client-go honours a Seek on. A positive count
// creates the partitioned form, and the COUNT is the request's body.
func TestEnsureTopicCreatesThePartitionedFormOnlyWhenAskedTo(t *testing.T) {
	t.Parallel()

	plain, admin := newAdmin(t, nil)
	if err := admin.EnsureTopic(t.Context(), mq.TopicSpec{Name: "orders"}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	for _, r := range plain.adminSeen() {
		if strings.Contains(r, "/partitions") {
			t.Errorf("EnsureTopic with Partitions=0 sent %q; the non-partitioned form is the default and the "+
				"only one a Seek works on", r)
		}
	}

	part, partAdmin := newAdmin(t, func(c *pd.Config) { c.Partitions = 4 })
	if err := partAdmin.EnsureTopic(t.Context(), mq.TopicSpec{Name: "orders"}); err != nil {
		t.Fatalf("EnsureTopic with partitions: %v", err)
	}
	seen := part.adminSeen()
	if len(seen) == 0 || !strings.Contains(seen[0], "/partitions") {
		t.Fatalf("EnsureTopic with Partitions=4 sent %v, want the partitioned endpoint", seen)
	}
	part.mu.Lock()
	defer part.mu.Unlock()
	var body string
	for i, r := range part.requests {
		if strings.Contains(r, "/partitions") {
			body = part.bodies[i]
			break
		}
	}
	if body != "4" {
		t.Errorf("EnsureTopic with Partitions=4 sent the body %q, want \"4\"", body)
	}
}

// TestEnsureTopicTreatsAConflictAsSuccess is the idempotence: a 409 means
// the topic is already there, which is what the caller asked for.
//
// A topic that exists is left ALONE, partition count included: raising a
// partition count rehashes every key and "idempotent" does not stretch to
// that.
func TestEnsureTopicTreatsAConflictAsSuccess(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, nil)
	// The cursors the topic has say nothing yet of one that another client
	// makes at the same time.
	p.on(http.MethodGet, "/orders/internal-info", http.StatusOK, `{"cursors":{}}`)
	p.on("", "/admin/v2/", http.StatusConflict, "")

	if err := admin.EnsureTopic(t.Context(), mq.TopicSpec{Name: "orders"}); err != nil {
		t.Errorf("EnsureTopic for a topic that already exists is %v, want nil", err)
	}
	if err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: "orders", Name: "workers"}); err != nil {
		t.Errorf("EnsureSubscription for a subscription that already exists is %v, want nil", err)
	}
}

// TestEnsureSubscriptionStartsAtTheEndOfTheTopic is the default, and the same
// answer mq.StartPosition's zero value resolves to.
//
// Pulsar takes a message identifier as the cursor's starting position, and
// both halves of the latest one are the largest int64 there is. (-1, -1) is
// the EARLIEST. This test used to ask for it, so a subscription created by
// provisioning replayed everything the topic still held to whoever opened it
// next. [TestBrokerEnsureSubscriptionStartsAtTheEndOfTheTopic] is the broker's
// own answer.
func TestEnsureSubscriptionStartsAtTheEndOfTheTopic(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, nil)
	p.on(http.MethodGet, "/orders/internal-info", http.StatusOK, `{"cursors":{}}`)
	if err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: "orders", Name: "workers"}); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	var body, path string
	for i, r := range p.requests {
		if strings.Contains(r, "/subscription/") {
			body, path = p.bodies[i], r
			break
		}
	}
	if path == "" {
		t.Fatalf("EnsureSubscription sent %v, want a request to the subscription endpoint", p.requests)
	}
	if want := `{"ledgerId":9223372036854775807,"entryId":9223372036854775807}`; body != want {
		t.Errorf("EnsureSubscription created the cursor at %s, want the latest position, %s: a "+
			"subscription created by provisioning must not replay a topic's history by omission", body, want)
	}
}

// TestEnsureSubscriptionLeavesAStoredCursorAlone is a create request for each
// partition that has no cursor of the subscription, and for no other.
//
// A broker with lazyCursorRecovery=true does not know a subscription that
// nobody has asked for since it loaded the topic. A create request makes it
// open the stored cursor and move it to the position in the request, the end
// of the topic, so the messages that were unread are lost and the answer is a
// success. [TestBrokerEnsureSubscriptionLeavesUnreadMessages] is the broker's
// own answer.
func TestEnsureSubscriptionLeavesAStoredCursorAlone(t *testing.T) {
	t.Parallel()
	const (
		topic = "/admin/v2/persistent/public/default/orders"
		has   = `{"cursors":{"audit":{},"billing%3Anz":{}}}`
		lacks = `{"cursors":{"audit":{}}}`
	)
	type answer struct {
		path   string
		status int
		body   string
	}
	// asked is what the broker answers about the topic itself.
	asked := func(status int, body string) []answer {
		return []answer{{"/orders/internal-info", status, body}}
	}
	partitions := func(cursors ...string) string {
		for i, c := range cursors {
			cursors[i] = `"persistent://public/default/orders-partition-` + strconv.Itoa(i) + `":` + c
		}
		return `{"version":0,"partitions":{` + strings.Join(cursors, ",") + `}}`
	}
	// threeWithoutOne is a topic of three partitions: the first has the
	// subscription, the second does not, and the third is not there. One
	// of rest takes the place of an answer.
	threeWithoutOne := func(rest ...answer) []answer {
		return append(rest,
			answer{"/orders/internal-info", http.StatusInternalServerError, "<html>"},
			answer{"/orders/partitions", http.StatusOK, `{"partitions":3,"deleted":false}`},
			answer{"/orders-partition-0/internal-info", http.StatusOK, has},
			answer{"/orders-partition-1/internal-info", http.StatusOK, lacks},
			answer{"/orders-partition-2/internal-info", http.StatusInternalServerError, "<html>"},
			answer{"/orders-partition-2/subscriptions", http.StatusNotFound, "{}"},
		)
	}
	for _, tc := range []struct {
		name    string
		answers []answer
		// creates is where a create request goes.
		creates []string
		// fails is the status that the error has to name, or 0.
		fails int
	}{
		{name: "the topic has it", answers: asked(http.StatusOK, has)},
		{name: "the topic lacks it", answers: asked(http.StatusOK, lacks), creates: []string{topic}},
		{name: "every partition has it", answers: asked(http.StatusOK, partitions(has, has, has))},
		{
			name:    "every partition lacks it",
			answers: asked(http.StatusOK, partitions(lacks, lacks, lacks)),
			creates: []string{topic},
		},
		{
			name:    "some partitions lack it",
			answers: asked(http.StatusOK, partitions(lacks, has, lacks)),
			creates: []string{topic + "-partition-0", topic + "-partition-2"},
		},
		{
			name:    "a partition is not there",
			answers: threeWithoutOne(),
			creates: []string{topic + "-partition-1", topic + "-partition-2"},
		},
		{
			name: "the topic is not there",
			answers: []answer{
				{"/orders/internal-info", http.StatusInternalServerError, "<html>"},
				{"/orders/partitions", http.StatusNotFound, "{}"},
				{"/orders/subscriptions", http.StatusNotFound, "{}"},
			},
			creates: []string{topic},
		},
		{name: "the question is refused", answers: asked(http.StatusForbidden, "{}"), fails: http.StatusForbidden},
		{name: "the question fails", answers: asked(http.StatusServiceUnavailable, "{}"), fails: http.StatusServiceUnavailable},
		{
			name: "the number of partitions cannot be had",
			answers: []answer{
				{"/orders/internal-info", http.StatusInternalServerError, "<html>"},
				{"/orders/partitions", http.StatusServiceUnavailable, "{}"},
			},
			fails: http.StatusServiceUnavailable,
		},
		{
			name: "the question fails for one partition that is there",
			answers: threeWithoutOne(
				answer{"/orders-partition-1/internal-info", http.StatusInternalServerError, "<html>"},
				answer{"/orders-partition-1/subscriptions", http.StatusOK, `["audit"]`},
			),
			fails: http.StatusInternalServerError,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p, admin := newAdmin(t, nil)
			for _, a := range tc.answers {
				p.on(http.MethodGet, a.path, a.status, a.body)
			}
			err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: "orders", Name: "billing:nz"})
			switch {
			case tc.fails == 0 && err != nil:
				t.Errorf("EnsureSubscription: %v", err)
			case tc.fails != 0 && (err == nil || !strings.Contains(err.Error(), "HTTP "+strconv.Itoa(tc.fails))):
				t.Errorf("EnsureSubscription = %v, want the HTTP %d that the question was answered with", err, tc.fails)
			}
			var creates []string
			for _, r := range p.adminSeen() {
				if path, ok := strings.CutPrefix(r, "PUT "); ok {
					creates = append(creates, strings.TrimSuffix(path, "/subscription/billing:nz"))
				}
			}
			slices.Sort(creates)
			if !slices.Equal(creates, tc.creates) {
				t.Errorf("EnsureSubscription asked for the subscription on %q, want %q", creates, tc.creates)
			}
		})
	}
}

// TestPurgeAndDeleteReachASubscriptionThatIsNotLoaded is what both calls do
// once the broker has answered that there is no such subscription.
//
// A broker with lazyCursorRecovery=true says so of one that nobody has asked
// for since it loaded the topic. The calls took that for done, so a purged
// subscription kept its messages and a deleted one was still there.
// [TestBrokerPurgeAndDeleteReachASubscriptionThatIsNotLoaded] is the broker's
// own answer.
func TestPurgeAndDeleteReachASubscriptionThatIsNotLoaded(t *testing.T) {
	t.Parallel()
	const (
		end        = `{"ledgerId":9223372036854775807,"entryId":9223372036854775807}`
		has        = `{"cursors":{"audit":{},"billing":{}}}`
		lacks      = `{"cursors":{"audit":{}}}`
		twoOfThree = `{"partitions":{
			"persistent://public/default/orders-partition-0":` + has + `,
			"persistent://public/default/orders-partition-1":` + lacks + `,
			"persistent://public/default/orders-partition-2":` + has + `}}`
	)
	for _, call := range []struct {
		name string
		send func(mq.Admin, context.Context, string, string) error
		// method and request are the call's own request.
		method, request string
	}{
		{"Purge", mq.Admin.Purge, http.MethodPost, "/skip_all"},
		{"DeleteSubscription", mq.Admin.DeleteSubscription, http.MethodDelete, "?force=true"},
	} {
		unknown := rule{suffix: "/orders/subscription/", method: call.method, status: http.StatusNotFound}
		once := unknown
		once.once = true
		cursors := func(status int, body string) rule {
			return rule{suffix: "/orders/internal-info", status: status, body: body}
		}
		creates := func(status int) rule { return rule{method: http.MethodPut, status: status} }
		for _, tc := range []struct {
			name  string
			rules []rule
			// sent is the requests about the topic and about each of its
			// partitions, in their order. OWN is the call's own request.
			sent map[string]string
			// fails is what the error says, or empty.
			fails     string
			retryable bool
		}{
			{name: "it is loaded", sent: map[string]string{"orders": "OWN"}},
			{
				name:  "it is not",
				rules: []rule{once, cursors(http.StatusOK, has)},
				sent:  map[string]string{"orders": "OWN GET PUT OWN"},
			},
			{
				name:  "two of three partitions have it",
				rules: []rule{unknown, cursors(http.StatusOK, twoOfThree)},
				sent:  map[string]string{"orders": "OWN GET", "orders-partition-0": "PUT OWN", "orders-partition-2": "PUT OWN"},
			},
			{
				name:  "a consumer loads it meanwhile",
				rules: []rule{once, cursors(http.StatusOK, has), creates(http.StatusConflict)},
				sent:  map[string]string{"orders": "OWN GET PUT OWN"},
			},
			{
				name:  "there is none",
				rules: []rule{unknown, cursors(http.StatusOK, lacks)},
				sent:  map[string]string{"orders": "OWN GET"},
			},
			{
				name: "there is no topic",
				rules: []rule{
					unknown, cursors(http.StatusInternalServerError, "<html>"),
					{suffix: "/orders/partitions", status: http.StatusNotFound, body: "{}"},
				},
				sent: map[string]string{"orders": "OWN GET GET"},
			},
			{
				name:  "the question is refused",
				rules: []rule{unknown, cursors(http.StatusForbidden, "{}")},
				sent:  map[string]string{"orders": "OWN GET"},
				fails: "HTTP 403",
			},
			{
				name:  "the broker refuses to load it",
				rules: []rule{unknown, cursors(http.StatusOK, has), creates(http.StatusForbidden)},
				sent:  map[string]string{"orders": "OWN GET PUT"},
				fails: "HTTP 403",
			},
			{
				name:  "the broker is busy with it",
				rules: []rule{unknown, cursors(http.StatusOK, has), creates(http.StatusPreconditionFailed)},
				sent:  map[string]string{"orders": "OWN GET PUT"},
				fails: "the broker has not loaded it", retryable: true,
			},
			{
				name: "the broker fails the request then",
				rules: []rule{
					once, cursors(http.StatusOK, has), {method: call.method, status: http.StatusServiceUnavailable},
				},
				sent:  map[string]string{"orders": "OWN GET PUT OWN"},
				fails: "HTTP 503", retryable: true,
			},
			{
				name:  "the broker unloads it again",
				rules: []rule{unknown, cursors(http.StatusOK, has)},
				sent:  map[string]string{"orders": "OWN GET PUT OWN"},
				fails: "the broker has not loaded it", retryable: true,
			},
		} {
			t.Run(call.name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				p, admin := newAdmin(t, nil)
				p.answer = tc.rules
				err := call.send(admin, t.Context(), "orders", "billing")
				switch {
				case tc.fails == "" && err != nil:
					t.Errorf("%s: %v", call.name, err)
				case tc.fails != "" && (err == nil || !strings.Contains(err.Error(), tc.fails) || mq.IsRetryable(err) != tc.retryable):
					t.Errorf("%s = %v (retryable %t), want an error that says %q (retryable %t)",
						call.name, err, mq.IsRetryable(err), tc.fails, tc.retryable)
				}
				sent := map[string]string{}
				for i, r := range p.requests {
					method, path, _ := strings.Cut(r, " ")
					path, ok := strings.CutPrefix(path, "/admin/v2/persistent/public/default/")
					if !ok {
						continue
					}
					topic, about, _ := strings.Cut(path, "/")
					switch {
					case method == call.method && about == "subscription/billing"+call.request:
						method = "OWN"
					case method == http.MethodPut && (about != "subscription/billing" || p.bodies[i] != end):
						t.Errorf("%s sent %s %s, want the subscription created at the end of the topic", call.name, r, p.bodies[i])
					}
					sent[topic] = strings.TrimSpace(sent[topic] + " " + method)
				}
				if !maps.Equal(sent, tc.sent) {
					t.Errorf("%s sent %v, want %v", call.name, sent, tc.sent)
				}
			})
		}
	}
}

// TestStatsReadsTheNamedSubscriptionAndNothingElse.
//
// Pulsar reports every subscription of a topic in one document, so the driver
// has to pick the one asked for -- and a topic with no subscription of that
// name reports nothing at all rather than an empty one, which is why the
// figures are Limits.
func TestStatsReadsTheNamedSubscriptionAndNothingElse(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, nil)
	p.on(http.MethodGet, "/stats", http.StatusOK, `{"subscriptions":{
		"workers":{"msgBacklog":7,"unackedMessages":2,"msgDelayed":1,"backlogSize":900},
		"audit":{"msgBacklog":99,"unackedMessages":99,"msgDelayed":0,"backlogSize":0}}}`)

	stats, err := admin.Stats(t.Context(), "orders", "workers")
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if !stats.Depth.Known || stats.Depth.Value != 7 {
		t.Errorf("Stats reports depth %d (known=%t), want 7 from the named subscription and not the other "+
			"one's 99", stats.Depth.Value, stats.Depth.Known)
	}
	if !stats.InFlight.Known || stats.InFlight.Value != 2 {
		t.Errorf("Stats reports %d in flight, want 2", stats.InFlight.Value)
	}
	if !stats.Lag.Known || stats.Lag.Value != 7 {
		t.Errorf("Stats reports lag %d (known=%t), want the backlog: Pulsar's backlog IS the distance from "+
			"the cursor to the end", stats.Lag.Value, stats.Lag.Known)
	}
}

// TestStatsForASubscriptionTheTopicDoesNotHaveKnowsNothing.
//
// The topic exists and the subscription does not. Every figure has to be
// UNKNOWN rather than zero: zero would say the subscription is empty and
// caught up, when what is true is that nothing is reading at all.
func TestStatsForASubscriptionTheTopicDoesNotHaveKnowsNothing(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, nil)
	p.on(http.MethodGet, "/stats", http.StatusOK, `{"subscriptions":{"audit":{"msgBacklog":3}}}`)

	stats, err := admin.Stats(t.Context(), "orders", "workers")
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.Depth.Known || stats.InFlight.Known || stats.Lag.Known {
		t.Errorf("Stats for a subscription the topic does not have claims to know depth=%t inflight=%t lag=%t; "+
			"zero would say it is empty and caught up when nothing is reading it at all",
			stats.Depth.Known, stats.InFlight.Known, stats.Lag.Known)
	}
}

// TestStatsOfAPartitionedTopic is Stats of a topic EnsureTopic created with
// Config.Partitions set, and of one created partitioned by something else.
//
// Pulsar answers `<topic>/stats` of a partitioned topic with 404 ("Topic ...
// not found"), and keeps the subscriptions, summed over the partitions, at
// `<topic>/partitioned-stats`; a non-partitioned topic answers 404 there
// instead ("Partitioned Topic ... not found"). Both answers are 4.2.4's. Stats
// asked only the first, so a topic this driver had just created, with a
// subscription it had just created, reported CodeNotFound.
func TestStatsOfAPartitionedTopic(t *testing.T) {
	t.Parallel()
	for _, partitions := range []int{4, 0} {
		t.Run("Partitions="+strconv.Itoa(partitions), func(t *testing.T) {
			t.Parallel()
			p, admin := newAdmin(t, func(c *pd.Config) { c.Partitions = partitions })
			p.on(http.MethodGet, "/partitioned-stats", http.StatusOK, `{"msgRateIn":0.0,"subscriptions":{
				"workers":{"msgBacklog":5,"unackedMessages":2,"msgDelayed":0,"backlogSize":0}}}`)
			p.on(http.MethodGet, "/stats", http.StatusNotFound,
				`{"reason":"Topic persistent://public/default/orders not found"}`)

			stats, err := admin.Stats(t.Context(), "orders", "workers")
			if err != nil {
				t.Fatalf("Stats of a partitioned topic = %v (code %v), want its subscription's figures",
					err, mq.CodeOf(err))
			}
			if !stats.Depth.Known || stats.Depth.Value != 5 || !stats.InFlight.Known || stats.InFlight.Value != 2 {
				t.Errorf("Stats of a partitioned topic = %+v, want depth 5 and 2 in flight", stats)
			}
		})
	}
	t.Run("no such topic", func(t *testing.T) {
		t.Parallel()
		p, admin := newAdmin(t, func(c *pd.Config) { c.Partitions = 4 })
		p.on(http.MethodGet, "/partitioned-stats", http.StatusNotFound,
			`{"reason":"Partitioned Topic persistent://public/default/orders not found"}`)
		p.on(http.MethodGet, "/stats", http.StatusNotFound,
			`{"reason":"Topic persistent://public/default/orders not found"}`)
		if _, err := admin.Stats(t.Context(), "orders", "workers"); mq.CodeOf(err) != mq.CodeNotFound {
			t.Errorf("Stats of a topic the broker has in neither form = %v (code %v), want CodeNotFound",
				err, mq.CodeOf(err))
		}
	})
}

// TestBrokerVersionIsTheBrokersOwnAnswer is DriverInfo.BrokerVersion with an
// administrative endpoint.
//
// The driver read a brokerVersion key out of the broker's runtime
// configuration, which Pulsar's does not have: 4.2.4's has 568 keys and none
// of them is the version, which it answers at /admin/v2/brokers/version as
// bare text under a JSON content type. So the field stayed empty after the
// administrative API had been asked.
func TestBrokerVersionIsTheBrokersOwnAnswer(t *testing.T) {
	t.Parallel()
	server := pulsarfake.New()
	cfg := rigConfig(server)
	cfg.AdminURL = fakeAdmin(t, false)
	b, err := pd.BackendWithClient(t.Context(), server.Client(), driverkit.ClientOwned, cfg)
	if err != nil {
		t.Fatalf("BackendWithClient: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if v := b.Info().BrokerVersion; v != "4.2.4" {
		t.Fatalf("DriverInfo.BrokerVersion is %q after the administrative API was asked, want the broker's "+
			"own answer, 4.2.4", v)
	}
}

// TestEveryAdministrativeStatusMapsOntoACode, including which of them a
// caller may retry.
func TestEveryAdministrativeStatusMapsOntoACode(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status    int
		want      mq.ErrorCode
		retryable bool
	}{
		{http.StatusUnauthorized, mq.CodeUnauthorized, false},
		{http.StatusForbidden, mq.CodeForbidden, false},
		{http.StatusPreconditionFailed, mq.CodeInvalidArgument, false},
		{http.StatusBadRequest, mq.CodeInvalidArgument, false},
		{http.StatusTooManyRequests, mq.CodeThrottled, true},
		{http.StatusServiceUnavailable, mq.CodeUnavailable, true},
		{http.StatusBadGateway, mq.CodeUnavailable, true},
		{http.StatusGatewayTimeout, mq.CodeUnavailable, true},
		{http.StatusNotImplemented, mq.CodeUnsupported, false},
		{http.StatusInternalServerError, mq.CodeUnknown, false},
	} {
		p, admin := newAdmin(t, nil)
		p.on("", "/admin/v2/", tc.status, "")
		err := admin.Purge(t.Context(), "orders", "workers")
		if got := mq.CodeOf(err); got != tc.want {
			t.Errorf("HTTP %d from the administrative API is code %v, want %v", tc.status, got, tc.want)
		}
		if got := mq.IsRetryable(err); got != tc.retryable {
			t.Errorf("HTTP %d from the administrative API is retryable=%t, want %t", tc.status, got, tc.retryable)
		}
	}
}

// TestAnAdministrativeErrorCarriesNoBody is.
//
// Pulsar echoes the request into some of its failures. A caller acts on the
// status code, and the body of a proxied or authenticated deployment can
// carry rather more than a topic name.
func TestAnAdministrativeErrorCarriesNoBody(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, func(c *pd.Config) { c.Token = "s3cr3t-token" })
	p.on("", "/admin/v2/", http.StatusForbidden, `{"reason":"auth failed for token s3cr3t-token at broker-7.internal"}`)

	err := admin.Purge(t.Context(), "orders", "workers")
	if err == nil {
		t.Fatal("Purge against a 403 returned nil")
	}
	if strings.Contains(err.Error(), "s3cr3t-token") || strings.Contains(err.Error(), "broker-7.internal") {
		t.Errorf("the administrative error repeats the broker's body: %v", err)
	}
	if !strings.Contains(err.Error(), "403") {
		t.Errorf("the administrative error is %v, want the status code a caller acts on", err)
	}
}

// TestTheTokenTravelsInAHeader.
func TestTheTokenTravelsInAHeader(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, func(c *pd.Config) { c.Token = "s3cr3t-token" })
	if err := admin.EnsureTopic(t.Context(), mq.TopicSpec{Name: "orders"}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	var found bool
	for i, h := range p.headers {
		if strings.Contains(p.requests[i], "/brokers/configuration") {
			continue
		}
		if h.Get("Authorization") == "Bearer s3cr3t-token" {
			found = true
		}
		if strings.Contains(p.requests[i], "s3cr3t-token") {
			t.Errorf("the token reached the URL (%q); net/http puts the URL in its transport errors and not "+
				"the headers, which is what makes the mapper's redaction sufficient", p.requests[i])
		}
	}
	if !found {
		t.Error("no administrative request carried the bearer token")
	}
}

// TestListTopicsAsksBothFormsAndStripsThePrefix.
//
// A namespace holds non-partitioned and partitioned topics under two separate
// endpoints, and a caller asking "what is here" means both. The configured
// prefix is removed because the portable name is what the caller passed in.
func TestListTopicsAsksBothFormsAndStripsThePrefix(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, func(c *pd.Config) { c.TopicPrefix = "app-" })
	p.on(http.MethodGet, "/partitioned", http.StatusOK,
		`["persistent://public/default/app-payments"]`)
	p.on(http.MethodGet, "/admin/v2/persistent/public/default", http.StatusOK,
		`["persistent://public/default/app-orders"]`)

	var got []string
	for topic, err := range admin.ListTopics(t.Context()) {
		if err != nil {
			t.Fatalf("ListTopics yielded an error: %v", err)
		}
		got = append(got, topic)
	}
	if len(got) != 2 || got[0] != "orders" || got[1] != "payments" {
		t.Errorf("ListTopics yielded %v, want [orders payments]: both the plain and the partitioned listing, "+
			"with the configured prefix removed", got)
	}

	// A caller that stops gets to stop, across the endpoint boundary too.
	n := 0
	for _, err := range admin.ListTopics(t.Context()) {
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		n++
		break
	}
	if n != 1 {
		t.Errorf("a caller that broke out of ListTopics saw %d topics, want 1", n)
	}
}

// TestListTopicsLeavesOutTopicsOutsideThePrefix: under Config.TopicPrefix,
// two deployments share a namespace, and every other call of the client
// addresses a name as the prefix and the name. A topic of the namespace
// outside the prefix was yielded under its own name, which addresses
// <prefix><name>, a different topic: `iqmq topology plan` read a topic of the
// other deployment as this one's. It is left out, as the Kafka drivers leave
// it out, and so are the topic named the prefix itself and a name the driver
// cannot parse whose last segment is outside the prefix.
func TestListTopicsLeavesOutTopicsOutsideThePrefix(t *testing.T) {
	t.Parallel()
	cfg := pd.Config{TopicPrefix: "app-"}
	p, admin := newAdmin(t, func(c *pd.Config) { c.TopicPrefix = cfg.TopicPrefix })
	partitioned := []string{"persistent://public/default/app-payments", "persistent://public/default/billing-payments"}
	plain := []string{
		"persistent://public/default/app-orders", "persistent://public/default/billing-orders",
		"persistent://public/default/app-", "persistent://public/default/billing-stray-partition-0",
		"persistent://public/default/app-stray-partition-0",
	}
	p.on(http.MethodGet, "/partitioned", http.StatusOK,
		`["persistent://public/default/app-payments","persistent://public/default/billing-payments"]`)
	p.on(http.MethodGet, "/admin/v2/persistent/public/default", http.StatusOK,
		`["persistent://public/default/app-orders","persistent://public/default/billing-orders",`+
			`"persistent://public/default/app-","persistent://public/default/billing-stray-partition-0",`+
			`"persistent://public/default/app-stray-partition-0"]`)

	var got []string
	for topic, err := range admin.ListTopics(t.Context()) {
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		got = append(got, topic)
		tn, err := pd.TopicOf(cfg, topic)
		if err != nil {
			continue // a name the driver cannot parse, reported as the broker gave it
		}
		if !slices.Contains(partitioned, tn.String()) && !slices.Contains(plain, tn.String()) {
			t.Errorf("ListTopics yielded %q, which this client addresses as %s, a topic the broker did not list", topic, tn)
		}
	}
	want := []string{"orders", "persistent://public/default/app-stray-partition-0", "payments"}
	if !slices.Equal(got, want) {
		t.Errorf("ListTopics yielded %q, want %q: this deployment's topics alone", got, want)
	}
}

// TestListTopicsReportsANameItCannotParseRatherThanHidingIt.
//
// A topic the broker holds and this driver's grammar refuses is worth knowing
// about: it is addressable by something, just not by this client, and
// dropping it silently makes an inventory lie.
func TestListTopicsReportsANameItCannotParseRatherThanHidingIt(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, nil)
	// The partitioned rule is registered FIRST because the first matching
	// suffix wins and the plain path is a prefix of the partitioned one.
	p.on(http.MethodGet, "/partitioned", http.StatusOK, `[]`)
	p.on(http.MethodGet, "/admin/v2/persistent/public/default", http.StatusOK,
		`["not-a-pulsar-url","persistent://public/default/orders"]`)

	var got []string
	for topic, err := range admin.ListTopics(t.Context()) {
		if err != nil {
			t.Fatalf("ListTopics yielded an error: %v", err)
		}
		got = append(got, topic)
	}
	if len(got) != 2 {
		t.Fatalf("ListTopics yielded %v, want both names including the unparseable one", got)
	}
	if got[0] != "not-a-pulsar-url" {
		t.Errorf("ListTopics rendered the unparseable name as %q, want it reported as the broker gave it", got[0])
	}
}

// TestListTopicsNamesAPartitionedTopicOnce is a namespace holding one
// partitioned topic, as Pulsar 4.2.4 lists it: the plain listing holds each
// of its partitions (`orders-partition-N`) and the partitioned listing holds
// the topic.
//
// ParseTopic refuses the partition suffix, and a name it refuses is reported
// as the broker gave it, so the one topic came back once as itself and once
// per partition as a fully qualified name that TopicOf, DeleteTopic and
// OpenSink all refuse. A partition with no partitioned topic over it is still
// a name nothing here can address, and is still reported.
func TestListTopicsNamesAPartitionedTopicOnce(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, nil)
	p.on(http.MethodGet, "/partitioned", http.StatusOK, `["persistent://public/default/orders"]`)
	p.on(http.MethodGet, "/admin/v2/persistent/public/default", http.StatusOK,
		`["persistent://public/default/orders-partition-0","persistent://public/default/orders-partition-1",`+
			`"persistent://public/default/payments","persistent://public/default/stray-partition-0"]`)

	var got []string
	for topic, err := range admin.ListTopics(t.Context()) {
		if err != nil {
			t.Fatalf("ListTopics yielded an error: %v", err)
		}
		got = append(got, topic)
	}
	want := []string{"payments", "persistent://public/default/stray-partition-0", "orders"}
	if !slices.Equal(got, want) {
		t.Errorf("ListTopics yielded %q, want %q: the partitioned topic once, by its own name, and the "+
			"partition nothing lists a topic for as the broker gave it", got, want)
	}
}

// TestListTopicsReportsAFailureRatherThanEndingQuietly.
func TestListTopicsReportsAFailureRatherThanEndingQuietly(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, nil)
	p.on(http.MethodGet, "/admin/v2/persistent", http.StatusServiceUnavailable, "")

	var last error
	var n int
	for _, err := range admin.ListTopics(t.Context()) {
		n++
		last = err
	}
	if last == nil {
		t.Fatalf("ListTopics over an unavailable broker yielded %d topics and no error; an empty iteration "+
			"reads as \"this namespace is empty\"", n)
	}
	if got := mq.CodeOf(last); got != mq.CodeUnavailable {
		t.Errorf("a 503 from the topic listing is code %v, want CodeUnavailable", got)
	}
}

// TestAFailedCallLeavesNothingUnderWay is a call about 50 partitions when the
// broker of one of them is down.
//
// The brokers of the others carry out what they have received, also when the
// client hangs up. The calls used to hang up and return, so a purge that had
// failed discarded messages published after it, and a delete that was tried
// again met the first one and got no answer.
func TestAFailedCallLeavesNothingUnderWay(t *testing.T) {
	t.Parallel()
	const (
		// atOnce is as many requests as one call may have under way.
		atOnce = 32
		// carriesOut is how long a broker takes over a request.
		carriesOut = 100 * time.Millisecond
	)
	// Every second partition has the subscription.
	stored := make([]string, 100)
	for i := range stored {
		stored[i] = fmt.Sprintf(`"persistent://public/default/orders-partition-%d":{"cursors":{%s}}`, i, [...]string{`"billing":{}`, ""}[i%2])
	}
	for name, call := range map[string]func(context.Context, mq.Admin) error{
		"Purge": func(ctx context.Context, a mq.Admin) error { return a.Purge(ctx, "orders", "billing") },
		"DeleteSubscription": func(ctx context.Context, a mq.Admin) error {
			return a.DeleteSubscription(ctx, "orders", "billing")
		},
		"EnsureSubscription": func(ctx context.Context, a mq.Admin) error {
			return a.EnsureSubscription(ctx, mq.SubscriptionSpec{Topic: "orders", Name: "billing"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var asked, late atomic.Int32
			returned := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/orders/internal-info") {
					_, _ = io.WriteString(w, `{"partitions":{`+strings.Join(stored, ",")+`}}`)
					return
				}
				if !strings.Contains(r.URL.Path, pd.PartitionSuffix) {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if r.Method == http.MethodPut && asked.Add(1) == 2 {
					// The second, so that one is under way.
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				select {
				case <-returned:
					late.Add(1)
				case <-time.After(carriesOut):
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			defer srv.Close()
			b, _ := newRig(t, func(c *pd.Config) { c.AdminURL = srv.URL })
			admin, err := b.Admin()
			if err != nil {
				t.Fatalf("Admin(): %v", err)
			}

			err = call(t.Context(), admin)
			close(returned)
			srv.Close() // Waits for the requests under way.
			if !mq.IsRetryable(err) || !strings.Contains(err.Error(), "HTTP 503") {
				t.Errorf("%s = %v, want the HTTP 503 of the partition whose broker is down", name, err)
			}
			if n := late.Load(); n > 0 {
				t.Errorf("%s had returned its error, and brokers still carried out %d of its requests", name, n)
			}
			if n := asked.Load(); n > atOnce {
				t.Errorf("%s asked about %d partitions, want no more after the first error", name, n)
			}
		})
	}
}

// TestTheNonPersistentDomainChangesEveryPath.
//
// A non-persistent topic lives under a different administrative prefix, and a
// driver configured for one that addressed the other would create topics
// nobody reads from.
func TestTheNonPersistentDomainChangesEveryPath(t *testing.T) {
	t.Parallel()
	p, admin := newAdmin(t, func(c *pd.Config) { c.Domain = pd.DomainNonPersistent })
	// Both listings answer an empty array, so the iterator reaches the
	// second endpoint instead of stopping at a decode failure on the first.
	p.on(http.MethodGet, "/admin/v2/", http.StatusOK, `[]`)
	for _, err := range admin.ListTopics(t.Context()) {
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
	}
	if err := admin.EnsureTopic(t.Context(), mq.TopicSpec{Name: "orders"}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}
	// The broker creates no subscription there, and says so.
	p.on(http.MethodPut, "/subscription/", http.StatusBadRequest,
		`{"reason":"Create subscription on non-persistent topic can only be done through client"}`)
	err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: "orders", Name: "workers"})
	if mq.CodeOf(err) != mq.CodeInvalidArgument {
		t.Errorf("EnsureSubscription = %v (code %v), want the broker's InvalidArgument", err, mq.CodeOf(err))
	}

	for _, r := range p.adminSeen() {
		if !strings.Contains(r, "/non-persistent/") {
			t.Errorf("a non-persistent client asked %q; every administrative path carries the domain", r)
		}
	}
}

// TestAdminCallsRespectACancelledContext.
func TestAdminCallsRespectACancelledContext(t *testing.T) {
	t.Parallel()
	_, admin := newAdmin(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if err := admin.EnsureTopic(ctx, mq.TopicSpec{Name: "orders"}); err == nil {
		t.Error("EnsureTopic with a cancelled context returned nil")
	}
	if _, err := admin.Stats(ctx, "orders", "workers"); err == nil {
		t.Error("Stats with a cancelled context returned nil")
	}
}

// TestSetNamespaceRetentionIsRefusedWithoutAnAdminURL.
//
// Retention is what decides whether this driver's FeatureReplay claim holds,
// so a conformance run that means to verify the claim has to set one -- and a
// deployment with no administrative URL has to be told it cannot, rather than
// having the call quietly do nothing.
func TestSetNamespaceRetentionIsRefusedWithoutAnAdminURL(t *testing.T) {
	t.Parallel()
	b, _ := newRig(t, func(c *pd.Config) { c.AdminURL = "" })
	err := b.SetNamespaceRetention(t.Context(), 60, 100)
	if err == nil {
		t.Fatal("SetNamespaceRetention with no AdminURL returned nil; nothing was configured")
	}
	if got := mq.CodeOf(err); got != mq.CodeUnsupported {
		t.Errorf("SetNamespaceRetention with no AdminURL is code %v, want CodeUnsupported", got)
	}
}

// TestSetNamespaceRetentionSendsWhatPulsarCallsUnbounded.
//
// Minutes or megabytes of -1 are Pulsar's own word for unbounded, and the
// default is ZERO -- under which an entry every subscription has acknowledged
// may be deleted at once, which is a topic that cannot be replayed.
func TestSetNamespaceRetentionSendsWhatPulsarCallsUnbounded(t *testing.T) {
	t.Parallel()
	p := newPulsarAdmin(t)
	b, _ := newRig(t, func(c *pd.Config) { c.AdminURL = p.srv.URL })
	if err := b.SetNamespaceRetention(t.Context(), -1, -1); err != nil {
		t.Fatalf("SetNamespaceRetention: %v", err)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	var body, path string
	for i, r := range p.requests {
		if strings.Contains(r, "/retention") {
			body, path = p.bodies[i], r
			break
		}
	}
	if path == "" {
		t.Fatalf("SetNamespaceRetention sent %v, want a request to the retention endpoint", p.requests)
	}
	if !strings.Contains(body, `"retentionTimeInMinutes":-1`) || !strings.Contains(body, `"retentionSizeInMB":-1`) {
		t.Errorf("SetNamespaceRetention sent %q, want both figures as -1", body)
	}
}

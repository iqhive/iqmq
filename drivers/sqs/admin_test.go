package sqs_test

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	mq "github.com/iqhive/iqmq"
	sq "github.com/iqhive/iqmq/drivers/sqs"
	"github.com/iqhive/iqmq/drivers/sqs/sqsfake"
)

// The Admin surface's refusals and error paths.
//
// SQS has no subscriptions -- a queue IS the subscription -- so this surface
// is smaller than most and three of its seven methods are about saying so.
// What no test reached is the rest: what each call does when the endpoint
// fails, and what the one method that cannot be supported answers.

// adminOf is the admin surface over a harness.
func adminOf(t *testing.T, h *harness) mq.Admin {
	t.Helper()
	a, err := h.back.Admin()
	if err != nil {
		t.Fatalf("Admin(): %v", err)
	}
	return a
}

// TestDeleteSubscriptionIsRefusedBecauseThereIsNoSuchThing.
//
// On SQS a queue is the subscription, so deleting "the subscription" and
// leaving "the topic" is not a distinction the service has. Answering
// Unsupported is the rule: the alternative -- deleting the queue -- would
// destroy a caller's messages on a call they expected to be narrow.
func TestDeleteSubscriptionIsRefusedBecauseThereIsNoSuchThing(t *testing.T) {
	t.Parallel()
	h := open(t)
	a := adminOf(t, h)

	err := a.DeleteSubscription(t.Context(), "orders", "workers")
	if got := mq.CodeOf(err); got != mq.CodeUnsupported {
		t.Errorf("DeleteSubscription is %v (code %v), want CodeUnsupported: a queue IS the subscription "+
			"here, and deleting it would destroy messages on a call the caller expected to be narrow",
			err, got)
	}
}

// TestEnsureSubscriptionIsEnsureTopic.
//
// The same fact from the other side: asking for a subscription on a topic
// asks for the queue, and a driver that refused it would make the portable
// provisioning path unusable against this broker.
func TestEnsureSubscriptionIsEnsureTopic(t *testing.T) {
	t.Parallel()
	h := open(t)
	a := adminOf(t, h)
	name := topic(t, "admin")

	if err := a.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: name, Name: "workers"}); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	if _, err := a.Stats(t.Context(), name, "workers"); err != nil {
		t.Errorf("Stats after EnsureSubscription is %v; the queue it should have created is not there", err)
	}
}

// TestEveryAdminCallReportsAFailingEndpoint.
//
// Each of these has its own error mapping, and a call that swallowed the
// failure would report success for topology that was never created -- the
// worst outcome for a provisioning step, because the next thing to run is
// whatever assumed it worked.
//
// The fault is installed on the operation each call actually MAKES, not on
// the URL lookup: the driver caches a queue's URL, so faulting GetQueueUrl
// after the topic has been ensured fails nothing and the test would pass
// against a driver that ignored every error.
func TestEveryAdminCallReportsAFailingEndpoint(t *testing.T) {
	t.Parallel()
	boom := errors.New("the endpoint is unavailable")

	for _, tc := range []struct {
		name string
		op   string
		call func(mq.Admin, string) error
	}{
		{"EnsureTopic", "CreateQueue", func(a mq.Admin, n string) error {
			return a.EnsureTopic(t.Context(), mq.TopicSpec{Name: n})
		}},
		{"DeleteTopic", "DeleteQueue", func(a mq.Admin, n string) error {
			return a.DeleteTopic(t.Context(), n)
		}},
		{"Purge", "PurgeQueue", func(a mq.Admin, n string) error {
			return a.Purge(t.Context(), n, "workers")
		}},
		{"Stats", "GetQueueAttributes", func(a mq.Admin, n string) error {
			_, err := a.Stats(t.Context(), n, "workers")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := sqsfake.New(sqsfake.Options{StaleHandleDeletes: true})
			h := openOn(t, server)
			a := adminOf(t, h)
			name := topic(t, "admin")
			if err := a.EnsureTopic(t.Context(), mq.TopicSpec{Name: name}); err != nil {
				t.Fatalf("provisioning: %v", err)
			}

			server.Fault(sqsfake.Fault{Op: tc.op, Err: boom})
			if err := tc.call(a, name); err == nil {
				t.Errorf("%s returned nil while %s was failing", tc.name, tc.op)
			}
		})
	}
}

// TestPurgeAndStatsOnAQueueThatIsNotThere.
//
// The URL lookup fails first, and the failure has to reach the caller: a
// Stats that answered zeroes for a queue nobody made would say the
// subscription is drained when it does not exist.
func TestPurgeAndStatsOnAQueueThatIsNotThere(t *testing.T) {
	t.Parallel()
	h := open(t, func(c *sq.Config) { c.AutoCreate = false })
	a := adminOf(t, h)

	if err := a.Purge(t.Context(), "never-created", "workers"); err == nil {
		t.Error("Purge on a queue that does not exist returned nil")
	}
	stats, err := a.Stats(t.Context(), "never-created", "workers")
	if err == nil {
		t.Errorf("Stats on a queue that does not exist answered %+v; zeroes would say a subscription that "+
			"does not exist is drained", stats)
	}
}

// TestListTopicsWalksEveryPageAndStripsThePrefix.
//
// The listing is paginated, and a driver that read the first page only would
// report a subset as though it were everything -- which is worse than an
// error, because nothing looks wrong.
func TestListTopicsWalksEveryPageAndStripsThePrefix(t *testing.T) {
	t.Parallel()
	h := open(t, func(c *sq.Config) { c.QueuePrefix = "app-" })
	a := adminOf(t, h)

	want := map[string]bool{}
	for range 3 {
		n := topic(t, "admin")
		if err := a.EnsureTopic(t.Context(), mq.TopicSpec{Name: n}); err != nil {
			t.Fatalf("EnsureTopic(%s): %v", n, err)
		}
		want[n] = true
	}

	got := map[string]bool{}
	for name, err := range a.ListTopics(t.Context()) {
		if err != nil {
			t.Fatalf("ListTopics yielded an error: %v", err)
		}
		got[name] = true
	}
	for n := range want {
		if !got[n] {
			t.Errorf("ListTopics did not report %q; it reported %v, and the configured prefix has to be "+
				"stripped back off", n, got)
		}
	}
}

// TestAListedTopicCanBeUsedWithTheSurfaceItCameFrom is the regression for a
// listing whose output no other Admin call would accept.
//
// Every other method PREPENDS the configured QueuePrefix to the topic it is
// given. ListTopics yielded the raw queue NAME, prefix and all -- so a
// caller who listed the topics and passed one back was looking up
// `app-app-orders`, and was told the queue does not exist. With a prefix
// configured the listing was decorative.
//
// The test is a ROUND TRIP rather than a string comparison, because the
// comparison is the thing that was wrong: a test asserting ListTopics
// returned what EnsureTopic was given would have been written against the
// same misunderstanding.
func TestAListedTopicCanBeUsedWithTheSurfaceItCameFrom(t *testing.T) {
	t.Parallel()
	h := open(t, func(c *sq.Config) { c.QueuePrefix = "app-" })
	a := adminOf(t, h)
	name := topic(t, "roundtrip")
	if err := a.EnsureTopic(t.Context(), mq.TopicSpec{Name: name}); err != nil {
		t.Fatalf("EnsureTopic: %v", err)
	}

	var listed []string
	for got, err := range a.ListTopics(t.Context()) {
		if err != nil {
			t.Fatalf("ListTopics yielded an error: %v", err)
		}
		listed = append(listed, got)
	}
	if len(listed) == 0 {
		t.Fatal("ListTopics reported nothing for a topic it had just been asked to create")
	}
	for _, got := range listed {
		if _, err := a.Stats(t.Context(), got, "workers"); err != nil {
			t.Errorf("Stats(%q) on a topic ListTopics reported is %v; the listing's output has to be "+
				"addressable by the surface it came from, and with a prefix configured this looked up the "+
				"prefix twice", got, err)
		}
	}
}

// TestListTopicsReportsEveryQueuePastTheFirstThousand is the regression for a
// listing that ended quietly at 1,000 queues.
//
// The service answers at most 1,000 URLs, and a NextToken only when the
// request set MaxResults. ListTopics paged on NextToken and never set
// MaxResults, so an account with more queues under the prefix got the first
// 1,000 and no token, and an operator's list-and-delete never saw the rest.
// The fake pages as the SDK documents the service.
func TestListTopicsReportsEveryQueuePastTheFirstThousand(t *testing.T) {
	t.Parallel()
	server := sqsfake.New(sqsfake.Options{StaleHandleDeletes: true})
	h := openOn(t, server, func(c *sq.Config) { c.QueuePrefix = "app-" })
	const n = 1005
	for i := range n {
		name := "app-q" + strconv.Itoa(10000+i)
		if _, err := server.CreateQueue(t.Context(), &sqs.CreateQueueInput{QueueName: aws.String(name)}); err != nil {
			t.Fatalf("CreateQueue(%s): %v", name, err)
		}
	}
	got := 0
	for _, err := range adminOf(t, h).ListTopics(t.Context()) {
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		got++
	}
	if got != n {
		t.Errorf("ListTopics reported %d topics of the %d queues under the prefix", got, n)
	}
}

// TestListTopicsLeavesOutTheOtherProfilesQueues holds the listing to
// TopicOfQueueName's promise, the topic a caller can address.
//
// The mapping strips ".fifo" whatever the profile, so a standard backend
// listed the FIFO queue "orders.fifo" as the topic "orders", which addresses
// the standard queue "orders", and a FIFO backend listed a standard "orders"
// as a topic that addresses "orders.fifo". A caller who listed and then
// deleted would delete the wrong queue, or one that is not there.
func TestListTopicsLeavesOutTheOtherProfilesQueues(t *testing.T) {
	t.Parallel()
	for _, fifo := range []bool{false, true} {
		t.Run(map[bool]string{false: "standard", true: "fifo"}[fifo], func(t *testing.T) {
			t.Parallel()
			server := sqsfake.New(sqsfake.Options{StaleHandleDeletes: true})
			h := openOn(t, server, func(c *sq.Config) { c.FIFO = fifo; c.AutoCreate = false })
			own, other := "mine", "orders.fifo"
			if fifo {
				own, other = "mine.fifo", "orders"
			}
			for _, name := range []string{own, other} {
				if _, err := server.CreateQueue(t.Context(), &sqs.CreateQueueInput{QueueName: aws.String(name)}); err != nil {
					t.Fatalf("CreateQueue(%s): %v", name, err)
				}
			}
			var listed []string
			for topic, err := range adminOf(t, h).ListTopics(t.Context()) {
				if err != nil {
					t.Fatalf("ListTopics: %v", err)
				}
				listed = append(listed, topic)
			}
			if len(listed) != 1 || listed[0] != "mine" {
				t.Fatalf("ListTopics over the queues %q and %q reported %q, want only \"mine\": the other "+
					"profile's queue is not one this backend can address", own, other, listed)
			}
			if name, err := h.back.QueueName(listed[0]); err != nil || name != own {
				t.Errorf("the listed topic addresses queue %q (%v), want %q", name, err, own)
			}
		})
	}
}

// TestListTopicsReportsAFailureRatherThanEndingQuietly.
func TestListTopicsReportsAFailureRatherThanEndingQuietly(t *testing.T) {
	t.Parallel()
	server := sqsfake.New(sqsfake.Options{StaleHandleDeletes: true})
	h := openOn(t, server)
	a := adminOf(t, h)
	server.Fault(sqsfake.Fault{Op: "ListQueues", Err: errors.New("the endpoint is unavailable")})

	var last error
	var n int
	for _, err := range a.ListTopics(t.Context()) {
		n++
		last = err
	}
	if last == nil {
		t.Errorf("ListTopics over a failing endpoint yielded %d topics and no error; an empty iteration "+
			"reads as \"this account has no queues\"", n)
	}
}

// TestAdminIsRefusedOnAClosedBackend.
func TestAdminIsRefusedOnAClosedBackend(t *testing.T) {
	t.Parallel()
	h := open(t)
	if err := h.back.Close(); err != nil {
		t.Fatalf("closing the backend: %v", err)
	}

	if _, err := h.back.Admin(); !errors.Is(err, mq.ErrClosed) {
		t.Errorf("Admin() on a closed backend is %v, want ErrClosed", err)
	}
}

// TestSetVisibilityTimeoutRoundsUp: TypedAdmin.SetVisibilityTimeout wrote
// whole seconds cut off, so 500 ms became a VisibilityTimeout of zero (every
// receive that names none hands the message to every consumer at once, the
// state the method refuses d <= 0 to avoid) and 1.5 s became one second. The
// driver rounds up everywhere else, and the page says this does too.
func TestSetVisibilityTimeoutRoundsUp(t *testing.T) {
	h := open(t)
	admin, err := h.back.TypedAdmin()
	if err != nil {
		t.Fatalf("TypedAdmin: %v", err)
	}
	tp := topic(t, "vis")
	h.publish(tp, &mq.Message{Body: []byte("seed")})
	for _, c := range []struct {
		d    time.Duration
		want string
	}{
		{500 * time.Millisecond, "1"},
		{1500 * time.Millisecond, "2"},
		{2 * time.Second, "2"},
	} {
		if err := admin.SetVisibilityTimeout(t.Context(), tp, c.d); err != nil {
			t.Fatalf("SetVisibilityTimeout(%v): %v", c.d, err)
		}
		attrs, err := admin.Attributes(t.Context(), tp)
		if err != nil {
			t.Fatalf("Attributes: %v", err)
		}
		if got := attrs["VisibilityTimeout"]; got != c.want {
			t.Errorf("SetVisibilityTimeout(%v) wrote VisibilityTimeout=%q, want %q", c.d, got, c.want)
		}
	}
}

// TestRedriveOfAMissingQueueCreatesNothing: TypedAdmin.Redrive resolved a
// Source or Destination the topic lookup did not find as a queue name, and
// that resolution creates a missing queue under AutoCreate. So a Redrive
// naming a queue that did not exist (a typo, or a dead-letter queue nobody had
// made yet) created it, empty and under the raw name, and only then failed at
// StartMessageMoveTask. It now creates nothing and answers NotFound.
func TestRedriveOfAMissingQueueCreatesNothing(t *testing.T) {
	h := open(t)
	admin, err := h.back.TypedAdmin()
	if err != nil {
		t.Fatalf("TypedAdmin: %v", err)
	}
	src, dst := topic(t, "redrive-typo"), topic(t, "redrive-dst-typo")
	h.publish(src, &mq.Message{Body: []byte("seed")})
	for _, req := range []sq.RedriveRequest{
		{Source: "no-such-dlq-" + src},
		{Source: src, Destination: "no-such-dlq-" + dst},
	} {
		missing := req.Source
		if req.Destination != "" {
			missing = req.Destination
		}
		before := h.server.Calls("CreateQueue")
		_, rerr := admin.Redrive(t.Context(), req)
		if got := h.server.Depth(missing); got != -1 || h.server.Calls("CreateQueue") != before {
			t.Errorf("Redrive(%+v) created the queue %q that did not exist (CreateQueue calls %d -> %d, depth now %d); "+
				"the call answered %v", req, missing, before, h.server.Calls("CreateQueue"), got, rerr)
		}
		if mq.CodeOf(rerr) != mq.CodeNotFound {
			t.Errorf("Redrive(%+v) = %v (code %v), want CodeNotFound", req, rerr, mq.CodeOf(rerr))
		}
	}
}

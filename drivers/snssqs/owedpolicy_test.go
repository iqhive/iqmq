package snssqs_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	sns "github.com/iqhive/iqmq/drivers/snssqs"
	"github.com/iqhive/iqmq/drivers/sqs/sqsfake"
)

// A queue the backend creates for a subscription that is there already (the
// queue was deleted by hand) is owed an access policy from its creation until
// the policy is written. These tests fail the steps in between.

// newQueueReads is a BackendWithAPI queues value that fails the next reads of
// a queue's ARN with err.
type newQueueReads struct {
	*sqsfake.Server
	err  error
	left atomic.Int32
}

func (q *newQueueReads) GetQueueAttributes(ctx context.Context, in *awssqs.GetQueueAttributesInput, opts ...func(*awssqs.Options)) (*awssqs.GetQueueAttributesOutput, error) {
	if q.left.Add(-1) >= 0 {
		return nil, q.err
	}
	return q.Server.GetQueueAttributes(ctx, in, opts...)
}

// hiddenQueue is the SQS fake while a queue it has created is not visible yet.
// The first read of the queue's attributes meanwhile closes read.
type hiddenQueue struct {
	*sqsfake.Server
	hidden atomic.Bool
	once   sync.Once
	read   chan struct{}
}

func (q *hiddenQueue) GetQueueUrl(ctx context.Context, in *awssqs.GetQueueUrlInput, opts ...func(*awssqs.Options)) (*awssqs.GetQueueUrlOutput, error) {
	if q.hidden.Load() {
		return nil, &sqstypes.QueueDoesNotExist{Message: aws.String("The specified queue does not exist.")}
	}
	return q.Server.GetQueueUrl(ctx, in, opts...)
}

func (q *hiddenQueue) GetQueueAttributes(ctx context.Context, in *awssqs.GetQueueAttributesInput, opts ...func(*awssqs.Options)) (*awssqs.GetQueueAttributesOutput, error) {
	if q.hidden.Load() {
		q.once.Do(func() { close(q.read) })
		return nil, &sqstypes.QueueDoesNotExist{Message: aws.String("The specified queue does not exist.")}
	}
	return q.Server.GetQueueAttributes(ctx, in, opts...)
}

// retriedCreates is the SQS fake with the SDK's retry loop in front of the
// next CreateQueue, whose attempts answer gives. An attempt that calls accept
// has the fake create the queue.
type retriedCreates struct {
	*sqsfake.Server
	answer func(attempt int, accept func()) (*http.Response, error)
	armed  atomic.Bool
}

func (q *retriedCreates) CreateQueue(ctx context.Context, in *awssqs.CreateQueueInput, opts ...func(*awssqs.Options)) (*awssqs.CreateQueueOutput, error) {
	if !q.armed.CompareAndSwap(true, false) {
		return q.Server.CreateQueue(ctx, in, opts...)
	}
	attempt := 0
	return awssqs.New(awssqs.Options{
		Region:      "fake-region-1",
		Credentials: aws.AnonymousCredentials{},
		Retryer: retry.NewStandard(func(o *retry.StandardOptions) {
			o.Backoff = retry.BackoffDelayerFunc(func(int, error) (time.Duration, error) { return 0, nil })
		}),
		HTTPClient: &http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
			if req.Body != nil {
				_ = req.Body.Close()
			}
			attempt++
			return q.answer(attempt, func() { _, _ = q.Server.CreateQueue(ctx, in) })
		})},
	}).CreateQueue(ctx, in, opts...)
}

// queueReply is an answer of the SQS service: a status and a JSON body.
func queueReply(status int, body string) (*http.Response, error) {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/x-amz-json-1.0"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}, nil
}

// orphaned is a subscription whose queue was deleted by hand, and a second
// backend over api and queues that has never seen it.
func orphaned(t *testing.T, build func(*sqsfake.Server) (*retriedCreates, *newQueueReads)) (*harness, mq.Admin, mq.SubscriptionSpec, string) {
	t.Helper()
	h := open(t)
	tp := topic(t, "owed")
	h.provision(tp, "s")
	name := h.queue(tp, "s")
	deleteQueue(t, h, name)
	api, queues := build(h.queues)
	back, err := sns.BackendWithAPI(t.Context(), h.sns, api, queues, h.sns, driverkit.ClientBorrowed, h.cfg)
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	client := mq.NewClient(back)
	t.Cleanup(func() { _ = client.Close() })
	admin, err := client.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	return h, admin, mq.SubscriptionSpec{Topic: tp, Name: "s"}, name
}

func deleteQueue(t *testing.T, h *harness, name string) {
	t.Helper()
	if _, err := h.queues.DeleteQueue(t.Context(), &awssqs.DeleteQueueInput{QueueUrl: aws.String(h.queues.QueueURL(name))}); err != nil {
		t.Fatalf("DeleteQueue: %v", err)
	}
}

func createQueueByHand(t *testing.T, h *harness, name string) {
	t.Helper()
	if _, err := h.queues.CreateQueue(t.Context(), &awssqs.CreateQueueInput{QueueName: aws.String(name)}); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}
}

// TestAQueueNotYetUsableAfterItsCreationGetsItsPolicy: the service asks a
// caller to wait a second after CreateQueue before it uses the queue. The
// driver read the new queue's attributes at once, took QueueDoesNotExist for a
// deletion, and forgot that it owed the queue a policy: EnsureSubscription
// failed as NotFound, the retry found the queue and answered nil, and the
// queue had no policy, so on a real account SNS could not deliver into it.
func TestAQueueNotYetUsableAfterItsCreationGetsItsPolicy(t *testing.T) {
	h, admin, spec, name := orphaned(t, func(s *sqsfake.Server) (*retriedCreates, *newQueueReads) {
		reads := &newQueueReads{Server: s, err: &sqstypes.QueueDoesNotExist{Message: aws.String("The specified queue does not exist.")}}
		reads.left.Store(1)
		return &retriedCreates{Server: s}, reads
	})
	if err := admin.EnsureSubscription(t.Context(), spec); err != nil {
		t.Errorf("EnsureSubscription, its new queue not usable at the first read = %v", err)
		if err := admin.EnsureSubscription(t.Context(), spec); err != nil {
			t.Fatalf("EnsureSubscription again: %v", err)
		}
	}
	if queuePolicy(t, h, name) == "" {
		t.Errorf("EnsureSubscription of (%q, s) answered nil, and the queue it created has no access policy", spec.Topic)
	}
}

// TestALookupBesideTheCreationDoesNotForgetThePolicy: while EnsureSubscription
// waits for the queue it has just created to appear, a call that may not create
// looks the queue up and finds none. That says nothing about what the creating
// call owes the queue, and its policy is written.
func TestALookupBesideTheCreationDoesNotForgetThePolicy(t *testing.T) {
	h := open(t)
	tp := topic(t, "owed-beside")
	h.provision(tp, "s")
	name := h.queue(tp, "s")
	deleteQueue(t, h, name)
	api := &hiddenQueue{Server: h.queues, read: make(chan struct{})}
	api.hidden.Store(true)
	cfg := h.cfg
	cfg.AutoCreate = false
	back, err := sns.BackendWithAPI(t.Context(), h.sns, api, api, h.sns, driverkit.ClientBorrowed, cfg)
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	client := mq.NewClient(back)
	t.Cleanup(func() { _ = client.Close() })
	admin, err := client.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: tp, Name: "s"}) }()
	<-api.read // the queue is created, and its first read has found none
	if _, err := client.Consumer(t.Context(), mq.ConsumerConfig{Topic: tp, Subscription: "s"}); mq.CodeOf(err) != mq.CodeNotFound {
		t.Errorf("setup: an open beside the creation = %v, want NotFound", err)
	}
	api.hidden.Store(false)
	if err := <-done; err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	if queuePolicy(t, h, name) == "" {
		t.Errorf("EnsureSubscription of (%q, s) answered nil, and the queue it created has no access policy", tp)
	}
}

// TestAPolicyIsNeverWrittenOnAQueueTheBackendIsUnsureOf: a CreateQueue that
// failed may have created the queue, and the queue a later call finds may be
// that one or one made by hand meanwhile. The retry used to answer nil either
// way, with no policy on the queue, so on a real account nothing was delivered
// and nothing said so. It is refused instead until the queue has a policy, and
// the policy is never the backend's guess. A creation the service refused
// leaves nothing to be unsure of, and the queue found later is somebody
// else's, which is left as it is.
func TestAPolicyIsNeverWrittenOnAQueueTheBackendIsUnsureOf(t *testing.T) {
	reset := func() (*http.Response, error) {
		return nil, &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	}
	refused := func(code string) (*http.Response, error) {
		return queueReply(http.StatusBadRequest, `{"__type":"com.amazonaws.sqs#`+code+`","message":"synthetic"}`)
	}
	for _, tc := range []struct {
		name   string
		answer func(attempt int, accept func()) (*http.Response, error)
		unsure bool
	}{
		{"applied, and the answer cut off", func(n int, accept func()) (*http.Response, error) {
			if n == 1 {
				accept()
			}
			return queueReply(http.StatusOK, `{"QueueUrl":"http`)
		}, true},
		{"applied, and the connection reset each time", func(n int, accept func()) (*http.Response, error) {
			if n == 1 {
				accept()
			}
			return reset()
		}, true},
		{"applied, and the repeat throttled", func(n int, accept func()) (*http.Response, error) {
			if n == 1 {
				accept()
				return reset()
			}
			return refused("RequestThrottled")
		}, true},
		{"applied, and the repeat's dial refused", func(n int, accept func()) (*http.Response, error) {
			if n == 1 {
				accept()
				return reset()
			}
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		}, true},
		{"not applied, and the connection reset each time", func(int, func()) (*http.Response, error) { return reset() }, true},
		{"refused", func(int, func()) (*http.Response, error) { return refused("AccessDeniedException") }, false},
		// Somebody made the queue between the attempts. A repeat of a
		// creation that was applied succeeds, so it is not the backend's.
		{"refused for a queue of other attributes on the repeat", func(n int, accept func()) (*http.Response, error) {
			if n == 1 {
				accept()
				return queueReply(http.StatusServiceUnavailable, "<html>")
			}
			return refused("QueueNameExists")
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, admin, spec, name := orphaned(t, func(s *sqsfake.Server) (*retriedCreates, *newQueueReads) {
				api := &retriedCreates{Server: s, answer: tc.answer}
				api.armed.Store(true)
				return api, &newQueueReads{Server: s}
			})
			if err := admin.EnsureSubscription(t.Context(), spec); err == nil {
				t.Fatal("setup: EnsureSubscription answered nil though its CreateQueue failed")
			}
			if h.queues.QueueURL(name) == "" {
				createQueueByHand(t, h, name)
			}
			for range 2 {
				err := admin.EnsureSubscription(t.Context(), spec)
				if tc.unsure && mq.CodeOf(err) != mq.CodeInvalidConfig {
					t.Errorf("EnsureSubscription, the queue there with no policy after a creation that was %s = %v, "+
						"want a CodeInvalidConfig refusal", tc.name, err)
				}
				if !tc.unsure && err != nil {
					t.Errorf("EnsureSubscription of somebody else's queue = %v, want nil", err)
				}
			}
			if policy := queuePolicy(t, h, name); policy != "" {
				t.Errorf("a policy was written on a queue the backend cannot know is its own: %s", policy)
			}
			if !tc.unsure {
				return
			}
			// Deleting the queue and repeating the call is one way out.
			deleteQueue(t, h, name)
			if err := admin.EnsureSubscription(t.Context(), spec); err != nil {
				t.Fatalf("EnsureSubscription once the queue was deleted: %v", err)
			}
			if queuePolicy(t, h, name) == "" {
				t.Error("the queue created after that has no access policy")
			}
		})
	}
}

// TestAQueueWhoseAttributesWereNeverReadIsNotWrittenLater: a queue the backend
// created, whose CreatedTimestamp it could not read before its context ended,
// cannot be told later from one made by hand. It is refused until it has a
// policy, which is the other way out.
func TestAQueueWhoseAttributesWereNeverReadIsNotWrittenLater(t *testing.T) {
	var reads *newQueueReads
	h, admin, spec, name := orphaned(t, func(s *sqsfake.Server) (*retriedCreates, *newQueueReads) {
		reads = &newQueueReads{Server: s, err: &smithy.GenericAPIError{Code: "ThrottlingException", Message: "synthetic"}}
		reads.left.Store(1 << 20)
		return &retriedCreates{Server: s}, reads
	})
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := admin.EnsureSubscription(ctx, spec); err == nil {
		t.Fatal("setup: EnsureSubscription answered nil though no read of its new queue was answered")
	}
	reads.left.Store(0)
	deleteQueue(t, h, name)
	createQueueByHand(t, h, name)
	if err := admin.EnsureSubscription(t.Context(), spec); mq.CodeOf(err) != mq.CodeInvalidConfig {
		t.Errorf("EnsureSubscription of a queue that may not be the backend's = %v, want a CodeInvalidConfig refusal", err)
	}
	if policy := queuePolicy(t, h, name); policy != "" {
		t.Errorf("a policy was written on a queue made by hand: %s", policy)
	}
	if _, err := h.queues.SetQueueAttributes(t.Context(), &awssqs.SetQueueAttributesInput{
		QueueUrl: aws.String(h.queues.QueueURL(name)),
		Attributes: map[string]string{string(sqstypes.QueueAttributeNamePolicy): `{"Version":"2012-10-17","Statement":[{` +
			`"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"*"}]}`},
	}); err != nil {
		t.Fatalf("SetQueueAttributes: %v", err)
	}
	if err := admin.EnsureSubscription(t.Context(), spec); err != nil {
		t.Errorf("EnsureSubscription once the queue had a policy = %v", err)
	}
}

// TestAThrottledReadOfANewQueueIsRepeated: one failed read of the attributes of
// a queue just created does not leave the backend unsure of it.
func TestAThrottledReadOfANewQueueIsRepeated(t *testing.T) {
	h, admin, spec, name := orphaned(t, func(s *sqsfake.Server) (*retriedCreates, *newQueueReads) {
		reads := &newQueueReads{Server: s, err: &smithy.GenericAPIError{Code: "ThrottlingException", Message: "synthetic"}}
		reads.left.Store(1)
		return &retriedCreates{Server: s}, reads
	})
	if err := admin.EnsureSubscription(t.Context(), spec); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	if queuePolicy(t, h, name) == "" {
		t.Error("EnsureSubscription answered nil, and the queue it created has no access policy")
	}
}

// TestAnOpenIsRefusedWhileThePolicyOfItsQueueIsOwed: the backend created the
// queue, read when, and failed to write its policy. An open that may not create
// writes nothing, and used to answer nil for a queue the backend knew SNS
// could not deliver into.
func TestAnOpenIsRefusedWhileThePolicyOfItsQueueIsOwed(t *testing.T) {
	h := open(t)
	tp := topic(t, "owed-open")
	h.provision(tp, "s")
	name := h.queue(tp, "s")
	deleteQueue(t, h, name)
	queues := &failPolicyWrites{s: h.queues, created: "1764370000"}
	queues.fail.Store(1)
	cfg := h.cfg
	cfg.AutoCreate = false
	back, err := sns.BackendWithAPI(t.Context(), h.sns, h.queues, queues, h.sns, driverkit.ClientBorrowed, cfg)
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	client := mq.NewClient(back)
	t.Cleanup(func() { _ = client.Close() })
	admin, err := client.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	spec := mq.SubscriptionSpec{Topic: tp, Name: "s"}
	if err := admin.EnsureSubscription(t.Context(), spec); err == nil {
		t.Fatal("setup: EnsureSubscription answered nil though its policy write failed")
	}
	consume := func() error {
		cons, err := client.Consumer(t.Context(), mq.ConsumerConfig{Topic: tp, Subscription: "s"})
		if err == nil {
			_ = cons.Close()
		}
		return err
	}
	if err := consume(); mq.CodeOf(err) != mq.CodeInvalidConfig || !strings.Contains(err.Error(), "EnsureSubscription") {
		t.Errorf("an open of a queue the backend owes a policy = %v, want a CodeInvalidConfig refusal that names EnsureSubscription", err)
	}
	if err := admin.EnsureSubscription(t.Context(), spec); err != nil {
		t.Fatalf("EnsureSubscription again: %v", err)
	}
	if queuePolicy(t, h, name) == "" {
		t.Error("the repeated EnsureSubscription answered nil and wrote no policy")
	}
	if err := consume(); err != nil {
		t.Errorf("an open once the policy was written = %v", err)
	}
}

// failedLookup is the SQS fake whose lookups of the queue named name are
// throttled, as the SDK reports it.
type failedLookup struct {
	*sqsfake.Server
	name string
}

func (q *failedLookup) GetQueueUrl(ctx context.Context, in *awssqs.GetQueueUrlInput, opts ...func(*awssqs.Options)) (*awssqs.GetQueueUrlOutput, error) {
	if aws.ToString(in.QueueName) == q.name {
		return nil, &smithy.OperationError{
			ServiceID: "SQS", OperationName: "GetQueueUrl",
			Err: &smithy.GenericAPIError{Code: "ThrottlingException", Message: "synthetic"},
		}
	}
	return q.Server.GetQueueUrl(ctx, in, opts...)
}

// TestACreationThatWasNeverSentLeavesNothingToBeUnsureOf: the inner driver
// looks for the dead-letter queue before it asks for a queue. When that fails,
// no queue was asked for, so one found later is somebody else's and is left as
// it is.
func TestACreationThatWasNeverSentLeavesNothingToBeUnsureOf(t *testing.T) {
	h := open(t)
	tp := topic(t, "owed-dlq")
	h.provision(tp, "s")
	name := h.queue(tp, "s")
	deleteQueue(t, h, name)
	cfg := h.cfg
	cfg.DeadLetterQueue, cfg.MaxReceiveCount = "owed-dlq-dead", 3
	api := &failedLookup{Server: h.queues, name: cfg.DeadLetterQueue}
	back, err := sns.BackendWithAPI(t.Context(), h.sns, api, api, h.sns, driverkit.ClientBorrowed, cfg)
	if err != nil {
		t.Fatalf("BackendWithAPI: %v", err)
	}
	client := mq.NewClient(back)
	t.Cleanup(func() { _ = client.Close() })
	admin, err := client.Admin()
	if err != nil {
		t.Fatalf("Admin: %v", err)
	}
	spec := mq.SubscriptionSpec{Topic: tp, Name: "s"}
	if err := admin.EnsureSubscription(t.Context(), spec); err == nil {
		t.Fatal("setup: EnsureSubscription answered nil though its dead-letter queue could not be looked up")
	}
	if h.queues.QueueURL(name) != "" {
		t.Fatal("setup: the queue was created")
	}
	createQueueByHand(t, h, name)
	if err := admin.EnsureSubscription(t.Context(), spec); err != nil {
		t.Errorf("EnsureSubscription of a queue made by hand, after a call that asked for none = %v, want nil", err)
	}
	if policy := queuePolicy(t, h, name); policy != "" {
		t.Errorf("a policy was written on a queue made by hand: %s", policy)
	}
}

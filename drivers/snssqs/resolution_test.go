package snssqs_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/driverkit"
	sns "github.com/iqhive/iqmq/drivers/snssqs"
	"github.com/iqhive/iqmq/drivers/sqs/sqsfake"
)

// failPolicyWrites is a BackendWithAPI queues value whose next fail writes of
// a queue's access policy are refused, which counts the policy writes it is
// asked for in writes, which reports created as every queue's
// CreatedTimestamp (the fake reports none), and which, with vanish set,
// deletes the queue at the next read of its ARN, as an operator deleting it
// just after the driver created it.
type failPolicyWrites struct {
	s       *sqsfake.Server
	fail    atomic.Int32
	writes  atomic.Int32
	vanish  atomic.Bool
	created string
}

func (q *failPolicyWrites) GetQueueAttributes(ctx context.Context, in *awssqs.GetQueueAttributesInput, opts ...func(*awssqs.Options)) (*awssqs.GetQueueAttributesOutput, error) {
	if slices.Contains(in.AttributeNames, sqstypes.QueueAttributeNameQueueArn) && q.vanish.CompareAndSwap(true, false) {
		if _, err := q.s.DeleteQueue(ctx, &awssqs.DeleteQueueInput{QueueUrl: in.QueueUrl}); err != nil {
			return nil, err
		}
	}
	out, err := q.s.GetQueueAttributes(ctx, in, opts...)
	if err == nil && q.created != "" {
		if out.Attributes == nil {
			out.Attributes = map[string]string{}
		}
		out.Attributes[string(sqstypes.QueueAttributeNameCreatedTimestamp)] = q.created
	}
	return out, err
}

func (q *failPolicyWrites) SetQueueAttributes(ctx context.Context, in *awssqs.SetQueueAttributesInput, opts ...func(*awssqs.Options)) (*awssqs.SetQueueAttributesOutput, error) {
	if _, ok := in.Attributes[string(sqstypes.QueueAttributeNamePolicy)]; ok {
		q.writes.Add(1)
		if q.fail.Add(-1) >= 0 {
			return nil, errors.New("throttled")
		}
	}
	return q.s.SetQueueAttributes(ctx, in, opts...)
}

// The backend remembers what it resolved, and something other than this
// backend can change the topology underneath it: a second process, `iqmq
// topology`, the console, Terraform. These tests are about the calls whose
// whole job is to find out, Ensure and the open, asking the services rather
// than the memory.

// TestEnsureSubscriptionRepairsWhatAnotherProcessRemoved: the backend kept
// every (topic, subscription) it resolved, and only its own DeleteTopic,
// DeleteSubscription and EnableRawDelivery dropped an entry. So once a
// process had ensured a subscription, EnsureSubscription answered nil from
// that memory for ever, even after another process had removed the SNS
// subscription, and recreated nothing: the call a program makes before it
// publishes repaired nothing, every publication went to the other
// subscriptions only, and this one's consumers received nothing until the
// process restarted.
func TestEnsureSubscriptionRepairsWhatAnotherProcessRemoved(t *testing.T) {
	for _, auto := range []bool{true, false} {
		t.Run(map[bool]string{true: "autocreate", false: "no-autocreate"}[auto], func(t *testing.T) {
			a := open(t, func(c *sns.Config) { c.AutoCreate = auto })
			tp := topic(t, "ensure-again")
			a.provision(tp, "s")
			b := openOn(t, a.sns, a.queues, func(c *sns.Config) { c.AutoCreate = auto })
			adminB, err := b.client.Admin()
			if err != nil {
				t.Fatalf("Admin: %v", err)
			}
			if err := adminB.DeleteSubscription(t.Context(), tp, "s"); err != nil {
				t.Fatalf("DeleteSubscription in the other process: %v", err)
			}
			adminA, err := a.client.Admin()
			if err != nil {
				t.Fatalf("Admin: %v", err)
			}
			if err := adminA.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: tp, Name: "s"}); err != nil {
				t.Fatalf("EnsureSubscription: %v", err)
			}
			if n := a.sns.Subscriptions(a.sns.TopicARN(a.topicName(tp))); n != 1 {
				t.Fatalf("EnsureSubscription(%q, %q) answered nil, and the topic has %d subscriptions: the "+
					"answer came from what the backend remembered", tp, "s", n)
			}
			cons := a.consumer(tp, "s", 1)
			a.publish(tp, &mq.Message{Body: []byte("after the repair")})
			if d := a.receiveOne(cons, 5*time.Second); string(d.Body) != "after the repair" {
				t.Errorf("the repaired subscription delivered %q", d.Body)
			}
		})
	}
}

// TestEnsureTopicRecreatesWhatAnotherProcessDeleted is the same for the topic
// ARN: EnsureTopic answered from the backend's ARN cache before it would
// call CreateTopic, so after another process deleted the topic EnsureTopic
// answered nil and the topic stayed deleted. CreateTopic is idempotent and is
// the lookup, so EnsureTopic, and a consumer's open that may create, ask it
// every time.
func TestEnsureTopicRecreatesWhatAnotherProcessDeleted(t *testing.T) {
	// deleted provisions a topic and its subscription through a, and deletes
	// the topic, and with it the subscription, through another backend.
	deleted := func(t *testing.T, a *harness) string {
		t.Helper()
		tp := topic(t, "ensure-topic-again")
		a.provision(tp, "s")
		b := openOn(t, a.sns, a.queues)
		adminB, err := b.client.Admin()
		if err != nil {
			t.Fatalf("Admin: %v", err)
		}
		if err := adminB.DeleteTopic(t.Context(), tp); err != nil {
			t.Fatalf("DeleteTopic in the other process: %v", err)
		}
		return tp
	}
	t.Run("EnsureTopic", func(t *testing.T) {
		a := open(t)
		tp := deleted(t, a)
		adminA, err := a.client.Admin()
		if err != nil {
			t.Fatalf("Admin: %v", err)
		}
		if err := adminA.EnsureTopic(t.Context(), mq.TopicSpec{Name: tp}); err != nil {
			t.Fatalf("EnsureTopic: %v", err)
		}
		if a.sns.TopicARN(a.topicName(tp)) == "" {
			t.Fatalf("EnsureTopic(%q) answered nil and the topic does not exist: the answer came from the "+
				"backend's ARN cache", tp)
		}
	})
	t.Run("a consumer under AutoCreate", func(t *testing.T) {
		a := open(t)
		tp := deleted(t, a)
		cons, err := a.client.Consumer(t.Context(), mq.ConsumerConfig{Topic: tp, Subscription: "s"})
		if err != nil {
			t.Fatalf("a consumer opened under AutoCreate after the topic was deleted: %v (the open looked the "+
				"topic up in the backend's ARN cache)", err)
		}
		defer func() { _ = cons.Close() }()
		a.publish(tp, &mq.Message{Body: []byte("after the delete")})
		if d := a.receiveOne(cons, 5*time.Second); string(d.Body) != "after the delete" {
			t.Errorf("the consumer delivered %q", d.Body)
		}
	})
}

// TestAReopenAfterRawDeliveryWasTurnedOffIsRefused: OpenSource refuses a
// subscription without RawMessageDelivery, the driver's headline refusal,
// because without it every body is SNS's JSON notification. The check ran
// only when the backend had not resolved the subscription before, so once it
// had, a consumer opened after an operator turned raw delivery off was
// accepted and handed the application the notification as the message body.
func TestAReopenAfterRawDeliveryWasTurnedOffIsRefused(t *testing.T) {
	h := open(t)
	tp := topic(t, "raw-off")
	h.provision(tp, "s")
	first := h.consumer(tp, "s", 1)
	if err := first.Close(); err != nil {
		t.Fatalf("closing the first consumer: %v", err)
	}
	typed, err := h.back.TypedAdmin()
	if err != nil {
		t.Fatalf("TypedAdmin: %v", err)
	}
	subARN, err := typed.SubscriptionARN(t.Context(), tp, "s")
	if err != nil {
		t.Fatalf("SubscriptionARN: %v", err)
	}
	h.sns.UnsetRaw(subARN)
	cons, err := h.client.Consumer(t.Context(), mq.ConsumerConfig{Topic: tp, Subscription: "s"})
	if err == nil {
		defer func() { _ = cons.Close() }()
		h.publish(tp, &mq.Message{Body: []byte("hello")})
		d := h.receiveOne(cons, 5*time.Second)
		t.Fatalf("a consumer opened after raw delivery was turned off was accepted, and received body %q for "+
			"the published %q", d.Body, "hello")
	}
	if mq.CodeOf(err) != mq.CodeInvalidConfig {
		t.Errorf("the refusal is %v (code %v), want CodeInvalidConfig, as a fresh backend answers", err, mq.CodeOf(err))
	}
}

// TestEnsureSubscriptionRecreatesAQueueAnotherProcessDeleted: the queue URL
// came from the inner drivers/sqs driver's cache, which only that driver's
// own DeleteTopic forgets. After another process deleted a subscription's
// queue, the backend that had resolved it answered EnsureSubscription, and
// every open under AutoCreate, with NotFound until it restarted, while a
// fresh backend recreated the queue. The queue is now looked up every time.
func TestEnsureSubscriptionRecreatesAQueueAnotherProcessDeleted(t *testing.T) {
	for _, auto := range []bool{true, false} {
		t.Run(map[bool]string{true: "autocreate", false: "no-autocreate"}[auto], func(t *testing.T) {
			h := open(t, func(c *sns.Config) { c.AutoCreate = auto })
			tp := topic(t, "queue-gone")
			h.provision(tp, "s")
			name := h.queue(tp, "s")
			if _, err := h.queues.DeleteQueue(t.Context(), &awssqs.DeleteQueueInput{
				QueueUrl: aws.String(h.queues.QueueURL(name)),
			}); err != nil {
				t.Fatalf("DeleteQueue: %v", err)
			}
			admin, err := h.client.Admin()
			if err != nil {
				t.Fatalf("Admin: %v", err)
			}
			if err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: tp, Name: "s"}); err != nil {
				t.Fatalf("EnsureSubscription in the backend that resolved the queue before = %v (code %v); the "+
					"queue exists afterwards: %v", err, mq.CodeOf(err), h.queues.QueueURL(name) != "")
			}
			if h.queues.QueueURL(name) == "" {
				t.Fatalf("EnsureSubscription answered nil and the queue %q does not exist", name)
			}
			if queuePolicy(t, h, name) == "" {
				t.Errorf("EnsureSubscription recreated the queue %q without the access policy SNS needs", name)
			}
			cons := h.consumer(tp, "s", 1)
			h.publish(tp, &mq.Message{Body: []byte("after the repair")})
			if d := h.receiveOne(cons, 5*time.Second); string(d.Body) != "after the repair" {
				t.Errorf("the repaired subscription delivered %q", d.Body)
			}
			if !auto {
				return
			}
			// The open repairs it as well under AutoCreate.
			if _, err := h.queues.DeleteQueue(t.Context(), &awssqs.DeleteQueueInput{
				QueueUrl: aws.String(h.queues.QueueURL(name)),
			}); err != nil {
				t.Fatalf("DeleteQueue: %v", err)
			}
			again, err := h.client.Consumer(t.Context(), mq.ConsumerConfig{Topic: tp, Subscription: "s"})
			if err != nil {
				t.Fatalf("a consumer opened under AutoCreate after the queue was deleted again = %v (code %v)",
					err, mq.CodeOf(err))
			}
			_ = again.Close()
		})
	}
}

// queuePolicy is the access policy of the queue named name.
func queuePolicy(t *testing.T, h *harness, name string) string {
	t.Helper()
	out, err := h.queues.GetQueueAttributes(t.Context(), &awssqs.GetQueueAttributesInput{
		QueueUrl:       aws.String(h.queues.QueueURL(name)),
		AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNamePolicy},
	})
	if err != nil {
		t.Fatalf("GetQueueAttributes: %v", err)
	}
	return out.Attributes[string(sqstypes.QueueAttributeNamePolicy)]
}

// TestAnExistingSubscriptionsQueuePolicyIsCheckedAndARecreatedQueueGetsOne:
// the queue's access policy was read and written only when the driver created
// the SNS subscription, so once one existed, nothing looked at its queue's
// policy again. An open or EnsureSubscription of a subscription whose queue's
// policy had no grant for the topic was accepted, though the page says it is
// refused at open; and a queue deleted by hand and recreated by
// EnsureSubscription (the SNS subscription stays, found by the queue's ARN)
// was left with no policy, so on a real account SNS could not deliver into it.
// Neither emulator enforces the policy, so this checks the read and the
// write, not the delivery.
func TestAnExistingSubscriptionsQueuePolicyIsCheckedAndARecreatedQueueGetsOne(t *testing.T) {
	t.Run("a policy without the grant", func(t *testing.T) {
		for _, auto := range []bool{true, false} {
			h := open(t, func(c *sns.Config) { c.AutoCreate = auto })
			tp := topic(t, "policy-denies")
			h.provision(tp, "s")
			name := h.queue(tp, "s")
			if queuePolicy(t, h, name) == "" {
				t.Fatalf("the subscription's creation wrote no policy")
			}
			// An operator replaces the policy with one granting another topic.
			denies := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},` +
				`"Action":"sqs:SendMessage","Resource":"*","Condition":{"ArnEquals":` +
				`{"aws:SourceArn":"arn:aws:sns:fake-region-1:000000000000:other"}}}]}`
			if _, err := h.queues.SetQueueAttributes(t.Context(), &awssqs.SetQueueAttributesInput{
				QueueUrl:   aws.String(h.queues.QueueURL(name)),
				Attributes: map[string]string{string(sqstypes.QueueAttributeNamePolicy): denies},
			}); err != nil {
				t.Fatalf("SetQueueAttributes: %v", err)
			}
			cons, err := h.client.Consumer(t.Context(), mq.ConsumerConfig{Topic: tp, Subscription: "s"})
			if err == nil {
				_ = cons.Close()
			}
			if mq.CodeOf(err) != mq.CodeInvalidConfig {
				t.Errorf("AutoCreate %v: a consumer of (%q, s), whose queue's policy has no grant for the topic = %v "+
					"(code %v), want the CodeInvalidConfig refusal the page promises", auto, tp, err, mq.CodeOf(err))
			}
			admin, err := h.client.Admin()
			if err != nil {
				t.Fatalf("Admin: %v", err)
			}
			err = admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: tp, Name: "s"})
			if mq.CodeOf(err) != mq.CodeInvalidConfig {
				t.Errorf("AutoCreate %v: EnsureSubscription(%q, s) = %v (code %v), want CodeInvalidConfig", auto, tp,
					err, mq.CodeOf(err))
			}
			if got := queuePolicy(t, h, name); got != denies {
				t.Errorf("AutoCreate %v: the operator's policy was rewritten to %s", auto, got)
			}
		}
	})
	t.Run("a queue recreated without a policy", func(t *testing.T) {
		h := open(t)
		tp := topic(t, "policy-gone")
		h.provision(tp, "s")
		name := h.queue(tp, "s")
		if _, err := h.queues.DeleteQueue(t.Context(), &awssqs.DeleteQueueInput{
			QueueUrl: aws.String(h.queues.QueueURL(name)),
		}); err != nil {
			t.Fatalf("DeleteQueue: %v", err)
		}
		b := openOn(t, h.sns, h.queues)
		admin, err := b.client.Admin()
		if err != nil {
			t.Fatalf("Admin: %v", err)
		}
		if err := admin.EnsureSubscription(t.Context(), mq.SubscriptionSpec{Topic: tp, Name: "s"}); err != nil {
			t.Fatalf("EnsureSubscription: %v", err)
		}
		if queuePolicy(t, b, name) == "" {
			t.Errorf("EnsureSubscription recreated the queue of (%q, s) and answered nil, and the queue has no "+
				"access policy: on a real account SNS cannot deliver into it", tp)
		}
	})
	// The recreation and the policy write are two calls. When the write
	// failed, the queue stayed, and the retry found it there, took the path
	// for a queue it had not created, and left it with no policy.
	failedWrite := func(t *testing.T) (*harness, *failPolicyWrites, mq.Admin, mq.SubscriptionSpec, string) {
		t.Helper()
		h := open(t)
		tp := topic(t, "policy-retry")
		h.provision(tp, "s")
		name := h.queue(tp, "s")
		if _, err := h.queues.DeleteQueue(t.Context(), &awssqs.DeleteQueueInput{
			QueueUrl: aws.String(h.queues.QueueURL(name)),
		}); err != nil {
			t.Fatalf("DeleteQueue: %v", err)
		}
		queues := &failPolicyWrites{s: h.queues, created: "1764370000"}
		queues.fail.Store(1)
		back, err := sns.BackendWithAPI(t.Context(), h.sns, h.queues, queues, h.sns, driverkit.ClientBorrowed, h.cfg)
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
			t.Fatalf("EnsureSubscription answered nil though its policy write failed")
		}
		if h.queues.QueueURL(name) == "" {
			t.Fatalf("the failed EnsureSubscription did not recreate the queue; the premise does not hold")
		}
		return h, queues, admin, spec, name
	}
	t.Run("a recreated queue whose policy write failed", func(t *testing.T) {
		h, _, admin, spec, name := failedWrite(t)
		if err := admin.EnsureSubscription(t.Context(), spec); err != nil {
			t.Fatalf("EnsureSubscription again: %v", err)
		}
		if queuePolicy(t, h, name) == "" {
			t.Errorf("EnsureSubscription of (%q, s) answered nil after a retry, and the queue it recreated has no "+
				"access policy: on a real account SNS cannot deliver into it", spec.Topic)
		}
	})
	t.Run("a call that may not create writes no policy it owes", func(t *testing.T) {
		_, queues, admin, spec, _ := failedWrite(t)
		queues.fail.Store(1)
		if err := admin.DeleteSubscription(t.Context(), spec.Topic, spec.Name); err != nil {
			t.Fatalf("DeleteSubscription after a failed policy write = %v", err)
		}
		if n := queues.writes.Load(); n != 1 {
			t.Errorf("DeleteSubscription wrote the queue's policy: %d writes, want the failed one only", n)
		}
	})
	t.Run("a queue created again by hand since is left as it is", func(t *testing.T) {
		h, queues, admin, spec, name := failedWrite(t)
		if _, err := h.queues.DeleteQueue(t.Context(), &awssqs.DeleteQueueInput{
			QueueUrl: aws.String(h.queues.QueueURL(name)),
		}); err != nil {
			t.Fatalf("DeleteQueue: %v", err)
		}
		if _, err := h.queues.CreateQueue(t.Context(), &awssqs.CreateQueueInput{QueueName: aws.String(name)}); err != nil {
			t.Fatalf("CreateQueue: %v", err)
		}
		queues.created = "1764370100"
		if err := admin.EnsureSubscription(t.Context(), spec); err != nil {
			t.Fatalf("EnsureSubscription: %v", err)
		}
		if got := queuePolicy(t, h, name); got != "" {
			t.Errorf("EnsureSubscription wrote a policy onto a queue an operator created after this backend's: %s", got)
		}
	})
	t.Run("a queue deleted as it was created owes nothing", func(t *testing.T) {
		h, queues, admin, spec, name := failedWrite(t)
		if _, err := h.queues.DeleteQueue(t.Context(), &awssqs.DeleteQueueInput{
			QueueUrl: aws.String(h.queues.QueueURL(name)),
		}); err != nil {
			t.Fatalf("DeleteQueue: %v", err)
		}
		queues.vanish.Store(true)
		if err := admin.EnsureSubscription(t.Context(), spec); err == nil {
			t.Fatalf("EnsureSubscription answered nil though the queue it created was deleted")
		}
		if _, err := h.queues.CreateQueue(t.Context(), &awssqs.CreateQueueInput{QueueName: aws.String(name)}); err != nil {
			t.Fatalf("CreateQueue: %v", err)
		}
		queues.created = "1764370200"
		if err := admin.EnsureSubscription(t.Context(), spec); err != nil {
			t.Fatalf("EnsureSubscription: %v", err)
		}
		if got := queuePolicy(t, h, name); got != "" {
			t.Errorf("EnsureSubscription wrote a policy onto a queue an operator created after this backend's "+
				"was deleted: %s", got)
		}
	})
	// Under AutoCreate a TypedAdmin call resolves the subscription with
	// creation allowed, so it recreates a queue deleted by hand as well. It
	// left the queue without a policy, and every open and EnsureSubscription
	// after it found the queue there and left it so.
	t.Run("a queue recreated by a TypedAdmin call", func(t *testing.T) {
		h := open(t)
		tp := topic(t, "policy-typed")
		h.provision(tp, "s")
		name := h.queue(tp, "s")
		if _, err := h.queues.DeleteQueue(t.Context(), &awssqs.DeleteQueueInput{
			QueueUrl: aws.String(h.queues.QueueURL(name)),
		}); err != nil {
			t.Fatalf("DeleteQueue: %v", err)
		}
		typed, err := h.back.TypedAdmin()
		if err != nil {
			t.Fatalf("TypedAdmin: %v", err)
		}
		if _, _, _, err := typed.Queue(t.Context(), tp, "s"); err != nil {
			t.Fatalf("TypedAdmin.Queue: %v", err)
		}
		if h.queues.QueueURL(name) == "" {
			t.Fatalf("TypedAdmin.Queue did not recreate the queue; the premise does not hold")
		}
		afterTyped := queuePolicy(t, h, name)
		cons, err := h.client.Consumer(t.Context(), mq.ConsumerConfig{Topic: tp, Subscription: "s"})
		if err != nil {
			t.Fatalf("Consumer: %v", err)
		}
		_ = cons.Close()
		if afterTyped == "" || queuePolicy(t, h, name) == "" {
			t.Errorf("TypedAdmin.Queue recreated the queue of (%q, s) with no access policy (%q), and the open "+
				"after it wrote none (%q): on a real account SNS cannot deliver into it", tp, afterTyped,
				queuePolicy(t, h, name))
		}
	})
}

// TestAQueuePolicyIsNeverRefusedForWhatThePolicyReaderCannotRead: the check
// on an existing subscription's queue policy read every condition value as a
// string or a list of strings, so a policy whose other statement carried a
// JSON boolean (a deny of insecure transport written by Terraform's
// jsonencode, "aws:SecureTransport": false) did not parse, and the consumer
// was refused though the first statement grants the topic. Booleans and
// numbers now read as their text, as IAM reads them, and a policy that still
// cannot be read is taken as unknown: the open goes ahead, as it did before
// the check existed.
func TestAQueuePolicyIsNeverRefusedForWhatThePolicyReaderCannotRead(t *testing.T) {
	h := open(t)
	tp := topic(t, "policy-reader")
	h.provision(tp, "s")
	name := h.queue(tp, "s")
	typed, err := h.back.TypedAdmin()
	if err != nil {
		t.Fatalf("TypedAdmin: %v", err)
	}
	topicARN, err := typed.TopicARN(t.Context(), tp)
	if err != nil {
		t.Fatalf("TopicARN: %v", err)
	}
	_, _, queueARN, err := typed.Queue(t.Context(), tp, "s")
	if err != nil {
		t.Fatalf("Queue: %v", err)
	}
	grant := `{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage",` +
		`"Resource":"` + queueARN + `","Condition":{"ArnEquals":{"aws:SourceArn":"` + topicARN + `"}}}`
	deny := func(cond string) string {
		return `{"Effect":"Deny","Principal":"*","Action":"sqs:*","Resource":"` + queueARN + `","Condition":` + cond + `}`
	}
	for _, tc := range []struct{ name, policy string }{
		{"a quoted boolean", `{"Version":"2012-10-17","Statement":[` + grant + `,` +
			deny(`{"Bool":{"aws:SecureTransport":"false"}}`) + `]}`},
		{"a JSON boolean", `{"Version":"2012-10-17","Statement":[` + grant + `,` +
			deny(`{"Bool":{"aws:SecureTransport":false}}`) + `]}`},
		{"a JSON number", `{"Version":"2012-10-17","Statement":[` + grant + `,` +
			deny(`{"NumericLessThan":{"s3:TlsVersion":1.2}}`) + `]}`},
		{"a list of mixed values", `{"Version":"2012-10-17","Statement":[` + grant + `,` +
			deny(`{"Bool":{"aws:SecureTransport":[false,"false"]}}`) + `]}`},
		{"a shape the reader does not know", `{"Version":"2012-10-17","Statement":"not a statement"}`},
	} {
		if _, err := h.queues.SetQueueAttributes(t.Context(), &awssqs.SetQueueAttributesInput{
			QueueUrl:   aws.String(h.queues.QueueURL(name)),
			Attributes: map[string]string{string(sqstypes.QueueAttributeNamePolicy): tc.policy},
		}); err != nil {
			t.Fatalf("SetQueueAttributes: %v", err)
		}
		cons, err := h.client.Consumer(t.Context(), mq.ConsumerConfig{Topic: tp, Subscription: "s"})
		if err != nil {
			t.Errorf("%s: a consumer of an existing subscription whose queue policy the reader should not refuse "+
				"= %v (code %v)", tc.name, err, mq.CodeOf(err))
			continue
		}
		_ = cons.Close()
		if got := queuePolicy(t, h, name); got != tc.policy {
			t.Errorf("%s: the policy was rewritten to %s", tc.name, got)
		}
	}
}

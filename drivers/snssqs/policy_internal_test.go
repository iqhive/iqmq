package snssqs

import (
	"encoding/json"
	"testing"
)

// TestPolicyAllowsReadsAnExistingGrant is the check allowTopic makes on a
// queue that already carries a policy. It used to make none: a queue whose
// policy did not let the topic deliver was subscribed anyway, and the
// subscription received nothing.
func TestPolicyAllowsReadsAnExistingGrant(t *testing.T) {
	t.Parallel()
	const (
		queue = "arn:aws:sqs:ap-southeast-2:123456789012:orders-workers"
		topic = "arn:aws:sns:ap-southeast-2:123456789012:orders"
	)
	own, err := json.Marshal(queuePolicy{
		Version: "2012-10-17",
		Statement: []queueStatement{{
			Sid: "iqmq-snssqs", Effect: "Allow",
			Principal: queuePrincipal{Service: "sns.amazonaws.com"},
			Action:    "sqs:SendMessage", Resource: queue,
			Condition: queueCondition{ArnEquals: map[string]string{"aws:SourceArn": topic}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	grant := `{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage",
		"Resource":"` + queue + `","Condition":{"ArnEquals":{"aws:SourceArn":"` + topic + `"}}}`
	for _, tc := range []struct {
		name       string
		doc        string
		want, read bool
	}{
		{"the policy this driver writes", string(own), true, true},
		{"a single statement, a wildcard action and a wildcard topic", `{"Statement":{"Effect":"Allow",
			"Principal":{"Service":["sns.amazonaws.com"]},"Action":["sqs:*"],"Resource":"*",
			"Condition":{"ArnLike":{"aws:SourceArn":"arn:aws:sns:*:123456789012:*"}}}}`, true, true},
		{"everyone, unconditionally", `{"Statement":[{"Effect":"Allow","Principal":"*","Action":"SQS:SendMessage"}]}`, true, true},
		{"another topic", `{"Statement":[{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},
			"Action":"sqs:SendMessage","Resource":"` + queue + `",
			"Condition":{"ArnEquals":{"aws:SourceArn":"arn:aws:sns:ap-southeast-2:123456789012:payments"}}}]}`, false, true},
		{"an account, not SNS", `{"Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::123456789012:root"},
			"Action":"sqs:*","Resource":"` + queue + `"}]}`, false, true},
		{"another queue", `{"Statement":[{"Effect":"Allow","Principal":"*","Action":"sqs:SendMessage",
			"Resource":"arn:aws:sqs:ap-southeast-2:123456789012:other"}]}`, false, true},
		{"a deny", `{"Statement":[{"Effect":"Deny","Principal":"*","Action":"sqs:SendMessage"}]}`, false, true},
		{"a receive grant only", `{"Statement":[{"Effect":"Allow","Principal":"*","Action":"sqs:ReceiveMessage"}]}`, false, true},
		// A condition value IAM takes unquoted, beside the grant, is read as
		// its text rather than making the document unreadable.
		{"a boolean condition beside the grant", `{"Statement":[` + grant + `,{"Effect":"Deny","Principal":"*",
			"Action":"sqs:*","Condition":{"Bool":{"aws:SecureTransport":false}}}]}`, true, true},
		{"a number and a mixed list beside the grant", `{"Statement":[` + grant + `,{"Effect":"Deny","Principal":"*",
			"Action":"sqs:*","Condition":{"NumericLessThan":{"s3:TlsVersion":1.2},"Bool":{"aws:SecureTransport":[false,"false"]}}}]}`, true, true},
		// What still cannot be read is no answer, and nothing is refused for it.
		{"not a policy", `not json`, false, false},
		{"a statement that is not one", `{"Statement":"x"}`, false, false},
		{"a condition value that is an object", `{"Statement":[` + grant + `,{"Effect":"Deny","Principal":"*",
			"Action":"sqs:*","Condition":{"Bool":{"aws:SecureTransport":{"x":1}}}}]}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got, read := policyAllows(tc.doc, queue, topic); got != tc.want || read != tc.read {
				t.Errorf("policyAllows = (%v, read %v), want (%v, read %v)", got, read, tc.want, tc.read)
			}
		})
	}
}

package snssqs_test

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	mq "github.com/iqhive/iqmq"
	sns "github.com/iqhive/iqmq/drivers/snssqs"
	"github.com/iqhive/iqmq/drivers/snssqs/internal/snsfake"
)

// undecoded is the error the SDK returns for an HTTP answer with status whose
// body it could not decode as SNS's error document, such as a page from a
// gateway in front of the service.
func undecoded(status int) error {
	return readFailed(status, errors.New("unexpected element <html> where the response document belongs"))
}

// readFailed is the error the SDK returns for an HTTP answer with status
// whose body could not be read or decoded because of cause.
func readFailed(status int, cause error) error {
	return &smithy.OperationError{ServiceID: "SNS", OperationName: "CreateTopic", Err: &awshttp.ResponseError{
		ResponseError: &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
			Err:      &smithy.DeserializationError{Err: fmt.Errorf("failed to decode response body, %w", cause)},
		},
	}}
}

// undecodedUnmarked is undecoded as service/sns v1.48.2 and later return it for
// a success: the decoder's error as it is, with no smithy.DeserializationError
// around it.
func undecodedUnmarked(op string, cause error) error {
	return &smithy.OperationError{ServiceID: "SNS", OperationName: op, Err: &awshttp.ResponseError{
		ResponseError: &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusOK}},
			Err:      cause,
		},
	}}
}

// TestASuccessTheSDKCannotDecodeIsAmbiguousWhateverTheSDKCallsIt: the rule for
// an undecodable answer looked for smithy.DeserializationError, which the SDK
// stopped putting around a success it could not decode, so with a newer SDK a
// publication SNS had accepted and fanned out was a definite failure again,
// and a caller that repeated it sent every subscribed queue a second copy. A
// success that carries an error the service wrote was decoded, and keeps the
// answer it had.
func TestASuccessTheSDKCannotDecodeIsAmbiguousWhateverTheSDKCallsIt(t *testing.T) {
	h := open(t)
	tp := topic(t, "unmarked")
	h.provision(tp, "a")
	cutShort := &xml.SyntaxError{Msg: "unexpected EOF", Line: 1}
	h.sns.Fault(snsfake.Fault{Op: "Publish", Err: undecodedUnmarked("Publish", cutShort), Count: 1})
	err := h.client.Publish(t.Context(), tp, &mq.Message{Body: []byte("once")})
	if !mq.IsAmbiguous(err) || mq.CodeOf(err) != mq.CodeUnavailable {
		t.Errorf("Publish answered with a success the SDK could not decode = %v (code %v, ambiguous %v), want an "+
			"ambiguous CodeUnavailable: SNS accepted it", err, mq.CodeOf(err), mq.IsAmbiguous(err))
	}
	if err := sns.MapForTest(h.back, mq.OpAdmin, undecodedUnmarked("CreateTopic", cutShort)); mq.CodeOf(err) != mq.CodeUnavailable || !mq.IsRetryable(err) {
		t.Errorf("CreateTopic answered the same way = %v (code %v, retryable %v), want a retryable CodeUnavailable",
			err, mq.CodeOf(err), mq.IsRetryable(err))
	}
	written := undecodedUnmarked("Publish", &smithy.GenericAPIError{Code: "SomethingNew", Message: "synthetic"})
	if err := sns.MapNetForTest(h.back, mq.OpPublish, written, true); mq.CodeOf(err) != mq.CodeUnknown || mq.IsAmbiguous(err) {
		t.Errorf("a success carrying an error the service wrote = %v (code %v, ambiguous %v), want the definite CodeUnknown it was",
			err, mq.CodeOf(err), mq.IsAmbiguous(err))
	}
}

// readTimedOut is a read deadline passing on the connection, a timeout that
// is not a context's.
var readTimedOut = &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}

// TestAnAnswerCutShortByTheCallerKeepsItsTransportCode: the caller's context
// ended, or a read deadline passed, while the SDK read a 200 or a 503 answer,
// and the SDK wrapped that in the same response error as an answer it could
// not decode. The rule for undecodable answers, consulted before ClassifyNet,
// claimed it: a cancelled publication read as CodeUnavailable, and a
// cancelled administrative call as a retryable one. ClassifyNet keeps it: the
// context's code, or a timeout's, ambiguous on a publication that was sent.
func TestAnAnswerCutShortByTheCallerKeepsItsTransportCode(t *testing.T) {
	h := open(t)
	for _, tc := range []struct {
		name      string
		cause     error
		code      mq.ErrorCode
		retryable bool
	}{
		{"cancelled", context.Canceled, mq.CodeCanceled, false},
		{"deadline", context.DeadlineExceeded, mq.CodeDeadlineExceeded, true},
		{"read timeout", readTimedOut, mq.CodeDeadlineExceeded, true},
	} {
		for _, status := range []int{http.StatusOK, http.StatusServiceUnavailable} {
			t.Run(fmt.Sprintf("%s %d", tc.name, status), func(t *testing.T) {
				err := readFailed(status, tc.cause)
				publish := sns.MapNetForTest(h.back, mq.OpPublish, err, true)
				if mq.CodeOf(publish) != tc.code || !mq.IsAmbiguous(publish) {
					t.Errorf("publication = %v (code %v, ambiguous %v), want an ambiguous %v",
						publish, mq.CodeOf(publish), mq.IsAmbiguous(publish), tc.code)
				}
				admin := sns.MapForTest(h.back, mq.OpAdmin, err)
				if mq.CodeOf(admin) != tc.code || mq.IsRetryable(admin) != tc.retryable {
					t.Errorf("administrative call = %v (code %v, retryable %v), want %v, retryable %v",
						admin, mq.CodeOf(admin), mq.IsRetryable(admin), tc.code, tc.retryable)
				}
			})
		}
	}
}

// sdkTimeout is the shape the AWS SDK gives a request whose deadline passed
// after it was sent: an operation error whose chain ends in
// context.DeadlineExceeded.
func sdkTimeout(op string) error {
	return &smithy.OperationError{
		ServiceID: "SNS", OperationName: op,
		Err: fmt.Errorf("request send failed: %w", context.DeadlineExceeded),
	}
}

// TestASentPublishThatTimedOutIsAmbiguous is the timeout the SDK reports after
// the request left the socket. Its chain ends in context.DeadlineExceeded,
// which carries a portable code of its own, and the sink used to return it as
// a definite deadline: on a fan-out an accepted publication is already on its
// way to every subscribed queue, and a caller that retried duplicated it in
// each of them.
func TestASentPublishThatTimedOutIsAmbiguous(t *testing.T) {
	h := open(t)
	tp := topic(t, "sent-timeout")
	h.provision(tp, "a")

	h.sns.Fault(snsfake.Fault{Op: "Publish", Err: sdkTimeout("Publish"), Count: 1})
	err := h.client.Publish(t.Context(), tp, &mq.Message{Body: []byte("maybe")})
	if err == nil {
		t.Fatal("the publication succeeded although its round trip timed out")
	}
	if !mq.IsAmbiguous(err) || mq.IsRetryable(err) {
		t.Fatalf("a publication that timed out after it was sent = %v (ambiguous %v, retryable %v), want ambiguous and not retryable",
			err, mq.IsAmbiguous(err), mq.IsRetryable(err))
	}
}

// TestASentBatchThatTimedOutIsAmbiguous is the same rule for a chunk whose
// whole PublishBatch timed out after it was sent.
func TestASentBatchThatTimedOutIsAmbiguous(t *testing.T) {
	h := open(t)
	tp := topic(t, "sent-timeout-batch")
	h.provision(tp, "a")
	p, err := h.client.Publisher(t.Context(), mq.PublisherConfig{Topic: tp})
	if err != nil {
		t.Fatalf("Publisher: %v", err)
	}
	defer func() { _ = p.Close() }()

	h.sns.Fault(snsfake.Fault{Op: "PublishBatch", Err: sdkTimeout("PublishBatch"), Count: 1})
	// Every entry shares the one outcome, so the batch answer may collapse to
	// it; either shape must say the outcome is unknown.
	err = p.PublishBatch(t.Context(), []*mq.Message{{Body: []byte("a")}, {Body: []byte("b")}})
	if err == nil {
		t.Fatal("the batch succeeded although its round trip timed out")
	}
	if !mq.IsAmbiguous(err) || mq.IsRetryable(err) {
		t.Fatalf("a chunk that timed out after it was sent = %v, want ambiguous and not retryable", err)
	}
}

// TestAPublishWhoseContextWasDoneBeforeTheSendIsDefinite is the other side: a
// context that ended before the request was made means nothing was sent, so
// the failure is definite and not ambiguous.
func TestAPublishWhoseContextWasDoneBeforeTheSendIsDefinite(t *testing.T) {
	h := open(t)
	tp := topic(t, "done-before-send")
	h.provision(tp, "a")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := h.client.Publish(ctx, tp, &mq.Message{Body: []byte("never")})
	if err == nil {
		t.Fatal("a publication on a cancelled context succeeded")
	}
	if mq.IsAmbiguous(err) {
		t.Fatalf("a publication whose context ended before the send = %v, and it is marked ambiguous", err)
	}
}

// TestErrorMappingTable holds every row of the rule table for the SNS
// half to its code and its retryability.
//
// Driving each one through a real request would need a fault per row and would
// still not reach the rows whose operation nothing in the suite performs,
// which is why the mapper is fed the error directly (the same reason
// `drivers/sqs` exports MapForTest). What the table must never do is throw the
// native error away, which the last assertion in each row checks.
func TestErrorMappingTable(t *testing.T) {
	h := open(t)
	for _, tc := range []struct {
		name      string
		op        string
		err       error
		code      mq.ErrorCode
		retryable bool
	}{
		{"topic that names nothing", mq.OpPublish, &snstypes.NotFoundException{Message: aws.String("no topic")}, mq.CodeNotFound, false},
		{"resource not found", mq.OpAdmin, &snstypes.ResourceNotFoundException{}, mq.CodeNotFound, false},
		{"authorization", mq.OpPublish, &snstypes.AuthorizationErrorException{}, mq.CodeForbidden, false},
		{"invalid security", mq.OpPublish, &snstypes.InvalidSecurityException{}, mq.CodeUnauthorized, false},
		{"invalid parameter", mq.OpPublish, &snstypes.InvalidParameterException{}, mq.CodeInvalidArgument, false},
		{"invalid parameter value", mq.OpPublish, &snstypes.InvalidParameterValueException{}, mq.CodeInvalidArgument, false},
		{"duplicate batch ids", mq.OpPublish, &snstypes.BatchEntryIdsNotDistinctException{}, mq.CodeInvalidArgument, false},
		{"empty batch", mq.OpPublish, &snstypes.EmptyBatchRequestException{}, mq.CodeInvalidArgument, false},
		{"too many batch entries", mq.OpPublish, &snstypes.TooManyEntriesInBatchRequestException{}, mq.CodeInvalidArgument, false},
		{"batch too long", mq.OpPublish, &snstypes.BatchRequestTooLongException{}, mq.CodeMessageTooLarge, false},
		{"subscription limit", mq.OpAdmin, &snstypes.SubscriptionLimitExceededException{}, mq.CodeResourceExhausted, false},
		{"topic limit", mq.OpAdmin, &snstypes.TopicLimitExceededException{}, mq.CodeResourceExhausted, false},
		{"filter policy limit", mq.OpAdmin, &snstypes.FilterPolicyLimitExceededException{}, mq.CodeResourceExhausted, false},
		{"concurrent access", mq.OpAdmin, &snstypes.ConcurrentAccessException{}, mq.CodeConflict, false},
		{"invalid state", mq.OpAdmin, &snstypes.InvalidStateException{}, mq.CodeConflict, false},
		{"kms disabled", mq.OpPublish, &snstypes.KMSDisabledException{}, mq.CodeUnavailable, false},
		{"kms not found", mq.OpPublish, &snstypes.KMSNotFoundException{}, mq.CodeUnavailable, false},
		// A throttled KMS key is a throttle that a retry can get past, and
		// definite even on a publication, like the rest of the KMS family.
		{"kms throttling on a publish", mq.OpPublish, &snstypes.KMSThrottlingException{}, mq.CodeThrottled, true},
		{"kms throttling on an admin call", mq.OpAdmin, &snstypes.KMSThrottlingException{}, mq.CodeThrottled, true},
		{"endpoint disabled", mq.OpPublish, &snstypes.EndpointDisabledException{}, mq.CodeUnavailable, false},
		{"throttled on an admin call", mq.OpAdmin, &snstypes.ThrottledException{}, mq.CodeThrottled, true},
		{"internal error on an admin call", mq.OpAdmin, &snstypes.InternalErrorException{}, mq.CodeUnavailable, true},
		{"smithy throttling code", mq.OpAdmin, &smithy.GenericAPIError{Code: "ThrottlingException"}, mq.CodeThrottled, true},
		{"smithy service unavailable", mq.OpAdmin, &smithy.GenericAPIError{Code: "ServiceUnavailable"}, mq.CodeUnavailable, true},
		{"smithy access denied", mq.OpPublish, &smithy.GenericAPIError{Code: "AccessDenied"}, mq.CodeForbidden, false},
		// A server error the SDK could not decode: a gateway's page, or no
		// body. It is a server failure like InternalError; on a publication
		// it is ambiguous too, which sdkretry_test.go holds. A status the
		// SDK does not retry is left alone.
		{"undecoded 502 on an admin call", mq.OpAdmin, undecoded(http.StatusBadGateway), mq.CodeUnavailable, true},
		{"undecoded 503 on an admin call", mq.OpAdmin, undecoded(http.StatusServiceUnavailable), mq.CodeUnavailable, true},
		{"undecoded 200 on an admin call", mq.OpAdmin, undecoded(http.StatusOK), mq.CodeUnavailable, true},
		{"undecoded 403 is not a server failure", mq.OpAdmin, undecoded(http.StatusForbidden), mq.CodeUnknown, false},
		{"undecoded 501 is not a server failure", mq.OpAdmin, undecoded(http.StatusNotImplemented), mq.CodeUnknown, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := sns.MapForTest(h.back, tc.op, tc.err)
			if code := mq.CodeOf(got); code != tc.code {
				t.Errorf("code = %v, want %v (%v)", code, tc.code, got)
			}
			if r := mq.IsRetryable(got); r != tc.retryable {
				t.Errorf("retryable = %v, want %v (%v)", r, tc.retryable, got)
			}
			if !errors.Is(got, tc.err) {
				t.Errorf("the mapping lost the native error: errors.Is does not reach %T", tc.err)
			}
		})
	}
}

// TestAThrottledPublicationIsAmbiguous is the one rule whose answer depends on
// the OPERATION rather than on the error.
//
// The service answers after it has read the request, so a publication that was
// throttled may or may not have been accepted — and on a fan-out an accepted
// one is already on its way to every subscribed queue. Reporting it as a
// definite failure would make N duplicates look like a loss; reporting it as
// ambiguous on a read would make a harmless retry look dangerous.
func TestAThrottledPublicationIsAmbiguous(t *testing.T) {
	h := open(t)
	publish := sns.MapForTest(h.back, mq.OpPublish, &snstypes.ThrottledException{})
	if !mq.IsAmbiguous(publish) {
		t.Errorf("a throttled publication is not ambiguous: %v", publish)
	}
	admin := sns.MapForTest(h.back, mq.OpAdmin, &snstypes.ThrottledException{})
	if mq.IsAmbiguous(admin) {
		t.Errorf("a throttled administrative call is ambiguous: %v", admin)
	}
	if !mq.IsRetryable(admin) {
		t.Errorf("a throttled administrative call is not retryable: %v", admin)
	}
}

// TestATransportFailureAfterTheWriteIsAmbiguous is the distinction that no
// native error type can make.
//
// The same net.Error is a clean refusal before the request left the socket and
// an ambiguous outcome after it. driverkit.ClassifyNet is what makes the call,
// and the flag is a parameter rather than a guess because every call site
// knows which it is.
func TestATransportFailureAfterTheWriteIsAmbiguous(t *testing.T) {
	h := open(t)
	for _, err := range []error{
		io.ErrUnexpectedEOF,
		&net.OpError{Op: "read", Err: errors.New("connection reset by peer")},
	} {
		before := sns.MapNetForTest(h.back, mq.OpPublish, err, false)
		after := sns.MapNetForTest(h.back, mq.OpPublish, err, true)
		if mq.IsAmbiguous(before) {
			t.Errorf("%v before the write is ambiguous: %v", err, before)
		}
		if !mq.IsAmbiguous(after) {
			t.Errorf("%v after the write is NOT ambiguous: %v", err, after)
		}
	}
}

// TestAFailedBatchEntryCarriesTheServicesOwnCodeAndFault holds the per-entry
// translation, which cannot go through the rule table at all: a batch response
// reports a code string and a sender-fault flag rather than a typed error.
//
// The shape that matters is the fault flag. SenderFault false means the
// SERVICE failed, which is retryable; true means the request was wrong, which
// is not. Reading them the same way would make a driver retry a malformed
// entry for ever, or give up on a transient failure.
func TestAFailedBatchEntryCarriesTheServicesOwnCodeAndFault(t *testing.T) {
	for _, tc := range []struct {
		code        string
		senderFault bool
		want        mq.ErrorCode
		retryable   bool
	}{
		{"InternalError", false, mq.CodeUnavailable, true},
		{"ServiceUnavailable", false, mq.CodeUnavailable, true},
		{"Throttled", false, mq.CodeThrottled, true},
		{"KMSThrottling", true, mq.CodeThrottled, true},
		{"InvalidParameter", true, mq.CodeInvalidArgument, false},
		{"BatchRequestTooLong", true, mq.CodeMessageTooLarge, false},
		{"NotFound", true, mq.CodeNotFound, false},
		{"AuthorizationError", true, mq.CodeForbidden, false},
		// A code nobody anticipated falls back to the fault flag, which is
		// the only thing the service said that a driver can act on.
		{"SomethingNew", true, mq.CodeInvalidArgument, false},
		{"SomethingNew", false, mq.CodeUnavailable, true},
	} {
		got := sns.BatchEntryErrorForTest(mq.OpPublish, "t", tc.code, "why", tc.senderFault)
		if code := mq.CodeOf(got); code != tc.want {
			t.Errorf("entry code %q (senderFault %v) mapped to %v, want %v", tc.code, tc.senderFault, code, tc.want)
		}
		if r := mq.IsRetryable(got); r != tc.retryable {
			t.Errorf("entry code %q (senderFault %v) is retryable=%v, want %v", tc.code, tc.senderFault, r, tc.retryable)
		}
		var api smithy.APIError
		if !errors.As(got, &api) {
			t.Errorf("entry code %q does not reach the service's own code through smithy.APIError", tc.code)
			continue
		}
		if api.ErrorCode() != tc.code {
			t.Errorf("the entry error reports the code %q, want the service's %q", api.ErrorCode(), tc.code)
		}
	}
}

// TestCollapseAlignsWithTheInput is the batch answer, which is the whole
// contract a partial result rests on.
func TestCollapseAlignsWithTheInput(t *testing.T) {
	boom := errors.New("boom")
	other := errors.New("other")
	if got := sns.CollapseForTest([]error{nil, nil}); got != nil {
		t.Errorf("a batch every entry of which succeeded reported %v", got)
	}
	if got := sns.CollapseForTest([]error{boom, boom}); !errors.Is(got, boom) {
		t.Errorf("a batch every entry of which failed reported %v, want the single error", got)
	}
	got := sns.CollapseForTest([]error{nil, boom, nil, other})
	var batch *mq.BatchError
	if !errors.As(got, &batch) {
		t.Fatalf("a partial batch reported %v, want a *mq.BatchError", got)
	}
	if len(batch.Errs) != 4 {
		t.Fatalf("the batch error carries %d results for 4 entries", len(batch.Errs))
	}
	if batch.Errs[0] != nil || batch.Errs[2] != nil {
		t.Errorf("a succeeding entry carries an error")
	}
	if !errors.Is(batch.Errs[1], boom) || !errors.Is(batch.Errs[3], other) {
		t.Errorf("the failures are not at their own indexes: %v", batch.Errs)
	}
}

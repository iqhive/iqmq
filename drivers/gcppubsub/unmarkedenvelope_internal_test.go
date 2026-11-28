package gcppubsub

import (
	"testing"

	mq "github.com/iqhive/iqmq"
	"github.com/iqhive/iqmq/drivers/gcppubsub/internal/psapi"
)

// TestAPortableEnvelopeReaderKeepsAnUnmarkedEnvelopesMetadata: under
// MetadataPortableEnvelope every body is an envelope and is unwrapped,
// marked or not, and the envelope carries the message's whole metadata. The
// attributes were still read for a body without the iqmq-env marker, so the
// unwrapped identifier and typed properties were overwritten with the
// attributes' (absent, so empty) and every attribute was added as a header
// beside the envelope's. Such a body is what the core's dead-letter route
// writes for a NativeStrict consumer that was handed an envelope: the copy
// goes out NativeStrict, the envelope as its body and the provenance as
// attributes, with no marker. drivers/sqs reads it as the envelope alone.
func TestAPortableEnvelopeReaderKeepsAnUnmarkedEnvelopesMetadata(t *testing.T) {
	cfg := Config{ProjectID: "p"}
	producer := mustEncoder(t, cfg, mq.MetadataPortableEnvelope)
	orig := &mq.Message{
		Topic: "orders", Key: []byte("k1"), ID: "id-1", Body: []byte("payload"),
		Properties: mq.Properties{ContentType: "application/json", CorrelationID: "corr-1"},
	}
	orig.Headers.Add("tenant", []byte("acme"))
	out, err := producer.encode(orig, nil)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	// A NativeStrict consumer is handed the envelope as its body, and the
	// core's route publishes that NativeStrict, with its provenance.
	strict := mustEncoder(t, cfg, mq.MetadataNativeStrict)
	var delivered mq.Message
	if err := strict.decode(&psapi.Incoming{
		Data: out.Out.Data, Attributes: out.Out.Attributes,
		OrderingKey: out.Out.OrderingKey,
	}, "orders", &delivered); err != nil {
		t.Fatalf("NativeStrict decode: %v", err)
	}
	route := mq.Message{Topic: delivered.Topic, Key: delivered.Key, Body: delivered.Body}
	route.Headers.Add(mq.HeaderOriginTopic, []byte("orders"))
	route.Headers.Add(mq.HeaderOriginSubscription, []byte("workers"))
	copied, err := strict.encode(&route, nil)
	if err != nil {
		t.Fatalf("encode the route's copy: %v", err)
	}
	if copied.Out.Attributes[attrEnvelope] != "" {
		t.Fatalf("the route's copy is marked; the premise does not hold")
	}

	reader := mustEncoder(t, cfg, mq.MetadataPortableEnvelope)
	var got mq.Message
	if err := reader.decode(&psapi.Incoming{
		Data: copied.Out.Data, Attributes: copied.Out.Attributes,
		OrderingKey: copied.Out.OrderingKey,
	}, "orders-dlq", &got); err != nil {
		t.Fatalf("PortableEnvelope decode: %v", err)
	}
	if string(got.Body) != "payload" || got.Topic != "orders-dlq" {
		t.Fatalf("decoded body %q on topic %q, want the envelope's payload on orders-dlq", got.Body, got.Topic)
	}
	if got.ID != "id-1" || got.Properties.ContentType != "application/json" || got.Properties.CorrelationID != "corr-1" ||
		string(got.Key) != "k1" {
		t.Errorf("the unwrapped envelope's metadata was overwritten by the attributes: ID %q, key %q, ContentType %q, "+
			"CorrelationID %q; want id-1, k1, application/json, corr-1", got.ID, got.Key, got.Properties.ContentType,
			got.Properties.CorrelationID)
	}
	if v, _ := got.Headers.Get("tenant"); got.Headers.Len() != 1 || string(v) != "acme" {
		var keys []string
		for k := range got.Headers.All() {
			keys = append(keys, k)
		}
		t.Errorf("headers %q, want the envelope's one, tenant", keys)
	}
}

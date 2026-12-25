package kafkago

import (
	"slices"
	"testing"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// FuzzSubscribes holds the reader of a member's metadata to franz-go's, which
// checks every length as well: for any bytes both find the same topics, or
// neither can read them. A member can send any bytes, and kafka-go's own decoder
// ended the process over some of them.
func FuzzSubscribes(f *testing.F) {
	joined := func(version int16, topics ...string) []byte {
		m := kmsg.NewConsumerMemberMetadata()
		m.Version, m.Topics = version, topics
		return m.AppendTo(nil)
	}
	f.Add(joined(0), "orders")
	f.Add(joined(0, "orders"), "orders")
	f.Add(joined(1, "orders", "payments"), "payments")
	f.Add(joined(1, "payments", "orders"), "payments")
	f.Add(joined(3, "orders", "payments"), "pay")
	f.Add([]byte(nil), "")
	f.Add([]byte("\x00\x00\x00\x00\x00"), "")                        // shorter than its fixed part
	f.Add([]byte("\x00\x00\x00\x00\x00\x02\x00\x01a"), "a")          // two topics, and one is there
	f.Add([]byte("\x00\x00\x00\x00\x00\x02\x00\x01a\x00\x02b"), "a") // the second is cut short
	f.Add([]byte("\x00\x00\x00\x00\x00\x02\x00\x01a\xff\xff"), "a")  // the second has no length
	f.Add([]byte("\x00\x00\xff\xff\xff\xff\x00\x01a"), "a")          // no array of topics
	f.Add([]byte(`{"host":"registry","port":8081,"version":1}`), "host")
	f.Fuzz(func(t *testing.T, metadata []byte, topic string) {
		r := kbin.Reader{Src: metadata}
		r.Int16()
		var topics []string
		for left := r.Int32(); left > 0 && r.Ok(); left-- {
			topics = append(topics, r.String())
		}
		if got, want := subscribes(metadata, topic), r.Ok() && slices.Contains(topics, topic); got != want {
			t.Errorf("subscribes(%q, %q) = %v, want %v: the topics are %q, read whole: %v", metadata, topic, got, want, topics, r.Ok())
		}
	})
}

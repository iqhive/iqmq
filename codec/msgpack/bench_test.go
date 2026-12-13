package msgpack_test

import (
	"strings"
	"testing"

	"github.com/iqhive/iqmq/codec"
	iqmsgpack "github.com/iqhive/iqmq/codec/msgpack"
)

// BenchmarkCodec is layer 1 with the codec kind as a path segment:
//
//	BenchmarkCodec/msgpack/{Marshal,AppendMarshal,Unmarshal,Validate}/{64B,1KiB,64KiB}
//
// Validate is a row of its own because it is work this codec does that the
// library does not, and the requirement is only affordable if it is cheap.
func BenchmarkCodec(b *testing.B) {
	c := iqmsgpack.New()
	a := c.(codec.Appender)
	sizes := []struct {
		name string
		n    int
	}{{"64B", 64}, {"1KiB", 1024}, {"64KiB", 64 << 10}}
	b.Run("msgpack", func(b *testing.B) {
		for _, s := range sizes {
			v := &order{ID: strings.Repeat("x", s.n), Qty: 7, Tags: []string{"a", "b"}, Meta: map[string]string{"k": "v"}}
			body, err := c.Marshal(v)
			if err != nil {
				b.Fatal(err)
			}
			b.Run("Marshal/"+s.name, func(b *testing.B) {
				b.SetBytes(int64(len(body)))
				b.ReportAllocs()
				for b.Loop() {
					if _, err := c.Marshal(v); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("AppendMarshal/"+s.name, func(b *testing.B) {
				buf := make([]byte, 0, len(body))
				b.SetBytes(int64(len(body)))
				b.ReportAllocs()
				for b.Loop() {
					out, err := a.AppendMarshal(buf[:0], v)
					if err != nil {
						b.Fatal(err)
					}
					buf = out
				}
			})
			b.Run("Unmarshal/"+s.name, func(b *testing.B) {
				var into order
				b.SetBytes(int64(len(body)))
				b.ReportAllocs()
				for b.Loop() {
					if err := c.Unmarshal(body, &into); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("Validate/"+s.name, func(b *testing.B) {
				cfg := iqmsgpack.Config{}
				b.SetBytes(int64(len(body)))
				b.ReportAllocs()
				for b.Loop() {
					if err := iqmsgpack.Validate(body, cfg); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	})
}

// BenchmarkUnmarshalTargets is what the search of a target for values its
// interfaces hold costs: nothing to speak of for a type that reaches no
// interface (order), one walk for one that does (envelope), and a stand-in for
// each held value when such a target is used again.
func BenchmarkUnmarshalTargets(b *testing.B) {
	c := iqmsgpack.New()
	plain, err := c.Marshal(&order{ID: "a", Qty: 7, Tags: []string{"a", "b"}, Meta: map[string]string{"k": "v"}})
	if err != nil {
		b.Fatal(err)
	}
	held, err := c.Marshal(&envelope{Kind: "k", Meta: []byte("payload"), List: []any{"a", int8(1)}})
	if err != nil {
		b.Fatal(err)
	}
	run := func(name string, body []byte, target func() any) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := c.Unmarshal(body, target()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	var o order
	run("no-interface/fresh", plain, func() any { return new(order) })
	run("no-interface/reused", plain, func() any { return &o })
	var e envelope
	run("interface/fresh", held, func() any { return new(envelope) })
	run("interface/reused", held, func() any { return &e })
}

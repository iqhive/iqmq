package msgpack_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	mp "github.com/vmihailenco/msgpack/v5"

	"github.com/iqhive/iqmq/codec"
	"github.com/iqhive/iqmq/codec/codectest"
	iqmsgpack "github.com/iqhive/iqmq/codec/msgpack"
	"github.com/iqhive/iqmq/internal/errcode"
)

type order struct {
	ID   string            `msgpack:"id"`
	Qty  int               `msgpack:"qty"`
	Tags []string          `msgpack:"tags"`
	Meta map[string]string `msgpack:"meta"`
}

func TestContract(t *testing.T) {
	want := order{
		ID:   "a",
		Qty:  2,
		Tags: []string{"x", "y"},
		Meta: map[string]string{"z": "1", "a": "2"},
	}
	codectest.Suite{
		Codec:       iqmsgpack.New(),
		ContentType: iqmsgpack.ContentType,
		Cases: []codectest.Case{
			{
				Name:      "order",
				Value:     &want,
				NewTarget: func() any { return new(order) },
				Check: func(target any) error {
					got := target.(*order)
					if got.ID != want.ID || got.Qty != want.Qty ||
						strings.Join(got.Tags, ",") != "x,y" ||
						got.Meta["a"] != "2" || got.Meta["z"] != "1" {
						return errors.New("round trip lost a field: " + got.ID + "/" + strconv.Itoa(got.Qty))
					}
					return nil
				},
			},
			{
				Name:      "nil",
				Value:     nil,
				NewTarget: func() any { return new(any) },
				Check: func(target any) error {
					if v := *target.(*any); v != nil {
						return errors.New("nil decoded as non-nil")
					}
					return nil
				},
				Wire: []byte{0xc0},
			},
			{
				Name:      "bytes",
				Value:     []byte{1, 2, 3},
				NewTarget: func() any { return new([]byte) },
				Check: func(target any) error {
					if !bytes.Equal(*target.(*[]byte), []byte{1, 2, 3}) {
						return errors.New("round trip lost the bytes")
					}
					return nil
				},
				Wire: []byte{0xc4, 0x03, 1, 2, 3},
			},
		},
		Unencodable: []any{make(chan int), func() {}},
		Corrupt: [][]byte{
			{},
			{0xc1},                         // the reserved header byte
			{0xdd, 0xff, 0xff, 0xff, 0xff}, // array32 of 4,294,967,295
			{0xdf, 0xff, 0xff, 0xff, 0xff}, // map32 of 4,294,967,295
			{0xc6, 0xff, 0xff, 0xff, 0xff}, // bin32 of 4 GiB
			{0xdb, 0x7f, 0xff, 0xff, 0xff}, // str32 of 2 GiB
			{0xa5, 'h', 'i'},               // fixstr with a truncated payload
			{0x91},                         // fixarray with no element
			{0xc0, 0xc0},                   // a second body after the first
		},
	}.Run(t)
}

// hostile are the bodies that made the library allocate. Each is at most five
// bytes.
var hostile = []struct {
	name string
	body []byte
}{
	{"array32/4G", []byte{0xdd, 0xff, 0xff, 0xff, 0xff}},
	{"map32/4G", []byte{0xdf, 0xff, 0xff, 0xff, 0xff}},
	{"bin32/4GiB", []byte{0xc6, 0xff, 0xff, 0xff, 0xff}},
	{"str32/2GiB", []byte{0xdb, 0x7f, 0xff, 0xff, 0xff}},
	{"array16/64K", []byte{0xdc, 0xff, 0xff}},
	{"map16/64K", []byte{0xde, 0xff, 0xff}},
	{"nested array32", []byte{0x91, 0xdd, 0xff, 0xff, 0xff, 0xff}},
}

// TestHostileCountIsRefusedAtTheHeader is the specification's "decoders enforce size and
// count limits before allocation" for MessagePack, which is the format where
// it is not a formality.
//
// The check is the validator's `pending > remaining` rule: every value costs
// at least one byte, so a container claiming more elements than the input can
// hold is refused at the header. Measured, on
// github.com/vmihailenco/msgpack/v5 v5.4.1, with the validator removed:
// `dd ff ff ff ff` allocated 64 GiB before returning EOF, and the map32 of the
// same shape ended the process with `signal: killed`.
//
// TestTheLibraryStillAllocatesFromAnUnvalidatedCount is the other half — it
// shows the library doing it, at a size that is safe to run — so that a
// library upgrade making the validator redundant is visible instead of
// leaving a check that cannot fail.
func TestHostileCountIsRefusedAtTheHeader(t *testing.T) {
	c := iqmsgpack.New()
	for _, h := range hostile {
		t.Run(h.name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			var v any
			err := c.Unmarshal(h.body, &v)
			runtime.ReadMemStats(&after)

			var de *codec.DecodeError
			if !errors.As(err, &de) {
				t.Fatalf("Unmarshal(%x) = %v, want a *codec.DecodeError", h.body, err)
			}
			if !reasonIs(err, iqmsgpack.ErrMalformed) {
				t.Fatalf("Unmarshal(%x) = %v, want ErrMalformed", h.body, err)
			}
			// A %d-byte body must not have cost a measurable allocation. The
			// bound is generous (1 MiB) because the runtime allocates for its
			// own reasons; the defect it excludes is measured in gigabytes.
			if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
				t.Fatalf("a %d-byte body allocated %d bytes: the count was not refused at the header",
					len(h.body), grew)
			}
			if v != nil {
				t.Fatalf("the decoder ran anyway: target holds %#v", v)
			}
		})
	}
}

// TestTheLibraryStillAllocatesFromAnUnvalidatedCount is the reason the
// validator exists, kept as a running test at a size that cannot hurt the
// host: an array16 claiming 65,535 elements from a three-byte body.
//
// If a future version of github.com/vmihailenco/msgpack/v5 stops allocating
// from a count the input cannot justify, this test fails and the package
// comment's claim has to be rewritten. That is the point: the alternative is a
// validator nobody can tell is still needed.
func TestTheLibraryStillAllocatesFromAnUnvalidatedCount(t *testing.T) {
	body := []byte{0xdc, 0xff, 0xff} // array16, 65,535 elements, no payload
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	var v any
	err := mp.Unmarshal(body, &v)
	runtime.ReadMemStats(&after)
	grew := after.TotalAlloc - before.TotalAlloc
	t.Logf("library: %d-byte body, err=%v, allocated %d bytes", len(body), err, grew)
	if err == nil {
		t.Fatal("the library accepted a 3-byte body claiming 65,535 elements")
	}
	// 65,535 interface values is about 1 MiB; anything of that order proves
	// the allocation happened before the count was checked.
	if grew < 512<<10 {
		t.Fatalf("the library allocated only %d bytes from a count of 65,535, so it now checks the count "+
			"against the input and codec/msgpack's validator may be redundant; re-read the package comment", grew)
	}
}

// TestLimitsAreCheckedBeforeTheDecoder covers the other three limits with
// bodies that are VALID and would decode cleanly if the limit permitted them,
// so what the test observes is each limit and not a malformed body.
func TestLimitsAreCheckedBeforeTheDecoder(t *testing.T) {
	// A 4 KiB string body.
	big, err := iqmsgpack.New().Marshal(strings.Repeat("x", 4096))
	if err != nil {
		t.Fatal(err)
	}
	var s string
	if err := iqmsgpack.NewWithConfig(iqmsgpack.Config{MaxBytes: 1024}).Unmarshal(big, &s); err != iqmsgpack.ErrTooLarge { //nolint:errorlint // identity, see reasonIs
		t.Fatalf("a %d-byte body at MaxBytes=1024 = %v, want ErrTooLarge", len(big), err)
	}
	if s != "" {
		t.Fatal("the decoder ran anyway")
	}
	if err := iqmsgpack.NewWithConfig(iqmsgpack.Config{MaxBytes: 8192}).Unmarshal(big, &s); err != nil || len(s) != 4096 {
		t.Fatalf("the same body at MaxBytes=8192 = %d bytes, %v", len(s), err)
	}

	// 64 elements in one array.
	list := make([]int, 64)
	body, err := iqmsgpack.New().Marshal(list)
	if err != nil {
		t.Fatal(err)
	}
	var got []int
	if err := iqmsgpack.NewWithConfig(iqmsgpack.Config{MaxElements: 8}).Unmarshal(body, &got); err != iqmsgpack.ErrTooManyElements { //nolint:errorlint // identity, see reasonIs
		t.Fatalf("65 values at MaxElements=8 = %v, want ErrTooManyElements", err)
	}
	if got != nil {
		t.Fatal("the decoder ran anyway")
	}
	if err := iqmsgpack.NewWithConfig(iqmsgpack.Config{MaxElements: 128}).Unmarshal(body, &got); err != nil || len(got) != 64 {
		t.Fatalf("the same body at MaxElements=128 = %d values, %v", len(got), err)
	}

	// 40 levels of nesting.
	deep := make([]byte, 0, 41)
	for range 40 {
		deep = append(deep, 0x91)
	}
	deep = append(deep, 0xc0)
	var any1 any
	if err := iqmsgpack.NewWithConfig(iqmsgpack.Config{MaxDepth: 8}).Unmarshal(deep, &any1); err != iqmsgpack.ErrTooDeep { //nolint:errorlint // identity, see reasonIs
		t.Fatalf("40 levels at MaxDepth=8 = %v, want ErrTooDeep", err)
	}
	if err := iqmsgpack.NewWithConfig(iqmsgpack.Config{MaxDepth: 64}).Unmarshal(deep, &any1); err != nil {
		t.Fatalf("the same body at MaxDepth=64: %v", err)
	}

	// The three count limits are MessageTooLarge and not corrupt-message: a
	// body the codec declines to decode is a different fact from one it
	// cannot.
	for _, e := range []error{iqmsgpack.ErrTooLarge, iqmsgpack.ErrTooManyElements, iqmsgpack.ErrTooDeep} {
		if code := errcode.CodeOf(e); code != errcode.MessageTooLarge {
			t.Fatalf("%v carries %v, want MessageTooLarge: a limit is not corruption", e, code)
		}
	}
}

// TestValidateIsIterative pins the property that makes the depth check safe:
// the validator does not recurse, so a body nested a million levels deep is
// refused rather than exhausting the stack while the depth limit is being
// applied.
func TestValidateIsIterative(t *testing.T) {
	deep := make([]byte, 1<<20)
	for i := range deep {
		deep[i] = 0x91 // fixarray of 1
	}
	if err := iqmsgpack.Validate(deep, iqmsgpack.Config{MaxDepth: -1, MaxElements: -1}); err != iqmsgpack.ErrMalformed { //nolint:errorlint // identity, see reasonIs
		// The body is truncated (a million opens and no leaf), so ErrMalformed
		// is the right answer; what matters is that it is AN ANSWER.
		t.Fatalf("Validate of a 1 Mi-level nesting = %v, want ErrMalformed", err)
	}
}

func TestDeterministicMapOrder(t *testing.T) {
	c := iqmsgpack.New()
	m := map[string]any{"z": 1, "a": 2, "m": 3, "b": 4, "y": 5, "c": 6}
	first, err := c.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	for range 64 {
		again, err := c.Marshal(m)
		if err != nil || !bytes.Equal(first, again) {
			t.Fatalf("map encoding is not deterministic: %x vs %x (%v)", first, again, err)
		}
	}
	// The keys really are sorted, not merely stable.
	if i, j := bytes.IndexByte(first, 'a'), bytes.IndexByte(first, 'z'); i > j {
		t.Fatalf("map keys are not sorted: %x", first)
	}
}

func TestTypedShape(t *testing.T) {
	c := iqmsgpack.Typed[order]()
	b, err := c.Encode(order{ID: "x", Qty: 1})
	if err != nil {
		t.Fatal(err)
	}
	v, err := c.Decode(b)
	if err != nil || v.ID != "x" || v.Qty != 1 {
		t.Fatalf("Decode = %+v, %v", v, err)
	}
	pc := iqmsgpack.Typed[*order]()
	pb, err := pc.Encode(&order{ID: "y"})
	if err != nil {
		t.Fatalf("Encode through a pointer T: %v", err)
	}
	pv, err := pc.Decode(pb)
	if err != nil || pv == nil || pv.ID != "y" {
		t.Fatalf("Decode through a pointer T = %+v, %v", pv, err)
	}
}

// TestANilPointerRoundTripsAsNil is the reported defect: Typed[*T].Encode(nil)
// writes MessagePack nil (c0), and Decode handed the library the *T that
// codec.Target had already allocated, so the nil came back as a pointer to a
// zero value. The JSON kinds decode the same nil pointer to nil.
func TestANilPointerRoundTripsAsNil(t *testing.T) {
	pc := iqmsgpack.Typed[*order]()
	b, err := pc.Encode(nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pc.Decode(b)
	if err != nil {
		t.Fatalf("Decode(%x): %v", b, err)
	}
	if got != nil {
		t.Fatalf("Typed[*T]: Decode(Encode(nil)) = %+v (body %x), want nil", got, b)
	}
	pp := iqmsgpack.Typed[**order]()
	inner := &order{ID: "z"}
	b, err = pp.Encode(&inner)
	if err != nil {
		t.Fatal(err)
	}
	gotpp, err := pp.Decode(b)
	if err != nil || gotpp == nil || *gotpp == nil || (*gotpp).ID != "z" {
		t.Fatalf("Typed[**T]: Decode(Encode(&&{ID:z})) = %v, %v", gotpp, err)
	}
	// A *T that holds a value is set to nil by a nil body, as encoding/json
	// does with null, and a value decodes into the T it points at.
	c := iqmsgpack.New()
	p := &order{ID: "old"}
	if err := c.Unmarshal(b, &p); err != nil || p == nil || p.ID != "z" {
		t.Fatalf("Unmarshal into a *T holding a value = %+v, %v, want {ID:z}", p, err)
	}
	if err := c.Unmarshal([]byte{0xc0}, &p); err != nil || p != nil {
		t.Fatalf("Unmarshal(c0) into a *T holding a value = %+v, %v, want nil", p, err)
	}
}

// TestABadTargetIsReportedBeforeTheBody: a target that is not a non-nil
// pointer is the caller's error (codec.ErrNilTarget), whatever the body holds.
// The body was validated first, so a corrupt one with a bad target came back as
// CorruptMessage, a message fault, and a handler with a bad target saw its
// corrupt messages dead-lettered.
func TestABadTargetIsReportedBeforeTheBody(t *testing.T) {
	c := iqmsgpack.New()
	var nilPtr *order
	for _, body := range [][]byte{{0xc1}, {0xdc, 0xff, 0xff}} {
		for _, target := range []any{nil, order{}, nilPtr} {
			if err := c.Unmarshal(body, target); err != codec.ErrNilTarget { //nolint:errorlint // identity: see reasonIs
				t.Fatalf("Unmarshal(%x, %#v) = %v, want codec.ErrNilTarget", body, target, err)
			}
		}
	}
}

// TestATargetThatLeadsBackToItselfIsRefused is the reported defect (hunt 9
// mx9-3): vmihailenco/msgpack decodes into what the pointer an interface
// holds points at, so a *any holding its own address, directly or through
// other pointers and interfaces, sent it round for ever and the process died
// of a stack overflow. Such a target is refused with an InvalidArgument error
// before the body is read, and left as it was.
func TestATargetThatLeadsBackToItselfIsRefused(t *testing.T) {
	c := iqmsgpack.New()
	body, err := c.Marshal(int64(7))
	if err != nil {
		t.Fatal(err)
	}
	for name, target := range map[string]func() any{
		"a *any holding itself":       func() any { var x any; x = &x; return &x },
		"two anys holding each other": func() any { var a, b any; a, b = &b, &a; return &a },
		"a *any through a **any":      func() any { var x any; p := &x; x = &p; return &x },
		"a loop of 12 anys": func() any {
			xs := make([]any, 12)
			for i := range xs {
				xs[i] = &xs[(i+1)%len(xs)]
			}
			return &xs[0]
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := c.Unmarshal(body, target()); errcode.CodeOf(err) != errcode.InvalidArgument {
				t.Fatalf("Unmarshal = %v (%v); want InvalidArgument", err, errcode.CodeOf(err))
			}
		})
	}
	t.Run("a chain that ends decodes", func(t *testing.T) {
		var end any
		var x any = &end
		if err := c.Unmarshal(body, &x); err != nil || end != int64(7) {
			t.Fatalf("Unmarshal into a *any holding the address of an empty any = %v, %T %v; want 7", err, end, end)
		}
	})
}

func TestRegister(t *testing.T) {
	r := codec.NewRegistry()
	if err := iqmsgpack.Register(r); err != nil {
		t.Fatal(err)
	}
	for _, ct := range []string{iqmsgpack.ContentType, iqmsgpack.ContentTypeVendor, iqmsgpack.ContentTypeX} {
		if c, err := r.For(ct); err != nil || c.ContentType() != iqmsgpack.ContentType {
			t.Fatalf("For(%q) = %v, %v", ct, c, err)
		}
	}
}

// TestValidateAcceptsEveryHeaderTheEncoderProduces is the validator's
// completeness check: a validator that refused a body its own encoder writes
// would make the codec unable to decode itself, and a table of hand-written
// bodies would not notice.
func TestValidateAcceptsEveryHeaderTheEncoderProduces(t *testing.T) {
	values := make([]any, 0, 40)
	values = append(values,
		nil, true, false, 0, 1, -1, 127, -32, 128, 255, 256, 65535, 65536,
		int64(1)<<40, int64(-1)<<40, 1.5, float32(1.5),
		"", "x", strings.Repeat("s", 40), strings.Repeat("s", 400), strings.Repeat("s", 70000),
		[]byte{},
		[]byte{1},
		make([]byte, 300), make([]byte, 70000),
		[]any{},
		[]any{1, 2, 3},
		make([]any, 40), make([]any, 400),
		map[string]any{},
		map[string]any{"a": 1},
		map[string]any{"a": []any{1, map[string]any{"b": 2}}},
	)
	big := map[string]any{}
	for i := range 40 {
		big["k"+strconv.Itoa(i)] = i
	}
	values = append(values, big)
	c := iqmsgpack.New()
	for i, v := range values {
		body, err := c.Marshal(v)
		if err != nil {
			t.Fatalf("value %d (%T): Marshal: %v", i, v, err)
		}
		if err := iqmsgpack.Validate(body, iqmsgpack.Config{}); err != nil {
			t.Fatalf("value %d (%T): the validator refused its own encoder's output %x: %v", i, v, body, err)
		}
		var into any
		if err := c.Unmarshal(body, &into); err != nil {
			t.Fatalf("value %d (%T): %v", i, v, err)
		}
	}
	// A time.Time exercises the ext family, which is the one header group the
	// encoder reaches only for a special type.
	ext, err := mp.Marshal(map[string]any{"at": mp.RawMessage{0xd6, 0xff, 0, 0, 0, 0}})
	if err != nil {
		t.Fatal(err)
	}
	if err := iqmsgpack.Validate(ext, iqmsgpack.Config{}); err != nil {
		t.Fatalf("the validator refused a fixext4 timestamp %x: %v", ext, err)
	}
}

// TestMapDeterminismStopsAtTheMapTypesTheLibrarySorts pins the limitation the
// package comment states, from both sides.
//
// github.com/vmihailenco/msgpack/v5's SetSortMapKeys documents support for
// map[string]string, map[string]bool and map[string]interface{} and for
// nothing else. So a map[string]int encodes in Go's randomised iteration
// order, and this codec cannot promise a body that is a function of the value
// for one. Asserting the negative is deliberate: a library release that
// widened the support would fail this test and force the doc comment to be
// rewritten, which is the only way a stale limitation gets noticed.
func TestMapDeterminismStopsAtTheMapTypesTheLibrarySorts(t *testing.T) {
	c := iqmsgpack.New()

	// The supported three are stable over many calls.
	supported := []any{
		map[string]string{"z": "1", "a": "2", "m": "3", "b": "4", "y": "5", "c": "6", "d": "7", "e": "8"},
		map[string]bool{"z": true, "a": false, "m": true, "b": false, "y": true, "c": false, "d": true, "e": false},
		map[string]any{"z": 1, "a": 2, "m": 3, "b": 4, "y": 5, "c": 6, "d": 7, "e": 8},
	}
	for _, m := range supported {
		first, err := c.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		for range 200 {
			again, err := c.Marshal(m)
			if err != nil || !bytes.Equal(first, again) {
				t.Fatalf("%T is documented as sorted and is not: %x vs %x (%v)", m, first, again, err)
			}
		}
	}

	// A map type the library does not sort. Sixteen keys have 16! orderings,
	// so 200 identical encodings would not happen by chance.
	unsupported := map[string]int{}
	for i := range 16 {
		unsupported["k"+strconv.Itoa(i)] = i
	}
	seen := map[string]bool{}
	for range 200 {
		b, err := c.Marshal(unsupported)
		if err != nil {
			t.Fatal(err)
		}
		seen[string(b)] = true
	}
	if len(seen) == 1 {
		t.Fatalf("map[string]int encoded identically 200 times, so github.com/vmihailenco/msgpack/v5 now sorts it: "+
			"widen the determinism claim in the package comment (saw %d distinct encodings)", len(seen))
	}
	t.Logf("map[string]int: %d distinct encodings of one value over 200 calls", len(seen))
}

// reasonIs reports whether err is a *codec.DecodeError whose own error IS
// want, by identity.
//
// errors.Is cannot answer this question: *codec.DecodeError.Is matches any
// target carrying the same portable code, so errors.Is(<any corrupt body>,
// ErrMalformed) is TRUE for every corrupt body and an assertion written that
// way passes whatever the codec did. The same holds among this package's three
// MessageTooLarge sentinels, which are compared by identity for the same
// reason.
func reasonIs(err, want error) bool {
	return codec.Reason(err) == want //nolint:errorlint // identity is the question; errors.Is answers a different one
}

// extension returns an ext8 of type 1 whose payload is p.
func extension(p ...byte) []byte { return append([]byte{0xc7, byte(len(p)), 0x01}, p...) }

// map32 returns a map32 header claiming n pairs.
func map32(n uint32) []byte { return binary.BigEndian.AppendUint32([]byte{0xdf}, n) }

// TestAnExtensionIsNotReadAsAMapPastItsLength (hunt 11 cx11-1): decoding into
// a map, vmihailenco/msgpack skips an extension's header and reads its payload
// as the map (Decoder.DecodeMapLen), with the pairs following in the stream
// past the payload's length. The validator walks a payload as opaque bytes, so
// a map header there was allocated from unvalidated: an eight-byte body
// claiming 4,294,967,295 pairs ended the process ("fatal error: out of
// memory") decoding into a map[string]any, and typed maps allocated 80 MiB.
// Unmarshal now refuses that read unless the payload is exactly one valid map.
func TestAnExtensionIsNotReadAsAMapPastItsLength(t *testing.T) {
	fixext8 := func(p []byte) []byte { return append([]byte{0xd7, 0x01}, append(p, 0, 0, 0)...) }
	for _, tc := range []struct {
		name   string
		body   []byte
		target func() any
	}{
		{"map[string]any, ext8, 2^20 pairs", extension(map32(1 << 20)...), func() any { return new(map[string]any) }},
		{"map[string]any, ext8, 2^32-1 pairs", extension(map32(math.MaxUint32)...), func() any { return new(map[string]any) }},
		{"map[string]string, ext8", extension(map32(math.MaxUint32)...), func() any { return new(map[string]string) }},
		{"map[string]int64, fixext8", fixext8(map32(math.MaxUint32)), func() any { return new(map[string]int64) }},
		{
			"struct field, fixext8", append([]byte{0x81, 0xa1, 'M'}, fixext8(map32(math.MaxUint32))...),
			func() any { return new(struct{ M map[string]string }) },
		},
		// A nil payload byte decodes the map as nil and leaves the rest of the
		// payload to be read as the next element: here a map32 claim.
		{
			"[]map[string]string, a nil and then a claim",
			append(append([]byte{0x92}, extension(append([]byte{0xc0}, map32(math.MaxUint32)...)...)...), 0xc0),
			func() any { return new([]map[string]string) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := iqmsgpack.Validate(tc.body, iqmsgpack.Config{}); err != nil {
				t.Fatalf("Validate(% x) = %v: the body is well formed (an extension's payload is opaque)", tc.body, err)
			}
			c := iqmsgpack.New()
			_ = c.Unmarshal(tc.body, tc.target()) // warm the pools
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			err := c.Unmarshal(tc.body, tc.target())
			runtime.ReadMemStats(&after)
			if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
				t.Errorf("a %d-byte body allocated %d bytes (err %v): a map header inside an extension's payload was allocated from",
					len(tc.body), grew, err)
			}
			var de *codec.DecodeError
			if !errors.As(err, &de) {
				t.Errorf("Unmarshal(% x) = %v (%T), want a *codec.DecodeError", tc.body, err, err)
			}
			var m map[string]string
			if err := c.Unmarshal([]byte{0x81, 0xa1, 'k', 0xa1, 'v'}, &m); err != nil || m["k"] != "v" {
				t.Fatalf("the codec does not decode a valid map after the refusal: %v, %v", m, err)
			}
		})
	}
}

// TestExtensionPayloadsShareTheElementLimit (review 12 B3): each extension
// payload holding one map was walked with the whole remaining element budget
// and nothing was charged back, so a body of many such extensions decoded far
// past MaxElements into a map target (24,100 values under a limit of 1,000;
// at the defaults, 5.4M values and 151 MiB from a 7.9 MiB body). A payload's
// values now count with the body's, in Validate and Unmarshal alike, and a
// payload that does not fit what is left is not read as a map.
func TestExtensionPayloadsShareTheElementLimit(t *testing.T) {
	const limit = 1000
	cfg := iqmsgpack.Config{MaxElements: limit}
	c := iqmsgpack.NewWithConfig(cfg)
	// One map16 of 120 fixint pairs: 243 bytes, 241 values.
	payload := make([]byte, 0, 243)
	payload = append(payload, 0xde, 0, 120)
	for i := range 120 {
		payload = append(payload, byte(i), 0x01)
	}
	array := func(n int, tail ...byte) (wrapped, plain []byte) {
		wrapped = []byte{0xdc, 0, byte(n + len(tail))}
		plain = []byte{0xdc, 0, byte(n + len(tail))}
		for range n {
			wrapped = append(append(wrapped, 0xc7, byte(len(payload)), 0x01), payload...)
			plain = append(plain, payload...)
		}
		return append(wrapped, tail...), append(plain, tail...)
	}

	wrapped, plain := array(100)
	if err := iqmsgpack.Validate(plain, cfg); err != iqmsgpack.ErrTooManyElements { //nolint:errorlint // identity, see reasonIs
		t.Fatalf("control: the maps unwrapped = %v, want ErrTooManyElements", err)
	}
	var got []map[int]int
	err := c.Unmarshal(wrapped, &got)
	decoded := 1
	for _, m := range got {
		decoded += 1 + 2*len(m)
	}
	if err == nil || decoded > limit {
		t.Errorf("MaxElements %d: a %d-byte body of extensions decoded %d values into a map target (err %v)", limit, len(wrapped), decoded, err)
	}

	// Four payloads fit (968 values with the body's five), and the 40 values
	// after them do not.
	tail := make([]byte, 40)
	wrapped, _ = array(4, tail...)
	if err := iqmsgpack.Validate(wrapped, cfg); err != iqmsgpack.ErrTooManyElements { //nolint:errorlint // identity, see reasonIs
		t.Errorf("Validate of four map payloads and 40 values under MaxElements %d = %v, want ErrTooManyElements", limit, err)
	}
	if err := c.Unmarshal(wrapped, new([]any)); err != iqmsgpack.ErrTooManyElements { //nolint:errorlint // identity, see reasonIs
		t.Errorf("Unmarshal of four map payloads and 40 values under MaxElements %d = %v, want ErrTooManyElements", limit, err)
	}
	// A payload that is not a map is opaque and costs nothing.
	opaque := append([]byte(nil), wrapped...)
	for i := 3; i < len(opaque); i += 3 + len(payload) {
		if opaque[i] == 0xc7 && i < 3+4*(3+len(payload)) {
			opaque[i+3] = 0x00
		}
	}
	if err := iqmsgpack.Validate(opaque, cfg); err != nil {
		t.Errorf("Validate of four opaque payloads and 40 values = %v, want nil", err)
	}
}

// TestAnExtensionHoldingOneMapStillDecodesIntoAMap keeps the library's
// feature the refusal above is carved from: an extension whose payload is
// exactly one map (or nil) decodes into a map target.
func TestAnExtensionHoldingOneMapStillDecodesIntoAMap(t *testing.T) {
	c := iqmsgpack.New()
	var m map[string]string
	if err := c.Unmarshal(extension(0x81, 0xa1, 'k', 0xa1, 'v'), &m); err != nil || len(m) != 1 || m["k"] != "v" {
		t.Fatalf("an extension holding one map into a map[string]string = %v, %v, want map[k:v]", m, err)
	}
	var s struct{ M map[string]any }
	body := append([]byte{0x81, 0xa1, 'M'}, extension(0x81, 0xa1, 'k', 0x07)...)
	if err := c.Unmarshal(body, &s); err != nil || s.M["k"] != int8(7) {
		t.Fatalf("an extension holding one map into a struct's map field = %v, %v", s.M, err)
	}
	m = map[string]string{"old": "x"}
	if err := c.Unmarshal(extension(0xc0), &m); err != nil || m != nil {
		t.Fatalf("an extension holding a nil into a map = %v, %v, want nil", m, err)
	}
}

// TestATimestampDecodesWhateverItsPayloadStartsWith: about one timestamp in
// 12 has a payload whose first byte is a map header (0x80 to 0x8f, 0xde,
// 0xdf), so neither the validator nor Unmarshal may refuse an extension for
// that byte alone.
func TestATimestampDecodesWhateverItsPayloadStartsWith(t *testing.T) {
	type event struct {
		At   time.Time
		Tags map[string]string
	}
	c := iqmsgpack.New()
	for _, ns := range []int64{0x20000000, 0x23ffffff, 0x37ffffff, 0x37800000} {
		at := time.Unix(1790000000, ns).UTC()
		body, err := c.Marshal(at)
		if err != nil {
			t.Fatal(err)
		}
		var got time.Time
		if err := c.Unmarshal(body, &got); err != nil || !got.Equal(at) {
			t.Fatalf("Unmarshal(% x) into a time.Time = %v, %v, want %v", body, got, err, at)
		}
		var v any
		if err := c.Unmarshal(body, &v); err != nil {
			t.Fatalf("Unmarshal(% x) into an any: %v", body, err)
		}
		eb, err := c.Marshal(event{At: at, Tags: map[string]string{"a": "b"}})
		if err != nil {
			t.Fatal(err)
		}
		var e event
		if err := c.Unmarshal(eb, &e); err != nil || !e.At.Equal(at) || e.Tags["a"] != "b" {
			t.Fatalf("Unmarshal(% x) into a struct with a time and a map = %+v, %v", eb, e, err)
		}
	}
}

// TestAnUnhashableKeyIsADecodeError (hunt 11 cx11-3): a map[any]any target and
// a three-byte body whose one key is an array or a map. The library sets the
// pair with reflect.Value.SetMapIndex and panicked; the body is a value the
// target cannot hold, which is a *codec.DecodeError.
func TestAnUnhashableKeyIsADecodeError(t *testing.T) {
	c := iqmsgpack.New()
	for _, tc := range []struct {
		name   string
		body   []byte
		target func() any
	}{
		{"array key", []byte{0x81, 0x90, 0x01}, func() any { return new(map[any]any) }},
		{"map key", []byte{0x81, 0x80, 0x01}, func() any { return new(map[any]any) }},
		{"struct field", []byte{0x81, 0xa1, 'M', 0x81, 0x90, 0x01}, func() any { return new(struct{ M map[any]any }) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var err error
			func() {
				defer func() {
					if p := recover(); p != nil {
						t.Fatalf("Unmarshal(% x) panicked: %v", tc.body, p)
					}
				}()
				err = c.Unmarshal(tc.body, tc.target())
			}()
			var de *codec.DecodeError
			if !errors.As(err, &de) {
				t.Fatalf("Unmarshal(% x) = %v (%T), want a *codec.DecodeError", tc.body, err, err)
			}
			var m map[any]any
			if err := c.Unmarshal([]byte{0x81, 0x01, 0x02}, &m); err != nil || m[int8(1)] != int8(2) {
				t.Fatalf("the codec does not decode a valid map after the refusal: %v, %v", m, err)
			}
		})
	}
}

type envelope struct {
	Kind string
	Meta any
	List []any
}

// TestAReusedTargetDecodesTheNextMessage (hunt 11 cx11-4): a consumer that
// decodes every message into one reused value. The library cannot decode into
// a value an interface holds unless it is a non-nil pointer: it refused the
// second, identical and valid, message as corrupt (an any at the top level) or
// panicked (an any field). encoding/json replaces such a value, and so does
// Unmarshal now.
func TestAReusedTargetDecodesTheNextMessage(t *testing.T) {
	c := iqmsgpack.New()
	for _, tc := range []struct {
		name  string
		value any
		fresh func() any
	}{
		{"an any holding a map", map[string]any{"a": int8(1)}, func() any { return new(any) }},
		{"an any holding a number", int8(7), func() any { return new(any) }},
		{"an any holding a nil pointer", int8(7), func() any { var v any = (*order)(nil); return &v }},
		{"a field holding a map", envelope{Kind: "k", Meta: map[string]any{"a": "b"}}, func() any { return new(envelope) }},
		{"a field holding a number", envelope{Kind: "k", Meta: int8(7)}, func() any { return new(envelope) }},
		{"a field holding a string", envelope{Kind: "k", Meta: "s"}, func() any { return new(envelope) }},
		{"a slice of anys", envelope{Kind: "k", List: []any{"a", int8(1), map[string]any{"b": "c"}}}, func() any { return new(envelope) }},
		{"a []any", []any{"a", int8(1)}, func() any { return new([]any) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := c.Marshal(tc.value)
			if err != nil {
				t.Fatal(err)
			}
			target := tc.fresh()
			if err := c.Unmarshal(body, target); err != nil {
				t.Fatalf("first decode: %v", err)
			}
			first := reflect.ValueOf(target).Elem().Interface()
			var second error
			func() {
				defer func() {
					if p := recover(); p != nil {
						t.Fatalf("the second decode of the same valid body into the reused target panicked: %v", p)
					}
				}()
				second = c.Unmarshal(body, target)
			}()
			if second != nil {
				t.Fatalf("the second decode of the same valid body into the reused target = %v (code %v)", second, errcode.CodeOf(second))
			}
			if got := reflect.ValueOf(target).Elem().Interface(); !reflect.DeepEqual(got, first) {
				t.Fatalf("the second decode gave %#v, the first %#v", got, first)
			}
		})
	}
}

// heldText decodes itself through a pointer receiver, which the library
// cannot call on a value an interface holds.
type heldText struct{ S string }

func (h *heldText) UnmarshalText(b []byte) error { h.S = string(b); return nil }

// TestAReusedAnyTakesAnotherTypeFromTheNextMessage (hunt 11 cx11-4, review 12
// B1): the next message puts a value of another type in the reused any field.
// The library returned an error for these, not a panic, so the first round of
// the fix, which retried only on a panic, still refused the valid message as
// corrupt. The result is what a fresh target decodes.
func TestAReusedAnyTakesAnotherTypeFromTheNextMessage(t *testing.T) {
	c := iqmsgpack.New()
	for _, tc := range []struct {
		name          string
		first, second envelope
	}{
		{"number then map", envelope{Kind: "k", Meta: int8(7)}, envelope{Kind: "k", Meta: map[string]any{"a": "b"}}},
		{"string then number", envelope{Kind: "k", Meta: "s"}, envelope{Kind: "k", Meta: int8(7)}},
		{"map then string", envelope{Kind: "k", Meta: map[string]any{"a": "b"}}, envelope{Kind: "k", Meta: "s"}},
		{"slice then map", envelope{Kind: "k", Meta: []any{"a"}}, envelope{Kind: "k", Meta: map[string]any{"a": "b"}}},
		{"bool then number", envelope{Kind: "k", Meta: true}, envelope{Kind: "k", Meta: int8(7)}},
		{"slice element number then string", envelope{Kind: "k", List: []any{int8(1)}}, envelope{Kind: "k", List: []any{"x"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b1, err := c.Marshal(tc.first)
			if err != nil {
				t.Fatal(err)
			}
			b2, err := c.Marshal(tc.second)
			if err != nil {
				t.Fatal(err)
			}
			var reused, fresh envelope
			if err := c.Unmarshal(b1, &reused); err != nil {
				t.Fatalf("first decode: %v", err)
			}
			if err := c.Unmarshal(b2, &fresh); err != nil {
				t.Fatalf("fresh decode: %v", err)
			}
			if err := c.Unmarshal(b2, &reused); err != nil {
				t.Fatalf("the second valid message into the reused target = %v (code %v)", err, errcode.CodeOf(err))
			}
			if !reflect.DeepEqual(reused, fresh) {
				t.Fatalf("the reused target holds %#v, a fresh one %#v", reused, fresh)
			}
		})
	}
	t.Run("a held value whose decoder takes a pointer", func(t *testing.T) {
		body, err := c.Marshal(envelope{Kind: "k", Meta: "x"})
		if err != nil {
			t.Fatal(err)
		}
		e := envelope{Meta: heldText{}}
		if err := c.Unmarshal(body, &e); err != nil || e.Meta != "x" {
			t.Fatalf("Unmarshal into a target whose any holds a heldText = %#v, %v (code %v); want Meta \"x\", as encoding/json gives",
				e.Meta, err, errcode.CodeOf(err))
		}
	})
}

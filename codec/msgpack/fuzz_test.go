package msgpack_test

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/iqhive/iqmq/codec"
	iqmsgpack "github.com/iqhive/iqmq/codec/msgpack"
	"github.com/iqhive/iqmq/internal/errcode"
)

// FuzzMsgpack drives the validator and the decoder with arbitrary bytes and
// holds them to eight properties (the security checks):
//
//  1. Validate is total: it terminates and does not panic on any input, at
//     any limit setting, including the settings that remove the limits.
//  2. **Anti-amplification.** A body Validate accepts cannot contain more
//     values than it has bytes. That is the invariant the whole validator
//     exists for — the library allocates from a declared count, and a
//     five-byte body claiming four billion elements allocated 64 GiB before
//     this check existed — and it is checked here by counting the values in
//     what actually decoded.
//  3. Every rejection is classified: ErrTooLarge, ErrTooManyElements or
//     ErrTooDeep for a limit, and a *codec.DecodeError carrying
//     CorruptMessage for a malformed body. Nothing else. That holds for
//     typed targets too (maps, a map[any]any, a struct with a map, a slice
//     of maps and an any), which the library reads differently: decoding
//     into a map it reads an extension's payload as the map, which an any
//     never reaches (hunt 11 cx11-1, cx11-3).
//  4. A body that decodes re-encodes, and the second round trip is identical
//     to the first.
//  5. The append path produces exactly what Marshal produces.
//  6. A body a fresh struct target takes, one used for every earlier input
//     takes too (hunt 11 cx11-4: a reused any field refused the next valid
//     message as corrupt or panicked).
//  7. No decode writes to what an interface in its target held: what the
//     reused target held after each of the last few inputs, and a map and a
//     []byte put in it before each, read the same after the decode. Its any
//     fields then hold what a fresh target's do where the body has them.
//  8. The same holds for the input as an element of lists that grow, shrink
//     and have nils in them, decoded in turn into two targets that share a
//     pointer; and what a body leaves out is not written to, even for the
//     length of the decode.
func FuzzMsgpack(f *testing.F) {
	seeds := [][]byte{
		{},
		{0xc0},
		{0xc1},
		{0xc2},
		{0xc3},
		{0x00},
		{0x7f},
		{0xe0},
		{0xff},
		{0xa0},
		{0xa1, 'x'},
		{0xa5, 'h', 'i'},
		{0xd9, 0x02, 'a', 'b'},
		{0xd9, 0xff, 'a'},
		{0xc4, 0x01, 0x00},
		{0xc6, 0xff, 0xff, 0xff, 0xff},
		{0xdb, 0x7f, 0xff, 0xff, 0xff},
		{0x90},
		{0x91, 0xc0},
		{0x91},
		{0x80},
		{0x81, 0xa1, 'k', 0x01},
		{0x81, 0xa1, 'k'},
		{0xdc, 0x00, 0x02, 0xc0, 0xc0},
		{0xdc, 0xff, 0xff},
		{0xdd, 0xff, 0xff, 0xff, 0xff},
		{0xdf, 0xff, 0xff, 0xff, 0xff},
		{0xde, 0xff, 0xff},
		{0xd4, 0xff, 0x00},
		{0xd8, 0x01},
		{0xc7, 0x02, 0x00, 0x01, 0x02},
		{0xc7, 0x05, 0x01, 0xdf, 0xff, 0xff, 0xff, 0xff},                     // an extension holding a map32 header
		{0xc7, 0x05, 0x01, 0x81, 0xa1, 'k', 0x01},                            // an extension holding one map
		{0x81, 0xa1, 'M', 0xd7, 0x01, 0xdf, 0xff, 0xff, 0xff, 0xff, 0, 0, 0}, // a map field holding a fixext8
		{0x81, 0x90, 0x01}, // an array as a map key
		{0xca, 0, 0, 0, 0},
		{0xcb, 0, 0, 0, 0, 0, 0, 0, 0},
		{0xcf, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		{0xc0, 0xc0}, // a second body after the first
		// One after the other in the reused target: bytes over bytes, in a
		// field and in a slice, a map and bytes over a typed map and bytes.
		{0x81, 0xa1, 'A', 0xc4, 0x04, 'a', 'a', 'a', 'a'},
		{0x81, 0xa1, 'A', 0xc4, 0x04, 'b', 'b', 'b', 'b'},
		{0x81, 0xa1, 'I', 0x92, 0xc4, 0x02, 'a', 'a', 0x01},
		{0x81, 0xa1, 'I', 0x92, 0xc4, 0x02, 'b', 'b', 0x01},
		{0x83, 0xa1, 'A', 0x30, 0xa1, 'A', 0xa1, 0x30, 0xa1, 0x30, 0x30}, // a field twice, which a fresh target refuses
		{0x82, 0xa1, 'P', 0x81, 0xa1, 'k', 0x01, 0xa1, 'B', 0xc4, 0x02, 'b', 'b'},
		bytes.Repeat([]byte{0x91}, 128),
		bytes.Repeat([]byte{0x81, 0xa1, 'k'}, 64),
		[]byte(strings.Repeat("\x91", 4096)),
	}
	for _, s := range seeds {
		f.Add(s)
	}
	def := iqmsgpack.New()
	app := def.(codec.Appender)
	// reused is decoded into by every input this worker runs, which the
	// fuzzing engine calls one at a time.
	reused := new(fuzzTarget)
	var kept []keptValue
	f.Fuzz(func(t *testing.T, data []byte) {
		// 1. Validate is total at every limit setting, including unlimited.
		for _, cfg := range []iqmsgpack.Config{
			{},
			{MaxBytes: -1, MaxElements: -1, MaxDepth: -1},
			{MaxBytes: 16, MaxElements: 4, MaxDepth: 2},
		} {
			if err := iqmsgpack.Validate(data, cfg); err != nil {
				classifyValidate(t, data, err)
			}
		}

		// 3, typed targets. A count read unchecked ends the fuzzing process.
		for _, target := range []any{new(map[string]any), new(map[string]string), new(map[any]any)} {
			if err := def.Unmarshal(data, target); err != nil {
				classifyUnmarshal(t, data, err)
			}
		}
		// 6. A reused struct target.
		fresh := new(fuzzTarget)
		freshErr := def.Unmarshal(data, fresh)
		if freshErr != nil {
			classifyUnmarshal(t, data, freshErr)
		}
		typed, raw := map[string]int8{"mine": 1}, []byte("mine")
		reused.P, reused.B = typed, raw
		err := def.Unmarshal(data, reused)
		if err != nil {
			classifyUnmarshal(t, data, err)
			if freshErr == nil {
				t.Fatalf("a fresh struct target takes %x and the reused one refuses it: %v", data, err)
			}
		}
		// 7. Nothing an interface held was written to.
		if len(typed) != 1 || typed["mine"] != 1 || string(raw) != "mine" {
			t.Fatalf("decoding %x wrote to what the target's interfaces held: %v %q", data, typed, raw)
		}
		for _, k := range kept {
			if now := show(k.value); now != k.was {
				t.Fatalf("decoding %x changed a value kept from an earlier message from %s to %s", data, k.was, now)
			}
		}
		if err == nil && freshErr == nil {
			for _, f := range []struct{ fresh, reused any }{{fresh.A, reused.A}, {fresh.P, reused.P}, {fresh.B, reused.B}} {
				if f.fresh != nil && show(f.fresh) != show(f.reused) {
					t.Fatalf("%x decodes to %s in a fresh target and %s in a reused one", data, show(f.fresh), show(f.reused))
				}
			}
		}
		for _, v := range append([]any{reused.A, reused.P, reused.B}, reused.I...) {
			if v != nil {
				kept = append(kept, keptValue{v, show(v)})
			}
		}
		kept = kept[max(0, len(kept)-16):]

		var v any
		err = def.Unmarshal(data, &v)
		if err != nil {
			classifyUnmarshal(t, data, err)
			return
		}

		// 8. Lists that grow and shrink, into two targets that share a pointer.
		if len(data) <= 1024 {
			fuzzSequence(t, def, data)
		}

		// 2. Anti-amplification: a body Validate accepted cannot hold more
		// values than it has bytes.
		if n := values(v); n > len(data) {
			t.Fatalf("a %d-byte body decoded to %d values: the validator let a declared count through", len(data), n)
		}
		if n := values(v); n > iqmsgpack.DefaultMaxElements {
			t.Fatalf("a body decoded to %d values, over the %d-element limit", n, iqmsgpack.DefaultMaxElements)
		}

		// 4. Stable re-encode.
		first, err := def.Marshal(v)
		if err != nil {
			t.Fatalf("a decoded body does not re-encode: %v (body %x)", err, data)
		}
		var again any
		if err := def.Unmarshal(first, &again); err != nil {
			t.Fatalf("the codec cannot decode its own output %x: %v", first, err)
		}
		second, err := def.Marshal(again)
		if err != nil {
			t.Fatalf("re-encoding the second decode failed: %v", err)
		}
		if !bytes.Equal(first, second) {
			t.Fatalf("the second round trip differs: %x vs %x", second, first)
		}

		// 5. The append path agrees with Marshal.
		ap, err := app.AppendMarshal([]byte("P"), v)
		if err != nil || !bytes.Equal(ap, append([]byte("P"), first...)) {
			t.Fatalf("AppendMarshal = %x, want %x (%v)", ap, append([]byte("P"), first...), err)
		}
	})
}

// fuzzTarget is a struct target whose fields reach the library's typed map,
// slice and interface decoders.
type fuzzTarget struct {
	M map[string]string
	L []map[string]any
	A any
	// P and B hold a map and a []byte before every decode.
	P, B any
	I    []any
}

// fuzzRow is an element of a fuzzList, and what two of them share.
type fuzzRow struct{ V any }

type fuzzList struct {
	I []any
	R []fuzzRow
	S *fuzzRow
	W heldWatch
}

// fuzzSequence decodes lists of the value v, which decodes on its own, into two
// targets in turn (property 8).
func fuzzSequence(t *testing.T, c codec.Codec, v []byte) {
	none, array := []byte{0xc0}, func(e ...[]byte) []byte {
		return append([]byte{0x90 | byte(len(e))}, bytes.Join(e, nil)...)
	}
	key := func(name byte, v []byte) []byte { return append([]byte{0xa1, name}, v...) }
	row := func(v []byte) []byte { return append([]byte{0x81}, key('V', v)...) }
	shared := &fuzzRow{V: "shared"}
	targets := [2]*fuzzList{{S: shared}, {S: shared}}
	var kept []keptValue
	for step, list := range [][][]byte{{v}, {none, v}, {v}, {v, none, v}, {none}, {}, {v, v, v, v}, {none, v, v, none, v}, {v, v}} {
		rows := make([][]byte, len(list))
		for i, e := range list {
			if rows[i] = row(e); bytes.Equal(e, none) && step%2 == 0 {
				rows[i] = none // the whole row
			}
		}
		fields := [][]byte{{0x83}, key('I', array(list...)), key('R', array(rows...)), key('W', []byte{1})}
		named := step%4 == 3 // whether this body has a value for S
		if named {
			fields[0][0]++
			fields = append(fields, key('S', row(v)))
		}
		body := bytes.Join(fields, nil)
		for _, target := range targets {
			was := show(shared.V)
			fresh := &fuzzList{W: heldWatch{at: new(any)}}
			target.W = heldWatch{at: &shared.V}
			if err := c.Unmarshal(body, fresh); err != nil {
				return // a limit that the value alone was within
			}
			if err := c.Unmarshal(body, target); err != nil {
				t.Fatalf("step %d: a fresh target takes %x and the reused one refuses it: %v", step, body, err)
			}
			if show(fresh.I) != show(target.I) || show(fresh.R) != show(target.R) {
				t.Fatalf("step %d: %x decodes to %s %s in a fresh target and %s %s in a reused one",
					step, body, show(fresh.I), show(fresh.R), show(target.I), show(target.R))
			}
			if now := show(shared.V); !named && (now != was || len(target.W.saw) != 1 || show(target.W.saw[0]) != was) {
				t.Fatalf("step %d: %x leaves S out and what it points at went from %s to %s, and was %s in between",
					step, body, was, now, show(target.W.saw))
			}
			for _, k := range kept {
				if now := show(k.value); now != k.was {
					t.Fatalf("step %d: decoding %x changed a kept value from %s to %s", step, body, k.was, now)
				}
			}
			for _, e := range append([]any{shared.V}, target.I...) {
				if e != nil {
					kept = append(kept, keptValue{e, show(e)})
				}
			}
			for _, r := range target.R {
				if r.V != nil {
					kept = append(kept, keptValue{r.V, show(r.V)})
				}
			}
			kept = kept[max(0, len(kept)-12):]
		}
	}
}

// keptValue is a value taken from a reused target and what it read as then.
type keptValue struct {
	value any
	was   string
}

// show renders a decoded value, NaNs, types and map order included.
func show(v any) string { return fmt.Sprintf("%#v", v) }

// classifyValidate holds Validate's own errors to the four sentinels it
// documents. Validate is not a decode, so it does not wrap anything in a
// *codec.DecodeError: that is Unmarshal's job and classifyUnmarshal's check.
func classifyValidate(t *testing.T, data []byte, err error) {
	t.Helper()
	switch {
	case sameErr(err, iqmsgpack.ErrMalformed):
		if code := errcode.CodeOf(err); code != errcode.CorruptMessage {
			t.Fatalf("%v carries %v, want CorruptMessage", err, code)
		}
	case sameErr(err, iqmsgpack.ErrTooLarge, iqmsgpack.ErrTooManyElements, iqmsgpack.ErrTooDeep):
		if code := errcode.CodeOf(err); code != errcode.MessageTooLarge {
			t.Fatalf("%v carries %v, want MessageTooLarge", err, code)
		}
	default:
		t.Fatalf("Validate(%x) = %v (%T), which is none of its four documented errors", data, err, err)
	}
}

// classifyUnmarshal holds a decode rejection to the error model.
func classifyUnmarshal(t *testing.T, data []byte, err error) {
	t.Helper()
	if sameErr(err, iqmsgpack.ErrTooLarge, iqmsgpack.ErrTooManyElements, iqmsgpack.ErrTooDeep) {
		if code := errcode.CodeOf(err); code != errcode.MessageTooLarge {
			t.Fatalf("%v carries %v, want MessageTooLarge", err, code)
		}
		return
	}
	var de *codec.DecodeError
	if !errors.As(err, &de) {
		t.Fatalf("%v (%T) is neither a limit nor a *codec.DecodeError (body %x)", err, err, data)
	}
	if de.Err == nil || de.ContentType != iqmsgpack.ContentType {
		t.Fatalf("incomplete *codec.DecodeError %+v", de)
	}
	if code := errcode.CodeOf(err); code != errcode.CorruptMessage {
		t.Fatalf("%v carries %v, want CorruptMessage", err, code)
	}
}

// values counts the values in a decoded body: one per scalar, one per
// container, and one per map key.
func values(v any) int {
	switch t := v.(type) {
	case []any:
		n := 1
		for _, e := range t {
			n += values(e)
		}
		return n
	case map[string]any:
		n := 1
		for k, e := range t {
			_ = k
			n += 1 + values(e)
		}
		return n
	case map[any]any:
		n := 1
		for k, e := range t {
			n += values(k) + values(e)
		}
		return n
	default:
		return 1
	}
}

// sameErr reports whether err IS one of targets, by identity.
//
// errors.Is cannot be used for this: errcode.Error.Is matches any target
// carrying the same portable code, so errors.Is(ErrTooDeep, ErrTooLarge) is
// true -- all three limit sentinels are MessageTooLarge -- and
// *codec.DecodeError.Is matches any CorruptMessage target at all. An
// assertion written with errors.Is would pass whatever the validator returned.
func sameErr(err error, targets ...error) bool {
	for _, t := range targets {
		if err == t { //nolint:errorlint // identity is the question
			return true
		}
	}
	return false
}

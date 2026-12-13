package msgpack_test

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"

	mp "github.com/vmihailenco/msgpack/v5"

	iqmsgpack "github.com/iqhive/iqmq/codec/msgpack"
)

// heldTarget reaches an interface in each way a target can.
type heldTarget struct {
	Data    any
	List    []any
	Array   [2]any
	Rows    []heldRow
	Ptr     *heldRow
	Through any // holds a *heldRow the caller put there
	heldEmbedded
}

type heldRow struct {
	ID   int
	Data any
}

type heldEmbedded struct{ Inner any }

// TestADecodeNeverWritesToWhatAnInterfaceHeld: a caller that reuses its target
// and keeps what an interface in it held still has the first message's bytes
// after the next ones. The decoder read the new bytes over the old ones before
// it found it could not set the interface, so the kept value became the later
// message's though the target came out right.
func TestADecodeNeverWritesToWhatAnInterfaceHeld(t *testing.T) {
	c := iqmsgpack.New()
	for _, tc := range []struct {
		name  string
		value func(b []byte) any
		held  func(e *heldTarget) any
	}{
		{"a field", func(b []byte) any { return map[string]any{"Data": b} }, func(e *heldTarget) any { return e.Data }},
		{"a slice element", func(b []byte) any { return map[string]any{"List": []any{b}} }, func(e *heldTarget) any { return e.List[0] }},
		{"an array element", func(b []byte) any { return map[string]any{"Array": []any{b}} }, func(e *heldTarget) any { return e.Array[0] }},
		{"a struct in a slice", func(b []byte) any { return map[string]any{"Rows": []any{map[string]any{"Data": b}}} }, func(e *heldTarget) any { return e.Rows[0].Data }},
		{"a struct behind a pointer", func(b []byte) any { return map[string]any{"Ptr": map[string]any{"Data": b}} }, func(e *heldTarget) any { return e.Ptr.Data }},
		{"a struct an interface points to", func(b []byte) any { return map[string]any{"Through": map[string]any{"Data": b}} }, func(e *heldTarget) any { return e.Through.(*heldRow).Data }},
		{"an embedded struct", func(b []byte) any { return map[string]any{"Inner": b} }, func(e *heldTarget) any { return e.Inner }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := heldTarget{Through: &heldRow{}}
			bodies := []string{"AAAAAAAA", "BBBBBBBB", "CCCC", "DDDDDDDDDDDDDDDD"}
			values := make([][]byte, 0, len(bodies))
			for _, s := range bodies {
				body, err := c.Marshal(tc.value([]byte(s)))
				if err != nil {
					t.Fatal(err)
				}
				if err := c.Unmarshal(body, &target); err != nil {
					t.Fatal(err)
				}
				values = append(values, tc.held(&target).([]byte))
			}
			kept := make([]string, 0, len(values)) // what each reads as after the last decode
			for _, v := range values {
				kept = append(kept, string(v))
			}
			if !slices.Equal(kept, bodies) {
				t.Fatalf("the values kept from %q are now %q", bodies, kept)
			}
		})
	}
}

// TestADecodeReplacesATypedMapAnInterfaceHeld: the decoder put the body's
// entries into a map the caller had put in an any, where encoding/json
// replaces the map.
func TestADecodeReplacesATypedMapAnInterfaceHeld(t *testing.T) {
	c := iqmsgpack.New()
	body, err := c.Marshal(map[string]any{"Data": map[string]int{"new": 2}})
	if err != nil {
		t.Fatal(err)
	}
	for _, empty := range []bool{false, true} {
		mine := map[string]int{"old": 1}
		if empty {
			mine = map[string]int{}
		}
		want := maps.Clone(mine)
		target := heldTarget{Data: mine}
		if err := c.Unmarshal(body, &target); err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(mine, want) {
			t.Errorf("the caller's map is now %v, want %v", mine, want)
		}
		if got, want := target.Data, any(map[string]any{"new": int8(2)}); !reflect.DeepEqual(got, want) {
			t.Errorf("Data = %#v, want %#v", got, want)
		}
	}
}

// TestAnInterfaceTheBodyLeavesOutKeepsItsValue: a default the caller put in the
// target stays, beside an interface the body does fill, and whether or not the
// decode succeeds. A nil in the body is a value, and replaces it.
func TestAnInterfaceTheBodyLeavesOutKeepsItsValue(t *testing.T) {
	c := iqmsgpack.New()
	for _, tc := range []struct {
		name string
		body any
		want heldTarget
		fail bool
	}{
		{"left out", map[string]any{"Data": 1}, heldTarget{Data: int8(1), List: []any{"d"}, heldEmbedded: heldEmbedded{"i"}}, false},
		{"nil", map[string]any{"Data": nil, "Inner": nil}, heldTarget{List: []any{"d"}}, false},
		{"a decode that fails", map[string]any{"Rows": "not rows"}, heldTarget{Data: "d", List: []any{"d"}, heldEmbedded: heldEmbedded{"i"}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := c.Marshal(tc.body)
			if err != nil {
				t.Fatal(err)
			}
			target := heldTarget{Data: "d", List: []any{"d"}, heldEmbedded: heldEmbedded{"i"}}
			if err := c.Unmarshal(body, &target); (err != nil) != tc.fail {
				t.Fatalf("Unmarshal = %v", err)
			}
			if !reflect.DeepEqual(target, tc.want) {
				t.Fatalf("the target holds %#v, want %#v", target, tc.want)
			}
		})
	}
}

// TestAReusedSliceThatGrowsOrShrinksKeepsItsInterfaces: the library copies the
// elements of a slice it grows, and leaves those past the body's length where
// they are. Neither may leave anything of the decode's own behind, in the
// target or in the array the caller kept.
func TestAReusedSliceThatGrowsOrShrinksKeepsItsInterfaces(t *testing.T) {
	c := iqmsgpack.New()
	rows := func(ids ...int) []byte {
		l := make([]any, 0, len(ids))
		for _, id := range ids {
			l = append(l, map[string]any{"ID": id}) // no Data
		}
		body, err := c.Marshal(map[string]any{"Rows": l})
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	old := []heldRow{{1, "one"}, {2, "two"}}
	target := heldTarget{Rows: old}
	if err := c.Unmarshal(rows(3, 4, 5), &target); err != nil {
		t.Fatal(err)
	}
	if want := []heldRow{{3, "one"}, {4, "two"}, {5, nil}}; !reflect.DeepEqual(target.Rows, want) {
		t.Errorf("grown rows = %v, want %v", target.Rows, want)
	}
	if want := []heldRow{{1, "one"}, {2, "two"}}; !reflect.DeepEqual(old, want) {
		t.Errorf("the array the rows grew out of holds %v, want %v", old, want)
	}
	if err := c.Unmarshal(rows(6), &target); err != nil {
		t.Fatal(err)
	}
	if want := []heldRow{{6, "one"}, {4, "two"}, {5, nil}}; !reflect.DeepEqual(target.Rows[:3], want) || len(target.Rows) != 1 {
		t.Errorf("shrunk rows = %v (length %d), want %v (length 1)", target.Rows[:3], len(target.Rows), want)
	}
}

// TestANilInAReusedSliceThatGrows: two ordinary bodies, the second longer and
// with a nil in it.
func TestANilInAReusedSliceThatGrows(t *testing.T) {
	c := iqmsgpack.New()
	var list []any
	var field struct{ List []any }
	for _, body := range [][]byte{{0x91, 1}, {0x92, 0xc0, 1}, {0x94, 1, 0xc0, 0xc0, 1}, {0x91, 0xc0}} {
		if err := c.Unmarshal(body, &list); err != nil {
			t.Fatal(err)
		}
		if err := c.Unmarshal(append([]byte{0x81, 0xa4, 'L', 'i', 's', 't'}, body...), &field); err != nil {
			t.Fatal(err)
		}
		var fresh []any
		if err := c.Unmarshal(body, &fresh); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(list, fresh) || !reflect.DeepEqual(field.List, fresh) {
			t.Fatalf("% x decodes to %v and %v in reused targets, %v in a fresh one", body, list, field.List, fresh)
		}
	}
}

// heldWatch records, in the middle of a decode, what an interface outside the
// decode's reach holds.
type heldWatch struct {
	at  *any
	saw []any
}

func (w *heldWatch) DecodeMsgpack(d *mp.Decoder) error {
	w.saw = append(w.saw, *w.at)
	return d.Skip()
}

// TestADecodeLeavesWhatTheBodyLeavesOutAlone: what a target points at may be
// shared with another target, or with another user of an array, so an interface
// the body has no value for is not written to even for the length of a decode.
// The race detector sees a write; the watch sees it without.
func TestADecodeLeavesWhatTheBodyLeavesOutAlone(t *testing.T) {
	type event struct {
		ID       int
		Defaults *heldRow
		List     []any
		Rows     []heldRow
		Watch    heldWatch
	}
	c := iqmsgpack.New()
	body, err := c.Marshal(map[string]any{"ID": 1, "List": []any{1}, "Rows": []any{map[string]any{"ID": 1}}, "Watch": 1})
	if err != nil {
		t.Fatal(err)
	}
	shared := &heldRow{Data: "x"}
	pool := []any{"a", "b", "c"}
	for name, at := range map[string]*any{"a shared pointer": &shared.Data, "past a sub-slice": &pool[2]} {
		t.Run(name, func(t *testing.T) {
			was := *at
			var wg sync.WaitGroup
			for i := range 2 {
				wg.Go(func() {
					for range 100 {
						list := pool[i : i+1 : 3]
						if i == 1 {
							list = []any{"mine"}
						}
						ev := event{Defaults: shared, List: list, Watch: heldWatch{at: at}, Rows: []heldRow{{Data: "mine"}}}
						if err := c.Unmarshal(body, &ev); err != nil {
							t.Error(err)
							return
						}
						if len(ev.Watch.saw) != 1 || ev.Watch.saw[0] != was || ev.Rows[0].Data != "mine" {
							t.Errorf("during the decode the interface held %v, want %v", ev.Watch.saw, was)
							return
						}
					}
				})
			}
			wg.Wait()
			if *at != was {
				t.Errorf("after the decodes the interface holds %v, want %v", *at, was)
			}
		})
	}
}

// TestASmallBodyCostsTheSameAfterALargeOne: the work for a body does not depend
// on how much an earlier one left in the target.
func TestASmallBodyCostsTheSameAfterALargeOne(t *testing.T) {
	type event struct {
		List []any
		Tags []int
	}
	c := iqmsgpack.New()
	marshal := func(v any) []byte {
		b, err := c.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	for _, small := range []any{map[string]any{"Tags": []int{1}}, map[string]any{"List": []any{1}}} {
		body := marshal(small)
		var cost [2]uint64
		for i, n := range []int{1, 100_000} {
			large := make([]any, n)
			for i := range large {
				large[i] = 300
			}
			var target event
			if err := c.Unmarshal(marshal(map[string]any{"List": large}), &target); err != nil {
				t.Fatal(err)
			}
			const runs = 20
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range runs {
				target.List = target.List[:cap(target.List)]
				if err := c.Unmarshal(body, &target); err != nil {
					t.Fatal(err)
				}
			}
			runtime.ReadMemStats(&after)
			cost[i] = (after.TotalAlloc - before.TotalAlloc) / runs
			if n > 1 && fmt.Sprint(target.List[:n][n-1]) != "300" {
				t.Errorf("%v: the element the body did not reach holds %v", small, target.List[:n][n-1])
			}
		}
		if cost[1] > cost[0]+16<<10 {
			t.Errorf("%v costs %d bytes after a body of one element and %d after one of 100,000", small, cost[0], cost[1])
		}
	}
}

// TestARepeatedFieldIsClearedWhereTheSecondIsDecoded: a body may have a field
// twice, and the first may have moved what the second is decoded into.
func TestARepeatedFieldIsClearedWhereTheSecondIsDecoded(t *testing.T) {
	str := func(s string) []byte { return append([]byte{0xa0 | byte(len(s))}, s...) }
	fields := func(kv ...[]byte) []byte {
		return append([]byte{0x80 | byte(len(kv)/2)}, slices.Concat(kv...)...)
	}
	row := func(b string) []byte { return fields(str("Data"), append([]byte{0xc4, byte(len(b))}, b...)) }
	list := func(v ...[]byte) []byte { return append([]byte{0x90 | byte(len(v))}, slices.Concat(v...)...) }
	none := []byte{0xc0}
	for name, body := range map[string][]byte{
		"a pointer set to nil, then decoded into": fields(str("Ptr"), none, str("Ptr"), row("BBBB")),
		"a slice set to nil, then decoded into":   fields(str("Rows"), none, str("Rows"), list(row("BBBB"))),
		"a slice grown, then decoded into":        fields(str("Rows"), list(none, none, none), str("Rows"), list(row("BBBB"))),
		"a slice that shrinks, then grows":        fields(str("Rows"), list(), str("Rows"), list(row("BBBB"))),
	} {
		kept := []byte("AAAA")
		rows, ptr := []heldRow{{1, kept}}, &heldRow{1, kept}
		target := heldTarget{Rows: rows, Ptr: ptr}
		if err := iqmsgpack.New().Unmarshal(body, &target); err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		held := &target.Rows[0]
		if target.Ptr != ptr {
			held = target.Ptr
		}
		got := held.Data.([]byte)
		if string(got) != "BBBB" || string(kept) != "AAAA" {
			t.Errorf("%s: the target holds %q and the kept value is %q", name, got, kept)
		}
		if target.Ptr != ptr && string(ptr.Data.([]byte)) != "AAAA" {
			t.Errorf("%s: the value the target let go of holds %v", name, ptr.Data)
		}
		if b, ok := rows[0].Data.([]byte); &target.Rows[0] != &rows[0] && (!ok || string(b) != "AAAA") {
			t.Errorf("%s: the array the target let go of holds %v", name, rows[0].Data)
		}
	}
}

// TestANilReplacesAPointerAnInterfaceHeld, as encoding/json has it: the pointer
// could not be set to nil in place, and the body was refused as corrupt.
func TestANilReplacesAPointerAnInterfaceHeld(t *testing.T) {
	row := &heldRow{1, "mine"}
	target := heldTarget{Data: row, List: []any{row}}
	body, err := iqmsgpack.New().Marshal(map[string]any{"Data": nil, "List": []any{nil}})
	if err != nil {
		t.Fatal(err)
	}
	if err := iqmsgpack.New().Unmarshal(body, &target); err != nil {
		t.Fatal(err)
	}
	if target.Data != nil || target.List[0] != nil || *row != (heldRow{1, "mine"}) {
		t.Fatalf("the target holds %v and %v, and the row it pointed at %v", target.Data, target.List, *row)
	}
}

// TestTwoSlicesOfOneArrayWhenOneGrows: the one that grows leaves the array, so
// the other's value does not show in it.
func TestTwoSlicesOfOneArrayWhenOneGrows(t *testing.T) {
	shared := []any{"a", "b"}
	target := struct{ L, M []any }{shared, shared}
	body, err := iqmsgpack.New().Marshal(map[string]any{"L": []any{"l0", "l1", "l2"}, "M": []any{"m0"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := iqmsgpack.New().Unmarshal(body, &target); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(target.L, target.M, shared); got != "[l0 l1 l2] [m0] [m0 b]" {
		t.Fatalf("L, M and the array they shared hold %s", got)
	}
}

// TestAReusedErrorFieldDecodesTheNextMessage: the decoder fills an error from
// a string with errors.New, a pointer, and then could not decode a string into
// what that points at, and zeroed it for a nil.
func TestAReusedErrorFieldDecodesTheNextMessage(t *testing.T) {
	type result struct{ Err error }
	c := iqmsgpack.New()
	var target result
	values := []any{"first", "second", nil, "third"}
	kept := make([]error, 0, len(values))
	for _, v := range values {
		body, err := c.Marshal(map[string]any{"Err": v})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Unmarshal(body, &target); err != nil {
			t.Fatalf("decoding %v: %v", v, err)
		}
		kept = append(kept, target.Err)
	}
	if got := fmt.Sprint(kept); got != "[first second <nil> third]" {
		t.Fatalf("the errors kept are %s", got)
	}
	body, err := c.Marshal(map[string]any{"Err": 7})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Unmarshal(body, &result{Err: errors.New("old")}); err == nil {
		t.Fatal("a number decoded into an error")
	}
}

type heldNamer interface{ Name() string }

type heldMap map[string]int

func (heldMap) Name() string { return "map" }

type heldBytes []byte

func (heldBytes) Name() string { return "bytes" }

type heldFlag uint8

type heldFlags []heldFlag

func (heldFlags) Name() string { return "flags" }

type heldStruct struct{ Raw []byte }

func (heldStruct) Name() string { return "struct" }

// TestADecodeNeverWritesToWhatAnInterfaceWithMethodsHeld: the library has
// nothing of its own to put in such an interface, so the body is refused.
func TestADecodeNeverWritesToWhatAnInterfaceWithMethodsHeld(t *testing.T) {
	type target struct {
		N heldNamer
		X int
	}
	c := iqmsgpack.New()
	m, b, f, r := heldMap{"old": 1}, heldBytes("AAAA"), heldFlags{1, 2}, []byte("AAAA")
	for _, v := range []heldNamer{m, b, f, heldStruct{r}} {
		for _, body := range []any{map[string]any{"N": map[string]int{"new": 2}}, map[string]any{"N": map[string]any{"Raw": []byte("BBBB")}}, map[string]any{"N": []byte("BBBB")}, map[string]any{"X": 1}} {
			data, err := c.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			got := target{N: v}
			err = c.Unmarshal(data, &got)
			if !maps.Equal(m, heldMap{"old": 1}) || string(b) != "AAAA" || !slices.Equal(f, heldFlags{1, 2}) || string(r) != "AAAA" {
				t.Fatalf("decoding %v over a %T wrote to it: %v %q %v %q", body, v, m, b, f, r)
			}
			if got.X != 1 && err == nil {
				t.Fatalf("decoding %v over a %T gave %#v, want it refused", body, v, got.N)
			}
			if got.X == 1 && (err != nil || !reflect.DeepEqual(got.N, v)) {
				t.Fatalf("a body without N gave %#v, %v, want %#v kept", got.N, err, v)
			}
		}
	}
}

// TestATargetThatSharesOrLoopsIsWalkedOnce: two fields on one array, a pointer
// met first too deep in the target to matter, and a slice inside itself.
func TestATargetThatSharesOrLoopsIsWalkedOnce(t *testing.T) {
	type node struct {
		Data any
		Kids []node
	}
	type target struct {
		Deep  struct{ P *heldRow }
		P     *heldRow
		L, M  []any
		Nodes []node
		Skip  any `msgpack:"-"`
	}
	c := iqmsgpack.New()
	body, err := c.Marshal(map[string]any{"P": map[string]any{"Data": []byte("BBBB")}, "L": []any{[]byte("BBBB")}})
	if err != nil {
		t.Fatal(err)
	}
	a, b := []byte("AAAA"), []byte("AAAA")
	shared := []any{a, "x"}
	loop := make([]node, 8)
	for i := range loop {
		loop[i] = node{Data: i, Kids: loop}
	}
	got := target{P: &heldRow{Data: b}, L: shared, M: shared, Nodes: loop, Skip: a}
	got.Deep.P = got.P
	if err := c.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if string(a) != "AAAA" || string(b) != "AAAA" {
		t.Errorf("the kept values are now %q and %q", a, b)
	}
	if fmt.Sprintf("%s %s %s %v", got.P.Data, got.L, got.M[1], got.Nodes[7].Data) != "BBBB [BBBB] x 7" {
		t.Errorf("the target holds %s %s %s %v", got.P.Data, got.L, got.M, got.Nodes[7].Data)
	}
}

type heldTagged struct {
	Renamed any `msgpack:"other,omitempty"`
	Aliased any `msgpack:"one,alias:two"`
	Quoted  any `msgpack:"'a,b'"`
	Skipped any `msgpack:"-"`
	Custom  any `iq:"custom"`
	Both    any `msgpack:"lib" iq:"mine"`
	Plain   any
	hidden  any //nolint:unused // the library must not decode into it
}

type (
	HeldA     struct{ A, Shared any }
	HeldB     struct{ B, Shared any }
	HeldDeep  struct{ HeldA }
	HeldPtr   struct{ *HeldB }
	HeldCoded struct{ C any }
	heldLower struct{ Low any }
)

// EncodeMsgpack keeps the library from inlining a HeldCoded, though it decodes
// one by its fields.
func (HeldCoded) EncodeMsgpack(e *mp.Encoder) error { return e.EncodeNil() }

type (
	HeldMore struct {
		A any `msgpack:"a,alias:aa"`
		B any
	}
	HeldOver struct {
		B, C any
		HeldMore
	}
	HeldThree struct {
		*HeldOver
		D any `msgpack:"d,omitempty"`
	}
	HeldArray struct {
		_msgpack struct{} `msgpack:",as_array"` //nolint:unused // read by the library
		P, Q     any
	}
	HeldList struct {
		V    any
		Next *HeldList
		List []HeldList
	}
	HeldAny  any
	HeldNest struct {
		N HeldThree
		M *HeldOver
	}
	HeldSelf  struct{ X, Y any }
	HeldSelf2 struct{ Y, Z any }
)

func (*HeldSelf) UnmarshalMsgpack([]byte) error  { return nil }
func (*HeldSelf2) UnmarshalMsgpack([]byte) error { return nil }

// heldShapes are struct types whose fields the library finds in different ways.
func heldShapes() []any {
	return []any{
		heldTagged{},
		HeldMore{},
		HeldOver{},
		HeldThree{},
		HeldArray{},
		HeldList{},
		HeldNest{},
		struct{ HeldA }{},
		struct{ HeldDeep }{},
		struct{ *HeldB }{},
		struct{ HeldPtr }{},
		struct{ heldLower }{},
		struct{ HeldCoded }{},
		struct{ HeldThree }{},
		struct{ *HeldThree }{},
		struct{ HeldList }{},
		struct{ HeldAny }{},
		struct {
			HeldA
			HeldB // Shared is taken, so this one is a field of its own
		}{},
		struct {
			HeldA
			HeldB `msgpack:",inline"`
		}{},
		struct {
			HeldA `msgpack:",noinline"`
			X     any
		}{},
		struct {
			HeldA `msgpack:"named"`
			A     any // after it, so it has the name
		}{},
		struct {
			A any
			HeldA
		}{},
		struct {
			X any
			A any `msgpack:"X"`
		}{},
		struct {
			HeldMore
			HeldOver
		}{},
		struct {
			HeldOver `msgpack:",inline"`
			HeldMore `msgpack:",inline"`
		}{},
		struct {
			B        any
			HeldMore `msgpack:"named,inline"`
		}{},
		struct {
			HeldMore `msgpack:"named,noinline,alias:two"`
			A        any
		}{},
		struct {
			*HeldMore `msgpack:"named,alias:two"`
		}{},
		struct {
			*HeldMore `msgpack:",noinline"`
			*HeldOver
		}{},
		struct {
			HeldSelf
			HeldSelf2
			V any
		}{},
		struct {
			HeldArray
			V any
		}{},
		struct {
			*HeldList
			V any
		}{},
		struct {
			HeldAny `msgpack:"named"`
		}{},
		struct {
			X any `iq:"one,alias:two"`
			A any `iq:"-"`
			B any `msgpack:",omitempty" iq:"named"`
		}{},
		struct {
			X any `msgpack:"one,alias:a"`
			A any `msgpack:"a"`
			B any `msgpack:"A,alias:one"`
		}{},
		struct {
			X any `msgpack:",intern"`
			A any `msgpack:"'a,b',omitempty,alias:'a'"`
		}{},
		struct {
			X any `msgpack:"-,"`
			A any `msgpack:" a"`
			B any `msgpack:"B:C"`
			C any `msgpack:"alias:d"`
		}{},
		struct {
			HeldMore `msgpack:"-"`
			A        any
		}{},
		struct {
			HeldMore `iq:"-"`
			A        any
		}{},
		struct {
			HeldMore `iq:",noinline"`
			A        any
		}{},
	}
}

// TestTheWalkFindsTheFieldsTheLibraryDecodes holds the codec's table of a
// struct's fields to the library's own, which it does not export. For each name
// a body could have, the library alone shows which interfaces it fills. With a
// value in every interface, the codec must fill those, leave every other as it
// was, and write to none of the values.
func TestTheWalkFindsTheFieldsTheLibraryDecodes(t *testing.T) {
	names := []string{
		"", "other", "Renamed", "one", "two", "Aliased", "a,b", "Quoted", "-", "Skipped", "custom", "Custom", "lib", "mine", "Both",
		"Plain", "hidden", "a", "aa", " a", "A", "B", "C", "d", "D", "P", "Q", "V", "X", "Y", "Z", "N", "M", "Next", "List", "Shared", "Low", "named",
		"HeldA", "HeldB", "HeldDeep", "HeldPtr", "HeldCoded", "heldLower", "HeldMore", "HeldOver", "HeldThree", "HeldArray", "HeldList", "HeldAny",
		"HeldSelf", "HeldSelf2", "alias", "inline", "_msgpack",
	}
	one := []byte("new")
	inner := map[string]any{"a": one, "A": one, "B": one, "C": one, "d": 1, "Shared": one, "X": one, "Y": one, "Z": 3, "P": 1, "Q": one, "V": one}
	c := iqmsgpack.New()
	bodies := map[string][]byte{}
	add := func(v any) {
		body, err := c.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		bodies[fmt.Sprintf("%v", v)] = body
	}
	for _, name := range names {
		for _, v := range []any{one, inner, []any{inner}, []any{1, one, 3}} {
			add(map[string]any{name: v})
		}
	}
	for n := 1; n < 10; n++ { // an empty array clears the struct
		list := make([]any, n)
		for i := range list {
			list[i] = []byte{byte(i)}
		}
		add(list)
	}
	for _, shape := range heldShapes() {
		typ := reflect.TypeOf(shape)
		for _, tag := range []string{"", "iq"} {
			c := iqmsgpack.NewWithConfig(iqmsgpack.Config{StructTag: tag})
			for what, body := range bodies {
				want, got := reflect.New(typ), reflect.New(typ)
				heldFill(want, 0)
				heldFill(got, 0)
				d := mp.NewDecoder(bytes.NewReader(body))
				d.SetCustomStructTag(tag)
				slots, filled := heldSlots(got.Elem()), heldSlots(want.Elem())
				werr := d.Decode(want.Interface())
				kept := make([][]byte, len(slots))
				for i, s := range slots {
					kept[i] = []byte("kept")
					s.Set(reflect.ValueOf(kept[i]))
				}
				err := c.Unmarshal(body, got.Interface())
				if (err != nil) != (werr != nil) {
					t.Errorf("%v, tag %q, %s: the codec gives %v and the library %v", typ, tag, what, err, werr)
					continue
				}
				for i, s := range slots {
					if string(kept[i]) != "kept" {
						t.Errorf("%v, tag %q, %s: the value interface %d held is now %q", typ, tag, what, i, kept[i])
					}
					if err != nil {
						continue
					}
					v := any([]byte("kept"))
					if !filled[i].IsNil() {
						v = filled[i].Interface()
					}
					if !reflect.DeepEqual(s.Interface(), v) {
						t.Errorf("%v, tag %q, %s: interface %d holds %v, want %v", typ, tag, what, i, s, v)
					}
				}
			}
		}
	}
}

// heldFill points every pointer in v at something, a few levels down, and
// gives every slice one element and room for another.
func heldFill(v reflect.Value, depth int) {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() && v.CanSet() && depth < 4 {
			v.Set(reflect.New(v.Type().Elem()))
		}
		if !v.IsNil() {
			heldFill(v.Elem(), depth+1)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			heldFill(v.Field(i), depth+1)
		}
	case reflect.Slice:
		if v.CanSet() && depth < 4 {
			v.Set(reflect.MakeSlice(v.Type(), 1, 2))
			heldFill(v.Index(0), depth+1)
		}
	default:
	}
}

// heldSlots returns the interfaces in v that can be set.
func heldSlots(v reflect.Value) []reflect.Value {
	var s []reflect.Value
	switch v.Kind() {
	case reflect.Interface:
		if v.CanSet() {
			s = append(s, v)
		}
	case reflect.Pointer:
		s = heldSlots(v.Elem())
	case reflect.Struct:
		for i := range v.NumField() {
			s = append(s, heldSlots(v.Field(i))...)
		}
	case reflect.Slice:
		for i := range v.Len() {
			s = append(s, heldSlots(v.Index(i))...)
		}
	default:
	}
	return s
}

type (
	heldRegStruct struct{ Meta any }
	heldRegSlice  []any
	heldRegArray  [2]any
	heldRegMap    map[string]any
)

// TestTheWalkGoesOnPastATypeWithARegisteredDecoder: an application can register
// a decoder with the library for a type that has no method to show for it, and
// then the body has for it whatever that decoder reads. The walk stopped there,
// so the interfaces after it were not cleared.
func TestTheWalkGoesOnPastATypeWithARegisteredDecoder(t *testing.T) {
	encode := func(e *mp.Encoder, _ reflect.Value) error { return e.EncodeNil() }
	decode := func(d *mp.Decoder, _ reflect.Value) error { return d.Skip() }
	mp.Register(heldRegStruct{}, encode, decode)
	mp.Register(heldRegSlice{}, encode, decode)
	mp.Register(heldRegArray{}, encode, decode)
	mp.Register(heldRegMap{}, encode, decode)

	type target struct {
		Struct heldRegStruct
		Slice  heldRegSlice
		Array  heldRegArray
		Map    heldRegMap
		Data   any
	}
	c := iqmsgpack.New()
	for what, wire := range map[string][]byte{
		"a number":               {0x07},
		"a nil":                  {0xc0},
		"a str":                  {0xd9, 0x01, 's'},
		"a bin":                  {0xc4, 0x02, 0xc4, 0x01},
		"an extension":           {0xc7, 0x02, 0x2b, 0x92, 0x01},
		"an empty array":         {0x90},
		"an array of one":        {0x91, 0x01},
		"an array of three":      {0x93, 0x01, 0x91, 0x01, 0xa1, 's'},
		"a map":                  {0x81, 0xa4, 'M', 'e', 't', 'a', 0x01},
		"a map with number keys": {0x82, 0x01, 0x91, 0x01, 0xa4, 'M', 'e', 't', 'a', 0x01},
	} {
		for _, field := range []string{"Struct", "Slice", "Array", "Map"} {
			body := func(data string) []byte {
				b := append([]byte{0x82, 0xa0 | byte(len(field))}, field...)
				return append(append(append(b, wire...), 0xa4, 'D', 'a', 't', 'a', 0xc4, byte(len(data))), data...)
			}
			got := target{Struct: heldRegStruct{"m"}, Slice: heldRegSlice{"s"}, Array: heldRegArray{"a"}, Map: heldRegMap{"k": "m"}}
			if err := c.Unmarshal(body("AAAA"), &got); err != nil {
				t.Fatalf("%s for %s: %v", what, field, err)
			}
			kept := got.Data.([]byte)
			if err := c.Unmarshal(body("BBBB"), &got); err != nil {
				t.Errorf("%s for %s: the second message: %v", what, field, err)
			}
			if string(kept) != "AAAA" {
				t.Errorf("%s for %s: the bytes kept from the first message are now %q", what, field, kept)
			}
		}
	}
}

// TestAHeldMapCostsNothing: what a body costs does not depend on the size of a
// map an interface holds, or on that times how often the body has the field.
func TestAHeldMapCostsNothing(t *testing.T) {
	const size, repeats = 10_000, 1000
	mine := make(heldMap, size)
	for i := range size {
		mine[strconv.Itoa(i)] = i
	}
	body := append([]byte{0xde, repeats >> 8, repeats & 0xff}, bytes.Repeat([]byte{0xa1, 'N', 0x80}, repeats)...)
	c := iqmsgpack.New()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 10 {
		target := struct{ N heldNamer }{mine}
		_ = c.Unmarshal(body, &target) // refused; only what it costs matters here
	}
	runtime.ReadMemStats(&after)
	if got := (after.TotalAlloc - before.TotalAlloc) / 10; got > 64<<10 {
		t.Errorf("a %d-byte body costs %d bytes for a map of %d", len(body), got, size)
	}
	if len(mine) != size {
		t.Errorf("the map now has %d entries", len(mine))
	}
}

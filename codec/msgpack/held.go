package msgpack

import (
	"encoding"
	"encoding/binary"
	"errors"
	"reflect"

	mp "github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/tagparser/v2"
)

// This file keeps a decode from writing to what an interface in its target
// holds.
//
// The library decodes into the value a non-nil interface holds. That value is
// not addressable, so for most of them it panics or returns an error, but for
// some it writes first: it reads a bin or str over the bytes of a []byte before
// it panics, and it puts a map's entries in a map and succeeds. The value may
// be one the caller took from the target after an earlier message, so clearing
// the interface once the decode has failed is too late.
//
// So the body is walked against the target first (heldWalk), as the library
// will decode it, and each interface the body has a value for is set to nil.
// The body leads: what it does not name is not read or written, as another
// goroutine may be using a value two targets share, and the work is bounded by
// the body, not by what an earlier message left in the target.

// heldWalk is one walk of the body b, which Validate has accepted, at i. Where
// the library changes the target's shape before it decodes further (a nil over
// a pointer, a struct or a slice, or another length for a slice), so does the
// walk, so a field the body has twice is cleared where the library will write
// it the second time.
type heldWalk struct {
	c *msgpackCodec
	b []byte
	i int
}

// clearHeld sets to nil each interface in the target t that data has a value
// for. A target with nothing in it, as codec.Typed's is, holds none.
func (c *msgpackCodec) clearHeld(data []byte, t any) {
	if v := reflect.ValueOf(t).Elem(); !v.IsZero() {
		w := heldWalk{c: c, b: data}
		w.clear(v)
	}
}

// clear prepares v for the value at w.i, and leaves w.i after it. A value that
// is not what v's kind suggests is skipped, and the walk goes on: v's type may
// have a decoder the application registered with the library, which this
// package cannot see. Where it has none, the library stops there, and what is
// cleared further on is part of what a failed decode leaves behind.
func (w *heldWalk) clear(v reflect.Value) {
	if !w.c.reachesInterface(v.Type()) {
		w.skip(1)
		return
	}
	switch v.Kind() {
	case reflect.Interface:
		w.iface(v)
	case reflect.Pointer:
		switch {
		case v.IsNil(): // the library points it at something new
			w.skip(1)
		case w.b[w.i] == codeNil:
			w.i++
			setZero(v)
		default:
			w.clear(v.Elem())
		}
	case reflect.Struct:
		w.structure(v)
	case reflect.Slice:
		w.slice(v)
	case reflect.Array:
		if n, kind := w.header(); kind == kindArray && n <= v.Len() {
			w.elems(v, n)
		} else {
			w.rest(n, kind)
		}
	default: // no other kind reaches an interface
		w.skip(1)
	}
}

// iface clears the interface v, unless it holds a non-nil pointer, which the
// library decodes into, and the body has something to decode into it.
func (w *heldWalk) iface(v reflect.Value) {
	if v.IsNil() {
		w.skip(1)
		return
	}
	if w.b[w.i] != codeNil && !holdsValue(v) {
		w.clear(v.Elem())
		return
	}
	setZero(v)
	w.skip(1)
}

// structure walks a struct: a map of its fields, or an array of all of them.
func (w *heldWalk) structure(v reflect.Value) {
	n, kind := w.header()
	switch {
	case kind == kindNil, kind == kindArray && n == 0:
		setZero(v)
	case kind == kindMap:
		fields := w.c.fieldsOf(v.Type())
		for range n {
			if name, ok := w.name(); ok {
				w.field(v, fields.byName[string(name)])
			} else {
				w.skip(2)
			}
		}
	case kind == kindArray && n == len(w.c.fieldsOf(v.Type()).list):
		for _, f := range w.c.fieldsOf(v.Type()).list {
			w.field(v, f)
		}
	default:
		w.rest(n, kind)
	}
}

// field walks the field f of the struct v, or skips the value when the struct
// has no such field (f is nil).
func (w *heldWalk) field(v reflect.Value, f *heldField) {
	if f == nil || !f.reaches {
		w.skip(1)
		return
	}
	for i, x := range f.index {
		if i > 0 && v.Kind() == reflect.Pointer {
			if v.IsNil() { // the library points it at something new
				w.skip(1)
				return
			}
			v = v.Elem()
		}
		v = v.Field(x)
	}
	w.clear(v)
}

// slice walks a slice, and gives it the length and, for more elements than it
// has room for, the array the library would. Growing it here leaves the array
// it grows out of as it is.
func (w *heldWalk) slice(v reflect.Value) {
	n, kind := w.header()
	switch {
	case kind == kindNil:
		setZero(v)
		return
	case kind != kindArray, !v.CanSet(): // a slice in an interface is never walked into
		w.rest(n, kind)
		return
	case n > v.Cap():
		v.SetLen(v.Cap())
		v.Grow(n - v.Len())
		v.SetLen(n)
	case n > 0 || !v.IsNil():
		v.SetLen(n)
	}
	w.elems(v, n)
}

func (w *heldWalk) elems(v reflect.Value, n int) {
	for i := range n {
		w.clear(v.Index(i))
	}
}

// setZero sets v to its zero value when it can be set, as the library can only
// then. A value an interface holds or an unexported field cannot.
func setZero(v reflect.Value) {
	if v.CanSet() {
		v.SetZero()
	}
}

// What header finds.
const (
	kindOther = iota // not a container: header reads nothing
	kindNil
	kindArray
	kindMap
)

const codeNil = 0xc0

// header reads a nil or the header of an array or a map, and returns how many
// elements or pairs follow.
func (w *heldWalk) header() (n, kind int) {
	switch b := w.b[w.i]; {
	case b == codeNil:
		w.i++
		return 0, kindNil
	case b >= 0x80 && b <= 0x8f:
		w.i++
		return int(b & 0x0f), kindMap
	case b >= 0x90 && b <= 0x9f:
		w.i++
		return int(b & 0x0f), kindArray
	case b == 0xdc, b == 0xdd:
		w.i++
		return w.length(2 << (b - 0xdc)), kindArray
	case b == 0xde, b == 0xdf:
		w.i++
		return w.length(2 << (b - 0xde)), kindMap
	default:
		return 0, kindOther
	}
}

// name reads a field name as the library does: a str, a bin, or a nil for the
// empty name. It returns false for anything else, which the library refuses.
func (w *heldWalk) name() ([]byte, bool) {
	var n int
	switch b := w.b[w.i]; {
	case b == codeNil:
		w.i++
		return nil, true
	case b >= 0xa0 && b <= 0xbf:
		w.i++
		n = int(b & 0x1f)
	case b >= 0xc4 && b <= 0xc6:
		w.i++
		n = w.length(1 << (b - 0xc4))
	case b >= 0xd9 && b <= 0xdb:
		w.i++
		n = w.length(1 << (b - 0xd9))
	default:
		return nil, false
	}
	w.i += n
	return w.b[w.i-n : w.i], true
}

// length reads a size-byte length. Validate has bounded it by the body's.
func (w *heldWalk) length(size int) int {
	p := w.b[w.i:]
	w.i += size
	switch size {
	case 1:
		return int(p[0])
	case 2:
		return int(binary.BigEndian.Uint16(p))
	default:
		return int(binary.BigEndian.Uint32(p))
	}
}

// rest moves past what is left of a value whose header gave n and kind.
func (w *heldWalk) rest(n, kind int) {
	switch kind {
	case kindOther:
		w.skip(1)
	case kindMap:
		w.skip(2 * n)
	default:
		w.skip(n)
	}
}

// skip moves past the next values, left of them. It counts what is left to
// read, like Validate, so it does not recurse.
func (w *heldWalk) skip(left int) {
	for ; left > 0; left-- {
		if n, kind := w.header(); kind != kindOther {
			if kind == kindMap {
				n *= 2
			}
			left += n
			continue
		}
		b := w.b[w.i]
		w.i++
		switch {
		case b <= 0x7f, b >= 0xe0, b == 0xc2, b == 0xc3: // fixint, false, true
		case b <= 0xbf: // fixstr
			w.i += int(b & 0x1f)
		case b <= 0xc6: // bin
			n := w.length(1 << (b - 0xc4)) // moves w.i itself
			w.i += n
		case b <= 0xc9: // ext, and its type
			n := w.length(1 << (b - 0xc7))
			w.i += n + 1
		case b <= 0xcb: // float
			w.i += 4 << (b - 0xca)
		case b <= 0xcf: // uint
			w.i += 1 << (b - 0xcc)
		case b <= 0xd3: // int
			w.i += 1 << (b - 0xd0)
		case b <= 0xd8: // fixext, and its type
			w.i += 1<<(b-0xd4) + 1
		default: // str
			n := w.length(1 << (b - 0xd9))
			w.i += n
		}
	}
}

// holdsValue reports whether the interface i holds something the library
// should not decode into: anything but a non-nil pointer, and the pointer
// errors.New returns, which the library itself puts in an error.
func holdsValue(i reflect.Value) bool {
	if i.IsNil() {
		return false
	}
	h := i.Elem()
	return h.Kind() != reflect.Pointer || h.IsNil() || h.Type() == errorStringType
}

// reachesInterface reports whether a value of type t can hold, where the
// library writes, an interface. It is most of what a target that cannot costs.
func (c *msgpackCodec) reachesInterface(t reflect.Type) bool {
	if r, ok := c.reaches.Load(t); ok {
		return r.(bool)
	}
	r := reachesInterface(t, map[reflect.Type]struct{}{})
	c.reaches.Store(t, r)
	return r
}

// reachesInterface goes where the library writes: not into maps, whose values
// the library makes afresh, nor into a type that decodes itself. seen stops it
// on a recursive type.
func reachesInterface(t reflect.Type, seen map[reflect.Type]struct{}) bool {
	if _, ok := seen[t]; ok {
		return false
	}
	seen[t] = struct{}{}
	switch t.Kind() {
	case reflect.Interface:
		return true
	case reflect.Pointer:
		return reachesInterface(t.Elem(), seen)
	case reflect.Slice, reflect.Array:
		return !decodesItself(t) && reachesInterface(t.Elem(), seen)
	case reflect.Struct:
		if decodesItself(t) {
			return false
		}
		for f := range t.Fields() {
			if (f.IsExported() || f.Anonymous) && reachesInterface(f.Type, seen) {
				return true
			}
		}
	default: // a scalar, or a map
	}
	return false
}

// heldFields are the fields the library decodes a struct type into: by the
// names a map may have for them, and in the order an array has them.
type heldFields struct {
	byName map[string]*heldField
	list   []*heldField
}

type heldField struct {
	name  string
	index []int
	// reaches is whether the field reaches an interface (reachesInterface).
	reaches bool
}

func (c *msgpackCodec) fieldsOf(t reflect.Type) *heldFields {
	if f, ok := c.fields.Load(t); ok {
		return f.(*heldFields)
	}
	f := c.buildFields(t)
	c.fields.Store(t, f)
	return f
}

// buildFields is vmihailenco/msgpack v5.4.1's getFields, which it does not
// export, for a decoder: the same tags, aliases, embedded structs and shadowed
// names. TestTheWalkFindsTheFieldsTheLibraryDecodes holds the two together. The
// library also does not inline an embedded struct whose type has only an encoder
// or a decoder registered with it, which it does not let this package see.
func (c *msgpackCodec) buildFields(t reflect.Type) *heldFields {
	fs := &heldFields{byName: make(map[string]*heldField, t.NumField())}
	for sf := range t.Fields() {
		s := sf.Tag.Get("msgpack")
		if s == "" && c.cfg.StructTag != "" {
			s = sf.Tag.Get(c.cfg.StructTag)
		}
		tag := tagparser.Parse(s)
		if tag.Name == "-" || !sf.IsExported() && !sf.Anonymous {
			continue
		}
		f := &heldField{name: tag.Name, index: sf.Index, reaches: c.reachesInterface(sf.Type)}
		if f.name == "" {
			f.name = sf.Name
		}
		if sf.Anonymous && !tag.HasOption("noinline") && c.inline(fs, sf, tag.HasOption("inline")) {
			fs.byName[f.name] = f
			continue
		}
		fs.add(f)
		if alias, ok := tag.Options["alias"]; ok {
			fs.byName[alias] = f
		}
	}
	return fs
}

func (fs *heldFields) add(f *heldField) {
	fs.byName[f.name] = f
	fs.list = append(fs.list, f)
}

// inline adds the fields of the embedded struct sf to fs, and reports whether
// the library does. It does for a struct with no encoding of its own that has
// no name fs has already, and when the tag says so (forced), without the
// fields fs has.
func (c *msgpackCodec) inline(fs *heldFields, sf reflect.StructField, forced bool) bool {
	t := sf.Type
	if !forced && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct || !forced && (decodesItself(t) || encodesItself(t)) {
		return false
	}
	inner := c.buildFields(t).list
	if !forced {
		for _, f := range inner {
			if _, ok := fs.byName[f.name]; ok {
				return false
			}
		}
	}
	for _, f := range inner {
		if _, ok := fs.byName[f.name]; ok && forced {
			continue
		}
		f.index = append(sf.Index[:len(sf.Index):len(sf.Index)], f.index...)
		fs.add(f)
	}
	return true
}

// decodesItself reports whether the library decodes a t through a method of
// t or *t rather than by its fields or elements.
func decodesItself(t reflect.Type) bool {
	return hasMethods(t, customDecoderType, unmarshalerType, binaryUnmarshalerType, textUnmarshalerType)
}

// encodesItself is decodesItself for encoding.
func encodesItself(t reflect.Type) bool {
	return hasMethods(t, customEncoderType, marshalerType, binaryMarshalerType, textMarshalerType)
}

// hasMethods reports whether t or *t implements any of the interfaces.
func hasMethods(t reflect.Type, interfaces ...reflect.Type) bool {
	p := reflect.PointerTo(t)
	for _, i := range interfaces {
		if t.Implements(i) || p.Implements(i) {
			return true
		}
	}
	return false
}

var (
	customDecoderType     = reflect.TypeFor[mp.CustomDecoder]()
	unmarshalerType       = reflect.TypeFor[mp.Unmarshaler]()
	binaryUnmarshalerType = reflect.TypeFor[encoding.BinaryUnmarshaler]()
	textUnmarshalerType   = reflect.TypeFor[encoding.TextUnmarshaler]()

	customEncoderType   = reflect.TypeFor[mp.CustomEncoder]()
	marshalerType       = reflect.TypeFor[mp.Marshaler]()
	binaryMarshalerType = reflect.TypeFor[encoding.BinaryMarshaler]()
	textMarshalerType   = reflect.TypeFor[encoding.TextMarshaler]()

	errorStringType = reflect.TypeOf(errors.New(""))
)

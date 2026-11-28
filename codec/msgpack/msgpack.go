// Package msgpack encodes message bodies as MessagePack.
//
// What it deliberately does NOT do:
//
//   - **No schema.** MessagePack is self-describing and carries no schema
//     identifier, so nothing here resolves, registers or negotiates one.
//     Schemer is not implemented. A field renamed on one side is a field
//     missing on the other, and the format cannot tell you which.
//   - **No extension-type registry.** MessagePack's ext types (the 0xc7–0xc9
//     and 0xd4–0xd8 families) pass through the validator as opaque payloads,
//     and the decoder resolves whatever the library resolves — time.Time by
//     default. Registering an application ext type is the caller's business
//     with the library's own API, not a surface this package adds. An ext
//     decoder that reads its payload from the decoder rather than as bytes
//     is refused a payload that starts with a map header or a nil and is not
//     exactly one map within the limits, and an extension inside such a
//     payload that the library would read as a map is refused too, so a
//     map[string]map[string]int target refuses an extension holding a map
//     whose value is another such extension (see Untrusted input).
//   - **No canonical form.** Map keys are sorted (SetSortMapKeys), so one
//     build's output is a function of the value, which is what a dedup key
//     computed and compared inside one deployment needs. MessagePack itself
//     defines no canonical encoding — an integer has several valid widths and
//     a string several valid length prefixes — so a body from another
//     implementation may be byte-different and value-identical.
//   - **No struct-tag reinvention.** The library's `msgpack:"..."` tags apply;
//     this package does not add a tag of its own.
//
// # Untrusted input (the security checks)
//
// This is the codec for which the specification's "decoders enforce size and count limits
// BEFORE allocation" is not a formality. MessagePack containers carry an
// element COUNT in their header, and the library allocates from it:
// github.com/vmihailenco/msgpack/v5 v5.4.1 handed a five-byte body —
// `dd ff ff ff ff`, an array32 claiming 4,294,967,295 elements — allocated
// **64 GiB** before returning EOF, and the map32 of the same shape ended the
// measuring process with `signal: killed`. Five bytes.
//
// So every body is walked by Validate before the library sees it. The walk is
// iterative (no recursion, so a nesting depth cannot exhaust the stack while
// the depth limit is being checked) and enforces four things:
//
//   - MaxBytes against len(data), before anything else;
//   - every declared length and count against the bytes that REMAIN — an
//     array of n elements needs at least n more bytes and a map of n pairs at
//     least 2n, so a count the input cannot justify is refused at the header
//     rather than allocated from;
//   - MaxElements over the whole body, which bounds the total work;
//   - MaxDepth on container nesting.
//
// The walk takes an extension's payload as opaque bytes, and the library
// does too except in one place: decoding into a map, it skips an extension's
// header and reads the payload as the map, with the pairs read on past the
// payload's length. An eight-byte body, an extension whose payload is a map32
// header claiming 4,294,967,295 pairs, ended the process that way ("fatal
// error: out of memory"). The validator cannot refuse such a body (about one
// timestamp in 12 has a payload that starts with a map header), so Unmarshal
// lets the library read a payload as a map only when the payload is exactly
// one map, or a nil, within the limits left where the extension sits; any
// other such read is a *codec.DecodeError before the library allocates from
// it. The values of such a payload count against MaxElements with the rest of
// the body, in Validate as in Unmarshal, so the limit holds for the whole body
// however many such extensions it carries. A payload inside such a payload is
// never read as a map.
//
// Validate is exported because it is useful without a decode — a driver
// deciding whether to hand a body on can ask — and because a check nobody can
// call from outside is a check nobody tests.
//
// All values returned by this package are stateless and safe for concurrent
// use by multiple goroutines.
package msgpack

import (
	"encoding"
	"fmt"
	"io"
	"reflect"
	"sync"

	mp "github.com/vmihailenco/msgpack/v5"

	"github.com/iqhive/iqmq/codec"
	"github.com/iqhive/iqmq/internal/errcode"
)

// Content types this package produces and accepts. MessagePack has no IANA
// registration, so all three spellings are in the wild; Register installs the
// codec under each.
const (
	// ContentType is the media type Marshal produces.
	ContentType = "application/msgpack"
	// ContentTypeVendor is the vendor-tree spelling.
	ContentTypeVendor = "application/vnd.msgpack"
	// ContentTypeX is the experimental-tree spelling.
	ContentTypeX = "application/x-msgpack"
)

// Defaults for Config.
const (
	// DefaultMaxBytes is the largest body Unmarshal will decode.
	DefaultMaxBytes = 8 << 20
	// DefaultMaxElements is the largest number of values (scalars, keys and
	// container headers) one body may contain.
	DefaultMaxElements = 1 << 20
	// DefaultMaxDepth is the deepest container nesting one body may contain.
	DefaultMaxDepth = 64
)

// Errors this package reports.
var (
	// ErrTooLarge (MessageTooLarge) reports a body over Config.MaxBytes,
	// before anything is allocated from it.
	ErrTooLarge = errcode.New(errcode.MessageTooLarge, "codec/msgpack: body exceeds the configured maximum")
	// ErrTooManyElements (MessageTooLarge) reports a body whose total value
	// count is over Config.MaxElements.
	ErrTooManyElements = errcode.New(errcode.MessageTooLarge, "codec/msgpack: body exceeds the configured element count")
	// ErrTooDeep (MessageTooLarge) reports container nesting over
	// Config.MaxDepth.
	ErrTooDeep = errcode.New(errcode.MessageTooLarge, "codec/msgpack: body exceeds the configured nesting depth")
	// ErrMalformed (CorruptMessage) reports a body the validator refused: a
	// truncated value, a length or count the input cannot justify, a reserved
	// header byte, or bytes after the top-level value. It is wrapped in a
	// *codec.DecodeError by Unmarshal.
	ErrMalformed = errcode.New(errcode.CorruptMessage, "codec/msgpack: malformed body")
)

// Config configures the codec. The zero value is the default configuration.
type Config struct {
	// MaxBytes is the largest body Unmarshal decodes. Zero means
	// DefaultMaxBytes; negative removes the limit.
	MaxBytes int
	// MaxElements is the largest total value count one body may contain.
	// Zero means DefaultMaxElements; negative removes the limit.
	MaxElements int
	// MaxDepth is the deepest container nesting. Zero means DefaultMaxDepth;
	// negative removes the limit, which also removes the bound on the
	// validator's own stack.
	MaxDepth int
	// StructTag is the struct tag key. Empty means the library's own
	// "msgpack".
	StructTag string
	// ArrayEncodedStructs encodes a struct as an array of its field values
	// rather than a map of name to value. It is smaller and faster and is NOT
	// the default, because it makes field order part of the wire contract:
	// adding a field in the middle silently reinterprets every later one.
	ArrayEncodedStructs bool
	// OmitEmpty omits zero-valued struct fields.
	OmitEmpty bool
}

func (c Config) limits() limits {
	l := limits{bytes: c.MaxBytes, elements: c.MaxElements, depth: c.MaxDepth}
	if c.MaxBytes == 0 {
		l.bytes = DefaultMaxBytes
	}
	if c.MaxElements == 0 {
		l.elements = DefaultMaxElements
	}
	if c.MaxDepth == 0 {
		l.depth = DefaultMaxDepth
	}
	return l
}

// limits is the resolved form of the three limits. A negative value means
// unlimited.
type limits struct {
	bytes    int
	elements int
	depth    int
}

// New returns the codec with the default configuration.
func New() codec.Codec { return NewWithConfig(Config{}) }

// NewWithConfig returns the codec configured by c.
func NewWithConfig(c Config) codec.Codec {
	return &msgpackCodec{
		cfg: c,
		lim: c.limits(),
		encoders: sync.Pool{New: func() any {
			e := mp.NewEncoder(nil)
			// Sorted map keys make one build's output a function of the
			// value, which is what dedup keys and content hashes need.
			e.SetSortMapKeys(true)
			e.SetOmitEmpty(c.OmitEmpty)
			e.UseArrayEncodedStructs(c.ArrayEncodedStructs)
			if c.StructTag != "" {
				e.SetCustomStructTag(c.StructTag)
			}
			return e
		}},
		decoders: sync.Pool{New: func() any {
			st := new(decState)
			st.d = mp.NewDecoder(&st.r)
			if c.StructTag != "" {
				st.d.SetCustomStructTag(c.StructTag)
			}
			return st
		}},
	}
}

// Typed returns the codec bound to T, the generic shape.
func Typed[T any]() codec.Typed[T] { return codec.Adapt[T](New()) }

// TypedWithConfig returns the configured codec bound to T.
func TypedWithConfig[T any](c Config) codec.Typed[T] { return codec.Adapt[T](NewWithConfig(c)) }

// Register installs the codec in r under all three spellings of its content
// type.
func Register(r *codec.Registry) error {
	c := New()
	if err := r.Register(c); err != nil {
		return err
	}
	if err := r.RegisterAs(ContentTypeVendor, c); err != nil {
		return err
	}
	return r.RegisterAs(ContentTypeX, c)
}

// msgpackCodec holds the resolved configuration and the encoder and decoder
// pools. It is immutable after construction; the pools are safe for
// concurrent use.
type msgpackCodec struct {
	cfg      Config
	lim      limits
	encoders sync.Pool
	decoders sync.Pool
	// writers keeps the append path's writer off the heap.
	writers sync.Pool
}

// ContentType implements codec.Codec.
func (*msgpackCodec) ContentType() string { return ContentType }

// Marshal implements codec.Codec.
func (c *msgpackCodec) Marshal(v any) ([]byte, error) {
	return c.AppendMarshal(nil, v)
}

// AppendMarshal implements codec.Appender.
//
// The library encodes to an io.Writer, so the value is written straight into
// the caller's buffer with no intermediate copy. The pinned failure
// contract is honoured by returning the caller's own slice header on failure:
// the encoder may have written a partial value past the caller's length, and
// those bytes are garbage the caller cannot see and the next append
// overwrites.
func (c *msgpackCodec) AppendMarshal(dst []byte, v any) ([]byte, error) {
	w, _ := c.writers.Get().(*appendWriter)
	if w == nil {
		w = new(appendWriter)
	}
	w.b = dst
	e, _ := c.encoders.Get().(*mp.Encoder)
	// ResetWriter, not Reset: Reset (and ResetDict) zero the encoder's FLAGS
	// and struct tag, so an encoder configured once in the pool's New and then
	// Reset per call encodes with the library's defaults -- unsorted map keys
	// included. Watched: TestContract/Determinism failed with two different
	// orderings of the same two-key map.
	e.ResetWriter(w)
	err := e.Encode(codec.Indirect(v))
	out := w.b
	w.b = nil
	c.writers.Put(w)
	// The encoder holds a reference to w until it is reset, so it is cleared
	// before being returned to the pool: a pooled encoder pointing at a
	// pooled writer is how two publications come to share a buffer.
	e.ResetWriter(nil)
	c.encoders.Put(e)
	if err != nil {
		return dst, err
	}
	return out, nil
}

// Unmarshal implements codec.Codec.
//
// The body is validated before the library sees it, which is the specification's
// requirement and not a nicety: see the package comment for what five bytes
// of unvalidated input cost.
//
// The target is checked before the body, so a target that is not a non-nil
// pointer is codec.ErrNilTarget, the caller's error, whatever the body holds,
// and one that leads back to itself through an interface is InvalidArgument.
// Only the target is checked: a loop inside the value, such as a struct field
// holding its own address, still overflows the stack in vmihailenco/msgpack.
// A MessagePack nil decodes into a pointer as nil: Typed[*T] decodes a body
// that Typed[*T].Encode(nil) wrote to a nil *T (nilableTarget).
//
// A target used again keeps what an earlier decode put in it, and the
// library cannot decode into a value an interface holds unless it is a
// non-nil pointer. So, as encoding/json does, the interface v points at is
// set to nil first when it holds anything else; and when a decode fails
// (an error or a panic) and the target has such an interface deeper in it,
// Unmarshal sets every such interface to nil and decodes the body again,
// once. Unlike encoding/json, that second decode also clears such an
// interface in a field the body leaves out, and a decode method of the
// target's own (DecodeMsgpack, UnmarshalMsgpack and the like) runs in both
// decodes. A panic while decoding, the library's (such as a map key a
// map[any]any cannot hold) or one in the target's own decode method, is a
// *codec.DecodeError.
func (c *msgpackCodec) Unmarshal(data []byte, v any) error {
	t, err := nilableTarget(v)
	if err != nil {
		return err
	}
	st, _ := c.decoders.Get().(*decState)
	w := walker{lim: c.lim, collect: true, traps: st.r.traps[:0]}
	err = w.walk(data, 0, false)
	st.r.traps = w.traps
	if err != nil {
		c.decoders.Put(st)
		if errcode.CodeOf(err) == errcode.CorruptMessage {
			return &codec.DecodeError{ContentType: ContentType, Err: err}
		}
		return err
	}
	clearHeldAt(t)
	panicked, derr := decode(st, data, t)
	// The library panics on a held value of the body's own shape and returns
	// an error for one of another shape (an int where the body has a map, a
	// type whose decoder takes a pointer), so either may be a held value.
	if (panicked || derr != nil) && clearHeld(t, w.deepest) {
		if panicked {
			next, _ := c.decoders.Get().(*decState)
			next.r.traps, st.r.traps = st.r.traps, next.r.traps
			st = next
		}
		panicked, derr = decode(st, data, t)
	}
	if !panicked {
		// After a panic the library decoder's state is not known, so it is
		// left to the collector rather than pooled.
		c.decoders.Put(st)
	}
	if derr != nil {
		return &codec.DecodeError{ContentType: ContentType, Err: derr}
	}
	return nil
}

// decode runs the library's decoder over data into t, and returns a panic in
// it as an error.
func decode(st *decState, data []byte, t any) (panicked bool, err error) {
	st.r.reset(data)
	st.d.ResetReader(&st.r)
	defer func() {
		st.r.reset(nil)
		if p := recover(); p != nil {
			panicked, err = true, fmt.Errorf("msgpack: the decoder panicked: %v", p)
		}
	}()
	return false, st.d.Decode(t)
}

// clearHeldAt sets the interface the target t points at to nil when it holds a
// value the library cannot decode into (holdsValue). nilableTarget stops at
// such an interface.
func clearHeldAt(t any) {
	if e := reflect.ValueOf(t).Elem(); e.Kind() == reflect.Interface && holdsValue(e) && e.CanSet() {
		e.SetZero()
	}
}

// holdsValue reports whether the non-nil interface i holds something the
// library cannot decode into: anything but a non-nil pointer.
func holdsValue(i reflect.Value) bool {
	if i.IsNil() {
		return false
	}
	h := i.Elem()
	return h.Kind() != reflect.Pointer || h.IsNil()
}

// clearHeld sets to nil every interface in the target t that holds a value the
// library cannot decode into, and reports whether it set any. It goes where
// the library writes: through pointers and the pointers interfaces hold,
// struct fields, array elements and slice elements up to the slice's capacity
// (the library reuses them), no deeper than the body's deepest container. It
// does not go into maps, whose values the library makes afresh, nor into a
// type that decodes itself.
func clearHeld(t any, deepest int) bool {
	w := heldWalk{seen: map[heldKey]struct{}{}, deepest: deepest}
	w.value(reflect.ValueOf(t), 0)
	return w.cleared
}

// heldWalk is clearHeld's state. seen holds the pointers it has been through,
// so a target that leads back to itself is walked once.
type heldWalk struct {
	seen    map[heldKey]struct{}
	deepest int
	cleared bool
}

type heldKey struct {
	p uintptr
	t reflect.Type
}

// value walks v, which sits inside depth containers of the body.
func (w *heldWalk) value(v reflect.Value, depth int) {
	switch v.Kind() {
	case reflect.Interface:
		switch {
		case v.IsNil():
		case holdsValue(v):
			if v.CanSet() {
				v.SetZero()
				w.cleared = true
			}
		default:
			w.value(v.Elem(), depth)
		}
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		k := heldKey{v.Pointer(), v.Type()}
		if _, ok := w.seen[k]; ok {
			return
		}
		w.seen[k] = struct{}{}
		w.value(v.Elem(), depth)
	case reflect.Struct:
		if depth >= w.deepest || decodesItself(v.Type()) {
			return
		}
		t := v.Type()
		for i := range t.NumField() {
			switch f := t.Field(i); {
			case f.Anonymous:
				// An embedded struct's fields are the outer struct's.
				w.value(v.Field(i), depth)
			case f.IsExported():
				w.value(v.Field(i), depth+1)
			}
		}
	case reflect.Slice, reflect.Array:
		if depth >= w.deepest || scalar(v.Type().Elem().Kind()) || decodesItself(v.Type()) {
			return
		}
		if v.Kind() == reflect.Slice {
			v = v.Slice(0, v.Cap())
		}
		for i := range v.Len() {
			w.value(v.Index(i), depth+1)
		}
	default:
		// A scalar, or a map, whose values the library makes afresh.
	}
}

// decodesItself reports whether the library decodes a t through a method of
// t or *t rather than by its fields or elements.
func decodesItself(t reflect.Type) bool {
	for _, x := range []reflect.Type{t, reflect.PointerTo(t)} {
		if x.Implements(customDecoderType) || x.Implements(unmarshalerType) ||
			x.Implements(binaryUnmarshalerType) || x.Implements(textUnmarshalerType) {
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
)

// scalar reports whether k holds no interface the library could write into.
func scalar(k reflect.Kind) bool {
	return k >= reflect.Bool && k <= reflect.Complex128 || k == reflect.String
}

// nilableTarget is codec.Target that stops one pointer short: it follows and
// allocates the same pointers and interfaces, but at the last pointer to a
// pointer it hands the library that, rather than allocating through it, so
// the library can set the pointer to nil for a MessagePack nil and allocate it
// for a value. codec.Target allocated the *T that Typed[*T].Decode leaves nil
// before the library saw the body, and a nil came back as a pointer to a zero
// value.
//
// A target that leads back to itself through an interface (a *any holding
// its own address, directly or through other pointers and interfaces) is
// refused with an InvalidArgument error before anything is allocated: the
// library decodes into what the pointer an interface holds points at, and
// followed such a loop until the stack overflowed. Only the target is
// checked: a loop inside the value, such as a struct field holding its own
// address, still overflows the stack in the library. Like codec.Target it
// follows at most eight levels, so a `type P *P` pointing at itself returns
// the pointer it stopped at.
func nilableTarget(v any) (any, error) {
	if v == nil {
		return nil, codec.ErrNilTarget
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return nil, codec.ErrNilTarget
	}
	if loopsThroughAnInterface(rv) {
		return nil, errLoopingTarget
	}
	for range maxIndirection {
		e := rv.Elem()
		switch e.Kind() {
		case reflect.Pointer:
			if e.Type().Elem().Kind() != reflect.Pointer {
				// e is the pointer a nil sets: rv is what the library
				// takes.
				return rv.Interface(), nil
			}
			if e.IsNil() {
				if !e.CanSet() {
					return rv.Interface(), nil
				}
				e.Set(reflect.New(e.Type().Elem()))
			}
			rv = e
		case reflect.Interface:
			if e.IsNil() || e.Elem().Kind() != reflect.Pointer || e.Elem().IsNil() {
				return rv.Interface(), nil
			}
			rv = e.Elem()
		default:
			return rv.Interface(), nil
		}
	}
	return rv.Interface(), nil
}

// maxIndirection is codec's bound on the pointers and interfaces a target walk
// follows.
const maxIndirection = 8

// errLoopingTarget (InvalidArgument) reports a decode target that leads back
// to itself through an interface. errors.Is matches it to codec.ErrNilTarget,
// as it does every InvalidArgument error.
var errLoopingTarget = errcode.New(errcode.InvalidArgument,
	"codec/msgpack: decode target leads back to itself through an interface, which the decoder would follow for ever")

// loopsThroughAnInterface reports whether following the pointer p the way
// nilableTarget and the library do (into the pointer it points at, and into
// the pointer an interface it points at holds) comes back to where it has
// been through an interface. A loop of pointers alone needs a pointer type
// defined in terms of itself, which is left to the bound. It is Floyd's
// two-speed walk, so it allocates nothing and ends on a loop of any length; a
// copy of codec's, which this module cannot reach.
func loopsThroughAnInterface(p reflect.Value) bool {
	slow, fast := p, p
	for {
		var ok bool
		if fast, _, ok = nextTarget(fast); !ok {
			return false
		}
		if fast, _, ok = nextTarget(fast); !ok {
			return false
		}
		slow, _, _ = nextTarget(slow)
		if sameTarget(slow, fast) {
			break
		}
	}
	// fast is on the loop: go round it once.
	for at := fast; ; {
		next, through, _ := nextTarget(at)
		if through {
			return true
		}
		if sameTarget(next, fast) {
			return false
		}
		at = next
	}
}

// nextTarget is one step on from the non-nil pointer p: the pointer p points
// at, or the pointer held by the interface p points at. through is set for a
// step through an interface, and ok is false where the chain ends.
func nextTarget(p reflect.Value) (next reflect.Value, through, ok bool) {
	switch e := p.Elem(); e.Kind() {
	case reflect.Pointer:
		return e, false, !e.IsNil()
	case reflect.Interface:
		h := e.Elem()
		return h, true, h.Kind() == reflect.Pointer && !h.IsNil()
	default:
		return reflect.Value{}, false, false
	}
}

// sameTarget reports whether the pointers a and b are the same step: the
// same address and type.
func sameTarget(a, b reflect.Value) bool {
	return a.UnsafePointer() == b.UnsafePointer() && a.Type() == b.Type()
}

// Validate reports whether data is a well-formed MessagePack body within c's
// limits, without decoding it and without allocating anything proportional to
// what the body declares. The values in an extension payload that is one map
// count against MaxElements, as the decoder may read them (see the package
// comment), so Validate refuses for its element count every body Unmarshal
// does.
//
// It is the check the specification requires, exposed so that a caller who is not decoding
// can still apply it — and so that it is reachable from a test in another
// package.
func Validate(data []byte, c Config) error { return validate(data, c.limits()) }

// appendWriter is an io.Writer that appends to a caller-owned slice.
type appendWriter struct{ b []byte }

// Write implements io.Writer.
func (w *appendWriter) Write(p []byte) (int, error) {
	w.b = append(w.b, p...)
	return len(p), nil
}

// WriteByte completes the library's internal writer interface (io.Writer plus
// WriteByte). Without it every call wraps the writer in a fresh adapter.
func (w *appendWriter) WriteByte(c byte) error {
	w.b = append(w.b, c)
	return nil
}

// decState is one pooled decoder and the reader it is bound to. They are
// pooled together because the decoder holds a reference to its reader: a
// pooled decoder pointing at a reader another goroutine has taken is how two
// deliveries come to share a buffer.
type decState struct {
	d *mp.Decoder
	r byteReader
}

// byteReader is an io.Reader over a byte slice that also implements
// io.ByteScanner, which is what the decoder asks for.
//
// traps are the offsets of the extension payloads the library must not read
// as a map (walker), in ascending order, and next is the first of them not
// behind i. The library reads such a payload's first byte with ReadByte only
// when it has skipped the extension's header to decode a map; it reads a
// payload it decodes as an extension (a timestamp) with Read. So ReadByte at a
// trap refuses, before the library has allocated anything from what follows.
type byteReader struct {
	b     []byte
	i     int
	traps []int
	next  int
}

// errExtensionAsMap (CorruptMessage) reports an extension the library was
// about to decode into a map, whose payload is not exactly one map within the
// limits: it would have read the map's pairs from past the payload's length,
// unvalidated, or more values than MaxElements leaves.
var errExtensionAsMap = errcode.New(errcode.CorruptMessage,
	"codec/msgpack: an extension where the target has a map, and its payload is not one map within the limits")

func (r *byteReader) reset(b []byte) { r.b, r.i, r.next = b, 0, 0 }

func (r *byteReader) Read(p []byte) (int, error) {
	if r.i >= len(r.b) {
		return 0, io.EOF
	}
	n := copy(p, r.b[r.i:])
	r.i += n
	return n, nil
}

func (r *byteReader) ReadByte() (byte, error) {
	if r.i >= len(r.b) {
		return 0, io.EOF
	}
	if r.trapped() {
		return 0, errExtensionAsMap
	}
	b := r.b[r.i]
	r.i++
	return b, nil
}

// trapped reports whether i is a trap.
func (r *byteReader) trapped() bool {
	for r.next < len(r.traps) && r.traps[r.next] < r.i {
		r.next++
	}
	return r.next < len(r.traps) && r.traps[r.next] == r.i
}

func (r *byteReader) UnreadByte() error {
	if r.i == 0 {
		return io.EOF
	}
	r.i--
	return nil
}

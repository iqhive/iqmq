package codec

import (
	"sort"
	"strings"
	"sync"

	"github.com/iqhive/iqmq/internal/errcode"
)

// Registry maps content types to codecs so that a receiver can decode a body
// it did not encode. It is safe for concurrent use; registration is expected
// at start-up and lookups on the receive path.
//
// The zero value is not usable; NewRegistry returns an empty registry and
// NewDefaultRegistry one pre-populated with the JSON codec of kind Auto and
// with Raw.
type Registry struct {
	mu       sync.RWMutex
	byType   map[string]Codec
	fallback Codec
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry { return &Registry{byType: make(map[string]Codec, 4)} }

// NewDefaultRegistry returns a registry holding the JSON codec of kind Auto
// under application/json and Raw under application/octet-stream. Its fallback
// (the codec used for a body that carries no content type) is Raw, because a
// body without a declared type is just bytes.
//
// Each call builds a new registry, so a codec one caller registers into it is
// never seen by another.
func NewDefaultRegistry() *Registry {
	r := NewRegistry()
	_ = r.Register(autoJSON())
	raw := Raw()
	_ = r.Register(raw)
	r.SetFallback(raw)
	return r
}

// Register adds c under the content type it produces. It reports
// ErrDuplicateCodec when that content type is taken; use Replace to override.
func (r *Registry) Register(c Codec) error {
	if c == nil {
		return errNilCodec
	}
	return r.register(c.ContentType(), c, false)
}

// RegisterAs adds c under an additional content type, for example a
// vendor-specific alias of application/json.
func (r *Registry) RegisterAs(contentType string, c Codec) error {
	if c == nil {
		return errNilCodec
	}
	return r.register(contentType, c, false)
}

// Replace adds c under contentType, overriding any codec already registered
// there. It is how an application swaps the JSON implementation.
func (r *Registry) Replace(contentType string, c Codec) error {
	if c == nil {
		return errNilCodec
	}
	return r.register(contentType, c, true)
}

func (r *Registry) register(contentType string, c Codec, replace bool) error {
	m, cte := parseContentType(contentType)
	if cte != nil {
		return cte
	}
	if len(m.Params) != 0 {
		return &ContentTypeError{Got: contentType, Reason: "registration takes no parameters"}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byType == nil {
		r.byType = make(map[string]Codec, 4)
	}
	if _, taken := r.byType[m.Media]; taken && !replace {
		return ErrDuplicateCodec
	}
	r.byType[m.Media] = c
	return nil
}

// SetFallback sets the codec used for a body that carries no content type at
// all. A nil argument clears it, and For then reports ErrNoCodec.
func (r *Registry) SetFallback(c Codec) {
	r.mu.Lock()
	r.fallback = c
	r.mu.Unlock()
}

// Fallback returns the codec set by SetFallback, or nil.
func (r *Registry) Fallback() Codec {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.fallback
}

// ContentTypes returns the registered content types in sorted order.
func (r *Registry) ContentTypes() []string {
	r.mu.RLock()
	out := make([]string, 0, len(r.byType))
	for ct := range r.byType {
		out = append(out, ct)
	}
	r.mu.RUnlock()
	sort.Strings(out)
	return out
}

// For returns the codec for a body whose content type header is contentType.
//
// An empty contentType selects the fallback. Parameters (charset and friends)
// are ignored and not validated, and a structured syntax suffix falls back to
// its base type, so
// application/vnd.acme.order+json resolves to the codec registered for
// application/json. An unknown or malformed type is a *ContentTypeError; an
// empty type with no fallback is ErrNoCodec.
//
// Hot path: a canonical, parameterless content type is resolved with one map
// lookup and no allocation.
func (r *Registry) For(contentType string) (Codec, error) {
	if contentType == "" {
		if c := r.Fallback(); c != nil {
			return c, nil
		}
		return nil, ErrNoCodec
	}
	media, typ, _, suffix, valid := mediaOf(contentType)
	if !valid {
		return nil, &ContentTypeError{Got: contentType, Reason: "expected type/subtype"}
	}
	r.mu.RLock()
	c, ok := r.byType[media]
	if !ok && suffix != "" {
		c, ok = r.byType[typ+"/"+suffix]
	}
	r.mu.RUnlock()
	if !ok {
		return nil, &ContentTypeError{Got: contentType}
	}
	return c, nil
}

// Negotiate returns the best codec for an Accept-style list of media ranges,
// for example "application/json;q=0.9, application/octet-stream".
//
// Ranges are ordered by their q value (default 1, a q of 0 rejects the range)
// and, at equal q, by specificity: an exact type beats type/*, which beats
// */*. A wildcard resolves to the fallback when one is set and otherwise to
// the first matching registered content type in sorted order, so the choice is
// deterministic. An empty list selects the fallback.
//
// An empty element is ignored, as RFC 9110 §5.6.1 has a recipient do, so a
// trailing comma left by a sender that joined two values does not refuse the
// list, and a list of empty elements only is an empty list.
//
// A wildcard stands only for the content types no more specific range in the
// list names, because the more specific range is what sets their q (RFC 9110
// §12.5.1): "application/json;q=0, */*" never selects JSON. The same holds for
// a structured syntax suffix, which resolves as it does in For: a range such
// as application/vnd.acme+json selects the codec registered for
// application/json, whose ContentType is what goes on the body, so it is not
// selected when the list gives application/json a q of 0, directly or through
// the most specific wildcard that covers it. Nor does a wildcard select a
// codec through another type it is registered under (msgpack.Register adds
// two aliases) when a more specific range in the list covers the codec's own
// type, as that range sets its q, or when the list gives that type a q of 0:
// "application/msgpack;q=0, */*" never selects msgpack, and
// "*/*, application/msgpack;q=0.1, application/json;q=0.5" selects JSON.
//
// A q value is the RFC's qvalue -- 0 or 1 with at most three decimals -- and
// anything else, NaN and hexadecimal floats included, refuses the list.
func (r *Registry) Negotiate(accept string) (Codec, error) {
	var ranges []mediaRange
	if trimOWS(accept) != "" {
		var cte *ContentTypeError
		if ranges, cte = parseAccept(accept); cte != nil {
			return nil, cte
		}
	}
	if len(ranges) == 0 {
		if c := r.Fallback(); c != nil {
			return c, nil
		}
		return nil, ErrNoCodec
	}
	sort.SliceStable(ranges, func(i, j int) bool {
		if ranges[i].q != ranges[j].q {
			return ranges[i].q > ranges[j].q
		}
		return ranges[i].rank > ranges[j].rank
	})
	all := indexRanges(ranges)
	cts := r.ContentTypes()
	for _, mr := range ranges {
		if c := r.match(mr, all, cts); c != nil {
			return c, nil
		}
	}
	return nil, &ContentTypeError{Got: accept}
}

// mediaRange is one entry of an Accept header.
type mediaRange struct {
	m    MediaType
	q    int // parts per thousand, so ordering needs no float comparison
	rank int // 2 exact, 1 type/*, 0 */*
}

// rangeIndex is what an Accept list says about the content types, read once
// per Negotiate: the highest q the list's exact ranges give each type, the
// highest q its type/* ranges give each top-level type, and the highest q of
// its */* ranges (-1 when it has none). A range's match then costs the same
// whatever the list's length. Negotiate used to read the whole list again for
// every range and registered type, so a 64 KB list from a remote sender took
// 2 s.
type rangeIndex struct {
	exact    map[string]int
	types    map[string]int
	wildcard int
}

func indexRanges(ranges []mediaRange) rangeIndex {
	all := rangeIndex{exact: make(map[string]int), types: make(map[string]int), wildcard: -1}
	for _, o := range ranges {
		switch o.rank {
		case 2:
			if q, ok := all.exact[o.m.Media]; !ok || o.q > q {
				all.exact[o.m.Media] = o.q
			}
		case 1:
			if q, ok := all.types[o.m.Type]; !ok || o.q > q {
				all.types[o.m.Type] = o.q
			}
		default:
			all.wildcard = max(all.wildcard, o.q)
		}
	}
	return all
}

// match returns the codec satisfying one media range, or nil. all is the whole
// list, which decides what a wildcard range may stand for, and cts the
// registered content types in sorted order.
func (r *Registry) match(mr mediaRange, all rangeIndex, cts []string) Codec {
	if mr.q == 0 {
		return nil
	}
	if mr.rank == 2 {
		c, err := r.For(mr.m.Media)
		if err != nil {
			return nil
		}
		// For resolves a +json range through its suffix to the codec
		// registered for application/json, and that codec's own type is what
		// the caller labels the body with: the list may refuse it. A codec
		// registered under the range itself (RegisterAs, an alias) is the
		// registrant's word that it serves that type, and is taken as it is.
		r.mu.RLock()
		_, exact := r.byType[mr.m.Media]
		r.mu.RUnlock()
		if !exact && refused(all, c.ContentType()) {
			return nil
		}
		return c
	}
	if c := r.Fallback(); c != nil && (mr.rank == 0 || strings.HasPrefix(c.ContentType(), mr.m.Type+"/")) && !namedNarrower(all, mr, c.ContentType()) {
		return c
	}
	for _, ct := range cts {
		if (mr.rank == 0 || strings.HasPrefix(ct, mr.m.Type+"/")) && !namedNarrower(all, mr, ct) {
			r.mu.RLock()
			c := r.byType[ct]
			r.mu.RUnlock()
			// ct may be an alias the codec is also registered under (as
			// msgpack.Register does), while the body is labelled with the
			// codec's own type: a range in the list more specific than this
			// one sets that type's q, a q of 0 included, so the wildcard does
			// not stand for it. The fallback above is asked the same about
			// its own type.
			if c != nil && !refused(all, c.ContentType()) && !namedNarrower(all, mr, c.ContentType()) {
				return c
			}
		}
	}
	return nil
}

// namedNarrower reports whether a range more specific than mr also covers the
// content type ct. Such a range sets ct's q, so mr must not select ct: without
// this, "application/json;q=0, */*" rejected JSON at its own position in the
// list and then took it anyway through the wildcard.
func namedNarrower(all rangeIndex, mr mediaRange, ct string) bool {
	media, typ, _, _, ok := mediaOf(ct)
	if !ok {
		return false
	}
	_, exact := all.exact[media]
	_, typed := all.types[typ]
	return mr.rank < 2 && exact || mr.rank < 1 && typed
}

// refused reports whether the list gives the content type ct a q of 0: the
// most specific range that covers it (RFC 9110 §12.5.1) has q 0, and where
// several ranges of that specificity cover it, the highest q among them is 0.
// A type no range covers is not refused.
func refused(all rangeIndex, ct string) bool {
	media, typ, _, _, ok := mediaOf(ct)
	if !ok {
		return false
	}
	if q, ok := all.exact[media]; ok {
		return q == 0
	}
	if q, ok := all.types[typ]; ok {
		return q == 0
	}
	return all.wildcard == 0
}

// parseAccept splits an Accept header into media ranges with their q values.
// An empty element is skipped, so an empty list or one of empty elements
// only has no ranges.
func parseAccept(accept string) ([]mediaRange, *ContentTypeError) {
	parts := splitList(accept)
	out := make([]mediaRange, 0, len(parts))
	for _, part := range parts {
		if trimOWS(part) == "" {
			continue
		}
		mr, cte := parseRange(part, accept)
		if cte != nil {
			return nil, cte
		}
		out = append(out, mr)
	}
	return out, nil
}

// parseRange parses one media range; whole is the header it came from and is
// used only for error reporting.
func parseRange(part, whole string) (mediaRange, *ContentTypeError) {
	head, params := part, ""
	if i := strings.IndexByte(part, ';'); i >= 0 {
		head, params = part[:i], part[i:]
	}
	head = trimOWS(head)
	mr := mediaRange{q: 1000, rank: 2}
	switch {
	case head == "*/*":
		mr.m = MediaType{Media: "*/*", Type: "*", Subtype: "*"}
		mr.rank = 0
	case strings.HasSuffix(head, "/*"):
		t := head[:len(head)-2]
		if !isToken(t) {
			return mediaRange{}, &ContentTypeError{Got: whole, Reason: "invalid type in media range"}
		}
		t = lower(t)
		mr.m = MediaType{Media: t + "/*", Type: t, Subtype: "*"}
		mr.rank = 1
	default:
		m, cte := parseContentType(part)
		if cte != nil {
			return mediaRange{}, &ContentTypeError{Got: whole, Reason: cte.Reason}
		}
		mr.m = m
	}
	if mr.rank != 2 && params != "" {
		// A wildcard range is not a media type, so its parameters are parsed
		// against a placeholder type.
		m, cte := parseContentType("x/y" + params)
		if cte != nil {
			return mediaRange{}, &ContentTypeError{Got: whole, Reason: cte.Reason}
		}
		mr.m.Params = m.Params
	}
	if q, ok := mr.m.Param("q"); ok {
		v, valid := qValue(q)
		if !valid {
			return mediaRange{}, &ContentTypeError{Got: whole, Reason: "invalid q value"}
		}
		mr.q = v
	}
	return mr, nil
}

// qValue parses an RFC 9110 §12.4.2 qvalue into parts per thousand:
//
//	qvalue = ( "0" [ "." 0*3DIGIT ] ) / ( "1" [ "." 0*3("0") ] )
//
// It replaced strconv.ParseFloat, which accepts what no Accept header means:
// "NaN" passed both range checks and converted to an arbitrary integer, and
// "0x1p-1" or "5e-1" were read as numbers.
func qValue(s string) (int, bool) {
	if s == "" || (s[0] != '0' && s[0] != '1') {
		return 0, false
	}
	whole := int(s[0]-'0') * 1000
	frac := s[1:]
	if frac == "" {
		return whole, true
	}
	if frac[0] != '.' || len(frac) > 4 {
		return 0, false
	}
	q, scale := 0, 100
	for i := 1; i < len(frac); i++ {
		c := frac[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		q += int(c-'0') * scale
		scale /= 10
	}
	if whole == 1000 && q != 0 {
		return 0, false
	}
	return whole + q, true
}

// splitList splits a comma-separated header value, ignoring commas inside
// quoted strings.
func splitList(s string) []string {
	var out []string
	quoted, escaped, start := false, false, 0
	for i := range len(s) {
		switch c := s[i]; {
		case escaped:
			escaped = false
		case c == '\\' && quoted:
			escaped = true
		case c == '"':
			quoted = !quoted
		case c == ',' && !quoted:
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	return append(out, s[start:])
}

// errNilCodec reports a nil codec passed to a registration method.
var errNilCodec = errcode.New(errcode.InvalidArgument, "codec: nil codec")

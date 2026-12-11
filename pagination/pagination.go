package pagination

import (
	"bytes"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"unicode/utf8"

	"github.com/dungnh3/kitchen/errs"
)

// ErrTokenExpired is the cause wrapped in errs.ErrInvalidPageToken when a
// token is older than Config.TTL. Clients only see INVALID_PAGE_TOKEN; use
// errors.Is(err, ErrTokenExpired) in logs or metrics.
var ErrTokenExpired = errors.New("pagination: page token expired")

// Causes wrapped in errs.ErrInvalidPageToken, for logs only.
var (
	errMalformed    = errors.New("pagination: malformed page token")
	errUnknownKey   = errors.New("pagination: page token key id not in the key ring")
	errNotAuthentic = errors.New("pagination: page token not authentic or bound to a different request")
	errFuture       = errors.New("pagination: page token issued in the future")
	errCursor       = errors.New("pagination: page token cursor does not decode into the cursor type")
)

// Pager parses and issues page tokens for one list method whose cursor
// type is K. A Pager is immutable and safe for concurrent use.
type Pager[K any] struct {
	cfg  Config
	keys map[uint8][]byte
}

// New returns a Pager for cfg. It copies the key secrets.
func New[K any](cfg Config) (*Pager[K], error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	keys := make(map[uint8][]byte, len(cfg.Keys))
	ring := make([]Key, len(cfg.Keys))
	for i, k := range cfg.Keys {
		s := bytes.Clone(k.Secret)
		keys[k.ID] = s
		ring[i] = Key{ID: k.ID, Secret: s}
	}
	cfg.Keys = ring
	return &Pager[K]{cfg: cfg, keys: keys}, nil
}

// Size returns the effective page size for the request's page_size: the
// default for 0, MaxPageSize for anything larger, and
// errs.ErrInvalidPageSize for a negative value.
func (p *Pager[K]) Size(pageSize int32) (int, error) {
	switch {
	case pageSize < 0:
		return 0, errs.ErrInvalidPageSize.With(errs.Meta("max_page_size", fmt.Sprint(p.cfg.MaxPageSize)))
	case pageSize == 0:
		return int(p.cfg.DefaultPageSize), nil
	default:
		return int(min(pageSize, p.cfg.MaxPageSize)), nil
	}
}

// Parse reads a list request. It returns the cursor to continue after (nil
// for the first page, when token is empty) and the effective page size.
//
// bind are the request fields the token is bound to, in a fixed order (for
// example filter, order_by, parent). Pass the same values to Next. A token
// issued for other values is refused, as AIP-158 requires; page_size is not
// bound, so clients may change it between pages.
//
// Errors are errs.ErrInvalidPageSize or errs.ErrInvalidPageToken, ready to
// return to the client.
func (p *Pager[K]) Parse(token string, pageSize int32, bind ...string) (after *K, size int, err error) {
	size, err = p.Size(pageSize)
	if err != nil {
		return nil, 0, err
	}
	if token == "" {
		return nil, size, nil
	}
	k, err := p.open(token, bind)
	if err != nil {
		return nil, 0, errs.Wrap(err, errs.ErrInvalidPageToken)
	}
	return k, size, nil
}

// Next returns the token for the page after last, the sort key of the last
// item returned. bind must match the values passed to Parse. An error means
// K cannot be encoded (a server bug); it is not meant for clients as is.
// Strings in the cursor must be valid UTF-8: JSON cannot carry other bytes
// unchanged, so Next refuses them rather than resume at the wrong row.
//
// Next always returns a token. To return "" on the last page, fetch one
// item more than the page size and use Trim.
func (p *Pager[K]) Next(last K, bind ...string) (string, error) {
	return p.seal(last, bind)
}

// Trim implements the "fetch size+1" pattern. items is the result of a
// query for up to size+1 items after the cursor. Trim returns at most size
// items and, when there were more, the token of the page after the last
// returned item (key extracts its sort key); otherwise next is "".
func Trim[K, T any](p *Pager[K], items []T, size int, key func(T) K, bind ...string) (page []T, next string, err error) {
	if size <= 0 {
		return nil, "", fmt.Errorf("pagination: Trim size must be positive, got %d", size)
	}
	if len(items) <= size {
		return items, "", nil
	}
	page = items[:size:size]
	next, err = p.Next(key(page[size-1]), bind...)
	if err != nil {
		return nil, "", err
	}
	return page, next, nil
}

func encodeCursor[K any](k K) ([]byte, error) {
	b, err := json.Marshal(k)
	if err != nil {
		return nil, fmt.Errorf("pagination: encode cursor: %w", err)
	}
	// encoding/json replaces invalid UTF-8 with U+FFFD, so such a cursor
	// would come back as a different key and the next page would start at
	// the wrong row. Refuse it instead.
	if path, ok := invalidUTF8(reflect.ValueOf(k), "cursor", 0); ok {
		return nil, fmt.Errorf("pagination: encode cursor: %s is not valid UTF-8", path)
	}
	return b, nil
}

// invalidUTF8 reports the path of the first string that encoding/json would
// encode and that is not valid UTF-8: exported struct fields, map keys and
// values, slice and array elements, through pointers and interfaces. Values
// with their own MarshalJSON or MarshalText are not inspected.
func invalidUTF8(v reflect.Value, path string, depth int) (string, bool) {
	if !v.IsValid() || depth > maxCursorDepth {
		return "", false
	}
	if v.Type().Implements(jsonMarshaler) || v.Type().Implements(textMarshaler) {
		return "", false
	}
	switch v.Kind() {
	case reflect.String:
		if !utf8.ValidString(v.String()) {
			return path, true
		}
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			return invalidUTF8(v.Elem(), path, depth+1)
		}
	case reflect.Struct:
		t := v.Type()
		for i := range t.NumField() {
			f := t.Field(i)
			if (!f.IsExported() && !f.Anonymous) || f.Tag.Get("json") == "-" {
				continue
			}
			if p, ok := invalidUTF8(v.Field(i), path+"."+f.Name, depth+1); ok {
				return p, true
			}
		}
	case reflect.Map:
		iter := v.MapRange()
		for iter.Next() {
			if p, ok := invalidUTF8(iter.Key(), path+"[key]", depth+1); ok {
				return p, true
			}
			if p, ok := invalidUTF8(iter.Value(), fmt.Sprintf("%s[%v]", path, iter.Key()), depth+1); ok {
				return p, true
			}
		}
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return "", false // []byte is base64-encoded
		}
		for i := range v.Len() {
			if p, ok := invalidUTF8(v.Index(i), fmt.Sprintf("%s[%d]", path, i), depth+1); ok {
				return p, true
			}
		}
	}
	return "", false
}

// maxCursorDepth bounds the walk; json.Marshal already refused cycles.
const maxCursorDepth = 32

var (
	jsonMarshaler = reflect.TypeFor[json.Marshaler]()
	textMarshaler = reflect.TypeFor[encoding.TextMarshaler]()
)

func decodeCursor[K any](b []byte) (*K, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	k := new(K)
	if err := dec.Decode(k); err != nil {
		return nil, errors.Join(errCursor, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errCursor
	}
	return k, nil
}

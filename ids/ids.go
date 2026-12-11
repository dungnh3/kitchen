// Package ids is kitchen's one way to generate and parse IDs (D7). An ID is
// a UUIDv7 (RFC 9562): 48 bits of Unix milliseconds followed by random bits,
// so IDs sort by creation time, fit a native Postgres uuid column, and keep
// B-tree inserts local.
//
// Generate with New, parse client input with Parse:
//
//	id := ids.New()                  // 0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a
//	got, err := ids.Parse(req.Id)    // err matches ids.ErrInvalid (400)
//
// IDs from one process are strictly increasing, even within a millisecond
// and when the wall clock moves backwards: the generator never reuses an
// earlier timestamp. So Time can run ahead of the wall clock, by up to
// n/4096 ms after a burst of n IDs, or by as far as the clock stepped back.
// Parse accepts only the canonical
// 36-character form, of any RFC 9562 version (v4 IDs from gen_random_uuid
// parse too), and rejects the nil and max UUIDs. String is always lowercase.
//
// ID implements encoding.TextMarshaler (so JSON is a string), sql.Scanner
// and driver.Valuer. Value refuses the zero ID; use sql.Null[ids.ID] for
// nullable columns. Optional JSON fields use `json:",omitzero"` or *ids.ID,
// never omitempty: omitempty does not omit an array, so a zero ID is
// written as the nil UUID, which Unmarshal rejects.
package ids

import (
	"crypto/rand"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"

	"github.com/dungnh3/kitchen/errs"
)

// ErrInvalid means a string or byte slice is not a valid ID. It is an
// InvalidArgument errs error (HTTP 400) with reason INVALID_ID; match it
// with errors.Is. The rejected input is kept in the wrapped cause for logs
// and never reaches the client.
var ErrInvalid = errs.New(codes.InvalidArgument, "INVALID_ID", errs.Message("invalid ID"))

// ID is a 16-byte RFC 9562 UUID. The zero value is the nil UUID, which is
// not a valid ID (IsZero reports it). IDs are comparable and can be map
// keys.
type ID [16]byte

// textLen is the length of the canonical form.
const textLen = 36

// groups maps the hex groups of the canonical form to byte offsets.
var groups = [...]struct{ from, to, n int }{{0, 0, 4}, {9, 4, 2}, {14, 6, 2}, {19, 8, 2}, {24, 10, 6}}

// maxEcho bounds how much of a rejected input is kept in the error cause.
const maxEcho = 64

// New returns a new UUIDv7. It never returns the zero ID.
func New() ID {
	u, err := uuid.NewV7()
	if err != nil {
		// NewV7 reads google/uuid's process-wide random source, which can
		// only fail if someone replaced it with uuid.SetRand (forbidden, see
		// CLAUDE.md). Read crypto/rand directly instead: its Read never
		// returns an error since Go 1.24, so neither does this call.
		u, _ = uuid.NewV7FromReader(rand.Reader)
	}
	return ID(u)
}

// Parse parses the canonical form xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx (hex
// in either case). The ID must have the RFC 9562 variant and a version from
// 1 to 8. Errors match ErrInvalid.
func Parse(s string) (ID, error) {
	var id ID
	if len(s) != textLen {
		return ID{}, invalid("want 36 characters", s)
	}
	if s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return ID{}, invalid("misplaced hyphen", s)
	}
	for _, g := range groups {
		if _, err := hex.Decode(id[g.to:], []byte(s[g.from:g.from+2*g.n])); err != nil {
			return ID{}, invalid("not hexadecimal", s)
		}
	}
	if err := id.check(); err != nil {
		return ID{}, invalid(err.Error(), s)
	}
	return id, nil
}

// MustParse is Parse that panics on error. Use it only for constants and
// tests, never on input.
func MustParse(s string) ID {
	id, err := Parse(s)
	if err != nil {
		panic(err)
	}
	return id
}

// FromBytes returns the ID held in 16 raw bytes (a BYTEA or BINARY(16)
// column), with the same checks as Parse. Errors match ErrInvalid.
func FromBytes(b []byte) (ID, error) {
	if len(b) != len(ID{}) {
		return ID{}, errs.Wrap(fmt.Errorf("ids: want 16 bytes, got %d", len(b)), ErrInvalid)
	}
	id := ID(b)
	if err := id.check(); err != nil {
		return ID{}, errs.Wrap(fmt.Errorf("ids: %w", err), ErrInvalid)
	}
	return id, nil
}

// check reports whether id has the RFC 9562 variant and a version 1..8.
func (id ID) check() error {
	if id[8]&0xc0 != 0x80 {
		return errors.New("not an RFC 9562 variant")
	}
	if v := id.Version(); v < 1 || v > 8 {
		return fmt.Errorf("unsupported version %d", v)
	}
	return nil
}

func invalid(why, s string) error {
	if len(s) > maxEcho {
		s = s[:maxEcho] + "..."
	}
	return errs.Wrap(fmt.Errorf("ids: %s: %q", why, s), ErrInvalid)
}

// String returns the lowercase canonical form.
func (id ID) String() string {
	b, _ := id.AppendText(make([]byte, 0, textLen)) // never fails
	return string(b)
}

// IsZero reports whether id is the zero (nil) UUID.
func (id ID) IsZero() bool { return id == ID{} }

// Version returns the RFC 9562 version (7 for IDs from New).
func (id ID) Version() int { return int(id[6] >> 4) }

// Time returns the creation time, to the millisecond, of a version 7 ID,
// and the zero time for any other version.
func (id ID) Time() time.Time {
	if id.Version() != 7 {
		return time.Time{}
	}
	ms := int64(id[0])<<40 | int64(id[1])<<32 | int64(id[2])<<24 | int64(id[3])<<16 | int64(id[4])<<8 | int64(id[5])
	return time.UnixMilli(ms).UTC()
}

// Compare returns -1, 0 or +1 by byte order. For version 7 IDs byte order is
// creation order (and matches String order and Postgres uuid order).
func (id ID) Compare(other ID) int {
	for i := range id {
		switch {
		case id[i] < other[i]:
			return -1
		case id[i] > other[i]:
			return 1
		}
	}
	return 0
}

// AppendText implements encoding.TextAppender.
func (id ID) AppendText(b []byte) ([]byte, error) {
	var buf [textLen]byte
	hex.Encode(buf[0:8], id[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], id[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], id[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], id[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:], id[10:])
	return append(b, buf[:]...), nil
}

// MarshalText implements encoding.TextMarshaler. In JSON an ID is a string.
func (id ID) MarshalText() ([]byte, error) { return id.AppendText(nil) }

// UnmarshalText implements encoding.TextUnmarshaler with Parse's rules.
func (id *ID) UnmarshalText(b []byte) error {
	v, err := Parse(string(b))
	if err != nil {
		return err
	}
	*id = v
	return nil
}

// Value implements driver.Valuer: the canonical string, which Postgres
// uuid, MySQL CHAR(36) and text columns accept. The zero ID is refused
// (ErrInvalid), because writing the nil UUID is almost always a missing
// assignment; use sql.Null[ids.ID] for nullable columns.
func (id ID) Value() (driver.Value, error) {
	if id.IsZero() {
		return nil, errs.Wrap(errors.New("ids: refusing to write the zero ID"), ErrInvalid)
	}
	return id.String(), nil
}

// Scan implements sql.Scanner. It accepts a string or 36 bytes in the
// canonical form, or 16 raw bytes. NULL is an error: scan nullable columns
// into sql.Null[ids.ID].
func (id *ID) Scan(src any) error {
	var (
		v   ID
		err error
	)
	switch s := src.(type) {
	case string:
		v, err = Parse(s)
	case []byte:
		if len(s) == len(ID{}) {
			v, err = FromBytes(s)
		} else {
			v, err = Parse(string(s))
		}
	case nil:
		err = errs.Wrap(errors.New("ids: cannot scan NULL; use sql.Null[ids.ID]"), ErrInvalid)
	default:
		err = errs.Wrap(fmt.Errorf("ids: cannot scan %T", src), ErrInvalid)
	}
	if err != nil {
		return err
	}
	*id = v
	return nil
}

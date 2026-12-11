// Package ids generates and parses IDs. An ID is a UUIDv7 (RFC 9562), so IDs
// sort by creation time. See USAGE.md.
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

// ErrInvalid is returned for input that is not a valid ID (InvalidArgument,
// reason INVALID_ID).
var ErrInvalid = errs.New(codes.InvalidArgument, "INVALID_ID", errs.Message("invalid ID"))

// ID is a 16-byte RFC 9562 UUID. The zero value is not a valid ID.
type ID [16]byte

const textLen = 36

// groups maps the hex groups of the canonical form to byte offsets.
var groups = [...]struct{ from, to, n int }{{0, 0, 4}, {9, 4, 2}, {14, 6, 2}, {19, 8, 2}, {24, 10, 6}}

// maxEcho bounds how much of a rejected input is kept in the error cause.
const maxEcho = 64

// New returns a new UUIDv7. It never returns the zero ID.
func New() ID {
	u, err := uuid.NewV7()
	if err != nil {
		// Only reachable if uuid.SetRand replaced the source; crypto/rand never fails.
		u, _ = uuid.NewV7FromReader(rand.Reader)
	}
	return ID(u)
}

// Parse parses the canonical 36-character form, in any case. Errors match
// ErrInvalid.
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

// MustParse is Parse that panics on error. For constants and tests only.
func MustParse(s string) ID {
	id, err := Parse(s)
	if err != nil {
		panic(err)
	}
	return id
}

// FromBytes returns the ID held in 16 raw bytes, with Parse's checks.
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

// Compare returns -1, 0 or +1 by byte order, which for version 7 IDs is
// creation order.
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

// MarshalText implements encoding.TextMarshaler.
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

// Value implements driver.Valuer. It refuses the zero ID.
func (id ID) Value() (driver.Value, error) {
	if id.IsZero() {
		return nil, errs.Wrap(errors.New("ids: refusing to write the zero ID"), ErrInvalid)
	}
	return id.String(), nil
}

// Scan implements sql.Scanner for text or 16 raw bytes. It refuses NULL.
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

# ids: design

`ids` is the one canonical way to generate and parse IDs in kitchen (D7).
Before it, two libraries did the same job: `objstore.NewObjectKey` used
`github.com/rs/xid` (DU7 in `data-utils.md`) and `sse/envelope.NewULID` used
`github.com/oklog/ulid/v2` (decision 26 in `sse.md`).

## Decisions (owner, 2026-12-10)

| # | Topic | Decision |
|---|---|---|
| I1 | Format | **UUIDv7** (RFC 9562): 48-bit Unix milliseconds, then random bits. Native 16-byte Postgres `uuid` column, standard text form, time-ordered so B-tree inserts stay local. Rejected: ULID (no RFC, no native column type), xid (12 bytes, carries host and pid, no randomness). |
| I2 | Library | **`github.com/google/uuid` v1.6.0** behind `ids`. It is already in the core module graph; `NewV7` is monotonic inside a process (12-bit sub-millisecond sequence under a mutex). Go 1.27 adds stdlib `uuid` with the same guarantee, but D2 pins `go 1.26.0`; when kitchen moves to Go 1.27, only `ids` changes to the stdlib and no caller notices. Rejected for now: bumping D2 (forces every service onto 1.27 at once), `gofrs/uuid` (a second UUID dependency). |
| I3 | Migration | **Both callers switch now.** `objstore.NewObjectKey` returns `<prefix>/<YYYYMMDD UTC>/<uuidv7><ext>`; `envelope.Builder` fills `event_id` with a UUIDv7 and `envelope.NewULID` is removed. The envelope stays schema `v1`: `event_id` is still a required, opaque string, and `Validate` never checked its shape. Recorded in `docs/migration/ids.md`. `rs/xid` and `oklog/ulid` are banned everywhere by depguard. |
| I4 | Parse | **Strict canonical form, any version.** Only `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` (36 characters, hex in either case) is accepted, with the RFC 9562 variant and a version from 1 to 8. So v4 IDs from `gen_random_uuid()` parse, and the nil and max UUIDs, braces, `urn:uuid:` and the 32-hex form are rejected. Client input fails closed, and one ID has one spelling in logs and caches (`String` is always lowercase). |

## API

```go
type ID [16]byte                     // zero value = nil UUID, comparable, map key

func New() ID                        // UUIDv7, monotonic within the process
func Parse(s string) (ID, error)     // I4; errors match ErrInvalid
func MustParse(s string) ID          // constants and tests only
func FromBytes(b []byte) (ID, error) // 16 raw bytes (BYTEA/BINARY(16)), same checks

func (ID) String() string            // lowercase canonical form
func (ID) IsZero() bool
func (ID) Time() time.Time           // creation time of a v7 ID, zero otherwise
func (ID) Version() int
func (ID) Compare(ID) int            // byte order = creation order for v7

// encoding.TextMarshaler/TextUnmarshaler/TextAppender (so JSON is a string),
// driver.Valuer, sql.Scanner.
var ErrInvalid = errs.New(codes.InvalidArgument, "INVALID_ID", errs.Message("invalid ID"))
```

- **No error from `New`.** `crypto/rand` cannot fail since Go 1.24 (it
  crashes the program instead), so `google/uuid.NewV7` cannot fail with its default source; `New`
  reads `crypto/rand` directly if google/uuid's process-wide source (which
  only `uuid.SetRand` could break, and kitchen never calls it) ever
  reports an error, so it never returns the nil ID.
- **Ordering.** IDs from one process are strictly increasing, including
  within a millisecond and when the wall clock moves backwards: google/uuid
  never reuses an earlier timestamp. `Time` can therefore run ahead of the
  wall clock (by n/4096 ms after a burst of n IDs, or by as far as the clock
  stepped back). Across processes they are ordered to the millisecond only.
- **SQL.** `Value` writes the canonical string, which Postgres `uuid`, MySQL
  `CHAR(36)` and `TEXT` columns all accept. The zero ID is refused (`Value`
  returns `ErrInvalid`): writing the nil UUID is almost always a missing
  assignment. Nullable columns use `sql.Null[ids.ID]`. `Scan` accepts a
  string, 36 text bytes or 16 raw bytes; `NULL` is an error (use
  `sql.Null[ids.ID]`).
- **JSON.** Through `MarshalText`/`UnmarshalText`: a JSON string, parsed
  strictly. `null` leaves the value unchanged (encoding/json behaviour).
  Optional fields use `omitzero` or `*ids.ID`; `omitempty` writes a zero ID
  as the nil UUID, which Unmarshal rejects (kept on purpose: the text form
  of every ID is canonical, and the nil UUID is never valid input).
- **Errors.** `ErrInvalid` is an `errs` sentinel (InvalidArgument, reason
  `INVALID_ID`, English and Vietnamese messages in `i18n`). The input is kept
  in the wrapped cause (logs only), truncated to 64 bytes, never in the
  client message.
- **No options, no globals of its own.** `google/uuid` keeps its monotonic
  state in a package variable; that is the library's, and `ids` exposes no
  knobs (`EnableRandPool` stays off so random bits always come straight from
  `crypto/rand`).

## Release order

`ids` is in the core module. `sse` is a submodule pinned to a core tag, so
the sse migration only builds against a core version that contains `ids`:
tag core first, then `make bump` and tag `sse` (D1 order). Until then, build
across modules with a local `go.work`.

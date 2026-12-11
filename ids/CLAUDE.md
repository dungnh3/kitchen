# ids: package rules

Read the package doc comment in `ids.go` and `docs/design/ids.md` (I1–I4)
first. IDs are stored in databases, object keys and SSE envelopes, so their
format is a contract.

## Format

- `New` returns a UUIDv7 (RFC 9562). Never switch to another format or
  version without the owner; the change goes in `docs/migration/ids.md`.
- `String` and `MarshalText` always write the lowercase 36-character form.
- `New` never returns the zero ID and never returns an error.

## Ordering

- IDs from one process strictly increase, also within one millisecond. Keep
  `TestNewOrdering` and `TestNewConcurrent` green.
- Byte order, `Compare`, string order and Postgres `uuid` order must agree.
  Callers use an ID as a keyset cursor.

## Parsing fails closed

- `Parse`, `UnmarshalText`, `Scan` and `FromBytes` share one rule set: the
  canonical form only (any case), RFC 9562 variant, versions 1 to 8. Never
  accept braces, `urn:uuid:`, 32 hex digits, nil or max.
- Every rejection matches `ErrInvalid` (InvalidArgument, reason
  `INVALID_ID`). The reason is stable; never rename it.
- The rejected input goes only in the wrapped cause, truncated to 64 bytes,
  never in the client message.

## Encoding and SQL

- `MarshalText` writes the zero ID as the nil UUID, which `UnmarshalText`
  rejects. Keep both; optional JSON fields use `omitzero` or `*ids.ID`.
- `Value` refuses the zero ID, and `Scan` refuses `NULL`. Nullable columns
  use `sql.Null[ids.ID]`. Do not relax either to make a caller's code easier.

## Library

- `google/uuid` is used only here (depguard `d7-ids`). When kitchen moves to
  Go 1.27, replace it with the standard library `uuid` package inside this
  package only, with no API change.
- No options, no package-level state of our own, no `EnableRandPool`.
- Never call `uuid.SetRand` (here, in tests or anywhere else): it replaces
  the random source for the whole process, including every other caller
  of google/uuid. `New` falls back to `crypto/rand` only as a guard.
- When the wall clock moves backwards, IDs still increase; `Time` then runs
  ahead of the clock. Keep `TestNewClockBackwards` green.

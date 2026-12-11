package secretbox

import (
	"encoding/binary"
	"slices"
)

// AAD builds associated data from parts, e.g. AAD("users", "email", userID).
// Each part is prefixed with its length (uvarint), so different splits never
// collide: AAD("ab", "c") differs from AAD("a", "bc"). The encoding is part
// of the at-rest contract.
//
// Pick parts that say where the value lives (table, column, row ID) and
// that never change for that row: a value opens only with the same parts.
//
// Every part must be non-empty. If any part is empty (a row ID that was
// never set, say), AAD returns nil, and Seal and Open refuse it with
// [ErrAADRequired]: an empty part would bind the value to every row with
// the same gap.
func AAD(parts ...string) []byte {
	if len(parts) == 0 || slices.Contains(parts, "") {
		return nil
	}
	n := 0
	for _, p := range parts {
		n += binary.MaxVarintLen64 + len(p)
	}
	b := make([]byte, 0, n)
	for _, p := range parts {
		b = binary.AppendUvarint(b, uint64(len(p)))
		b = append(b, p...)
	}
	return b
}

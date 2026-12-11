package secretbox

import (
	"encoding/binary"
	"slices"
)

// AAD builds associated data from parts that identify where a value is
// stored (table, column, row ID). Parts are length-prefixed. It returns nil,
// which Seal and Open refuse, if any part is empty.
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

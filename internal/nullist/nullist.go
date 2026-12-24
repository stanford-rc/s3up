// Package nullist reads lists whose entries are separated by NUL
// characters, as find -print0 writes them.
package nullist

import (
	"bufio"
	"bytes"
	"errors"
)

// ErrNoNUL reports a list with newlines in it and no NUL.  Read as it
// stands it would be a single entry, which names nothing, and a run that
// skipped that entry as missing would look like one that worked.
var ErrNoNUL = errors.New("the list has newlines but no NUL characters, which must separate its entries")

// PathHint says how to correct a list of paths that is ErrNoNUL.
const PathHint = `use find with -print0, or pass the list through tr '\n' '\0'`

// longest is more than any path or URL can hold, so that a long list with
// no NUL in its first longest bytes can be refused without reading the rest.
const longest = 64 << 10

// Split returns a bufio.SplitFunc for the entries of one list.  The last
// need not end in a NUL.  A list that is ErrNoNUL stops the scan with that.
func Split() bufio.SplitFunc {
	separated := false
	return func(data []byte, atEOF bool) (int, []byte, error) {
		if i := bytes.IndexByte(data, 0); i >= 0 {
			separated = true
			return i + 1, data[:i], nil
		}
		if !separated && (atEOF || len(data) >= longest) {
			if err := Check(data); err != nil {
				return 0, nil, err
			}
		}
		if atEOF && len(data) > 0 {
			return len(data), data, nil
		}
		return 0, nil, nil
	}
}

// Check returns ErrNoNUL if that is what list, a whole list, is.
func Check(list []byte) error {
	if bytes.IndexByte(list, 0) < 0 && bytes.IndexByte(list, '\n') >= 0 {
		return ErrNoNUL
	}
	return nil
}

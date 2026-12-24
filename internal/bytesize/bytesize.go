package bytesize

import (
	"strconv"
	"strings"

	"kythe.io/kythe/go/util/datasize"
)

// Size represents an int64 count of bytes, with helper functions to parse
// and produce human readable representations of the size for use via the flag
// module.
type Size int64

// String returns a human readable representation of the number of bytes.
func (p Size) String() string {
	return datasize.Size(p).String()
}

// Set parses a human readable representation of a number of bytes, e.g., 5MiB
// or 5GiB.  See kythe.io/kythe/go/util/datasize for the recognized formats.
func (p *Size) Set(s string) error {
	size, err := datasize.Parse(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		return err
	}

	*p = Size(size)

	return nil
}

// MarshalJSON writes the size as the human readable string Set accepts, so
// that a generated plan file says "100GiB" rather than 107374182400.
func (p Size) MarshalJSON() ([]byte, error) {
	return []byte(strconv.Quote(p.String())), nil
}

// UnmarshalJSON accepts either the string form or a plain byte count, so a
// hand-edited file may use whichever is clearer.
func (p *Size) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '"' {
		s, err := strconv.Unquote(string(b))
		if err != nil {
			return err
		}
		return p.Set(s)
	}
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return err
	}
	*p = Size(n)
	return nil
}

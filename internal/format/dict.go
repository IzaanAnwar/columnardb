package format

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
	"unsafe"
)

// Dict is a segment's sorted string dictionary.
type Dict struct {
	offs []uint32
	data []byte
}

// Len returns the number of entries.
func (d *Dict) Len() int {
	if len(d.offs) == 0 {
		return 0
	}
	return len(d.offs) - 1
}

// Bytes returns entry i without copying. The bytes belong to the segment.
func (d *Dict) Bytes(i int) []byte { return d.data[d.offs[i]:d.offs[i+1]] }

// EntryLen returns the length of entry i, read from the offsets alone.
func (d *Dict) EntryLen(i int) int { return int(d.offs[i+1] - d.offs[i]) }

// String returns a copy of entry i.
func (d *Dict) String(i int) string { return string(d.Bytes(i)) }

func (d *Dict) peek(i int) string {
	b := d.Bytes(i)
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b))
}

// LowerBound returns the first code whose string is >= s.
func (d *Dict) LowerBound(s string) int {
	return sort.Search(d.Len(), func(i int) bool { return d.peek(i) >= s })
}

// UpperBound returns the first code whose string is > s.
func (d *Dict) UpperBound(s string) int {
	return sort.Search(d.Len(), func(i int) bool { return d.peek(i) > s })
}

// Find returns the code of s, or -1.
func (d *Dict) Find(s string) int {
	i := d.LowerBound(s)
	if i < d.Len() && d.peek(i) == s {
		return i
	}
	return -1
}

// PrefixRange returns the codes [lo, hi) of entries starting with p. They
// are contiguous because the dictionary is sorted.
func (d *Dict) PrefixRange(p string) (lo, hi int) {
	lo = d.LowerBound(p)
	hi = lo + sort.Search(d.Len()-lo, func(i int) bool { return !strings.HasPrefix(d.peek(lo+i), p) })
	return lo, hi
}

// Match calls fn with every code whose entry satisfies pred.
func (d *Dict) Match(pred func([]byte) bool, fn func(code int)) {
	for i := 0; i < d.Len(); i++ {
		if pred(d.Bytes(i)) {
			fn(i)
		}
	}
}

// ContainsCodes calls fn with every code whose entry contains sub. It scans
// the dictionary's bytes once with a vectorized search instead of testing
// each entry.
func (d *Dict) ContainsCodes(sub []byte, fn func(code int)) {
	if len(sub) == 0 {
		for i := 0; i < d.Len(); i++ {
			fn(i)
		}
		return
	}
	pos, last := 0, -1
	for {
		j := bytes.Index(d.data[pos:], sub)
		if j < 0 {
			return
		}
		at := pos + j
		code := sort.Search(d.Len(), func(i int) bool { return int(d.offs[i+1]) > at })
		if code < d.Len() && at+len(sub) <= int(d.offs[code+1]) {
			if code != last {
				fn(code)
				last = code
			}
			pos = int(d.offs[code+1])
		} else {
			pos = at + 1
		}
		if pos >= len(d.data) {
			return
		}
	}
}

// Dict returns column col's dictionary, or nil for a column without one.
func (s *Segment) Dict(col int) (*Dict, error) {
	c := &s.Footer.Columns[col]
	if c.StrKind != StrDict {
		return nil, nil
	}
	s.dictOnce[col].Do(func() {
		offs, err := s.checked(c.DictOffs)
		if err != nil {
			s.dictErrs[col] = err
			return
		}
		data, err := s.checked(c.DictData)
		if err != nil {
			s.dictErrs[col] = err
			return
		}
		d := &Dict{offs: View[uint32](offs), data: data}
		if err := validateOffsets(d.offs, len(data)); err != nil {
			s.dictErrs[col] = fmt.Errorf("column %q dictionary: %w", c.Name, err)
			return
		}
		s.dicts[col] = d
	})
	if s.dictErrs[col] != nil {
		return nil, s.dictErrs[col]
	}
	if s.dicts[col] == nil {
		return &Dict{}, nil
	}
	return s.dicts[col], nil
}

// validateOffsets requires string offsets to run from zero to exactly the
// end of the data without going back, as the writer lays them out. Open has
// sized the offsets to the entries, and no entries means no offsets.
func validateOffsets(offs []uint32, dataLen int) error {
	if len(offs) == 0 {
		if dataLen != 0 {
			return fmt.Errorf("%w: %d bytes of strings without offsets", ErrCorrupt, dataLen)
		}
		return nil
	}
	if offs[0] != 0 || uint64(offs[len(offs)-1]) != uint64(dataLen) {
		return fmt.Errorf("%w: string offsets run from %d to %d over %d bytes", ErrCorrupt, offs[0], offs[len(offs)-1], dataLen)
	}
	for i := 1; i < len(offs); i++ {
		if offs[i] < offs[i-1] {
			return fmt.Errorf("%w: string offsets out of order", ErrCorrupt)
		}
	}
	return nil
}

package exec

import (
	"fmt"
	"math"
	"unicode/utf8"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// DuckDB's bounds on substring's start and length, outside which it
// fails rather than clamps.
const (
	minSubstringStart  = -(1 << 32)
	maxSubstringStart  = 1<<32 - 1
	minSubstringLength = -(1 << 32)
	maxSubstringLength = 1<<32 - 1
)

// substringMap is substring(s, start[, length]) with constant start and
// length, in code points, as DuckDB computes it: a start from 1 counts
// from the first character, 0 from just before it and a negative one
// from the end; a negative length takes the characters before the start
// instead of after it. The range is then clipped to the string.
type substringMap struct {
	start     int64
	length    int64
	hasLength bool
}

// bindSubstring reads the constant arguments of substring; isNull is set
// when one of them is NULL, which makes every result null.
func bindSubstring(c plan.Call) (m *substringMap, isNull bool, err error) {
	if len(c.Args) != 2 && len(c.Args) != 3 {
		return nil, false, fmt.Errorf("substring takes 2 or 3 arguments, not %d", len(c.Args))
	}
	var ints [2]int64
	for i, a := range c.Args[1:] {
		k, isConst := a.(plan.Const)
		if isConst && k.Value == nil {
			return nil, true, nil
		}
		n, isInt := k.Value.(int64)
		if !isConst || !isInt {
			return nil, false, fmt.Errorf("%s: the start and length must be integer constants", plan.Name(c, nil))
		}
		ints[i] = n
	}
	m = &substringMap{start: ints[0], length: ints[1], hasLength: len(c.Args) == 3}
	switch {
	case m.start < minSubstringStart || m.start > maxSubstringStart:
		return nil, false, fmt.Errorf("%s: the start is outside [%d, %d]", plan.Name(c, nil), int64(minSubstringStart), int64(maxSubstringStart))
	case m.length < minSubstringLength || m.length > maxSubstringLength:
		return nil, false, fmt.Errorf("%s: the length is outside [%d, %d]", plan.Name(c, nil), int64(minSubstringLength), int64(maxSubstringLength))
	}
	return m, false, nil
}

// apply appends to dst the substring of src.
func (m *substringMap) apply(dst, src []byte) []byte {
	from, to := m.bounds(src)
	if from >= to {
		return dst
	}
	lo := byteOffset(src, 0, from)
	hi := byteOffset(src, lo, to-from)
	return append(dst, src[lo:hi]...)
}

// bounds returns the range of code points of src the substring takes,
// from at least 0; it may end past src's end.
func (m *substringMap) bounds(src []byte) (from, to int64) {
	start := m.start - 1
	if m.start < 0 {
		start = int64(utf8.RuneCount(src)) + m.start
	}
	switch {
	case !m.hasLength:
		return max(start, 0), math.MaxInt64
	case m.length >= 0:
		return max(start, 0), start + m.length
	}
	return max(start+m.length, 0), start
}

// byteOffset returns the offset in s of the code point n code points after
// the one at byte at, or len(s) when s ends first.
func byteOffset(s []byte, at int, n int64) int {
	for ; n > 0 && at < len(s); n-- {
		if s[at] < utf8.RuneSelf {
			at++
			continue
		}
		_, w := utf8.DecodeRune(s[at:])
		at += w
	}
	return at
}

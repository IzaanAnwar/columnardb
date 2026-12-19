package exec

import (
	"cmp"
	"strings"

	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// columnOrder is one column of a sort, ascending with nulls first unless
// desc, which reverses both.
type columnOrder struct {
	vec  *vector.Vector
	desc bool
}

// rowComparator orders rows by cols, then by row number, so that the
// order is total. Each column's comparison is chosen once, by type and
// by whether it has nulls, rather than per comparison.
func rowComparator(cols []columnOrder) func(a, b int) int {
	if f := intsComparator(cols); f != nil {
		return f
	}
	cmps := make([]func(a, b int) int, len(cols))
	for i, c := range cols {
		cmps[i] = columnComparator(c)
	}
	return chainComparators(cmps)
}

// chainComparators orders by each of cmps in turn, then by row number.
func chainComparators(cmps []func(a, b int) int) func(a, b int) int {
	if len(cmps) == 1 {
		first := cmps[0]
		return func(a, b int) int {
			if c := first(a, b); c != 0 {
				return c
			}
			return cmp.Compare(a, b)
		}
	}
	return func(a, b int) int {
		for _, f := range cmps {
			if c := f(a, b); c != 0 {
				return c
			}
		}
		return cmp.Compare(a, b)
	}
}

// intsComparator serves the common sort by integers without nulls in one
// function, or returns nil when some column is of another kind.
func intsComparator(cols []columnOrder) func(a, b int) int {
	ints := make([][]int64, len(cols))
	desc := make([]bool, len(cols))
	for i, c := range cols {
		if (c.vec.Type != schema.TypeInt64 && c.vec.Type != schema.TypeTimestamp) || c.vec.Valid != nil {
			return nil
		}
		ints[i], desc[i] = c.vec.Ints, c.desc
	}
	return func(a, b int) int {
		for i, col := range ints {
			if x, y := col[a], col[b]; x != y {
				if (x < y) != desc[i] {
					return -1
				}
				return 1
			}
		}
		return cmp.Compare(a, b)
	}
}

func columnComparator(c columnOrder) func(a, b int) int {
	v := c.vec
	var f func(a, b int) int
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		f = sliceComparator(v.Ints, c.desc)
	case schema.TypeFloat64:
		f = sliceComparator(v.Floats, c.desc)
	case schema.TypeString:
		s := v.Strs
		if c.desc {
			f = func(a, b int) int { return strings.Compare(s[b], s[a]) }
		} else {
			f = func(a, b int) int { return strings.Compare(s[a], s[b]) }
		}
	default:
		f = func(a, b int) int { return vector.Compare(v, a, b) }
		if c.desc {
			f = func(a, b int) int { return vector.Compare(v, b, a) }
		}
		return f
	}
	if v.Valid == nil {
		return f
	}
	valid := v.Valid
	return func(a, b int) int {
		va, vb := valid.Get(a), valid.Get(b)
		switch {
		case va && vb:
			return f(a, b)
		case va == vb:
			return 0
		case va == c.desc:
			return -1
		}
		return 1
	}
}

func sliceComparator[T cmp.Ordered](s []T, desc bool) func(a, b int) int {
	if desc {
		return func(a, b int) int { return cmp.Compare(s[b], s[a]) }
	}
	return func(a, b int) int { return cmp.Compare(s[a], s[b]) }
}

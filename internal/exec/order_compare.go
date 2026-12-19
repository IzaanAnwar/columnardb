package exec

import (
	"cmp"
	"math"
	"strings"

	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// direction is how one column of a sort orders: ascending unless desc,
// and nulls after every value unless nullsFirst, in either direction. It
// and compareFloats are the one definition of order that the final sort
// and a group-by's choice of each partition's top groups both follow, so
// that the two agree on which rows a LIMIT keeps.
type direction struct {
	desc, nullsFirst bool
}

func directionOf(o plan.Order) direction {
	return direction{desc: o.IsDesc, nullsFirst: o.NullsFirst}
}

// compareNulls orders two values of which one or both may be null by
// where d puts nulls. It is 0 when both are null or neither is.
func (d direction) compareNulls(aNull, bNull bool) int {
	switch {
	case aNull == bNull:
		return 0
	case aNull == d.nullsFirst:
		return -1
	}
	return 1
}

// orient turns c, an ascending comparison, into one in direction d.
func (d direction) orient(c int) int {
	if d.desc {
		return -c
	}
	return c
}

// compareFloats orders floats as SQL does: NaN equals NaN and is above
// every other number, where cmp.Compare puts it below.
func compareFloats(x, y float64) int {
	switch {
	case x < y:
		return -1
	case x > y:
		return 1
	case x == y:
		return 0
	}
	return btoi(math.IsNaN(x)) - btoi(math.IsNaN(y))
}

// minFloat and maxFloat are MIN and MAX in the order of compareFloats:
// NaN is above every number, so MIN is NaN only when every value is and
// MAX is NaN when any value is. Zeros pick as math.Min and math.Max do.
func minFloat(x, y float64) float64 {
	switch {
	case math.IsNaN(x):
		return y
	case math.IsNaN(y):
		return x
	}
	return math.Min(x, y)
}

func maxFloat(x, y float64) float64 {
	switch {
	case math.IsNaN(x):
		return x
	case math.IsNaN(y):
		return y
	}
	return math.Max(x, y)
}

// columnOrder is one column of a sort.
type columnOrder struct {
	vec *vector.Vector
	dir direction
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
		ints[i], desc[i] = c.vec.Ints, c.dir.desc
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
	v, desc := c.vec, c.dir.desc
	var f func(a, b int) int
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		f = sliceComparator(v.Ints, desc)
	case schema.TypeFloat64:
		s := v.Floats
		if desc {
			f = func(a, b int) int { return compareFloats(s[b], s[a]) }
		} else {
			f = func(a, b int) int { return compareFloats(s[a], s[b]) }
		}
	case schema.TypeString:
		s := v.Strs
		if desc {
			f = func(a, b int) int { return strings.Compare(s[b], s[a]) }
		} else {
			f = func(a, b int) int { return strings.Compare(s[a], s[b]) }
		}
	default:
		bits := v.Bools
		f = func(a, b int) int { return c.dir.orient(btoi(bits.Get(a)) - btoi(bits.Get(b))) }
	}
	if v.Valid == nil {
		return f
	}
	valid, dir := v.Valid, c.dir
	return func(a, b int) int {
		va, vb := valid.Get(a), valid.Get(b)
		if va && vb {
			return f(a, b)
		}
		return dir.compareNulls(!va, !vb)
	}
}

func sliceComparator[T cmp.Ordered](s []T, desc bool) func(a, b int) int {
	if desc {
		return func(a, b int) int { return cmp.Compare(s[b], s[a]) }
	}
	return func(a, b int) int { return cmp.Compare(s[a], s[b]) }
}

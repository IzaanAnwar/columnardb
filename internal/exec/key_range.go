package exec

import (
	"math"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

func (r span) union(o span) span { return span{min(r.lo, o.lo), max(r.hi, o.hi)} }

// computedWidth lays out a computed integer key like a column (see
// packedWidth): by the bounds of its values over the rows of segs, which
// interval arithmetic derives from their columns' statistics, in steps
// of n.
func computedWidth(e *batchExpr, segs []*format.Segment) (width uint, base int64, n uint64, ok bool) {
	if e.isNull {
		return 1, 0, 1, true
	}
	var all span
	seen := false
	for _, seg := range segs {
		r, isNull, ok := e.spanIn(seg)
		switch {
		case !ok:
			return 0, 0, 0, false
		case isNull:
		case !seen:
			all, seen = r, true
		default:
			all = all.union(r)
		}
	}
	if !seen {
		return 1, 0, 1, true
	}
	n = valueStep(e.root)
	width, _, ok = intWidth(0, int64(uint64(all.hi-all.lo)/n))
	return width, all.lo, n, ok
}

// valueStep returns n such that the values of nd differ by multiples of
// n: date_trunc's are whole units, or whole days from month up.
func valueStep(nd *exprNode) uint64 {
	if nd.fn != fnTrunc {
		return 1
	}
	return uint64(unitMillis[min(nd.unit, unitDay)])
}

// spanIn bounds the values of e over the rows of seg. It reports false
// when e has values it cannot bound, and isNull when it has none.
func (e *batchExpr) spanIn(seg *format.Segment) (r span, isNull, ok bool) {
	stats := func(c schema.Column) (span, bool, bool) {
		if c.Type != schema.TypeInt64 && c.Type != schema.TypeTimestamp {
			return span{}, false, false
		}
		idx := seg.ColumnIndex(c.Name)
		if idx < 0 || !seg.Footer.Columns[idx].HasStats {
			return span{}, true, true
		}
		fc := &seg.Footer.Columns[idx]
		return span{int64(fc.Min), int64(fc.Max)}, false, true
	}
	return e.nodeSpan(e.root, stats)
}

func (e *batchExpr) nodeSpan(nd *exprNode, stats func(schema.Column) (span, bool, bool)) (r span, isNull, ok bool) {
	switch {
	case nd.isNull():
		return span{}, true, true
	case nd.typ != schema.TypeInt64 && nd.typ != schema.TypeTimestamp:
		return span{}, false, false
	case nd.col >= 0:
		return stats(e.cols[nd.col])
	case nd.isConst:
		return span{nd.ci, nd.ci}, false, true
	case nd.whens != nil:
		return e.caseSpan(nd, stats)
	}
	x, xNull, ok := e.nodeSpan(nd.x, stats)
	if !ok || xNull {
		return span{}, xNull, ok
	}
	switch {
	case nd.fn == fnExtract:
		return extractRange(nd.unit, x), false, true
	case nd.fn == fnTrunc:
		r, ok := truncRange(nd.unit, x)
		return r, false, ok
	case nd.y == nil:
		if x.lo == math.MinInt64 {
			return span{}, false, false
		}
		return span{-x.hi, -x.lo}, false, true
	}
	y, yNull, ok := e.nodeSpan(nd.y, stats)
	if !ok || yNull {
		return span{}, yNull, ok
	}
	r, ok = arithSpan(nd.op, x, y)
	return r, false, ok
}

// arithSpan bounds x op y for x in a and y in b, and reports false when
// some of those could overflow.
func arithSpan(op plan.ArithOp, a, b span) (span, bool) {
	switch op {
	case plan.ArithAdd:
		if intOverflows(op, a.lo, b.lo) || intOverflows(op, a.hi, b.hi) {
			return span{}, false
		}
		return span{a.lo + b.lo, a.hi + b.hi}, true
	case plan.ArithSub:
		if intOverflows(op, a.lo, b.hi) || intOverflows(op, a.hi, b.lo) {
			return span{}, false
		}
		return span{a.lo - b.hi, a.hi - b.lo}, true
	case plan.ArithMul:
		r := span{math.MaxInt64, math.MinInt64}
		for _, x := range []int64{a.lo, a.hi} {
			for _, y := range []int64{b.lo, b.hi} {
				if mulOverflows(x, y) {
					return span{}, false
				}
				r = r.union(span{x * y, x * y})
			}
		}
		return r, true
	case plan.ArithMod:
		// |x % y| < |y| and |x % y| <= |x|, with the sign of x.
		m := max(absBound(b.lo), absBound(b.hi)) - 1
		lo, hi := max(-m, min(a.lo, 0)), min(m, max(a.hi, 0))
		return span{lo, hi}, true
	}
	return span{}, false
}

// absBound is |x|, or MaxInt64 for MinInt64.
func absBound(x int64) int64 {
	switch {
	case x == math.MinInt64:
		return math.MaxInt64
	case x < 0:
		return -x
	}
	return x
}

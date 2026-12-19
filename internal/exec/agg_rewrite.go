package exec

import (
	"math"
	"math/bits"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// An aggregate of x + c, x - c or c - x, for a column x and a constant c,
// is computed from the aggregates of x when that gives exactly what
// evaluating it row by row would: SUM(x + c) = SUM(x) + c·COUNT(x),
// AVG(x + c) the same over COUNT(x), MIN and MAX of x moved by c, and
// COUNT(x + c) = COUNT(x). Identical aggregates of x are computed once,
// so the ninety sums of ClickBench's Q30 cost one sum and one count.
//
// Exactness is proven from the statistics of the blocks the query scans,
// which bound every value it can select:
//   - integer x and c: no x ± c at the bounds overflows, so no row would
//     fail; for SUM and AVG, also rows·(max|x| + |c|) fits an int64, so
//     neither SUM(x) nor the result can overflow where the rows' sum
//     would not, and the sums are exact integers either way.
//   - a float result: MIN, MAX and COUNT always, since rounding is
//     monotone and float arithmetic never fails. SUM and AVG only when
//     c and every x are integers and rows·(max|x| + |c|) is at most 2^53:
//     every value and partial sum is then exact, so both ways reach the
//     same exact sum. A float x proves integers by its chunks' encodings:
//     decimals without fractional digits, or an integral constant.
//
// Anything else is evaluated row by row, a batch at a time (agg_arg.go).

// aggPlan is how a query's aggregates are computed: run is what the scan
// aggregates, and each requested aggregate is derived from run.
type aggPlan struct {
	run []boundAgg
	// derive, one per requested aggregate, is nil when run is exactly
	// the requested aggregates.
	derive []derivedAgg
}

type affineForm uint8

const (
	xPlusC affineForm = iota
	xMinusC
	cMinusX
)

type derivedAgg struct {
	name string
	// direct means the result is run[of] itself.
	direct bool
	fn     plan.AggFunc
	form   affineForm
	// of is the aggregate of x the result moves: SUM, MIN, MAX or COUNT;
	// count is COUNT(x), for SUM and AVG.
	of, count int
	isFloat   bool
	ci        int64
	cf        float64
}

func planAggs(sc *scan, aggs []plan.Agg) (aggPlan, error) {
	hasExpr := false
	for _, a := range aggs {
		hasExpr = hasExpr || a.Arg != nil
	}
	if !hasExpr {
		run, err := bindAggs(sc.schema, aggs)
		return aggPlan{run: run}, err
	}
	p := aggPlan{derive: make([]derivedAgg, len(aggs))}
	index := map[string]int{}
	add := func(a plan.Agg) (int, error) {
		key := plan.AggKey(a)
		if i, ok := index[key]; ok {
			return i, nil
		}
		b, err := bindAggs(sc.schema, []plan.Agg{a})
		if err != nil {
			return 0, err
		}
		index[key] = len(p.run)
		p.run = append(p.run, b[0])
		return len(p.run) - 1, nil
	}
	bounds := map[string]*colBounds{}
	for i, a := range aggs {
		d := &p.derive[i]
		d.name = a.Name()
		ok, err := rewriteAgg(sc, a, d, bounds, add)
		if err != nil {
			return aggPlan{}, err
		}
		if ok {
			continue
		}
		d.direct = true
		if d.of, err = add(a.Unaliased()); err != nil {
			return aggPlan{}, err
		}
	}
	return p, nil
}

// rewriteAgg fills d to derive a from aggregates of its column, added
// with add, if a is an aggregate of x ± c that the column's statistics
// prove exact.
func rewriteAgg(sc *scan, a plan.Agg, d *derivedAgg, bounds map[string]*colBounds, add func(plan.Agg) (int, error)) (bool, error) {
	if a.Arg == nil {
		return false, nil
	}
	col, c, form, ok := affineOf(a.Arg)
	if !ok {
		return false, nil
	}
	x, ok := sc.schema.Lookup(col)
	if !ok || x.Type != schema.TypeInt64 && x.Type != schema.TypeFloat64 {
		return false, nil
	}
	d.fn, d.form = a.Fn, form
	switch v := c.(type) {
	case int64:
		d.ci, d.cf = v, float64(v)
	case float64:
		d.cf, d.isFloat = v, true
	default:
		return false, nil
	}
	d.isFloat = d.isFloat || x.Type == schema.TypeFloat64
	b := bounds[col]
	if b == nil {
		b = scanBounds(sc, x)
		bounds[col] = b
	}
	if !d.provable(b) {
		return false, nil
	}
	of := plan.Agg{Fn: a.Fn, Column: col}
	switch {
	case a.Fn == plan.AggAvg:
		of.Fn = plan.AggSum
	case form == cMinusX && a.Fn == plan.AggMin:
		of.Fn = plan.AggMax
	case form == cMinusX && a.Fn == plan.AggMax:
		of.Fn = plan.AggMin
	}
	var err error
	if d.of, err = add(of); err != nil {
		return false, err
	}
	if of.Fn == plan.AggSum {
		if d.count, err = add(plan.Agg{Fn: plan.AggCount, Column: col}); err != nil {
			return false, err
		}
	}
	return true, nil
}

// affineOf matches x + c, c + x, x - c and c - x.
func affineOf(s plan.Scalar) (col string, c any, form affineForm, ok bool) {
	e, isArith := s.(plan.Arith)
	if !isArith || e.Op != plan.ArithAdd && e.Op != plan.ArithSub {
		return "", nil, 0, false
	}
	if x, isCol := e.L.(plan.ColRef); isCol {
		k, isConst := e.R.(plan.Const)
		return x.Name, k.Value, pick(e.Op == plan.ArithAdd, xPlusC, xMinusC), isConst
	}
	if x, isCol := e.R.(plan.ColRef); isCol {
		k, isConst := e.L.(plan.Const)
		return x.Name, k.Value, pick(e.Op == plan.ArithAdd, xPlusC, cMinusX), isConst
	}
	return "", nil, 0, false
}

// colBounds bounds the values of a column in the blocks a scan reads,
// selected or not.
type colBounds struct {
	rows     uint64
	isFloat  bool
	hasStats bool
	lo, hi   int64
	flo, fhi float64
	// integral is set when every float chunk holds only integers.
	integral bool
}

// Blocks the filter's statistics rule out are left out, as the scan
// leaves them.
func scanBounds(sc *scan, col schema.Column) *colBounds {
	b := &colBounds{isFloat: col.Type == schema.TypeFloat64, integral: true}
	for i := range sc.tasks {
		t := &sc.tasks[i]
		if (&blockEval{plan: t.plan, blk: t.blk, rows: t.rows}).prune(sc.root) == selNone {
			continue
		}
		b.rows += uint64(t.rows)
		seg := t.plan.seg
		ci := seg.ColumnIndex(col.Name)
		if ci < 0 {
			continue
		}
		ch := &seg.Footer.Columns[ci].Chunks[t.blk]
		if !ch.HasStats {
			continue
		}
		if b.isFloat {
			lo, hi := ch.MinFloat(), ch.MaxFloat()
			if !b.hasStats {
				b.flo, b.fhi = lo, hi
			}
			b.flo, b.fhi = math.Min(b.flo, lo), math.Max(b.fhi, hi)
			b.integral = b.integral && isIntegralChunk(ch)
		} else {
			lo, hi := ch.MinInt(), ch.MaxInt()
			if !b.hasStats {
				b.lo, b.hi = lo, hi
			}
			b.lo, b.hi = min(b.lo, lo), max(b.hi, hi)
		}
		b.hasStats = true
	}
	return b
}

func isIntegralChunk(ch *format.Chunk) bool {
	switch ch.Enc {
	case format.EncDecimal:
		return ch.Exp == 0
	case format.EncConst:
		x := math.Float64frombits(uint64(ch.Base))
		return x == math.Trunc(x) && !math.IsInf(x, 0)
	}
	return false
}

// exactFloats bounds the integers a float64 holds exactly, all of them.
const exactFloats = 1 << 53

func (d *derivedAgg) provable(b *colBounds) bool {
	needsSum := d.fn == plan.AggSum || d.fn == plan.AggAvg
	if d.isFloat {
		if math.IsInf(d.cf, 0) || math.IsNaN(d.cf) {
			return false
		}
		if !needsSum {
			return true
		}
		if d.cf != math.Trunc(d.cf) || math.Abs(d.cf) > exactFloats {
			return false
		}
		if !b.hasStats {
			return true
		}
		m := max(absInt(b.lo), absInt(b.hi))
		if b.isFloat {
			fm := math.Max(math.Abs(b.flo), math.Abs(b.fhi))
			if !b.integral || fm > exactFloats {
				return false
			}
			m = uint64(fm)
		}
		return m <= exactFloats && sumFits(b.rows, m, uint64(math.Abs(d.cf)), exactFloats)
	}
	if !b.hasStats {
		return true
	}
	for _, x := range []int64{b.lo, b.hi} {
		if _, ok := d.moveInt(x); !ok {
			return false
		}
	}
	if !needsSum {
		return true
	}
	return sumFits(b.rows, max(absInt(b.lo), absInt(b.hi)), absInt(d.ci), math.MaxInt64)
}

// sumFits reports whether rows values of magnitude at most m + c sum to
// at most limit in magnitude.
func sumFits(rows, m, c, limit uint64) bool {
	m, carry := bits.Add64(m, c, 0)
	hi, lo := bits.Mul64(rows, m)
	return carry == 0 && hi == 0 && lo <= limit
}

func absInt(x int64) uint64 {
	if x < 0 {
		return -uint64(x)
	}
	return uint64(x)
}

// moveInt applies the form to an integer x and reports whether it fits.
func (d *derivedAgg) moveInt(x int64) (int64, bool) {
	switch d.form {
	case xPlusC:
		return x + d.ci, !intOverflows(plan.ArithAdd, x, d.ci)
	case xMinusC:
		return x - d.ci, !intOverflows(plan.ArithSub, x, d.ci)
	}
	return d.ci - x, !intOverflows(plan.ArithSub, d.ci, x)
}

func (d *derivedAgg) moveFloat(x float64) float64 {
	switch d.form {
	case xPlusC:
		return x + d.cf
	case xMinusC:
		return x - d.cf
	}
	return d.cf - x
}

package columnardb

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/sql"
)

// Aggregates of expressions must answer exactly what evaluating the
// expression row by row and aggregating the values would, errors
// included, whether the engine rewrites them over the column's own
// aggregates or evaluates them.

var exprAggSchema = &Schema{Version: 1, Columns: []Column{
	{Name: "id", Type: Int64},
	{Name: "g", Type: Int64},
	{Name: "v", Type: Int64, Nullable: true},
	{Name: "f", Type: Float64, Nullable: true},
}}

// exprAggRow places values so that parts differ in what they prove: ids
// below 1000 hold small integers and integral floats, with a block of
// constants; ids 1000 to 1999 hold integers next to the int64 limits and
// floats with fractions; ids from 2000 hold floats of no decimal form,
// with integers next to the int64 maximum up to 2255 and small ones
// after, and a block of 0.1s from 2256 to 2511. Ids from 3000 stay in memory, and from 3300 their floats are 0.
func exprAggRow(rng *rand.Rand, id int64) map[string]any {
	maybe := func(x any) any {
		if rng.IntN(10) == 0 {
			return nil
		}
		return x
	}
	small := rng.Int64N(2001) - 1000
	var v, f any
	switch {
	case id >= 768 && id < 1024:
		v, f = int64(42), 7.0
	case id < 1000:
		v, f = maybe(small), maybe(float64(rng.Int64N(1001)-500))
	case id < 2000:
		switch id % 3 {
		case 0:
			v = math.MaxInt64 - rng.Int64N(50)
		case 1:
			v = math.MinInt64 + rng.Int64N(50)
		default:
			v = small
		}
		v, f = maybe(v), maybe(float64(rng.Int64N(400001)-200000)/100)
	case id < 2256:
		v, f = maybe(math.MaxInt64-rng.Int64N(1000)), maybe(rng.NormFloat64()*1e3)
	case id < 2512:
		v, f = maybe(small), maybe(0.1)
	case id < 3000:
		v, f = maybe(small), maybe(rng.NormFloat64()*1e3)
	case id < 3300:
		v, f = maybe(small), maybe(float64(rng.Int64N(101)))
	default:
		v, f = maybe(small), 0.0
	}
	return map[string]any{"id": id, "g": id % 5, "v": v, "f": f}
}

func loadExprAggDB(t *testing.T, parallelism int) (*DB, []map[string]any) {
	t.Helper()
	db, err := Create(t.TempDir(), exprAggSchema, WithBlockRows(256), WithSegmentRows(1000), WithParallelism(parallelism))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rng := rand.New(rand.NewPCG(5, 8))
	var rows []map[string]any
	for id := int64(0); id < 3400; id += 200 {
		batch := make([]map[string]any, 200)
		for i := range batch {
			batch[i] = exprAggRow(rng, id+int64(i))
		}
		if err := db.Insert(batch...); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, batch...)
	}
	deleted := map[int64]bool{}
	for _, r := range [][2]int64{{10, 20}, {1500, 1510}, {3100, 3105}} {
		if _, err := db.Delete(context.Background(), Between("id", r[0], r[1])); err != nil {
			t.Fatal(err)
		}
		for id := r[0]; id <= r[1]; id++ {
			deleted[id] = true
		}
	}
	live := rows[:0:0]
	for _, r := range rows {
		if !deleted[r["id"].(int64)] {
			live = append(live, r)
		}
	}
	return db, live
}

func TestSQL_AggregatesOfExpressionsMatchRowByRow(t *testing.T) {
	t.Parallel()
	exprs := []string{
		"v + 1", "v + 89", "1 + v", "v - 1", "7 - v", "v + 0",
		"v + 9223372036854775807", "v - 9223372036854775807", "v + -9223372036854775808", "-9223372036854775808 - v",
		"v + 0.5", "v - 2.0", "2.0 - v", "v + 9007199254740993",
		"f + 1", "f - 3", "10 - f", "f + 0.5", "f + -0.0", "-0.0 - f", "f + 4503599627370496", "f + 9007199254740993",
		"v * 3", "v * 9223372036854775807", "-v", "v % 7", "v % 0", "v / 0", "f / 2", "(v + 1) + 2", "v + NULL", "v * v",
		"f + g", "g * v", "v - id",
		"CASE WHEN g = 1 THEN v ELSE f END", "CASE WHEN v > 0 THEN v END", "CASE WHEN v IS NULL THEN 0 ELSE v END",
		"CASE WHEN f > 0 THEN v % 0 ELSE 1 END", "CASE WHEN g = 0 THEN v * 9223372036854775807 ELSE 0 END",
		"CASE WHEN id >= 2000 AND id < 2256 THEN 1 ELSE v * 9223372036854775807 END", "CASE WHEN g = 3 THEN NULL WHEN g < 3 THEN g ELSE id END",
		"CASE WHEN g = 2 THEN CASE WHEN v < 0 THEN -v ELSE v END END + 1",
	}
	filters := []string{"", "WHERE id < 1000", "WHERE id >= 1000 AND id < 2000", "WHERE id >= 2000", "WHERE id >= 2000 AND id < 2256", "WHERE id >= 2256", "WHERE id >= 2256 AND id < 2512", "WHERE id >= 3300", "WHERE id < 768", "WHERE g = 2", "WHERE id < 0"}
	for _, parallelism := range []int{1, 2, 8} {
		t.Run(fmt.Sprintf("parallelism %d", parallelism), func(t *testing.T) {
			t.Parallel()
			db, rows := loadExprAggDB(t, parallelism)
			for _, e := range exprs {
				for _, where := range filters {
					for _, grouped := range []bool{false, true} {
						checkExprAggs(t, db, rows, e, where, grouped)
					}
				}
			}
		})
	}
}

var exprAggFuncs = []string{"SUM", "AVG", "MIN", "MAX", "COUNT"}

// checkExprAggs runs every aggregate of e at once, next to plain
// aggregates of v, and when the whole fails, each aggregate alone.
func checkExprAggs(t *testing.T, db *DB, rows []map[string]any, e, where string, grouped bool) {
	t.Helper()
	items := make([]string, 0, len(exprAggFuncs)+3)
	for _, fn := range exprAggFuncs {
		items = append(items, fmt.Sprintf("%s(%s)", fn, e))
	}
	items = append(items, "COUNT(v)", "MIN(v)", "COUNT(*)")
	checkExprQuery(t, db, rows, items, where, grouped)
	for _, it := range items[:len(exprAggFuncs)] {
		checkExprQuery(t, db, rows, []string{it}, where, grouped)
	}
}

func checkExprQuery(t *testing.T, db *DB, rows []map[string]any, items []string, where string, grouped bool) {
	t.Helper()
	query := "SELECT " + strings.Join(items, ", ") + " FROM t " + where
	if grouped {
		query = "SELECT g, " + strings.Join(items, ", ") + " FROM t " + where + " GROUP BY g ORDER BY g"
	}
	q, err := sql.Parse(query, func(string) bool { return true })
	if err != nil {
		t.Fatalf("%s: parse: %v", query, err)
	}
	var filter func(map[string]any) bool
	if q.Filter != nil {
		o := &oracle{}
		filter = func(r map[string]any) bool { ok, known := o.matches(q.Filter, r); return ok && known }
	}
	groups := map[int64][]map[string]any{}
	for _, r := range rows {
		if filter == nil || filter(r) {
			k := r["g"].(int64)
			if !grouped {
				k = 0
			}
			groups[k] = append(groups[k], r)
		}
	}
	var want [][]any
	var wantErr error
	for k := int64(0); k < 5; k++ {
		rs, ok := groups[k]
		if grouped && !ok || !grouped && k > 0 {
			continue
		}
		var row []any
		if grouped {
			row = append(row, k)
		}
		for _, a := range q.Aggs {
			v, err := bruteAggregate(a, rs)
			if err != nil && wantErr == nil {
				wantErr = err
			}
			row = append(row, v)
		}
		want = append(want, row)
	}
	res, err := db.SQL(context.Background(), query)
	if wantErr != nil {
		if err == nil || !strings.Contains(err.Error(), wantErr.Error()) {
			t.Fatalf("%s: err = %v, want %q", query, err, wantErr)
		}
		return
	}
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	if res.Len() != len(want) {
		t.Fatalf("%s: %d rows, want %d", query, res.Len(), len(want))
	}
	for r, w := range want {
		for c, x := range w {
			if got := res.Value(r, c); !exactlySame(got, x) {
				t.Fatalf("%s: row %d column %s = %#v, want %#v", query, r, res.Columns[c].Name, got, x)
			}
		}
	}
}

// exactlySame compares floats bit for bit, but for NaN payloads.
func exactlySame(got, want any) bool {
	g, gok := got.(float64)
	w, wok := want.(float64)
	if gok && wok {
		return g == w && math.Signbit(g) == math.Signbit(w) || math.IsNaN(g) && math.IsNaN(w)
	}
	return got == want
}

// bruteAggregate evaluates a's argument row by row and aggregates the
// values the slow, obvious way: integer sums exactly, float sums exactly
// and then rounded once.
func bruteAggregate(a plan.Agg, rows []map[string]any) (any, error) {
	arg := a.Arg
	if arg == nil {
		arg = plan.ColRef{Name: a.Column}
	}
	var vals []any
	for _, r := range rows {
		if a.Fn == plan.AggCountAll {
			vals = append(vals, int64(1))
			continue
		}
		v, err := bruteEval(arg, r)
		if err != nil {
			return nil, err
		}
		if v != nil {
			vals = append(vals, v)
		}
	}
	switch a.Fn {
	case plan.AggCount, plan.AggCountAll:
		return int64(len(vals)), nil
	}
	if len(vals) == 0 {
		return nil, nil
	}
	if _, isFloat := vals[0].(float64); isFloat {
		return bruteFloats(a.Fn, vals), nil
	}
	return bruteInts(a.Fn, vals)
}

func bruteInts(fn plan.AggFunc, vals []any) (any, error) {
	var sum kernel.Int128
	lo, hi := vals[0].(int64), vals[0].(int64)
	for _, v := range vals {
		x := v.(int64)
		sum.Add(x)
		lo, hi = min(lo, x), max(hi, x)
	}
	switch fn {
	case plan.AggSum:
		s, ok := sum.Int64()
		if !ok {
			return nil, fmt.Errorf("overflows int64")
		}
		return s, nil
	case plan.AggAvg:
		return sum.Float64() / float64(len(vals)), nil
	case plan.AggMin:
		return lo, nil
	}
	return hi, nil
}

func bruteFloats(fn plan.AggFunc, vals []any) any {
	sum := new(big.Float).SetPrec(4096)
	lo, hi := vals[0].(float64), vals[0].(float64)
	inf := 0.0
	for _, v := range vals {
		x := v.(float64)
		lo, hi = math.Min(lo, x), math.Max(hi, x)
		if math.IsInf(x, 0) || math.IsNaN(x) {
			inf += x
			continue
		}
		sum.Add(sum, new(big.Float).SetFloat64(x))
	}
	s, _ := sum.Float64()
	if inf != 0 || math.IsNaN(inf) {
		s = inf
	}
	switch fn {
	case plan.AggSum:
		return s
	case plan.AggAvg:
		return s / float64(len(vals))
	case plan.AggMin:
		return lo
	}
	return hi
}

func bruteEval(s plan.Scalar, row map[string]any) (any, error) {
	switch x := s.(type) {
	case plan.ColRef:
		return row[x.Name], nil
	case plan.Const:
		return x.Value, nil
	case plan.Neg:
		v, err := bruteEval(x.X, row)
		switch n := v.(type) {
		case int64:
			if n == math.MinInt64 {
				return nil, fmt.Errorf("overflows int64")
			}
			return -n, err
		case float64:
			return -n, err
		}
		return nil, err
	case plan.Arith:
		l, err := bruteEval(x.L, row)
		if err != nil {
			return nil, err
		}
		r, err := bruteEval(x.R, row)
		if err != nil || l == nil || r == nil {
			return nil, err
		}
		return bruteArith(x.Op, l, r)
	case plan.Case:
		branch := x.Else
		o := &oracle{}
		for _, w := range x.Whens {
			if ok, known := o.matches(w.Cond, row); ok && known {
				branch = w.Then
				break
			}
		}
		if branch == nil {
			return nil, nil
		}
		v, err := bruteEval(branch, row)
		if n, ok := v.(int64); ok && bruteIsFloat(x) {
			return float64(n), err
		}
		return v, err
	case plan.Call:
		if x.Fn == "strlen" || x.Fn == "length" || x.Fn == "regexp_replace" {
			v, err := bruteEval(x.Args[0], row)
			if err != nil || v == nil {
				return nil, err
			}
			var consts []any
			for _, a := range x.Args[1:] {
				consts = append(consts, a.(plan.Const).Value)
			}
			return bruteStringCall(x.Fn, v.(string), consts)
		}
		v, err := bruteEval(x.Args[1], row)
		if err != nil || v == nil {
			return nil, err
		}
		return bruteTimeCall(x, v.(int64)), nil
	}
	return nil, fmt.Errorf("cannot evaluate %T", s)
}

// bruteIsFloat reports whether s gives floats, in the tests' schemas,
// where f is the one float column.
func bruteIsFloat(s plan.Scalar) bool {
	switch x := s.(type) {
	case plan.ColRef:
		return x.Name == "f"
	case plan.Const:
		_, ok := x.Value.(float64)
		return ok
	case plan.Neg:
		return bruteIsFloat(x.X)
	case plan.Arith:
		return x.Op == plan.ArithDiv || bruteIsFloat(x.L) || bruteIsFloat(x.R)
	case plan.Case:
		if x.Else != nil && bruteIsFloat(x.Else) {
			return true
		}
		for _, w := range x.Whens {
			if bruteIsFloat(w.Then) {
				return true
			}
		}
	}
	return false
}

func bruteArith(op plan.ArithOp, l, r any) (any, error) {
	li, lInt := l.(int64)
	ri, rInt := r.(int64)
	if lInt && rInt && op != plan.ArithDiv {
		a, b := big.NewInt(li), big.NewInt(ri)
		switch op {
		case plan.ArithAdd:
			a.Add(a, b)
		case plan.ArithSub:
			a.Sub(a, b)
		case plan.ArithMul:
			a.Mul(a, b)
		case plan.ArithMod:
			if ri == 0 {
				return nil, fmt.Errorf("division by zero")
			}
			return li % ri, nil
		}
		if !a.IsInt64() {
			return nil, fmt.Errorf("overflows int64")
		}
		return a.Int64(), nil
	}
	toFloat := func(v any) float64 {
		if i, ok := v.(int64); ok {
			return float64(i)
		}
		return v.(float64)
	}
	a, b := toFloat(l), toFloat(r)
	switch op {
	case plan.ArithAdd:
		return a + b, nil
	case plan.ArithSub:
		return a - b, nil
	case plan.ArithMul:
		return a * b, nil
	case plan.ArithDiv:
		return a / b, nil
	}
	return math.Mod(a, b), nil
}

func TestSQL_AggregatesOfExpressionsNotSupported(t *testing.T) {
	t.Parallel()
	db, _ := loadExprAggDB(t, 2)
	tests := []struct{ query, wantErr string }{
		{"SELECT AVG(length(f)) FROM t", "length(f): length needs a string, not a float64 value"},
		{"SELECT AVG(lower(f)) FROM t", "function lower is not supported yet"},
		{"SELECT SUM(1) FROM t", "sum(1) is not supported yet"},
		{"SELECT SUM(v + 'a') FROM t", "cannot apply + to a string value"},
		{"SELECT MIN(nope + 1) FROM t", "unknown column"},
		{"SELECT g + 1, SUM(v + 1) FROM t GROUP BY g + 1, length(v)", "length(v): length needs a string, not a int64 value"},
	}
	for _, tt := range tests {
		if _, err := db.SQL(context.Background(), tt.query); err == nil || !strings.Contains(err.Error(), tt.wantErr) {
			t.Errorf("%s: err = %v, want %q", tt.query, err, tt.wantErr)
		}
	}
}

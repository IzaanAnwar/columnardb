package columnardb

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

// The expression oracle computes GROUP BY queries with arithmetic over
// group keys and aggregates, HAVING, ORDER BY and LIMIT the slow way, a
// value at a time, and compares the engine's answers with its own.

type exprGroup struct {
	key  map[string]any
	rows []map[string]any
}

var errRefOverflow = errors.New("overflows int64")
var errRefDivZero = errors.New("division by zero")

// refExpr is an expression of the generated SQL with its value per group.
type refExpr struct {
	sql  string
	eval func(g *exprGroup) (any, error)
}

func refKey(col string) refExpr {
	return refExpr{col, func(g *exprGroup) (any, error) { return g.key[col], nil }}
}

func refConst(v any) refExpr {
	return refExpr{fmt.Sprint(v), func(*exprGroup) (any, error) { return v, nil }}
}

func refAgg(sql string, f func(rows []map[string]any) (any, error)) refExpr {
	return refExpr{sql, func(g *exprGroup) (any, error) { return f(g.rows) }}
}

func refArith(op string, l, r refExpr) refExpr {
	return refExpr{"(" + l.sql + " " + op + " " + r.sql + ")", func(g *exprGroup) (any, error) {
		a, err := l.eval(g)
		if err != nil {
			return nil, err
		}
		b, err := r.eval(g)
		if err != nil || a == nil || b == nil {
			return nil, err
		}
		return arithValues(op, a, b)
	}}
}

func refNeg(x refExpr) refExpr {
	return refExpr{"-" + x.sql, func(g *exprGroup) (any, error) {
		v, err := x.eval(g)
		switch v := v.(type) {
		case int64:
			if v == math.MinInt64 {
				return nil, errRefOverflow
			}
			return -v, err
		case float64:
			return -v, err
		}
		return v, err
	}}
}

func arithValues(op string, a, b any) (any, error) {
	x, xInt := a.(int64)
	y, yInt := b.(int64)
	if xInt && yInt && op != "/" {
		switch op {
		case "+":
			if (y > 0 && x > math.MaxInt64-y) || (y < 0 && x < math.MinInt64-y) {
				return nil, errRefOverflow
			}
			return x + y, nil
		case "-":
			if (y < 0 && x > math.MaxInt64+y) || (y > 0 && x < math.MinInt64+y) {
				return nil, errRefOverflow
			}
			return x - y, nil
		case "*":
			p := x * y
			if x != 0 && (p/x != y || x == -1 && y == math.MinInt64) {
				return nil, errRefOverflow
			}
			return p, nil
		case "%":
			if y == 0 {
				return nil, errRefDivZero
			}
			return x % y, nil
		}
	}
	f, g := toFloat64(a), toFloat64(b)
	switch op {
	case "+":
		return f + g, nil
	case "-":
		return f - g, nil
	case "*":
		return f * g, nil
	case "/":
		return f / g, nil
	}
	return math.Mod(f, g), nil
}

func toFloat64(v any) float64 {
	if x, ok := v.(int64); ok {
		return float64(x)
	}
	return v.(float64)
}

func refSum(col string) func([]map[string]any) (any, error) {
	return func(rows []map[string]any) (any, error) {
		var isum int64
		var fsum float64
		seen, isFloat := false, false
		for _, r := range rows {
			switch v := r[col].(type) {
			case int64:
				s, err := arithValues("+", isum, v)
				if err != nil {
					return nil, err
				}
				isum, seen = s.(int64), true
			case float64:
				fsum, seen, isFloat = fsum+v, true, true
			}
		}
		switch {
		case !seen:
			return nil, nil
		case isFloat:
			return fsum, nil
		}
		return isum, nil
	}
}

func refCount(col string) func([]map[string]any) (any, error) {
	return func(rows []map[string]any) (any, error) {
		n := int64(0)
		for _, r := range rows {
			if col == "*" || r[col] != nil {
				n++
			}
		}
		return n, nil
	}
}

func refExtreme(col string, sign int) func([]map[string]any) (any, error) {
	return func(rows []map[string]any) (any, error) {
		var best any
		for _, r := range rows {
			if v := r[col]; v != nil && (best == nil || cmpAny(v, best)*sign > 0) {
				best = v
			}
		}
		return best, nil
	}
}

func refAvg(col string) func([]map[string]any) (any, error) {
	return func(rows []map[string]any) (any, error) {
		s, _ := refSum(col)(rows)
		n, _ := refCount(col)(rows)
		if s == nil {
			return nil, nil
		}
		return toFloat64(s) / float64(n.(int64)), nil
	}
}

// refCond is a HAVING condition, in three-valued logic: known false
// with ok, unknown without.
type refCond struct {
	sql  string
	eval func(g *exprGroup) (value, ok bool, err error)
}

func refCompare(op string, l, r refExpr) refCond {
	return refCond{l.sql + " " + op + " " + r.sql, func(g *exprGroup) (bool, bool, error) {
		a, err := l.eval(g)
		if err != nil {
			return false, false, err
		}
		b, err := r.eval(g)
		if err != nil || a == nil || b == nil {
			return false, false, err
		}
		var c int
		if _, ok := a.(string); ok {
			c = strings.Compare(a.(string), b.(string))
		} else {
			c = cmp.Compare(toFloat64(a), toFloat64(b))
		}
		return map[string]bool{"<": c < 0, ">": c > 0, "=": c == 0, "<>": c != 0, ">=": c >= 0}[op], true, nil
	}}
}

func refIsNull(x refExpr) refCond {
	return refCond{x.sql + " IS NULL", func(g *exprGroup) (bool, bool, error) {
		v, err := x.eval(g)
		return v == nil, true, err
	}}
}

func refJunction(word string, a, b refCond) refCond {
	isAnd := word == "AND"
	return refCond{"(" + a.sql + " " + word + " " + b.sql + ")", func(g *exprGroup) (bool, bool, error) {
		x, xok, err := a.eval(g)
		if err != nil {
			return false, false, err
		}
		y, yok, err := b.eval(g)
		if err != nil {
			return false, false, err
		}
		switch {
		case xok && x != isAnd, yok && y != isAnd:
			return !isAnd, true, nil
		case xok && yok:
			return isAnd, true, nil
		}
		return false, false, nil
	}}
}

func refNot(a refCond) refCond {
	return refCond{"NOT " + a.sql, func(g *exprGroup) (bool, bool, error) {
		x, ok, err := a.eval(g)
		return !x, ok, err
	}}
}

type exprQuery struct {
	where   string
	filter  Expr
	keys    []string // hashed columns
	extra   []refExpr
	ordinal bool // GROUP BY the extra keys by SELECT position
	items   []refExpr
	having  *refCond
	order   []int // 1-based item positions; negative means DESC
	limit   int
}

func (q *exprQuery) sql() string {
	items := make([]string, len(q.items))
	for i, it := range q.items {
		items[i] = it.sql
	}
	var b strings.Builder
	fmt.Fprintf(&b, "SELECT %s FROM t %s", strings.Join(items, ", "), q.where)
	group := slices.Clone(q.keys)
	for _, e := range q.extra {
		if q.ordinal {
			group = append(group, fmt.Sprint(1+slices.IndexFunc(q.items, func(it refExpr) bool { return it.sql == e.sql })))
		} else {
			group = append(group, e.sql)
		}
	}
	if len(group) > 0 {
		b.WriteString(" GROUP BY " + strings.Join(group, ", "))
	}
	if q.having != nil {
		b.WriteString(" HAVING " + q.having.sql)
	}
	if len(q.order) > 0 {
		parts := make([]string, len(q.order))
		for i, o := range q.order {
			parts[i] = fmt.Sprint(max(o, -o))
			if o < 0 {
				parts[i] += " DESC"
			}
		}
		b.WriteString(" ORDER BY " + strings.Join(parts, ", "))
	}
	if q.limit >= 0 {
		fmt.Fprintf(&b, " LIMIT %d", q.limit)
	}
	return b.String()
}

// expect returns the rows the query must give before its LIMIT, in order
// where it orders, or the error it must fail with. Like the engine, it computes a column
// for every group before the next column, the SELECT list after HAVING.
func (q *exprQuery) expect(o *oracle) ([][]any, error) {
	byKey := map[string]*exprGroup{}
	var groups []*exprGroup
	for _, r := range o.filter(q.filter) {
		parts := make([]string, len(q.keys))
		for i, k := range q.keys {
			parts[i] = fmt.Sprint(r[k])
		}
		id := strings.Join(parts, "|")
		g, ok := byKey[id]
		if !ok {
			g = &exprGroup{key: map[string]any{}}
			for _, k := range q.keys {
				g.key[k] = r[k]
			}
			byKey[id] = g
			groups = append(groups, g)
		}
		g.rows = append(g.rows, r)
	}
	if len(q.keys) == 0 && len(q.extra) == 0 && len(groups) == 0 {
		groups = append(groups, &exprGroup{key: map[string]any{}})
	}
	for _, e := range q.extra {
		for _, g := range groups {
			if _, err := e.eval(g); err != nil {
				return nil, err
			}
		}
	}
	if q.having != nil {
		var kept []*exprGroup
		for _, g := range groups {
			v, ok, err := q.having.eval(g)
			if err != nil {
				return nil, err
			}
			if v && ok {
				kept = append(kept, g)
			}
		}
		groups = kept
	}
	rows := make([][]any, len(groups))
	for i := range rows {
		rows[i] = make([]any, len(q.items))
	}
	for c, it := range q.items {
		for i, g := range groups {
			var err error
			if rows[i][c], err = it.eval(g); err != nil {
				return nil, err
			}
		}
	}
	slices.SortStableFunc(rows, q.compareRows)
	return rows, nil
}

func (q *exprQuery) compareRows(a, b []any) int {
	for _, o := range q.order {
		i := max(o, -o) - 1
		c := compareNullsFirst(a[i], b[i])
		if o < 0 {
			c = -c
		}
		if c != 0 {
			return c
		}
	}
	return 0
}

func compareNullsFirst(a, b any) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return -1
	case b == nil:
		return 1
	}
	if x, ok := a.(float64); ok && math.IsNaN(x) {
		if y, ok := b.(float64); ok && math.IsNaN(y) {
			return 0
		}
		return -1
	}
	if y, ok := b.(float64); ok && math.IsNaN(y) {
		return 1
	}
	return cmpAny(a, b)
}

func sameValue(a, b any) bool {
	x, xf := a.(float64)
	y, yf := b.(float64)
	if xf && yf {
		if math.IsNaN(x) || math.IsNaN(y) || math.IsInf(x, 0) || math.IsInf(y, 0) {
			return math.IsNaN(x) == math.IsNaN(y) && (math.IsNaN(x) || x == y)
		}
		return math.Abs(x-y) <= 1e-9*math.Max(1, math.Abs(y))
	}
	return fmt.Sprint(a) == fmt.Sprint(b)
}

func randomExprQuery(rng *rand.Rand) *exprQuery {
	pick := func(xs ...refExpr) refExpr { return xs[rng.IntN(len(xs))] }
	q := &exprQuery{limit: -1}
	switch rng.IntN(6) {
	case 1, 2:
		q.where, q.filter = "WHERE small > -5", Gt("small", int64(-5))
	case 3:
		q.where, q.filter = "WHERE id < 0", Lt("id", int64(0))
	}
	keySets := [][]string{nil, {"small"}, {"city"}, {"small", "city"}, {"flag", "small"}, {"big"}}
	q.keys = keySets[rng.IntN(len(keySets))]
	aggs := []refExpr{
		refAgg("COUNT(*)", refCount("*")),
		refAgg("SUM(small)", refSum("small")),
		refAgg("SUM(price)", refSum("price")),
		refAgg("AVG(price)", refAvg("price")),
		refAgg("MIN(small)", refExtreme("small", -1)),
		refAgg("MAX(price)", refExtreme("price", 1)),
		refAgg("COUNT(price)", refCount("price")),
		refAgg("MAX(big)", refExtreme("big", 1)),
	}
	agg := func() refExpr { return aggs[rng.IntN(len(aggs))] }
	op := func(ops ...string) string { return ops[rng.IntN(len(ops))] }
	intAgg := func() refExpr { return pick(aggs[0], aggs[1], aggs[4], aggs[6], aggs[7]) }
	consts := []refExpr{refConst(int64(1)), refConst(int64(7)), refConst(int64(-3)), refConst(2.5), refConst(int64(0))}
	var values []refExpr
	for _, k := range q.keys {
		values = append(values, refKey(k))
	}
	var computed []refExpr
	if slices.Contains(q.keys, "small") {
		s := refKey("small")
		computed = append(computed, refArith("-", s, refConst(int64(1))), refArith("*", s, refConst(int64(3))), refNeg(s), refArith("%", s, refConst(int64(7))), refArith("/", s, refConst(int64(4))), refArith("+", s, refConst(0.5)))
	}
	if slices.Contains(q.keys, "big") {
		computed = append(computed, refArith("*", refKey("big"), refConst(int64(2))), refArith("-", refKey("big"), refConst(int64(1))))
	}
	if len(computed) > 0 && rng.IntN(2) == 0 {
		q.extra = append(q.extra, computed[rng.IntN(len(computed))])
	}
	if rng.IntN(4) == 0 {
		q.extra = append(q.extra, refConst(int64(1)))
	}
	q.ordinal = rng.IntN(2) == 0
	q.items = append(q.items, q.extra...)
	values = append(values, computed...)
	for range 1 + rng.IntN(4) {
		var it refExpr
		switch rng.IntN(6) {
		case 0:
			if len(values) > 0 {
				it = pick(values...)
			} else {
				it = agg()
			}
		case 1:
			it = agg()
		case 2:
			if o := op("+", "-", "*", "/", "%"); o != "%" {
				it = refArith(o, agg(), pick(append([]refExpr{agg()}, consts...)...))
			} else {
				// Float % magnifies rounding: only integers here.
				it = refArith(o, intAgg(), pick(intAgg(), consts[0], consts[1], consts[2], consts[4]))
			}
		case 3:
			l := agg()
			if numeric := slices.DeleteFunc(slices.Clone(values), func(e refExpr) bool { return e.sql == "city" || e.sql == "flag" }); len(numeric) > 0 {
				l = pick(numeric...)
			}
			it = refArith(op("+", "-", "*", "/"), l, agg())
		case 4:
			it = refArith("/", agg(), refArith("-", refAgg("MIN(small)", refExtreme("small", -1)), refAgg("MIN(small)", refExtreme("small", -1))))
		default:
			it = pick(consts...)
		}
		q.items = append(q.items, it)
	}
	if len(q.keys) == 0 && len(q.extra) == 0 {
		q.items = append(q.items, agg())
	}
	if rng.IntN(2) == 0 {
		c := refCompare(op("<", ">", "=", "<>", ">="), agg(), pick(consts...))
		switch rng.IntN(4) {
		case 0:
			c = refJunction(op("AND", "OR"), c, refCompare(">", refAgg("COUNT(*)", refCount("*")), refConst(int64(rng.IntN(40)))))
		case 1:
			c = refNot(c)
		case 2:
			c = refJunction("OR", refIsNull(agg()), c)
		}
		q.having = &c
	}
	if rng.IntN(3) != 0 {
		for range 1 + rng.IntN(2) {
			o := 1 + rng.IntN(len(q.items))
			if rng.IntN(2) == 0 {
				o = -o
			}
			q.order = append(q.order, o)
		}
		if rng.IntN(2) == 0 {
			q.limit = rng.IntN(8)
		}
	}
	return q
}

func TestOracle_SQLExpressions(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(21, 12))
	db, o := loadOracleDB(t, rng, 2500)
	ctx := context.Background()
	outcomes := map[string]int{}
	for i := 0; i < 700; i++ {
		q := randomExprQuery(rng)
		text := q.sql()
		want, wantErr := q.expect(o)
		res, err := db.SQL(ctx, text)
		if wantErr != nil {
			if err == nil || !strings.Contains(err.Error(), wantErr.Error()) {
				t.Fatalf("%s:\nerr = %v, want %v", text, err, wantErr)
			}
			outcomes[wantErr.Error()]++
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		got := resultRows(res)
		n := len(want)
		if q.limit >= 0 {
			n = min(n, q.limit)
		}
		if len(got) != n {
			t.Fatalf("%s:\n%d rows, want %d\n got %v\nwant %v", text, len(got), n, got, want)
		}
		if len(q.order) > 0 {
			// Ties may come in any order, and float near-ties too: the
			// result must be sorted, agree with the oracle on the first
			// sort column, and hold rows the oracle gives.
			first := max(q.order[0], -q.order[0]) - 1
			for r := range got {
				if r > 0 && q.compareRows(got[r-1], got[r]) > 0 {
					t.Fatalf("%s: rows %d and %d out of order: %v, %v", text, r-1, r, got[r-1], got[r])
				}
				if !sameValue(got[r][first], want[r][first]) {
					t.Fatalf("%s: row %d is %v, want %v first", text, r, got[r], want[r])
				}
			}
		}
		if row, ok := matchRows(got, want); !ok {
			t.Fatalf("%s: row %v is not one the oracle gives", text, row)
		}
		switch {
		case q.limit >= 0 && len(q.order) > 0:
			outcomes["limited"]++
		default:
			outcomes[fmt.Sprintf("rows>0=%v", len(got) > 0)]++
		}
	}
	t.Logf("outcomes: %v", outcomes)
	for _, k := range []string{"overflows int64", "division by zero", "rows>0=true", "rows>0=false"} {
		if outcomes[k] == 0 {
			t.Errorf("no query ended in %q: the generator misses a case", k)
		}
	}
}

// matchRows pairs every row of got with its own row of want, floats
// within rounding, and returns a row that has none.
func matchRows(got, want [][]any) ([]any, bool) {
	exact := func(row []any) string {
		parts := make([]string, len(row))
		for i, v := range row {
			if _, ok := v.(float64); !ok {
				parts[i] = fmt.Sprint(v)
			}
		}
		return strings.Join(parts, "|")
	}
	byExact := map[string][][]any{}
	for _, w := range want {
		byExact[exact(w)] = append(byExact[exact(w)], w)
	}
	for _, g := range got {
		k := exact(g)
		i := slices.IndexFunc(byExact[k], func(w []any) bool {
			for c := range g {
				if !sameValue(g[c], w[c]) {
					return false
				}
			}
			return true
		})
		if i < 0 {
			return g, false
		}
		byExact[k] = slices.Delete(byExact[k], i, i+1)
	}
	return nil, true
}

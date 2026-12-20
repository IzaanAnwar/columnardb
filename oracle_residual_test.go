package columnardb

import (
	"context"
	"fmt"
	"math/rand/v2"
	"regexp"
	"strings"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// Conditions the scan cannot run as a column compared with constants,
// checked against the oracle: comparisons of two columns, of substrings,
// and LIKE patterns, which the oracle matches with a regular expression
// rather than the engine's matcher.

// residualColumns are the oracle's columns by the values they compare with.
var residualColumns = [][]string{{"id", "small", "big", "price"}, {"city", "uid"}, {"ts"}, {"flag"}}

func randomResidualLeaf(rng *rand.Rand) Expr {
	switch rng.IntN(4) {
	case 0:
		return randomLikeLeaf(rng)
	case 1:
		sub := plan.Call{Fn: "substring", Args: []plan.Scalar{plan.ColRef{Name: "city"}, plan.Const{Value: rng.Int64N(5) - 2}, plan.Const{Value: rng.Int64N(6) - 1}}}
		other := plan.Scalar(plan.Const{Value: cities[rng.IntN(len(cities))][:2]})
		if rng.IntN(2) == 0 {
			other = plan.ColRef{Name: "uid"}
		}
		return plan.CompareScalar{Op: randomComparison(rng), Args: []plan.Scalar{sub, other}}
	}
	group := residualColumns[rng.IntN(len(residualColumns))]
	x, y := plan.ColRef{Name: group[rng.IntN(len(group))]}, plan.ColRef{Name: group[rng.IntN(len(group))]}
	switch rng.IntN(4) {
	case 0:
		return plan.CompareScalar{Op: plan.OpBetween, Args: []plan.Scalar{x, y, plan.ColRef{Name: group[rng.IntN(len(group))]}}}
	case 1:
		return plan.CompareScalar{Op: plan.OpIn, Args: []plan.Scalar{x, y, plan.ColRef{Name: group[rng.IntN(len(group))]}}}
	}
	return plan.CompareScalar{Op: randomComparison(rng), Args: []plan.Scalar{x, y}}
}

func randomComparison(rng *rand.Rand) plan.Op {
	return []plan.Op{plan.OpEq, plan.OpNe, plan.OpLt, plan.OpLe, plan.OpGt, plan.OpGe}[rng.IntN(6)]
}

// randomLikeLeaf matches city or uid with a pattern made from a value:
// some characters become _, and % wildcards go in between.
func randomLikeLeaf(rng *rand.Rand) Expr {
	col, value := "city", cities[rng.IntN(len(cities))]
	if rng.IntN(2) == 0 {
		col, value = "uid", fmt.Sprintf("u-%08x", rng.Uint32())
	}
	var b strings.Builder
	for _, c := range value {
		switch rng.IntN(8) {
		case 0:
			b.WriteByte('_')
		case 1:
			b.WriteByte('%')
		case 2:
			b.WriteString("%" + string(c))
		case 3:
		default:
			b.WriteRune(c)
		}
	}
	return plan.CompareExpr{Column: col, Op: plan.OpLike, Values: []any{b.String()}}
}

// likeRegexp translates a LIKE pattern without an escape.
func likeRegexp(pattern string) *regexp.Regexp {
	var b strings.Builder
	b.WriteString(`(?s)^`)
	for _, c := range pattern {
		switch c {
		case '%':
			b.WriteString(".*")
		case '_':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	return regexp.MustCompile(b.String() + "$")
}

// matchesScalar evaluates a residual comparison over row, with known
// false where an operand is null.
func matchesScalar(x plan.CompareScalar, row map[string]any) (bool, bool) {
	vals := make([]any, len(x.Args))
	for i, a := range x.Args {
		vals[i] = scalarOracle(a, row)
	}
	switch x.Op {
	case plan.OpBetween:
		lo, loKnown := compareKnown(plan.OpGe, vals[0], vals[1])
		hi, hiKnown := compareKnown(plan.OpLe, vals[0], vals[2])
		switch {
		case loKnown && !lo, hiKnown && !hi:
			return false, true
		}
		return true, loKnown && hiKnown
	case plan.OpIn:
		known := vals[0] != nil
		for _, v := range vals[1:] {
			if v == nil {
				known = false
				continue
			}
			if vals[0] != nil && cmpAny(vals[0], v) == 0 {
				return true, true
			}
		}
		return false, known
	}
	return compareKnown(x.Op, vals[0], vals[1])
}

// compareKnown compares two values, unknown when either is null.
func compareKnown(op plan.Op, a, b any) (bool, bool) {
	if a == nil || b == nil {
		return false, false
	}
	return compareOracle(a, plan.CompareExpr{Op: op, Values: []any{b}}), true
}

func scalarOracle(s plan.Scalar, row map[string]any) any {
	switch x := s.(type) {
	case plan.ColRef:
		return row[x.Name]
	case plan.Const:
		return x.Value
	case plan.Call:
		v, ok := row[x.Args[0].(plan.ColRef).Name].(string)
		if !ok {
			return nil
		}
		return substringOracle(v, x.Args[1].(plan.Const).Value.(int64), x.Args[2].(plan.Const).Value.(int64))
	}
	panic(fmt.Sprintf("unknown scalar %T", s))
}

// substringOracle follows DuckDB's definition over ASCII strings.
func substringOracle(s string, start, length int64) string {
	from := start - 1
	if start < 0 {
		from = int64(len(s)) + start
	}
	to := from + length
	if length < 0 {
		from, to = from+length, from
	}
	from, to = max(from, 0), min(to, int64(len(s)))
	if from >= to {
		return ""
	}
	return s[from:to]
}

func randomResidualExpr(rng *rand.Rand, depth int) Expr {
	if depth == 0 || rng.IntN(3) == 0 {
		if rng.IntN(2) == 0 {
			return randomLeaf(rng)
		}
		return randomResidualLeaf(rng)
	}
	switch rng.IntN(3) {
	case 0:
		return And(randomResidualExpr(rng, depth-1), randomResidualExpr(rng, depth-1))
	case 1:
		return Or(randomResidualExpr(rng, depth-1), randomResidualExpr(rng, depth-1))
	}
	return Not(randomResidualExpr(rng, depth-1))
}

func TestOracle_ResidualConditions(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(29, 6))
	db, o := loadOracleDB(t, rng, 3500)
	ctx := context.Background()
	for i := range 600 {
		e := randomResidualExpr(rng, 3)
		want := len(o.filter(e))
		got, err := db.Query().Where(e).Count(ctx)
		if err != nil {
			t.Fatalf("query %d %#v: %v", i, e, err)
		}
		if int(got) != want {
			t.Fatalf("query %d %#v: count %d, want %d", i, e, got, want)
		}
	}
}

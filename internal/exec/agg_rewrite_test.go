package exec

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// rewriteSource holds one segment per entry of parts, each with an int
// column x and a float column f.
func rewriteSource(t *testing.T, parts ...[]any) Source {
	t.Helper()
	s := &schema.Schema{Version: 1, Columns: []schema.Column{
		{Name: "x", Type: schema.TypeInt64, Nullable: true},
		{Name: "f", Type: schema.TypeFloat64, Nullable: true},
	}}
	src := Source{Schema: s}
	for _, vals := range parts {
		xs, fs := vector.New(schema.TypeInt64, len(vals)), vector.New(schema.TypeFloat64, len(vals))
		for _, v := range vals {
			switch x := v.(type) {
			case int64:
				xs.AppendInt(x)
				fs.AppendNull()
			case float64:
				xs.AppendNull()
				fs.AppendFloat(x)
			default:
				xs.AppendNull()
				fs.AppendNull()
			}
		}
		seg, err := format.InMemory([]format.ColumnSpec{{Name: "x", Type: schema.TypeInt64}, {Name: "f", Type: schema.TypeFloat64}}, []*vector.Vector{xs, fs}, 64)
		if err != nil {
			t.Fatal(err)
		}
		src.Parts = append(src.Parts, format.Part{Seg: seg})
	}
	return src
}

func planFor(t *testing.T, src Source, aggs []plan.Agg) aggPlan {
	t.Helper()
	sc, err := newScan(src, trueNode, 2)
	if err != nil {
		t.Fatal(err)
	}
	p, err := planAggs(sc, aggs)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func plus(col string, c any) plan.Scalar {
	return plan.Arith{Op: plan.ArithAdd, L: plan.ColRef{Name: col}, R: plan.Const{Value: c}}
}

// ClickBench Q30 sums ResolutionWidth + k for k up to 89: one sum and one
// count of the column serve all ninety.
func TestPlanAggs_Q30ScansOneSumAndOneCount(t *testing.T) {
	t.Parallel()
	vals := make([]any, 1000)
	for i := range vals {
		vals[i] = int64(i % 1920)
	}
	vals[7] = nil
	src := rewriteSource(t, vals)
	aggs := []plan.Agg{{Fn: plan.AggSum, Column: "x"}}
	for k := 1; k < 90; k++ {
		aggs = append(aggs, plan.Agg{Fn: plan.AggSum, Arg: plus("x", int64(k))})
	}
	p := planFor(t, src, aggs)
	if len(p.run) != 2 {
		names := make([]string, len(p.run))
		for i, a := range p.run {
			names[i] = a.Name()
		}
		t.Fatalf("scan runs %v, want sum(x) and count(x)", names)
	}
	res, err := Run(context.Background(), src, &plan.Query{Aggs: aggs, Limit: -1}, 2)
	if err != nil {
		t.Fatal(err)
	}
	var sum int64
	for _, v := range vals {
		if v != nil {
			sum += v.(int64)
		}
	}
	for k := range aggs {
		if got, want := res.Vecs[k].Ints[0], sum+int64(k)*999; got != want {
			t.Fatalf("%s = %d, want %d", res.Columns[k].Name, got, want)
		}
	}
}

func TestPlanAggs_RewritesOnlyWhatStatisticsProveExact(t *testing.T) {
	t.Parallel()
	small := []any{int64(-5), int64(3), nil, int64(9)}
	nearMax := []any{int64(1), int64(math.MaxInt64 - 3)}
	integral := []any{2.0, -7.0, nil, 1e6}
	fractions := []any{2.0, 0.5}
	minus := func(c any, col string) plan.Scalar {
		return plan.Arith{Op: plan.ArithSub, L: plan.Const{Value: c}, R: plan.ColRef{Name: col}}
	}
	tests := []struct {
		parts   [][]any
		fn      plan.AggFunc
		arg     plan.Scalar
		rewrite bool
	}{
		{[][]any{small}, plan.AggSum, plus("x", int64(1)), true},
		{[][]any{small}, plan.AggAvg, minus(int64(1), "x"), true},
		{[][]any{small}, plan.AggMin, plus("x", int64(math.MaxInt64-9)), true},
		{[][]any{small}, plan.AggMin, plus("x", int64(math.MaxInt64-8)), false},
		{[][]any{small}, plan.AggMax, minus(int64(math.MinInt64), "x"), false},
		{[][]any{small}, plan.AggCount, minus(int64(math.MinInt64+10), "x"), true},
		{[][]any{small, nearMax}, plan.AggCount, plus("x", int64(1)), true},
		{[][]any{small, nearMax}, plan.AggCount, plus("x", int64(4)), false},
		// Every value fits, but their sum may not.
		{[][]any{small, nearMax}, plan.AggSum, plus("x", int64(-1)), false},
		{[][]any{small}, plan.AggSum, plus("x", 0.5), false},
		{[][]any{small}, plan.AggSum, plus("x", 2.0), true},
		{[][]any{small}, plan.AggMax, plus("x", 0.5), true},
		{[][]any{integral}, plan.AggSum, plus("f", int64(3)), true},
		{[][]any{integral}, plan.AggAvg, minus(4.0, "f"), true},
		{[][]any{integral}, plan.AggSum, plus("f", 0.25), false},
		{[][]any{integral}, plan.AggSum, plus("f", float64(1<<53)), false},
		{[][]any{integral, fractions}, plan.AggSum, plus("f", int64(1)), false},
		{[][]any{integral, fractions}, plan.AggMin, plus("f", 0.1), true},
		{[][]any{integral, fractions}, plan.AggCount, minus(0.1, "f"), true},
		{[][]any{{nil, nil}}, plan.AggSum, plus("x", int64(math.MaxInt64)), true},
		{[][]any{small}, plan.AggSum, plan.Arith{Op: plan.ArithMul, L: plan.ColRef{Name: "x"}, R: plan.Const{Value: int64(2)}}, false},
	}
	for _, tt := range tests {
		a := plan.Agg{Fn: tt.fn, Arg: tt.arg}
		t.Run(fmt.Sprintf("%s over %v", a.Name(), tt.parts), func(t *testing.T) {
			t.Parallel()
			p := planFor(t, rewriteSource(t, tt.parts...), []plan.Agg{a})
			if got := !p.derive[0].direct; got != tt.rewrite {
				t.Errorf("rewritten = %v, want %v", got, tt.rewrite)
			}
		})
	}
}

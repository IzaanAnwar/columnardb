package exec

import (
	"math"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

var groupTestSchema = &schema.Schema{Version: 1, Columns: []schema.Column{
	{Name: "id", Type: schema.TypeInt64},
	{Name: "dense", Type: schema.TypeInt64, Nullable: true},
	{Name: "sparse", Type: schema.TypeInt64, Nullable: true},
	{Name: "name", Type: schema.TypeString, Nullable: true},
	{Name: "city", Type: schema.TypeString, Nullable: true},
	{Name: "price", Type: schema.TypeFloat64, Nullable: true},
	{Name: "flag", Type: schema.TypeBool, Nullable: true},
}}

func TestGroupStates_UpdateAndMerge(t *testing.T) {
	t.Parallel()
	ints := []int64{math.MaxInt64, math.MaxInt64, -3}
	floats := []float64{2.5, -1, math.Copysign(0, -1)}
	strs := []string{"pear", "apple", "fig"}
	tests := []struct {
		name string
		agg  plan.Agg
		want accumulator
	}{
		{"count", plan.Agg{Fn: plan.AggCountAll}, accumulator{count: 3}},
		{"int sum past int64", plan.Agg{Fn: plan.AggSum, Column: "sparse"}, accumulator{count: 3, isum: int128Of(ints...)}},
		{"int min", plan.Agg{Fn: plan.AggMin, Column: "sparse"}, accumulator{count: 3, imin: -3, imax: -3}},
		{"int max", plan.Agg{Fn: plan.AggMax, Column: "sparse"}, accumulator{count: 3, imin: math.MaxInt64, imax: math.MaxInt64}},
		{"float sum", plan.Agg{Fn: plan.AggSum, Column: "price"}, accumulator{count: 3, fsum: float2Of(floats...)}},
		{"float min", plan.Agg{Fn: plan.AggMin, Column: "price"}, accumulator{count: 3, fmin: -1, fmax: -1}},
		{"float max", plan.Agg{Fn: plan.AggMax, Column: "price"}, accumulator{count: 3, fmin: 2.5, fmax: 2.5}},
		{"string min", plan.Agg{Fn: plan.AggMin, Column: "name"}, accumulator{count: 3, smin: "apple", smax: "apple"}},
		{"string max", plan.Agg{Fn: plan.AggMax, Column: "name"}, accumulator{count: 3, smin: "pear", smax: "pear"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			aggs, err := bindAggs(groupTestSchema, []plan.Agg{tt.agg})
			if err != nil {
				t.Fatal(err)
			}
			// Group 1 of a gets the first value, group 0 of b the other
			// two and group 1 of b none; merged, they make one group.
			a, b := newGroupStates(aggs), newGroupStates(aggs)
			a.grow(2)
			b.grow(2)
			add := func(s *groupStates, g uint32, i int) {
				sl := &s.slots[0]
				switch tt.agg.Column {
				case "":
					s.addCounts(sl, []uint32{g})
				case "sparse":
					s.addInts(sl, []uint32{g}, ints[i:i+1])
				case "price":
					s.addFloats(sl, []uint32{g}, floats[i:i+1])
				default:
					s.addString(sl, g, []byte(strs[i]))
				}
			}
			add(a, 1, 0)
			add(b, 0, 1)
			add(b, 0, 2)
			m := a.emptyLike()
			m.grow(1)
			m.merge(0, b, 1)
			m.merge(0, b, 0)
			m.merge(0, a, 0)
			m.merge(0, a, 1)
			got := m.accumulator(0, 0)
			tt.want.hasMinMax = true
			if got != tt.want {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

func int128Of(xs ...int64) (s kernel.Int128) {
	for _, x := range xs {
		s.Add(x)
	}
	return s
}

func float2Of(xs ...float64) (s kernel.Float2) {
	for _, x := range xs {
		s.Add(x)
	}
	return s
}

package exec

import (
	"math"
	"math/rand/v2"
	"testing"
)

// Summing each group's values as a run gives every group the count and
// the sum that adding row by row does, for decimals, values whose sum
// overflows, infinities and NaN, with every group present or few.
func TestGroupOrder_FloatSumsMatchRowByRow(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(3, 4))
	special := []float64{math.MaxFloat64, -math.MaxFloat64, math.Inf(1), math.Inf(-1), math.NaN(), math.Copysign(0, -1), 5e-324}
	for _, tc := range []struct {
		name          string
		groups, used  int
		specialChance int
	}{
		{"one group", 1, 1, 0},
		{"four groups", 4, 4, 0},
		{"sparse of 64", smallGroups, 3, 0},
		{"all 64", smallGroups, smallGroups, 0},
		{"special values", 8, 8, 50},
	} {
		for _, n := range []int{1, 3, 4, 7, groupBatchRows} {
			gids := make([]uint32, n)
			vals := make([]float64, n)
			for i := range gids {
				gids[i] = uint32(rng.IntN(tc.used) * (tc.groups / tc.used))
				vals[i] = float64(rng.Int64N(20_000_000)-10_000_000) / 100
				if tc.specialChance > 0 && rng.IntN(tc.specialChance) == 0 {
					vals[i] = special[rng.IntN(len(special))]
				}
			}
			row, run := newFloatSumStates(tc.groups), newFloatSumStates(tc.groups)
			row.addFloats(&row.slots[0], gids, vals)
			var o groupOrder
			o.build(gids, tc.groups)
			run.addFloatSums(&run.slots[0], &o, tc.groups, vals)
			for g := range tc.groups {
				w, r := row.slab[g*row.stride:][:4], run.slab[g*run.stride:][:4]
				want, got := loadFloat2(w[1:]).Value(), loadFloat2(r[1:]).Value()
				if w[0] != r[0] || math.Float64bits(want) != math.Float64bits(got) && !(math.IsNaN(want) && math.IsNaN(got)) {
					t.Fatalf("%s, %d rows, group %d: count %d sum %v, want count %d sum %v", tc.name, n, g, r[0], got, w[0], want)
				}
			}
		}
	}
}

func newFloatSumStates(groups int) *groupStates {
	s := &groupStates{slots: []stateSlot{{kind: stateFloatSum}}, stride: 1 + stateFloatSum.valueWords()}
	s.grow(groups)
	return s
}

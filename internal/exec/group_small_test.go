package exec

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

func TestSmallTables_FoldMatchesRowByRow(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		groups int
		rows   int
		base   int64
		maxOff uint64
	}{
		{"one group", 1, groupBatchRows, 5, 1000},
		{"few groups, odd rows", 6, 1001, -300, math.MaxUint16},
		{"all groups, wide offsets", smallGroups, groupBatchRows, -1 << 40, math.MaxUint32},
		{"near the top of int64", 3, groupBatchRows, math.MaxInt64 - math.MaxUint32, math.MaxUint32},
		{"near the bottom of int64", 3, groupBatchRows, math.MinInt64, math.MaxUint32},
		{"empty batch", 4, 0, 9, 10},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(uint64(tt.groups), uint64(tt.rows)))
			gids := make([]uint32, tt.rows)
			offs := make([]uint64, tt.rows)
			want := make([]kernel.Int128, tt.groups)
			wantN := make([]uint64, tt.groups)
			for i := range gids {
				gids[i] = uint32(rng.IntN(tt.groups))
				offs[i] = rng.Uint64N(tt.maxOff + 1)
				want[gids[i]].Add(int64(uint64(tt.base) + offs[i]))
				wantN[gids[i]]++
			}
			states := newGroupStates([]boundAgg{{Agg: plan.Agg{Fn: plan.AggSum, Column: "x"}, col: schema.Column{Type: schema.TypeInt64}}, {Agg: plan.Agg{Fn: plan.AggCountAll}}})
			states.grow(tt.groups)
			var tables smallTables
			for range 2 {
				tables.add(gids, offs)
				states.foldIntSums(&states.slots[0], &tables, tt.groups, tt.base)
				tables.count(gids)
				states.foldCounts(&states.slots[1], &tables, tt.groups)
			}
			if tables != (smallTables{}) {
				t.Fatal("tables not cleared after folding")
			}
			for g := range tt.groups {
				w := want[g]
				w.Merge(want[g])
				st := states.slab[g*states.stride:][:states.stride]
				got := kernel.Int128{Lo: st[1], Hi: int64(st[2])}
				if got != w || st[0] != 2*wantN[g] || st[3] != 2*wantN[g] {
					t.Fatalf("group %d: sum %+v n %d count %d, want %+v n %d", g, got, st[0], st[3], w, 2*wantN[g])
				}
			}
		})
	}
}

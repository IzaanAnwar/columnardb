package exec

import (
	"cmp"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestFirstRows_MatchesSort(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		n, k int
	}{
		{"none", 100, 0},
		{"one", 100, 1},
		{"heap", 1000, 7},
		{"sort", 100, 60},
		{"all", 50, 50},
		{"parallel sort", 5 * minSortPart, 4 * minSortPart},
		{"parallel sort of all", 5 * minSortPart, 5 * minSortPart},
		{"empty", 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(uint64(tt.n), uint64(tt.k)))
			vals := sequence(tt.n, func(int) int { return rng.IntN(20) })
			compare := func(a, b int) int {
				if c := cmp.Compare(vals[b], vals[a]); c != 0 {
					return c
				}
				return cmp.Compare(a, b)
			}
			want := sequence(tt.n, func(i int) int { return i })
			slices.SortStableFunc(want, compare)
			for _, par := range []int{1, 3, 8} {
				if got := firstRows(tt.n, tt.k, compare, par); !slices.Equal(got, want[:tt.k]) {
					t.Fatalf("parallelism %d: got %v, want %v", par, got, want[:tt.k])
				}
			}
		})
	}
}

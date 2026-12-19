package columnardb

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
			if got := firstRows(tt.n, tt.k, compare); !slices.Equal(got, want[:tt.k]) {
				t.Fatalf("got %v, want %v", got, want[:tt.k])
			}
		})
	}
}

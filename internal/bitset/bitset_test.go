package bitset

import (
	"math"
	"testing"
)

func TestWords_DoesNotOverflow(t *testing.T) {
	t.Parallel()
	tests := []struct{ n, want int }{
		{0, 0},
		{1, 1},
		{64, 1},
		{65, 2},
		{math.MaxInt, math.MaxInt/64 + 1},
	}
	for _, tt := range tests {
		if got := Words(tt.n); got != tt.want {
			t.Errorf("Words(%d) = %d, want %d", tt.n, got, tt.want)
		}
	}
}

func TestKeepRange(t *testing.T) {
	const n = 200
	for _, r := range [][2]int{{0, n}, {0, 0}, {3, 7}, {0, 64}, {64, 128}, {63, 129}, {70, 200}, {130, 131}, {199, 200}} {
		b := Ones(n)
		b.KeepRange(r[0], r[1])
		for i := range n {
			if want := i >= r[0] && i < r[1]; b.Get(i) != want {
				t.Fatalf("KeepRange(%d, %d): bit %d = %v", r[0], r[1], i, !want)
			}
		}
	}
}

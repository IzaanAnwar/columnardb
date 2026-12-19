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

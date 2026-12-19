package exec

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

func TestStep_DividesExactMultiples(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	for _, n := range []uint64{1, 2, 3, 1000, 60_000, 3_600_000, 86_400_000, 1 << 40, 999_999_937} {
		s := newStep(n)
		for range 1000 {
			q := rng.Uint64N(^uint64(0) / n)
			if got := s.div(q * n); got != q {
				t.Fatalf("%d / %d = %d, want %d", q*n, n, got, q)
			}
		}
	}
}

func TestArithSpan(t *testing.T) {
	t.Parallel()
	tests := []struct {
		op   string
		a, b span
		want span
		ok   bool
	}{
		{"+", span{-3, 5}, span{10, 20}, span{7, 25}, true},
		{"-", span{-3, 5}, span{10, 20}, span{-23, -5}, true},
		{"*", span{-3, 5}, span{-2, 4}, span{-12, 20}, true},
		{"%", span{-30, 50}, span{7, 7}, span{-6, 6}, true},
		{"%", span{0, 3}, span{-7, 7}, span{0, 3}, true},
		{"%", span{-2, 0}, span{100, 200}, span{-2, 0}, true},
		{"%", span{math.MaxInt64, math.MaxInt64}, span{math.MinInt64, math.MinInt64}, span{0, math.MaxInt64}, true},
		{"%", span{math.MinInt64, 0}, span{math.MinInt64, -1}, span{-math.MaxInt64, 0}, true},
		{"+", span{0, 1 << 62}, span{0, 1 << 62}, span{}, false},
		{"*", span{-1 << 62, 1}, span{-4, 1}, span{}, false},
		{"/", span{1, 2}, span{1, 2}, span{}, false},
	}
	ops := map[string]plan.ArithOp{"+": plan.ArithAdd, "-": plan.ArithSub, "*": plan.ArithMul, "%": plan.ArithMod, "/": plan.ArithDiv}
	for _, tt := range tests {
		got, ok := arithSpan(ops[tt.op], tt.a, tt.b)
		if ok != tt.ok || ok && got != tt.want {
			t.Errorf("%v %s %v = %v, %v; want %v, %v", tt.a, tt.op, tt.b, got, ok, tt.want, tt.ok)
		}
	}
}

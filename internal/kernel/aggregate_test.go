package kernel

import (
	"math"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
)

func TestInt128(t *testing.T) {
	t.Parallel()
	var s Int128
	s.Add(math.MaxInt64)
	s.Add(math.MaxInt64)
	if _, ok := s.Int64(); ok {
		t.Fatal("overflowed sum reported as fitting int64")
	}
	s.Add(math.MinInt64)
	s.Add(math.MinInt64)
	s.Add(5)
	if v, ok := s.Int64(); !ok || v != 3 {
		t.Fatalf("sum = %d (fits %v), want 3", v, ok)
	}
	var m Int128
	m.AddMul(-7, 3)
	m.AddMul(10, 2)
	if v, ok := m.Int64(); !ok || v != -1 {
		t.Fatalf("AddMul sum = %d, want -1", v)
	}
}

func TestSumSelected(t *testing.T) {
	t.Parallel()
	d := []uint64{math.MaxUint64, math.MaxUint64, 4}
	sum, n := SumSelected(d, nil)
	if n != 3 || sum.Float64() != 2*float64(math.MaxUint64)+4 {
		t.Fatalf("sum %v count %d", sum.Float64(), n)
	}
	sel := bitset.New(3)
	sel.Set(2)
	sum, n = SumSelected(d, sel)
	if v, _ := sum.Int64(); n != 1 || v != 4 {
		t.Fatalf("selected sum %d count %d", v, n)
	}
}

func TestInt128_Float64(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		adds []int64
		want float64
	}{
		{name: "minus one", adds: []int64{-1}, want: -1},
		{name: "small negative", adds: []int64{5, -12}, want: -7},
		{name: "min int64", adds: []int64{math.MinInt64}, want: math.MinInt64},
		{name: "below min int64", adds: []int64{math.MinInt64, math.MinInt64}, want: 2 * math.MinInt64},
		{name: "above max int64", adds: []int64{math.MaxInt64, math.MaxInt64}, want: 2 * math.MaxInt64},
		{name: "zero", adds: []int64{3, -3}, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var s Int128
			for _, x := range tt.adds {
				s.Add(x)
			}
			if got := s.Float64(); got != tt.want {
				t.Fatalf("Float64() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFloat2_Overflow(t *testing.T) {
	t.Parallel()
	big := math.MaxFloat64
	tests := []struct {
		name     string
		adds     []float64
		wantSum  float64
		wantMean float64
	}{
		{name: "two max", adds: []float64{big, big}, wantSum: math.Inf(1), wantMean: big},
		{name: "two -max", adds: []float64{-big, -big}, wantSum: math.Inf(-1), wantMean: -big},
		{name: "overflow then back", adds: []float64{big, big, -big}, wantSum: big, wantMean: big / 3},
		{name: "huge plus small", adds: []float64{big, big, 1, 2}, wantSum: math.Inf(1), wantMean: big / 2},
		{name: "ordinary", adds: []float64{0.1, 0.2, 0.3}, wantSum: 0.6, wantMean: 0.2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var f Float2
			for _, x := range tt.adds {
				f.Add(x)
			}
			if got := f.Value(); got != tt.wantSum {
				t.Errorf("Value() = %v, want %v", got, tt.wantSum)
			}
			if got := f.Mean(int64(len(tt.adds))); math.Abs(got-tt.wantMean) > math.Abs(tt.wantMean)*1e-15 || math.IsNaN(got) {
				t.Errorf("Mean() = %v, want %v", got, tt.wantMean)
			}
			var halves Float2
			for i, x := range tt.adds {
				var one Float2
				one.Add(x)
				if i == 0 {
					halves = one
					continue
				}
				halves.Merge(one)
			}
			if got := halves.Mean(int64(len(tt.adds))); math.Abs(got-tt.wantMean) > math.Abs(tt.wantMean)*1e-15 || math.IsNaN(got) {
				t.Errorf("merged Mean() = %v, want %v", got, tt.wantMean)
			}
		})
	}
}

func TestFloat2_MergeInfinite(t *testing.T) {
	t.Parallel()
	inf := math.Inf(1)
	tests := []struct {
		name     string
		partials []float64
		want     float64
	}{
		{name: "into zero", partials: []float64{inf}, want: inf},
		{name: "then finite", partials: []float64{inf, 1}, want: inf},
		{name: "after rescaled", partials: []float64{math.MaxFloat64, math.MaxFloat64, -inf}, want: -inf},
		{name: "opposite infinities", partials: []float64{inf, -inf}, want: math.NaN()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var sum Float2
			for _, x := range tt.partials {
				var one Float2
				one.Add(x)
				sum.Merge(one)
			}
			if got := sum.Value(); got != tt.want && !(math.IsNaN(got) && math.IsNaN(tt.want)) {
				t.Fatalf("Value() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFloat2_AddMulInfinite(t *testing.T) {
	t.Parallel()
	inf := math.Inf(1)
	tests := []struct {
		name string
		x    float64
		n    int64
		want float64
	}{
		{name: "positive", x: inf, n: 3, want: inf},
		{name: "negative", x: -inf, n: 1, want: -inf},
		{name: "finite overflow", x: math.MaxFloat64, n: 2, want: inf},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var f Float2
			f.AddMul(tt.x, tt.n)
			if got := f.Value(); got != tt.want {
				t.Fatalf("Value() = %v, want %v", got, tt.want)
			}
		})
	}
}

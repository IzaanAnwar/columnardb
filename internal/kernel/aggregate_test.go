package kernel

import (
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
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

// TestTwoSum_ErrorIsExact checks twoSum against an exact sum on pairs near
// the edge of the float range, where s-a can overflow though s does not,
// and among subnormals: s must be a+b rounded and e exactly what rounding
// lost.
func TestTwoSum_ErrorIsExact(t *testing.T) {
	t.Parallel()
	m, u := math.MaxFloat64, math.Ldexp(1, 971)
	rng := rand.New(rand.NewPCG(5, 13))
	pick := func() float64 {
		var x float64
		switch rng.IntN(5) {
		case 0:
			x = m - float64(rng.IntN(8))*u
		case 1:
			x = float64(1+rng.IntN(16)) * u / 2
		case 2:
			x = math.Ldexp(1+rng.Float64(), 960+rng.IntN(64))
		case 3:
			x = math.Ldexp(rng.Float64(), -1074+rng.IntN(60))
		default:
			x = math.Ldexp(1+rng.Float64(), rng.IntN(2100)-1074)
		}
		if rng.IntN(2) == 0 {
			x = -x
		}
		return x
	}
	for range 200_000 {
		a, b := pick(), pick()
		s, e := twoSum(a, b)
		if math.IsInf(s, 0) {
			continue
		}
		exact := new(big.Float).SetPrec(2200).SetFloat64(a)
		exact.Add(exact, new(big.Float).SetFloat64(b))
		want, _ := exact.Float64()
		lost := exact.Sub(exact, new(big.Float).SetFloat64(s))
		if s != want || math.IsNaN(e) || lost.Cmp(new(big.Float).SetFloat64(e)) != 0 {
			t.Fatalf("twoSum(%x, %x) = %x, %x; want %x, %v", a, b, s, e, want, lost)
		}
	}
}

// floatSumPaths sums the values of blocks every way the engine does: the
// four-lane kernel over them all and over a selection, one value at a
// time, merging single-value partial sums, and block by block as a scan
// does, a block of one repeated value through AddMul.
func floatSumPaths(blocks [][]float64) map[string]float64 {
	d := slices.Concat(blocks...)
	whole, _ := SumFloatSelected(d, nil)
	sel := bitset.New(len(d))
	for i := range d {
		sel.Set(i)
	}
	selected, _ := SumFloatSelected(d, sel)
	var seq, merged, scan Float2
	for _, x := range d {
		seq.Add(x)
		var one Float2
		one.Add(x)
		merged.Merge(one)
	}
	for _, b := range blocks {
		if slices.Min(b) == slices.Max(b) {
			scan.AddMul(b[0], int64(len(b)))
			continue
		}
		sum, _ := SumFloatSelected(b, nil)
		scan.Merge(sum)
	}
	return map[string]float64{
		"block":      whole.Value(),
		"selection":  selected.Value(),
		"sequential": seq.Value(),
		"merged":     merged.Value(),
		"scan":       scan.Value(),
	}
}

func TestFloat2_FiniteSumNearOverflowIsNotNaN(t *testing.T) {
	t.Parallel()
	m, u := math.MaxFloat64, math.Ldexp(1, 971)
	d := []float64{-m / 2, m / 2, m, -m / 2, -1.5 * u}
	want := 0x1.ffffffffffffcp+1022
	for path, got := range floatSumPaths([][]float64{d}) {
		if got != want {
			t.Errorf("%s: sum = %x, want %x", path, got, want)
		}
	}
}

func TestFloat2_OverflowingConstantBlockKeepsItsError(t *testing.T) {
	t.Parallel()
	m := math.MaxFloat64
	for path, got := range floatSumPaths([][]float64{{m, m, m}, {-m, -m, -m, 0}}) {
		if got != 0 {
			t.Errorf("%s: sum = %x, want 0", path, got)
		}
	}
}

// TestFloat2_SumsNearOverflowMatchExactSum checks random vectors near the
// edge of the float range, in blocks some of which repeat one value,
// against an exact sum. One within the range must
// come out finite and within the error bound of compensated summation, one
// unit in the last place plus n²u²·Σ|x| (u = 2^-53), which is far inside
// plain summation's n·u·Σ|x|. One that rounds beyond the range must come
// out as an infinity of its sign; one past MaxFloat64 that still rounds to
// it may read as either, since the bound cannot tell them apart.
func TestFloat2_SumsNearOverflowMatchExactSum(t *testing.T) {
	t.Parallel()
	m, u := math.MaxFloat64, math.Ldexp(1, 971)
	rng := rand.New(rand.NewPCG(3, 11))
	pick := func() float64 {
		var x float64
		switch rng.IntN(5) {
		case 0:
			x = m - float64(rng.IntN(4))*u
		case 1:
			x = m / float64(1+rng.IntN(4))
		case 2:
			x = float64(1+rng.IntN(8)) * u / 2
		case 3:
			x = math.Ldexp(rng.Float64(), 960+rng.IntN(64))
		default:
			x = rng.NormFloat64()
		}
		if rng.IntN(2) == 0 {
			x = -x
		}
		return x
	}
	for range 20_000 {
		blocks := make([][]float64, 1+rng.IntN(4))
		for i := range blocks {
			if rng.IntN(2) == 0 {
				x := pick()
				for range 1 + rng.IntN(6) {
					blocks[i] = append(blocks[i], x)
				}
				continue
			}
			for range 1 + rng.IntN(8) {
				blocks[i] = append(blocks[i], pick())
			}
		}
		d := slices.Concat(blocks...)
		exact := new(big.Float).SetPrec(4096)
		abs := new(big.Float).SetPrec(4096)
		for _, x := range d {
			exact.Add(exact, new(big.Float).SetFloat64(x))
			abs.Add(abs, new(big.Float).SetFloat64(math.Abs(x)))
		}
		nu := math.Ldexp(float64(len(d)), -53)
		bound := abs.Mul(abs, new(big.Float).SetFloat64(nu*nu))
		want, _ := exact.Float64()
		edge := new(big.Float).SetFloat64(math.Copysign(m, want))
		pastEdge := new(big.Float).Abs(exact).Cmp(new(big.Float).Abs(edge)) > 0
		for path, got := range floatSumPaths(blocks) {
			if pastEdge && !math.IsInf(want, 0) && (got == want || got == math.Inf(int(math.Copysign(1, want)))) {
				continue
			}
			if math.IsInf(want, 0) {
				if got != want {
					t.Fatalf("%s: sum of %v = %v, want %v", path, blocks, got, want)
				}
				continue
			}
			if math.IsNaN(got) || math.IsInf(got, 0) {
				t.Fatalf("%s: sum of %v = %v, want %v", path, blocks, got, want)
			}
			ulp := new(big.Float).SetFloat64(math.Ldexp(1, max(math.Ilogb(want), -1022)-52))
			if sumError(exact, got).Cmp(ulp.Add(ulp, bound)) > 0 {
				t.Fatalf("%s: sum of %v = %v, want %v within %v", path, blocks, got, want, ulp)
			}
		}
	}
}

func sumError(exact *big.Float, got float64) *big.Float {
	e := new(big.Float).SetPrec(4096).Sub(exact, new(big.Float).SetFloat64(got))
	return e.Abs(e)
}

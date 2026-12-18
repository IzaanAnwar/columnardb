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

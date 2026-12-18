package columnardb

import (
	"math"
	"math/big"
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
)

func exactFloatSum(vals []float64) float64 {
	var s big.Float
	s.SetPrec(2000)
	for _, v := range vals {
		s.Add(&s, new(big.Float).SetFloat64(v))
	}
	f, _ := s.Float64()
	return f
}

func TestDecimalSum_IsTheDecodedFloatsSum(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(7, 11))
	random := make([]float64, 5000)
	for i := range random {
		random[i] = float64(rng.IntN(2_000_000)-1_000_000) / 100
	}
	tests := []struct {
		name string
		vals []float64
	}{
		{name: "decimals whose float sum is not their decimal sum", vals: []float64{0.1, 0.2, -0.3}},
		{name: "a float sum exactly on a rounding tie", vals: []float64{-0.035, 0.013}},
		{name: "integers at the edge of exact floats", vals: []float64{9007199254740991, 9007199254740992}},
		{name: "random cents", vals: random},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db, err := Create(t.TempDir(), &Schema{Columns: []Column{{Name: "id", Type: Int64}, {Name: "x", Type: Float64}}})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for i, v := range tt.vals {
				if err := db.InsertRow(int64(i), v); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
			check := func(keep func(i int) bool, where ...Expr) {
				t.Helper()
				var sel []float64
				for i, v := range tt.vals {
					if keep(i) {
						sel = append(sel, v)
					}
				}
				res, err := db.Query().Where(where...).Aggregate(Sum("x"), Avg("x")).Run(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				sum, _ := res.Float64(0, 0)
				avg, _ := res.Float64(0, 1)
				want := exactFloatSum(sel)
				if math.Float64bits(sum) != math.Float64bits(want) {
					t.Errorf("sum = %v (%x), want %v (%x)", sum, math.Float64bits(sum), want, math.Float64bits(want))
				}
				wantAvg, _ := new(big.Float).Quo(new(big.Float).SetPrec(2000).SetFloat64(want), big.NewFloat(float64(len(sel)))).Float64()
				if math.Abs(avg-wantAvg) > math.Abs(wantAvg)*1e-15 {
					t.Errorf("avg = %v, want %v", avg, wantAvg)
				}
			}
			check(func(int) bool { return true })
			check(func(i int) bool { return i >= 1 }, Ge("id", 1))
		})
	}
}

func TestDecimalSum_BitIdenticalToThePlainKernel(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(3, 5))
	const n = 4096
	vals := make([]float64, n)
	isNull := make([]bool, n)
	db, err := Create(t.TempDir(), &Schema{Columns: []Column{{Name: "id", Type: Int64}, {Name: "x", Type: Float64, Nullable: true}}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := range vals {
		vals[i] = float64(rng.IntN(1_000_000)-500_000) / 1000
		isNull[i] = rng.IntN(7) == 0
		var x any = vals[i]
		if isNull[i] {
			x = nil
		}
		if err := db.InsertRow(int64(i), x); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	seg := db.segs[0].mapped.seg
	if enc := seg.Footer.Columns[seg.ColumnIndex("x")].Chunks[0].Enc; enc != format.EncDecimal {
		t.Fatalf("x is stored with encoding %d, want decimal", enc)
	}
	for _, every := range []int{1, 3, 97} {
		sel := make(bitset.Bits, bitset.Words(n))
		count := int64(0)
		for i := 0; i < n; i += every {
			if !isNull[i] {
				sel.Set(i)
				count++
			}
		}
		want, _ := kernel.SumFloatSelected(vals, sel)
		res, err := db.Query().Where(In("id", idsOf(sel)...)).Aggregate(Sum("x"), Avg("x")).Run(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		sum, _ := res.Float64(0, 0)
		avg, _ := res.Float64(0, 1)
		if math.Float64bits(sum) != math.Float64bits(want.Value()) || math.Float64bits(avg) != math.Float64bits(want.Mean(count)) {
			t.Errorf("every %d: sum %x avg %x, plain kernel gives %x and %x", every, math.Float64bits(sum), math.Float64bits(avg), math.Float64bits(want.Value()), math.Float64bits(want.Mean(count)))
		}
	}
}

func idsOf(sel bitset.Bits) []any {
	var ids []any
	sel.ForEach(func(i int) { ids = append(ids, int64(i)) })
	return ids
}

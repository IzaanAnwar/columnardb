package columnardb

import (
	"context"
	"math"
	"math/rand/v2"
	"testing"
)

var floatSchema = &Schema{Version: 1, Columns: []Column{
	{Name: "x", Type: Float64, Nullable: true},
}}

// loadFloats stores vals (NaN marks a null) in 256-row blocks and flushes
// them to a segment.
func loadFloats(t *testing.T, vals []float64) *DB {
	t.Helper()
	db, err := Create(t.TempDir(), floatSchema, WithBlockRows(256))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, x := range vals {
		var v any
		if !math.IsNaN(x) {
			v = x
		}
		if err := db.InsertRow(v); err != nil {
			t.Fatalf("InsertRow: %v", err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	return db
}

// mixedFloats returns one block of cents, one of negative thousandths,
// one that is not decimal and one of cents again, each with some nulls.
func mixedFloats(rng *rand.Rand) []float64 {
	var vals []float64
	gens := []func() float64{
		func() float64 { return math.Round(rng.Float64()*10000) / 100 },
		func() float64 { return -math.Round(rng.Float64()*1e6) / 1000 },
		func() float64 { return float64(rng.IntN(1000)) / 3 },
		func() float64 { return math.Round(rng.Float64()*10000) / 100 },
	}
	for _, gen := range gens {
		for range 256 {
			x := gen()
			if rng.IntN(8) == 0 {
				x = math.NaN()
			}
			vals = append(vals, x)
		}
	}
	return vals
}

type floatAgg struct {
	count    int64
	sum      float64
	min, max any
}

func bruteFloatAgg(vals []float64, match func(float64) bool) floatAgg {
	var a floatAgg
	for _, x := range vals {
		if math.IsNaN(x) || !match(x) {
			continue
		}
		a.count++
		a.sum += x
		if a.min == nil || x < a.min.(float64) {
			a.min = x
		}
		if a.max == nil || x > a.max.(float64) {
			a.max = x
		}
	}
	return a
}

func TestDecimalFloats_FilterBoundaries(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(3, 908))
	vals := mixedFloats(rng)
	db := loadFloats(t, vals)
	st, err := db.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if enc := st.Columns[0].Encodings; enc["dec16"] != 2 || enc["dec32"] != 1 || enc["plain"] != 1 {
		t.Fatalf("encodings %v, want 2 dec16, 1 dec32, 1 plain", enc)
	}

	var bounds []float64
	for range 40 {
		x := vals[rng.IntN(len(vals))]
		if math.IsNaN(x) {
			continue
		}
		bounds = append(bounds, x, math.Nextafter(x, math.Inf(1)), math.Nextafter(x, math.Inf(-1)))
	}
	bounds = append(bounds, 0.105, -0.0005, 33.335, 1e300, -1e300, math.Inf(1), math.Inf(-1), 0, math.Copysign(0, -1))

	ops := []struct {
		name  string
		expr  func(c float64) Expr
		match func(c float64) func(float64) bool
	}{
		{"lt", func(c float64) Expr { return Lt("x", c) }, func(c float64) func(float64) bool { return func(x float64) bool { return x < c } }},
		{"le", func(c float64) Expr { return Le("x", c) }, func(c float64) func(float64) bool { return func(x float64) bool { return x <= c } }},
		{"gt", func(c float64) Expr { return Gt("x", c) }, func(c float64) func(float64) bool { return func(x float64) bool { return x > c } }},
		{"ge", func(c float64) Expr { return Ge("x", c) }, func(c float64) func(float64) bool { return func(x float64) bool { return x >= c } }},
		{"eq", func(c float64) Expr { return Eq("x", c) }, func(c float64) func(float64) bool { return func(x float64) bool { return x == c } }},
		{"ne", func(c float64) Expr { return Ne("x", c) }, func(c float64) func(float64) bool { return func(x float64) bool { return x != c } }},
		{"between", func(c float64) Expr { return Between("x", c, c+10) }, func(c float64) func(float64) bool {
			return func(x float64) bool { return x >= c && x <= c+10 }
		}},
	}
	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) {
			t.Parallel()
			for _, c := range bounds {
				want := bruteFloatAgg(vals, op.match(c))
				res, err := db.Query().Where(op.expr(c)).Aggregate(Count("x").As("n"), Sum("x").As("s"), Min("x").As("lo"), Max("x").As("hi")).Run(context.Background())
				if err != nil {
					t.Fatalf("%s %v: %v", op.name, c, err)
				}
				n, _ := res.Int64(0, 0)
				if n != want.count || res.Value(0, 2) != want.min || res.Value(0, 3) != want.max {
					t.Fatalf("%s %v: count %d min %v max %v, want %d %v %v", op.name, c, n, res.Value(0, 2), res.Value(0, 3), want.count, want.min, want.max)
				}
				if s, _ := res.Value(0, 1).(float64); want.count > 0 && math.Abs(s-want.sum) > 1e-9*math.Max(1, math.Abs(want.sum)) {
					t.Fatalf("%s %v: sum %v, want %v", op.name, c, s, want.sum)
				}
			}
		})
	}
}

func TestDecimalFloats_SumIsCorrectlyRounded(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		cents func(i int) int64
	}{
		{name: "one cent", cents: func(int) int64 { return 1 }},
		{name: "mixed signs", cents: func(i int) int64 { return int64(i%2001) - 1000 }},
		{name: "large", cents: func(i int) int64 { return 900_000_000_000 + int64(i%7) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			vals := make([]float64, 3000)
			var total int64
			for i := range vals {
				c := tt.cents(i)
				vals[i] = float64(c) / 100
				total += c
			}
			db := loadFloats(t, vals)
			res, err := db.Query().Aggregate(Sum("x").As("s")).Run(context.Background())
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
			// The exact sum is total/100; one correctly rounded division gives
			// the float nearest to it.
			if got, want := res.Value(0, 0), float64(total)/100; got != want {
				t.Fatalf("sum %v, want %v", got, want)
			}
		})
	}
}

func TestDecimalFloats_Materialize(t *testing.T) {
	t.Parallel()
	vals := mixedFloats(rand.New(rand.NewPCG(4, 908)))
	db := loadFloats(t, vals)
	res, err := db.Query().Select("x").Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Len() != len(vals) {
		t.Fatalf("%d rows, want %d", res.Len(), len(vals))
	}
	for i, x := range vals {
		got := res.Value(i, 0)
		if math.IsNaN(x) {
			if got != nil {
				t.Fatalf("row %d: %v, want null", i, got)
			}
			continue
		}
		if g, ok := got.(float64); !ok || math.Float64bits(g) != math.Float64bits(x) {
			t.Fatalf("row %d: %v, want %v", i, got, x)
		}
	}
}

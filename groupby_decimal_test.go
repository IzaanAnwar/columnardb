package columnardb

import (
	"context"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
)

// loadDecimalPrices stores prices with two decimals, about one in seven
// null, so that every block of price is decimal-encoded.
func loadDecimalPrices(t *testing.T) *DB {
	t.Helper()
	db := newGroupEdgeDB(t, WithBlockRows(1024), WithParallelism(4))
	rng := rand.New(rand.NewPCG(21, 4))
	recs := make([]map[string]any, 6000)
	for i := range recs {
		recs[i] = map[string]any{"id": int64(i), "dense": int64(i % 13)}
		if rng.IntN(7) != 0 {
			recs[i]["price"] = float64(rng.IntN(400)-100) / 100
		}
	}
	insertRows(t, db, recs...)
	requireDecimal(t, db, "price")
	return db
}

// requireDecimal fails unless every stored block of column is
// decimal-encoded.
func requireDecimal(t *testing.T, db *DB, column string) {
	t.Helper()
	st, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range st.Columns {
		if c.Name != column {
			continue
		}
		if len(c.Encodings) == 0 {
			t.Fatalf("%s has no stored blocks", column)
		}
		for enc := range c.Encodings {
			if !strings.HasPrefix(enc, "dec") {
				t.Fatalf("%s has blocks encoded %s, want decimal", column, enc)
			}
		}
	}
}

func TestGroupBy_DecimalFloatAggregates(t *testing.T) {
	t.Parallel()
	db := loadDecimalPrices(t)
	ctx := context.Background()
	filter := Ge("id", int64(100))
	aggs := []Agg{Sum("price"), Avg("price"), Min("price"), Max("price"), Count("price")}
	res, err := db.Query().Where(filter).GroupBy("dense").Aggregate(aggs...).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Len() != 13 {
		t.Fatalf("got %d groups, want 13", res.Len())
	}
	for r := range res.Len() {
		key := res.Value(r, 0)
		want, err := db.Query().Where(filter, Eq("dense", key)).Aggregate(aggs...).Run(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for c := range aggs {
			got, exp := res.Value(r, c+1), want.Value(0, c)
			if !sameAggregate(got, exp) {
				t.Errorf("dense = %v, %s: got %v, want %v", key, res.Columns[c+1].Name, got, exp)
			}
		}
	}
}

func TestGroupBy_DecimalFloatKeys(t *testing.T) {
	t.Parallel()
	db := loadDecimalPrices(t)
	ctx := context.Background()
	res, err := db.Query().Where(Lt("id", int64(5000))).GroupBy("price").Aggregate(CountAll()).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for r := range res.Len() {
		where := IsNull("price")
		if !res.IsNull(r, 0) {
			where = Eq("price", res.Value(r, 0))
		}
		n, err := db.Query().Where(Lt("id", int64(5000)), where).Count(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := res.Value(r, 1).(int64); got != n {
			t.Errorf("price = %v: got %d rows, want %d", res.Value(r, 0), got, n)
		}
		total += n
	}
	if total != 5000 {
		t.Fatalf("groups hold %d rows, want 5000", total)
	}
}

// sameAggregate compares aggregate values, floats to within the rounding
// that differs between summation orders.
func sameAggregate(a, b any) bool {
	x, ok := a.(float64)
	y, ok2 := b.(float64)
	if !ok || !ok2 {
		return a == b
	}
	return math.Abs(x-y) <= 1e-12*math.Max(1, math.Abs(y))
}

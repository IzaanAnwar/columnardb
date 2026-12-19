package columnardb

import (
	"context"
	"math"
	"testing"
)

func TestAvg_NegativeInts(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), tinySchema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InsertRow(int64(-1), "a"); err != nil {
		t.Fatal(err)
	}
	res, err := db.Query().Aggregate(Avg("id"), Sum("id")).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if avg, sum := res.Value(0, 0), res.Value(0, 1); avg != -1.0 || sum != int64(-1) {
		t.Fatalf("avg, sum = %v, %v; want -1, -1", avg, sum)
	}
}

func TestAvg_FloatSumOverflowStaysExact(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{math.MaxFloat64, int64(1)}, []any{math.MaxFloat64, int64(2)})
	res, err := db.Query().Aggregate(Avg("f"), Sum("f")).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if avg, sum := res.Value(0, 0), res.Value(0, 1); avg != math.MaxFloat64 || sum != math.Inf(1) {
		t.Fatalf("avg, sum = %v, %v; want MaxFloat64, +Inf", avg, sum)
	}
}

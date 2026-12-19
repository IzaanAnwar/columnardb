package columnardb

import (
	"context"
	"math"
	"math/rand/v2"
	"testing"
)

const floatBenchRows = 1 << 20

// benchFloatDB loads prices in cents, as decimals or, nudged one ulp up, as
// floats that must stay plain: same distribution, different encoding.
func benchFloatDB(b *testing.B, isDecimal bool) *DB {
	b.Helper()
	db, err := Create(b.TempDir(), floatSchema, WithParallelism(1))
	if err != nil {
		b.Fatalf("Create: %v", err)
	}
	b.Cleanup(func() { _ = db.Close() })
	rng := rand.New(rand.NewPCG(1, 908))
	vals := make([]float64, floatBenchRows)
	for i := range vals {
		vals[i] = math.Round(rng.Float64()*100000) / 100
		if !isDecimal {
			vals[i] = math.Nextafter(vals[i], math.Inf(1))
		}
	}
	batch := db.NewBatch()
	batch.Column("x").Float64(vals...)
	if err := db.InsertBatch(batch); err != nil {
		b.Fatalf("InsertBatch: %v", err)
	}
	if err := db.Flush(); err != nil {
		b.Fatalf("Flush: %v", err)
	}
	return db
}

func benchFloatQuery(b *testing.B, q func(db *DB) error) {
	for _, enc := range []struct {
		name      string
		isDecimal bool
	}{{"decimal", true}, {"plain", false}} {
		b.Run(enc.name, func(b *testing.B) {
			db := benchFloatDB(b, enc.isDecimal)
			b.SetBytes(floatBenchRows * 8)
			for b.Loop() {
				if err := q(db); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkFloatFilter(b *testing.B) {
	benchFloatQuery(b, func(db *DB) error {
		_, err := db.Query().Where(Gt("x", 100.0)).Count(context.Background())
		return err
	})
}

func BenchmarkFloatSum(b *testing.B) {
	benchFloatQuery(b, func(db *DB) error {
		_, err := db.Query().Aggregate(Sum("x")).Run(context.Background())
		return err
	})
}

func BenchmarkFloatFilteredSum(b *testing.B) {
	benchFloatQuery(b, func(db *DB) error {
		_, err := db.Query().Where(Gt("x", 100.0)).Aggregate(Sum("x"), Avg("x")).Run(context.Background())
		return err
	})
}

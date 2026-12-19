package columnardb

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/exec"
)

func newGroupEdgeDB(t *testing.T, opts ...Option) *DB {
	t.Helper()
	db, err := Create(t.TempDir(), groupTestSchema, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func insertRows(t *testing.T, db *DB, rows ...map[string]any) {
	t.Helper()
	if err := db.Insert(rows...); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
}

func TestGroupBy_FloatSumEdges(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name             string
		prices           []float64
		wantSum, wantAvg float64
	}{
		{"sum past the float range", []float64{math.MaxFloat64, math.MaxFloat64}, math.Inf(1), math.MaxFloat64},
		{"one infinity", []float64{math.Inf(1)}, math.Inf(1), math.Inf(1)},
		{"infinity among finite values", []float64{1, math.Inf(-1), 2}, math.Inf(-1), math.Inf(-1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			db := newGroupEdgeDB(t)
			var rows []map[string]any
			for i, p := range tt.prices {
				rows = append(rows, map[string]any{"id": int64(i), "dense": int64(7), "price": p})
			}
			insertRows(t, db, rows...)
			res, err := db.Query().GroupBy("dense").Aggregate(Sum("price"), Avg("price")).Run(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if res.Len() != 1 || res.Value(0, 1) != tt.wantSum || res.Value(0, 2) != tt.wantAvg {
				t.Fatalf("got %v, want sum %v avg %v", res.Row(0), tt.wantSum, tt.wantAvg)
			}
			all, err := db.Query().Aggregate(Sum("price"), Avg("price")).Run(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if all.Value(0, 0) != tt.wantSum || all.Value(0, 1) != tt.wantAvg {
				t.Fatalf("ungrouped got %v, want sum %v avg %v", all.Row(0), tt.wantSum, tt.wantAvg)
			}
		})
	}
}

// TestSum_OverflowingConstantBlock sums a segment of one repeated value
// whose product overflows, read as a constant chunk, against a segment
// that cancels it exactly.
func TestSum_OverflowingConstantBlock(t *testing.T) {
	t.Parallel()
	m := math.MaxFloat64
	db := newGroupEdgeDB(t, WithParallelism(1))
	insertRows(t, db, zeroRow(0, m), zeroRow(1, m), zeroRow(2, m))
	insertRows(t, db, zeroRow(3, -m), zeroRow(4, -m), zeroRow(5, -m), zeroRow(6, 0))
	res, err := db.Query().Aggregate(Sum("price")).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Value(0, 0); got != 0.0 {
		t.Fatalf("sum = %x, want 0", got)
	}
}

func TestGroupBy_LimitNearMaxInt(t *testing.T) {
	t.Parallel()
	db := newGroupEdgeDB(t)
	insertRows(t, db, map[string]any{"id": int64(1), "dense": int64(1)}, map[string]any{"id": int64(2), "dense": int64(2)})
	res, err := db.Query().GroupBy("dense").Aggregate(CountAll()).OrderBy(Asc("dense")).Limit(math.MaxInt).Offset(1).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Len() != 1 || res.Value(0, 0) != int64(2) {
		t.Fatalf("got %d rows, want the group of dense = 2", res.Len())
	}
}

// Every group has one row, so ORDER BY count ties throughout; which
// worker scanned which block must not decide the answer.
func TestGroupBy_LimitedTiesAreDeterministic(t *testing.T) {
	t.Parallel()
	db := newGroupEdgeDB(t, WithBlockRows(64), WithParallelism(2))
	for b := range 5 {
		var rows []map[string]any
		for i := range 64 {
			rows = append(rows, map[string]any{"id": int64(b*64 + i), "sparse": int64(b) << 20})
		}
		if err := db.Insert(rows...); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	for range 40 {
		res, err := db.Query().GroupBy("sparse").Aggregate(CountAll().As("n")).OrderBy(Asc("n")).Limit(1).Run(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if got := res.Value(0, 0); got != int64(0) {
			t.Fatalf("tie broken towards sparse = %v, want the smallest key 0", got)
		}
	}
}

// allocatedBy returns the bytes allocated while fn runs. Its callers do
// not call t.Parallel, so no other test allocates meanwhile.
func allocatedBy(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestGroupBy_SparseIntKeysStayWithinMemoryBudget(t *testing.T) {
	db := newGroupEdgeDB(t, WithBlockRows(64), WithParallelism(64))
	var rows []map[string]any
	for i := range 1 << 16 {
		rows = append(rows, map[string]any{"id": int64(i), "dense": int64(i/64%2) * 500_000})
	}
	insertRows(t, db, rows...)
	var res *Result
	var err error
	n := allocatedBy(func() {
		res, err = db.Query().GroupBy("dense").Aggregate(CountAll()).Run(context.Background())
	})
	if err != nil || res.Len() != 2 {
		t.Fatalf("got %v groups, %v", res, err)
	}
	t.Logf("allocated %d KiB", n>>10)
	if n > 8<<20 {
		t.Fatalf("two groups allocated %d MiB", n>>20)
	}
}

func TestGroupBy_LargeDictionaryWithSelectiveFilter(t *testing.T) {
	db := newGroupEdgeDB(t, WithBlockRows(4096), WithParallelism(64), WithSegmentRows(1<<20))
	const distinct = 200_000
	var rows []map[string]any
	for i := range 2 * distinct {
		rows = append(rows, map[string]any{"id": int64(i), "name": fmt.Sprintf("s%07d", i%distinct)})
	}
	insertRows(t, db, rows...)
	// One selected row in each of 64 blocks.
	ids := make([]any, 64)
	for i := range ids {
		ids[i] = int64(i * 4096)
	}
	var res *Result
	var err error
	n := allocatedBy(func() {
		res, err = db.Query().Where(In("id", ids...)).GroupBy("name").Aggregate(CountAll()).Run(context.Background())
	})
	if err != nil || res.Len() != 64 {
		t.Fatalf("got %v, %v", res, err)
	}
	t.Logf("allocated %d KiB", n>>10)
	if n > 8<<20 {
		t.Fatalf("64 selected rows allocated %d MiB", n>>20)
	}
}

func TestGroupBy_NoAggregates(t *testing.T) {
	t.Parallel()
	db := newGroupEdgeDB(t)
	insertRows(t, db, map[string]any{"id": int64(1), "dense": int64(7)})
	tests := []struct {
		name string
		run  func() (*Result, error)
	}{
		{"sql", func() (*Result, error) {
			return db.SQL(context.Background(), "SELECT dense FROM t GROUP BY dense")
		}},
		{"builder", func() (*Result, error) { return db.Query().GroupBy("dense").Run(context.Background()) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			res, err := tt.run()
			if err != nil {
				t.Fatal(err)
			}
			if res.Len() != 1 || res.Value(0, 0) != int64(7) {
				t.Fatalf("got %d rows, want the group dense = 7", res.Len())
			}
		})
	}
}

func TestGroupBy_DictionaryKeysShareTheMemoryBudget(t *testing.T) {
	// Each value appears twice, so every column gets a 65,536-entry
	// dictionary.
	const keys, rows, blockRows = 5, 1 << 17, 2048
	sch := &Schema{Version: 1, Columns: []Column{{Name: "id", Type: Int64}}}
	var names []string
	for k := range keys {
		names = append(names, fmt.Sprintf("s%d", k))
		sch.Columns = append(sch.Columns, Column{Name: names[k], Type: String})
	}
	db, err := Create(t.TempDir(), sch, WithBlockRows(blockRows), WithSegmentRows(rows), WithParallelism(64))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	recs := make([]map[string]any, rows)
	for i := range recs {
		recs[i] = map[string]any{"id": int64(i)}
		for k, n := range names {
			recs[i][n] = fmt.Sprintf("v%d-%05d", k, i%(rows/2))
		}
	}
	insertRows(t, db, recs...)
	ids := make([]any, rows/blockRows)
	for i := range ids {
		ids[i] = int64(i*blockRows + i)
	}
	var res *Result
	n := allocatedBy(func() {
		res, err = db.Query().Where(In("id", ids...)).GroupBy(names...).Aggregate(CountAll()).Run(context.Background())
	})
	if err != nil || res.Len() != len(ids) {
		t.Fatalf("got %v, %v", res, err)
	}
	t.Logf("allocated %d KiB", n>>10)
	if n > exec.PackedBudget+4<<20 {
		t.Fatalf("%d selected rows allocated %d MiB, over the %d MiB budget", len(ids), n>>20, exec.PackedBudget>>20)
	}
}

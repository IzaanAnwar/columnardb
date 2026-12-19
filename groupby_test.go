package columnardb

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

var groupTestSchema = &Schema{Version: 1, Columns: []Column{
	{Name: "id", Type: Int64},
	{Name: "dense", Type: Int64, Nullable: true},
	{Name: "sparse", Type: Int64, Nullable: true},
	{Name: "name", Type: String, Nullable: true},
	{Name: "city", Type: String, Nullable: true},
	{Name: "price", Type: Float64, Nullable: true},
	{Name: "flag", Type: Bool, Nullable: true},
}}

// groupWant is what one group of groupTestAggs must come to.
type groupWant struct {
	rows, prices int64
	denseSum     int64
	denseSeen    bool
	minName      *string
	maxPrice     *float64
}

var groupTestAggs = []Agg{CountAll(), Count("price"), Sum("dense"), Min("name"), Max("price")}

// loadGroupTestDB writes rows spread over several segments, with nulls, a
// column added after the first segment, plain (non-dictionary) strings
// and some deleted rows. Enough distinct keys exist to take the parallel
// merge path, and blocks span several batches of groupBatchRows.
func loadGroupTestDB(t *testing.T) (*DB, []map[string]any) {
	t.Helper()
	db, err := Create(t.TempDir(), groupTestSchema, WithBlockRows(5120), WithSegmentRows(20_000), WithParallelism(4))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rng := rand.New(rand.NewPCG(7, 9))
	sparse := make([]int64, 25_000)
	for i := range sparse {
		sparse[i] = rng.Int64() - math.MaxInt64/2
	}
	maybe := func(v any) any {
		if rng.IntN(12) == 0 {
			return nil
		}
		return v
	}
	var rows []map[string]any
	for id := range 60_000 {
		if id == 20_000 {
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
			if err := db.AddColumn(Column{Name: "late", Type: Int64, Nullable: true}); err != nil {
				t.Fatal(err)
			}
		}
		r := map[string]any{
			"id":     int64(id),
			"dense":  maybe(rng.Int64N(30_000) - 100),
			"sparse": maybe(sparse[rng.IntN(len(sparse))]),
			"name":   maybe(fmt.Sprintf("n-%d", rng.IntN(40_000))),
			"city":   maybe(cities[rng.IntN(len(cities))]),
			"price":  maybe(float64(rng.IntN(5_000)) / 4),
			"flag":   maybe(rng.IntN(2) == 0),
		}
		if id >= 20_000 {
			r["late"] = maybe(rng.Int64N(5))
		}
		rows = append(rows, r)
	}
	for start := 0; start < len(rows); start += 1000 {
		if err := db.Insert(rows[start:min(start+1000, len(rows))]...); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	deleted, err := db.Delete(context.Background(), Lt("id", int64(700)))
	if err != nil || deleted != 700 {
		t.Fatalf("Delete = %d, %v", deleted, err)
	}
	return db, rows[700:]
}

func TestGroupBy_KeyShapes(t *testing.T) {
	t.Parallel()
	db, rows := loadGroupTestDB(t)
	tests := []struct {
		name string
		keys []string
	}{
		{"dense int, global array", []string{"dense"}},
		{"sparse int, hash table", []string{"sparse"}},
		{"plain strings", []string{"name"}},
		{"dictionary string", []string{"city"}},
		{"float", []string{"price"}},
		{"bool and dense int", []string{"flag", "dense"}},
		{"two dictionary keys", []string{"city", "flag"}},
		{"sparse int and string", []string{"sparse", "city"}},
		{"column missing from old segments", []string{"late"}},
		{"missing column and string", []string{"late", "city"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			res, err := db.Query().GroupBy(tt.keys...).Aggregate(groupTestAggs...).Run(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			checkGroups(t, res, tt.keys, wantGroups(rows, tt.keys))
		})
	}
}

func groupKey(values []any) string {
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = fmt.Sprint(v)
	}
	return strings.Join(parts, "|")
}

func wantGroups(rows []map[string]any, keys []string) map[string]*groupWant {
	out := map[string]*groupWant{}
	for _, r := range rows {
		vals := make([]any, len(keys))
		for i, k := range keys {
			vals[i] = r[k]
		}
		k := groupKey(vals)
		g := out[k]
		if g == nil {
			g = &groupWant{}
			out[k] = g
		}
		g.rows++
		if p, ok := r["price"].(float64); ok {
			g.prices++
			if g.maxPrice == nil || p > *g.maxPrice {
				g.maxPrice = &p
			}
		}
		if d, ok := r["dense"].(int64); ok {
			g.denseSum += d
			g.denseSeen = true
		}
		if n, ok := r["name"].(string); ok && (g.minName == nil || n < *g.minName) {
			g.minName = &n
		}
	}
	return out
}

func checkGroups(t *testing.T, res *Result, keys []string, want map[string]*groupWant) {
	t.Helper()
	if res.Len() != len(want) {
		t.Fatalf("%d groups, want %d", res.Len(), len(want))
	}
	nk := len(keys)
	for r := 0; r < res.Len(); r++ {
		row := res.Row(r)
		k := groupKey(row[:nk])
		w, ok := want[k]
		if !ok {
			t.Fatalf("unexpected group %s", k)
		}
		got := fmt.Sprint(row[nk:])
		exp := fmt.Sprint([]any{w.rows, w.prices, valueOrNil(w.denseSeen, w.denseSum), ptrOrNil(w.minName), ptrOrNil(w.maxPrice)})
		if got != exp {
			t.Fatalf("group %s: got %s, want %s", k, got, exp)
		}
	}
}

func valueOrNil[T any](ok bool, v T) any {
	if !ok {
		return nil
	}
	return v
}

func ptrOrNil[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

func TestGroupBy_IntSumOverflow(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), groupTestSchema)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for id, city := range []string{"oslo", "oslo", "lima"} {
		if err := db.Insert(map[string]any{"id": int64(id), "sparse": int64(math.MaxInt64), "city": city}); err != nil {
			t.Fatal(err)
		}
	}
	_, err = db.Query().GroupBy("city").Aggregate(Sum("sparse")).Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "overflows int64") {
		t.Fatalf("err = %v, want overflow", err)
	}
	// The overflowing group, oslo, is not among the rows kept.
	_, err = db.Query().GroupBy("city").Aggregate(CountAll(), Sum("sparse")).OrderBy(Asc("count(*)")).Limit(1).Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "overflows int64") {
		t.Fatalf("limited: err = %v, want overflow", err)
	}
	res, err := db.Query().GroupBy("city").Aggregate(Avg("sparse")).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for r := 0; r < res.Len(); r++ {
		if got := res.Value(r, 1); got != float64(math.MaxInt64) {
			t.Fatalf("avg = %v, want %v", got, float64(math.MaxInt64))
		}
	}
}

// TestGroupBy_SignedZeroFloatKeysAreOneGroup puts +0 and -0 in one
// segment, in separate segments, in a segment and the memtable, and in the
// blocks of different workers among enough groups to merge in parallel,
// under one-column and multi-column keys.
func TestGroupBy_SignedZeroFloatKeysAreOneGroup(t *testing.T) {
	t.Parallel()
	negZero := math.Copysign(0, -1)
	layouts := []struct {
		name   string
		opts   []Option
		insert func(t *testing.T, db *DB) int64
	}{
		{"one segment", nil, func(t *testing.T, db *DB) int64 {
			insertRows(t, db, zeroRow(0, 0), zeroRow(1, negZero), zeroRow(2, 0))
			return 3
		}},
		{"two segments", nil, func(t *testing.T, db *DB) int64 {
			insertRows(t, db, zeroRow(0, 0))
			insertRows(t, db, zeroRow(1, negZero))
			return 2
		}},
		{"segment and memtable", nil, func(t *testing.T, db *DB) int64 {
			insertRows(t, db, zeroRow(0, negZero))
			if err := db.Insert(zeroRow(1, 0)); err != nil {
				t.Fatal(err)
			}
			return 2
		}},
		{"parallel merge", []Option{WithBlockRows(1024), WithParallelism(4)}, func(t *testing.T, db *DB) int64 {
			var zeros int64
			for seg := range 4 {
				rows := make([]map[string]any, 0, 8192)
				for i := range 8192 {
					id := int64(seg*8192 + i)
					price := float64(id) + 1
					if i%1024 == 0 {
						price = [2]float64{0, negZero}[(i/1024+seg)%2]
						zeros++
					}
					rows = append(rows, zeroRow(id, price))
				}
				insertRows(t, db, rows...)
			}
			return zeros
		}},
	}
	keySets := [][]string{{"price"}, {"price", "flag"}, {"city", "price"}}
	for _, l := range layouts {
		t.Run(l.name, func(t *testing.T) {
			t.Parallel()
			db := newGroupEdgeDB(t, l.opts...)
			zeros := l.insert(t, db)
			for _, keys := range keySets {
				res, err := db.Query().Where(Eq("price", 0.0)).GroupBy(keys...).Aggregate(CountAll()).Run(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				if res.Len() != 1 || res.Value(0, len(keys)) != zeros {
					t.Fatalf("keys %v: groups = %v, want one group of %d", keys, resultRows(res), zeros)
				}
				all, err := db.Query().GroupBy(keys...).Aggregate(CountAll()).Run(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				pos := slices.Index(keys, "price")
				var zeroGroups int
				for r := range all.Len() {
					if all.Value(r, pos) == 0.0 {
						zeroGroups++
						if got := all.Value(r, len(keys)); got != zeros {
							t.Fatalf("keys %v: zero group count = %v, want %d", keys, got, zeros)
						}
					}
				}
				if zeroGroups != 1 {
					t.Fatalf("keys %v: %d zero groups among %d, want 1", keys, zeroGroups, all.Len())
				}
			}
		})
	}
}

func zeroRow(id int64, price float64) map[string]any {
	return map[string]any{"id": id, "price": price, "flag": true, "city": "oslo"}
}

func resultRows(res *Result) [][]any {
	var rows [][]any
	for _, row := range res.Rows() {
		rows = append(rows, row)
	}
	return rows
}

// sortedRows prints the rows of a result whose order is unspecified, such
// as a GROUP BY without ORDER BY, in a fixed order.
func sortedRows(res *Result) string {
	rows := resultRows(res)
	slices.SortFunc(rows, func(a, b []any) int { return strings.Compare(fmt.Sprint(a), fmt.Sprint(b)) })
	return fmt.Sprint(rows)
}

// TestGroupBy_NaNKeysCannotBeStored pins why float keys need no NaN
// canonicalization: no NaN can reach a segment.
func TestGroupBy_NaNKeysCannotBeStored(t *testing.T) {
	t.Parallel()
	db := newGroupEdgeDB(t)
	if err := db.Insert(zeroRow(0, math.NaN())); err == nil || !strings.Contains(err.Error(), "NaN") {
		t.Fatalf("Insert of a NaN: err = %v", err)
	}
	b := db.NewBatch()
	b.Column("id").Int64(1)
	b.Column("price").Float64(math.NaN())
	if err := db.InsertBatch(b); err == nil || !strings.Contains(err.Error(), "NaN") {
		t.Fatalf("InsertBatch of a NaN: err = %v", err)
	}
}

package columnardb

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

var groupTopSchema = &Schema{Version: 1, Columns: []Column{
	{Name: "id", Type: Int64},
	{Name: "uid", Type: Int64, Nullable: true},
	{Name: "small", Type: Int64, Nullable: true},
	{Name: "s", Type: String, Nullable: true},
	{Name: "big", Type: Int64},
	{Name: "ts", Type: Timestamp, Nullable: true},
}}

// TestSQL_GroupByLimitMatchesFullOrder checks that a GROUP BY with ORDER
// BY and LIMIT or OFFSET returns the same rows as the same query without
// them, cut afterwards. A group-by keeps only each partition's first rows
// when it can, so this covers the shapes where it must not, or must map
// SELECT positions back to its own columns.
func TestSQL_GroupByLimitMatchesFullOrder(t *testing.T) {
	t.Parallel()
	queries := []struct{ base, cut string }{
		{"SELECT COUNT(*) AS c FROM t GROUP BY uid HAVING MIN(id) % 10 = 0 ORDER BY uid", "LIMIT 5"},
		{"SELECT uid, COUNT(*) AS c FROM t GROUP BY 1 ORDER BY c DESC", "LIMIT 10"},
		{"SELECT uid, COUNT(*) FROM t GROUP BY 1, uid ORDER BY 2 DESC", "LIMIT 7"},
		{"SELECT COUNT(*) FROM t GROUP BY -small, small ORDER BY small", "LIMIT 3"},
		{"SELECT COUNT(*) FROM t GROUP BY small, small + 1 ORDER BY COUNT(*) DESC", "LIMIT 4 OFFSET 1"},
		{"SELECT uid, MAX(big) + 2 AS m FROM t GROUP BY uid ORDER BY uid", "LIMIT 5"},
		{"SELECT uid, COUNT(*) * 2 AS c2 FROM t GROUP BY uid ORDER BY c2 DESC", "LIMIT 5"},
		{"SELECT uid, MAX(s) AS m FROM t GROUP BY uid ORDER BY m DESC", "LIMIT 5 OFFSET 2"},
		{"SELECT uid, COUNT(*) FROM t GROUP BY uid ORDER BY COUNT(*) DESC", "LIMIT 10"},
		{"SELECT small, uid, COUNT(*) AS c FROM t GROUP BY small, uid ORDER BY c DESC, small", "LIMIT 10"},
		{"SELECT uid, 1 AS one, COUNT(*) AS c FROM t GROUP BY uid, 2 ORDER BY c DESC", "LIMIT 5"},
		{"SELECT uid, SUM(small) AS x FROM t GROUP BY uid ORDER BY x, uid DESC", "LIMIT 10 OFFSET 3"},
		{"SELECT uid, SUM(small) AS x FROM t GROUP BY uid ORDER BY uid DESC", "LIMIT 6"},
		{"SELECT small, COUNT(*) FROM t GROUP BY small ORDER BY 2 DESC", "LIMIT 5 OFFSET 1000"},
		{"SELECT small, COUNT(*) AS c FROM t WHERE id < 200 GROUP BY -small, small ORDER BY c", "LIMIT 3"},
		{"SELECT uid, MIN(100 - small) AS m FROM t WHERE small IS NOT NULL GROUP BY uid ORDER BY m, uid", "LIMIT 5"},
		{"SELECT uid, MAX(100 - small) AS m, SUM(small) FROM t GROUP BY uid ORDER BY 2 DESC, uid", "LIMIT 4 OFFSET 2"},
		{"SELECT uid, SUM(small + 1000) AS a, SUM(small + 1000) AS b FROM t GROUP BY uid ORDER BY b DESC, uid", "LIMIT 5"},
		{"SELECT uid, MIN(small - 3) AS m, COUNT(*) AS c FROM t GROUP BY uid ORDER BY c DESC, m, uid", "LIMIT 5"},
		// ClickBench Q19 and Q43, and other orders over computed keys.
		{"SELECT uid, extract(minute FROM ts) AS m, s, COUNT(*) FROM t GROUP BY uid, m, s ORDER BY COUNT(*) DESC", "LIMIT 10"},
		{"SELECT DATE_TRUNC('minute', ts) AS M, COUNT(*) AS PageViews FROM t WHERE id >= 100 AND small >= 0 GROUP BY DATE_TRUNC('minute', ts) ORDER BY DATE_TRUNC('minute', ts)", "LIMIT 10 OFFSET 30"},
		{"SELECT extract(hour FROM ts) AS h, uid, COUNT(*) AS c FROM t GROUP BY uid, h ORDER BY c DESC, h DESC", "LIMIT 5"},
		{"SELECT extract(hour FROM ts) AS h, uid, COUNT(*) AS c FROM t GROUP BY uid, h ORDER BY h DESC, c", "LIMIT 5 OFFSET 1"},
		{"SELECT COUNT(*) AS c, small % 3 AS r FROM t GROUP BY r, s ORDER BY c, r DESC", "LIMIT 4 OFFSET 2"},
		{"SELECT extract(minute FROM ts), COUNT(*) FROM t GROUP BY 1, extract(minute FROM ts) ORDER BY 2 DESC", "LIMIT 3"},
		{"SELECT big + small AS x, SUM(big) FROM t GROUP BY x ORDER BY 2 DESC", "LIMIT 3"},
		{"SELECT ts, date_trunc('hour', ts) AS h, COUNT(*) FROM t GROUP BY ts, h ORDER BY 3 DESC", "LIMIT 5"},
	}
	for _, par := range []int{1, 4, 8} {
		db := groupTopDB(t, par)
		for _, q := range queries {
			want, wantErr := db.SQL(context.Background(), q.base)
			got, err := db.SQL(context.Background(), q.base+" "+q.cut)
			name := fmt.Sprintf("parallelism %d: %s %s", par, q.base, q.cut)
			if wantErr != nil {
				if err == nil || err.Error() != wantErr.Error() {
					t.Errorf("%s:\nerr = %v, want %v", name, err, wantErr)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s: %v", name, err)
				continue
			}
			var limit, offset int
			if _, err := fmt.Sscanf(q.cut, "LIMIT %d OFFSET %d", &limit, &offset); err != nil {
				offset = 0
			}
			rows := resultRows(want)
			rows = rows[min(offset, len(rows)):]
			rows = rows[:min(limit, len(rows))]
			if gotRows := resultRows(got); !slices.EqualFunc(gotRows, rows, func(a, b []any) bool { return reflect.DeepEqual(a, b) }) {
				t.Errorf("%s:\n got %v\nwant %v", name, gotRows, rows)
			}
		}
	}
}

// groupTopDB holds 6,000 rows in about 2,600 groups by uid. One group,
// last by uid, has MAX(big) near the int64 maximum.
func groupTopDB(t *testing.T, parallelism int) *DB {
	t.Helper()
	db, err := Create(t.TempDir(), groupTopSchema, WithBlockRows(256), WithSegmentRows(1000), WithParallelism(parallelism))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rng := rand.New(rand.NewPCG(21, 19))
	maybe := func(v any) any {
		if rng.IntN(20) == 0 {
			return nil
		}
		return v
	}
	rows := make([]map[string]any, 6000)
	for i := range rows {
		rows[i] = map[string]any{
			"id":    int64(i),
			"uid":   maybe(rng.Int64N(3000)),
			"small": maybe(rng.Int64N(40) - 10),
			"s":     maybe(fmt.Sprintf("s%04d", rng.IntN(5000))),
			"big":   rng.Int64N(1000),
			"ts":    maybe(1_373_846_400_000 + rng.Int64N(3*3_600_000)),
		}
	}
	rows[len(rows)-1]["uid"], rows[len(rows)-1]["big"] = int64(1_000_000), int64(math.MaxInt64-1)
	if err := db.Insert(rows...); err != nil {
		t.Fatal(err)
	}
	return db
}

package columnardb

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
)

var distinctSchema = &Schema{Version: 1, Columns: []Column{
	{Name: "id", Type: Int64},
	{Name: "g", Type: Int64, Nullable: true},
	{Name: "s", Type: String, Nullable: true},
	{Name: "x", Type: Int64, Nullable: true},
	{Name: "f", Type: Float64, Nullable: true},
	{Name: "b", Type: Bool, Nullable: true},
	{Name: "ts", Type: Timestamp, Nullable: true},
	{Name: "u", Type: String, Nullable: true},
}}

var distinctColumns = []string{"g", "s", "x", "f", "b", "ts", "u"}

// allNullGroup is a value of g whose rows hold no value in any other
// column.
const allNullGroup = 99

// distinctRow draws a row. Floats come from cents in even batches and
// from thirds in odd ones, so blocks are stored both as decimals and as
// plain floats, and both signs of zero appear in each.
func distinctRow(rng *rand.Rand, id int64, batch int) map[string]any {
	maybe := func(v any) any {
		if rng.IntN(6) == 0 {
			return nil
		}
		return v
	}
	f := float64(rng.IntN(9)-4) / 4
	if batch%2 == 1 {
		f = float64(rng.IntN(9)-4) / 3
	}
	if f == 0 && rng.IntN(2) == 0 {
		f = math.Copysign(0, -1)
	}
	row := map[string]any{
		"id": id,
		"g":  maybe(rng.Int64N(6)),
		"s":  maybe(string(rune('a' + rng.IntN(6)))),
		"x":  maybe(rng.Int64N(40)),
		"f":  maybe(f),
		"b":  maybe(rng.IntN(2) == 0),
		"ts": maybe(time.UnixMilli(1_700_000_000_000 + 1000*rng.Int64N(20)).UTC()),
		"u":  maybe(fmt.Sprintf("u-%d", rng.IntN(300))),
	}
	if rng.IntN(25) == 0 {
		row = map[string]any{"id": id, "g": int64(allNullGroup)}
	}
	return row
}

// loadDistinctDB stores the same rows for every seed and parallelism:
// some in segments with deleted rows, some still in memory.
func loadDistinctDB(t *testing.T, parallelism int) (*DB, []map[string]any) {
	t.Helper()
	db, err := Create(t.TempDir(), distinctSchema, WithBlockRows(64), WithSegmentRows(700), WithParallelism(parallelism))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rng := rand.New(rand.NewPCG(21, 9))
	var rows []map[string]any
	insert := func(n int) {
		for b := 0; n > 0; b++ {
			k := min(n, 1+rng.IntN(150))
			batch := make([]map[string]any, k)
			for i := range batch {
				batch[i] = distinctRow(rng, int64(len(rows)+i), b)
			}
			if err := db.Insert(batch...); err != nil {
				t.Fatal(err)
			}
			rows = append(rows, batch...)
			n -= k
		}
	}
	insert(3000)
	deleted := Or(Eq("x", 7), Between("id", 300, 340))
	if _, err := db.Delete(context.Background(), deleted); err != nil {
		t.Fatal(err)
	}
	rows = slices.DeleteFunc(rows, func(r map[string]any) bool {
		return r["x"] == int64(7) || r["id"].(int64) >= 300 && r["id"].(int64) <= 340
	})
	insert(500)
	return db, rows
}

// distinctKey renders a value so that values GROUP BY treats as equal
// render alike: both zeros as one, times as their instant.
func distinctKey(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case float64:
		if x == 0 {
			x = 0
		}
		return fmt.Sprintf("f%v", x)
	case time.Time:
		return fmt.Sprintf("t%d", x.UnixMilli())
	}
	return fmt.Sprintf("%T%v", v, v)
}

func groupKeyOf(row func(string) any, keys []string) string {
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = distinctKey(row(k))
	}
	return strings.Join(parts, "|")
}

// bruteGroup is what one group of distinctAggs must come to.
type bruteGroup struct {
	distinct map[string]map[string]bool
	rows     int64
	xs       []int64
	minS     any
	maxF     any
}

func bruteDistinct(rows []map[string]any, match func(map[string]any) bool, keys []string) map[string]*bruteGroup {
	out := map[string]*bruteGroup{}
	for _, r := range rows {
		if match != nil && !match(r) {
			continue
		}
		k := groupKeyOf(func(c string) any { return r[c] }, keys)
		g := out[k]
		if g == nil {
			g = &bruteGroup{distinct: map[string]map[string]bool{}}
			for _, c := range distinctColumns {
				g.distinct[c] = map[string]bool{}
			}
			out[k] = g
		}
		g.rows++
		for _, c := range distinctColumns {
			if r[c] != nil {
				g.distinct[c][distinctKey(r[c])] = true
			}
		}
		if x, ok := r["x"].(int64); ok {
			g.xs = append(g.xs, x)
		}
		if s, ok := r["s"].(string); ok && (g.minS == nil || s < g.minS.(string)) {
			g.minS = s
		}
		if f, ok := r["f"].(float64); ok && (g.maxF == nil || f > g.maxF.(float64)) {
			g.maxF = f
		}
	}
	if len(keys) == 0 && len(out) == 0 {
		out[""] = &bruteGroup{distinct: map[string]map[string]bool{}}
	}
	return out
}

func distinctAggs() []Agg {
	aggs := []Agg{CountAll(), Sum("x"), Avg("x"), Min("s"), Max("f")}
	for _, c := range distinctColumns {
		aggs = append(aggs, CountDistinct(c))
	}
	return append(aggs, CountDistinct("x").As("again"))
}

// checkDistinctGroups compares every group of a GroupBy(keys) and
// Aggregate(distinctAggs()...) result with the brute-force answer.
func checkDistinctGroups(t *testing.T, label string, res *Result, keys []string, want map[string]*bruteGroup) {
	t.Helper()
	if res.Len() != len(want) {
		t.Fatalf("%s: %d groups, want %d", label, res.Len(), len(want))
	}
	nk := len(keys)
	for r := range res.Len() {
		k := groupKeyOf(func(c string) any { return res.Value(r, res.ColumnIndex(c)) }, keys)
		g := want[k]
		if g == nil {
			t.Fatalf("%s: unexpected group %s", label, k)
		}
		var sum int64
		for _, x := range g.xs {
			sum += x
		}
		var wantSum, wantAvg any
		if len(g.xs) > 0 {
			wantSum, wantAvg = sum, float64(sum)/float64(len(g.xs))
		}
		got := res.Row(r)[nk:]
		if got[0] != g.rows || got[1] != wantSum || got[3] != g.minS || got[4] != g.maxF {
			t.Fatalf("%s: group %s: count, sum, min, max = %v, want %v %v %v %v", label, k, got[:5], g.rows, wantSum, g.minS, g.maxF)
		}
		if a, ok := got[2].(float64); (got[2] == nil) != (wantAvg == nil) || ok && math.Abs(a-wantAvg.(float64)) > 1e-9 {
			t.Fatalf("%s: group %s: avg %v, want %v", label, k, got[2], wantAvg)
		}
		for i, c := range distinctColumns {
			if n := got[5+i]; n != int64(len(g.distinct[c])) {
				t.Fatalf("%s: group %s: count(distinct %s) = %v, want %d", label, k, c, n, len(g.distinct[c]))
			}
		}
		if again := got[5+len(distinctColumns)]; again != got[5+slices.Index(distinctColumns, "x")] {
			t.Fatalf("%s: group %s: the repeated count(distinct x) = %v", label, k, again)
		}
	}
}

func TestCountDistinct_MatchesBruteForce(t *testing.T) {
	t.Parallel()
	filters := []struct {
		name  string
		expr  Expr
		match func(map[string]any) bool
	}{
		{"all rows", nil, nil},
		{"x > 10", Gt("x", 10), func(r map[string]any) bool { x, ok := r["x"].(int64); return ok && x > 10 }},
		{"s = 'b'", Eq("s", "b"), func(r map[string]any) bool { return r["s"] == "b" }},
		{"no rows", Lt("id", 0), func(map[string]any) bool { return false }},
	}
	groupings := [][]string{nil, {"g"}, {"g", "s"}, {"b"}, {"u"}, {"f"}, {"x"}}
	for _, par := range []int{1, 2, 8} {
		t.Run(fmt.Sprintf("parallelism %d", par), func(t *testing.T) {
			t.Parallel()
			db, rows := loadDistinctDB(t, par)
			for _, f := range filters {
				for _, keys := range groupings {
					label := fmt.Sprintf("%s, group by %v", f.name, keys)
					q := db.Query().GroupBy(keys...).Aggregate(distinctAggs()...)
					if f.expr != nil {
						q = q.Where(f.expr)
					}
					res, err := q.Run(context.Background())
					if err != nil {
						t.Fatalf("%s: %v", label, err)
					}
					checkDistinctGroups(t, label, res, keys, bruteDistinct(rows, f.match, keys))
				}
			}
		})
	}
}

func TestCountDistinct_AllNullGroupCountsZero(t *testing.T) {
	t.Parallel()
	db, _ := loadDistinctDB(t, 4)
	res, err := db.Query().Where(Eq("g", allNullGroup)).GroupBy("g").Aggregate(CountDistinct("x"), CountDistinct("s")).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Len() != 1 || fmt.Sprint(res.Row(0)) != "[99 0 0]" {
		t.Fatalf("rows = %d, first %v", res.Len(), res.Row(0))
	}
}

func TestCountDistinct_OrderByWithLimitAndOffset(t *testing.T) {
	t.Parallel()
	db, rows := loadDistinctDB(t, 8)
	want := bruteDistinct(rows, nil, []string{"u"})
	type group struct {
		key string
		n   int
	}
	var all []group
	for k, g := range want {
		all = append(all, group{k, len(g.distinct["x"])})
	}
	// Ties fall back to the group key, ascending with null first.
	slices.SortFunc(all, func(a, b group) int {
		if a.n != b.n {
			return b.n - a.n
		}
		switch {
		case a.key == "null":
			return -1
		case b.key == "null":
			return 1
		}
		return strings.Compare(a.key, b.key)
	})
	ctx := context.Background()
	builder, err := db.Query().GroupBy("u").Aggregate(CountDistinct("x").As("n")).OrderBy(Desc("n")).Limit(7).Offset(5).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	viaSQL, err := db.SQL(ctx, "SELECT u, COUNT(DISTINCT x) AS n FROM t GROUP BY u ORDER BY n DESC LIMIT 7 OFFSET 5")
	if err != nil {
		t.Fatal(err)
	}
	writtenOut, err := db.SQL(ctx, "SELECT u, count(distinct x) FROM t GROUP BY u ORDER BY count(DISTINCT x) DESC LIMIT 7 OFFSET 5")
	if err != nil {
		t.Fatal(err)
	}
	for _, res := range []*Result{builder, viaSQL, writtenOut} {
		if res.Len() != 7 {
			t.Fatalf("%d rows, want 7", res.Len())
		}
		for r := range 7 {
			g := all[5+r]
			if got := fmt.Sprintf("%s %d", distinctKey(res.Value(r, 0)), res.Value(r, 1)); got != fmt.Sprintf("%s %d", g.key, g.n) {
				t.Fatalf("row %d: %s, want %s %d", r, got, g.key, g.n)
			}
		}
	}
	if name := writtenOut.Columns[1].Name; name != "count(distinct x)" {
		t.Fatalf("column name %q", name)
	}
}

func TestCountDistinct_EmptyDatabase(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), distinctSchema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	res, err := db.Query().Aggregate(CountDistinct("u"), CountAll()).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Len() != 1 || fmt.Sprint(res.Row(0)) != "[0 0]" {
		t.Fatalf("rows = %d, first %v", res.Len(), res.Row(0))
	}
	res, err = db.Query().GroupBy("g").Aggregate(CountDistinct("u")).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Len() != 0 {
		t.Fatalf("%d groups, want 0", res.Len())
	}
}

func TestCountDistinct_UnknownColumn(t *testing.T) {
	t.Parallel()
	db, _ := loadDistinctDB(t, 1)
	if _, err := db.Query().Aggregate(CountDistinct("nope")).Run(context.Background()); err == nil || !strings.Contains(err.Error(), "count(distinct nope)") {
		t.Fatalf("err = %v", err)
	}
}

func TestSQL_CountDistinctErrors(t *testing.T) {
	t.Parallel()
	db, _ := loadOracleDB(t, rand.New(rand.NewPCG(1, 2)), 10)
	for q, want := range map[string]string{
		"SELECT COUNT(DISTINCT *) FROM t":                  "COUNT(DISTINCT *) is not supported",
		"SELECT SUM(DISTINCT price) FROM t":                "DISTINCT is supported only in COUNT",
		"SELECT COUNT(DISTINCT) FROM t":                    "expected a column name",
		"SELECT DISTINCT city FROM t":                      "SELECT DISTINCT is not supported",
		"SELECT city FROM t ORDER BY COUNT(DISTINCT city)": "not in the SELECT list",
	} {
		_, err := db.SQL(context.Background(), q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: err = %v, want %q", q, err, want)
		}
	}
}

package columnardb

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
)

var orderNullsSchema = &Schema{Version: 1, Columns: []Column{
	{Name: "id", Type: Int64},
	{Name: "uid", Type: Int64, Nullable: true},
	{Name: "n", Type: Int64, Nullable: true},
	{Name: "f", Type: Float64, Nullable: true},
	{Name: "s", Type: String, Nullable: true},
	{Name: "b", Type: Bool, Nullable: true},
}}

func newOrderNullsDB(t *testing.T, opts ...Option) *DB {
	t.Helper()
	db, err := Create(t.TempDir(), orderNullsSchema, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestSQL_OrderPutsNullsAndNaNLast pins DuckDB's order: nulls after every
// value in either direction unless NULLS FIRST, and NaN above every number.
func TestSQL_OrderPutsNullsAndNaNLast(t *testing.T) {
	t.Parallel()
	db := newOrderNullsDB(t)
	if err := db.Insert(
		map[string]any{"id": int64(1), "n": int64(2), "f": 1.5, "s": "b", "b": true},
		map[string]any{"id": int64(2)},
		map[string]any{"id": int64(3), "n": int64(0), "f": -2.0, "s": "a", "b": false},
		map[string]any{"id": int64(4), "n": int64(-3), "s": "c", "b": true},
		map[string]any{"id": int64(5), "f": 0.0, "s": "a"},
	); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ query, want string }{
		{"SELECT id FROM t ORDER BY n, id", "[[4] [3] [1] [2] [5]]"},
		{"SELECT id FROM t ORDER BY n ASC NULLS LAST, id", "[[4] [3] [1] [2] [5]]"},
		{"SELECT id FROM t ORDER BY n DESC, id", "[[1] [3] [4] [2] [5]]"},
		{"SELECT id FROM t ORDER BY n NULLS FIRST, id", "[[2] [5] [4] [3] [1]]"},
		{"SELECT id FROM t ORDER BY n DESC NULLS FIRST, id DESC", "[[5] [2] [1] [3] [4]]"},
		{"SELECT id FROM t ORDER BY n nulls first, id LIMIT 3", "[[2] [5] [4]]"},
		{"SELECT id FROM t ORDER BY s, id", "[[3] [5] [1] [4] [2]]"},
		{"SELECT id FROM t ORDER BY b DESC, id", "[[1] [4] [3] [2] [5]]"},
		{"SELECT id FROM t ORDER BY f NULLS FIRST, id", "[[2] [4] [3] [5] [1]]"},
		{"SELECT n / 0 AS q, COUNT(*) FROM t GROUP BY q ORDER BY q", "[[-Inf 1] [+Inf 1] [NaN 1] [<nil> 2]]"},
		{"SELECT n / 0 AS q, COUNT(*) FROM t GROUP BY q ORDER BY q DESC", "[[NaN 1] [+Inf 1] [-Inf 1] [<nil> 2]]"},
		{"SELECT n / 0 AS q, COUNT(*) FROM t GROUP BY q ORDER BY q NULLS FIRST", "[[<nil> 2] [-Inf 1] [+Inf 1] [NaN 1]]"},
		{"SELECT n / 0 AS q, COUNT(*) FROM t GROUP BY q ORDER BY q DESC NULLS FIRST LIMIT 2", "[[<nil> 2] [NaN 1]]"},
		{"SELECT id, MIN(n) / 0 AS q FROM t GROUP BY id ORDER BY q, id", "[[4 -Inf] [1 +Inf] [3 NaN] [2 <nil>] [5 <nil>]]"},
		{"SELECT n, COUNT(*) AS c FROM t GROUP BY n ORDER BY c DESC LIMIT 1", "[[<nil> 2]]"},
		{"SELECT n, COUNT(*) AS c FROM t GROUP BY n ORDER BY c, n LIMIT 2", "[[-3 1] [0 1]]"},
	} {
		res, err := db.SQL(context.Background(), tt.query)
		if err != nil {
			t.Errorf("%s: %v", tt.query, err)
			continue
		}
		if got := fmt.Sprint(resultRows(res)); got != tt.want {
			t.Errorf("%s:\n got %s\nwant %s", tt.query, got, tt.want)
		}
	}
	for _, q := range []string{
		"SELECT id FROM t ORDER BY n NULLS",
		"SELECT id FROM t ORDER BY n NULLS LAST FIRST",
		"SELECT id FROM t ORDER BY n FIRST",
		"SELECT id FROM t ORDER BY n NULLS LAST DESC",
	} {
		if _, err := db.SQL(context.Background(), q); err == nil {
			t.Errorf("%s: no error", q)
		}
	}
}

func TestOrderBy_NullsFirst(t *testing.T) {
	t.Parallel()
	db := newOrderNullsDB(t)
	if err := db.Insert(
		map[string]any{"id": int64(1), "n": int64(2)},
		map[string]any{"id": int64(2)},
		map[string]any{"id": int64(3), "n": int64(0)},
	); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	res, err := db.Query().Select("id").OrderBy(Order{Column: "n", NullsFirst: true}).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := fmt.Sprint(resultRows(res)), "[[2] [3] [1]]"; got != want {
		t.Errorf("rows by n, nulls first = %s, want %s", got, want)
	}
	res, err = db.Query().GroupBy("n").Aggregate(CountAll()).OrderBy(Order{Column: "n", IsDesc: true, NullsFirst: true}).Limit(2).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := fmt.Sprint(resultRows(res)), "[[<nil> 1] [2 1]]"; got != want {
		t.Errorf("groups by n desc, nulls first = %s, want %s", got, want)
	}
}

// TestSQL_LimitMatchesFullOrderWithNullsAndNaN checks, over data a third
// null, that ORDER BY ... LIMIT returns the rows of the full order, cut,
// and that the full order places nulls and NaN as DuckDB does. A group-by
// keeps each partition's first groups by its own comparison of group keys
// and aggregates, which must agree with the final sort's.
func TestSQL_LimitMatchesFullOrderWithNullsAndNaN(t *testing.T) {
	t.Parallel()
	type order struct {
		col              int
		desc, nullsFirst bool
	}
	queries := []struct {
		base  string
		order order
	}{
		{"SELECT n, id FROM t ORDER BY n, id", order{}},
		{"SELECT n, id FROM t ORDER BY n DESC, id", order{desc: true}},
		{"SELECT n, id FROM t ORDER BY n NULLS FIRST, id", order{nullsFirst: true}},
		{"SELECT n, id FROM t ORDER BY n DESC NULLS FIRST, id", order{desc: true, nullsFirst: true}},
		{"SELECT f, id FROM t ORDER BY f DESC NULLS LAST, id DESC", order{desc: true}},
		{"SELECT s, id FROM t ORDER BY s NULLS FIRST, id", order{nullsFirst: true}},
		{"SELECT b, id FROM t ORDER BY b DESC, id", order{desc: true}},
		{"SELECT uid, COUNT(*) AS c FROM t GROUP BY uid ORDER BY uid", order{}},
		{"SELECT uid, COUNT(*) AS c FROM t GROUP BY uid ORDER BY uid DESC NULLS FIRST", order{desc: true, nullsFirst: true}},
		{"SELECT uid, COUNT(*) AS c FROM t GROUP BY uid ORDER BY c DESC", order{col: 1, desc: true}},
		{"SELECT uid, SUM(n) AS x FROM t GROUP BY uid ORDER BY x", order{col: 1}},
		{"SELECT uid, SUM(n) AS x FROM t GROUP BY uid ORDER BY x NULLS FIRST, uid DESC", order{col: 1, nullsFirst: true}},
		{"SELECT uid, MAX(f) AS m FROM t GROUP BY uid ORDER BY m DESC", order{col: 1, desc: true}},
		{"SELECT uid, MIN(s) AS m FROM t GROUP BY uid ORDER BY m DESC NULLS FIRST", order{col: 1, desc: true, nullsFirst: true}},
		{"SELECT b, s, COUNT(*) FROM t GROUP BY b, s ORDER BY b NULLS FIRST, s DESC", order{nullsFirst: true}},
		{"SELECT n / (uid % 4) AS q, COUNT(*) FROM t GROUP BY q ORDER BY q", order{}},
		{"SELECT n / (uid % 4) AS q, COUNT(*) FROM t GROUP BY q ORDER BY q DESC", order{desc: true}},
		{"SELECT n / (uid % 4) AS q, COUNT(*) FROM t GROUP BY q ORDER BY q NULLS FIRST", order{nullsFirst: true}},
		{"SELECT n / (uid % 4) AS q, COUNT(*) FROM t GROUP BY q ORDER BY q DESC NULLS LAST", order{desc: true}},
		{"SELECT n / (uid % 4) AS q, COUNT(*) AS c FROM t GROUP BY q ORDER BY c DESC", order{col: 1, desc: true}},
		{"SELECT uid, MIN(n) / 0 AS q FROM t GROUP BY uid ORDER BY q DESC, uid", order{col: 1, desc: true}},
	}
	for _, par := range []int{1, 4, 8} {
		db := orderNullsDB(t, par)
		for _, q := range queries {
			full, err := db.SQL(context.Background(), q.base)
			if err != nil {
				t.Errorf("parallelism %d: %s: %v", par, q.base, err)
				continue
			}
			rows := resultRows(full)
			for i := 1; i < len(rows); i++ {
				if c := orderValuesBy(rows[i-1][q.order.col], rows[i][q.order.col], q.order.desc, q.order.nullsFirst); c > 0 {
					t.Errorf("parallelism %d: %s: row %d %v comes before row %d %v", par, q.base, i-1, rows[i-1], i, rows[i])
					break
				}
			}
			for _, cut := range []struct{ limit, offset int }{{5, 0}, {3, 2}, {40, 0}} {
				query := fmt.Sprintf("%s LIMIT %d OFFSET %d", q.base, cut.limit, cut.offset)
				got, err := db.SQL(context.Background(), query)
				if err != nil {
					t.Errorf("parallelism %d: %s: %v", par, query, err)
					continue
				}
				want := rows[min(cut.offset, len(rows)):]
				want = want[:min(cut.limit, len(want))]
				// Printed, as NaN equals nothing.
				if g, w := fmt.Sprint(resultRows(got)), fmt.Sprint(want); g != w {
					t.Errorf("parallelism %d: %s:\n got %s\nwant %s", par, query, g, w)
				}
			}
		}
	}
}

// orderNullsDB holds 6,000 rows, a third of each nullable value null, in
// about 1,500 groups by uid.
func orderNullsDB(t *testing.T, parallelism int) *DB {
	t.Helper()
	db := newOrderNullsDB(t, WithBlockRows(256), WithSegmentRows(1000), WithParallelism(parallelism))
	rng := rand.New(rand.NewPCG(7, 26))
	maybe := func(v any) any {
		if rng.IntN(3) == 0 {
			return nil
		}
		return v
	}
	rows := make([]map[string]any, 6000)
	for i := range rows {
		rows[i] = map[string]any{
			"id":  int64(i),
			"uid": maybe(rng.Int64N(2000)),
			"n":   maybe(rng.Int64N(40) - 10),
			"f":   maybe(float64(rng.IntN(200)-100) / 4),
			"s":   maybe(fmt.Sprintf("s%03d", rng.IntN(500))),
			"b":   maybe(rng.IntN(2) == 0),
		}
	}
	if err := db.Insert(rows...); err != nil {
		t.Fatal(err)
	}
	return db
}

// orderValues orders two result values as ORDER BY does by default:
// nulls after every value, and NaN above every other number.
func orderValues(a, b any) int {
	if a == nil || b == nil {
		return cmp.Compare(btoi(a == nil), btoi(b == nil))
	}
	x, isFloat := a.(float64)
	y, isFloatToo := b.(float64)
	if xNaN, yNaN := isFloat && math.IsNaN(x), isFloatToo && math.IsNaN(y); xNaN || yNaN {
		return cmp.Compare(btoi(xNaN), btoi(yNaN))
	}
	return cmpAny(a, b)
}

// orderValuesBy orders two result values as ORDER BY col [DESC] [NULLS
// FIRST] does.
func orderValuesBy(a, b any, desc, nullsFirst bool) int {
	c := orderValues(a, b)
	if (a == nil) != (b == nil) && nullsFirst || (a == nil) == (b == nil) && desc {
		return -c
	}
	return c
}

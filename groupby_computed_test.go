package columnardb

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/sql"
)

// GROUP BY expressions of columns that are not grouped by themselves are
// hashed as computed keys. Each query must group exactly as evaluating
// its keys row by row would, with time functions computed by package
// time rather than the engine's calendar.

var computedKeySchema = &Schema{Version: 1, Columns: []Column{
	{Name: "id", Type: Int64},
	{Name: "ts", Type: Timestamp, Nullable: true},
	{Name: "ts2", Type: Timestamp},
	{Name: "i", Type: Int64, Nullable: true},
	{Name: "f", Type: Float64, Nullable: true},
	{Name: "s", Type: String, Nullable: true},
	{Name: "b", Type: Bool, Nullable: true},
}}

const (
	day      = int64(86_400_000)
	leapDay  = int64(951_782_400_000)   // 2000-02-29
	newYear  = int64(946_684_800_000)   // 2000-01-01
	feb1900  = int64(-2203977600000)    // 1900-02-28, of a year without a leap day
	clickDay = int64(1_373_846_400_000) // 2013-07-15
)

// computedKeyRow places ts around 1970 for ids below 1000, around the
// 2000 leap day and new year up to 2000, around 1900-02-28 up to 2800,
// nowhere from 2800 to 3500, and anywhere from 1589 to 2350 after. Ids
// 1500 to 1519 hold integers next to the int64 limits.
func computedKeyRow(rng *rand.Rand, id int64) map[string]any {
	maybe := func(v any) any {
		if rng.IntN(10) == 0 {
			return nil
		}
		return v
	}
	var ts any
	switch {
	case id < 1000:
		ts = rng.Int64N(6*day) - 3*day
	case id < 2000 && id%2 == 0:
		ts = leapDay + rng.Int64N(4*day) - 2*day
	case id < 2000:
		ts = newYear + rng.Int64N(2*msPerHourTest) - msPerHourTest
	case id < 2800:
		ts = feb1900 + rng.Int64N(4*day) - 2*day
	case id < 3500:
		ts = nil
	default:
		ts = rng.Int64N(24_000_000_000_000) - 12_000_000_000_000
	}
	if ts != nil {
		ts = maybe(ts)
	}
	i := rng.Int64N(40) - 15
	if id >= 1500 && id < 1520 {
		i = math.MaxInt64 - rng.Int64N(3)
		if id%2 == 1 {
			i = math.MinInt64 + rng.Int64N(3)
		}
	}
	f := float64(rng.Int64N(9) - 4)
	if f == 0 && rng.IntN(2) == 0 {
		f = math.Copysign(0, -1)
	}
	return map[string]any{
		"id":  id,
		"ts":  ts,
		"ts2": clickDay + rng.Int64N(day),
		"i":   maybe(i),
		"f":   maybe(f),
		"s":   maybe(fmt.Sprintf("s%d", rng.IntN(6))),
		"b":   maybe(rng.IntN(2) == 0),
	}
}

const msPerHourTest = int64(3_600_000)

func loadComputedKeyDB(t *testing.T, parallelism int) (*DB, []map[string]any) {
	t.Helper()
	db, err := Create(t.TempDir(), computedKeySchema, WithBlockRows(256), WithSegmentRows(700), WithParallelism(parallelism))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rng := rand.New(rand.NewPCG(19, 43))
	var rows []map[string]any
	for id := int64(0); id < 4300; id += 100 {
		batch := make([]map[string]any, 100)
		for i := range batch {
			batch[i] = computedKeyRow(rng, id+int64(i))
		}
		if err := db.Insert(batch...); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, batch...)
	}
	if _, err := db.Delete(context.Background(), Between("id", 100, 180)); err != nil {
		t.Fatal(err)
	}
	return db, slices.DeleteFunc(rows, func(r map[string]any) bool { id := r["id"].(int64); return id >= 100 && id <= 180 })
}

var computedKeySets = [][]string{
	{"extract(minute FROM ts)"},
	{"extract(hour FROM ts)", "s"},
	{"date_trunc('minute', ts)"},
	{"date_trunc('second', ts)", "extract(year FROM ts)"},
	{"date_trunc('month', ts)", "b"},
	{"date_trunc('year', ts)", "extract(day FROM ts)"},
	{"i", "extract(second FROM ts)", "s"},
	{"id", "extract(minute FROM ts)", "s"},
	{"date_trunc('day', ts)", "f", "i", "b", "s"},
	{"extract(month FROM ts)", "extract(year FROM ts2)", "ts"},
	{"date_trunc('hour', ts2)"},
	{"i % 7", "b"},
	{"i + 1"},
	{"-i", "ts2"},
	{"i * 3"},
	{"i / 2"},
	{"f * -1", "s"},
	{"f / 0"},
	{"i + extract(hour FROM ts2)"},
	{"extract(minute FROM ts) + extract(hour FROM ts2)", "s"},
	{"ts", "date_trunc('hour', ts)"},
	{"extract(minute FROM ts)", "extract(minute FROM ts)"},
	{"i", "i + extract(minute FROM ts)"},
	{"i - NULL"},
	{"CASE WHEN b = TRUE THEN s ELSE 'x' END"},
	{"CASE WHEN i > 0 THEN i WHEN i < -5 THEN -1 END", "b"},
	{"CASE WHEN ts IS NULL THEN 0 ELSE extract(hour FROM ts) END"},
	{"CASE WHEN s = 's1' THEN f ELSE i END"},
	{"CASE WHEN id < 1500 THEN date_trunc('day', ts) ELSE ts2 END"},
	{"CASE WHEN i > 0 THEN CASE WHEN b = TRUE THEN 1 ELSE 2 END ELSE 3 END", "s"},
	{"CASE WHEN i >= 9223372036854775805 THEN NULL ELSE i + 2 END"},
	{"CASE WHEN i > 9223372036854775805 THEN i + 1 END"},
	{"i", "CASE WHEN i > 0 THEN 'pos' WHEN i IS NULL THEN 'none' END"},
	{"CASE WHEN s IN ('s1', 's2') AND NOT (b = FALSE) THEN regexp_replace(s, 's', 'S') END", "id % 3"},
	{"CASE WHEN f BETWEEN -1 AND 1 THEN s WHEN s LIKE 's%' THEN 'other' END"},
}

var computedKeyFilters = []string{"", "WHERE id < 1500", "WHERE id >= 1520", "WHERE id >= 2800 AND id < 3500", "WHERE b = TRUE AND id >= 1600", "WHERE id < 0"}

func TestSQL_GroupByComputedKeysMatchRowByRow(t *testing.T) {
	t.Parallel()
	tails := []string{"", "HAVING COUNT(*) > 1", "ORDER BY COUNT(*) DESC LIMIT 5", "ORDER BY 1 DESC LIMIT 7 OFFSET 3", "ORDER BY 1 LIMIT 4 OFFSET 1000"}
	for _, parallelism := range []int{1, 4, 8} {
		t.Run(fmt.Sprintf("parallelism %d", parallelism), func(t *testing.T) {
			t.Parallel()
			db, rows := loadComputedKeyDB(t, parallelism)
			for _, keys := range computedKeySets {
				items := strings.Join(keys, ", ")
				for _, where := range computedKeyFilters {
					base := "SELECT " + items + ", COUNT(*), SUM(id), MIN(ts), MAX(s) FROM t " + where + " GROUP BY " + items
					groups, groupsErr := bruteGroups(parseQuery(t, base), rows)
					for _, tail := range tails {
						query := base + " " + tail
						want, err := finishGroups(parseQuery(t, query), groups), groupsErr
						checkComputedKeys(t, db, query, want, err)
					}
				}
			}
		})
	}
}

func parseQuery(t *testing.T, query string) plan.Query {
	t.Helper()
	q, err := sql.Parse(query, func(string) bool { return true })
	if err != nil {
		t.Fatalf("%s: parse: %v", query, err)
	}
	return q
}

func checkComputedKeys(t *testing.T, db *DB, query string, want [][]any, wantErr error) {
	t.Helper()
	res, err := db.SQL(context.Background(), query)
	if wantErr != nil {
		if err == nil || !strings.Contains(err.Error(), wantErr.Error()) {
			t.Fatalf("%s: err = %v, want %q", query, err, wantErr)
		}
		return
	}
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	var got [][]any
	for r := range res.Len() {
		row := make([]any, len(res.Columns))
		for c := range row {
			row[c] = res.Value(r, c)
		}
		got = append(got, row)
	}
	g, w := canonRows(got), canonRows(want)
	if !strings.Contains(query, "ORDER BY") {
		slices.Sort(g)
		slices.Sort(w)
	}
	if !slices.Equal(g, w) {
		t.Fatalf("%s:\n got %d rows %v\nwant %d rows %v", query, len(g), g[:min(len(g), 8)], len(w), w[:min(len(w), 8)])
	}
}

// bruteGroups groups the rows q selects by q's group-by entries,
// evaluated row by row, into rows of the keys, COUNT(*), SUM(id), MIN(ts)
// and MAX(s).
func bruteGroups(q plan.Query, rows []map[string]any) ([][]any, error) {
	o := &oracle{}
	var out [][]any
	index := map[string]int{}
	for _, r := range rows {
		if q.Filter != nil {
			if ok, known := o.matches(q.Filter, r); !ok || !known {
				continue
			}
		}
		key := make([]any, len(q.GroupBy))
		for i, g := range q.GroupBy {
			v, err := bruteEval(g, r)
			if err != nil {
				return nil, err
			}
			key[i] = v
		}
		k := canonRow(key)
		at, ok := index[k]
		if !ok {
			at = len(out)
			index[k] = at
			out = append(out, append(key, int64(0), int64(0), nil, nil))
		}
		g := out[at][len(key):]
		g[0] = g[0].(int64) + 1
		g[1] = g[1].(int64) + r["id"].(int64)
		if ts, ok := r["ts"].(int64); ok && (g[2] == nil || ts < g[2].(int64)) {
			g[2] = ts
		}
		if s, ok := r["s"].(string); ok && (g[3] == nil || s > g[3].(string)) {
			g[3] = s
		}
	}
	return out, nil
}

// finishGroups applies to groups what the test's queries add to their
// GROUP BY: HAVING COUNT(*) > 1, ORDER BY COUNT(*) DESC or the first
// entry, with the group entries breaking ties, LIMIT and OFFSET.
func finishGroups(q plan.Query, groups [][]any) [][]any {
	var out [][]any
	nk := len(q.GroupBy)
	for _, g := range groups {
		if q.Having == nil || g[nk].(int64) > 1 {
			out = append(out, g)
		}
	}
	if len(q.Order) == 0 {
		return out
	}
	slices.SortFunc(out, func(a, b []any) int {
		var c int
		if q.Order[0].Column == "count(*)" {
			c = -compareValues(a[nk], b[nk])
		} else if c = compareValues(a[0], b[0]); q.Order[0].IsDesc {
			c = -c
		}
		for i := range nk {
			c = cmp.Or(c, compareValues(a[i], b[i]))
		}
		return c
	})
	from := min(q.Offset, len(out))
	return out[from:min(len(out), from+q.Limit)]
}

// compareValues orders values as the engine does: nulls first, and floats
// as cmp.Compare does.
func compareValues(a, b any) int {
	if a == nil || b == nil {
		return cmp.Compare(btoi(b == nil), btoi(a == nil))
	}
	switch x := a.(type) {
	case int64:
		return cmp.Compare(x, b.(int64))
	case float64:
		return cmp.Compare(x, b.(float64))
	case string:
		return cmp.Compare(x, b.(string))
	case bool:
		return cmp.Compare(btoi(x), btoi(b.(bool)))
	}
	panic(fmt.Sprintf("compare %T", a))
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

func canonRows(rows [][]any) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = canonRow(r)
	}
	return out
}

// canonRow writes a row so that values SQL holds equal print the same:
// a timestamp as its milliseconds, -0 as 0, every NaN alike.
func canonRow(row []any) string {
	var b strings.Builder
	for _, v := range row {
		switch x := v.(type) {
		case nil:
			b.WriteString("NULL")
		case time.Time:
			b.WriteString(strconv.FormatInt(x.UnixMilli(), 10))
		case float64:
			if x == 0 {
				x = 0
			}
			b.WriteString("f" + strconv.FormatFloat(x, 'g', -1, 64))
		case string:
			b.WriteString(strconv.Quote(x))
		default:
			fmt.Fprint(&b, x)
		}
		b.WriteByte('|')
	}
	return b.String()
}

// bruteTimeCall computes extract and date_trunc with package time.
func bruteTimeCall(c plan.Call, ms int64) any {
	t := time.UnixMilli(ms).UTC()
	unit := c.Args[0].(plan.Const).Value.(string)
	if c.Fn == "extract" {
		return map[string]int64{
			"second": int64(t.Second()), "minute": int64(t.Minute()), "hour": int64(t.Hour()),
			"day": int64(t.Day()), "month": int64(t.Month()), "year": int64(t.Year()),
		}[unit]
	}
	y, mo, d := t.Date()
	h, mi, s := t.Clock()
	switch unit {
	case "second":
		return time.Date(y, mo, d, h, mi, s, 0, time.UTC).UnixMilli()
	case "minute":
		return time.Date(y, mo, d, h, mi, 0, 0, time.UTC).UnixMilli()
	case "hour":
		return time.Date(y, mo, d, h, 0, 0, 0, time.UTC).UnixMilli()
	case "day":
		return time.Date(y, mo, d, 0, 0, 0, 0, time.UTC).UnixMilli()
	case "month":
		return time.Date(y, mo, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
	}
	return time.Date(y, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
}

// A segment written before a column was added holds it null throughout,
// and so does every computed key that reads it.
func TestSQL_GroupByComputedKeyOfAddedColumn(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{{Name: "k", Type: Int64}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for k := range int64(3) {
		if err := db.InsertRow(k); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.AddColumn(Column{Name: "ts", Type: Timestamp, Nullable: true}); err != nil {
		t.Fatal(err)
	}
	for _, ms := range []int64{61_000, 3_661_000, 3_662_000} {
		if err := db.InsertRow(int64(1), ms); err != nil {
			t.Fatal(err)
		}
	}
	tests := []struct{ query, want string }{
		{"SELECT extract(minute FROM ts) AS m, COUNT(*) FROM t GROUP BY m ORDER BY m", "[[<nil> 3] [1 3]]"},
		{"SELECT k + extract(hour FROM ts) AS h, COUNT(*) FROM t GROUP BY h ORDER BY h", "[[<nil> 3] [1 1] [2 2]]"},
		{"SELECT k, date_trunc('hour', ts) AS h, COUNT(*) FROM t GROUP BY k, h ORDER BY k, h", "[[0 <nil> 1] [1 <nil> 1] [1 1970-01-01 00:00:00 +0000 UTC 1] [1 1970-01-01 01:00:00 +0000 UTC 2] [2 <nil> 1]]"},
	}
	for _, tt := range tests {
		res, err := db.SQL(context.Background(), tt.query)
		if err != nil {
			t.Fatalf("%s: %v", tt.query, err)
		}
		if got := fmt.Sprint(resultRows(res)); got != tt.want {
			t.Errorf("%s:\n got %s\nwant %s", tt.query, got, tt.want)
		}
	}
}

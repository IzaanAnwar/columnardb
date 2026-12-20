package columnardb

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// substringCases are substring's arguments after s and its results for
// "hello", "héllo", "" and NULL, from DuckDB 1.x.
var substringCases = []struct {
	args string
	want []any
}{
	{"2, 3", []any{"ell", "éll", "", nil}},
	{"0, 2", []any{"h", "h", "", nil}},
	{"-2, 2", []any{"lo", "lo", "", nil}},
	{"-2", []any{"lo", "lo", "", nil}},
	{"2", []any{"ello", "éllo", "", nil}},
	{"2, -1", []any{"h", "h", "", nil}},
	{"2, 0", []any{"", "", "", nil}},
	{"10, 2", []any{"", "", "", nil}},
	{"-10, 12", []any{"hello", "héllo", "", nil}},
	{"-10, 3", []any{"", "", "", nil}},
	{"0", []any{"hello", "héllo", "", nil}},
	{"-6, 1", []any{"", "", "", nil}},
	{"-3, -2", []any{"he", "hé", "", nil}},
	{"4, -2", []any{"el", "él", "", nil}},
	{"1, -2", []any{"", "", "", nil}},
}

func TestSQL_SubstringMatchesDuckDB(t *testing.T) {
	t.Parallel()
	values := []any{"hello", "héllo", "", nil}
	for _, padded := range []bool{false, true} {
		db := stringTable(t, values, padded)
		for _, c := range substringCases {
			want := fmt.Sprint(c.want)
			// In the scan, as a group key, and after aggregation, from the
			// group's s.
			for _, q := range []string{
				"SELECT id, substring(s, " + c.args + ") AS k FROM t WHERE id < 100 GROUP BY id, k ORDER BY id",
				"SELECT id, substring(s, " + c.args + ") AS k FROM t WHERE id < 100 GROUP BY id, s ORDER BY id",
			} {
				res, err := db.SQL(context.Background(), q)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				var got []any
				for _, row := range res.Rows() {
					got = append(got, row[1])
				}
				if fmt.Sprint(got) != want {
					t.Errorf("padded %v: %s: got %q, want %q", padded, q, got, c.want)
				}
			}
		}
	}
}

func residualTable(t *testing.T) *DB {
	t.Helper()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{
		{Name: "id", Type: Int64}, {Name: "a", Type: Int64, Nullable: true}, {Name: "b", Type: Int64, Nullable: true},
		{Name: "f", Type: Float64, Nullable: true}, {Name: "shipped", Type: Timestamp}, {Name: "due", Type: Timestamp},
		{Name: "phone", Type: String},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	day := func(d int) time.Time { return time.Date(2024, 1, d, 12, 0, 0, 0, time.UTC) }
	rows := [][]any{
		{int64(0), int64(1), int64(2), 1.5, day(1), day(2), "13-555"},
		{int64(1), int64(2), int64(2), 2.5, day(3), day(2), "31-555"},
		{int64(2), nil, int64(2), nil, day(2), day(2), "13-777"},
		{int64(3), int64(5), nil, 4.0, day(5), day(9), "99-555"},
		{int64(4), int64(-1), int64(7), -1.0, day(9), day(4), "23-123"},
	}
	for i, r := range rows {
		if err := db.InsertRow(r...); err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			// Rows on both sides of a flush: a segment and the memtable.
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	return db
}

func TestSQL_ResidualWhere(t *testing.T) {
	t.Parallel()
	db := residualTable(t)
	tests := []struct{ query, want string }{
		{"SELECT id FROM t WHERE a < b ORDER BY id", "[[0] [4]]"},
		{"SELECT id FROM t WHERE NOT (a < b) ORDER BY id", "[[1]]"},
		{"SELECT id FROM t WHERE a < b OR a IS NULL ORDER BY id", "[[0] [2] [4]]"},
		{"SELECT id FROM t WHERE b > a AND id > 0 ORDER BY id", "[[4]]"},
		{"SELECT id FROM t WHERE a + 1 IN (2, 3, b) ORDER BY id", "[[0] [1]]"},
		{"SELECT id FROM t WHERE a NOT IN (b, 5) ORDER BY id", "[[0] [4]]"},
		{"SELECT id FROM t WHERE f > a ORDER BY id", "[[0] [1]]"},
		{"SELECT id FROM t WHERE a BETWEEN b - 1 AND f ORDER BY id", "[[0] [1]]"},
		{"SELECT id FROM t WHERE a * 2 = 4 ORDER BY id", "[[1]]"},
		{"SELECT id FROM t WHERE shipped < due ORDER BY id", "[[0] [3]]"},
		{"SELECT id FROM t WHERE date_trunc('day', shipped) = '2024-01-02' ORDER BY id", "[[2]]"},
		{"SELECT id FROM t WHERE date_trunc('day', shipped) >= DATE '2024-01-05' ORDER BY id", "[[3] [4]]"},
		{"SELECT id FROM t WHERE substring(phone FROM 1 FOR 2) IN ('13', '31') ORDER BY id", "[[0] [1] [2]]"},
		{"SELECT id FROM t WHERE substring(phone, 4) LIKE '5_5' ORDER BY id", "[[0] [1] [3]]"},
		{"SELECT id FROM t WHERE 1 < 2 AND id = 3", "[[3]]"},
		{"SELECT COUNT(*) FROM t WHERE a < b", "[[2]]"},
		{"SELECT substring(phone FROM 1 FOR 2) AS code, COUNT(*), SUM(a) FROM t WHERE substring(phone FROM 1 FOR 2) IN ('13', '31', '23') GROUP BY code ORDER BY code",
			"[[13 2 1] [23 1 -1] [31 1 2]]"},
		{"SELECT CASE WHEN shipped < due THEN 'early' ELSE 'late' END AS k, COUNT(*) FROM t GROUP BY k ORDER BY k", "[[early 2] [late 3]]"},
		{"SELECT SUM(CASE WHEN a < b THEN 1 ELSE 0 END) FROM t", "[[2]]"},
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

func TestSQL_ResidualErrors(t *testing.T) {
	t.Parallel()
	db := residualTable(t)
	for _, tt := range []struct{ query, want string }{
		{"SELECT id FROM t WHERE a < phone", "cannot compare a int64 value with a string value"},
		{"SELECT id FROM t WHERE shipped < a", "cannot compare a timestamp value with a int64 value"},
		{"SELECT id FROM t WHERE nope < a", "unknown column"},
		{"SELECT id FROM t WHERE date_trunc('day', shipped) = 'soon'", `cannot parse "soon" as a time`},
		{"SELECT id FROM t WHERE substring(phone, a) = '1'", "the start and length must be integer constants"},
		{"SELECT id FROM t WHERE substring(phone, 1, 2, 3) = '1'", "substring takes 2 or 3 arguments"},
		{"SELECT id FROM t WHERE substring(phone, 1, 4294967296) = '1'", "the length is outside [-4294967296, 4294967295]"},
		{"SELECT id FROM t WHERE substring(phone, 1, -4294967297) = '1'", "the length is outside"},
		{"SELECT id FROM t WHERE substring(phone, -4294967297) = '1'", "the start is outside [-4294967296, 4294967295]"},
		{"SELECT id FROM t WHERE substring(phone, 4294967296, 1) = '1'", "the start is outside"},
		{"SELECT id FROM t WHERE a % 0 > 1", "division by zero"},
	} {
		if _, err := db.SQL(context.Background(), tt.query); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want %q", tt.query, err, tt.want)
		}
	}
}

func TestDelete_ResidualFilter(t *testing.T) {
	t.Parallel()
	db := residualTable(t)
	ctx := context.Background()
	lt := plan.CompareScalar{Op: plan.OpLt, Args: []plan.Scalar{plan.ColRef{Name: "a"}, plan.ColRef{Name: "b"}}}
	n, err := db.Delete(ctx, lt)
	if err != nil || n != 2 {
		t.Fatalf("Delete = %d, %v; want 2", n, err)
	}
	res, err := db.SQL(ctx, "SELECT id FROM t ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(resultRows(res)); got != "[[1] [2] [3]]" {
		t.Errorf("after the delete: %s", got)
	}
}

// A predicate runs over only the rows the rest of an AND keeps, so it
// does not fail on the rows that AND drops, here those whose b is 0.
func TestSQL_ResidualSkipsDroppedRows(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{{Name: "id", Type: Int64}, {Name: "a", Type: Int64}, {Name: "b", Type: Int64}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for i, r := range [][3]int64{{0, 5, 0}, {1, 5, 1}, {2, 6, 4}, {3, 8, 4}, {4, 7, 0}} {
		if err := db.InsertRow(r[0], r[1], r[2]); err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tt := range []struct{ query, want string }{
		{"SELECT id FROM t WHERE b > 0 AND a % b = 0 ORDER BY id", "[[1] [3]]"},
		{"SELECT id FROM t WHERE b <> 0 AND (a % b = 2 OR id = 9) ORDER BY id", "[[2]]"},
		{"SELECT id FROM t WHERE NOT (b = 0 OR a % b <> 0) ORDER BY id", "[[1] [3]]"},
	} {
		res, err := db.SQL(context.Background(), tt.query)
		if err != nil {
			t.Fatalf("%s: %v", tt.query, err)
		}
		if got := fmt.Sprint(resultRows(res)); got != tt.want {
			t.Errorf("%s: got %s, want %s", tt.query, got, tt.want)
		}
	}
	if _, err := db.SQL(context.Background(), "SELECT id FROM t WHERE a % b = 0"); err == nil || !strings.Contains(err.Error(), "division by zero") {
		t.Errorf("without the guard: err = %v, want division by zero", err)
	}
}

// guardTable holds rows (id, a, b) whose b is 0 in some, so that a % b
// fails on exactly those rows.
func guardTable(t *testing.T, flush bool) *DB {
	t.Helper()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{{Name: "id", Type: Int64}, {Name: "a", Type: Int64}, {Name: "b", Type: Int64}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, r := range [][3]int64{{0, 5, 0}, {1, 5, 1}, {2, 6, 4}} {
		if err := db.InsertRow(r[0], r[1], r[2]); err != nil {
			t.Fatal(err)
		}
	}
	if flush {
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func expectRows(t *testing.T, db *DB, query, want string) {
	t.Helper()
	res, err := db.SQL(context.Background(), query)
	if err != nil {
		t.Errorf("%s: %v", query, err)
		return
	}
	if got := fmt.Sprint(resultRows(res)); got != want {
		t.Errorf("%s: got %s, want %s", query, got, want)
	}
}

// Predicates are not evaluated on deleted rows, on the rows an OR has
// decided already, nor, in a CASE, on rows the WHERE or an earlier WHEN
// took; the answers are DuckDB's.
func TestSQL_PredicatesSkipUndecidedRows(t *testing.T) {
	t.Parallel()
	for _, flush := range []bool{false, true} {
		db := guardTable(t, flush)
		expectRows(t, db, "SELECT id FROM t WHERE b = 0 OR a % b = 1 ORDER BY id", "[[0]]")
		expectRows(t, db, "SELECT SUM(CASE WHEN a % b = 0 THEN 1 ELSE 0 END) FROM t WHERE b <> 0", "[[1]]")
		expectRows(t, db, "SELECT SUM(CASE WHEN b = 0 THEN 0 WHEN a % b = 0 THEN 1 ELSE 2 END) FROM t", "[[3]]")
		expectRows(t, db, "SELECT CASE WHEN b = 0 THEN 'zero' WHEN a % b = 0 THEN 'even' ELSE 'odd' END AS k, COUNT(*) FROM t GROUP BY k ORDER BY k",
			"[[even 1] [odd 1] [zero 1]]")
		if _, err := db.Delete(context.Background(), Eq("b", int64(0))); err != nil {
			t.Fatal(err)
		}
		expectRows(t, db, "SELECT id FROM t WHERE a % b = 0 ORDER BY id", "[[1]]")
		expectRows(t, db, "SELECT COUNT(*) FROM t WHERE a % b = 0", "[[1]]")
		expectRows(t, db, "SELECT id FROM t WHERE id >= 0 AND a % b = 2 ORDER BY id", "[[2]]")
		expectRows(t, db, "SELECT id FROM t WHERE id IN (0, 2) AND a % b = 2 ORDER BY id", "[[2]]")
		expectRows(t, db, "SELECT id FROM t WHERE id = 2 OR a % b = 0 ORDER BY id", "[[1] [2]]")
	}
}

// Comparing strings skips null rows, whose codes a segment where the
// column is all null has no dictionary entries for.
func TestSQL_StringPredicatesOverNulls(t *testing.T) {
	t.Parallel()
	for _, padded := range []bool{false, true} {
		db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{{Name: "id", Type: Int64}, {Name: "s", Type: String, Nullable: true}, {Name: "u", Type: String, Nullable: true}}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		rows := [][]any{{int64(0), nil, "a"}, {int64(1), nil, "b"}}
		for _, r := range rows {
			if err := db.InsertRow(r...); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		more := [][]any{{int64(2), "a", "b"}, {int64(3), "c", "b"}, {int64(4), nil, "c"}, {int64(5), "b", nil}}
		for i := 0; padded && i < 5000; i++ {
			// Distinct strings make this segment's s and u plain.
			more = append(more, []any{int64(100 + i), fmt.Sprintf("x%05d", i), fmt.Sprintf("y%05d", i)})
		}
		for _, r := range more {
			if err := db.InsertRow(r...); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		for _, tt := range []struct{ query, want string }{
			{"SELECT id FROM t WHERE id < 100 AND s < u ORDER BY id", "[[2]]"},
			{"SELECT id FROM t WHERE id < 100 AND NOT (s < u) ORDER BY id", "[[3]]"},
			{"SELECT id FROM t WHERE id < 100 AND s = u ORDER BY id", ""},
			{"SELECT id FROM t WHERE id < 100 AND s IN (u, 'c') ORDER BY id", "[[3]]"},
			{"SELECT id FROM t WHERE id < 100 AND substring(s, 1) BETWEEN u AND 'zz' ORDER BY id", "[[3]]"},
		} {
			want := tt.want
			if want == "" {
				want = "[]"
			}
			expectRows(t, db, tt.query, want)
		}
	}
}

// A CASE's predicate WHENs read their column leaves once per block and
// their predicates per batch, over the rows no earlier WHEN took, across
// blocks, segments and deleted rows. The third WHEN divides by zero on
// rows that only the first WHEN takes.
func TestSQL_CaseConditionsAcrossBatches(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{{Name: "id", Type: Int64}, {Name: "a", Type: Int64}, {Name: "b", Type: Int64}, {Name: "s", Type: String}}},
		WithBlockRows(8192), WithSegmentRows(20_000), WithParallelism(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	const rows = 50_000
	for i := range rows {
		if err := db.InsertRow(int64(i), int64(i*7%13), int64(1+i%5), fmt.Sprintf("g%d", i%50)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Delete(context.Background(), Lt("id", int64(100))); err != nil {
		t.Fatal(err)
	}
	sums := map[string]int64{}
	var total int64
	for i := 100; i < rows; i++ {
		if i%3 == 0 {
			continue
		}
		a, b, s := int64(i*7%13), int64(1+i%5), fmt.Sprintf("g%d", i%50)
		var v int64
		switch {
		case b == 3 || a > 9:
			v = 0
		case s != "g7" && a%b == 0:
			v = 1
		case a%(b-1) == 1:
			v = 3
		default:
			v = 2
		}
		sums[s] += v
		total += v
	}
	const cases = "CASE WHEN b = 3 OR a > 9 THEN 0 WHEN s <> 'g7' AND a % b = 0 THEN 1 WHEN a % (b - 1) = 1 THEN 3 ELSE 2 END"
	expectRows(t, db, "SELECT SUM("+cases+") FROM t WHERE id % 3 <> 0", fmt.Sprintf("[[%d]]", total))
	res, err := db.SQL(context.Background(), "SELECT s, SUM("+cases+") FROM t WHERE id % 3 <> 0 GROUP BY s")
	if err != nil {
		t.Fatal(err)
	}
	got := resultRows(res)
	if len(got) != len(sums) {
		t.Fatalf("got %d groups, want %d", len(got), len(sums))
	}
	for _, r := range got {
		if want := sums[r[0].(string)]; r[1] != want {
			t.Errorf("group %v: got %v, want %d", r[0], r[1], want)
		}
	}
}

// BenchmarkCaseAfterWideWhen times a CASE whose predicate WHEN follows a
// WHEN that statistics cannot rule out: the CASE evaluates its column
// conditions once per block, not once per batch of rows.
func BenchmarkCaseAfterWideWhen(b *testing.B) {
	db, err := Create(b.TempDir(), &Schema{Version: 1, Columns: []Column{{Name: "id", Type: Int64}, {Name: "a", Type: Int64}, {Name: "b", Type: Int64}, {Name: "s", Type: String}}})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	const rows = 2_000_000
	batch := db.NewBatch()
	for start := 0; start < rows; start += 100_000 {
		batch.Reset()
		for i := start; i < start+100_000; i++ {
			batch.Column("id").Int64(int64(i))
			batch.Column("a").Int64(int64(i * 7 % 13))
			batch.Column("b").Int64(int64(1 + i%5))
			batch.Column("s").String(fmt.Sprintf("g%d", i%50))
		}
		if err := db.InsertBatch(batch); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}
	const cases = "CASE WHEN b = 3 OR a > 9 OR s = 'g7' THEN 0 WHEN a % b = 0 THEN 1 ELSE 2 END"
	for _, q := range []struct{ name, query string }{
		{"Sum", "SELECT SUM(" + cases + ") FROM t"},
		{"GroupBy", "SELECT s, SUM(" + cases + ") FROM t GROUP BY s"},
		{"ColumnsInPredicateWhen", "SELECT SUM(CASE WHEN b = 3 OR a > 9 THEN 0 WHEN s <> 'g7' AND a % b = 0 THEN 1 ELSE 2 END) FROM t"},
	} {
		b.Run(q.name, func(b *testing.B) {
			for b.Loop() {
				if _, err := db.SQL(context.Background(), q.query); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

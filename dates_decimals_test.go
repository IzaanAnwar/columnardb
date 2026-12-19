package columnardb

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestSQL_DatesAndDecimalConstants runs the TPC-H spec's forms of Q1's and
// Q6's filters: date constants, INTERVAL arithmetic on them, and decimal
// arithmetic that must fold exactly to keep the rows at l_discount = 0.07.
func TestSQL_DatesAndDecimalConstants(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{
		{Name: "l_shipdate", Type: Timestamp},
		{Name: "l_discount", Type: Float64},
		{Name: "l_extendedprice", Type: Float64},
		{Name: "l_quantity", Type: Float64},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	day := func(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) }
	rows := [][]any{
		{day(1994, 1, 1), 0.07, 100.0, 1.0},
		{day(1994, 6, 30), 0.05, 200.0, 23.0},
		{day(1994, 12, 31), 0.06, 400.0, 2.0},
		{day(1994, 3, 1), 0.08, 800.0, 3.0},
		{day(1994, 3, 1), 0.04, 1600.0, 4.0},
		{day(1994, 3, 1), 0.07, 3200.0, 24.0},
		{day(1995, 1, 1), 0.07, 6400.0, 5.0},
		{day(1998, 9, 2), 0.07, 12800.0, 6.0},
		{day(1998, 9, 3), 0.07, 25600.0, 7.0},
	}
	for _, r := range rows {
		if err := db.InsertRow(r...); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	tests := []struct{ query, want string }{
		{"SELECT sum(l_extendedprice * l_discount) FROM t WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' YEAR AND l_discount BETWEEN 0.06 - 0.01 AND 0.06 + 0.01 AND l_quantity < 24",
			"[[41]]"},
		{"SELECT count(*) FROM t WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '90' DAY (3)", "[[8]]"},
		{"SELECT count(*) FROM t WHERE l_shipdate <= CAST('1998-09-02' AS date)", "[[8]]"},
		{"SELECT count(*) FROM t WHERE l_discount = 0.06 + 0.01", "[[5]]"},
		{"SELECT max(l_discount) - (0.06 + 0.01) FROM t WHERE l_discount < 0.075", "[[0]]"},
	}
	for _, tt := range tests {
		res, err := db.SQL(context.Background(), tt.query)
		if err != nil {
			t.Errorf("%s: %v", tt.query, err)
			continue
		}
		if got := fmt.Sprint(resultRows(res)); got != tt.want {
			t.Errorf("%s:\n got %s\nwant %s", tt.query, got, tt.want)
		}
	}
}

func newDateStore(t *testing.T) *DB {
	t.Helper()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{
		{Name: "ts", Type: Timestamp},
		{Name: "x", Type: Float64},
		{Name: "n", Type: Int64},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for i, ts := range []string{"2020-01-31T00:00:00Z", "2020-02-29T23:59:59Z", "2020-03-01T00:00:00Z", "2020-02-29T00:00:00Z", "2021-02-28T12:00:00Z"} {
		at, err := time.Parse(time.RFC3339, ts)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.InsertRow(at, float64(i)+1.5, int64(i+1)); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

// Date constants work wherever a timestamp does: after aggregation, in
// CASE and in expressions evaluated per row. Answers are DuckDB's.
func TestSQL_DateConstantsOutsideFilters(t *testing.T) {
	t.Parallel()
	db := newDateStore(t)
	tests := []struct{ query, want, wantErr string }{
		{query: "SELECT DATE_TRUNC('day', ts) AS d, count(*) FROM t GROUP BY d HAVING d = DATE '2020-02-29'", want: "[[2020-02-29 00:00:00 +0000 UTC 2]]"},
		{query: "SELECT n, max(ts) FROM t GROUP BY n HAVING max(ts) > DATE '2020-02-29' ORDER BY n",
			want: "[[2 2020-02-29 23:59:59 +0000 UTC] [3 2020-03-01 00:00:00 +0000 UTC] [5 2021-02-28 12:00:00 +0000 UTC]]"},
		{query: "SELECT n, DATE '2020-01-01' FROM t GROUP BY n HAVING n < 3 ORDER BY n", want: "[[1 2020-01-01 00:00:00 +0000 UTC] [2 2020-01-01 00:00:00 +0000 UTC]]"},
		{query: "SELECT n, CASE WHEN n > 2 THEN DATE '2020-01-01' END FROM t GROUP BY n HAVING n BETWEEN 2 AND 3 ORDER BY n", want: "[[2 <nil>] [3 2020-01-01 00:00:00 +0000 UTC]]"},
		{query: "SELECT sum(CASE WHEN ts < DATE '2020-03-01' THEN x ELSE 0 END) FROM t", want: "[[8.5]]"},
		{query: "SELECT max(CASE WHEN n > 2 THEN DATE '2020-01-01' END) FROM t", want: "[[2020-01-01 00:00:00 +0000 UTC]]"},
		{query: "SELECT n, DATE '2020-01-01' - DATE '2019-01-01' FROM t GROUP BY n", wantErr: "cannot apply - to a timestamp value"},
		{query: "SELECT n, max(ts) - DATE '2020-01-01' FROM t GROUP BY n", wantErr: "cannot apply - to a timestamp value"},
		{query: "SELECT sum(DATE '2020-01-01' - ts) FROM t", wantErr: "cannot apply - to a timestamp value"},
	}
	runDateQueries(t, db, tests)
}

func runDateQueries(t *testing.T, db *DB, tests []struct{ query, want, wantErr string }) {
	t.Helper()
	for _, tt := range tests {
		res, err := db.SQL(context.Background(), tt.query)
		if tt.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("%s: err = %v, want %q", tt.query, err, tt.wantErr)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", tt.query, err)
			continue
		}
		if got := fmt.Sprint(resultRows(res)); got != tt.want {
			t.Errorf("%s:\n got %s\nwant %s", tt.query, got, tt.want)
		}
	}
}

// An INTERVAL whose amount or result date is out of range is an error, as
// in DuckDB, not a date wrapped around.
func TestSQL_IntervalOutOfRange(t *testing.T) {
	t.Parallel()
	db := newDateStore(t)
	runDateQueries(t, db, []struct{ query, want, wantErr string }{
		{query: "SELECT count(*) FROM t WHERE ts > DATE '2020-01-01' + INTERVAL '9223372036854775807' DAY", wantErr: "out of range"},
		{query: "SELECT count(*) FROM t WHERE ts > DATE '2020-01-01' + INTERVAL '99999999999' YEAR", wantErr: "out of range"},
		{query: "SELECT count(*) FROM t WHERE ts > DATE '2020-01-01' - INTERVAL '2020' YEAR", wantErr: "out of range"},
		{query: "SELECT count(*) FROM t WHERE ts > DATE '9999-12-31' + INTERVAL '1' DAY", wantErr: "out of range"},
		{query: "SELECT count(*) FROM t WHERE ts > DATE '2020-01-01' - INTERVAL '2019' YEAR", want: "[[5]]"},
		{query: "SELECT count(*) FROM t WHERE ts < DATE '2020-01-01' + INTERVAL '7979' YEAR", want: "[[5]]"},
	})
}

// A timestamp compared with a number is a type error, in scan filters, in
// expressions and after aggregation, rather than a comparison with epoch
// milliseconds.
func TestSQL_TimestampComparedWithNumber(t *testing.T) {
	t.Parallel()
	db := newDateStore(t)
	const want = "cannot compare"
	runDateQueries(t, db, []struct{ query, want, wantErr string }{
		{query: "SELECT count(*) FROM t WHERE ts > 1.0", wantErr: want},
		{query: "SELECT count(*) FROM t WHERE ts > 0.5 + 0.5", wantErr: want},
		{query: "SELECT count(*) FROM t WHERE ts = 1", wantErr: want},
		{query: "SELECT count(*) FROM t WHERE ts IN (1, 2)", wantErr: want},
		{query: "SELECT count(*) FROM t WHERE ts BETWEEN 0 AND 2", wantErr: want},
		{query: "SELECT sum(CASE WHEN ts > 1 THEN x ELSE 0 END) FROM t", wantErr: want},
		{query: "SELECT n, max(ts) FROM t GROUP BY n HAVING max(ts) > 1", wantErr: want},
		{query: "SELECT n, max(ts) FROM t GROUP BY n HAVING max(ts) > 1.5", wantErr: want},
		{query: "SELECT count(*) FROM t WHERE ts > '2020-02-29'", want: "[[3]]"},
		{query: "SELECT n, max(ts) FROM t GROUP BY n HAVING max(ts) > '2021-01-01'", want: "[[5 2021-02-28 12:00:00 +0000 UTC]]"},
	})
}

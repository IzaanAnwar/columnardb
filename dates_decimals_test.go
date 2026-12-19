package columnardb

import (
	"context"
	"fmt"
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

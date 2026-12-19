package columnardb

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

var timeFnSchema = &Schema{Version: 1, Columns: []Column{
	{Name: "k", Type: Int64},
	{Name: "t", Type: Timestamp, Nullable: true},
}}

// TestSQL_TimeFunctions checks EXTRACT and DATE_TRUNC inside aggregates,
// over aggregates and over group columns, around 1970, a leap day and a
// year without one.
func TestSQL_TimeFunctions(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), timeFnSchema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rows := [][]any{
		{int64(1), int64(946684799500)},   // 1999-12-31 23:59:59.5
		{int64(1), int64(951827696000)},   // 2000-02-29 12:34:56
		{int64(2), int64(-1)},             // 1969-12-31 23:59:59.999
		{int64(2), nil},                   //
		{int64(3), int64(-2203891200000)}, // 1900-03-01
	}
	for _, r := range rows {
		if err := db.InsertRow(r...); err != nil {
			t.Fatal(err)
		}
	}
	tests := []struct{ query, want, wantErr string }{
		{query: "SELECT MAX(extract(hour FROM t)), MIN(EXTRACT(YEAR FROM t)), COUNT(extract('minute' FROM t)) FROM t", want: "[[23 1900 4]]"},
		{query: "SELECT k, MIN(date_trunc('month', t)), MAX(DATE_TRUNC('MINUTE', t)) FROM t GROUP BY k ORDER BY k",
			want: "[[1 1999-12-01 00:00:00 +0000 UTC 2000-02-29 12:34:00 +0000 UTC] [2 1969-12-01 00:00:00 +0000 UTC 1969-12-31 23:59:00 +0000 UTC] [3 1900-03-01 00:00:00 +0000 UTC 1900-03-01 00:00:00 +0000 UTC]]"},
		{query: "SELECT k, extract(year FROM MAX(t)) AS y, date_trunc('day', MIN(t)) FROM t GROUP BY k ORDER BY y",
			want: "[[3 1900 1900-03-01 00:00:00 +0000 UTC] [2 1969 1969-12-31 00:00:00 +0000 UTC] [1 2000 1999-12-31 00:00:00 +0000 UTC]]"},
		{query: "SELECT t, extract(second FROM t), date_trunc('year', t) FROM t GROUP BY t ORDER BY t",
			want: "[[1900-03-01 00:00:00 +0000 UTC 0 1900-01-01 00:00:00 +0000 UTC] [1969-12-31 23:59:59.999 +0000 UTC 59 1969-01-01 00:00:00 +0000 UTC] [1999-12-31 23:59:59.5 +0000 UTC 59 1999-01-01 00:00:00 +0000 UTC] [2000-02-29 12:34:56 +0000 UTC 56 2000-01-01 00:00:00 +0000 UTC] [<nil> <nil> <nil>]]"},
		{query: "SELECT k, extract(minute FROM NULL), date_trunc('day', NULL) FROM t GROUP BY k ORDER BY k", want: "[[1 <nil> <nil>] [2 <nil> <nil>] [3 <nil> <nil>]]"},
		{query: "SELECT MAX(extract(week FROM t)) FROM t", wantErr: `extract("week") is not supported yet`},
		{query: "SELECT MAX(extract(minute FROM k)) FROM t", wantErr: "extract needs a timestamp"},
		{query: "SELECT SUM(date_trunc('day', t)) FROM t", wantErr: "cannot sum timestamp"},
		{query: "SELECT k, date_trunc(1, MAX(t)) FROM t GROUP BY k", wantErr: "the unit must be a string constant"},
		{query: "SELECT k, date_trunc('minute') FROM t GROUP BY k", wantErr: "date_trunc takes 2 arguments"},
		{query: "SELECT k, extract(hour FROM k) FROM t GROUP BY k", wantErr: "needs a timestamp"},
		{query: "SELECT k, extract(hour t) FROM t GROUP BY k", wantErr: "expected FROM"},
	}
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

package columnardb

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
)

func TestSQL_Expressions(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{1.0, int64(7)}, []any{2.0, int64(5)}, []any{2.0, int64(1)}, []any{nil, int64(-4)}, []any{3.5, nil})
	tests := []struct {
		query   string
		names   string
		want    string
		wantErr string
	}{
		// ClickBench Q35 and Q36: keys computed from other keys or constant.
		{query: "SELECT 1, f, COUNT(*) AS c FROM t GROUP BY 1, f ORDER BY c DESC, f", names: "[1 f c]", want: "[[1 2 2] [1 <nil> 1] [1 1 1] [1 3.5 1]]"},
		{query: "SELECT i, i - 1, i - 2, COUNT(*) AS c FROM t GROUP BY i, i - 1, i - 2 ORDER BY i", names: "[i (i - 1) (i - 2) c]", want: "[[<nil> <nil> <nil> 1] [-4 -5 -6 1] [1 0 -1 1] [5 4 3 1] [7 6 5 1]]"},
		{query: "SELECT i - 1 AS k, COUNT(*) FROM t WHERE i > 1 GROUP BY i, k ORDER BY 1 DESC", want: "[[6 1] [4 1]]"},
		{query: "SELECT f * 2 AS d, SUM(i) / COUNT(*) AS m, SUM(i) - MIN(i) FROM t GROUP BY f ORDER BY d", want: "[[<nil> -4 0] [2 7 0] [4 3 5] [7 <nil> <nil>]]"},
		{query: "SELECT -i, i + 0.5, i % 3, i / 2 FROM t WHERE i = -4 OR i = 7 GROUP BY i ORDER BY i", want: "[[4 -3.5 -1 -2] [-7 7.5 1 3.5]]"},
		{query: "SELECT SUM(i) * 2 + 1, 2.5, 'x', TRUE, NULL FROM t", names: "[((sum(i) * 2) + 1) 2.5 'x' TRUE NULL]", want: "[[19 2.5 x true <nil>]]"},
		{query: "SELECT SUM(i) / (MIN(i) - MIN(i)), -SUM(i) / (MIN(i) - MIN(i)), (COUNT(i) - COUNT(i)) / (MIN(i) - MIN(i)) FROM t", want: "[[+Inf -Inf NaN]]"},
		// GROUP BY of constants only: one group of all rows, none of none.
		{query: "SELECT 1, COUNT(*) FROM t GROUP BY 1", want: "[[1 5]]"},
		{query: "SELECT 1, COUNT(*) FROM t WHERE i > 100 GROUP BY 1", want: "[]"},
		{query: "SELECT 'a' FROM t WHERE i > 100 GROUP BY 1", want: "[]"},
		{query: "SELECT COUNT(*) FROM t WHERE i > 100", want: "[[0]]"},
		// HAVING, with and without GROUP BY, by aggregate, alias or key.
		{query: "SELECT COUNT(*) FROM t HAVING COUNT(*) > 4", want: "[[5]]"},
		{query: "SELECT COUNT(*) FROM t HAVING COUNT(*) > 5", want: "[]"},
		{query: "SELECT 1 FROM t HAVING MIN(i) < 0", want: "[[1]]"},
		{query: "SELECT f, COUNT(*) AS c FROM t GROUP BY f HAVING c > 1", want: "[[2 2]]"},
		{query: "SELECT f, COUNT(*) AS c FROM t GROUP BY f HAVING c > 0 --1\nORDER BY f", want: "[[<nil> 1] [1 1] [2 2] [3.5 1]]"},
		{query: "SELECT f, COUNT(*) AS c FROM t GROUP BY f HAVING c > 0 -- x\rAND c > 1", want: "[[2 2]]"},
		{query: "SELECT f FROM t GROUP BY f HAVING SUM(i) >= 6 AND NOT f IS NULL ORDER BY f", want: "[[1] [2]]"},
		{query: "SELECT f FROM t GROUP BY f HAVING f > 1.5 OR MAX(i) IS NULL ORDER BY 1", want: "[[2] [3.5]]"},
		{query: "SELECT f FROM t GROUP BY f HAVING MAX(i) BETWEEN 0 AND 6 OR f IN (1, 3.5) ORDER BY 1", want: "[[1] [2] [3.5]]"},
		{query: "SELECT f FROM t GROUP BY f HAVING SUM(i) - 1 > MIN(i) * 2 ORDER BY 1", want: "[[<nil>] [2]]"},
		// HAVING drops the group whose SELECT item would divide by zero.
		{query: "SELECT f, COUNT(*) % (MAX(i) - 7) FROM t GROUP BY f HAVING MAX(i) <> 7 ORDER BY f", want: "[[<nil> 1] [2 0]]"},
		{query: "SELECT f, COUNT(*) % (MAX(i) - 7) FROM t GROUP BY f", wantErr: "division by zero in (count(*) % (max(i) - 7))"},
		{query: "SELECT i * 9223372036854775807 FROM t GROUP BY i", wantErr: "(i * 9223372036854775807) overflows int64"},
		{query: "SELECT i FROM t GROUP BY i HAVING i * 9223372036854775807 > 0", wantErr: "overflows int64"},
		{query: "SELECT i FROM t GROUP BY i HAVING i = 'x'", wantErr: "cannot compare"},
		// Aggregates of expressions next to COUNT(DISTINCT), in HAVING, in
		// ORDER BY and inside other expressions.
		{query: "SELECT f, SUM(i + 1), COUNT(DISTINCT i) FROM t GROUP BY f ORDER BY f", want: "[[<nil> -3 1] [1 8 1] [2 8 2] [3.5 <nil> 0]]"},
		{query: "SELECT f FROM t GROUP BY f HAVING SUM(i - 1) > 5 ORDER BY f", want: "[[1]]"},
		{query: "SELECT f, MAX(10 - i) AS m FROM t GROUP BY f ORDER BY m DESC", want: "[[<nil> 14] [2 9] [1 3] [3.5 <nil>]]"},
		{query: "SELECT SUM(i + 1) + COUNT(i * 2), AVG(f * 2), MIN(-i) FROM t", names: "[(sum((i + 1)) + count((i * 2))) avg((f * 2)) min((-i))]", want: "[[17 4.25 -7]]"},
		// Keys computed from columns not grouped by themselves are hashed.
		{query: "SELECT i % 2, COUNT(*) FROM t GROUP BY i % 2 ORDER BY 1", names: "[(i % 2) count(*)]", want: "[[<nil> 1] [0 1] [1 3]]"},
		{query: "SELECT f * 2 AS d, COUNT(*) FROM t GROUP BY d HAVING COUNT(*) > 1 OR d > 5 ORDER BY d DESC", want: "[[7 1] [4 2]]"},
		{query: "SELECT i % 2, COUNT(*) FROM t GROUP BY i % 2, length(i)", wantErr: "length(i): length needs a string, not a int64 value"},
		{query: "SELECT strlen(i) FROM t GROUP BY i", wantErr: "strlen(i): strlen needs a string, not a int64 value"},
		{query: "SELECT upper(i) FROM t GROUP BY i", wantErr: "function upper is not supported yet"},
		{query: "SELECT nope + 1 FROM t GROUP BY nope", wantErr: "unknown column"},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			t.Parallel()
			res, err := db.SQL(context.Background(), tt.query)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			rows := resultRows(res)
			if rows == nil {
				rows = [][]any{}
			}
			if got := fmt.Sprint(rows); got != tt.want {
				t.Fatalf("rows = %s, want %s", got, tt.want)
			}
			if tt.names != "" {
				var names []string
				for _, c := range res.Columns {
					names = append(names, c.Name)
				}
				if got := fmt.Sprint(names); got != tt.names {
					t.Fatalf("names = %s, want %s", got, tt.names)
				}
			}
		})
	}
}

func TestParseFilter_NegativeLiterals(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{-1.5, int64(math.MinInt64)}, []any{2.0, int64(-1)}, []any{-0.5, int64(3)})
	for text, want := range map[string]int64{
		"i > -2":                    2,
		"i >= -9223372036854775808": 3,
		"i = -9223372036854775808":  1,
		"f < -1":                    1,
		"f BETWEEN -1.5 AND -0.5":   2,
		"i IN (-1, 3)":              2,
		"-1 = i":                    1,
	} {
		e, err := ParseFilter(text)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		if got := countRows(t, db, e); got != want {
			t.Errorf("%s: %d rows, want %d", text, got, want)
		}
	}
}

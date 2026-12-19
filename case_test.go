package columnardb

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func TestSQL_CaseEdges(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{
		{Name: "id", Type: Int64}, {Name: "i", Type: Int64, Nullable: true}, {Name: "s", Type: String, Nullable: true},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rows := [][]any{{int64(0), int64(5), "a"}, {int64(1), nil, "b"}, {int64(2), int64(-3), nil}, {int64(3), int64(5), "a"}, {int64(4), int64(0), ""}}
	for _, r := range rows {
		if err := db.InsertRow(r...); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	tests := []struct{ query, want string }{
		// No ELSE gives NULL, and a NULL condition is not true.
		{"SELECT id, CASE WHEN i > 0 THEN 'pos' END AS c FROM t GROUP BY id, c ORDER BY id",
			"[[0 pos] [1 <nil>] [2 <nil>] [3 pos] [4 <nil>]]"},
		{"SELECT CASE WHEN i > 0 THEN 'pos' WHEN NOT (i > 0) THEN 'not' ELSE 'null' END AS c, COUNT(*) FROM t GROUP BY c ORDER BY c",
			"[[not 2] [null 1] [pos 2]]"},
		{"SELECT CASE WHEN s = 'a' THEN i ELSE 0.5 END AS c, COUNT(*) FROM t GROUP BY c ORDER BY c",
			"[[0.5 3] [5 2]]"},
		{"SELECT CASE WHEN i > 0 THEN NULL END AS c, COUNT(*) FROM t GROUP BY c", "[[<nil> 5]]"},
		{"SELECT SUM(CASE WHEN s IS NULL THEN 100 ELSE i END), COUNT(CASE WHEN i > 0 THEN 1 END), SUM(CASE WHEN i > 0 THEN 1 ELSE 2 END) FROM t", "[[110 2 8]]"},
		// After aggregation, over groups.
		{"SELECT s, CASE WHEN COUNT(*) > 1 THEN 'many' ELSE 'one' END AS n FROM t GROUP BY s ORDER BY s",
			"[[<nil> one] [ one] [a many] [b one]]"},
		{"SELECT s, COUNT(*) FROM t GROUP BY s HAVING CASE WHEN s = 'a' THEN 0 ELSE COUNT(*) END > 0 ORDER BY s",
			"[[<nil> 1] [ 1] [b 1]]"},
		{"SELECT i, CASE WHEN i > 0 THEN i * 2 END AS d FROM t GROUP BY i ORDER BY d DESC, i", "[[5 10] [<nil> <nil>] [-3 <nil>] [0 <nil>]]"},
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
	res, err := db.SQL(context.Background(), "SELECT CASE WHEN s = 'a' AND i BETWEEN 1 AND 9 THEN s ELSE '' END, COUNT(*) FROM t GROUP BY 1")
	if err != nil {
		t.Fatal(err)
	}
	if name := res.Columns[0].Name; name != "CASE WHEN ((s = 'a') AND (i BETWEEN 1 AND 9)) THEN s ELSE '' END" {
		t.Errorf("output name %q", name)
	}
}

func TestSQL_CaseErrors(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{{Name: "i", Type: Int64}, {Name: "s", Type: String}, {Name: "b", Type: Bool}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	tests := []struct{ query, want string }{
		{"SELECT CASE WHEN i > 0 THEN 1 ELSE 'a' END AS k FROM t GROUP BY k", "the branches of a CASE must have one type, not int64 and string"},
		{"SELECT s, CASE WHEN COUNT(*) > 0 THEN s ELSE 1 END FROM t GROUP BY s", "the branches of a CASE must have one type, not string and int64"},
		{"SELECT CASE WHEN i > 0 THEN b END AS k FROM t GROUP BY k", "a CASE of bool values is not supported yet"},
		{"SELECT CASE WHEN i > i THEN 1 END AS k FROM t GROUP BY k", "a filter compares a column with constants"},
		{"SELECT CASE WHEN nope = 1 THEN 1 END AS k FROM t GROUP BY k", "unknown column"},
		{"SELECT MIN(CASE WHEN i > 0 THEN s END) FROM t", "an aggregate of a string expression"},
	}
	for _, tt := range tests {
		if _, err := db.SQL(context.Background(), tt.query); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want %q", tt.query, err, tt.want)
		}
	}
}

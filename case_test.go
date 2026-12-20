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
			"[[ one] [a many] [b one] [<nil> one]]"},
		{"SELECT s, COUNT(*) FROM t GROUP BY s HAVING CASE WHEN s = 'a' THEN 0 ELSE COUNT(*) END > 0 ORDER BY s",
			"[[ 1] [b 1] [<nil> 1]]"},
		{"SELECT i, CASE WHEN i > 0 THEN i * 2 END AS d FROM t GROUP BY i ORDER BY d DESC, i", "[[5 10] [-3 <nil>] [0 <nil>] [<nil> <nil>]]"},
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
		{"SELECT CASE WHEN i > s THEN 1 END AS k FROM t GROUP BY k", "cannot compare a int64 value with a string value"},
		{"SELECT CASE WHEN nope = 1 THEN 1 END AS k FROM t GROUP BY k", "unknown column"},
		{"SELECT MIN(CASE WHEN i > 0 THEN s END) FROM t", "an aggregate of a string expression"},
	}
	for _, tt := range tests {
		if _, err := db.SQL(context.Background(), tt.query); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want %q", tt.query, err, tt.want)
		}
	}
}

// A CASE evaluates a branch, and AND and OR a later term, only for the
// groups that use it, so an error elsewhere does not fail the query.
func TestSQL_CaseBranchesOnlyForChosenGroups(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{
		{Name: "id", Type: Int64}, {Name: "g", Type: Int64, Nullable: true}, {Name: "s", Type: String},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for r := range int64(500) {
		var g any = r % 3
		if r%7 == 0 {
			g = nil
		}
		if err := db.InsertRow(r, g, fmt.Sprintf("s%d", r%5)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	// The answers are DuckDB's.
	tests := []struct{ query, want string }{
		{"SELECT g, CASE WHEN g = 0 THEN 0 ELSE 7 % g END AS k, COUNT(*) FROM t GROUP BY g, k ORDER BY g",
			"[[0 0 143] [1 0 143] [2 1 142] [<nil> <nil> 72]]"},
		{"SELECT g, CASE WHEN g = 0 THEN 0 ELSE 7 % g END AS k FROM t GROUP BY g ORDER BY g",
			"[[0 0] [1 0] [2 1] [<nil> <nil>]]"},
		{"SELECT CASE WHEN g = 0 THEN 0 ELSE 7 % g END AS k, COUNT(*) FROM t GROUP BY k ORDER BY k",
			"[[0 286] [1 142] [<nil> 72]]"},
		{"SELECT g, CASE WHEN MAX(id) < 1000 THEN 0 ELSE MAX(id) * 9223372036854775807 END FROM t GROUP BY g ORDER BY g",
			"[[0 0] [1 0] [2 0] [<nil> 0]]"},
		{"SELECT g, COUNT(*) FROM t GROUP BY g HAVING CASE WHEN MAX(id) < 1000 THEN 1 ELSE MAX(id) * 9223372036854775807 END > 0 ORDER BY g",
			"[[0 143] [1 143] [2 142] [<nil> 72]]"},
		{"SELECT g, CASE WHEN g IS NULL THEN -1 ELSE CASE WHEN g = 0 THEN 0 ELSE 7 % g END END AS k FROM t GROUP BY g ORDER BY g",
			"[[0 0] [1 0] [2 1] [<nil> -1]]"},
		{"SELECT g, CASE WHEN g = 0 THEN 0 WHEN 7 % g > 1 THEN 1 END AS k FROM t GROUP BY g ORDER BY g",
			"[[0 0] [1 <nil>] [2 <nil>] [<nil> <nil>]]"},
		{"SELECT g, SUM(CASE WHEN g = 0 THEN 0 ELSE 7 % g END) FROM t GROUP BY g ORDER BY g",
			"[[0 0] [1 0] [2 142] [<nil> <nil>]]"},
		{"SELECT g, COUNT(*) FROM t GROUP BY g HAVING g <> 0 AND 7 % g > 0 ORDER BY g", "[[2 142]]"},
		{"SELECT g, COUNT(*) FROM t GROUP BY g HAVING g = 0 OR 7 % g > 0 ORDER BY g", "[[0 143] [2 142]]"},
		{"SELECT g, COUNT(*) FROM t GROUP BY g HAVING g IS NULL OR (g <> 0 AND 7 % g = 0) ORDER BY g", "[[1 143] [<nil> 72]]"},
		// Constants fold only where that does not fail.
		{"SELECT CASE WHEN g = 5 THEN 7 % 0 ELSE 1 END AS k, COUNT(*) FROM t GROUP BY k", "[[1 500]]"},
		{"SELECT CASE WHEN g = 5 THEN 9223372036854775807 + 1 ELSE g END AS k, COUNT(*) FROM t GROUP BY k ORDER BY k",
			"[[0 143] [1 143] [2 142] [<nil> 72]]"},
		{"SELECT SUM(CASE WHEN g = 5 THEN 7 % 0 ELSE g END), SUM(id + 7 % 0) FROM t WHERE id > 1000", "[[<nil> <nil>]]"},
		{"SELECT SUM(CASE WHEN g = 5 THEN 7 % 0 ELSE g END) FROM t", "[[427]]"},
		{"SELECT g, CASE WHEN g = 5 THEN 7 % 0 ELSE 1 END AS k FROM t GROUP BY g ORDER BY g", "[[0 1] [1 1] [2 1] [<nil> 1]]"},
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
	// Types are checked before any group is evaluated, whatever the data.
	for _, tt := range []struct{ query, want string }{
		{"SELECT g, CASE WHEN COUNT(*) > 100000 THEN length(MAX(id)) ELSE 0 END FROM t GROUP BY g", "length needs a string, not a int64 value"},
		{"SELECT g, CASE WHEN COUNT(*) > 1 THEN length(MAX(id)) ELSE 0 END FROM t GROUP BY g", "length needs a string, not a int64 value"},
		{"SELECT g, CASE WHEN COUNT(*) > 100000 THEN date_trunc('day', MAX(id)) END FROM t GROUP BY g", "needs a timestamp, not a int64 value"},
		{"SELECT g, COUNT(*) FROM t GROUP BY g HAVING g = 5 AND length(g) > 0", "length needs a string, not a int64 value"},
		{"SELECT g, COUNT(*) FROM t GROUP BY g HAVING g >= 0 OR length(g) > 0", "length needs a string, not a int64 value"},
		{"SELECT g, COUNT(*) FROM t WHERE id > 1000 GROUP BY g HAVING MAX(id) = 'a'", "cannot compare a int64 value with a string value"},
		{"SELECT g, CASE WHEN COUNT(*) > 100000 THEN MAX(id) ELSE 'a' END FROM t WHERE id > 1000 GROUP BY g", "the branches of a CASE must have one type"},
		{"SELECT g, regexp_replace(CASE WHEN COUNT(*) > 100000 THEN 'a' END, '(', '') FROM t GROUP BY g", "invalid pattern"},
	} {
		if _, err := db.SQL(context.Background(), tt.query); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want %q", tt.query, err, tt.want)
		}
	}
	// What is NULL whatever the data, as a NULL literal or an operation of
	// one, fits any function and operation, the same after aggregation as
	// in the scan.
	for _, tt := range []struct{ query, want string }{
		{"SELECT g, length(NULL), date_trunc('day', NULL + 1), length(CASE WHEN COUNT(*) > 0 THEN NULL END) FROM t GROUP BY g",
			"[[<nil> <nil> <nil>] [<nil> <nil> <nil>] [<nil> <nil> <nil>] [<nil> <nil> <nil>]]"},
		{"SELECT MAX(date_trunc('day', regexp_replace(s, NULL, 'x'))) FROM t", "[[<nil>]]"},
		{"SELECT g, date_trunc('day', regexp_replace(MAX(s), NULL, 'x')) FROM t GROUP BY g", "[[<nil>] [<nil>] [<nil>] [<nil>]]"},
		{"SELECT g, extract(year FROM regexp_replace(MAX(s), 'a', NULL)) FROM t GROUP BY g", "[[<nil>] [<nil>] [<nil>] [<nil>]]"},
		{"SELECT g, CASE WHEN COUNT(*) > 100000 THEN extract(year FROM regexp_replace(MAX(s), 'a', NULL)) END FROM t GROUP BY g",
			"[[<nil>] [<nil>] [<nil>] [<nil>]]"},
		{"SELECT SUM(length(CASE WHEN id > 0 THEN length(NULL) ELSE 'a' END)) FROM t", "[[1]]"},
		{"SELECT g, length(CASE WHEN COUNT(*) > 0 THEN length(NULL) ELSE MAX(s) END) FROM t GROUP BY g", "[[<nil>] [<nil>] [<nil>] [<nil>]]"},
		{"SELECT SUM(id + (date_trunc('day', NULL) + 1)) FROM t", "[[<nil>]]"},
		{"SELECT g, MAX(id) + (date_trunc('day', NULL) + 1) FROM t GROUP BY g", "[[<nil>] [<nil>] [<nil>] [<nil>]]"},
	} {
		res, err := db.SQL(context.Background(), tt.query)
		if err != nil {
			t.Errorf("%s: %v", tt.query, err)
			continue
		}
		// The group key, when there is one, comes first: drop it.
		rows := resultRows(res)
		if strings.Contains(tt.query, "GROUP BY") {
			for i, r := range rows {
				rows[i] = r[1:]
			}
		}
		if got := fmt.Sprint(rows); got != tt.want {
			t.Errorf("%s:\n got %s\nwant %s", tt.query, got, tt.want)
		}
	}
	// A value that is used still fails.
	for _, q := range []string{
		"SELECT g, CASE WHEN g = 1 THEN 0 ELSE 7 % g END AS k FROM t GROUP BY g",
		"SELECT CASE WHEN g = 1 THEN 7 % 0 ELSE 1 END AS k, COUNT(*) FROM t GROUP BY k",
		"SELECT SUM(id + 7 % 0) FROM t",
	} {
		if _, err := db.SQL(context.Background(), q); err == nil || !strings.Contains(err.Error(), "division by zero") {
			t.Errorf("%s: err = %v, want division by zero", q, err)
		}
	}
}

// Segments written with different block sizes share a worker's scratch,
// so whatever it keeps across segments must fit each one's blocks.
func TestSQL_ExpressionsOverMixedBlockSizes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	sch := &Schema{Version: 1, Columns: []Column{{Name: "id", Type: Int64}, {Name: "g", Type: Int64}, {Name: "s", Type: String}}}
	type row struct {
		id, g int64
		s     string
	}
	var rows []row
	// Small blocks, then large ones, then small again.
	phases := []struct{ blockRows, n int }{{64, 500}, {4096, 8500}, {64, 700}}
	for i, ph := range phases {
		var db *DB
		var err error
		if i == 0 {
			db, err = Create(dir, sch, WithBlockRows(ph.blockRows), WithParallelism(1))
		} else {
			db, err = Open(dir, WithBlockRows(ph.blockRows), WithParallelism(1))
		}
		if err != nil {
			t.Fatal(err)
		}
		for range ph.n {
			r := int64(len(rows))
			rw := row{r, r % 3, fmt.Sprintf("u%d", r%101)}
			rows = append(rows, rw)
			if err := db.InsertRow(rw.id, rw.g, rw.s); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	db, err := Open(dir, WithParallelism(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ones, byKey, byLen := 0, map[string]int{}, map[int]int{}
	sums, lens, counts := [3]int64{}, [3]int64{}, [3]int64{}
	for _, r := range rows {
		k := "other"
		if r.g == 1 {
			ones++
			k = "one"
		}
		byKey[k]++
		byLen[len(strings.ReplaceAll(r.s, "u", "xx"))]++
		sums[r.g] += r.id*2 + r.g
		lens[r.g] += int64(len(r.s))
		counts[r.g]++
	}
	var groups []string
	for g := range 3 {
		groups = append(groups, fmt.Sprintf("[%d %d %v]", g, sums[g], float64(lens[g])/float64(counts[g])))
	}
	tests := []struct{ query, want string }{
		{"SELECT SUM(CASE WHEN g = 1 THEN 1 ELSE 0 END) FROM t", fmt.Sprintf("[[%d]]", ones)},
		{"SELECT CASE WHEN g = 1 THEN 'one' ELSE 'other' END AS k, COUNT(*) FROM t GROUP BY k ORDER BY k",
			fmt.Sprintf("[[one %d] [other %d]]", byKey["one"], byKey["other"])},
		{"SELECT length(regexp_replace(s, 'u', 'xx')) AS k, COUNT(*) FROM t GROUP BY k ORDER BY k",
			fmt.Sprintf("[[3 %d] [4 %d] [5 %d]]", byLen[3], byLen[4], byLen[5])},
		{"SELECT g, SUM(id * 2 + g), AVG(strlen(s)) FROM t GROUP BY g ORDER BY g", "[" + strings.Join(groups, " ") + "]"},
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

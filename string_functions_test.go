package columnardb

import (
	"context"
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// String functions must give what evaluating them row by row gives, as
// group keys, inside aggregates and after aggregation, over dictionary
// and plain strings alike.

var stringFnSchema = &Schema{Version: 1, Columns: []Column{
	{Name: "id", Type: Int64},
	{Name: "g", Type: Int64},
	{Name: "u", Type: String, Nullable: true},
	{Name: "p", Type: String, Nullable: true},
}}

var stringFnURLs = []string{
	"", "http://example.com/a", "https://www.example.com/b/c", "http://yandex.ru/", "http://yandex.ru/search?q=1",
	"https://www.Yandex.ru/x", "ftp://other/", "héllo wörld", "日本語/テキスト", "a\nb", "\xff\xfea", "a\x80b/", "AbAbab",
	"http://www.dollar.com/$1", `http://back\slash.org/x`,
}

// stringFnRow gives u one of a few strings, so that it has a dictionary,
// and p a string of its own per row, so that segments of more than 4096
// rows store it plain.
func stringFnRow(rng *rand.Rand, id int64) map[string]any {
	maybe := func(v any) any {
		if rng.IntN(12) == 0 {
			return nil
		}
		return v
	}
	p := fmt.Sprintf("%s-%d-%x", stringFnURLs[rng.IntN(len(stringFnURLs))], id, rng.Uint32())
	return map[string]any{"id": id, "g": id % 3, "u": maybe(stringFnURLs[rng.IntN(len(stringFnURLs))]), "p": maybe(p)}
}

func loadStringFnDB(t *testing.T, parallelism int) (*DB, []map[string]any) {
	t.Helper()
	db, err := Create(t.TempDir(), stringFnSchema, WithBlockRows(1024), WithSegmentRows(6000), WithParallelism(parallelism))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	rng := rand.New(rand.NewPCG(3, 21))
	var rows []map[string]any
	for id := int64(0); id < 14_000; id += 1000 {
		batch := make([]map[string]any, 1000)
		for i := range batch {
			batch[i] = stringFnRow(rng, id+int64(i))
		}
		if err := db.Insert(batch...); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, batch...)
	}
	if _, err := db.Delete(context.Background(), Between("id", 500, 520)); err != nil {
		t.Fatal(err)
	}
	st, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range st.Columns {
		if c.Name == "p" && c.Encodings["plain"] == 0 || c.Name == "u" && c.Encodings["plain"] != 0 {
			t.Fatalf("column %s is stored %v: p must have plain blocks, u none", c.Name, c.Encodings)
		}
	}
	return db, slices.DeleteFunc(rows, func(r map[string]any) bool { id := r["id"].(int64); return id >= 500 && id <= 520 })
}

func TestSQL_StringFunctionsMatchRowByRow(t *testing.T) {
	t.Parallel()
	keySets := [][]string{
		{`regexp_replace(u, '^https?://(?:www\.)?([^/]+)/.*$', '\1')`},
		{`regexp_replace(p, '^https?://(?:www\.)?([^/]+)/.*$', '\1')`},
		{"strlen(u)"}, {"length(u)"}, {"strlen(p)"}, {"length(p)"},
		{"g", "regexp_replace(u, '[aeiou]', '', 'g')"},
		{"regexp_replace(u, 'o', '[\\0]')", "g"},
		{"regexp_replace(regexp_replace(u, 'a', 'b', 'gi'), '^h', 'H')"},
		{"length(regexp_replace(u, '.', 'xy', 'g'))"},
		{"regexp_replace(u, 'zzz', 'q')"},
		{"regexp_replace(u, '', '-', 'g')"},
		{"regexp_replace(u, '/', '$1\\\\')"},
		{"u", "strlen(u)", "length(regexp_replace(u, 'l', ''))"},
		{"regexp_replace(u, '.*', NULL)"},
		{"regexp_replace(p, '[0-9]+', '#', 'g')", "length(u)"},
		{"CASE WHEN g = 1 THEN p ELSE u END"},
		{"CASE WHEN u = 'AbAbab' THEN regexp_replace(u, 'b', 'X', 'g') WHEN g = 2 THEN regexp_replace(p, '-.*', '') END"},
		{"g", "CASE WHEN u LIKE 'http%' THEN strlen(u) ELSE length(p) END"},
	}
	aggs := "COUNT(*), SUM(id), AVG(strlen(u)), MAX(length(p)), SUM(strlen(p) + 1), SUM(CASE WHEN g = 1 THEN strlen(p) ELSE length(u) END)"
	filters := []string{"", "WHERE id < 3000", "WHERE g = 1", "WHERE id < 0", "WHERE u = 'AbAbab'", "WHERE id >= 12000"}
	for _, parallelism := range []int{1, 4} {
		t.Run(fmt.Sprintf("parallelism %d", parallelism), func(t *testing.T) {
			t.Parallel()
			db, rows := loadStringFnDB(t, parallelism)
			for _, where := range filters {
				for _, keys := range keySets {
					items := strings.Join(keys, ", ")
					checkStringFnQuery(t, db, rows, "SELECT "+items+", "+aggs+" FROM t "+where+" GROUP BY "+items)
				}
				checkStringFnQuery(t, db, rows, "SELECT "+aggs+", MIN(strlen(u)), SUM(length(regexp_replace(p, 'a', 'bb', 'g'))), COUNT(length(u)) FROM t "+where)
				checkStringFnQuery(t, db, rows, "SELECT u, length(u), regexp_replace(u, 'h', 'J') AS r, COUNT(*) FROM t "+where+" GROUP BY u HAVING strlen(u) > 5")
			}
		})
	}
}

// checkStringFnQuery runs an aggregate query and compares its rows, in
// any order, with the same computed row by row.
func checkStringFnQuery(t *testing.T, db *DB, rows []map[string]any, query string) {
	t.Helper()
	q := parseQuery(t, query)
	want, err := bruteQuery(q, rows)
	if err != nil {
		t.Fatalf("%s: brute force: %v", query, err)
	}
	res, err := db.SQL(context.Background(), query)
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
	slices.Sort(g)
	slices.Sort(w)
	if !slices.Equal(g, w) {
		t.Fatalf("%s:\n got %d rows %q\nwant %d rows %q", query, len(g), g[:min(len(g), 6)], len(w), w[:min(len(w), 6)])
	}
}

// bruteQuery groups the rows q selects by its group-by entries, computes
// its aggregates per group, keeps the groups its HAVING holds for, and
// evaluates its SELECT list.
func bruteQuery(q plan.Query, rows []map[string]any) ([][]any, error) {
	o := &oracle{}
	type group struct {
		key  []any
		rows []map[string]any
	}
	var groups []*group
	index := map[string]*group{}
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
		if index[k] == nil {
			index[k] = &group{key: key}
			groups = append(groups, index[k])
		}
		index[k].rows = append(index[k].rows, r)
	}
	if len(q.GroupBy) == 0 && len(groups) == 0 {
		groups = []*group{{}}
	}
	var out [][]any
	for _, g := range groups {
		env := map[string]any{}
		for i, k := range q.GroupBy {
			env[plan.Key(k)] = g.key[i]
		}
		for i, a := range q.Aggs {
			v, err := bruteAggregate(a, g.rows)
			if err != nil {
				return nil, err
			}
			env[plan.Key(plan.AggRef{Index: i})] = v
		}
		if q.Having != nil {
			ok, err := bruteCondition(q.Having, env)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		row := make([]any, len(q.Post))
		for i, p := range q.Post {
			v, err := bruteGroupEval(p.Value, env)
			if err != nil {
				return nil, err
			}
			row[i] = v
		}
		out = append(out, row)
	}
	return out, nil
}

// bruteGroupEval evaluates s over one group, whose group entries and
// aggregates env holds by key.
func bruteGroupEval(s plan.Scalar, env map[string]any) (any, error) {
	if v, ok := env[plan.Key(s)]; ok {
		return v, nil
	}
	switch x := s.(type) {
	case plan.Const:
		return x.Value, nil
	case plan.Call:
		args := make([]plan.Scalar, len(x.Args))
		for i, a := range x.Args {
			v, err := bruteGroupEval(a, env)
			if err != nil {
				return nil, err
			}
			args[i] = plan.Const{Value: v}
		}
		return bruteEval(plan.Call{Fn: x.Fn, Args: args}, nil)
	}
	return nil, fmt.Errorf("cannot evaluate %s after aggregation", plan.Key(s))
}

// bruteCondition supports the comparisons of two values that the tests'
// HAVING clauses make; null compares as false.
func bruteCondition(e plan.Expr, env map[string]any) (bool, error) {
	c, ok := e.(plan.CompareScalar)
	if !ok || len(c.Args) != 2 {
		return false, fmt.Errorf("unsupported condition %#v", e)
	}
	l, err := bruteGroupEval(c.Args[0], env)
	if err != nil {
		return false, err
	}
	r, err := bruteGroupEval(c.Args[1], env)
	if err != nil || l == nil || r == nil {
		return false, err
	}
	n := compareValues(l, r)
	switch c.Op {
	case plan.OpEq:
		return n == 0, nil
	case plan.OpLt:
		return n < 0, nil
	case plan.OpGt:
		return n > 0, nil
	}
	return false, fmt.Errorf("unsupported comparison %v", c.Op)
}

// bruteStringCall computes a string function the slow way: code points
// one rune at a time, and regexp_replace by expanding DuckDB's \n
// references by hand.
func bruteStringCall(fn string, s string, args []any) (any, error) {
	switch fn {
	case "strlen":
		return int64(len(s)), nil
	case "length":
		n := int64(0)
		for len(s) > 0 {
			_, size := utf8.DecodeRuneInString(s)
			s = s[size:]
			n++
		}
		return n, nil
	}
	for _, a := range args {
		if a == nil {
			return nil, nil
		}
	}
	pattern, repl, opts := args[0].(string), args[1].(string), ""
	if len(args) > 2 {
		opts = args[2].(string)
	}
	if strings.Contains(opts, "i") {
		pattern = "(?i)" + pattern
	}
	re := regexp.MustCompile(pattern)
	n := 1
	if strings.Contains(opts, "g") {
		n = -1
	}
	var b strings.Builder
	last := 0
	for _, m := range re.FindAllStringSubmatchIndex(s, n) {
		b.WriteString(s[last:m[0]])
		for i := 0; i < len(repl); i++ {
			switch {
			case repl[i] != '\\':
				b.WriteByte(repl[i])
			case repl[i+1] == '\\':
				b.WriteByte('\\')
				i++
			default:
				g := int(repl[i+1] - '0')
				if m[2*g] >= 0 {
					b.WriteString(s[m[2*g]:m[2*g+1]])
				}
				i++
			}
		}
		last = m[1]
	}
	b.WriteString(s[last:])
	return b.String(), nil
}

func TestSQL_StringFunctionEdges(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{{Name: "id", Type: Int64}, {Name: "s", Type: String, Nullable: true}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for i, s := range []any{"", nil, "héllo", "\xff\xfea", "aaa", "日本"} {
		if err := db.InsertRow(int64(i), s); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	tests := []struct{ query, want string }{
		{"SELECT id, strlen(s), length(s) FROM t GROUP BY id, s ORDER BY id",
			"[[0 0 0] [1 <nil> <nil>] [2 6 5] [3 3 3] [4 3 3] [5 6 2]]"},
		{"SELECT strlen(s) AS n, length(s) AS c, COUNT(*) FROM t GROUP BY n, c ORDER BY n, c",
			"[[<nil> <nil> 1] [0 0 1] [3 3 2] [6 2 1] [6 5 1]]"},
		{"SELECT regexp_replace(s, 'a', 'b') AS r, regexp_replace(s, 'a', 'b', 'g') AS g, COUNT(*) FROM t WHERE id >= 4 GROUP BY r, g ORDER BY r",
			"[[baa bbb 1] [日本 日本 1]]"},
		{"SELECT regexp_replace(s, 'x', 'y') AS r, COUNT(*) FROM t WHERE id <= 2 GROUP BY r ORDER BY r",
			"[[<nil> 1] [ 1] [héllo 1]]"},
		{"SELECT SUM(strlen(s)), SUM(length(s)), COUNT(length(s)), AVG(strlen(s)) FROM t", "[[18 13 5 3.6]]"},
		{"SELECT strlen(''), length('héllo'), regexp_replace('abc', 'b', '\\\\'), COUNT(*) FROM t WHERE id < 0", `[[0 5 a\c 0]]`},
		{"SELECT strlen(NULL) AS a, regexp_replace(s, NULL, 'x') AS b, COUNT(*) FROM t GROUP BY a, b", "[[<nil> <nil> 6]]"},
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

// A bad call fails when the query is bound, before any row is read: on
// an empty table too.
func TestSQL_StringFunctionErrors(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{{Name: "i", Type: Int64}, {Name: "s", Type: String}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	tests := []struct{ query, want string }{
		{"SELECT regexp_replace(s, '(', 'x') AS k, COUNT(*) FROM t GROUP BY k", "regexp_replace(s, '(', 'x'): invalid pattern: error parsing regexp: missing closing ): `(`"},
		{"SELECT s, regexp_replace(s, '(', 'x') FROM t GROUP BY s", "invalid pattern"},
		{"SELECT s FROM t GROUP BY s HAVING strlen(regexp_replace(s, 'a', '\\x')) > 1", `\ must be followed by a digit or \`},
		{"SELECT AVG(strlen(regexp_replace(s, '(a)', '\\2'))) FROM t", `\2, but the pattern has 1 groups`},
		{"SELECT regexp_replace(s, 'a', 'b', 'q') AS k FROM t GROUP BY k", "unsupported option 'q'"},
		{"SELECT regexp_replace(s, s, 'x') AS k FROM t GROUP BY k", "the pattern must be a string constant"},
		{"SELECT regexp_replace(s, 'a') AS k FROM t GROUP BY k", "regexp_replace takes 3 or 4 arguments, not 2"},
		{"SELECT strlen(s, s) AS k FROM t GROUP BY k", "strlen takes 1 argument, not 2"},
		{"SELECT strlen(i) AS k FROM t GROUP BY k", "strlen(i): strlen needs a string, not a int64 value"},
		{"SELECT MIN(regexp_replace(s, 'a', 'b')) FROM t", "an aggregate of a string expression"},
	}
	for _, tt := range tests {
		if _, err := db.SQL(context.Background(), tt.query); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want %q", tt.query, err, tt.want)
		}
	}
}

// A segment written before the column was added, and one holding only
// nulls, whose dictionary is empty, give null wherever they are read.
func TestSQL_StringFunctionsOfNullSegments(t *testing.T) {
	t.Parallel()
	db, err := Create(t.TempDir(), &Schema{Version: 1, Columns: []Column{{Name: "k", Type: Int64}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	insert := func(rows ...[]any) {
		t.Helper()
		for _, r := range rows {
			if err := db.InsertRow(r...); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	insert([]any{int64(0)}, []any{int64(1)})
	if err := db.AddColumn(Column{Name: "s", Type: String, Nullable: true}); err != nil {
		t.Fatal(err)
	}
	insert([]any{int64(2), nil}, []any{int64(3), nil})
	insert([]any{int64(4), "abc"}, []any{int64(5), nil})
	tests := []struct{ query, want string }{
		{"SELECT regexp_replace(s, 'b', 'x') AS r, COUNT(*) FROM t GROUP BY r ORDER BY r", "[[<nil> 5] [axc 1]]"},
		{"SELECT k % 2 AS m, length(s) AS n, COUNT(*) FROM t GROUP BY m, n ORDER BY m, n", "[[0 <nil> 2] [0 3 1] [1 <nil> 3]]"},
		{"SELECT k % 2 AS m, SUM(strlen(s)), AVG(length(regexp_replace(s, 'b', ''))) FROM t GROUP BY m ORDER BY m", "[[0 3 2] [1 <nil> <nil>]]"},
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

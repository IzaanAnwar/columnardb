package columnardb

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func TestParseFilter_MalformedInputErrors(t *testing.T) {
	t.Parallel()
	for _, text := range []string{"", "x", "x =", "x IN (", "x BETWEEN 1", "(", "NOT", "x LIKE", "x IS"} {
		t.Run(text, func(t *testing.T) {
			t.Parallel()
			if _, err := ParseFilter(text); err == nil {
				t.Fatalf("ParseFilter(%q) accepted", text)
			}
		})
	}
}

func TestSQL_TruncatedStatementsError(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{1.0, int64(7)})
	for _, q := range []string{"SELECT", "SELECT i FROM", "SELECT i FROM t WHERE", "SELECT i FROM t ORDER BY", "SELECT i FROM t LIMIT", "SELECT count( FROM t"} {
		t.Run(q, func(t *testing.T) {
			t.Parallel()
			if _, err := db.SQL(context.Background(), q); err == nil {
				t.Fatalf("%q accepted", q)
			}
		})
	}
}

// TestSQL_KeywordsFoldOnlyASCII checks that a word with a non-ASCII letter
// that Unicode case rules map onto a keyword, such as ſum (long s) or Key
// with a Kelvin sign, stays an identifier, while keywords match in any
// ASCII case.
func TestSQL_KeywordsFoldOnlyASCII(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{1.0, int64(7)}, []any{2.0, int64(5)})
	for _, alias := range []string{"ſum", "\u212Aey", "\u212Ay", "ſelect", "nuſl"} {
		res, err := db.SQL(context.Background(), "SELECT COUNT(*) AS "+alias+" FROM t")
		if err != nil {
			t.Fatalf("alias %q: %v", alias, err)
		}
		if res.Columns[0].Name != alias || res.Value(0, 0) != int64(2) {
			t.Fatalf("alias %q: column %q = %v, want 2", alias, res.Columns[0].Name, res.Value(0, 0))
		}
	}
	res, err := db.SQL(context.Background(), "sElEcT cOuNt(*) As n, Sum(i) aS s FrOm t WhErE i iS nOt NuLl OrDeR bY n DeSc LiMiT 1")
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(resultRows(res)); got != "[[2 12]]" {
		t.Fatalf("mixed-case keywords: rows = %s", got)
	}
}

func TestSQL_IdentifiersMustBeValidUTF8(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{1.0, int64(7)})
	for _, q := range []string{
		"SELECT COUNT(*) AS \"\xfe\", SUM(i) AS \"\xff\" FROM t",
		"SELECT COUNT(*) AS \xfe FROM t",
		"SELECT COUNT(*) AS caf\xc3 FROM t",
		"SELECT COUNT(*) AS a\xff FROM t",
		"SELECT \"i\xff\" FROM t",
	} {
		t.Run(q, func(t *testing.T) {
			t.Parallel()
			_, err := db.SQL(context.Background(), q)
			if err == nil || !strings.Contains(err.Error(), "is not valid UTF-8") {
				t.Fatalf("err = %v, want an invalid UTF-8 error", err)
			}
		})
	}
	for _, alias := range []string{`"ünïcode"`, "café", "数", "_é1"} {
		res, err := db.SQL(context.Background(), "SELECT COUNT(*) AS "+alias+" FROM t")
		if err != nil {
			t.Fatalf("alias %s: %v", alias, err)
		}
		if want := strings.Trim(alias, `"`); res.Columns[0].Name != want || res.Value(0, 0) != int64(1) {
			t.Fatalf("alias %s: column %q = %v, want %q = 1", alias, res.Columns[0].Name, res.Value(0, 0), want)
		}
	}
}

// TestSQL_DuplicateOutputNames checks that outputs sharing a name each keep
// their own value, and that only a reference to such a name that could
// mean different values is an error.
func TestSQL_DuplicateOutputNames(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{1.0, int64(7)}, []any{2.0, int64(5)}, []any{2.0, int64(1)})
	tests := []struct {
		query   string
		want    string
		wantErr string
		// anyOrder marks a result without ORDER BY, compared sorted.
		anyOrder bool
	}{
		{query: "SELECT COUNT(*), COUNT(*) FROM t", want: "[[3 3]]"},
		{query: "SELECT SUM(i) AS x, COUNT(*) AS x FROM t", want: "[[13 3]]"},
		{query: "SELECT COUNT(*) AS x, SUM(i) AS x FROM t", want: "[[3 13]]"},
		{query: "SELECT f, SUM(i) AS f FROM t GROUP BY f", want: "[[1 7] [2 6]]", anyOrder: true},
		{query: "SELECT COUNT(*) AS f, f FROM t GROUP BY f", want: "[[1 1] [2 2]]", anyOrder: true},
		{query: "SELECT f, COUNT(*), COUNT(*) FROM t GROUP BY f ORDER BY count(*) DESC", want: "[[2 2 2] [1 1 1]]"},
		{query: "SELECT SUM(i) AS f FROM t GROUP BY f ORDER BY f", want: "[[6] [7]]"},
		{query: "SELECT SUM(i) AS f FROM t GROUP BY f ORDER BY f DESC", want: "[[7] [6]]"},
		{query: "SELECT SUM(i) FROM t GROUP BY f ORDER BY f DESC", want: "[[6] [7]]"},
		{query: "SELECT f, f FROM t GROUP BY f ORDER BY f DESC", want: "[[2 2] [1 1]]"},
		{query: "SELECT SUM(i) AS x, COUNT(*) AS x FROM t ORDER BY x", wantErr: `order by "x" is ambiguous`},
		{query: "SELECT SUM(i) FROM t GROUP BY f ORDER BY i", wantErr: `order by "i" is not a group column or aggregate`},
		{query: `SELECT SUM(i) AS "count(*)", COUNT(*) FROM t GROUP BY f ORDER BY COUNT(*) DESC`, want: "[[6 2] [7 1]]"},
		{query: "SELECT SUM(i) AS n FROM t GROUP BY f ORDER BY SUM(i) DESC", want: "[[7] [6]]"},
		{query: "SELECT SUM(i) AS n FROM t GROUP BY f ORDER BY COUNT(*)", wantErr: "order by count(*): the aggregate is not in the SELECT list"},
		{query: "SELECT f, SUM(i) AS f FROM t GROUP BY f ORDER BY f", wantErr: `order by "f" is ambiguous`},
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
			got := fmt.Sprint(resultRows(res))
			if tt.anyOrder {
				got = sortedRows(res)
			}
			if got != tt.want {
				t.Fatalf("rows = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestQuery_DuplicateOutputNames(t *testing.T) {
	t.Parallel()
	db := edgeDB(t, []any{1.0, int64(7)}, []any{2.0, int64(5)}, []any{2.0, int64(1)})
	res, err := db.Query().GroupBy("f").Aggregate(Sum("i").As("f"), CountAll().As("f")).Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := sortedRows(res); got != "[[1 7 1] [2 6 2]]" {
		t.Fatalf("rows = %s", got)
	}
	if i := res.ColumnIndex("f"); i != 0 {
		t.Fatalf("ColumnIndex = %d, want the first match, 0", i)
	}
	two := 0
	if res.Value(0, 2) != int64(2) {
		two = 1
	}
	if m := res.Map(two); m["f"] != 2.0 {
		t.Fatalf("Map = %v, want f from the first match, 2", m)
	}
	_, err = db.Query().GroupBy("f").Aggregate(Sum("i").As("f")).OrderBy(Desc("f")).Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), `order by "f" is ambiguous`) {
		t.Fatalf("err = %v, want ambiguous", err)
	}
}

package sql

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

var testColumns = map[string]bool{"a": true, "b": true, "c": true, "x": true, "URL": true, "ClientIP": true}

func parse(t *testing.T, text string) plan.Query {
	t.Helper()
	q, err := Parse(text, func(name string) bool { return testColumns[name] })
	if err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	return q
}

func postKeys(q plan.Query) []string {
	var out []string
	for _, p := range q.Post {
		out = append(out, plan.Key(p.Value))
	}
	return out
}

func TestParse_Precedence(t *testing.T) {
	t.Parallel()
	tests := []struct{ expr, key string }{
		{"a + b * c", `("a" + ("b" * "c"))`},
		{"(a + b) * c", `(("a" + "b") * "c")`},
		{"a - b - c", `(("a" - "b") - "c")`},
		{"a / b % c", `(("a" / "b") % "c")`},
		{"-a * b", `((-"a") * "b")`},
		{"- -a", `(-(-"a"))`},
		{"a -1", `("a" - 1)`},
		{"a-1", `("a" - 1)`},
		{"a - -1", `("a" - -1)`},
		{"a--1\n", `"a"`},
		{"a -- comment\n+ 1", `("a" + 1)`},
		{"a -- comment\r+ 1", `("a" + 1)`},
		{"a - -- comment\n1", `("a" - 1)`},
		{"a * -2.5", `("a" * -2.5)`},
		{"-(3)", `-3`},
		{"-9223372036854775808 + a", `(-9223372036854775808 + "a")`},
		{"1e-3 + a", `(0.001 + "a")`},
		{"a + 1.0", `("a" + 1.0)`},
		{"a + '1'", `("a" + '1')`},
		{"\"1\" + 1", `("1" + 1)`},
	}
	for _, tt := range tests {
		q := parse(t, "SELECT "+tt.expr+" FROM t GROUP BY a, b, c, \"1\"")
		if got := postKeys(q)[0]; got != tt.key {
			t.Errorf("%s: key %s, want %s", tt.expr, got, tt.key)
		}
	}
}

func TestParseFilter_ConditionsLowerToColumnFilters(t *testing.T) {
	t.Parallel()
	tests := []struct {
		text string
		want plan.Expr
	}{
		{"x > -1", plan.Gt("x", int64(-1))},
		{"x >-1", plan.Gt("x", int64(-1))},
		{"x = -9223372036854775808", plan.Eq("x", int64(-9223372036854775808))},
		{"x BETWEEN -2.5 AND -1", plan.Between("x", -2.5, int64(-1))},
		{"x IN (-1, 2)", plan.In("x", int64(-1), int64(2))},
		{"1 < x", plan.Gt("x", int64(1))},
		{"-3 >= x", plan.Le("x", int64(-3))},
		{"NOT x = 1 AND a = 'q' OR b IS NOT NULL", plan.Or(plan.And(plan.Not(plan.Eq("x", int64(1))), plan.Eq("a", "q")), plan.Not(plan.IsNull("b")))},
		{"(x = 1 OR x = 2) AND NOT (a LIKE 'p%')", plan.And(plan.Or(plan.Eq("x", int64(1)), plan.Eq("x", int64(2))), plan.Not(plan.HasPrefix("a", "p")))},
		{"a NOT LIKE '%z%'", plan.Not(plan.Contains("a", "z"))},
	}
	for _, tt := range tests {
		got, err := ParseFilter(tt.text)
		if err != nil {
			t.Errorf("%s: %v", tt.text, err)
			continue
		}
		if !reflect.DeepEqual(got, tt.want) {
			t.Errorf("%s:\n got %#v\nwant %#v", tt.text, got, tt.want)
		}
	}
}

func TestParse_Errors(t *testing.T) {
	t.Parallel()
	tests := []struct{ query, want string }{
		{"SELECT a FROM t WHERE x + 1 > 2", "not supported yet"},
		{"SELECT a FROM t WHERE x = a", "not supported yet"},
		{"SELECT a FROM t WHERE x", `expected a comparison after "x"`},
		{"SELECT a FROM t WHERE x = NULL", "use IS NULL"},
		{"SELECT a FROM t WHERE COUNT(*) > 1", "WHERE cannot contain aggregates"},
		{"SELECT a FROM t WHERE (x = 1) + 1 > 2", "expected a value, not a condition"},
		{"SELECT a FROM t WHERE x < 1 < 2", "unexpected"},
		{"SELECT a + 1 FROM t", "not supported yet"},
		{"SELECT a AS b FROM t", "not supported yet"},
		{"SELECT *, a FROM t", "expected FROM"},
		{"SELECT a, * FROM t", "expected a value"},
		{"SELECT COUNT(a * *) FROM t", "expected a value"},
		{"SELECT SUM(COUNT(a)) FROM t", "aggregates cannot be nested"},
		{"SELECT a, COUNT(*) FROM t", `"a" is neither grouped nor aggregated`},
		{"SELECT a + b, COUNT(*) FROM t GROUP BY a", `"b" is neither grouped nor aggregated`},
		{"SELECT a, COUNT(*) FROM t GROUP BY 0", "GROUP BY 0 is out of range: the SELECT list has 2 items"},
		{"SELECT a, COUNT(*) FROM t GROUP BY 3", "GROUP BY 3 is out of range"},
		{"SELECT a, COUNT(*) FROM t GROUP BY 2", "GROUP BY 2 refers to an aggregate"},
		{"SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY 3", "ORDER BY 3 is out of range"},
		{"SELECT a FROM t ORDER BY 2", "ORDER BY 2 is out of range"},
		{"SELECT COUNT(*) FROM t GROUP BY COUNT(*)", "GROUP BY cannot contain aggregates"},
		{"SELECT a + 1 AS k, b + 1 AS k, COUNT(*) FROM t GROUP BY k", `"k" is ambiguous`},
		{"SELECT a AS k, b AS k FROM t GROUP BY a, b ORDER BY k", `order by "k" is ambiguous`},
		{"SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY a + 1", "order by (a + 1): the expression is not in the SELECT list"},
		{"SELECT a, COUNT(*) FROM t GROUP BY a ORDER BY SUM(b)", "order by sum(b): the aggregate is not in the SELECT list"},
		{"SELECT a FROM t HAVING a > 1", `"a" is neither grouped nor aggregated`},
		{"SELECT EXTRACT(minute FROM x) FROM t", "expressions in a SELECT without aggregates or GROUP BY are not supported yet"},
		{"SELECT EXTRACT(minute x) FROM t GROUP BY x", "expected FROM"},
		{"SELECT EXTRACT(1 FROM x) FROM t GROUP BY x", "EXTRACT needs a field such as minute"},
		{"SELECT CASE WHEN a = 1 THEN b END FROM t", "expressions in a SELECT without aggregates or GROUP BY are not supported yet"},
		{"SELECT CASE WHEN a = 1 b END AS k FROM t GROUP BY k", "expected THEN"},
		{"SELECT CASE WHEN a = 1 THEN b AS k FROM t GROUP BY k", "expected WHEN, ELSE or END"},
		{"SELECT CASE WHEN a THEN b END AS k FROM t GROUP BY k", `expected a comparison after "a"`},
		{"SELECT CASE a WHEN 1 THEN b END AS k FROM t GROUP BY k", "CASE x WHEN ... is not supported"},
		{"SELECT CASE WHEN a = 1 THEN b END AS k, COUNT(*) FROM t GROUP BY a", `"b" is neither grouped nor aggregated`},
		{"SELECT CASE WHEN c = 1 THEN a END AS k, COUNT(*) FROM t GROUP BY a", `"c" is neither grouped nor aggregated`},
		{"SELECT a FROM t WHERE x > -(-9223372036854775808)", "overflows int64"},
	}
	for _, tt := range tests {
		_, err := Parse(tt.query, func(name string) bool { return testColumns[name] })
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want %q", tt.query, err, tt.want)
		}
	}
}

// The calls that differ only in the case of their unit share a key, so
// that ClickBench Q43's GROUP BY and ORDER BY find its SELECT item.
func TestParse_TimeFunctionKeys(t *testing.T) {
	t.Parallel()
	q := parse(t, "SELECT DATE_TRUNC('minute', x) AS M, EXTRACT(Minute FROM x), COUNT(*) FROM t GROUP BY DATE_TRUNC('MINUTE', x), 2 ORDER BY date_trunc('Minute', x) DESC, EXTRACT('MINUTE' FROM x)")
	want := []string{`date_trunc('minute', "x")`, `extract('minute', "x")`}
	if got := postKeys(q)[:2]; !reflect.DeepEqual(got, want) {
		t.Errorf("select keys %v, want %v", got, want)
	}
	if len(q.GroupBy) != 2 || plan.Key(q.GroupBy[0]) != want[0] || plan.Key(q.GroupBy[1]) != want[1] {
		t.Errorf("group by %v", q.GroupBy)
	}
	if base := len(q.GroupBy) + len(q.Aggs); !reflect.DeepEqual(q.OrderAt, []int{base, base + 1}) {
		t.Errorf("order at %v, want the SELECT items at %d", q.OrderAt, base)
	}
}

func TestParse_StarContexts(t *testing.T) {
	t.Parallel()
	if q := parse(t, "SELECT * FROM t"); q.Columns != nil || q.IsAggregate() {
		t.Errorf("SELECT *: %+v", q)
	}
	q := parse(t, "SELECT COUNT(*) * 2, a * b FROM t GROUP BY a, b")
	if got := fmt.Sprint(postKeys(q)); got != `[(#0 * 2) ("a" * "b")]` {
		t.Errorf("star as multiplication: %s", got)
	}
	if q.Aggs[0].Fn != plan.AggCountAll {
		t.Errorf("COUNT(*): %+v", q.Aggs)
	}
}

func TestParse_AggregatesAreSharedByKey(t *testing.T) {
	t.Parallel()
	q := parse(t, "SELECT SUM(a) AS s, SUM(a) / COUNT(*), COUNT(*) FROM t HAVING sum(a) > 1 AND MAX(b) < 2")
	if len(q.Aggs) != 3 {
		t.Fatalf("aggs = %+v, want sum(a), count(*) and a hidden max(b)", q.Aggs)
	}
	if got := fmt.Sprint(postKeys(q)); got != "[#0 (#0 / #1) #1]" {
		t.Errorf("post = %s", got)
	}
	names := []string{q.Post[0].Name, q.Post[1].Name, q.Post[2].Name}
	if fmt.Sprint(names) != "[s (sum(a) / count(*)) count(*)]" {
		t.Errorf("names = %v", names)
	}
	want := plan.And(
		plan.CompareScalar{Op: plan.OpGt, Args: []plan.Scalar{plan.AggRef{Index: 0}, plan.Const{Value: int64(1)}}},
		plan.CompareScalar{Op: plan.OpLt, Args: []plan.Scalar{plan.AggRef{Index: 2}, plan.Const{Value: int64(2)}}},
	)
	if !reflect.DeepEqual(q.Having, want) || q.GroupBy != nil {
		t.Errorf("having = %#v, group by %v", q.Having, q.GroupBy)
	}
}

func TestParse_AggregatesOfExpressions(t *testing.T) {
	t.Parallel()
	q := parse(t, "SELECT SUM(a + 1), SUM(a+1), SUM((a)), COUNT(1 - a) AS n FROM t")
	want := []plan.Agg{
		{Fn: plan.AggSum, Arg: plan.Arith{Op: plan.ArithAdd, L: plan.ColRef{Name: "a"}, R: plan.Const{Value: int64(1)}}},
		{Fn: plan.AggSum, Column: "a"},
		{Fn: plan.AggCount, Arg: plan.Arith{Op: plan.ArithSub, L: plan.Const{Value: int64(1)}, R: plan.ColRef{Name: "a"}}},
	}
	if !reflect.DeepEqual(q.Aggs, want) {
		t.Errorf("aggs = %#v", q.Aggs)
	}
	if got := fmt.Sprint(postKeys(q)); got != "[#0 #0 #1 #2]" {
		t.Errorf("post = %s", got)
	}
	if q.Post[0].Name != "sum((a + 1))" || q.Post[3].Name != "n" {
		t.Errorf("names = %s, %s", q.Post[0].Name, q.Post[3].Name)
	}
}

func TestParse_GroupByResolution(t *testing.T) {
	t.Parallel()
	tests := []struct {
		query string
		keys  string
	}{
		{"SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL", `[1 "URL"]`},
		{"SELECT ClientIP, ClientIP - 1, COUNT(*) FROM hits GROUP BY ClientIP, ClientIP - 1", `["ClientIP" ("ClientIP" - 1)]`},
		{"SELECT ClientIP - 1 AS k, COUNT(*) FROM hits GROUP BY ClientIP, k", `["ClientIP" ("ClientIP" - 1)]`},
		{"SELECT ClientIP - 1 AS k, COUNT(*) FROM hits GROUP BY ClientIP, 1", `["ClientIP" ("ClientIP" - 1)]`},
		// A name that is a column means the column, not the alias.
		{"SELECT a + 1 AS a, COUNT(*) FROM t GROUP BY a", `["a"]`},
		{"SELECT a AS k, a AS k, COUNT(*) FROM t GROUP BY k", `["a"]`},
		{"SELECT -1, COUNT(*) FROM t GROUP BY -1", `[-1]`},
	}
	for _, tt := range tests {
		q := parse(t, tt.query)
		var keys []string
		for _, g := range q.GroupBy {
			keys = append(keys, plan.Key(g))
		}
		if got := fmt.Sprint(keys); got != tt.keys {
			t.Errorf("%s: group by %s, want %s", tt.query, got, tt.keys)
		}
	}
}

func TestParse_OrderByResolution(t *testing.T) {
	t.Parallel()
	tests := []struct {
		query string
		at    []int
	}{
		// Result columns: group keys, then aggregates, then SELECT items.
		{"SELECT a, COUNT(*) AS c FROM t GROUP BY a ORDER BY c DESC, 1", []int{3, 2}},
		{"SELECT a, COUNT(*) AS c FROM t GROUP BY a, b ORDER BY b, count(*), a", []int{1, 4, 3}},
		{"SELECT a - 1, COUNT(*) FROM t GROUP BY a ORDER BY a - 1", []int{2}},
		{"SELECT a, SUM(b) / COUNT(*) AS r FROM t GROUP BY a ORDER BY SUM(b)/COUNT(*), r", []int{4, 4}},
		{"SELECT SUM(b) AS a FROM t GROUP BY a ORDER BY a", []int{2}},
	}
	for _, tt := range tests {
		q := parse(t, tt.query)
		if !reflect.DeepEqual(q.OrderAt, tt.at) {
			t.Errorf("%s: order at %v, want %v", tt.query, q.OrderAt, tt.at)
		}
	}
}

func TestParse_StringFunctions(t *testing.T) {
	t.Parallel()
	q := parse(t, `SELECT REGEXP_REPLACE(URL, '^https?://(?:www\.)?([^/]+)/.*$', '\1') AS k, AVG(STRLEN(URL)) AS l, length(url_x) FROM t GROUP BY k, Length(url_x) ORDER BY l DESC`)
	wantKey := `regexp_replace("URL", '^https?://(?:www\.)?([^/]+)/.*$', '\1')`
	if len(q.GroupBy) != 2 || plan.Key(q.GroupBy[0]) != wantKey || plan.Key(q.GroupBy[1]) != `length("url_x")` {
		t.Fatalf("group by %v, want %s and length(\"url_x\")", q.GroupBy, wantKey)
	}
	want := plan.Agg{Fn: plan.AggAvg, Arg: plan.Call{Fn: "strlen", Args: []plan.Scalar{plan.ColRef{Name: "URL"}}}}
	if len(q.Aggs) != 1 || !reflect.DeepEqual(q.Aggs[0], want) {
		t.Errorf("aggs = %#v", q.Aggs)
	}
	if q.Post[0].Name != "k" || q.Post[1].Name != "l" || q.Post[2].Name != "length(url_x)" {
		t.Errorf("names = %s, %s, %s", q.Post[0].Name, q.Post[1].Name, q.Post[2].Name)
	}
	if q.Aggs[0].Name() != "avg(strlen(URL))" {
		t.Errorf("aggregate name %s", q.Aggs[0].Name())
	}
}

func TestParse_Case(t *testing.T) {
	t.Parallel()
	q := parse(t, "SELECT a, CASE WHEN (b = 0 AND c = 0) THEN URL ELSE '' END AS Src, case when b > c then 1 when NULL IS NULL then 2 else null end, COUNT(*) FROM t GROUP BY a, Src, 3 ORDER BY Src")
	want := plan.Case{
		Whens: []plan.When{{Cond: plan.And(plan.Eq("b", int64(0)), plan.Eq("c", int64(0))), Then: plan.ColRef{Name: "URL"}}},
		Else:  plan.Const{Value: ""},
	}
	if len(q.GroupBy) != 3 || !reflect.DeepEqual(q.GroupBy[1], want) {
		t.Fatalf("group by %#v, want %#v second", q.GroupBy, want)
	}
	third, ok := q.GroupBy[2].(plan.Case)
	if !ok || third.Else != nil || len(third.Whens) != 2 {
		t.Fatalf("third key %#v: want two WHENs and no ELSE", q.GroupBy[2])
	}
	if _, lowered := third.Whens[0].Cond.(plan.CompareScalar); !lowered {
		t.Errorf("b > c is no column-constant filter, so it stays a comparison of scalars: %#v", third.Whens[0].Cond)
	}
	if !reflect.DeepEqual(q.OrderAt, []int{5}) {
		t.Errorf("order at %v, want the SELECT item Src", q.OrderAt)
	}
	if q.Post[1].Name != "Src" || q.Post[2].Name != "CASE WHEN (b > c) THEN 1 WHEN (NULL IS NULL) THEN 2 END" {
		t.Errorf("names %q, %q", q.Post[1].Name, q.Post[2].Name)
	}
}

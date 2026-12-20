package sql

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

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
		{"a LIKE ''", plan.Eq("a", "")},
		{"a LIKE '%'", plan.Contains("a", "")},
		{"a LIKE '%%z%%'", plan.Contains("a", "z")},
		{"a LIKE 'p!%%' ESCAPE '!'", plan.HasPrefix("a", "p%")},
		{"a LIKE 'p!_' ESCAPE '!'", plan.Eq("a", "p_")},
		{`a LIKE 'p\%'`, plan.HasPrefix("a", `p\`)},
		{"a LIKE '%z'", plan.CompareExpr{Column: "a", Op: plan.OpLike, Values: []any{"%z"}}},
		{"a LIKE '%y%z%' ESCAPE '!'", plan.CompareExpr{Column: "a", Op: plan.OpLike, Values: []any{"%y%z%", "!"}}},
		{"a LIKE 'p_q'", plan.CompareExpr{Column: "a", Op: plan.OpLike, Values: []any{"p_q"}}},
		{"x < a", plan.CompareScalar{Op: plan.OpLt, Args: []plan.Scalar{plan.ColRef{Name: "x"}, plan.ColRef{Name: "a"}}}},
		{"x = 1 AND x + 1 IN (2, 3)", plan.And(plan.Eq("x", int64(1)), plan.CompareScalar{Op: plan.OpIn, Args: []plan.Scalar{
			plan.Arith{Op: plan.ArithAdd, L: plan.ColRef{Name: "x"}, R: plan.Const{Value: int64(1)}}, plan.Const{Value: int64(2)}, plan.Const{Value: int64(3)},
		}})},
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

func TestParse_Substring(t *testing.T) {
	t.Parallel()
	tests := []struct{ expr, key string }{
		{"substring(a, 2)", `substring("a", 2)`},
		{"substring(a, 2, 3)", `substring("a", 2, 3)`},
		{"SUBSTRING(a FROM 2 FOR 3)", `substring("a", 2, 3)`},
		{"substring(a FROM 2)", `substring("a", 2)`},
		{"substring(a FOR 3)", `substring("a", 1, 3)`},
	}
	for _, tt := range tests {
		q := parse(t, "SELECT "+tt.expr+" AS k FROM t GROUP BY k")
		if got := plan.Key(q.GroupBy[0]); got != tt.key {
			t.Errorf("%s: key %s, want %s", tt.expr, got, tt.key)
		}
	}
}

func TestParse_Errors(t *testing.T) {
	t.Parallel()
	tests := []struct{ query, want string }{
		{"SELECT a FROM t WHERE a LIKE 'p!' ESCAPE '!'", "ends with its escape character"},
		{"SELECT a FROM t WHERE a LIKE 'p' ESCAPE '!!'", "must be empty or one single-byte character"},
		{"SELECT a FROM t WHERE a LIKE b", "LIKE needs a string pattern"},
		{"SELECT a FROM t WHERE a LIKE 'p' ESCAPE 1", "ESCAPE needs a string"},
		{"SELECT substring(a), COUNT(*) FROM t GROUP BY 1", "expected FROM, FOR or a comma in substring"},
		{"SELECT substring(a FROM 1 FOR 2, COUNT(*) FROM t GROUP BY 1", `expected ")"`},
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

func day(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) }

// Date constants and constant arithmetic fold while parsing, so that the
// conditions TPC-H writes still lower to the scan's column filters.
// Decimal literals fold exactly: in float64, 0.06 + 0.01 is
// 0.06999999999999999, which would miss a stored 0.07.
func TestParseFilter_FoldsDatesAndDecimals(t *testing.T) {
	t.Parallel()
	tests := []struct {
		text string
		want plan.Expr
	}{
		{"x <= CAST('1998-09-02' AS date)", plan.Le("x", day(1998, 9, 2))},
		{"x <= DATE '1998-12-01' - INTERVAL '90' DAY", plan.Le("x", day(1998, 9, 2))},
		{"x <= date '1998-12-01' - interval '90' day (3)", plan.Le("x", day(1998, 9, 2))},
		{"x < date '1994-01-01' + interval '1' year", plan.Lt("x", day(1995, 1, 1))},
		{"x < DATE '1993-07-01' + INTERVAL '3' MONTH", plan.Lt("x", day(1993, 10, 1))},
		{"x < INTERVAL '3 months' + DATE '1993-07-01'", plan.Lt("x", day(1993, 10, 1))},
		{"x = DATE '1995-01-31' + INTERVAL '1' MONTH", plan.Eq("x", day(1995, 2, 28))},
		{"x = DATE '2000-03-31' - INTERVAL '1 month'", plan.Eq("x", day(2000, 2, 29))},
		{"x = DATE '2000-03-01' - INTERVAL '1 day'", plan.Eq("x", day(2000, 2, 29))},
		{"x = CAST(DATE '2000-03-01' AS DATE)", plan.Eq("x", day(2000, 3, 1))},
		{"x BETWEEN 0.06 - 0.01 AND 0.06 + 0.01", plan.Between("x", 0.05, 0.07)},
		{"x = 3 * 0.1", plan.Eq("x", 0.3)},
		{"x = 0.1 + 0.2 - 0.3", plan.Eq("x", 0.0)},
		{"x > -(0.06 + 0.01)", plan.Gt("x", -0.07)},
		{"x = (0.5 + 0.25) * 4", plan.Eq("x", 3.0)},
		{"x = 1 + 2 * 3", plan.Eq("x", int64(7))},
		{"x < 24", plan.Lt("x", int64(24))},
		{"x = 1.5", plan.Eq("x", 1.5)},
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

// Only + - and * fold, the operations exact on decimals; division keeps
// float semantics, as DuckDB's DECIMAL / DECIMAL gives a DOUBLE.
func TestParse_ConstantFoldingKeys(t *testing.T) {
	t.Parallel()
	tests := []struct{ expr, key string }{
		{"a + (0.06 + 0.01)", `("a" + 0.07)`},
		{"a * (1 - 0.1)", `("a" * 0.9)`},
		{"a + 0.3 / 0.1", `("a" + (0.3 / 0.1))`},
		{"a + 1e-2 + 0.01", `(("a" + 0.01) + 0.01)`},
		{"0.06 + 1e-2 + a", `((0.06 + 0.01) + "a")`},
		{"9223372036854775807 + 1 + a", `((9223372036854775807 + 1) + "a")`},
		{"a + 2 * 3", `("a" + 6)`},
	}
	for _, tt := range tests {
		q := parse(t, "SELECT "+tt.expr+" FROM t GROUP BY a")
		if got := postKeys(q)[0]; got != tt.key {
			t.Errorf("%s: key %s, want %s", tt.expr, got, tt.key)
		}
	}
}

func TestParse_DateErrors(t *testing.T) {
	t.Parallel()
	tests := []struct{ query, want string }{
		{"SELECT a FROM t WHERE x < DATE '1998-13-01'", `bad date "1998-13-01"`},
		{"SELECT a FROM t WHERE x < CAST('1998' AS date)", `bad date "1998"`},
		{"SELECT a FROM t WHERE x < CAST(1 AS date)", "CAST(... AS DATE) needs a string or date constant"},
		{"SELECT a FROM t WHERE x < CAST('1' AS int)", "CAST supports only AS DATE"},
		{"SELECT a FROM t WHERE x < CAST('1998-01-01' date)", "expected AS"},
		{"SELECT a FROM t WHERE x < DATE '1998-01-01' + INTERVAL '1' fortnight", `unknown INTERVAL unit "fortnight"`},
		{"SELECT a FROM t WHERE x < DATE '1998-01-01' + INTERVAL 'x' day", `bad INTERVAL "x"`},
		{"SELECT a FROM t WHERE x < x + INTERVAL '1' day", "INTERVAL can only be added to or subtracted from a date constant"},
		{"SELECT a FROM t WHERE x < INTERVAL '1' day - DATE '1998-01-01'", "INTERVAL can only be added to or subtracted from a date constant"},
		{"SELECT a FROM t WHERE x < DATE '1998-01-01' * INTERVAL '1' day", "INTERVAL can only be added to or subtracted from a date constant"},
		{"SELECT a FROM t WHERE x < 1" + strings.Repeat("0", 400) + ".5", "bad number"},
	}
	for _, tt := range tests {
		_, err := Parse(tt.query, func(name string) bool { return testColumns[name] })
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want %q", tt.query, err, tt.want)
		}
	}
}

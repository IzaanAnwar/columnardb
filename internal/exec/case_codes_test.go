package exec

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"testing"
	"unicode/utf8"

	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// TestGroupBy_CaseCodesAcrossSegments groups by CASEs of the name column
// and constants, over dictSegments, whose dictionaries overlap and one of
// whose segments stores names plain, and a fourth segment without the
// column. A constant that equals a dictionary entry, or the rewrite of
// one, must share its group, and a name of NULL must stay NULL. Each
// grouping is checked against a brute-force count, alone and with other
// keys, at parallelisms that do and do not cut blocks into spans.
func TestGroupBy_CaseCodesAcrossSegments(t *testing.T) {
	t.Parallel()
	src, all := caseSegments(t)
	col := func(name string) plan.Scalar { return plan.ColRef{Name: name} }
	str := func(s string) plan.Scalar { return plan.Const{Value: s} }
	denseIs := func(op plan.Op, v int64) plan.Expr {
		return plan.CompareExpr{Column: "dense", Op: op, Values: []any{v}}
	}
	denseOf := func(r map[string]any) (int64, bool) {
		d, ok := r["dense"].(int64)
		return d, ok
	}
	// shared is a dictionary string of the first two segments.
	shared := sharedName(all[:200_000], all[200_000:400_000])
	nameOrShared := plan.Case{Whens: []plan.When{{Cond: denseIs(plan.OpLt, 3), Then: col("name")}}, Else: str(shared)}
	nameOrSharedOf := func(r map[string]any) any {
		if d, ok := denseOf(r); ok && d < 3 {
			return r["name"]
		}
		return shared
	}
	firstDigit := regexp.MustCompile(`/(\d)\d*/`)
	cases := []struct {
		label string
		keys  []plan.Scalar
		want  func(r map[string]any) []any
	}{
		{"name or a dictionary string", []plan.Scalar{nameOrShared}, func(r map[string]any) []any {
			return []any{nameOrSharedOf(r)}
		}},
		{"city, name, empty or null", []plan.Scalar{col("city"), plan.Case{Whens: []plan.When{
			{Cond: plan.CompareExpr{Column: "flag", Op: plan.OpEq, Values: []any{true}}, Then: col("name")},
			{Cond: denseIs(plan.OpEq, 6), Then: str("")},
		}}}, func(r map[string]any) []any {
			switch d, ok := denseOf(r); {
			case r["flag"] == true:
				return []any{r["city"], r["name"]}
			case ok && d == 6:
				return []any{r["city"], ""}
			}
			return []any{r["city"], nil}
		}},
		{"two constants, then dense", []plan.Scalar{plan.Case{Whens: []plan.When{
			{Cond: denseIs(plan.OpGt, 1), Then: str("x")},
			{Cond: denseIs(plan.OpEq, 0), Then: col("name")},
		}, Else: str(shared)}, col("dense")}, func(r map[string]any) []any {
			switch d, ok := denseOf(r); {
			case ok && d > 1:
				return []any{"x", r["dense"]}
			case ok && d == 0:
				return []any{r["name"], r["dense"]}
			}
			return []any{shared, r["dense"]}
		}},
		{"length", []plan.Scalar{plan.Call{Fn: "length", Args: []plan.Scalar{
			plan.Case{Whens: []plan.When{{Cond: denseIs(plan.OpLt, 3), Then: col("name")}}, Else: str("ünï")},
		}}}, func(r map[string]any) []any {
			if d, ok := denseOf(r); ok && d < 3 {
				if s, ok := r["name"].(string); ok {
					return []any{int64(utf8.RuneCountInString(s))}
				}
				return []any{nil}
			}
			return []any{int64(3)}
		}},
		{"regexp_replace", []plan.Scalar{plan.Call{Fn: "regexp_replace", Args: []plan.Scalar{nameOrShared, str(`/(\d)\d*/`), str(`/\1/`)}}},
			func(r map[string]any) []any {
				if s, ok := nameOrSharedOf(r).(string); ok {
					return []any{firstDigit.ReplaceAllString(s, "/${1}/")}
				}
				return []any{nil}
			}},
		{"name or city", []plan.Scalar{plan.Case{Whens: []plan.When{{Cond: denseIs(plan.OpLt, 3), Then: col("name")}}, Else: col("city")}},
			func(r map[string]any) []any {
				if d, ok := denseOf(r); ok && d < 3 {
					return []any{r["name"]}
				}
				return []any{r["city"]}
			}},
	}
	aggs := []plan.Agg{{Fn: plan.AggCountAll}, {Fn: plan.AggSum, Column: "dense"}, {Fn: plan.AggMax, Column: "name"}}
	for _, c := range cases {
		names := make([]string, len(c.keys))
		for i := range names {
			names[i] = fmt.Sprintf("k%d", i)
		}
		rows := make([]map[string]any, len(all))
		for i, r := range all {
			rows[i] = map[string]any{"dense": r["dense"], "name": r["name"]}
			for k, v := range c.want(r) {
				rows[i][names[k]] = v
			}
		}
		for _, par := range []int{1, 3, 8} {
			t.Run(fmt.Sprintf("%s parallelism %d", c.label, par), func(t *testing.T) {
				t.Parallel()
				res, err := Run(context.Background(), src, &plan.Query{GroupBy: c.keys, Aggs: aggs, Limit: -1}, par)
				if err != nil {
					t.Fatal(err)
				}
				checkGroups(t, "", res, rows, names)
			})
		}
	}
}

// caseSegments are dictSegments, a segment without the name column,
// whose rows have no name, and one whose dictionary of names has 3
// entries, which the codes of a constant overflow by a bit.
func caseSegments(t *testing.T) (Source, []map[string]any) {
	t.Helper()
	src, all := dictSegments()
	src.Parts = slices.Clip(src.Parts)
	rows := slices.Clip(all)
	var cols []schema.Column
	for _, c := range groupTestSchema.Columns {
		if c.Name != "name" {
			cols = append(cols, c)
		}
	}
	for _, s := range []*schema.Schema{{Version: 1, Columns: cols}, groupTestSchema} {
		recs := make([]map[string]any, 3000)
		for i := range recs {
			recs[i] = map[string]any{"id": int64(len(rows) + i), "dense": int64(i % 7), "city": fmt.Sprintf("c%d", i%5), "flag": i%3 == 0, "name": nil}
			if s == groupTestSchema {
				recs[i]["name"] = fmt.Sprintf("url/%d/", i%3)
			}
		}
		part, err := memPart(s, 1024, recs)
		if err != nil {
			t.Fatal(err)
		}
		if c := part.Seg.ColumnIndex("name"); c >= 0 && part.Seg.Footer.Columns[c].DictLen != 3 {
			t.Fatalf("%d names in the dictionary of 3", part.Seg.Footer.Columns[c].DictLen)
		}
		src.Parts = append(src.Parts, part)
		rows = append(rows, recs...)
	}
	return src, rows
}

// sharedName returns a name of rows a that rows b hold too.
func sharedName(a, b []map[string]any) string {
	names := map[any]bool{}
	for _, r := range a {
		names[r["name"]] = true
	}
	for _, r := range b {
		if s, ok := r["name"].(string); ok && names[s] {
			return s
		}
	}
	panic("no name in common")
}

// TestCodeSource_ThroughStringMaps finds the dictionary codes beneath
// substring and regexp_replace, in any order and over a CASE, so that
// such group keys are interned per code.
func TestCodeSource_ThroughStringMaps(t *testing.T) {
	t.Parallel()
	name := plan.ColRef{Name: "name"}
	str := func(s string) plan.Scalar { return plan.Const{Value: s} }
	num := func(v int64) plan.Scalar { return plan.Const{Value: v} }
	call := func(fn string, args ...plan.Scalar) plan.Scalar { return plan.Call{Fn: fn, Args: args} }
	nameOrX := plan.Case{Whens: []plan.When{{Cond: plan.CompareExpr{Column: "dense", Op: plan.OpLt, Values: []any{int64(3)}}, Then: name}}, Else: str("x")}
	cases := []struct {
		label string
		expr  plan.Scalar
		lits  int
	}{
		{"substring of a CASE", call("substring", nameOrX, num(1), num(3)), 1},
		{"substring of regexp_replace", call("substring", call("regexp_replace", name, str("-"), str("_")), num(2)), 0},
		{"regexp_replace of substring", call("regexp_replace", call("substring", name, num(1), num(2)), str("a"), str("b")), 0},
	}
	for _, c := range cases {
		e, err := compileExpr(groupTestSchema, c.expr)
		if err != nil {
			t.Fatalf("%s: %v", c.label, err)
		}
		input, lits := e.codeSource()
		if input < 0 || e.cols[input].Name != "name" || lits != c.lits {
			t.Errorf("%s: codeSource = %d, %d lits; want the name input, %d lits", c.label, input, lits, c.lits)
		}
	}
	e, err := compileExpr(groupTestSchema, call("length", name))
	if err != nil {
		t.Fatal(err)
	}
	if input, _ := e.codeSource(); input >= 0 {
		t.Errorf("length(name): codeSource = %d, want -1", input)
	}
}

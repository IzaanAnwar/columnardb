package exec

import (
	"fmt"
	"strings"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// The replacements and their results are DuckDB's.
func TestRewrite_MatchesDuckDB(t *testing.T) {
	t.Parallel()
	tests := []struct{ src, pattern, replacement, options, want string }{
		{"aaa", "a", "b", "", "baa"},
		{"aaa", "a", "b", "g", "bbb"},
		{"abc", "(b)", `[\1\0$1]`, "", "a[bb$1]c"},
		{"abc", "b", `\\`, "", `a\c`},
		{"abc", "b", "$0", "", "a$0c"},
		{"abc", "x", "y", "", "abc"},
		{"abc", "", "-", "g", "-a-b-c-"},
		{"ABC", "b", "x", "i", "AxC"},
		{"abab", "b", "x", "gi", "axax"},
		{"ABC", "b", "x", "ic", "ABC"},
		{"a\nb", "a.b", "X", "", "a\nb"},
		{"a\nb", "a.b", "X", "s", "X"},
		{"x\nab", "^ab", "X", "", "x\nab"},
		{"héllo", ".", "x", "g", "xxxxx"},
		{"http://www.example.com/a/b", `^https?://(?:www\.)?([^/]+)/.*$`, `\1`, "", "example.com"},
		{"", "^$", "empty", "", "empty"},
	}
	for _, tt := range tests {
		r, err := compileRewrite(tt.pattern, tt.replacement, tt.options)
		if err != nil {
			t.Fatalf("%q %q %q: %v", tt.pattern, tt.replacement, tt.options, err)
		}
		if got := string(r.apply(nil, []byte(tt.src))); got != tt.want {
			t.Errorf("regexp_replace(%q, %q, %q, %q) = %q, want %q", tt.src, tt.pattern, tt.replacement, tt.options, got, tt.want)
		}
	}
}

func TestRewrite_Errors(t *testing.T) {
	t.Parallel()
	tests := []struct{ pattern, replacement, options, want string }{
		{"(", "x", "", "invalid pattern"},
		{"b", `\x`, "", `\ must be followed by a digit or \`},
		{"b", `q\`, "", `\ at its end`},
		{"(b)", `\2`, "", `\2, but the pattern has 1 groups`},
		{"b", "x", "z", `unsupported option 'z'`},
	}
	for _, tt := range tests {
		_, err := compileRewrite(tt.pattern, tt.replacement, tt.options)
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%q %q %q: err = %v, want %q", tt.pattern, tt.replacement, tt.options, err, tt.want)
		}
	}
}

// A regexp_replace of a dictionary column runs once per code a scratch
// meets in a segment, however many rows and blocks hold the code, and
// strlen reads no string at all.
func TestBatchExpr_StringFunctionsRunPerCode(t *testing.T) {
	t.Parallel()
	var recs []map[string]any
	for i := range 3000 {
		recs = append(recs, map[string]any{"id": int64(i), "name": fmt.Sprintf("n%d", i%40)})
	}
	src := memSource(t, groupTestSchema, 1024, recs)
	seg := src.Parts[0].Seg
	col := seg.ColumnIndex("name")
	call := plan.Call{Fn: "regexp_replace", Args: []plan.Scalar{plan.ColRef{Name: "name"}, plan.Const{Value: `^n(\d+)$`}, plan.Const{Value: `\1`}}}
	e, err := compileExpr(groupTestSchema, plan.Call{Fn: "length", Args: []plan.Scalar{call}})
	if err != nil {
		t.Fatal(err)
	}
	sc := exprScratchPool.Get().(*exprScratch)
	defer putScratch(sc)
	rows := ascendingRows()[:1024]
	for blk := range seg.Footer.NumBlocks() {
		v, err := e.evalRows(seg, blk, []int{col}, rows[:seg.Footer.BlockLen(blk)], sc)
		if err != nil {
			t.Fatal(err)
		}
		for i, n := range v.ints {
			if want := int64(len(fmt.Sprint((blk*1024 + i) % 40))); n != want {
				t.Fatalf("block %d row %d: length = %d, want %d", blk, i, n, want)
			}
		}
	}
	if m := sc.memos[e.root.x.memo]; len(m.table.ends) != 40 {
		t.Errorf("regexp_replace ran %d times over 40 codes", len(m.table.ends))
	}
}

// A pooled scratch must not keep a segment's bytes alive: without a
// memory map they are the segment's whole buffer.
func TestExprScratch_ForgetsSegmentBytes(t *testing.T) {
	t.Parallel()
	var recs []map[string]any
	for i := range 5000 {
		recs = append(recs, map[string]any{"id": int64(i), "name": fmt.Sprintf("unique-%d", i)})
	}
	seg := memSource(t, groupTestSchema, 1024, recs).Parts[0].Seg
	col := seg.ColumnIndex("name")
	if seg.Footer.Columns[col].StrKind != format.StrPlain {
		t.Fatal("name must be stored plain")
	}
	call := plan.Call{Fn: "regexp_replace", Args: []plan.Scalar{plan.ColRef{Name: "name"}, plan.Const{Value: "-"}, plan.Const{Value: "_"}}}
	e, err := compileExpr(groupTestSchema, call)
	if err != nil {
		t.Fatal(err)
	}
	sc := new(exprScratch)
	if _, err := e.evalRows(seg, 0, []int{col}, ascendingRows()[:1024], sc); err != nil {
		t.Fatal(err)
	}
	sc.arena = make([]byte, 0, maxRetainedBytes+1)
	sc.forget()
	for i, in := range sc.inputs {
		if in.strs != nil || in.table != nil || in.ints != nil || in.valid != nil {
			t.Errorf("input %d still holds %d strings", i, len(in.strs))
		}
	}
	if cap(sc.arena) > maxRetainedBytes {
		t.Errorf("the arena keeps %d bytes", cap(sc.arena))
	}
	if sc.blkRows != nil {
		t.Error("the scratch keeps the batch's rows")
	}
}

// The scan folds to NULL exactly what isNullScalar, which typing after
// aggregation uses too, calls NULL.
func TestIsNullScalar_MatchesFolding(t *testing.T) {
	t.Parallel()
	col := func(n string) plan.Scalar { return plan.ColRef{Name: n} }
	null := plan.Const{Value: nil}
	str := func(s string) plan.Scalar { return plan.Const{Value: s} }
	call := func(fn string, args ...plan.Scalar) plan.Scalar { return plan.Call{Fn: fn, Args: args} }
	when := func(then plan.Scalar) plan.When {
		return plan.When{Cond: plan.Eq("id", int64(1)), Then: then}
	}
	exprs := []plan.Scalar{
		col("id"), null, plan.Neg{X: null}, plan.Arith{Op: plan.ArithAdd, L: col("id"), R: null},
		plan.Arith{Op: plan.ArithMul, L: plan.Arith{Op: plan.ArithSub, L: null, R: col("id")}, R: col("price")},
		call("length", null), call("length", col("name")), call("strlen", call("regexp_replace", col("name"), null, str("x"))),
		call("regexp_replace", col("name"), str("a"), null), call("regexp_replace", col("name"), str("a"), str("b"), null),
		call("regexp_replace", col("name"), str("a"), str("b")), call("date_trunc", str("day"), null),
		call("extract", str("year"), plan.Arith{Op: plan.ArithAdd, L: null, R: plan.Const{Value: int64(1)}}),
		plan.Case{Whens: []plan.When{when(null)}}, plan.Case{Whens: []plan.When{when(null)}, Else: call("length", null)},
		plan.Case{Whens: []plan.When{when(null)}, Else: col("id")}, plan.Case{Whens: []plan.When{when(col("id"))}},
		plan.Arith{Op: plan.ArithAdd, L: col("id"), R: plan.Case{Whens: []plan.When{when(null)}}},
	}
	for _, s := range exprs {
		e, err := compileExpr(groupTestSchema, plan.Arith{Op: plan.ArithAdd, L: plan.Const{Value: int64(0)}, R: col("id")})
		if err != nil {
			t.Fatal(err)
		}
		var cols []string
		if err := exprColumns(s, &cols); err != nil {
			t.Fatal(err)
		}
		for _, c := range cols {
			ci, _ := groupTestSchema.Lookup(c)
			e.cols = append(e.cols, ci)
		}
		n, err := e.bind(s)
		if err != nil {
			t.Fatalf("%s: %v", plan.Name(s, nil), err)
		}
		if n.isNull() != isNullScalar(s) {
			t.Errorf("%s: folds to NULL %v, isNullScalar %v", plan.Name(s, nil), n.isNull(), isNullScalar(s))
		}
	}
}

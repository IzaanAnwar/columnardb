package plan

import "testing"

func TestKey_TellsApartWhatComputesDifferentValues(t *testing.T) {
	t.Parallel()
	scalars := []Scalar{
		Const{int64(1)}, Const{1.0}, Const{"1"}, ColRef{"1"},
		Const{nil}, ColRef{"NULL"}, Const{true}, ColRef{"TRUE"},
		Const{"a'b"}, ColRef{"a'b"}, ColRef{`a"b`},
		Arith{ArithSub, ColRef{"a"}, Const{int64(1)}}, ColRef{"(a - 1)"}, ColRef{`"a" - 1`},
		Arith{ArithSub, Arith{ArithSub, ColRef{"a"}, ColRef{"b"}}, ColRef{"c"}},
		Arith{ArithSub, ColRef{"a"}, Arith{ArithSub, ColRef{"b"}, ColRef{"c"}}},
		Neg{ColRef{"a"}}, Const{int64(-1)}, AggRef{0}, AggRef{1},
		Call{"f", []Scalar{ColRef{"a"}, ColRef{"b"}}}, Call{"f", []Scalar{ColRef{"a, b"}}},
	}
	seen := map[string]int{}
	for i, s := range scalars {
		k := Key(s)
		if j, ok := seen[k]; ok {
			t.Errorf("%#v and %#v share the key %s", scalars[j], s, k)
		}
		seen[k] = i
	}
	if Key(Arith{ArithAdd, ColRef{"a"}, Const{int64(2)}}) != Key(Arith{ArithAdd, ColRef{"a"}, Const{int64(2)}}) {
		t.Error("equal scalars have different keys")
	}
}

func TestAggKey_IgnoresAlias(t *testing.T) {
	t.Parallel()
	a, b := Agg{Fn: AggSum, Column: "x", Alias: "s"}, Agg{Fn: AggSum, Column: "x"}
	if AggKey(a) != AggKey(b) || AggKey(a) == AggKey(Agg{Fn: AggSum, Column: "y"}) {
		t.Error("aggregate keys must follow what is computed, not the alias")
	}
	if AggKey(Agg{Fn: AggCount, Column: "x"}) == AggKey(Agg{Fn: AggCountDistinct, Column: "x"}) {
		t.Error("count and count distinct share a key")
	}
	plus := func(c any) Agg { return Agg{Fn: AggSum, Arg: Arith{ArithAdd, ColRef{"x"}, Const{c}}} }
	if AggKey(plus(int64(1))) != AggKey(plus(int64(1))) || AggKey(plus(int64(1))) == AggKey(plus(1.0)) || AggKey(plus(int64(0))) == AggKey(Agg{Fn: AggSum, Column: "x"}) {
		t.Error("aggregate keys of expressions must follow the expression")
	}
}

func TestName(t *testing.T) {
	t.Parallel()
	aggs := []Agg{{Fn: AggSum, Column: "x", Alias: "s"}, {Fn: AggCountAll}}
	if got := Name(Arith{ArithDiv, AggRef{0}, AggRef{1}}, aggs); got != "(sum(x) / count(*))" {
		t.Errorf("name = %s", got)
	}
	if got := Name(AggRef{0}, []Agg{{Fn: AggSum, Arg: Arith{ArithAdd, ColRef{"x"}, Const{int64(1)}}}}); got != "sum((x + 1))" {
		t.Errorf("name = %s", got)
	}
	if got := Name(ColRef{"Client IP"}, nil); got != "Client IP" {
		t.Errorf("name = %s", got)
	}
}

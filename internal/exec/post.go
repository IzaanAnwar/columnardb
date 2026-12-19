package exec

import (
	"cmp"
	"fmt"
	"strings"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// groupEnv evaluates expressions over an aggregate's result, a whole
// column at a time: a group column, found by the key of the expression it
// groups by, or an aggregate, at one value per group.
type groupEnv struct {
	n       int
	keys    map[string]*vector.Vector
	aggs    []*vector.Vector
	aggDefs []plan.Agg
	// mask, when not nil, marks the groups whose values are used, as by a
	// CASE branch or a later term of AND or OR: values elsewhere read as
	// null, so that no operation fails on a group that does not use it.
	mask bitset.Bits
}

// within returns e restricted to the groups of mask.
func (e *groupEnv) within(mask bitset.Bits) *groupEnv {
	sub := *e
	sub.mask = mask.Clone()
	if e.mask != nil {
		sub.mask.And(e.mask)
	}
	return &sub
}

// masked returns v as e sees it: null outside e's groups.
func (e *groupEnv) masked(v *vector.Vector) *vector.Vector {
	if e.mask == nil {
		return v
	}
	c := *v
	c.Valid = e.mask.Clone()
	if v.Valid != nil {
		c.Valid.And(v.Valid)
	}
	return &c
}

func (e *groupEnv) eval(s plan.Scalar) (*vector.Vector, error) {
	if v, ok := e.keys[plan.Key(s)]; ok {
		return e.masked(v), nil
	}
	switch x := s.(type) {
	case plan.ColRef:
		return nil, fmt.Errorf("%q is neither grouped nor aggregated", x.Name)
	case plan.Const:
		return e.masked(constVector(x.Value, e.n)), nil
	case plan.AggRef:
		if x.Index < 0 || x.Index >= len(e.aggs) {
			return nil, fmt.Errorf("aggregate #%d does not exist", x.Index)
		}
		return e.masked(e.aggs[x.Index]), nil
	case plan.Neg:
		v, err := e.eval(x.X)
		if err != nil {
			return nil, err
		}
		return evalNeg(v, plan.Name(s, e.aggDefs))
	case plan.Arith:
		l, err := e.eval(x.L)
		if err != nil {
			return nil, err
		}
		r, err := e.eval(x.R)
		if err != nil {
			return nil, err
		}
		return evalArith(x.Op, l, r, plan.Name(s, e.aggDefs))
	case plan.Call:
		if isStringFn(x.Fn) {
			if len(x.Args) == 0 {
				return nil, fmt.Errorf("%s takes arguments", x.Fn)
			}
			v, err := e.eval(x.Args[0])
			if err != nil {
				return nil, err
			}
			return evalStringCall(x, v)
		}
		fn, unit, err := timeCall(x)
		if err != nil {
			return nil, err
		}
		v, err := e.eval(x.Args[1])
		if err != nil {
			return nil, err
		}
		return evalTimeCall(fn, unit, v, plan.Name(s, e.aggDefs))
	case plan.Case:
		return e.evalCase(x)
	}
	return nil, fmt.Errorf("unsupported expression %T", s)
}

// evalCase evaluates a CASE per group: each condition over the groups no
// earlier one chose, and each branch over the groups that chose it.
func (e *groupEnv) evalCase(c plan.Case) (*vector.Vector, error) {
	name := plan.Name(c, e.aggDefs)
	left := bitset.Ones(e.n)
	chosen := make([]int, e.n)
	for i := range chosen {
		chosen[i] = -1
	}
	var takes []bitset.Bits
	branches := make([]plan.Scalar, 0, len(c.Whens)+1)
	for _, w := range c.Whens {
		t, err := e.within(left).cond(w.Cond)
		if err != nil {
			return nil, err
		}
		take := t.isTrue.Clone()
		take.And(left)
		left.AndNot(take)
		take.ForEach(func(i int) { chosen[i] = len(branches) })
		branches = append(branches, w.Then)
		takes = append(takes, take)
	}
	if c.Else != nil {
		left.ForEach(func(i int) { chosen[i] = len(branches) })
		branches = append(branches, c.Else)
		takes = append(takes, left)
	}
	vals := make([]*vector.Vector, len(branches))
	for i, b := range branches {
		v, err := e.within(takes[i]).eval(b)
		if err != nil {
			return nil, err
		}
		vals[i] = v
	}
	typ, err := caseType(name, len(branches), func(i int) (schema.ColumnType, bool) {
		k, isConst := branches[i].(plan.Const)
		return vals[i].Type, isConst && k.Value == nil
	})
	if err != nil {
		return nil, err
	}
	if typ == "" {
		return constVector(nil, e.n), nil
	}
	out := vector.New(typ, e.n)
	for i, b := range chosen {
		if b < 0 || vals[b].IsNull(i) {
			out.AppendNull()
			continue
		}
		if v := vals[b]; typ == schema.TypeFloat64 && v.Type != schema.TypeFloat64 {
			out.AppendFloat(float64(v.Ints[i]))
		} else {
			out.AppendFrom(v, i)
		}
	}
	return out, nil
}

// checkPostCalls binds the calls of the expressions computed after
// aggregation, so that a bad one, such as an invalid pattern, fails before
// the scan.
func checkPostCalls(q *plan.Query) error {
	for _, p := range q.Post {
		if err := checkCalls(p.Value); err != nil {
			return err
		}
	}
	return checkConditionCalls(q.Having)
}

func checkConditionCalls(x plan.Expr) error {
	switch c := x.(type) {
	case plan.AndExpr, plan.OrExpr:
		terms, _ := junctionTerms(c)
		for _, t := range terms {
			if err := checkConditionCalls(t); err != nil {
				return err
			}
		}
	case plan.NotExpr:
		return checkConditionCalls(c.Term)
	case plan.CompareScalar:
		for _, a := range c.Args {
			if err := checkCalls(a); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkCalls(s plan.Scalar) error {
	switch x := s.(type) {
	case plan.Arith:
		if err := checkCalls(x.L); err != nil {
			return err
		}
		return checkCalls(x.R)
	case plan.Neg:
		return checkCalls(x.X)
	case plan.Call:
		var err error
		if isStringFn(x.Fn) {
			_, err = bindStringCall(x)
		} else {
			_, _, err = timeCall(x)
		}
		if err != nil {
			return err
		}
		for _, a := range x.Args {
			if err := checkCalls(a); err != nil {
				return err
			}
		}
	case plan.Case:
		for _, w := range x.Whens {
			if err := checkConditionCalls(w.Cond); err != nil {
				return err
			}
			if err := checkCalls(w.Then); err != nil {
				return err
			}
		}
		if x.Else != nil {
			return checkCalls(x.Else)
		}
	}
	return nil
}

func constVector(value any, n int) *vector.Vector {
	switch x := value.(type) {
	case int64:
		v := &vector.Vector{Type: schema.TypeInt64, N: n, Ints: make([]int64, n)}
		for i := range v.Ints {
			v.Ints[i] = x
		}
		return v
	case float64:
		v := &vector.Vector{Type: schema.TypeFloat64, N: n, Floats: make([]float64, n)}
		for i := range v.Floats {
			v.Floats[i] = x
		}
		return v
	case string:
		v := &vector.Vector{Type: schema.TypeString, N: n, Strs: make([]string, n)}
		for i := range v.Strs {
			v.Strs[i] = x
		}
		return v
	case bool:
		v := &vector.Vector{Type: schema.TypeBool, N: n, Bools: bitset.New(n)}
		if x {
			v.Bools = bitset.Ones(n)
		}
		return v
	}
	return &vector.Vector{Type: schema.TypeInt64, N: n, Ints: make([]int64, n), Valid: bitset.New(n)}
}

// truth is a condition's value per group in SQL's three-valued logic: a
// group in neither set is unknown, as a comparison with null is.
type truth struct {
	isTrue, isFalse bitset.Bits
}

func (e *groupEnv) cond(x plan.Expr) (truth, error) {
	switch c := x.(type) {
	case plan.AndExpr, plan.OrExpr:
		terms, isAnd := junctionTerms(c)
		out := truth{isTrue: bitset.New(e.n), isFalse: bitset.New(e.n)}
		if isAnd {
			out.isTrue.SetAll(e.n)
		} else {
			out.isFalse.SetAll(e.n)
		}
		// A term is evaluated only for the groups the terms before it
		// left undecided.
		open := bitset.Ones(e.n)
		for _, t := range terms {
			v, err := e.within(open).cond(t)
			if err != nil {
				return truth{}, err
			}
			if isAnd {
				out.isTrue.And(v.isTrue)
				out.isFalse.Or(v.isFalse)
				open.AndNot(out.isFalse)
			} else {
				out.isTrue.Or(v.isTrue)
				out.isFalse.And(v.isFalse)
				open.AndNot(out.isTrue)
			}
		}
		return out, nil
	case plan.NotExpr:
		v, err := e.cond(c.Term)
		return truth{isTrue: v.isFalse, isFalse: v.isTrue}, err
	case plan.CompareExpr:
		args := []plan.Scalar{plan.ColRef{Name: c.Column}}
		for _, v := range c.Values {
			args = append(args, plan.Const{Value: v})
		}
		return e.compare(plan.CompareScalar{Op: c.Op, Args: args})
	case plan.CompareScalar:
		return e.compare(c)
	}
	return truth{}, fmt.Errorf("unsupported condition %T", x)
}

func junctionTerms(x plan.Expr) ([]plan.Expr, bool) {
	if a, ok := x.(plan.AndExpr); ok {
		return a.Terms, true
	}
	return x.(plan.OrExpr).Terms, false
}

func (e *groupEnv) compare(c plan.CompareScalar) (truth, error) {
	if len(c.Args) == 0 {
		return truth{}, fmt.Errorf("comparison without operands")
	}
	vals := make([]*vector.Vector, len(c.Args))
	for i, a := range c.Args {
		v, err := e.eval(a)
		if err != nil {
			return truth{}, err
		}
		vals[i] = v
	}
	if err := timestampLiterals(c.Args, vals); err != nil {
		return truth{}, err
	}
	x := vals[0]
	switch c.Op {
	case plan.OpIsNull:
		valid := bitset.Ones(e.n)
		if x.Valid != nil {
			valid = x.Valid.Clone()
		}
		isNull := valid.Clone()
		isNull.Not(e.n)
		return truth{isTrue: isNull, isFalse: valid}, nil
	case plan.OpBetween:
		if len(vals) != 3 {
			return truth{}, fmt.Errorf("BETWEEN needs two bounds")
		}
		lo, err := compareVectors(plan.OpGe, x, vals[1])
		if err != nil {
			return truth{}, err
		}
		hi, err := compareVectors(plan.OpLe, x, vals[2])
		if err != nil {
			return truth{}, err
		}
		lo.isTrue.And(hi.isTrue)
		lo.isFalse.Or(hi.isFalse)
		return lo, nil
	case plan.OpIn:
		out := truth{isTrue: bitset.New(e.n), isFalse: bitset.Ones(e.n)}
		for _, v := range vals[1:] {
			t, err := compareVectors(plan.OpEq, x, v)
			if err != nil {
				return truth{}, err
			}
			out.isTrue.Or(t.isTrue)
			out.isFalse.And(t.isFalse)
		}
		return out, nil
	case plan.OpPrefix, plan.OpContains:
		return matchStrings(c.Op, x, c.Args[1])
	}
	if len(vals) != 2 {
		return truth{}, fmt.Errorf("comparison needs two operands")
	}
	return compareVectors(c.Op, x, vals[1])
}

// timestampLiterals reads a string literal compared with a timestamp as a
// time, as filters do.
func timestampLiterals(args []plan.Scalar, vals []*vector.Vector) error {
	isTime := false
	for _, v := range vals {
		isTime = isTime || v.Type == schema.TypeTimestamp
	}
	if !isTime {
		return nil
	}
	for i, a := range args {
		c, ok := a.(plan.Const)
		s, isStr := c.Value.(string)
		if !ok || !isStr {
			continue
		}
		t, err := ParseTime(s)
		if err != nil {
			return err
		}
		vals[i] = constVector(t.UnixMilli(), vals[i].N)
		vals[i].Type = schema.TypeTimestamp
	}
	return nil
}

func compareVectors(op plan.Op, a, b *vector.Vector) (truth, error) {
	n := a.N
	c := make([]int8, n)
	isInt := func(t schema.ColumnType) bool { return t == schema.TypeInt64 || t == schema.TypeTimestamp }
	switch {
	case isInt(a.Type) && isInt(b.Type):
		compareSlices(c, a.Ints, b.Ints)
	case (isInt(a.Type) || a.Type == schema.TypeFloat64) && (isInt(b.Type) || b.Type == schema.TypeFloat64):
		compareSlices(c, asFloats(a), asFloats(b))
	case a.Type == schema.TypeString && b.Type == schema.TypeString:
		compareSlices(c, a.Strs, b.Strs)
	case a.Type == schema.TypeBool && b.Type == schema.TypeBool:
		for i := range c {
			c[i] = int8(b2i(a.Bools.Get(i)) - b2i(b.Bools.Get(i)))
		}
	default:
		return truth{}, fmt.Errorf("cannot compare a %s value with a %s value", a.Type, b.Type)
	}
	holds := map[plan.Op]func(int8) bool{
		plan.OpEq: func(x int8) bool { return x == 0 },
		plan.OpNe: func(x int8) bool { return x != 0 },
		plan.OpLt: func(x int8) bool { return x < 0 },
		plan.OpLe: func(x int8) bool { return x <= 0 },
		plan.OpGt: func(x int8) bool { return x > 0 },
		plan.OpGe: func(x int8) bool { return x >= 0 },
	}[op]
	if holds == nil {
		return truth{}, fmt.Errorf("unsupported comparison")
	}
	out := truth{isTrue: bitset.New(n), isFalse: bitset.New(n)}
	for i, x := range c {
		if holds(x) {
			out.isTrue.Set(i)
		} else {
			out.isFalse.Set(i)
		}
	}
	out.mask(bothValid(a.Valid, b.Valid, n))
	return out, nil
}

func compareSlices[T cmp.Ordered](out []int8, a, b []T) {
	for i := range out {
		out[i] = int8(cmp.Compare(a[i], b[i]))
	}
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (t truth) mask(valid bitset.Bits) {
	if valid != nil {
		t.isTrue.And(valid)
		t.isFalse.And(valid)
	}
}

func matchStrings(op plan.Op, x *vector.Vector, pattern plan.Scalar) (truth, error) {
	c, _ := pattern.(plan.Const)
	p, ok := c.Value.(string)
	if !ok || x.Type != schema.TypeString {
		return truth{}, fmt.Errorf("LIKE needs a string value and a string pattern")
	}
	match := strings.HasPrefix
	if op == plan.OpContains {
		match = strings.Contains
	}
	out := truth{isTrue: bitset.New(x.N), isFalse: bitset.New(x.N)}
	for i, s := range x.Strs[:x.N] {
		if match(s, p) {
			out.isTrue.Set(i)
		} else {
			out.isFalse.Set(i)
		}
	}
	out.mask(x.Valid)
	return out, nil
}

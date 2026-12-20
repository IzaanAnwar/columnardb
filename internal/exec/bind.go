package exec

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

type leafKind uint8

const (
	leafUnknown leafKind = iota
	// leafRange: lo <= value <= hi, in the column's domain (ints for int64,
	// timestamp and bool columns; floats; strings with optional bounds).
	leafRange
	leafIntSet
	leafStrSet
	leafNull
	leafPrefix
	leafContains
	leafLike
	// leafExpr is a condition over expressions, which pred evaluates.
	leafExpr
)

// leaf is a bound comparison on one column. With negate set it selects the
// non-null rows the comparison rejects; leafNull with negate is NOT NULL.
type leaf struct {
	col    schema.Column
	kind   leafKind
	negate bool

	lo, hi   int64
	flo, fhi float64

	strLo, strHi         string
	hasStrLo, hasStrHi   bool
	isStrLoIn, isStrHiIn bool

	ints []int64
	strs []string
	str  string
	like *likeMatcher
	pred *predicate
}

type nodeKind uint8

const (
	nodeUnknown nodeKind = iota
	nodeTrue
	nodeFalse
	nodeLeaf
	nodeAnd
	nodeOr
)

type node struct {
	kind nodeKind
	leaf *leaf
	kids []*node
	// hasPredicate is set when the node evaluates an expression, which
	// is evaluated over only the rows the node's caller keeps.
	hasPredicate bool
}

var (
	trueNode  = &node{kind: nodeTrue}
	falseNode = &node{kind: nodeFalse}
)

func bindFilter(s *schema.Schema, e plan.Expr) (*node, error) {
	if e == nil {
		return trueNode, nil
	}
	return bindExpr(s, e, false)
}

func bindExpr(s *schema.Schema, e plan.Expr, negate bool) (*node, error) {
	switch x := e.(type) {
	case plan.CompareExpr:
		col, ok := s.Lookup(x.Column)
		if !ok {
			return nil, fmt.Errorf("%w: %q", plan.ErrUnknownColumn, x.Column)
		}
		n, err := bindCompare(col, x, negate)
		if err != nil {
			return nil, fmt.Errorf("filter on %q: %w", x.Column, err)
		}
		return n, nil
	case plan.NotExpr:
		return bindExpr(s, x.Term, !negate)
	case plan.AndExpr:
		return bindJunction(s, x.Terms, negate, nodeAnd)
	case plan.OrExpr:
		return bindJunction(s, x.Terms, negate, nodeOr)
	case plan.CompareScalar:
		return bindPredicate(s, x, negate)
	case nil:
		return nil, fmt.Errorf("nil filter term")
	}
	return nil, fmt.Errorf("unsupported filter %T", e)
}

// bindJunction applies De Morgan's laws while binding: NOT (a AND b) is
// bound as (NOT a) OR (NOT b), so negation only ever reaches leaves.
func bindJunction(s *schema.Schema, terms []plan.Expr, negate bool, kind nodeKind) (*node, error) {
	if negate {
		kind = nodeAnd + nodeOr - kind
	}
	out := &node{kind: kind}
	for _, t := range terms {
		k, err := bindExpr(s, t, negate)
		if err != nil {
			return nil, err
		}
		out.kids = append(out.kids, k)
	}
	n := simplify(out)
	if n == out {
		n.hasPredicate = slices.ContainsFunc(n.kids, func(k *node) bool { return k.hasPredicate })
	}
	if n.kind == nodeAnd {
		// An AND evaluates predicates last, over only the rows its other
		// terms keep.
		slices.SortStableFunc(n.kids, func(a, b *node) int { return cmp.Compare(btoi(a.hasPredicate), btoi(b.hasPredicate)) })
	}
	return n, nil
}

func simplify(n *node) *node {
	if n.kind != nodeAnd && n.kind != nodeOr {
		return n
	}
	absorbing, neutral := falseNode, trueNode
	if n.kind == nodeOr {
		absorbing, neutral = trueNode, falseNode
	}
	kids := make([]*node, 0, len(n.kids))
	for _, k := range n.kids {
		switch {
		case k.kind == absorbing.kind:
			return absorbing
		case k.kind == neutral.kind:
		case k.kind == n.kind:
			kids = append(kids, k.kids...)
		default:
			kids = append(kids, k)
		}
	}
	switch len(kids) {
	case 0:
		return neutral
	case 1:
		return kids[0]
	}
	n.kids = kids
	return n
}

func bindCompare(col schema.Column, x plan.CompareExpr, negate bool) (*node, error) {
	if x.Op == plan.OpIsNull {
		return leafNode(&leaf{col: col, kind: leafNull, negate: negate}), nil
	}
	want := 1
	switch x.Op {
	case plan.OpBetween:
		want = 2
	case plan.OpIn, plan.OpLike:
		want = -1
	}
	if want >= 0 && len(x.Values) != want {
		return nil, fmt.Errorf("expected %d value(s), got %d", want, len(x.Values))
	}
	for _, v := range x.Values {
		if v == nil {
			return nil, fmt.Errorf("comparing with nil is never true; use IsNull")
		}
	}
	switch col.Type {
	case schema.TypeInt64, schema.TypeTimestamp, schema.TypeBool:
		return bindIntCompare(col, x, negate)
	case schema.TypeFloat64:
		return bindFloatCompare(col, x, negate)
	case schema.TypeString:
		return bindStringCompare(col, x, negate)
	}
	return nil, fmt.Errorf("unsupported column type %s", col.Type)
}

// isStringMatch reports whether op is a LIKE, which needs a string.
func isStringMatch(op plan.Op) bool {
	return op == plan.OpPrefix || op == plan.OpContains || op == plan.OpLike
}

func leafNode(l *leaf) *node { return &node{kind: nodeLeaf, leaf: l} }

// emptyMatch is a comparison no value satisfies: false, or NOT NULL when
// negated.
func emptyMatch(col schema.Column, negate bool) *node {
	if !negate {
		return falseNode
	}
	return leafNode(&leaf{col: col, kind: leafNull, negate: true})
}

func bindIntCompare(col schema.Column, x plan.CompareExpr, negate bool) (*node, error) {
	if isStringMatch(x.Op) {
		return nil, fmt.Errorf("LIKE, HasPrefix and Contains need a string column, %q is %s", col.Name, col.Type)
	}
	if x.Op == plan.OpIn {
		set := make([]int64, 0, len(x.Values))
		for _, v := range x.Values {
			b, err := toIntBound(col.Type, v)
			if err != nil {
				return nil, err
			}
			if b.isExact {
				set = append(set, b.value)
			}
		}
		slices.Sort(set)
		set = slices.Compact(set)
		if len(set) == 0 {
			return emptyMatch(col, negate), nil
		}
		return leafNode(&leaf{col: col, kind: leafIntSet, negate: negate, ints: set}), nil
	}
	lo, hi, err := intRange(col.Type, x)
	if err != nil {
		return nil, err
	}
	if x.Op == plan.OpNe {
		negate = !negate
	}
	if lo > hi {
		return emptyMatch(col, negate), nil
	}
	return leafNode(&leaf{col: col, kind: leafRange, negate: negate, lo: lo, hi: hi}), nil
}

func intRange(t schema.ColumnType, x plan.CompareExpr) (lo, hi int64, err error) {
	b, err := toIntBound(t, x.Values[0])
	if err != nil {
		return 0, 0, err
	}
	lo, hi = math.MinInt64, math.MaxInt64
	switch x.Op {
	case plan.OpEq, plan.OpNe:
		if !b.isExact {
			return 1, 0, nil
		}
		lo, hi = b.value, b.value
	case plan.OpLt:
		hi, err = b.below()
	case plan.OpLe:
		hi, err = b.atMost()
	case plan.OpGt:
		lo, err = b.above()
	case plan.OpGe:
		lo, err = b.atLeast()
	case plan.OpBetween:
		lo, err = b.atLeast()
		if err == nil {
			var b2 intBound
			if b2, err = toIntBound(t, x.Values[1]); err == nil {
				hi, err = b2.atMost()
			}
		}
	}
	if errors.Is(err, errEmptyRange) {
		return 1, 0, nil
	}
	return lo, hi, err
}

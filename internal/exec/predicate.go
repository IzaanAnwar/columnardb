package exec

import (
	"fmt"

	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// predicate is a condition the scan cannot run as a column compared with
// constants, such as l_commitdate < l_receiptdate or substring(c_phone,
// 1, 2) IN ('13', '31'). Its operands are evaluated with batchExpr, a
// batch of rows at a time, over only the rows of a block that the rest of
// an AND keeps; a predicate is bound after its siblings for that reason.
type predicate struct {
	op   plan.Op
	name string
	// expr holds the columns and registers its operands share.
	expr *batchExpr
	args []*exprNode
	kind compareKind
	// isStringTest is set when the predicate compares a string with
	// constants, so that test decides each string, and a dictionary's
	// codes are decided once each.
	isStringTest bool
	test         func(s []byte) bool
	// reg is the first of the predicate's bit registers, and memo the
	// scratch memo of its decided codes.
	reg  int
	memo int
}

// compareKind is the domain two operands are compared in.
type compareKind uint8

const (
	kindInts compareKind = iota
	kindFloats
	kindStrings
)

// predicateBitRegs is the number of bit registers a predicate evaluates
// with: its true and false rows, and those of one more comparison.
const predicateBitRegs = 4

// bindPredicate binds a comparison of expressions as a filter leaf. A
// comparison with a NULL operand is never true or false, so it selects no
// row, negated or not.
func bindPredicate(s *schema.Schema, c plan.CompareScalar, negate bool) (*node, error) {
	if len(c.Args) == 0 {
		return nil, fmt.Errorf("a comparison without operands")
	}
	p := &predicate{op: c.Op, name: plan.Name(c.Args[0], nil)}
	var names []string
	for _, a := range c.Args {
		if err := scalarColumns(a, &names, false); err != nil {
			return nil, err
		}
	}
	p.expr = &batchExpr{schema: s}
	for _, name := range names {
		col, ok := s.Lookup(name)
		if !ok {
			return nil, fmt.Errorf("%w: %q", plan.ErrUnknownColumn, name)
		}
		p.expr.cols = append(p.expr.cols, col)
	}
	operands := c.Args
	if isStringMatch(c.Op) {
		operands = c.Args[:1]
	}
	for _, a := range operands {
		nd, err := p.expr.node(a)
		if err != nil {
			return nil, err
		}
		p.args = append(p.args, nd)
	}
	if err := p.checkOperands(c); err != nil {
		return nil, fmt.Errorf("filter on %s: %w", p.name, err)
	}
	if c.Op == plan.OpIsNull && p.args[0].isNull() {
		return constantNode(!negate), nil
	}
	for _, a := range p.args {
		if a.isNull() {
			return falseNode, nil
		}
	}
	p.reg, p.memo = p.expr.regs, p.expr.memos
	p.expr.regs += predicateBitRegs
	p.expr.memos++
	n := leafNode(&leaf{kind: leafExpr, negate: negate, pred: p})
	n.hasPredicate = true
	return n, nil
}

func constantNode(isTrue bool) *node {
	if isTrue {
		return trueNode
	}
	return falseNode
}

// checkOperands checks the operands' types and settles how they compare:
// a string constant compared with a timestamp is read as a time, as in a
// column's filter, and integers compared with floats are compared as
// floats.
func (p *predicate) checkOperands(c plan.CompareScalar) error {
	if err := p.checkArity(len(c.Args)); err != nil {
		return err
	}
	switch {
	case c.Op == plan.OpIsNull:
		return nil
	case isStringMatch(c.Op):
		return p.bindMatch(c)
	}
	if err := p.readTimeLiterals(); err != nil {
		return err
	}
	var first schema.ColumnType
	for _, a := range p.args {
		switch t := a.typ; {
		case a.isNull():
		case first == "":
			first = t
		case t != first && !(isNumber(t) && isNumber(first)):
			return fmt.Errorf("cannot compare a %s value with a %s value", first, t)
		}
		switch a.typ {
		case schema.TypeFloat64:
			p.kind = kindFloats
		case schema.TypeString:
			p.kind = kindStrings
		}
	}
	if p.kind == kindStrings {
		p.bindStringTest()
	}
	return nil
}

func (p *predicate) checkArity(n int) error {
	want := 2
	switch p.op {
	case plan.OpIsNull:
		want = 1
	case plan.OpBetween:
		want = 3
	case plan.OpIn:
		if n < 2 {
			return fmt.Errorf("IN needs a value")
		}
		return nil
	case plan.OpLike:
		if n != 2 && n != 3 {
			return fmt.Errorf("LIKE needs a pattern")
		}
		return nil
	}
	if n != want {
		return fmt.Errorf("expected %d operands, got %d", want, n)
	}
	return nil
}

func isNumber(t schema.ColumnType) bool {
	return t == schema.TypeInt64 || t == schema.TypeFloat64
}

// readTimeLiterals makes the string constants compared with a timestamp
// times.
func (p *predicate) readTimeLiterals() error {
	hasTime := false
	for _, a := range p.args {
		hasTime = hasTime || a.typ == schema.TypeTimestamp
	}
	for _, a := range p.args {
		if !hasTime || !a.isConst || a.typ != schema.TypeString {
			continue
		}
		t, err := ParseTime(string(a.cs))
		if err != nil {
			return err
		}
		a.typ, a.ci, a.cs = schema.TypeTimestamp, t.UnixMilli(), nil
	}
	return nil
}

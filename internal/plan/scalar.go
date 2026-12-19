package plan

import (
	"strconv"
	"strings"
)

// Scalar is a value computed for each row or, after aggregation, for each
// group.
type Scalar interface {
	scalarNode()
}

// ColRef is a column's value. After aggregation it names a group column.
type ColRef struct{ Name string }

// Const is a literal: int64, float64, string, bool, or nil for NULL.
type Const struct{ Value any }

type ArithOp uint8

const (
	ArithUnknown ArithOp = iota
	ArithAdd
	ArithSub
	ArithMul
	ArithDiv
	ArithMod
)

var arithSymbols = [...]string{ArithAdd: "+", ArithSub: "-", ArithMul: "*", ArithDiv: "/", ArithMod: "%"}

func (op ArithOp) String() string {
	if int(op) < len(arithSymbols) && arithSymbols[op] != "" {
		return arithSymbols[op]
	}
	return "?"
}

// Arith is L Op R.
type Arith struct {
	Op   ArithOp
	L, R Scalar
}

// Neg is -X.
type Neg struct{ X Scalar }

// Call is a scalar function applied to Args. Fn is lower case.
type Call struct {
	Fn   string
	Args []Scalar
}

// AggRef is the value of the aggregate Aggs[Index], after aggregation.
type AggRef struct{ Index int }

func (ColRef) scalarNode() {}
func (Const) scalarNode()  {}
func (Arith) scalarNode()  {}
func (Neg) scalarNode()    {}
func (Call) scalarNode()   {}
func (AggRef) scalarNode() {}

// CompareScalar is a condition over scalars, for what CompareExpr, which
// compares a column with constants, cannot express. Args holds the
// operands in CompareExpr's order: the compared value, then its Values.
type CompareScalar struct {
	Op   Op
	Args []Scalar
}

func (CompareScalar) exprNode() {}

// Key is the canonical text of s: two scalars compute the same value if
// their keys are equal. An aggregate appears by its index, as #i.
func Key(s Scalar) string {
	var b strings.Builder
	writeScalar(&b, s, nil, true)
	return b.String()
}

// Name is the output column name of s, with aggregates written out.
func Name(s Scalar, aggs []Agg) string {
	if c, ok := s.(ColRef); ok {
		return c.Name
	}
	var b strings.Builder
	writeScalar(&b, s, aggs, false)
	return b.String()
}

// AggKey identifies what an aggregate computes, whatever its alias.
func AggKey(a Agg) string {
	switch a.Fn {
	case AggCountAll:
		return "count(*)"
	case AggCountDistinct:
		return "count(distinct " + Key(ColRef{a.Column}) + ")"
	}
	if a.Arg != nil {
		return aggNames[a.Fn] + "(" + Key(a.Arg) + ")"
	}
	return aggNames[a.Fn] + "(" + Key(ColRef{a.Column}) + ")"
}

func writeScalar(b *strings.Builder, s Scalar, aggs []Agg, quote bool) {
	switch x := s.(type) {
	case ColRef:
		if quote {
			b.WriteString(strconv.Quote(x.Name))
		} else {
			b.WriteString(x.Name)
		}
	case Const:
		b.WriteString(constText(x.Value))
	case Arith:
		b.WriteByte('(')
		writeScalar(b, x.L, aggs, quote)
		b.WriteString(" " + x.Op.String() + " ")
		writeScalar(b, x.R, aggs, quote)
		b.WriteByte(')')
	case Neg:
		b.WriteString("(-")
		writeScalar(b, x.X, aggs, quote)
		b.WriteByte(')')
	case Call:
		b.WriteString(x.Fn + "(")
		for i, a := range x.Args {
			if i > 0 {
				b.WriteString(", ")
			}
			writeScalar(b, a, aggs, quote)
		}
		b.WriteByte(')')
	case AggRef:
		if x.Index < len(aggs) {
			b.WriteString(aggs[x.Index].Unaliased().Name())
		} else {
			b.WriteString("#" + strconv.Itoa(x.Index))
		}
	default:
		b.WriteString("?")
	}
}

func constText(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case bool:
		if x {
			return "TRUE"
		}
		return "FALSE"
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		s := strconv.FormatFloat(x, 'g', -1, 64)
		if !strings.ContainsAny(s, ".eIN") {
			s += ".0"
		}
		return s
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	}
	return "?"
}

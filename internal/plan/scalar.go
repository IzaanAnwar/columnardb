package plan

import (
	"strconv"
	"strings"
	"time"
)

// Scalar is a value computed for each row or, after aggregation, for each
// group.
type Scalar interface {
	scalarNode()
}

// ColRef is a column's value. After aggregation it names a group column.
type ColRef struct{ Name string }

// Const is a literal: int64, float64, string, bool, time.Time, or nil for
// NULL.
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

// Case is the Then of its first When whose Cond is true, else Else, which
// is nil for NULL.
type Case struct {
	Whens []When
	Else  Scalar
}

// When is one branch of a Case. A condition that is null is not true.
type When struct {
	Cond Expr
	Then Scalar
}

func (ColRef) scalarNode() {}
func (Const) scalarNode()  {}
func (Arith) scalarNode()  {}
func (Neg) scalarNode()    {}
func (Call) scalarNode()   {}
func (AggRef) scalarNode() {}
func (Case) scalarNode()   {}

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
	case Case:
		b.WriteString("CASE")
		for _, w := range x.Whens {
			b.WriteString(" WHEN ")
			writeExpr(b, w.Cond, aggs, quote)
			b.WriteString(" THEN ")
			writeScalar(b, w.Then, aggs, quote)
		}
		if x.Else != nil {
			b.WriteString(" ELSE ")
			writeScalar(b, x.Else, aggs, quote)
		}
		b.WriteString(" END")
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

var opSymbols = map[Op]string{OpEq: "=", OpNe: "<>", OpLt: "<", OpLe: "<=", OpGt: ">", OpGe: ">="}

// writeExpr writes a condition: a column compared with constants and a
// comparison of scalars that compute the same read alike.
func writeExpr(b *strings.Builder, e Expr, aggs []Agg, quote bool) {
	switch x := e.(type) {
	case CompareExpr:
		args := []Scalar{ColRef{x.Column}}
		for _, v := range x.Values {
			args = append(args, Const{v})
		}
		writeCompare(b, x.Op, args, aggs, quote)
	case CompareScalar:
		writeCompare(b, x.Op, x.Args, aggs, quote)
	case AndExpr:
		writeJunction(b, " AND ", x.Terms, aggs, quote)
	case OrExpr:
		writeJunction(b, " OR ", x.Terms, aggs, quote)
	case NotExpr:
		b.WriteString("(NOT ")
		writeExpr(b, x.Term, aggs, quote)
		b.WriteByte(')')
	default:
		b.WriteString("?")
	}
}

func writeJunction(b *strings.Builder, word string, terms []Expr, aggs []Agg, quote bool) {
	b.WriteByte('(')
	for i, t := range terms {
		if i > 0 {
			b.WriteString(word)
		}
		writeExpr(b, t, aggs, quote)
	}
	b.WriteByte(')')
}

func writeCompare(b *strings.Builder, op Op, args []Scalar, aggs []Agg, quote bool) {
	if len(args) == 0 {
		b.WriteString("?")
		return
	}
	b.WriteByte('(')
	writeScalar(b, args[0], aggs, quote)
	rest := args[1:]
	switch {
	case op == OpIsNull:
		b.WriteString(" IS NULL")
	case op == OpBetween && len(rest) == 2:
		b.WriteString(" BETWEEN ")
		writeScalar(b, rest[0], aggs, quote)
		b.WriteString(" AND ")
		writeScalar(b, rest[1], aggs, quote)
	case op == OpIn:
		b.WriteString(" IN (")
		for i, a := range rest {
			if i > 0 {
				b.WriteString(", ")
			}
			writeScalar(b, a, aggs, quote)
		}
		b.WriteByte(')')
	case (op == OpPrefix || op == OpContains) && len(rest) == 1:
		writeLikeLiteral(b, op, rest[0])
	case op == OpLike && (len(rest) == 1 || len(rest) == 2):
		b.WriteString(" LIKE ")
		writeScalar(b, rest[0], aggs, quote)
		if len(rest) == 2 {
			b.WriteString(" ESCAPE ")
			writeScalar(b, rest[1], aggs, quote)
		}
	case opSymbols[op] != "" && len(rest) == 1:
		b.WriteString(" " + opSymbols[op] + " ")
		writeScalar(b, rest[0], aggs, quote)
	default:
		b.WriteString(" ?")
	}
	b.WriteByte(')')
}

// writeLikeLiteral writes a prefix or substring match as the LIKE that
// asks for it, with the wildcards in its text escaped, so that no other
// condition reads alike.
func writeLikeLiteral(b *strings.Builder, op Op, text Scalar) {
	c, _ := text.(Const)
	s, _ := c.Value.(string)
	hasWildcards := strings.ContainsAny(s, `%_\`)
	if hasWildcards {
		s = likeEscaper.Replace(s)
	}
	if op == OpContains {
		s = "%" + s
	}
	b.WriteString(" LIKE " + constText(s+"%"))
	if hasWildcards {
		b.WriteString(` ESCAPE '\'`)
	}
}

var likeEscaper = strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`)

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
	case time.Time:
		return "TIMESTAMP '" + x.UTC().Format("2006-01-02 15:04:05.999999999") + "'"
	}
	return "?"
}

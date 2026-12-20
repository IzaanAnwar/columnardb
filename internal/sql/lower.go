package sql

import (
	"github.com/IzaanAnwar/columnardb/internal/plan"
)

var flipped = map[plan.Op]plan.Op{
	plan.OpEq: plan.OpEq, plan.OpNe: plan.OpNe, plan.OpLt: plan.OpGt, plan.OpLe: plan.OpGe, plan.OpGt: plan.OpLt, plan.OpGe: plan.OpLe,
}

// lowerFilter turns the comparisons of a column with constants in a
// condition into the filters the scan runs on its encoded blocks. Other
// comparisons stay as they are, for the scan to evaluate as expressions
// over the rows the rest of the filter keeps.
func lowerFilter(e plan.Expr) plan.Expr {
	switch x := e.(type) {
	case plan.AndExpr:
		return plan.And(lowerTerms(x.Terms)...)
	case plan.OrExpr:
		return plan.Or(lowerTerms(x.Terms)...)
	case plan.NotExpr:
		return plan.Not(lowerFilter(x.Term))
	case plan.CompareScalar:
		return lowerCompare(x)
	}
	return e
}

func lowerTerms(terms []plan.Expr) []plan.Expr {
	out := make([]plan.Expr, len(terms))
	for i, t := range terms {
		out[i] = lowerFilter(t)
	}
	return out
}

func lowerCompare(x plan.CompareScalar) plan.Expr {
	op, args := x.Op, x.Args
	if f, ok := flipped[op]; ok && len(args) == 2 {
		if _, isConst := args[0].(plan.Const); isConst {
			op, args = f, []plan.Scalar{args[1], args[0]}
		}
	}
	col, isColumn := args[0].(plan.ColRef)
	if !isColumn {
		return x
	}
	var values []any
	for _, a := range args[1:] {
		c, isConst := a.(plan.Const)
		if !isConst {
			return x
		}
		values = append(values, c.Value)
	}
	return plan.CompareExpr{Column: col.Name, Op: op, Values: values}
}

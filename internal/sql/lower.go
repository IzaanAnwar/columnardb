package sql

import (
	"fmt"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

var flipped = map[plan.Op]plan.Op{
	plan.OpEq: plan.OpEq, plan.OpNe: plan.OpNe, plan.OpLt: plan.OpGt, plan.OpLe: plan.OpGe, plan.OpGt: plan.OpLt, plan.OpGe: plan.OpLe,
}

// lowerFilter turns a condition into the filters the scan runs, which
// compare a column with constants.
func lowerFilter(e plan.Expr) (plan.Expr, error) {
	switch x := e.(type) {
	case plan.AndExpr:
		terms, err := lowerTerms(x.Terms)
		return plan.And(terms...), err
	case plan.OrExpr:
		terms, err := lowerTerms(x.Terms)
		return plan.Or(terms...), err
	case plan.NotExpr:
		t, err := lowerFilter(x.Term)
		return plan.Not(t), err
	case plan.CompareScalar:
		return lowerCompare(x)
	}
	return e, nil
}

func lowerTerms(terms []plan.Expr) ([]plan.Expr, error) {
	out := make([]plan.Expr, len(terms))
	for i, t := range terms {
		var err error
		if out[i], err = lowerFilter(t); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func lowerCompare(x plan.CompareScalar) (plan.Expr, error) {
	op, args := x.Op, x.Args
	if f, ok := flipped[op]; ok && len(args) == 2 {
		if _, isConst := args[0].(plan.Const); isConst {
			op, args = f, []plan.Scalar{args[1], args[0]}
		}
	}
	col, ok := args[0].(plan.ColRef)
	var values []any
	for _, a := range args[1:] {
		c, isConst := a.(plan.Const)
		ok = ok && isConst
		values = append(values, c.Value)
	}
	if !ok {
		return nil, fmt.Errorf("sql: a filter compares a column with constants; other expressions in WHERE are not supported yet")
	}
	return plan.CompareExpr{Column: col.Name, Op: op, Values: values}, nil
}

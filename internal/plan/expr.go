// Package plan holds what a query asks for, independent of how it was
// written and of how it runs: filter expressions, aggregates, and the
// query spec the SQL front end and the builder API both produce and the
// executor consumes.
package plan

// Expr is a filter over rows.
type Expr interface {
	exprNode()
}

// Op is the comparison a CompareExpr makes.
type Op uint8

const (
	OpUnknown Op = iota
	OpEq
	OpNe
	OpLt
	OpLe
	OpGt
	OpGe
	OpBetween
	OpIn
	OpIsNull
	OpPrefix
	OpContains
	// OpLike matches Values[0], a LIKE pattern, with Values[1], when
	// present, its escape character.
	OpLike
)

type CompareExpr struct {
	Column string
	Op     Op
	Values []any
}

type AndExpr struct{ Terms []Expr }
type OrExpr struct{ Terms []Expr }
type NotExpr struct{ Term Expr }

func (CompareExpr) exprNode() {}
func (AndExpr) exprNode()     {}
func (OrExpr) exprNode()      {}
func (NotExpr) exprNode()     {}

func Eq(column string, value any) Expr { return CompareExpr{column, OpEq, []any{value}} }
func Ne(column string, value any) Expr { return CompareExpr{column, OpNe, []any{value}} }
func Lt(column string, value any) Expr { return CompareExpr{column, OpLt, []any{value}} }
func Le(column string, value any) Expr { return CompareExpr{column, OpLe, []any{value}} }
func Gt(column string, value any) Expr { return CompareExpr{column, OpGt, []any{value}} }
func Ge(column string, value any) Expr { return CompareExpr{column, OpGe, []any{value}} }

func Between(column string, lo, hi any) Expr {
	return CompareExpr{column, OpBetween, []any{lo, hi}}
}

func In(column string, values ...any) Expr { return CompareExpr{column, OpIn, values} }
func IsNull(column string) Expr            { return CompareExpr{Column: column, Op: OpIsNull} }
func NotNull(column string) Expr           { return Not(IsNull(column)) }

func HasPrefix(column, prefix string) Expr {
	return CompareExpr{column, OpPrefix, []any{prefix}}
}

func Contains(column, substr string) Expr {
	return CompareExpr{column, OpContains, []any{substr}}
}

func And(terms ...Expr) Expr { return AndExpr{terms} }
func Or(terms ...Expr) Expr  { return OrExpr{terms} }
func Not(term Expr) Expr     { return NotExpr{term} }

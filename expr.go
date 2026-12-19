package columnardb

// Expr is a filter over rows. Build one with Eq, Gt, And and the other
// constructors in this file.
//
// Comparisons follow SQL: a comparison with a null value is never true, so
// Not(Eq("x", 1)) does not select rows where x is null. Use IsNull for those.
type Expr interface {
	exprNode()
}

type compareOp uint8

const (
	opUnknown compareOp = iota
	opEq
	opNe
	opLt
	opLe
	opGt
	opGe
	opBetween
	opIn
	opIsNull
	opPrefix
	opContains
)

type compareExpr struct {
	column string
	op     compareOp
	values []any
}

type andExpr struct{ terms []Expr }
type orExpr struct{ terms []Expr }
type notExpr struct{ term Expr }

func (compareExpr) exprNode() {}
func (andExpr) exprNode()     {}
func (orExpr) exprNode()      {}
func (notExpr) exprNode()     {}

// Eq selects rows where column equals value.
func Eq(column string, value any) Expr { return compareExpr{column, opEq, []any{value}} }

// Ne selects rows where column is not null and differs from value.
func Ne(column string, value any) Expr { return compareExpr{column, opNe, []any{value}} }

// Lt selects rows where column < value.
func Lt(column string, value any) Expr { return compareExpr{column, opLt, []any{value}} }

// Le selects rows where column <= value.
func Le(column string, value any) Expr { return compareExpr{column, opLe, []any{value}} }

// Gt selects rows where column > value.
func Gt(column string, value any) Expr { return compareExpr{column, opGt, []any{value}} }

// Ge selects rows where column >= value.
func Ge(column string, value any) Expr { return compareExpr{column, opGe, []any{value}} }

// Between selects rows where lo <= column <= hi.
func Between(column string, lo, hi any) Expr {
	return compareExpr{column, opBetween, []any{lo, hi}}
}

// In selects rows where column equals one of values.
func In(column string, values ...any) Expr { return compareExpr{column, opIn, values} }

// IsNull selects rows where column is null.
func IsNull(column string) Expr { return compareExpr{column: column, op: opIsNull} }

// NotNull selects rows where column is not null.
func NotNull(column string) Expr { return Not(IsNull(column)) }

// HasPrefix selects rows where the string column starts with prefix.
func HasPrefix(column, prefix string) Expr {
	return compareExpr{column, opPrefix, []any{prefix}}
}

// Contains selects rows where the string column contains substr.
func Contains(column, substr string) Expr {
	return compareExpr{column, opContains, []any{substr}}
}

// And selects rows every term selects. And() selects every row.
func And(terms ...Expr) Expr { return andExpr{terms} }

// Or selects rows any term selects. Or() selects no row.
func Or(terms ...Expr) Expr { return orExpr{terms} }

// Not selects rows term does not select, following SQL's handling of nulls.
func Not(term Expr) Expr { return notExpr{term} }

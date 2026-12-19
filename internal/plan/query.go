package plan

import "errors"

// ErrUnknownColumn means a name matches no column of the schema.
var ErrUnknownColumn = errors.New("columnardb: unknown column")

// Query describes a read: filter, then either project rows or aggregate
// them, then order and limit.
type Query struct {
	Filter  Expr
	Columns []string
	GroupBy []string
	Aggs    []Agg
	Order   []Order
	// OrderAt, when set, holds the output column each order sorts by, as
	// resolved by SQL from its SELECT list instead of by name.
	OrderAt []int
	// Limit is -1 when there is none.
	Limit  int
	Offset int
	// Output, when set, picks and reorders an aggregate's result columns
	// by position, since outputs may share a name: the executor returns
	// group columns first, then aggregates, and SQL wants its SELECT
	// list's order.
	Output []int
}

// Order sorts by one column, of the table or of an aggregate's output.
type Order struct {
	Column string
	IsDesc bool
}

func (q *Query) IsAggregate() bool { return len(q.Aggs) > 0 || len(q.GroupBy) > 0 }

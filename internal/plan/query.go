package plan

import "errors"

// ErrUnknownColumn means a name matches no column of the schema.
var ErrUnknownColumn = errors.New("unknown column")

// Query describes a read: filter, then either project rows or aggregate
// them, then order and limit.
//
// An aggregate's result has a column per GroupBy entry, then per Aggs
// entry, then per Post entry. A group-by entry other than a column must
// be computable from the column entries and constants alone.
type Query struct {
	Filter  Expr
	Columns []string
	GroupBy []Scalar
	Aggs    []Agg
	// Post, when set, computes an aggregate's output from each group's
	// columns and aggregates, and only its columns are returned.
	Post []Projection
	// Having keeps the groups for which it is true.
	Having Expr
	Order  []Order
	// OrderAt, when set, holds the result column each order sorts by, as
	// resolved by SQL from its SELECT list instead of by name.
	OrderAt []int
	// Limit is -1 when there is none.
	Limit  int
	Offset int
}

// Projection is one named output column of an aggregate.
type Projection struct {
	Name  string
	Value Scalar
}

// Order sorts by one column, of the table or of an aggregate's output.
// Nulls come after every value, in either direction, unless NullsFirst.
type Order struct {
	Column     string
	IsDesc     bool
	NullsFirst bool
}

func (q *Query) IsAggregate() bool {
	return len(q.Aggs) > 0 || len(q.GroupBy) > 0 || q.Post != nil || q.Having != nil
}

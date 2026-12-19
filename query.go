package columnardb

import (
	"context"
	"fmt"

	"github.com/IzaanAnwar/columnardb/internal/exec"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/sql"
)

// Query describes a read: filter, then either project rows or aggregate
// them, then order and limit. Build it with DB.Query and run it with Run or
// Count. A Query is immutable; every method returns a modified copy, so a
// base query can be shared and extended safely.
type Query struct {
	db   *DB
	spec plan.Query
}

// Order sorts by one column, of the table or of an aggregate's output.
// Nulls come after every value, in either direction, unless NullsFirst;
// NaN, which only arithmetic produces, is above every other number. This
// is DuckDB's order.
type Order struct {
	Column     string
	IsDesc     bool
	NullsFirst bool
}

// Asc orders by column, smallest first, nulls last.
func Asc(column string) Order { return Order{Column: column} }

// Desc orders by column, largest first, nulls last.
func Desc(column string) Order { return Order{Column: column, IsDesc: true} }

// Agg is an aggregate to compute: build one with CountAll, Count,
// CountDistinct, Sum, Avg, Min or Max.
type Agg struct {
	a plan.Agg
}

// CountAll counts rows.
func CountAll() Agg { return Agg{plan.Agg{Fn: plan.AggCountAll}} }

// Count counts non-null values of column.
func Count(column string) Agg { return Agg{plan.Agg{Fn: plan.AggCount, Column: column}} }

// CountDistinct counts the distinct non-null values of column, exactly.
// Values are distinct as group keys are: -0 and +0 are one value, and
// strings compare by their bytes. A group whose values are all null
// counts 0.
func CountDistinct(column string) Agg {
	return Agg{plan.Agg{Fn: plan.AggCountDistinct, Column: column}}
}

// Sum adds up a numeric column; for a bool column it counts true values.
// Integer sums that overflow int64 are an error.
func Sum(column string) Agg { return Agg{plan.Agg{Fn: plan.AggSum, Column: column}} }

// Avg averages a numeric column.
func Avg(column string) Agg { return Agg{plan.Agg{Fn: plan.AggAvg, Column: column}} }

// Min returns the smallest value of column.
func Min(column string) Agg { return Agg{plan.Agg{Fn: plan.AggMin, Column: column}} }

// Max returns the largest value of column.
func Max(column string) Agg { return Agg{plan.Agg{Fn: plan.AggMax, Column: column}} }

// As names the aggregate's output column.
func (a Agg) As(alias string) Agg {
	a.a.Alias = alias
	return a
}

// Name returns the output column name.
func (a Agg) Name() string { return a.a.Name() }

// Query starts a query over every row.
func (db *DB) Query() *Query { return &Query{db: db, spec: plan.Query{Limit: -1}} }

func (q *Query) clone() *Query {
	c := *q
	c.spec.Columns = append([]string(nil), q.spec.Columns...)
	c.spec.GroupBy = append([]plan.Scalar(nil), q.spec.GroupBy...)
	c.spec.Aggs = append([]plan.Agg(nil), q.spec.Aggs...)
	c.spec.Order = append([]plan.Order(nil), q.spec.Order...)
	return &c
}

// SQL runs a single-table SELECT:
//
//	SELECT * | expr [AS name], ...
//	FROM anything
//	[WHERE filter] [GROUP BY expr, ...] [HAVING condition]
//	[ORDER BY expr [ASC|DESC] [NULLS FIRST|LAST], ...] [LIMIT n] [OFFSET m]
//
// Filters support =, !=, <>, <, <=, >, >=, [NOT] BETWEEN, [NOT] IN,
// IS [NOT] NULL, [NOT] LIKE with a pattern of the form 'abc', 'abc%' or
// '%abc%', and AND, OR, NOT and parentheses; WHERE compares a column with
// constants. Aggregates are COUNT(*), COUNT, COUNT(DISTINCT col), SUM,
// AVG, MIN and MAX, each of a column or, but for COUNT(DISTINCT), of
// arithmetic over one column and constants. In a query that aggregates,
// SELECT items, HAVING and ORDER BY may use +, -, *, / and % over group
// columns, aggregates and constants. Integer +, - and * fail on overflow,
// / is float division, and integer % 0 fails. GROUP BY and ORDER BY take a
// SELECT item's position or alias, and GROUP BY may group by an expression
// of other group columns, such as GROUP BY x, x - 1. As in SQL, a GROUP BY
// without ORDER BY returns its groups in no particular order, which may
// differ from run to run. There are no joins: this is a front end for the
// query builder, not a general SQL engine.
func (db *DB) SQL(ctx context.Context, query string) (*Result, error) {
	s := db.Schema()
	spec, err := sql.Parse(query, func(name string) bool {
		_, ok := s.Lookup(name)
		return ok
	})
	if err != nil {
		return nil, fmt.Errorf("columnardb: %w", err)
	}
	return (&Query{db: db, spec: spec}).Run(ctx)
}

// ParseFilter parses a WHERE clause on its own, such as "age > 30 AND
// city = 'oslo'".
func ParseFilter(text string) (Expr, error) {
	e, err := sql.ParseFilter(text)
	if err != nil {
		return nil, fmt.Errorf("columnardb: %w", err)
	}
	return e, nil
}

// Where adds filters; several filters, in one call or many, are ANDed.
func (q *Query) Where(filters ...Expr) *Query {
	c := q.clone()
	terms := filters
	if c.spec.Filter != nil {
		terms = append([]Expr{c.spec.Filter}, filters...)
	}
	if len(terms) == 1 {
		c.spec.Filter = terms[0]
	} else {
		c.spec.Filter = And(terms...)
	}
	return c
}

// Select sets the columns to return. Without it every column is returned.
func (q *Query) Select(columns ...string) *Query {
	c := q.clone()
	c.spec.Columns = append([]string(nil), columns...)
	return c
}

// GroupBy groups rows by columns before aggregating. The groups come
// back in no particular order, which may differ from run to run; use
// OrderBy to fix one.
func (q *Query) GroupBy(columns ...string) *Query {
	c := q.clone()
	c.spec.GroupBy = make([]plan.Scalar, len(columns))
	for i, name := range columns {
		c.spec.GroupBy[i] = plan.ColRef{Name: name}
	}
	return c
}

// Aggregate computes aggregates, over every row or per group.
func (q *Query) Aggregate(aggs ...Agg) *Query {
	c := q.clone()
	c.spec.Aggs = make([]plan.Agg, len(aggs))
	for i, a := range aggs {
		c.spec.Aggs[i] = a.a
	}
	return c
}

// OrderBy sorts the result.
func (q *Query) OrderBy(orders ...Order) *Query {
	c := q.clone()
	c.spec.Order = make([]plan.Order, len(orders))
	for i, o := range orders {
		c.spec.Order[i] = plan.Order(o)
	}
	c.spec.OrderAt = nil
	return c
}

// Limit returns at most n rows.
func (q *Query) Limit(n int) *Query {
	c := q.clone()
	c.spec.Limit = n
	return c
}

// Offset skips the first n rows of the result.
func (q *Query) Offset(n int) *Query {
	c := q.clone()
	c.spec.Offset = n
	return c
}

// Run executes the query.
func (q *Query) Run(ctx context.Context) (*Result, error) {
	if q.spec.Limit < -1 || q.spec.Offset < 0 {
		return nil, fmt.Errorf("columnardb: limit and offset cannot be negative")
	}
	snap, err := q.db.e.Snapshot()
	if err != nil {
		return nil, err
	}
	defer snap.Release()
	t, err := exec.Run(ctx, exec.Source{Schema: snap.Schema, Parts: snap.Parts}, &q.spec, q.db.parallelism)
	if err != nil {
		return nil, fmt.Errorf("columnardb: %w", err)
	}
	return newResult(t), nil
}

// Count returns the number of rows the filter selects. Without a filter
// it reads only segment footers.
func (q *Query) Count(ctx context.Context) (int64, error) {
	snap, err := q.db.e.Snapshot()
	if err != nil {
		return 0, err
	}
	defer snap.Release()
	n, err := exec.Count(ctx, exec.Source{Schema: snap.Schema, Parts: snap.Parts}, q.spec.Filter, q.db.parallelism)
	if err != nil {
		return 0, fmt.Errorf("columnardb: %w", err)
	}
	return n, nil
}

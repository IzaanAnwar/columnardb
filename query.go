package columnardb

import (
	"context"
	"fmt"
)

// Query describes a read: filter, then either project rows or aggregate
// them, then order and limit. Build it with DB.Query and run it with Run or
// Count. A Query is immutable; every method returns a modified copy, so a
// base query can be shared and extended safely.
type Query struct {
	db      *DB
	filter  Expr
	columns []string
	groupBy []string
	aggs    []Agg
	order   []Order
	limit   int
	offset  int
}

// Order sorts by one column, of the table or of an aggregate's output.
type Order struct {
	Column string
	IsDesc bool
}

// Asc orders by column, smallest first, nulls first.
func Asc(column string) Order { return Order{Column: column} }

// Desc orders by column, largest first, nulls last.
func Desc(column string) Order { return Order{Column: column, IsDesc: true} }

// Query starts a query over every row.
func (db *DB) Query() *Query { return &Query{db: db, limit: -1} }

func (q *Query) clone() *Query {
	c := *q
	c.columns = append([]string(nil), q.columns...)
	c.groupBy = append([]string(nil), q.groupBy...)
	c.aggs = append([]Agg(nil), q.aggs...)
	c.order = append([]Order(nil), q.order...)
	return &c
}

// Where adds filters; several filters, in one call or many, are ANDed.
func (q *Query) Where(filters ...Expr) *Query {
	c := q.clone()
	terms := filters
	if c.filter != nil {
		terms = append([]Expr{c.filter}, filters...)
	}
	if len(terms) == 1 {
		c.filter = terms[0]
	} else {
		c.filter = And(terms...)
	}
	return c
}

// Select sets the columns to return. Without it every column is returned.
func (q *Query) Select(columns ...string) *Query {
	c := q.clone()
	c.columns = append([]string(nil), columns...)
	return c
}

// GroupBy groups rows by columns before aggregating.
func (q *Query) GroupBy(columns ...string) *Query {
	c := q.clone()
	c.groupBy = append([]string(nil), columns...)
	return c
}

// Aggregate computes aggregates, over every row or per group.
func (q *Query) Aggregate(aggs ...Agg) *Query {
	c := q.clone()
	c.aggs = append([]Agg(nil), aggs...)
	return c
}

// OrderBy sorts the result.
func (q *Query) OrderBy(orders ...Order) *Query {
	c := q.clone()
	c.order = append([]Order(nil), orders...)
	return c
}

// Limit returns at most n rows.
func (q *Query) Limit(n int) *Query {
	c := q.clone()
	c.limit = n
	return c
}

// Offset skips the first n rows of the result.
func (q *Query) Offset(n int) *Query {
	c := q.clone()
	c.offset = n
	return c
}

func (q *Query) isAggregate() bool { return len(q.aggs) > 0 || len(q.groupBy) > 0 }

// Run executes the query.
func (q *Query) Run(ctx context.Context) (*Result, error) {
	if q.limit < -1 || q.offset < 0 {
		return nil, fmt.Errorf("columnardb: limit and offset cannot be negative")
	}
	if err := q.checkOutputNames(); err != nil {
		return nil, err
	}
	snap, err := q.db.snapshot()
	if err != nil {
		return nil, err
	}
	defer snap.release()
	root, err := bindFilter(snap.schema, q.filter)
	if err != nil {
		return nil, fmt.Errorf("columnardb: %w", err)
	}
	sc, err := newScan(snap, root, q.db.opts.parallelism)
	if err != nil {
		return nil, err
	}
	var res *Result
	if q.isAggregate() {
		res, err = q.runAggregate(ctx, sc)
	} else {
		res, err = q.runSelect(ctx, sc)
	}
	if err != nil {
		return nil, fmt.Errorf("columnardb: %w", err)
	}
	return res, nil
}

// checkOutputNames rejects two aggregate outputs with one name: results
// and ORDER BY address columns by name, so one would silently shadow the
// other.
func (q *Query) checkOutputNames() error {
	if !q.isAggregate() {
		return nil
	}
	seen := make(map[string]bool, len(q.groupBy)+len(q.aggs))
	for _, name := range q.groupBy {
		seen[name] = true
	}
	for _, a := range q.aggs {
		if seen[a.Name()] {
			return fmt.Errorf("columnardb: two outputs are named %q; give one an alias with As", a.Name())
		}
		seen[a.Name()] = true
	}
	return nil
}

// Count returns the number of rows the filter selects. Without a filter
// it reads only segment footers.
func (q *Query) Count(ctx context.Context) (int64, error) {
	snap, err := q.db.snapshot()
	if err != nil {
		return 0, err
	}
	defer snap.release()
	root, err := bindFilter(snap.schema, q.filter)
	if err != nil {
		return 0, fmt.Errorf("columnardb: %w", err)
	}
	if root.kind == nodeTrue {
		return int64(snap.rows()), nil
	}
	sc, err := newScan(snap, root, q.db.opts.parallelism)
	if err != nil {
		return 0, err
	}
	counts := make([]int64, sc.parallelism)
	err = sc.run(ctx, func(w int, s *blockSel) error {
		counts[w] += int64(s.count)
		return nil
	}, nil)
	if err != nil {
		return 0, fmt.Errorf("columnardb: %w", err)
	}
	var total int64
	for _, c := range counts {
		total += c
	}
	return total, nil
}

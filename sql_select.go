package columnardb

import (
	"fmt"
	"slices"
	"strconv"
)

// sqlProjection reorders an aggregate result to the SELECT list's order:
// the engine returns group columns first, then aggregates. It works by
// position, since outputs may share a name.
type sqlProjection struct {
	cols []int
}

func (pr sqlProjection) apply(res *Result) *Result {
	if pr.cols == nil {
		return res
	}
	out := &Result{}
	for _, i := range pr.cols {
		out.Columns = append(out.Columns, res.Columns[i])
		out.vecs = append(out.vecs, res.vecs[i])
	}
	return out
}

// selectItem is one entry of a SELECT list: a column, or with agg >= 0
// the aggregate of that index.
type selectItem struct {
	col string
	agg int
}

func (it selectItem) name(aggs []Agg) string {
	if it.agg < 0 {
		return it.col
	}
	return aggs[it.agg].Name()
}

// source identifies what the item computes, whatever its name.
func (it selectItem) source(aggs []Agg) any {
	if it.agg < 0 {
		return it.col
	}
	return aggs[it.agg].unaliased()
}

// sqlOrder is one ORDER BY target: a name, or with isAgg an aggregate
// written out, which binds by what it computes rather than by name.
type sqlOrder struct {
	name  string
	agg   Agg
	isAgg bool
	desc  bool
}

// orderColumn resolves an ORDER BY target to a result position, for SQL
// and builder queries alike: first among the outputs, where a name is
// ambiguous only if outputs of that name compute different values, then
// among the group columns. cols holds each item's result position.
func orderColumn(o sqlOrder, items []selectItem, cols []int, aggs []Agg, groupBy []string) (int, error) {
	if o.isAgg {
		for j, it := range items {
			if it.agg >= 0 && it.source(aggs) == o.agg {
				return cols[j], nil
			}
		}
		return -1, errAggNotSelected(o)
	}
	found := -1
	for j, it := range items {
		switch {
		case it.name(aggs) != o.name:
		case found < 0:
			found = j
		case it.source(aggs) != items[found].source(aggs):
			return -1, fmt.Errorf("order by %q is ambiguous: more than one output column has that name", o.name)
		}
	}
	if found >= 0 {
		return cols[found], nil
	}
	if i := slices.Index(groupBy, o.name); i >= 0 {
		return i, nil
	}
	return -1, fmt.Errorf("%w: order by %q is not a group column or aggregate", ErrUnknownColumn, o.name)
}

func errAggNotSelected(o sqlOrder) error {
	return fmt.Errorf("order by %s: the aggregate is not in the SELECT list", o.name)
}

var sqlAggs = map[string]func(string) Agg{"SUM": Sum, "AVG": Avg, "MIN": Min, "MAX": Max, "COUNT": Count}

func (db *DB) parseSelect(text string) (*Query, sqlProjection, error) {
	toks, err := lexSQL(text)
	if err != nil {
		return nil, sqlProjection{}, fmt.Errorf("columnardb: sql: %w", err)
	}
	p := &sqlParser{toks: toks}
	q, proj, err := p.selectStatement(db.Query())
	if err != nil {
		return nil, sqlProjection{}, fmt.Errorf("columnardb: %w", err)
	}
	return q, proj, nil
}

func (p *sqlParser) selectStatement(q *Query) (*Query, sqlProjection, error) {
	var proj sqlProjection
	if err := p.expectKeyword("SELECT"); err != nil {
		return nil, proj, err
	}
	cols, aggs, items, err := p.selectList()
	if err != nil {
		return nil, proj, err
	}
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, proj, err
	}
	if _, err := p.ident(); err != nil {
		return nil, proj, p.errorf("expected a table name")
	}
	if p.acceptKeyword("WHERE") {
		e, err := p.expr()
		if err != nil {
			return nil, proj, err
		}
		q = q.Where(e)
	}
	var groupBy []string
	if p.acceptKeyword("GROUP") {
		if groupBy, err = p.byList(); err != nil {
			return nil, proj, err
		}
	}
	if len(aggs) > 0 || len(groupBy) > 0 {
		q = q.GroupBy(groupBy...).Aggregate(aggs...)
		for _, it := range items {
			i := len(groupBy) + it.agg
			if it.agg < 0 {
				if i = slices.Index(groupBy, it.col); i < 0 {
					return nil, proj, fmt.Errorf("sql: %q is neither grouped nor aggregated", it.col)
				}
			}
			proj.cols = append(proj.cols, i)
		}
	} else if cols != nil {
		q = q.Select(cols...)
	}
	var orders []sqlOrder
	if q, orders, err = p.tail(q); err != nil {
		return nil, proj, err
	}
	if len(orders) > 0 {
		var at []int
		by := make([]Order, len(orders))
		for i, o := range orders {
			by[i] = Order{Column: o.name, IsDesc: o.desc}
			if proj.cols == nil {
				if o.isAgg {
					return nil, proj, errAggNotSelected(o)
				}
				continue
			}
			c, err := orderColumn(o, items, proj.cols, aggs, groupBy)
			if err != nil {
				return nil, proj, err
			}
			at = append(at, c)
		}
		q = q.OrderBy(by...)
		q.orderAt = at
	}
	p.acceptSymbol(";")
	if p.peek().kind != tokEOF {
		return nil, proj, p.errorf("unexpected %q", p.peek().text)
	}
	return q, proj, nil
}

func (p *sqlParser) selectList() (cols []string, aggs []Agg, items []selectItem, err error) {
	if p.acceptSymbol("*") {
		return nil, nil, nil, nil
	}
	for {
		if p.isKeyword("COUNT", "SUM", "AVG", "MIN", "MAX") {
			a, err := p.aggregate()
			if err != nil {
				return nil, nil, nil, err
			}
			items = append(items, selectItem{agg: len(aggs)})
			aggs = append(aggs, a)
		} else {
			c, err := p.ident()
			if err != nil {
				return nil, nil, nil, err
			}
			cols = append(cols, c)
			items = append(items, selectItem{col: c, agg: -1})
		}
		if !p.acceptSymbol(",") {
			return cols, aggs, items, nil
		}
	}
}

func (p *sqlParser) aggregate() (Agg, error) {
	fn := p.next().text
	if err := p.expectSymbol("("); err != nil {
		return Agg{}, err
	}
	var a Agg
	if fn == "COUNT" && p.acceptSymbol("*") {
		a = CountAll()
	} else {
		col, err := p.ident()
		if err != nil {
			return Agg{}, err
		}
		a = sqlAggs[fn](col)
	}
	if err := p.expectSymbol(")"); err != nil {
		return Agg{}, err
	}
	if p.acceptKeyword("AS") {
		alias, err := p.ident()
		if err != nil {
			return Agg{}, err
		}
		a = a.As(alias)
	}
	return a, nil
}

func (p *sqlParser) byList() ([]string, error) {
	if err := p.expectKeyword("BY"); err != nil {
		return nil, err
	}
	var cols []string
	for {
		c, err := p.ident()
		if err != nil {
			return nil, err
		}
		cols = append(cols, c)
		if !p.acceptSymbol(",") {
			return cols, nil
		}
	}
}

func (p *sqlParser) tail(q *Query) (*Query, []sqlOrder, error) {
	var orders []sqlOrder
	if p.acceptKeyword("ORDER") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, nil, err
		}
		for {
			o, err := p.orderTarget()
			if err != nil {
				return nil, nil, err
			}
			if p.acceptKeyword("DESC") {
				o.desc = true
			} else {
				p.acceptKeyword("ASC")
			}
			orders = append(orders, o)
			if !p.acceptSymbol(",") {
				break
			}
		}
	}
	if p.acceptKeyword("LIMIT") {
		n, err := p.count()
		if err != nil {
			return nil, nil, err
		}
		q = q.Limit(n)
	}
	if p.acceptKeyword("OFFSET") {
		n, err := p.count()
		if err != nil {
			return nil, nil, err
		}
		q = q.Offset(n)
	}
	return q, orders, nil
}

// orderTarget accepts a column, an alias, or an aggregate written out in
// full, such as ORDER BY count(*) DESC.
func (p *sqlParser) orderTarget() (sqlOrder, error) {
	if p.isKeyword("COUNT", "SUM", "AVG", "MIN", "MAX") {
		a, err := p.aggregate()
		a = a.unaliased()
		return sqlOrder{name: a.Name(), agg: a, isAgg: true}, err
	}
	name, err := p.ident()
	return sqlOrder{name: name}, err
}

func (p *sqlParser) count() (int, error) {
	t := p.peek()
	n, err := strconv.Atoi(t.text)
	if t.kind != tokNumber || err != nil || n < 0 {
		return 0, p.errorf("expected a non-negative integer")
	}
	p.i++
	return n, nil
}

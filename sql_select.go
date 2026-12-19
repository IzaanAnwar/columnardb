package columnardb

import (
	"fmt"
	"slices"
	"strconv"

	"github.com/IzaanAnwar/columnardb/internal/plan"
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

var sqlAggs = map[string]plan.AggFunc{"SUM": plan.AggSum, "AVG": plan.AggAvg, "MIN": plan.AggMin, "MAX": plan.AggMax, "COUNT": plan.AggCount}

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
		q = q.GroupBy(groupBy...)
		q.spec.Aggs = aggs
		for _, it := range items {
			i := len(groupBy) + it.Agg
			if it.Agg < 0 {
				if i = slices.Index(groupBy, it.Column); i < 0 {
					return nil, proj, fmt.Errorf("sql: %q is neither grouped nor aggregated", it.Column)
				}
			}
			proj.cols = append(proj.cols, i)
		}
	} else if cols != nil {
		q = q.Select(cols...)
	}
	var orders []plan.OrderTarget
	if q, orders, err = p.tail(q); err != nil {
		return nil, proj, err
	}
	if len(orders) > 0 {
		var at []int
		by := make([]Order, len(orders))
		for i, o := range orders {
			by[i] = Order{Column: o.Name, IsDesc: o.Desc}
			if proj.cols == nil {
				if o.IsAgg {
					return nil, proj, plan.AggNotSelected(o)
				}
				continue
			}
			c, err := plan.ResolveOrder(o, items, proj.cols, aggs, groupBy)
			if err != nil {
				return nil, proj, err
			}
			at = append(at, c)
		}
		q = q.OrderBy(by...)
		q.spec.OrderAt = at
	}
	p.acceptSymbol(";")
	if p.peek().kind != tokEOF {
		return nil, proj, p.errorf("unexpected %q", p.peek().text)
	}
	return q, proj, nil
}

func (p *sqlParser) selectList() (cols []string, aggs []plan.Agg, items []plan.SelectItem, err error) {
	if p.acceptSymbol("*") {
		return nil, nil, nil, nil
	}
	for {
		if p.isKeyword("COUNT", "SUM", "AVG", "MIN", "MAX") {
			a, err := p.aggregate()
			if err != nil {
				return nil, nil, nil, err
			}
			items = append(items, plan.SelectItem{Agg: len(aggs)})
			aggs = append(aggs, a)
		} else {
			c, err := p.ident()
			if err != nil {
				return nil, nil, nil, err
			}
			cols = append(cols, c)
			items = append(items, plan.SelectItem{Column: c, Agg: -1})
		}
		if !p.acceptSymbol(",") {
			return cols, aggs, items, nil
		}
	}
}

func (p *sqlParser) aggregate() (plan.Agg, error) {
	fn := p.next().text
	if err := p.expectSymbol("("); err != nil {
		return plan.Agg{}, err
	}
	var a plan.Agg
	if fn == "COUNT" && p.acceptSymbol("*") {
		a = plan.Agg{Fn: plan.AggCountAll}
	} else {
		col, err := p.ident()
		if err != nil {
			return plan.Agg{}, err
		}
		a = plan.Agg{Fn: sqlAggs[fn], Column: col}
	}
	if err := p.expectSymbol(")"); err != nil {
		return plan.Agg{}, err
	}
	if p.acceptKeyword("AS") {
		alias, err := p.ident()
		if err != nil {
			return plan.Agg{}, err
		}
		a.Alias = alias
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

func (p *sqlParser) tail(q *Query) (*Query, []plan.OrderTarget, error) {
	var orders []plan.OrderTarget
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
				o.Desc = true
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
func (p *sqlParser) orderTarget() (plan.OrderTarget, error) {
	if p.isKeyword("COUNT", "SUM", "AVG", "MIN", "MAX") {
		a, err := p.aggregate()
		a = a.Unaliased()
		return plan.OrderTarget{Name: a.Name(), Agg: a, IsAgg: true}, err
	}
	name, err := p.ident()
	return plan.OrderTarget{Name: name}, err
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

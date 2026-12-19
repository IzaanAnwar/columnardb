package sql

import (
	"fmt"
	"slices"
	"strconv"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

var sqlAggs = map[string]plan.AggFunc{"SUM": plan.AggSum, "AVG": plan.AggAvg, "MIN": plan.AggMin, "MAX": plan.AggMax, "COUNT": plan.AggCount}

// Parse parses a single-table SELECT.
func Parse(text string) (plan.Query, error) {
	toks, err := lexSQL(text)
	if err != nil {
		return plan.Query{}, fmt.Errorf("sql: %w", err)
	}
	p := &sqlParser{toks: toks}
	return p.selectStatement()
}

func (p *sqlParser) selectStatement() (plan.Query, error) {
	q := plan.Query{Limit: -1}
	if err := p.expectKeyword("SELECT"); err != nil {
		return q, err
	}
	cols, aggs, items, err := p.selectList()
	if err != nil {
		return q, err
	}
	if err := p.expectKeyword("FROM"); err != nil {
		return q, err
	}
	if _, err := p.ident(); err != nil {
		return q, p.errorf("expected a table name")
	}
	if p.acceptKeyword("WHERE") {
		if q.Filter, err = p.expr(); err != nil {
			return q, err
		}
	}
	if p.acceptKeyword("GROUP") {
		if q.GroupBy, err = p.byList(); err != nil {
			return q, err
		}
	}
	if len(aggs) > 0 || len(q.GroupBy) > 0 {
		q.Aggs = aggs
		for _, it := range items {
			i := len(q.GroupBy) + it.Agg
			if it.Agg < 0 {
				if i = slices.Index(q.GroupBy, it.Column); i < 0 {
					return q, fmt.Errorf("sql: %q is neither grouped nor aggregated", it.Column)
				}
			}
			q.Output = append(q.Output, i)
		}
	} else {
		q.Columns = cols
	}
	orders, err := p.tail(&q)
	if err != nil {
		return q, err
	}
	for _, o := range orders {
		q.Order = append(q.Order, plan.Order{Column: o.Name, IsDesc: o.Desc})
		if q.Output == nil {
			if o.IsAgg {
				return q, plan.AggNotSelected(o)
			}
			continue
		}
		c, err := plan.ResolveOrder(o, items, q.Output, aggs, q.GroupBy)
		if err != nil {
			return q, err
		}
		q.OrderAt = append(q.OrderAt, c)
	}
	p.acceptSymbol(";")
	if p.peek().kind != tokEOF {
		return q, p.errorf("unexpected %q", p.peek().text)
	}
	return q, nil
}

func (p *sqlParser) selectList() (cols []string, aggs []plan.Agg, items []plan.SelectItem, err error) {
	if p.acceptSymbol("*") {
		return nil, nil, nil, nil
	}
	if p.isKeyword("DISTINCT") {
		return nil, nil, nil, p.errorf("SELECT DISTINCT is not supported")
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
	switch {
	case fn == "COUNT" && p.acceptSymbol("*"):
		a = plan.Agg{Fn: plan.AggCountAll}
	case p.isKeyword("DISTINCT"):
		if fn != "COUNT" {
			return plan.Agg{}, p.errorf("DISTINCT is supported only in COUNT")
		}
		p.i++
		if t := p.peek(); t.kind == tokSymbol && t.text == "*" {
			return plan.Agg{}, p.errorf("COUNT(DISTINCT *) is not supported; name a column")
		}
		col, err := p.ident()
		if err != nil {
			return plan.Agg{}, err
		}
		a = plan.Agg{Fn: plan.AggCountDistinct, Column: col}
	default:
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

func (p *sqlParser) tail(q *plan.Query) ([]plan.OrderTarget, error) {
	var orders []plan.OrderTarget
	if p.acceptKeyword("ORDER") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		for {
			o, err := p.orderTarget()
			if err != nil {
				return nil, err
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
			return nil, err
		}
		q.Limit = n
	}
	if p.acceptKeyword("OFFSET") {
		n, err := p.count()
		if err != nil {
			return nil, err
		}
		q.Offset = n
	}
	return orders, nil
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

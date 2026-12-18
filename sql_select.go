package columnardb

import (
	"fmt"
	"strconv"
)

// sqlProjection reorders an aggregate result to the SELECT list's order:
// the engine returns group columns first, then aggregates.
type sqlProjection struct {
	names []string
}

func (pr sqlProjection) apply(res *Result) (*Result, error) {
	if pr.names == nil {
		return res, nil
	}
	out := &Result{}
	for _, n := range pr.names {
		i := res.ColumnIndex(n)
		if i < 0 {
			return nil, fmt.Errorf("columnardb: sql: %q is neither grouped nor aggregated", n)
		}
		out.Columns = append(out.Columns, res.Columns[i])
		out.vecs = append(out.vecs, res.vecs[i])
	}
	return out, nil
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
	cols, aggs, names, err := p.selectList()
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
		proj.names = names
	} else if cols != nil {
		q = q.Select(cols...)
	}
	if q, err = p.tail(q); err != nil {
		return nil, proj, err
	}
	p.acceptSymbol(";")
	if p.peek().kind != tokEOF {
		return nil, proj, p.errorf("unexpected %q", p.peek().text)
	}
	return q, proj, nil
}

func (p *sqlParser) selectList() (cols []string, aggs []Agg, names []string, err error) {
	if p.acceptSymbol("*") {
		return nil, nil, nil, nil
	}
	for {
		if p.isKeyword("COUNT", "SUM", "AVG", "MIN", "MAX") {
			a, err := p.aggregate()
			if err != nil {
				return nil, nil, nil, err
			}
			aggs = append(aggs, a)
			names = append(names, a.Name())
		} else {
			c, err := p.ident()
			if err != nil {
				return nil, nil, nil, err
			}
			cols = append(cols, c)
			names = append(names, c)
		}
		if !p.acceptSymbol(",") {
			return cols, aggs, names, nil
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

func (p *sqlParser) tail(q *Query) (*Query, error) {
	if p.acceptKeyword("ORDER") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		var orders []Order
		for {
			col, err := p.orderTarget()
			if err != nil {
				return nil, err
			}
			o := Asc(col)
			if p.acceptKeyword("DESC") {
				o = Desc(col)
			} else {
				p.acceptKeyword("ASC")
			}
			orders = append(orders, o)
			if !p.acceptSymbol(",") {
				break
			}
		}
		q = q.OrderBy(orders...)
	}
	if p.acceptKeyword("LIMIT") {
		n, err := p.count()
		if err != nil {
			return nil, err
		}
		q = q.Limit(n)
	}
	if p.acceptKeyword("OFFSET") {
		n, err := p.count()
		if err != nil {
			return nil, err
		}
		q = q.Offset(n)
	}
	return q, nil
}

// orderTarget accepts a column, an alias, or an aggregate written out in
// full, such as ORDER BY count(*) DESC.
func (p *sqlParser) orderTarget() (string, error) {
	if p.isKeyword("COUNT", "SUM", "AVG", "MIN", "MAX") {
		a, err := p.aggregate()
		return a.Name(), err
	}
	return p.ident()
}

func (p *sqlParser) count() (int, error) {
	t := p.next()
	n, err := strconv.Atoi(t.text)
	if t.kind != tokNumber || err != nil || n < 0 {
		p.i--
		return 0, p.errorf("expected a non-negative integer")
	}
	return n, nil
}

package sql

import (
	"fmt"
	"strconv"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// Parse parses a single-table SELECT. isColumn reports whether a name is
// a column of the table: a name in GROUP BY or HAVING means the column
// if there is one, else the SELECT item of that alias.
func Parse(text string, isColumn func(name string) bool) (plan.Query, error) {
	toks, err := lexSQL(text)
	if err != nil {
		return plan.Query{}, fmt.Errorf("sql: %w", err)
	}
	p := newParser(toks)
	st, err := p.selectStatement()
	if err != nil {
		return plan.Query{}, err
	}
	b := &binder{statement: st, aggs: p.aggs, isColumn: isColumn}
	return b.bind()
}

type selectItem struct {
	value plan.Scalar
	alias string
}

// clauseTerm is an expression of GROUP BY or ORDER BY, which, when it is a
// single integer or name, may refer to a SELECT item.
type clauseTerm struct {
	value      plan.Scalar
	tok        token
	alone      bool
	desc       bool
	nullsFirst bool
}

type statement struct {
	star       bool
	items      []selectItem
	filter     plan.Expr
	grouped    bool
	groupTerms []clauseTerm
	having     plan.Expr
	isAgg      bool
	orderTerms []clauseTerm
	orderAggs  int
	limit, off int
}

func (p *sqlParser) selectStatement() (*statement, error) {
	st := &statement{limit: -1}
	if err := p.expectKeyword("SELECT"); err != nil {
		return nil, err
	}
	if err := p.selectList(st); err != nil {
		return nil, err
	}
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	if _, err := p.ident(); err != nil {
		return nil, p.errorf("expected a table name")
	}
	if p.acceptKeyword("WHERE") {
		e, err := p.condition()
		if err != nil {
			return nil, err
		}
		if exprHasAggregate(e) {
			return nil, fmt.Errorf("sql: WHERE cannot contain aggregates; use HAVING")
		}
		if st.filter, err = lowerFilter(e); err != nil {
			return nil, err
		}
	}
	if p.acceptKeyword("GROUP") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		st.grouped = true
		var err error
		if st.groupTerms, err = p.clauseTerms(false); err != nil {
			return nil, err
		}
	}
	if p.acceptKeyword("HAVING") {
		var err error
		if st.having, err = p.condition(); err != nil {
			return nil, err
		}
	}
	st.isAgg = len(p.aggs) > 0 || st.grouped || st.having != nil
	st.orderAggs = len(p.aggs)
	if p.acceptKeyword("ORDER") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		var err error
		if st.orderTerms, err = p.clauseTerms(true); err != nil {
			return nil, err
		}
	}
	if err := p.limits(st); err != nil {
		return nil, err
	}
	p.acceptSymbol(";")
	if p.peek().kind != tokEOF {
		return nil, p.errorf("unexpected %q", p.peek().text)
	}
	return st, nil
}

func (p *sqlParser) selectList(st *statement) error {
	if p.acceptSymbol("*") {
		st.star = true
		return nil
	}
	if p.isKeyword("DISTINCT") {
		return p.errorf("SELECT DISTINCT is not supported")
	}
	for {
		v, err := p.value()
		if err != nil {
			return err
		}
		it := selectItem{value: v}
		if p.acceptKeyword("AS") {
			if it.alias, err = p.ident(); err != nil {
				return err
			}
		}
		st.items = append(st.items, it)
		if !p.acceptSymbol(",") {
			return nil
		}
	}
}

func (p *sqlParser) clauseTerms(withDirection bool) ([]clauseTerm, error) {
	var terms []clauseTerm
	for {
		start := p.i
		v, err := p.value()
		if err != nil {
			return nil, err
		}
		t := clauseTerm{value: v, tok: p.toks[start], alone: p.i == start+1}
		if withDirection {
			if p.acceptKeyword("DESC") {
				t.desc = true
			} else {
				p.acceptKeyword("ASC")
			}
			if t.nullsFirst, err = p.nullsOrder(); err != nil {
				return nil, err
			}
		}
		terms = append(terms, t)
		if !p.acceptSymbol(",") {
			return terms, nil
		}
	}
}

// nullsOrder parses an optional NULLS FIRST or NULLS LAST. The three are
// words rather than keywords, as in PostgreSQL, so columns may still be
// named first or last.
func (p *sqlParser) nullsOrder() (nullsFirst bool, err error) {
	if !p.acceptWord("NULLS") {
		return false, nil
	}
	switch {
	case p.acceptWord("FIRST"):
		return true, nil
	case p.acceptWord("LAST"):
		return false, nil
	}
	return false, p.errorf("expected FIRST or LAST after NULLS")
}

// acceptWord consumes an identifier that is word in any ASCII case.
func (p *sqlParser) acceptWord(word string) bool {
	t := p.peek()
	if t.kind != tokIdent {
		return false
	}
	if up, _ := keyword(t.text); up != word {
		return false
	}
	p.i++
	return true
}

func (p *sqlParser) limits(st *statement) error {
	var err error
	if p.acceptKeyword("LIMIT") {
		if st.limit, err = p.count(); err != nil {
			return err
		}
	}
	if p.acceptKeyword("OFFSET") {
		if st.off, err = p.count(); err != nil {
			return err
		}
	}
	return nil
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

func exprHasAggregate(e plan.Expr) bool {
	found := false
	walkConditions(e, func(c plan.CompareScalar) {
		for _, a := range c.Args {
			found = found || hasAggregate(a)
		}
	})
	return found
}

func walkConditions(e plan.Expr, fn func(plan.CompareScalar)) {
	switch x := e.(type) {
	case plan.AndExpr:
		for _, t := range x.Terms {
			walkConditions(t, fn)
		}
	case plan.OrExpr:
		for _, t := range x.Terms {
			walkConditions(t, fn)
		}
	case plan.NotExpr:
		walkConditions(x.Term, fn)
	case plan.CompareScalar:
		fn(x)
	}
}

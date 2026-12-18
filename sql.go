package columnardb

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// SQL runs a single-table SELECT:
//
//	SELECT * | col, ... | agg(col) [AS name], ...
//	FROM anything
//	[WHERE filter] [GROUP BY col, ...] [ORDER BY col [ASC|DESC], ...]
//	[LIMIT n] [OFFSET m]
//
// Filters support =, !=, <>, <, <=, >, >=, [NOT] BETWEEN, [NOT] IN,
// IS [NOT] NULL, [NOT] LIKE with a pattern of the form 'abc', 'abc%' or
// '%abc%', and AND, OR, NOT and parentheses. Aggregates are COUNT(*),
// COUNT, SUM, AVG, MIN and MAX. There are no joins or expressions: this is
// a front end for the query builder, not a general SQL engine.
func (db *DB) SQL(ctx context.Context, query string) (*Result, error) {
	q, proj, err := db.parseSelect(query)
	if err != nil {
		return nil, err
	}
	res, err := q.Run(ctx)
	if err != nil {
		return nil, err
	}
	return proj.apply(res)
}

// ParseFilter parses a WHERE clause on its own, such as "age > 30 AND
// city = 'oslo'".
func ParseFilter(text string) (Expr, error) {
	toks, err := lexSQL(text)
	if err != nil {
		return nil, fmt.Errorf("columnardb: %w", err)
	}
	p := &sqlParser{toks: toks}
	e, err := p.expr()
	if err == nil && p.peek().kind != tokEOF {
		err = p.errorf("unexpected %q", p.peek().text)
	}
	if err != nil {
		return nil, fmt.Errorf("columnardb: %w", err)
	}
	return e, nil
}

type sqlParser struct {
	toks []token
	i    int
}

func (p *sqlParser) peek() token { return p.toks[p.i] }

func (p *sqlParser) next() token {
	t := p.toks[p.i]
	if t.kind != tokEOF {
		p.i++
	}
	return t
}

func (p *sqlParser) isKeyword(words ...string) bool {
	t := p.peek()
	if t.kind != tokKeyword {
		return false
	}
	for _, w := range words {
		if t.text == w {
			return true
		}
	}
	return false
}

func (p *sqlParser) acceptKeyword(w string) bool {
	if p.isKeyword(w) {
		p.i++
		return true
	}
	return false
}

func (p *sqlParser) acceptSymbol(s string) bool {
	if t := p.peek(); t.kind == tokSymbol && t.text == s {
		p.i++
		return true
	}
	return false
}

func (p *sqlParser) expectKeyword(w string) error {
	if !p.acceptKeyword(w) {
		return p.errorf("expected %s", w)
	}
	return nil
}

func (p *sqlParser) expectSymbol(s string) error {
	if !p.acceptSymbol(s) {
		return p.errorf("expected %q", s)
	}
	return nil
}

func (p *sqlParser) errorf(format string, args ...any) error {
	t := p.peek()
	where := "end of input"
	if t.kind != tokEOF {
		where = fmt.Sprintf("%q at position %d", t.text, t.pos)
	}
	return fmt.Errorf("sql: "+format+" (near %s)", append(args, where)...)
}

func (p *sqlParser) ident() (string, error) {
	t := p.next()
	if t.kind != tokIdent {
		p.i--
		return "", p.errorf("expected a column name")
	}
	return t.text, nil
}

func (p *sqlParser) expr() (Expr, error) {
	terms := []Expr{}
	for {
		e, err := p.andExpr()
		if err != nil {
			return nil, err
		}
		terms = append(terms, e)
		if !p.acceptKeyword("OR") {
			break
		}
	}
	if len(terms) == 1 {
		return terms[0], nil
	}
	return Or(terms...), nil
}

func (p *sqlParser) andExpr() (Expr, error) {
	terms := []Expr{}
	for {
		e, err := p.notExpr()
		if err != nil {
			return nil, err
		}
		terms = append(terms, e)
		if !p.acceptKeyword("AND") {
			break
		}
	}
	if len(terms) == 1 {
		return terms[0], nil
	}
	return And(terms...), nil
}

func (p *sqlParser) notExpr() (Expr, error) {
	if p.acceptKeyword("NOT") {
		e, err := p.notExpr()
		if err != nil {
			return nil, err
		}
		return Not(e), nil
	}
	if p.acceptSymbol("(") {
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		return e, p.expectSymbol(")")
	}
	return p.predicate()
}

func (p *sqlParser) predicate() (Expr, error) {
	col, err := p.ident()
	if err != nil {
		return nil, err
	}
	if p.acceptKeyword("IS") {
		isNot := p.acceptKeyword("NOT")
		if err := p.expectKeyword("NULL"); err != nil {
			return nil, err
		}
		if isNot {
			return NotNull(col), nil
		}
		return IsNull(col), nil
	}
	isNot := p.acceptKeyword("NOT")
	e, err := p.keywordPredicate(col)
	if err != nil || e != nil {
		if isNot && e != nil {
			e = Not(e)
		}
		return e, err
	}
	if isNot {
		return nil, p.errorf("expected BETWEEN, IN or LIKE after NOT")
	}
	return p.comparison(col)
}

func (p *sqlParser) keywordPredicate(col string) (Expr, error) {
	switch {
	case p.acceptKeyword("BETWEEN"):
		lo, err := p.literal()
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("AND"); err != nil {
			return nil, err
		}
		hi, err := p.literal()
		if err != nil {
			return nil, err
		}
		return Between(col, lo, hi), nil
	case p.acceptKeyword("IN"):
		if err := p.expectSymbol("("); err != nil {
			return nil, err
		}
		var vals []any
		for {
			v, err := p.literal()
			if err != nil {
				return nil, err
			}
			vals = append(vals, v)
			if !p.acceptSymbol(",") {
				break
			}
		}
		return In(col, vals...), p.expectSymbol(")")
	case p.acceptKeyword("LIKE"):
		t := p.next()
		if t.kind != tokString {
			return nil, p.errorf("LIKE needs a string pattern")
		}
		return likeExpr(col, t.text)
	}
	return nil, nil
}

// likeExpr supports the patterns that map onto the engine's fast paths.
func likeExpr(col, pattern string) (Expr, error) {
	inner := strings.Trim(pattern, "%")
	if strings.ContainsAny(inner, "%_") {
		return nil, fmt.Errorf("sql: LIKE supports 'abc', 'abc%%' and '%%abc%%' patterns only, got %q", pattern)
	}
	starts, ends := strings.HasPrefix(pattern, "%"), strings.HasSuffix(pattern, "%") && len(pattern) > 1
	switch {
	case starts && ends:
		return Contains(col, inner), nil
	case ends:
		return HasPrefix(col, inner), nil
	case starts:
		return nil, fmt.Errorf("sql: LIKE '%%abc' (suffix) is not supported; use '%%abc%%'")
	}
	return Eq(col, inner), nil
}

func (p *sqlParser) comparison(col string) (Expr, error) {
	t := p.next()
	if t.kind != tokSymbol {
		p.i--
		return nil, p.errorf("expected a comparison after %q", col)
	}
	v, err := p.literal()
	if err != nil {
		return nil, err
	}
	switch t.text {
	case "=":
		return Eq(col, v), nil
	case "!=", "<>":
		return Ne(col, v), nil
	case "<":
		return Lt(col, v), nil
	case "<=":
		return Le(col, v), nil
	case ">":
		return Gt(col, v), nil
	case ">=":
		return Ge(col, v), nil
	}
	p.i--
	return nil, p.errorf("unknown operator %q", t.text)
}

func (p *sqlParser) literal() (any, error) {
	t := p.next()
	switch {
	case t.kind == tokString:
		return t.text, nil
	case t.kind == tokNumber:
		if n, err := strconv.ParseInt(t.text, 10, 64); err == nil {
			return n, nil
		}
		f, err := strconv.ParseFloat(t.text, 64)
		if err != nil {
			return nil, fmt.Errorf("sql: bad number %q", t.text)
		}
		return f, nil
	case t.kind == tokKeyword && (t.text == "TRUE" || t.text == "FALSE"):
		return t.text == "TRUE", nil
	case t.kind == tokKeyword && t.text == "NULL":
		return nil, fmt.Errorf("sql: comparing with NULL is never true; use IS NULL")
	}
	p.i--
	return nil, p.errorf("expected a value")
}

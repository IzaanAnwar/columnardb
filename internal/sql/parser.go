package sql

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// ParseFilter parses a WHERE clause on its own.
func ParseFilter(text string) (plan.Expr, error) {
	toks, err := lexSQL(text)
	if err != nil {
		return nil, err
	}
	p := newParser(toks)
	e, err := p.condition()
	if err == nil && p.peek().kind != tokEOF {
		err = p.errorf("unexpected %q", p.peek().text)
	}
	if err != nil {
		return nil, err
	}
	if len(p.aggs) > 0 {
		return nil, fmt.Errorf("sql: a filter cannot contain aggregates")
	}
	return lowerFilter(e), nil
}

type sqlParser struct {
	toks []token
	i    int
	// aggs holds every aggregate the statement uses, once each: an
	// aggregate in an expression parses to an AggRef into it.
	aggs   []plan.Agg
	aggIdx map[string]int
}

func newParser(toks []token) *sqlParser {
	return &sqlParser{toks: toks, aggIdx: map[string]int{}}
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
	t := p.peek()
	if t.kind != tokIdent {
		return "", p.errorf("expected a column name")
	}
	p.i++
	return t.text, nil
}

// expr parses an expression: a plan.Scalar for a value, or a plan.Expr
// for a condition. Precedence, loosest first: OR, AND, NOT, comparisons
// (and IS, BETWEEN, IN, LIKE), + and -, * / and %, unary minus.
func (p *sqlParser) expr() (any, error) {
	return p.junction("OR", p.andExpr, plan.Or)
}

func (p *sqlParser) andExpr() (any, error) {
	return p.junction("AND", p.notExpr, plan.And)
}

func (p *sqlParser) junction(word string, operand func() (any, error), build func(...plan.Expr) plan.Expr) (any, error) {
	first, err := operand()
	if err != nil || !p.isKeyword(word) {
		return first, err
	}
	e, err := p.asCondition(first)
	if err != nil {
		return nil, err
	}
	terms := []plan.Expr{e}
	for p.acceptKeyword(word) {
		t, err := operand()
		if err != nil {
			return nil, err
		}
		if e, err = p.asCondition(t); err != nil {
			return nil, err
		}
		terms = append(terms, e)
	}
	return build(terms...), nil
}

func (p *sqlParser) notExpr() (any, error) {
	if !p.acceptKeyword("NOT") {
		return p.predicate()
	}
	t, err := p.notExpr()
	if err != nil {
		return nil, err
	}
	e, err := p.asCondition(t)
	if err != nil {
		return nil, err
	}
	return plan.Not(e), nil
}

// condition parses an expression that must be a condition.
func (p *sqlParser) condition() (plan.Expr, error) {
	t, err := p.expr()
	if err != nil {
		return nil, err
	}
	return p.asCondition(t)
}

func (p *sqlParser) asCondition(t any) (plan.Expr, error) {
	switch x := t.(type) {
	case plan.Expr:
		return x, nil
	case plan.ColRef:
		return nil, p.errorf("expected a comparison after %q", x.Name)
	}
	return nil, p.errorf("expected a comparison")
}

func (p *sqlParser) asValue(t any) (plan.Scalar, error) {
	switch x := t.(type) {
	case decimalLit:
		return x.constant(), nil
	case interval:
		return nil, errIntervalUse
	case plan.Scalar:
		return x, nil
	}
	return nil, p.errorf("expected a value, not a condition")
}

// checkOperand rejects a condition as an operand of arithmetic; constants
// stay unconverted so that they can fold.
func (p *sqlParser) checkOperand(t any) error {
	switch t.(type) {
	case decimalLit, interval:
		return nil
	}
	_, err := p.asValue(t)
	return err
}

// value parses an expression that must be a value.
func (p *sqlParser) value() (plan.Scalar, error) {
	t, err := p.additive()
	if err != nil {
		return nil, err
	}
	return p.asValue(t)
}

var comparisons = map[string]plan.Op{
	"=": plan.OpEq, "!=": plan.OpNe, "<>": plan.OpNe, "<": plan.OpLt, "<=": plan.OpLe, ">": plan.OpGt, ">=": plan.OpGe,
}

func (p *sqlParser) predicate() (any, error) {
	l, err := p.additive()
	if err != nil {
		return nil, err
	}
	if t := p.peek(); t.kind == tokSymbol && comparisons[t.text] != plan.OpUnknown {
		x, err := p.asValue(l)
		if err != nil {
			return nil, err
		}
		p.i++
		y, err := p.value()
		if err != nil {
			return nil, err
		}
		return compare(comparisons[t.text], x, y)
	}
	if !p.isKeyword("IS", "NOT", "BETWEEN", "IN", "LIKE") {
		return l, nil
	}
	x, err := p.asValue(l)
	if err != nil {
		return nil, err
	}
	if p.acceptKeyword("IS") {
		isNot := p.acceptKeyword("NOT")
		if err := p.expectKeyword("NULL"); err != nil {
			return nil, err
		}
		var e plan.Expr = plan.CompareScalar{Op: plan.OpIsNull, Args: []plan.Scalar{x}}
		if isNot {
			e = plan.Not(e)
		}
		return e, nil
	}
	isNot := p.acceptKeyword("NOT")
	e, err := p.keywordPredicate(x)
	if err != nil {
		return nil, err
	}
	if e == nil {
		return nil, p.errorf("expected BETWEEN, IN or LIKE after NOT")
	}
	if isNot {
		e = plan.Not(e)
	}
	return e, nil
}

func (p *sqlParser) keywordPredicate(x plan.Scalar) (plan.Expr, error) {
	switch {
	case p.acceptKeyword("BETWEEN"):
		lo, err := p.value()
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("AND"); err != nil {
			return nil, err
		}
		hi, err := p.value()
		if err != nil {
			return nil, err
		}
		return compare(plan.OpBetween, x, lo, hi)
	case p.acceptKeyword("IN"):
		if err := p.expectSymbol("("); err != nil {
			return nil, err
		}
		args := []plan.Scalar{x}
		for {
			v, err := p.value()
			if err != nil {
				return nil, err
			}
			args = append(args, v)
			if !p.acceptSymbol(",") {
				break
			}
		}
		if err := p.expectSymbol(")"); err != nil {
			return nil, err
		}
		return compare(plan.OpIn, args...)
	case p.acceptKeyword("LIKE"):
		pattern, err := p.stringConst("LIKE needs a string pattern")
		if err != nil {
			return nil, err
		}
		var escape string
		if p.acceptWord("ESCAPE") {
			if escape, err = p.stringConst("ESCAPE needs a string"); err != nil {
				return nil, err
			}
		}
		return likeExpr(x, pattern, escape)
	}
	return nil, nil
}

func compare(op plan.Op, args ...plan.Scalar) (plan.Expr, error) {
	for _, a := range args {
		if c, ok := a.(plan.Const); ok && c.Value == nil {
			return nil, fmt.Errorf("sql: comparing with NULL is never true; use IS NULL")
		}
	}
	return plan.CompareScalar{Op: op, Args: args}, nil
}

func (p *sqlParser) stringConst(want string) (string, error) {
	t := p.peek()
	if t.kind != tokString {
		return "", p.errorf("%s", want)
	}
	p.i++
	return t.text, nil
}

// likeExpr maps a pattern of one literal onto the scan's faster
// comparisons: 'abc' to equality, 'abc%' to a prefix and '%abc%' to a
// substring. Any other pattern stays a LIKE.
func likeExpr(x plan.Scalar, pattern, escape string) (plan.Expr, error) {
	lp, err := plan.ParseLike(pattern, escape)
	if err != nil {
		return nil, fmt.Errorf("sql: %w", err)
	}
	lit, isLiteral := "", true
	switch len(lp.Parts) {
	case 0:
	case 1:
		lit, isLiteral = lp.Parts[0].Literal()
	default:
		isLiteral = false
	}
	switch {
	case !isLiteral:
	case lp.AnchorStart && lp.AnchorEnd:
		return compare(plan.OpEq, x, plan.Const{Value: lit})
	case lp.AnchorStart:
		return compare(plan.OpPrefix, x, plan.Const{Value: lit})
	case !lp.AnchorEnd:
		return compare(plan.OpContains, x, plan.Const{Value: lit})
	}
	args := []plan.Scalar{x, plan.Const{Value: pattern}}
	if escape != "" {
		args = append(args, plan.Const{Value: escape})
	}
	return compare(plan.OpLike, args...)
}

var arithOps = map[string]plan.ArithOp{"+": plan.ArithAdd, "-": plan.ArithSub, "*": plan.ArithMul, "/": plan.ArithDiv, "%": plan.ArithMod}

func (p *sqlParser) additive() (any, error) {
	return p.arith(p.multiplicative, "+", "-")
}

func (p *sqlParser) multiplicative() (any, error) {
	return p.arith(p.unary, "*", "/", "%")
}

func (p *sqlParser) arith(operand func() (any, error), symbols ...string) (any, error) {
	l, err := operand()
	if err != nil {
		return nil, err
	}
	for {
		t := p.peek()
		if t.kind != tokSymbol || !slices.Contains(symbols, t.text) {
			return l, nil
		}
		if err := p.checkOperand(l); err != nil {
			return nil, err
		}
		p.i++
		r, err := operand()
		if err != nil {
			return nil, err
		}
		if err := p.checkOperand(r); err != nil {
			return nil, err
		}
		op := arithOps[t.text]
		if l, err = p.fold(op, l, r); err != nil {
			return nil, err
		}
	}
}

// fold computes op on constants where the result is exact, and otherwise
// returns the operation.
func (p *sqlParser) fold(op plan.ArithOp, l, r any) (any, error) {
	_, lInterval := l.(interval)
	_, rInterval := r.(interval)
	if lInterval || rInterval {
		return foldInterval(op, l, r)
	}
	x, lDecimal := l.(decimalLit)
	y, rDecimal := r.(decimalLit)
	if lDecimal && rDecimal {
		if d, ok := foldDecimal(op, x, y); ok {
			return d, nil
		}
	}
	lv, err := p.asValue(l)
	if err != nil {
		return nil, err
	}
	rv, err := p.asValue(r)
	if err != nil {
		return nil, err
	}
	return plan.Arith{Op: op, L: lv, R: rv}, nil
}

func (p *sqlParser) unary() (any, error) {
	if !p.acceptSymbol("-") {
		return p.primary()
	}
	if t := p.peek(); t.kind == tokNumber {
		// Negated as text, so -9223372036854775808 stays an integer.
		p.i++
		return literal("-" + t.text)
	}
	t, err := p.unary()
	if err != nil {
		return nil, err
	}
	if d, ok := t.(decimalLit); ok {
		return d.neg()
	}
	x, err := p.asValue(t)
	if err != nil {
		return nil, err
	}
	if c, ok := x.(plan.Const); ok {
		switch v := c.Value.(type) {
		case int64:
			if v == math.MinInt64 {
				return nil, fmt.Errorf("sql: -(%d) overflows int64", v)
			}
			return plan.Const{Value: -v}, nil
		case float64:
			return plan.Const{Value: -v}, nil
		}
	}
	return plan.Neg{X: x}, nil
}

func number(text string) (plan.Const, error) {
	if n, err := strconv.ParseInt(text, 10, 64); err == nil {
		return plan.Const{Value: n}, nil
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return plan.Const{}, fmt.Errorf("sql: bad number %q", text)
	}
	return plan.Const{Value: f}, nil
}

func (p *sqlParser) primary() (any, error) {
	t := p.peek()
	switch {
	case t.kind == tokNumber:
		p.i++
		return literal(t.text)
	case t.kind == tokString:
		p.i++
		return plan.Const{Value: t.text}, nil
	case t.kind == tokKeyword && (t.text == "TRUE" || t.text == "FALSE"):
		p.i++
		return plan.Const{Value: t.text == "TRUE"}, nil
	case t.kind == tokKeyword && t.text == "NULL":
		p.i++
		return plan.Const{Value: nil}, nil
	case p.isKeyword("COUNT", "SUM", "AVG", "MIN", "MAX"):
		return p.aggregate()
	case t.kind == tokSymbol && t.text == "(":
		p.i++
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		return e, p.expectSymbol(")")
	case t.kind == tokIdent:
		p.i++
		next := p.peek()
		switch {
		case strings.EqualFold(t.text, "case") && p.isWord("when"):
			return p.caseExpr()
		case strings.EqualFold(t.text, "case") && next.kind != tokEOF && isWordToken(p.toks[p.i+1], "when"):
			return nil, p.errorf("CASE x WHEN ... is not supported; write CASE WHEN x = ... THEN")
		case strings.EqualFold(t.text, "extract") && p.acceptSymbol("("):
			return p.extract()
		case strings.EqualFold(t.text, "cast") && p.acceptSymbol("("):
			return p.castExpr()
		case strings.EqualFold(t.text, "substring") && p.acceptSymbol("("):
			return p.substring()
		case strings.EqualFold(t.text, "date") && next.kind == tokString:
			p.i++
			return parseDate(next.text)
		case strings.EqualFold(t.text, "interval") && next.kind == tokString:
			return p.intervalLit()
		case p.acceptSymbol("("):
			return p.call(t.text)
		}
		return plan.ColRef{Name: t.text}, nil
	}
	return nil, p.errorf("expected a value")
}

// isWord reports whether the next token is word, which CASE reads in
// context rather than reserving it: a column may be named end.
func (p *sqlParser) isWord(word string) bool { return isWordToken(p.peek(), word) }

func isWordToken(t token, word string) bool {
	return (t.kind == tokIdent || t.kind == tokKeyword) && strings.EqualFold(t.text, word)
}

// acceptWord consumes the next token if it is word, in any case.
func (p *sqlParser) acceptWord(word string) bool {
	if p.isWord(word) {
		p.i++
		return true
	}
	return false
}

// caseExpr parses the rest of CASE WHEN c THEN x [WHEN ...] [ELSE y] END.
// Its conditions are lowered as WHERE's are.
func (p *sqlParser) caseExpr() (plan.Scalar, error) {
	var c plan.Case
	for p.acceptWord("WHEN") {
		cond, err := p.condition()
		if err != nil {
			return nil, err
		}
		cond = lowerFilter(cond)
		if !p.acceptWord("THEN") {
			return nil, p.errorf("expected THEN")
		}
		v, err := p.value()
		if err != nil {
			return nil, err
		}
		c.Whens = append(c.Whens, plan.When{Cond: cond, Then: v})
	}
	if p.acceptWord("ELSE") {
		v, err := p.value()
		if err != nil {
			return nil, err
		}
		if k, ok := v.(plan.Const); !ok || k.Value != nil {
			c.Else = v
		}
	}
	if !p.acceptWord("END") {
		return nil, p.errorf("expected WHEN, ELSE or END")
	}
	return c, nil
}

func (p *sqlParser) call(name string) (plan.Scalar, error) {
	c := plan.Call{Fn: strings.ToLower(name)}
	if p.acceptSymbol(")") {
		return c, nil
	}
	for {
		a, err := p.value()
		if err != nil {
			return nil, err
		}
		c.Args = append(c.Args, a)
		if !p.acceptSymbol(",") {
			break
		}
	}
	if c.Fn == "date_trunc" {
		c.Args[0] = lowerUnit(c.Args[0])
	}
	return c, p.expectSymbol(")")
}

// extract parses the rest of EXTRACT(field FROM value) into the call
// extract('field', value).
func (p *sqlParser) extract() (plan.Scalar, error) {
	t := p.peek()
	if t.kind != tokIdent && t.kind != tokString {
		return nil, p.errorf("EXTRACT needs a field such as minute")
	}
	p.i++
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	x, err := p.value()
	if err != nil {
		return nil, err
	}
	return plan.Call{Fn: "extract", Args: []plan.Scalar{lowerUnit(plan.Const{Value: t.text}), x}}, p.expectSymbol(")")
}

// substring parses the rest of substring(s, start[, length]) or of the
// standard's substring(s [FROM start] [FOR length]) into the call
// substring(s, start[, length]).
func (p *sqlParser) substring() (plan.Scalar, error) {
	x, err := p.value()
	if err != nil {
		return nil, err
	}
	c := plan.Call{Fn: "substring", Args: []plan.Scalar{x}}
	if p.acceptSymbol(",") {
		for {
			a, err := p.value()
			if err != nil {
				return nil, err
			}
			c.Args = append(c.Args, a)
			if !p.acceptSymbol(",") {
				return c, p.expectSymbol(")")
			}
		}
	}
	start := plan.Scalar(plan.Const{Value: int64(1)})
	hasFrom := p.acceptKeyword("FROM")
	if hasFrom {
		if start, err = p.value(); err != nil {
			return nil, err
		}
	}
	c.Args = append(c.Args, start)
	if p.acceptWord("FOR") {
		length, err := p.value()
		if err != nil {
			return nil, err
		}
		c.Args = append(c.Args, length)
	} else if !hasFrom {
		return nil, p.errorf("expected FROM, FOR or a comma in substring")
	}
	return c, p.expectSymbol(")")
}

// lowerUnit spells a time unit in lower case, so that the calls that
// differ only in its case have one key.
func lowerUnit(s plan.Scalar) plan.Scalar {
	if c, ok := s.(plan.Const); ok {
		if u, ok := c.Value.(string); ok {
			return plan.Const{Value: strings.ToLower(u)}
		}
	}
	return s
}

var sqlAggs = map[string]plan.AggFunc{"SUM": plan.AggSum, "AVG": plan.AggAvg, "MIN": plan.AggMin, "MAX": plan.AggMax, "COUNT": plan.AggCount}

// aggregate parses an aggregate call into a reference to p.aggs.
func (p *sqlParser) aggregate() (plan.Scalar, error) {
	fn := p.next().text
	if err := p.expectSymbol("("); err != nil {
		return nil, err
	}
	var a plan.Agg
	switch {
	case fn == "COUNT" && p.acceptSymbol("*"):
		a = plan.Agg{Fn: plan.AggCountAll}
	case p.isKeyword("DISTINCT"):
		if fn != "COUNT" {
			return nil, p.errorf("DISTINCT is supported only in COUNT")
		}
		p.i++
		if t := p.peek(); t.kind == tokSymbol && t.text == "*" {
			return nil, p.errorf("COUNT(DISTINCT *) is not supported; name a column")
		}
		col, err := p.ident()
		if err != nil {
			return nil, err
		}
		a = plan.Agg{Fn: plan.AggCountDistinct, Column: col}
	default:
		arg, err := p.value()
		if err != nil {
			return nil, err
		}
		if hasAggregate(arg) {
			return nil, fmt.Errorf("sql: aggregates cannot be nested")
		}
		a = plan.Agg{Fn: sqlAggs[fn], Arg: arg}
		if col, ok := arg.(plan.ColRef); ok {
			a = plan.Agg{Fn: sqlAggs[fn], Column: col.Name}
		}
	}
	if err := p.expectSymbol(")"); err != nil {
		return nil, err
	}
	key := plan.AggKey(a)
	i, ok := p.aggIdx[key]
	if !ok {
		i = len(p.aggs)
		p.aggIdx[key] = i
		p.aggs = append(p.aggs, a)
	}
	return plan.AggRef{Index: i}, nil
}

func hasAggregate(s plan.Scalar) bool {
	switch x := s.(type) {
	case plan.AggRef:
		return true
	case plan.Arith:
		return hasAggregate(x.L) || hasAggregate(x.R)
	case plan.Neg:
		return hasAggregate(x.X)
	case plan.Call:
		return slices.ContainsFunc(x.Args, hasAggregate)
	case plan.Case:
		for _, w := range x.Whens {
			if exprHasAggregate(w.Cond) || hasAggregate(w.Then) {
				return true
			}
		}
		return x.Else != nil && hasAggregate(x.Else)
	}
	return false
}

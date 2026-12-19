package sql

import (
	"fmt"

	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// binder resolves a parsed statement's names, ordinals and aliases into
// a query.
type binder struct {
	*statement
	aggs     []plan.Agg
	isColumn func(string) bool
	groupBy  []plan.Scalar
	keys     map[string]bool
}

func (b *binder) bind() (plan.Query, error) {
	if b.isColumn == nil {
		b.isColumn = func(string) bool { return true }
	}
	q := plan.Query{Filter: b.filter, Limit: b.limit, Offset: b.off}
	if !b.isAgg {
		return b.bindPlain(q)
	}
	return b.bindAggregate(q)
}

func (b *binder) bindPlain(q plan.Query) (plan.Query, error) {
	for _, it := range b.items {
		c, ok := it.value.(plan.ColRef)
		switch {
		case !ok:
			return q, fmt.Errorf("sql: expressions in a SELECT without aggregates or GROUP BY are not supported yet")
		case it.alias != "":
			return q, fmt.Errorf("sql: AS in a SELECT without aggregates or GROUP BY is not supported yet")
		}
		q.Columns = append(q.Columns, c.Name)
	}
	for _, o := range b.orderTerms {
		var name string
		if k, ok := ordinal(o); ok {
			if err := b.checkOrdinal("ORDER BY", k); err != nil {
				return q, err
			}
			name = q.Columns[k-1]
		} else if c, ok := o.value.(plan.ColRef); ok {
			name = c.Name
		} else if hasAggregate(o.value) {
			return q, errAggNotSelected(plan.Name(o.value, b.aggs))
		} else {
			return q, fmt.Errorf("sql: ORDER BY an expression in a SELECT without aggregates or GROUP BY is not supported yet")
		}
		q.Order = append(q.Order, plan.Order{Column: name, IsDesc: o.desc, NullsFirst: o.nullsFirst})
	}
	return q, nil
}

func (b *binder) bindAggregate(q plan.Query) (plan.Query, error) {
	b.keys = map[string]bool{}
	for _, g := range b.groupTerms {
		v, err := b.groupKey(g)
		if err != nil {
			return q, err
		}
		q.GroupBy = append(q.GroupBy, v)
		b.keys[plan.Key(v)] = true
	}
	b.groupBy = q.GroupBy
	if b.having != nil {
		var err error
		if q.Having, err = b.bindHaving(b.having); err != nil {
			return q, err
		}
	}
	q.Aggs = b.aggs[:b.orderAggs]
	if b.star {
		for _, g := range q.GroupBy {
			b.items = append(b.items, selectItem{value: g})
		}
	}
	for _, it := range b.items {
		if err := b.checkGrouped(it.value); err != nil {
			return q, err
		}
		q.Post = append(q.Post, plan.Projection{Name: b.itemName(it), Value: it.value})
	}
	if q.Post == nil {
		q.Post = []plan.Projection{}
	}
	for _, o := range b.orderTerms {
		at, err := b.orderPosition(o, len(q.GroupBy)+len(q.Aggs))
		if err != nil {
			return q, err
		}
		q.Order = append(q.Order, plan.Order{Column: plan.Name(o.value, b.aggs), IsDesc: o.desc, NullsFirst: o.nullsFirst})
		q.OrderAt = append(q.OrderAt, at)
	}
	return q, nil
}

// groupKey resolves a GROUP BY term: an integer is a SELECT item's
// position, and a name that is no column is a SELECT item's alias.
func (b *binder) groupKey(g clauseTerm) (plan.Scalar, error) {
	if k, ok := ordinal(g); ok {
		if err := b.checkOrdinal("GROUP BY", k); err != nil {
			return nil, err
		}
		v := b.items[k-1].value
		if hasAggregate(v) {
			return nil, fmt.Errorf("sql: GROUP BY %d refers to an aggregate", k)
		}
		return v, nil
	}
	v, err := b.resolveAliases(g.value)
	if err != nil {
		return nil, err
	}
	if hasAggregate(v) {
		return nil, fmt.Errorf("sql: GROUP BY cannot contain aggregates")
	}
	return v, nil
}

func (b *binder) checkOrdinal(clause string, k int64) error {
	if k < 1 || k > int64(len(b.items)) {
		return fmt.Errorf("sql: %s %d is out of range: the SELECT list has %d items", clause, k, len(b.items))
	}
	return nil
}

func ordinal(t clauseTerm) (int64, bool) {
	c, _ := t.value.(plan.Const)
	k, isInt := c.Value.(int64)
	return k, isInt && t.alone && t.tok.kind == tokNumber
}

// resolveAliases replaces each name in s that is no column by the SELECT
// item of that alias.
func (b *binder) resolveAliases(s plan.Scalar) (plan.Scalar, error) {
	switch x := s.(type) {
	case plan.ColRef:
		if b.isColumn(x.Name) {
			return x, nil
		}
		var found plan.Scalar
		for _, it := range b.items {
			switch {
			case it.alias != x.Name:
			case found == nil:
				found = it.value
			case plan.Key(found) != plan.Key(it.value):
				return nil, fmt.Errorf("sql: %q is ambiguous: more than one SELECT item has that alias", x.Name)
			}
		}
		if found == nil {
			return x, nil
		}
		return found, nil
	case plan.Arith:
		l, err := b.resolveAliases(x.L)
		if err != nil {
			return nil, err
		}
		r, err := b.resolveAliases(x.R)
		return plan.Arith{Op: x.Op, L: l, R: r}, err
	case plan.Neg:
		v, err := b.resolveAliases(x.X)
		return plan.Neg{X: v}, err
	case plan.Call:
		args, err := b.resolveAll(x.Args)
		return plan.Call{Fn: x.Fn, Args: args}, err
	case plan.Case:
		out := plan.Case{Whens: make([]plan.When, len(x.Whens))}
		for i, w := range x.Whens {
			v, err := b.resolveAliases(w.Then)
			if err != nil {
				return nil, err
			}
			out.Whens[i] = plan.When{Cond: w.Cond, Then: v}
		}
		if x.Else != nil {
			v, err := b.resolveAliases(x.Else)
			if err != nil {
				return nil, err
			}
			out.Else = v
		}
		return out, nil
	}
	return s, nil
}

func (b *binder) resolveAll(args []plan.Scalar) ([]plan.Scalar, error) {
	out := make([]plan.Scalar, len(args))
	for i, a := range args {
		var err error
		if out[i], err = b.resolveAliases(a); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// checkGrouped checks that s can be computed per group: from group
// columns, aggregates and constants.
func (b *binder) checkGrouped(s plan.Scalar) error {
	if b.keys[plan.Key(s)] {
		return nil
	}
	switch x := s.(type) {
	case plan.ColRef:
		return fmt.Errorf("sql: %q is neither grouped nor aggregated", x.Name)
	case plan.Arith:
		if err := b.checkGrouped(x.L); err != nil {
			return err
		}
		return b.checkGrouped(x.R)
	case plan.Neg:
		return b.checkGrouped(x.X)
	case plan.Call:
		for _, a := range x.Args {
			if err := b.checkGrouped(a); err != nil {
				return err
			}
		}
	case plan.Case:
		for _, w := range x.Whens {
			var err error
			walkConditions(w.Cond, func(c plan.CompareScalar) {
				for _, a := range c.Args {
					if err == nil {
						err = b.checkGrouped(a)
					}
				}
			})
			if err != nil {
				return err
			}
			if err := b.checkGrouped(w.Then); err != nil {
				return err
			}
		}
		if x.Else != nil {
			return b.checkGrouped(x.Else)
		}
	}
	return nil
}

func (b *binder) bindHaving(e plan.Expr) (plan.Expr, error) {
	switch x := e.(type) {
	case plan.AndExpr:
		terms, err := b.bindHavingTerms(x.Terms)
		return plan.And(terms...), err
	case plan.OrExpr:
		terms, err := b.bindHavingTerms(x.Terms)
		return plan.Or(terms...), err
	case plan.NotExpr:
		t, err := b.bindHaving(x.Term)
		return plan.Not(t), err
	case plan.CompareScalar:
		args, err := b.resolveAll(x.Args)
		if err != nil {
			return nil, err
		}
		for _, a := range args {
			if err := b.checkGrouped(a); err != nil {
				return nil, err
			}
		}
		return plan.CompareScalar{Op: x.Op, Args: args}, nil
	}
	return nil, fmt.Errorf("sql: unsupported condition %T in HAVING", e)
}

func (b *binder) bindHavingTerms(terms []plan.Expr) ([]plan.Expr, error) {
	out := make([]plan.Expr, len(terms))
	for i, t := range terms {
		var err error
		if out[i], err = b.bindHaving(t); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (b *binder) itemName(it selectItem) string {
	if it.alias != "" {
		return it.alias
	}
	return plan.Name(it.value, b.aggs)
}

// orderPosition resolves an ORDER BY term to a result column: by SELECT
// item position, by output name, or as an expression that a SELECT item
// or group column computes.
func (b *binder) orderPosition(o clauseTerm, base int) (int, error) {
	if k, ok := ordinal(o); ok {
		if err := b.checkOrdinal("ORDER BY", k); err != nil {
			return -1, err
		}
		return base + int(k) - 1, nil
	}
	key := plan.Key(o.value)
	if c, ok := o.value.(plan.ColRef); ok && o.alone {
		names := make([]string, len(b.items))
		keys := make([]string, len(b.items))
		for j, it := range b.items {
			names[j], keys[j] = b.itemName(it), plan.Key(it.value)
		}
		j, err := plan.ResolveName(c.Name, names, keys)
		if err != nil || j >= 0 {
			return base + j, err
		}
		for i, g := range b.groupBy {
			if plan.Key(g) == key {
				return i, nil
			}
		}
		return -1, plan.ErrOrderByUnknown(c.Name)
	}
	for j, it := range b.items {
		if plan.Key(it.value) == key {
			return base + j, nil
		}
	}
	for i, g := range b.groupBy {
		if plan.Key(g) == key {
			return i, nil
		}
	}
	name := plan.Name(o.value, b.aggs)
	if hasAggregate(o.value) {
		return -1, errAggNotSelected(name)
	}
	return -1, fmt.Errorf("sql: order by %s: the expression is not in the SELECT list or GROUP BY", name)
}

func errAggNotSelected(name string) error {
	return fmt.Errorf("order by %s: the aggregate is not in the SELECT list", name)
}

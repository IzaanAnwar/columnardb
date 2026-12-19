package plan

import (
	"fmt"
	"slices"
)

// SelectItem is one entry of a SELECT list: a column, or with Agg >= 0
// the aggregate of that index.
type SelectItem struct {
	Column string
	Agg    int
}

func (it SelectItem) name(aggs []Agg) string {
	if it.Agg < 0 {
		return it.Column
	}
	return aggs[it.Agg].Name()
}

// source identifies what the item computes, whatever its name.
func (it SelectItem) source(aggs []Agg) any {
	if it.Agg < 0 {
		return it.Column
	}
	return aggs[it.Agg].Unaliased()
}

// OrderTarget is one ORDER BY target: a name, or with IsAgg an aggregate
// written out, which binds by what it computes rather than by name.
type OrderTarget struct {
	Name  string
	Agg   Agg
	IsAgg bool
	Desc  bool
}

// ResolveOrder resolves an ORDER BY target to a result position, for SQL
// and builder queries alike: first among the outputs, where a name is
// ambiguous only if outputs of that name compute different values, then
// among the group columns. cols holds each item's result position.
func ResolveOrder(o OrderTarget, items []SelectItem, cols []int, aggs []Agg, groupBy []string) (int, error) {
	if o.IsAgg {
		for j, it := range items {
			if it.Agg >= 0 && it.source(aggs) == o.Agg {
				return cols[j], nil
			}
		}
		return -1, AggNotSelected(o)
	}
	found := -1
	for j, it := range items {
		switch {
		case it.name(aggs) != o.Name:
		case found < 0:
			found = j
		case it.source(aggs) != items[found].source(aggs):
			return -1, fmt.Errorf("order by %q is ambiguous: more than one output column has that name", o.Name)
		}
	}
	if found >= 0 {
		return cols[found], nil
	}
	if i := slices.Index(groupBy, o.Name); i >= 0 {
		return i, nil
	}
	return -1, fmt.Errorf("%w: order by %q is not a group column or aggregate", ErrUnknownColumn, o.Name)
}

func AggNotSelected(o OrderTarget) error {
	return fmt.Errorf("order by %s: the aggregate is not in the SELECT list", o.Name)
}

// OrderColumns returns the aggregate result position each order sorts by.
func (q *Query) OrderColumns() ([]int, error) {
	if q.OrderAt != nil {
		return q.OrderAt, nil
	}
	items, cols := q.outputItems()
	idx := make([]int, len(q.Order))
	for i, o := range q.Order {
		var err error
		if idx[i], err = ResolveOrder(OrderTarget{Name: o.Column}, items, cols, q.Aggs, q.GroupBy); err != nil {
			return nil, err
		}
	}
	return idx, nil
}

// outputItems lists a builder query's outputs as a SELECT list: every
// group column, then every aggregate, each at its own result position.
func (q *Query) outputItems() ([]SelectItem, []int) {
	items := make([]SelectItem, 0, len(q.GroupBy)+len(q.Aggs))
	for _, g := range q.GroupBy {
		items = append(items, SelectItem{Column: g, Agg: -1})
	}
	for k := range q.Aggs {
		items = append(items, SelectItem{Agg: k})
	}
	cols := make([]int, len(items))
	for i := range cols {
		cols[i] = i
	}
	return items, cols
}

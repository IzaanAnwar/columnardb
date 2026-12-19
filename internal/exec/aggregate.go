package exec

import (
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

func runAggregate(ctx context.Context, sc *scan, q *plan.Query) (*Table, error) {
	aggs, err := bindAggs(sc.schema, q.Aggs)
	if err != nil {
		return nil, err
	}
	if len(q.Columns) > 0 {
		return nil, fmt.Errorf("Select cannot be combined with Aggregate or GroupBy; group columns are returned automatically")
	}
	keys := make([]schema.Column, len(q.GroupBy))
	for i, name := range q.GroupBy {
		c, ok := sc.schema.Lookup(name)
		if !ok {
			return nil, fmt.Errorf("%w: group by %q", plan.ErrUnknownColumn, name)
		}
		keys[i] = c
	}
	var res *Table
	switch {
	case slices.ContainsFunc(aggs, func(a boundAgg) bool { return a.Fn == plan.AggCountDistinct }):
		res, err = runDistinctAggregate(ctx, sc, keys, aggs)
	case len(keys) == 0:
		res, err = runGlobalAggregate(ctx, sc, aggs)
	default:
		res, err = runGroupBy(ctx, sc, keys, aggs, groupTopOf(q))
	}
	if err != nil {
		return nil, err
	}
	if res, err = orderResult(q, res, sc.parallelism); err != nil {
		return nil, err
	}
	return pickColumns(res, q.Output), nil
}

// groupTopOf returns what of q's ORDER BY and LIMIT a group-by can apply
// to each partition of its groups, or nil.
func groupTopOf(q *plan.Query) *groupTop {
	if len(q.Order) == 0 || q.Limit < 0 || q.Limit > math.MaxInt-q.Offset {
		return nil
	}
	idx, err := q.OrderColumns()
	if err != nil {
		return nil
	}
	top := &groupTop{keep: q.Offset + q.Limit}
	for i, c := range idx {
		top.order = append(top.order, resultOrder{col: c, desc: q.Order[i].IsDesc})
	}
	return top
}

// pickColumns returns the table's columns at positions cols, or all of
// them when cols is nil.
func pickColumns(res *Table, cols []int) *Table {
	if cols == nil {
		return res
	}
	out := &Table{}
	for _, i := range cols {
		out.Columns = append(out.Columns, res.Columns[i])
		out.Vecs = append(out.Vecs, res.Vecs[i])
	}
	return out
}

func runGlobalAggregate(ctx context.Context, sc *scan, aggs []boundAgg) (*Table, error) {
	type worker struct {
		accs []accumulator
		tmp  bitset.Bits
	}
	workers := make([]*worker, sc.parallelism)
	for i := range workers {
		workers[i] = &worker{accs: make([]accumulator, len(aggs))}
	}
	err := sc.run(ctx, func(w int, s *blockSel) error {
		wk := workers[w]
		if words := bitset.Words(s.rows); cap(wk.tmp) < words {
			wk.tmp = make(bitset.Bits, words)
		}
		for i := range aggs {
			if err := aggs[i].updateBlock(&wk.accs[i], s, wk.tmp); err != nil {
				return err
			}
		}
		return nil
	}, nil)
	if err != nil {
		return nil, err
	}
	total := make([]accumulator, len(aggs))
	for _, wk := range workers {
		for i := range aggs {
			total[i].merge(aggs[i].col.Type, &wk.accs[i])
		}
	}
	res := aggResult(nil, aggs)
	for i := range aggs {
		if err := aggs[i].appendResult(res.Vecs[i], &total[i]); err != nil {
			return nil, err
		}
	}
	return res, nil
}

func aggResult(keys []schema.Column, aggs []boundAgg) *Table {
	cols := make([]schema.Column, 0, len(keys)+len(aggs))
	cols = append(cols, keys...)
	for _, a := range aggs {
		cols = append(cols, schema.Column{Name: a.Name(), Type: a.out})
	}
	return newTable(cols)
}

// orderResult sorts and limits an aggregate result by its output columns.
// Without OrderBy the groups keep the order they were built in, which
// depends on how the rows were split among workers: no order is promised,
// so none is paid for.
func orderResult(q *plan.Query, res *Table, parallelism int) (*Table, error) {
	idx, err := q.OrderColumns()
	if err != nil {
		return nil, err
	}
	from := min(q.Offset, res.Len())
	keep := res.Len()
	if q.Limit >= 0 {
		keep = from + min(q.Limit, res.Len()-from)
	}
	if len(idx) == 0 {
		if from == 0 && keep == res.Len() {
			return res, nil
		}
		return sliceTable(res, from, keep-from), nil
	}
	cols := make([]columnOrder, 0, len(idx)+len(q.GroupBy))
	for i, c := range idx {
		cols = append(cols, columnOrder{res.Vecs[c], q.Order[i].IsDesc})
	}
	// Group keys are unique, so they settle ties in one order whichever
	// worker met a group first.
	for i := range q.GroupBy {
		if !slices.Contains(idx, i) {
			cols = append(cols, columnOrder{vec: res.Vecs[i]})
		}
	}
	perm := firstRows(res.Len(), keep, rowComparator(cols), parallelism)[from:]
	out := &Table{Columns: res.Columns, Vecs: make([]*vector.Vector, len(res.Vecs))}
	for i, v := range res.Vecs {
		out.Vecs[i] = v.Permute(perm)
	}
	return out, nil
}

func sliceTable(t *Table, from, n int) *Table {
	out := &Table{Columns: t.Columns, Vecs: make([]*vector.Vector, len(t.Vecs))}
	for i, v := range t.Vecs {
		out.Vecs[i] = v.Slice(from, n)
	}
	return out
}

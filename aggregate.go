package columnardb

import (
	"cmp"
	"context"
	"fmt"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

func (q *Query) runAggregate(ctx context.Context, sc *scan) (*Result, error) {
	aggs, err := bindAggs(sc.snap.schema, q.aggs)
	if err != nil {
		return nil, err
	}
	if len(q.columns) > 0 {
		return nil, fmt.Errorf("Select cannot be combined with Aggregate or GroupBy; group columns are returned automatically")
	}
	keys := make([]schema.Column, len(q.groupBy))
	for i, name := range q.groupBy {
		c, ok := sc.snap.schema.Lookup(name)
		if !ok {
			return nil, fmt.Errorf("%w: group by %q", ErrUnknownColumn, name)
		}
		keys[i] = c
	}
	var res *Result
	if len(keys) == 0 {
		res, err = runGlobalAggregate(ctx, sc, aggs)
	} else {
		res, err = runGroupBy(ctx, sc, keys, aggs)
	}
	if err != nil {
		return nil, err
	}
	return q.orderResult(res)
}

func runGlobalAggregate(ctx context.Context, sc *scan, aggs []boundAgg) (*Result, error) {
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
		if err := aggs[i].appendResult(res.vecs[i], &total[i]); err != nil {
			return nil, err
		}
	}
	return res, nil
}

func aggResult(keys []schema.Column, aggs []boundAgg) *Result {
	cols := make([]schema.Column, 0, len(keys)+len(aggs))
	cols = append(cols, keys...)
	for _, a := range aggs {
		cols = append(cols, schema.Column{Name: a.Name(), Type: a.out})
	}
	return newResult(cols)
}

// orderResult sorts and limits an aggregate result by its output columns.
// Without OrderBy, groups come out ordered by their keys.
func (q *Query) orderResult(res *Result) (*Result, error) {
	idx := q.orderAt
	if idx == nil {
		items, cols := q.outputItems()
		idx = make([]int, len(q.order))
		for i, o := range q.order {
			var err error
			if idx[i], err = orderColumn(sqlOrder{name: o.Column}, items, cols, q.aggs, q.groupBy); err != nil {
				return nil, err
			}
		}
	}
	compare := func(a, b int) int {
		for i, o := range q.order {
			c := vector.Compare(res.vecs[idx[i]], a, b)
			if o.IsDesc {
				c = -c
			}
			if c != 0 {
				return c
			}
		}
		// Group keys are unique, so they settle ties in one order whichever
		// worker met a group first.
		for i := range q.groupBy {
			if c := vector.Compare(res.vecs[i], a, b); c != 0 {
				return c
			}
		}
		return cmp.Compare(a, b)
	}
	from := min(q.offset, res.Len())
	keep := res.Len()
	if q.limit >= 0 {
		keep = from + min(q.limit, res.Len()-from)
	}
	perm := firstRows(res.Len(), keep, compare)[from:]
	out := &Result{Columns: res.Columns, vecs: make([]*vector.Vector, len(res.vecs))}
	for i, v := range res.vecs {
		out.vecs[i] = v.Permute(perm)
	}
	return out, nil
}

// outputItems lists a builder query's outputs as a SELECT list: every
// group column, then every aggregate, each at its own result position.
func (q *Query) outputItems() ([]selectItem, []int) {
	items := make([]selectItem, 0, len(q.groupBy)+len(q.aggs))
	for _, g := range q.groupBy {
		items = append(items, selectItem{col: g, agg: -1})
	}
	for k := range q.aggs {
		items = append(items, selectItem{agg: k})
	}
	cols := make([]int, len(items))
	for i := range cols {
		cols[i] = i
	}
	return items, cols
}

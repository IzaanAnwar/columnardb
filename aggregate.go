package columnardb

import (
	"cmp"
	"context"
	"fmt"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

func runAggregate(ctx context.Context, sc *scan, q *plan.Query) (*table, error) {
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
	var res *table
	if len(keys) == 0 {
		res, err = runGlobalAggregate(ctx, sc, aggs)
	} else {
		res, err = runGroupBy(ctx, sc, keys, aggs)
	}
	if err != nil {
		return nil, err
	}
	if res, err = orderResult(q, res); err != nil {
		return nil, err
	}
	return pickColumns(res, q.Output), nil
}

// pickColumns returns the table's columns at positions cols, or all of
// them when cols is nil.
func pickColumns(res *table, cols []int) *table {
	if cols == nil {
		return res
	}
	out := &table{}
	for _, i := range cols {
		out.cols = append(out.cols, res.cols[i])
		out.vecs = append(out.vecs, res.vecs[i])
	}
	return out
}

func runGlobalAggregate(ctx context.Context, sc *scan, aggs []boundAgg) (*table, error) {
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

func aggResult(keys []schema.Column, aggs []boundAgg) *table {
	cols := make([]schema.Column, 0, len(keys)+len(aggs))
	cols = append(cols, keys...)
	for _, a := range aggs {
		cols = append(cols, schema.Column{Name: a.Name(), Type: a.out})
	}
	return newTable(cols)
}

// orderResult sorts and limits an aggregate result by its output columns.
// Without OrderBy, groups come out ordered by their keys.
func orderResult(q *plan.Query, res *table) (*table, error) {
	idx, err := q.OrderColumns()
	if err != nil {
		return nil, err
	}
	compare := func(a, b int) int {
		for i, o := range q.Order {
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
		for i := range q.GroupBy {
			if c := vector.Compare(res.vecs[i], a, b); c != 0 {
				return c
			}
		}
		return cmp.Compare(a, b)
	}
	from := min(q.Offset, res.len())
	keep := res.len()
	if q.Limit >= 0 {
		keep = from + min(q.Limit, res.len()-from)
	}
	perm := firstRows(res.len(), keep, compare)[from:]
	out := &table{cols: res.cols, vecs: make([]*vector.Vector, len(res.vecs))}
	for i, v := range res.vecs {
		out.vecs[i] = v.Permute(perm)
	}
	return out, nil
}

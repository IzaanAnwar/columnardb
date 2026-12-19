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

func (q *Query) runAggregate(ctx context.Context, sc *scan) (*Result, error) {
	aggs, err := bindAggs(sc.snap.schema, q.spec.Aggs)
	if err != nil {
		return nil, err
	}
	if len(q.spec.Columns) > 0 {
		return nil, fmt.Errorf("Select cannot be combined with Aggregate or GroupBy; group columns are returned automatically")
	}
	keys := make([]schema.Column, len(q.spec.GroupBy))
	for i, name := range q.spec.GroupBy {
		c, ok := sc.snap.schema.Lookup(name)
		if !ok {
			return nil, fmt.Errorf("%w: group by %q", plan.ErrUnknownColumn, name)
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
	if res, err = q.orderResult(res); err != nil {
		return nil, err
	}
	return pickColumns(res, q.spec.Output), nil
}

// pickColumns returns the result's columns at positions cols, or all of
// them when cols is nil.
func pickColumns(res *Result, cols []int) *Result {
	if cols == nil {
		return res
	}
	out := &Result{}
	for _, i := range cols {
		out.Columns = append(out.Columns, res.Columns[i])
		out.vecs = append(out.vecs, res.vecs[i])
	}
	return out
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
	idx, err := q.spec.OrderColumns()
	if err != nil {
		return nil, err
	}
	compare := func(a, b int) int {
		for i, o := range q.spec.Order {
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
		for i := range q.spec.GroupBy {
			if c := vector.Compare(res.vecs[i], a, b); c != 0 {
				return c
			}
		}
		return cmp.Compare(a, b)
	}
	from := min(q.spec.Offset, res.Len())
	keep := res.Len()
	if q.spec.Limit >= 0 {
		keep = from + min(q.spec.Limit, res.Len()-from)
	}
	perm := firstRows(res.Len(), keep, compare)[from:]
	out := &Result{Columns: res.Columns, vecs: make([]*vector.Vector, len(res.vecs))}
	for i, v := range res.vecs {
		out.vecs[i] = v.Permute(perm)
	}
	return out, nil
}

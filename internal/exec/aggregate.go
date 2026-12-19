package exec

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

func runAggregate(ctx context.Context, sc *scan, q *plan.Query) (*Table, error) {
	ap, err := planAggs(sc, q.Aggs)
	if err != nil {
		return nil, err
	}
	aggs := ap.run
	if len(q.Columns) > 0 {
		return nil, fmt.Errorf("Select cannot be combined with Aggregate or GroupBy; group columns are returned automatically")
	}
	keys, err := bindGroupKeys(sc.schema, q.GroupBy)
	if err != nil {
		return nil, err
	}
	// With nothing to hash, every row falls in one group, and no row in
	// none: a hidden count tells which.
	isConstGroup := len(keys) == 0 && len(q.GroupBy) > 0
	if isConstGroup {
		aggs = append(aggs, boundAgg{Agg: plan.Agg{Fn: plan.AggCountAll}, out: schema.TypeInt64})
	}
	var res *Table
	switch {
	case slices.ContainsFunc(aggs, func(a boundAgg) bool { return a.Fn == plan.AggCountDistinct }):
		res, err = runDistinctAggregate(ctx, sc, keys, aggs)
	case len(keys) == 0:
		res, err = runGlobalAggregate(ctx, sc, aggs)
	default:
		res, err = runGroupBy(ctx, sc, keys, aggs)
	}
	if err != nil {
		return nil, err
	}
	if ap.derive != nil {
		if res, err = ap.assemble(res, len(keys)); err != nil {
			return nil, err
		}
	}
	if len(keys) < len(q.GroupBy) {
		if res, err = computeKeys(q, keys, res); err != nil {
			return nil, err
		}
	}
	if isConstGroup {
		res = dropEmptyGroup(res)
	}
	if q.Post != nil || q.Having != nil {
		if res, err = postAggregate(q, res); err != nil {
			return nil, err
		}
	}
	outputs := 0
	if q.Post != nil {
		outputs = len(q.GroupBy) + len(q.Aggs)
	}
	return orderResult(q, res, outputs)
}

// bindGroupKeys returns the columns to hash, which are the group-by
// entries that are columns. Every other entry must be computable from
// those and constants, after aggregation.
func bindGroupKeys(s *schema.Schema, groupBy []plan.Scalar) ([]schema.Column, error) {
	var keys []schema.Column
	hashed := map[string]bool{}
	for _, g := range groupBy {
		ref, ok := g.(plan.ColRef)
		if !ok {
			continue
		}
		c, ok := s.Lookup(ref.Name)
		if !ok {
			return nil, fmt.Errorf("%w: group by %q", plan.ErrUnknownColumn, ref.Name)
		}
		keys = append(keys, c)
		hashed[ref.Name] = true
	}
	for _, g := range groupBy {
		if err := checkComputedKey(g, g, hashed); err != nil {
			return nil, err
		}
	}
	return keys, nil
}

func checkComputedKey(key, s plan.Scalar, hashed map[string]bool) error {
	switch x := s.(type) {
	case plan.ColRef:
		if !hashed[x.Name] {
			return fmt.Errorf("group by %s is not supported yet: each column of a computed group key must be grouped by itself too", plan.Name(key, nil))
		}
	case plan.Arith:
		if err := checkComputedKey(key, x.L, hashed); err != nil {
			return err
		}
		return checkComputedKey(key, x.R, hashed)
	case plan.Neg:
		return checkComputedKey(key, x.X, hashed)
	case plan.Call:
		return fmt.Errorf("function %s is not supported yet", x.Fn)
	case plan.AggRef:
		return fmt.Errorf("group by cannot contain aggregates")
	}
	return nil
}

// dropEmptyGroup removes the hidden count, last of res's columns, and the
// one group with it if that group has no rows.
func dropEmptyGroup(res *Table) *Table {
	last := len(res.Vecs) - 1
	out := &Table{Columns: res.Columns[:last], Vecs: res.Vecs[:last]}
	if res.Vecs[last].Ints[0] == 0 {
		for i, v := range out.Vecs {
			out.Vecs[i] = v.Permute(nil)
		}
	}
	return out
}

// computeKeys returns the result with every group-by entry in place: res
// has the hashed columns, in order, then the aggregates, and each other
// entry is computed from the hashed columns.
func computeKeys(q *plan.Query, hashed []schema.Column, res *Table) (*Table, error) {
	env := &groupEnv{n: res.Len(), keys: map[string]*vector.Vector{}, aggDefs: q.Aggs}
	for i, c := range hashed {
		env.keys[plan.Key(plan.ColRef{Name: c.Name})] = res.Vecs[i]
	}
	out := &Table{}
	next := 0
	for _, g := range q.GroupBy {
		if _, ok := g.(plan.ColRef); ok {
			out.Columns = append(out.Columns, res.Columns[next])
			out.Vecs = append(out.Vecs, res.Vecs[next])
			next++
			continue
		}
		v, err := env.eval(g)
		if err != nil {
			return nil, err
		}
		out.Columns = append(out.Columns, schema.Column{Name: plan.Name(g, q.Aggs), Type: v.Type})
		out.Vecs = append(out.Vecs, v)
	}
	out.Columns = append(out.Columns, res.Columns[next:]...)
	out.Vecs = append(out.Vecs, res.Vecs[next:]...)
	return out, nil
}

// postAggregate keeps the groups Having selects from res, which holds
// the group columns then the aggregates, and appends the Post columns,
// computed only for the groups kept, as SQL computes its SELECT list
// after HAVING.
func postAggregate(q *plan.Query, res *Table) (*Table, error) {
	out := &Table{Columns: slices.Clip(res.Columns), Vecs: slices.Clip(res.Vecs)}
	n := out.Len()
	if len(out.Vecs) == 0 {
		// No group columns and no aggregates: the one group of all rows.
		n = 1
	}
	if q.Having != nil {
		keep, err := groupColumns(q, out, n).cond(q.Having)
		if err != nil {
			return nil, fmt.Errorf("having: %w", err)
		}
		if kept := keep.isTrue.Count(); kept < n {
			rows := make([]int, 0, kept)
			keep.isTrue.ForEach(func(i int) { rows = append(rows, i) })
			for i, v := range out.Vecs {
				out.Vecs[i] = v.Permute(rows)
			}
			n = kept
		}
	}
	env := groupColumns(q, out, n)
	for _, p := range q.Post {
		v, err := env.eval(p.Value)
		if err != nil {
			return nil, err
		}
		out.Columns = append(out.Columns, schema.Column{Name: p.Name, Type: v.Type})
		out.Vecs = append(out.Vecs, v)
	}
	return out, nil
}

// groupColumns binds expressions to res's group columns and aggregates.
func groupColumns(q *plan.Query, res *Table, n int) *groupEnv {
	nKeys := len(q.GroupBy)
	env := &groupEnv{n: n, keys: map[string]*vector.Vector{}, aggs: res.Vecs[nKeys:], aggDefs: q.Aggs}
	for i, g := range q.GroupBy {
		env.keys[plan.Key(g)] = res.Vecs[i]
	}
	return env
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

// orderResult sorts and limits an aggregate result by its columns, and
// returns those from position outputs on.
// Without OrderBy, groups come out ordered by their keys.
func orderResult(q *plan.Query, res *Table, outputs int) (*Table, error) {
	idx, err := q.OrderColumns()
	if err != nil {
		return nil, err
	}
	compare := func(a, b int) int {
		for i, o := range q.Order {
			c := vector.Compare(res.Vecs[idx[i]], a, b)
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
			if c := vector.Compare(res.Vecs[i], a, b); c != 0 {
				return c
			}
		}
		return cmp.Compare(a, b)
	}
	from := min(q.Offset, res.Len())
	keep := res.Len()
	if q.Limit >= 0 {
		keep = from + min(q.Limit, res.Len()-from)
	}
	perm := firstRows(res.Len(), keep, compare)[from:]
	out := &Table{Columns: res.Columns[outputs:], Vecs: make([]*vector.Vector, len(res.Vecs)-outputs)}
	for i, v := range res.Vecs[outputs:] {
		out.Vecs[i] = v.Permute(perm)
	}
	return out, nil
}

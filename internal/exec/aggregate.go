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
	ap, err := planAggs(sc, q.Aggs)
	if err != nil {
		return nil, err
	}
	aggs := ap.run
	if len(q.Columns) > 0 {
		return nil, fmt.Errorf("Select cannot be combined with Aggregate or GroupBy; group columns are returned automatically")
	}
	keys, isHashed, err := bindGroupKeys(sc.schema, q.GroupBy)
	if err != nil {
		return nil, err
	}
	if err := checkPost(q, ap, keys, isHashed); err != nil {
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
		var top *groupTop
		// A derived aggregate's value is not the column the group-by
		// computes, so its top rows can't be picked there.
		if ap.derive == nil {
			top = groupTopOf(q, isHashed)
		}
		res, err = runGroupBy(ctx, sc, keys, aggs, top)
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
		if res, err = computeKeys(q, isHashed, res); err != nil {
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
	return orderResult(q, res, outputs, sc.parallelism)
}

// groupTopOf returns what of q's ORDER BY and LIMIT a group-by can apply
// to each partition of its groups, or nil. The group-by's result holds
// the hashed keys, which are q's group entries that isHashed marks, then
// the aggregates, so each order is mapped onto those.
func groupTopOf(q *plan.Query, isHashed []bool) *groupTop {
	// Groups that Having drops must not take the places of kept ones.
	if len(q.Order) == 0 || q.Limit < 0 || q.Limit > math.MaxInt-q.Offset || q.Having != nil {
		return nil
	}
	// The final sort breaks ties by every group entry in order, and topRows
	// by the hashed keys ascending: the two agree only while every other
	// entry is a constant and each key is hashed once. A computed key
	// orders as a column of its type does, in both.
	keyAt := map[string]int{}
	groupAt := make([]int, len(q.GroupBy))
	for i, g := range q.GroupBy {
		_, isConst := g.(plan.Const)
		switch k := plan.Key(g); {
		case isHashed[i]:
			if _, ok := keyAt[k]; ok {
				return nil
			}
			groupAt[i] = len(keyAt)
			keyAt[k] = len(keyAt)
		case isConst:
			groupAt[i] = -1
		default:
			return nil
		}
	}
	hashed := len(keyAt)
	// Post items are computed only for the rows kept, so one that can fail,
	// such as on overflow, must see every group, as checkSums does for SUM.
	postAt := make([]int, len(q.Post))
	for j, p := range q.Post {
		if at, ok := keyAt[plan.Key(p.Value)]; ok {
			postAt[j] = at
			continue
		}
		switch x := p.Value.(type) {
		case plan.AggRef:
			if x.Index < 0 || x.Index >= len(q.Aggs) {
				return nil
			}
			postAt[j] = hashed + x.Index
		case plan.Const:
			postAt[j] = -1
		default:
			return nil
		}
	}
	idx, err := q.OrderColumns()
	if err != nil {
		return nil
	}
	base := len(q.GroupBy) + len(q.Aggs)
	top := &groupTop{keep: q.Offset + q.Limit}
	for i, c := range idx {
		at := -1
		switch {
		case c < 0:
		case c < len(q.GroupBy):
			at = groupAt[c]
		case c < base:
			at = hashed + c - len(q.GroupBy)
		case c-base < len(q.Post):
			at = postAt[c-base]
		}
		if at < 0 {
			return nil
		}
		top.order = append(top.order, resultOrder{col: at, dir: directionOf(q.Order[i])})
	}
	return top
}

// bindGroupKeys returns the keys to hash and, per group-by entry, whether
// it is one of them. A column entry is hashed, and so is an expression
// that reads a column not grouped by itself, as a computed key. Every
// other entry is computed from the hashed columns and constants, after
// aggregation.
func bindGroupKeys(s *schema.Schema, groupBy []plan.Scalar) ([]groupKey, []bool, error) {
	var keys []groupKey
	var grouped map[string]bool
	isHashed := make([]bool, len(groupBy))
	for i, g := range groupBy {
		if ref, ok := g.(plan.ColRef); ok {
			c, ok := s.Lookup(ref.Name)
			if !ok {
				return nil, nil, fmt.Errorf("%w: group by %q", plan.ErrUnknownColumn, ref.Name)
			}
			keys = append(keys, groupKey{Column: c})
			isHashed[i] = true
			continue
		}
		var cols []string
		if err := exprColumns(g, &cols); err != nil {
			return nil, nil, fmt.Errorf("group by cannot contain aggregates")
		}
		// Compiled even when computed after aggregation, to fail on a bad
		// type or function whether or not any group is found.
		e, err := compileExpr(s, g)
		if err != nil {
			return nil, nil, err
		}
		if grouped == nil {
			grouped = map[string]bool{}
			for _, g := range groupBy {
				if ref, ok := g.(plan.ColRef); ok {
					grouped[ref.Name] = true
				}
			}
		}
		if !slices.ContainsFunc(cols, func(c string) bool { return !grouped[c] }) {
			continue
		}
		col := schema.Column{Name: plan.Name(g, nil), Type: e.typ(), Nullable: true}
		keys = append(keys, groupKey{Column: col, expr: e})
		isHashed[i] = true
	}
	return keys, isHashed, nil
}

// checkPost runs what follows aggregation over no groups, so that an
// expression of the wrong types, or a bad call, fails before the scan and
// whatever the data, as the scan's own expressions do.
func checkPost(q *plan.Query, ap aggPlan, keys []groupKey, isHashed []bool) error {
	if q.Post == nil && q.Having == nil && len(keys) == len(q.GroupBy) {
		return nil
	}
	res := &Table{}
	add := func(c schema.Column) {
		res.Columns = append(res.Columns, c)
		res.Vecs = append(res.Vecs, vector.New(c.Type, 0))
	}
	for _, k := range keys {
		add(k.Column)
	}
	for _, a := range ap.run {
		add(schema.Column{Name: a.Name(), Type: a.out})
	}
	var err error
	if ap.derive != nil {
		if res, err = ap.assemble(res, len(keys)); err != nil {
			return err
		}
	}
	if len(keys) < len(q.GroupBy) {
		if res, err = computeKeys(q, isHashed, res); err != nil {
			return err
		}
	}
	if q.Post != nil || q.Having != nil {
		_, err = postAggregate(q, res)
	}
	return err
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
// has the hashed entries, in order, then the aggregates, and each other
// entry is computed from the hashed columns.
func computeKeys(q *plan.Query, isHashed []bool, res *Table) (*Table, error) {
	env := &groupEnv{n: res.Len(), keys: map[string]*vector.Vector{}, aggDefs: q.Aggs}
	next := 0
	for i, g := range q.GroupBy {
		if isHashed[i] {
			env.keys[plan.Key(g)] = res.Vecs[next]
			next++
		}
	}
	out := &Table{}
	next = 0
	for i, g := range q.GroupBy {
		if isHashed[i] {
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
		scs  exprScratches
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
			if err := aggs[i].updateBlock(&wk.accs[i], s, wk.tmp, &wk.scs); err != nil {
				return err
			}
		}
		return nil
	}, nil)
	for _, wk := range workers {
		wk.scs.release()
	}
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
// returns those from position outputs on. Without OrderBy the groups keep
// the order they were built in, which depends on how the rows were split
// among workers: no order is promised, so none is paid for.
func orderResult(q *plan.Query, res *Table, outputs, parallelism int) (*Table, error) {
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
		if from == 0 && keep == res.Len() && outputs == 0 {
			return res, nil
		}
		return sliceTable(&Table{Columns: res.Columns[outputs:], Vecs: res.Vecs[outputs:]}, from, keep-from), nil
	}
	cols := make([]columnOrder, 0, len(idx)+len(q.GroupBy))
	for i, c := range idx {
		cols = append(cols, columnOrder{res.Vecs[c], directionOf(q.Order[i])})
	}
	// Group keys are unique, so they settle ties in one order whichever
	// worker met a group first.
	for i := range q.GroupBy {
		if !slices.Contains(idx, i) {
			cols = append(cols, columnOrder{vec: res.Vecs[i]})
		}
	}
	perm := firstRows(res.Len(), keep, rowComparator(cols), parallelism)[from:]
	out := &Table{Columns: res.Columns[outputs:], Vecs: make([]*vector.Vector, len(res.Vecs)-outputs)}
	for i, v := range res.Vecs[outputs:] {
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

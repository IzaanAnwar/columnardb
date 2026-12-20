package exec

import (
	"cmp"
	"fmt"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// groupTop tells a group-by that its result will be cut to the first keep
// rows in the order of order: each partition then builds only its own
// first keep rows, which include all of the result's.
type groupTop struct {
	keep  int
	order []resultOrder
}

// resultOrder sorts by result column col.
type resultOrder struct {
	col int
	dir direction
}

// groupResult builds the result rows of the partitions' groups, each
// partition on its own goroutine when there are several, into vectors
// allocated once at the result's size.
func groupResult(keys []schema.Column, aggs []boundAgg, workers []*groupWorker, parts []*groupPartition, top *groupTop) (*Table, error) {
	offs := make([]int, len(parts)+1)
	for p, gp := range parts {
		offs[p+1] = offs[p] + len(gp.refs)
	}
	if top != nil && offs[len(parts)] > top.keep {
		return topResult(keys, aggs, workers, parts, top)
	}
	res := aggResult(keys, aggs)
	for _, v := range res.Vecs {
		v.Reserve(offs[len(parts)])
	}
	if len(parts) == 1 {
		return res, buildRows(res.Vecs, keys, aggs, workers, parts[0], nil)
	}
	wins := make([][]*vector.Vector, len(parts))
	for p := range parts {
		wins[p] = make([]*vector.Vector, len(res.Vecs))
		for i, v := range res.Vecs {
			wins[p][i] = window(v, offs[p], offs[p+1]-offs[p])
		}
	}
	errs := make([]error, len(parts))
	forEach(len(parts), true, func(p int) { errs[p] = buildRows(wins[p], keys, aggs, workers, parts[p], nil) })
	if err := firstError(errs); err != nil {
		return nil, err
	}
	for i, v := range res.Vecs {
		col := make([]*vector.Vector, len(parts))
		for p := range parts {
			col[p] = wins[p][i]
		}
		join(v, col)
	}
	return res, nil
}

// topResult builds in each partition only its rows that can be among the
// first top.keep, and joins the few rows built.
func topResult(keys []schema.Column, aggs []boundAgg, workers []*groupWorker, parts []*groupPartition, top *groupTop) (*Table, error) {
	cut, err := newTopCut(len(keys), aggs, parts, top)
	if err != nil {
		return nil, err
	}
	tables := make([]*Table, len(parts))
	errs := make([]error, len(parts))
	forEach(len(parts), len(parts) > 1, func(p int) {
		var lead *vector.Vector
		if cut != nil {
			lead = cut.leads[p]
		}
		rows, err := topRows(keys, aggs, workers, parts[p], top, cut, lead)
		if err != nil {
			errs[p] = err
			return
		}
		t := aggResult(keys, aggs)
		for _, v := range t.Vecs {
			v.Reserve(min(top.keep, len(parts[p].refs)))
		}
		tables[p], errs[p] = t, buildRows(t.Vecs, keys, aggs, workers, parts[p], rows)
	})
	if err := firstError(errs); err != nil {
		return nil, err
	}
	if len(parts) == 1 {
		return tables[0], nil
	}
	res := aggResult(keys, aggs)
	for i, v := range res.Vecs {
		n := 0
		for _, t := range tables {
			n += t.Vecs[i].N
		}
		v.Reserve(n)
		for _, t := range tables {
			v.AppendVector(t.Vecs[i])
		}
	}
	return res, nil
}

func firstError(errs []error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// buildRows appends to vecs the rows of gp's groups: those listed in
// rows, or all of them when rows is nil.
func buildRows(vecs []*vector.Vector, keys []schema.Column, aggs []boundAgg, workers []*groupWorker, gp *groupPartition, rows []int) error {
	buf := make([]uint64, workers[0].width)
	build := func(i int) error {
		ref := gp.refs[i]
		w := workers[ref.w]
		key := w.groupKey(ref.k, buf)
		for c := range keys {
			w.appendKey(vecs[c], key, c)
		}
		g := gp.state(i)
		for a := range aggs {
			acc := gp.states.accumulator(a, g)
			if err := aggs[a].appendResult(vecs[len(keys)+a], &acc); err != nil {
				return err
			}
		}
		return nil
	}
	if rows == nil {
		for i := range gp.refs {
			if err := build(i); err != nil {
				return err
			}
		}
		return nil
	}
	for _, i := range rows {
		if err := build(i); err != nil {
			return err
		}
	}
	return nil
}

// window returns an empty vector whose first n appends of values land in
// v's arrays from off on; v must have room for them. Bitmaps, of bools and
// of nulls, are the window's own: join copies them into v.
func window(v *vector.Vector, off, n int) *vector.Vector {
	w := &vector.Vector{Type: v.Type}
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		w.Ints = v.Ints[off:off:min(off+n, cap(v.Ints))]
	case schema.TypeFloat64:
		w.Floats = v.Floats[off:off:min(off+n, cap(v.Floats))]
	case schema.TypeString:
		w.Strs = v.Strs[off:off:min(off+n, cap(v.Strs))]
	}
	return w
}

// join makes v, whose arrays the windows wins wrote into, hold their
// values in order.
func join(v *vector.Vector, wins []*vector.Vector) {
	n := 0
	nulls := false
	for _, w := range wins {
		n += w.N
		nulls = nulls || w.Valid != nil
	}
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		v.Ints = v.Ints[:n]
	case schema.TypeFloat64:
		v.Floats = v.Floats[:n]
	case schema.TypeString:
		v.Strs = v.Strs[:n]
	case schema.TypeBool:
		v.Bools = v.Bools[:0]
		at := 0
		for _, w := range wins {
			v.Bools = bitset.Append(v.Bools, at, w.Bools, w.N)
			at += w.N
		}
	}
	if nulls {
		at := 0
		for _, w := range wins {
			valid := w.Valid
			if valid == nil {
				valid = bitset.Ones(w.N)
			}
			v.Valid = bitset.Append(v.Valid, at, valid, w.N)
			at += w.N
		}
	}
	v.N = n
}

// topRows returns the rows of gp that can be among the first top.keep of
// the result, in no particular order, or nil when that is all of them.
// It orders as orderResult does, by the order columns and then by the
// group keys, so that ties fall the same way here as there. A cut, when
// given with lead, gp's values of the first order column, rules out the
// rows whose values come after it.
func topRows(keys []schema.Column, aggs []boundAgg, workers []*groupWorker, gp *groupPartition, top *groupTop, cut *topCut, lead *vector.Vector) ([]int, error) {
	n := len(gp.refs)
	var kept []int
	if cut != nil {
		kept = cut.keptRows(lead)
	}
	if n <= top.keep && kept == nil {
		return nil, nil
	}
	compare, err := topComparator(keys, aggs, workers, gp, top, lead)
	if err != nil {
		return nil, err
	}
	if err := checkSums(aggs, gp); err != nil {
		return nil, err
	}
	switch {
	case kept == nil:
		return firstRows(n, top.keep, compare, 1), nil
	case len(kept) <= top.keep:
		return kept, nil
	}
	rows := firstRows(len(kept), top.keep, func(a, b int) int { return compare(kept[a], kept[b]) }, 1)
	for i, r := range rows {
		rows[i] = kept[r]
	}
	return rows, nil
}

// topComparator orders the rows of gp by top's order and then by the
// group keys, taking the values of the first order column from lead when
// given.
func topComparator(keys []schema.Column, aggs []boundAgg, workers []*groupWorker, gp *groupPartition, top *groupTop, lead *vector.Vector) (func(a, b int) int, error) {
	var cmps []func(a, b int) int
	// Consecutive key columns compare in one comparator, which reads
	// each group's key once.
	var byKeys []keyOrder
	flush := func() {
		if len(byKeys) > 0 {
			cmps = append(cmps, keyComparator(workers, gp, byKeys))
			byKeys = nil
		}
	}
	for i, o := range top.order {
		if o.col < len(keys) {
			byKeys = append(byKeys, keyOrder{o.col, o.dir})
			continue
		}
		flush()
		v := lead
		if i > 0 || lead == nil {
			var err error
			if v, err = aggValues(&aggs[o.col-len(keys)], o.col-len(keys), gp); err != nil {
				return nil, err
			}
		}
		cmps = append(cmps, columnComparator(columnOrder{v, o.dir}))
	}
	for c := range keys {
		byKeys = append(byKeys, keyOrder{c, direction{}})
	}
	flush()
	return chainComparators(cmps), nil
}

// aggValues returns aggregate a, the agg-th, of every group of gp.
func aggValues(a *boundAgg, agg int, gp *groupPartition) (*vector.Vector, error) {
	n := len(gp.refs)
	v := vector.New(a.out, n)
	st := gp.states
	if a.Fn == plan.AggCountAll || a.Fn == plan.AggCount {
		off := st.slots[agg].off
		v.Ints = v.Ints[:n]
		for i := range n {
			v.Ints[i] = int64(st.slab[int(gp.state(i))*st.stride+off])
		}
		v.N = n
		return v, nil
	}
	for i := range n {
		acc := st.accumulator(agg, gp.state(i))
		if err := a.appendResult(v, &acc); err != nil {
			return nil, err
		}
	}
	return v, nil
}

// checkSums fails as building every row would when an integer sum of any
// group overflows, built or not.
func checkSums(aggs []boundAgg, gp *groupPartition) error {
	st := gp.states
	for a := range aggs {
		sl := &st.slots[a]
		if sl.kind != stateIntSum || aggs[a].Fn != plan.AggSum {
			continue
		}
		for i := range gp.refs {
			w := st.slab[int(gp.state(i))*st.stride+sl.off:][:3]
			sum := kernel.Int128{Lo: w[1], Hi: int64(w[2])}
			if _, ok := sum.Int64(); !ok {
				return fmt.Errorf("%s overflows int64", aggs[a].Name())
			}
		}
	}
	return nil
}

// keyOrder sorts by group key column col.
type keyOrder struct {
	col int
	dir direction
}

// keyComparator orders rows of gp by the key columns of order in turn, as
// columnComparator orders the columns built from them, reading the keys
// where the workers hold them.
func keyComparator(workers []*groupWorker, gp *groupPartition, order []keyOrder) func(a, b int) int {
	width := workers[0].width
	bufA, bufB := make([]uint64, width), make([]uint64, width)
	return func(a, b int) int {
		ra, rb := gp.refs[a], gp.refs[b]
		wa, wb := workers[ra.w], workers[rb.w]
		ka, kb := wa.groupKey(ra.k, bufA), wb.groupKey(rb.k, bufB)
		for _, o := range order {
			na, nb := wa.isNullKey(ka, o.col), wb.isNullKey(kb, o.col)
			if na || nb {
				if c := o.dir.compareNulls(na, nb); c != 0 {
					return c
				}
				continue
			}
			if c := compareKeyValues(wa, ka, wb, kb, o.col); c != 0 {
				return o.dir.orient(c)
			}
		}
		return 0
	}
}

// compareKeyValues compares the values of column c, null in neither, of
// key ka of wa and kb of wb, ascending.
func compareKeyValues(wa *groupWorker, ka []uint64, wb *groupWorker, kb []uint64, c int) int {
	x, y := ka[c], kb[c]
	switch wa.keys[c].col.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		return cmp.Compare(int64(x), int64(y))
	case schema.TypeFloat64:
		return compareFloats(math.Float64frombits(x), math.Float64frombits(y))
	case schema.TypeString:
		return compareStrings(&wa.strs, uint32(x), &wb.strs, uint32(y))
	}
	return cmp.Compare(x, y)
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (w *groupWorker) appendKey(v *vector.Vector, key []uint64, c int) {
	if w.isNullKey(key, c) {
		v.AppendNull()
		return
	}
	x := key[c]
	switch v.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		v.AppendInt(int64(x))
	case schema.TypeFloat64:
		v.AppendFloat(math.Float64frombits(x))
	case schema.TypeBool:
		v.AppendBool(x == 1)
	case schema.TypeString:
		v.AppendString(string(w.strs.bytes(uint32(x))))
	}
}

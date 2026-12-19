package columnardb

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

func (q *Query) projection(s *schema.Schema) ([]schema.Column, error) {
	if len(q.spec.Columns) == 0 {
		return s.Columns, nil
	}
	cols := make([]schema.Column, len(q.spec.Columns))
	for i, name := range q.spec.Columns {
		c, ok := s.Lookup(name)
		if !ok {
			return nil, fmt.Errorf("%w: %q", plan.ErrUnknownColumn, name)
		}
		cols[i] = c
	}
	return cols, nil
}

func newResult(cols []schema.Column) *Result {
	r := &Result{Columns: make([]ResultColumn, len(cols)), vecs: make([]*vector.Vector, len(cols))}
	for i, c := range cols {
		r.Columns[i] = ResultColumn{Name: c.Name, Type: c.Type}
		r.vecs[i] = vector.New(c.Type, 0)
	}
	return r
}

func (q *Query) runSelect(ctx context.Context, sc *scan) (*Result, error) {
	cols, err := q.projection(sc.snap.schema)
	if err != nil {
		return nil, err
	}
	if len(q.spec.Order) > 0 {
		return q.runOrderedSelect(ctx, sc, cols)
	}
	need := int64(-1)
	if q.spec.Limit >= 0 {
		need = int64(q.spec.Offset + q.spec.Limit)
	}
	perTask := make([][]*vector.Vector, len(sc.tasks))
	var collected atomic.Int64
	err = sc.run(ctx, func(_ int, s *blockSel) error {
		vecs, err := materializeBlock(s, cols)
		if err != nil {
			return err
		}
		perTask[s.index] = vecs
		collected.Add(int64(s.count))
		return nil
	}, func() bool { return need >= 0 && collected.Load() >= need })
	if err != nil {
		return nil, err
	}
	res := newResult(cols)
	skip, take := q.spec.Offset, q.spec.Limit
	for _, vecs := range perTask {
		if vecs == nil {
			continue
		}
		n := vecs[0].N
		from := min(skip, n)
		skip -= from
		count := n - from
		if take >= 0 {
			count = min(count, take)
			take -= count
		}
		if count > 0 {
			for c, v := range vecs {
				res.vecs[c].AppendVector(v.Slice(from, count))
			}
		}
		if take == 0 {
			break
		}
	}
	return res, nil
}

func materializeBlock(s *blockSel, cols []schema.Column) ([]*vector.Vector, error) {
	seg := s.segment()
	vecs := make([]*vector.Vector, len(cols))
	for i, c := range cols {
		vecs[i] = vector.New(c.Type, s.count)
		idx := seg.ColumnIndex(c.Name)
		if idx < 0 {
			for j := 0; j < s.count; j++ {
				vecs[i].AppendNull()
			}
			continue
		}
		if err := seg.AppendBlock(vecs[i], idx, s.blk, s.bits); err != nil {
			return nil, err
		}
	}
	return vecs, nil
}

// rowRef locates a row for late materialization.
type rowRef struct {
	task int
	seg  *format.Segment
	blk  int
	row  int
	keys []sortKey
}

type orderKey struct {
	col    schema.Column
	isDesc bool
}

func (q *Query) orderKeys(s *schema.Schema) ([]orderKey, error) {
	keys := make([]orderKey, len(q.spec.Order))
	for i, o := range q.spec.Order {
		c, ok := s.Lookup(o.Column)
		if !ok {
			return nil, fmt.Errorf("%w: order by %q", plan.ErrUnknownColumn, o.Column)
		}
		keys[i] = orderKey{col: c, isDesc: o.IsDesc}
	}
	return keys, nil
}

func compareRefs(keys []orderKey, a, b *rowRef) int {
	for i, k := range keys {
		c := compareKeys(k.col.Type, a.keys[i], b.keys[i])
		if k.isDesc {
			c = -c
		}
		if c != 0 {
			return c
		}
	}
	if a.task != b.task {
		return a.task - b.task
	}
	return a.row - b.row
}

// topRefs keeps the best rows seen by one worker. With a limit it trims
// to the limit whenever it doubles, so memory stays O(limit) and the cost
// is O(n log limit).
type topRefs struct {
	keys  []orderKey
	limit int
	refs  []*rowRef
}

func (t *topRefs) add(r *rowRef) {
	t.refs = append(t.refs, r)
	if t.limit >= 0 && len(t.refs) >= 2*t.limit+64 {
		t.trim()
	}
}

func (t *topRefs) trim() {
	slices.SortFunc(t.refs, func(a, b *rowRef) int { return compareRefs(t.keys, a, b) })
	if t.limit >= 0 && len(t.refs) > t.limit {
		t.refs = t.refs[:t.limit]
	}
}

func (q *Query) runOrderedSelect(ctx context.Context, sc *scan, cols []schema.Column) (*Result, error) {
	keys, err := q.orderKeys(sc.snap.schema)
	if err != nil {
		return nil, err
	}
	need := -1
	if q.spec.Limit >= 0 {
		need = q.spec.Offset + q.spec.Limit
	}
	tops := make([]*topRefs, sc.parallelism)
	for i := range tops {
		tops[i] = &topRefs{keys: keys, limit: need}
	}
	err = sc.run(ctx, func(w int, s *blockSel) error {
		return collectRefs(s, keys, tops[w])
	}, nil)
	if err != nil {
		return nil, err
	}
	all := &topRefs{keys: keys, limit: need}
	for _, t := range tops {
		all.refs = append(all.refs, t.refs...)
	}
	all.trim()
	refs := all.refs[min(q.spec.Offset, len(all.refs)):]
	return materializeRefs(refs, cols)
}

func collectRefs(s *blockSel, keys []orderKey, top *topRefs) error {
	seg := s.segment()
	readers := make([]*cellReader, len(keys))
	for i, k := range keys {
		r, err := newCellReader(seg, seg.ColumnIndex(k.col.Name), k.col.Type, s.blk)
		if err != nil {
			return err
		}
		readers[i] = r
	}
	add := func(row int) {
		ks := make([]sortKey, len(readers))
		for i, r := range readers {
			ks[i] = r.key(row)
		}
		top.add(&rowRef{task: s.index, seg: seg, blk: s.blk, row: row, keys: ks})
	}
	if s.bits == nil {
		for row := 0; row < s.rows; row++ {
			add(row)
		}
		return nil
	}
	s.bits.ForEach(add)
	return nil
}

func materializeRefs(refs []*rowRef, cols []schema.Column) (*Result, error) {
	res := newResult(cols)
	cache := readerCache{}
	for _, ref := range refs {
		for c, col := range cols {
			r, err := cache.get(ref.seg, col.Name, col.Type, ref.blk)
			if err != nil {
				return nil, err
			}
			r.appendTo(res.vecs[c], ref.row)
		}
	}
	return res, nil
}

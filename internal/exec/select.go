package exec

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

func projection(q *plan.Query, s *schema.Schema) ([]schema.Column, error) {
	if len(q.Columns) == 0 {
		return s.Columns, nil
	}
	cols := make([]schema.Column, len(q.Columns))
	for i, name := range q.Columns {
		c, ok := s.Lookup(name)
		if !ok {
			return nil, fmt.Errorf("%w: %q", plan.ErrUnknownColumn, name)
		}
		cols[i] = c
	}
	return cols, nil
}

// Table is a query's result rows in columnar form.
type Table struct {
	Columns []schema.Column
	Vecs    []*vector.Vector
}

func newTable(cols []schema.Column) *Table {
	t := &Table{Columns: cols, Vecs: make([]*vector.Vector, len(cols))}
	for i, c := range cols {
		t.Vecs[i] = vector.New(c.Type, 0)
	}
	return t
}

func (t *Table) Len() int {
	if len(t.Vecs) == 0 {
		return 0
	}
	return t.Vecs[0].N
}

func runSelect(ctx context.Context, sc *scan, q *plan.Query) (*Table, error) {
	cols, err := projection(q, sc.schema)
	if err != nil {
		return nil, err
	}
	if len(q.Order) > 0 {
		return runOrderedSelect(ctx, sc, q, cols)
	}
	need := int64(-1)
	if q.Limit >= 0 {
		need = int64(q.Offset + q.Limit)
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
	res := newTable(cols)
	skip, take := q.Offset, q.Limit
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
				res.Vecs[c].AppendVector(v.Slice(from, count))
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
	col schema.Column
	dir direction
}

func orderKeys(q *plan.Query, s *schema.Schema) ([]orderKey, error) {
	keys := make([]orderKey, len(q.Order))
	for i, o := range q.Order {
		c, ok := s.Lookup(o.Column)
		if !ok {
			return nil, fmt.Errorf("%w: order by %q", plan.ErrUnknownColumn, o.Column)
		}
		keys[i] = orderKey{col: c, dir: directionOf(o)}
	}
	return keys, nil
}

func compareRefs(keys []orderKey, a, b *rowRef) int {
	for i, k := range keys {
		x, y := &a.keys[i], &b.keys[i]
		var c int
		if x.isNull || y.isNull {
			c = k.dir.compareNulls(x.isNull, y.isNull)
		} else {
			c = k.dir.orient(compareKeys(k.col.Type, x, y))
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

func runOrderedSelect(ctx context.Context, sc *scan, q *plan.Query, cols []schema.Column) (*Table, error) {
	keys, err := orderKeys(q, sc.schema)
	if err != nil {
		return nil, err
	}
	need := -1
	if q.Limit >= 0 {
		need = q.Offset + q.Limit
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
	refs := all.refs[min(q.Offset, len(all.refs)):]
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

func materializeRefs(refs []*rowRef, cols []schema.Column) (*Table, error) {
	res := newTable(cols)
	cache := readerCache{}
	for _, ref := range refs {
		for c, col := range cols {
			r, err := cache.get(ref.seg, col.Name, col.Type, ref.blk)
			if err != nil {
				return nil, err
			}
			r.appendTo(res.Vecs[c], ref.row)
		}
	}
	return res, nil
}

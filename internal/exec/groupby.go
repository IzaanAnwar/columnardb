package exec

import (
	"context"
	"sync"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// denseKeyBits bounds the packed key space of a segment that is mapped to
// group ids through a plain array instead of a hash table.
const denseKeyBits = 16

// maxGlobalKeyBits bounds a worker's group array under a global layout at
// 4 MiB.
const maxGlobalKeyBits = 20

// groupWorker aggregates the blocks one goroutine scans into its own
// groups. A block is processed column at a time: first every selected
// row's group id, then each aggregate over (group id, value) pairs.
//
// Rows find their group in one of three ways, cheapest first:
//   - direct: under a global layout whose state fits PackedBudget, the
//     packed key is the group id and present marks the keys seen;
//   - global: under a global layout, dense maps packed keys to group ids
//     and packedKeys keeps each group's packed key;
//   - hashed: key words go through the hash tables, and group g's key is
//     arena[g*width:(g+1)*width]: one word per key column (see keyColumn)
//     followed by the null mask words. A segment whose own packed keys are
//     few caches packed key to group id in dense.
type groupWorker struct {
	cols      []schema.Column
	keys      []keyColumn
	maskWords int
	width     int
	arena     []uint64
	groups    int
	strs      strInterner
	single    u64Table
	nullGroup uint32 // id + 1 of the null group of a one-column key
	wide      *wideTable
	states    *groupStates

	global     *keyLayout
	share      int
	direct     bool
	present    bitset.Bits
	packedKeys []uint32
	seg        *format.Segment
	packer     *keyPacker
	dense      []uint32 // packed key -> group id + 1, stored in buf.dense
	buf        *groupBuffers
}

// groupBuffers is a worker's scratch. It is pooled across queries: a few
// megabytes per worker, allocated afresh per query, would cost more in
// page faults and garbage collection than a small group-by takes.
type groupBuffers struct {
	dense                 []uint32
	rows, vrows, missRows []int32
	gids, vgids, missGids []uint32
	words                 [][]uint64
	masks, packed, tmp    []uint64
	newKeys               []uint64
	key                   []uint64
	ints                  []int64
	floats                []float64
	misses                []int
	small                 smallTables
}

func newGroupWorker(keys []schema.Column, states *groupStates, plan *groupPlan) *groupWorker {
	w := &groupWorker{cols: keys, keys: newKeyColumns(keys), maskWords: (len(keys) + 63) >> 6}
	w.global, w.direct, w.share = plan.global, plan.direct, plan.share
	w.width = len(keys) + w.maskWords
	if len(keys) > 1 {
		w.wide = newWideTable(w.width)
	}
	w.states = states
	w.buf = groupBufferPool.Get().(*groupBuffers)
	w.buf.words = resize(w.buf.words, len(keys))
	w.buf.key = resize(w.buf.key, w.width)
	return w
}

var groupBufferPool = sync.Pool{New: func() any { return new(groupBuffers) }}

func (w *groupWorker) release() {
	groupBufferPool.Put(w.buf)
	w.buf, w.dense = nil, nil
}

// useDense points dense at n zeroed slots of the pooled array.
func (w *groupWorker) useDense(n int) {
	w.buf.dense = resize(w.buf.dense, n)
	w.dense = w.buf.dense
	clear(w.dense)
}

func runGroupBy(ctx context.Context, sc *scan, keys []schema.Column, aggs []boundAgg) (*Table, error) {
	g, err := groupRows(ctx, sc, keys, aggs)
	if err != nil {
		return nil, err
	}
	defer g.release()
	return groupResult(keys, aggs, g.workers, g.parts)
}

// grouped is the merged groups of a group-by, before they become rows.
// Their keys live in the workers, which release returns to the pool.
type grouped struct {
	workers []*groupWorker
	parts   []*groupPartition
}

func (g *grouped) release() {
	for _, w := range g.workers {
		w.release()
	}
}

// groupRows groups the rows sc selects by keys and merges the workers'
// groups. The caller releases the result.
func groupRows(ctx context.Context, sc *scan, keys []schema.Column, aggs []boundAgg) (*grouped, error) {
	plan := planGroupBy(sc, keys, newGroupStates(aggs).bytesPerGroup())
	g := &grouped{workers: make([]*groupWorker, plan.workers)}
	for i := range g.workers {
		g.workers[i] = newGroupWorker(keys, newGroupStates(aggs), &plan)
	}
	err := sc.run(ctx, func(w int, s *blockSel) error { return g.workers[w].consume(s) }, nil)
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		g.release()
		return nil, err
	}
	if plan.global != nil {
		g.parts = mergeDense(g.workers, plan.workers, plan.global.totalBits)
	} else {
		g.parts = mergeGroups(g.workers, plan.workers)
	}
	if err := ctx.Err(); err != nil {
		g.release()
		return nil, err
	}
	return g, nil
}

func (w *groupWorker) consume(s *blockSel) error {
	if seg := s.segment(); seg != w.seg {
		if err := w.enterSegment(seg); err != nil {
			return err
		}
	}
	b := w.buf
	all := b.selected(s)
	for start := 0; start < len(all); start += groupBatchRows {
		rows := all[start:min(start+groupBatchRows, len(all))]
		b.gids = resize(b.gids, len(rows))
		if err := w.groupIDs(s.blk, rows, b.gids); err != nil {
			return err
		}
		for i := range w.states.slots {
			if err := w.update(&w.states.slots[i], s.blk, rows, b.gids); err != nil {
				return err
			}
		}
	}
	return nil
}

// selected lists the selected rows of s, read-only: every unfiltered
// block of at most DefaultBlockRows rows shares ascendingRows.
func (b *groupBuffers) selected(s *blockSel) []int32 {
	if all := ascendingRows(); s.bits == nil && s.rows <= len(all) {
		return all[:s.rows]
	}
	b.rows = selectedRows(s.bits, s.rows, b.rows)
	return b.rows
}

// groupBatchRows is how many rows go through each step at a time: few
// enough that the step's scratch arrays stay in the L1 cache.
const groupBatchRows = 2048

func (w *groupWorker) enterSegment(seg *format.Segment) error {
	w.seg = seg
	share := segmentShare(w.share)
	for i := range w.keys {
		if err := w.keys[i].enterSegment(seg, &share); err != nil {
			return err
		}
	}
	if w.global != nil {
		w.packer = w.global.packer(seg, w.cols)
		switch {
		case w.direct && w.present == nil:
			w.present = bitset.New(1 << w.global.totalBits)
			w.groups = 1 << w.global.totalBits
			w.states.grow(w.groups)
		case !w.direct && w.dense == nil:
			w.useDense(1 << w.global.totalBits)
		}
		return nil
	}
	w.packer = nil
	if b, ok := share.bits(); ok {
		w.packer = newKeyPacker(seg, w.cols, b)
	}
	if w.packer == nil {
		return nil
	}
	w.useDense(1 << w.packer.totalBits)
	return nil
}

func resize[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

package columnardb

import (
	"context"
	"math/bits"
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
//   - direct: under a global layout whose state fits packedBudget, the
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

	global      *keyLayout
	segmentBits uint
	direct      bool
	present     bitset.Bits
	packedKeys  []uint32
	seg         *format.Segment
	packer      *keyPacker
	dense       []uint32 // packed key -> group id + 1, stored in buf.dense
	buf         *groupBuffers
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
}

func newGroupWorker(keys []schema.Column, aggs []boundAgg, global *keyLayout, segmentBits uint) *groupWorker {
	w := &groupWorker{cols: keys, keys: newKeyColumns(keys, 1<<segmentBits), maskWords: (len(keys) + 63) >> 6}
	w.global, w.segmentBits = global, segmentBits
	w.width = len(keys) + w.maskWords
	if len(keys) > 1 {
		w.wide = newWideTable(w.width)
	}
	w.states = newGroupStates(aggs)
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

func runGroupBy(ctx context.Context, sc *scan, keys []schema.Column, aggs []boundAgg) (*Result, error) {
	segs, rows := scannedSegments(sc)
	p := sc.parallelism
	global := newGlobalLayout(segs, keys, min(globalKeyBits(rows), packedBits(4, p)))
	direct := global != nil && global.totalBits <= packedBits(newGroupStates(aggs).bytesPerGroup(), p)
	workers := make([]*groupWorker, p)
	for i := range workers {
		workers[i] = newGroupWorker(keys, aggs, global, min(denseKeyBits, packedBits(4, p)))
		workers[i].direct = direct
	}
	defer func() {
		for _, w := range workers {
			w.release()
		}
	}()
	if err := sc.run(ctx, func(w int, s *blockSel) error { return workers[w].consume(s) }, nil); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var parts []*groupPartition
	if global != nil {
		parts = mergeDense(workers, p, global.totalBits)
	} else {
		parts = mergeGroups(workers, p)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return groupResult(keys, aggs, workers, parts)
}

func scannedSegments(sc *scan) (segs []*format.Segment, rows uint64) {
	for _, t := range sc.tasks {
		if seg := t.part.seg; len(segs) == 0 || segs[len(segs)-1] != seg {
			segs = append(segs, seg)
			rows += seg.Footer.Rows
		}
	}
	return segs, rows
}

// packedBudget bounds what one query spends, over all its workers, on
// arrays indexed by packed key or dictionary code. Past it, keys are
// hashed: the tables then grow with the groups met, not the key space.
const packedBudget = 64 << 20

// packedBits returns the widest packed key space whose arrays, at
// bytesPerKey for each key in each of workers workers, fit packedBudget.
func packedBits(bytesPerKey, workers int) uint {
	n := packedBudget / (bytesPerKey * max(1, workers))
	if n == 0 {
		return 0
	}
	return uint(bits.Len(uint(n))) - 1
}

// globalKeyBits sizes a global layout's arrays to the data: an array
// much larger than the rows scanned would be mostly empty.
func globalKeyBits(rows uint64) uint {
	return min(maxGlobalKeyBits, max(denseKeyBits, uint(bits.Len64(4*rows))))
}

func (w *groupWorker) consume(s *blockSel) error {
	if seg := s.segment(); seg != w.seg {
		if err := w.enterSegment(seg); err != nil {
			return err
		}
	}
	b := w.buf
	b.rows = selectedRows(s.bits, s.rows, b.rows)
	for start := 0; start < len(b.rows); start += groupBatchRows {
		rows := b.rows[start:min(start+groupBatchRows, len(b.rows))]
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

// groupBatchRows is how many rows go through each step at a time: few
// enough that the step's scratch arrays stay in the L1 cache.
const groupBatchRows = 2048

func (w *groupWorker) enterSegment(seg *format.Segment) error {
	w.seg = seg
	for i := range w.keys {
		if err := w.keys[i].enterSegment(seg); err != nil {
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
	w.packer = newKeyPacker(seg, w.cols, w.segmentBits)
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

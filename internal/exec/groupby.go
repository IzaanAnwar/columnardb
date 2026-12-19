package exec

import (
	"context"
	"sync"
	"sync/atomic"
	"unsafe"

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
// Rows find their group in one of four ways, cheapest first:
//   - direct: under a global layout whose state fits PackedBudget, the
//     packed key is the group id and present marks the keys seen;
//   - global: under a global layout, dense maps packed keys to group ids
//     and packedKeys keeps each group's packed key;
//   - inline: a key of two to four columns goes through an inlineTable,
//     which keeps the key words in its slots;
//   - hashed: any other key goes through single or wide, and group g's
//     key is arena[g*width:(g+1)*width]: one word per key column (see
//     keyColumn) followed by the null mask words.
//
// A segment whose own packed keys are few caches packed key to group id
// in dense in front of the hash tables.
type groupWorker struct {
	keys      []keyColumn
	maskWords int
	width     int
	arena     []uint64
	groups    int
	strs      strInterner
	single    u64Table
	nullGroup uint32 // id + 1 of the null group of a one-column key
	wide      *wideTable
	inline    inlineKeys
	strKeys   bool // some key column holds strings
	strGroups []uint32
	states    *groupStates

	global     *keyLayout
	share      int
	workers    int
	direct     bool
	present    bitset.Bits
	packedKeys []uint32
	argScratch exprScratches
	seg        *format.Segment
	packer     *keyPacker
	dense      []uint32 // packed key -> group id + 1, stored in buf.dense
	buf        *groupBuffers
}

// groupBuffers is a worker's memory, pooled across queries: a few
// megabytes per worker, allocated afresh per query, would cost more in
// page faults and garbage collection than a small group-by takes. The
// scratch is kept whole; the groups' own memory (tables, keys, states,
// merge partitions) only up to maxRetainedBytes.
type groupBuffers struct {
	dense                 []uint32
	rows, vrows, missRows []int32
	gids, vgids, missGids []uint32
	words                 [][]uint64
	masks, packed, tmp    []uint64
	hashes                []uint64
	newKeys               []uint64
	key                   []uint64
	ints                  []int64
	floats                []float64
	misses                []int
	small                 smallTables
	byGroup               groupOrder

	inline2    [2][]inlineSlot[[2]uint64]
	inline3    [2][]inlineSlot[[3]uint64]
	inline4    [2][]inlineSlot[[4]uint64]
	single     [2][]u64Slot
	wide       [2][]wideSlot
	strs       strInterner
	arena      []uint64
	slab       []uint64
	packedKeys []uint32
	strGroups  []uint32
	codeIDs    [][]uint32
	present    []uint64
	entries    []groupEntry
	buckets    []groupEntry
	part       partitionBuffers
}

// maxRetainedBytes bounds the group memory a pooled worker keeps for the
// next query. A larger query's memory goes to the garbage collector.
const maxRetainedBytes = 4 << 20

func newGroupWorker(keys []groupKey, states *groupStates, plan *groupPlan) *groupWorker {
	w := &groupWorker{keys: newKeyColumns(keys), maskWords: (len(keys) + 63) >> 6}
	w.global, w.direct, w.share, w.workers = plan.global, plan.direct, plan.share, plan.workers
	w.width = len(keys) + w.maskWords
	w.states = states
	b := groupBufferPool.Get().(*groupBuffers)
	groupBuffersInUse.Add(1)
	w.buf = b
	switch {
	case plan.global != nil:
	case len(keys) == 1:
		w.single.slots, w.single.spare = firstSlots(b.single[0], b.single[1], minTableSlots)
	case len(keys) <= maxInlineKeys:
		w.inline = newInlineKeys(len(keys), b)
	default:
		w.wide = newWideTable(w.width)
		w.wide.slots, w.wide.spare = firstSlots(b.wide[0], b.wide[1], minTableSlots)
	}
	for _, k := range keys {
		w.strKeys = w.strKeys || k.Type == schema.TypeString
	}
	w.strs = b.strs.reuse()
	w.arena, w.packedKeys, w.strGroups = b.arena[:0], b.packedKeys[:0], b.strGroups[:0]
	states.slab = b.slab[:0]
	b.words = resize(b.words, len(keys))
	if n := len(keys) - len(b.codeIDs); n > 0 {
		b.codeIDs = append(b.codeIDs, make([][]uint32, n)...)
	}
	for i := range w.keys {
		w.keys[i].codeIDs = b.codeIDs[i][:0]
	}
	b.key = resize(b.key, w.width)
	return w
}

var groupBufferPool = sync.Pool{New: func() any { return new(groupBuffers) }}

// groupBuffersInUse counts the buffers taken from the pool and not yet
// returned.
var groupBuffersInUse atomic.Int64

// release returns the worker's memory to the pool. Its groups must not be
// read afterwards.
func (w *groupWorker) release() {
	b := w.buf
	if w.inline != nil {
		w.inline.keep()
	}
	if w.single.slots != nil {
		b.single = [2][]u64Slot{w.single.slots, w.single.spare}
	}
	if w.wide != nil {
		b.wide = [2][]wideSlot{w.wide.slots, w.wide.spare}
	}
	if w.present != nil {
		b.present = w.present
	}
	w.strs.forgetDicts()
	b.slab, b.arena, b.packedKeys, b.strGroups, b.strs = w.states.slab, w.arena, w.packedKeys, w.strGroups, w.strs
	for i := range w.keys {
		b.codeIDs[i] = w.keys[i].codeIDs
		w.keys[i].release()
	}
	w.argScratch.release()
	b.trim(maxRetainedBytes)
	groupBufferPool.Put(b)
	groupBuffersInUse.Add(-1)
	*w = groupWorker{}
}

// trim drops the group memory past budget bytes.
func (b *groupBuffers) trim(budget int) {
	b.retain(func(n int) bool {
		if n > budget {
			return false
		}
		budget -= n
		return true
	})
}

// retain offers each part of the group memory to fits, by size, and drops
// the parts it refuses.
func (b *groupBuffers) retain(fits func(bytes int) bool) {
	trimPair(fits, &b.inline2)
	trimPair(fits, &b.inline3)
	trimPair(fits, &b.inline4)
	trimPair(fits, &b.single)
	trimPair(fits, &b.wide)
	trimSlice(fits, &b.slab)
	trimSlice(fits, &b.arena)
	trimSlice(fits, &b.entries)
	trimSlice(fits, &b.buckets)
	trimSlice(fits, &b.part.refs)
	trimSlice(fits, &b.part.gids)
	trimSlice(fits, &b.part.slots)
	trimSlice(fits, &b.part.slab)
	trimSlice(fits, &b.packedKeys)
	trimSlice(fits, &b.strGroups)
	for i := range b.codeIDs {
		trimSlice(fits, &b.codeIDs[i])
	}
	trimSlice(fits, &b.present)
	if !fits(b.strs.size()) {
		b.strs = strInterner{}
	}
}

func trimSlice[T any](fits func(int) bool, s *[]T) {
	if !fits(sliceBytes(*s)) {
		*s = nil
	}
}

func trimPair[T any](fits func(int) bool, p *[2][]T) {
	if !fits(pairBytes(*p)) {
		*p = [2][]T{}
	}
}

func pairBytes[T any](p [2][]T) int { return sliceBytes(p[0]) + sliceBytes(p[1]) }

func sliceBytes[T any](s []T) int {
	var zero T
	return cap(s) * int(unsafe.Sizeof(zero))
}

// useDense points dense at n zeroed slots of the pooled array.
func (w *groupWorker) useDense(n int) {
	w.buf.dense = resize(w.buf.dense, n)
	w.dense = w.buf.dense
	clear(w.dense)
}

func runGroupBy(ctx context.Context, sc *scan, keys []groupKey, aggs []boundAgg, top *groupTop) (*Table, error) {
	g, err := groupRows(ctx, sc, keys, aggs)
	if err != nil {
		return nil, err
	}
	defer g.release()
	return groupResult(columnsOf(keys), aggs, g.workers, g.parts, top)
}

// grouped is the merged groups of a group-by, before they become rows.
// Their keys and memory belong to the workers, which release returns to
// the pool.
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
// groups; a single worker's groups need no merge. The caller releases the
// result.
func groupRows(ctx context.Context, sc *scan, keys []groupKey, aggs []boundAgg) (*grouped, error) {
	sc = sc.splitBlocks()
	plan := planGroupBy(sc, keys, newGroupStates(aggs).bytesPerGroup())
	g := &grouped{workers: make([]*groupWorker, plan.workers)}
	for i := range g.workers {
		g.workers[i] = newGroupWorker(keys, newGroupStates(aggs), &plan)
	}
	err := sc.runSpans(ctx, func(w int, s *blockSel) error { return g.workers[w].consume(s) })
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		g.release()
		return nil, err
	}
	switch {
	case len(g.workers) == 1:
		g.parts = []*groupPartition{g.workers[0].ownGroups()}
	case plan.global != nil:
		g.parts = mergeDense(g.workers, plan.global.totalBits)
	default:
		g.parts = mergeGroups(g.workers)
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
		b.byGroup.isBuilt = false
		for i := range w.states.slots {
			if err := w.update(&w.states.slots[i], s.blk, rows, b.gids); err != nil {
				return err
			}
		}
	}
	return nil
}

// selected lists the selected rows of s, read-only: every unfiltered
// span within DefaultBlockRows rows shares ascendingRows.
func (b *groupBuffers) selected(s *blockSel) []int32 {
	if s.bits != nil {
		b.rows = selectedRows(s.bits, s.rows, b.rows)
		return b.rows
	}
	all := ascendingRows()
	if s.to > len(all) {
		b.rows = selectedRows(nil, s.to, b.rows)
		all = b.rows
	}
	return all[s.from:s.to]
}

// groupBatchRows is how many rows go through each step at a time: few
// enough that the step's scratch arrays stay in the L1 cache.
const groupBatchRows = 2048

func (w *groupWorker) enterSegment(seg *format.Segment) error {
	w.seg = seg
	share := newSegmentShare(w.share, seg.Footer.Rows, w.workers)
	w.packer = nil
	if w.global == nil && len(w.keys) == 1 {
		// A one-column key's packed key array maps its codes straight to
		// groups, which leaves a code array nothing to do.
		w.packer = segmentPacker(seg, w.keys, share)
	}
	for i := range w.keys {
		if err := w.keys[i].enterSegment(seg, &share, &w.strs, w.packer == nil); err != nil {
			return err
		}
	}
	if w.global != nil {
		w.packer = w.global.packer(seg, w.keys)
		switch {
		case w.direct && w.present == nil:
			w.present = nextSlots(w.buf.present, bitset.Words(1<<w.global.totalBits))
			w.groups = 1 << w.global.totalBits
			w.states.grow(w.groups)
		case !w.direct && w.dense == nil:
			w.useDense(1 << w.global.totalBits)
		}
		return nil
	}
	if w.packer == nil {
		w.packer = segmentPacker(seg, w.keys, share)
	}
	if w.packer == nil {
		return nil
	}
	w.useDense(1 << w.packer.totalBits)
	return nil
}

// segmentPacker returns the packer of keys in seg whose packed key array
// fits share, or nil.
func segmentPacker(seg *format.Segment, keys []keyColumn, share segmentShare) *keyPacker {
	b, ok := share.bits()
	if !ok {
		return nil
	}
	return newKeyPacker(seg, keys, b)
}

func resize[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

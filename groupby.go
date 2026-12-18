package columnardb

import (
	"context"
	"math/bits"
	"slices"
	"sync"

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
// Group g's key is arena[g*width:(g+1)*width]: one word per key column
// (see keyColumn) followed by the null mask words.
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
	aggs      []*aggState

	// global, when set, packs keys alike in every segment: dense is then
	// the worker's whole group table and the hash tables stay unused.
	// Otherwise dense caches the current segment's packed keys, if any.
	global *keyLayout
	seg    *format.Segment
	packer *keyPacker
	dense  []uint32 // packed key -> group id + 1, stored in buf.dense
	buf    *groupBuffers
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

func newGroupWorker(keys []schema.Column, aggs []boundAgg, global *keyLayout) *groupWorker {
	w := &groupWorker{cols: keys, keys: newKeyColumns(keys), maskWords: (len(keys) + 63) >> 6, global: global}
	w.width = len(keys) + w.maskWords
	if len(keys) > 1 {
		w.wide = newWideTable(w.width)
	}
	w.aggs = make([]*aggState, len(aggs))
	for i := range aggs {
		w.aggs[i] = newAggState(&aggs[i])
	}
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
	global := newGlobalLayout(segs, keys, globalKeyBits(rows))
	workers := make([]*groupWorker, sc.parallelism)
	for i := range workers {
		workers[i] = newGroupWorker(keys, aggs, global)
	}
	err := sc.run(ctx, func(w int, s *blockSel) error { return workers[w].consume(s) }, nil)
	if err != nil {
		for _, w := range workers {
			w.release()
		}
		return nil, err
	}
	var parts []*groupPartition
	if global != nil {
		parts = mergeDense(workers, sc.parallelism, 1<<global.totalBits)
	} else {
		parts = mergeGroups(workers, sc.parallelism)
	}
	for _, w := range workers {
		w.release()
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
	b.gids = resize(b.gids, len(b.rows))
	if err := w.groupIDs(s.blk, b.rows, b.gids); err != nil {
		return err
	}
	for _, a := range w.aggs {
		if err := w.update(a, s.blk, b.rows, b.gids); err != nil {
			return err
		}
	}
	return nil
}

func (w *groupWorker) enterSegment(seg *format.Segment) error {
	w.seg = seg
	for i := range w.keys {
		if err := w.keys[i].enterSegment(seg); err != nil {
			return err
		}
	}
	if w.global != nil {
		w.packer = w.global.packer(seg, w.cols)
		if w.dense == nil {
			w.useDense(1 << w.global.totalBits)
		}
		return nil
	}
	w.packer = newKeyPacker(seg, w.cols)
	if w.packer == nil || w.packer.totalBits > denseKeyBits {
		w.packer = nil
		return nil
	}
	w.useDense(1 << w.packer.totalBits)
	return nil
}

// groupIDs sets gids[i] to the group of row rows[i] of block blk, adding
// groups as needed. Through the dense array a row costs one index; only
// a key's first row goes further.
func (w *groupWorker) groupIDs(blk int, rows []int32, gids []uint32) error {
	if w.packer == nil {
		if err := w.fillWords(blk, rows); err != nil {
			return err
		}
		w.findGroups(len(rows), gids)
		return nil
	}
	b := w.buf
	b.packed = resize(b.packed, len(rows))
	b.tmp = resize(b.tmp, len(rows))
	if err := w.packer.fill(blk, rows, b.packed, b.tmp); err != nil {
		return err
	}
	// A key's first row in the block is resolved once; its other rows
	// wait for it, marked pending in the array meanwhile.
	const pending = ^uint32(0)
	b.misses, b.missRows, b.newKeys = b.misses[:0], b.missRows[:0], b.newKeys[:0]
	for i, p := range b.packed {
		g := w.dense[p]
		if g != 0 && g != pending {
			gids[i] = g - 1
			continue
		}
		b.misses = append(b.misses, i)
		if g == 0 {
			w.dense[p] = pending
			b.newKeys = append(b.newKeys, p)
			b.missRows = append(b.missRows, rows[i])
		}
	}
	if len(b.misses) == 0 {
		return nil
	}
	if err := w.fillWords(blk, b.missRows); err != nil {
		return err
	}
	if w.global != nil {
		for j, p := range b.newKeys {
			w.addGroup(w.rowKey(j)...)
			w.dense[p] = uint32(w.groups)
		}
	} else {
		b.missGids = resize(b.missGids, len(b.newKeys))
		w.findGroups(len(b.newKeys), b.missGids)
		for j, p := range b.newKeys {
			w.dense[p] = b.missGids[j] + 1
		}
	}
	for _, i := range b.misses {
		gids[i] = w.dense[b.packed[i]] - 1
	}
	return nil
}

// fillWords computes the key words and null masks of rows.
func (w *groupWorker) fillWords(blk int, rows []int32) error {
	b := w.buf
	n := len(rows)
	b.masks = resize(b.masks, n*w.maskWords)
	clear(b.masks)
	for c := range w.keys {
		b.words[c] = resize(b.words[c], n)
		if err := w.keys[c].fill(w.seg, blk, rows, b.words[c], b.masks, w.maskWords, &w.strs); err != nil {
			return err
		}
	}
	return nil
}

// rowKey assembles the key of the i-th row of the last fillWords.
func (w *groupWorker) rowKey(i int) []uint64 {
	b := w.buf
	nk := len(w.keys)
	for c := range nk {
		b.key[c] = b.words[c][i]
	}
	copy(b.key[nk:], b.masks[i*w.maskWords:(i+1)*w.maskWords])
	return b.key
}

// findGroups finds or adds through the hash tables the groups of the
// first n rows of the last fillWords.
func (w *groupWorker) findGroups(n int, gids []uint32) {
	if w.wide == nil {
		w.findSingle(w.buf.words[0][:n], w.buf.masks[:n], gids)
		return
	}
	for i := range n {
		key := w.rowKey(i)
		id, added := w.wide.getOrAdd(hashWords(key), key, w.arena, uint32(w.groups))
		if added {
			w.addGroup(key...)
		}
		gids[i] = id
	}
}

// findSingle serves one-column keys: the key word itself is the hash
// table key, and nulls go to a group of their own.
func (w *groupWorker) findSingle(words, masks []uint64, gids []uint32) {
	for i, word := range words {
		if masks[i] != 0 {
			if w.nullGroup == 0 {
				w.addGroup(0, 1)
				w.nullGroup = uint32(w.groups)
			}
			gids[i] = w.nullGroup - 1
			continue
		}
		id, added := w.single.getOrAdd(word, uint32(w.groups))
		if added {
			w.addGroup(word, 0)
		}
		gids[i] = id
	}
}

func (w *groupWorker) addGroup(key ...uint64) {
	if len(w.arena)+len(key) > cap(w.arena) {
		w.arena = slices.Grow(w.arena, len(w.arena))
	}
	w.arena = append(w.arena, key...)
	w.groups++
	for _, a := range w.aggs {
		a.grow(1)
	}
}

func (w *groupWorker) key(g uint32) []uint64 {
	return w.arena[int(g)*w.width : int(g+1)*w.width]
}

func resize[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

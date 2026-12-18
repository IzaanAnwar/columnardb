package columnardb

import (
	"bytes"
	"sync"

	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// serialMergeBelow is the number of groups under which merging on one
// goroutine beats starting more.
const serialMergeBelow = 1 << 14

// groupRef names group g of worker w.
type groupRef struct{ w, g uint32 }

// groupPartition holds the merged groups whose key hashes fall in one
// range. Each merged group keeps a reference to the first worker group it
// came from, which supplies its key.
type groupPartition struct {
	refs   []groupRef
	hashes []uint64
	slots  []uint32
	aggs   []*aggState
}

// workerBuckets lists a worker's groups by partition, with each group's
// key hash.
type workerBuckets struct {
	hashes []uint64
	order  []uint32
	starts []int
}

// mergeGroups combines the workers' groups. The groups are split by key
// hash into partitions that are merged in parallel: equal keys always
// land in the same partition, so no two goroutines touch the same group.
func mergeGroups(workers []*groupWorker, parallelism int) []*groupPartition {
	parts := 1
	if totalGroups(workers) >= serialMergeBelow {
		parts = max(1, parallelism)
	}
	buckets := make([]workerBuckets, len(workers))
	forEach(len(workers), parts > 1, func(i int) { buckets[i] = workers[i].bucket(parts) })
	out := make([]*groupPartition, parts)
	forEach(parts, parts > 1, func(p int) { out[p] = mergePartition(workers, buckets, p) })
	return out
}

func forEach(n int, parallel bool, fn func(i int)) {
	if !parallel {
		for i := range n {
			fn(i)
		}
		return
	}
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { fn(i) })
	}
	wg.Wait()
}

// keyHash hashes group g's key so that equal keys from different workers
// hash equally: string columns hash their bytes, not the worker's id.
func (w *groupWorker) keyHash(g uint32, tmp []uint64) uint64 {
	key := w.key(g)
	copy(tmp, key)
	for c := range w.keys {
		if w.keys[c].col.Type == schema.TypeString && !w.isNullKey(key, c) {
			tmp[c] = w.strs.hash(uint32(key[c]))
		}
	}
	return hashWords(tmp)
}

func (w *groupWorker) isNullKey(key []uint64, c int) bool {
	k := &w.keys[c]
	return key[len(w.keys)+k.maskWord]&k.bit != 0
}

// bucket sorts the worker's groups by partition.
func (w *groupWorker) bucket(parts int) workerBuckets {
	b := workerBuckets{hashes: make([]uint64, w.groups), order: make([]uint32, w.groups), starts: make([]int, parts+1)}
	tmp := make([]uint64, w.width)
	for g := range b.hashes {
		h := w.keyHash(uint32(g), tmp)
		b.hashes[g] = h
		b.starts[partitionOf(h, parts)+1]++
	}
	for p := range parts {
		b.starts[p+1] += b.starts[p]
	}
	next := append([]int(nil), b.starts[:parts]...)
	for g, h := range b.hashes {
		p := partitionOf(h, parts)
		b.order[next[p]] = uint32(g)
		next[p]++
	}
	return b
}

// partitionOf uses the hash's high bits; tables index by the low bits.
func partitionOf(h uint64, parts int) int {
	return int((h >> 32) * uint64(parts) >> 32)
}

func newGroupPartition(aggs []*aggState) *groupPartition {
	gp := &groupPartition{aggs: make([]*aggState, len(aggs))}
	for i, a := range aggs {
		gp.aggs[i] = newAggState(a.agg)
	}
	return gp
}

func (gp *groupPartition) add(ref groupRef) uint32 {
	gp.refs = append(gp.refs, ref)
	for _, a := range gp.aggs {
		a.grow(1)
	}
	return uint32(len(gp.refs) - 1)
}

func (gp *groupPartition) mergeFrom(id uint32, w *groupWorker, g uint32) {
	for i, a := range gp.aggs {
		a.merge(id, w.aggs[i], g)
	}
}

// mergeDense combines the workers' groups under a global key layout,
// where a packed key indexes every worker's group array alike: partitions
// are ranges of packed keys, merged with no hashing at all.
func mergeDense(workers []*groupWorker, parallelism, size int) []*groupPartition {
	parts := 1
	if totalGroups(workers) >= serialMergeBelow {
		parts = max(1, parallelism)
	}
	out := make([]*groupPartition, parts)
	forEach(parts, parts > 1, func(p int) {
		gp := newGroupPartition(workers[0].aggs)
		for pk := size * p / parts; pk < size*(p+1)/parts; pk++ {
			id := -1
			for wi, w := range workers {
				if w.dense == nil || w.dense[pk] == 0 {
					continue
				}
				g := w.dense[pk] - 1
				if id < 0 {
					id = int(gp.add(groupRef{uint32(wi), g}))
				}
				gp.mergeFrom(uint32(id), w, g)
			}
		}
		out[p] = gp
	})
	return out
}

func totalGroups(workers []*groupWorker) int {
	n := 0
	for _, w := range workers {
		n += w.groups
	}
	return n
}

func mergePartition(workers []*groupWorker, buckets []workerBuckets, p int) *groupPartition {
	gp := newGroupPartition(workers[0].aggs)
	for wi, w := range workers {
		b := &buckets[wi]
		for _, g := range b.order[b.starts[p]:b.starts[p+1]] {
			gp.mergeFrom(gp.find(workers, groupRef{uint32(wi), g}, b.hashes[g]), w, g)
		}
	}
	return gp
}

// find returns the merged group with ref's key, adding it when absent.
func (gp *groupPartition) find(workers []*groupWorker, ref groupRef, h uint64) uint32 {
	if 2*(len(gp.refs)+1) > len(gp.slots) {
		gp.grow()
	}
	mask := uint64(len(gp.slots) - 1)
	for i := h & mask; ; i = (i + 1) & mask {
		id := gp.slots[i]
		if id == 0 {
			id = gp.add(ref)
			gp.slots[i] = id + 1
			gp.hashes = append(gp.hashes, h)
			return id
		}
		id--
		if gp.hashes[id] == h && sameKey(workers, gp.refs[id], ref) {
			return id
		}
	}
}

func (gp *groupPartition) grow() {
	gp.slots = make([]uint32, max(minTableSlots, 2*len(gp.slots)))
	mask := uint64(len(gp.slots) - 1)
	for id, h := range gp.hashes {
		i := h & mask
		for gp.slots[i] != 0 {
			i = (i + 1) & mask
		}
		gp.slots[i] = uint32(id) + 1
	}
}

func sameKey(workers []*groupWorker, a, b groupRef) bool {
	wa, wb := workers[a.w], workers[b.w]
	ka, kb := wa.key(a.g), wb.key(b.g)
	nk := len(wa.keys)
	if !wordsEqual(ka[nk:], kb[nk:]) {
		return false
	}
	for c := range wa.keys {
		if wa.isNullKey(ka, c) {
			continue
		}
		if wa.keys[c].col.Type != schema.TypeString {
			if ka[c] != kb[c] {
				return false
			}
		} else if !bytes.Equal(wa.strs.bytes(uint32(ka[c])), wb.strs.bytes(uint32(kb[c]))) {
			return false
		}
	}
	return true
}

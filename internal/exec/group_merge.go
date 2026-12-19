package exec

import (
	"bytes"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// serialMergeBelow is the number of groups under which merging on one
// goroutine beats starting more.
const serialMergeBelow = 1 << 14

// groupRef names the key of a group of worker w: k is the group's slot in
// the worker's inline table, or else its group id (its packed key, for
// direct ids).
type groupRef struct{ w, k uint32 }

// groupEntry is one group of a worker on its way to a partition: k names
// its key as in groupRef, g is its id and h the hash that picks its
// partition.
type groupEntry struct {
	k, g uint32
	h    uint64
}

// groupPartition holds the result groups of one part of the key space: a
// range of key hashes or of packed keys. Row i's key is refs[i]; its state
// is group i of states, or, when gids is set, group gids[i]: the groups of
// a single worker need no merge and stay in the worker's states.
type groupPartition struct {
	refs   []groupRef
	gids   []uint32
	states *groupStates
}

func (gp *groupPartition) state(i int) uint32 {
	if gp.gids == nil {
		return uint32(i)
	}
	return gp.gids[i]
}

// partitionBuffers is the pooled memory of the partition a worker's
// buffers merge into.
type partitionBuffers struct {
	refs  []groupRef
	gids  []uint32
	slots []wideSlot
	slab  []uint64
}

// partition starts a partition for up to n groups with the aggregates of
// like, so that adding them copies nothing.
func (pb *partitionBuffers) partition(like *groupStates, n int) *groupPartition {
	st := like.emptyLike()
	pb.refs = slices.Grow(pb.refs[:0], n)
	pb.slab = slices.Grow(pb.slab[:0], n*st.stride)
	st.slab = pb.slab
	return &groupPartition{refs: pb.refs, states: st}
}

// table returns cleared hash slots for n groups.
func (pb *partitionBuffers) table(n int) []wideSlot {
	size := minTableSlots
	for size < 2*n {
		size *= 2
	}
	pb.slots = nextSlots(pb.slots, size)
	return pb.slots
}

// workerBuckets lists a worker's groups by partition: partition p's are
// entries[starts[p]:starts[p+1]].
type workerBuckets struct {
	entries []groupEntry
	starts  []int
}

func (b *workerBuckets) part(p int) []groupEntry { return b.entries[b.starts[p]:b.starts[p+1]] }

// bucket sorts entries by partition, into the pooled bucket array.
func (b *groupBuffers) bucket(entries []groupEntry, parts int, partOf func(e *groupEntry) int) workerBuckets {
	starts := make([]int, parts+1)
	if parts == 1 {
		starts[1] = len(entries)
		return workerBuckets{entries: entries, starts: starts}
	}
	for i := range entries {
		starts[partOf(&entries[i])+1]++
	}
	for p := range parts {
		starts[p+1] += starts[p]
	}
	next := slices.Clone(starts[:parts])
	b.buckets = resize(b.buckets, len(entries))
	for i := range entries {
		p := partOf(&entries[i])
		b.buckets[next[p]] = entries[i]
		next[p]++
	}
	return workerBuckets{entries: b.buckets, starts: starts}
}

// entries lists the worker's groups, with hashed the hash each is merged
// by: one that equal keys of any worker share.
func (w *groupWorker) entries(hashed bool) []groupEntry {
	b := w.buf
	out := b.entries[:0]
	switch {
	case w.direct:
		w.present.ForEach(func(pk int) {
			out = append(out, groupEntry{k: uint32(pk), g: uint32(pk)})
		})
	case w.inline != nil:
		out = w.inline.list(out)
		if hashed && w.strKeys {
			key, tmp := make([]uint64, w.width), make([]uint64, w.width)
			for i := range out {
				w.inline.key(out[i].k, key)
				out[i].h = w.keyHash(key, tmp)
			}
		}
	default:
		out = slices.Grow(out, w.groups)
		tmp := make([]uint64, w.width)
		for g := range uint32(w.groups) {
			e := groupEntry{k: g, g: g}
			if hashed {
				e.h = w.keyHash(w.key(g), tmp)
			}
			out = append(out, e)
		}
	}
	b.entries = out
	return out
}

// ownGroups returns the worker's groups as the only partition, its
// states left where they are.
func (w *groupWorker) ownGroups() *groupPartition {
	entries := w.entries(false)
	pb := &w.buf.part
	pb.refs, pb.gids = resize(pb.refs, len(entries)), resize(pb.gids, len(entries))
	for i, e := range entries {
		pb.refs[i], pb.gids[i] = groupRef{k: e.k}, e.g
	}
	return &groupPartition{refs: pb.refs, gids: pb.gids, states: w.states}
}

// mergeGroups combines the workers' groups. The groups are split by key
// hash into partitions that are merged in parallel: equal keys always
// land in the same partition, so no two goroutines touch the same group.
func mergeGroups(workers []*groupWorker) []*groupPartition {
	parts := 1
	if totalGroups(workers) >= serialMergeBelow {
		parts = len(workers)
	}
	buckets := make([]workerBuckets, len(workers))
	forEach(len(workers), parts > 1, func(i int) {
		w := workers[i]
		buckets[i] = w.buf.bucket(w.entries(true), parts, func(e *groupEntry) int { return partitionOf(e.h, parts) })
	})
	out := make([]*groupPartition, parts)
	forEach(parts, parts > 1, func(p int) { out[p] = mergePartition(workers, buckets, p) })
	return out
}

// forEach calls fn(i) for each i in [0, n), on n goroutines when
// parallel; see forItems.
func forEach(n int, parallel bool, fn func(i int)) {
	workers := 1
	if parallel {
		workers = n
	}
	forItems(n, workers, fn)
}

// forItems calls fn(i) for each i in [0, n) on up to workers goroutines,
// the caller's among them, and returns once every call has returned.
// Items go to whichever goroutines are running, and the wait is for the
// items, not the goroutines: on a busy machine a goroutine can take a
// millisecond to start, and one that starts after the items are gone
// exits without being waited for.
func forItems(n, workers int, fn func(i int)) {
	if workers = min(workers, n); workers <= 1 {
		for i := range n {
			fn(i)
		}
		return
	}
	var next atomic.Int64
	var done sync.WaitGroup
	done.Add(n)
	work := func() {
		for {
			i := int(next.Add(1) - 1)
			if i >= n {
				return
			}
			fn(i)
			done.Done()
		}
	}
	for range workers - 1 {
		go work()
	}
	work()
	done.Wait()
}

// keyHash hashes key so that equal keys from different workers hash
// equally: string columns hash their bytes, not the worker's id. tmp
// must hold width words.
func (w *groupWorker) keyHash(key, tmp []uint64) uint64 {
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

// partitionOf uses the hash's high bits; tables index by the low bits.
func partitionOf(h uint64, parts int) int {
	return int((h >> 32) * uint64(parts) >> 32)
}

func totalGroups(workers []*groupWorker) int {
	n := 0
	for _, w := range workers {
		n += w.groups
	}
	return n
}

// mergePartition merges partition p of every worker's groups into a
// partition sized for all of them, so that it never grows. A group met
// first is copied; one met again is merged into the copy.
func mergePartition(workers []*groupWorker, buckets []workerBuckets, p int) *groupPartition {
	n := 0
	for i := range buckets {
		n += len(buckets[i].part(p))
	}
	pb := &workers[p].buf.part
	gp := pb.partition(workers[0].states, n)
	slots := pb.table(n)
	mask := uint64(len(slots) - 1)
	width := workers[0].width
	bufA, bufB := make([]uint64, width), make([]uint64, width)
	for wi, w := range workers {
		for _, e := range buckets[wi].part(p) {
			ref := groupRef{uint32(wi), e.k}
			tag := uint32(e.h >> 32)
			for i := e.h & mask; ; i = (i + 1) & mask {
				s := &slots[i]
				if s.id == 0 {
					s.tag, s.id = tag, uint32(len(gp.refs))+1
					gp.refs = append(gp.refs, ref)
					gp.states.appendFrom(w.states, e.g)
					break
				}
				if s.tag == tag && sameKey(workers, gp.refs[s.id-1], ref, bufA, bufB) {
					gp.states.merge(s.id-1, w.states, e.g)
					break
				}
			}
		}
	}
	return gp
}

// sameKey reports whether refs a and b name equal keys; bufA and bufB
// hold width words.
func sameKey(workers []*groupWorker, a, b groupRef, bufA, bufB []uint64) bool {
	wa, wb := workers[a.w], workers[b.w]
	ka, kb := wa.groupKey(a.k, bufA), wb.groupKey(b.k, bufB)
	if !wa.strKeys {
		return wordsEqual(ka, kb)
	}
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

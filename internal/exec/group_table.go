package exec

import "math/bits"

// The group tables map keys to dense group ids (0, 1, 2, ...) so that
// aggregate state can live in flat slices indexed by id. They use open
// addressing with linear probing on power-of-two arrays: no per-entry
// allocation and nothing for the garbage collector to scan.
//
// A table grows by rehashing into an array of twice the slots, so it
// alternates between two arrays: slots and spare. A pooled worker keeps
// both, and the next query's table starts small and grows through them,
// clearing only the slots it uses.

const minTableSlots = 64

// nextSlots returns n cleared slots, in spare if it has room.
func nextSlots[T any](spare []T, n int) []T {
	if cap(spare) < n {
		return make([]T, n)
	}
	s := spare[:n]
	clear(s)
	return s
}

// firstSlots starts a table of n slots in one of the arrays a and b kept
// from an earlier query, returning the other as its spare. Doubling from
// n alternates between them, so it starts in the larger one when an even
// number of doublings reaches that one's size: a table as large as the
// last then ends up there instead of outgrowing the smaller.
func firstSlots[T any](a, b []T, n int) (slots, spare []T) {
	if cap(a) < cap(b) {
		a, b = b, a
	}
	if cap(a) >= n && (bits.Len(uint(cap(a)/n))-1)%2 == 1 {
		a, b = b, a
	}
	return nextSlots(a, n), b
}

// mix64 is the murmur3 finalizer: every input bit affects every output
// bit, so both the low bits (slot index) and the high bits (merge
// partition) of the result are well spread even for sequential keys.
func mix64(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

func hashWords(words []uint64) uint64 {
	h := uint64(len(words))
	for _, w := range words {
		h = mix64(h ^ w + 0x9e3779b97f4a7c15)
	}
	return h
}

// u64Slot keeps the key next to its id so that a probe touches one cache
// line. id is the group id plus one; zero marks an empty slot.
type u64Slot struct {
	key uint64
	id  uint32
}

// u64Table maps uint64 keys to group ids.
type u64Table struct {
	slots, spare []u64Slot
	n            int
}

// getOrAdd returns the id of key, adding it with id next when absent.
func (t *u64Table) getOrAdd(key uint64, next uint32) (id uint32, added bool) {
	if 2*(t.n+1) > len(t.slots) {
		t.grow()
	}
	mask := uint64(len(t.slots) - 1)
	for i := mix64(key) & mask; ; i = (i + 1) & mask {
		s := &t.slots[i]
		if s.id == 0 {
			s.key, s.id = key, next+1
			t.n++
			return next, true
		}
		if s.key == key {
			return s.id - 1, false
		}
	}
}

func (t *u64Table) grow() {
	old := t.slots
	t.slots, t.spare = nextSlots(t.spare, max(minTableSlots, 2*len(old))), old
	mask := uint64(len(t.slots) - 1)
	for _, s := range old {
		if s.id == 0 {
			continue
		}
		i := mix64(s.key) & mask
		for t.slots[i].id != 0 {
			i = (i + 1) & mask
		}
		t.slots[i] = s
	}
}

// wideSlot holds the high half of the key's hash to reject most
// mismatches without touching the key itself.
type wideSlot struct {
	tag uint32
	id  uint32
}

// wideTable maps keys of a fixed number of words to group ids. The keys
// themselves live in the caller's arena: group id g's key is
// arena[g*width : (g+1)*width].
type wideTable struct {
	slots, spare []wideSlot
	width        int
	n            int
}

func newWideTable(width int) *wideTable { return &wideTable{width: width} }

// getOrAdd returns the id of key, whose hash is h. When key is absent it
// is added with id next; the caller must then append key to arena.
func (t *wideTable) getOrAdd(h uint64, key, arena []uint64, next uint32) (id uint32, added bool) {
	if 2*(t.n+1) > len(t.slots) {
		t.grow(arena)
	}
	mask := uint64(len(t.slots) - 1)
	tag := uint32(h >> 32)
	for i := h & mask; ; i = (i + 1) & mask {
		s := &t.slots[i]
		if s.id == 0 {
			s.tag, s.id = tag, next+1
			t.n++
			return next, true
		}
		if s.tag == tag && wordsEqual(arena[int(s.id-1)*t.width:int(s.id)*t.width], key) {
			return s.id - 1, false
		}
	}
}

func (t *wideTable) grow(arena []uint64) {
	old := t.slots
	t.slots, t.spare = nextSlots(t.spare, max(minTableSlots, 2*len(old))), old
	mask := uint64(len(t.slots) - 1)
	for _, s := range old {
		if s.id == 0 {
			continue
		}
		g := int(s.id - 1)
		i := hashWords(arena[g*t.width:(g+1)*t.width]) & mask
		for t.slots[i].id != 0 {
			i = (i + 1) & mask
		}
		t.slots[i] = s
	}
}

func wordsEqual(a, b []uint64) bool {
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

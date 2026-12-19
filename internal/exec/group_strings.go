package exec

import (
	"bytes"
	"hash/maphash"
)

// stringSeed is shared by every interner so that equal strings hash
// equally across workers, which the partitioned merge relies on.
var stringSeed = maphash.MakeSeed()

// strInterner gives each distinct string a dense id. The bytes are copied
// into one arena, so the strings outlive the segments they came from and
// the garbage collector sees a few large pointer-free slices instead of a
// string header per group.
type strInterner struct {
	data         []byte
	ends         []int
	hashes       []uint64
	slots, spare []wideSlot
}

// reuse returns an empty interner in s's arrays.
func (s *strInterner) reuse() strInterner {
	r := strInterner{data: s.data[:0], ends: s.ends[:0], hashes: s.hashes[:0]}
	r.slots, r.spare = firstSlots(s.slots, s.spare, minTableSlots)
	return r
}

func (s *strInterner) size() int {
	return sliceBytes(s.data) + sliceBytes(s.ends) + sliceBytes(s.hashes) + sliceBytes(s.slots) + sliceBytes(s.spare)
}

// intern returns the id of b, adding a copy of it when new.
func (s *strInterner) intern(b []byte) uint32 {
	if 2*(len(s.ends)+1) > len(s.slots) {
		s.grow()
	}
	h := maphash.Bytes(stringSeed, b)
	mask := uint64(len(s.slots) - 1)
	tag := uint32(h >> 32)
	for i := h & mask; ; i = (i + 1) & mask {
		sl := &s.slots[i]
		if sl.id == 0 {
			id := uint32(len(s.ends))
			s.data = append(s.data, b...)
			s.ends = append(s.ends, len(s.data))
			s.hashes = append(s.hashes, h)
			sl.tag, sl.id = tag, id+1
			return id
		}
		if sl.tag == tag && bytes.Equal(s.bytes(sl.id-1), b) {
			return sl.id - 1
		}
	}
}

// bytes returns string id's bytes; they must not be modified.
func (s *strInterner) bytes(id uint32) []byte {
	start := 0
	if id > 0 {
		start = s.ends[id-1]
	}
	return s.data[start:s.ends[id]:s.ends[id]]
}

func (s *strInterner) hash(id uint32) uint64 { return s.hashes[id] }

func (s *strInterner) grow() {
	s.slots, s.spare = nextSlots(s.spare, max(minTableSlots, 2*len(s.slots))), s.slots
	mask := uint64(len(s.slots) - 1)
	for id, h := range s.hashes {
		i := h & mask
		for s.slots[i].id != 0 {
			i = (i + 1) & mask
		}
		s.slots[i] = wideSlot{tag: uint32(h >> 32), id: uint32(id) + 1}
	}
}

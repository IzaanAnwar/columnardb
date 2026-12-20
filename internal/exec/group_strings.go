package exec

import (
	"bytes"
	"cmp"
	"hash/maphash"

	"github.com/IzaanAnwar/columnardb/internal/format"
)

// stringSeed is shared by every interner so that equal strings hash
// equally across workers, which the partitioned merge relies on.
var stringSeed = maphash.MakeSeed()

// strInterner gives each distinct string a dense id. A string from a
// segment's dictionary is kept as a reference to its entry, which the
// segment holds for the query; any other string is copied into one arena.
// Either way the garbage collector sees a few large pointer-free slices
// instead of a string header per group.
type strInterner struct {
	// refs holds per id dictRef | dictionary index << 32 | code for a
	// dictionary entry, and otherwise the index of its end in ends.
	refs         []uint64
	data         []byte
	ends         []int
	hashes       []uint64
	dicts        []*format.Dict
	slots, spare []wideSlot
}

// dictRef marks a ref to a dictionary entry.
const dictRef = 1 << 63

// reuse returns an empty interner in s's arrays.
func (s *strInterner) reuse() strInterner {
	r := strInterner{refs: s.refs[:0], data: s.data[:0], ends: s.ends[:0], hashes: s.hashes[:0], dicts: s.dicts[:0]}
	r.slots, r.spare = firstSlots(s.slots, s.spare, minTableSlots)
	return r
}

// forgetDicts drops the dictionaries, whose segments a pooled interner
// must not keep alive.
func (s *strInterner) forgetDicts() {
	clear(s.dicts)
	s.dicts = s.dicts[:0]
}

func (s *strInterner) size() int {
	return sliceBytes(s.refs) + sliceBytes(s.data) + sliceBytes(s.ends) + sliceBytes(s.hashes) +
		sliceBytes(s.dicts) + sliceBytes(s.slots) + sliceBytes(s.spare)
}

// addDict returns the index by which internCode refers to d's entries.
// The dictionary added last keeps its index, so that keys of one column,
// or a segment entered again, do not add it once each.
func (s *strInterner) addDict(d *format.Dict) uint32 {
	if n := len(s.dicts); n > 0 && s.dicts[n-1] == d {
		return uint32(n - 1)
	}
	s.dicts = append(s.dicts, d)
	return uint32(len(s.dicts) - 1)
}

// intern returns the id of b, adding a copy of it when new.
func (s *strInterner) intern(b []byte) uint32 {
	h := maphash.Bytes(stringSeed, b)
	id, added := s.find(h, b)
	if added {
		s.data = append(s.data, b...)
		s.refs = append(s.refs, uint64(len(s.ends)))
		s.ends = append(s.ends, len(s.data))
	}
	return id
}

// internCode returns the id of entry code of dictionary dict (see
// addDict), adding a reference to it when new.
func (s *strInterner) internCode(dict uint32, code int) uint32 {
	b := s.dicts[dict].Bytes(code)
	h := maphash.Bytes(stringSeed, b)
	id, added := s.find(h, b)
	if added {
		s.refs = append(s.refs, dictRef|uint64(dict)<<32|uint64(code))
	}
	return id
}

// find returns the id of b, whose hash is h, or the id it is to have, in
// which case the caller must add its ref.
func (s *strInterner) find(h uint64, b []byte) (id uint32, added bool) {
	if 2*(len(s.hashes)+1) > len(s.slots) {
		s.grow()
	}
	mask := uint64(len(s.slots) - 1)
	tag := uint32(h >> 32)
	for i := h & mask; ; i = (i + 1) & mask {
		sl := &s.slots[i]
		if sl.id == 0 {
			id := uint32(len(s.hashes))
			s.hashes = append(s.hashes, h)
			sl.tag, sl.id = tag, id+1
			return id, true
		}
		if sl.tag == tag && bytes.Equal(s.bytes(sl.id-1), b) {
			return sl.id - 1, false
		}
	}
}

// bytes returns string id's bytes; they must not be modified.
func (s *strInterner) bytes(id uint32) []byte {
	if d, code := s.entry(id); d != nil {
		return d.Bytes(int(code))
	}
	ref := s.refs[id]
	start := 0
	if ref > 0 {
		start = s.ends[ref-1]
	}
	end := s.ends[ref]
	return s.data[start:end:end]
}

// entry returns the dictionary and code of string id, or nil when it was
// copied.
func (s *strInterner) entry(id uint32) (*format.Dict, uint32) {
	ref := s.refs[id]
	if ref&dictRef == 0 {
		return nil, 0
	}
	return s.dicts[uint32(ref>>32)&^(dictRef>>32)], uint32(ref)
}

func (s *strInterner) hash(id uint32) uint64 { return s.hashes[id] }

// compareStrings orders string x of a and y of b as bytes.Compare does.
// Two entries of one dictionary compare by code, as the dictionary is
// sorted and holds each string once.
func compareStrings(a *strInterner, x uint32, b *strInterner, y uint32) int {
	if da, ca := a.entry(x); da != nil {
		if db, cb := b.entry(y); db == da {
			return cmp.Compare(ca, cb)
		}
	}
	return bytes.Compare(a.bytes(x), b.bytes(y))
}

// equalStrings reports whether string x of a equals string y of b.
func equalStrings(a *strInterner, x uint32, b *strInterner, y uint32) bool {
	if da, ca := a.entry(x); da != nil {
		if db, cb := b.entry(y); db == da {
			return ca == cb
		}
	}
	return bytes.Equal(a.bytes(x), b.bytes(y))
}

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

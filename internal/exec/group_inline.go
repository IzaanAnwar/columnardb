package exec

// inlineKey is the key of a group by two to four columns, one word per
// column (see keyColumn).
type inlineKey interface {
	[2]uint64 | [3]uint64 | [4]uint64
}

// maxInlineKeys is the most key columns kept in the hash slots; wider
// keys go to a wideTable and the worker's arena.
const maxInlineKeys = 4

// inlineSlot keeps a group's key, null mask and hash in the hash slot:
// a probe reads one slot and nothing else, and the merge partitions the
// groups by the stored hash.
type inlineSlot[K inlineKey] struct {
	key  K
	hash uint64
	id   uint32 // group id + 1; zero marks an empty slot
	mask uint32
}

// inlineTable maps keys of two to four columns to group ids. Once the
// scan is over a group's slot no longer moves, so the slot names its key.
type inlineTable[K inlineKey] struct {
	slots, spare []inlineSlot[K]
	n            int
	kept         *[2][]inlineSlot[K]
}

// inlineKeys is an inlineTable of any key width.
type inlineKeys interface {
	// find sets gids to the groups of rows whose key words are words,
	// null masks masks and hashes hashes, numbering new groups from
	// groups on, and returns the new number of groups.
	find(words [][]uint64, masks, hashes []uint64, gids []uint32, groups int) int
	// list appends an entry for each group, with its slot as key and its
	// hash as stored.
	list(dst []groupEntry) []groupEntry
	// key sets dst to the key words and null mask of the group in slot.
	key(slot uint32, dst []uint64)
	// keep hands the table's arrays back to the pooled buffers it came
	// from.
	keep()
}

func newInlineKeys(columns int, b *groupBuffers) inlineKeys {
	switch columns {
	case 2:
		return newInlineTable(&b.inline2)
	case 3:
		return newInlineTable(&b.inline3)
	}
	return newInlineTable(&b.inline4)
}

func newInlineTable[K inlineKey](kept *[2][]inlineSlot[K]) *inlineTable[K] {
	t := &inlineTable[K]{kept: kept}
	t.slots, t.spare = firstSlots(kept[0], kept[1], minTableSlots)
	return t
}

func (t *inlineTable[K]) find(words [][]uint64, masks, hashes []uint64, gids []uint32, groups int) int {
	var row [maxInlineKeys]uint64
	nk := len(words)
	gids = gids[:len(hashes)]
	for i, h := range hashes {
		for c, col := range words {
			row[c] = col[i]
		}
		k, m := K(row[:nk]), uint32(masks[i])
		mask := uint64(len(t.slots) - 1)
		j := h & mask
		for {
			s := &t.slots[j]
			if s.id == 0 {
				break
			}
			if s.hash == h && s.key == k && s.mask == m {
				break
			}
			j = (j + 1) & mask
		}
		if id := t.slots[j].id; id != 0 {
			gids[i] = id - 1
			continue
		}
		// A slot of 32 to 48 bytes makes a table that grows at half full
		// cost more in memory and rehashing than the longer probes of
		// one that grows at three quarters.
		if 4*(t.n+1) > 3*len(t.slots) {
			t.grow()
			j = t.free(h)
		}
		t.slots[j] = inlineSlot[K]{key: k, hash: h, id: uint32(groups) + 1, mask: m}
		t.n++
		gids[i] = uint32(groups)
		groups++
	}
	return groups
}

// free returns the first empty slot from hash h on.
func (t *inlineTable[K]) free(h uint64) uint64 {
	mask := uint64(len(t.slots) - 1)
	j := h & mask
	for t.slots[j].id != 0 {
		j = (j + 1) & mask
	}
	return j
}

func (t *inlineTable[K]) grow() {
	old := t.slots
	t.slots, t.spare = nextSlots(t.spare, max(minTableSlots, 2*len(old))), old
	for i := range old {
		if old[i].id != 0 {
			t.slots[t.free(old[i].hash)] = old[i]
		}
	}
}

func (t *inlineTable[K]) list(dst []groupEntry) []groupEntry {
	for i := range t.slots {
		if s := &t.slots[i]; s.id != 0 {
			dst = append(dst, groupEntry{k: uint32(i), g: s.id - 1, h: s.hash})
		}
	}
	return dst
}

func (t *inlineTable[K]) key(slot uint32, dst []uint64) {
	s := &t.slots[slot]
	dst[copyKey(&s.key, dst)] = uint64(s.mask)
}

func copyKey[K inlineKey](k *K, dst []uint64) int {
	switch k := any(k).(type) {
	case *[2]uint64:
		return copy(dst, k[:])
	case *[3]uint64:
		return copy(dst, k[:])
	case *[4]uint64:
		return copy(dst, k[:])
	}
	panic("unreachable")
}

func (t *inlineTable[K]) keep() {
	t.kept[0], t.kept[1] = t.slots, t.spare
	t.slots, t.spare = nil, nil
}

// hashKeys sets hashes[i] to the hash of key words words[c][i]. The null
// masks are left out: a null differs from a zero only there, and the
// table compares masks.
func hashKeys(words [][]uint64, hashes []uint64) {
	for i := range hashes {
		hashes[i] = uint64(len(words))
	}
	for _, col := range words {
		col = col[:len(hashes)]
		for i, w := range col {
			hashes[i] = mix64(hashes[i] ^ w + 0x9e3779b97f4a7c15)
		}
	}
}

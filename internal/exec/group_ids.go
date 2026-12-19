package exec

import "slices"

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
	bias, err := w.packer.fill(blk, rows, b.packed, b.tmp)
	if err != nil {
		return err
	}
	if w.direct {
		for i, p := range b.packed {
			gids[i] = uint32(p + bias)
			w.present.Set(int(p + bias))
		}
		return nil
	}
	if lookupDense(w.dense[bias:], b.packed, gids) {
		return nil
	}
	if bias != 0 {
		for i := range b.packed {
			b.packed[i] += bias
		}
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
	if w.global != nil {
		w.addPackedGroups(b.newKeys)
	} else {
		if err := w.fillWords(blk, b.missRows); err != nil {
			return err
		}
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
	b := w.buf
	if w.inline != nil {
		b.hashes = resize(b.hashes, n)
		hashKeys(b.words, b.hashes)
		groups := w.inline.find(b.words, b.masks, b.hashes, gids, w.groups)
		w.states.grow(groups - w.groups)
		w.groups = groups
		return
	}
	if w.wide == nil {
		w.findSingle(b.words[0][:n], b.masks[:n], gids)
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
// table key, and nulls go to a group of their own. A string's word is its
// interned id, which is dense, so strGroups maps it without hashing.
func (w *groupWorker) findSingle(words, masks []uint64, gids []uint32) {
	if w.strKeys {
		w.strGroups = extend(w.strGroups, len(w.strs.hashes)-len(w.strGroups), 0)
	}
	for i, word := range words {
		if masks[i] != 0 {
			if w.nullGroup == 0 {
				w.addGroup(0, 1)
				w.nullGroup = uint32(w.groups)
			}
			gids[i] = w.nullGroup - 1
			continue
		}
		if w.strKeys {
			g := w.strGroups[word]
			if g == 0 {
				w.addGroup(word, 0)
				g = uint32(w.groups)
				w.strGroups[word] = g
			}
			gids[i] = g - 1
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
	w.states.grow(1)
}

// addPackedGroups adds a group per packed key under a global layout. The
// packed key alone identifies the group, so no key words are kept.
func (w *groupWorker) addPackedGroups(packed []uint64) {
	for _, p := range packed {
		w.packedKeys = append(w.packedKeys, uint32(p))
		w.groups++
		w.dense[p] = uint32(w.groups)
	}
	w.states.grow(len(packed))
}

func (w *groupWorker) key(g uint32) []uint64 {
	return w.arena[int(g)*w.width : int(g+1)*w.width]
}

// groupKey returns the key words of the group k names (see groupRef).
// Unless they lie in the arena they are written to buf, which must hold
// width words.
func (w *groupWorker) groupKey(k uint32, buf []uint64) []uint64 {
	switch {
	case w.global != nil:
		pk := uint64(k)
		if !w.direct {
			pk = uint64(w.packedKeys[k])
		}
		w.global.decode(pk, w.keys, buf)
		return buf
	case w.inline != nil:
		w.inline.key(k, buf)
		return buf
	}
	return w.key(k)
}

// lookupDense sets gids from dense, which holds group id + 1 by packed key,
// and reports whether every key had a group. It does not branch per row:
// once a segment's keys are known, every batch takes this path alone.
func lookupDense(dense []uint32, packed []uint64, gids []uint32) bool {
	found := ^uint32(0)
	for i, p := range packed {
		g := dense[p]
		found = min(found, g)
		gids[i] = g - 1
	}
	return found != 0
}

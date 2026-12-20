package format

import "slices"

// encodeIntDict writes vals as codes into a sorted dictionary of their
// distinct values when that takes fewer than limit bytes, and reports
// whether it did. k's statistics, base and width must already be set.
func encodeIntDict(rw *regionWriter, k *Chunk, vals []int64, valid []uint64, limit int) bool {
	n, w := len(vals), int(k.Width)
	// The codes alone take a byte per row and the dictionary at least two
	// values, so most blocks are ruled out before any sorting.
	if n+2*w >= limit {
		return false
	}
	distinct := rw.ints[:0]
	for i, x := range vals {
		if isValidAt(valid, i) {
			distinct = append(distinct, x)
		}
	}
	slices.Sort(distinct)
	distinct = slices.Compact(distinct)
	rw.ints = distinct
	cw := int(ByteWidth(uint64(len(distinct) - 1)))
	if n*cw+len(distinct)*w >= limit {
		return false
	}
	k.Enc = EncIntDict
	dict := rw.buffer(len(distinct) * w)
	for j, x := range distinct {
		putOffset(dict, w, j, uint64(x)-uint64(k.Base))
	}
	k.Aux = rw.region(dict)
	codes := rw.buffer(n * cw)
	for i, x := range vals {
		code := 0
		if isValidAt(valid, i) {
			code, _ = slices.BinarySearch(distinct, x)
		}
		putOffset(codes, cw, i, uint64(code))
	}
	k.Data = rw.region(codes)
	return true
}

// IntDictLen returns the number of values in an EncIntDict chunk's
// dictionary.
func (c *Chunk) IntDictLen() int { return int(c.Aux.Len / uint64(c.Width)) }

// CodeWidth returns the byte width of an EncIntDict chunk's codes: the
// narrowest that indexes its dictionary.
func (c *Chunk) CodeWidth() uint8 { return ByteWidth(uint64(c.IntDictLen() - 1)) }

// expandIntDict returns an EncIntDict chunk as the EncFOR chunk holding the
// same offsets, written to buf when it has room.
func expandIntDict(cv ChunkView, buf []byte) (ChunkView, []byte) {
	n := int(cv.Rows) * int(cv.Width)
	if cap(buf) < n {
		buf = make([]byte, n)
	}
	buf = buf[:n]
	switch cv.Width {
	case 1:
		expandCodes(cv, View[uint8](cv.Aux), View[uint8](buf))
	case 2:
		expandCodes(cv, View[uint16](cv.Aux), View[uint16](buf))
	case 4:
		expandCodes(cv, View[uint32](cv.Aux), View[uint32](buf))
	default:
		expandCodes(cv, View[uint64](cv.Aux), View[uint64](buf))
	}
	k := *cv.Chunk
	k.Enc, k.Aux = EncFOR, Region{}
	return ChunkView{Chunk: &k, Data: buf, Valid: cv.Valid}, buf
}

func expandCodes[V Unsigned](cv ChunkView, dict, dst []V) {
	switch cv.CodeWidth() {
	case 1:
		LookupCodes(View[uint8](cv.Data), dict, dst)
	case 2:
		LookupCodes(View[uint16](cv.Data), dict, dst)
	default:
		LookupCodes(View[uint32](cv.Data), dict, dst)
	}
}

// LookupCodes sets dst[i] to dict[codes[i]].
func LookupCodes[C, V, D Unsigned](codes []C, dict []V, dst []D) {
	for i, c := range codes[:len(dst)] {
		dst[i] = D(dict[c])
	}
}

func intDictReader(cv ChunkView) func(i int) int64 {
	switch cv.Width {
	case 1:
		return intDictReaderOf(cv, View[uint8](cv.Aux))
	case 2:
		return intDictReaderOf(cv, View[uint16](cv.Aux))
	case 4:
		return intDictReaderOf(cv, View[uint32](cv.Aux))
	default:
		return intDictReaderOf(cv, View[uint64](cv.Aux))
	}
}

func intDictReaderOf[V Unsigned](cv ChunkView, dict []V) func(i int) int64 {
	base := uint64(cv.Base)
	switch cv.CodeWidth() {
	case 1:
		c := View[uint8](cv.Data)
		return func(i int) int64 { return int64(base + uint64(dict[c[i]])) }
	case 2:
		c := View[uint16](cv.Data)
		return func(i int) int64 { return int64(base + uint64(dict[c[i]])) }
	default:
		c := View[uint32](cv.Data)
		return func(i int) int64 { return int64(base + uint64(dict[c[i]])) }
	}
}

// intDictValid reports whether a dictionary strictly ascends from offset 0
// to span, so it holds the statistics' bounds and every code names one
// value, and whether every code indexes it.
func intDictValid(cv ChunkView, span uint64) bool {
	var ok bool
	switch cv.Width {
	case 1:
		ok = dictAscendsTo(View[uint8](cv.Aux), span)
	case 2:
		ok = dictAscendsTo(View[uint16](cv.Aux), span)
	case 4:
		ok = dictAscendsTo(View[uint32](cv.Aux), span)
	default:
		ok = dictAscendsTo(View[uint64](cv.Aux), span)
	}
	return ok && maxOffset(cv.Data, cv.CodeWidth()) < uint64(cv.IntDictLen())
}

func dictAscendsTo[V Unsigned](dict []V, span uint64) bool {
	if dict[0] != 0 || uint64(dict[len(dict)-1]) != span {
		return false
	}
	for j := 1; j < len(dict); j++ {
		if dict[j] <= dict[j-1] {
			return false
		}
	}
	return true
}

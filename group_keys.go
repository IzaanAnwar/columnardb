package columnardb

import (
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// keyColumn turns one group-by column of a block into key words that mean
// the same in every segment: the value for integers, timestamps and bools,
// the bits for floats and an interned id for strings. A null row gets word
// zero and its bit set in the row's null mask.
type keyColumn struct {
	col      schema.Column
	maskWord int
	bit      uint64
	idx      int
	dict     *format.Dict
	// codeIDs maps the segment's dictionary codes to interned id + 1,
	// filled as codes are met. A dictionary of more than maxCodes entries
	// is interned row by row instead: its array would cost more than the
	// few codes a selective query meets.
	codeIDs  []uint32
	maxCodes int
}

func newKeyColumns(cols []schema.Column, maxCodes int) []keyColumn {
	out := make([]keyColumn, len(cols))
	for i, c := range cols {
		out[i] = keyColumn{col: c, maskWord: i >> 6, bit: 1 << (uint(i) & 63), maxCodes: maxCodes}
	}
	return out
}

func (k *keyColumn) enterSegment(seg *format.Segment) error {
	k.idx = seg.ColumnIndex(k.col.Name)
	k.dict, k.codeIDs = nil, k.codeIDs[:0]
	if k.idx < 0 || k.col.Type != schema.TypeString || seg.Footer.Columns[k.idx].StrKind != format.StrDict {
		return nil
	}
	dict, err := seg.Dict(k.idx)
	if err != nil {
		return err
	}
	k.dict = dict
	if n := dict.Len(); n <= k.maxCodes {
		if cap(k.codeIDs) < n {
			k.codeIDs = make([]uint32, n)
		}
		k.codeIDs = k.codeIDs[:n]
		clear(k.codeIDs)
	}
	return nil
}

// fill sets words[i] to the key word of row rows[i] of block blk and marks
// null rows in masks, which holds maskWords words per row.
func (k *keyColumn) fill(seg *format.Segment, blk int, rows []int32, words, masks []uint64, maskWords int, strs *strInterner) error {
	words = words[:len(rows)]
	if k.idx < 0 {
		clear(words)
		for i := range rows {
			masks[i*maskWords+k.maskWord] |= k.bit
		}
		return nil
	}
	cv, err := seg.Chunk(k.idx, blk)
	if err != nil {
		return err
	}
	switch k.col.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		gatherOffsets(cv, rows, words)
		base := uint64(cv.Base)
		for i := range words {
			words[i] += base
		}
	case schema.TypeFloat64:
		gatherFloatBits(cv, rows, words)
		canonicalizeZeros(words)
	case schema.TypeBool:
		gatherBools(cv, rows, words)
	case schema.TypeString:
		if k.dict != nil {
			gatherOffsets(cv, rows, words)
		}
	}
	valid := format.Words(cv.Valid)
	if valid != nil {
		for i, r := range rows {
			if !isValid(valid, r) {
				words[i] = 0
				masks[i*maskWords+k.maskWord] |= k.bit
			}
		}
	}
	if k.col.Type == schema.TypeString {
		k.internStrings(cv, rows, words, valid, strs)
	}
	return nil
}

// internStrings replaces the dictionary codes in words (or, for a plain
// chunk, fills words) with interned ids, leaving null rows alone.
func (k *keyColumn) internStrings(cv format.ChunkView, rows []int32, words, valid []uint64, strs *strInterner) {
	if k.dict == nil {
		get := format.StringBytesReader(cv, nil)
		for i, r := range rows {
			if valid == nil || isValid(valid, r) {
				words[i] = uint64(strs.intern(get(int(r))))
			}
		}
		return
	}
	base := uint64(cv.Base)
	for i, r := range rows {
		if valid != nil && !isValid(valid, r) {
			continue
		}
		code := base + words[i]
		if len(k.codeIDs) == 0 {
			words[i] = uint64(strs.intern(k.dict.Bytes(int(code))))
			continue
		}
		id := k.codeIDs[code]
		if id == 0 {
			id = strs.intern(k.dict.Bytes(int(code))) + 1
			k.codeIDs[code] = id
		}
		words[i] = uint64(id - 1)
	}
}

// negativeZeroBits is the bit pattern of -0, which compares equal to +0
// and so must not form a group of its own. NaN, the other float whose bits
// disagree with its equality, cannot be stored.
const negativeZeroBits = 1 << 63

func canonicalizeZeros(words []uint64) {
	for i, w := range words {
		if w == negativeZeroBits {
			words[i] = 0
		}
	}
}

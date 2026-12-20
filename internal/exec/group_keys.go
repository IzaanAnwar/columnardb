package exec

import (
	"math"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// groupKey is what a group-by hashes rows by: a column, or a computed
// key, whose expr computes it from columns that are not all hashed too.
// A computed key is named by its expression and typed by its values.
type groupKey struct {
	schema.Column
	expr *batchExpr
}

func columnsOf(keys []groupKey) []schema.Column {
	cols := make([]schema.Column, len(keys))
	for i, k := range keys {
		cols[i] = k.Column
	}
	return cols
}

// keyColumn turns one group-by key of a block into key words that mean
// the same in every segment: the value for integers, timestamps and bools,
// the bits for floats and an interned id for strings. A null row gets word
// zero and its bit set in the row's null mask.
type keyColumn struct {
	col schema.Column
	// expr computes a computed key from the columns at exprCols in the
	// segment, with the scratch sc.
	expr     *batchExpr
	exprCols []int
	sc       *exprScratch
	maskWord int
	bit      uint64
	idx      int
	dict     *format.Dict
	// dictID is dict's index in the worker's interner, and tableDict the
	// dictionary a computed key's codes were last interned from, at
	// tableDictID.
	dictID      uint32
	tableDict   *format.Dict
	tableDictID uint32
	// codeIDs maps the segment's dictionary codes, and a computed key's
	// codes past them (see caseCodes), to interned id + 1, filled as codes
	// are met. Without room in the share, or when a packed
	// key array maps the codes to groups, codes are interned as met.
	codeIDs []uint32
	floats  []float64
}

func newKeyColumns(keys []groupKey) []keyColumn {
	out := make([]keyColumn, len(keys))
	for i, k := range keys {
		out[i] = keyColumn{col: k.Column, expr: k.expr, maskWord: i >> 6, bit: 1 << (uint(i) & 63)}
	}
	return out
}

// enterSegment readies k for seg's blocks, with a code array for its
// dictionary when codes is set and share has room.
func (k *keyColumn) enterSegment(seg *format.Segment, share *segmentShare, strs *strInterner, codes bool) error {
	k.dict, k.tableDict, k.codeIDs = nil, nil, k.codeIDs[:0]
	if k.expr != nil {
		k.exprCols = resize(k.exprCols, len(k.expr.cols))
		for i, c := range k.expr.cols {
			k.exprCols[i] = seg.ColumnIndex(c.Name)
		}
		if k.sc == nil {
			k.sc = exprScratchPool.Get().(*exprScratch)
		}
		// A computed string's code array saves evaluating it per row as
		// well as interning, which pays for a dictionary of any size.
		if c, lits := k.expr.codeSource(); c >= 0 && k.exprCols[c] >= 0 {
			n := int(seg.Footer.Columns[k.exprCols[c]].DictLen) + lits
			if codes && seg.Footer.Columns[k.exprCols[c]].StrKind == format.StrDict && share.take(4*n) {
				k.useCodeIDs(n)
			}
		}
		return nil
	}
	k.idx = seg.ColumnIndex(k.col.Name)
	if k.idx < 0 || k.col.Type != schema.TypeString || seg.Footer.Columns[k.idx].StrKind != format.StrDict {
		return nil
	}
	dict, err := seg.Dict(k.idx)
	if err != nil {
		return err
	}
	k.dict, k.dictID = dict, strs.addDict(dict)
	if n := dict.Len(); codes && share.takeCodes(n) {
		k.useCodeIDs(n)
	}
	return nil
}

// useCodeIDs gives the segment's n codes an empty code array.
func (k *keyColumn) useCodeIDs(n int) {
	if cap(k.codeIDs) < n {
		k.codeIDs = make([]uint32, n)
	}
	k.codeIDs = k.codeIDs[:n]
	clear(k.codeIDs)
}

// fill sets words[i] to the key word of row rows[i] of block blk and marks
// null rows in masks, which holds maskWords words per row.
func (k *keyColumn) fill(seg *format.Segment, blk int, rows []int32, words, masks []uint64, maskWords int, strs *strInterner) error {
	words = words[:len(rows)]
	if k.expr != nil {
		return k.fillComputed(seg, blk, rows, words, masks, maskWords, strs)
	}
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
		k.floats = gatherFloatBits(cv, rows, words, k.floats)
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
			words[i] = uint64(strs.internCode(k.dictID, int(code)))
			continue
		}
		id := k.codeIDs[code]
		if id == 0 {
			id = strs.internCode(k.dictID, int(code)) + 1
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

// values evaluates a computed key at rows of block blk, and returns the
// rows whose value is not null, or nil for all of them. A key that is
// null throughout has no values.
func (k *keyColumn) values(seg *format.Segment, blk int, rows []int32) (batchValues, bitset.Bits, error) {
	if k.expr.isNull {
		return batchValues{}, nil, nil
	}
	v, err := k.expr.evalRows(seg, blk, k.exprCols, rows, k.sc)
	return v, v.valid, err
}

func (k *keyColumn) fillComputed(seg *format.Segment, blk int, rows []int32, words, masks []uint64, maskWords int, strs *strInterner) error {
	v, valid, err := k.values(seg, blk, rows)
	if err != nil {
		return err
	}
	switch {
	case k.expr.isNull:
		clear(words)
		for i := range words {
			masks[i*maskWords+k.maskWord] |= k.bit
		}
		return nil
	case v.floats != nil:
		for i, x := range v.floats {
			words[i] = math.Float64bits(x)
			if x != x {
				words[i] = canonicalNaNBits
			}
		}
		canonicalizeZeros(words)
	case k.col.Type == schema.TypeString:
		k.internComputed(v, valid, words, strs)
	default:
		for i, x := range v.ints {
			words[i] = uint64(x)
		}
	}
	if valid != nil {
		for i := range words {
			if !valid.Get(i) {
				words[i] = 0
				masks[i*maskWords+k.maskWord] |= k.bit
			}
		}
	}
	return nil
}

// internComputed sets words to the interned ids of the strings of v, but
// for null rows.
func (k *keyColumn) internComputed(v batchValues, valid bitset.Bits, words []uint64, strs *strInterner) {
	if v.table == nil {
		for i, s := range v.strs {
			if valid == nil || valid.Get(i) {
				words[i] = uint64(strs.intern(s))
			}
		}
		return
	}
	if d := v.table.dict; d != nil && d != k.tableDict {
		k.tableDict, k.tableDictID = d, strs.addDict(d)
	}
	for i, code := range v.ints {
		switch {
		case valid != nil && !valid.Get(i):
		case len(k.codeIDs) == 0:
			words[i] = uint64(k.internTableCode(v.table, code, strs))
		default:
			id := k.codeIDs[code]
			if id == 0 {
				id = k.internTableCode(v.table, code, strs) + 1
				k.codeIDs[code] = id
			}
			words[i] = uint64(id - 1)
		}
	}
}

// internTableCode interns code of table, by reference when it is a
// dictionary's entry: a rewritten string lives in scratch and is copied.
func (k *keyColumn) internTableCode(t *codeTable, code int64, strs *strInterner) uint32 {
	if t.isEntry(code) {
		return strs.internCode(k.tableDictID, int(code))
	}
	return strs.intern(t.bytes(code))
}

// release returns a computed key's scratch to the pool.
func (k *keyColumn) release() {
	if k.sc != nil {
		putScratch(k.sc)
		k.sc = nil
	}
}

// canonicalNaNBits is the one NaN of computed float keys: 0/0 and the
// like give NaNs of several bit patterns, which SQL groups as one value.
var canonicalNaNBits = math.Float64bits(math.NaN())

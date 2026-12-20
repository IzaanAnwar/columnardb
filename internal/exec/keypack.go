package exec

import (
	"math"
	"math/bits"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// keyLayout packs a row's group key into one word: per column a
// dictionary code, an integer's offset from a known minimum or a bool,
// each plus one so that 0 means null, at its own bit offset. A key space
// of a few bits then indexes an array directly, with no hashing.
//
// A computed key whose values are all its base plus multiples of a step,
// as date_trunc's are, packs its offset divided by the step.
type keyLayout struct {
	shifts []uint
	widths []uint
	bases  []int64
	// steps is nil while every field steps by one.
	steps     []step
	totalBits uint
}

// step divides the exact multiples of n: a shift by its trailing zeros,
// then a product with the inverse of its odd part modulo 2^64.
type step struct {
	n, inv uint64
	shift  uint
}

func newStep(n uint64) step {
	shift := uint(bits.TrailingZeros64(n))
	odd := n >> shift
	inv := odd
	for range 5 {
		inv *= 2 - odd*inv
	}
	return step{n: n, inv: inv, shift: shift}
}

func (s step) div(x uint64) uint64 { return x >> s.shift * s.inv }

// add appends a column, whose values step by n, and reports whether the
// layout still fits maxBits.
func (l *keyLayout) add(width uint, base int64, n uint64, maxBits uint) bool {
	if n != 1 && l.steps == nil {
		l.steps = make([]step, len(l.bases), len(l.bases)+1)
		for i := range l.steps {
			l.steps[i] = unitStep
		}
	}
	if l.steps != nil {
		l.steps = append(l.steps, newStep(n))
	}
	l.shifts = append(l.shifts, l.totalBits)
	l.widths = append(l.widths, width)
	l.bases = append(l.bases, base)
	l.totalBits += width
	return l.totalBits <= maxBits
}

var unitStep = newStep(1)

func (l *keyLayout) stepOf(c int) step {
	if l.steps == nil {
		return unitStep
	}
	return l.steps[c]
}

// keyPacker applies a layout to the blocks of one segment.
type keyPacker struct {
	*keyLayout
	seg  *format.Segment
	keys []keyColumn
	// cols holds each column key's column in the segment, and -1 for a
	// computed key.
	cols []int
}

// newKeyPacker lays out the key from one segment's statistics, so that it
// is valid in that segment only. It returns nil when the key does not fit
// in maxBits or has a column that cannot be packed (floats, strings
// without dictionary).
func newKeyPacker(seg *format.Segment, keys []keyColumn, maxBits uint) *keyPacker {
	l := &keyLayout{}
	for _, k := range keys {
		var width uint
		var base int64
		n := uint64(1)
		var ok bool
		switch {
		case k.expr != nil && k.col.Type == schema.TypeString:
			width, base, ok = computedCodeWidth(seg, k.expr)
		case k.expr != nil:
			width, base, n, ok = computedWidth(k.expr, []*format.Segment{seg})
		default:
			width, base, ok = packedWidth(seg, seg.ColumnIndex(k.col.Name), k.col.Type)
		}
		if !ok || !l.add(width, base, n, maxBits) {
			return nil
		}
	}
	return l.packer(seg, keys)
}

func (l *keyLayout) packer(seg *format.Segment, keys []keyColumn) *keyPacker {
	p := &keyPacker{keyLayout: l, seg: seg, keys: keys, cols: make([]int, len(keys))}
	for i, k := range keys {
		p.cols[i] = -1
		if k.expr == nil {
			p.cols[i] = seg.ColumnIndex(k.col.Name)
		}
	}
	return p
}

// computedCodeWidth lays out a computed string whose values are codes of
// a column's dictionary as that column, by code: rows of one code have
// one value, though rows of several codes may share one. Constants take
// codes past the dictionary's, and need it: without the column, they are
// not codes.
func computedCodeWidth(seg *format.Segment, e *batchExpr) (width uint, base int64, ok bool) {
	c, lits := e.codeSource()
	if c < 0 {
		return 0, 0, false
	}
	col := seg.ColumnIndex(e.cols[c].Name)
	if lits == 0 {
		return packedWidth(seg, col, schema.TypeString)
	}
	if col < 0 || seg.Footer.Columns[col].StrKind != format.StrDict {
		return 0, 0, false
	}
	return uint(bits.Len64(uint64(seg.Footer.Columns[col].DictLen) + uint64(lits))), 0, true
}

func packedWidth(seg *format.Segment, col int, t schema.ColumnType) (width uint, base int64, ok bool) {
	if col < 0 {
		return 1, 0, true
	}
	c := &seg.Footer.Columns[col]
	switch t {
	case schema.TypeBool:
		return 2, 0, true
	case schema.TypeString:
		if c.StrKind != format.StrDict {
			return 0, 0, false
		}
		return uint(bits.Len64(uint64(c.DictLen))), 0, true
	case schema.TypeInt64, schema.TypeTimestamp:
		if !c.HasStats {
			return 1, 0, true
		}
		return intWidth(int64(c.Min), int64(c.Max))
	}
	return 0, 0, false
}

func intWidth(lo, hi int64) (width uint, base int64, ok bool) {
	span := uint64(hi) - uint64(lo)
	if span >= math.MaxUint32 {
		return 0, 0, false
	}
	return uint(bits.Len64(span + 1)), lo, true
}

// newGlobalLayout lays out a key of integers, timestamps and bools from
// the statistics of every segment, so that a packed key means the same in
// all of them and one array can serve as the whole group table. It
// returns nil when the key has another type or packs into more than
// maxBits.
func newGlobalLayout(segs []*format.Segment, keys []groupKey, maxBits uint) *keyLayout {
	l := &keyLayout{}
	for _, k := range keys {
		var width uint
		var base int64
		n := uint64(1)
		var ok bool
		if k.expr != nil {
			width, base, n, ok = computedWidth(k.expr, segs)
		} else {
			width, base, ok = globalWidth(segs, k.Column)
		}
		if !ok || !l.add(width, base, n, maxBits) {
			return nil
		}
	}
	return l
}

func globalWidth(segs []*format.Segment, k schema.Column) (width uint, base int64, ok bool) {
	switch k.Type {
	case schema.TypeBool:
		return 2, 0, true
	case schema.TypeInt64, schema.TypeTimestamp:
	default:
		return 0, 0, false
	}
	var lo, hi int64
	hasStats := false
	for _, seg := range segs {
		col := seg.ColumnIndex(k.Name)
		if col < 0 || !seg.Footer.Columns[col].HasStats {
			continue
		}
		c := &seg.Footer.Columns[col]
		if !hasStats {
			lo, hi, hasStats = int64(c.Min), int64(c.Max), true
			continue
		}
		lo, hi = min(lo, int64(c.Min)), max(hi, int64(c.Max))
	}
	if !hasStats {
		return 1, 0, true
	}
	return intWidth(lo, hi)
}

// fill sets dst[i] to the packed key of row rows[i] of block blk, less
// the returned bias; tmp is scratch of at least len(rows) words.
func (p *keyPacker) fill(blk int, rows []int32, dst, tmp []uint64) (bias uint64, err error) {
	dst = dst[:len(rows)]
	if bias, ok, err := p.fillSingle(blk, rows, dst); ok || err != nil {
		return bias, err
	}
	clear(dst)
	for i, col := range p.cols {
		if p.keys[i].expr != nil {
			if err := p.packComputed(i, blk, rows, dst); err != nil {
				return 0, err
			}
			continue
		}
		if col < 0 {
			continue
		}
		cv, err := p.seg.Chunk(col, blk)
		if err != nil {
			return 0, err
		}
		var delta uint64
		if p.keys[i].col.Type == schema.TypeBool {
			gatherBools(cv, rows, tmp)
			delta = 1
		} else {
			gatherOffsets(cv, rows, tmp)
			delta = uint64(cv.Base-p.bases[i]) + 1
		}
		packColumn(dst, tmp[:len(dst)], rows, format.Words(cv.Valid), delta, p.shifts[i])
	}
	return 0, nil
}

// fillSingle serves a key of one integer or dictionary column without
// nulls: its offsets are the packed keys less a constant bias, so they
// need no pass beyond the gather.
func (p *keyPacker) fillSingle(blk int, rows []int32, dst []uint64) (bias uint64, ok bool, err error) {
	if len(p.cols) != 1 || p.cols[0] < 0 || p.keys[0].col.Type == schema.TypeBool {
		return 0, false, nil
	}
	col := p.cols[0]
	if p.seg.Footer.Columns[col].Chunks[blk].Nulls != 0 {
		return 0, false, nil
	}
	cv, err := p.seg.Chunk(col, blk)
	if err != nil {
		return 0, false, err
	}
	gatherOffsets(cv, rows, dst)
	return uint64(cv.Base-p.bases[0]) + 1, true, nil
}

// packComputed ORs computed key i's packed field into dst: its value's
// offset from the layout's base in steps, plus one, or zero for a null.
func (p *keyPacker) packComputed(i, blk int, rows []int32, dst []uint64) error {
	v, valid, err := p.keys[i].values(p.seg, blk, rows)
	if err != nil {
		return err
	}
	base, shift, st := p.bases[i], p.shifts[i], p.stepOf(i)
	for j, x := range v.ints {
		if valid == nil || valid.Get(j) {
			dst[j] |= (st.div(uint64(x-base)) + 1) << shift
		}
	}
	return nil
}

// packColumn ORs one column's packed field, offset plus delta shifted
// into place, into dst; a null row's field stays zero.
func packColumn(dst, offs []uint64, rows []int32, valid []uint64, delta uint64, shift uint) {
	if valid == nil {
		for j, o := range offs {
			dst[j] |= (o + delta) << shift
		}
		return
	}
	for j, r := range rows {
		if isValid(valid, r) {
			dst[j] |= (offs[j] + delta) << shift
		}
	}
}

// decode sets key to the key words and null mask words (see keyColumn) of
// packed key pk of a global layout, which holds no strings or floats.
func (l *keyLayout) decode(pk uint64, keys []keyColumn, key []uint64) {
	clear(key)
	for c := range keys {
		comp := pk >> l.shifts[c] & (1<<l.widths[c] - 1)
		switch {
		case comp == 0:
			key[len(keys)+c>>6] |= 1 << (uint(c) & 63)
		case keys[c].col.Type == schema.TypeBool:
			key[c] = comp - 1
		default:
			key[c] = uint64(l.bases[c]) + (comp-1)*l.stepOf(c).n
		}
	}
}

package columnardb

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
type keyLayout struct {
	shifts    []uint
	widths    []uint
	bases     []int64
	totalBits uint
}

// add appends a column and reports whether the layout still fits maxBits.
func (l *keyLayout) add(width uint, base int64, maxBits uint) bool {
	l.shifts = append(l.shifts, l.totalBits)
	l.widths = append(l.widths, width)
	l.bases = append(l.bases, base)
	l.totalBits += width
	return l.totalBits <= maxBits
}

// keyPacker applies a layout to the blocks of one segment.
type keyPacker struct {
	*keyLayout
	seg  *format.Segment
	keys []schema.Column
	cols []int
}

// newKeyPacker lays out the key from one segment's statistics, so that it
// is valid in that segment only. It returns nil when the key does not fit
// in maxBits or has a column that cannot be packed (floats, strings
// without dictionary).
func newKeyPacker(seg *format.Segment, keys []schema.Column, maxBits uint) *keyPacker {
	l := &keyLayout{}
	for _, k := range keys {
		width, base, ok := packedWidth(seg, seg.ColumnIndex(k.Name), k.Type)
		if !ok || !l.add(width, base, maxBits) {
			return nil
		}
	}
	return l.packer(seg, keys)
}

func (l *keyLayout) packer(seg *format.Segment, keys []schema.Column) *keyPacker {
	p := &keyPacker{keyLayout: l, seg: seg, keys: keys, cols: make([]int, len(keys))}
	for i, k := range keys {
		p.cols[i] = seg.ColumnIndex(k.Name)
	}
	return p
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
func newGlobalLayout(segs []*format.Segment, keys []schema.Column, maxBits uint) *keyLayout {
	l := &keyLayout{}
	for _, k := range keys {
		width, base, ok := globalWidth(segs, k)
		if !ok || !l.add(width, base, maxBits) {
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

// fill sets dst[i] to the packed key of row rows[i] of block blk; tmp is
// scratch of at least len(rows) words.
func (p *keyPacker) fill(blk int, rows []int32, dst, tmp []uint64) error {
	dst = dst[:len(rows)]
	clear(dst)
	for i, col := range p.cols {
		if col < 0 {
			continue
		}
		cv, err := p.seg.Chunk(col, blk)
		if err != nil {
			return err
		}
		var delta uint64
		if p.keys[i].Type == schema.TypeBool {
			gatherBools(cv, rows, tmp)
			delta = 1
		} else {
			gatherOffsets(cv, rows, tmp)
			delta = uint64(cv.Base-p.bases[i]) + 1
		}
		shift := p.shifts[i]
		valid := format.Words(cv.Valid)
		if valid == nil {
			for j := range dst {
				dst[j] |= (tmp[j] + delta) << shift
			}
			continue
		}
		for j, r := range rows {
			if isValid(valid, r) {
				dst[j] |= (tmp[j] + delta) << shift
			}
		}
	}
	return nil
}

// decode sets key to the key words and null mask words (see keyColumn) of
// packed key pk of a global layout, which holds no strings or floats.
func (l *keyLayout) decode(pk uint64, cols []schema.Column, key []uint64) {
	clear(key)
	for c, col := range cols {
		comp := pk >> l.shifts[c] & (1<<l.widths[c] - 1)
		switch {
		case comp == 0:
			key[len(cols)+c>>6] |= 1 << (uint(c) & 63)
		case col.Type == schema.TypeBool:
			key[c] = comp - 1
		default:
			key[c] = uint64(l.bases[c]) + comp - 1
		}
	}
}

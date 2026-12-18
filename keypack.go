package columnardb

import (
	"math"
	"math/bits"

	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// keyPacker packs a row's group key into a uint64 within one segment: a
// dictionary code, an integer's offset from the segment minimum or a bool
// per column, each shifted by one so that 0 means null. Hashing one word
// is far cheaper than hashing encoded values.
type keyPacker struct {
	seg       *format.Segment
	keys      []schema.Column
	cols      []int
	shifts    []uint
	bases     []int64
	totalBits uint
}

// newKeyPacker returns nil when the key does not fit in 64 bits or has a
// column type that cannot be packed (floats, strings without dictionary).
func newKeyPacker(seg *format.Segment, keys []schema.Column) (*keyPacker, error) {
	p := &keyPacker{seg: seg, keys: keys}
	for _, k := range keys {
		col := seg.ColumnIndex(k.Name)
		width, base, ok := packedWidth(seg, col, k.Type)
		if !ok {
			return nil, nil
		}
		p.cols = append(p.cols, col)
		p.shifts = append(p.shifts, p.totalBits)
		p.bases = append(p.bases, base)
		p.totalBits += width
		if p.totalBits > 64 {
			return nil, nil
		}
	}
	return p, nil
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
		span := uint64(c.Max) - uint64(c.Min)
		if span >= math.MaxUint32 {
			return 0, 0, false
		}
		return uint(bits.Len64(span + 1)), int64(c.Min), true
	}
	return 0, 0, false
}

// readers returns, per key column, a function giving the packed component
// of a row of block blk.
func (p *keyPacker) readers(blk int) ([]func(int) int64, error) {
	out := make([]func(int) int64, len(p.cols))
	for i, col := range p.cols {
		if col < 0 {
			out[i] = func(int) int64 { return 0 }
			continue
		}
		cv, err := p.seg.Chunk(col, blk)
		if err != nil {
			return nil, err
		}
		valid := format.Words(cv.Valid)
		var get func(int) int64
		if p.keys[i].Type == schema.TypeBool {
			b := format.BoolReader(cv)
			get = func(r int) int64 {
				if b(r) {
					return 1
				}
				return 0
			}
		} else {
			get = format.IntReader(cv)
		}
		base := p.bases[i]
		out[i] = func(r int) int64 {
			if valid != nil && valid[r>>6]&(1<<(uint(r)&63)) == 0 {
				return 0
			}
			return get(r) - base + 1
		}
	}
	return out, nil
}

func (p *keyPacker) pack(readers []func(int) int64, row int) uint64 {
	var k uint64
	for i, r := range readers {
		k |= uint64(r(row)) << p.shifts[i]
	}
	return k
}

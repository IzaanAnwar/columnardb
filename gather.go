package columnardb

import (
	"math"
	"math/bits"

	"github.com/IzaanAnwar/columnardb/internal/format"
)

// selectedRows lists the rows of a block of n rows that sel selects (nil
// selects all of them).
func selectedRows(sel []uint64, n int, dst []int32) []int32 {
	dst = dst[:0]
	if sel == nil {
		for i := range n {
			dst = append(dst, int32(i))
		}
		return dst
	}
	for wi, w := range sel {
		base := int32(wi << 6)
		for w != 0 {
			dst = append(dst, base+int32(bits.TrailingZeros64(w)))
			w &= w - 1
		}
	}
	return dst
}

// gatherOffsets sets dst[i] to the frame-of-reference offset of row
// rows[i] of an integer or dictionary-code chunk: the value is cv.Base
// plus the offset. A constant chunk has offset zero everywhere.
func gatherOffsets(cv format.ChunkView, rows []int32, dst []uint64) {
	if cv.Enc == format.EncConst {
		clear(dst[:len(rows)])
		return
	}
	switch cv.Width {
	case 1:
		gatherWidth(format.View[uint8](cv.Data), rows, dst)
	case 2:
		gatherWidth(format.View[uint16](cv.Data), rows, dst)
	case 4:
		gatherWidth(format.View[uint32](cv.Data), rows, dst)
	default:
		gatherWidth(format.View[uint64](cv.Data), rows, dst)
	}
}

func gatherWidth[T format.Unsigned](d []T, rows []int32, dst []uint64) {
	dst = dst[:len(rows)]
	for i, r := range rows {
		dst[i] = uint64(d[r])
	}
}

// gatherBools sets dst[i] to 1 or 0 as row rows[i] of a bool chunk is
// true or false.
func gatherBools(cv format.ChunkView, rows []int32, dst []uint64) {
	dst = dst[:len(rows)]
	if cv.Enc == format.EncConst {
		for i := range dst {
			dst[i] = uint64(cv.Base)
		}
		return
	}
	w := format.Words(cv.Data)
	for i, r := range rows {
		dst[i] = w[r>>6] >> (uint(r) & 63) & 1
	}
}

// gatherFloatBits sets dst[i] to the bits of row rows[i] of a float chunk.
func gatherFloatBits(cv format.ChunkView, rows []int32, dst []uint64) {
	dst = dst[:len(rows)]
	if cv.Enc == format.EncConst {
		for i := range dst {
			dst[i] = uint64(cv.Base)
		}
		return
	}
	d := format.View[uint64](cv.Data)
	for i, r := range rows {
		dst[i] = d[r]
	}
}

// gatherFloats sets dst[i] to row rows[i] of a float chunk.
func gatherFloats(cv format.ChunkView, rows []int32, dst []float64) {
	dst = dst[:len(rows)]
	if cv.Enc == format.EncConst {
		x := math.Float64frombits(uint64(cv.Base))
		for i := range dst {
			dst[i] = x
		}
		return
	}
	d := format.View[float64](cv.Data)
	for i, r := range rows {
		dst[i] = d[r]
	}
}

func isValid(valid []uint64, r int32) bool {
	return valid[r>>6]&(1<<(uint(r)&63)) != 0
}

// keepValid copies to dstRows and dstGids the rows, with their group ids,
// that are not null in valid. With no nulls it returns the inputs.
func keepValid(valid []uint64, rows []int32, gids []uint32, dstRows []int32, dstGids []uint32) ([]int32, []uint32) {
	if valid == nil {
		return rows, gids
	}
	dstRows, dstGids = dstRows[:0], dstGids[:0]
	for i, r := range rows {
		if isValid(valid, r) {
			dstRows = append(dstRows, r)
			dstGids = append(dstGids, gids[i])
		}
	}
	return dstRows, dstGids
}

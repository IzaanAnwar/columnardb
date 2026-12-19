package columnardb

import (
	"math/bits"
	"sync"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
)

// updateDecimals aggregates a decimal chunk. Its sum must be bit-identical
// to the same values stored plain, so the selected values are decoded into
// place and summed by the plain path's kernel in the plain path's order:
// any shortcut through the integers rounds differently on ties.
func updateDecimals(acc *accumulator, cv format.ChunkView, rows int, eff bitset.Bits, needsSum bool) {
	if needsSum {
		buf := decodedPool.Get().(*[]float64)
		if cap(*buf) < rows {
			*buf = make([]float64, rows)
		}
		d := (*buf)[:rows]
		decodeSelected(cv, d, eff)
		sum, _ := kernel.SumFloatSelected(d, eff)
		acc.fsum.Merge(sum)
		decodedPool.Put(buf)
		return
	}
	if eff == nil {
		acc.mergeFloatRange(cv.MinFloat(), cv.MaxFloat())
		return
	}
	lo, hi := minMaxOffsets(cv, rows, eff)
	acc.mergeFloatRange(format.DecimalValue(cv.Chunk, lo), format.DecimalValue(cv.Chunk, hi))
}

var decodedPool = sync.Pool{New: func() any { return new([]float64) }}

// decodeSelected decodes the rows of eff (every row when nil) into d at
// their own positions; other positions are left as they are.
func decodeSelected(cv format.ChunkView, d []float64, eff bitset.Bits) {
	p := format.DecimalScale(cv.Exp)
	switch cv.Width {
	case 1:
		decodeSelectedOf(format.View[uint8](cv.Data)[:len(d)], cv.Base, p, d, eff)
	case 2:
		decodeSelectedOf(format.View[uint16](cv.Data)[:len(d)], cv.Base, p, d, eff)
	default:
		decodeSelectedOf(format.View[uint32](cv.Data)[:len(d)], cv.Base, p, d, eff)
	}
}

func decodeSelectedOf[T format.Unsigned](src []T, base int64, p float64, d []float64, eff bitset.Bits) {
	if eff == nil {
		for i, o := range src {
			d[i] = float64(base+int64(o)) / p
		}
		return
	}
	for wi, w := range eff {
		at := wi << 6
		for ; w != 0; w &= w - 1 {
			i := at + bits.TrailingZeros64(w)
			d[i] = float64(base+int64(src[i])) / p
		}
	}
}

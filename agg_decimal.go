package columnardb

import (
	"math"
	"math/bits"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
)

// updateDecimals aggregates a decimal chunk. The sum is the decoded
// floats' sum, as for any other float block: when every value is selected
// it comes from the integers and the footer's remainder, otherwise from
// the decoded values.
func updateDecimals(acc *accumulator, cv format.ChunkView, rows int, eff bitset.Bits, cnt int64, needsSum bool) {
	if needsSum && cnt == int64(cv.Rows)-int64(cv.Nulls) {
		sum := sumOffsets(cv, rows, eff)
		sum.AddMul(cv.Base, uint64(cnt))
		p := format.DecimalScale(cv.Exp)
		s := divideExact(sum, p)
		s.Add(-cv.RemHi / p)
		s.Add(-cv.RemLo / p)
		acc.fsum.Merge(s)
		return
	}
	if needsSum {
		acc.fsum.Merge(sumDecoded(cv, eff))
		return
	}
	if eff == nil {
		acc.mergeFloatRange(cv.MinFloat(), cv.MaxFloat())
		return
	}
	lo, hi := minMaxOffsets(cv, rows, eff)
	acc.mergeFloatRange(format.DecimalValue(cv.Chunk, lo), format.DecimalValue(cv.Chunk, hi))
}

// divideExact returns s/p as an unevaluated sum Hi+Lo good to about 106
// bits, so a block's exact sum enters the compensated float sum without a
// rounding error of its own.
func divideExact(s kernel.Int128, p float64) kernel.Float2 {
	// s = h*2^32 + l. Both halves convert exactly while |s| < 2^85, far
	// above any block sum, and Float2 adds them without loss.
	h := s.Hi<<32 | int64(s.Lo>>32)
	l := s.Lo & (1<<32 - 1)
	var n kernel.Float2
	n.Add(float64(h) * (1 << 32))
	n.Add(float64(l))
	q := n.Hi / p
	// The remainder of a correctly rounded division is exactly
	// representable, and FMA computes it with no intermediate rounding.
	r := math.FMA(-q, p, n.Hi)
	return kernel.Float2{Hi: q, Lo: (r + n.Lo) / p}
}

func sumDecoded(cv format.ChunkView, eff bitset.Bits) kernel.Float2 {
	p := format.DecimalScale(cv.Exp)
	switch cv.Width {
	case 1:
		return sumDecodedOf(format.View[uint8](cv.Data), cv.Base, p, eff)
	case 2:
		return sumDecodedOf(format.View[uint16](cv.Data), cv.Base, p, eff)
	}
	return sumDecodedOf(format.View[uint32](cv.Data), cv.Base, p, eff)
}

func sumDecodedOf[T format.Unsigned](d []T, base int64, p float64, eff bitset.Bits) kernel.Float2 {
	var buf [1024]float64
	var sum kernel.Float2
	n := 0
	for wi, w := range eff {
		if n > len(buf)-64 {
			s, _ := kernel.SumFloatSelected(buf[:n], nil)
			sum.Merge(s)
			n = 0
		}
		at := d[wi<<6:]
		for ; w != 0; w &= w - 1 {
			buf[n] = float64(base+int64(at[bits.TrailingZeros64(w)])) / p
			n++
		}
	}
	s, _ := kernel.SumFloatSelected(buf[:n], nil)
	sum.Merge(s)
	return sum
}

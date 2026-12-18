package columnardb

import (
	"math"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
)

// updateDecimals aggregates a decimal chunk on its integers: the block's
// sum is exact, and only the final division by 10^e rounds.
func updateDecimals(acc *accumulator, cv format.ChunkView, rows int, eff bitset.Bits, cnt int64, needsSum bool) {
	if needsSum {
		sum := sumOffsets(cv, rows, eff)
		sum.AddMul(cv.Base, uint64(cnt))
		acc.fsum.Merge(divideExact(sum, format.DecimalScale(cv.Exp)))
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

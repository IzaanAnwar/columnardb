package kernel

import (
	"math/bits"
	"unsafe"

	"github.com/IzaanAnwar/columnardb/internal/format"
)

// The kernels below work on run-length encoded offsets: run j holds
// vals[j] on the rows from ends[j-1]+1 (0 for the first run) through
// ends[j]. Each decides once per run what the plain kernels decide once
// per row, and touches the selection one word at a time, not one bit.

// RangeRuns sets bit i of out when row i's offset lies in [lo, lo+span],
// and clears the rest of out.
func RangeRuns[T format.Unsigned](vals []T, ends []uint16, lo, span T, out []uint64) {
	clear(out)
	from, open := 0, -1
	for j, e := range ends {
		if vals[j]-lo <= span {
			if open < 0 {
				open = from
			}
		} else if open >= 0 {
			setBits(out, open, from)
			open = -1
		}
		from = int(e) + 1
	}
	if open >= 0 {
		setBits(out, open, from)
	}
}

// InCodesRuns sets bit i of out when codes[base+offset] is set for row
// i's offset, and clears the rest of out.
func InCodesRuns[T format.Unsigned](vals []T, ends []uint16, base int64, codes, out []uint64) {
	clear(out)
	from, open := 0, -1
	for j, e := range ends {
		c := uint64(base) + uint64(vals[j])
		if codes[c>>6]>>(c&63)&1 != 0 {
			if open < 0 {
				open = from
			}
		} else if open >= 0 {
			setBits(out, open, from)
			open = -1
		}
		from = int(e) + 1
	}
	if open >= 0 {
		setBits(out, open, from)
	}
}

// SumRunsSelected returns the sum of the offsets at selected rows, and how
// many rows were selected. sel nil selects every row.
func SumRunsSelected[T format.Unsigned](vals []T, ends []uint16, sel []uint64) (sum Int128, count uint64) {
	var zero T
	wide := unsafe.Sizeof(zero) == 8
	// Below 8 bytes a run adds less than 2^48 and a block less than 2^48
	// in all, so one uint64 holds the block's sum.
	var acc uint64
	from := 0
	for j, e := range ends {
		to := int(e) + 1
		n := uint64(to - from)
		if sel != nil {
			n = countBits(sel, from, to)
		}
		count += n
		if wide {
			hi, lo := bits.Mul64(uint64(vals[j]), n)
			sum.Merge(Int128{Hi: int64(hi), Lo: lo})
		} else {
			acc += uint64(vals[j]) * n
		}
		from = to
	}
	sum.AddUnsigned(acc)
	return sum, count
}

// MinMaxRunsSelected returns the smallest and largest offsets at selected
// rows. sel nil selects every row.
func MinMaxRunsSelected[T format.Unsigned](vals []T, ends []uint16, sel []uint64) (lo, hi T, ok bool) {
	from := 0
	for j, e := range ends {
		to := int(e) + 1
		if sel == nil || countBits(sel, from, to) != 0 {
			x := vals[j]
			if !ok {
				lo, hi, ok = x, x, true
			} else {
				lo, hi = min(lo, x), max(hi, x)
			}
		}
		from = to
	}
	return lo, hi, ok
}

// setBits sets bits [from, to) of out; from < to.
func setBits(out []uint64, from, to int) {
	fw, lw := from>>6, (to-1)>>6
	first := ^uint64(0) << (uint(from) & 63)
	last := ^uint64(0) >> (63 - uint(to-1)&63)
	if fw == lw {
		out[fw] |= first & last
		return
	}
	out[fw] |= first
	for w := fw + 1; w < lw; w++ {
		out[w] = ^uint64(0)
	}
	out[lw] |= last
}

// countBits counts the set bits [from, to) of sel; from < to.
func countBits(sel []uint64, from, to int) uint64 {
	fw, lw := from>>6, (to-1)>>6
	first := ^uint64(0) << (uint(from) & 63)
	last := ^uint64(0) >> (63 - uint(to-1)&63)
	if fw == lw {
		return uint64(bits.OnesCount64(sel[fw] & first & last))
	}
	n := bits.OnesCount64(sel[fw]&first) + bits.OnesCount64(sel[lw]&last)
	for _, w := range sel[fw+1 : lw] {
		n += bits.OnesCount64(w)
	}
	return uint64(n)
}

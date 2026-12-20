package exec

import (
	"math/bits"
	"sort"
	"unsafe"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
)

// Readers of an EncIntDict chunk. Its dictionary ascends, so a filter
// turns its bounds or set into codes once per block and runs the plain
// kernel on the codes; min and max read codes too. Sums and gathers look
// each code up.

// rangeIntDict sets the rows whose offset lies in [dlo, dlo+span].
func rangeIntDict(cv format.ChunkView, dlo, span uint64, out bitset.Bits) {
	from, to := dictSearch(cv, dlo, false), dictSearch(cv, dlo+span, true)
	if from == to {
		out.Reset()
		return
	}
	rangeCodes(cv, uint32(from), uint32(to-from-1), out)
}

func rangeCodes(cv format.ChunkView, lo, span uint32, out bitset.Bits) {
	switch cv.CodeWidth() {
	case 1:
		kernel.Range(format.View[uint8](cv.Data), uint8(lo), uint8(span), out)
	case 2:
		kernel.Range(format.View[uint16](cv.Data), uint16(lo), uint16(span), out)
	default:
		kernel.Range(format.View[uint32](cv.Data), lo, span, out)
	}
}

// dictSearch returns the first code whose offset is at least x (above x
// when isAbove), or the dictionary's length.
func dictSearch(cv format.ChunkView, x uint64, isAbove bool) int {
	switch cv.Width {
	case 1:
		return searchOffsets(format.View[uint8](cv.Aux), x, isAbove)
	case 2:
		return searchOffsets(format.View[uint16](cv.Aux), x, isAbove)
	case 4:
		return searchOffsets(format.View[uint32](cv.Aux), x, isAbove)
	default:
		return searchOffsets(format.View[uint64](cv.Aux), x, isAbove)
	}
}

func searchOffsets[V format.Unsigned](dict []V, x uint64, isAbove bool) int {
	if isAbove {
		return sort.Search(len(dict), func(j int) bool { return uint64(dict[j]) > x })
	}
	return sort.Search(len(dict), func(j int) bool { return uint64(dict[j]) >= x })
}

// dictOffset returns the offset code c stands for.
func dictOffset(cv format.ChunkView, c uint64) uint64 {
	switch cv.Width {
	case 1:
		return uint64(format.View[uint8](cv.Aux)[c])
	case 2:
		return uint64(format.View[uint16](cv.Aux)[c])
	case 4:
		return uint64(format.View[uint32](cv.Aux)[c])
	default:
		return format.View[uint64](cv.Aux)[c]
	}
}

// inCodesIntDict sets the rows whose offset x has codes[base+x] set.
func inCodesIntDict(cv format.ChunkView, base int64, codes, out bitset.Bits) {
	in := bitset.New(cv.IntDictLen())
	switch cv.Width {
	case 1:
		markCodes(format.View[uint8](cv.Aux), base, codes, in)
	case 2:
		markCodes(format.View[uint16](cv.Aux), base, codes, in)
	case 4:
		markCodes(format.View[uint32](cv.Aux), base, codes, in)
	default:
		markCodes(format.View[uint64](cv.Aux), base, codes, in)
	}
	inBlockCodes(cv, in, out)
}

// markCodes sets bit j of in when codes[base+dict[j]] is set.
func markCodes[V format.Unsigned](dict []V, base int64, codes, in bitset.Bits) {
	for j, x := range dict {
		c := uint64(base) + uint64(x)
		in[j>>6] |= (codes[c>>6] >> (c & 63) & 1) << (uint(j) & 63)
	}
}

// matchIntSetDict sets the rows whose value is in set, which is sorted
// and within the chunk's statistics.
func matchIntSetDict(set []int64, cv format.ChunkView, out bitset.Bits) {
	in := bitset.New(cv.IntDictLen())
	for _, v := range set {
		x := uint64(v) - uint64(cv.Base)
		if j := dictSearch(cv, x, false); j < cv.IntDictLen() && dictOffset(cv, uint64(j)) == x {
			in.Set(j)
		}
	}
	inBlockCodes(cv, in, out)
}

func inBlockCodes(cv format.ChunkView, in, out bitset.Bits) {
	switch cv.CodeWidth() {
	case 1:
		kernel.InCodes(format.View[uint8](cv.Data), 0, in, out)
	case 2:
		kernel.InCodes(format.View[uint16](cv.Data), 0, in, out)
	default:
		kernel.InCodes(format.View[uint32](cv.Data), 0, in, out)
	}
}

// minMaxIntDict returns the smallest and largest offsets at selected rows:
// those of the smallest and largest codes.
func minMaxIntDict(cv format.ChunkView, eff bitset.Bits) (lo, hi uint64) {
	var clo, chi uint64
	switch cv.CodeWidth() {
	case 1:
		a, b, _ := kernel.MinMaxSelected(format.View[uint8](cv.Data), eff)
		clo, chi = uint64(a), uint64(b)
	case 2:
		a, b, _ := kernel.MinMaxSelected(format.View[uint16](cv.Data), eff)
		clo, chi = uint64(a), uint64(b)
	default:
		a, b, _ := kernel.MinMaxSelected(format.View[uint32](cv.Data), eff)
		clo, chi = uint64(a), uint64(b)
	}
	return dictOffset(cv, clo), dictOffset(cv, chi)
}

func sumIntDict(cv format.ChunkView, eff bitset.Bits) kernel.Int128 {
	switch cv.Width {
	case 1:
		return sumDictOf(cv, format.View[uint8](cv.Aux), eff)
	case 2:
		return sumDictOf(cv, format.View[uint16](cv.Aux), eff)
	case 4:
		return sumDictOf(cv, format.View[uint32](cv.Aux), eff)
	default:
		return sumDictOf(cv, format.View[uint64](cv.Aux), eff)
	}
}

func sumDictOf[V format.Unsigned](cv format.ChunkView, dict []V, eff bitset.Bits) kernel.Int128 {
	switch cv.CodeWidth() {
	case 1:
		return sumCodes(format.View[uint8](cv.Data), dict, eff)
	case 2:
		return sumCodes(format.View[uint16](cv.Data), dict, eff)
	default:
		return sumCodes(format.View[uint32](cv.Data), dict, eff)
	}
}

// sumCodes returns the sum of dict[codes[i]] at selected rows (nil
// selects all). Offsets of 4 bytes or less add up to under 2^52 in a block
// of at most 2^20 rows, so they need no carry.
func sumCodes[C, V format.Unsigned](codes []C, dict []V, sel []uint64) kernel.Int128 {
	var zero V
	if unsafe.Sizeof(zero) == 8 {
		return sumWideCodes(codes, dict, sel)
	}
	var acc uint64
	if sel == nil {
		for _, c := range codes {
			acc += uint64(dict[c])
		}
	}
	for wi, w := range sel {
		base := wi << 6
		for w != 0 {
			acc += uint64(dict[codes[base+bits.TrailingZeros64(w)]])
			w &= w - 1
		}
	}
	var sum kernel.Int128
	sum.AddUnsigned(acc)
	return sum
}

func sumWideCodes[C, V format.Unsigned](codes []C, dict []V, sel []uint64) kernel.Int128 {
	var sum kernel.Int128
	if sel == nil {
		for _, c := range codes {
			sum.AddUnsigned(uint64(dict[c]))
		}
	}
	for wi, w := range sel {
		base := wi << 6
		for w != 0 {
			sum.AddUnsigned(uint64(dict[codes[base+bits.TrailingZeros64(w)]]))
			w &= w - 1
		}
	}
	return sum
}

func gatherIntDict(cv format.ChunkView, rows []int32, dst []uint64) {
	switch cv.Width {
	case 1:
		gatherDictOf(cv, format.View[uint8](cv.Aux), rows, dst)
	case 2:
		gatherDictOf(cv, format.View[uint16](cv.Aux), rows, dst)
	case 4:
		gatherDictOf(cv, format.View[uint32](cv.Aux), rows, dst)
	default:
		gatherDictOf(cv, format.View[uint64](cv.Aux), rows, dst)
	}
}

func gatherDictOf[V format.Unsigned](cv format.ChunkView, dict []V, rows []int32, dst []uint64) {
	switch cv.CodeWidth() {
	case 1:
		gatherCodes(format.View[uint8](cv.Data), dict, rows, dst)
	case 2:
		gatherCodes(format.View[uint16](cv.Data), dict, rows, dst)
	default:
		gatherCodes(format.View[uint32](cv.Data), dict, rows, dst)
	}
}

// gatherCodes sets dst[i] to the offset of row rows[i].
func gatherCodes[C, V format.Unsigned](codes []C, dict []V, rows []int32, dst []uint64) {
	dst = dst[:len(rows)]
	if contiguous(rows) {
		format.LookupCodes(codes[rows[0]:][:len(rows)], dict, dst)
		return
	}
	for i, r := range rows {
		dst[i] = uint64(dict[codes[r]])
	}
}

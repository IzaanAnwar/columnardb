package exec

import (
	"sort"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
)

// Kernels on the runs of an EncRLE chunk. Each one measured faster than
// expanding the runs to offsets and running the plain kernel; readers
// without one expand (see format.Expanded).

func rangeRuns(cv format.ChunkView, dlo, span uint64, out bitset.Bits) {
	ends := format.RunEnds(cv)
	switch cv.Width {
	case 1:
		kernel.RangeRuns(format.View[uint8](cv.Data), ends, uint8(dlo), uint8(span), out)
	case 2:
		kernel.RangeRuns(format.View[uint16](cv.Data), ends, uint16(dlo), uint16(span), out)
	case 4:
		kernel.RangeRuns(format.View[uint32](cv.Data), ends, uint32(dlo), uint32(span), out)
	default:
		kernel.RangeRuns(format.View[uint64](cv.Data), ends, dlo, span, out)
	}
}

func inCodesRuns(cv format.ChunkView, base int64, codes, out bitset.Bits) {
	ends := format.RunEnds(cv)
	switch cv.Width {
	case 1:
		kernel.InCodesRuns(format.View[uint8](cv.Data), ends, base, codes, out)
	case 2:
		kernel.InCodesRuns(format.View[uint16](cv.Data), ends, base, codes, out)
	case 4:
		kernel.InCodesRuns(format.View[uint32](cv.Data), ends, base, codes, out)
	default:
		kernel.InCodesRuns(format.View[uint64](cv.Data), ends, base, codes, out)
	}
}

func sumRuns(cv format.ChunkView, eff bitset.Bits) kernel.Int128 {
	ends := format.RunEnds(cv)
	var sum kernel.Int128
	switch cv.Width {
	case 1:
		sum, _ = kernel.SumRunsSelected(format.View[uint8](cv.Data), ends, eff)
	case 2:
		sum, _ = kernel.SumRunsSelected(format.View[uint16](cv.Data), ends, eff)
	case 4:
		sum, _ = kernel.SumRunsSelected(format.View[uint32](cv.Data), ends, eff)
	default:
		sum, _ = kernel.SumRunsSelected(format.View[uint64](cv.Data), ends, eff)
	}
	return sum
}

func minMaxRuns(cv format.ChunkView, eff bitset.Bits) (lo, hi uint64) {
	ends := format.RunEnds(cv)
	switch cv.Width {
	case 1:
		a, b, _ := kernel.MinMaxRunsSelected(format.View[uint8](cv.Data), ends, eff)
		return uint64(a), uint64(b)
	case 2:
		a, b, _ := kernel.MinMaxRunsSelected(format.View[uint16](cv.Data), ends, eff)
		return uint64(a), uint64(b)
	case 4:
		a, b, _ := kernel.MinMaxRunsSelected(format.View[uint32](cv.Data), ends, eff)
		return uint64(a), uint64(b)
	}
	lo, hi, _ = kernel.MinMaxRunsSelected(format.View[uint64](cv.Data), ends, eff)
	return lo, hi
}

func gatherRuns(cv format.ChunkView, rows []int32, dst []uint64) {
	ends := format.RunEnds(cv)
	switch cv.Width {
	case 1:
		gatherRunsOf(format.View[uint8](cv.Data), ends, rows, dst)
	case 2:
		gatherRunsOf(format.View[uint16](cv.Data), ends, rows, dst)
	case 4:
		gatherRunsOf(format.View[uint32](cv.Data), ends, rows, dst)
	default:
		gatherRunsOf(format.View[uint64](cv.Data), ends, rows, dst)
	}
}

// gatherRunsOf walks the runs alongside rows, which callers pass in
// ascending order; a row behind the current run is found by binary search,
// so any order still reads the right values.
func gatherRunsOf[T format.Unsigned](vals []T, ends []uint16, rows []int32, dst []uint64) {
	dst = dst[:len(rows)]
	if len(rows) == 0 {
		return
	}
	runOf := func(r int32) int { return sort.Search(len(ends), func(k int) bool { return int32(ends[k]) >= r }) }
	if contiguous(rows) {
		first := int(rows[0])
		for i, j := 0, runOf(rows[0]); i < len(dst); j++ {
			fill := dst[i:min(len(dst), int(ends[j])+1-first)]
			x := uint64(vals[j])
			for k := range fill {
				fill[k] = x
			}
			i += len(fill)
		}
		return
	}
	j := 0
	for i, r := range rows {
		if j > 0 && r <= int32(ends[j-1]) {
			j = runOf(r)
		}
		for int32(ends[j]) < r {
			j++
		}
		dst[i] = uint64(vals[j])
	}
}

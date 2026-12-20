package format

import (
	"encoding/binary"
	"math"
	"sort"
	"sync"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
)

const (
	// maxRLERows is the largest block whose run ends fit in a uint16.
	maxRLERows = math.MaxUint16 + 1
	// minRunRows is the average run length from which a block is stored as
	// runs. Shorter runs would still save bytes, but every reader that
	// cannot work on runs pays to expand them first.
	minRunRows = 4
)

// rleWins reports whether runs of n rows at value width w are worth
// storing instead of the n FOR offsets.
func rleWins(n, runs int, w uint8) bool {
	return n <= maxRLERows && runs >= 2 && runs*minRunRows <= n && runs*(int(w)+2) < n*int(w)
}

// encodeRuns writes vals as runs. A null row joins the run before it (the
// first run, before any value), so nulls never split a run; readers mask
// them with the validity bitmap as they do FOR offsets.
func encodeRuns(rw *regionWriter, k *Chunk, vals []int64, valid bitset.Bits, runs int) {
	k.Enc = EncRLE
	w := int(k.Width)
	ends := make([]uint16, 0, runs)
	buf := rw.buffer(runs * w)
	cur, started := int64(0), false
	for i, x := range vals {
		if !isValidAt(valid, i) {
			continue
		}
		if !started {
			cur, started = x, true
			continue
		}
		if x != cur {
			putOffset(buf, w, len(ends), uint64(cur)-uint64(k.Base))
			ends = append(ends, uint16(i-1))
			cur = x
		}
	}
	putOffset(buf, w, len(ends), uint64(cur)-uint64(k.Base))
	ends = append(ends, uint16(len(vals)-1))
	k.Data = rw.region(buf)
	endBuf := rw.buffer(2 * len(ends))
	for i, e := range ends {
		binary.LittleEndian.PutUint16(endBuf[2*i:], e)
	}
	k.Aux = rw.region(endBuf)
}

// RunEnds returns the last row of each run of an EncRLE chunk.
func RunEnds(cv ChunkView) []uint16 { return View[uint16](cv.Aux) }

// expandRLE returns an EncRLE chunk as the EncFOR chunk holding the same
// offsets, written to buf when it has room. Readers that have no kernel for
// runs work on the result unchanged.
func expandRLE(cv ChunkView, buf []byte) (ChunkView, []byte) {
	n := int(cv.Rows) * int(cv.Width)
	if cap(buf) < n {
		buf = make([]byte, n)
	}
	buf = buf[:n]
	ends := RunEnds(cv)
	switch cv.Width {
	case 1:
		FillRuns(View[uint8](cv.Data), ends, 0, 0, View[uint8](buf))
	case 2:
		FillRuns(View[uint16](cv.Data), ends, 0, 0, View[uint16](buf))
	case 4:
		FillRuns(View[uint32](cv.Data), ends, 0, 0, View[uint32](buf))
	default:
		FillRuns(View[uint64](cv.Data), ends, 0, 0, View[uint64](buf))
	}
	k := *cv.Chunk
	k.Enc, k.Aux = EncFOR, Region{}
	return ChunkView{Chunk: &k, Data: buf, Valid: cv.Valid}, buf
}

// expandBufs recycles the offsets Expanded writes.
var expandBufs = sync.Pool{New: func() any { return new([]byte) }}

func noRelease() {}

// Expanded returns cv, if it holds runs or block dictionary codes, as FOR
// offsets in pooled scratch, and a function that returns the scratch. The
// view must not be used after the release.
func Expanded(cv ChunkView) (ChunkView, func()) {
	if cv.Enc != EncRLE && cv.Enc != EncIntDict {
		return cv, noRelease
	}
	buf := expandBufs.Get().(*[]byte)
	if cv.Enc == EncRLE {
		cv, *buf = expandRLE(cv, *buf)
	} else {
		cv, *buf = expandIntDict(cv, *buf)
	}
	return cv, func() { expandBufs.Put(buf) }
}

// FillRuns writes the values of rows first through first+len(dst)-1, the
// first of them in run j, to dst. While eight more values fit, it stores
// eight copies of a run's value before looking at the run's length: the
// next run overwrites the extra ones, and runs of up to eight rows cost no
// branch on their length. Measured 1.5 to 2.5 times faster than a fill
// loop per run on runs of four to sixteen rows.
func FillRuns[T, D Unsigned](vals []T, ends []uint16, j, first int, dst []D) {
	n, i := len(dst), 0
	for ; i+8 <= n; j++ {
		end, x := int(ends[j])+1-first, D(vals[j])
		d := dst[i : i+8 : i+8]
		d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7] = x, x, x, x, x, x, x, x
		for k, stop := i+8, min(end, n); k < stop; k++ {
			dst[k] = x
		}
		i = end
	}
	for ; i < n; j++ {
		end, x := min(n, int(ends[j])+1-first), D(vals[j])
		for k := i; k < end; k++ {
			dst[k] = x
		}
		i = end
	}
}

// runReader reads row i of an EncRLE chunk. It keeps the run it read last,
// so reading rows in order costs two compares per row, a row a few runs
// further a step per run, and any other row a binary search. The cursor
// makes the function unsafe to share between goroutines.
func runReader(cv ChunkView) func(i int) int64 {
	switch cv.Width {
	case 1:
		return runReaderOf(View[uint8](cv.Data), RunEnds(cv), cv.Base)
	case 2:
		return runReaderOf(View[uint16](cv.Data), RunEnds(cv), cv.Base)
	case 4:
		return runReaderOf(View[uint32](cv.Data), RunEnds(cv), cv.Base)
	default:
		return runReaderOf(View[uint64](cv.Data), RunEnds(cv), cv.Base)
	}
}

func runReaderOf[T Unsigned](vals []T, ends []uint16, base int64) func(i int) int64 {
	j, from := 0, 0
	return func(i int) int64 {
		if i < from || i > int(ends[j]) {
			lo, hi := 0, j
			if i > int(ends[j]) {
				lo, hi = j+1, len(ends)
				for lo < min(hi, j+8) && int(ends[lo]) < i {
					lo++
				}
				if lo < min(hi, j+8) {
					hi = lo
				}
			}
			j = lo + sort.Search(hi-lo, func(k int) bool { return int(ends[lo+k]) >= i })
			from = 0
			if j > 0 {
				from = int(ends[j-1]) + 1
			}
		}
		return int64(uint64(base) + uint64(vals[j]))
	}
}

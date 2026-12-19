package format

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

const (
	// A dictionary pays off when values repeat; past one distinct value per
	// two rows, codes plus dictionary cost more than the strings themselves.
	maxDictRatio = 2
	// Small segments always get a dictionary: the cost is bounded and it
	// enables code-based filtering.
	alwaysDictBelow = 4096
	// String statistics longer than this are not kept, so a footer stays
	// small even when values are large.
	maxStatStringLen = 256
)

// encodeStringColumn writes the segment dictionary, when one pays off, and
// returns each row's code. The dictionary is sorted, so code order equals
// string order: range and prefix filters become integer ranges on codes.
func encodeStringColumn(rw *regionWriter, col *Column, v *vector.Vector, workers int) (codes []int64, plain bool) {
	nonNull := v.N - v.NullCount()
	if nonNull == 0 {
		col.StrKind = StrDict
		return make([]int64, v.N), false
	}
	// A dictionary pays off up to this many distinct values; past it the
	// build stops early and the column is stored plain.
	limit := max(alwaysDictBelow, nonNull/maxDictRatio)
	d, ok := dictionary(v, workers, limit)
	setStringStats(col, d.lo, d.hi)
	if !ok {
		col.StrKind = StrPlain
		return nil, true
	}
	col.StrKind = StrDict
	col.DictLen = uint32(len(d.dict))
	col.DictOffs, col.DictData = writeStrings(rw, d.dict, nil)
	return d.codes, false
}

func setStringStats(col *Column, lo, hi string) {
	if len(lo) <= maxStatStringLen && len(hi) <= maxStatStringLen {
		col.HasStrStats, col.MinStr, col.MaxStr = true, lo, hi
	}
}

func writeStrings(rw *regionWriter, strs []string, valid bitset.Bits) (offs, data Region) {
	total := 0
	for i, s := range strs {
		if isValidAt(valid, i) {
			total += len(s)
		}
	}
	if uint64(total) > math.MaxUint32 {
		rw.fail(fmt.Errorf("format: %d bytes of strings in one block or dictionary, at most %d fit", total, uint64(math.MaxUint32)))
		return Region{}, Region{}
	}
	offBuf := make([]byte, 4*(len(strs)+1))
	dataBuf := make([]byte, 0, total)
	for i, s := range strs {
		binary.LittleEndian.PutUint32(offBuf[4*i:], uint32(len(dataBuf)))
		if isValidAt(valid, i) {
			dataBuf = append(dataBuf, s...)
		}
	}
	binary.LittleEndian.PutUint32(offBuf[4*len(strs):], uint32(len(dataBuf)))
	return rw.region(offBuf), rw.region(dataBuf)
}

func encodePlainStringChunk(rw *regionWriter, k *Chunk, vals []string, valid bitset.Bits) {
	k.Enc = EncPlain
	k.HasStats = int(k.Nulls) < len(vals)
	k.Aux, k.Data = writeStrings(rw, vals, valid)
}

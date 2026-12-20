package exec

import (
	"bytes"
	"slices"
	"unsafe"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// smallSetSpan bounds the value span for which an integer IN list becomes
// a bitmap lookup (8 KiB of bits) instead of a binary search per row.
const smallSetSpan = 1 << 16

// matchChunk writes the leaf's raw matches to out, ignoring nulls and
// negation, which the caller applies.
func matchChunk(sl *segLeaf, cv format.ChunkView, rows int, out bitset.Bits) {
	if sl.dict != nil {
		matchCodes(sl, cv, rows, out)
		return
	}
	l := sl.leaf
	switch l.col.Type {
	case schema.TypeFloat64:
		matchFloatRange(l, cv, rows, out)
	case schema.TypeBool:
		matchBools(l, cv, rows, out)
	case schema.TypeString:
		matchPlainStrings(l, cv, rows, out)
	default:
		if l.kind == leafIntSet {
			matchIntSet(l.ints, cv, rows, out)
			return
		}
		matchIntRange(cv, l.lo, l.hi, rows, out)
	}
}

func fillIf(out bitset.Bits, rows int, isMatch bool) {
	if isMatch {
		kernel.Fill(out, rows)
	} else {
		out.Reset()
	}
}

// matchIntRange runs a range filter in the chunk's encoded domain: the
// bounds are clamped to the block and shifted by its base, so the kernel
// compares the stored 1, 2, 4 or 8 byte offsets directly.
func matchIntRange(cv format.ChunkView, lo, hi int64, rows int, out bitset.Bits) {
	minV, maxV := int64(cv.Min), int64(cv.Max)
	lo, hi = max(lo, minV), min(hi, maxV)
	if cv.Enc == format.EncConst || lo > hi {
		fillIf(out, rows, lo <= hi)
		return
	}
	rangeOffsets(cv, uint64(lo)-uint64(cv.Base), uint64(hi)-uint64(lo), rows, out)
}

// matchFloatRange filters decimal chunks on their integers: the float
// bounds become an exact offset interval once per chunk.
func matchFloatRange(l *leaf, cv format.ChunkView, rows int, out bitset.Bits) {
	switch cv.Enc {
	case format.EncConst:
		fillIf(out, rows, rangeKind(l, l.col.Type, cv.Min, cv.Max) == selAll)
	case format.EncDecimal:
		dlo, span, ok := format.DecimalRange(cv.Chunk, l.flo, l.fhi)
		if !ok {
			out.Reset()
			return
		}
		rangeOffsets(cv, dlo, span, rows, out)
	default:
		kernel.RangeFloat(format.View[float64](cv.Data)[:rows], l.flo, l.fhi, out)
	}
}

// rangeOffsets sets the rows whose stored offset lies in [dlo, dlo+span].
// Both must fit the chunk's width.
func rangeOffsets(cv format.ChunkView, dlo, span uint64, rows int, out bitset.Bits) {
	switch cv.Enc {
	case format.EncRLE:
		rangeRuns(cv, dlo, span, out)
		return
	case format.EncIntDict:
		rangeIntDict(cv, dlo, span, out)
		return
	}
	switch cv.Width {
	case 1:
		kernel.Range(format.View[uint8](cv.Data)[:rows], uint8(dlo), uint8(span), out)
	case 2:
		kernel.Range(format.View[uint16](cv.Data)[:rows], uint16(dlo), uint16(span), out)
	case 4:
		kernel.Range(format.View[uint32](cv.Data)[:rows], uint32(dlo), uint32(span), out)
	default:
		kernel.Range(format.View[uint64](cv.Data)[:rows], dlo, span, out)
	}
}

func matchIntSet(set []int64, cv format.ChunkView, rows int, out bitset.Bits) {
	minV, maxV := int64(cv.Min), int64(cv.Max)
	i, _ := slices.BinarySearch(set, minV)
	j, _ := slices.BinarySearch(set, maxV+1)
	if maxV == int64(^uint64(0)>>1) {
		j = len(set)
	}
	set = set[i:j]
	if cv.Enc == format.EncConst || len(set) == 0 {
		fillIf(out, rows, len(set) > 0)
		return
	}
	if cv.Enc == format.EncIntDict {
		matchIntSetDict(set, cv, out)
		return
	}
	if span := uint64(maxV) - uint64(minV); span < smallSetSpan {
		codes := bitset.New(int(span) + 1)
		for _, v := range set {
			codes.Set(int(uint64(v) - uint64(minV)))
		}
		inCodes(cv, 0, codes, rows, out)
		return
	}
	cv, release := format.Expanded(cv)
	defer release()
	get := format.IntReader(cv)
	out.Reset()
	for r := 0; r < rows; r++ {
		if _, found := slices.BinarySearch(set, get(r)); found {
			out.Set(r)
		}
	}
}

func inCodes(cv format.ChunkView, base int64, codes bitset.Bits, rows int, out bitset.Bits) {
	switch cv.Enc {
	case format.EncRLE:
		inCodesRuns(cv, base, codes, out)
		return
	case format.EncIntDict:
		inCodesIntDict(cv, base, codes, out)
		return
	}
	switch cv.Width {
	case 1:
		kernel.InCodes(format.View[uint8](cv.Data)[:rows], base, codes, out)
	case 2:
		kernel.InCodes(format.View[uint16](cv.Data)[:rows], base, codes, out)
	case 4:
		kernel.InCodes(format.View[uint32](cv.Data)[:rows], base, codes, out)
	default:
		kernel.InCodes(format.View[uint64](cv.Data)[:rows], base, codes, out)
	}
}

func matchCodes(sl *segLeaf, cv format.ChunkView, rows int, out bitset.Bits) {
	switch sl.codes {
	case codeRange:
		matchIntRange(cv, sl.codeLo, sl.codeHi, rows, out)
	case codeSet:
		if cv.Enc == format.EncConst {
			fillIf(out, rows, sl.codeSet.Get(int(cv.Base)))
			return
		}
		inCodes(cv, cv.Base, sl.codeSet, rows, out)
	default:
		out.Reset()
	}
}

func matchBools(l *leaf, cv format.ChunkView, rows int, out bitset.Bits) {
	wantTrue, wantFalse := l.lo <= 1 && l.hi >= 1, l.lo <= 0 && l.hi >= 0
	if l.kind == leafIntSet {
		_, wantFalse = slices.BinarySearch(l.ints, 0)
		_, wantTrue = slices.BinarySearch(l.ints, 1)
	}
	if cv.Enc == format.EncConst || wantTrue == wantFalse {
		fillIf(out, rows, (cv.Base == 1 && wantTrue) || (cv.Base == 0 && wantFalse))
		return
	}
	copy(out, format.Words(cv.Data))
	if wantFalse {
		out.Not(rows)
	}
}

func matchPlainStrings(l *leaf, cv format.ChunkView, rows int, out bitset.Bits) {
	out.Reset()
	offs := format.View[uint32](cv.Aux)
	data := cv.Data
	if l.kind == leafContains {
		matchContains(data, offs, []byte(l.str), rows, out)
		return
	}
	for r := 0; r < rows; r++ {
		if stringMatches(l, data[offs[r]:offs[r+1]]) {
			out.Set(r)
		}
	}
}

// matchContains searches the block's string bytes as one buffer and maps
// each hit back to its row, instead of searching every row separately.
func matchContains(data []byte, offs []uint32, sub []byte, rows int, out bitset.Bits) {
	if len(sub) == 0 {
		kernel.Fill(out, rows)
		return
	}
	pos, row := 0, 0
	for row < rows {
		j := bytes.Index(data[pos:], sub)
		if j < 0 {
			return
		}
		at := pos + j
		for row < rows && int(offs[row+1]) <= at {
			row++
		}
		if row >= rows {
			return
		}
		if at+len(sub) <= int(offs[row+1]) {
			out.Set(row)
			row++
			if row < rows {
				pos = int(offs[row])
			}
			continue
		}
		pos = at + 1
	}
}

func stringMatches(l *leaf, b []byte) bool {
	s := peekString(b)
	switch l.kind {
	case leafPrefix:
		return hasPrefixBytes(b, l.str)
	case leafStrSet:
		_, found := slices.BinarySearch(l.strs, s)
		return found
	case leafLike:
		return l.like.match(b)
	}
	if l.hasStrLo && (s < l.strLo || (!l.isStrLoIn && s == l.strLo)) {
		return false
	}
	if l.hasStrHi && (s > l.strHi || (!l.isStrHiIn && s == l.strHi)) {
		return false
	}
	return true
}

// peekString views b as a string without copying; the result must not
// outlive b.
func peekString(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b))
}

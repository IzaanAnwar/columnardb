package exec

import (
	"math"
	"math/bits"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// effectiveSel combines the selection with the chunk's validity. nil means
// every row of the block, none of them null.
func effectiveSel(s *blockSel, cv format.ChunkView, tmp bitset.Bits) (bitset.Bits, int64) {
	valid := format.Words(cv.Valid)
	switch {
	case valid == nil:
		return s.bits, int64(s.count)
	case s.bits == nil:
		return valid, int64(s.rows) - int64(cv.Nulls)
	}
	tmp = tmp[:len(s.bits)]
	copy(tmp, s.bits)
	tmp.And(valid)
	return tmp, int64(tmp.Count())
}

// updateBlock folds the selected rows of one block into acc.
func (b *boundAgg) updateBlock(acc *accumulator, s *blockSel, tmp bitset.Bits, scs *exprScratches) error {
	if b.Fn == plan.AggCountAll {
		acc.count += int64(s.count)
		return nil
	}
	if b.expr != nil {
		return b.updateArgBlock(acc, s, tmp, scs)
	}
	seg := s.segment()
	col := seg.ColumnIndex(b.col.Name)
	if col < 0 || !seg.Footer.Columns[col].Chunks[s.blk].HasStats {
		return nil
	}
	cv, err := seg.Chunk(col, s.blk)
	if err != nil {
		return err
	}
	eff, cnt := effectiveSel(s, cv, tmp)
	if cnt == 0 {
		return nil
	}
	if b.Fn == plan.AggCount {
		acc.count += cnt
		return nil
	}
	needsSum := b.Fn == plan.AggSum || b.Fn == plan.AggAvg
	switch b.col.Type {
	case schema.TypeInt64, schema.TypeTimestamp:
		updateInts(acc, cv, s.rows, eff, cnt, needsSum)
	case schema.TypeBool:
		updateBools(acc, cv, s.rows, eff, cnt)
	case schema.TypeFloat64:
		updateFloats(acc, cv, s.rows, eff, cnt, needsSum)
	case schema.TypeString:
		dict, err := seg.Dict(col)
		if err != nil {
			return err
		}
		updateStrings(acc, cv, dict, s.rows, eff)
	}
	return nil
}

func updateInts(acc *accumulator, cv format.ChunkView, rows int, eff bitset.Bits, cnt int64, needsSum bool) {
	acc.count += cnt
	if cv.Enc == format.EncConst {
		acc.isum.AddMul(cv.Base, uint64(cnt))
		acc.mergeIntRange(cv.Base, cv.Base)
		return
	}
	if needsSum {
		off := sumOffsets(cv, rows, eff)
		acc.isum.Merge(off)
		acc.isum.AddMul(cv.Base, uint64(cnt))
		return
	}
	if eff == nil {
		acc.mergeIntRange(int64(cv.Min), int64(cv.Max))
		return
	}
	lo, hi := minMaxOffsets(cv, rows, eff)
	acc.mergeIntRange(int64(uint64(cv.Base)+lo), int64(uint64(cv.Base)+hi))
}

func sumOffsets(cv format.ChunkView, rows int, eff bitset.Bits) kernel.Int128 {
	switch cv.Enc {
	case format.EncRLE:
		return sumRuns(cv, eff)
	case format.EncIntDict:
		return sumIntDict(cv, eff)
	}
	var sum kernel.Int128
	switch cv.Width {
	case 1:
		sum, _ = kernel.SumSelected(format.View[uint8](cv.Data)[:rows], eff)
	case 2:
		sum, _ = kernel.SumSelected(format.View[uint16](cv.Data)[:rows], eff)
	case 4:
		sum, _ = kernel.SumSelected(format.View[uint32](cv.Data)[:rows], eff)
	default:
		sum, _ = kernel.SumSelected(format.View[uint64](cv.Data)[:rows], eff)
	}
	return sum
}

func minMaxOffsets(cv format.ChunkView, rows int, eff bitset.Bits) (lo, hi uint64) {
	switch cv.Enc {
	case format.EncRLE:
		return minMaxRuns(cv, eff)
	case format.EncIntDict:
		return minMaxIntDict(cv, eff)
	}
	switch cv.Width {
	case 1:
		a, b, _ := kernel.MinMaxSelected(format.View[uint8](cv.Data)[:rows], eff)
		return uint64(a), uint64(b)
	case 2:
		a, b, _ := kernel.MinMaxSelected(format.View[uint16](cv.Data)[:rows], eff)
		return uint64(a), uint64(b)
	case 4:
		a, b, _ := kernel.MinMaxSelected(format.View[uint32](cv.Data)[:rows], eff)
		return uint64(a), uint64(b)
	}
	lo, hi, _ = kernel.MinMaxSelected(format.View[uint64](cv.Data)[:rows], eff)
	return lo, hi
}

func updateBools(acc *accumulator, cv format.ChunkView, rows int, eff bitset.Bits, cnt int64) {
	acc.count += cnt
	ones := int64(0)
	switch {
	case cv.Enc == format.EncConst:
		ones = cv.Base * cnt
	case eff == nil:
		ones = int64(bitset.Bits(format.Words(cv.Data)).Count())
	default:
		for i, w := range format.Words(cv.Data)[:len(eff)] {
			ones += int64(bits.OnesCount64(w & eff[i]))
		}
	}
	acc.isum.Add(ones)
	lo, hi := int64(1), int64(0)
	if ones < cnt {
		lo = 0
	}
	if ones > 0 {
		hi = 1
	}
	acc.mergeIntRange(lo, hi)
}

func updateFloats(acc *accumulator, cv format.ChunkView, rows int, eff bitset.Bits, cnt int64, needsSum bool) {
	acc.count += cnt
	switch cv.Enc {
	case format.EncConst:
		x := math.Float64frombits(uint64(cv.Base))
		acc.fsum.AddMul(x, int64(cnt))
		acc.mergeFloatRange(x, x)
		return
	case format.EncDecimal:
		updateDecimals(acc, cv, rows, eff, needsSum)
		return
	}
	d := format.View[float64](cv.Data)[:rows]
	if needsSum {
		sum, _ := kernel.SumFloatSelected(d, eff)
		acc.fsum.Merge(sum)
		return
	}
	if eff == nil {
		acc.mergeFloatRange(cv.MinFloat(), cv.MaxFloat())
		return
	}
	eff.ForEach(func(i int) { acc.mergeFloatRange(d[i], d[i]) })
}

func updateStrings(acc *accumulator, cv format.ChunkView, dict *format.Dict, rows int, eff bitset.Bits) {
	if dict != nil {
		lo, hi := uint64(cv.Min), uint64(cv.Max)
		if cv.Enc != format.EncConst && eff != nil {
			a, b := minMaxOffsets(cv, rows, eff)
			lo, hi = uint64(cv.Base)+a, uint64(cv.Base)+b
		}
		acc.mergeStringRange(dict.String(int(lo)), dict.String(int(hi)))
		return
	}
	get := format.StringBytesReader(cv, nil)
	var lo, hi []byte
	visit := func(i int) {
		b := get(i)
		if lo == nil || peekString(b) < peekString(lo) {
			lo = b
		}
		if hi == nil || peekString(b) > peekString(hi) {
			hi = b
		}
	}
	if eff == nil {
		for i := 0; i < rows; i++ {
			visit(i)
		}
	} else {
		eff.ForEach(visit)
	}
	acc.mergeStringRange(string(lo), string(hi))
}

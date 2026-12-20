package format

import (
	"encoding/binary"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

func blockValidity(v *vector.Vector, start, n int) bitset.Bits {
	if v.Valid == nil {
		return nil
	}
	valid := v.Valid.Slice(start, n)
	if valid.Count() == n {
		return nil
	}
	return valid
}

func wordsToBytes(words []uint64) []byte {
	out := make([]byte, len(words)*8)
	for i, w := range words {
		binary.LittleEndian.PutUint64(out[i*8:], w)
	}
	return out
}

func isValidAt(valid bitset.Bits, i int) bool { return valid == nil || valid.Get(i) }

// ByteWidth returns the narrowest of 1, 2, 4 or 8 bytes that holds r.
// Widths are byte-aligned rather than bit-packed on purpose: filters then
// run directly on []uint8/[]uint16/[]uint32 slices with no unpacking step,
// which is worth more scan speed than the extra bits would save in space.
func ByteWidth(r uint64) uint8 {
	switch {
	case r <= math.MaxUint8:
		return 1
	case r <= math.MaxUint16:
		return 2
	case r <= math.MaxUint32:
		return 4
	default:
		return 8
	}
}

func encodeIntChunk(rw *regionWriter, k *Chunk, vals []int64, valid bitset.Bits) {
	var lo, hi, prev int64
	runs := 0
	for i, x := range vals {
		if !isValidAt(valid, i) {
			continue
		}
		if !k.HasStats {
			lo, hi, prev, runs, k.HasStats = x, x, x, 1, true
			continue
		}
		lo = min(lo, x)
		hi = max(hi, x)
		if x != prev {
			prev = x
			runs++
		}
	}
	k.Min, k.Max, k.Base = uint64(lo), uint64(hi), lo
	if !k.HasStats || lo == hi {
		k.Enc = EncConst
		return
	}
	k.Width = ByteWidth(uint64(hi) - uint64(lo))
	useRuns := rleWins(len(vals), runs, k.Width)
	smallest := len(vals) * int(k.Width)
	if useRuns {
		smallest = runs * (int(k.Width) + 2)
	}
	if encodeIntDict(rw, k, vals, valid, smallest) {
		return
	}
	if useRuns {
		encodeRuns(rw, k, vals, valid, runs)
		return
	}
	k.Enc = EncFOR
	w := int(k.Width)
	buf := rw.buffer(len(vals) * w)
	for i, x := range vals {
		d := uint64(0)
		if isValidAt(valid, i) {
			d = uint64(x) - uint64(lo)
		}
		putOffset(buf, w, i, d)
	}
	k.Data = rw.region(buf)
}

// putOffset writes offset d of row i at width w.
func putOffset(buf []byte, w, i int, d uint64) {
	switch w {
	case 1:
		buf[i] = byte(d)
	case 2:
		binary.LittleEndian.PutUint16(buf[i*2:], uint16(d))
	case 4:
		binary.LittleEndian.PutUint32(buf[i*4:], uint32(d))
	default:
		binary.LittleEndian.PutUint64(buf[i*8:], d)
	}
}

func encodeFloatChunk(rw *regionWriter, k *Chunk, vals []float64, valid bitset.Bits) {
	var lo, hi float64
	for i, x := range vals {
		if !isValidAt(valid, i) {
			continue
		}
		if !k.HasStats {
			lo, hi, k.HasStats = x, x, true
			continue
		}
		lo = math.Min(lo, x)
		hi = math.Max(hi, x)
	}
	k.Min, k.Max = math.Float64bits(lo), math.Float64bits(hi)
	// Bits, not ==: a block holding both 0.0 and -0.0 is not constant.
	if !k.HasStats || k.Min == k.Max {
		k.Enc = EncConst
		k.Base = int64(math.Float64bits(lo))
		return
	}
	if encodeDecimalChunk(rw, k, vals, valid) {
		return
	}
	k.Enc = EncPlain
	buf := rw.buffer(len(vals) * 8)
	for i, x := range vals {
		if !isValidAt(valid, i) {
			x = 0
		}
		binary.LittleEndian.PutUint64(buf[i*8:], math.Float64bits(x))
	}
	k.Data = rw.region(buf)
}

func encodeBoolChunk(rw *regionWriter, k *Chunk, vals bitset.Bits, valid bitset.Bits, n int) {
	if valid != nil {
		vals.And(valid)
	}
	ones := vals.Count()
	nonNull := n - int(k.Nulls)
	if nonNull == 0 {
		k.Enc = EncConst
		return
	}
	k.HasStats = true
	switch ones {
	case 0:
		k.Enc, k.Base, k.Min, k.Max = EncConst, 0, 0, 0
	case nonNull:
		k.Enc, k.Base, k.Min, k.Max = EncConst, 1, 1, 1
	default:
		k.Enc, k.Min, k.Max = EncBitmap, 0, 1
		k.Data = rw.region(wordsToBytes(vals))
	}
}

func (rw *regionWriter) buffer(n int) []byte {
	if cap(rw.scratch) < n {
		rw.scratch = make([]byte, n)
	}
	return rw.scratch[:n]
}

func statLess(t schema.ColumnType, a, b uint64) bool {
	if t == schema.TypeFloat64 {
		return math.Float64frombits(a) < math.Float64frombits(b)
	}
	return int64(a) < int64(b)
}

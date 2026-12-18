package format

import (
	"math"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
)

// MaxDecimalExp is the largest exponent of an EncDecimal chunk. It fits the
// footer's 4-bit field, and 10^15 < 2^53 keeps every power exact.
const MaxDecimalExp = 15

// maxDecimal bounds |n|: every integer up to 2^53 converts to float64
// exactly, which the decode formulation relies on.
const maxDecimal = 1 << 53

var pow10 = func() [MaxDecimalExp + 1]float64 {
	var p [MaxDecimalExp + 1]float64
	p[0] = 1
	for i := 1; i < len(p); i++ {
		p[i] = p[i-1] * 10
	}
	return p
}()

// DecimalScale returns 10^exp, the divisor of a decimal chunk.
func DecimalScale(exp uint8) float64 { return pow10[exp] }

// decodeDecimal is the one decode formulation. With |n| <= 2^53 and an
// exact power of ten, IEEE division returns the float nearest to the real
// n/10^e: exactly the float a parser returns for that decimal literal.
func decodeDecimal(n int64, p float64) float64 { return float64(n) / p }

// DecimalValue decodes offset d of a decimal chunk.
func DecimalValue(k *Chunk, d uint64) float64 { return decodeDecimal(k.Base+int64(d), pow10[k.Exp]) }

// toDecimal returns n with decodeDecimal(n, p) bit-identical to x, if one
// exists. Bit comparison rejects -0.0, which decodes as +0.0; the bound
// rejects ±Inf, NaN and magnitudes beyond exact integers.
//
// x*p is itself rounded, so the nearest integer to it can miss by one; both
// neighbours are tried.
func toDecimal(x, p float64) (int64, bool) {
	s := x * p
	if !(math.Abs(s) <= maxDecimal) {
		return 0, false
	}
	n := int64(math.Round(s))
	for _, c := range [...]int64{n, n - 1, n + 1} {
		if c >= -maxDecimal && c <= maxDecimal && math.Float64bits(decodeDecimal(c, p)) == math.Float64bits(x) {
			return c, true
		}
	}
	return 0, false
}

// decimalExponent returns the smallest exponent at which every non-null
// value is an exact decimal. Exactness at e normally implies exactness at
// every larger e (n/10^e names the same real number), so the exponent only
// rises; values seen before the last rise are checked again because
// rounding near 2^53 can break that.
func decimalExponent(vals []float64, valid bitset.Bits) (uint8, bool) {
	e, raisedAt := uint8(0), 0
	for i, x := range vals {
		if !isValidAt(valid, i) {
			continue
		}
		for {
			if _, ok := toDecimal(x, pow10[e]); ok {
				break
			}
			if e == MaxDecimalExp {
				return 0, false
			}
			e, raisedAt = e+1, i
		}
	}
	for i, x := range vals[:raisedAt] {
		if _, ok := toDecimal(x, pow10[e]); isValidAt(valid, i) && !ok {
			return 0, false
		}
	}
	return e, true
}

// encodeDecimalChunk stores the block as scaled integers when every value
// is an exact decimal and the offsets fit in at most 4 bytes; at 8 bytes it
// would save nothing over plain floats and decode slower. It reports
// whether it encoded the chunk.
func encodeDecimalChunk(rw *regionWriter, k *Chunk, vals []float64, valid bitset.Bits) bool {
	e, ok := decimalExponent(vals, valid)
	if !ok {
		return false
	}
	p := pow10[e]
	// x*p and rounding are monotone, so the extreme values give the extreme
	// integers.
	lo, _ := toDecimal(k.MinFloat(), p)
	hi, _ := toDecimal(k.MaxFloat(), p)
	w := ByteWidth(uint64(hi - lo))
	if w == 8 {
		return false
	}
	k.Enc, k.Exp, k.Width, k.Base = EncDecimal, e, w, lo
	buf := rw.buffer(len(vals) * int(w))
	var rem twoSum
	for i, x := range vals {
		d := uint64(0)
		if isValidAt(valid, i) {
			n, _ := toDecimal(x, p)
			d = uint64(n - lo)
			// n − x·p is exactly representable (x is n/p correctly
			// rounded), and FMA computes it without rounding.
			rem.add(math.FMA(-x, p, float64(n)))
		}
		putOffset(buf, int(w), i, d)
	}
	k.Data = rw.region(buf)
	k.RemHi, k.RemLo = rem.hi, rem.lo
	return true
}

// twoSum accumulates hi+lo with each addition's rounding error kept in lo.
type twoSum struct{ hi, lo float64 }

func (t *twoSum) add(x float64) {
	s := t.hi + x
	b := s - t.hi
	t.lo += (t.hi - (s - b)) + (x - b)
	t.hi = s
}

// DecimalRange converts the float range [lo, hi] into the offsets of a
// decimal chunk: a row matches exactly when dlo <= offset <= dlo+span.
// ok is false when no offset matches.
//
// Decoding is monotone in the offset, so the matching offsets form one
// interval; binary search on the decoded values finds its ends exactly,
// whatever lo*10^e rounds to.
func DecimalRange(k *Chunk, lo, hi float64) (dlo, span uint64, ok bool) {
	maxD := uint64(1)<<(8*uint(k.Width)) - 1
	at := func(d uint64) float64 { return DecimalValue(k, d) }
	dlo, ok = firstOffset(maxD, func(d uint64) bool { return at(d) >= lo })
	if !ok {
		return 0, 0, false
	}
	dhi := maxD
	if past, found := firstOffset(maxD, func(d uint64) bool { return at(d) > hi }); found {
		if past == 0 {
			return 0, 0, false
		}
		dhi = past - 1
	}
	if dlo > dhi {
		return 0, 0, false
	}
	return dlo, dhi - dlo, true
}

// firstOffset returns the smallest d in [0, maxD] where the monotone
// predicate holds.
func firstOffset(maxD uint64, pred func(uint64) bool) (uint64, bool) {
	if !pred(maxD) {
		return 0, false
	}
	lo, hi := uint64(0), maxD
	for lo < hi {
		mid := lo + (hi-lo)/2
		if pred(mid) {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo, true
}

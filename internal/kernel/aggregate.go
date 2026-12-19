package kernel

import (
	"math"
	"math/bits"
	"unsafe"

	"github.com/IzaanAnwar/columnardb/internal/format"
)

// Int128 accumulates integer sums without overflow.
type Int128 struct {
	Hi int64
	Lo uint64
}

// Add adds x.
func (s *Int128) Add(x int64) {
	var carry uint64
	s.Lo, carry = bits.Add64(s.Lo, uint64(x), 0)
	s.Hi += int64(carry)
	if x < 0 {
		s.Hi--
	}
}

// AddUnsigned adds an unsigned x.
func (s *Int128) AddUnsigned(x uint64) {
	var carry uint64
	s.Lo, carry = bits.Add64(s.Lo, x, 0)
	s.Hi += int64(carry)
}

// AddMul adds x*n.
func (s *Int128) AddMul(x int64, n uint64) {
	neg := x < 0
	ux := uint64(x)
	if neg {
		ux = -ux
	}
	hi, lo := bits.Mul64(ux, n)
	if neg {
		lo, hi = ^lo+1, ^hi
		if lo == 0 {
			hi++
		}
	}
	var carry uint64
	s.Lo, carry = bits.Add64(s.Lo, lo, 0)
	s.Hi += int64(hi) + int64(carry)
}

// Merge adds o.
func (s *Int128) Merge(o Int128) {
	var carry uint64
	s.Lo, carry = bits.Add64(s.Lo, o.Lo, 0)
	s.Hi += o.Hi + int64(carry)
}

// Int64 returns the sum and whether it fits in an int64.
func (s Int128) Int64() (int64, bool) {
	v := int64(s.Lo)
	return v, (s.Hi == 0 && v >= 0) || (s.Hi == -1 && v < 0)
}

// Float64 returns the sum as a float64.
func (s Int128) Float64() float64 {
	if s.Hi >= 0 {
		return unsignedFloat(uint64(s.Hi), s.Lo)
	}
	// Converting the two words of a negative value separately loses the
	// result to cancellation (-1 is Hi=-1, Lo=MaxUint64), so negate first.
	lo, borrow := bits.Sub64(0, s.Lo, 0)
	hi := -uint64(s.Hi) - borrow
	return -unsignedFloat(hi, lo)
}

func unsignedFloat(hi, lo uint64) float64 {
	return float64(hi)*math.Exp2(64) + float64(lo)
}

// SumSelected returns the sum of the offsets d[i] at selected rows, and
// how many rows were selected. sel nil selects every row.
func SumSelected[T format.Unsigned](d []T, sel []uint64) (sum Int128, count uint64) {
	if sel == nil {
		var zero T
		if unsafe.Sizeof(zero) == 8 {
			for _, x := range d {
				sum.AddUnsigned(uint64(x))
			}
			return sum, uint64(len(d))
		}
		// Offsets of 4 bytes or less cannot overflow a uint64 within a block
		// (at most 2^16 rows of 2^32), so one wide add per block suffices.
		var acc uint64
		for _, x := range d {
			acc += uint64(x)
		}
		sum.AddUnsigned(acc)
		return sum, uint64(len(d))
	}
	for wi, w := range sel {
		count += uint64(bits.OnesCount64(w))
		base := wi << 6
		for w != 0 {
			t := bits.TrailingZeros64(w)
			sum.AddUnsigned(uint64(d[base+t]))
			w &= w - 1
		}
	}
	return sum, count
}

// MinMaxSelected returns the smallest and largest offsets at selected rows.
func MinMaxSelected[T format.Unsigned](d []T, sel []uint64) (lo, hi T, ok bool) {
	if sel == nil {
		if len(d) == 0 {
			return 0, 0, false
		}
		lo, hi = d[0], d[0]
		for _, x := range d[1:] {
			lo = min(lo, x)
			hi = max(hi, x)
		}
		return lo, hi, true
	}
	for wi, w := range sel {
		base := wi << 6
		for w != 0 {
			x := d[base+bits.TrailingZeros64(w)]
			if !ok {
				lo, hi, ok = x, x, true
			} else {
				lo = min(lo, x)
				hi = max(hi, x)
			}
			w &= w - 1
		}
	}
	return lo, hi, ok
}

// Float2 is a compensated float sum: Hi holds the running sum and Lo the
// rounding error lost so far. Parallel scans merge partial sums in whatever
// order workers finish; plain float addition would then give answers that
// differ run to run in the last bits. Carrying the error term makes the
// result the correctly rounded sum in practice, whatever the order.
//
// The value is (Hi+Lo)·2^(64·Scale). A sum that would overflow is rescaled
// instead, so the mean of values near MaxFloat64 is still exact, and only a
// sum that truly exceeds the float range reads as ±Inf.
type Float2 struct {
	Hi, Lo float64
	Scale  int
}

const scaleStep = 64

// twoSum returns s = a+b rounded and its rounding error e. Of its steps
// only s-a can overflow while s is finite, leaving e a NaN; the error is
// then taken with the larger operand first, where s-a is exact.
func twoSum(a, b float64) (s, e float64) {
	s = a + b
	bb := s - a
	e = (a - (s - bb)) + (b - bb)
	if e != e && s-s == 0 {
		if math.Abs(a) < math.Abs(b) {
			a, b = b, a
		}
		e = b - (s - a)
	}
	return s, e
}

// Add adds x.
func (f *Float2) Add(x float64) {
	if f.Scale == 0 {
		s, e := twoSum(f.Hi, x)
		if s-s == 0 {
			f.Hi = s
			f.Lo += e
			return
		}
	}
	f.add(x, 0)
}

// add adds x·2^(64·scale).
func (f *Float2) add(x float64, scale int) {
	if f.Scale < scale {
		f.rescale(scale - f.Scale)
	}
	if d := f.Scale - scale; d != 0 {
		x = math.Ldexp(x, -scaleStep*d)
	}
	s, e := twoSum(f.Hi, x)
	if math.IsInf(s, 0) {
		if math.IsInf(x, 0) || math.IsInf(f.Hi, 0) {
			f.Hi, f.Lo = f.Hi+x, 0
			return
		}
		f.rescale(1)
		s, e = twoSum(f.Hi, math.Ldexp(x, -scaleStep))
	}
	f.Hi = s
	f.Lo += e
}

// AddMul adds x·n, as when n rows hold the same value.
func (f *Float2) AddMul(x float64, n int64) {
	p := x * float64(n)
	if math.IsInf(x, 0) {
		f.Add(p)
		return
	}
	if math.IsInf(p, 0) {
		xs := math.Ldexp(x, -scaleStep)
		ps := xs * float64(n)
		f.add(ps, 1)
		f.add(math.FMA(xs, float64(n), -ps), 1)
		return
	}
	f.Add(p)
	f.Add(math.FMA(x, float64(n), -p))
}

func (f *Float2) rescale(steps int) {
	f.Hi = math.Ldexp(f.Hi, -scaleStep*steps)
	f.Lo = math.Ldexp(f.Lo, -scaleStep*steps)
	f.Scale += steps
}

// Merge adds o.
func (f *Float2) Merge(o Float2) {
	if math.IsInf(f.Hi, 0) || math.IsInf(o.Hi, 0) {
		// The compensation term of an infinite sum is Inf-Inf, a NaN.
		f.Hi, f.Lo, f.Scale = f.Hi+o.Hi, 0, 0
		return
	}
	if o.Scale > f.Scale {
		f.rescale(o.Scale - f.Scale)
	} else if o.Scale < f.Scale {
		o.rescale(f.Scale - o.Scale)
	}
	s, e := twoSum(f.Hi, o.Hi)
	if math.IsInf(s, 0) && !math.IsInf(f.Hi, 0) && !math.IsInf(o.Hi, 0) {
		f.rescale(1)
		o.rescale(1)
		s, e = twoSum(f.Hi, o.Hi)
	}
	f.Hi = s
	f.Lo += o.Lo + e
}

// Value returns the sum.
func (f Float2) Value() float64 { return math.Ldexp(f.Hi+f.Lo, scaleStep*f.Scale) }

// Mean returns the sum divided by n.
func (f Float2) Mean(n int64) float64 {
	return math.Ldexp((f.Hi+f.Lo)/float64(n), scaleStep*f.Scale)
}

// SumFloatSelected sums selected floats.
func SumFloatSelected(d []float64, sel []uint64) (sum Float2, count uint64) {
	if sel == nil {
		return sumFloats(d), uint64(len(d))
	}
	var buf [1024]float64
	n := 0
	for wi, w := range sel {
		if n > len(buf)-64 {
			sum.Merge(sumFloats(buf[:n]))
			n = 0
		}
		base := wi << 6
		for ; w != 0; w &= w - 1 {
			buf[n] = d[base+bits.TrailingZeros64(w)]
			n++
			count++
		}
	}
	sum.Merge(sumFloats(buf[:n]))
	return sum, count
}

// sumFloats keeps four independent compensated sums in registers, since
// each compensated add is a chain of dependent operations. Overflow and
// infinities are sticky in the running sums, as is the NaN error of an
// overflowing step of twoSum, so one check at the end decides whether to
// redo the slice on the checked path.
func sumFloats(d []float64) Float2 {
	var h0, h1, h2, h3, l0, l1, l2, l3 float64
	i := 0
	for ; i+4 <= len(d); i += 4 {
		x0, x1, x2, x3 := d[i], d[i+1], d[i+2], d[i+3]
		s0, s1, s2, s3 := h0+x0, h1+x1, h2+x2, h3+x3
		b0, b1, b2, b3 := s0-h0, s1-h1, s2-h2, s3-h3
		l0 += (h0 - (s0 - b0)) + (x0 - b0)
		l1 += (h1 - (s1 - b1)) + (x1 - b1)
		l2 += (h2 - (s2 - b2)) + (x2 - b2)
		l3 += (h3 - (s3 - b3)) + (x3 - b3)
		h0, h1, h2, h3 = s0, s1, s2, s3
	}
	for ; i < len(d); i++ {
		s0 := h0 + d[i]
		b0 := s0 - h0
		l0 += (h0 - (s0 - b0)) + (d[i] - b0)
		h0 = s0
	}
	if (h0-h0)+(h1-h1)+(h2-h2)+(h3-h3)+(l0-l0)+(l1-l1)+(l2-l2)+(l3-l3) != 0 {
		var f Float2
		for _, x := range d {
			f.Add(x)
		}
		return f
	}
	sum := Float2{Hi: h0, Lo: l0}
	sum.Merge(Float2{Hi: h1, Lo: l1})
	sum.Merge(Float2{Hi: h2, Lo: l2})
	sum.Merge(Float2{Hi: h3, Lo: l3})
	return sum
}

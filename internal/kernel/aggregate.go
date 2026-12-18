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
type Float2 struct {
	Hi, Lo float64
}

func twoSum(a, b float64) (s, e float64) {
	s = a + b
	bb := s - a
	e = (a - (s - bb)) + (b - bb)
	return s, e
}

// Add adds x.
func (f *Float2) Add(x float64) {
	var e float64
	f.Hi, e = twoSum(f.Hi, x)
	f.Lo += e
}

// Merge adds o.
func (f *Float2) Merge(o Float2) {
	var e float64
	f.Hi, e = twoSum(f.Hi, o.Hi)
	f.Lo += o.Lo + e
}

// Value returns the sum.
func (f Float2) Value() float64 { return f.Hi + f.Lo }

// SumFloatSelected sums selected floats.
func SumFloatSelected(d []float64, sel []uint64) (sum Float2, count uint64) {
	if sel == nil {
		for _, x := range d {
			sum.Add(x)
		}
		return sum, uint64(len(d))
	}
	for wi, w := range sel {
		count += uint64(bits.OnesCount64(w))
		base := wi << 6
		for w != 0 {
			sum.Add(d[base+bits.TrailingZeros64(w)])
			w &= w - 1
		}
	}
	return sum, count
}

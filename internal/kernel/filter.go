// Package kernel holds the tight loops of the scan: filters that turn a
// column of encoded values into a selection bitmap, and aggregates over a
// selection. They work on whole 64-row words so the output is built in a
// register and written once per word.
package kernel

import "github.com/IzaanAnwar/columnardb/internal/format"

// Range sets bit i of out when lo <= d[i] <= lo+span.
//
// One unsigned compare covers both bounds: d-lo wraps to a huge value when
// d < lo, so it exceeds span exactly when d is out of range.
func Range[T format.Unsigned](d []T, lo, span T, out []uint64) {
	full := len(d) >> 6
	for w := 0; w < full; w++ {
		vals := d[w<<6 : w<<6+64 : w<<6+64]
		// Four independent accumulators break the OR dependency chain so
		// the CPU can retire several compares per cycle.
		var w0, w1, w2, w3 uint64
		for j := 0; j < 64; j += 4 {
			w0 |= b2u(vals[j]-lo <= span) << uint(j)
			w1 |= b2u(vals[j+1]-lo <= span) << uint(j+1)
			w2 |= b2u(vals[j+2]-lo <= span) << uint(j+2)
			w3 |= b2u(vals[j+3]-lo <= span) << uint(j+3)
		}
		out[w] = w0 | w1 | w2 | w3
	}
	if rem := len(d) & 63; rem != 0 {
		var word uint64
		for j, x := range d[full<<6:] {
			word |= b2u(x-lo <= span) << uint(j)
		}
		out[full] = word
	}
}

// RangeFloat sets bit i of out when lo <= d[i] <= hi.
func RangeFloat(d []float64, lo, hi float64, out []uint64) {
	full := len(d) >> 6
	for w := 0; w < full; w++ {
		vals := d[w<<6 : w<<6+64 : w<<6+64]
		var w0, w1, w2, w3 uint64
		for j := 0; j < 64; j += 4 {
			w0 |= inFloat(vals[j], lo, hi) << uint(j)
			w1 |= inFloat(vals[j+1], lo, hi) << uint(j+1)
			w2 |= inFloat(vals[j+2], lo, hi) << uint(j+2)
			w3 |= inFloat(vals[j+3], lo, hi) << uint(j+3)
		}
		out[w] = w0 | w1 | w2 | w3
	}
	if rem := len(d) & 63; rem != 0 {
		var word uint64
		for j, x := range d[full<<6:] {
			word |= b2u(x >= lo && x <= hi) << uint(j)
		}
		out[full] = word
	}
}

// InCodes sets bit i of out when codes[base+d[i]] is set: membership of
// dictionary codes, or of small-range integers, in a precomputed set.
func InCodes[T format.Unsigned](d []T, base int64, codes []uint64, out []uint64) {
	full := len(d) >> 6
	for w := 0; w < full; w++ {
		vals := d[w<<6 : w<<6+64]
		var word uint64
		for j, x := range vals {
			c := uint64(base) + uint64(x)
			word |= (codes[c>>6] >> (c & 63) & 1) << uint(j)
		}
		out[w] = word
	}
	if rem := len(d) & 63; rem != 0 {
		var word uint64
		for j, x := range d[full<<6:] {
			c := uint64(base) + uint64(x)
			word |= (codes[c>>6] >> (c & 63) & 1) << uint(j)
		}
		out[full] = word
	}
}

// Fill sets the first n bits of out and clears the rest of its words.
func Fill(out []uint64, n int) {
	for i := range out {
		out[i] = 0
	}
	full := n >> 6
	for i := 0; i < full; i++ {
		out[i] = ^uint64(0)
	}
	if r := uint(n) & 63; r != 0 {
		out[full] = (1 << r) - 1
	}
}

func b2u(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

// inFloat avoids && so the compiler emits two flag-setting compares and no
// branch.
func inFloat(x, lo, hi float64) uint64 { return b2u(x >= lo) & b2u(x <= hi) }

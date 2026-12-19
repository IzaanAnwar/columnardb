// Package bitset implements dense bitsets stored as little-endian uint64
// words, LSB first: bit i lives in word i/64 at position i%64.
//
// Every bitmap in the engine (selections, validity, booleans, deletion
// vectors) uses this layout so that combining them is word-wise.
package bitset

import "math/bits"

// Bits is a dense bitset. Its length in bits is tracked by the caller.
type Bits []uint64

// Words is the number of words that hold n bits. It cannot overflow, so
// it also bounds counts read from disk before anything is allocated.
func Words(n int) int {
	w := n >> 6
	if n&63 != 0 {
		w++
	}
	return w
}

func New(n int) Bits { return make(Bits, Words(n)) }

func Ones(n int) Bits {
	b := New(n)
	b.SetAll(n)
	return b
}

func (b Bits) Set(i int) { b[i>>6] |= 1 << (uint(i) & 63) }

func (b Bits) Clear(i int) { b[i>>6] &^= 1 << (uint(i) & 63) }

func (b Bits) Get(i int) bool { return b[i>>6]&(1<<(uint(i)&63)) != 0 }

func (b Bits) SetTo(i int, v bool) {
	if v {
		b.Set(i)
	} else {
		b.Clear(i)
	}
}

func (b Bits) SetAll(n int) {
	full := n >> 6
	for i := 0; i < full; i++ {
		b[i] = ^uint64(0)
	}
	for i := full; i < len(b); i++ {
		b[i] = 0
	}
	if r := uint(n) & 63; r != 0 {
		b[full] = (1 << r) - 1
	}
}

func (b Bits) Reset() {
	for i := range b {
		b[i] = 0
	}
}

func (b Bits) MaskTail(n int) {
	w := n >> 6
	if w >= len(b) {
		return
	}
	if r := uint(n) & 63; r != 0 {
		b[w] &= (1 << r) - 1
		w++
	}
	for ; w < len(b); w++ {
		b[w] = 0
	}
}

// KeepRange clears every bit outside [from, to).
func (b Bits) KeepRange(from, to int) {
	b.MaskTail(to)
	w := min(from>>6, len(b))
	clear(b[:w])
	if r := uint(from) & 63; r != 0 && w < len(b) {
		b[w] &^= (1 << r) - 1
	}
}

func (b Bits) Count() int {
	n := 0
	for _, w := range b {
		n += bits.OnesCount64(w)
	}
	return n
}

func (b Bits) Any() bool {
	for _, w := range b {
		if w != 0 {
			return true
		}
	}
	return false
}

func (b Bits) And(o Bits) {
	o = o[:len(b)]
	for i := range b {
		b[i] &= o[i]
	}
}

func (b Bits) AndNot(o Bits) {
	o = o[:len(b)]
	for i := range b {
		b[i] &^= o[i]
	}
}

func (b Bits) Or(o Bits) {
	o = o[:len(b)]
	for i := range b {
		b[i] |= o[i]
	}
}

func (b Bits) Not(n int) {
	for i := range b {
		b[i] = ^b[i]
	}
	b.MaskTail(n)
}

func (b Bits) Clone() Bits {
	c := make(Bits, len(b))
	copy(c, b)
	return c
}

func (b Bits) ForEach(fn func(i int)) {
	for wi, w := range b {
		base := wi << 6
		for w != 0 {
			t := bits.TrailingZeros64(w)
			fn(base + t)
			w &= w - 1
		}
	}
}

// AppendIndexes appends the positions of set bits to dst, offset by base.
func (b Bits) AppendIndexes(dst []uint32, base uint32) []uint32 {
	for wi, w := range b {
		wb := base + uint32(wi<<6)
		for w != 0 {
			t := bits.TrailingZeros64(w)
			dst = append(dst, wb+uint32(t))
			w &= w - 1
		}
	}
	return dst
}

// Slice returns a new bitset holding bits [from, from+n) of b.
func (b Bits) Slice(from, n int) Bits {
	out := New(n)
	if from&63 == 0 {
		copy(out, b[from>>6:])
		out.MaskTail(n)
		return out
	}
	for i := 0; i < n; i++ {
		if b.Get(from + i) {
			out.Set(i)
		}
	}
	return out
}

// Append appends bits [0, n) of src to dst (whose length is dstLen bits) and
// returns the grown bitset.
func Append(dst Bits, dstLen int, src Bits, n int) Bits {
	need := Words(dstLen + n)
	for len(dst) < need {
		dst = append(dst, 0)
	}
	if dstLen&63 == 0 {
		copy(dst[dstLen>>6:], src[:Words(n)])
		dst.MaskTail(dstLen + n)
		return dst
	}
	shift := uint(dstLen & 63)
	for i := 0; i < Words(n); i++ {
		w := src[i]
		if i == Words(n)-1 && n&63 != 0 {
			w &= (1 << uint(n&63)) - 1
		}
		di := (dstLen >> 6) + i
		dst[di] |= w << shift
		if di+1 < len(dst) {
			dst[di+1] |= w >> (64 - shift)
		}
	}
	return dst
}

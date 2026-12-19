package kernel

import (
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
)

func TestRange(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		n      int
		lo, hi uint16
	}{
		{name: "full words", n: 256, lo: 100, hi: 30000},
		{name: "ragged tail", n: 131, lo: 0, hi: 7},
		{name: "single value", n: 64, lo: 5, hi: 5},
		{name: "upper edge", n: 70, lo: 65000, hi: 65535},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(uint64(tt.n), 9))
			d := make([]uint16, tt.n)
			for i := range d {
				d[i] = uint16(rng.UintN(65536))
				if i%7 == 0 {
					d[i] = tt.lo
				}
			}
			out := bitset.New(tt.n)
			Range(d, tt.lo, tt.hi-tt.lo, out)
			for i, x := range d {
				if out.Get(i) != (x >= tt.lo && x <= tt.hi) {
					t.Fatalf("row %d value %d: got %v", i, x, out.Get(i))
				}
			}
			for i := tt.n; i < len(out)*64; i++ {
				if out.Get(i) {
					t.Fatalf("bit %d past the end is set", i)
				}
			}
		})
	}
}

func TestInCodes(t *testing.T) {
	t.Parallel()
	d := []uint8{0, 1, 2, 3, 4, 5, 2}
	codes := bitset.New(16)
	codes.Set(12)
	codes.Set(14)
	out := bitset.New(len(d))
	InCodes(d, 10, codes, out)
	want := []bool{false, false, true, false, true, false, true}
	for i, w := range want {
		if out.Get(i) != w {
			t.Fatalf("row %d: got %v, want %v", i, out.Get(i), w)
		}
	}
}

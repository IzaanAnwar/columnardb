package kernel

import (
	"math/rand/v2"
	"testing"
)

func BenchmarkSumFloatSelected(b *testing.B) {
	rng := rand.New(rand.NewPCG(1, 1))
	d := make([]float64, 1<<16)
	for i := range d {
		d[i] = rng.Float64() * 1000
	}
	sel := make([]uint64, len(d)/64)
	for i := range sel {
		sel[i] = rng.Uint64()
	}
	b.SetBytes(int64(len(d) * 8))
	b.Run("all", func(b *testing.B) {
		for b.Loop() {
			SumFloatSelected(d, nil)
		}
	})
	b.Run("half", func(b *testing.B) {
		for b.Loop() {
			SumFloatSelected(d, sel)
		}
	})
}

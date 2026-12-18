package kernel

import (
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
)

const benchRows = 64 * 1024

func BenchmarkRange(b *testing.B) {
	rng := rand.New(rand.NewPCG(1, 1))
	b.Run("uint8", func(b *testing.B) {
		d := make([]uint8, benchRows)
		for i := range d {
			d[i] = uint8(rng.UintN(256))
		}
		out := bitset.New(benchRows)
		b.SetBytes(benchRows)
		for b.Loop() {
			Range(d, 10, 100, out)
		}
	})
	b.Run("uint32", func(b *testing.B) {
		d := make([]uint32, benchRows)
		for i := range d {
			d[i] = rng.Uint32()
		}
		out := bitset.New(benchRows)
		b.SetBytes(benchRows * 4)
		for b.Loop() {
			Range(d, 1<<20, 1<<30, out)
		}
	})
	b.Run("float64", func(b *testing.B) {
		d := make([]float64, benchRows)
		for i := range d {
			d[i] = rng.Float64()
		}
		out := bitset.New(benchRows)
		b.SetBytes(benchRows * 8)
		for b.Loop() {
			RangeFloat(d, 0.25, 0.5, out)
		}
	})
}

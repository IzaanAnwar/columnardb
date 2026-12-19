package kernel

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
)

// randomRuns returns runs over rows rows, with lengths up to maxLen, and
// their values expanded to one per row.
func randomRuns(rng *rand.Rand, rows, maxLen int, span uint64) (vals []uint64, ends []uint16, flat []uint64) {
	for from := 0; from < rows; {
		to := min(rows, from+1+rng.IntN(maxLen))
		x := rng.Uint64N(span + 1)
		vals = append(vals, x)
		ends = append(ends, uint16(to-1))
		for ; from < to; from++ {
			flat = append(flat, x)
		}
	}
	return vals, ends, flat
}

func narrow[T uint8 | uint16 | uint32 | uint64](xs []uint64) []T {
	out := make([]T, len(xs))
	for i, x := range xs {
		out[i] = T(x)
	}
	return out
}

func randomSel(rng *rand.Rand, rows int) bitset.Bits {
	sel := bitset.New(rows)
	density := rng.IntN(4)
	for i := range rows {
		if density == 0 || rng.IntN(density+1) == 0 {
			sel.Set(i)
		}
	}
	return sel
}

// The run kernels must answer exactly as the plain kernels do on the same
// values expanded to one per row.
func TestRunKernels_MatchPlainKernels(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(7, 9))
	for iter := range 400 {
		rows := 1 + rng.IntN(3*64+7)
		if iter%10 == 0 {
			rows = 1 << 16
		}
		maxLen := []int{1, 3, 64, 200}[iter%4]
		vals, ends, flat := randomRuns(rng, rows, maxLen, 300)
		sel := randomSel(rng, rows)
		lo, span := rng.Uint64N(300), rng.Uint64N(200)

		want, got := bitset.New(rows), bitset.New(rows)
		for i := range got {
			got[i] = ^uint64(0)
		}
		v16, f16 := narrow[uint16](vals), narrow[uint16](flat)
		Range(f16, uint16(lo), uint16(span), want)
		RangeRuns(v16, ends, uint16(lo), uint16(span), got)
		if !slices.Equal(want, got) {
			t.Fatalf("rows %d: RangeRuns differs from Range", rows)
		}

		codes := bitset.New(512)
		for i := range 512 {
			if rng.IntN(3) == 0 {
				codes.Set(i)
			}
		}
		v8, f8 := narrow[uint8](vals), narrow[uint8](flat)
		InCodes(f8, 100, codes, want)
		InCodesRuns(v8, ends, 100, codes, got)
		if !slices.Equal(want, got) {
			t.Fatalf("rows %d: InCodesRuns differs from InCodes", rows)
		}

		for _, s := range []bitset.Bits{nil, sel} {
			ws, wc := SumSelected(flat, s)
			gs, gc := SumRunsSelected(vals, ends, s)
			if ws != gs || wc != gc {
				t.Fatalf("rows %d: SumRunsSelected = %v, %d; SumSelected = %v, %d", rows, gs, gc, ws, wc)
			}
			v32, f32 := narrow[uint32](vals), narrow[uint32](flat)
			ws, wc = SumSelected(f32, s)
			gs, gc = SumRunsSelected(v32, ends, s)
			if ws != gs || wc != gc {
				t.Fatalf("rows %d: 32-bit SumRunsSelected = %v, %d; SumSelected = %v, %d", rows, gs, gc, ws, wc)
			}
			wl, wh, wok := MinMaxSelected(f16, s)
			gl, gh, gok := MinMaxRunsSelected(v16, ends, s)
			if wl != gl || wh != gh || wok != gok {
				t.Fatalf("rows %d: MinMaxRunsSelected = %d, %d, %t; MinMaxSelected = %d, %d, %t", rows, gl, gh, gok, wl, wh, wok)
			}
		}
	}
}

// Wide offsets times long runs overflow 64 bits; the sum must not.
func TestSumRunsSelected_WideOffsetsCarry(t *testing.T) {
	t.Parallel()
	vals := []uint64{1<<64 - 1, 1<<63 + 5}
	ends := []uint16{40000, 65535}
	flat := make([]uint64, 65536)
	for i := range flat {
		flat[i] = vals[min(1, i/40001)]
	}
	want, wc := SumSelected(flat, nil)
	got, gc := SumRunsSelected(vals, ends, nil)
	if want != got || wc != gc {
		t.Fatalf("SumRunsSelected = %v, %d; want %v, %d", got, gc, want, wc)
	}
}

package exec

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

const intDictRows = 4096

// intDictChunk returns a block of intDictRows rows drawn from k values
// spanning span, with every tenth row null, stored as a block dictionary.
func intDictChunk(tb testing.TB, rng *rand.Rand, k int, span uint64) format.ChunkView {
	tb.Helper()
	first := int64(-5)
	if span > math.MaxInt64 {
		first = math.MinInt64
	}
	pool := []int64{first, int64(uint64(first) + span)}
	for len(pool) < k {
		pool = append(pool, int64(uint64(first)+rng.Uint64N(span)))
	}
	v := vector.New(schema.TypeInt64, intDictRows)
	for i := range intDictRows {
		if i%10 == 3 {
			v.AppendNull()
		} else {
			v.AppendInt(pool[rng.IntN(len(pool))])
		}
	}
	seg, err := format.InMemory([]format.ColumnSpec{{Name: "c", Type: schema.TypeInt64}}, []*vector.Vector{v}, intDictRows)
	if err != nil {
		tb.Fatal(err)
	}
	cv, err := seg.Chunk(0, 0)
	if err != nil {
		tb.Fatal(err)
	}
	if cv.Enc != format.EncIntDict {
		tb.Fatalf("%d values spanning %d were stored as encoding %d", k, span, cv.Enc)
	}
	return cv
}

// randomSel selects each row with probability p.
func randomSel(rng *rand.Rand, p float64) bitset.Bits {
	sel := bitset.New(intDictRows)
	for i := range intDictRows {
		if rng.Float64() < p {
			sel.Set(i)
		}
	}
	return sel
}

// Every reader of a block dictionary must answer what the same reader
// answers on the offsets it expands to, at every code and value width.
func TestIntDictReaders_MatchExpansion(t *testing.T) {
	t.Parallel()
	shapes := []struct {
		k    int
		span uint64
	}{{40, 1 << 12}, {200, 1 << 30}, {1500, 1 << 30}, {3000, 1 << 60}, {50, ^uint64(0)}}
	for _, sh := range shapes {
		t.Run(fmt.Sprintf("%d values spanning %d", sh.k, sh.span), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(uint64(sh.k), sh.span))
			cv := intDictChunk(t, rng, sh.k, sh.span)
			ex, release := format.Expanded(cv)
			defer release()
			if ex.Enc != format.EncFOR {
				t.Fatalf("expanded to encoding %d, want FOR", ex.Enc)
			}
			got, want := bitset.New(intDictRows), bitset.New(intDictRows)
			for range 200 {
				lo, hi := rng.Int64(), rng.Int64()
				if rng.IntN(2) == 0 {
					lo, hi = int64(format.IntReader(ex)(rng.IntN(intDictRows))), int64(format.IntReader(ex)(rng.IntN(intDictRows)))
				}
				lo, hi = min(lo, hi), max(lo, hi)
				matchIntRange(cv, lo, hi, intDictRows, got)
				matchIntRange(ex, lo, hi, intDictRows, want)
				if !slices.Equal(got, want) {
					t.Fatalf("range %d to %d: rows differ from the expanded ones", lo, hi)
				}
			}
			matchIntRange(cv, int64(cv.Min), int64(cv.Max), intDictRows, got)
			matchIntRange(ex, int64(cv.Min), int64(cv.Max), intDictRows, want)
			if !slices.Equal(got, want) {
				t.Fatal("the whole span: rows differ from the expanded ones")
			}
			for range 50 {
				var set []int64
				for range 1 + rng.IntN(20) {
					set = append(set, format.IntReader(ex)(rng.IntN(intDictRows))+int64(rng.IntN(2)))
				}
				slices.Sort(set)
				set = slices.Compact(set)
				matchIntSet(set, cv, intDictRows, got)
				matchIntSet(set, ex, intDictRows, want)
				if !slices.Equal(got, want) {
					t.Fatalf("set %v: rows differ from the expanded ones", set)
				}
			}
			if span := cv.Max - cv.Min; span < 1<<16 {
				codes := bitset.New(int(span) + 9)
				for i := range len(codes) * 64 {
					if rng.IntN(3) == 0 && i < int(span)+9 {
						codes.Set(i)
					}
				}
				inCodes(cv, 7, codes, intDictRows, got)
				inCodes(ex, 7, codes, intDictRows, want)
				if !slices.Equal(got, want) {
					t.Fatal("code set: rows differ from the expanded ones")
				}
			}
			for _, sel := range []bitset.Bits{nil, randomSel(rng, 0.5), randomSel(rng, 0.01)} {
				if g, w := sumOffsets(cv, intDictRows, sel), sumOffsets(ex, intDictRows, sel); g != w {
					t.Fatalf("sum %v, expanded %v", g, w)
				}
				if sel == nil {
					continue
				}
				glo, ghi := minMaxOffsets(cv, intDictRows, sel)
				wlo, whi := minMaxOffsets(ex, intDictRows, sel)
				if glo != wlo || ghi != whi {
					t.Fatalf("min and max %d and %d, expanded %d and %d", glo, ghi, wlo, whi)
				}
				rows := selectedRows(sel, intDictRows, nil)
				g, w := make([]uint64, len(rows)), make([]uint64, len(rows))
				gatherOffsets(cv, rows, g)
				gatherOffsets(ex, rows, w)
				if !slices.Equal(g, w) {
					t.Fatal("gathered offsets differ from the expanded ones")
				}
			}
			window := selectedRows(nil, intDictRows, nil)[100:3000]
			g, w := make([]uint64, len(window)), make([]uint64, len(window))
			gatherOffsets(cv, window, g)
			gatherOffsets(ex, window, w)
			if !slices.Equal(g, w) {
				t.Fatal("gathered window differs from the expanded one")
			}
		})
	}
}

package exec

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/format"
)

// Gathering from runs must read what gathering from the expanded offsets
// reads, for whole blocks, windows of them, and dense and sparse rows.
func TestGatherOffsets_RunsMatchExpansion(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(5, 8))
	cv := runChunk(t, 6, 1<<40)
	ex, release := format.Expanded(cv)
	defer release()
	n := int(cv.Rows)
	window := func(from, to int) []int32 {
		rows := make([]int32, 0, to-from)
		for r := from; r < to; r++ {
			rows = append(rows, int32(r))
		}
		return rows
	}
	every := func(k int) []int32 {
		var rows []int32
		for r := rng.IntN(k); r < n; r += 1 + rng.IntN(2*k-1) {
			rows = append(rows, int32(r))
		}
		return rows
	}
	for name, rows := range map[string][]int32{
		"all":      window(0, n),
		"window":   window(1001, 40007),
		"last row": window(n-1, n),
		"none":     nil,
		"dense":    every(2),
		"sparse":   every(64),
	} {
		want, got := make([]uint64, len(rows)), make([]uint64, len(rows))
		gatherOffsets(ex, rows, want)
		gatherOffsets(cv, rows, got)
		if !slices.Equal(want, got) {
			t.Errorf("%s: gathered offsets differ from the expanded ones", name)
		}
	}
}

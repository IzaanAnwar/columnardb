package exec

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// TestSplitBlocks_SpansOnlyWholeBlocks cuts a scan of three blocks for
// four workers: the block whose statistics select every row is cut into
// spans that cover it once, while the block the filter must be evaluated
// on and the block with a deleted row stay whole. A group-by over the cut
// scan then matches the rows it selects.
func TestSplitBlocks_SpansOnlyWholeBlocks(t *testing.T) {
	t.Parallel()
	const blockRows, blocks = 40_000, 3
	rng := rand.New(rand.NewPCG(2, 3))
	recs := make([]map[string]any, blockRows*blocks)
	for i := range recs {
		recs[i] = map[string]any{"id": int64(i), "dense": rng.Int64N(50), "name": fmt.Sprintf("n%d", rng.IntN(300))}
		if rng.IntN(10) == 0 {
			recs[i]["dense"] = nil
		}
	}
	src := memSource(t, groupTestSchema, blockRows, recs)
	deleted := 2*blockRows + 7
	src.Parts[0].Deleted = bitset.New(len(recs))
	src.Parts[0].Deleted.Set(deleted)
	filter := plan.CompareExpr{Column: "id", Op: plan.OpGe, Values: []any{int64(10_000)}}
	root, err := bindFilter(src.Schema, filter)
	if err != nil {
		t.Fatal(err)
	}
	sc, err := newScan(src, root, 4)
	if err != nil {
		t.Fatal(err)
	}
	sc.splitBlocks()
	type span struct{ blk, from, to int }
	want := []span{{0, 0, blockRows}, {1, 0, blockRows / 2}, {1, blockRows / 2, blockRows}, {2, 0, blockRows}}
	if len(sc.tasks) != len(want) {
		t.Fatalf("%d tasks, want %v", len(sc.tasks), want)
	}
	for i, task := range sc.tasks {
		if got := (span{task.blk, task.from, task.to}); got != want[i] || task.index != i {
			t.Fatalf("task %d (index %d) is %v, want %v", i, task.index, got, want[i])
		}
	}

	var rows []map[string]any
	for i, r := range recs {
		if i >= 10_000 && i != deleted {
			rows = append(rows, r)
		}
	}
	keys := []string{"dense"}
	aggs := []plan.Agg{{Fn: plan.AggCountAll}, {Fn: plan.AggSum, Column: "dense"}, {Fn: plan.AggMax, Column: "name"}}
	q := &plan.Query{Filter: filter, GroupBy: []plan.Scalar{plan.ColRef{Name: "dense"}}, Aggs: aggs, Limit: -1}
	for _, par := range []int{1, 4, 8} {
		res, err := Run(context.Background(), src, q, par)
		if err != nil {
			t.Fatal(err)
		}
		checkGroups(t, fmt.Sprintf("parallelism %d", par), res, rows, keys)
	}
}

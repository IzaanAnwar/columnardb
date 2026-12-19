package exec

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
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
	sc = sc.splitBlocks()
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

// TestGroupRows_LeavesScanWhole groups a scan that splitBlocks cuts, then
// sums a column over it with the global aggregate, which takes a task
// without a bitmap as its whole block: the sum is wrong if grouping left
// the scan cut into spans.
func TestGroupRows_LeavesScanWhole(t *testing.T) {
	t.Parallel()
	const rows = 4 * minSpanRows
	recs := make([]map[string]any, rows)
	var sum int64
	for i := range recs {
		recs[i] = map[string]any{"id": int64(i), "dense": int64(i % 5)}
		sum += int64(i % 5)
	}
	src := memSource(t, groupTestSchema, rows, recs)
	root, err := bindFilter(src.Schema, nil)
	if err != nil {
		t.Fatal(err)
	}
	sc, err := newScan(src, root, 4)
	if err != nil {
		t.Fatal(err)
	}
	keys, _, err := bindGroupKeys(src.Schema, []plan.Scalar{plan.ColRef{Name: "dense"}})
	if err != nil {
		t.Fatal(err)
	}
	g, err := groupRows(context.Background(), sc, keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	g.release()
	aggs, err := bindAggs(src.Schema, []plan.Agg{{Fn: plan.AggSum, Column: "dense"}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := runGlobalAggregate(context.Background(), sc, aggs)
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Vecs[0].Ints[0]; got != sum {
		t.Fatalf("sum after a group-by on the same scan = %d, want %d", got, sum)
	}
}

// TestSelected_BitmapWithinSpan lists the rows of a span whose block has a
// bitmap: only the selected rows inside the span count.
func TestSelected_BitmapWithinSpan(t *testing.T) {
	t.Parallel()
	const rows = 1000
	bits := bitset.New(rows)
	for r := 0; r < rows; r += 3 {
		bits.Set(r)
	}
	task := &blockTask{rows: rows, from: 100, to: 400}
	got := new(groupBuffers).selected(&blockSel{blockTask: task, bits: bits})
	var want []int32
	for r := task.from; r < task.to; r++ {
		if bits.Get(r) {
			want = append(want, int32(r))
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("selected rows of span [%d, %d) = %d rows from %d, want %d from %d", task.from, task.to, len(got), got[0], len(want), want[0])
	}
}

package exec

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// TestSplitBlocks_SpansBlocksWithRows cuts a scan of five blocks for
// four workers: the block the statistics rule out stays whole, and the
// four others, whose statistics select some rows, some rows, all rows,
// and all rows but a deleted one, are cut into spans that cover each
// once, the first spans of every block first. The spans of a block the
// filter must be evaluated on share one evaluation, and when it selects
// too few rows to share out, the first span takes them all. A group-by
// over the cut scan then matches the rows it selects.
func TestSplitBlocks_SpansBlocksWithRows(t *testing.T) {
	t.Parallel()
	const blockRows, blocks = 40_000, 5
	rng := rand.New(rand.NewPCG(2, 3))
	recs := make([]map[string]any, blockRows*blocks)
	for i := range recs {
		recs[i] = map[string]any{"id": int64(i), "dense": rng.Int64N(50), "name": fmt.Sprintf("n%d", rng.IntN(300))}
		if rng.IntN(10) == 0 {
			recs[i]["dense"] = nil
		}
	}
	src := memSource(t, groupTestSchema, blockRows, recs)
	deleted := 4*blockRows + 7
	src.Parts[0].Deleted = bitset.New(len(recs))
	src.Parts[0].Deleted.Set(deleted)
	const few, many = blockRows + 30_000, 2*blockRows + 5_000
	idIs := func(op plan.Op, v int) plan.Expr {
		return plan.CompareExpr{Column: "id", Op: op, Values: []any{int64(v)}}
	}
	filter := plan.OrExpr{Terms: []plan.Expr{plan.AndExpr{Terms: []plan.Expr{idIs(plan.OpGe, few), idIs(plan.OpLt, few+100)}}, idIs(plan.OpGe, many)}}
	isSelected := func(i int) bool { return i >= few && i < few+100 || i >= many }
	root, err := bindFilter(src.Schema, filter)
	if err != nil {
		t.Fatal(err)
	}
	sc, err := newScan(src, root, 4)
	if err != nil {
		t.Fatal(err)
	}
	sc = sc.splitBlocks()
	type span struct {
		blk, from, to int
		isShared      bool
	}
	half := blockRows / 2
	want := []span{{0, 0, blockRows, false}, {1, 0, half, true}, {2, 0, half, true}, {3, 0, half, false}, {4, 0, half, false},
		{1, half, blockRows, true}, {2, half, blockRows, true}, {3, half, blockRows, false}, {4, half, blockRows, false}}
	if len(sc.tasks) != len(want) {
		t.Fatalf("%d tasks, want %v", len(sc.tasks), want)
	}
	for i, task := range sc.tasks {
		if got := (span{task.blk, task.from, task.to, task.filter != nil}); got != want[i] || task.index != i {
			t.Fatalf("task %d (index %d) is %v, want %v", i, task.index, got, want[i])
		}
	}
	if sc.tasks[1].filter != sc.tasks[5].filter || sc.tasks[2].filter != sc.tasks[6].filter {
		t.Fatal("the spans of a block evaluate the filter apart")
	}
	var mu sync.Mutex
	visited := map[int]int{}
	err = sc.runSpans(context.Background(), func(_ int, s *blockSel) error {
		mu.Lock()
		defer mu.Unlock()
		visited[s.blk] += s.count
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !sc.tasks[1].filter.isWhole || sc.tasks[2].filter.isWhole {
		t.Fatalf("block 1 taken whole %v, block 2 %v; want true, false", sc.tasks[1].filter.isWhole, sc.tasks[2].filter.isWhole)
	}
	if visited[1] != 100 || visited[2] != 3*blockRows-many {
		t.Fatalf("spans visit %d rows of block 1 and %d of block 2", visited[1], visited[2])
	}

	var rows []map[string]any
	for i, r := range recs {
		if isSelected(i) && i != deleted {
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
// the scan cut into spans, and the scan's tasks must be as they were.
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
	before := slices.Clone(sc.tasks)
	if len(sc.splitBlocks().tasks) == len(before) {
		t.Fatal("splitBlocks does not cut the scan")
	}
	g, err := groupRows(context.Background(), sc, keys, nil)
	if err != nil {
		t.Fatal(err)
	}
	g.release()
	if !slices.Equal(sc.tasks, before) {
		t.Fatal("groupRows changed the scan's tasks")
	}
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

// TestRun_SpansSelectOnlyTheirRows cuts every block into spans by hand,
// filtered or not and with a deleted row, so that some spans carry a
// bitmap, over a column of long runs among others, with the spans of a
// block evaluating the filter apart or sharing one evaluation. runSpans
// must hand each span only its own selected rows, and run must give every
// span a bitmap of them, which the global aggregate, reading a selection
// as its whole block's, then sums correctly.
func TestRun_SpansSelectOnlyTheirRows(t *testing.T) {
	t.Parallel()
	const blockRows, blocks, cuts = 8192, 2, 4
	rng := rand.New(rand.NewPCG(4, 5))
	recs := make([]map[string]any, blockRows*blocks)
	for i := range recs {
		recs[i] = map[string]any{"id": int64(i), "dense": rng.Int64N(1000), "sparse": int64(i / 700), "name": fmt.Sprintf("n%d", rng.IntN(300))}
		if rng.IntN(10) == 0 {
			recs[i]["dense"] = nil
		}
		if i/700%5 == 0 {
			recs[i]["sparse"] = nil
		}
	}
	deleted := blockRows + 3*blockRows/cuts + 5
	filters := []plan.Expr{nil, plan.CompareExpr{Column: "id", Op: plan.OpGe, Values: []any{int64(3000)}}}
	aggs := []plan.Agg{{Fn: plan.AggCountAll}, {Fn: plan.AggCount, Column: "dense"}, {Fn: plan.AggSum, Column: "dense"},
		{Fn: plan.AggMin, Column: "dense"}, {Fn: plan.AggMax, Column: "dense"}, {Fn: plan.AggMin, Column: "name"},
		{Fn: plan.AggCount, Column: "sparse"}, {Fn: plan.AggSum, Column: "sparse"}, {Fn: plan.AggMin, Column: "sparse"}, {Fn: plan.AggMax, Column: "sparse"}}
	for fi, filter := range append(filters, filters...) {
		isShared := fi >= len(filters)
		src := memSource(t, groupTestSchema, blockRows, recs)
		src.Parts[0].Deleted = bitset.New(len(recs))
		src.Parts[0].Deleted.Set(deleted)
		root, err := bindFilter(src.Schema, filter)
		if err != nil {
			t.Fatal(err)
		}
		whole, err := newScan(src, root, 3)
		if err != nil {
			t.Fatal(err)
		}
		want := map[int]bool{}
		for i := range recs {
			if i != deleted && (filter == nil || i >= 3000) {
				want[i] = true
			}
		}
		cut := *whole
		cut.tasks = nil
		for _, task := range whole.tasks {
			if isShared {
				task.filter = &blockFilter{from: task.from, to: task.to}
			}
			for k := range cuts {
				task.index, task.from, task.to = len(cut.tasks), blockRows*k/cuts, blockRows*(k+1)/cuts
				cut.tasks = append(cut.tasks, task)
			}
		}

		var mu sync.Mutex
		got := map[int]bool{}
		err = cut.runSpans(context.Background(), func(_ int, s *blockSel) error {
			rows := new(groupBuffers).selected(s)
			mu.Lock()
			defer mu.Unlock()
			if len(rows) != s.count {
				t.Errorf("filter %d: span [%d, %d) of block %d lists %d rows, counts %d", fi, s.from, s.to, s.blk, len(rows), s.count)
			}
			for _, r := range rows {
				if int(r) < s.from || int(r) >= s.to || got[s.blk*blockRows+int(r)] {
					t.Errorf("filter %d: span [%d, %d) of block %d lists row %d", fi, s.from, s.to, s.blk, r)
				}
				got[s.blk*blockRows+int(r)] = true
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) {
			t.Fatalf("filter %d: spans list %d rows, want %d", fi, len(got), len(want))
		}

		bound, err := bindAggs(src.Schema, aggs)
		if err != nil {
			t.Fatal(err)
		}
		wantRes, err := runGlobalAggregate(context.Background(), whole, bound)
		if err != nil {
			t.Fatal(err)
		}
		gotRes, err := runGlobalAggregate(context.Background(), &cut, bound)
		if err != nil {
			t.Fatal(err)
		}
		for i := range aggs {
			if g, w := fmt.Sprint(gotRes.Vecs[i].Value(0)), fmt.Sprint(wantRes.Vecs[i].Value(0)); g != w {
				t.Errorf("filter %d: %s over spans = %s, over whole blocks %s", fi, bound[i].Name(), g, w)
			}
		}
	}
}

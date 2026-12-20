// Package exec runs queries over segments: it binds a plan.Query to a
// schema, prunes and filters blocks, and projects or aggregates the rows
// that survive, from several goroutines.
//
// It never sees the writer's state, only a Source.
package exec

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// Source is what a query reads: the parts it scans and the schema its
// names bind to.
type Source struct {
	Schema *schema.Schema
	Parts  []format.Part
}

func (src Source) rows() int {
	n := 0
	for _, p := range src.Parts {
		n += int(p.Seg.Footer.Rows)
		if p.Deleted != nil {
			n -= p.Deleted.Count()
		}
	}
	return n
}

// Run runs q over src.
func Run(ctx context.Context, src Source, q *plan.Query, parallelism int) (*Table, error) {
	root, err := bindFilter(src.Schema, q.Filter)
	if err != nil {
		return nil, err
	}
	sc, err := newScan(src, root, parallelism)
	if err != nil {
		return nil, err
	}
	if q.IsAggregate() {
		return runAggregate(ctx, sc, q)
	}
	return runSelect(ctx, sc, q)
}

// Count returns the number of rows filter selects. Without a filter it
// reads only segment footers.
func Count(ctx context.Context, src Source, filter plan.Expr, parallelism int) (int64, error) {
	root, err := bindFilter(src.Schema, filter)
	if err != nil {
		return 0, err
	}
	if root.kind == nodeTrue {
		return int64(src.rows()), nil
	}
	sc, err := newScan(src, root, parallelism)
	if err != nil {
		return 0, err
	}
	counts := make([]int64, sc.parallelism)
	err = sc.run(ctx, func(w int, s *blockSel) error {
		counts[w] += int64(s.count)
		return nil
	}, nil)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, c := range counts {
		total += c
	}
	return total, nil
}

// MatchRows returns, for each part of src, the rows filter selects that
// are not deleted yet, or nil where it selects none.
func MatchRows(ctx context.Context, src Source, filter plan.Expr, parallelism int) ([]bitset.Bits, error) {
	root, err := bindFilter(src.Schema, filter)
	if err != nil {
		return nil, err
	}
	sc, err := newScan(src, root, parallelism)
	if err != nil {
		return nil, err
	}
	hits := make([]bitset.Bits, len(sc.tasks))
	err = sc.run(ctx, func(_ int, s *blockSel) error {
		if s.bits == nil {
			hits[s.index] = bitset.Ones(s.rows)
		} else {
			hits[s.index] = s.bits.Clone()
		}
		return nil
	}, nil)
	if err != nil {
		return nil, err
	}
	index := make(map[*format.Part]int, len(src.Parts))
	for i := range src.Parts {
		index[&src.Parts[i]] = i
	}
	out := make([]bitset.Bits, len(src.Parts))
	for i, h := range hits {
		if h == nil {
			continue
		}
		t := &sc.tasks[i]
		p := index[t.part]
		if out[p] == nil {
			out[p] = bitset.New(int(t.part.Seg.Footer.Rows))
		}
		start := t.blk * int(t.part.Seg.Footer.BlockRows)
		h.ForEach(func(r int) { out[p].Set(start + r) })
	}
	return out, nil
}

// blockTask is one block of one part, or a span of its rows: the unit of
// parallel work.
type blockTask struct {
	index int
	part  *format.Part
	plan  *segPlan
	blk   int
	rows  int
	// from and to bound the rows of the block the task visits: all of
	// them unless splitBlocks cut the block.
	from, to int
	// filter is the filter's selection of the block, which its spans
	// share, or nil when the task evaluates the filter itself.
	filter *blockFilter
}

// blockFilter is the rows of a block the filter selects, evaluated by
// the first of the block's spans to run. Too few rows to share out, and
// the span that starts the block takes them all: isWhole is then set.
type blockFilter struct {
	once    sync.Once
	kind    selKind
	bits    bitset.Bits
	err     error
	isWhole bool
	// from and to bound the rows of the task the spans were cut from.
	from, to int
}

// evaluate evaluates sc's filter over t's block, once for all its spans.
func (f *blockFilter) evaluate(sc *scan, t *blockTask) {
	f.once.Do(func() {
		f.kind, f.bits, f.err = sc.evalFilter(t, &scratch{words: bitset.Words(t.rows)})
		f.isWhole = f.kind == selSome && f.bits.Count() < 2*minSpanRows
	})
}

// blockSel is the selected rows of a task. bits is nil when every row is
// selected; it is owned by the worker and valid only during the visit.
type blockSel struct {
	*blockTask
	bits  bitset.Bits
	count int
}

func (s *blockSel) segment() *format.Segment { return s.plan.seg }

type scan struct {
	schema      *schema.Schema
	root        *node
	parallelism int
	tasks       []blockTask
}

func newScan(src Source, root *node, parallelism int) (*scan, error) {
	sc := &scan{schema: src.Schema, root: root, parallelism: parallelism}
	for i := range src.Parts {
		p := &src.Parts[i]
		plan, err := compileSegment(p.Seg, root)
		if err != nil {
			return nil, err
		}
		if plan.isNone {
			continue
		}
		f := p.Seg.Footer
		for b := 0; b < f.NumBlocks(); b++ {
			n := f.BlockLen(b)
			sc.tasks = append(sc.tasks, blockTask{index: len(sc.tasks), part: p, plan: plan, blk: b, rows: n, to: n})
		}
	}
	return sc, nil
}

// tasksPerWorker is how many tasks per worker a scan needs for the
// workers to finish close together: a worker that starts late, or runs
// on a slower core, then leaves at most a small task for the others.
const tasksPerWorker = 4

// minSpanRows is the fewest rows splitBlocks gives a task.
const minSpanRows = 16 << 10

// splitBlocks cuts blocks into spans of rows when the scan has too few
// tasks to keep its workers busy to the end: db1's 16 blocks of 64K rows
// on 10 workers leave most of them idle for the last block's time. A
// block the statistics rule out stays whole, and does not count among
// the blocks to share the workers. The spans of a block the filter must
// be evaluated on share one evaluation, which is per block. It returns a
// copy of sc, whose spans only runSpans spares a bitmap.
func (sc *scan) splitBlocks() *scan {
	want := tasksPerWorker * sc.parallelism
	if len(sc.tasks) == 0 || len(sc.tasks) >= want {
		return sc
	}
	kinds := make([]selKind, len(sc.tasks))
	live := 0
	for i := range sc.tasks {
		t := &sc.tasks[i]
		kinds[i] = (&blockEval{plan: t.plan, blk: t.blk, rows: t.rows}).prune(sc.root)
		if kinds[i] != selNone {
			live++
		}
	}
	if live == 0 {
		return sc
	}
	pieces := (want + live - 1) / live
	spans := make([]int, len(sc.tasks))
	blocks := make([]blockTask, len(sc.tasks))
	total := 0
	for i, t := range sc.tasks {
		spans[i] = 1
		if k := min(pieces, (t.to-t.from)/minSpanRows); k >= 2 && kinds[i] != selNone {
			spans[i] = k
			if kinds[i] != selAll {
				t.filter = &blockFilter{from: t.from, to: t.to}
			}
		}
		blocks[i] = t
		total += spans[i]
	}
	split := *sc
	split.tasks = make([]blockTask, 0, total)
	for from := 0; from < len(blocks); {
		to := from + 1
		for to < len(blocks) && blocks[to].part == blocks[from].part {
			to++
		}
		split.tasks = appendSpans(split.tasks, blocks[from:to], spans[from:to])
		from = to
	}
	return &split
}

// appendSpans appends to tasks the spans of the blocks of one part, cut
// into spans[i] each, the blocks' first spans first and so on: the
// workers then evaluate the filters of different blocks at once instead
// of waiting on each other's, and keep to one part, whose arrays they
// ready on entering it.
func appendSpans(tasks, blocks []blockTask, spans []int) []blockTask {
	for j := 0; j < slices.Max(spans); j++ {
		for i, t := range blocks {
			k := spans[i]
			if j >= k {
				continue
			}
			n := t.to - t.from
			t.index, t.from, t.to = len(tasks), t.from+n*j/k, t.from+n*(j+1)/k
			tasks = append(tasks, t)
		}
	}
	return tasks
}

// run evaluates the filter on every block and calls visit with the
// selected rows of each non-empty block, from parallelism goroutines.
// worker identifies the calling goroutine so visit can keep per-worker
// state without locks. Tasks are handed out in storage order; once isDone
// reports true no further tasks start. A span of a block comes with a
// bitmap of its rows, so visit may take every selection as its block's.
func (sc *scan) run(ctx context.Context, visit func(worker int, s *blockSel) error, isDone func() bool) error {
	return sc.runTasks(ctx, visit, isDone, false)
}

// runSpans is run for a visitor that reads only rows [from, to) of a
// selection without a bitmap, sparing a span its bitmap.
func (sc *scan) runSpans(ctx context.Context, visit func(worker int, s *blockSel) error) error {
	return sc.runTasks(ctx, visit, nil, true)
}

func (sc *scan) runTasks(ctx context.Context, visit func(worker int, s *blockSel) error, isDone func() bool, spans bool) error {
	workers := min(sc.parallelism, len(sc.tasks))
	if workers == 0 {
		return nil
	}
	maxWords := 0
	for _, t := range sc.tasks {
		maxWords = max(maxWords, bitset.Words(int(t.part.Seg.Footer.BlockRows)))
	}
	var next atomic.Int64
	var firstErr error
	var errOnce sync.Once
	var failed atomic.Bool
	setErr := func(err error) {
		errOnce.Do(func() { firstErr = err })
		failed.Store(true)
	}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Go(func() {
			scr := &scratch{words: maxWords}
			for !failed.Load() {
				if isDone != nil && isDone() {
					return
				}
				if err := ctx.Err(); err != nil {
					setErr(err)
					return
				}
				i := int(next.Add(1) - 1)
				if i >= len(sc.tasks) {
					return
				}
				if err := sc.runTask(&sc.tasks[i], w, scr, visit, spans); err != nil {
					setErr(err)
					return
				}
			}
		})
	}
	wg.Wait()
	return firstErr
}

// liveRows returns the rows of t's block that are not deleted when the
// filter has predicates and the block has deletions, and nil otherwise:
// a predicate must not fail on a row the query cannot see.
func (sc *scan) liveRows(t *blockTask, scr *scratch) bitset.Bits {
	del := t.part.Deleted
	if !sc.root.hasPredicate || del == nil {
		return nil
	}
	deleted := del.Slice(t.blk*int(t.part.Seg.Footer.BlockRows), t.rows)
	if !deleted.Any() {
		return nil
	}
	live := scr.get(bitset.Words(t.rows))
	kernel.Fill(live, t.rows)
	live.AndNot(deleted)
	return live
}

// evalFilter returns the rows of t's block the filter selects, evaluating
// its predicates over only the block's live rows.
func (sc *scan) evalFilter(t *blockTask, scr *scratch) (selKind, bitset.Bits, error) {
	ev := &blockEval{plan: t.plan, blk: t.blk, rows: t.rows, sc: scr}
	live := sc.liveRows(t, scr)
	defer scr.put(live)
	return ev.evalWithin(sc.root, live)
}

func (sc *scan) runTask(t *blockTask, worker int, scr *scratch, visit func(int, *blockSel) error, spans bool) error {
	if f := t.filter; f != nil {
		f.evaluate(sc, t)
		if f.isWhole {
			if t.from != f.from {
				return nil
			}
			whole := *t
			whole.from, whole.to = f.from, f.to
			t = &whole
		}
	}
	kind, bits, err := sc.filterTask(t, scr)
	if err != nil {
		return err
	}
	if kind == selNone {
		return nil
	}
	if del := t.part.Deleted; del != nil {
		start := t.blk * int(t.part.Seg.Footer.BlockRows)
		deleted := del.Slice(start, t.rows)
		if deleted.Any() {
			if bits == nil {
				bits = scr.get(bitset.Words(t.rows))
				kernel.Fill(bits, t.rows)
			}
			bits.AndNot(deleted)
		}
	}
	if t.from != 0 || t.to != t.rows {
		if bits == nil && !spans {
			bits = scr.get(bitset.Words(t.rows))
			kernel.Fill(bits, t.rows)
		}
		if bits != nil {
			bits.KeepRange(t.from, t.to)
		}
	}
	s := &blockSel{blockTask: t, bits: bits, count: t.to - t.from}
	defer scr.put(bits)
	if bits != nil {
		s.count = bits.Count()
		if s.count == t.rows {
			// Every row survived: dropping the bitmap lets consumers take
			// their whole-block fast paths.
			s.bits = nil
		}
	}
	if s.count == 0 {
		return nil
	}
	return visit(worker, s)
}

// filterTask returns the rows of t's block the filter selects, in a
// bitmap of scr when some are.
func (sc *scan) filterTask(t *blockTask, scr *scratch) (selKind, bitset.Bits, error) {
	f := t.filter
	if f == nil {
		return sc.evalFilter(t, scr)
	}
	f.evaluate(sc, t)
	if f.bits == nil {
		return f.kind, nil, f.err
	}
	bits := scr.get(len(f.bits))
	copy(bits, f.bits)
	return f.kind, bits, nil
}

package columnardb

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// source is what a query reads: the parts it scans and the schema its
// names bind to.
type source struct {
	schema *schema.Schema
	parts  []part
}

// part is one segment of a source: committed, or rows still in memory.
type part struct {
	seg     *format.Segment
	deleted bitset.Bits
}

func (src source) rows() int {
	n := 0
	for _, p := range src.parts {
		n += int(p.seg.Footer.Rows)
		if p.deleted != nil {
			n -= p.deleted.Count()
		}
	}
	return n
}

// execute runs q over src.
func execute(ctx context.Context, src source, q *plan.Query, parallelism int) (*table, error) {
	root, err := bindFilter(src.schema, q.Filter)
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

// countSelected returns the number of rows filter selects. Without a filter
// it reads only segment footers.
func countSelected(ctx context.Context, src source, filter plan.Expr, parallelism int) (int64, error) {
	root, err := bindFilter(src.schema, filter)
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

// matchRows returns, for each part of src, the rows filter selects that
// are not deleted yet, or nil where it selects none.
func matchRows(ctx context.Context, src source, filter plan.Expr, parallelism int) ([]bitset.Bits, error) {
	root, err := bindFilter(src.schema, filter)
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
	index := make(map[*part]int, len(src.parts))
	for i := range src.parts {
		index[&src.parts[i]] = i
	}
	out := make([]bitset.Bits, len(src.parts))
	for i, h := range hits {
		if h == nil {
			continue
		}
		t := &sc.tasks[i]
		p := index[t.part]
		if out[p] == nil {
			out[p] = bitset.New(int(t.part.seg.Footer.Rows))
		}
		start := t.blk * int(t.part.seg.Footer.BlockRows)
		h.ForEach(func(r int) { out[p].Set(start + r) })
	}
	return out, nil
}

// blockTask is one block of one part: the unit of parallel work.
type blockTask struct {
	index int
	part  *part
	plan  *segPlan
	blk   int
	rows  int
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

func newScan(src source, root *node, parallelism int) (*scan, error) {
	sc := &scan{schema: src.schema, root: root, parallelism: parallelism}
	for i := range src.parts {
		p := &src.parts[i]
		plan, err := compileSegment(p.seg, root)
		if err != nil {
			return nil, err
		}
		if plan.isNone {
			continue
		}
		f := p.seg.Footer
		for b := 0; b < f.NumBlocks(); b++ {
			sc.tasks = append(sc.tasks, blockTask{index: len(sc.tasks), part: p, plan: plan, blk: b, rows: f.BlockLen(b)})
		}
	}
	return sc, nil
}

// run evaluates the filter on every block and calls visit with the
// selected rows of each non-empty block, from parallelism goroutines.
// worker identifies the calling goroutine so visit can keep per-worker
// state without locks. Tasks are handed out in storage order; once isDone
// reports true no further tasks start.
func (sc *scan) run(ctx context.Context, visit func(worker int, s *blockSel) error, isDone func() bool) error {
	workers := min(sc.parallelism, len(sc.tasks))
	if workers == 0 {
		return nil
	}
	maxWords := 0
	for _, t := range sc.tasks {
		maxWords = max(maxWords, bitset.Words(int(t.part.seg.Footer.BlockRows)))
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
				if err := sc.runTask(&sc.tasks[i], w, scr, visit); err != nil {
					setErr(err)
					return
				}
			}
		})
	}
	wg.Wait()
	return firstErr
}

func (sc *scan) runTask(t *blockTask, worker int, scr *scratch, visit func(int, *blockSel) error) error {
	ev := &blockEval{plan: t.plan, blk: t.blk, rows: t.rows, sc: scr}
	kind, bits, err := ev.eval(sc.root)
	if err != nil {
		return err
	}
	if kind == selNone {
		return nil
	}
	if del := t.part.deleted; del != nil {
		start := t.blk * int(t.part.seg.Footer.BlockRows)
		deleted := del.Slice(start, t.rows)
		if deleted.Any() {
			if bits == nil {
				bits = scr.get(bitset.Words(t.rows))
				kernel.Fill(bits, t.rows)
			}
			bits.AndNot(deleted)
		}
	}
	s := &blockSel{blockTask: t, bits: bits, count: t.rows}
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

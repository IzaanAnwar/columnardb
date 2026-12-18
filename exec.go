package columnardb

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
)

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
	snap        *snapshot
	root        *node
	parallelism int
	tasks       []blockTask
}

func newScan(snap *snapshot, root *node, parallelism int) (*scan, error) {
	sc := &scan{snap: snap, root: root, parallelism: parallelism}
	for i := range snap.parts {
		p := &snap.parts[i]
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

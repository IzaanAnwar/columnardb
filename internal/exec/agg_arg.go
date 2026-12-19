package exec

import (
	"fmt"
	"math"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// compileArg binds a's argument, an expression of columns.
func compileArg(s *schema.Schema, a plan.Agg) (*batchExpr, error) {
	var cols []string
	if err := exprColumns(a.Arg, &cols); err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("%s is not supported yet: an aggregate's expression must use a column", a.Name())
	}
	for _, c := range cols {
		if _, ok := s.Lookup(c); !ok {
			return nil, fmt.Errorf("%w: %s", plan.ErrUnknownColumn, a.Name())
		}
	}
	return compileExpr(s, a.Arg)
}

// followsColumn reports whether the expression reads one column and is
// null exactly where that column is, so that the column's validity and
// statistics select the rows it has values at.
func (e *batchExpr) followsColumn() bool { return !e.hasCase && len(e.cols) == 1 }

// columnsIn returns the positions in seg of the columns e reads.
func (sc *exprScratch) columnsIn(e *batchExpr, seg *format.Segment) []int {
	if sc.colSeg != seg {
		sc.colSeg = seg
		sc.cols = resize(sc.cols, len(e.cols))
		for i, c := range e.cols {
			sc.cols[i] = seg.ColumnIndex(c.Name)
		}
	}
	return sc.cols
}

// evalValid evaluates e at rows of block blk of seg and keeps its values
// that are not null, with gids, when not nil, of their rows.
func (e *batchExpr) evalValid(seg *format.Segment, blk int, rows []int32, gids []uint32, sc *exprScratch) (batchValues, []uint32, error) {
	v, err := e.evalRows(seg, blk, sc.columnsIn(e, seg), rows, sc)
	if err != nil || v.valid == nil {
		return v, gids, err
	}
	sc.keptGids = sc.keptGids[:0]
	out := batchValues{}
	if v.floats != nil {
		out.floats = sc.keptFlts[:0]
	} else {
		out.ints = sc.keptInts[:0]
	}
	v.valid.ForEach(func(i int) {
		if v.floats != nil {
			out.floats = append(out.floats, v.floats[i])
		} else {
			out.ints = append(out.ints, v.ints[i])
		}
		if gids != nil {
			sc.keptGids = append(sc.keptGids, gids[i])
		}
	})
	sc.keptFlts, sc.keptInts = out.floats, out.ints
	if gids != nil {
		gids = sc.keptGids
	}
	return out, gids, nil
}

// eval gathers the values of an aggregate argument's one column, column
// col of seg, at rows of its chunk cv, which must all be non-null, and
// evaluates the expression over them.
func (e *batchExpr) eval(seg *format.Segment, col int, cv format.ChunkView, rows []int32, sc *exprScratch) (batchValues, error) {
	sc.enter(e, seg)
	if e.cols[0].Type == schema.TypeString {
		if err := sc.gatherStrings(0, seg, col, cv, rows); err != nil {
			return batchValues{}, err
		}
	} else {
		sc.gather(0, e.cols[0].Type, cv, rows)
	}
	sc.active = nil
	return e.evalNode(e.root, len(rows), sc)
}

// exprScratches gives each expression a scratch of its own while a worker
// runs, so that what it memoises for a segment serves every block of it.
type exprScratches map[*batchExpr]*exprScratch

func (m *exprScratches) get(e *batchExpr) *exprScratch {
	sc := (*m)[e]
	if sc == nil {
		if *m == nil {
			*m = exprScratches{}
		}
		sc = exprScratchPool.Get().(*exprScratch)
		(*m)[e] = sc
	}
	return sc
}

// release returns the scratches to the pool.
func (m exprScratches) release() {
	for _, sc := range m {
		putScratch(sc)
	}
	clear(m)
}

// updateArgBlock folds the values of a's argument at the selected rows of
// one block into acc.
func (b *boundAgg) updateArgBlock(acc *accumulator, s *blockSel, tmp bitset.Bits, scs *exprScratches) error {
	if !b.expr.followsColumn() {
		return b.updateArgRows(acc, s, scs)
	}
	seg := s.segment()
	col := seg.ColumnIndex(b.expr.cols[0].Name)
	if b.expr.isNull || col < 0 || !seg.Footer.Columns[col].Chunks[s.blk].HasStats {
		return nil
	}
	cv, err := seg.Chunk(col, s.blk)
	if err != nil {
		return err
	}
	eff, cnt := effectiveSel(s, cv, tmp)
	if cnt == 0 {
		return nil
	}
	sc := scs.get(b.expr)
	sc.rows = selectedRows(eff, s.rows, sc.rows)
	all := sc.rows
	for start := 0; start < len(all); start += groupBatchRows {
		v, err := b.expr.eval(seg, col, cv, all[start:min(start+groupBatchRows, len(all))], sc)
		if err != nil {
			return err
		}
		acc.addValues(b.Fn, v)
	}
	return nil
}

// updateArgRows folds into acc the values of a's argument, any
// expression, at the selected rows of one block.
func (b *boundAgg) updateArgRows(acc *accumulator, s *blockSel, scs *exprScratches) error {
	if b.expr.isNull {
		return nil
	}
	sc := scs.get(b.expr)
	sc.rows = selectedRows(s.bits, s.rows, sc.rows)
	all := sc.rows
	for start := 0; start < len(all); start += groupBatchRows {
		v, _, err := b.expr.evalValid(s.segment(), s.blk, all[start:min(start+groupBatchRows, len(all))], nil, sc)
		if err != nil {
			return err
		}
		acc.addValues(b.Fn, v)
	}
	return nil
}

func (a *accumulator) addValues(fn plan.AggFunc, v batchValues) {
	needsSum := fn == plan.AggSum || fn == plan.AggAvg
	needsRange := fn == plan.AggMin || fn == plan.AggMax
	if v.floats != nil {
		a.count += int64(len(v.floats))
		if needsSum {
			sum, _ := kernel.SumFloatSelected(v.floats, nil)
			a.fsum.Merge(sum)
		}
		if needsRange && len(v.floats) > 0 {
			lo, hi := v.floats[0], v.floats[0]
			for _, x := range v.floats {
				lo, hi = math.Min(lo, x), math.Max(hi, x)
			}
			a.mergeFloatRange(lo, hi)
		}
		return
	}
	a.count += int64(len(v.ints))
	if needsSum {
		var sum kernel.Int128
		for _, x := range v.ints {
			sum.Add(x)
		}
		a.isum.Merge(sum)
	}
	if needsRange && len(v.ints) > 0 {
		lo, hi := v.ints[0], v.ints[0]
		for _, x := range v.ints {
			lo, hi = min(lo, x), max(hi, x)
		}
		a.mergeIntRange(lo, hi)
	}
}

// updateArg folds the values of the argument of sl's aggregate at rows of
// block blk, whose groups are gids, into their groups.
func (w *groupWorker) updateArg(sl *stateSlot, blk int, rows []int32, gids []uint32) error {
	a := sl.agg
	if !a.expr.followsColumn() {
		if a.expr.isNull {
			return nil
		}
		v, gids, err := a.expr.evalValid(w.seg, blk, rows, gids, w.argScratch.get(a.expr))
		if err != nil {
			return err
		}
		w.addValues(sl, gids, v)
		return nil
	}
	col := w.seg.ColumnIndex(a.expr.cols[0].Name)
	if a.expr.isNull || col < 0 || !w.seg.Footer.Columns[col].Chunks[blk].HasStats {
		return nil
	}
	cv, err := w.seg.Chunk(col, blk)
	if err != nil {
		return err
	}
	b := w.buf
	b.vrows, b.vgids = resize(b.vrows, len(rows)), resize(b.vgids, len(gids))
	rows, gids = keepValid(format.Words(cv.Valid), rows, gids, b.vrows, b.vgids)
	v, err := a.expr.eval(w.seg, col, cv, rows, w.argScratch.get(a.expr))
	if err != nil {
		return err
	}
	w.addValues(sl, gids, v)
	return nil
}

func (w *groupWorker) addValues(sl *stateSlot, gids []uint32, v batchValues) {
	if v.floats != nil {
		w.states.addFloats(sl, gids, v.floats)
	} else {
		w.states.addInts(sl, gids, v.ints)
	}
}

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

// compileArg binds a's argument, an expression of exactly one column.
func compileArg(s *schema.Schema, a plan.Agg) (*batchExpr, error) {
	var cols []string
	if err := exprColumns(a.Arg, &cols); err != nil {
		return nil, err
	}
	if len(cols) != 1 {
		return nil, fmt.Errorf("%s is not supported yet: an aggregate's expression must use exactly one column", a.Name())
	}
	if _, ok := s.Lookup(cols[0]); !ok {
		return nil, fmt.Errorf("%w: %s", plan.ErrUnknownColumn, a.Name())
	}
	return compileExpr(s, a.Arg)
}

// eval gathers the values of an aggregate argument's one column at rows
// of cv, which must all be non-null, and evaluates the expression over
// them.
func (e *batchExpr) eval(cv format.ChunkView, rows []int32, sc *exprScratch) (batchValues, error) {
	sc.gather(0, e.cols[0].Type, cv, rows)
	sc.valid = nil
	return e.evalNode(e.root, len(rows), sc)
}

// updateArgBlock folds the values of a's argument at the selected rows of
// one block into acc.
func (b *boundAgg) updateArgBlock(acc *accumulator, s *blockSel, tmp bitset.Bits) error {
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
	sc := exprScratchPool.Get().(*exprScratch)
	defer exprScratchPool.Put(sc)
	sc.rows = selectedRows(eff, s.rows, sc.rows)
	all := sc.rows
	for start := 0; start < len(all); start += groupBatchRows {
		v, err := b.expr.eval(cv, all[start:min(start+groupBatchRows, len(all))], sc)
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
	sc := exprScratchPool.Get().(*exprScratch)
	defer exprScratchPool.Put(sc)
	v, err := a.expr.eval(cv, rows, sc)
	if err != nil {
		return err
	}
	if v.floats != nil {
		w.states.addFloats(sl, gids, v.floats)
	} else {
		w.states.addInts(sl, gids, v.ints)
	}
	return nil
}

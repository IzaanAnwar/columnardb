package exec

import (
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// update folds the rows of block blk, whose groups are gids, into the
// state of aggregate sl.
func (w *groupWorker) update(sl *stateSlot, blk int, rows []int32, gids []uint32) error {
	a := sl.agg
	st := w.states
	small := w.groups <= smallGroups
	if a.Fn == plan.AggCountAll {
		w.addCounts(sl, gids, small)
		return nil
	}
	if a.expr != nil {
		return w.updateArg(sl, blk, rows, gids)
	}
	col := w.seg.ColumnIndex(a.col.Name)
	if col < 0 || !w.seg.Footer.Columns[col].Chunks[blk].HasStats {
		return nil
	}
	cv, err := w.seg.Chunk(col, blk)
	if err != nil {
		return err
	}
	b := w.buf
	b.vrows, b.vgids = resize(b.vrows, len(rows)), resize(b.vgids, len(gids))
	rows, gids = keepValid(format.Words(cv.Valid), rows, gids, b.vrows, b.vgids)
	if a.Fn == plan.AggCount {
		w.addCounts(sl, gids, small)
		return nil
	}
	switch t := a.col.Type; t {
	case schema.TypeFloat64:
		b.floats = resize(b.floats, len(rows))
		format.GatherFloats(cv, rows, b.floats)
		st.addFloats(sl, gids, b.floats)
	case schema.TypeString:
		return w.updateStrings(sl, col, cv, rows, gids)
	default:
		b.tmp = resize(b.tmp, len(rows))
		b.ints = resize(b.ints, len(rows))
		base := uint64(cv.Base)
		if t == schema.TypeBool {
			gatherBools(cv, rows, b.tmp)
			base = 0
		} else {
			gatherOffsets(cv, rows, b.tmp)
		}
		if small && sl.kind == stateIntSum && (cv.Enc == format.EncConst || cv.Width <= 4) {
			b.small.add(gids, b.tmp)
			st.foldIntSums(sl, &b.small, w.groups, int64(base))
			return nil
		}
		for i, off := range b.tmp {
			b.ints[i] = int64(base + off)
		}
		st.addInts(sl, gids, b.ints)
	}
	return nil
}

// updateStrings serves min and max of strings, the only string aggregates
// that look at values.
func (w *groupWorker) updateStrings(sl *stateSlot, col int, cv format.ChunkView, rows []int32, gids []uint32) error {
	var dict *format.Dict
	if w.seg.Footer.Columns[col].StrKind == format.StrDict {
		var err error
		if dict, err = w.seg.Dict(col); err != nil {
			return err
		}
	}
	get := format.StringBytesReader(cv, dict)
	for i, r := range rows {
		w.states.addString(sl, gids[i], get(int(r)))
	}
	return nil
}

func (w *groupWorker) addCounts(sl *stateSlot, gids []uint32, small bool) {
	if !small {
		w.states.addCounts(sl, gids)
		return
	}
	w.buf.small.count(gids)
	w.states.foldCounts(sl, &w.buf.small, w.groups)
}

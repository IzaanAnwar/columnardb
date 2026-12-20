package exec

import (
	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

type selKind uint8

const (
	selUnknown selKind = iota
	selNone
	selAll
	selSome
)

// scratch recycles selection bitmaps within one worker, so a scan
// allocates a handful of bitmaps instead of one per block and leaf. It
// also holds the worker's state for evaluating predicates.
type scratch struct {
	words int
	free  []bitset.Bits
	rows  []int32
	exprs map[*predicate]*exprScratch
}

// get returns a bitmap of exactly words words, so a short last block never
// sees stale bits past its end.
func (s *scratch) get(words int) bitset.Bits {
	if n := len(s.free); n > 0 {
		b := s.free[n-1]
		s.free = s.free[:n-1]
		return b[:words]
	}
	return make(bitset.Bits, words, s.words)
}

func (s *scratch) put(b bitset.Bits) {
	if b != nil {
		s.free = append(s.free, b)
	}
}

type blockEval struct {
	plan *segPlan
	blk  int
	rows int
	sc   *scratch
	// leaves, when set, keeps the block's column leaves for evaluations
	// of the filter after this one.
	leaves *leafMemo
}

func (e *blockEval) chunk(sl *segLeaf) *format.Chunk {
	return &e.plan.seg.Footer.Columns[sl.col].Chunks[e.blk]
}

// prune decides from block statistics alone.
func (e *blockEval) prune(n *node) selKind {
	switch n.kind {
	case nodeTrue:
		return selAll
	case nodeFalse:
		return selNone
	case nodeLeaf:
		return e.pruneLeaf(e.plan.leaves[n.leaf])
	}
	return combineKinds(n, e.prune)
}

func (e *blockEval) pruneLeaf(sl *segLeaf) selKind {
	if sl.pred != nil {
		return selSome
	}
	if sl.col < 0 {
		return e.plan.pruneSegmentLeaf(sl)
	}
	k := e.chunk(sl)
	if sl.kind == leafNull {
		return nullKind(sl.negate, uint64(k.Nulls), uint64(k.Rows))
	}
	if !k.HasStats {
		return selNone
	}
	hasNoNulls := k.Nulls == 0
	if sl.dict != nil {
		return negateKind(codeKind(sl, k), sl.negate, hasNoNulls)
	}
	if sl.col >= 0 && sl.leaf.col.Type == schema.TypeString {
		return selSome
	}
	return negateKind(rangeKind(sl.leaf, sl.leaf.col.Type, k.Min, k.Max), sl.negate, hasNoNulls)
}

func codeKind(sl *segLeaf, k *format.Chunk) selKind {
	switch sl.codes {
	case codeNone:
		return selNone
	case codeRange:
		lo, hi := int64(k.Min), int64(k.Max)
		return overlapKind(sl.codeLo <= lo, sl.codeHi >= hi, sl.codeHi < lo || sl.codeLo > hi)
	case codeSet:
		if k.Min == k.Max {
			if sl.codeSet.Get(int(k.Min)) {
				return selAll
			}
			return selNone
		}
	}
	return selSome
}

// eval returns the rows of the block that n selects. The bitmap, when
// returned, belongs to the caller, who gives it back with sc.put.
func (e *blockEval) eval(n *node) (selKind, bitset.Bits, error) { return e.evalWithin(n, nil) }

// evalWithin is eval for a caller that keeps only the rows of within, or
// all of them when within is nil: predicates are evaluated over those
// rows alone, so the result may lack rows outside within. A junction
// narrows within for each term to the rows still undecided: an AND to
// those its terms so far keep, which is why it evaluates its predicates
// last, and an OR to those its terms so far reject.
func (e *blockEval) evalWithin(n *node, within bitset.Bits) (selKind, bitset.Bits, error) {
	switch n.kind {
	case nodeTrue:
		return selAll, nil, nil
	case nodeFalse:
		return selNone, nil, nil
	case nodeLeaf:
		sl := e.plan.leaves[n.leaf]
		switch {
		case sl.pred != nil:
			return e.evalPredicate(sl, within)
		case e.leaves != nil:
			return e.leaves.eval(e, sl)
		}
		return e.evalLeaf(sl)
	}
	if k := e.prune(n); k != selSome {
		return k, nil, nil
	}
	isAnd := n.kind == nodeAnd
	var acc bitset.Bits
	for _, kid := range n.kids {
		k, b, err := e.evalTerm(kid, isAnd, within, acc)
		if err != nil {
			e.sc.put(acc)
			return selUnknown, nil, err
		}
		if (isAnd && k == selNone) || (!isAnd && k == selAll) {
			e.sc.put(acc)
			e.sc.put(b)
			return k, nil, nil
		}
		if k != selSome {
			continue
		}
		switch {
		case acc == nil:
			acc = b
			if isAnd && within != nil {
				acc.And(within)
			}
			continue
		case isAnd:
			acc.And(b)
		default:
			acc.Or(b)
		}
		e.sc.put(b)
	}
	if acc == nil {
		if isAnd {
			return selAll, nil, nil
		}
		return selNone, nil, nil
	}
	return selSome, acc, nil
}

// evalTerm evaluates a term of a junction, given the rows the junction's
// caller keeps and those the terms so far decide.
func (e *blockEval) evalTerm(kid *node, isAnd bool, within, acc bitset.Bits) (selKind, bitset.Bits, error) {
	switch {
	case !kid.hasPredicate || acc == nil:
		return e.evalWithin(kid, within)
	case isAnd:
		return e.evalWithin(kid, acc)
	}
	undecided := e.sc.get(bitset.Words(e.rows))
	defer e.sc.put(undecided)
	if within == nil {
		copy(undecided, acc)
		undecided.Not(e.rows)
	} else {
		copy(undecided, within)
		undecided.AndNot(acc)
	}
	return e.evalWithin(kid, undecided)
}

func (e *blockEval) evalLeaf(sl *segLeaf) (selKind, bitset.Bits, error) {
	if k := e.pruneLeaf(sl); k != selSome {
		return k, nil, nil
	}
	cv, err := e.plan.seg.Chunk(sl.col, e.blk)
	if err != nil {
		return selUnknown, nil, err
	}
	valid := format.Words(cv.Valid)
	out := e.sc.get(bitset.Words(e.rows))
	if sl.kind == leafNull {
		copy(out, valid)
		if !sl.negate {
			out.Not(e.rows)
		}
		return selSome, out, nil
	}
	matchChunk(sl, cv, e.rows, out)
	if valid != nil {
		if sl.negate {
			for i := range out {
				out[i] = valid[i] &^ out[i]
			}
		} else {
			out.And(valid)
		}
	} else if sl.negate {
		out.Not(e.rows)
	}
	return selSome, out, nil
}

// evalPredicate returns the rows of the block, among those of within or
// all of them when within is nil, that sl's predicate selects.
func (e *blockEval) evalPredicate(sl *segLeaf, within bitset.Bits) (selKind, bitset.Bits, error) {
	rows := e.sc.rows[:0]
	if within == nil {
		for r := range e.rows {
			rows = append(rows, int32(r))
		}
	} else {
		within.ForEach(func(r int) { rows = append(rows, int32(r)) })
	}
	e.sc.rows = rows
	out := e.sc.get(bitset.Words(e.rows))
	out.Reset()
	if err := sl.pred.evalBlock(e.plan.seg, e.blk, rows, sl.negate, e.sc.exprScratch(sl.pred), out); err != nil {
		e.sc.put(out)
		return selUnknown, nil, err
	}
	if !out.Any() {
		e.sc.put(out)
		return selNone, nil, nil
	}
	return selSome, out, nil
}

// exprScratch returns the worker's scratch for evaluating p.
func (s *scratch) exprScratch(p *predicate) *exprScratch {
	sc := s.exprs[p]
	if sc == nil {
		if s.exprs == nil {
			s.exprs = map[*predicate]*exprScratch{}
		}
		sc = new(exprScratch)
		s.exprs[p] = sc
	}
	return sc
}

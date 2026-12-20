package exec

import (
	"fmt"
	"math/bits"
	"slices"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// A CASE evaluates its conditions as the scan evaluates a filter, a
// block at a time into a bitmap, with the same dictionary and statistics
// shortcuts, and then each branch over the rows it is chosen for: the
// branch's errors count on those rows only, and its values are blended
// into the result there.

// caseWhen is a bound WHEN: its condition as a filter, and its value.
type caseWhen struct {
	cond *node
	then *exprNode
}

func addColumn(cols *[]string, name string) {
	if !slices.Contains(*cols, name) {
		*cols = append(*cols, name)
	}
}

// conditionColumns appends to cols the columns a condition reads.
func conditionColumns(e plan.Expr, cols *[]string) error {
	switch x := e.(type) {
	case plan.CompareExpr:
		addColumn(cols, x.Column)
	case plan.CompareScalar:
		for _, a := range x.Args {
			if err := exprColumns(a, cols); err != nil {
				return err
			}
		}
	case plan.AndExpr, plan.OrExpr:
		terms, _ := junctionTerms(x)
		for _, t := range terms {
			if err := conditionColumns(t, cols); err != nil {
				return err
			}
		}
	case plan.NotExpr:
		return conditionColumns(x.Term, cols)
	}
	return nil
}

func (e *batchExpr) caseNode(c plan.Case) (*exprNode, error) {
	n := &exprNode{col: -1, name: plan.Name(c, nil)}
	var branches []*exprNode
	for _, w := range c.Whens {
		cond, err := bindFilter(e.schema, w.Cond)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", n.name, err)
		}
		then, err := e.node(w.Then)
		if err != nil {
			return nil, err
		}
		n.whens = append(n.whens, caseWhen{cond: cond, then: then})
		n.condsPerBatch = n.condsPerBatch || cond.hasPredicate
		branches = append(branches, then)
	}
	if c.Else != nil {
		els, err := e.node(c.Else)
		if err != nil {
			return nil, err
		}
		n.els = els
		branches = append(branches, els)
	}
	typ, err := caseType(n.name, len(branches), func(i int) (schema.ColumnType, bool) { return branches[i].typ, branches[i].isNull() })
	switch {
	case err != nil:
		return nil, err
	case typ == "":
		return &exprNode{isConst: true, col: -1}, nil
	}
	n.typ, n.reg, n.memo = typ, e.regs, e.memos
	if typ == schema.TypeString {
		n.codes = newCaseCodes(branches)
	}
	e.regs += 3
	e.memos++
	e.hasCase = true
	return n, nil
}

// caseType is the type of a CASE: that of its branches that are not NULL,
// which must agree but for integers mixed with floats, which give floats.
// It is empty when every branch is NULL.
func caseType(name string, branches int, typeOf func(i int) (t schema.ColumnType, isNull bool)) (schema.ColumnType, error) {
	var t schema.ColumnType
	for i := range branches {
		bt, isNull := typeOf(i)
		isNumber := func(t schema.ColumnType) bool { return t == schema.TypeInt64 || t == schema.TypeFloat64 }
		switch {
		case isNull:
		case bt == schema.TypeBool:
			return "", fmt.Errorf("%s: a CASE of bool values is not supported yet", name)
		case t == "" || t == bt:
			t = bt
		case isNumber(t) && isNumber(bt):
			t = schema.TypeFloat64
		default:
			return "", fmt.Errorf("%s: the branches of a CASE must have one type, not %s and %s", name, t, bt)
		}
	}
	return t, nil
}

// blockCond is a condition's value over the rows of a block: kind, or,
// for selSome, bits.
type blockCond struct {
	kind selKind
	bits bitset.Bits
}

// take moves from left to take the rows of the batch, at rows of the
// block, the condition holds for, and reports whether there are any.
func (c blockCond) take(rows []int32, left, take bitset.Bits) bool {
	switch c.kind {
	case selAll:
		copy(take, left)
		clear(left)
	case selSome:
		clear(take)
		for j, r := range rows {
			if c.bits.Get(int(r)) {
				take[j>>6] |= 1 << (uint(j) & 63)
			}
		}
		take.And(left)
		left.AndNot(take)
	default:
		clear(take)
		return false
	}
	return take.Any()
}

// caseConds returns the conditions of nd over the scratch's block,
// compiling them once per segment. Conditions of columns and constants
// are evaluated once per block, over all its rows. A condition with a
// predicate, which can fail, is evaluated per batch instead, over only
// the batch's rows that use the CASE and that no earlier WHEN took, as
// SQL's CASE decides them one after another.
func (sc *exprScratch) caseConds(nd *exprNode) ([]blockCond, error) {
	m := &sc.memos[nd.memo]
	if m.seg != sc.seg {
		m.plans = m.plans[:0]
		for _, w := range nd.whens {
			p, err := compileSegment(sc.seg, w.cond)
			if err != nil {
				return nil, err
			}
			m.plans = append(m.plans, p)
		}
		m.seg, m.blk = sc.seg, -1
		// Bitmaps are sized to a segment's blocks, which differ by segment.
		m.conds = m.conds[:0]
		m.sel = scratch{words: bitset.Words(int(sc.seg.Footer.BlockRows))}
		m.leaves = leafMemo{}
	}
	if m.blk != sc.blk {
		if err := sc.blockConds(nd, m); err != nil {
			return nil, err
		}
	}
	if nd.condsPerBatch {
		return sc.batchConds(nd, m)
	}
	return m.conds, nil
}

// blockConds evaluates over the scratch's block the conditions of nd
// that have no predicate, and readies the others for batchConds.
func (sc *exprScratch) blockConds(nd *exprNode, m *nodeMemo) error {
	m.blk = -1
	for _, c := range m.conds {
		m.sel.put(c.bits)
	}
	m.leaves.reset(&m.sel)
	m.conds = resize(m.conds, len(m.plans))
	rows := sc.seg.Footer.BlockLen(sc.blk)
	for i, p := range m.plans {
		m.conds[i] = blockCond{kind: selNone}
		if p.isNone || nd.whens[i].cond.hasPredicate {
			continue
		}
		be := blockEval{plan: p, blk: sc.blk, rows: rows, sc: &m.sel}
		k, b, err := be.eval(nd.whens[i].cond)
		if err != nil {
			m.conds = m.conds[:0]
			return err
		}
		m.conds[i] = blockCond{kind: k, bits: b}
	}
	m.blk = sc.blk
	return nil
}

func (e *batchExpr) evalCase(nd *exprNode, n int, sc *exprScratch) (batchValues, error) {
	conds, err := sc.caseConds(nd)
	if err != nil {
		return batchValues{}, err
	}
	active := sc.active
	defer func() { sc.active = active }()
	left := sc.bitReg(nd.reg+1, n)
	if active == nil {
		for i := range left {
			left[i] = ^uint64(0)
		}
		left.MaskTail(n)
	} else {
		copy(left, active)
	}
	take := sc.bitReg(nd.reg+2, n)
	out := batchValues{valid: sc.bitReg(nd.reg, n)}
	clear(out.valid)
	switch {
	case nd.codes != nil && sc.inputs[nd.codes.col].table != nil:
		out.ints = sc.intReg(nd.reg, n)
		out.table = sc.codeTable(nd)
	case nd.typ == schema.TypeFloat64:
		out.floats = sc.floatReg(nd.reg, n)
	case nd.typ == schema.TypeString:
		out.strs = sc.strReg(nd.reg, n)
	default:
		out.ints = sc.intReg(nd.reg, n)
	}
	for i, w := range nd.whens {
		if !conds[i].take(sc.blkRows, left, take) {
			continue
		}
		if err := e.blend(nd, w.then, take, out, n, sc); err != nil {
			return batchValues{}, err
		}
	}
	if nd.els != nil && left.Any() {
		if err := e.blend(nd, nd.els, left, out, n, sc); err != nil {
			return batchValues{}, err
		}
	}
	return out, nil
}

// blend evaluates branch br for the rows of take and sets them in out.
func (e *batchExpr) blend(nd, br *exprNode, take bitset.Bits, out batchValues, n int, sc *exprScratch) error {
	if br.isNull() {
		return nil
	}
	if out.table != nil && br.isConst {
		blendCode(out, take, out.table.litCode(br.cs))
		return nil
	}
	sc.active = take
	v, err := e.evalNode(br, n, sc)
	if err != nil {
		return err
	}
	for wi, w := range take {
		if v.valid != nil {
			w &= v.valid[wi]
		}
		out.valid[wi] |= w
		for ; w != 0; w &= w - 1 {
			j := wi<<6 | bits.TrailingZeros64(w)
			switch {
			case out.table != nil:
				out.ints[j] = v.ints[j]
			case nd.typ == schema.TypeString && v.table != nil:
				out.strs[j] = v.table.bytes(v.ints[j])
			case nd.typ == schema.TypeString:
				out.strs[j] = v.strs[j]
			case nd.typ == schema.TypeFloat64 && v.floats == nil:
				out.floats[j] = float64(v.ints[j])
			case nd.typ == schema.TypeFloat64:
				out.floats[j] = v.floats[j]
			default:
				out.ints[j] = v.ints[j]
			}
		}
	}
	return nil
}

// caseSpan bounds a CASE's values by those of its branches.
func (e *batchExpr) caseSpan(nd *exprNode, stats func(schema.Column) (span, bool, bool)) (r span, isNull, ok bool) {
	isNull = true
	branches := make([]*exprNode, 0, len(nd.whens)+1)
	for _, w := range nd.whens {
		branches = append(branches, w.then)
	}
	if nd.els != nil {
		branches = append(branches, nd.els)
	}
	for _, b := range branches {
		br, bNull, ok := e.nodeSpan(b, stats)
		switch {
		case !ok:
			return span{}, false, false
		case bNull:
		case isNull:
			r, isNull = br, false
		default:
			r = r.union(br)
		}
	}
	return r, isNull, true
}

// batchConds evaluates nd's conditions that have a predicate for the
// scratch's batch, each over the rows of the batch in use that the WHENs
// before it did not take. The others blockConds evaluated for the block.
func (sc *exprScratch) batchConds(nd *exprNode, m *nodeMemo) ([]blockCond, error) {
	rows := sc.seg.Footer.BlockLen(sc.blk)
	open := m.sel.get(bitset.Words(rows))
	defer m.sel.put(open)
	clear(open)
	for j, r := range sc.blkRows {
		if sc.active == nil || sc.active.Get(j) {
			open.Set(int(r))
		}
	}
	for i, p := range m.plans {
		cond := nd.whens[i].cond
		if cond.hasPredicate {
			m.sel.put(m.conds[i].bits)
			m.conds[i] = blockCond{kind: selNone}
			if p.isNone || !open.Any() {
				continue
			}
			be := blockEval{plan: p, blk: sc.blk, rows: rows, sc: &m.sel, leaves: &m.leaves}
			k, b, err := be.evalWithin(cond, open)
			if err != nil {
				return nil, err
			}
			m.conds[i] = blockCond{kind: k, bits: b}
		}
		switch k := m.conds[i].kind; k {
		case selAll:
			clear(open)
		case selSome:
			open.AndNot(m.conds[i].bits)
		}
	}
	return m.conds, nil
}

// leafMemo keeps the selections of a block's column leaves, for a filter
// evaluated over the block once per batch: its column leaves, which a
// batch's rows do not narrow, are then read once per block.
type leafMemo struct {
	sels map[*segLeaf]blockCond
}

// reset forgets the leaves' selections, giving their bitmaps to sc.
func (m *leafMemo) reset(sc *scratch) {
	for _, c := range m.sels {
		sc.put(c.bits)
	}
	clear(m.sels)
}

// eval is e.evalLeaf(sl), evaluated once per block.
func (m *leafMemo) eval(e *blockEval, sl *segLeaf) (selKind, bitset.Bits, error) {
	c, ok := m.sels[sl]
	if !ok {
		k, b, err := e.evalLeaf(sl)
		if err != nil {
			return selUnknown, nil, err
		}
		if m.sels == nil {
			m.sels = map[*segLeaf]blockCond{}
		}
		c = blockCond{kind: k, bits: b}
		m.sels[sl] = c
	}
	if c.bits == nil {
		return c.kind, nil, nil
	}
	out := e.sc.get(len(c.bits))
	copy(out, c.bits)
	return c.kind, out, nil
}

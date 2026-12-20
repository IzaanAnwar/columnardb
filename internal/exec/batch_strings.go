package exec

import (
	"fmt"
	"unicode/utf8"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// A string function of a dictionary column is evaluated in the
// dictionary's domain: once per code a batch meets, not once per row.
// regexp_replace and substring keep the codes and map them to their
// results, computed as rows ask for them, and strlen reads a code's
// length from the dictionary's offsets. Such a memo lasts as long as its segment does in
// the scratch, which belongs to one worker and one expression.

// stringCall binds a call of a string function.
func (e *batchExpr) stringCall(c plan.Call) (*exprNode, error) {
	call, err := bindStringCall(c)
	if err != nil {
		return nil, err
	}
	arg, err := e.node(c.Args[0])
	if err != nil {
		return nil, err
	}
	name := plan.Name(c, nil)
	switch {
	case call.isNull || arg.isNull():
		return &exprNode{isConst: true, col: -1}, nil
	case arg.typ != schema.TypeString:
		return nil, fmt.Errorf("%s: %s needs a string, not a %s value", name, c.Fn, arg.typ)
	case arg.isConst:
		return e.constNode(call.fold(arg.cs))
	}
	n := &exprNode{typ: call.resultType(), col: -1, fn: call.fn, mapper: call.mapper, x: arg, name: name, reg: e.regs, memo: -1}
	e.regs += 2
	if call.fn != fnStrlen {
		n.memo = e.memos
		e.memos++
	}
	return n, nil
}

// fold applies the call to a constant.
func (c stringCall) fold(s []byte) any {
	switch c.fn {
	case fnStrlen:
		return int64(len(s))
	case fnLength:
		return int64(utf8.RuneCount(s))
	}
	return string(c.mapper.apply(nil, s))
}

// strScratch is the part of an exprScratch that string expressions use.
type strScratch struct {
	inStrs [][][]byte
	// tables holds the dictionary of each dictionary string input.
	tables  []codeTable
	strRegs [][][]byte
	// arena holds the batch's string map results of plain strings.
	arena []byte
	seg   *format.Segment
	memos []nodeMemo
}

// nodeMemo is what a node remembers of a segment: a string map its
// results per code of a dictionary, length its code point counts, a CASE
// its conditions, compiled for the segment and evaluated over block blk,
// and a predicate its verdicts per code.
type nodeMemo struct {
	seg   *format.Segment
	table codeTable
	runes runeCounts
	plans []*segPlan
	blk   int
	conds []blockCond
	sel   scratch
	// verdicts holds a predicate's verdict per code of verdictsOf.
	verdicts   []uint8
	verdictsOf *codeTable
}

// enter readies the scratch for a batch of e over seg.
func (sc *exprScratch) enter(e *batchExpr, seg *format.Segment) {
	sc.seg = seg
	sc.tables = atLeast(sc.tables, len(e.cols))
	sc.memos = atLeast(sc.memos, e.memos)
	sc.arena = sc.arena[:0]
}

// forget drops what the scratch holds of the segments it read, before it
// goes back to the pool, keeping the memos' arrays up to maxRetainedBytes.
func (sc *exprScratch) forget() {
	sc.seg, sc.colSeg = nil, nil
	budget := maxRetainedBytes
	for i := range sc.memos {
		m := &sc.memos[i]
		t := &m.table
		kept := nodeMemo{}
		if n := sliceBytes(t.at) + sliceBytes(t.ends) + sliceBytes(t.data) + sliceBytes(m.runes); n <= budget {
			budget -= n
			kept.table = codeTable{at: t.at[:0], ends: t.ends[:0], data: t.data[:0]}
			kept.runes = m.runes[:0]
		}
		*m = kept
	}
	clear(sc.tables)
	clear(sc.inStrs)
	clear(sc.strRegs)
	// Inputs point into the segment: without a memory map, its whole buffer.
	clear(sc.inputs)
	sc.blkRows, sc.active = nil, nil
	if cap(sc.arena) > maxRetainedBytes {
		sc.arena = nil
	}
}

func putScratch(sc *exprScratch) {
	sc.forget()
	exprScratchPool.Put(sc)
}

// gatherStrings sets input i to the strings of column col of chunk cv at
// rows: their codes when the column has a dictionary in seg.
func (sc *exprScratch) gatherStrings(i int, seg *format.Segment, col int, cv format.ChunkView, rows []int32) error {
	sc.inputs = atLeast(sc.inputs, i+1)
	if seg.Footer.Columns[col].StrKind == format.StrDict {
		d, err := seg.Dict(col)
		if err != nil {
			return err
		}
		t := &sc.tables[i]
		*t = codeTable{dict: d}
		sc.gather(i, schema.TypeInt64, cv, rows)
		sc.inputs[i].table = t
		return nil
	}
	offs, data := format.View[uint32](cv.Aux), cv.Data
	sc.inStrs = atLeast(sc.inStrs, i+1)
	strs := resize(sc.inStrs[i], len(rows))
	for j, r := range rows {
		strs[j] = data[offs[r]:offs[r+1]:offs[r+1]]
	}
	sc.inStrs[i] = strs
	sc.inputs[i] = batchValues{strs: strs}
	return nil
}

func (sc *exprScratch) strReg(r, n int) [][]byte {
	sc.strRegs = atLeast(sc.strRegs, r+1)
	sc.strRegs[r] = resize(sc.strRegs[r], n)
	return sc.strRegs[r]
}

func (sc *exprScratch) constStrings(r, n int, s []byte) [][]byte {
	out := sc.strReg(r, n)
	for i := range out {
		out[i] = s
	}
	return out
}

// memo returns nd's memo over the codes of src, reset when the segment
// changed.
func (sc *exprScratch) memo(nd *exprNode, src *codeTable) *nodeMemo {
	m := &sc.memos[nd.memo]
	if m.seg != sc.seg {
		m.seg = sc.seg
		if nd.mapper != nil {
			m.table.reset(src, nd.mapper)
		} else {
			m.runes = resize(m.runes, src.len())
			clear(m.runes)
		}
	}
	m.table.src = src
	return m
}

// stringLengths evaluates strlen or length of x at the rows of used, or
// every row when used is nil: null rows' codes may lie outside the
// dictionary.
func stringLengths(nd *exprNode, x batchValues, n int, used bitset.Bits, sc *exprScratch) batchValues {
	out := sc.intReg(nd.reg, n)
	valid := used
	switch {
	case x.table == nil && nd.fn == fnStrlen:
		for i, s := range x.strs[:n] {
			out[i] = int64(len(s))
		}
	case x.table == nil:
		for i, s := range x.strs[:n] {
			out[i] = int64(utf8.RuneCount(s))
		}
	case nd.fn == fnStrlen:
		for i, code := range x.ints[:n] {
			out[i] = 0
			if valid == nil || valid.Get(i) {
				out[i] = int64(x.table.byteLen(code))
			}
		}
	default:
		runes := sc.memo(nd, x.table).runes
		for i, code := range x.ints[:n] {
			out[i] = 0
			if valid == nil || valid.Get(i) {
				out[i] = runes.count(x.table, code)
			}
		}
	}
	return batchValues{ints: out}
}

// mapStrings evaluates a string map, as regexp_replace, of x at the rows
// of used, or every row when used is nil: over codes, as the same codes
// of nd's memo, which computes a code's string when a row asks for it.
func mapStrings(nd *exprNode, x batchValues, n int, used bitset.Bits, sc *exprScratch) batchValues {
	if x.table != nil {
		return batchValues{ints: x.ints, table: &sc.memo(nd, x.table).table}
	}
	out := sc.strReg(nd.reg, n)
	valid := used
	for i, s := range x.strs[:n] {
		out[i] = nil
		if valid == nil || valid.Get(i) {
			start := len(sc.arena)
			sc.arena = nd.mapper.apply(sc.arena, s)
			out[i] = sc.arena[start:len(sc.arena):len(sc.arena)]
		}
	}
	return batchValues{strs: out}
}

// codeInput returns the input whose dictionary codes the values of a
// string expression are, or -1 when they are not codes.
func (e *batchExpr) codeInput() int {
	nd := e.root
	for nd.mapper != nil {
		nd = nd.x
	}
	if nd.col < 0 || nd.typ != schema.TypeString {
		return -1
	}
	return nd.col
}

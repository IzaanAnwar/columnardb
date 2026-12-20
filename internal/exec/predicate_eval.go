package exec

import (
	"bytes"
	"math/bits"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
)

// truthBits are the rows of a batch a condition is true for and those it
// is false for; it is neither for the others, where it is null.
type truthBits struct {
	isTrue, isFalse bitset.Bits
}

// evalBlock sets in out the rows among rows, of block blk of seg, that
// the predicate is true for, or false for when negate is set.
func (p *predicate) evalBlock(seg *format.Segment, blk int, rows []int32, negate bool, sc *exprScratch, out bitset.Bits) error {
	cols := sc.columnsIn(p.expr, seg)
	for start := 0; start < len(rows); start += groupBatchRows {
		batch := rows[start:min(start+groupBatchRows, len(rows))]
		if err := p.expr.load(seg, blk, cols, batch, sc); err != nil {
			return err
		}
		t, err := p.evalBatch(len(batch), sc)
		if err != nil {
			return err
		}
		picked := t.isTrue
		if negate {
			picked = t.isFalse
		}
		setRows(out, picked, batch)
	}
	return nil
}

// setRows sets in out the rows of batch whose bits are set in picked: a
// word at a time when the batch is a whole run of rows from a word's
// start, as when a predicate reads every row of a block.
func setRows(out, picked bitset.Bits, batch []int32) {
	first := int(batch[0])
	if first&63 == 0 && int(batch[len(batch)-1])-first == len(batch)-1 {
		copy(out[first>>6:], picked)
		return
	}
	for wi, w := range picked {
		for ; w != 0; w &= w - 1 {
			out.Set(int(batch[wi<<6|bits.TrailingZeros64(w)]))
		}
	}
}

// evalBatch evaluates the predicate over the batch loaded in sc.
func (p *predicate) evalBatch(n int, sc *exprScratch) (truthBits, error) {
	args := p.args
	if p.isStringTest {
		// The test holds the constants.
		args = args[:1]
	}
	vals := make([]batchValues, len(args))
	for i, a := range args {
		v, err := p.expr.evalNode(a, n, sc)
		if err != nil {
			return truthBits{}, err
		}
		vals[i] = v
	}
	out := truthBits{isTrue: sc.bitReg(p.reg, n), isFalse: sc.bitReg(p.reg+1, n)}
	switch {
	case p.op == plan.OpIsNull:
		valid := validBits(vals[0].valid, n)
		copy(out.isFalse, valid)
		copy(out.isTrue, valid)
		out.isTrue.Not(n)
	case p.isStringTest:
		p.testStrings(vals[0], n, sc, out)
	case p.op == plan.OpBetween:
		p.compare(plan.OpGe, vals[0], vals[1], n, sc, out)
		hi := truthBits{isTrue: sc.bitReg(p.reg+2, n), isFalse: sc.bitReg(p.reg+3, n)}
		p.compare(plan.OpLe, vals[0], vals[2], n, sc, hi)
		out.isTrue.And(hi.isTrue)
		out.isFalse.Or(hi.isFalse)
	case p.op == plan.OpIn:
		p.compare(plan.OpEq, vals[0], vals[1], n, sc, out)
		eq := truthBits{isTrue: sc.bitReg(p.reg+2, n), isFalse: sc.bitReg(p.reg+3, n)}
		for _, v := range vals[2:] {
			p.compare(plan.OpEq, vals[0], v, n, sc, eq)
			out.isTrue.Or(eq.isTrue)
			out.isFalse.And(eq.isFalse)
		}
	default:
		p.compare(p.op, vals[0], vals[1], n, sc, out)
	}
	return out, nil
}

// validBits returns valid, or all of n rows when it is nil.
func validBits(valid bitset.Bits, n int) bitset.Bits {
	if valid != nil {
		return valid
	}
	return bitset.Ones(n)
}

// compare sets out to where op holds of x and y, and where it does not,
// on the rows where both are valid.
func (p *predicate) compare(op plan.Op, x, y batchValues, n int, sc *exprScratch, out truthBits) {
	clear(out.isTrue)
	holds := comparisonHolds(op)
	switch p.kind {
	case kindStrings:
		// A null row's code may lie outside its dictionary, which is
		// empty in a segment where the column is all null.
		for i := range n {
			if isValidAt(x.valid, i) && isValidAt(y.valid, i) && holds(bytes.Compare(stringAt(x, i), stringAt(y, i))) {
				out.isTrue.Set(i)
			}
		}
	case kindFloats:
		xs, ys := floatsOf(x, sc.floatReg(p.reg, n)), floatsOf(y, sc.floatReg(p.reg+1, n))
		for i := range n {
			if holds(compareFloats(xs[i], ys[i])) {
				out.isTrue.Set(i)
			}
		}
	default:
		compareInts(op, x.ints[:n], y.ints[:n], out.isTrue)
	}
	setFalse(out, x.valid, y.valid, n)
}

// compareInts sets out to the rows where op holds of xs and ys, with the
// operator chosen once rather than per row: column-to-column comparisons
// such as l_commitdate < l_receiptdate run over every row a filter keeps.
func compareInts(op plan.Op, xs, ys []int64, out bitset.Bits) {
	switch op {
	case plan.OpEq:
		intsEqual(xs, ys, out)
	case plan.OpNe:
		intsEqual(xs, ys, out)
		out.Not(len(xs))
	case plan.OpLt:
		intsLess(xs, ys, out)
	case plan.OpLe:
		intsLessEqual(xs, ys, out)
	case plan.OpGt:
		intsLess(ys, xs, out)
	default:
		intsLessEqual(ys, xs, out)
	}
}

func intsLess(xs, ys []int64, out bitset.Bits) {
	ys = ys[:len(xs)]
	for i, x := range xs {
		var bit uint64
		if x < ys[i] {
			bit = 1
		}
		out[i>>6] |= bit << (uint(i) & 63)
	}
}

func intsLessEqual(xs, ys []int64, out bitset.Bits) {
	ys = ys[:len(xs)]
	for i, x := range xs {
		var bit uint64
		if x <= ys[i] {
			bit = 1
		}
		out[i>>6] |= bit << (uint(i) & 63)
	}
}

func intsEqual(xs, ys []int64, out bitset.Bits) {
	ys = ys[:len(xs)]
	for i, x := range xs {
		var bit uint64
		if x == ys[i] {
			bit = 1
		}
		out[i>>6] |= bit << (uint(i) & 63)
	}
}

// setFalse makes out.isFalse the valid rows out.isTrue lacks, and limits
// out.isTrue to valid rows.
func setFalse(out truthBits, xValid, yValid bitset.Bits, n int) {
	for i := range out.isFalse {
		valid := ^uint64(0)
		if xValid != nil {
			valid &= xValid[i]
		}
		if yValid != nil {
			valid &= yValid[i]
		}
		out.isTrue[i] &= valid
		out.isFalse[i] = valid &^ out.isTrue[i]
	}
	out.isFalse.MaskTail(n)
}

func isValidAt(valid bitset.Bits, i int) bool { return valid == nil || valid.Get(i) }

func stringAt(v batchValues, i int) []byte {
	if v.table != nil {
		return v.table.bytes(v.ints[i])
	}
	return v.strs[i]
}

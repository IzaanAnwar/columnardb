package exec

import (
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// batchExpr is an expression of columns and constants, evaluated a batch
// of rows at a time with the arithmetic of arith.go, so that it gives
// exactly the values a row-at-a-time evaluation would.
//
// A value is null where an operand is, except a CASE's, which is its
// chosen branch's. An operation fails only on a row whose value is used:
// one where its operands are not null and, within a CASE branch, that
// the branch is chosen for.
type batchExpr struct {
	schema *schema.Schema
	// cols are the columns the expression reads values of, each once.
	cols []schema.Column
	root *exprNode
	regs int
	// memos counts the nodes that keep per-segment memos in the scratch.
	memos int
	// hasCase is set when a CASE can make the value of a null column's
	// row non-null.
	hasCase bool
	// isNull is set when a NULL constant makes every value null.
	isNull bool
}

// exprNode is one operation of a batchExpr. A node's values live in its
// own register of the scratch, except a column's, which are the input.
type exprNode struct {
	typ schema.ColumnType
	// col is the input of a column node, or -1.
	col int
	// isConst nodes hold ci, cf or cs, by typ.
	isConst bool
	ci      int64
	cf      float64
	cs      []byte
	op      plan.ArithOp // ArithUnknown for negation and calls
	fn      callFn
	unit    timeUnit
	mapper  stringMap
	x, y    *exprNode
	name    string
	reg     int
	// conv is the first of two registers for x and y as floats.
	conv int
	// memo is the index of the node's memo in the scratch.
	memo int
	// whens and els are a CASE's branches; els is nil for NULL.
	whens []caseWhen
	els   *exprNode
	codes *caseCodes
	// condsPerBatch is set when a CASE's conditions have a predicate.
	condsPerBatch bool
}

type callFn uint8

const (
	fnNone callFn = iota
	fnExtract
	fnTrunc
	fnStrlen
	fnLength
	fnRegexpReplace
	fnSubstring
)

func (n *exprNode) isNull() bool { return n.isConst && n.typ == "" }

// compileExpr binds x, which must not hold aggregates.
func compileExpr(s *schema.Schema, x plan.Scalar) (*batchExpr, error) {
	var names []string
	if err := scalarColumns(x, &names, false); err != nil {
		return nil, err
	}
	e := &batchExpr{schema: s}
	for _, name := range names {
		c, ok := s.Lookup(name)
		if !ok {
			return nil, fmt.Errorf("%w: %q", plan.ErrUnknownColumn, name)
		}
		e.cols = append(e.cols, c)
	}
	root, err := e.node(x)
	if err != nil {
		return nil, err
	}
	e.root, e.isNull = root, root.isNull()
	return e, nil
}

// exprColumns appends to cols the columns s reads that it does not hold.
func exprColumns(s plan.Scalar, cols *[]string) error { return scalarColumns(s, cols, true) }

// scalarColumns appends to cols the columns s reads the values of, and
// with conds those its CASE conditions read too.
func scalarColumns(s plan.Scalar, cols *[]string, conds bool) error {
	switch x := s.(type) {
	case plan.ColRef:
		addColumn(cols, x.Name)
	case plan.Arith:
		if err := scalarColumns(x.L, cols, conds); err != nil {
			return err
		}
		return scalarColumns(x.R, cols, conds)
	case plan.Neg:
		return scalarColumns(x.X, cols, conds)
	case plan.Call:
		for _, a := range x.Args {
			if err := scalarColumns(a, cols, conds); err != nil {
				return err
			}
		}
	case plan.Case:
		for _, w := range x.Whens {
			if conds {
				if err := conditionColumns(w.Cond, cols); err != nil {
					return err
				}
			}
			if err := scalarColumns(w.Then, cols, conds); err != nil {
				return err
			}
		}
		if x.Else != nil {
			return scalarColumns(x.Else, cols, conds)
		}
	case plan.AggRef:
		return fmt.Errorf("aggregates cannot be nested")
	}
	return nil
}

// isNullScalar reports whether s is null whatever the data: NULL, or an
// operation, call or CASE that a NULL makes null. Such an expression is
// typed as NULL, which fits any operation, in the scan as after
// aggregation.
func isNullScalar(s plan.Scalar) bool {
	switch x := s.(type) {
	case plan.Const:
		return x.Value == nil
	case plan.Neg:
		return isNullScalar(x.X)
	case plan.Arith:
		return isNullScalar(x.L) || isNullScalar(x.R)
	case plan.Call:
		if isStringFn(x.Fn) {
			if c, err := bindStringCall(x); err == nil && c.isNull {
				return true
			}
			return len(x.Args) > 0 && isNullScalar(x.Args[0])
		}
		return len(x.Args) > 1 && isNullScalar(x.Args[1])
	case plan.Case:
		for _, w := range x.Whens {
			if !isNullScalar(w.Then) {
				return false
			}
		}
		return x.Else == nil || isNullScalar(x.Else)
	}
	return false
}

// node binds s, checking its types even where it is NULL whatever the data.
func (e *batchExpr) node(s plan.Scalar) (*exprNode, error) {
	n, err := e.bind(s)
	if err == nil && isNullScalar(s) {
		return &exprNode{isConst: true, col: -1}, nil
	}
	return n, err
}

func (e *batchExpr) bind(s plan.Scalar) (*exprNode, error) {
	switch x := s.(type) {
	case plan.ColRef:
		for i, c := range e.cols {
			if c.Name == x.Name {
				return &exprNode{typ: c.Type, col: i, name: x.Name}, nil
			}
		}
		return nil, fmt.Errorf("%w: %q", plan.ErrUnknownColumn, x.Name)
	case plan.Const:
		return e.constNode(x.Value)
	case plan.Neg:
		v, err := e.node(x.X)
		if err != nil {
			return nil, err
		}
		n := &exprNode{typ: v.typ, col: -1, x: v, name: plan.Name(s, nil)}
		return e.finish(n, func() (*vector.Vector, error) { return evalNeg(v.vector(), n.name) })
	case plan.Arith:
		l, err := e.node(x.L)
		if err != nil {
			return nil, err
		}
		r, err := e.node(x.R)
		if err != nil {
			return nil, err
		}
		n := &exprNode{op: x.Op, col: -1, x: l, y: r, name: plan.Name(s, nil)}
		lt, rt := l.typ, r.typ
		if l.isNull() {
			lt = schema.TypeInt64
		}
		if r.isNull() {
			rt = schema.TypeInt64
		}
		if n.typ, err = arithType(x.Op, lt, rt); err != nil {
			return nil, fmt.Errorf("%s: %w", n.name, err)
		}
		return e.finish(n, func() (*vector.Vector, error) { return evalArith(x.Op, l.vector(), r.vector(), n.name) })
	case plan.Call:
		return e.call(x)
	case plan.Case:
		return e.caseNode(x)
	}
	return nil, fmt.Errorf("unsupported expression %T", s)
}

// call binds a string function, or extract(unit, t) or date_trunc(unit,
// t) of a timestamp t.
func (e *batchExpr) call(c plan.Call) (*exprNode, error) {
	if isStringFn(c.Fn) {
		return e.stringCall(c)
	}
	fn, unit, err := timeCall(c)
	if err != nil {
		return nil, err
	}
	arg, err := e.node(c.Args[1])
	if err != nil {
		return nil, err
	}
	n := &exprNode{typ: schema.TypeInt64, col: -1, fn: fn, unit: unit, x: arg, name: plan.Name(c, nil)}
	if fn == fnTrunc {
		n.typ = schema.TypeTimestamp
	}
	if !arg.isNull() && arg.typ != schema.TypeTimestamp {
		return nil, fmt.Errorf("%s: %s needs a timestamp, not a %s value", n.name, c.Fn, arg.typ)
	}
	return e.finish(n, nil)
}

// timeCall reads a call of a time function: its unit is a constant.
func timeCall(c plan.Call) (callFn, timeUnit, error) {
	var fn callFn
	switch c.Fn {
	case "extract":
		fn = fnExtract
	case "date_trunc":
		fn = fnTrunc
	default:
		return 0, 0, fmt.Errorf("function %s is not supported yet", c.Fn)
	}
	if len(c.Args) != 2 {
		return 0, 0, fmt.Errorf("%s takes 2 arguments, not %d", c.Fn, len(c.Args))
	}
	unitArg, _ := c.Args[0].(plan.Const)
	name, ok := unitArg.Value.(string)
	if !ok {
		return 0, 0, fmt.Errorf("%s: the unit must be a string constant", plan.Name(c, nil))
	}
	unit, err := parseTimeUnit(c.Fn, name)
	return fn, unit, err
}

// finish folds n when its operands are constants, and gives it registers
// otherwise. Null in gives null out, whatever the operation. A fold that
// fails, as 7 % 0 does, is left to fail on the rows that use its value:
// in a CASE branch no row chooses, or over no rows, it does not fail.
func (e *batchExpr) finish(n *exprNode, fold func() (*vector.Vector, error)) (*exprNode, error) {
	if n.x.isNull() || n.y != nil && n.y.isNull() {
		return &exprNode{isConst: true, col: -1}, nil
	}
	if n.op == plan.ArithUnknown && n.fn == fnNone && n.typ != schema.TypeInt64 && n.typ != schema.TypeFloat64 {
		return nil, fmt.Errorf("%s: cannot negate a %s value", n.name, n.typ)
	}
	if fold != nil && n.x.isConst && (n.y == nil || n.y.isConst) {
		if v, err := fold(); err == nil {
			return e.constNode(v.Value(0))
		}
	}
	n.reg = e.regs
	n.conv = e.regs + 1
	e.regs += 3
	return n, nil
}

func (e *batchExpr) constNode(v any) (*exprNode, error) {
	n := &exprNode{isConst: true, col: -1, reg: e.regs}
	e.regs++
	switch x := v.(type) {
	case nil:
	case int64:
		n.typ, n.ci = schema.TypeInt64, x
	case float64:
		n.typ, n.cf = schema.TypeFloat64, x
	case string:
		n.typ, n.cs = schema.TypeString, []byte(x)
	case bool:
		n.typ = schema.TypeBool
	case time.Time:
		n.typ, n.ci = schema.TypeTimestamp, x.UnixMilli()
	default:
		return nil, fmt.Errorf("unsupported constant %T", v)
	}
	return n, nil
}

// vector returns a constant node's value, for folding.
func (n *exprNode) vector() *vector.Vector {
	switch n.typ {
	case schema.TypeInt64:
		return constVector(n.ci, 1)
	case schema.TypeFloat64:
		return constVector(n.cf, 1)
	}
	return constVector(nil, 1)
}

// typ is the type of the values the expression gives.
func (e *batchExpr) typ() schema.ColumnType {
	if e.isNull {
		return schema.TypeInt64
	}
	return e.root.typ
}

// batchValues is a batch of an expression's values: ints or floats, by
// type, or strings. Strings are either codes, in ints, of table, or one
// slice per row in strs. valid marks the rows whose value is not null,
// or is nil when none is; the others hold any value.
type batchValues struct {
	ints   []int64
	floats []float64
	table  *codeTable
	strs   [][]byte
	valid  bitset.Bits
}

// exprScratch holds the inputs and registers of an evaluation.
type exprScratch struct {
	rows   []int32
	offs   []uint64
	inputs []batchValues
	inInts [][]int64
	inFlts [][]float64
	// inValid backs the inputs' validity.
	inValid [][]uint64
	// active marks the rows whose values are used, or is nil for all of
	// them: within a CASE branch, those the branch is chosen for.
	active bitset.Bits
	// blk and blkRows are the block and the rows of it of the batch.
	blk     int
	blkRows []int32
	ints    [][]int64
	floats  [][]float64
	bits    [][]uint64
	// cols holds the columns' positions in colSeg.
	cols   []int
	colSeg *format.Segment
	// kept* hold the values, and their groups, that evalValid keeps.
	keptInts []int64
	keptFlts []float64
	keptGids []uint32
	strScratch
}

var exprScratchPool = sync.Pool{New: func() any { return new(exprScratch) }}

// atLeast returns s with at least n elements, keeping those it has: an
// input or register already set must survive the growth.
func atLeast[T any](s []T, n int) []T {
	if len(s) < n {
		s = append(s, make([]T, n-len(s))...)
	}
	return s
}

func (sc *exprScratch) intReg(r, n int) []int64 {
	sc.ints = atLeast(sc.ints, r+1)
	sc.ints[r] = resize(sc.ints[r], n)
	return sc.ints[r]
}

// bitReg returns bit register r, for n rows, holding any bits.
func (sc *exprScratch) bitReg(r, n int) bitset.Bits {
	sc.bits = atLeast(sc.bits, r+1)
	sc.bits[r] = resize(sc.bits[r], bitset.Words(n))
	return sc.bits[r]
}

// both returns the rows valid in a and in b, in bit register r if need
// be.
func (sc *exprScratch) both(r, n int, a, b bitset.Bits) bitset.Bits {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	out := sc.bitReg(r, n)
	for i := range out {
		out[i] = a[i] & b[i]
	}
	return out
}

func (sc *exprScratch) floatReg(r, n int) []float64 {
	sc.floats = atLeast(sc.floats, r+1)
	sc.floats[r] = resize(sc.floats[r], n)
	return sc.floats[r]
}

// gather sets input i to the values of the column of chunk cv at rows,
// whatever their validity.
func (sc *exprScratch) gather(i int, t schema.ColumnType, cv format.ChunkView, rows []int32) {
	n := len(rows)
	sc.inputs = atLeast(sc.inputs, i+1)
	if t == schema.TypeFloat64 {
		sc.inFlts = atLeast(sc.inFlts, i+1)
		sc.inFlts[i] = resize(sc.inFlts[i], n)
		format.GatherFloats(cv, rows, sc.inFlts[i])
		sc.inputs[i] = batchValues{floats: sc.inFlts[i]}
		return
	}
	sc.offs = resize(sc.offs, n)
	base := uint64(cv.Base)
	if t == schema.TypeBool {
		gatherBools(cv, rows, sc.offs)
		base = 0
	} else {
		gatherOffsets(cv, rows, sc.offs)
	}
	sc.inInts = atLeast(sc.inInts, i+1)
	in := resize(sc.inInts[i], n)
	sc.inInts[i] = in
	for j, off := range sc.offs {
		in[j] = int64(base + off)
	}
	sc.inputs[i] = batchValues{ints: in}
}

// evalRows evaluates the expression at rows of block blk of seg, whose
// columns are at cols. The expression must not be null.
func (e *batchExpr) evalRows(seg *format.Segment, blk int, cols []int, rows []int32, sc *exprScratch) (batchValues, error) {
	if err := e.load(seg, blk, cols, rows, sc); err != nil {
		return batchValues{}, err
	}
	return e.evalNode(e.root, len(rows), sc)
}

// load readies the scratch to evaluate e's nodes at rows of block blk of
// seg, whose columns are at cols, by reading the columns' values there.
func (e *batchExpr) load(seg *format.Segment, blk int, cols []int, rows []int32, sc *exprScratch) error {
	n := len(rows)
	sc.enter(e, seg)
	sc.blk, sc.blkRows, sc.active = blk, rows, nil
	for i, c := range e.cols {
		if cols[i] < 0 {
			sc.inputs = atLeast(sc.inputs, i+1)
			sc.inputs[i] = sc.zeros(i, c.Type, n)
			sc.inputs[i].valid = sc.inputValid(i, n, nil, rows)
			continue
		}
		cv, err := seg.Chunk(cols[i], blk)
		if err != nil {
			return err
		}
		if c.Type == schema.TypeString {
			if err := sc.gatherStrings(i, seg, cols[i], cv, rows); err != nil {
				return err
			}
		} else {
			sc.gather(i, c.Type, cv, rows)
		}
		if valid := format.Words(cv.Valid); valid != nil {
			sc.inputs[i].valid = sc.inputValid(i, n, valid, rows)
		}
	}
	return nil
}

// zeros sets input i to n zero values.
func (sc *exprScratch) zeros(i int, t schema.ColumnType, n int) batchValues {
	switch t {
	case schema.TypeString:
		sc.inStrs = atLeast(sc.inStrs, i+1)
		sc.inStrs[i] = resize(sc.inStrs[i], n)
		clear(sc.inStrs[i])
		return batchValues{strs: sc.inStrs[i]}
	case schema.TypeFloat64:
		sc.inFlts = atLeast(sc.inFlts, i+1)
		sc.inFlts[i] = resize(sc.inFlts[i], n)
		clear(sc.inFlts[i])
		return batchValues{floats: sc.inFlts[i]}
	}
	sc.inInts = atLeast(sc.inInts, i+1)
	sc.inInts[i] = resize(sc.inInts[i], n)
	clear(sc.inInts[i])
	return batchValues{ints: sc.inInts[i]}
}

// inputValid returns the validity of input i at rows, given its column's
// validity valid, which is nil for a column the segment lacks.
func (sc *exprScratch) inputValid(i, n int, valid []uint64, rows []int32) bitset.Bits {
	sc.inValid = atLeast(sc.inValid, i+1)
	out := resize(sc.inValid[i], bitset.Words(n))
	sc.inValid[i] = out
	clear(out)
	if valid != nil {
		for j, r := range rows {
			if isValid(valid, r) {
				out[j>>6] |= 1 << (uint(j) & 63)
			}
		}
	}
	return out
}

// usedRows returns the rows of valid that are active: those whose
// operation must not fail.
func (sc *exprScratch) usedRows(r, n int, valid bitset.Bits) bitset.Bits {
	return sc.both(r, n, valid, sc.active)
}

func (e *batchExpr) evalNode(nd *exprNode, n int, sc *exprScratch) (batchValues, error) {
	switch {
	case nd.col >= 0:
		return sc.inputs[nd.col], nil
	case nd.isConst:
		switch nd.typ {
		case schema.TypeString:
			return batchValues{strs: sc.constStrings(nd.reg, n, nd.cs)}, nil
		case schema.TypeFloat64:
			out := sc.floatReg(nd.reg, n)
			for i := range out {
				out[i] = nd.cf
			}
			return batchValues{floats: out}, nil
		}
		out := sc.intReg(nd.reg, n)
		for i := range out {
			out[i] = nd.ci
		}
		return batchValues{ints: out}, nil
	case nd.whens != nil:
		return e.evalCase(nd, n, sc)
	}
	x, err := e.evalNode(nd.x, n, sc)
	if err != nil {
		return batchValues{}, err
	}
	var y batchValues
	valid := x.valid
	if nd.y != nil {
		if y, err = e.evalNode(nd.y, n, sc); err != nil {
			return batchValues{}, err
		}
		valid = sc.both(nd.reg, n, x.valid, y.valid)
	}
	used := sc.usedRows(nd.reg+1, n, valid)
	out, err := e.apply(nd, x, y, n, used, sc)
	out.valid = valid
	return out, err
}

// apply computes nd of its operands' values x and y; it fails only on
// the rows of used, or any row when used is nil.
func (e *batchExpr) apply(nd *exprNode, x, y batchValues, n int, used bitset.Bits, sc *exprScratch) (batchValues, error) {
	switch {
	case nd.fn == fnStrlen || nd.fn == fnLength:
		return stringLengths(nd, x, n, used, sc), nil
	case nd.mapper != nil:
		return mapStrings(nd, x, n, used, sc), nil
	case nd.fn == fnExtract:
		out := sc.intReg(nd.reg, n)
		extractTime(nd.unit, out, x.ints)
		return batchValues{ints: out}, nil
	case nd.fn == fnTrunc:
		out := sc.intReg(nd.reg, n)
		if err := truncTime(nd.unit, out, x.ints, used); err != nil {
			return batchValues{}, err
		}
		return batchValues{ints: out}, nil
	case nd.y == nil:
		return negate(nd, x, n, used, sc)
	}
	if nd.typ == schema.TypeFloat64 {
		out := sc.floatReg(nd.reg, n)
		floatArith(out, nd.op, floatsOf(x, sc.floatReg(nd.conv, n)), floatsOf(y, sc.floatReg(nd.conv+1, n)))
		return batchValues{floats: out}, nil
	}
	out := sc.intReg(nd.reg, n)
	if err := intArith(out, nd.op, x.ints, y.ints, used); err != nil {
		return batchValues{}, arithError(err, nd.name)
	}
	return batchValues{ints: out}, nil
}

func negate(nd *exprNode, x batchValues, n int, used bitset.Bits, sc *exprScratch) (batchValues, error) {
	if x.floats != nil {
		out := sc.floatReg(nd.reg, n)
		for i, v := range x.floats {
			out[i] = -v
		}
		return batchValues{floats: out}, nil
	}
	out := sc.intReg(nd.reg, n)
	for i, v := range x.ints {
		if v == math.MinInt64 && (used == nil || used.Get(i)) {
			return batchValues{}, fmt.Errorf("%s %w", nd.name, errOverflow)
		}
		out[i] = -v
	}
	return batchValues{ints: out}, nil
}

func floatsOf(v batchValues, buf []float64) []float64 {
	if v.floats != nil {
		return v.floats
	}
	intsToFloats(buf, v.ints)
	return buf
}

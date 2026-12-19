package exec

import (
	"fmt"
	"math"
	"sync"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
	"github.com/IzaanAnwar/columnardb/internal/vector"
)

// argExpr is an aggregate's argument that is an expression of one column
// and constants. It is evaluated a batch of rows at a time over the
// column's non-null values, with the arithmetic of arith.go, so that an
// aggregate sees exactly the values a row-at-a-time evaluation would.
type argExpr struct {
	src  schema.Column
	root *argNode
	regs int
	// isNull is set when a NULL constant makes every value null.
	isNull bool
}

// argNode is one operation of an argExpr. A node's values live in its
// own register of the scratch, except the column's, which are the input.
type argNode struct {
	typ   schema.ColumnType
	isCol bool
	// isConst nodes hold ci or cf, by typ.
	isConst bool
	ci      int64
	cf      float64
	op      plan.ArithOp // ArithUnknown for negation
	x, y    *argNode
	name    string
	reg     int
	// conv is the first of two registers for x and y as floats.
	conv int
}

func (n *argNode) isNull() bool { return n.isConst && n.typ == "" }

// compileArg binds a's argument, an expression of exactly one column.
func compileArg(s *schema.Schema, a plan.Agg) (*argExpr, error) {
	var cols []string
	if err := argColumns(a.Arg, &cols); err != nil {
		return nil, err
	}
	if len(cols) != 1 {
		return nil, fmt.Errorf("%s is not supported yet: an aggregate's expression must use exactly one column", a.Name())
	}
	c, ok := s.Lookup(cols[0])
	if !ok {
		return nil, fmt.Errorf("%w: %s", plan.ErrUnknownColumn, a.Name())
	}
	e := &argExpr{src: c}
	root, err := e.node(a.Arg)
	if err != nil {
		return nil, err
	}
	e.root, e.isNull = root, root.isNull()
	return e, nil
}

func argColumns(s plan.Scalar, cols *[]string) error {
	switch x := s.(type) {
	case plan.ColRef:
		for _, c := range *cols {
			if c == x.Name {
				return nil
			}
		}
		*cols = append(*cols, x.Name)
	case plan.Arith:
		if err := argColumns(x.L, cols); err != nil {
			return err
		}
		return argColumns(x.R, cols)
	case plan.Neg:
		return argColumns(x.X, cols)
	case plan.Call:
		return fmt.Errorf("function %s is not supported yet", x.Fn)
	case plan.AggRef:
		return fmt.Errorf("aggregates cannot be nested")
	}
	return nil
}

func (e *argExpr) node(s plan.Scalar) (*argNode, error) {
	switch x := s.(type) {
	case plan.ColRef:
		return &argNode{typ: e.src.Type, isCol: true, name: x.Name}, nil
	case plan.Const:
		return e.constNode(x.Value)
	case plan.Neg:
		v, err := e.node(x.X)
		if err != nil {
			return nil, err
		}
		n := &argNode{typ: v.typ, x: v, name: plan.Name(s, nil)}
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
		n := &argNode{op: x.Op, x: l, y: r, name: plan.Name(s, nil)}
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
	}
	return nil, fmt.Errorf("unsupported expression %T", s)
}

// finish folds n when its operands are constants, and gives it registers
// otherwise. Null in gives null out, whatever the operation.
func (e *argExpr) finish(n *argNode, fold func() (*vector.Vector, error)) (*argNode, error) {
	if n.x.isNull() || n.y != nil && n.y.isNull() {
		return &argNode{isConst: true}, nil
	}
	if n.op == plan.ArithUnknown && n.typ != schema.TypeInt64 && n.typ != schema.TypeFloat64 {
		return nil, fmt.Errorf("%s: cannot negate a %s value", n.name, n.typ)
	}
	if n.x.isConst && (n.y == nil || n.y.isConst) {
		v, err := fold()
		if err != nil {
			return nil, err
		}
		return e.constNode(v.Value(0))
	}
	n.reg = e.regs
	n.conv = e.regs + 1
	e.regs += 3
	return n, nil
}

func (e *argExpr) constNode(v any) (*argNode, error) {
	n := &argNode{isConst: true, reg: e.regs}
	e.regs++
	switch x := v.(type) {
	case nil:
	case int64:
		n.typ, n.ci = schema.TypeInt64, x
	case float64:
		n.typ, n.cf = schema.TypeFloat64, x
	case string:
		n.typ = schema.TypeString
	case bool:
		n.typ = schema.TypeBool
	default:
		return nil, fmt.Errorf("unsupported constant %T", v)
	}
	return n, nil
}

// vector returns a constant node's value, for folding.
func (n *argNode) vector() *vector.Vector {
	switch n.typ {
	case schema.TypeInt64:
		return constVector(n.ci, 1)
	case schema.TypeFloat64:
		return constVector(n.cf, 1)
	}
	return constVector(nil, 1)
}

// argValues is a batch of an argExpr's values: ints or floats, by type.
type argValues struct {
	ints   []int64
	floats []float64
}

// argScratch holds the registers of an evaluation.
type argScratch struct {
	rows     []int32
	offs     []uint64
	inInts   []int64
	inFloats []float64
	in       argValues
	ints     [][]int64
	floats   [][]float64
}

var argScratchPool = sync.Pool{New: func() any { return new(argScratch) }}

func (sc *argScratch) intReg(r, n int) []int64 {
	sc.ints = resize(sc.ints, max(len(sc.ints), r+1))
	sc.ints[r] = resize(sc.ints[r], n)
	return sc.ints[r]
}

func (sc *argScratch) floatReg(r, n int) []float64 {
	sc.floats = resize(sc.floats, max(len(sc.floats), r+1))
	sc.floats[r] = resize(sc.floats[r], n)
	return sc.floats[r]
}

// typ is the type of the values the expression gives.
func (e *argExpr) typ() schema.ColumnType {
	if e.isNull {
		return schema.TypeInt64
	}
	return e.root.typ
}

// eval gathers the column's values at rows of cv, which must all be
// non-null, and evaluates the expression over them.
func (e *argExpr) eval(cv format.ChunkView, rows []int32, sc *argScratch) (argValues, error) {
	n := len(rows)
	if e.src.Type == schema.TypeFloat64 {
		sc.inFloats = resize(sc.inFloats, n)
		format.GatherFloats(cv, rows, sc.inFloats)
		sc.in = argValues{floats: sc.inFloats}
	} else {
		sc.offs = resize(sc.offs, n)
		gatherOffsets(cv, rows, sc.offs)
		sc.inInts = resize(sc.inInts, n)
		base := uint64(cv.Base)
		for i, off := range sc.offs {
			sc.inInts[i] = int64(base + off)
		}
		sc.in = argValues{ints: sc.inInts}
	}
	return e.evalNode(e.root, n, sc)
}

func (e *argExpr) evalNode(nd *argNode, n int, sc *argScratch) (argValues, error) {
	switch {
	case nd.isCol:
		return sc.in, nil
	case nd.isConst:
		if nd.typ == schema.TypeFloat64 {
			out := sc.floatReg(nd.reg, n)
			for i := range out {
				out[i] = nd.cf
			}
			return argValues{floats: out}, nil
		}
		out := sc.intReg(nd.reg, n)
		for i := range out {
			out[i] = nd.ci
		}
		return argValues{ints: out}, nil
	}
	x, err := e.evalNode(nd.x, n, sc)
	if err != nil {
		return argValues{}, err
	}
	if nd.y == nil {
		return negate(nd, x, n, sc)
	}
	y, err := e.evalNode(nd.y, n, sc)
	if err != nil {
		return argValues{}, err
	}
	if nd.typ == schema.TypeFloat64 {
		out := sc.floatReg(nd.reg, n)
		floatArith(out, nd.op, floatsOf(x, sc.floatReg(nd.conv, n)), floatsOf(y, sc.floatReg(nd.conv+1, n)))
		return argValues{floats: out}, nil
	}
	out := sc.intReg(nd.reg, n)
	if err := intArith(out, nd.op, x.ints, y.ints, nil); err != nil {
		return argValues{}, arithError(err, nd.name)
	}
	return argValues{ints: out}, nil
}

func negate(nd *argNode, x argValues, n int, sc *argScratch) (argValues, error) {
	if x.floats != nil {
		out := sc.floatReg(nd.reg, n)
		for i, v := range x.floats {
			out[i] = -v
		}
		return argValues{floats: out}, nil
	}
	out := sc.intReg(nd.reg, n)
	for i, v := range x.ints {
		if v == math.MinInt64 {
			return argValues{}, fmt.Errorf("%s %w", nd.name, errOverflow)
		}
		out[i] = -v
	}
	return argValues{ints: out}, nil
}

func floatsOf(v argValues, buf []float64) []float64 {
	if v.floats != nil {
		return v.floats
	}
	intsToFloats(buf, v.ints)
	return buf
}

// updateArgBlock folds the values of a's argument at the selected rows of
// one block into acc.
func (b *boundAgg) updateArgBlock(acc *accumulator, s *blockSel, tmp bitset.Bits) error {
	seg := s.segment()
	col := seg.ColumnIndex(b.expr.src.Name)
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
	sc := argScratchPool.Get().(*argScratch)
	defer argScratchPool.Put(sc)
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

func (a *accumulator) addValues(fn plan.AggFunc, v argValues) {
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
	col := w.seg.ColumnIndex(a.expr.src.Name)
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
	sc := argScratchPool.Get().(*argScratch)
	defer argScratchPool.Put(sc)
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

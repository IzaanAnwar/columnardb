package exec

import (
	"bytes"
	"math/bits"
	"slices"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// A string CASE whose branches are one column and constants, as
// CASE WHEN c THEN Referer ELSE '' END, gives that column's dictionary
// codes where the segment has a dictionary for it, the constants taking
// the codes past the dictionary's end. Its values are then codes of a
// table like those of a dictionary column, which a group key interns once
// per code rather than hashing, and copying, a string per row.

// caseCodes are the codes of a CASE: col is the input of its column
// branches, and a constant's code is the dictionary's length plus its
// index in lits.
type caseCodes struct {
	col  int
	lits [][]byte
}

// newCaseCodes returns the codes of a string CASE of branches, or nil
// when a branch is neither NULL, a constant nor the one column.
func newCaseCodes(branches []*exprNode) *caseCodes {
	c := &caseCodes{col: -1}
	for _, b := range branches {
		switch {
		case b.isNull():
		case b.isConst:
			if !slices.ContainsFunc(c.lits, func(l []byte) bool { return bytes.Equal(l, b.cs) }) {
				c.lits = append(c.lits, b.cs)
			}
		case b.col >= 0 && (c.col < 0 || c.col == b.col):
			c.col = b.col
		default:
			return nil
		}
	}
	if c.col < 0 {
		return nil
	}
	return c
}

// codeTable returns CASE nd's table over the batch's dictionary of its
// column.
func (sc *exprScratch) codeTable(nd *exprNode) *codeTable {
	t := &sc.memos[nd.memo].table
	t.dict, t.lits = sc.inputs[nd.codes.col].table.dict, nd.codes.lits
	return t
}

// litCode returns the code of constant s, which must be one of t's.
func (t *codeTable) litCode(s []byte) int64 {
	i := slices.IndexFunc(t.lits, func(l []byte) bool { return bytes.Equal(l, s) })
	return int64(t.dict.Len() + i)
}

// blendCode sets the rows of take in out to code.
func blendCode(out batchValues, take bitset.Bits, code int64) {
	for wi, w := range take {
		out.valid[wi] |= w
		for ; w != 0; w &= w - 1 {
			out.ints[wi<<6|bits.TrailingZeros64(w)] = code
		}
	}
}

// codeSource returns the input whose dictionary codes the values of a
// string expression are, and how many constants take codes past the
// dictionary's end, or input -1 when the values are not codes.
func (e *batchExpr) codeSource() (input, lits int) {
	nd := e.root
	for nd.fn == fnRegexpReplace {
		nd = nd.x
	}
	switch {
	case nd.codes != nil:
		return nd.codes.col, len(nd.codes.lits)
	case nd.col >= 0 && nd.typ == schema.TypeString:
		return nd.col, 0
	}
	return -1, 0
}

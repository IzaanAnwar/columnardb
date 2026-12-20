package exec

import (
	"math"
	"slices"
	"strings"

	"github.com/IzaanAnwar/columnardb/internal/bitset"
	"github.com/IzaanAnwar/columnardb/internal/format"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

type codeMatch uint8

const (
	codeUnknown codeMatch = iota
	codeNone
	codeRange
	codeSet
)

// segLeaf is a leaf compiled for one segment.
type segLeaf struct {
	*leaf
	col  int
	dict *format.Dict

	codes          codeMatch
	codeLo, codeHi int64
	codeSet        bitset.Bits
}

// segPlan holds a filter's leaves compiled for one segment.
type segPlan struct {
	seg    *format.Segment
	leaves map[*leaf]*segLeaf
	isNone bool
}

func compileSegment(seg *format.Segment, root *node) (*segPlan, error) {
	p := &segPlan{seg: seg, leaves: map[*leaf]*segLeaf{}}
	var err error
	walkLeaves(root, func(l *leaf) {
		if err != nil {
			return
		}
		var sl *segLeaf
		if sl, err = compileLeaf(seg, l); err == nil {
			p.leaves[l] = sl
		}
	})
	if err != nil {
		return nil, err
	}
	p.isNone = p.pruneSegment(root) == selNone
	return p, nil
}

func walkLeaves(n *node, fn func(*leaf)) {
	switch n.kind {
	case nodeLeaf:
		fn(n.leaf)
	case nodeAnd, nodeOr:
		for _, k := range n.kids {
			walkLeaves(k, fn)
		}
	}
}

func compileLeaf(seg *format.Segment, l *leaf) (*segLeaf, error) {
	if l.pred != nil {
		return &segLeaf{leaf: l, col: -1}, nil
	}
	sl := &segLeaf{leaf: l, col: seg.ColumnIndex(l.col.Name)}
	if sl.col < 0 || l.col.Type != schema.TypeString || l.kind == leafNull {
		return sl, nil
	}
	dict, err := seg.Dict(sl.col)
	if err != nil || dict == nil {
		return sl, err
	}
	sl.dict = dict
	resolveCodes(sl, dict)
	return sl, nil
}

// resolveCodes turns a string comparison into codes. Because the
// dictionary is sorted, ranges and prefixes map to contiguous code ranges;
// sets, substrings and LIKE patterns map to a code bitmap, matched once
// per dictionary entry.
func resolveCodes(sl *segLeaf, d *format.Dict) {
	l := sl.leaf
	switch l.kind {
	case leafRange:
		lo, hi := 0, d.Len()
		if l.hasStrLo {
			if l.isStrLoIn {
				lo = d.LowerBound(l.strLo)
			} else {
				lo = d.UpperBound(l.strLo)
			}
		}
		if l.hasStrHi {
			if l.isStrHiIn {
				hi = d.UpperBound(l.strHi)
			} else {
				hi = d.LowerBound(l.strHi)
			}
		}
		sl.setCodeRange(lo, hi)
	case leafPrefix:
		sl.setCodeRange(d.PrefixRange(l.str))
	case leafStrSet:
		set := bitset.New(d.Len())
		found := false
		for _, s := range l.strs {
			if c := d.Find(s); c >= 0 {
				set.Set(c)
				found = true
			}
		}
		sl.setCodeSet(set, found)
	case leafContains:
		set := bitset.New(d.Len())
		found := false
		d.ContainsCodes([]byte(l.str), func(c int) { set.Set(c); found = true })
		sl.setCodeSet(set, found)
	case leafLike:
		sl.setCodeSet(l.like.likeCodes(d))
	}
}

func (sl *segLeaf) setCodeRange(lo, hi int) {
	if lo >= hi {
		sl.codes = codeNone
		return
	}
	sl.codes, sl.codeLo, sl.codeHi = codeRange, int64(lo), int64(hi-1)
}

func (sl *segLeaf) setCodeSet(set bitset.Bits, found bool) {
	if !found {
		sl.codes = codeNone
		return
	}
	sl.codes, sl.codeSet = codeSet, set
}

// pruneSegment decides from segment-wide statistics alone.
func (p *segPlan) pruneSegment(n *node) selKind {
	switch n.kind {
	case nodeTrue:
		return selAll
	case nodeFalse:
		return selNone
	case nodeLeaf:
		return p.pruneSegmentLeaf(p.leaves[n.leaf])
	}
	return combineKinds(n, p.pruneSegment)
}

func combineKinds(n *node, kindOf func(*node) selKind) selKind {
	result := selAll
	if n.kind == nodeOr {
		result = selNone
	}
	for _, k := range n.kids {
		kk := kindOf(k)
		switch {
		case n.kind == nodeAnd && kk == selNone, n.kind == nodeOr && kk == selAll:
			return kk
		case kk == selSome:
			result = selSome
		}
	}
	return result
}

func (p *segPlan) pruneSegmentLeaf(sl *segLeaf) selKind {
	if sl.pred != nil {
		return selSome
	}
	if sl.col < 0 {
		if sl.kind == leafNull && !sl.negate {
			return selAll
		}
		return selNone
	}
	c := &p.seg.Footer.Columns[sl.col]
	rows := p.seg.Footer.Rows
	if sl.kind == leafNull {
		return nullKind(sl.negate, c.Nulls, rows)
	}
	if c.Nulls == rows {
		return selNone
	}
	if sl.dict != nil {
		if sl.codes == codeNone {
			return negateKind(selNone, sl.negate, c.Nulls == 0)
		}
		return selSome
	}
	if c.Type == schema.TypeString {
		return pruneStringStats(sl, c)
	}
	return negateKind(rangeKind(sl.leaf, c.Type, c.Min, c.Max), sl.negate, c.Nulls == 0)
}

func pruneStringStats(sl *segLeaf, c *format.Column) selKind {
	if !c.HasStrStats || sl.kind != leafRange {
		return selSome
	}
	l := sl.leaf
	if l.hasStrLo && (c.MaxStr < l.strLo || (!l.isStrLoIn && c.MaxStr == l.strLo)) {
		return negateKind(selNone, l.negate, c.Nulls == 0)
	}
	if l.hasStrHi && (c.MinStr > l.strHi || (!l.isStrHiIn && c.MinStr == l.strHi)) {
		return negateKind(selNone, l.negate, c.Nulls == 0)
	}
	return selSome
}

func nullKind(negate bool, nulls, rows uint64) selKind {
	switch {
	case nulls == 0:
		if negate {
			return selAll
		}
		return selNone
	case nulls == rows:
		if negate {
			return selNone
		}
		return selAll
	}
	return selSome
}

// negateKind applies a leaf's negation to a statistics-only decision.
// "All" is only reported when the column has no nulls, since nulls never
// match a comparison or its negation.
func negateKind(k selKind, negate, hasNoNulls bool) selKind {
	if negate {
		switch k {
		case selNone:
			k = selAll
		case selAll:
			k = selNone
		}
	}
	if k == selAll && !hasNoNulls {
		return selSome
	}
	return k
}

// rangeKind compares a numeric leaf with min/max statistics.
func rangeKind(l *leaf, t schema.ColumnType, minBits, maxBits uint64) selKind {
	switch l.kind {
	case leafRange:
		if t == schema.TypeFloat64 {
			lo, hi := f64(minBits), f64(maxBits)
			return overlapKind(l.flo <= lo, l.fhi >= hi, l.fhi < lo || l.flo > hi)
		}
		lo, hi := int64(minBits), int64(maxBits)
		return overlapKind(l.lo <= lo, l.hi >= hi, l.hi < lo || l.lo > hi)
	case leafIntSet:
		lo, hi := int64(minBits), int64(maxBits)
		i, _ := slices.BinarySearch(l.ints, lo)
		if i == len(l.ints) || l.ints[i] > hi {
			return selNone
		}
		if lo == hi {
			return selAll
		}
	case leafPrefix:
		return selSome
	}
	return selSome
}

func overlapKind(coversLo, coversHi, isDisjoint bool) selKind {
	switch {
	case isDisjoint:
		return selNone
	case coversLo && coversHi:
		return selAll
	}
	return selSome
}

func hasPrefixBytes(b []byte, p string) bool {
	return len(b) >= len(p) && strings.HasPrefix(string(b[:len(p)]), p)
}

func f64(bits uint64) float64 { return math.Float64frombits(bits) }

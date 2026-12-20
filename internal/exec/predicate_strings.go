package exec

import (
	"fmt"
	"slices"
	"strings"

	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// A predicate that compares a string with constants, a LIKE among them,
// decides each string by a test of it alone. Over a dictionary's codes,
// as those of substring(c_phone, 1, 2), it tests each code once per
// segment, however many rows hold it.

// bindMatch binds a LIKE, a prefix or a substring match of a string.
func (p *predicate) bindMatch(c plan.CompareScalar) error {
	if t := p.args[0]; !t.isNull() && t.typ != schema.TypeString {
		return fmt.Errorf("LIKE needs a string, not a %s value", t.typ)
	}
	values := make([]any, len(c.Args)-1)
	for i, a := range c.Args[1:] {
		k, ok := a.(plan.Const)
		if !ok {
			return fmt.Errorf("LIKE needs a constant pattern")
		}
		values[i] = k.Value
	}
	var m *likeMatcher
	var err error
	if c.Op == plan.OpLike {
		m, err = newLikeMatcher(values)
	} else {
		m, err = literalMatcher(c.Op, values)
	}
	if err != nil {
		return err
	}
	p.kind, p.isStringTest, p.test = kindStrings, true, m.match
	return nil
}

// bindStringTest decides a comparison of a string with constants by a
// test of the string alone.
func (p *predicate) bindStringTest() {
	consts := make([]string, 0, len(p.args)-1)
	for _, a := range p.args[1:] {
		if !a.isConst {
			return
		}
		consts = append(consts, string(a.cs))
	}
	p.isStringTest = true
	switch p.op {
	case plan.OpIn:
		slices.Sort(consts)
		p.test = func(s []byte) bool {
			_, found := slices.BinarySearch(consts, peekString(s))
			return found
		}
	case plan.OpBetween:
		lo, hi := consts[0], consts[1]
		p.test = func(s []byte) bool { v := peekString(s); return lo <= v && v <= hi }
	default:
		c, holds := consts[0], comparisonHolds(p.op)
		p.test = func(s []byte) bool { return holds(strings.Compare(peekString(s), c)) }
	}
}

// comparisonHolds returns whether op holds of two values that compare as
// c does with 0.
func comparisonHolds(op plan.Op) func(c int) bool {
	switch op {
	case plan.OpEq:
		return func(c int) bool { return c == 0 }
	case plan.OpNe:
		return func(c int) bool { return c != 0 }
	case plan.OpLt:
		return func(c int) bool { return c < 0 }
	case plan.OpLe:
		return func(c int) bool { return c <= 0 }
	case plan.OpGt:
		return func(c int) bool { return c > 0 }
	}
	return func(c int) bool { return c >= 0 }
}

// testStrings decides each valid string of x with the predicate's test,
// once per code for codes, remembering the codes' verdicts for the
// segment.
func (p *predicate) testStrings(x batchValues, n int, sc *exprScratch, out truthBits) {
	clear(out.isTrue)
	if x.table == nil {
		for i, s := range x.strs[:n] {
			if (x.valid == nil || x.valid.Get(i)) && p.test(s) {
				out.isTrue.Set(i)
			}
		}
		setFalse(out, x.valid, nil, n)
		return
	}
	verdicts := sc.verdicts(p.memo, x.table)
	for i, code := range x.ints[:n] {
		if x.valid != nil && !x.valid.Get(i) {
			continue
		}
		v := verdicts[code]
		if v == verdictUnknown {
			v = verdictFalse
			if p.test(x.table.bytes(code)) {
				v = verdictTrue
			}
			verdicts[code] = v
		}
		if v == verdictTrue {
			out.isTrue.Set(i)
		}
	}
	setFalse(out, x.valid, nil, n)
}

const (
	verdictUnknown uint8 = iota
	verdictFalse
	verdictTrue
)

// verdicts returns memo m's verdicts on the codes of t, reset when the
// segment or the table changed.
func (sc *exprScratch) verdicts(m int, t *codeTable) []uint8 {
	memo := &sc.memos[m]
	if memo.seg != sc.seg || memo.verdictsOf != t {
		memo.seg, memo.verdictsOf = sc.seg, t
		memo.verdicts = resize(memo.verdicts, t.len())
		clear(memo.verdicts)
	}
	return memo.verdicts
}

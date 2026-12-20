package exec

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

var errEmptyRange = errors.New("empty range")

// intBound is a literal compared with an integer column. A non-integral
// float stays a float so that, for example, x > 2.5 binds as x >= 3.
type intBound struct {
	isExact bool
	value   int64
	f       float64
}

func (b intBound) atLeast() (int64, error) {
	if b.isExact {
		return b.value, nil
	}
	c := math.Ceil(b.f)
	if c >= math.MaxInt64 {
		return 0, errEmptyRange
	}
	return max(int64(c), math.MinInt64), nil
}

func (b intBound) atMost() (int64, error) {
	if b.isExact {
		return b.value, nil
	}
	c := math.Floor(b.f)
	if c < math.MinInt64 {
		return 0, errEmptyRange
	}
	if c >= math.MaxInt64 {
		return math.MaxInt64, nil
	}
	return int64(c), nil
}

func (b intBound) below() (int64, error) {
	if b.isExact {
		if b.value == math.MinInt64 {
			return 0, errEmptyRange
		}
		return b.value - 1, nil
	}
	return intBound{f: math.Ceil(b.f) - 1}.atMost()
}

func (b intBound) above() (int64, error) {
	if b.isExact {
		if b.value == math.MaxInt64 {
			return 0, errEmptyRange
		}
		return b.value + 1, nil
	}
	return intBound{f: math.Floor(b.f) + 1}.atLeast()
}

func toIntBound(t schema.ColumnType, v any) (intBound, error) {
	switch x := v.(type) {
	case bool:
		if t != schema.TypeBool {
			return intBound{}, fmt.Errorf("cannot compare %s with a bool", t)
		}
		if x {
			return intBound{isExact: true, value: 1}, nil
		}
		return intBound{isExact: true}, nil
	case time.Time:
		if t != schema.TypeTimestamp {
			return intBound{}, fmt.Errorf("cannot compare %s with a time", t)
		}
		return intBound{isExact: true, value: x.UnixMilli()}, nil
	case string:
		if t != schema.TypeTimestamp {
			return intBound{}, fmt.Errorf("cannot compare %s with a string", t)
		}
		ts, err := ParseTime(x)
		if err != nil {
			return intBound{}, err
		}
		return intBound{isExact: true, value: ts.UnixMilli()}, nil
	case float64, float32:
		if t == schema.TypeBool || t == schema.TypeTimestamp {
			return intBound{}, fmt.Errorf("cannot compare %s with a number", t)
		}
		f := toFloat(x)
		if math.IsNaN(f) {
			return intBound{}, fmt.Errorf("cannot compare with NaN")
		}
		if f == math.Trunc(f) && f >= math.MinInt64 && f < math.MaxInt64 {
			return intBound{isExact: true, value: int64(f)}, nil
		}
		return intBound{f: f}, nil
	}
	if t == schema.TypeBool {
		return intBound{}, fmt.Errorf("cannot compare bool with %T", v)
	}
	if _, isNumber := integerValue(v); isNumber && t == schema.TypeTimestamp {
		return intBound{}, fmt.Errorf("cannot compare timestamp with a number; write a time such as '2026-01-02' or DATE '2026-01-02'")
	}
	n, ok := integerValue(v)
	if !ok {
		return intBound{}, fmt.Errorf("cannot compare %s with %T", t, v)
	}
	return intBound{isExact: true, value: n}, nil
}

func toFloat(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case float32:
		return float64(x)
	}
	return math.NaN()
}

func integerValue(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint:
		if uint64(x) <= math.MaxInt64 {
			return int64(x), true
		}
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x), true
		}
	}
	return 0, false
}

func floatValue(v any) (float64, error) {
	if n, ok := integerValue(v); ok {
		return float64(n), nil
	}
	f := toFloat(v)
	if math.IsNaN(f) {
		return 0, fmt.Errorf("cannot compare float64 with %T", v)
	}
	return f, nil
}

func bindFloatCompare(col schema.Column, x plan.CompareExpr, negate bool) (*node, error) {
	if isStringMatch(x.Op) {
		return nil, fmt.Errorf("LIKE, HasPrefix and Contains need a string column, %q is float64", col.Name)
	}
	if x.Op == plan.OpIn && len(x.Values) == 0 {
		return emptyMatch(col, negate), nil
	}
	if x.Op == plan.OpIn {
		terms := make([]plan.Expr, len(x.Values))
		for i, v := range x.Values {
			terms[i] = plan.Eq(col.Name, v)
		}
		s := &schema.Schema{Columns: []schema.Column{col}}
		return bindJunction(s, terms, negate, nodeOr)
	}
	vals := make([]float64, len(x.Values))
	for i, v := range x.Values {
		f, err := floatValue(v)
		if err != nil {
			return nil, err
		}
		vals[i] = f
	}
	lo, hi := math.Inf(-1), math.Inf(1)
	c := vals[0]
	// Strict bounds become closed ones on the next representable float, so
	// every float comparison is a closed range [lo, hi].
	switch x.Op {
	case plan.OpEq:
		lo, hi = c, c
	case plan.OpNe:
		lo, hi, negate = c, c, !negate
	case plan.OpLt:
		if math.IsInf(c, -1) {
			return emptyMatch(col, negate), nil
		}
		hi = math.Nextafter(c, math.Inf(-1))
	case plan.OpLe:
		hi = c
	case plan.OpGt:
		if math.IsInf(c, 1) {
			return emptyMatch(col, negate), nil
		}
		lo = math.Nextafter(c, math.Inf(1))
	case plan.OpGe:
		lo = c
	case plan.OpBetween:
		lo, hi = c, vals[1]
	}
	if lo > hi {
		return emptyMatch(col, negate), nil
	}
	return leafNode(&leaf{col: col, kind: leafRange, negate: negate, flo: lo, fhi: hi}), nil
}

func bindStringCompare(col schema.Column, x plan.CompareExpr, negate bool) (*node, error) {
	strs := make([]string, len(x.Values))
	for i, v := range x.Values {
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("cannot compare string with %T", v)
		}
		strs[i] = s
	}
	l := &leaf{col: col, negate: negate, kind: leafRange}
	switch x.Op {
	case plan.OpEq, plan.OpNe:
		l.strLo, l.strHi = strs[0], strs[0]
		l.hasStrLo, l.hasStrHi, l.isStrLoIn, l.isStrHiIn = true, true, true, true
		if x.Op == plan.OpNe {
			l.negate = !l.negate
		}
	case plan.OpLt, plan.OpLe:
		l.strHi, l.hasStrHi, l.isStrHiIn = strs[0], true, x.Op == plan.OpLe
	case plan.OpGt, plan.OpGe:
		l.strLo, l.hasStrLo, l.isStrLoIn = strs[0], true, x.Op == plan.OpGe
	case plan.OpBetween:
		if strs[0] > strs[1] {
			return emptyMatch(col, negate), nil
		}
		l.strLo, l.strHi = strs[0], strs[1]
		l.hasStrLo, l.hasStrHi, l.isStrLoIn, l.isStrHiIn = true, true, true, true
	case plan.OpIn:
		slices.Sort(strs)
		l.kind, l.strs = leafStrSet, slices.Compact(strs)
		if len(l.strs) == 0 {
			return emptyMatch(col, negate), nil
		}
	case plan.OpPrefix:
		l.kind, l.str = leafPrefix, strs[0]
	case plan.OpContains:
		l.kind, l.str = leafContains, strs[0]
	case plan.OpLike:
		m, err := newLikeMatcher(x.Values)
		if err != nil {
			return nil, err
		}
		l.kind, l.like = leafLike, m
	}
	return leafNode(l), nil
}

// ParseTime parses the timestamp formats accepted in filters and imports:
// RFC 3339 with or without fractional seconds, "2006-01-02 15:04:05" and
// "2006-01-02", all read as UTC when they carry no zone.
func ParseTime(s string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02 15:04:05", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse %q as a time", s)
}

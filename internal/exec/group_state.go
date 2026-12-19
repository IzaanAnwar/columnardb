package exec

import (
	"math"
	"slices"

	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/plan"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// groupStates holds the running state of every aggregate for every group
// in one pointer-free slab of words: group g's states are
// slab[g*stride:(g+1)*stride]. Rows reach their groups in random order,
// so keeping a group's states side by side means a row costs one cache
// line instead of one per aggregate field, and the garbage collector has
// nothing to scan. Only string minimums and maximums live apart.
type groupStates struct {
	slots  []stateSlot
	stride int
	slab   []uint64
	strs   [][]string
}

// stateSlot places one aggregate in a group's words. The first word
// counts the non-null values seen (rows, for count(*)); the value, if
// any, follows and matters only where the count is positive.
type stateSlot struct {
	agg  *boundAgg
	kind stateKind
	off  int
	str  int // index into strs, for string minimums and maximums
}

type stateKind uint8

const (
	stateCount stateKind = iota
	stateIntSum
	stateFloatSum
	stateIntMin
	stateIntMax
	stateFloatMin
	stateFloatMax
	stateStrMin
	stateStrMax
)

// valueWords is the number of words a state keeps after its count.
func (k stateKind) valueWords() int {
	switch k {
	case stateCount, stateStrMin, stateStrMax:
		return 0
	case stateIntSum:
		return 2
	case stateFloatSum:
		return 3
	}
	return 1
}

// initValue is the value word of a new group: the identity of min or max,
// so that updates need no first-value branch.
func (k stateKind) initValue() uint64 {
	switch k {
	case stateIntMin:
		return math.MaxInt64
	case stateIntMax:
		return 1 << 63 // math.MinInt64
	case stateFloatMin:
		// NaN, not +Inf: it is the top of the float order, so a group of
		// NaNs only keeps it.
		return math.Float64bits(math.NaN())
	case stateFloatMax:
		return math.Float64bits(math.Inf(-1))
	}
	return 0
}

func slotKind(a *boundAgg) stateKind {
	t := a.col.Type
	switch a.Fn {
	case plan.AggSum, plan.AggAvg:
		if t == schema.TypeFloat64 {
			return stateFloatSum
		}
		return stateIntSum
	case plan.AggMin, plan.AggMax:
		isMin := a.Fn == plan.AggMin
		switch t {
		case schema.TypeFloat64:
			return pick(isMin, stateFloatMin, stateFloatMax)
		case schema.TypeString:
			return pick(isMin, stateStrMin, stateStrMax)
		}
		return pick(isMin, stateIntMin, stateIntMax)
	}
	return stateCount
}

func newGroupStates(aggs []boundAgg) *groupStates {
	s := &groupStates{slots: make([]stateSlot, len(aggs))}
	for i := range aggs {
		k := slotKind(&aggs[i])
		s.slots[i] = stateSlot{agg: &aggs[i], kind: k, off: s.stride, str: -1}
		s.stride += 1 + k.valueWords()
		if k == stateStrMin || k == stateStrMax {
			s.slots[i].str = len(s.strs)
			s.strs = append(s.strs, nil)
		}
	}
	return s
}

// emptyLike returns states for the same aggregates, with no groups.
func (s *groupStates) emptyLike() *groupStates {
	return &groupStates{slots: s.slots, stride: s.stride, strs: make([][]string, len(s.strs))}
}

func (s *groupStates) bytesPerGroup() int { return 8*s.stride + 16*len(s.strs) }

// grow adds n groups.
func (s *groupStates) grow(n int) {
	start := len(s.slab)
	s.slab = extend(s.slab, n*s.stride, 0)
	for _, sl := range s.slots {
		if init := sl.kind.initValue(); init != 0 {
			for i := start + sl.off + 1; i < len(s.slab); i += s.stride {
				s.slab[i] = init
			}
		}
	}
	for i := range s.strs {
		s.strs[i] = extend(s.strs[i], n, "")
	}
}

// extend appends n copies of x. It doubles the capacity when it runs out:
// append grows large slices by a quarter, which, with groups added one at
// a time, would copy every value several times over.
func extend[T comparable](s []T, n int, x T) []T {
	if len(s)+n > cap(s) {
		s = slices.Grow(s, max(n, len(s)))
	}
	tail := s[len(s) : len(s)+n]
	var zero T
	if x == zero {
		clear(tail)
	} else {
		for i := range tail {
			tail[i] = x
		}
	}
	return s[:len(s)+n]
}

func (s *groupStates) addCounts(sl *stateSlot, gids []uint32) {
	slab, stride, off := s.slab, s.stride, sl.off
	for _, g := range gids {
		slab[int(g)*stride+off]++
	}
}

// addInts folds integer values (bools as 0 and 1) into their groups.
func (s *groupStates) addInts(sl *stateSlot, gids []uint32, vals []int64) {
	slab, stride, off := s.slab, s.stride, sl.off
	vals = vals[:len(gids)]
	switch sl.kind {
	case stateCount:
		s.addCounts(sl, gids)
	case stateIntSum:
		for i, g := range gids {
			st := slab[int(g)*stride+off:][:3]
			sum := kernel.Int128{Lo: st[1], Hi: int64(st[2])}
			sum.Add(vals[i])
			st[0]++
			st[1], st[2] = sum.Lo, uint64(sum.Hi)
		}
	case stateIntMin:
		for i, g := range gids {
			st := slab[int(g)*stride+off:][:2]
			st[0]++
			st[1] = uint64(min(int64(st[1]), vals[i]))
		}
	case stateIntMax:
		for i, g := range gids {
			st := slab[int(g)*stride+off:][:2]
			st[0]++
			st[1] = uint64(max(int64(st[1]), vals[i]))
		}
	}
}

func (s *groupStates) addFloats(sl *stateSlot, gids []uint32, vals []float64) {
	slab, stride, off := s.slab, s.stride, sl.off
	vals = vals[:len(gids)]
	switch sl.kind {
	case stateCount:
		s.addCounts(sl, gids)
	case stateFloatSum:
		for i, g := range gids {
			st := slab[int(g)*stride+off:][:4]
			sum := loadFloat2(st[1:])
			sum.Add(vals[i])
			st[0]++
			storeFloat2(st[1:], sum)
		}
	case stateFloatMin:
		for i, g := range gids {
			st := slab[int(g)*stride+off:][:2]
			st[0]++
			st[1] = math.Float64bits(minFloat(math.Float64frombits(st[1]), vals[i]))
		}
	case stateFloatMax:
		for i, g := range gids {
			st := slab[int(g)*stride+off:][:2]
			st[0]++
			st[1] = math.Float64bits(maxFloat(math.Float64frombits(st[1]), vals[i]))
		}
	}
}

// addString folds one string into group g. The comparison does not copy
// b; only a new minimum or maximum is copied.
func (s *groupStates) addString(sl *stateSlot, g uint32, b []byte) {
	n := &s.slab[int(g)*s.stride+sl.off]
	cur := &s.strs[sl.str][g]
	if *n == 0 || (sl.kind == stateStrMin && string(b) < *cur) || (sl.kind == stateStrMax && string(b) > *cur) {
		*cur = string(b)
	}
	*n++
}

// appendFrom adds a group whose state is a copy of group src of o, which
// holds the same aggregates.
func (s *groupStates) appendFrom(o *groupStates, src uint32) {
	s.slab = append(s.slab, o.slab[int(src)*s.stride:][:s.stride]...)
	for i := range s.strs {
		s.strs[i] = append(s.strs[i], o.strs[i][src])
	}
}

// merge folds group src of o, which holds the same aggregates, into
// group dst.
func (s *groupStates) merge(dst uint32, o *groupStates, src uint32) {
	d := s.slab[int(dst)*s.stride:][:s.stride]
	f := o.slab[int(src)*o.stride:][:s.stride]
	for i := range s.slots {
		sl := &s.slots[i]
		n := f[sl.off]
		if n == 0 {
			continue
		}
		dv, fv := d[sl.off+1:], f[sl.off+1:]
		switch sl.kind {
		case stateIntSum:
			sum := kernel.Int128{Lo: dv[0], Hi: int64(dv[1])}
			sum.Merge(kernel.Int128{Lo: fv[0], Hi: int64(fv[1])})
			dv[0], dv[1] = sum.Lo, uint64(sum.Hi)
		case stateFloatSum:
			sum := loadFloat2(dv)
			sum.Merge(loadFloat2(fv))
			storeFloat2(dv, sum)
		case stateIntMin:
			dv[0] = uint64(min(int64(dv[0]), int64(fv[0])))
		case stateIntMax:
			dv[0] = uint64(max(int64(dv[0]), int64(fv[0])))
		case stateFloatMin:
			dv[0] = math.Float64bits(minFloat(math.Float64frombits(dv[0]), math.Float64frombits(fv[0])))
		case stateFloatMax:
			dv[0] = math.Float64bits(maxFloat(math.Float64frombits(dv[0]), math.Float64frombits(fv[0])))
		case stateStrMin, stateStrMax:
			cur, other := &s.strs[sl.str][dst], o.strs[sl.str][src]
			if d[sl.off] == 0 || (sl.kind == stateStrMin && other < *cur) || (sl.kind == stateStrMax && other > *cur) {
				*cur = other
			}
		}
		d[sl.off] += n
	}
}

// accumulator returns aggregate i's state in group g in the form
// appendResult takes.
func (s *groupStates) accumulator(i int, g uint32) accumulator {
	sl := &s.slots[i]
	st := s.slab[int(g)*s.stride+sl.off:]
	a := accumulator{count: int64(st[0]), hasMinMax: st[0] > 0}
	switch sl.kind {
	case stateIntSum:
		a.isum = kernel.Int128{Lo: st[1], Hi: int64(st[2])}
	case stateFloatSum:
		a.fsum = loadFloat2(st[1:])
	case stateIntMin, stateIntMax:
		a.imin, a.imax = int64(st[1]), int64(st[1])
	case stateFloatMin, stateFloatMax:
		a.fmin, a.fmax = math.Float64frombits(st[1]), math.Float64frombits(st[1])
	case stateStrMin, stateStrMax:
		a.smin, a.smax = s.strs[sl.str][g], s.strs[sl.str][g]
	}
	return a
}

func loadFloat2(w []uint64) kernel.Float2 {
	return kernel.Float2{Hi: math.Float64frombits(w[0]), Lo: math.Float64frombits(w[1]), Scale: int(int64(w[2]))}
}

func storeFloat2(w []uint64, f kernel.Float2) {
	w[0], w[1], w[2] = math.Float64bits(f.Hi), math.Float64bits(f.Lo), uint64(int64(f.Scale))
}

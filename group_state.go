package columnardb

import (
	"math"
	"slices"

	"github.com/IzaanAnwar/columnardb/internal/kernel"
	"github.com/IzaanAnwar/columnardb/internal/schema"
)

// aggState is one aggregate's running state for every group, as parallel
// slices indexed by group id. Only the slices the aggregate needs are
// used, and all but the string ones are pointer-free, so a million groups
// cost the garbage collector nothing to scan.
//
// count is the number of non-null values seen (rows, for count(*)); the
// other fields are meaningful only where it is positive. Minimums and
// maximums start at the identity of min and max, so updates and merges
// need no first-value branch.
type aggState struct {
	agg        *boundAgg
	count      []int64
	isum       []kernel.Int128
	fsum       []kernel.Float2
	imin, imax []int64
	fmin, fmax []float64
	smin, smax []string

	sumsInts, sumsFloats bool
	rangeType            schema.ColumnType // "" when no range is kept
}

func newAggState(a *boundAgg) *aggState {
	s := &aggState{agg: a}
	switch a.fn {
	case aggSum, aggAvg:
		s.sumsFloats = a.col.Type == schema.TypeFloat64
		s.sumsInts = !s.sumsFloats
	case aggMin, aggMax:
		s.rangeType = a.col.Type
	}
	return s
}

// grow adds n groups.
func (s *aggState) grow(n int) {
	s.count = extend(s.count, n, 0)
	switch {
	case s.sumsInts:
		s.isum = extend(s.isum, n, kernel.Int128{})
	case s.sumsFloats:
		s.fsum = extend(s.fsum, n, kernel.Float2{})
	}
	switch s.rangeType {
	case "":
	case schema.TypeFloat64:
		s.fmin = extend(s.fmin, n, math.Inf(1))
		s.fmax = extend(s.fmax, n, math.Inf(-1))
	case schema.TypeString:
		s.smin = extend(s.smin, n, "")
		s.smax = extend(s.smax, n, "")
	default:
		s.imin = extend(s.imin, n, math.MaxInt64)
		s.imax = extend(s.imax, n, math.MinInt64)
	}
}

// extend appends n copies of x. It doubles the capacity when it runs out:
// append grows large slices by a quarter, which, with groups added one at
// a time, would copy every value several times over.
func extend[T any](s []T, n int, x T) []T {
	if len(s)+n > cap(s) {
		s = slices.Grow(s, max(n, len(s)))
	}
	for range n {
		s = append(s, x)
	}
	return s
}

func (s *aggState) addCounts(gids []uint32) {
	count := s.count
	for _, g := range gids {
		count[g]++
	}
}

// addInts folds integer values (bools as 0 and 1) into their groups.
func (s *aggState) addInts(gids []uint32, vals []int64) {
	s.addCounts(gids)
	if s.isum != nil {
		sums := s.isum
		for i, g := range gids {
			sums[g].Add(vals[i])
		}
	}
	if s.imin != nil {
		lo, hi := s.imin, s.imax
		for i, g := range gids {
			lo[g] = min(lo[g], vals[i])
			hi[g] = max(hi[g], vals[i])
		}
	}
}

func (s *aggState) addFloats(gids []uint32, vals []float64) {
	s.addCounts(gids)
	if s.fsum != nil {
		sums := s.fsum
		for i, g := range gids {
			sums[g].Add(vals[i])
		}
	}
	if s.fmin != nil {
		lo, hi := s.fmin, s.fmax
		for i, g := range gids {
			lo[g] = math.Min(lo[g], vals[i])
			hi[g] = math.Max(hi[g], vals[i])
		}
	}
}

// addString folds one string into group g. The comparisons do not copy
// b; only a new minimum or maximum is copied.
func (s *aggState) addString(g uint32, b []byte) {
	if s.smin != nil {
		if s.count[g] == 0 {
			s.smin[g], s.smax[g] = string(b), string(b)
		} else {
			if string(b) < s.smin[g] {
				s.smin[g] = string(b)
			}
			if string(b) > s.smax[g] {
				s.smax[g] = string(b)
			}
		}
	}
	s.count[g]++
}

// merge folds group src of o into group dst.
func (s *aggState) merge(dst uint32, o *aggState, src uint32) {
	if o.count[src] == 0 {
		return
	}
	if s.smin != nil {
		if s.count[dst] == 0 {
			s.smin[dst], s.smax[dst] = o.smin[src], o.smax[src]
		} else {
			s.smin[dst] = min(s.smin[dst], o.smin[src])
			s.smax[dst] = max(s.smax[dst], o.smax[src])
		}
	}
	s.count[dst] += o.count[src]
	if s.isum != nil {
		s.isum[dst].Merge(o.isum[src])
	}
	if s.fsum != nil {
		s.fsum[dst].Merge(o.fsum[src])
	}
	if s.imin != nil {
		s.imin[dst] = min(s.imin[dst], o.imin[src])
		s.imax[dst] = max(s.imax[dst], o.imax[src])
	}
	if s.fmin != nil {
		s.fmin[dst] = math.Min(s.fmin[dst], o.fmin[src])
		s.fmax[dst] = math.Max(s.fmax[dst], o.fmax[src])
	}
}

// accumulator returns group g's state in the form appendResult takes.
func (s *aggState) accumulator(g uint32) accumulator {
	a := accumulator{count: s.count[g], hasMinMax: s.count[g] > 0}
	if s.isum != nil {
		a.isum = s.isum[g]
	}
	if s.fsum != nil {
		a.fsum = s.fsum[g]
	}
	if s.imin != nil {
		a.imin, a.imax = s.imin[g], s.imax[g]
	}
	if s.fmin != nil {
		a.fmin, a.fmax = s.fmin[g], s.fmax[g]
	}
	if s.smin != nil {
		a.smin, a.smax = s.smin[g], s.smax[g]
	}
	return a
}
